package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
)

var telegramAppID, telegramAppHash string

const (
	protocolVersion = 1
	maxFrameSize    = 8 << 20
	maxPendingCalls = 16
)

var sessionPattern = regexp.MustCompile(`^conn_[a-f0-9]{32}$`)

type request struct {
	ID     uint64          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type response struct {
	ID     uint64          `json:"id"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Telegram plugin stopped:", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 4096), maxFrameSize)
	encoder := json.NewEncoder(os.Stdout)
	var outputMu sync.Mutex
	write := func(id uint64, result any, callErr error) {
		reply := response{ID: id}
		if callErr == nil {
			reply.Result, callErr = json.Marshal(result)
		}
		if callErr != nil {
			reply.Error = callErr.Error()
		}
		outputMu.Lock()
		defer outputMu.Unlock()
		_ = encoder.Encode(reply)
	}

	if !scanner.Scan() {
		return scanner.Err()
	}
	var initRequest request
	var params struct {
		Version             int    `json:"version"`
		DataDir             string `json:"data_dir"`
		SessionInvalidation bool   `json:"session_invalidation"`
	}
	if json.Unmarshal(scanner.Bytes(), &initRequest) != nil || initRequest.Method != "initialize" ||
		initRequest.ID == 0 || json.Unmarshal(initRequest.Params, &params) != nil ||
		params.Version != protocolVersion || !filepath.IsAbs(params.DataDir) {
		return errors.New("invalid service handshake")
	}
	appID, err := strconv.Atoi(telegramAppID)
	if err != nil || appID <= 0 || telegramAppHash == "" {
		write(initRequest.ID, nil, errConfig)
		return errConfig
	}
	store, err := newSessionStore(params.DataDir)
	if err != nil {
		write(initRequest.ID, nil, errors.New("could not open Telegram session storage"))
		return err
	}
	defer store.db.Close()
	m := newManager(appID, telegramAppHash, store)
	if params.SessionInvalidation {
		m.onSessionInvalidated = func(id string) error {
			outputMu.Lock()
			defer outputMu.Unlock()
			return encoder.Encode(map[string]any{
				"method": "connector.session_invalidated",
				"params": map[string]string{"session_id": id},
			})
		}
	}
	write(initRequest.ID, map[string]int{"version": protocolVersion}, nil)

	var callMu sync.Mutex
	pending := make(map[uint64]context.CancelFunc)
	callsInFlight := make(chan struct{}, maxPendingCalls)
	waitsInFlight := make(chan struct{}, maxPendingCalls)
	var calls sync.WaitGroup
	defer func() {
		stop()
		calls.Wait()
	}()
	for scanner.Scan() {
		var req request
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			return errors.New("invalid service request")
		}
		if req.Method == "cancel" {
			var params struct {
				ID             uint64 `json:"id"`
				SubscriptionID uint64 `json:"subscription_id"`
			}
			if json.Unmarshal(req.Params, &params) != nil {
				return errors.New("invalid cancellation")
			}
			if params.SubscriptionID != 0 {
				m.releaseSubscription(params.SubscriptionID)
				continue
			}
			callMu.Lock()
			if cancel := pending[params.ID]; cancel != nil {
				cancel()
			}
			callMu.Unlock()
			continue
		}
		reqCtx, cancel := context.WithCancel(ctx)
		slots := callsInFlight
		if req.Method == "node.wait" {
			slots = waitsInFlight
		}
		callMu.Lock()
		if req.ID == 0 || pending[req.ID] != nil {
			callMu.Unlock()
			cancel()
			write(req.ID, nil, errors.New("invalid or excessive service request"))
			continue
		}
		select {
		case slots <- struct{}{}:
		default:
			callMu.Unlock()
			cancel()
			write(req.ID, nil, errors.New("invalid or excessive service request"))
			continue
		}
		pending[req.ID] = cancel
		callMu.Unlock()
		calls.Go(func() {
			defer cancel()
			result, err := m.dispatch(reqCtx, req)
			callMu.Lock()
			delete(pending, req.ID)
			<-slots
			callMu.Unlock()
			write(req.ID, result, err)
		})
	}
	return scanner.Err()
}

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
	"sync"
)

const (
	protocolVersion = 1
	maxFrameSize    = 8 << 20
	maxPendingCalls = 16
)

var sessionPattern = regexp.MustCompile(`^conn_([a-f0-9]{32}|[a-z0-9]{1,8}_[0-9]{4})$`)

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
		fmt.Fprintln(os.Stderr, "WhatsApp plugin stopped:", err)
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
	var initParams struct {
		Version             int    `json:"version"`
		DataDir             string `json:"data_dir"`
		SessionInvalidation bool   `json:"session_invalidation"`
	}
	if json.Unmarshal(scanner.Bytes(), &initRequest) != nil || initRequest.Method != "initialize" ||
		initRequest.ID == 0 || json.Unmarshal(initRequest.Params, &initParams) != nil ||
		initParams.Version != protocolVersion || !filepath.IsAbs(initParams.DataDir) {
		return errors.New("invalid plugin handshake")
	}

	m := newManager()
	if initParams.SessionInvalidation {
		m.onLogout = func(sessionID string) {
			outputMu.Lock()
			defer outputMu.Unlock()
			_ = encoder.Encode(map[string]any{
				"method": "connector.session_invalidated",
				"params": connectorRequest{SessionID: sessionID},
			})
		}
	}
	if err := m.init(initParams.DataDir); err != nil {
		write(initRequest.ID, nil, errors.New("could not initialize WhatsApp session storage"))
		return err
	}
	defer m.close()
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
			return errors.New("invalid plugin request")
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

		slots := callsInFlight
		if req.Method == "node.wait" {
			slots = waitsInFlight
		}
		reqCtx, cancel := context.WithCancel(ctx)
		callMu.Lock()
		if req.ID == 0 || pending[req.ID] != nil || len(slots) >= cap(slots) {
			callMu.Unlock()
			cancel()
			write(req.ID, nil, errors.New("invalid or excessive plugin request"))
			continue
		}
		slots <- struct{}{}
		pending[req.ID] = cancel
		callMu.Unlock()

		calls.Add(1)
		go func() {
			defer calls.Done()
			defer cancel()
			result, err := m.dispatch(reqCtx, req)
			callMu.Lock()
			delete(pending, req.ID)
			<-slots
			callMu.Unlock()
			write(req.ID, result, err)
		}()
	}
	return scanner.Err()
}

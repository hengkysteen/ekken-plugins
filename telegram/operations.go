package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

type connectorRequest struct {
	SessionID       string    `json:"session_id"`
	Reconnect       string    `json:"reconnect"`
	Password        string    `json:"password"`
	QRVersion       int       `json:"qr_version"`
	ClaimedSessions *[]string `json:"claimed_sessions"`
}

type nodeRequest struct {
	NodeType       string `json:"node_type"`
	Action         string `json:"action"`
	SubscriptionID uint64 `json:"subscription_id"`
	Inputs         struct {
		Credential string `json:"credential"`
		Chat       string `json:"chat"`
		Message    string `json:"message"`
	} `json:"inputs"`
}

func (m *manager) dispatch(ctx context.Context, req request) (any, error) {
	switch req.Method {
	case "node.execute", "node.wait":
		var params nodeRequest
		if json.Unmarshal(req.Params, &params) != nil || !sessionPattern.MatchString(params.Inputs.Credential) {
			return nil, errors.New("select a Telegram credential")
		}
		return m.runNode(ctx, req.Method, params)
	default:
		var params connectorRequest
		if json.Unmarshal(req.Params, &params) != nil || !sessionPattern.MatchString(params.SessionID) ||
			(params.Reconnect != "" && !sessionPattern.MatchString(params.Reconnect)) {
			return nil, errors.New("invalid Telegram session")
		}
		return m.connector(ctx, req.Method, params)
	}
}

func (m *manager) connector(ctx context.Context, method string, req connectorRequest) (any, error) {
	switch method {
	case "connector.start":
		return nil, m.startPairing(ctx, req.SessionID, req.Reconnect, req.ClaimedSessions)
	case "connector.cancel", "connector.disconnect":
		return nil, m.remove(req.SessionID)
	case "connector.options":
		a, err := m.account(ctx, req.SessionID)
		if err != nil {
			return nil, err
		}
		chats, err := a.chats(ctx)
		return chats, a.operationError(ctx, err)
	}
	p := m.pairing(req.SessionID)
	if p == nil {
		if method == "connector.status" {
			return pairingStatus{State: "Failed", Error: "Telegram pairing expired. Start a new session."}, nil
		}
		return nil, errors.New("Telegram pairing expired")
	}
	switch method {
	case "connector.status":
		status, _ := p.snapshot()
		return status, nil
	case "connector.qr":
		status, qr := p.snapshot()
		if status.QRVersion != req.QRVersion {
			return "", nil
		}
		return qr, nil
	case "connector.password":
		if req.Password == "" || !p.submitPassword(req.Password) {
			return nil, errors.New("Telegram is no longer waiting for a password")
		}
		return nil, nil
	case "connector.confirm":
		return nil, p.confirmAccount(ctx)
	default:
		return nil, errors.New("unsupported Telegram connector operation")
	}
}

func (m *manager) runNode(ctx context.Context, method string, req nodeRequest) (any, error) {
	connectCtx, finishConnect := context.WithTimeout(ctx, 30*time.Second)
	a, err := m.accountForRun(connectCtx, req.Inputs.Credential, req.SubscriptionID, req.Inputs.Chat)
	finishConnect()
	if err != nil {
		return nil, err
	}
	var value any
	switch {
	case method == "node.execute" && req.NodeType == "telegram" && req.Action == "send_message":
		destination, message := strings.TrimSpace(req.Inputs.Chat), req.Inputs.Message
		if destination == "" || strings.TrimSpace(message) == "" {
			return nil, errors.New("Telegram destination and message are required")
		}
		chatID, messageID, err := a.send(ctx, destination, message)
		if err != nil {
			return nil, a.operationError(ctx, err)
		}
		value = map[string]any{"chat_id": chatID, "message_id": messageID}
	case method == "node.wait" && req.NodeType == "telegram_incoming" && req.Action == "on_message":
		value, err = waitForSubscription(ctx, a, req.Inputs.Chat, req.SubscriptionID)
		if err != nil {
			return nil, a.operationError(ctx, err)
		}
	default:
		return nil, errors.New("unsupported Telegram node action")
	}
	return map[string]any{
		"handle":   "success",
		"response": value,
		"type":     map[string]string{"mime": "application/json", "charset": "utf-8"},
	}, nil
}

func waitForMessage(ctx context.Context, account *account, chat string) (any, error) {
	return waitForSubscription(ctx, account, chat, 0)
}

func waitForSubscription(ctx context.Context, account *account, chat string, subscriptionID uint64) (any, error) {
	var filterID int64
	destination := normalizeDestination(chat)
	if destination != "" {
		id, err := strconv.ParseInt(destination, 10, 64)
		if err == nil && id != 0 {
			filterID = id
		} else {
			resolveCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			peer, err := account.resolve(resolveCtx, destination)
			cancel()
			if err != nil {
				return nil, err
			}
			filterID = int64(peer.TDLibPeerID())
		}
	}
	var events <-chan incomingMessage
	if subscriptionID == 0 {
		channel, unsubscribe := account.subscribe(filterID)
		defer unsubscribe()
		events = channel
	} else {
		channel, err := account.eventsForRun(ctx, subscriptionID, filterID)
		if err != nil {
			return nil, err
		}
		events = channel
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-account.done:
		return nil, account.err
	case event := <-events:
		select {
		case <-account.done:
			return nil, account.err
		default:
			return event, nil
		}
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
)

var (
	errNotPaired        = errors.New("whatsapp_not_paired")
	errConnect          = errors.New("connector_connection_failed")
	errConnectTimeout   = errors.New("connector_connection_timeout")
	errLoggedOut        = errors.New("connector_session_invalidated")
	errInvalidRecipient = errors.New("whatsapp_invalid_recipient")
)

type connectorRequest struct {
	SessionID       string    `json:"session_id"`
	ClaimedSessions *[]string `json:"claimed_sessions"`
	QRVersion       int       `json:"qr_version"`
}

type nodeRequest struct {
	SubscriptionID uint64         `json:"subscription_id"`
	NodeType       string         `json:"node_type"`
	Action         string         `json:"action"`
	Inputs         map[string]any `json:"inputs"`
}

type nodeResult struct {
	Handle   string        `json:"handle"`
	Response any           `json:"response,omitempty"`
	Type     *responseType `json:"type,omitempty"`
}

type responseType struct {
	Mime    string `json:"mime"`
	Charset string `json:"charset"`
}

func (m *manager) dispatch(ctx context.Context, req request) (any, error) {
	if strings.HasPrefix(req.Method, "connector.") {
		var params connectorRequest
		if json.Unmarshal(req.Params, &params) != nil || !sessionPattern.MatchString(params.SessionID) {
			return nil, errors.New("invalid connector request")
		}
		switch req.Method {
		case "connector.start":
			if err := m.recoverSessions(params.ClaimedSessions); err != nil {
				return nil, err
			}
			return nil, m.startPairing(params.SessionID)
		case "connector.status":
			return m.getStatus(params.SessionID), nil
		case "connector.qr":
			return m.getQR(params.SessionID, params.QRVersion), nil
		case "connector.confirm":
			return nil, m.confirm(params.SessionID)
		case "connector.cancel", "connector.disconnect":
			return nil, m.disconnect(ctx, params.SessionID)
		case "connector.options":
			return m.listGroups(ctx, params.SessionID)
		default:
			return nil, errors.New("unsupported connector operation")
		}
	}

	var params nodeRequest
	if json.Unmarshal(req.Params, &params) != nil {
		return nil, errors.New("invalid node request")
	}
	sessionID, _ := params.Inputs["qr_token"].(string)
	if !sessionPattern.MatchString(sessionID) {
		return nil, errors.New("invalid session id")
	}

	switch req.Method {
	case "node.execute":
		if params.NodeType != "whatsapp" {
			return nil, errors.New("unsupported node type")
		}
		message, _ := params.Inputs["message"].(string)
		if message == "" {
			return nil, errors.New("whatsapp_message_required")
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		var err error
		switch params.Action {
		case "send_group":
			groupJID, _ := params.Inputs["group_jid"].(string)
			if strings.TrimSpace(groupJID) == "" {
				return nil, errors.New("whatsapp_group_required")
			}
			err = m.sendGroupMessage(ctx, sessionID, groupJID, message)
		case "send_message":
			to, _ := params.Inputs["to"].(string)
			if strings.TrimSpace(to) == "" {
				return nil, errors.New("whatsapp_recipient_required")
			}
			err = m.sendMessage(ctx, sessionID, to, message)
		default:
			return nil, errors.New("unsupported action")
		}
		if err != nil {
			if errors.Is(err, errNotPaired) || errors.Is(err, errConnect) ||
				errors.Is(err, errConnectTimeout) || errors.Is(err, errLoggedOut) || errors.Is(err, errInvalidRecipient) {
				return nil, err
			}
			return nil, errors.New("whatsapp_send_failed")
		}
		return nodeResult{Handle: "success"}, nil

	case "node.wait":
		if params.NodeType != "whatsapp_incoming" || params.Action != "on_message" {
			return nil, errors.New("unsupported event action")
		}
		allowedRaw, _ := params.Inputs["allowed_numbers"].(string)
		patternRaw, _ := params.Inputs["message_pattern"].(string)
		return m.waitForSubscription(ctx, sessionID, allowedRaw, patternRaw, params.SubscriptionID)

	default:
		return nil, errors.New("unsupported method")
	}
}

func (m *manager) waitForMessage(ctx context.Context, sessionID, allowedRaw, patternRaw string) (nodeResult, error) {
	return m.waitForSubscription(ctx, sessionID, allowedRaw, patternRaw, 0)
}

func (m *manager) waitForSubscription(ctx context.Context, sessionID, allowedRaw, patternRaw string, id uint64) (nodeResult, error) {
	allowed, pattern, err := compileFilters(allowedRaw, patternRaw)
	if err != nil {
		return nodeResult{}, errors.New("whatsapp_invalid_message_pattern")
	}

	sub, cleanup, err := m.subscribe(ctx, id, sessionID, allowed, pattern)
	if err != nil {
		return nodeResult{}, err
	}
	defer cleanup()
	loggedOut := m.logoutSignal(sessionID)

	_, release, err := m.acquire(ctx, sessionID)
	if err != nil {
		return nodeResult{}, err
	}
	defer release()

	select {
	case <-loggedOut:
		return nodeResult{}, errLoggedOut
	case <-ctx.Done():
		return nodeResult{}, ctx.Err()
	case <-sub.stopped:
		if errors.Is(sub.err, errLoggedOut) {
			select {
			case <-loggedOut:
			case <-ctx.Done():
				return nodeResult{}, ctx.Err()
			}
		}
		return nodeResult{}, sub.err
	case msg, ok := <-sub.events:
		if !ok {
			return nodeResult{}, errors.New("event_queue_full")
		}
		select {
		case <-loggedOut:
			return nodeResult{}, errLoggedOut
		default:
		}
		return nodeResult{
			Handle: "success", Response: msg,
			Type: &responseType{Mime: "application/json", Charset: "utf-8"},
		}, nil
	}
}

func compileFilters(allowedRaw, patternRaw string) ([]string, *regexp.Regexp, error) {
	var allowed []string
	if strings.TrimSpace(allowedRaw) != "" {
		for _, part := range strings.Split(allowedRaw, ",") {
			cleaned := strings.TrimPrefix(strings.TrimSpace(part), "+")
			if cleaned != "" {
				allowed = append(allowed, cleaned)
			}
		}
	}
	var pattern *regexp.Regexp
	if strings.TrimSpace(patternRaw) != "" {
		var err error
		pattern, err = regexp.Compile(patternRaw)
		if err != nil {
			return nil, nil, err
		}
	}
	return allowed, pattern, nil
}

func matchesFilters(msg *waMessage, allowed []string, pattern *regexp.Regexp) bool {
	if len(allowed) > 0 {
		senderPhone := msg.phone
		if senderPhone == "" && strings.HasSuffix(msg.Sender, "@s.whatsapp.net") {
			senderPhone = strings.Split(msg.Sender, "@")[0]
		}
		matched := false
		for _, num := range allowed {
			if senderPhone == num {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	if pattern != nil && !pattern.MatchString(msg.MessageText) {
		return false
	}
	return true
}

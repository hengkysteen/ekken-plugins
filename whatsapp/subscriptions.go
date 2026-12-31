package main

import (
	"context"
	"regexp"
	"slices"

	"go.mau.fi/whatsmeow/types"
)

type subscriptionKey struct {
	id        uint64
	temporary bool
}

type subscription struct {
	session  string
	allowed  []string
	pattern  *regexp.Regexp
	events   chan *waMessage
	stopped  chan struct{}
	err      error
	overflow bool
}

type messageHistory struct {
	keys [2048]string
	seen map[string]bool
	next int
}

// The manager lock serializes incoming messages and subscription changes.
func (m *manager) duplicate(session string, info types.MessageInfo) bool {
	if info.ID == "" {
		return false
	}
	h := m.recent[session]
	if h == nil {
		h = &messageHistory{seen: make(map[string]bool)}
		m.recent[session] = h
	}
	key := info.Chat.String() + "|" + info.Sender.ToNonAD().String() + "|" + info.ID
	if h.seen[key] {
		return true
	}
	delete(h.seen, h.keys[h.next])
	h.seen[key] = true
	h.keys[h.next] = key
	h.next = (h.next + 1) % len(h.keys)
	return false
}

func (m *manager) subscribe(ctx context.Context, id uint64, session string, allowed []string, pattern *regexp.Regexp) (*subscription, func(), error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if m.status[session] == "LoggedOut" {
		return nil, nil, errLoggedOut
	}
	key := subscriptionKey{id: id}
	cleanup := func() {}
	if id == 0 {
		m.listenerSeq++
		key = subscriptionKey{id: m.listenerSeq, temporary: true}
		cleanup = func() { m.release(key) }
	}
	sub := m.subscriptions[key]
	if sub != nil && (sub.session != session || !slices.Equal(sub.allowed, allowed) || !samePattern(sub.pattern, pattern)) {
		delete(m.subscriptions, key)
		if sub.session != session {
			go m.scheduleIdleDisconnect(sub.session)
		}
		sub = nil
	}
	if sub == nil {
		sub = &subscription{session: session, allowed: allowed, pattern: pattern, events: make(chan *waMessage, 128), stopped: make(chan struct{})}
		m.subscriptions[key] = sub
	}
	return sub, cleanup, nil
}

func samePattern(a, b *regexp.Regexp) bool {
	return a == b || a != nil && b != nil && a.String() == b.String()
}

func (m *manager) hasSubscription(session string) bool {
	for _, s := range m.subscriptions {
		if s.session == session {
			return true
		}
	}
	return false
}

func (m *manager) releaseSubscription(id uint64) { m.release(subscriptionKey{id: id}) }

func (m *manager) release(key subscriptionKey) {
	m.mu.Lock()
	sub := m.subscriptions[key]
	delete(m.subscriptions, key)
	m.mu.Unlock()
	if sub != nil {
		m.scheduleIdleDisconnect(sub.session)
	}
}

func (m *manager) dropSubscriptions(session string, err error) {
	delete(m.recent, session)
	for k, s := range m.subscriptions {
		if s.session == session {
			delete(m.subscriptions, k)
			s.err = err
			close(s.stopped)
		}
	}
}

func (m *manager) notifyListeners(session string, msg *waMessage) {
	for _, s := range m.subscriptions {
		if s.session != session || s.overflow || !matchesFilters(msg, s.allowed, s.pattern) {
			continue
		}
		select {
		case s.events <- msg:
		default:
			s.overflow = true
			close(s.events)
		}
	}
}

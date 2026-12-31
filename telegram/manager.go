package main

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
)

var (
	errConfig             = errors.New("Telegram pairing is unavailable in this plugin build")
	errSessionUnavailable = errors.New("Telegram session unavailable. Pair a new credential from Credentials")
	errSessionInvalidated = errors.New("connector_session_invalidated")
	errAccountConnected   = errors.New("This Telegram account is already connected. Reuse the existing credential across workflows.")
	errDifferentAccount   = errors.New("Scan the QR code with the Telegram account linked to this credential")
)

type manager struct {
	appID                int
	appHash              string
	store                *sessionStore
	onSessionInvalidated func(string) error

	mu       sync.Mutex
	pairings map[string]*pairing
	clients  map[string]*account
}

func newManager(appID int, appHash string, store *sessionStore) *manager {
	return &manager{
		appID: appID, appHash: appHash, store: store,
		pairings: make(map[string]*pairing), clients: make(map[string]*account),
	}
}

func (m *manager) startPairing(ctx context.Context, id, reconnect string, claimed *[]string) error {
	if m.appID <= 0 || m.appHash == "" {
		return errConfig
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.recoverSessions(ctx, claimed, reconnect); err != nil {
		return err
	}
	if _, exists := m.pairings[id]; exists {
		return nil
	}
	if _, err := m.store.userID(ctx, id); !errors.Is(err, session.ErrNotFound) {
		if err != nil {
			return err
		}
		return errAccountConnected
	}

	runCtx, cancel := context.WithTimeout(context.Background(), pairingTimeout)
	p := &pairing{
		cancel:    cancel,
		done:      make(chan struct{}),
		passwords: make(chan string, 1),
		confirm:   make(chan pairingConfirmation, 1),
		status:    pairingStatus{State: "Pairing"},
	}
	m.pairings[id] = p
	go m.runPairing(runCtx, id, reconnect, p)
	time.AfterFunc(2*pairingTimeout, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.pairings[id] == p {
			delete(m.pairings, id)
		}
	})
	return nil
}

func (m *manager) saveSession(ctx context.Context, id, reconnect string, userID int64, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if reconnect != "" {
		id = reconnect
	}
	linked, err := m.store.userID(ctx, id)
	if errors.Is(err, session.ErrNotFound) {
		created, err := m.store.create(ctx, id, userID, data)
		if err == nil && !created {
			return errAccountConnected
		}
		return err
	}
	if err != nil {
		return err
	}
	if linked != userID {
		return errDifferentAccount
	}
	if a := m.clients[id]; a != nil {
		a.cancel(nil)
		<-a.done
		delete(m.clients, id)
	}
	return (accountStorage{sessionStore: m.store, id: id}).StoreSession(ctx, data)
}

// Called under the manager lock before a new QR session is allocated.
func (m *manager) recoverSessions(ctx context.Context, claimed *[]string, reconnect string) error {
	if claimed == nil {
		return nil
	}
	rows, err := m.store.db.QueryContext(ctx, "SELECT id FROM telegram_sessions")
	if err != nil {
		return err
	}
	defer rows.Close()
	var stale []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		if !sessionPattern.MatchString(id) || id == reconnect || m.pairings[id] != nil || m.clients[id] != nil || slices.Contains(*claimed, id) {
			continue
		}
		stale = append(stale, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range stale {
		if _, err := m.store.remove(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func (m *manager) releaseSubscription(id uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, a := range m.clients {
		a.mu.Lock()
		delete(a.subscriptions, id)
		a.mu.Unlock()
	}
}

func (m *manager) pairing(id string) *pairing {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pairings[id]
}

func (m *manager) remove(id string) error {
	if id == "" || m.store == nil {
		return nil
	}
	p := m.pairing(id)
	if p != nil {
		p.cancel()
		<-p.done
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pairings[id] != p {
		return nil
	}
	delete(m.pairings, id)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	removed, err := m.store.remove(ctx, id)
	if account := m.clients[id]; removed && account != nil {
		account.cancel(nil)
		delete(m.clients, id)
	}
	return err
}

func (m *manager) account(ctx context.Context, id string) (*account, error) {
	return m.accountForRun(ctx, id, 0, "")
}

func (m *manager) accountForRun(ctx context.Context, id string, subscriptionID uint64, chat string) (*account, error) {
	if m.appID <= 0 || m.appHash == "" {
		return nil, errConfig
	}
	m.mu.Lock()
	a := m.clients[id]
	if a == nil {
		runCtx, cancel := context.WithCancelCause(context.Background())
		a = &account{
			cancel:    cancel,
			ready:     make(chan struct{}),
			done:      make(chan struct{}),
			listeners: make(map[chan incomingMessage]int64),
			seen:      make(map[messageKey]struct{}),
		}
		a.prepareRun(ctx, subscriptionID, chat)
		m.clients[id] = a
		p := m.pairings[id]
		go func() {
			defer cancel(nil)
			err := m.runAccount(runCtx, id, a)
			if cause := context.Cause(runCtx); telegram.IsAuthLost(cause) {
				err = cause
			}
			a.err = m.accountResult(id, p, err)
			close(a.done)
			m.mu.Lock()
			if m.clients[id] == a {
				delete(m.clients, id)
			}
			m.mu.Unlock()
		}()
	} else {
		a.prepareRun(ctx, subscriptionID, chat)
	}
	m.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-a.done:
		return nil, a.err
	case <-a.ready:
		select {
		case <-a.done:
			return nil, a.err
		default:
			return a, nil
		}
	}
}

// accountResult runs after the client has shut down and before listeners receive its result.
func (m *manager) accountResult(id string, p *pairing, err error) error {
	if telegram.IsAuthLost(err) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := m.store.remove(ctx, id); err != nil {
			return errors.New("could not remove the invalid Telegram session")
		}
		if p != nil {
			p.finish(pairingStatus{State: "LoggedOut", Error: "Telegram session ended. Start a new pairing."})
		}
		if m.onSessionInvalidated != nil {
			if err := m.onSessionInvalidated(id); err != nil {
				return err
			}
		}
		return errSessionInvalidated
	}
	if err == nil || errors.Is(err, session.ErrNotFound) {
		return errSessionUnavailable
	}
	return err
}

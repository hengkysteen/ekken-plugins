package main

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/tgmock"
)

func TestPairingConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := &pairing{done: make(chan struct{}), passwords: make(chan string, 1), confirm: make(chan pairingConfirmation, 1)}
		_ = p.showQR(ctx, qrlogin.NewToken([]byte("first"), int(time.Now().Add(time.Second).Unix())))
		if status, qr := p.snapshot(); status.QRVersion != 1 || qr == "" {
			t.Fatal("expected a QR code")
		}
		time.Sleep(time.Second)
		if status, qr := p.snapshot(); status.QRVersion != 0 || qr != "" {
			t.Fatal("expired QR still visible")
		}
		go func() {
			defer close(p.done)
			password, err := p.waitPassword(ctx, "")
			if err != nil || password != "test-password" {
				t.Errorf("unexpected verification password result: %v", err)
				return
			}
			if _, err := p.awaitConfirmation(ctx, &tg.User{ID: 42, FirstName: "Fixture"}); err != nil {
				t.Errorf("confirmation failed: %v", err)
				return
			}
			p.finish(pairingStatus{State: "Connected"})
		}()
		synctest.Wait()
		if !p.submitPassword("test-password") {
			t.Fatal("pairing did not request password")
		}
		synctest.Wait()
		if status, _ := p.snapshot(); status.State != "Ready" || status.Account != "Fixture" {
			t.Fatalf("unexpected ready state: %+v", status)
		}
		if err := p.confirmAccount(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestTelegramLogoutStopsListenerAndRemovesOnlyRevokedSession(t *testing.T) {
	store, err := newSessionStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	m := newManager(1, "test", store)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	const sessionID = "conn_11111111111111111111111111111111"
	const otherID = "conn_22222222222222222222222222222222"
	for i, id := range []string{sessionID, otherID} {
		if err := m.saveSession(ctx, id, "", int64(i+1), []byte("test session")); err != nil {
			t.Fatal(err)
		}
	}
	p := &pairing{status: pairingStatus{State: "Connected"}}
	notified := false
	m.onSessionInvalidated = func(id string) error {
		if id != sessionID {
			t.Errorf("notification for unexpected session %q", id)
		}
		if _, err := store.userID(ctx, id); !errors.Is(err, session.ErrNotFound) {
			t.Errorf("session still available when host was notified: %v", err)
		}
		notified = true
		return nil
	}
	runCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	a := &account{cancel: stop, done: make(chan struct{}), listeners: make(map[chan incomingMessage]int64)}
	go func() {
		<-runCtx.Done()
		a.err = m.accountResult(sessionID, p, context.Cause(runCtx))
		close(a.done)
	}()
	wait := make(chan error, 1)
	go func() {
		_, err := waitForMessage(ctx, a, "")
		wait <- err
	}()

	for _, err := range []error{context.DeadlineExceeded, tgerr.New(401, "SESSION_PASSWORD_NEEDED")} {
		if result := m.accountResult(sessionID, p, err); result != err {
			t.Fatalf("non-terminal error changed to %v", result)
		}
		if _, err := store.userID(ctx, sessionID); err != nil {
			t.Fatalf("non-terminal error removed the session: %v", err)
		}
	}

	if err := a.operationError(ctx, tgerr.New(401, "SESSION_REVOKED")); !errors.Is(err, errSessionInvalidated) {
		t.Fatalf("revoked request returned %v", err)
	}
	if err := <-wait; !errors.Is(err, errSessionInvalidated) {
		t.Fatalf("waiting trigger returned %v", err)
	}
	if !notified || p.status.State != "LoggedOut" {
		t.Fatalf("invalidation incomplete: notified = %v, status = %s", notified, p.status.State)
	}
	if user, err := store.userID(ctx, otherID); err != nil || user != 2 {
		t.Fatalf("unrelated session changed: %d, %v", user, err)
	}
	if err := m.saveSession(ctx, "conn_33333333333333333333333333333333", "", 1, []byte("new session")); err != nil {
		t.Fatalf("revoked session blocks a new pairing: %v", err)
	}
}

func TestSessionReconnectPreservesReference(t *testing.T) {
	dir := t.TempDir()
	store, err := newSessionStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	m := newManager(1, "test", store)
	if err := m.saveSession(ctx, "pairing", "existing", 42, []byte("session-1")); err != nil {
		t.Fatal(err)
	}
	if err := m.saveSession(ctx, "pairing-2", "existing", 43, []byte("wrong account")); !errors.Is(err, errDifferentAccount) {
		t.Fatalf("reconnect accepted another account: %v", err)
	}
	if err := m.saveSession(ctx, "pairing-2", "existing", 42, []byte("session-2")); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := newSessionStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.db.Close()
	if got, err := (accountStorage{sessionStore: reopened, id: "existing"}).LoadSession(ctx); err != nil || string(got) != "session-2" {
		t.Fatalf("could not restore session after restart: %v", err)
	}
	if _, err := (accountStorage{sessionStore: reopened, id: "pairing-2"}).LoadSession(ctx); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("reconnect stored a duplicate credential reference: %v", err)
	}
}

func TestPairingReplacesOnlyUnclaimedSessionAfterRestart(t *testing.T) {
	dir := t.TempDir()
	store, err := newSessionStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	old := newManager(1, "test", store)
	const oldID = "conn_11111111111111111111111111111111"
	const newID = "conn_22222222222222222222222222222222"
	if err := old.saveSession(t.Context(), oldID, "", 42, []byte("original session")); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = newSessionStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	m := newManager(1, "test", store)
	for _, claims := range []*[]string{nil, &[]string{oldID}} {
		if err := m.recoverSessions(t.Context(), claims, ""); err != nil {
			t.Fatal(err)
		}
		err := m.saveSession(t.Context(), newID, "", 42, []byte("new session"))
		if !errors.Is(err, errAccountConnected) {
			t.Fatalf("overwrite allowed without proof that the session was unclaimed: %v", err)
		}
	}
	m.pairings[oldID] = &pairing{}
	if err := m.recoverSessions(t.Context(), &[]string{}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := store.userID(t.Context(), oldID); err != nil {
		t.Fatal("active pairing was deleted")
	}
	delete(m.pairings, oldID)
	if err := m.recoverSessions(t.Context(), &[]string{}, ""); err != nil {
		t.Fatal(err)
	}
	if err := m.saveSession(t.Context(), newID, "", 42, []byte("new session")); err != nil {
		t.Fatal(err)
	}
	if data, err := (accountStorage{sessionStore: store, id: newID}).LoadSession(t.Context()); err != nil || string(data) != "new session" {
		t.Fatalf("replacement session did not persist: %v", err)
	}
	if _, err := store.userID(t.Context(), oldID); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("orphan session still exists: %v", err)
	}
}

func TestTelegramRunSubscriptionsBufferIndependently(t *testing.T) {
	a := &account{seen: make(map[messageKey]struct{}), listeners: make(map[chan incomingMessage]int64)}
	m := newManager(1, "test", nil)
	m.clients["fixture"] = a
	ctx := t.Context()
	first, err := a.eventsForRun(ctx, 1, 42)
	if err != nil {
		t.Fatal(err)
	}
	second, err := a.eventsForRun(ctx, 2, 42)
	if err != nil {
		t.Fatal(err)
	}
	otherChat, err := a.eventsForRun(ctx, 3, 99)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{4, 4, 5} {
		a.receive(&tg.Message{ID: id, PeerID: &tg.PeerUser{UserID: 42}})
	}
	if len(first) != 2 || len(second) != 2 || len(otherChat) != 0 {
		t.Fatal("unexpected buffered delivery or deduplication")
	}
	got, err := waitForSubscription(ctx, a, "42", 1)
	if err != nil || got.(incomingMessage).MessageID != 4 || len(second) != 2 {
		t.Fatalf("unexpected next message: %+v, %v", got, err)
	}
	got, err = waitForSubscription(ctx, a, "42", 1)
	if err != nil || got.(incomingMessage).MessageID != 5 {
		t.Fatalf("unexpected message order: %+v, %v", got, err)
	}
	m.releaseSubscription(1)
	a.receive(&tg.Message{ID: 6, PeerID: &tg.PeerUser{UserID: 42}})
	if len(first) != 0 || len(second) != 3 {
		t.Fatal("workflow cleanup affected the wrong subscription")
	}
}

func TestTelegramSend(t *testing.T) {
	mock := tgmock.New(t)
	raw := tg.NewClient(mock)
	account := &account{raw: raw, peers: (peers.Options{}).Build(raw)}
	user := &tg.User{ID: 15, FirstName: "Test"}
	user.SetAccessHash(120)
	user.SetUsername("example")
	mock.ExpectCall(&tg.ContactsResolveUsernameRequest{Username: "example"}).ThenResult(&tg.ContactsResolvedPeer{
		Peer: &tg.PeerUser{UserID: user.ID}, Users: []tg.UserClass{user},
	})
	mock.ExpectFunc(func(req bin.Encoder) {
		send, ok := req.(*tg.MessagesSendMessageRequest)
		if !ok {
			t.Fatalf("unexpected Telegram request: %T", req)
		}
		peer, ok := send.Peer.(*tg.InputPeerUser)
		if !ok || peer.UserID != user.ID || peer.AccessHash != 120 || send.Message != "hello" {
			t.Fatalf("unexpected send request: %+v", send)
		}
	}).ThenResult(&tg.UpdateShortSentMessage{ID: 23})
	chat, msg, err := account.send(t.Context(), "https://t.me/example", "hello")
	if err != nil || chat != 15 || msg != 23 {
		t.Fatalf("send result = %d, %d, %v", chat, msg, err)
	}
}

func TestTelegramIncomingFilterDeduplicationAndStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &account{selfID: 15, seen: make(map[messageKey]struct{}), listeners: make(map[chan incomingMessage]int64)}
		msg := &tg.Message{ID: 4, PeerID: &tg.PeerChannel{ChannelID: 42}, Message: "news"}
		chat := int64(-1000000000042)
		filtered, stopFiltered := a.subscribe(chat)
		defer stopFiltered()
		a.receive(&tg.Message{ID: 4, PeerID: &tg.PeerChat{ChatID: 42}})
		a.receive(&tg.Message{ID: 4, PeerID: msg.PeerID, Out: true})
		a.receive(&tg.Message{ID: 4, PeerID: msg.PeerID, FromID: &tg.PeerUser{UserID: a.selfID}})
		select {
		case unexpected := <-filtered:
			t.Fatalf("unexpected message: %+v", unexpected)
		default:
		}
		a.receive(msg)
		if got := <-filtered; got.ChatID != chat || got.SenderID != chat || got.MessageID != 4 || got.Text != "news" {
			t.Fatalf("channel update = %+v", got)
		}
		next, unsubscribe := a.subscribe(0)
		defer unsubscribe()
		a.receive(msg)
		select {
		case <-next:
			t.Fatal("replayed Telegram update was delivered again")
		default:
		}

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := waitForMessage(ctx, a, "")
			done <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting trigger returned %v on stop", err)
		}
		if got := len(a.listeners); got != 1 {
			t.Fatalf("cancelled trigger left a listener registered: %d", got)
		}
	})
}

func TestFirstQRTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		waiting, _, cleanup := firstQRTimeout(t.Context())
		defer cleanup()
		scanning, stop, cleanupScan := firstQRTimeout(t.Context())
		defer cleanupScan()
		stop()
		time.Sleep(21 * time.Second)
		synctest.Wait()
		p := &pairing{}
		p.finishPairing(waiting, nil)
		if status, _ := p.snapshot(); status.State != "Failed" || status.Error != errFirstQR.Error() {
			t.Fatalf("Unexpected timeout status: %+v", status)
		}
		if !errors.Is(context.Cause(waiting), errFirstQR) || scanning.Err() != nil {
			t.Fatal("Only the pending QR request should time out")
		}
	})
}

func TestTelegramProxySettings(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "")
	t.Setenv("https_proxy", "")
	if reflect.TypeOf(telegramResolver()) != reflect.TypeOf(dcs.DefaultResolver()) {
		t.Fatal("Expected direct transport")
	}
	for _, name := range []string{"https_proxy", "HTTPS_PROXY"} {
		t.Setenv(name, "http://proxy.example:8080")
		if reflect.TypeOf(telegramResolver()) != reflect.TypeOf(dcs.Websocket(dcs.WebsocketOptions{})) {
			t.Fatal("Expected WebSocket transport for " + name)
		}
		t.Setenv(name, "")
	}
}

func TestSubscriptionDuringAccountStartup(t *testing.T) {
	for _, filter := range []string{"42", "@example"} {
		a := &account{seen: make(map[messageKey]struct{})}
		emit := func(id int, chat int64) { a.receive(&tg.Message{ID: id, PeerID: &tg.PeerUser{UserID: chat}}) }
		emit(1, 42)
		a.prepareRun(t.Context(), 1, filter)
		emit(2, 99)
		emit(3, 42)
		emit(3, 42)
		q, err := a.eventsForRun(t.Context(), 1, 42)
		if err != nil || len(q) != 1 || (<-q).MessageID != 3 {
			t.Fatalf("startup delivery failed for %s: %v", filter, err)
		}
	}
}

func TestChatOptionsReadPastFirstPage(t *testing.T) {
	mock := tgmock.New(t)
	a := &account{raw: tg.NewClient(mock)}
	for _, page := range [][2]int{{1, 100}, {101, 101}} {
		result := &tg.MessagesDialogsSlice{Count: 101}
		for i := page[0]; i <= page[1]; i++ {
			user := &tg.User{ID: int64(i), FirstName: "Fixture"}
			user.SetAccessHash(int64(i))
			peer := &tg.PeerUser{UserID: user.ID}
			result.Users = append(result.Users, user)
			result.Dialogs = append(result.Dialogs, &tg.Dialog{Peer: peer})
			result.Messages = append(result.Messages, &tg.Message{ID: i, Date: i, PeerID: peer})
		}
		mock.ExpectFunc(func(req bin.Encoder) {
			if _, ok := req.(*tg.MessagesGetDialogsRequest); !ok {
				t.Fatalf("unexpected request %T", req)
			}
		}).ThenResult(result)
	}
	chats, err := a.chats(t.Context())
	if err != nil || len(chats) != 101 || chats[100].Value != "101" || chats[100].Label != "Fixture" {
		t.Fatalf("missing second page: %d, %v", len(chats), err)
	}
}

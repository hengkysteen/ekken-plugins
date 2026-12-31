package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestLoggedOutClosesOnlyTheRevokedClient(t *testing.T) {
	m := newManager()
	dir := t.TempDir()
	if err := m.init(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.close)
	const revoked = "conn_11111111111111111111111111111111"
	const other = "conn_22222222222222222222222222222222"
	client, err := m.getClient(revoked)
	if err != nil {
		t.Fatal(err)
	}
	otherClient, err := m.getClient(other)
	if err != nil {
		t.Fatal(err)
	}
	m.handleClientEvent(revoked, client, &events.LoggedOut{})
	m.logoutCleanup.Wait()
	if client.BackgroundEventCtx.Err() != context.Canceled || m.clients[revoked] != nil || m.containers[revoked] != nil {
		t.Fatal("revoked client or storage is still active")
	}
	if _, err := os.Stat(filepath.Join(dir, "sessions", revoked)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("revoked store still exists: %v", err)
	}
	if got, err := m.getClient(revoked); got != nil || !errors.Is(err, errLoggedOut) {
		t.Fatalf("revoked client can be opened again: %v", err)
	}
	if otherClient.BackgroundEventCtx.Err() != nil || m.clients[other] != otherClient {
		t.Fatal("unrelated client was stopped")
	}
}

func TestFilters(t *testing.T) {
	allowed, pattern, err := compileFilters("+62811, 62822", `^hi\b`)
	if err != nil {
		t.Fatal(err)
	}
	if !matchesFilters(&waMessage{Sender: "62811@s.whatsapp.net", MessageText: "hi there"}, allowed, pattern) {
		t.Fatal("expected message to match allowed number and pattern")
	}
	if matchesFilters(&waMessage{Sender: "62899@s.whatsapp.net", MessageText: "hi there"}, allowed, pattern) {
		t.Fatal("unexpected match for disallowed sender")
	}
	if matchesFilters(&waMessage{Sender: "62811@s.whatsapp.net", MessageText: "hello"}, allowed, pattern) {
		t.Fatal("unexpected match for non-matching pattern")
	}
}

func TestPairingStateAndConfirm(t *testing.T) {
	m := newManager()
	const session = "conn_0123456789abcdef0123456789abcdef"
	m.status[session] = "Pairing"
	m.qrVersions[session] = 2
	m.qrCodes[session] = "qr-payload"

	if got := m.getQR(session, 1); got != "" {
		t.Fatalf("stale version returned QR: %q", got)
	}
	if got := m.getQR(session, 2); got != "qr-payload" {
		t.Fatalf("expected QR payload, got %q", got)
	}
	if err := m.confirm(session); err == nil {
		t.Fatal("confirm should fail before session is Ready")
	}
	m.status[session] = "Ready"
	m.accounts[session] = "Test (+62811)"
	if info := m.getStatus(session); info.Status != "Ready" || info.Account != "Test (+62811)" {
		t.Fatalf("unexpected ready status: %+v", info)
	}
	if err := m.confirm(session); err != nil {
		t.Fatal(err)
	}
	if info := m.getStatus(session); info.Status != "Connected" {
		t.Fatalf("expected Connected status, got %+v", info)
	}
	if store.DeviceProps.GetOs() != "Ekken" {
		t.Fatalf("expected device OS name Ekken, got %q", store.DeviceProps.GetOs())
	}
	m.handleClientEvent(session, nil, &events.Disconnected{})
	if info := m.getStatus(session); info.Status != "Connected" {
		t.Fatalf("idle disconnect should not clear confirmed status, got %+v", info)
	}
	m.handleClientEvent(session, nil, &events.LoggedOut{})
	if info := m.getStatus(session); info.Status != "LoggedOut" {
		t.Fatalf("logout should clear confirmed status, got %+v", info)
	}
	_ = m.disconnect(context.Background(), session)
}

func TestLogoutInterruptsLoginWait(t *testing.T) {
	m := newManager()
	const session = "conn_0123456789abcdef0123456789abcdef"
	notified := 0
	m.onLogout = func(id string) {
		if id != session {
			t.Errorf("notified session %q, want %q", id, session)
		}
		notified++
	}
	signal := m.logoutSignal(session)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := make(chan struct{}, 1)
	wait := make(chan error, 1)
	go func() {
		wait <- waitForLogin(ctx, signal, func() bool {
			select {
			case started <- struct{}{}:
			default:
			}
			return false
		})
	}()
	<-started
	m.handleClientEvent(session, nil, &events.LoggedOut{OnConnect: true})
	m.handleClientEvent(session, nil, &events.Disconnected{})
	m.handleClientEvent(session, nil, &events.LoggedOut{})
	if err := <-wait; !errors.Is(err, errLoggedOut) {
		t.Fatalf("login wait returned %v", err)
	}
	if notified != 1 || m.getStatus(session).Status != "LoggedOut" {
		t.Fatalf("session state = %v, notifications = %d", m.getStatus(session), notified)
	}
	if _, err := m.waitForMessage(context.Background(), session, "", ""); !errors.Is(err, errLoggedOut) {
		t.Fatalf("message wait returned %v", err)
	}
}

func TestLegacySessionAndWorkflowErrors(t *testing.T) {
	m := newManager()
	for _, test := range []struct {
		method string
		params string
		want   string
	}{
		{"node.execute", `{"node_type":"whatsapp","action":"send_message","inputs":{"qr_token":"conn_ab123xyz_0123"}}`, "whatsapp_message_required"},
		{"node.execute", `{"node_type":"whatsapp","action":"send_group","inputs":{"qr_token":"conn_ab123xyz_0123","message":"hi"}}`, "whatsapp_group_required"},
		{"node.wait", `{"node_type":"whatsapp_incoming","action":"on_message","inputs":{"qr_token":"conn_ab123xyz_0123","message_pattern":"["}}`, "whatsapp_invalid_message_pattern"},
	} {
		_, err := m.dispatch(context.Background(), request{Method: test.method, Params: json.RawMessage(test.params)})
		if err == nil || err.Error() != test.want {
			t.Fatalf("%s error = %v, want %s", test.method, err, test.want)
		}
	}
	if err := m.sendGroupMessage(context.Background(), "conn_ab123xyz_0123", "123@s.whatsapp.net", "hi"); !errors.Is(err, errInvalidRecipient) {
		t.Fatalf("invalid group error = %v", err)
	}
}

func TestPairingFailureAndStaleAttempt(t *testing.T) {
	m := newManager()
	const session = "conn_ab123xyz_0123"
	_, cancelOld := context.WithCancel(context.Background())
	defer cancelOld()
	_, cancelCurrent := context.WithCancel(context.Background())
	defer cancelCurrent()
	old := &pairingAttempt{cancel: cancelOld}
	current := &pairingAttempt{cancel: cancelCurrent}
	m.qrCancels[session] = current
	m.status[session] = "Pairing"
	m.handleClientEvent(session, nil, &events.Connected{})
	m.finishPairing(session, old, "", "stale")
	if got := m.getStatus(session); got.Status != "Pairing" || got.Error != "" {
		t.Fatalf("stale attempt changed pairing status: %+v", got)
	}
	m.finishPairing(session, current, "", "Could not connect to WhatsApp.")
	m.handleClientEvent(session, nil, &events.Disconnected{})
	if got := m.getStatus(session); got.Status != "Failed" || got.Error == "" {
		t.Fatalf("pairing failure was lost: %+v", got)
	}
}

func preparePairing(t *testing.T, m *manager, id string) *whatsmeow.Client {
	t.Helper()
	client, err := m.getClient(id)
	if err != nil {
		t.Fatal(err)
	}
	_, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	m.qrCancels[id] = &pairingAttempt{cancel: cancel}
	m.status[id] = "Pairing"
	return client
}

func TestConcurrentPairingReservesOneAccount(t *testing.T) {
	m := newManager()
	if err := m.init(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.close)
	ids := []string{"conn_first_0001", "conn_second_0002"}
	clients := []*whatsmeow.Client{preparePairing(t, m, ids[0]), preparePairing(t, m, ids[1])}
	jid := types.NewJID("62811", types.DefaultUserServer)
	results := make(chan bool, 2)
	for i, client := range clients {
		go func() {
			device := jid
			device.Device = uint16(i + 1)
			results <- client.PrePairCallback(device, "", "")
		}()
	}
	first, second := <-results, <-results
	if first == second {
		t.Fatalf("expected exactly one successful scan, got %v and %v", first, second)
	}
	for _, id := range ids {
		attempt := m.qrCancels[id]
		if attempt.rejection != "" {
			m.finishPairing(id, attempt, "", "WhatsApp pairing failed.")
			if status := m.getStatus(id); status.Status != "Failed" || status.Error != duplicateAccount {
				t.Fatalf("unexpected rejection: %+v", status)
			}
		} else if err := m.disconnect(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	retry := preparePairing(t, m, "conn_retry_0003")
	if !retry.PrePairCallback(jid, "", "") {
		t.Fatal("cancelled pairing blocked retry")
	}
	m.finishPairing("conn_retry_0003", m.qrCancels["conn_retry_0003"], "", "Pairing failed.")
	if !preparePairing(t, m, "conn_retry_0004").PrePairCallback(jid, "", "") {
		t.Fatal("failed pairing blocked retry")
	}
}

func TestSavedAccountBlocksDuplicateUntilLogout(t *testing.T) {
	dir := t.TempDir()
	const id = "conn_legacy_0001"
	jid := types.NewJID("62811", types.DefaultUserServer)
	jid.Device = 7
	original := newManager()
	if err := original.init(dir); err != nil {
		t.Fatal(err)
	}
	client := preparePairing(t, original, id)
	if !client.PrePairCallback(jid, "", "") {
		t.Fatal("first scan rejected")
	}
	client.Store.ID = &jid
	client.Store.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := client.Store.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
	original.finishPairing(id, original.qrCancels[id], "account", "")
	original.close()

	m := newManager()
	if err := m.init(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.close)
	jid.Device = 9
	const duplicate = "conn_second_0002"
	if preparePairing(t, m, duplicate).PrePairCallback(jid, "", "") {
		t.Fatal("duplicate accepted after restart")
	}
	m.finishPairing(duplicate, m.qrCancels[duplicate], "", "Pairing failed.")
	if m.getStatus(duplicate).Error != duplicateAccount {
		t.Fatal("saved account did not produce a duplicate warning")
	}
	other := preparePairing(t, m, "conn_other_0003")
	if !other.PrePairCallback(types.NewJID("62822", types.DefaultUserServer), "", "") {
		t.Fatal("unrelated account blocked")
	}
	saved, err := m.getClient(id)
	if err != nil || saved.Store.ID == nil || saved.Store.ID.Device != 7 {
		t.Fatalf("original session was lost: %v", err)
	}
	m.handleClientEvent(id, saved, &events.LoggedOut{})
	m.logoutCleanup.Wait()
	if !preparePairing(t, m, "conn_retry_0004").PrePairCallback(jid, "", "") {
		t.Fatal("logged-out account could not pair again")
	}
}

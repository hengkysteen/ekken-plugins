package main

import (
	"os"
	"path/filepath"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestGroupAndPhoneDestinations(t *testing.T) {
	for input, want := range map[string]string{"628111-123456@g.us": "628111-123456@g.us", "+62 811-22": "6281122@s.whatsapp.net"} {
		got, err := recipient(input)
		if err != nil || got.String() != want {
			t.Fatalf("recipient(%s) = %s, %v", input, got, err)
		}
	}
}

func TestIndependentWorkflows(t *testing.T) {
	m := newManager()
	defer m.close()
	listen := func(id uint64) *subscription {
		s, _, err := m.subscribe(t.Context(), id, "account", []string{"62811"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	a, b := listen(1), listen(2)
	text := "hello"
	ev := &events.Message{Message: &waE2E.Message{Conversation: &text}}
	ev.Info.Sender = types.NewJID("123", types.HiddenUserServer)
	ev.Info.SenderAlt = types.NewJID("62811", types.DefaultUserServer)
	send := func(id string) { ev.Info.ID = id; m.handleClientEvent("account", nil, ev) }
	ev.Info.IsFromMe = true
	send("own")
	ev.Info.IsFromMe = false
	send("one")
	send("one")
	if len(a.events) != 1 || len(b.events) != 1 {
		t.Fatal("incorrect sender matching or deduplication")
	}
	<-a.events
	send("two")
	if listen(1) != a || len(a.events) != 1 || len(b.events) != 2 {
		t.Fatal("workflow lost a buffered message")
	}
	m.releaseSubscription(1)
	send("three")
	if len(a.events) != 1 || len(b.events) != 3 {
		t.Fatal("wrong subscription released")
	}
	m.releaseSubscription(2)
}

func TestRecoveryPreservesLiveAndUnknownSessions(t *testing.T) {
	m := newManager()
	if err := m.init(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer m.close()
	const id = "conn_11111111111111111111111111111111"
	if _, err := m.getClient(id); err != nil {
		t.Fatal(err)
	}
	const saved = "conn_22222222222222222222222222222222"
	path := filepath.Join(m.dataDir, saved)
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	for _, claims := range []*[]string{nil, &[]string{saved}} {
		if err := m.recoverSessions(claims); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatal("removed a store without proof of abandonment")
		}
		if _, err := os.Stat(filepath.Join(m.dataDir, id, "db")); err != nil {
			t.Fatal(err)
		}
	}
}

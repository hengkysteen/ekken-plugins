package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"
)

type waMessage struct {
	phone       string
	Sender      string `json:"sender"`
	ChatID      string `json:"chat_id"`
	MessageText string `json:"message_text"`
	Timestamp   int64  `json:"timestamp"`
}

type waGroupOption struct {
	Value    string `json:"value"`
	Label    string `json:"label,omitempty"`
	Title    string `json:"title,omitempty"`
	Subtitle string `json:"subtitle,omitempty"`
	Avatar   string `json:"avatar,omitempty"`
}

type statusInfo struct {
	Status    string `json:"status"`
	Error     string `json:"error,omitempty"`
	QRVersion int    `json:"qr_version,omitempty"`
	Account   string `json:"account,omitempty"`
}

type pairingAttempt struct {
	cancel    context.CancelFunc
	account   types.JID
	rejection string
}

const defaultIdleDisconnectGrace = 5 * time.Second

type manager struct {
	mu            sync.RWMutex
	closing       bool
	logoutCleanup sync.WaitGroup
	clients       map[string]*whatsmeow.Client
	clientCancels map[string]context.CancelFunc
	containers    map[string]*sqlstore.Container
	status        map[string]string
	logoutSignals map[string]chan struct{}
	onLogout      func(string)
	confirmed     map[string]bool
	statusErr     map[string]string
	qrCodes       map[string]string
	qrVersions    map[string]int
	accounts      map[string]string
	dataDir       string

	listenerSeq     uint64
	subscriptions   map[subscriptionKey]*subscription
	recent          map[string]*messageHistory
	qrCancels       map[string]*pairingAttempt
	activeUsers     map[string]int
	idleTimers      map[string]*time.Timer
	idleDisconnects map[string]chan struct{}
	idleGrace       time.Duration
}

func newManager() *manager {
	store.DeviceProps.Os = proto.String("Ekken")
	return &manager{
		clients:       make(map[string]*whatsmeow.Client),
		clientCancels: make(map[string]context.CancelFunc),
		containers:    make(map[string]*sqlstore.Container),
		status:        make(map[string]string),
		logoutSignals: make(map[string]chan struct{}),
		confirmed:     make(map[string]bool),
		statusErr:     make(map[string]string),
		qrCodes:       make(map[string]string),
		qrVersions:    make(map[string]int),
		accounts:      make(map[string]string),

		subscriptions:   make(map[subscriptionKey]*subscription),
		recent:          make(map[string]*messageHistory),
		qrCancels:       make(map[string]*pairingAttempt),
		activeUsers:     make(map[string]int),
		idleTimers:      make(map[string]*time.Timer),
		idleDisconnects: make(map[string]chan struct{}),
		idleGrace:       defaultIdleDisconnectGrace,
	}
}

func (m *manager) init(dataDir string) error {
	sessionsDir := filepath.Join(dataDir, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o700); err != nil {
		return err
	}
	m.mu.Lock()
	m.dataDir = sessionsDir
	m.mu.Unlock()
	return nil
}

func (m *manager) close() {
	m.mu.Lock()
	m.closing = true
	for id, attempt := range m.qrCancels {
		attempt.cancel()
		delete(m.qrCancels, id)
	}
	for id, timer := range m.idleTimers {
		if timer != nil {
			timer.Stop()
		}
		delete(m.idleTimers, id)
	}
	clients := make([]*whatsmeow.Client, 0, len(m.clients))
	for _, c := range m.clients {
		clients = append(clients, c)
	}
	for id, cancel := range m.clientCancels {
		cancel()
		delete(m.clientCancels, id)
	}
	containers := make([]*sqlstore.Container, 0, len(m.containers))
	for _, c := range m.containers {
		containers = append(containers, c)
	}
	m.clients = make(map[string]*whatsmeow.Client)
	m.containers = make(map[string]*sqlstore.Container)
	m.mu.Unlock()

	for _, c := range clients {
		if c != nil {
			c.Disconnect()
		}
	}
	for _, c := range containers {
		if c != nil {
			_ = c.Close()
		}
	}
	m.logoutCleanup.Wait()
}

func (m *manager) getClient(sessionID string) (*whatsmeow.Client, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.status[sessionID] == "LoggedOut" {
		return nil, errLoggedOut
	}
	if client, exists := m.clients[sessionID]; exists {
		return client, nil
	}

	dbDir := filepath.Join(m.dataDir, sessionID)
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		return nil, fmt.Errorf("failed to create session directory: %w", err)
	}
	dbPath := filepath.Join(dbDir, "db")
	// Use Noop logger so whatsmeow never writes non-JSON text to stdout.
	container, err := sqlstore.New(
		context.Background(),
		"sqlite",
		"file:"+dbPath+"?_pragma=foreign_keys(ON)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)",
		waLog.Noop,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to open session database: %w", err)
	}

	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		_ = container.Close()
		return nil, fmt.Errorf("failed to load WhatsApp device: %w", err)
	}
	if deviceStore == nil {
		deviceStore = container.NewDevice()
	}

	client := whatsmeow.NewClient(deviceStore, waLog.Noop)
	client.BackgroundEventCtx, m.clientCancels[sessionID] = context.WithCancel(context.Background())
	client.PrePairCallback = func(jid types.JID, _, _ string) bool {
		return m.reserveAccount(sessionID, client, jid.ToNonAD())
	}
	client.AddEventHandler(func(evt any) {
		m.handleClientEvent(sessionID, client, evt)
	})

	m.containers[sessionID] = container
	m.clients[sessionID] = client
	if m.status[sessionID] == "" {
		m.status[sessionID] = "Disconnected"
	}
	return client, nil
}

const duplicateAccount = "This WhatsApp account is already paired or being paired. Use the existing credential once pairing is complete."

// Reserve before reading disk. A successful pairing saves the device before
// finishPairing removes the reservation, so concurrent scans cannot miss it.
func (m *manager) reserveAccount(sessionID string, client *whatsmeow.Client, account types.JID) bool {
	m.mu.Lock()
	attempt := m.qrCancels[sessionID]
	if m.closing || m.clients[sessionID] != client || attempt == nil || !attempt.account.IsEmpty() {
		m.mu.Unlock()
		return false
	}
	if account.User == "" || account.IsEmpty() {
		attempt.rejection = "Could not identify the WhatsApp account. Try again."
		m.mu.Unlock()
		return false
	}
	for _, other := range m.qrCancels {
		if other.account == account {
			attempt.rejection = duplicateAccount
			m.mu.Unlock()
			return false
		}
	}
	attempt.account = account
	dir := m.dataDir
	m.mu.Unlock()

	found, err := hasStoredAccount(dir, sessionID, account)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.qrCancels[sessionID] != attempt || m.closing {
		return false
	}
	if err != nil {
		attempt.rejection = "Could not check saved WhatsApp sessions. Try again."
		return false
	}
	if found {
		attempt.rejection = duplicateAccount
		return false
	}
	return true
}

// Existing sessions may have no live client after a restart. Read only the
// device JID without opening a connection to WhatsApp or migrating the store.
func hasStoredAccount(dir, sessionID string, account types.JID) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if !entry.IsDir() || entry.Name() == sessionID || !sessionPattern.MatchString(entry.Name()) {
			continue
		}
		path := filepath.Join(dir, entry.Name(), "db")
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return false, err
		}
		db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
		if err != nil {
			return false, err
		}
		var jid types.JID
		err = db.QueryRow("SELECT jid FROM whatsmeow_device LIMIT 1").Scan(&jid)
		db.Close()
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return false, err
		}
		if jid.ToNonAD() == account {
			return true, nil
		}
	}
	return false, nil
}

func (m *manager) startPairing(sessionID string) error {
	client, err := m.getClient(sessionID)
	if err != nil {
		return err
	}

	m.mu.Lock()
	switch m.status[sessionID] {
	case "LoggedOut":
		m.mu.Unlock()
		return errLoggedOut
	case "Connected":
		m.mu.Unlock()
		return fmt.Errorf("already connected")
	case "Pairing", "Ready":
		m.mu.Unlock()
		return nil
	}
	m.statusErr[sessionID] = ""
	m.qrCodes[sessionID] = ""

	if client.Store.ID != nil {
		m.status[sessionID] = "Ready"
		m.accounts[sessionID] = accountLabel(client)
		m.mu.Unlock()
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	attempt := &pairingAttempt{cancel: cancel}
	m.qrCancels[sessionID] = attempt
	m.status[sessionID] = "Pairing"
	m.mu.Unlock()

	qrChan, err := client.GetQRChannel(ctx)
	if err != nil {
		m.finishPairing(sessionID, attempt, "", "Could not start QR pairing.")
		return err
	}

	go func() {
		firstQR := time.NewTimer(20 * time.Second)
		defer firstQR.Stop()
		connectResult := make(chan error, 1)
		go func() { connectResult <- client.Connect() }()

		for {
			select {
			case <-ctx.Done():
				return
			case <-firstQR.C:
				m.finishPairing(sessionID, attempt, "", "WhatsApp did not return a QR code within 20 seconds. Check your network and try again.")
				return
			case err := <-connectResult:
				connectResult = nil
				if err != nil {
					m.finishPairing(sessionID, attempt, "", "Could not connect to WhatsApp.")
					return
				}
			case evt, ok := <-qrChan:
				if !ok {
					m.finishPairing(sessionID, attempt, "", "WhatsApp closed the pairing session.")
					return
				}
				switch evt.Event {
				case whatsmeow.QRChannelEventCode:
					firstQR.Stop()
					m.mu.Lock()
					if m.qrCancels[sessionID] == attempt {
						m.qrCodes[sessionID] = evt.Code
						m.qrVersions[sessionID]++
					}
					m.mu.Unlock()
				case whatsmeow.QRChannelSuccess.Event:
					m.finishPairing(sessionID, attempt, accountLabel(client), "")
					return
				case whatsmeow.QRChannelTimeout.Event:
					m.finishPairing(sessionID, attempt, "", "QR code expired. Try again.")
					return
				case whatsmeow.QRChannelClientOutdated.Event:
					m.finishPairing(sessionID, attempt, "", "WhatsApp requires a newer version of the plugin.")
					return
				case whatsmeow.QRChannelScannedWithoutMultidevice.Event:
					m.finishPairing(sessionID, attempt, "", "Scan the QR code from Linked Devices in WhatsApp.")
					return
				default:
					m.finishPairing(sessionID, attempt, "", "WhatsApp pairing failed.")
					return
				}
			}
		}
	}()

	return nil
}

func (m *manager) finishPairing(sessionID string, attempt *pairingAttempt, account, failure string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.qrCancels[sessionID] != attempt {
		return
	}
	delete(m.qrCancels, sessionID)
	attempt.cancel()
	m.qrCodes[sessionID] = ""
	if attempt.rejection != "" {
		failure = attempt.rejection
	}
	if failure != "" {
		m.status[sessionID] = "Failed"
		m.statusErr[sessionID] = failure
		return
	}
	m.status[sessionID] = "Ready"
	m.accounts[sessionID] = account
}

func (m *manager) confirm(sessionID string) error {
	m.mu.Lock()
	if m.confirmed[sessionID] && m.status[sessionID] == "Connected" {
		m.mu.Unlock()
		return nil
	}
	if m.status[sessionID] != "Ready" {
		m.mu.Unlock()
		return fmt.Errorf("session is not ready for confirmation")
	}
	m.status[sessionID] = "Connected"
	m.confirmed[sessionID] = true
	m.qrCodes[sessionID] = ""
	m.statusErr[sessionID] = ""
	m.mu.Unlock()
	m.scheduleIdleDisconnect(sessionID)
	return nil
}

func (m *manager) getStatus(sessionID string) statusInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state := m.status[sessionID]
	if state == "" {
		state = "Disconnected"
	}
	return statusInfo{
		Status:    state,
		Error:     m.statusErr[sessionID],
		QRVersion: m.qrVersions[sessionID],
		Account:   m.accounts[sessionID],
	}
}

func (m *manager) getQR(sessionID string, version int) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.status[sessionID] != "Pairing" || m.qrVersions[sessionID] != version {
		return ""
	}
	return m.qrCodes[sessionID]
}

func (m *manager) disconnect(ctx context.Context, sessionID string) error {
	m.mu.Lock()
	client, hasClient := m.clients[sessionID]
	container := m.containers[sessionID]
	cancelClient := m.clientCancels[sessionID]
	delete(m.clientCancels, sessionID)
	if attempt := m.qrCancels[sessionID]; attempt != nil {
		attempt.cancel()
		delete(m.qrCancels, sessionID)
	}
	if timer := m.idleTimers[sessionID]; timer != nil {
		timer.Stop()
		delete(m.idleTimers, sessionID)
	}
	delete(m.activeUsers, sessionID)
	delete(m.clients, sessionID)
	delete(m.containers, sessionID)
	delete(m.qrCodes, sessionID)
	delete(m.qrVersions, sessionID)
	delete(m.accounts, sessionID)
	delete(m.confirmed, sessionID)
	if m.status[sessionID] != "LoggedOut" {
		delete(m.statusErr, sessionID)
		delete(m.logoutSignals, sessionID)
		m.status[sessionID] = "Disconnected"
	}
	dataDir := m.dataDir
	m.dropSubscriptions(sessionID, errNotPaired)
	m.mu.Unlock()

	if hasClient && client != nil {
		if cancelClient != nil {
			defer cancelClient()
		}
		if client.Store.ID != nil {
			if err := client.Logout(ctx); err != nil {
				client.Disconnect()
				_ = client.Store.Delete(ctx)
			}
		} else {
			client.Disconnect()
			_ = client.Store.Delete(ctx)
		}
	}
	if container != nil {
		_ = container.Close()
	}
	if dataDir != "" {
		return os.RemoveAll(filepath.Join(dataDir, sessionID))
	}
	return nil
}

func (m *manager) scheduleIdleDisconnect(sessionID string) {
	m.mu.Lock()
	if m.hasSubscription(sessionID) || m.activeUsers[sessionID] > 0 || m.status[sessionID] == "LoggedOut" {
		m.mu.Unlock()
		return
	}
	if prev := m.idleTimers[sessionID]; prev != nil {
		prev.Stop()
	}
	grace := m.idleGrace
	if grace <= 0 {
		grace = defaultIdleDisconnectGrace
	}
	var timer *time.Timer
	timer = time.AfterFunc(grace, func() {
		m.mu.Lock()
		if m.idleTimers[sessionID] != timer {
			m.mu.Unlock()
			return
		}
		delete(m.idleTimers, sessionID)
		client := m.clients[sessionID]
		if client == nil || m.hasSubscription(sessionID) || m.activeUsers[sessionID] > 0 || m.status[sessionID] == "Pairing" || m.status[sessionID] == "Ready" {
			m.mu.Unlock()
			return
		}
		disconnected := make(chan struct{})
		m.idleDisconnects[sessionID] = disconnected
		if !m.confirmed[sessionID] {
			m.status[sessionID] = "Disconnected"
		}
		m.mu.Unlock()

		client.Disconnect()
		m.mu.Lock()
		delete(m.idleDisconnects, sessionID)
		close(disconnected)
		m.mu.Unlock()
	})
	m.idleTimers[sessionID] = timer
	m.mu.Unlock()
}

func (m *manager) logoutSignal(sessionID string) <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	signal := m.logoutSignals[sessionID]
	if signal == nil {
		signal = make(chan struct{})
		if m.status[sessionID] == "LoggedOut" {
			close(signal)
		}
		m.logoutSignals[sessionID] = signal
	}
	return signal
}

func (m *manager) acquire(ctx context.Context, sessionID string) (*whatsmeow.Client, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	loggedOut := m.logoutSignal(sessionID)
	m.mu.Lock()
	m.activeUsers[sessionID]++
	if timer := m.idleTimers[sessionID]; timer != nil {
		timer.Stop()
		delete(m.idleTimers, sessionID)
	}
	disconnecting := m.idleDisconnects[sessionID]
	m.mu.Unlock()

	release := func() {
		m.mu.Lock()
		if m.activeUsers[sessionID] > 0 {
			m.activeUsers[sessionID]--
		}
		remaining := m.activeUsers[sessionID]
		m.mu.Unlock()
		if remaining == 0 {
			m.scheduleIdleDisconnect(sessionID)
		}
	}

	if disconnecting != nil {
		select {
		case <-disconnecting:
		case <-loggedOut:
			release()
			return nil, nil, errLoggedOut
		case <-ctx.Done():
			release()
			return nil, nil, ctx.Err()
		}
	}

	client, err := m.getClient(sessionID)
	if err != nil {
		release()
		return nil, nil, err
	}
	if client.Store.ID == nil {
		release()
		return nil, nil, errNotPaired
	}
	if !client.IsConnected() {
		if err := client.Connect(); err != nil && !errors.Is(err, whatsmeow.ErrAlreadyConnected) {
			release()
			select {
			case <-loggedOut:
				return nil, nil, errLoggedOut
			default:
			}
			if errors.Is(err, whatsmeow.ErrHandshakeTimeout) {
				return nil, nil, errConnectTimeout
			}
			return nil, nil, errConnect
		}
	}

	if err := waitForLogin(ctx, loggedOut, func() bool { return client.IsConnected() && client.IsLoggedIn() }); err != nil {
		release()
		return nil, nil, err
	}

	m.mu.Lock()
	if m.status[sessionID] == "LoggedOut" {
		m.mu.Unlock()
		release()
		return nil, nil, errLoggedOut
	}
	m.status[sessionID] = "Connected"
	m.accounts[sessionID] = accountLabel(client)
	m.mu.Unlock()

	return client, release, nil
}

func waitForLogin(ctx context.Context, loggedOut <-chan struct{}, ready func() bool) error {
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for !ready() {
		select {
		case <-loggedOut:
			return errLoggedOut
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return errConnectTimeout
		case <-ticker.C:
		}
	}
	return nil
}

func (m *manager) sendMessage(ctx context.Context, sessionID, to, text string) error {
	client, release, err := m.acquire(ctx, sessionID)
	if err != nil {
		return err
	}
	defer release()

	targetJID, err := recipient(to)
	if err != nil {
		return err
	}
	_, err = client.SendMessage(ctx, targetJID, &waE2E.Message{
		Conversation: proto.String(text),
	}, whatsmeow.SendRequestExtra{Timeout: 20 * time.Second})
	return err
}

func recipient(to string) (types.JID, error) {
	to = strings.TrimSpace(to)
	if strings.Contains(to, "@") {
		jid, err := types.ParseJID(to)
		if err != nil || jid.User == "" || jid.Server == "" {
			return types.EmptyJID, errInvalidRecipient
		}
		return jid, nil
	}
	phone := strings.NewReplacer("-", "", " ", "").Replace(strings.TrimPrefix(to, "+"))
	if phone == "" || strings.Trim(phone, "0123456789") != "" {
		return types.EmptyJID, errInvalidRecipient
	}
	return types.NewJID(phone, types.DefaultUserServer), nil
}

func (m *manager) sendGroupMessage(ctx context.Context, sessionID, groupJID, text string) error {
	targetJID, err := types.ParseJID(strings.TrimSpace(groupJID))
	if err != nil || targetJID.Server != types.GroupServer || targetJID.User == "" {
		return errInvalidRecipient
	}
	return m.sendMessage(ctx, sessionID, targetJID.String(), text)
}

func (m *manager) listGroups(ctx context.Context, sessionID string) ([]waGroupOption, error) {
	client, release, err := m.acquire(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer release()

	infos, err := client.GetJoinedGroups(ctx)
	if err != nil {
		return nil, err
	}

	groups := make([]waGroupOption, 0, len(infos))
	avatarCtx, stopAvatars := context.WithTimeout(ctx, 5*time.Second)
	defer stopAvatars()
	for _, info := range infos {
		if info == nil {
			continue
		}
		jid := info.JID.String()
		label := strings.TrimSpace(info.Name)
		if label == "" {
			label = jid
		}
		count := info.ParticipantCount
		if count <= 0 {
			count = len(info.Participants)
		}
		display := label
		subtitle := label
		if count > 0 {
			display = fmt.Sprintf("%s (%d)", label, count)
			subtitle = fmt.Sprintf("%s (%d members)", label, count)
		}
		avatar := ""
		if avatarCtx.Err() == nil {
			pictureCtx, cancel := context.WithTimeout(avatarCtx, 2*time.Second)
			if picture, err := client.GetProfilePictureInfo(pictureCtx, info.JID, &whatsmeow.GetProfilePictureParams{Preview: true}); err == nil && picture != nil {
				avatar = picture.URL
			}
			cancel()
		}
		groups = append(groups, waGroupOption{
			Avatar:   avatar,
			Value:    jid,
			Label:    display,
			Title:    jid,
			Subtitle: subtitle,
		})
	}
	sort.SliceStable(groups, func(i, j int) bool {
		return strings.ToLower(groups[i].Label) < strings.ToLower(groups[j].Label)
	})
	return groups, nil
}

func (m *manager) handleClientEvent(sessionID string, client *whatsmeow.Client, evt any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if client != nil && m.clients[sessionID] != client {
		return
	}
	if m.closing || m.status[sessionID] == "LoggedOut" {
		return
	}
	switch v := evt.(type) {
	case *events.Connected:
		switch m.status[sessionID] {
		case "Pairing", "Ready", "Failed":
			return
		}
		m.status[sessionID] = "Connected"
		m.qrCodes[sessionID] = ""
		if acc := accountLabel(client); acc != "" {
			m.accounts[sessionID] = acc
		}
	case *events.Disconnected:
		if m.status[sessionID] != "Pairing" && m.status[sessionID] != "Ready" &&
			m.status[sessionID] != "Failed" && !m.confirmed[sessionID] {
			m.status[sessionID] = "Disconnected"
		}
	case *events.LoggedOut:
		delete(m.confirmed, sessionID)
		if attempt := m.qrCancels[sessionID]; attempt != nil {
			attempt.cancel()
			delete(m.qrCancels, sessionID)
		}
		if timer := m.idleTimers[sessionID]; timer != nil {
			timer.Stop()
			delete(m.idleTimers, sessionID)
		}
		m.status[sessionID] = "LoggedOut"
		m.statusErr[sessionID] = "WhatsApp logged out. Start a new pairing."
		delete(m.qrCodes, sessionID)
		delete(m.accounts, sessionID)
		m.dropSubscriptions(sessionID, errLoggedOut)
		m.closeLoggedOutClient(sessionID)
	case *events.Message:
		if v.Info.IsFromMe {
			return
		}
		text := v.Message.GetConversation()
		if text == "" {
			text = v.Message.GetExtendedTextMessage().GetText()
		}
		if text != "" {
			if m.duplicate(sessionID, v.Info) {
				return
			}
			sender := v.Info.Sender.ToNonAD()
			phone := sender
			if sender.Server == types.HiddenUserServer {
				phone = v.Info.SenderAlt.ToNonAD()
			}
			if phone.Server != types.DefaultUserServer {
				phone = types.EmptyJID
			}
			m.notifyListeners(sessionID, &waMessage{
				phone:       phone.User,
				Sender:      sender.String(),
				ChatID:      v.Info.Chat.String(),
				MessageText: text,
				Timestamp:   v.Info.Timestamp.Unix(),
			})
		}
	}
}

// closeLoggedOutClient is called under m.mu. Disconnect can wait for the
// library's handler queue, so do that work outside the event callback.
func (m *manager) closeLoggedOutClient(sessionID string) {
	client := m.clients[sessionID]
	container := m.containers[sessionID]
	if cancel := m.clientCancels[sessionID]; cancel != nil {
		cancel()
	}
	delete(m.clientCancels, sessionID)
	delete(m.clients, sessionID)
	delete(m.containers, sessionID)
	signal := m.logoutSignals[sessionID]
	if signal == nil {
		signal = make(chan struct{})
		m.logoutSignals[sessionID] = signal
	}
	notify := m.onLogout
	dataDir := m.dataDir
	m.logoutCleanup.Go(func() {
		if client != nil {
			client.Disconnect()
		}
		if container != nil {
			_ = container.Close()
		}
		if dataDir != "" {
			if err := os.RemoveAll(filepath.Join(dataDir, sessionID)); err != nil {
				fmt.Fprintln(os.Stderr, "WhatsApp could not remove the logged-out session store")
			}
		}
		if notify != nil {
			notify(sessionID)
		}
		close(signal)
	})
}

func accountLabel(client *whatsmeow.Client) string {
	if client == nil || client.Store == nil {
		return ""
	}
	push := strings.TrimSpace(client.Store.PushName)
	user := ""
	if client.Store.ID != nil {
		user = client.Store.ID.ToNonAD().User
	}
	switch {
	case push != "" && user != "":
		return push + " (+" + user + ")"
	case user != "":
		return "+" + user
	default:
		return push
	}
}

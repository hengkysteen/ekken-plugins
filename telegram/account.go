package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/gotd/td/constant"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/message"
	"github.com/gotd/td/telegram/message/unpack"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/telegram/query/dialogs"
	"github.com/gotd/td/telegram/updates"
	"github.com/gotd/td/telegram/updates/hook"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

type incomingMessage struct {
	ChatID    int64  `json:"chat_id"`
	MessageID int    `json:"message_id"`
	SenderID  int64  `json:"sender_id"`
	Text      string `json:"text"`
}

type messageKey struct {
	chatID    int64
	messageID int
}

const eventBacklogLimit = 128

var errEventQueueFull = errors.New("event_queue_full")

type eventSubscription struct {
	resolving bool
	filter    int64
	events    chan incomingMessage
	overflow  bool
}

type account struct {
	cancel context.CancelCauseFunc
	ready  chan struct{}
	done   chan struct{}
	err    error

	raw    *tg.Client
	peers  *peers.Manager
	selfID int64

	mu            sync.Mutex
	listeners     map[chan incomingMessage]int64
	subscriptions map[uint64]*eventSubscription
	seen          map[messageKey]struct{}
	recent        [2048]messageKey
	next          int
}

func (m *manager) runAccount(ctx context.Context, id string, a *account) error {
	storage := accountStorage{sessionStore: m.store, id: id}
	data, err := storage.LoadSession(ctx)
	if err != nil {
		return err
	}
	clear(data)

	dispatcher := tg.NewUpdateDispatcher()
	dispatcher.OnNewMessage(func(_ context.Context, _ tg.Entities, update *tg.UpdateNewMessage) error {
		a.receive(update.Message)
		return nil
	})
	dispatcher.OnNewChannelMessage(func(_ context.Context, _ tg.Entities, update *tg.UpdateNewChannelMessage) error {
		a.receive(update.Message)
		return nil
	})

	var handle telegram.UpdateHandler
	client := telegram.NewClient(m.appID, m.appHash, telegram.Options{
		Resolver:       telegramResolver(),
		SessionStorage: storage,
		Device:         telegram.DeviceConfig{DeviceModel: "Ekken"},
		OnAuthLost: func(_ context.Context, err error) error {
			return err
		},
		OnSelfError: func(_ context.Context, err error) error {
			if telegram.IsAuthLost(err) {
				return err
			}
			return nil
		},
		UpdateHandler: telegram.UpdateHandlerFunc(func(ctx context.Context, u tg.UpdatesClass) error {
			return handle.Handle(ctx, u)
		}),
		Middlewares: []telegram.Middleware{hook.UpdateHook(func(ctx context.Context, u tg.UpdatesClass) error {
			return handle.Handle(ctx, u)
		})},
	})
	a.raw = client.API()
	a.peers = (peers.Options{}).Build(a.raw)
	gaps := updates.New(updates.Config{
		Handler: a.peers.UpdateHook(dispatcher), AccessHasher: a.peers,
		BeforeRun: updates.BeforeRunBuffer, MaxChannelDifferenceConcurrency: 4,
	})
	handle = a.peers.UpdateHook(gaps)

	return client.Run(ctx, func(ctx context.Context) error {
		self, err := a.peers.Self(ctx)
		if err != nil {
			return err
		}
		a.selfID = self.ID()
		return gaps.Run(ctx, a.raw, a.selfID, updates.AuthOptions{
			OnStart: func(context.Context) { close(a.ready) },
		})
	})
}

func peerID(peer tg.PeerClass) int64 {
	var id constant.TDLibPeerID
	switch peer := peer.(type) {
	case *tg.PeerUser:
		id.User(peer.UserID)
	case *tg.PeerChat:
		id.Chat(peer.ChatID)
	case *tg.PeerChannel:
		id.Channel(peer.ChannelID)
	}
	return int64(id)
}

func (a *account) receive(raw tg.MessageClass) {
	msg, ok := raw.(*tg.Message)
	if !ok || msg.Out || msg.ID <= 0 {
		return
	}
	chatID := peerID(msg.PeerID)
	senderID := peerID(msg.FromID)
	if senderID == 0 {
		senderID = chatID
	}
	if chatID == 0 || senderID == a.selfID {
		return
	}

	event := incomingMessage{ChatID: chatID, MessageID: msg.ID, SenderID: senderID, Text: msg.Message}
	a.mu.Lock()
	defer a.mu.Unlock()
	key := messageKey{chatID: event.ChatID, messageID: event.MessageID}
	if _, duplicate := a.seen[key]; duplicate {
		return
	}
	delete(a.seen, a.recent[a.next])
	a.seen[key] = struct{}{}
	a.recent[a.next] = key
	a.next = (a.next + 1) % len(a.recent)

	for _, subscription := range a.subscriptions {
		if subscription.overflow || (subscription.filter != 0 && subscription.filter != event.ChatID) {
			continue
		}
		select {
		case subscription.events <- event:
		default:
			subscription.overflow = true
		}
	}
	for ch, filter := range a.listeners {
		if filter != 0 && filter != event.ChatID {
			continue
		}
		ch <- event
		delete(a.listeners, ch)
	}
}

// Reserve a buffer before the update dispatcher starts. Username filters
// need a live account, so narrow their pending events after resolution.
func (a *account) prepareRun(ctx context.Context, id uint64, chat string) {
	if id == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if ctx.Err() != nil || a.subscriptions[id] != nil {
		return
	}
	if a.subscriptions == nil {
		a.subscriptions = make(map[uint64]*eventSubscription)
	}
	dest := normalizeDestination(chat)
	filter, err := strconv.ParseInt(dest, 10, 64)
	resolving := dest != "" && (err != nil || filter == 0)
	if resolving {
		filter = 0
	}
	a.subscriptions[id] = &eventSubscription{filter: filter, resolving: resolving, events: make(chan incomingMessage, eventBacklogLimit)}
}

func (a *account) eventsForRun(ctx context.Context, id uint64, chatID int64) (<-chan incomingMessage, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.subscriptions == nil {
		a.subscriptions = make(map[uint64]*eventSubscription)
	}
	subscription := a.subscriptions[id]
	if subscription != nil && subscription.resolving {
		subscription.resolving = false
		subscription.filter = chatID
		for range len(subscription.events) {
			event := <-subscription.events
			if event.ChatID == chatID {
				subscription.events <- event
			}
		}
	}
	if subscription == nil || subscription.filter != chatID {
		subscription = &eventSubscription{filter: chatID, events: make(chan incomingMessage, eventBacklogLimit)}
		a.subscriptions[id] = subscription
	}
	if subscription.overflow && len(subscription.events) == 0 {
		return nil, errEventQueueFull
	}
	return subscription.events, nil
}

func (a *account) subscribe(chatID int64) (<-chan incomingMessage, func()) {
	ch := make(chan incomingMessage, 1)
	a.mu.Lock()
	a.listeners[ch] = chatID
	a.mu.Unlock()
	return ch, func() {
		a.mu.Lock()
		delete(a.listeners, ch)
		a.mu.Unlock()
	}
}

func normalizeDestination(to string) string {
	to = strings.TrimSpace(to)
	if strings.HasPrefix(to, "t.me/") {
		to = "https://" + to
	}
	link, err := url.Parse(to)
	if err != nil || !strings.EqualFold(link.Host, "t.me") {
		return to
	}
	parts := strings.Split(strings.Trim(link.Path, "/"), "/")
	if len(parts) > 1 && parts[0] == "s" {
		return "@" + parts[1]
	}
	if len(parts) > 1 && parts[0] == "c" {
		if id, err := strconv.ParseInt(parts[1], 10, 64); err == nil && id > 0 && id <= constant.MaxMTProtoMonoforumID {
			var peer constant.TDLibPeerID
			peer.Channel(id)
			return strconv.FormatInt(int64(peer), 10)
		}
	}
	if len(parts) > 1 {
		if _, err := strconv.Atoi(parts[1]); err == nil {
			return "@" + parts[0]
		}
	}
	return to
}

func (a *account) resolve(ctx context.Context, destination string) (peers.Peer, error) {
	to := normalizeDestination(destination)
	if to == "me" {
		return a.peers.Self(ctx)
	}
	id, err := strconv.ParseInt(to, 10, 64)
	if err != nil {
		return a.peers.Resolve(ctx, to)
	}
	peer, err := a.peers.ResolveTDLibID(ctx, constant.TDLibPeerID(id))
	var missing *peers.PeerNotFoundError
	if !errors.As(err, &missing) && !tgerr.Is(err, "PEER_ID_INVALID", "USER_ID_INVALID", "CHANNEL_INVALID", "CHANNEL_PRIVATE") {
		return peer, err
	}

	// A fresh session may need to load the access hash for a known private peer.
	it := dialogs.NewQueryBuilder(a.raw).GetDialogs().BatchSize(100).Iter()
	for it.Next(ctx) {
		item := it.Value()
		if dialog, ok := item.Dialog.(interface{ GetPeer() tg.PeerClass }); ok && peerID(dialog.GetPeer()) == id {
			return a.peers.FromInputPeer(ctx, item.Peer)
		}
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("chat %d was not found in this Telegram account", id)
}

func (a *account) send(ctx context.Context, destination, text string) (int64, int, error) {
	peer, err := a.resolve(ctx, destination)
	if err != nil {
		return 0, 0, err
	}
	id, err := unpack.MessageID(message.NewSender(a.raw).To(peer.InputPeer()).Text(ctx, text))
	if err != nil {
		return 0, 0, err
	}
	return int64(peer.TDLibPeerID()), id, nil
}

func (a *account) operationError(ctx context.Context, err error) error {
	if !telegram.IsAuthLost(err) {
		return err
	}
	// Preserve the auth error if cancelling the client wins the race against OnAuthLost.
	a.cancel(err)
	select {
	case <-a.done:
		return a.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type chatOption struct {
	Value string `json:"value"`
	Label string `json:"label"`
}

func (a *account) chats(ctx context.Context) ([]chatOption, error) {
	list := make([]chatOption, 0, 100)
	it := dialogs.NewQueryBuilder(a.raw).GetDialogs().BatchSize(100).Iter()
	for it.Next(ctx) {
		item := it.Value()
		dialog, ok := item.Dialog.(interface{ GetPeer() tg.PeerClass })
		if !ok {
			continue
		}
		var label string
		p := dialog.GetPeer()
		switch p := p.(type) {
		case *tg.PeerUser:
			if user := item.Entities.Users()[p.UserID]; user != nil {
				label = strings.TrimSpace(user.FirstName + " " + user.LastName)
			}
			if p.UserID == a.selfID {
				label = "Saved Messages"
			}
		case *tg.PeerChat:
			if chat := item.Entities.Chats()[p.ChatID]; chat != nil {
				label = chat.Title
			}
		case *tg.PeerChannel:
			if channel := item.Entities.Channels()[p.ChannelID]; channel != nil {
				label = channel.Title
			}
		}
		if id := peerID(p); id != 0 && label != "" {
			list = append(list, chatOption{Value: strconv.FormatInt(id, 10), Label: label})
		}
	}
	return list, it.Err()
}

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

const pairingTimeout = 5 * time.Minute

type pairingStatus struct {
	State     string `json:"status"`
	Error     string `json:"error,omitempty"`
	QRVersion int    `json:"qr_version,omitempty"`
	Account   string `json:"account,omitempty"`
}

type pairingConfirmation struct {
	ctx context.Context
}

type pairing struct {
	cancel    context.CancelFunc
	done      chan struct{}
	passwords chan string
	confirm   chan pairingConfirmation
	mu        sync.Mutex
	status    pairingStatus
	qr        string
	expires   time.Time
}

func (p *pairing) snapshot() (pairingStatus, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	status, qr := p.status, p.qr
	if !time.Now().Before(p.expires) {
		status.QRVersion, qr = 0, ""
	}
	return status, qr
}

func (p *pairing) showQR(_ context.Context, token qrlogin.Token) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.status.State = "Pairing"
	p.status.QRVersion++
	p.qr, p.expires = token.URL(), token.Expires()
	return nil
}

func (p *pairing) waitPassword(ctx context.Context, warning string) (string, error) {
	p.mu.Lock()
	p.status = pairingStatus{State: "PasswordRequired", Error: warning}
	p.qr = ""
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case password := <-p.passwords:
		return password, nil
	}
}

func (p *pairing) submitPassword(password string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.status.State != "PasswordRequired" {
		return false
	}
	select {
	case p.passwords <- password:
		p.status = pairingStatus{State: "Verifying"}
		return true
	default:
		return false
	}
}

func (p *pairing) awaitConfirmation(ctx context.Context, user *tg.User) (pairingConfirmation, error) {
	name := strings.TrimSpace(user.FirstName + " " + user.LastName)
	if user.Username != "" {
		name = strings.TrimSpace(name + " @" + user.Username)
	}
	if name == "" {
		name = fmt.Sprintf("Telegram account %d", user.ID)
	}
	p.mu.Lock()
	p.status = pairingStatus{State: "Ready", Account: name}
	p.qr = ""
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return pairingConfirmation{}, ctx.Err()
	case confirmation := <-p.confirm:
		return confirmation, confirmation.ctx.Err()
	}
}

func (p *pairing) confirmAccount(ctx context.Context) error {
	p.mu.Lock()
	switch p.status.State {
	case "Connected":
		p.mu.Unlock()
		return nil
	case "Ready":
		p.status.State = "Verifying"
		p.confirm <- pairingConfirmation{ctx: ctx}
	case "Verifying":
	default:
		p.mu.Unlock()
		return errors.New("Telegram pairing is not ready to confirm")
	}
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		status, _ := p.snapshot()
		if status.State != "Connected" {
			return errors.New(status.Error)
		}
		return nil
	}
}

func (p *pairing) finish(status pairingStatus) {
	p.mu.Lock()
	p.status = status
	p.qr = ""
	// Drop an unconsumed password on cancellation.
	select {
	case <-p.passwords:
	default:
	}
	p.mu.Unlock()
}

var errFirstQR = errors.New("Telegram did not return a QR code within 20 seconds. Check your network or proxy and try again.")

func firstQRTimeout(ctx context.Context) (context.Context, func() bool, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(20*time.Second, func() { cancel(errFirstQR) })
	return ctx, timer.Stop, func() { timer.Stop(); cancel(nil) }
}

func (m *manager) runPairing(ctx context.Context, id, reconnect string, p *pairing) {
	defer close(p.done)
	defer p.cancel()

	ctx, stopTimeout, cleanup := firstQRTimeout(ctx)
	defer cleanup()
	dispatcher := tg.NewUpdateDispatcher()
	loggedIn := qrlogin.OnLoginToken(dispatcher)
	memory := &session.StorageMemory{}
	client := telegram.NewClient(m.appID, m.appHash, telegram.Options{
		Resolver:       telegramResolver(),
		SessionStorage: memory,
		UpdateHandler:  dispatcher,
		Device:         telegram.DeviceConfig{DeviceModel: "Ekken"},
	})
	// Once authorized, leave the transport alive for a bounded logout on cancellation.
	pairingCtx := ctx
	transport, closeTransport := context.WithCancel(context.WithoutCancel(ctx))
	defer closeTransport()
	stopCancel := context.AfterFunc(ctx, closeTransport)
	defer stopCancel()
	err := client.Run(transport, func(ctx context.Context) error {
		login := qrlogin.NewQR(client.API(), m.appID, m.appHash, qrlogin.Options{
			Migrate: client.MigrateTo,
			Password: func(ctx context.Context) (string, error) {
				return p.waitPassword(ctx, "")
			},
		})
		authorization, err := login.Auth(ctx, loggedIn, func(ctx context.Context, token qrlogin.Token) error {
			stopTimeout()
			return p.showQR(ctx, token)
		})
		for errors.Is(err, auth.ErrPasswordInvalid) {
			password, waitErr := p.waitPassword(ctx, "Incorrect Telegram password. Try again.")
			if waitErr != nil {
				return waitErr
			}
			authorization, err = client.Auth().Password(ctx, password)
		}
		if err != nil {
			return err
		}
		stopCancel()
		confirmed := false
		defer func() {
			if !confirmed {
				logoutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				_, _ = client.API().AuthLogOut(logoutCtx)
			}
		}()
		user, ok := authorization.User.(*tg.User)
		if !ok || user.Bot {
			return errors.New("Telegram user account required")
		}
		data, err := memory.LoadSession(ctx)
		if err != nil {
			return err
		}
		defer clear(data)
		waitCtx, stopWait := context.WithCancel(ctx)
		defer stopWait()
		stopPairingWatch := context.AfterFunc(pairingCtx, stopWait)
		defer stopPairingWatch()
		confirmation, err := p.awaitConfirmation(waitCtx, user)
		if err == nil {
			saveCtx, cancel := context.WithCancel(confirmation.ctx)
			stop := context.AfterFunc(waitCtx, cancel)
			err = m.saveSession(saveCtx, id, reconnect, user.ID, data)
			stop()
			cancel()
		}
		confirmed = err == nil
		return err
	})
	p.finishPairing(ctx, err)
}

// Run can return nil when cancellation occurs before the login callback starts.
func (p *pairing) finishPairing(ctx context.Context, err error) {
	if err == nil && ctx.Err() == nil {
		p.finish(pairingStatus{State: "Connected"})
		return
	}
	message := "Telegram pairing failed. Start a new session and try again."
	switch {
	case errors.Is(context.Cause(ctx), errFirstQR):
		message = errFirstQR.Error()
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		message = "Telegram pairing expired. Start a new session."
	case errors.Is(err, errAccountConnected), errors.Is(err, errDifferentAccount):
		message = err.Error()
	case tgerr.Is(err, "API_ID_INVALID", "API_ID_PUBLISHED_FLOOD"):
		message = "Telegram rejected the configured app credentials."
	}
	p.finish(pairingStatus{State: "Failed", Error: message})
}

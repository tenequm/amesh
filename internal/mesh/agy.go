package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
	"github.com/tenequm/amesh/internal/state"
)

const (
	agyWakeText    = "[amesh] A message from another agent is waiting. It is shown next to this notice."
	agyWakeTimeout = 5 * time.Second
	// A hook normally takes a held message within one model call; after this long the session is stuck, idle or was interrupted.
	agyWakeRetry = 30 * time.Second
)

type agyWake struct {
	at     time.Time
	failed bool
}

// holdAgy keeps a message until the session's next hook takes it, and wakes the session when it is idle.
func (b *Backend) holdAgy(ctx context.Context, s registry.Session, id, content string) (bool, error) {
	return b.holdAgyDelivery(ctx, s, relay.Delivery{ID: id}, content)
}

func (b *Backend) holdAgyDelivery(ctx context.Context, s registry.Session, d relay.Delivery, content string) (bool, error) {
	key, id := s.MeshKey(), d.ID
	if s.LaunchSession != "" {
		// Keep the full delivery until a hook or stdin takes it, so a close can still report it dropped.
		b.mu.Lock()
		defer b.mu.Unlock()
		a, ok := b.agentLocked(key)
		if !ok || !a.open() {
			return false, os.ErrNotExist
		}
		return b.holdAgentLocked(a, d)
	}
	if err := b.store.Hold(key, state.Held{ID: id, Text: content, At: time.Now().UnixNano(), Expires: time.Now().Add(relay.Retention).UnixNano()}); err != nil {
		return false, err
	}
	// The Stop hook reports idle before its last look for messages, so reading the status after the write misses no turn end.
	current, live, err := b.targetSession(ctx, key)
	if err == nil && !live {
		if dropped, e := b.store.DropHeld(key, id); dropped || e != nil {
			return false, errors.Join(os.ErrNotExist, e)
		}
		return false, nil
	}
	if err != nil || status(current) != contract.PeerStatusIdle {
		return true, nil
	}
	return !b.wakeAgy(ctx, current), nil
}

// wakeAgy reports whether agy accepted a wake sent now. The text carries no message, because this agy command is
// internal and may change, while the hooks that deliver the message are documented.
func (b *Backend) wakeAgy(ctx context.Context, s registry.Session) bool {
	key := s.MeshKey()
	since, held := b.store.HeldSince()[key]
	b.mu.Lock()
	last := b.agyWakes[key]
	// One wake delivers every held message, and a wake that delivers none still costs a model turn.
	// So a busy session gets one, and the retries of an idle one back off.
	once := status(s) != contract.PeerStatusIdle && !last.failed
	if !held || last.at.After(since) && (once || time.Since(last.at) < max(agyWakeRetry, last.at.Sub(since))) {
		b.mu.Unlock()
		return false
	}
	now := time.Now()
	b.agyWakes[key] = agyWake{at: now}
	b.mu.Unlock()
	err := b.sendAgyWake(ctx, s)
	if err != nil && ctx.Err() == nil {
		slog.Warn("agy session not woken; its next turn delivers the message", "session", key, "error", err)
		b.mu.Lock()
		b.agyWakes[key] = agyWake{at: now, failed: true}
		b.mu.Unlock()
	}
	return err == nil
}

func (b *Backend) sendAgyWake(ctx context.Context, s registry.Session) error {
	ctx, cancel := context.WithTimeout(ctx, agyWakeTimeout)
	defer cancel()
	address, token, err := registry.AgyServer(ctx, s)
	if err != nil {
		return err
	}
	if len(b.store.Held(s.MeshKey())) == 0 {
		// A hook took the messages during the lookup, so a wake would only cost an empty turn.
		return nil
	}
	cmd := exec.CommandContext(ctx, s.AgyExe, "agentapi", "send-message", "--title=amesh", s.SessionID, agyWakeText) // #nosec G204 -- the executable of the session's own process and a parsed UUID.
	cmd.Env = append(cmd.Environ(), "ANTIGRAVITY_LS_ADDRESS="+address, "ANTIGRAVITY_CSRF_TOKEN="+token)
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	var result struct {
		Error    string `json:"error"`
		Response struct {
			SendMessage struct {
				Recipient string `json:"recipientId"`
			} `json:"sendMessage"`
		} `json:"response"`
	}
	parseErr := json.Unmarshal(out, &result)
	switch {
	case result.Error != "":
		return fmt.Errorf("agy agentapi: %s", strings.ReplaceAll(result.Error, token, "<token>"))
	case err != nil && !errors.Is(err, exec.ErrWaitDelay):
		return fmt.Errorf("agy agentapi: %w", err)
	case parseErr != nil || result.Response.SendMessage.Recipient != s.SessionID:
		return errors.New("agy agentapi: unrecognized answer")
	}
	return nil
}

// wakeHeldAgy covers a turn that ended without a Stop hook, a failed wake and a daemon restart.
func (b *Backend) wakeHeldAgy(ctx context.Context) {
	expired, err := b.store.ExpireHeld()
	if err != nil {
		slog.Warn("expired agy messages not removed", "error", err)
	}
	for _, id := range expired {
		slog.Warn("agy message expired before its session took a turn", "id", id)
	}
	for key, since := range b.store.HeldSince() {
		if time.Since(since) < agyWakeRetry {
			continue
		}
		if s, live, e := b.targetSession(ctx, key); e == nil && live && s.Agy && s.LaunchSession == "" {
			// A hung agy command must not hold up every other session's presence.
			b.wakes.Go(func() { b.wakeAgy(ctx, s) })
		}
	}
}

// DeliverHeld removes the messages only after write succeeds, so a crash repeats a message instead of losing it.
func (b *Backend) DeliverHeld(s registry.Session, write func([]string) error) error {
	if b.store == nil || !b.eligible(s) {
		return os.ErrNotExist
	}
	b.mu.Lock()
	a, managed := b.agyProcessLocked(s.Key)
	if managed {
		if !a.open() || !a.Turn || s.SessionID != a.Session.SessionID {
			b.mu.Unlock()
			return nil
		}
		s = a.Session
	} else if s.LaunchSession != "" {
		b.mu.Unlock()
		return nil
	}
	key := s.MeshKey()
	taken := b.delivering[key]
	b.delivering[key] = true
	b.mu.Unlock()
	if taken {
		return nil
	}
	defer func() {
		b.mu.Lock()
		delete(b.delivering, key)
		b.mu.Unlock()
	}()
	if managed {
		var texts []string
		for _, d := range a.Held[a.Taken:] {
			text, err := d.ThreadText()
			if err != nil {
				return err
			}
			texts = append(texts, text)
		}
		if len(texts) == 0 {
			return nil
		}
		if err := write(texts); err != nil {
			return err
		}
		return b.update(a.ID, func(v *launch) { v.Taken += len(texts) })
	}
	held := b.store.Held(key)
	if len(held) == 0 {
		return nil
	}
	texts, ids := make([]string, len(held)), make([]string, len(held))
	for i, m := range held {
		texts[i], ids[i] = m.Text, m.ID
	}
	if err := write(texts); err != nil {
		return err
	}
	b.mu.Lock()
	delete(b.agyWakes, key)
	b.mu.Unlock()
	_, err := b.store.DropHeld(key, ids...)
	return err
}

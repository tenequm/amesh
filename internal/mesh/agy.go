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

// holdAgy keeps a message until the session's next hook takes it, and wakes the session when it is idle.
func (b *Backend) holdAgy(ctx context.Context, s registry.Session, id, content string) (bool, error) {
	key := s.MeshKey()
	if err := b.store.Hold(key, state.Held{ID: id, Text: content, At: time.Now().UnixNano(), Expires: time.Now().Add(relay.Retention).UnixNano()}); err != nil {
		return false, err
	}
	// The Stop hook reports idle before it looks for messages, so reading the status after the write misses no turn end.
	current, live, err := b.targetSession(ctx, key)
	if err != nil || !live || current.Status != "idle" {
		return true, nil //nolint:nilerr // The message is stored, so the next hook or wake pass delivers it.
	}
	return !b.wakeAgy(ctx, current), nil
}

// wakeAgy reports whether agy accepted a wake sent now. The text carries no message, because this agy command is
// internal and may change, while the hooks that deliver the message are documented.
func (b *Backend) wakeAgy(ctx context.Context, s registry.Session) bool {
	key := s.MeshKey()
	b.mu.Lock()
	since, held := b.store.HeldSince()[key]
	last := b.agyWakes[key]
	// One wake delivers every held message, and a wake that delivers none still costs a model turn.
	// So a busy session gets one, and the retries of an idle one back off.
	if !held || last.After(since) && (s.Status != "idle" || time.Since(last) < max(agyWakeRetry, last.Sub(since))) {
		b.mu.Unlock()
		return false
	}
	b.agyWakes[key] = time.Now()
	b.mu.Unlock()
	err := sendAgyWake(ctx, s)
	if err != nil && ctx.Err() == nil {
		slog.Warn("agy session not woken; its next turn delivers the message", "session", key, "error", err)
	}
	return err == nil
}

func sendAgyWake(ctx context.Context, s registry.Session) error {
	address, token, err := registry.AgyServer(s)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, agyWakeTimeout)
	defer cancel()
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
	case err != nil:
		return fmt.Errorf("agy agentapi: %w", err)
	case parseErr != nil || result.Response.SendMessage.Recipient != s.SessionID:
		return errors.New("agy agentapi: unrecognized answer")
	}
	return nil
}

// wakeHeldAgy covers a turn that ended without a Stop hook, a failed wake and a daemon restart.
func (b *Backend) wakeHeldAgy(ctx context.Context) {
	for key, since := range b.store.HeldSince() {
		if time.Since(since) < agyWakeRetry {
			continue
		}
		if s, live, err := b.targetSession(ctx, key); err == nil && live && s.Agy {
			b.wakeAgy(ctx, s)
		}
	}
}

// DeliverHeld passes the messages waiting for an agy session to write, and keeps them when it fails.
func (b *Backend) DeliverHeld(s registry.Session, write func([]string) error) error {
	if b.store == nil || !b.eligible(s) {
		return os.ErrNotExist
	}
	key := s.MeshKey()
	held, err := b.store.TakeHeld(key)
	if err != nil || len(held) == 0 {
		return err
	}
	texts := make([]string, len(held))
	for i, m := range held {
		texts[i] = m.Text
	}
	if err = write(texts); err != nil {
		return errors.Join(err, b.store.PutBack(key, held))
	}
	b.mu.Lock()
	delete(b.agyWakes, key)
	b.mu.Unlock()
	return nil
}

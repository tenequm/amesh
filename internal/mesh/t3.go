package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/tenequm/amesh/internal/codex"
	"github.com/tenequm/amesh/internal/registry"
)

var errT3Pending = errors.New("T3 thread is waiting on its user")

// A send can answer a pending question with the peer's message.
func (b *Backend) checkT3(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.cfg.T3Bin, "thread", "show", id, "--messages", "0", "--json") // #nosec G204 G702 -- same configured CLI and validated id as send.
	var stderr headBuffer
	cmd.Stderr = &stderr
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	// As for send, ErrWaitDelay follows a zero exit status, and the output is checked below.
	if err != nil && !errors.Is(err, exec.ErrWaitDelay) {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return t3Error("show", err, stderr.String())
	}
	var result struct {
		Thread struct {
			PendingRequestCount int `json:"pendingRequestCount"`
		} `json:"thread"`
	}
	if err = json.Unmarshal(out, &result); err != nil {
		return t3Error("show", err, stderr.String())
	}
	if result.Thread.PendingRequestCount > 0 {
		return errT3Pending
	}
	return nil
}

func (b *Backend) queueT3(ctx context.Context, id, text string) error {
	if !registry.ValidT3ThreadID(id) {
		return errors.New("invalid T3 thread id")
	}
	if err := b.checkT3(ctx, id); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.cfg.T3Bin, "thread", "send", id, "-") // #nosec G204 G702 -- the daemon selects the executable. The validated thread id is one argument and content stays on stdin.
	cmd.Stdin = strings.NewReader(text)
	var stderr headBuffer
	cmd.Stderr = &stderr
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		return t3Error("send", err, "")
	}
	err := cmd.Wait()
	exit, exited := errors.AsType[*exec.ExitError](err)
	switch {
	case err == nil || errors.Is(err, exec.ErrWaitDelay):
		// ErrWaitDelay follows a zero exit status, so the turn was queued; a child of the CLI kept stderr open.
		return nil
	case ctx.Err() != nil:
		return fmt.Errorf("t3 thread send timed out: %w", errors.Join(codex.ErrUnconfirmed, ctx.Err()))
	case exited && !exit.Exited():
		// A signal ended the CLI before it reported whether T3 Code queued the turn.
		return fmt.Errorf("t3 thread send: %w", errors.Join(codex.ErrUnconfirmed, err))
	}
	return t3Error("send", err, stderr.String())
}

func t3Error(action string, err error, stderr string) error {
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, exec.ErrNotFound) {
		return errors.New("T3 CLI not found. Set AMESH_T3_BIN or -t3-bin")
	}
	if cause, _, _ := strings.Cut(strings.TrimSpace(stderr), "\n"); cause != "" {
		return fmt.Errorf("t3 thread %s: %w: %s", action, err, cause)
	}
	return fmt.Errorf("t3 thread %s: %w", action, err)
}

// headBuffer keeps the start of the CLI's stderr, where its error line is.
type headBuffer struct{ strings.Builder }

func (h *headBuffer) Write(p []byte) (int, error) {
	if room := 1024 - h.Len(); room > 0 {
		h.Builder.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

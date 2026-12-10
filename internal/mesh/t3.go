package mesh

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/tenequm/amesh/internal/codex"
	"github.com/tenequm/amesh/internal/registry"
)

func (b *Backend) queueT3(ctx context.Context, id, text string) error {
	if !registry.ValidT3ThreadID(id) {
		return errors.New("invalid T3 thread id")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.cfg.T3Bin, "thread", "send", id, "-") // #nosec G204 G702 -- the daemon selects the executable. The validated thread id is one argument and content stays on stdin.
	cmd.Stdin = strings.NewReader(text)
	var stderr headBuffer
	cmd.Stderr = &stderr
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, exec.ErrNotFound) {
			return errors.New("T3 CLI not found. Set AMESH_T3_BIN or -t3-bin")
		}
		return fmt.Errorf("start T3 CLI: %w", err)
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
	if cause, _, _ := strings.Cut(strings.TrimSpace(stderr.String()), "\n"); cause != "" {
		return fmt.Errorf("t3 thread send: %w: %s", err, cause)
	}
	return fmt.Errorf("t3 thread send: %w", err)
}

// headBuffer keeps the start of the CLI's stderr, where its error line is.
type headBuffer struct{ strings.Builder }

func (h *headBuffer) Write(p []byte) (int, error) {
	if room := 1024 - h.Len(); room > 0 {
		h.Builder.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

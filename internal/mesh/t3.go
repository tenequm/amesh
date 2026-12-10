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
)

func (b *Backend) queueT3(ctx context.Context, id, text string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.cfg.T3Bin, "thread", "send", id, "-") // #nosec G204 G702 -- the daemon selects the executable. The validated thread id is one argument and content stays on stdin.
	cmd.Stdin = strings.NewReader(text)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, exec.ErrNotFound) {
			return errors.New("T3 CLI not found. Set AMESH_T3_BIN or -t3-bin")
		}
		return fmt.Errorf("start T3 CLI: %w", err)
	}
	if err := cmd.Wait(); err != nil {
		if ctx.Err() != nil {
			return errors.Join(codex.ErrUnconfirmed, ctx.Err())
		}
		if cause, _, _ := strings.Cut(strings.TrimSpace(stderr.String()), "\n"); cause != "" {
			return fmt.Errorf("t3 thread send: %w: %s", err, cause)
		}
		return fmt.Errorf("t3 thread send: %w", err)
	}
	return nil
}

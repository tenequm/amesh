package control

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/tenequm/amesh/internal/registry"
)

type (
	origin struct {
		Kind string `json:"kind"`
	}
	promptRow struct {
		Type      string    `json:"type"`
		SessionID string    `json:"sessionId"`
		PromptID  string    `json:"promptId"`
		Timestamp time.Time `json:"timestamp"`
		Origin    origin    `json:"origin"`
		Message   struct {
			Content json.RawMessage `json:"content"`
		} `json:"message"`
		Attachment struct {
			Type   string `json:"type"`
			Prompt string `json:"prompt"`
			Origin origin `json:"origin"`
		} `json:"attachment"`
	}
)

type pendingTurn struct{ cancel context.CancelFunc }

func (d *daemon) scheduleTurn(s registry.Session, h hookInput, received time.Time, awaitMember bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if old := d.turns[s.Key]; old != nil {
		old.cancel()
		delete(d.turns, s.Key)
	}
	if h.Transcript == "" {
		return
	}
	projects := filepath.Join(s.ConfigDir, "projects")
	rel, err := filepath.Rel(projects, h.Transcript)
	if err != nil || !filepath.IsLocal(rel) || filepath.Base(rel) != s.SessionID+".jsonl" || len(strings.Split(rel, string(filepath.Separator))) != 2 {
		return
	}
	root, err := os.OpenRoot(s.ConfigDir)
	if err != nil {
		return
	}
	file := filepath.Join("projects", rel)
	var offset int64
	info, err := root.Stat(file)
	if err == nil && info.Mode().IsRegular() {
		offset = info.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		_ = root.Close()
		return
	}
	ctx, cancel := context.WithTimeout(d.ctx, 30*time.Second)
	pending := &pendingTurn{cancel}
	if d.turns == nil {
		d.turns = make(map[registry.Key]*pendingTurn)
	}
	d.turns[s.Key] = pending
	d.work.Go(func() {
		defer root.Close()
		defer cancel()
		defer func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.turns[s.Key] == pending {
				delete(d.turns, s.Key)
			}
		}()
		d.confirmTurn(ctx, root, file, offset, s, h, received, awaitMember)
	})
}

func (d *daemon) confirmTurn(ctx context.Context, root *os.Root, file string, offset int64, s registry.Session, h hookInput, received time.Time, awaitMember bool) {
	confirmed := false
	for ctx.Err() == nil {
		current, e := d.registry.Resolve(ctx, s.PID)
		if e != nil || current.Key != s.Key || current.SessionID != s.SessionID || d.meshExcluded(current) {
			return
		}
		member := d.mesh.IsMember(current.Key)
		if !member && !awaitMember {
			return
		}
		if member {
			awaitMember = false
		}
		if !confirmed {
			next, matched, err := scanTranscript(root, file, offset, s.SessionID, h, received)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return
			}
			offset = next
			if matched != nil && !humanOrigin(*matched, current, *h.Prompt) {
				return
			}
			if matched != nil && matched.Kind == "" {
				// A Claude session started inside a T3 thread inherits its entrypoint, but an agent drives it.
				if nested, e := d.registry.Nested(ctx, current.PID); e != nil || nested {
					return
				}
			}
			confirmed = matched != nil
		}
		if confirmed && member && ctx.Err() == nil {
			if err := d.mesh.HumanTurn(ctx, current); err != nil && d.ctx.Err() == nil {
				slog.Warn("human turn report failed", "error", err)
			}
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// humanOrigin trusts an unattributed prompt only from T3 Code, which writes its user's prompts with no origin;
// SDK lanes driven by other agents write the same, so they still need an explicit human origin. T3 Code
// prefixes a prompt another thread, a scheduled task or its tools sent with a "[T3 Code: " sender note.
func humanOrigin(o origin, s registry.Session, prompt string) bool {
	return o.Kind == "human" || (o.Kind == "" && s.Entrypoint == registry.T3Entrypoint && !t3SenderNoted(prompt))
}

const t3SenderNote = "[T3 Code: "

// T3 Code's ultrathink effort puts "Ultrathink:\n" before the note, and a context handoff puts the history
// before "\n\nUser message:\n" and the note.
func t3SenderNoted(prompt string) bool {
	prompt = strings.TrimPrefix(prompt, "Ultrathink:\n")
	return strings.HasPrefix(prompt, t3SenderNote) || strings.Contains(prompt, "\n\nUser message:\n"+t3SenderNote)
}

// Consume complete JSONL records only. Claude can append the rest of a row between polls.
func scanTranscript(root *os.Root, rel string, offset int64, id string, h hookInput, after time.Time) (int64, *origin, error) {
	f, err := root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return offset, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return offset, nil, err
	}
	if !info.Mode().IsRegular() {
		return offset, nil, errors.New("invalid transcript file")
	}
	if offset > info.Size() {
		return offset, nil, errors.New("transcript truncated")
	}
	if _, err = f.Seek(offset, io.SeekStart); err != nil {
		return offset, nil, err
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 32*1024), 16<<20)
	scanner.Split(func(b []byte, _ bool) (int, []byte, error) {
		if i := bytes.IndexByte(b, '\n'); i >= 0 {
			return i + 1, b[:i+1], nil
		}
		return 0, nil, nil
	})
	for scanner.Scan() {
		line := scanner.Bytes()
		offset += int64(len(line))
		var row promptRow
		if json.Unmarshal(line, &row) != nil || row.SessionID != id {
			continue
		}
		if h.PromptID != "" && row.PromptID != "" {
			if row.PromptID != h.PromptID {
				continue
			}
		} else if row.Timestamp.Before(after) {
			continue
		}
		switch row.Type {
		case "user":
			if promptMatches(row.Message.Content, *h.Prompt) {
				return offset, &row.Origin, nil
			}
		case "attachment":
			if row.Attachment.Type == "queued_command" && row.Attachment.Prompt == *h.Prompt {
				return offset, &row.Attachment.Origin, nil
			}
		}
	}
	return offset, nil, scanner.Err()
}

func promptMatches(raw json.RawMessage, prompt string) bool {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text == prompt
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return false
	}
	for _, block := range blocks {
		if block.Type == "text" && block.Text == prompt {
			return true
		}
	}
	return false
}

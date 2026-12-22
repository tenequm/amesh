package mesh

import (
	"context"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/registry"
)

func answerText(text string, tasks bool, limit int64) string {
	if strings.TrimSpace(text) == "" {
		return ""
	}
	if strings.HasPrefix(strings.TrimSpace(text), "/") {
		text = "> " + text
	}
	if tasks {
		text += "\n[amesh: background work is still running]"
	}
	if int64(len(text)) <= limit {
		return text
	}
	const suffix = "\n[cut by amesh: the full answer is in the agent's conversation]"
	n := max(0, limit-int64(len(suffix)))
	for n > 0 && !utf8.RuneStart(text[n]) {
		n--
	}
	return (text[:n] + suffix)[:min(limit, n+int64(len(suffix)))]
}

func (b *Backend) AgentStop(ctx context.Context, s registry.Session, text string, tasks, failure bool) error {
	s = b.boundSession(s)
	a, ok := b.agent(s.MeshKey())
	if !ok || s.LaunchSession == "" || a.Session.Key != s.Key || !a.active() || a.State == "closing" {
		return nil
	}
	if failure {
		text = a.Name + " stopped: " + text
	}
	conn, _ := b.client.Connection()
	text = answerText(text, tasks, conn.Limits.MaxTextBytes)
	if a.Notice && !a.Turn {
		text = ""
	}
	if text != "" {
		id := uuid.NewString()
		if a.Local != "" {
			if target, live := b.member(a.Local); live {
				if s.SocketPath == "" {
					s.SocketPath = a.Socket
				}
				if _, err := b.sendLocalID(ctx, s, target, a.Address, text, defaultHopLimit, id); err != nil {
					return err
				}
			}
		} else {
			if err := b.update(a.ID, func(v *launch) {
				ids := maps.Clone(v.Answers)
				if ids == nil {
					ids = map[string]int64{}
				}
				now := time.Now()
				maps.DeleteFunc(ids, func(_ string, at int64) bool { return now.Sub(time.UnixMilli(at)) > 25*time.Hour })
				ids[id] = now.UnixMilli()
				v.Answers = ids
			}); err != nil {
				return err
			}
			req := contract.SendRequest{ID: id, From: contract.SendRequestFrom{Session: s.MeshKey()}, To: contract.SendRequestTo{Endpoint: &a.Launcher.ID}, Origin: "unknown", HopChain: []string{}, Text: text, FromMode: optional(s.FromMode), FailureNotice: failure}
			if err := b.client.QueueAnswer(req, a.Launcher); err != nil {
				return err
			}
		}
	}
	return b.update(a.ID, func(v *launch) { v.Turn = false; v.Notice = false; v.Gone = time.Time{} })
}

func (b *Backend) recoverTurn(ctx context.Context, id string) error {
	b.mu.Lock()
	a := b.agents[id]
	recovered := b.recovered[id]
	delete(b.recovered, id)
	b.mu.Unlock()
	if !a.Turn {
		return nil
	}
	if recovered {
		return b.AgentStop(ctx, a.Session, a.Name+" finished a turn while amesh was down. Ask it for the answer.", false, false)
	}
	if a.State != "idle" {
		return nil
	}
	if a.Gone.IsZero() {
		return b.update(id, func(v *launch) { v.Gone = time.Now() })
	}
	if time.Since(a.Gone) < 60*time.Second {
		return nil
	}
	return b.AgentStop(ctx, a.Session, "process exited mid-turn", false, true)
}

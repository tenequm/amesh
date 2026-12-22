package mesh

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/registry"
)

// hookRetry is how long amesh hook repeats a turn's end while the daemon is down.
const hookRetry = 30 * time.Second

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

func (a *launch) rememberAnswer(id string) {
	ids := maps.Clone(a.Answers)
	if ids == nil {
		ids = map[string]int64{}
	}
	now := time.Now()
	maps.DeleteFunc(ids, func(_ string, at int64) bool { return now.Sub(time.UnixMilli(at)) > 25*time.Hour })
	ids[id] = now.UnixMilli()
	a.Answers = ids
}

// AgentStop takes a turn's end. A repeated call with the same id sends its answer once.
func (b *Backend) AgentStop(ctx context.Context, id string, s registry.Session, text string, tasks, failure bool) error {
	s = b.boundSession(s)
	a, ok := b.agent(s.MeshKey())
	if !ok || a.threaded() || s.LaunchSession == "" || a.Session.Key != s.Key || !a.open() {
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
	var replies []agentReply
	if text != "" {
		if a.Local != "" {
			replies = []agentReply{{ID: id, Text: text, FromMode: s.FromMode}}
		} else {
			if err := b.update(a.ID, func(v *launch) {
				v.rememberAnswer(id)
			}); err != nil {
				return err
			}
			req := contract.SendRequest{ID: id, From: contract.SendRequestFrom{Session: s.MeshKey()}, To: contract.SendRequestTo{Endpoint: &a.Launcher.ID}, Origin: "unknown", HopChain: []string{}, Text: text, FromMode: optional(s.FromMode), FailureNotice: failure}
			if err := b.client.QueueAnswer(req, a.Launcher); err != nil {
				return err
			}
		}
	}
	// The launcher's inbox can pace a write for longer than the hook waits, so the answer is stored with the end of the turn and written afterwards.
	b.mu.Lock()
	defer b.mu.Unlock()
	a, ok = b.agents[a.ID]
	if !ok {
		return nil
	}
	a.Turn, a.Queued, a.Notice, a.Gone = a.Queued, false, false, time.Time{}
	delete(b.settled, a.ID)
	if !slices.ContainsFunc(a.Replies, func(r agentReply) bool { return r.ID == id }) {
		a.Replies = append(slices.Clone(a.Replies), replies...)
	}
	if err := b.saveLocked(a); err != nil {
		return err
	}
	if len(replies) > 0 {
		b.scheduleLocked(a.ID)
	}
	return nil
}

func (b *Backend) sendReplies(ctx context.Context, id string) error {
	for {
		a := b.record(id)
		if len(a.Replies) == 0 {
			return nil
		}
		reply := a.Replies[0]
		if a.Local == "" {
			req := contract.SendRequest{ID: reply.ID, From: contract.SendRequestFrom{Session: a.Session.MeshKey()}, To: contract.SendRequestTo{Endpoint: &a.Launcher.ID}, Origin: "unknown", HopChain: []string{}, Text: reply.Text, FailureNotice: reply.Failure}
			if err := b.client.QueueAnswer(req, a.Launcher); err != nil {
				return err
			}
		} else if target, live := b.member(a.Local); live {
			b.mu.Lock()
			delete(b.away, id)
			b.mu.Unlock()
			s := a.Session
			s.FromMode = reply.FromMode
			s.SocketPath = cmp.Or(s.SocketPath, a.Socket)
			conn, _ := b.client.Connection()
			result, err := b.sendLocalID(ctx, s, target, a.Address, reply.Text, cmp.Or(conn.Limits.HopLimit, defaultHopLimit), reply.ID)
			if err = errors.Join(err, ctx.Err()); err != nil {
				return err
			}
			if !result.Accepted {
				slog.Info("agent answer refused", "id", id, "reason", value(result.Reason))
			}
		} else if b.awaitLauncher(a) {
			return nil
		}
		if err := b.update(id, func(v *launch) { v.Replies = v.Replies[1:] }); err != nil {
			return err
		}
	}
}

func (b *Backend) recoverTurn(ctx context.Context, id string) error {
	b.mu.Lock()
	a := b.agents[id]
	settled := b.settledLocked(id)
	recovered := settled && b.recovered[id]
	if settled {
		delete(b.settled, id)
		delete(b.recovered, id)
	}
	b.mu.Unlock()
	if !a.Turn {
		return nil
	}
	if settled {
		s, live, err := b.targetSession(ctx, a.Session.MeshKey())
		if err != nil || live && status(s) != contract.PeerStatusIdle {
			return err
		}
		if err = b.update(id, func(v *launch) { v.Queued = false; v.Turn = recovered }); err != nil || !recovered {
			return err
		}
		return b.AgentStop(ctx, uuid.NewString(), a.Session, a.Name+" finished a turn while amesh was down. Ask it for the answer.", false, false)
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
	if err := b.update(id, func(v *launch) { v.Queued = false }); err != nil {
		return err
	}
	return b.AgentStop(ctx, uuid.NewString(), a.Session, "process exited mid-turn", false, true)
}

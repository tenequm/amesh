package mesh

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
	"github.com/tenequm/amesh/internal/state"
)

type launch struct {
	contract.SpawnEvent `json:"spawn"`
	Socket              string               `json:"socket,omitzero"`
	State               string               `json:"state,omitzero"`
	Folder              string               `json:"folder,omitzero"`
	Background          string               `json:"background,omitzero"`
	Local               string               `json:"local,omitzero"`
	Brief               string               `json:"brief,omitzero"`
	Address             string               `json:"address,omitzero"`
	Log                 string               `json:"log,omitzero"`
	Started             int64                `json:"started,omitzero"`
	Attempted           bool                 `json:"attempted,omitzero"`
	Turn                bool                 `json:"turn,omitzero"`
	Notice              bool                 `json:"notice,omitzero"`
	Session             registry.Session     `json:"session,omitzero"`
	Last                state.Registration   `json:"last,omitzero"`
	Gone                time.Time            `json:"gone,omitzero"`
	Ended               time.Time            `json:"ended,omitzero"`
	CloseID             string               `json:"closeID,omitzero"`
	CloseLog            string               `json:"closeLog,omitzero"`
	Kept                string               `json:"kept,omitzero"`
	Removed             bool                 `json:"removed,omitzero"`
	Held                []relay.Delivery     `json:"held,omitzero"`
	Result              contract.AgentResult `json:"result,omitzero"`
	Report              bool                 `json:"report,omitzero"`
	Answers             map[string]int64     `json:"answers,omitzero"`
}

func (a launch) active() bool {
	return a.State == "launching" || a.State == "running" || a.State == "idle" || a.State == "closing"
}
func (a launch) deadline() time.Time { return time.UnixMilli(a.Started).Add(75 * time.Second) }

func (b *Backend) agentLocked(key string) (launch, bool) {
	for _, a := range b.agents {
		if a.Session.LaunchSession != "" && a.Session.MeshKey() == key {
			return a, true
		}
	}
	return launch{}, false
}

func (b *Backend) agent(key string) (launch, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.agentLocked(key)
}

func (b *Backend) record(id string) launch {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.agents[id]
}

func (b *Backend) saveLocked(a launch) error {
	if err := b.store.PutAgent(a.ID, a); err != nil {
		return err
	}
	b.agents[a.ID] = a
	return nil
}

func (b *Backend) update(id string, change func(*launch)) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	a, ok := b.agents[id]
	if !ok {
		return errors.New("unknown agent")
	}
	change(&a)
	return b.saveLocked(a)
}

func (b *Backend) restoreAgentsLocked(live map[registry.Key]registry.Session) error {
	for id, raw := range b.store.Agents() {
		if strings.HasPrefix(id, "ask:") {
			var q asking
			if err := json.Unmarshal(raw, &q); err != nil {
				return err
			}
			b.asks[q.ID] = q
			continue
		}
		var a launch
		if err := json.Unmarshal(raw, &a); err != nil { //nolint:musttag // Embedded registry sessions and deliveries retain their internal field names on disk.
			return err
		}
		if a.State == "launching" {
			a.Attempted = true
		}
		b.agents[id] = a
		if !a.active() || a.Session.PID == 0 {
			continue
		}
		m := member{session: a.Session, last: a.Last, address: a.Address}
		if s, ok := live[m.session.Key]; ok {
			m.session = m.bindProcess(s)
		} else {
			m.markIdle()
		}
		m.hosted = b.eligible(m.session)
		key := m.session.MeshKey()
		b.members[key] = m
		if a.State != "closing" && a.State != "launching" {
			if err := b.persist(key, m); err != nil {
				return err
			}
		}
		if a.Turn && m.idleSince.IsZero() && m.session.Status == "idle" && a.State != "closing" {
			b.recovered[id] = true
		}
	}
	return nil
}

func pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(100 * time.Millisecond):
		return nil
	}
}

func (b *Backend) admitAgent(ctx context.Context, s registry.Session) (registry.Session, error) {
	s.LaunchSession = ""
	if s.Codex || s.Agy || s.T3ThreadID != "" {
		return s, nil
	}
	seat, _ := b.seat()
	if s.ConfigDir != seat {
		return s, nil
	}
	for {
		b.mu.RLock()
		pending := false
		var match launch
		for _, a := range b.agents {
			if a.State == "launching" && a.Session.LaunchSession == "" && sameFolder(a.Folder, s.CWD) {
				pending = true
			}
			if s.SessionID != "" && (a.Session.SessionID == s.SessionID || a.Session.LaunchSession == s.SessionID) || a.Session.Key == s.Key && a.Session.PID != 0 {
				match = a
				break
			}
		}
		b.mu.RUnlock()
		if match.ID != "" {
			if match.active() && match.State != "closing" {
				if match.Session.PID != 0 && match.Session.Key != s.Key && match.State != "idle" {
					if old, err := b.sessions.Resolve(ctx, match.Session.PID); err == nil && old.Key == match.Session.Key {
						return s, nil
					}
				}
				s.LaunchSession = match.Session.LaunchSession
				return s, nil
			}
			if match.State == "closing" {
				return s, errors.New("agent closing")
			}
			row, err := b.lookup(ctx, match)
			if err != nil {
				return s, err
			}
			if row.ID != "" && row.SessionID == s.SessionID && (row.PID == s.PID || row.PID == 0 && row.Status != "stopped" && row.Status != "exited") {
				_, err = b.claude(ctx, "", "stop", row.ID)
				return s, errors.Join(errors.New("agent already ended"), err)
			}
			return s, nil
		}
		if !pending {
			return s, nil
		}
		if err := pause(ctx); err != nil {
			return s, err
		}
	}
}

func (b *Backend) acceptLaunch(e contract.SpawnEvent, log, local, brief string, started int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.agents[e.ID]; ok {
		return nil
	}
	all, known := b.projects()
	folder, exists := all[e.Project]
	a := launch{SpawnEvent: e, State: "launching", Folder: folder, Log: log, Local: local, Brief: brief, Started: started}
	conn, _ := b.client.Connection()
	var reason contract.AgentReason
	var detail string
	n := 0
	for _, other := range b.agents {
		if other.active() && other.State != "idle" {
			n++
		}
	}
	switch {
	case !exists:
		reason = "unknown_project"
		detail = fmt.Sprintf("%s has no project %q. It launches agents in: %s.", b.machineName(conn), e.Project, strings.Join(known, ", "))
	case folder == "":
		reason = "not_trusted"
		detail = "Claude Code does not trust this project."
	case n >= cmp.Or(b.cfg.SpawnMax, 5):
		reason = "limit"
		detail = "This machine has reached its running agent limit."
		known = []string{}
	}
	if reason != "" {
		a.fail(reason, detail, known)
	}
	if err := b.saveLocked(a); err != nil {
		return err
	}
	b.scheduleLocked(a.ID)
	return nil
}

func (a *launch) fail(reason contract.AgentReason, message string, known []string) {
	a.State = "failed"
	a.Brief = ""
	a.Ended = time.Now()
	a.Result = contract.AgentResult{ID: a.ID, Op: "spawn", State: "failed", Reason: &reason, Message: &message, Known: known}
	a.Report = true
}

// One worker owns the CLI for an agent. The stream can append messages or mark it closing during a wake.
func (b *Backend) scheduleLocked(id string) {
	if b.jobs[id] {
		return
	}
	b.jobs[id] = true
	b.wakes.Go(func() {
		defer func() {
			b.mu.Lock()
			delete(b.jobs, id)
			b.mu.Unlock()
		}()
		if err := b.drive(b.ctx, id); err != nil && b.ctx.Err() == nil {
			slog.Warn("agent operation failed", "id", id, "error", err)
		}
	})
}

func (b *Backend) runAgents() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, a := range b.agents {
		if !a.Ended.IsZero() && time.Since(a.Ended) >= 24*time.Hour && !a.Report && !b.jobs[id] {
			if err := b.store.PutAgent(id, nil); err == nil {
				delete(b.agents, id)
			}
			continue
		}
		if a.State == "launching" || a.State == "closing" || a.Report || len(a.Held) > 0 || a.Turn && (a.State == "idle" || b.recovered[id]) {
			b.scheduleLocked(id)
		}
	}
}

func (b *Backend) drive(ctx context.Context, id string) error {
	a := b.record(id)
	if a.State == "launching" {
		err := b.startAgent(ctx, a)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && b.record(id).State == "launching" {
			a = b.record(id)
			if a.Background != "" {
				_, _ = b.claude(ctx, "", "stop", a.Background)
			}
			if err = b.update(id, func(v *launch) { v.fail("launch_failed", err.Error(), []string{}) }); err != nil {
				return err
			}
			b.mu.Lock()
			delete(b.members, a.Session.MeshKey())
			b.mu.Unlock()
		}
	}
	a = b.record(id)
	if a.State == "closing" {
		return b.closeAgent(ctx, a)
	}
	if a.Report {
		if err := b.finish(ctx, a.Log, a.Result); err != nil {
			return err
		}
		if err := b.update(id, func(v *launch) { v.Report = false }); err != nil {
			return err
		}
	}
	if a.active() {
		if err := b.recoverTurn(ctx, id); err != nil {
			return err
		}
		return b.flushAgent(ctx, id)
	}
	return nil
}

func (b *Backend) launchCLI(ctx context.Context, a launch) error {
	b.launching.Lock()
	defer b.launching.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var id string
	if a.Attempted {
		row, err := b.lookup(ctx, a)
		if err != nil {
			return err
		}
		if row.ID == "" {
			return errors.New("no matching background session after restart")
		}
		id = row.ID
	} else {
		projects, _ := b.projects()
		if projects[a.Project] != a.Folder {
			return errors.New("project is no longer trusted")
		}
		if err := b.update(a.ID, func(v *launch) { v.Attempted = true }); err != nil {
			return err
		}
		var err error
		id, err = b.background(ctx, a, nil)
		if err != nil {
			return err
		}
	}
	return b.update(a.ID, func(v *launch) { v.Background = id })
}

func (b *Backend) startAgent(ctx context.Context, a launch) error {
	ctx, cancel := context.WithDeadline(ctx, a.deadline())
	defer cancel()
	if a.Background == "" {
		if err := b.launchCLI(ctx, a); err != nil {
			return err
		}
		a = b.record(a.ID)
	}
	for a.Session.LaunchSession == "" {
		row, err := b.lookup(ctx, a)
		if err == nil && row.SessionID != "" {
			if err = b.update(a.ID, func(v *launch) { v.Session.SessionID = row.SessionID; v.Session.LaunchSession = row.SessionID }); err != nil {
				return err
			}
			break
		}
		if err = pause(ctx); err != nil {
			return err
		}
	}
	for {
		a = b.record(a.ID)
		if a.State != "launching" {
			return nil
		}
		m, ok := b.member(a.Session.MeshKey())
		if ok && m.pipes > 0 && m.address != "" {
			if a.Local != "" {
				sender, live, err := b.targetSession(ctx, a.Local)
				if err != nil || !live {
					return errors.New("launcher ended")
				}
				result, err := b.sendLocalID(ctx, sender, m, a.Launcher.Peer, a.Brief, defaultHopLimit, a.ID)
				if err != nil || !result.Accepted {
					return errors.New("brief delivery failed")
				}
			}
			return b.update(a.ID, func(v *launch) {
				if v.State != "launching" {
					return
				}
				v.Brief = ""
				v.State = "running"
				v.Result = contract.AgentResult{ID: a.ID, Op: "spawn", State: "started", Address: &m.address}
				v.Report = a.Local != ""
			})
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
}

func (b *Backend) deliverAgent(ctx context.Context, s registry.Session, d relay.Delivery, sender string) (bool, error) {
	key := s.MeshKey()
	b.mu.Lock()
	a, ok := b.agentLocked(key)
	if !ok || a.State == "closing" || !a.active() {
		b.mu.Unlock()
		if d.Log == "" {
			return false, errors.New("agent ended")
		}
		return false, b.dropAgent(ctx, d, "ended")
	}
	if sender != "" && sender == a.Local || sender == "" && a.Local == "" && d.ReplyTo == a.Launcher.ID {
		d.FromLauncher = true
		d.Message.FromName = a.Launcher.Name
	}
	if s.SocketPath == "" || len(a.Held) > 0 || b.members[key].pipes == 0 {
		if s.SocketPath == "" && a.State == "running" {
			m := b.members[key]
			if m.session.Key == s.Key {
				m.markIdle()
				b.members[key] = m
				a.Session = m.session
				a.State = "idle"
			}
		}
		if !slices.ContainsFunc(a.Held, func(h relay.Delivery) bool { return h.ID == d.ID }) {
			a.Held = append(slices.Clone(a.Held), d)
			if err := b.saveLocked(a); err != nil {
				b.mu.Unlock()
				return false, err
			}
		}
		b.scheduleLocked(a.ID)
		b.mu.Unlock()
		return true, nil
	}
	b.mu.Unlock()
	return false, b.writeAgent(ctx, a.ID, d)
}

func (b *Backend) writeAgent(ctx context.Context, id string, d relay.Delivery) error {
	prior := b.record(id)
	if err := b.update(id, func(a *launch) { a.Turn = true; a.Notice = false }); err != nil {
		return err
	}
	if err := b.relays.Write(ctx, d); err != nil {
		if !prior.Turn {
			return errors.Join(err, b.update(id, func(a *launch) { a.Turn = false }))
		}
		return err
	}
	return nil
}

func (b *Backend) dropAgent(ctx context.Context, d relay.Delivery, reason contract.DropReason) error {
	if d.Log == "" {
		return nil
	}
	return b.report(ctx, d.Log, d.ID, d.Session, "dropped", reason)
}

func (b *Backend) wakeAgent(ctx context.Context, a launch) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	row, err := b.lookup(ctx, a)
	if err != nil {
		return err
	}
	if row.SessionID == "" {
		return errors.New("agent session not found")
	}
	if err = b.update(a.ID, func(v *launch) { v.Session.SessionID = row.SessionID }); err != nil {
		return err
	}
	if row.PID == 0 || row.PID != a.Session.PID || a.Session.SocketPath == "" {
		var id string
		id, err = b.background(ctx, a, &row)
		if err != nil {
			return err
		}
		if id != a.Background {
			_, err = b.claude(ctx, "", "stop", id)
			return errors.Join(errors.New("resume started a copy"), err)
		}
	}
	for {
		if b.record(a.ID).State == "closing" {
			return nil
		}
		if m, ok := b.member(a.Session.MeshKey()); ok && m.pipes > 0 && m.session.SocketPath != "" && m.session.SessionID == row.SessionID {
			return nil
		}
		if err = pause(ctx); err != nil {
			return err
		}
	}
}

func (b *Backend) flushAgent(ctx context.Context, id string) error {
	var reason contract.DropReason
	for {
		a := b.record(id)
		if a.State == "closing" {
			return b.closeAgent(ctx, a)
		}
		if len(a.Held) == 0 {
			return nil
		}
		d := a.Held[0]
		if known, err := b.store.Contains(d.Log, d.ID); err != nil {
			return err
		} else if known {
			if err = b.update(id, func(v *launch) { v.Held = v.Held[1:] }); err != nil {
				return err
			}
			continue
		}
		m, ok := b.member(a.Session.MeshKey())
		if reason == "" && (!ok || m.session.SocketPath == "" || m.pipes == 0) {
			if err := b.wakeAgent(ctx, a); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				reason = "route_failed"
			}
			continue
		}
		if reason == "" {
			d.Inbox = m.session.SocketPath
			if err := b.writeAgent(ctx, id, d); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				reason = "route_failed"
			}
		}
		if reason != "" {
			if err := b.dropAgent(ctx, d, reason); err != nil {
				return err
			}
		}
		if err := b.update(id, func(v *launch) { v.Held = v.Held[1:] }); err != nil {
			return err
		}
	}
}

func (b *Backend) acceptStop(ctx context.Context, key, id, log string) error {
	b.mu.Lock()
	a, ok := b.agentLocked(key)
	if !ok || a.State == "failed" {
		b.mu.Unlock()
		return b.finish(ctx, log, contract.AgentResult{ID: id, Op: "stop", State: "failed", Reason: new(contract.AgentReasonStopFailed), Message: new("This session was not launched through the mesh.")})
	}
	if a.State == "closed" {
		b.mu.Unlock()
		return b.finish(ctx, log, contract.AgentResult{ID: id, Op: "stop", State: "stopped", Address: &a.Address, Kept: optional(a.Kept)})
	}
	if a.State == "closing" && a.CloseID != id {
		b.mu.Unlock()
		return b.finish(ctx, log, contract.AgentResult{ID: id, Op: "stop", State: "failed", Reason: new(contract.AgentReasonStopFailed), Message: new("This agent is already closing.")})
	}
	defer b.mu.Unlock()
	a.State = "closing"
	a.CloseID = id
	a.CloseLog = log
	if err := b.saveLocked(a); err != nil {
		return err
	}
	b.scheduleLocked(a.ID)
	return nil
}

func (b *Backend) closeAgent(ctx context.Context, a launch) error {
	key := a.Session.MeshKey()
	if !a.Removed {
		row, err := b.lookup(ctx, a)
		if err != nil {
			return err
		}
		if row.ID != "" {
			if _, err = b.claude(ctx, "", "stop", a.Background); err != nil && row.Status != "stopped" && row.Status != "exited" {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				result := contract.AgentResult{ID: a.CloseID, Op: "stop", State: "failed", Reason: new(contract.AgentReasonStopFailed), Message: new(err.Error())}
				if err = b.finish(ctx, a.CloseLog, result); err != nil {
					return err
				}
				return b.update(a.ID, func(v *launch) { v.State = "running"; v.CloseID = "" })
			}
			if _, err = b.claude(ctx, "", "rm", a.Background); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				a.Kept = cmp.Or(row.CWD, a.Session.CWD, a.Folder)
			}
		}
		if err = b.update(a.ID, func(v *launch) { v.Removed = true; v.Kept = a.Kept }); err != nil {
			return err
		}
	}
	for _, d := range a.Held {
		if err := b.dropAgent(ctx, d, "ended"); err != nil {
			return err
		}
	}
	if len(a.Held) > 0 {
		if err := b.update(a.ID, func(v *launch) { v.Held = nil }); err != nil {
			return err
		}
	}
	result := contract.AgentResult{ID: a.CloseID, Op: "stop", State: "stopped", Address: &a.Address, Kept: optional(a.Kept)}
	if a.CloseLog != "" {
		if err := b.finish(ctx, a.CloseLog, result); err != nil {
			return err
		}
	}
	b.presence.Lock()
	defer b.presence.Unlock()
	b.mu.Lock()
	m := b.members[key]
	m.hosted = false
	b.members[key] = m
	b.mu.Unlock()
	if _, halt := b.client.Connection(); !errors.Is(halt, hub.ErrNoHub) {
		count, err := b.client.Pending(key)
		if err != nil || count != 0 {
			return err
		}
		if _, err = b.client.End(ctx, key, contract.SessionEndRequest{Reason: "exited"}); err != nil {
			return err
		}
	}
	b.mu.Lock()
	b.forgetMember(key, m.session)
	b.mu.Unlock()
	if err := b.update(a.ID, func(v *launch) {
		v.State = "closed"
		v.Ended = time.Now()
		v.Turn = false
		v.Result = result
		v.Report = v.CloseLog == ""
		v.Log = v.CloseLog
	}); err != nil {
		return err
	}
	if a.CloseLog == "" {
		if err := b.finish(ctx, "", result); err != nil {
			return err
		}
		return b.update(a.ID, func(v *launch) { v.Report = false })
	}
	return nil
}

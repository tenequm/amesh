package mesh

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/tenequm/amesh/internal/codex"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
	"github.com/tenequm/amesh/internal/state"
)

// An agentReply stays in the record until handed to the local inbox or the hub outbox.
type agentReply struct {
	ID       string `json:"id"`
	Text     string `json:"text"`
	FromMode string `json:"fromMode,omitzero"`
	Failure  bool   `json:"failure,omitzero"`
}

type agentDriver interface {
	startAndFind(context.Context, launch) error
	stopFailedLaunch(context.Context, string) error
	recoverTurn(context.Context, string) error
	writeAgent(context.Context, string, relay.Delivery) error
	stop(context.Context, launch) (string, error)
}

func (b *Backend) driver(a launch) agentDriver {
	if a.agy() {
		return agyAgent{b}
	}
	if a.codex() {
		return codexAgent{b, b.app(a)}
	}
	return b
}

type threadRecord struct {
	Codex *launch `json:"codex,omitempty"`
	Agy   *launch `json:"agy,omitempty"`
}

type launch struct {
	AgyRun *agyRun `json:"agyRun,omitzero"`
	// What earlier turns left running, by process group, so that a close ends it too.
	AgyLeft        map[int][]registry.Key `json:"agyLeft,omitempty"`
	Taken          int                    `json:"taken,omitzero"` // Prefix of Held already taken by agy, awaiting delivery reports.
	Loaded         bool                   `json:"loaded,omitzero"`
	ArchivePending bool                   `json:"archivePending,omitzero"`
	LastTurn       string                 `json:"lastTurn,omitzero"`
	ActiveTurn     string                 `json:"activeTurn,omitzero"`
	Pending        string                 `json:"pending,omitzero"`
	Unseen         []submission           `json:"unseen,omitzero"`
	Resent         map[string]bool        `json:"resent,omitzero"`
	Interrupted    time.Time              `json:"interrupted,omitzero"`
	Notices        map[string]bool        `json:"notices,omitzero"`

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
	Queued              bool                 `json:"queued,omitzero"`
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
	Replies             []agentReply         `json:"replies,omitzero"`
	Result              contract.AgentResult `json:"result,omitzero"`
	Report              bool                 `json:"report,omitzero"`
	Answers             map[string]int64     `json:"answers,omitzero"`
}

func (a launch) agy() bool      { return value(a.Client) == "agy" }
func (a launch) threaded() bool { return a.codex() || a.agy() }
func (a launch) codex() bool    { return value(a.Client) == "codex" }

func (a launch) active() bool {
	return a.State == "launching" || a.State == "running" || a.State == "idle" || a.State == "closing"
}

func (a *launch) popHeld() {
	a.Resent = maps.Clone(a.Resent)
	delete(a.Resent, a.Held[0].ID)
	a.Held = a.Held[1:]
	if a.Taken > 0 {
		a.Taken--
	}
	a.Pending = ""
}

func (a launch) open() bool          { return a.active() && a.State != "closing" }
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
	// Older daemons must not try to resume or stop these records with the Claude CLI.
	var disk any = a
	if a.codex() {
		disk = threadRecord{Codex: &a}
	} else if a.agy() {
		disk = threadRecord{Agy: &a}
	}
	if err := b.store.PutAgent(a.ID, disk); err != nil {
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
		var wrapper threadRecord
		if err := json.Unmarshal(raw, &wrapper); err != nil { //nolint:musttag // The wrapped launch uses the same internal session and delivery fields.
			return err
		}
		if wrapper.Agy != nil {
			a = *wrapper.Agy
		}
		if wrapper.Codex != nil {
			a = *wrapper.Codex
		}
		if a.State == "launching" {
			a.Attempted = true
		}
		if !a.Interrupted.IsZero() {
			// Codex may have been down too, so it gets the whole time again.
			a.Interrupted = time.Now()
		}
		b.agents[id] = a
		if a.agy() {
			if a.active() && a.State != "launching" && !a.Removed {
				b.hostThreadLocked(a)
				if a.AgyRun != nil && b.trackAgy != nil {
					b.trackAgy(a.AgyRun.Key, a.Session.SessionID, a.Folder)
				}
			}
			continue
		}
		if a.active() && a.codex() && a.Session.SessionID != "" && !a.Removed {
			if app := b.app(a); app != nil {
				app.Manage(a.Session.SessionID)
			}
			if a.State != "launching" {
				b.hostThreadLocked(a)
			}
			continue
		}
		if a.codex() || !a.active() || a.Session.PID == 0 {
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
	b.sweepAgyFiles()
	return nil
}

const (
	memberPoll = 100 * time.Millisecond
	// Each look at Claude Code's session list starts a claude process.
	listPoll = 500 * time.Millisecond
)

func pause(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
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
		_, known := b.members[s.Key.MeshKey()]
		var match launch
		for _, a := range b.agents {
			if a.threaded() {
				continue
			}
			if a.State == "launching" && a.Session.LaunchSession == "" && !known && sameFolder(a.Folder, s.CWD) {
				pending = true
			}
			if s.SessionID != "" && (a.Session.SessionID == s.SessionID || a.Session.LaunchSession == s.SessionID) || a.Session.Key == s.Key && a.Session.PID != 0 {
				match = a
				break
			}
		}
		b.mu.RUnlock()
		if match.ID != "" {
			if match.open() {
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
			if row.ID != "" && row.PID == s.PID {
				_, err = b.claude(ctx, "", "stop", row.ID)
				return s, errors.Join(errors.New("agent already ended"), err)
			}
			return s, nil
		}
		if !pending {
			return s, nil
		}
		if err := pause(ctx, memberPoll); err != nil {
			return s, err
		}
	}
}

func (b *Backend) countsTowardLimit(a launch) bool {
	if a.agy() {
		if a.State == "launching" {
			return true
		}
		if a.AgyRun == nil {
			return false
		}
		live, err := a.AgyRun.alive()
		return live || err != nil
	}
	if a.codex() {
		app := b.app(a)
		return a.State == "launching" || a.active() && a.Loaded && !a.Removed && (app == nil || !app.Absent())
	}
	return a.active() && a.State != "idle"
}

// awaitLauncher reports that a missing launcher may still return: its pipe reconnects after amesh or Codex restarts.
func (b *Backend) awaitLauncher(a launch) bool {
	if !a.threaded() || !a.open() {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.away[a.ID].IsZero() {
		b.away[a.ID] = time.Now()
	}
	if b.launcherAwayLocked(a) {
		return true
	}
	delete(b.away, a.ID)
	slog.Warn("agent answer dropped, its launcher did not return", "id", a.ID)
	return false
}

func (b *Backend) launcherAwayLocked(a launch) bool {
	since := b.away[a.ID]
	return !since.IsZero() && time.Since(since) < launcherGrace && a.open() && !b.members[a.Local].hosted
}

func (b *Backend) hostThreadLocked(a launch) {
	s := a.Session
	s.Status = "idle"
	if a.AgyRun != nil {
		s.Status = "busy"
	}
	m := member{session: s, address: a.Address, last: a.Last, hosted: b.eligible(s)}
	if _, halt := b.client.Connection(); errors.Is(halt, hub.ErrNoHub) {
		if m.address == "" {
			m.address = b.localAddress(s)
		}
	} else if a.State == "launching" {
		m.address = ""
		m.dirty = true
	}
	b.members[s.MeshKey()] = m
	b.changed()
}

func (b *Backend) acceptLaunch(e contract.SpawnEvent, log, local, brief string, started int64) error {
	all, known := b.projects()
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.agents[e.ID]; ok {
		return nil
	}
	folder, exists := all[e.Project]
	a := launch{SpawnEvent: e, State: "launching", Folder: folder, Log: log, Local: local, Brief: brief, Started: started}
	conn, _ := b.client.Connection()
	var reason contract.AgentReason
	var detail string
	n := 0
	for _, other := range b.agents {
		if b.countsTowardLimit(other) {
			n++
		}
	}
	switch {
	case value(e.Client) == "codex" && !b.offersCodex():
		reason = "spawn_unsupported"
		detail = b.machineName(conn) + " does not launch Codex agents."
		known = []string{}
	case a.agy() && !b.offersAgy():
		reason = "spawn_unsupported"
		detail = b.machineName(conn) + " does not launch Antigravity agents."
		known = []string{}
	case e.Client != nil && !a.threaded() && *e.Client != "claude":
		reason = "spawn_unsupported"
		detail = "Unsupported agent client."
		known = []string{}
	case !exists:
		reason = "unknown_project"
		detail = fmt.Sprintf("%s has no project %q that agents can be launched in.", b.machineName(conn), e.Project)
	case folder == "":
		reason = "not_trusted"
		detail = fmt.Sprintf("Claude Code on %s does not trust %q yet. Its owner has to run claude there once and accept the trust prompt.", b.machineName(conn), e.Project)
	case n >= b.cfg.SpawnMax:
		reason = "limit"
		detail = fmt.Sprintf("%s already runs %d launched agents, its limit. Close one with stop_agent first.", b.machineName(conn), n)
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

// errWaiting holds messages until the agent's last turn is settled.
var errWaiting = errors.New("waiting for the agent's turn")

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
	b.settleTurnsLocked()
	for id, q := range b.asks {
		if b.waiting[id] == nil && time.Since(time.UnixMilli(q.At)) >= 24*time.Hour {
			b.forgetAskLocked(id)
		}
	}
	for id, a := range b.agents {
		if !a.Ended.IsZero() && time.Since(a.Ended) >= 24*time.Hour && !a.Report && !b.jobs[id] {
			if err := b.store.PutAgent(id, nil); err == nil {
				delete(b.agents, id)
				delete(b.away, id)
			}
			continue
		}
		if a.AgyRun != nil || a.ArchivePending || b.codexChanged(a) || a.State == "launching" || a.State == "closing" || a.Report || len(a.Held) > 0 || len(a.Replies) > 0 && !b.launcherAwayLocked(a) || a.Turn && (a.State == "idle" || b.settledLocked(id)) {
			b.scheduleLocked(id)
		}
	}
}

// settleTurnsLocked times how long each agent with an open turn has been idle.
func (b *Backend) settleTurnsLocked() {
	for id, a := range b.agents {
		m := b.members[a.Session.MeshKey()]
		if a.threaded() || !a.Turn || a.State != "running" || !m.idleSince.IsZero() || status(m.session) != contract.PeerStatusIdle {
			if !b.settled[id].IsZero() {
				delete(b.settled, id)
				delete(b.recovered, id)
			}
			continue
		}
		if b.settled[id].IsZero() {
			b.settled[id] = time.Now()
		}
	}
}

// settledLocked reports that no Stop hook can still bring the answer of the open turn.
func (b *Backend) settledLocked(id string) bool {
	at := b.settled[id]
	return !at.IsZero() && time.Since(at) >= hookRetry+5*time.Second
}

func (b *Backend) runAgentWork(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		b.runAgents()
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (b *Backend) drive(ctx context.Context, id string) error {
	a := b.record(id)
	startingAgy := a.agy() && a.State == "launching"
	if a.State == "launching" {
		err := b.startAgent(ctx, a)
		if errors.Is(err, errWaiting) {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && b.record(id).State == "launching" {
			if errors.Is(err, context.DeadlineExceeded) {
				err = errors.New("the session did not join the mesh in time")
			}
			stopErr := b.driver(a).stopFailedLaunch(ctx, id)
			if stopErr != nil {
				slog.Warn("failed launch was not stopped", "id", id, "error", stopErr)
			}
			if err = b.update(id, func(v *launch) {
				if v.State == "launching" {
					v.fail("launch_failed", err.Error(), []string{})
					v.ArchivePending = v.codex() && codex.Retry(stopErr)
				}
			}); err != nil {
				return err
			}
			if a = b.record(id); a.State == "failed" {
				b.mu.Lock()
				delete(b.members, a.Session.MeshKey())
				b.mu.Unlock()
			}
		}
	}
	a = b.record(id)
	// An unreadable launcher must not hold up a close. Its replies stay in the record.
	if err := b.sendReplies(ctx, id); err != nil && a.State != "closing" {
		return err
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
		if startingAgy {
			return b.flushAgent(ctx, id, false)
		}
		err := b.driver(a).recoverTurn(ctx, id)
		if errors.Is(err, errWaiting) {
			return b.sendReplies(ctx, id)
		}
		blocked := a.codex() && err != nil && !codex.Retry(err)
		if err != nil && !blocked {
			return err
		}
		if err := b.sendReplies(ctx, id); err != nil {
			return err
		}
		return b.flushAgent(ctx, id, blocked)
	}
	if a.AgyRun != nil {
		if err := b.driver(a).stopFailedLaunch(ctx, id); err != nil {
			return err
		}
	}
	if a.ArchivePending {
		err := b.driver(a).stopFailedLaunch(ctx, id)
		if codex.Retry(err) {
			return err
		}
		if saveErr := b.update(id, func(v *launch) { v.ArchivePending = false }); saveErr != nil || err != nil {
			return errors.Join(err, saveErr)
		}
	}
	return b.dropHeld(ctx, id)
}

// A command that timed out or printed no id can still have started a session.
func (b *Backend) stopFailedLaunch(ctx context.Context, id string) error {
	a := b.record(id)
	if !a.Attempted {
		return nil
	}
	var err error
	if a.Background == "" || a.Session.LaunchSession == "" {
		var row background
		if row, err = b.lookup(ctx, a); row.ID != "" {
			a.Background = row.ID
			// The session id lets admission recognise a pipe that connects before the stop takes effect.
			err = b.update(id, func(v *launch) { v.Background, v.Session.SessionID = row.ID, row.SessionID })
		}
	}
	if a.Background != "" {
		_, stopErr := b.claude(ctx, "", "stop", a.Background)
		err = errors.Join(err, stopErr)
	}
	return err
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
	if err := b.driver(a).startAndFind(ctx, a); err != nil {
		return err
	}
	for {
		a = b.record(a.ID)
		if a.State != "launching" {
			return nil
		}
		m, ok := b.member(a.Session.MeshKey())
		if a.agy() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := a.AgyRun.ready(); err != nil {
				return err
			}
		}
		if ok && (a.threaded() || m.pipes > 0) && m.address != "" {
			if a.agy() && a.Local == "" && (len(a.Held) == 0 || !a.Held[0].FromLauncher || a.Held[0].Notice) {
				return errWaiting
			}
			if a.Local != "" {
				sender, live, err := b.targetSession(ctx, a.Local)
				if err == nil && !live && a.codex() && pause(ctx, memberPoll) == nil {
					continue // Its pipe can still be reconnecting after a restart.
				}
				if err != nil || !live {
					return errors.New("launcher ended")
				}
				result, err := b.sendLocalID(ctx, sender, m, a.Launcher.Peer, a.Brief, defaultHopLimit, a.ID)
				if err != nil || !result.Accepted {
					return errors.New("brief delivery failed")
				}
			}
			if a.agy() {
				current := b.record(a.ID)
				if !current.open() {
					return nil
				}
				return (agyAgent{b}).submit(ctx, current, current.Held[0], m.address)
			}
			return b.update(a.ID, func(v *launch) { v.started(m.address) })
		}
		if err := pause(ctx, memberPoll); err != nil {
			return err
		}
	}
}

func (a *launch) started(address string) {
	if a.State != "launching" {
		return
	}
	a.Brief = ""
	if a.threaded() {
		a.Address, a.Loaded = address, a.codex()
	}
	a.State = "running"
	a.Result = contract.AgentResult{ID: a.ID, Op: "spawn", State: "started", Address: &address}
	a.Report = a.Local != ""
}

func (b *Backend) deliverAgent(ctx context.Context, s registry.Session, d relay.Delivery, sender string) (bool, error) {
	key := s.MeshKey()
	b.mu.Lock()
	a, ok := b.agentLocked(key)
	if !ok || !a.open() {
		b.mu.Unlock()
		if d.Log == "" {
			return false, errors.New("agent ended")
		}
		return false, b.dropAgent(ctx, a, d, contract.DropReasonEnded)
	}
	if sender != "" && sender == a.Local || sender == "" && a.Local == "" && d.ReplyTo == a.Launcher.ID {
		d.FromLauncher = true
		d.Message.FromName = a.Launcher.Name
	}
	if s.SocketPath == "" || len(a.Held) > 0 {
		if !a.threaded() && s.SocketPath == "" && a.State == "running" {
			m := b.members[key]
			if m.session.Key == s.Key {
				m.markIdle()
				b.members[key] = m
				a.Session = m.session
				a.State = "idle"
			}
		}
		defer b.mu.Unlock()
		return b.holdAgentLocked(a, d)
	}
	b.mu.Unlock()
	err := b.writeAgent(ctx, a.ID, d)
	if !notConnected(err) {
		return false, err
	}
	// The process ended after its session was resolved, so the worker wakes it.
	if err = b.update(a.ID, func(v *launch) {
		if v.open() {
			v.Held = append(slices.Clone(v.Held), d)
		}
	}); err != nil {
		return false, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.agents[a.ID].open() {
		return false, errors.New("agent ended")
	}
	b.scheduleLocked(a.ID)
	return true, nil
}

func (b *Backend) holdAgentLocked(a launch, d relay.Delivery) (bool, error) {
	if a.agy() && d.Log == "" {
		// A hook takes held messages without another look, and an answer can come again after a restart.
		if known, err := b.store.Contains("", d.ID); known || err != nil {
			return false, err
		}
	}
	if !slices.ContainsFunc(a.Held, func(h relay.Delivery) bool { return h.ID == d.ID }) {
		if a.agy() && a.State == "launching" && d.FromLauncher && !d.Notice && (len(a.Held) == 0 || !a.Held[0].FromLauncher || a.Held[0].Notice || d.ID == a.ID) {
			a.Held = append([]relay.Delivery{d}, a.Held...)
		} else {
			a.Held = append(slices.Clone(a.Held), d)
		}
		if err := b.saveLocked(a); err != nil {
			return false, err
		}
	}
	b.scheduleLocked(a.ID)
	return true, nil
}

func notConnected(err error) bool {
	dial, ok := errors.AsType[*net.OpError](err)
	return ok && dial.Op == "dial"
}

func (b *Backend) delivered(d relay.Delivery) error {
	kind := state.ThreadMessage
	if d.Notice {
		kind = "notice"
	}
	if _, err := b.store.BeginWrite(d.Log, d.ID, d.Session, time.Now().Add(relay.Retention), kind); err != nil {
		return err
	}
	return b.store.MarkWritten(d.Log, d.ID)
}

func (b *Backend) writeAgent(ctx context.Context, id string, d relay.Delivery) error {
	if known, err := b.store.Contains(d.Log, d.ID); known || err != nil {
		return err
	}
	prior := b.record(id)
	// A message written into an open turn can start a turn of its own after it.
	if err := b.update(id, func(a *launch) { a.Queued = a.Turn; a.Turn = true; a.Notice = false }); err != nil {
		return err
	}
	if err := b.relays.Write(ctx, d); err != nil {
		return errors.Join(err, b.update(id, func(a *launch) { a.Turn, a.Queued = prior.Turn, prior.Queued }))
	}
	return nil
}

func (b *Backend) dropAgent(ctx context.Context, a launch, d relay.Delivery, reason contract.DropReason) error {
	if d.Log == "" {
		b.tellLocalSender(ctx, a, d, reason)
		return nil
	}
	if b.replacedLog(d.Log) {
		return nil
	}
	return b.report(ctx, d.Log, d.ID, d.Session, "dropped", reason)
}

// The sender was told that its message is queued, and no hub reports the drop to it.
func (b *Backend) tellLocalSender(ctx context.Context, a launch, d relay.Delivery, reason contract.DropReason) {
	slog.Info("message to agent dropped", "id", d.ID, "reason", reason)
	sender, ok := b.localTarget(d.ReplyAddress)
	if !ok {
		return
	}
	key := sender.session.MeshKey()
	if child, launched := b.agent(key); launched && child.Local == a.Session.MeshKey() {
		return // It is an answer, and nothing about an answer comes back to the agent.
	}
	detail := "The agent could not be started again."
	if reason == contract.DropReasonEnded {
		detail = "The agent was closed."
	}
	if err := b.writeNotice(ctx, b.localConnection(), notice{kind: "agent", cause: "dropped", session: key, source: d.ID, peer: a.Address, detail: detail}); err != nil {
		slog.Warn("dropped message notice failed", "id", d.ID, "error", err)
	}
}

func (b *Backend) dropHeld(ctx context.Context, id string) error {
	a := b.record(id)
	if len(a.Held) == 0 {
		return nil
	}
	for i, d := range a.Held {
		if a.threaded() && d.Log != "" && b.replacedLog(d.Log) {
			continue
		}
		if i < a.Taken {
			if err := b.delivered(d); err != nil {
				return err
			}
		}
		if d.Notice || a.agy() && a.State == "failed" && d.ID == a.ID && d.Log == "" {
			continue // The answer to a launch on this machine already told its launcher. A hub takes no failure after its "started".
		}
		if a.threaded() {
			known, err := b.store.Contains(d.Log, d.ID)
			if err != nil {
				return err
			}
			if known {
				if d.Log != "" {
					if err = b.report(ctx, d.Log, d.ID, d.Session, "accepted", ""); err != nil {
						return err
					}
				}
				continue
			}
		}
		if err := b.dropAgent(ctx, a, d, contract.DropReasonEnded); err != nil {
			return err
		}
	}
	return b.update(id, func(v *launch) { v.Held = nil; v.Taken = 0 })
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
	// Another live process was started from outside, for example by attaching to it. Its pipe is on the way.
	if row.PID == 0 || row.PID == a.Session.PID {
		if err = b.resumeAgent(ctx, a, &row); err != nil {
			return err
		}
	}
	for {
		if b.record(a.ID).State == "closing" {
			return nil
		}
		if m, ok := b.member(a.Session.MeshKey()); ok && m.pipes > 0 && m.session.SocketPath != "" && m.session.SessionID == row.SessionID {
			return nil
		}
		if err = pause(ctx, memberPoll); err != nil {
			return err
		}
	}
}

// Claude Code starts a copy while the previous process is still shutting down, so a copy is removed and the resume repeated.
func (b *Backend) resumeAgent(ctx context.Context, a launch, row *background) error {
	const attempts = 4
	for n := 1; ; n++ {
		id, err := b.background(ctx, a, row)
		if err != nil || id == a.Background {
			return err
		}
		if _, err = b.claude(ctx, "", "stop", id); err == nil {
			_, err = b.claude(ctx, "", "rm", id)
		}
		if err != nil || n == attempts {
			return errors.Join(errors.New("resume started a copy"), err)
		}
		if b.record(a.ID).State == "closing" {
			return nil
		}
		if err = pause(ctx, 2*time.Second); err != nil {
			return err
		}
	}
}

func (b *Backend) flushAgent(ctx context.Context, id string, unwakeable bool) error {
	var retried string
	for {
		a := b.record(id)
		if a.State == "closing" {
			return b.closeAgent(ctx, a)
		}
		if len(a.Held) == 0 {
			return nil
		}
		d := a.Held[0]
		if d.Log != "" {
			b.mu.RLock()
			ready := b.synchronized
			b.mu.RUnlock()
			if _, halt := b.client.Connection(); !ready && !errors.Is(halt, hub.ErrNoHub) {
				// Its relay is not listening yet, and open entries still count as left over from the previous run.
				return nil
			}
			d.Log = b.store.Log()
		}
		if known, err := b.store.Contains(d.Log, d.ID); err != nil {
			return err
		} else if known {
			if a.threaded() && d.Log != "" && !d.Notice {
				if err = b.report(ctx, d.Log, d.ID, d.Session, "accepted", ""); err != nil {
					return err
				}
			}
			if err = b.update(id, (*launch).popHeld); err != nil {
				return err
			}
			continue
		}
		s, live, err := b.targetSession(ctx, a.Session.MeshKey())
		if err != nil {
			return err
		}
		if a.threaded() && d.Notice && a.State == "idle" {
			if err = b.update(id, (*launch).popHeld); err != nil {
				return err
			}
			continue
		}
		if a.threaded() && !live {
			unwakeable = true
		}
		if !unwakeable && !a.threaded() && (!live || s.SocketPath == "") {
			if err = b.wakeAgent(ctx, a); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				slog.Warn("agent wake failed", "id", id, "error", err)
				unwakeable = true
			}
			continue
		}
		drop := unwakeable
		if !drop {
			d.Inbox = s.SocketPath
			err = b.driver(a).writeAgent(ctx, id, d)
			if errors.Is(err, errWaiting) {
				return nil
			}
			if a.codex() && codex.Retry(err) || a.agy() && b.record(id).Taken > 0 && err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if notConnected(err) && retried != d.ID {
				retried = d.ID
				if err = pause(ctx, time.Second); err != nil {
					return err
				}
				continue
			}
			drop = err != nil
		}
		if a.threaded() && !drop && d.Log != "" && !d.Notice {
			if err = b.report(ctx, d.Log, d.ID, d.Session, "accepted", ""); err != nil {
				return err
			}
		}
		if drop && !d.Notice {
			if err := b.dropAgent(ctx, a, d, contract.DropReasonRouteFailed); err != nil {
				return err
			}
		}
		if err := b.update(id, (*launch).popHeld); err != nil {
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

// reopen returns an agent to work after a failed close.
func (a *launch) reopen() {
	a.State = "running"
	if !a.threaded() && a.Session.SocketPath == "" || a.codex() && !a.Loaded || a.agy() && a.AgyRun == nil {
		a.State = "idle"
	}
	a.CloseID = ""
	if a.AgyRun != nil {
		run := *a.AgyRun
		run.Group = nil // Its turn goes on, and a later close looks at the group again.
		a.AgyRun = &run
	}
}

func (b *Backend) closeAgent(ctx context.Context, a launch) error {
	key := a.Session.MeshKey()
	if !a.Removed {
		kept, err := b.driver(a).stop(ctx, a)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if errors.Is(err, errWaiting) || a.codex() && codex.Retry(err) {
				return err
			}
			result := contract.AgentResult{ID: a.CloseID, Op: "stop", State: "failed", Reason: new(contract.AgentReasonStopFailed), Message: new(err.Error())}
			if err = b.finish(ctx, a.CloseLog, result); err != nil {
				return err
			}
			return b.update(a.ID, (*launch).reopen)
		}
		a.Kept = kept
		if err = b.update(a.ID, func(v *launch) { v.Removed = true; v.Kept = a.Kept }); err != nil {
			return err
		}
	}
	if err := b.dropHeld(ctx, a.ID); err != nil {
		return err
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
	if a.threaded() {
		b.releaseNative(key)
	}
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

func (b *Backend) startAndFind(ctx context.Context, a launch) error {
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
		if err = pause(ctx, listPoll); err != nil {
			return err
		}
	}
	return nil
}

func (b *Backend) stop(ctx context.Context, a launch) (string, error) {
	row, err := b.lookup(ctx, a)
	if err == nil && row.ID != "" {
		_, err = b.claude(ctx, "", "stop", a.Background)
		if row.PID == 0 {
			err = nil // A session without a process has nothing to stop.
		}
	}
	if err != nil {
		return "", err
	}
	if row.ID != "" {
		if _, err = b.claude(ctx, "", "rm", a.Background); err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			a.Kept = cmp.Or(row.CWD, a.Session.CWD, a.Folder)
		}
	}
	return a.Kept, nil
}

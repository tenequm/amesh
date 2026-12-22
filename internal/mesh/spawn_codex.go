package mesh

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/tenequm/amesh/internal/codex"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
	"github.com/tenequm/amesh/internal/state"
)

type codexRecord struct {
	Agent *launch `json:"codex"`
}

const (
	interruptGrace = 30 * time.Second
	// The owner's Codex thread may rejoin only with its first call after Codex restarts.
	launcherGrace = 10 * time.Minute
)

var errNoHome = fmt.Errorf("%w: its Codex home is not configured", codex.ErrFinal)

// errWaiting holds messages until Codex settles the last turn.
var errWaiting = errors.New("waiting for a Codex turn")

// A refusedThread takes no messages, although its finished turns were handled.
type refusedThread struct{ error }

func (e refusedThread) Unwrap() error { return e.error }

// A submission is kept until a turn shows it, since Codex discards a queued message when it stops during a turn.
type submission struct {
	Delivery relay.Delivery `json:"delivery"`
	Turn     string         `json:"turn"`
	Repeated bool           `json:"repeated,omitzero"`
}

type codexAgent struct {
	*Backend
	server *codex.App
}

func (b *Backend) app(a launch) *codex.App {
	home := a.Session.ConfigDir
	if home == "" && len(b.cfg.CodexHomes) > 0 {
		home = b.cfg.CodexHomes[0]
	}
	app, _ := b.threads[home].(*codex.App)
	return app
}

func (b *Backend) managedLaunchLocked(thread string) (launch, bool) {
	for _, a := range b.agents {
		if thread != "" && a.codex() && a.active() && a.Session.SessionID == thread {
			return a, true
		}
	}
	return launch{}, false
}

func (b *Backend) managedLaunch(thread string) (string, string) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	a, _ := b.managedLaunchLocked(thread)
	return a.ID, a.Folder
}

func (b *Backend) codexCaller(thread string) (registry.Session, bool) {
	key := (registry.Session{LaunchSession: thread}).MeshKey()
	b.mu.RLock()
	defer b.mu.RUnlock()
	a, ok := b.agentLocked(key)
	m := b.members[key]
	return m.session, ok && a.open() && a.codex() && m.hosted && m.session.SessionID == thread
}

func (b *Backend) codexChanged(a launch) bool {
	if !a.codex() || !a.open() {
		return false
	}
	app := b.app(a)
	if app == nil {
		return false
	}
	// Reading a thread can start the daemon, which an agent without an open turn does not need.
	return app.Changed(a.Session.SessionID) && (app.Connected() || a.ActiveTurn != "" || len(a.Unseen) > 0) || !a.Interrupted.IsZero()
}

func (b *Backend) countsTowardLimit(a launch) bool {
	if a.codex() {
		app := b.app(a)
		return a.State == "launching" || a.active() && a.Loaded && !a.Removed && (app == nil || !app.Absent())
	}
	return a.active() && a.State != "idle"
}

// awaitLauncher reports that a missing launcher may still return: its pipe reconnects after amesh or Codex restarts.
func (b *Backend) awaitLauncher(a launch) bool {
	if !a.codex() || !a.open() {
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

func (b *Backend) hostCodexLocked(a launch) {
	s := a.Session
	s.Status = "idle"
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

func (c codexAgent) config(a launch) codex.Launch {
	return codex.Launch{ID: a.ID, Socket: c.cfg.SocketPath, Folder: a.Folder, Model: a.Model, Note: fmt.Sprintf(launchNote, a.Launcher.Name)}
}

func (c codexAgent) startAndFind(ctx context.Context, a launch) error {
	if c.server == nil {
		return errNoHome
	}
	if a.Session.SessionID == "" {
		if a.Attempted {
			return errors.New("no recorded Codex thread after restart")
		}
		projects, _ := c.projects()
		if projects[a.Project] != a.Folder {
			return errors.New("project is no longer trusted")
		}
		if err := c.update(a.ID, func(v *launch) { v.Attempted = true }); err != nil {
			return err
		}
		thread, err := c.server.Start(ctx, c.config(a))
		for codex.TemporarilyRefused(err) {
			if err = pause(ctx, time.Second); err != nil {
				return err
			}
			thread, err = c.server.Start(ctx, c.config(a))
		}
		if thread == "" {
			return err
		}
		a.Session = registry.Session{SessionID: thread, LaunchSession: thread, ConfigDir: c.cfg.CodexHomes[0], Codex: true, Name: a.Name, NameSource: "user", Entrypoint: "codex", Project: a.Project, CWD: a.Folder, StartedAt: a.Started, Status: "idle"}
		if saveErr := c.update(a.ID, func(v *launch) { v.Session = a.Session }); saveErr != nil {
			return errors.Join(saveErr, c.server.Archive(c.ctx, thread, ""))
		}
		if err != nil {
			return err
		}
	}
	for {
		err := c.server.Name(ctx, a.Session.SessionID, a.Name)
		if err == nil {
			err = c.server.Wake(ctx, a.Session.SessionID, c.config(a))
		}
		if err == nil {
			break
		}
		if !codex.Retry(err) {
			return err
		}
		if err = pause(ctx, time.Second); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hostCodexLocked(a)
	return nil
}

func (c codexAgent) stopFailedLaunch(ctx context.Context, id string) error {
	a := c.record(id)
	if a.Session.SessionID == "" || c.server == nil {
		return nil
	}
	return c.server.Archive(ctx, a.Session.SessionID, "")
}

func (c codexAgent) setStatus(id string, loaded, busy bool, active string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := c.agents[id]
	prior := a
	key := a.Session.MeshKey()
	m := c.members[key]
	old := m.session.Status
	m.session.Status = "idle"
	if busy {
		m.session.Status = "busy"
	}
	if old != m.session.Status {
		m.statusChanged = true
		c.changed()
	}
	c.members[key] = m
	if a.State == "running" || a.State == "idle" {
		a.State = "idle"
		if loaded {
			a.State = "running"
		}
	}
	a.Loaded = loaded
	a.ActiveTurn = active
	if a.State == prior.State && a.Loaded == prior.Loaded && a.ActiveTurn == prior.ActiveTurn {
		return nil
	}
	return c.saveLocked(a)
}

func (c codexAgent) wakeAgent(ctx context.Context, a launch) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if err := c.server.Wake(ctx, a.Session.SessionID, c.config(a)); err != nil {
		if errors.Is(err, codex.ErrPermissions) {
			c.server.Manage(a.Session.SessionID)
		}
		return err
	}
	return c.setStatus(a.ID, true, c.server.Status(a.Session.SessionID) == "busy", a.ActiveTurn)
}

func (c codexAgent) delivered(d relay.Delivery) error {
	kind := state.ThreadMessage
	if d.Notice {
		kind = "notice"
	}
	if _, err := c.store.BeginWrite(d.Log, d.ID, d.Session, time.Now().Add(relay.Retention), kind); err != nil {
		return err
	}
	return c.store.MarkWritten(d.Log, d.ID)
}

func (c codexAgent) writeAgent(ctx context.Context, id string, d relay.Delivery) error {
	a := c.record(id)
	content, err := d.ThreadText()
	if err != nil {
		return err
	}
	if err = c.wakeAgent(ctx, a); err != nil {
		return err
	}
	if !c.record(id).open() {
		return codex.ErrDisconnected
	}
	// A crash after submission but before its acknowledgement is resolved from the saved user items.
	if err = c.update(id, func(v *launch) {
		v.Pending = d.ID
		if d.Notice {
			v.Notices = maps.Clone(v.Notices)
			if v.Notices == nil {
				v.Notices = map[string]bool{}
			}
			v.Notices[d.ID] = true
		}
	}); err != nil {
		return err
	}
	turn, err := c.server.Write(ctx, a.Session.SessionID, d.ID, content)
	if err != nil {
		return err
	}
	if !d.Notice {
		if err = c.update(id, func(v *launch) {
			v.Unseen = append(slices.Clone(v.Unseen), submission{Delivery: d, Turn: turn, Repeated: v.Resent[d.ID]})
		}); err != nil {
			return err
		}
	}
	if err = c.delivered(d); err != nil {
		return err
	}
	return c.setStatus(id, true, true, turn)
}

// resend puts back the messages that Codex accepted into a turn but lost when that turn stopped.
// An unloaded thread holds no message, even when its turn was never saved.
func (c codexAgent) resend(id string, loaded bool) error {
	a := c.record(id)
	var lost []relay.Delivery
	var open []submission
	for _, u := range a.Unseen {
		switch {
		case loaded && u.Turn > a.LastTurn:
			open = append(open, u)
		case u.Repeated:
			// Codex can also refuse to record a message, so one repetition is the limit.
			slog.Warn("Codex did not record a message", "id", u.Delivery.ID)
		default:
			log := u.Delivery.Log
			if log != "" {
				log = c.store.Log()
			}
			if err := c.store.ForgetWrite(log, u.Delivery.ID); err != nil {
				return err
			}
			lost = append(lost, u.Delivery)
		}
	}
	if len(open) == len(a.Unseen) {
		return nil
	}
	return c.update(id, func(v *launch) {
		v.Unseen = open
		v.Pending = ""
		v.Resent = maps.Clone(v.Resent)
		if v.Resent == nil {
			v.Resent = map[string]bool{}
		}
		for _, d := range lost {
			v.Resent[d.ID] = true
		}
		rest := slices.DeleteFunc(slices.Clone(v.Held), func(d relay.Delivery) bool {
			return slices.ContainsFunc(lost, func(l relay.Delivery) bool { return l.ID == d.ID })
		})
		v.Held = append(lost, rest...)
	})
}

func (c codexAgent) recoverTurn(ctx context.Context, id string) (err error) {
	a := c.record(id)
	if c.server == nil {
		return errNoHome
	}
	thread := a.Session.SessionID
	defer func() {
		if codex.Retry(err) && !errors.Is(err, errWaiting) {
			c.server.Manage(thread)
		}
	}()
	view, err := c.server.Inspect(ctx, thread, a.LastTurn, c.config(a))
	if err != nil {
		return err
	}
	turns := view.Turns
	busy := view.Loaded && c.server.Status(thread) == "busy"
	active := ""
	var last codex.Turn
	if len(turns) > 0 {
		last = turns[len(turns)-1]
	}
	if last.Status == "inProgress" {
		active = last.ID
		busy = view.Loaded
	}
	if busy && active == "" {
		active = a.ActiveTurn
	}
	// The open turn stays on record until it is handled, because only then is a stopped daemon started to read it.
	if err = c.setStatus(id, view.Loaded, busy, cmp.Or(active, a.ActiveTurn)); err != nil {
		return err
	}
	pending, err := c.markSeen(id, turns)
	if err != nil {
		return err
	}
	if !a.Interrupted.IsZero() && (last.Status != "interrupted" || last.Completed != nil) {
		if err = c.update(id, func(v *launch) { v.Interrupted = time.Time{} }); err != nil {
			return err
		}
	}
	for i, turn := range turns {
		if turn.Status == "inProgress" {
			break
		}
		if err = c.handleTurn(id, turn, i < len(turns)-1, busy); err != nil {
			return err
		}
	}
	if err = c.setStatus(id, view.Loaded, busy, active); err != nil {
		return err
	}
	a = c.record(id)
	if view.Refused != nil {
		return refusedThread{view.Refused}
	}
	if !a.open() {
		return nil
	}
	// A new turn now would stop Codex from continuing the interrupted one.
	if !a.Interrupted.IsZero() || busy && pending {
		return errWaiting
	}
	if busy {
		return nil
	}
	if err = c.resend(id, view.Loaded); err != nil {
		return err
	}
	a = c.record(id)
	if view.Loaded && (len(a.Held) == 0 || len(a.Held) == 1 && a.Pending != "" && !pending) {
		return c.server.Unsubscribe(ctx, thread)
	}
	return nil
}

// markSeen settles the submissions that the turns show, and reports whether one without an answer is still open.
func (c codexAgent) markSeen(id string, turns []codex.Turn) (bool, error) {
	seen := map[string]bool{}
	for _, turn := range turns {
		for _, item := range turn.Items {
			if item.Type == "userMessage" {
				seen[item.ClientID] = true
			}
		}
	}
	a := c.record(id)
	shown := func(u submission) bool { return seen[u.Delivery.ID] }
	if slices.ContainsFunc(a.Unseen, shown) {
		if err := c.update(id, func(v *launch) { v.Unseen = slices.DeleteFunc(slices.Clone(v.Unseen), shown) }); err != nil {
			return false, err
		}
	}
	i := slices.IndexFunc(a.Held, func(d relay.Delivery) bool { return d.ID == a.Pending })
	if i < 0 {
		return false, nil
	}
	d := a.Held[i]
	if d.Log != "" {
		d.Log = c.store.Log()
	}
	if seen[a.Pending] {
		return false, c.delivered(d)
	}
	known, err := c.store.Contains(d.Log, d.ID)
	return !known, err
}

func (c codexAgent) handleTurn(id string, turn codex.Turn, newer, busy bool) error {
	a := c.record(id)
	users, notices := 0, 0
	text := ""
	for _, item := range turn.Items {
		switch item.Type {
		case "userMessage":
			users++
			if a.Notices[item.ClientID] {
				notices++
			}
		case "agentMessage":
			text = item.Text
		}
	}
	failure := turn.Status != "completed"
	switch turn.Status {
	case "completed":
	case "failed":
		text = a.Name + " stopped: " + turn.Error.Message
	case "interrupted":
		text = ""
		switch {
		case a.State == "closing":
		case turn.Completed != nil:
			text = a.Name + " stopped: " + cmp.Or(turn.Error.Message, "its turn was interrupted.")
		case newer:
		case a.Interrupted.IsZero():
			return c.update(id, func(v *launch) { v.Interrupted = time.Now() })
		case busy || time.Since(a.Interrupted) < interruptGrace:
			return nil
		default:
			text = a.Name + " stopped: Codex ended during its turn."
		}
	default:
		return fmt.Errorf("%w: unknown turn status", codex.ErrFinal)
	}
	if users > 0 && users == notices {
		text = ""
	}
	conn, _ := c.client.Connection()
	text = answerText(text, false, conn.Limits.MaxTextBytes)
	return c.update(id, func(v *launch) {
		v.LastTurn = turn.ID
		v.Interrupted = time.Time{}
		if notices > 0 {
			v.Notices = maps.Clone(v.Notices)
			for _, item := range turn.Items {
				delete(v.Notices, item.ClientID)
			}
		}
		if text == "" {
			return
		}
		v.Replies = append(slices.Clone(v.Replies), agentReply{ID: turn.ID, Text: text, Failure: failure})
		if v.Local == "" {
			v.rememberAnswer(turn.ID)
		}
	})
}

func (c codexAgent) stop(ctx context.Context, a launch) (string, error) {
	if err := c.recoverTurn(ctx, a.ID); err != nil {
		if _, refused := errors.AsType[refusedThread](err); !refused {
			return "", err
		}
	}
	if err := c.sendReplies(ctx, a.ID); err != nil && a.Local == "" {
		return "", err
	}
	return "", c.server.Archive(ctx, a.Session.SessionID, c.record(a.ID).ActiveTurn)
}

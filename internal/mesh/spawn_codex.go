package mesh

import (
	"cmp"
	"context"
	"errors"
	"fmt"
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

func (b *Backend) managedThreadLocked(thread string) bool {
	if thread == "" {
		return false
	}
	for _, a := range b.agents {
		if a.codex() && a.active() && a.Session.SessionID == thread {
			return true
		}
	}
	return false
}

func (b *Backend) managedThread(thread string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.managedThreadLocked(thread)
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
	return app != nil && (app.Changed(a.Session.SessionID) || !a.Interrupted.IsZero())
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
		return errors.New("configured Codex home unavailable")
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
			break
		}
		if !codex.Retry(err) {
			return err
		}
		if err = pause(ctx, time.Second); err != nil {
			return err
		}
	}
	if err := c.server.Wake(ctx, a.Session.SessionID, c.config(a)); err != nil {
		return err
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
	if err = c.delivered(d); err != nil {
		return err
	}
	return c.setStatus(id, true, true, turn)
}

func (c codexAgent) recoverTurn(ctx context.Context, id string) error {
	a := c.record(id)
	if c.server == nil {
		return errors.New("configured Codex home unavailable")
	}
	thread := a.Session.SessionID
	loaded, turns, err := c.server.Inspect(ctx, thread, a.LastTurn, c.config(a))
	blocked := errors.Is(err, codex.ErrPermissions)
	if err != nil && !blocked {
		c.server.Manage(thread)
		return err
	}
	busy := loaded && c.server.Status(thread) == "busy"
	active := ""
	if len(turns) > 0 && turns[len(turns)-1].Status == "inProgress" {
		active = turns[len(turns)-1].ID
		busy = loaded
	}
	if busy && active == "" {
		active = a.ActiveTurn
	}
	if err = c.setStatus(id, loaded, busy, active); err != nil {
		return err
	}
	found := false
	if a.Pending != "" && len(a.Held) > 0 {
		for _, turn := range turns {
			for _, item := range turn.Items {
				if item.Type == "userMessage" && item.ClientID == a.Pending {
					found = true
				}
			}
		}
		if found {
			if err = c.delivered(a.Held[0]); err != nil {
				return err
			}
		}
	}
	for i, turn := range turns {
		if turn.Status == "inProgress" {
			break
		}
		if err = c.handleTurn(id, turn, i < len(turns)-1, busy); err != nil {
			c.server.Manage(thread)
			return err
		}
	}
	a = c.record(id)
	if blocked {
		return codex.ErrPermissions
	}
	if busy && a.Pending != "" && !found && a.open() {
		return codex.ErrUnconfirmed
	}
	if loaded && !busy && a.open() && (len(a.Held) == 0 || len(a.Held) == 1 && found) && a.Interrupted.IsZero() {
		if err = c.server.Unsubscribe(ctx, thread); err != nil {
			c.server.Manage(thread)
			return err
		}
	}
	return nil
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
		case busy || time.Since(a.Interrupted) < 30*time.Second:
			return nil
		default:
			text = a.Name + " stopped: Codex ended during its turn."
		}
	default:
		return errors.New("unknown Codex turn status")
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
	if err := c.recoverTurn(ctx, a.ID); err != nil && !errors.Is(err, codex.ErrPermissions) {
		return "", err
	}
	if err := c.sendReplies(ctx, a.ID); err != nil && a.Local == "" {
		return "", err
	}
	return "", c.server.Archive(ctx, a.Session.SessionID, c.record(a.ID).ActiveTurn)
}

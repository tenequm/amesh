package mesh

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/state"
)

const t3IdleTTL = 24 * time.Hour

type member struct {
	idleSince                    time.Time
	session                      registry.Session
	address                      string
	pipes                        int
	hosted, dirty, statusChanged bool
	last                         state.Registration
}

func (b *Backend) eligible(s registry.Session) bool {
	if s.MeshExcluded(b.cfg.ExcludeRoots) {
		return false
	}
	if s.T3ThreadID == "" || s.Agy {
		return true
	}
	if s.Codex {
		return s.SessionID != "" && slices.Contains(b.cfg.CodexHomes, s.ConfigDir)
	}
	return slices.Contains(b.cfg.ClaudeConfigDirs, s.ConfigDir)
}

func (b *Backend) member(key string) (member, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	m, ok := b.members[key]
	return m, ok && m.hosted
}

func (b *Backend) IsMember(key registry.Key) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if m := b.members[key.MeshKey()]; m.hosted {
		return true
	}
	for _, m := range b.members {
		if m.hosted && m.session.Key == key && m.idleSince.IsZero() {
			return true
		}
	}
	return false
}

// Only the process admitted by the pipe can use its reported thread identity.
func (m member) bindProcess(s registry.Session) registry.Session {
	if s.Key != m.session.Key || s.ConfigDir != m.session.ConfigDir {
		return s
	}
	if s.Codex || m.session.Codex {
		if s.Codex && m.session.Codex && m.pipes > 0 && s.SessionID == m.session.SessionID && s.LaunchSession == "" {
			s.T3ThreadID = m.session.T3ThreadID
		}
		return s
	}
	if m.session.LaunchSession != "" {
		s.LaunchSession = m.session.LaunchSession
	}
	if m.session.T3ThreadID != "" && s.Entrypoint == registry.T3Entrypoint {
		s.T3ThreadID = m.session.T3ThreadID
	}
	return s
}

func (b *Backend) boundSession(s registry.Session) registry.Session {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.boundSessionLocked(s)
}

func (b *Backend) SessionKey(s registry.Session) string { return b.boundSession(s).MeshKey() }

func (b *Backend) boundSessionLocked(s registry.Session) registry.Session {
	if s.Agy {
		if a, ok := b.agyProcessLocked(s.Key); ok {
			if m, member := b.members[a.Session.MeshKey()]; member && a.Session.SessionID == s.SessionID {
				return m.session
			}
			return s
		}
	}
	for _, m := range b.members {
		if m.session.Key == s.Key && (m.session.T3ThreadID != "" || m.session.LaunchSession != "") {
			if bound := m.bindProcess(s); bound != s {
				return bound
			}
		}
	}
	return s
}

func (m *member) markIdle() {
	if m.idleSince.IsZero() {
		m.idleSince = time.Now().UTC()
	}
	m.session.Status = string(contract.PeerStatusIdle)
	m.session.SocketPath = ""
}

func (m member) withinIdleTTL() bool {
	return m.idleSince.IsZero() || time.Since(m.idleSince) < t3IdleTTL
}

func (b *Backend) persist(key string, m member) error {
	if m.session.LaunchSession != "" {
		a, ok := b.agentLocked(key)
		if !ok {
			return errors.New("unknown background member")
		}
		a.Session = m.session
		a.Session.Status = "" // Only the live registry holds it, and storing it would rewrite the file on every busy and idle flip.
		if m.session.SocketPath != "" {
			a.Socket = m.session.SocketPath
			a.Gone = time.Time{}
		}
		a.Address = m.address
		a.Last = m.last
		if a.threaded() {
			return b.saveLocked(a)
		}
		if !m.idleSince.IsZero() && a.State == "running" {
			a.State = "idle"
		} else if m.idleSince.IsZero() && a.State == "idle" {
			a.State = "running"
		}
		return b.saveLocked(a)
	}
	row := state.Member{Key: key, PID: m.session.PID, ProcStart: m.session.ProcStart, Address: m.address, Registration: m.last, ConfigDir: m.session.ConfigDir}
	if m.session.Codex {
		row.ThreadID = m.session.SessionID
	}
	if m.session.Agy && m.session.T3ThreadID == "" {
		row.Agy = state.AgyMember{ID: m.session.SessionID, DataDir: m.session.AgyData, CWD: m.session.CWD}
	}
	if m.session.T3ThreadID != "" {
		s := m.session
		row.T3 = state.T3Member{ID: s.T3ThreadID, CWD: s.CWD, IdleSince: m.idleSince, Session: state.T3Session{
			SessionID: s.SessionID, Name: s.Name, NameSource: s.NameSource, Project: s.Project, Entrypoint: s.Entrypoint, ClaudeCode: s.Version, StartedAt: s.StartedAt, Agy: s.Agy,
		}}
	}
	return b.store.PutMember(row)
}

func (b *Backend) restore(ctx context.Context) error {
	saved, err := b.store.Members()
	if err != nil {
		return err
	}
	conversations := map[registry.Key]int{}
	for _, row := range saved {
		if row.Agy.ID != "" {
			conversations[registry.Key{PID: row.PID, ProcStart: row.ProcStart}]++
		}
	}
	for _, row := range saved {
		// A conversation that the process left keeps its row until the hub ends it. Then only the next hook can name the current one.
		if key := (registry.Key{PID: row.PID, ProcStart: row.ProcStart}); row.Agy.ID != "" && conversations[key] == 1 {
			b.sessions.AdoptAgy(key, row.Agy.ID, row.Agy.DataDir, row.Agy.CWD)
		}
	}
	live, err := b.sessions.Snapshot(ctx)
	if err != nil {
		return err
	}
	byKey := map[registry.Key]registry.Session{}
	for _, s := range live.Sessions {
		byKey[s.Key] = s
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err = b.restoreAgentsLocked(byKey); err != nil {
		return err
	}
	for _, row := range saved {
		key := registry.Key{PID: row.PID, ProcStart: row.ProcStart}
		s, ok := byKey[key]
		if row.ThreadID != "" {
			// A Codex thread is hosted again only once its pipe reconnects and proves the thread.
			s = registry.Session{Key: key, Codex: true, SessionID: row.ThreadID}
			ok = false
		}
		if row.Agy.ID != "" && (!ok || s.SessionID != row.Agy.ID) {
			ok = false
			s = registry.Session{Agy: true, SessionID: row.Agy.ID, AgyData: row.Agy.DataDir, CWD: row.Agy.CWD}
		}
		if !ok {
			s.Key = key
			s.ConfigDir = row.ConfigDir
		}
		m := member{session: s, address: row.Address, last: row.Registration, hosted: ok && b.eligible(s)}
		if row.T3.ID != "" {
			req := row.T3.Session
			m.session = registry.Session{
				Key: key, T3ThreadID: row.T3.ID, CWD: row.T3.CWD, ConfigDir: row.ConfigDir,
				SessionID: req.SessionID, Name: req.Name, Project: req.Project, NameSource: req.NameSource,
				Entrypoint: req.Entrypoint, Version: req.ClaudeCode, StartedAt: req.StartedAt, Agy: req.Agy, Codex: row.ThreadID != "",
			}
			if current := m.bindProcess(s); ok && current.T3ThreadID != "" {
				m.session = current
				m.hosted = b.eligible(current)
			} else {
				m.idleSince = row.T3.IdleSince
				m.markIdle()
				m.hosted = m.withinIdleTTL() && b.eligible(m.session)
			}
		}
		if row.Key != m.session.MeshKey() {
			return errors.New("invalid persisted mesh session key")
		}
		if row.T3.ID != "" {
			if err := b.persist(row.Key, m); err != nil {
				return err
			}
		}
		b.members[row.Key] = m
	}
	return nil
}

type pipe struct{ close func() }

func (p pipe) Close() error { p.close(); return nil }

func (b *Backend) changed() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *Backend) Connect(ctx context.Context, s registry.Session) (io.Closer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !b.eligible(s) || b.store == nil {
		return nil, errors.New("mesh unavailable for session")
	}
	var err error
	s, err = b.admitAgent(ctx, s)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if s.Agy {
		if a, ok := b.agyProcessLocked(s.Key); ok {
			if !a.open() || a.Session.SessionID == "" || a.Session.SessionID != s.SessionID {
				return nil, errors.New("wrong agy conversation")
			}
			return pipe{func() {}}, nil
		}
	}
	if s.Codex {
		if _, managed := b.managedLaunchLocked(s.SessionID); managed {
			return nil, errors.New("thread already hosted by launch")
		}
	}
	if s.LaunchSession != "" {
		if a, ok := b.agentLocked(s.MeshKey()); !ok || !a.open() {
			return nil, errors.New("agent already ended")
		}
	}
	if s.Entrypoint == registry.T3Entrypoint || s.Codex {
		bound := b.boundSessionLocked(s)
		if s.T3ThreadID != "" && bound.T3ThreadID != s.T3ThreadID {
			return nil, errors.New("conflicting T3 thread id for process")
		}
		s = bound
	}
	key := s.MeshKey()
	m := b.members[key]
	// A session reparented out of a T3 thread passes the ancestry check, so a running holder keeps the thread.
	// Only T3 Code starts agy with a thread's arguments, so there the newest process takes it.
	running := false
	switch {
	case s.T3ThreadID == "" || s.Agy || m.session.Agy:
	case m.session.Codex:
		// Resolving a Codex pipe calls back into the mesh, so its open pipe stands in for it.
		running = m.pipes > 0 && (!s.Codex || s.SessionID != m.session.SessionID || s.ConfigDir != m.session.ConfigDir)
	case m.session.T3ThreadID == s.T3ThreadID && m.session.Key != s.Key && m.idleSince.IsZero():
		holder, err := b.sessions.Resolve(ctx, m.session.PID)
		running = err == nil && holder.Key == m.session.Key
	}
	if running {
		if s.Codex {
			return nil, errors.New("T3 thread already hosted by another session")
		}
		s.T3ThreadID = ""
		key = s.MeshKey()
		m = b.members[key]
	}
	if m.session.T3ThreadID == "" && m.session.Threaded() && (m.session.Codex != s.Codex || m.session.Agy != s.Agy || m.session.SessionID != s.SessionID) || m.session.PID != 0 && m.session.T3ThreadID != s.T3ThreadID {
		return nil, errors.New("thread key collision")
	}
	if m.session.Key != s.Key {
		m.pipes = 0
	}
	if (s.LaunchSession != "" || s.T3ThreadID != "") && status(m.session) != status(s) {
		m.statusChanged = true
	}
	m.session = s
	if _, err := b.client.Connection(); errors.Is(err, hub.ErrNoHub) && m.address == "" {
		m.address = b.localAddress(s)
	}
	m.hosted = true
	m.dirty = s.T3ThreadID == ""
	m.idleSince = time.Time{}
	m.pipes++
	if err := b.persist(key, m); err != nil {
		return nil, err
	}
	if s.T3ThreadID != "" {
		// An upgraded pipe can replace a process-key registration made by an older client.
		if previous, ok := b.members[s.Key.MeshKey()]; ok {
			previous.hosted = false
			previous.pipes = 0
			b.members[s.Key.MeshKey()] = previous
		}
	}
	b.members[key] = m
	b.changed()
	return pipe{sync.OnceFunc(func() {
		b.mu.Lock()
		v, ok := b.members[key]
		if !ok || v.session.Key != s.Key || v.pipes == 0 {
			b.mu.Unlock()
			return
		}
		v.pipes--
		if s.Codex && v.pipes == 0 {
			if s.T3ThreadID == "" {
				v.hosted = false
			} else {
				v.statusChanged = status(v.session) != contract.PeerStatusIdle
				v.markIdle()
				if err := b.persist(key, v); err != nil {
					slog.Warn("saving idle T3 thread failed", "error", err)
				}
			}
		}
		b.members[key] = v
		b.mu.Unlock()
		if s.Codex && v.pipes == 0 {
			b.releaseNative(key)
		}
		b.changed()
	})}, nil
}

// releaseNative closes a thread's native relay unless the thread is hosted again.
func (b *Backend) releaseNative(key string) {
	b.endpointMu.Lock()
	_, hosted := b.member(key)
	ep, exists := b.endpoints[key]
	if !hosted && exists {
		delete(b.endpoints, key)
	}
	b.endpointMu.Unlock()
	if !hosted && exists {
		_ = ep.listener.Close()
	}
}

func (b *Backend) localAddress(s registry.Session) string {
	machine := b.machineName(contract.HelloResponse{})
	base := addressLabel(s.Name)
	suffix := "@" + addressLabel(s.Project) + ":" + machine
	occupied := map[string]bool{}
	for _, m := range b.members {
		if m.hosted && m.session.MeshKey() != s.MeshKey() {
			occupied[m.address] = true
		}
	}
	addr := base + suffix
	for i := 2; occupied[addr]; i++ {
		n := "-" + strconv.Itoa(i)
		addr = base[:min(len(base), maxLabel-len(n))] + n + suffix
	}
	return addr
}

func status(s registry.Session) contract.PeerStatus {
	if s.Status == string(contract.PeerStatusIdle) {
		return contract.PeerStatusIdle
	}
	return contract.PeerStatusBusy
}

func registration(s registry.Session) contract.SessionRegisterRequest {
	// A T3 Code thread is known before agy names its conversation.
	return contract.SessionRegisterRequest{SessionID: cmp.Or(s.SessionID, s.T3ThreadID), Name: s.Name, NameSource: s.NameSource, Entrypoint: s.Entrypoint, StartedAt: s.StartedAt, Project: s.Project, Status: string(status(s)), ClaudeCode: s.Version}
}

func registeredFields(log string, req contract.SessionRegisterRequest) state.Registration {
	return state.Registration{Log: log, SessionID: req.SessionID, Name: req.Name, NameSource: req.NameSource, Project: req.Project}
}

func (b *Backend) register(ctx context.Context, key string, req contract.SessionRegisterRequest) error {
	conn, _ := b.client.Connection()
	if a, ok := b.agent(key); ok {
		if !a.open() {
			return nil
		}
		req.Spawn = &contract.SessionRegisterRequestSpawn{ID: a.ID, By: a.Launcher.Peer}
		if a.State == "launching" {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, a.deadline())
			defer cancel()
		}
	}
	resp, err := b.client.Register(ctx, key, req)
	if err != nil {
		return err
	}
	if resp.Session.Key != key || resp.Session.Address == "" {
		return errors.New("invalid hub registration")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	current, exists := b.members[key]
	if !exists {
		return nil
	}
	current.address = resp.Session.Address
	current.last = registeredFields(conn.Log, req)
	current.dirty = false
	if err = b.persist(key, current); err != nil {
		return err
	}
	b.members[key] = current
	return nil
}

func (b *Backend) end(ctx context.Context, key string, reason contract.SessionEndRequestReason) error {
	n, err := b.client.Pending(key)
	if err != nil || n > 0 {
		return err
	}
	if _, hosted := b.member(key); hosted {
		return nil
	}
	_, err = b.client.End(ctx, key, contract.SessionEndRequest{Reason: reason})
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	m := b.members[key]
	if m.hosted {
		// A T3 pipe may have reattached while the hub was ending its expired registration.
		if m.session.T3ThreadID != "" {
			m.last = state.Registration{}
			b.members[key] = m
			b.changed()
			return b.persist(key, m)
		}
		return nil
	}
	// A Codex thread can drop out of one scan while its pipe stays open (a newer sibling, a failed probe).
	// Keep it with no registration, so the next scan that sees it registers it again.
	if m.session.Codex && m.pipes > 0 {
		m.last = state.Registration{}
		b.members[key] = m
		return b.persist(key, m)
	}
	if err = b.store.DeleteMember(key); err == nil {
		b.forgetMember(key, m.session)
	}
	return err
}

func (b *Backend) reconcile(ctx context.Context) error {
	conn, err := b.client.Connection()
	local := errors.Is(err, hub.ErrNoHub)
	if !local && (err != nil || conn.Epoch == 0) {
		return err
	}
	if local {
		b.mu.RLock()
		empty := len(b.members) == 0
		b.mu.RUnlock()
		if empty {
			return nil
		}
	}
	live, err := b.sessions.Snapshot(ctx)
	if err != nil {
		return err
	}
	for _, s := range live.Sessions {
		if s.Threaded() {
			if e := b.HumanTurn(ctx, s); e != nil {
				slog.Warn("mesh human turn update failed", "error", e)
			}
		}
	}
	b.presence.Lock()
	defer b.presence.Unlock()
	byKey := map[registry.Key]registry.Session{}
	for _, s := range live.Sessions {
		byKey[s.Key] = b.boundSession(s)
	}
	b.mu.RLock()
	keys := slices.Sorted(maps.Keys(b.members))
	b.mu.RUnlock()
	changed := b.presenceLog != conn.Log || b.heartbeatDue
	for _, key := range keys {
		obs, e := b.refreshMember(key, byKey, live, local)
		if e != nil {
			return e
		}
		if obs == nil {
			continue
		}
		m := obs.member
		if (m.session.Agy || m.session.Codex && m.session.T3ThreadID != "") && !m.hosted {
			b.releaseNative(key)
		}
		changed = changed || obs.heartbeat
		if local {
			continue
		}
		if !m.hosted && m.session.Codex && m.pipes > 0 && m.last == (state.Registration{}) {
			continue
		}
		if !m.hosted {
			reason := contract.SessionEndRequestReasonExited
			if obs.found || m.session.CWD != "" && !b.eligible(m.session) {
				reason = contract.SessionEndRequestReasonExcluded
			}
			if err = b.end(ctx, key, reason); err != nil {
				return err
			}
			changed = true
			continue
		}
		if !obs.found && m.session.T3ThreadID == "" && m.session.LaunchSession == "" {
			continue
		}
		req := registration(m.session)
		if m.dirty || registeredFields(conn.Log, req) != m.last {
			if err = b.register(ctx, key, req); err != nil {
				return err
			}
			changed = true
		}
	}
	if local {
		return nil
	}
	b.heartbeatDue = changed
	now := time.Now()
	if !b.lastHeartbeat.IsZero() && time.Since(b.lastHeartbeat) < time.Duration(conn.Settings.HeartbeatMs)*time.Millisecond && (!changed || time.Since(b.lastHeartbeat) < time.Second) {
		return nil
	}
	b.mu.RLock()
	req := contract.HeartbeatRequest{}
	for _, key := range slices.Sorted(maps.Keys(b.members)) {
		req.Sessions = append(req.Sessions, contract.HeartbeatRequestSessionsItem{Key: key, Status: string(status(b.members[key].session))})
	}
	b.mu.RUnlock()
	req.Spawn = b.offer()
	res, err := b.client.Heartbeat(ctx, req)
	b.connectivity(err)
	if err != nil {
		return err
	}
	b.heartbeatDue = false
	b.lastHeartbeat = now
	b.presenceLog = conn.Log
	for _, key := range append(res.Unknown, res.Ended...) {
		m, hosted := b.member(key)
		_, found := byKey[m.session.Key]
		if !hosted || (!found && m.session.T3ThreadID == "" && m.session.LaunchSession == "") {
			continue
		}
		if err = b.register(ctx, key, registration(m.session)); err != nil {
			return err
		}
	}
	return nil
}

type observation struct {
	member
	found, heartbeat bool
}

// An unreadable entry has unknown liveness, so it neither starts an idle deadline nor ends a member before its deadline.
func (b *Backend) refreshMember(key string, byKey map[registry.Key]registry.Session, live registry.Listing, local bool) (*observation, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	m, exists := b.members[key]
	if !exists {
		return nil, nil
	}
	if a, ok := b.agentLocked(key); ok && !a.open() {
		return nil, nil
	}
	if m.session.Threaded() && m.session.LaunchSession != "" {
		changed := m.statusChanged
		m.statusChanged = false
		b.members[key] = m
		return &observation{m, true, changed}, nil
	}
	s, found := byKey[m.session.Key]
	s = m.bindProcess(s)
	found = found && s.MeshKey() == key && (!m.session.Codex || m.session.T3ThreadID == "" || m.pipes > 0)
	if !found && live.Unavailable(m.session) && m.withinIdleTTL() {
		return nil, nil
	}
	prior := m
	m.statusChanged = false
	switch {
	case found:
		m.hosted = b.eligible(s)
		if local && m.hosted && (m.session.Name != s.Name || m.session.Project != s.Project || m.address == "") {
			m.address = b.localAddress(s)
		}
		m.session = s
		m.idleSince = time.Time{}
	case m.session.LaunchSession != "":
		m.markIdle()
		m.hosted = b.eligible(m.session)
	case m.session.T3ThreadID != "":
		m.markIdle()
		m.hosted = m.withinIdleTTL() && b.eligible(m.session)
	default:
		m.hosted = m.pipes > 0 && !m.session.Threaded()
	}
	if local && !m.hosted && (m.pipes == 0 || m.session.T3ThreadID != "") {
		if err := b.store.DeleteMember(key); err != nil {
			return nil, err
		}
		b.forgetMember(key, m.session)
	} else {
		if (m.session.T3ThreadID != "" || m.session.LaunchSession != "") && m != prior || m.address != prior.address {
			if err := b.persist(key, m); err != nil {
				return nil, err
			}
		}
		b.members[key] = m
	}
	return &observation{m, found, prior.statusChanged || status(prior.session) != status(m.session)}, nil
}

func (b *Backend) runPresence(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		if err := b.reconcile(ctx); err != nil && ctx.Err() == nil {
			if _, halt := b.client.Connection(); halt != nil && !errors.Is(halt, hub.ErrNoHub) {
				return
			}
			slog.Warn("mesh presence update failed", "error", err)
		}
		b.flushThreadReplies(ctx)
		b.wakeHeldAgy(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-b.wake:
		}
	}
}

func (b *Backend) Status(s *contract.DaemonStatus) error {
	if err := b.client.Status(s); err != nil {
		return err
	}
	open, err := b.store.OpenEntries("")
	if err != nil {
		return err
	}
	for _, e := range open {
		if e.Phase == state.Written {
			s.Open.Count++
		}
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, key := range slices.Sorted(maps.Keys(b.members)) {
		m := b.members[key]
		if m.hosted {
			s.Sessions = append(s.Sessions, contract.DaemonStatusSessionsItem{Key: key, Address: m.address, Status: status(m.session), Role: "member"})
		}
	}
	return nil
}

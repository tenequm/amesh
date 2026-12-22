package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const ThreadMessage = "thread-message"

const (
	recordFile = "delivered.json"
	maxClaims  = 32768
	maxID      = 128
)

type Phase string

const (
	Writing  Phase = "writing"
	Written  Phase = "written"
	Reported Phase = "reported"
)

type Registration struct {
	Log        string `json:"log,omitempty"`
	SessionID  string `json:"sessionId,omitempty"`
	Name       string `json:"name,omitempty"`
	NameSource string `json:"nameSource,omitempty"`
	Project    string `json:"project,omitempty"`
}

// Status is left out: restore derives it, and storing it would rewrite the file on every busy and idle flip.
type T3Session struct {
	SessionID  string `json:"sessionId,omitempty"`
	Name       string `json:"name,omitempty"`
	NameSource string `json:"nameSource,omitempty"`
	Project    string `json:"project,omitempty"`
	Entrypoint string `json:"entrypoint,omitempty"`
	ClaudeCode string `json:"claudeCode,omitempty"`
	StartedAt  int64  `json:"startedAt,omitempty"`
	Agy        bool   `json:"agy,omitempty"`
}

// AgyMember is an agy conversation outside T3 Code.
type AgyMember struct {
	ID      string `json:"id"`
	DataDir string `json:"dataDir"`
	CWD     string `json:"cwd"`
}

// Held is a message that waits for a hook of its receiving session.
type Held struct {
	ID      string `json:"id"`
	Text    string `json:"text"`
	At      int64  `json:"at"`
	Expires int64  `json:"expires"`
}

type T3Member struct {
	ID        string    `json:"id"`
	CWD       string    `json:"cwd"`
	IdleSince time.Time `json:"idleSince,omitzero"`
	Session   T3Session `json:"session"`
}

type Member struct {
	T3           T3Member     `json:"t3,omitzero"`
	Agy          AgyMember    `json:"agy,omitzero"`
	ThreadID     string       `json:"threadId,omitempty"`
	Registration Registration `json:"registration,omitzero"`
	ConfigDir    string       `json:"configDir,omitempty"`
	Key          string       `json:"key"`
	PID          int          `json:"pid"`
	ProcStart    string       `json:"procStart"`
	Address      string       `json:"address"`
}

type Entry struct {
	Log     string          `json:"log,omitempty"`
	Kind    string          `json:"kind,omitempty"`
	Pending json.RawMessage `json:"rewrite,omitempty"`
	Session string          `json:"session,omitempty"`
	Phase   Phase           `json:"phase"`
	Expires int64           `json:"expires"`
}

type snapshot struct {
	Agents  map[string]json.RawMessage `json:"agents,omitempty"`
	Version int                        `json:"version"`
	Log     string                     `json:"log"`
	IDs     map[string]Entry           `json:"ids"`
	Members map[string]Member          `json:"members"`
	Held    map[string][]Held          `json:"held,omitempty"`
}

// Older daemons recompute every key in members from a process or Codex identity.
type diskSnapshot struct {
	snapshot
	T3Members  map[string]Member `json:"t3Members,omitempty"`
	AgyMembers map[string]Member `json:"agyMembers,omitempty"`
}

type Store struct {
	dir  string
	mu   sync.Mutex
	root *os.Root
	lock *os.File
	data snapshot
}

func New(dir string) *Store { return &Store{dir: dir} }

func (s *Store) Lock() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock != nil {
		return errors.New("state lock already held")
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return err
	}
	file, err := root.OpenFile("daemon.lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return errors.Join(err, root.Close())
	}
	if err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return errors.Join(fmt.Errorf("lock daemon state: %w", err), file.Close(), root.Close())
	}
	next := snapshot{Version: 1, IDs: make(map[string]Entry), Members: make(map[string]Member)}
	data, err := root.ReadFile(recordFile)
	if err == nil {
		next, err = readSnapshot(data)
	} else if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	if err != nil {
		return errors.Join(err, file.Close(), root.Close())
	}
	s.root, s.lock, s.data = root, file, next
	changed := false
	for id, e := range next.IDs {
		if e.Kind == "" {
			// Records from before entry kinds omitted the kind. Its sessionless claims are dedup-only and its notice IDs used a different namespace input.
			e.Kind = "message"
			next.IDs[id] = e
			changed = true
		}
		if e.Kind == "notice" && e.Phase == Writing && e.Pending == nil {
			delete(next.IDs, id)
			changed = true
		}
	}
	if changed {
		if err := s.persist(next); err != nil {
			s.root, s.lock, s.data = nil, nil, snapshot{}
			return errors.Join(err, file.Close(), root.Close())
		}
	}
	return nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock == nil {
		return nil
	}
	err := errors.Join(s.lock.Close(), s.root.Close())
	s.root, s.lock, s.data = nil, nil, snapshot{}
	return err
}

func readSnapshot(raw []byte) (snapshot, error) {
	var disk diskSnapshot
	if err := json.Unmarshal(raw, &disk); err != nil {
		return snapshot{}, err
	}
	data := disk.snapshot
	if data.Version == 0 {
		// Legacy claims contain no session key. Keep replay protection until they expire.
		var legacy map[string]int64
		if err := json.Unmarshal(raw, &legacy); err != nil || legacy == nil {
			return data, errors.New("invalid legacy delivered-id record")
		}
		data = snapshot{Version: 1, IDs: make(map[string]Entry, len(legacy)), Members: make(map[string]Member)}
		for id, expiry := range legacy {
			data.IDs[id] = Entry{Phase: Writing, Expires: expiry}
		}
	}
	if data.Version != 1 || data.IDs == nil || data.Members == nil || len(data.IDs) > maxClaims {
		return data, errors.New("invalid delivered-id record")
	}
	for id, entry := range data.IDs {
		if id == "" || len(id) > maxID || entry.Expires <= 0 || (entry.Phase != Writing && entry.Phase != Written && entry.Phase != Reported) {
			return data, errors.New("invalid delivered-id entry")
		}
	}
	for key, member := range disk.T3Members {
		if _, exists := data.Members[key]; exists || member.T3.ID == "" {
			return data, errors.New("invalid persisted T3 member")
		}
		data.Members[key] = member
	}
	for key, member := range disk.AgyMembers {
		if _, exists := data.Members[key]; exists || member.Agy.ID == "" {
			return data, errors.New("invalid persisted agy member")
		}
		data.Members[key] = member
	}
	for key, member := range data.Members {
		if key != member.Key || !member.valid() {
			return data, errors.New("invalid persisted member")
		}
	}
	return data, nil
}

func (s *Store) check(log string) error {
	if s.lock == nil {
		return errors.New("daemon state is not locked")
	}
	if log != "" && log != s.data.Log {
		return errors.New("delivered-id record belongs to another hub log")
	}
	return nil
}

func (s *Store) SetLog(log string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(""); err != nil {
		return err
	}
	if log == "" {
		return errors.New("empty hub log")
	}
	if log == s.data.Log {
		return nil
	}
	next := s.data
	next.Log = log
	return s.persist(next)
}

func (s *Store) Claim(id string, expiresAt time.Time) (bool, error) {
	return s.BeginWrite("", id, "", expiresAt, "message")
}

func (s *Store) Contains(log, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(log); err != nil {
		return false, err
	}
	entry, ok := s.data.IDs[id]
	return ok && entry.Expires > time.Now().UnixNano(), nil
}

func (s *Store) BeginWrite(log, id, session string, expiresAt time.Time, kind string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(log); err != nil {
		return false, err
	}
	now := time.Now()
	if id == "" || len(id) > maxID || !expiresAt.After(now) || (session != "" && log == "") {
		return false, errors.New("invalid delivered-id claim")
	}
	prior, exists := s.data.IDs[id]
	exists = exists && prior.Expires > now.UnixNano()
	if kind != "message" && kind != ThreadMessage && kind != "notice" {
		return false, errors.New("invalid entry kind")
	}
	if exists {
		return false, nil
	}
	next := s.data
	next.IDs = maps.Clone(next.IDs)
	maps.DeleteFunc(next.IDs, func(_ string, entry Entry) bool { return entry.Expires <= now.UnixNano() })
	if len(next.IDs) >= maxClaims {
		return false, errors.New("delivered-id record full")
	}
	next.IDs[id] = Entry{Log: log, Kind: kind, Session: session, Phase: Writing, Expires: expiresAt.UnixNano()}
	if err := s.persist(next); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) MarkWritten(log, id string) error { return s.mark(log, id, Written) }

// MarkReported closes a delivery when the hub acknowledges a final state or does not know the ID.
func (s *Store) MarkReported(log, id string) error { return s.mark(log, id, Reported) }

func (s *Store) mark(log, id string, phase Phase) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(log); err != nil {
		return err
	}
	entry, ok := s.data.IDs[id]
	if !ok {
		return errors.New("missing delivered-id entry")
	}
	if phase == Written && entry.Pending != nil {
		entry.Pending = nil
	} else if entry.Phase == Reported || entry.Phase == phase {
		return nil
	}
	if entry.Phase != Reported {
		entry.Phase = phase
	}
	next := s.data
	next.IDs = maps.Clone(next.IDs)
	next.IDs[id] = entry
	return s.persist(next)
}

// OpenEntries returns reportable deliveries from this log, indexed by hub message ID.
func (s *Store) OpenEntries(log string) (map[string]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(log); err != nil {
		return nil, err
	}
	entries := make(map[string]Entry)
	now := time.Now().UnixNano()
	for id, entry := range s.data.IDs {
		if entry.Log == s.data.Log && entry.Kind != "notice" && entry.Pending == nil && entry.Session != "" && entry.Phase != Reported && entry.Expires > now {
			entries[id] = entry
		}
	}
	return entries, nil
}

func (s *Store) SetRewrite(id string, payload json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(""); err != nil {
		return err
	}
	entry, ok := s.data.IDs[id]
	if !ok {
		return errors.New("missing rewrite claim")
	}
	entry.Pending = payload
	next := s.data
	next.IDs = maps.Clone(next.IDs)
	next.IDs[id] = entry
	return s.persist(next)
}

func (s *Store) PendingRewrites() map[string]map[string]Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	byLog := make(map[string]map[string]Entry)
	now := time.Now().UnixNano()
	for id, entry := range s.data.IDs {
		// Older hub claims have a session but no provable log. Retain them for deduplication only.
		if entry.Pending == nil || entry.Expires <= now || (entry.Log == "" && entry.Session != "") {
			continue
		}
		if byLog[entry.Log] == nil {
			byLog[entry.Log] = make(map[string]Entry)
		}
		byLog[entry.Log][id] = entry
	}
	return byLog
}

func (s *Store) NoticeWritten(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.data.IDs[id]
	return e.Kind == "notice" && e.Phase == Written && e.Expires > time.Now().UnixNano()
}

func (s *Store) Log() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.Log
}

func (s *Store) Forget(id string) error { return s.ForgetWrite("", id) }
func (s *Store) ForgetWrite(log, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(log); err != nil {
		return err
	}
	if _, ok := s.data.IDs[id]; !ok {
		return nil
	}
	next := s.data
	next.IDs = maps.Clone(next.IDs)
	delete(next.IDs, id)
	return s.persist(next)
}

func (m Member) valid() bool { return m.Key != "" && m.PID > 0 && m.ProcStart != "" }

func (s *Store) Agents() map[string]json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.data.Agents)
}

func (s *Store) PutAgent(id string, record any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(""); err != nil {
		return err
	}
	prior, exists := s.data.Agents[id]
	var raw json.RawMessage
	if record != nil {
		var err error
		if raw, err = json.Marshal(record); err != nil {
			return err
		}
	}
	if bytes.Equal(prior, raw) && exists == (record != nil) {
		return nil
	}
	next := s.data
	next.Agents = maps.Clone(next.Agents)
	if next.Agents == nil {
		next.Agents = map[string]json.RawMessage{}
	}
	if record == nil {
		delete(next.Agents, id)
	} else {
		next.Agents[id] = raw
	}
	return s.persist(next)
}

func (s *Store) PutMember(m Member) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(""); err != nil {
		return err
	}
	if !m.valid() {
		return errors.New("invalid member identity")
	}
	if s.data.Members[m.Key] == m {
		return nil
	}
	next := s.data
	next.Members = maps.Clone(next.Members)
	next.Members[m.Key] = m
	return s.persist(next)
}

func (s *Store) DeleteMember(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(""); err != nil {
		return err
	}
	if _, ok := s.data.Members[key]; !ok {
		return nil
	}
	next := s.data
	next.Members = maps.Clone(next.Members)
	delete(next.Members, key)
	return s.persist(next)
}

func (s *Store) Members() ([]Member, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(""); err != nil {
		return nil, err
	}
	out := slices.Collect(maps.Values(s.data.Members))
	slices.SortFunc(out, func(a, b Member) int { return strings.Compare(a.Key, b.Key) })
	return out, nil
}

const maxHeld = 64

// Hold stores a message for a session until DropHeld or its expiry. A message that is already held stays once.
func (s *Store) Hold(key string, m Held) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(""); err != nil {
		return err
	}
	list := s.data.Held[key]
	if slices.ContainsFunc(list, func(h Held) bool { return h.ID == m.ID }) {
		return nil
	}
	if len(list) >= maxHeld {
		return errors.New("too many messages are waiting for the session")
	}
	return s.persist(s.withHeld(key, append(slices.Clone(list), m)))
}

func (s *Store) withHeld(key string, list []Held) snapshot {
	next := s.data
	next.Held = make(map[string][]Held, len(s.data.Held)+1)
	maps.Copy(next.Held, s.data.Held)
	next.Held[key] = list
	if len(list) == 0 {
		delete(next.Held, key)
	}
	return next
}

func (s *Store) Held(key string) []Held {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixNano()
	return slices.DeleteFunc(slices.Clone(s.data.Held[key]), func(h Held) bool { return h.Expires <= now })
}

// removeHeld keeps the removal in memory when it cannot be saved. Otherwise a full disk would deliver a message,
// and wake its session, again and again.
func (s *Store) removeHeld(next snapshot) error {
	err := s.persist(next)
	s.data.Held = next.Held
	return err
}

// DropHeld reports whether any of the messages was still held.
func (s *Store) DropHeld(key string, ids ...string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(""); err != nil {
		return false, err
	}
	list := s.data.Held[key]
	rest := slices.DeleteFunc(slices.Clone(list), func(h Held) bool { return slices.Contains(ids, h.ID) })
	if len(rest) == len(list) {
		return false, nil
	}
	return true, s.removeHeld(s.withHeld(key, rest))
}

// ExpireHeld removes and returns the IDs of messages that waited too long.
func (s *Store) ExpireHeld() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	next := s.data
	next.Held = make(map[string][]Held, len(s.data.Held))
	now := time.Now().UnixNano()
	for key, list := range s.data.Held {
		var live []Held
		for _, h := range list {
			if h.Expires <= now {
				ids = append(ids, h.ID)
			} else {
				live = append(live, h)
			}
		}
		if len(live) > 0 {
			next.Held[key] = live
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	return ids, s.removeHeld(next)
}

// HeldSince returns when the oldest message of each session arrived.
func (s *Store) HeldSince() map[string]time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]time.Time, len(s.data.Held))
	for key, list := range s.data.Held {
		out[key] = time.Unix(0, list[0].At)
	}
	return out
}

func (s *Store) persist(next snapshot) error {
	const pending = "delivered.pending"
	f, err := s.root.OpenFile(pending, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	disk := diskSnapshot{snapshot: next, T3Members: make(map[string]Member), AgyMembers: make(map[string]Member)}
	disk.Members = make(map[string]Member, len(next.Members))
	for key, member := range next.Members {
		switch {
		case member.T3.ID != "":
			disk.T3Members[key] = member
		case member.Agy.ID != "":
			disk.AgyMembers[key] = member
		default:
			disk.Members[key] = member
		}
	}
	err = json.NewEncoder(f).Encode(disk)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = s.root.Rename(pending, recordFile); err != nil {
		return err
	}
	dir, err := s.root.Open(".")
	if err != nil {
		return err
	}
	if err = errors.Join(dir.Sync(), dir.Close()); err != nil {
		return err
	}
	s.data = next
	return nil
}

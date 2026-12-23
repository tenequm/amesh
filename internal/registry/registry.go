package registry

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

type Key struct {
	PID       int
	ProcStart string
}

const T3Entrypoint = "t3-code"

// T3 Code ids are UUIDs, prefixed "mcp:" for threads its tools start.
var t3ThreadID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,199}$`)

func ValidT3ThreadID(id string) bool { return t3ThreadID.MatchString(id) }

const (
	t3SenderNote = "[T3 Code: "
	t3Handoff    = "\n\nUser message:\n"
	peerEnvelope = "<cross-session-message"
)

// T3SenderNoted reports T3 Code's note on a prompt that another thread, a scheduled task or its tools sent.
// T3 Code's ultrathink effort puts "Ultrathink:\n" before the note, and a context handoff puts the history
// before "\n\nUser message:\n" and the note.
func T3SenderNoted(prompt string) bool {
	prompt = strings.TrimPrefix(prompt, "Ultrathink:\n")
	return strings.HasPrefix(prompt, t3SenderNote) || strings.Contains(prompt, t3Handoff+t3SenderNote)
}

// t3Prompt drops the history that a context handoff puts before a prompt that the user did not type.
// The history can quote older peer messages.
func t3Prompt(prompt string) string {
	if strings.HasPrefix(prompt, t3SenderNote) || strings.HasPrefix(prompt, peerEnvelope) {
		return prompt
	}
	for _, start := range []string{t3SenderNote, peerEnvelope} {
		if i := strings.LastIndex(prompt, t3Handoff+start); i >= 0 {
			return prompt[i+len(t3Handoff):]
		}
	}
	return prompt
}

// HumanPrompt excludes the prompts that agents and tools write in place of the user.
func HumanPrompt(prompt string) bool {
	return !strings.HasPrefix(prompt, peerEnvelope) && !strings.HasPrefix(prompt, "<agent-message") && !strings.HasPrefix(prompt, "<task-notification>")
}

// Launch records keep sessions on disk under these field names, so a rename loses agents on upgrade.
type Session struct {
	LaunchSession   string
	T3ThreadID      string
	Codex, Agy      bool
	AgyExe, AgyData string
	HumanTurn       string
	Key
	SessionID, Name, Project, CWD, ConfigDir, SocketPath, Status, FromMode, Version string
	NameSource, Entrypoint                                                          string
	StartedAt                                                                       int64
}

func (s Session) MeshKey() string {
	if s.LaunchSession != "" {
		return threadKey("bg\x00" + s.LaunchSession)
	}
	if s.T3ThreadID != "" {
		return threadKey("t3\x00" + s.T3ThreadID)
	}
	if s.Codex {
		return threadKey(s.SessionID)
	}
	if s.Agy {
		return threadKey("agy\x00" + s.SessionID)
	}
	return s.Key.MeshKey()
}

func threadKey(id string) string {
	// The decimal prefix sits above the PID range and fits the hub's ten-digit key grammar.
	digest := sha256.Sum256([]byte(id))
	return fmt.Sprintf("%d-%x", 1<<32+uint64(binary.BigEndian.Uint32(digest[:4])), digest[4:8])
}

func (k Key) MeshKey() string {
	digest := sha256.Sum256([]byte(k.ProcStart))
	return fmt.Sprintf("%d-%x", k.PID, digest[:4])
}

type Listing struct {
	Sessions []Session
	// A failed process lookup leaves the start time unknown.
	unavailable map[entryPath]string
}

type entryPath struct {
	dir string
	pid int
}

func (l Listing) Unavailable(s Session) bool {
	start, ok := l.unavailable[entryPath{s.ConfigDir, s.PID}]
	return ok && (start == "" || start == s.ProcStart)
}

type Registry struct {
	agy              map[Key]*agyProcess
	agyMu            sync.Mutex
	command          func(int) (string, []string, error)
	codex            map[int]*CodexPipe
	agentPipes       map[*CodexPipe]bool
	pipeOrder        uint64
	CodexStatus      func(home, thread string) string
	CodexComplete    func(Session, [32]byte, string)
	CodexResume      func(t3 string) (home, thread string)
	T3State          string // the database of T3 Code
	t3StateWarning   sync.Once
	CodexLaunch      func(string) (Session, bool)
	CodexManaged     func(thread string) (launch, folder string)
	scanMu           sync.Mutex
	reported         map[entryPath]string
	dirs, codexHomes []string
	lookup           func(int) (int, string, error)
	mu               sync.Mutex
	modes            map[int]permissionClass
}

func ProcessStart(pid int) (string, error) {
	_, start, err := process(pid)
	return start, err
}

func New(configDirs []string, codexHomes ...string) *Registry {
	return &Registry{agy: make(map[Key]*agyProcess), command: command, codex: make(map[int]*CodexPipe), agentPipes: make(map[*CodexPipe]bool), dirs: slices.Clone(configDirs), codexHomes: slices.Clone(codexHomes), lookup: process, modes: make(map[int]permissionClass)}
}

func (r *Registry) Resolve(ctx context.Context, pid int) (Session, error) {
	r.mu.Lock()
	pipe := r.codex[pid]
	r.mu.Unlock()
	if pipe != nil {
		return pipe.Session(ctx, "")
	}
	for hops := 0; hops <= 8 && pid > 0; hops++ {
		if err := ctx.Err(); err != nil {
			return Session{}, err
		}
		parent, start, err := r.lookup(pid)
		if err != nil {
			return Session{}, err
		}
		session, err := r.readPID(pid, start)
		if err == nil {
			return r.withMode(session), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return Session{}, err
		}
		if agy, ok := r.agySession(ctx, Key{pid, start}); ok {
			return agy, nil
		}
		pid = parent
	}
	return Session{}, errNoSession
}

// Nested reports whether pid inherits its environment from another session.
func (r *Registry) Nested(ctx context.Context, pid int) (bool, error) {
	parent, _, err := r.lookup(pid)
	if err != nil {
		return false, err
	}
	// A Codex pipe is a sibling of the shell that launched the nested process.
	r.mu.Lock()
	hosts := make(map[int]bool)
	for _, p := range r.codex {
		hosts[p.parent] = true
	}
	for p := range r.agentPipes {
		hosts[p.parent] = true
	}
	r.mu.Unlock()
	for ancestor := parent; ancestor > 1 && len(hosts) > 0; {
		if hosts[ancestor] {
			return true, nil
		}
		ancestor, _, err = r.lookup(ancestor)
		if err != nil {
			return false, err
		}
	}
	_, err = r.Resolve(ctx, parent)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// Child reports whether parent started pid directly.
func (r *Registry) Child(pid, parent int) bool {
	actual, _, err := r.lookup(pid)
	return err == nil && actual == parent
}

var (
	errNoSession        = fmt.Errorf("no live Claude session for caller: %w", os.ErrNotExist)
	ErrEntryUnavailable = errors.New("session registry entry unavailable")
	errNotReady         = errors.New("session registry entry not ready")
	errStaleProcess     = errors.New("registry identity differs from live process")
)

func PendingEntry(err error) bool {
	return errors.Is(err, errNoSession) || errors.Is(err, errNotReady)
}

// A bad entry can hide a valid entry for the same process in another seat.
// If no seat verifies it, Resolve must stop before inheriting an ancestor's identity.
func (r *Registry) readPID(pid int, start string) (Session, error) {
	var unavailable error
	for _, dir := range r.dirs {
		s, err := read(dir, pid, start)
		if err == nil {
			return s, nil
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, errStaleProcess) {
			unavailable = errors.Join(unavailable, err)
		}
	}
	if unavailable != nil {
		return Session{}, fmt.Errorf("%w: %w", ErrEntryUnavailable, unavailable)
	}
	return Session{}, os.ErrNotExist
}

func read(dir string, pid int, start string) (Session, error) {
	path := filepath.Join(dir, "sessions", strconv.Itoa(pid)+".json")
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0) // #nosec G304 -- configured seat and numeric kernel pid
	if err != nil {
		return Session{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return Session{}, err
	}
	if !info.Mode().IsRegular() {
		return Session{}, fmt.Errorf("session registry %s: expected a regular file", path)
	}
	var entry struct {
		Version    string          `json:"version"`
		PID        int             `json:"pid"`
		ProcStart  string          `json:"procStart"`
		SessionID  string          `json:"sessionId"`
		Name       string          `json:"name"`
		CWD        string          `json:"cwd"`
		SocketPath string          `json:"messagingSocketPath"`
		Status     json.RawMessage `json:"status"`
		NameSource string          `json:"nameSource"`
		Entrypoint string          `json:"entrypoint"`
		StartedAt  int64           `json:"startedAt"`
		Protocol   int             `json:"peerProtocol"`
	}
	decoder := json.NewDecoder(f)
	if err := decoder.Decode(&entry); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return Session{}, fmt.Errorf("%w: incomplete JSON in %s", errNotReady, path)
		}
		return Session{}, fmt.Errorf("session registry %s: %w", path, err)
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return Session{}, fmt.Errorf("session registry %s: trailing JSON data", path)
	}
	if entry.PID <= 0 || entry.ProcStart == "" {
		return Session{}, fmt.Errorf("session registry %s: invalid pid or procStart", path)
	}
	if entry.PID != pid || entry.ProcStart != start {
		return Session{}, errStaleProcess
	}
	for _, field := range []struct{ name, value string }{
		{"sessionId", entry.SessionID}, {"name", entry.Name}, {"cwd", entry.CWD}, {"messagingSocketPath", entry.SocketPath},
	} {
		if field.value == "" {
			return Session{}, fmt.Errorf("session registry %s: missing %s", path, field.name)
		}
	}
	if !filepath.IsAbs(entry.CWD) || !filepath.IsAbs(entry.SocketPath) {
		return Session{}, fmt.Errorf("session registry %s: cwd and messagingSocketPath must be absolute", path)
	}
	if entry.Protocol != 1 {
		return Session{}, fmt.Errorf("session registry %s: expected peerProtocol 1, got %d", path, entry.Protocol)
	}
	// An omitted status stays empty: the mesh reports it as busy, and a lane waits for a real busy edge.
	var status string
	if entry.Status != nil && (json.Unmarshal(entry.Status, &status) != nil || status == "") {
		return Session{}, fmt.Errorf("session registry %s: invalid status", path)
	}
	return Session{
		NameSource: entry.NameSource, Entrypoint: entry.Entrypoint, StartedAt: entry.StartedAt,
		Key: Key{pid, start}, SessionID: entry.SessionID, Name: entry.Name, CWD: entry.CWD,
		Version: entry.Version, Project: project(entry.CWD), ConfigDir: dir, SocketPath: entry.SocketPath, Status: status,
	}, nil
}

func project(cwd string) string {
	for dir := filepath.Clean(cwd); dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		path := filepath.Join(dir, ".git")
		info, err := os.Stat(path)
		if err != nil {
			continue
		}
		if info.Mode().IsRegular() {
			b, _ := os.ReadFile(path) // #nosec G304 -- Git worktree metadata
			if target, ok := strings.CutPrefix(strings.TrimSpace(string(b)), "gitdir: "); ok {
				if !filepath.IsAbs(target) {
					target = filepath.Join(dir, target)
				}
				if filepath.Base(filepath.Dir(target)) == "worktrees" && filepath.Base(filepath.Dir(filepath.Dir(target))) == ".git" {
					return filepath.Base(filepath.Dir(filepath.Dir(filepath.Dir(target))))
				}
			}
		}
		return filepath.Base(dir)
	}
	return filepath.Base(cwd)
}

func (r *Registry) List(ctx context.Context) ([]Session, error) {
	listing, err := r.Snapshot(ctx)
	return listing.Sessions, err
}

func (r *Registry) Snapshot(ctx context.Context) (Listing, error) {
	return r.scan(ctx, false)
}

func (r *Registry) scan(ctx context.Context, check bool) (Listing, error) {
	r.scanMu.Lock()
	defer r.scanMu.Unlock()
	live := Listing{unavailable: make(map[entryPath]string)}
	for _, dir := range r.dirs {
		entries, err := os.ReadDir(filepath.Join(dir, "sessions"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return Listing{}, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return Listing{}, err
			}
			name, ok := strings.CutSuffix(entry.Name(), ".json")
			pid, err := strconv.Atoi(name)
			if !ok || err != nil || pid < 1 || strconv.Itoa(pid) != name {
				continue
			}
			_, start, err := r.lookup(pid)
			var session Session
			if err == nil {
				session, err = read(dir, pid, start)
			}
			if errors.Is(err, os.ErrNotExist) || (!check && errors.Is(err, errStaleProcess)) {
				continue
			}
			if err != nil {
				path := filepath.Join(dir, "sessions", entry.Name())
				if check && !errors.Is(err, errNotReady) {
					return Listing{}, fmt.Errorf("registry entry %s: %w", path, err)
				}
				key := entryPath{dir, pid}
				live.unavailable[key] = start
				if last, ok := r.reported[key]; !ok || last != start {
					slog.Warn("skipping session registry entry", "path", path, "error", err)
				}
				continue
			}
			if check {
				if e := checkInbox(session); e != nil {
					if _, now, lookupErr := r.lookup(pid); errors.Is(lookupErr, os.ErrNotExist) || (lookupErr == nil && now != start) {
						continue
					}
					return Listing{}, e
				}
			}
			live.Sessions = append(live.Sessions, r.withMode(session))
		}
	}
	if !check {
		r.mu.Lock()
		pipes := slices.Collect(maps.Values(r.codex))
		r.mu.Unlock()
		for _, pipe := range pipes {
			if s, err := pipe.cached(ctx); err == nil {
				live.Sessions = append(live.Sessions, s)
			}
		}
		live.Sessions = append(live.Sessions, r.agySessions(ctx)...)
	}
	r.reported = live.unavailable
	return live, nil
}

func (r *Registry) SelfCheck(ctx context.Context) error {
	_, err := r.scan(ctx, true)
	return err
}

func checkInbox(s Session) error {
	if filepath.Base(s.SocketPath) != strconv.Itoa(s.PID)+".sock" {
		return fmt.Errorf("registry messagingSocketPath for pid %d: expected <pid>.sock", s.PID)
	}
	dir := filepath.Dir(s.SocketPath)
	for _, path := range []string{dir, s.SocketPath} {
		info, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("registry messagingSocketPath: %w", err)
		}
		if (path == dir && !info.IsDir()) || (path != dir && info.Mode()&os.ModeSocket == 0) || int(info.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
			return fmt.Errorf("registry messagingSocketPath %s: unexpected type or owner", path)
		}
	}
	return nil
}

type permissionClass struct{ start, mode string }

func (r *Registry) RecordPermissionMode(key Key, permission string) string {
	mode := "prompting"
	if permission == "bypassPermissions" {
		mode = "bypass"
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.modes[key.PID] = permissionClass{key.ProcStart, mode}
	return mode
}

func (r *Registry) withMode(s Session) Session {
	r.mu.Lock()
	defer r.mu.Unlock()
	if class := r.modes[s.PID]; class.start == s.ProcStart {
		s.FromMode = class.mode
	}
	return s
}

// Threaded reports a session without a native inbox, which gets messages through its own agent's interfaces.
func (s Session) Threaded() bool { return s.Codex || s.Agy }

// Live checks the exact stored process, without walking to another session.
func (r *Registry) Live(ctx context.Context, key Key) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if key.PID <= 0 || key.ProcStart == "" {
		return false, nil
	}
	_, start, err := r.lookup(key.PID)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil || start != key.ProcStart {
		return false, err
	}
	_, err = r.readPID(key.PID, start)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (s Session) MeshExcluded(roots []string) bool {
	_, excluded := s.MeshExclusionRoot(roots)
	return excluded
}

func (s Session) MeshExclusionRoot(roots []string) (string, bool) {
	var resolved string
	var err error
	if len(roots) > 0 {
		resolved, err = filepath.EvalSymlinks(s.CWD)
	}
	for _, root := range roots {
		if s.CWD == root || strings.HasPrefix(s.CWD, strings.TrimRight(root, "/")+"/") {
			return root, true
		}
		base, e := filepath.EvalSymlinks(root)
		if err == nil && e == nil && (resolved == base || strings.HasPrefix(resolved, strings.TrimRight(base, "/")+"/")) {
			return root, true
		}
	}
	return "", false
}

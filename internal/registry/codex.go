package registry

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/codex"
)

// CodexTools are the external commands the registry runs to identify Codex threads.
var CodexTools = []string{lsofCommand, sqliteCommand}

const (
	lsofCommand   = "lsof"
	sqliteCommand = "sqlite3"
	writerLocks   = "thread-writer-locks"
	stateDB       = "state_5.sqlite"
	// The presence loop scans every second, and lsof plus sqlite3 cost tens of milliseconds, so scans reuse a check this recent.
	codexRecheck = 10 * time.Second
	probeTimeout = 2 * time.Second
)

type threadRow struct {
	Source      string `json:"thread_source"`
	Name        string `json:"name"`
	Title       string `json:"title"`
	Cwd         string `json:"cwd"`
	RolloutPath string `json:"rollout_path"`
	CreatedAt   int64  `json:"created_at"`
}

type CodexPipe struct {
	registry              *Registry
	launch, t3            string
	undecided, shared     bool
	key                   Key
	parent                int
	order                 uint64
	cwd                   string
	thread                threadLock
	proven                bool
	recorded              bool // T3 Code's record names the thread
	rollout, turn, status string
	opened                time.Time
	human, trigger        string
	pendingHuman          string
	history               bool
	input                 [32]byte
	offset                int64
	locks                 threadLocks
	row                   *threadRow
	rowThread             string
	checked, queried      time.Time
	mu                    sync.Mutex
}

type threadLock struct {
	home, id string
}

type threadLocks map[threadLock]bool

func (locks threadLocks) match(home, id string) threadLock {
	var match threadLock
	for lock := range locks {
		if (home != "" && home != lock.home) || (id != "" && id != lock.id) {
			continue
		}
		switch {
		case match.home == "":
			match = lock
		case match.home != lock.home:
			return threadLock{}
		default:
			match.id = ""
		}
	}
	return match
}

func (r *Registry) lockDirs() map[string]string {
	dirs := make(map[string]string, len(r.codexHomes))
	for _, home := range r.codexHomes {
		dir, err := filepath.EvalSymlinks(filepath.Join(home, writerLocks))
		if err == nil && dirs[dir] == "" {
			dirs[dir] = home
		}
	}
	return dirs
}

type openConversation struct{ id, dataDir string }

type openFiles struct {
	agy []openConversation
	// presence holds the conversations that agy marks as open in its terminal.
	presence []string
	locks    threadLocks
	cwd      string
}

func canonicalUUID(id string) bool {
	u, err := uuid.Parse(id)
	return err == nil && u.String() == id
}

func heldLock(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
	return errors.Is(err, syscall.EWOULDBLOCK)
}

func processFiles(ctx context.Context, pid int, dirs map[string]string) (openFiles, error) {
	files := openFiles{locks: make(threadLocks)}
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, lsofCommand, "-nP", "-a", "-p", strconv.Itoa(pid), "-F0fn") // #nosec G204 -- pid comes from kernel peer credentials.
	cmd.WaitDelay = time.Second
	raw, err := cmd.Output()
	if err != nil {
		return files, err
	}
	var fd string
	for field := range bytes.SplitSeq(raw, []byte{0}) {
		s := strings.TrimPrefix(string(field), "\n")
		if after, ok := strings.CutPrefix(s, "f"); ok {
			fd = after
			continue
		}
		p, ok := strings.CutPrefix(s, "n")
		if !ok {
			continue
		}
		if fd == "cwd" {
			files.cwd = p
		}
		dir := filepath.Dir(p)
		if id, found := strings.CutSuffix(filepath.Base(p), ".db"); found && filepath.Base(dir) == "conversations" && canonicalUUID(id) {
			if open := (openConversation{id, filepath.Dir(dir)}); !slices.Contains(files.agy, open) {
				files.agy = append(files.agy, open)
			}
		}
		if id, found := strings.CutSuffix(filepath.Base(p), ".lock"); found && filepath.Base(dir) == "presence" {
			files.presence = append(files.presence, id)
		}
		home, ok := dirs[dir]
		if !ok {
			continue
		}
		id, ok := strings.CutSuffix(filepath.Base(p), ".lock")
		if ok && canonicalUUID(id) && heldLock(p) {
			files.locks[threadLock{home, id}] = true
		}
	}
	return files, nil
}

// An agent can initialize MCP before thread/start returns its id. Only tool calls need the binding.
func (r *Registry) OpenCodexAgent(pid int, launch string) *CodexPipe {
	parent, start, err := r.lookup(pid)
	if err != nil || parent <= 1 || r.CodexLaunch == nil {
		return nil
	}
	p := &CodexPipe{registry: r, launch: launch, key: Key{pid, start}, parent: parent}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.agentPipes[p] = true
	return p
}

// managed names the launch that a thread belongs to, and its folder.
func (r *Registry) managed(thread string) (string, string) {
	if r.CodexManaged == nil || thread == "" {
		return "", ""
	}
	return r.CodexManaged(thread)
}

func sameDir(left, right string) bool {
	l, e := os.Stat(left)
	r, f := os.Stat(right)
	return e == nil && f == nil && os.SameFile(l, r)
}

// unmarked reports whether a launch has no pipe that names it. After a restart of amesh all pipes return at once, so it waits for them.
func (r *Registry) unmarked(ctx context.Context, parent int, launches map[string]bool) bool {
	deadline := time.Now().Add(2 * time.Second)
	for {
		r.mu.Lock()
		for pipe := range r.agentPipes {
			if pipe.parent == parent {
				delete(launches, pipe.launch)
			}
		}
		r.mu.Unlock()
		if len(launches) == 0 {
			return false
		}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A terminal Codex started inside a T3 thread inherits the ID but not T3's app-server arguments.
func (r *Registry) t3CodexHost(ctx context.Context, parent int) bool {
	_, args, err := r.command(parent)
	if err != nil || len(args) == 0 || args[0] != "app-server" || !slices.Contains(args, "thread_unload_delay_secs=0") {
		return false
	}
	nested, err := r.Nested(ctx, parent)
	return err == nil && !nested
}

func (r *Registry) OpenCodexPipe(ctx context.Context, pid int, t3 string) *CodexPipe {
	parent, start, err := r.lookup(pid)
	if err != nil || parent <= 1 {
		return nil
	}
	dirs := r.lockDirs()
	if len(dirs) == 0 {
		return nil
	}
	if t3 != "" && !r.t3CodexHost(ctx, parent) {
		t3 = ""
	}
	files, err := processFiles(ctx, parent, dirs)
	if err != nil || len(files.locks) == 0 && t3 == "" {
		return nil
	}
	own, err := processFiles(ctx, pid, nil)
	if err != nil || !filepath.IsAbs(own.cwd) {
		return nil
	}
	cwd := own.cwd
	candidates := maps.Clone(files.locks)
	launches := map[string]bool{}
	for lock := range files.locks {
		if launch, folder := r.managed(lock.id); launch != "" {
			delete(candidates, lock)
			// Codex starts a pipe in the folder of its thread.
			launches[launch] = sameDir(folder, cwd)
		}
	}
	maps.DeleteFunc(launches, func(_ string, here bool) bool { return !here })
	undecided := r.unmarked(ctx, parent, launches)
	var previous threadLock
	var recorded bool
	if t3 != "" {
		previous, recorded = r.lastThread(ctx, t3, candidates)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pipeOrder++
	p := &CodexPipe{registry: r, t3: t3, opened: time.Now(), key: Key{pid, start}, parent: parent, cwd: cwd, order: r.pipeOrder, status: "idle", locks: files.locks, checked: time.Now()}
	if undecided {
		// Codex restarts an agent's pipe without its launch id, so only a call can tell it from the owner's.
		p.undecided = true
		return p
	}
	if t3 != "" {
		p.infer(candidates, previous, recorded, nil)
		r.codex[pid] = p
		return p
	}
	for _, sibling := range r.codex {
		if sibling.parent == parent {
			delete(candidates, sibling.thread)
		}
	}
	p.thread = candidates.match("", "")
	if len(candidates) == 0 {
		p.thread.home = files.locks.match("", "").home
	}
	for _, sibling := range r.codex {
		if sibling.thread.id == p.thread.id && sibling.thread.home != p.thread.home {
			p.thread.id = ""
		}
	}
	r.codex[pid] = p
	return p
}

// lastThread names the Codex thread that T3 Code records for a T3 thread and the host holds, or else the one the mesh knew it by. The result says whether the record named it.
func (r *Registry) lastThread(ctx context.Context, t3 string, locks threadLocks) (threadLock, bool) {
	// A T3 thread keeps the records of Codex accounts and contexts it left, whose locks this host no longer holds.
	held := make(threadLocks)
	for _, id := range r.recordedThreads(ctx, t3) {
		if lock := locks.match("", id); lock.id == id {
			held[lock] = true
		}
	}
	if len(held) == 1 {
		for lock := range held {
			return lock, true
		}
	}
	var last threadLock
	if r.CodexResume != nil {
		last.home, last.id = r.CodexResume(t3)
	}
	return last, false
}

// recordedThreads reads T3 Code's own database, which is no public interface: any surprise leaves the thread to the locks.
func (r *Registry) recordedThreads(ctx context.Context, t3 string) []string {
	if r.T3State == "" || !ValidT3ThreadID(t3) {
		return nil
	}
	query := "select json_extract(payload_json,'$.nativeThreadRef.nativeId') from orchestration_v2_projection_provider_threads where driver='codex' and thread_id='" + t3 + "'"
	raw, err := querySQLite(ctx, "-list", r.T3State, query)
	if err != nil {
		if ctx.Err() == nil {
			r.t3StateWarning.Do(func() {
				slog.Warn("cannot read the thread records of T3 Code, so Codex threads that start together may join only when they call a tool", "path", r.T3State, "error", err)
			})
		}
		return nil
	}
	return strings.Fields(string(raw))
}

// T3 reports whether T3 Code started the pipe's Codex.
func (p *CodexPipe) T3() bool { return p.t3 != "" }

// infer names the thread of a T3 pipe from the locks its host holds. seen holds the locks of the probe before, or nil when the pipe opens.
// recorded says that previous comes from T3 Code's record, which outweighs what another pipe took from the locks.
// The caller holds the registry's mu.
func (p *CodexPipe) infer(candidates threadLocks, previous threadLock, recorded bool, seen threadLocks) {
	guessed := func(sibling *CodexPipe) bool {
		return recorded && sibling != p && sibling.thread == previous && sibling.t3 != "" && !sibling.proven && !sibling.recorded
	}
	unresolved := false
	for _, sibling := range p.registry.codex {
		if sibling == p {
			continue
		}
		if sibling.parent == p.parent {
			// A second pipe for a T3 thread can belong to a subagent, which inherits the ID. Only a call tells them apart, even after one closes.
			if sibling.t3 == p.t3 {
				p.shared, sibling.shared = true, true
			}
			unresolved = unresolved || sibling.thread.id == ""
		}
		if guessed(sibling) {
			continue
		}
		maps.DeleteFunc(candidates, func(lock threadLock, _ bool) bool {
			return lock.id == sibling.thread.id && (sibling.t3 != p.t3 || sibling.thread.home != lock.home)
		})
	}
	if p.shared {
		return
	}
	p.recorded = recorded
	if candidates[previous] {
		for _, sibling := range p.registry.codex {
			if guessed(sibling) {
				sibling.thread = threadLock{}
			}
		}
		p.thread = previous
		return
	}
	if recorded {
		return
	}
	// Codex locks a thread before starting its pipe, so when the pipe opens, the only lock left over from other threads names this one.
	// A lock that appears later can belong to a thread whose pipe is still starting or has no thread yet either.
	if only := candidates.match("", ""); len(candidates) == 1 && (seen == nil || seen[only] && !unresolved) {
		p.thread = only
	}
}

func (p *CodexPipe) Close() {
	r := p.registry
	r.mu.Lock()
	delete(r.agentPipes, p)
	if r.codex[p.key.PID] == p {
		delete(r.codex, p.key.PID)
	}
	thread := p.thread
	r.mu.Unlock()
	// T3 can unload a thread between its final answer and the next presence scan.
	if p.t3 != "" && thread.id != "" {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.readStatus(context.Background(), thread.home, thread.id)
	}
}

// Session verifies the pipe's thread now: the parent must hold its writer lock, and id, when set, must name it.
func (p *CodexPipe) Session(ctx context.Context, id string) (Session, error) {
	return p.session(ctx, id, true)
}

// cached serves the presence scan, which may reuse a recent lock and state check.
func (p *CodexPipe) cached(ctx context.Context) (Session, error) {
	return p.session(ctx, "", false)
}

func (p *CodexPipe) session(ctx context.Context, id string, fresh bool) (Session, error) {
	r := p.registry
	parent, start, err := r.lookup(p.key.PID)
	if err != nil || parent != p.parent || start != p.key.ProcStart {
		return Session{}, os.ErrNotExist
	}
	if launch, _ := r.managed(id); launch != "" {
		s, ok := r.CodexLaunch(id)
		if !ok || s.SessionID != id {
			return Session{}, os.ErrNotExist
		}
		files, e := processFiles(ctx, parent, r.lockDirs())
		if e != nil || !files.locks[threadLock{s.ConfigDir, id}] {
			return Session{}, os.ErrNotExist
		}
		return s, nil
	}
	if p.launch != "" {
		return Session{}, os.ErrNotExist
	}
	r.mu.Lock()
	unnamed := p.t3 != "" && id == "" && p.thread.id == ""
	waiting := id == "" && p.undecided || unnamed && p.shared
	r.mu.Unlock()
	if waiting {
		return Session{}, fmt.Errorf("only a tool call can name the thread: %w", os.ErrNotExist)
	}
	p.mu.Lock()
	locks := p.locks
	var seen threadLocks
	stale := fresh || time.Since(p.checked) >= codexRecheck
	p.mu.Unlock()
	if stale {
		files, e := processFiles(ctx, parent, r.lockDirs())
		if e != nil && fresh {
			return Session{}, fmt.Errorf("cannot read the thread locks of Codex (%s): %w", e.Error(), os.ErrNotExist)
		}
		if e == nil {
			seen, locks = locks, files.locks
			p.mu.Lock()
			p.locks, p.checked = locks, time.Now()
			p.mu.Unlock()
		}
	}
	var candidates threadLocks
	var previous threadLock
	var recorded bool
	if unnamed && seen != nil {
		// The mesh callbacks take its lock, so they run before mu.
		candidates = maps.Clone(locks)
		maps.DeleteFunc(candidates, func(lock threadLock, _ bool) bool {
			launch, _ := r.managed(lock.id)
			return launch != ""
		})
		previous, recorded = r.lastThread(ctx, p.t3, candidates)
	}
	r.mu.Lock()
	if p.undecided && locks.match("", id).id != "" && id != "" {
		p.undecided = false
		r.codex[p.key.PID] = p
	}
	if r.codex[p.key.PID] != p {
		r.mu.Unlock()
		return Session{}, os.ErrNotExist
	}
	if candidates != nil && p.thread.id == "" {
		p.infer(candidates, previous, recorded, seen)
	}
	if id != "" {
		if p.proven && p.thread.id != id {
			r.mu.Unlock()
			return Session{}, os.ErrNotExist
		}
		home := p.thread.home
		if p.t3 != "" && !p.proven {
			home = ""
		}
		match := locks.match(home, id)
		if match.home != "" {
			for _, sibling := range r.codex {
				// A call names its thread, so it corrects what a T3 pipe inferred from the locks.
				if p.t3 != "" && sibling != p && sibling.t3 != "" && !sibling.proven && sibling.thread.id == id {
					sibling.thread = threadLock{}
				}
				if sibling.thread.id == id && (sibling.thread.home != match.home || sibling.t3 != p.t3) {
					r.mu.Unlock()
					return Session{}, os.ErrNotExist
				}
				if sibling != p && sibling.thread == match && p.t3 == "" {
					sibling.thread.id = ""
				}
			}
			p.thread = match
			p.proven = p.t3 != ""
		}
	}
	home, thread := p.thread.home, p.thread.id
	visible := locks[p.thread] && (id == "" || id == thread)
	// Outside T3 the newest pipe owns the visible thread, and /new can leave an older one loaded.
	for _, sibling := range r.codex {
		if p.t3 == "" && sibling.t3 == "" && sibling.parent == parent && sibling.order > p.order && (sibling.thread.home == "" || sibling.thread.home == home) {
			visible = false
		}
	}
	r.mu.Unlock()
	if thread == "" {
		return Session{}, fmt.Errorf("no lock names the thread: %w", os.ErrNotExist)
	}
	if launch, _ := r.managed(thread); !visible || launch != "" {
		return Session{}, os.ErrNotExist
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rowThread != thread {
		p.row, p.rowThread, p.queried = nil, thread, time.Time{}
	}
	if fresh || time.Since(p.queried) >= codexRecheck {
		row, e := queryThread(ctx, home, thread)
		if e == nil {
			p.queried = time.Now()
			p.row = row
		} else if p.row == nil {
			// Without the state row, thread_source cannot be checked, so stay hidden while the database exists.
			if _, statErr := os.Stat(filepath.Join(home, stateDB)); statErr == nil {
				return Session{}, fmt.Errorf("cannot read the thread state of Codex (%s): %w", e.Error(), os.ErrNotExist)
			}
		}
	}
	s := Session{Key: p.key, SessionID: thread, T3ThreadID: p.t3, Codex: true, CWD: p.cwd, ConfigDir: home, Entrypoint: "codex", NameSource: "derived"}
	if row := p.row; row != nil {
		if row.Source != "" && row.Source != "user" {
			return Session{}, os.ErrPermission
		}
		s.Name = row.Name
		if s.Name == "" {
			s.Name = row.Title
		}
		if filepath.IsAbs(row.Cwd) {
			s.CWD = row.Cwd
		}
		s.StartedAt = row.CreatedAt * 1000
		if row.RolloutPath != p.rollout {
			p.rollout = row.RolloutPath
			p.offset = 0
			p.turn = ""
			p.status = "idle"
			p.human, p.pendingHuman, p.trigger = "", "", ""
			p.input = [32]byte{}
		}
	}
	if s.Name == "" {
		s.Name = filepath.Base(s.CWD) + "-" + thread[len(thread)-8:]
	}
	s.Project = project(s.CWD)
	p.readStatus(ctx, home, thread)
	s.HumanTurn = p.human
	s.Status = p.status
	if r.CodexStatus != nil {
		if status := r.CodexStatus(home, thread); status != "" {
			s.Status = status
		}
	}
	return s, nil
}

// querySQLite never writes, and skips the user's sqliterc, which can change the output.
func querySQLite(ctx context.Context, mode, db, query string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	// #nosec G204 -- the queries hold only ids whose patterns have no quotes.
	raw, err := exec.CommandContext(ctx, sqliteCommand, "-init", os.DevNull, "-readonly", mode, db, query).Output()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok && len(exit.Stderr) > 0 {
		err = fmt.Errorf("%w: %s", err, bytes.TrimSpace(exit.Stderr))
	}
	return raw, err
}

// queryThread returns nil without an error when the thread has no row yet.
func queryThread(ctx context.Context, home, thread string) (*threadRow, error) {
	query := "select name,title,cwd,rollout_path,created_at,thread_source from threads where id='" + thread + "'"
	raw, err := querySQLite(ctx, "-json", filepath.Join(home, stateDB), query)
	if err != nil {
		return nil, err
	}
	var rows []threadRow
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	if err = json.Unmarshal(raw, &rows); err != nil {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, nil
	}
	return &rows[0], nil
}

func (p *CodexPipe) readStatus(ctx context.Context, home, thread string) {
	if !strings.HasSuffix(filepath.Base(p.rollout), "-"+thread+".jsonl") {
		return
	}
	root := filepath.Join(home, "sessions")
	rel, err := filepath.Rel(root, p.rollout)
	if err == nil && !filepath.IsLocal(rel) {
		if resolved, e := filepath.EvalSymlinks(root); e == nil {
			rel, err = filepath.Rel(resolved, p.rollout)
		}
	}
	if err != nil || !filepath.IsLocal(rel) {
		return
	}
	f, err := os.OpenInRoot(root, rel)
	if err != nil {
		return
	}
	defer f.Close()
	if _, err = f.Seek(p.offset, io.SeekStart); err != nil {
		return
	}
	reader := bufio.NewReaderSize(f, 128<<10)
	for ctx.Err() == nil {
		line, err := reader.ReadSlice('\n')
		n := int64(len(line))
		oversized := errors.Is(err, bufio.ErrBufferFull)
		var head, prompt []byte
		if oversized {
			head = bytes.Clone(line[:min(len(line), 512)])
			// An attached image can make a T3 prompt this long, and only the prompt shows whether a human sent it.
			if p.t3 != "" && p.trigger == "user" && bytes.Contains(head, []byte(`"role":"user"`)) {
				prompt = bytes.Clone(line)
			}
		}
		for errors.Is(err, bufio.ErrBufferFull) {
			line, err = reader.ReadSlice('\n')
			n += int64(len(line))
			if prompt != nil {
				prompt = append(prompt, line...)
			}
		}
		if err != nil {
			// A prompt can start before its MCP pipe. Only the still-open turn counts on replay.
			if errors.Is(err, io.EOF) && p.pendingHuman != "" {
				p.human, p.pendingHuman = p.pendingHuman, ""
			}
			return
		}
		p.offset += n
		if prompt != nil {
			line, oversized = prompt, false
		}
		if oversized {
			// A long final answer cannot be parsed, but its turn still ended.
			if bytes.Contains(head, []byte(`"type":"task_complete"`)) || bytes.Contains(head, []byte(`"type":"turn_aborted"`)) {
				p.status = "idle"
				p.pendingHuman = ""
				p.input = [32]byte{}
			}
			p.trigger = ""
			continue
		}
		p.readEvent(thread, line)
	}
}

func (p *CodexPipe) readEvent(thread string, line []byte) {
	var e struct {
		Type      string    `json:"type"`
		Timestamp time.Time `json:"timestamp"`
		Payload   struct {
			Type        string          `json:"type"`
			Role        string          `json:"role"`
			Content     json.RawMessage `json:"content"`
			TurnID      string          `json:"turn_id"`
			Attribution struct {
				Trigger string `json:"turn_trigger"`
			} `json:"turn_attribution"`
			Last string `json:"last_agent_message"`
		} `json:"payload"`
	}
	if json.Unmarshal(line, &e) != nil {
		return
	}
	v := e.Payload
	switch {
	case e.Type == "event_msg" && v.Type == "task_started":
		p.status = "busy"
		p.turn = v.TurnID
		p.trigger = ""
		p.input = [32]byte{}
		p.pendingHuman = ""
		p.history = e.Timestamp.Before(p.opened)
		if p.t3 != "" || !p.history {
			p.trigger = v.Attribution.Trigger
			if p.t3 == "" && p.trigger == "user" {
				p.human = v.TurnID
			}
		}
	case e.Type == "response_item" && v.Role == "user" && (p.t3 != "" || p.trigger == codex.TurnTrigger || p.trigger == "queue"):
		p.readPrompt(v.Content)
	case e.Type == "event_msg" && (v.Type == "task_complete" || v.Type == "turn_aborted") && (v.TurnID == p.turn || v.Type == "turn_aborted" && v.TurnID == ""):
		p.status = "idle"
		p.pendingHuman = ""
		if v.Type == "task_complete" && p.trigger != "" && p.input != ([32]byte{}) && v.Last != "" && len(v.Last) <= 32<<10 && p.registry.CodexComplete != nil {
			p.registry.CodexComplete(Session{Codex: true, SessionID: thread, T3ThreadID: p.t3}, p.input, v.Last)
		}
		p.trigger = ""
		p.input = [32]byte{}
	}
}

// T3 submits peer input as a prompt. Match only a dedicated turn, including the message UUID,
// so a steering message or a replay cannot forward an unrelated final answer.
func (p *CodexPipe) readPrompt(content json.RawMessage) {
	var parts []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(content, &parts) != nil || len(parts) == 0 {
		p.trigger = ""
		return
	}
	text := parts[0].Text
	noted := false
	if p.t3 != "" {
		if strings.HasPrefix(text, "# AGENTS.md instructions for ") || strings.HasPrefix(text, "<environment_context>") {
			return
		}
		text = t3Prompt(text)
		if noted = T3SenderNoted(text); noted {
			_, text, _ = strings.Cut(text, "\n\n")
		}
	}
	if p.input != ([32]byte{}) {
		p.trigger = ""
		return
	}
	if len(parts) == 1 && strings.HasPrefix(text, peerEnvelope) {
		p.input = sha256.Sum256([]byte(text))
		return
	}
	if p.t3 != "" && p.trigger == "user" && !noted && HumanPrompt(text) {
		if p.history {
			p.pendingHuman = p.turn
		} else {
			p.human = p.turn
		}
	}
	p.trigger = ""
}

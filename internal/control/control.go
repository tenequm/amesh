package control

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/tenequm/amesh/internal/config"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/mcpserver"
	"github.com/tenequm/amesh/internal/peercred"
	"github.com/tenequm/amesh/internal/registry"
)

const (
	joinRetry    = 500 * time.Millisecond
	joinRetryMax = 10 * time.Second
)

type meshService interface {
	AgentStop(ctx context.Context, id string, session registry.Session, text string, tasks, failure bool) error
	mcpserver.MeshBackend
	Status(*contract.DaemonStatus) error
	SessionKey(registry.Session) string
}
type laneService interface {
	mcpserver.LaneBackend
	LaneStatus(context.Context) []contract.DaemonStatusLanesItem
}

type daemon struct {
	ownsRelay func(string) bool
	cfg       config.Config
	registry  *registry.Registry
	lane      laneService
	mesh      meshService
	ctx       context.Context
	started   time.Time
	mu        sync.Mutex
	turns     map[registry.Key]*pendingTurn
	pipes     map[*registration]struct{}
	work      sync.WaitGroup
}

type registration struct {
	key    registry.Key
	parent string
	// bindAgy joins the mesh once a hook names the conversation of the pipe's agy process.
	bindAgy func(context.Context, registry.Session) error
}

type peerPID struct{}

func connContext(ctx context.Context, conn net.Conn) context.Context {
	u, ok := conn.(*net.UnixConn)
	if ok {
		cred, err := peercred.Read(u)
		if err == nil && int(cred.UID) == os.Geteuid() && cred.PID > 0 {
			return context.WithValue(ctx, peerPID{}, cred.PID)
		}
	}
	_ = conn.Close()
	return ctx
}

func listen(ctx context.Context, path string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "unix", path)
	if errors.Is(err, syscall.EADDRINUSE) {
		// The daemon lock serializes startup. Reclaim only a dead socket.
		fi, statErr := os.Lstat(path)
		if statErr == nil {
			if reclaimErr := removeStaleSocket(ctx, path, fi); reclaimErr != nil {
				return nil, reclaimErr
			}
			l, err = lc.Listen(ctx, "unix", path)
		}
	}
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0o600); err != nil {
		_ = l.Close()
		return nil, err
	}
	return l, nil
}

func removeStaleSocket(ctx context.Context, path string, observed os.FileInfo) error {
	if observed.Mode()&os.ModeSocket == 0 || int(observed.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
		return syscall.EADDRINUSE
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if err == nil {
		_ = conn.Close()
		return syscall.EADDRINUSE
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return syscall.EADDRINUSE
	}
	current, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(observed, current) || int(current.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
		return syscall.EADDRINUSE
	}
	return os.Remove(path)
}

func Serve(ctx context.Context, cfg config.Config, sessions *registry.Registry, lane laneService, mesh meshService, ownsRelay func(string) bool) error {
	if err := sessions.SelfCheck(ctx); err != nil {
		return fmt.Errorf("registry startup check: %w", err)
	}
	l, err := listen(ctx, cfg.SocketPath)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d := &daemon{ownsRelay: ownsRelay, cfg: cfg, registry: sessions, lane: lane, mesh: mesh, ctx: ctx, started: time.Now(), pipes: make(map[*registration]struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /amesh/mcp", d.upgrade)
	mux.HandleFunc("POST /amesh/hooks", d.hook)
	mux.HandleFunc("GET /amesh/status", d.status)
	server := &http.Server{Handler: mux, ConnContext: connContext, BaseContext: func(net.Listener) context.Context { return ctx }, ReadHeaderTimeout: 5 * time.Second}
	done := make(chan struct{})
	go func() { defer close(done); <-ctx.Done(); _ = server.Shutdown(context.WithoutCancel(ctx)) }()
	err = server.Serve(l)
	cancel()
	<-done
	d.work.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type localError struct {
	code    contract.LocalErrorError
	message string
}

func (e localError) Error() string { return e.message }

func reject(w http.ResponseWriter, status int, code contract.LocalErrorError, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(contract.LocalError{Error: code, Message: message})
}

func (d *daemon) meshExcluded(s registry.Session) bool {
	return s.MeshExcluded(d.cfg.ExcludeRoots)
}

func mode(r *http.Request) (string, bool, error) {
	if r.Method != http.MethodGet || r.ProtoMajor != 1 || r.ProtoMinor != 1 || !strings.EqualFold(r.Header.Get("Upgrade"), "mcp-stdio") || !headerToken(r.Header.Values("Connection"), "Upgrade") {
		return "", false, errors.New("expected an HTTP/1.1 mcp-stdio upgrade")
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return "", false, err
	}
	for k := range q {
		if k != "arg" && k != "reconnect" && k != "t3Thread" && k != "launch" {
			return "", false, fmt.Errorf("unknown parameter %q", k)
		}
	}
	if v, ok := q["reconnect"]; ok && (len(v) != 1 || v[0] != "1") {
		return "", false, errors.New("invalid reconnect parameter")
	}
	if ids, ok := q["t3Thread"]; ok && (len(ids) != 1 || !registry.ValidT3ThreadID(ids[0]) || q.Has("arg")) {
		return "", false, errors.New("invalid T3 thread id")
	}
	if ids, ok := q["launch"]; ok && (len(ids) != 1 || ids[0] == "" || q.Has("arg") || q.Has("t3Thread")) {
		return "", false, errors.New("invalid launch")
	}
	args := q["arg"]
	if len(args) == 0 {
		return "", q.Has("reconnect"), nil
	}
	if len(args) == 2 && args[0] == "--parent" && args[1] != "" && utf8.ValidString(args[1]) && utf8.RuneCountInString(args[1]) <= 200 {
		return args[1], q.Has("reconnect"), nil
	}
	return "", false, fmt.Errorf("unknown or malformed argument %q", args[0])
}

func headerToken(values []string, want string) bool {
	for _, v := range values {
		for token := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(strings.TrimSpace(token), want) {
				return true
			}
		}
	}
	return false
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

const (
	pipeAdmissionWait = 3 * time.Second
	pipeAdmissionPoll = 100 * time.Millisecond
)

// A Claude Code or Codex session started by agy may not be registered yet, so agy only answers for its direct children.
var errAgyPending = errors.New("agy did not start this pipe directly, or its directory is unknown")

func (d *daemon) resolvePipe(ctx context.Context, pid int) (registry.Session, error) {
	deadline := time.Now().Add(pipeAdmissionWait)
	for {
		s, err := d.registry.Resolve(ctx, pid)
		remaining := time.Until(deadline)
		if err == nil && s.Agy && (s.CWD == "" || pid != s.PID && !d.registry.Child(pid, s.PID)) {
			err = errAgyPending
		}
		if !registry.PendingEntry(err) && !errors.Is(err, errAgyPending) || pid <= 0 || remaining <= 0 {
			return s, err
		}
		select {
		case <-ctx.Done():
			return registry.Session{}, errors.Join(err, ctx.Err())
		case <-time.After(min(pipeAdmissionPoll, remaining)):
		}
	}
}

// joinT3 repeats a failed join, because a T3 thread that never calls a tool has no other way into the mesh.
func joinT3(ctx context.Context, log *slog.Logger, cause error, join func() error) {
	log.Info("T3 thread not joined yet", "cause", cause)
	for wait := joinRetry; ; wait = min(2*wait, joinRetryMax) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if err := join(); err == nil || errors.Is(err, os.ErrPermission) {
			return
		}
	}
}

func (d *daemon) upgrade(w http.ResponseWriter, r *http.Request) {
	pid, _ := r.Context().Value(peerPID{}).(int)
	log := slog.With("pid", pid)
	parent, reconnect, err := mode(r)
	defer func() {
		if err != nil {
			log.Warn("pipe upgrade refused", "cause", err)
		}
	}()
	if err != nil {
		reject(w, 400, contract.LocalErrorErrorBadRequest, err.Error())
		return
	}
	var codex *registry.CodexPipe
	launch := r.URL.Query().Get("launch")
	if launch != "" {
		codex = d.registry.OpenCodexAgent(pid, launch)
		if codex == nil {
			reject(w, 403, contract.LocalErrorErrorNotInSession, "Unknown agent.")
			return
		}
	} else if parent == "" {
		codex = d.registry.OpenCodexPipe(r.Context(), pid, r.URL.Query().Get("t3Thread"))
	}
	var s registry.Session
	var pending error
	if codex != nil {
		defer codex.Close()
		s, err = codex.Session(r.Context(), "")
		if errors.Is(err, os.ErrNotExist) {
			pending, err = err, nil
		}
	} else {
		s, err = d.resolvePipe(r.Context(), pid)
	}
	if err == nil && s.Agy && parent != "" {
		err = errors.New("agy cannot be a lane child")
	}
	if err != nil {
		reject(w, 403, contract.LocalErrorErrorNotInSession, "This only works inside a Claude Code, Codex or agy session.")
		return
	}
	if parent == "" {
		if root, excluded := s.MeshExclusionRoot(d.cfg.ExcludeRoots); excluded {
			err = errors.New("excluded")
			log = log.With("root", root)
			reject(w, 403, contract.LocalErrorErrorExcluded, "amesh is turned off for this directory.")
			return
		}
	}
	if id := r.URL.Query().Get("t3Thread"); id != "" && parent == "" && codex == nil && s.Entrypoint == registry.T3Entrypoint {
		// A session started inside a T3 thread inherits its entrypoint and thread id, so only a top-level process may claim the thread.
		if nested, e := d.registry.Nested(r.Context(), s.PID); e == nil && !nested {
			s.T3ThreadID = id
		} else {
			log.Info("T3 thread id ignored", "nested", nested, "error", e)
		}
	}
	var handle io.Closer
	if parent == "" && (codex == nil || s.Codex) && (!s.Agy || s.T3ThreadID != "" || s.SessionID != "" && s.Entrypoint != registry.T3Entrypoint) {
		handle, err = d.mesh.Connect(r.Context(), s)
	} else if parent != "" {
		handle, err = d.lane.Connect(r.Context(), s, parent)
	}
	if err != nil && codex != nil && s.T3ThreadID != "" {
		// T3 Code can start a thread's Codex while its previous session is still closing, so joinT3 tries again.
		handle, pending, err = nil, err, nil
	}
	if err != nil {
		http.Error(w, "cannot register session", http.StatusServiceUnavailable)
		return
	}
	// Deferred before the member's close, so a stopping daemon keeps its state open until that close is saved.
	d.work.Add(1)
	defer d.work.Done()
	var bindMu sync.Mutex
	closed := false
	defer func() {
		bindMu.Lock()
		defer bindMu.Unlock()
		closed = true
		if handle != nil {
			_ = handle.Close()
		}
	}()
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	stop := context.AfterFunc(d.ctx, func() { _ = conn.Close() })
	defer stop()
	// The caller holds bindMu.
	bind := func(ctx context.Context, current registry.Session) error {
		if handle != nil && s.MeshKey() == current.MeshKey() {
			return nil
		}
		if handle != nil {
			_ = handle.Close()
			handle = nil
		}
		next, e := d.mesh.Connect(ctx, current)
		if e != nil {
			return e
		}
		handle, s = next, current
		return nil
	}
	reg := &registration{key: s.Key, parent: parent}
	if s.Agy {
		key, thread := s.Key, s.T3ThreadID
		reg.bindAgy = func(ctx context.Context, current registry.Session) error {
			if current.Key != key || current.Entrypoint == registry.T3Entrypoint && thread == "" {
				return errors.New("registered caller changed")
			}
			current.T3ThreadID = thread
			bindMu.Lock()
			defer bindMu.Unlock()
			if closed {
				return nil
			}
			// The mesh drops a member while its directory is excluded, or when a second process that had the conversation exits.
			if handle != nil && !d.mesh.IsMember(key) {
				_ = handle.Close()
				handle = nil
			}
			return bind(ctx, current)
		}
	}
	d.mu.Lock()
	d.pipes[reg] = struct{}{}
	d.mu.Unlock()
	defer func() { d.mu.Lock(); delete(d.pipes, reg); d.mu.Unlock() }()
	if _, err = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: mcp-stdio\r\n\r\n"); err != nil {
		return
	}
	if err = rw.Flush(); err != nil {
		return
	}
	if pending != nil && codex.T3() {
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		d.work.Go(func() {
			joinT3(ctx, log, pending, func() error {
				bindMu.Lock()
				defer bindMu.Unlock()
				if closed || handle != nil {
					return nil
				}
				current, e := codex.Session(ctx, "")
				if e != nil {
					return e
				}
				if d.meshExcluded(current) {
					return nil
				}
				if e = bind(ctx, current); e != nil {
					return e
				}
				d.mu.Lock()
				reg.key = current.Key
				d.mu.Unlock()
				return nil
			})
		})
	}
	caller := func(ctx context.Context) (registry.Session, error) {
		if codex != nil {
			bindMu.Lock()
			defer bindMu.Unlock()
			meta := mcpserver.CodexCall(ctx)
			if meta.Source != "" && meta.Source != "user" {
				return registry.Session{}, errors.New("peer messaging is for user threads only")
			}
			if meta.Thread == "" {
				return registry.Session{}, errors.New("missing Codex thread identity")
			}
			current, e := codex.Session(ctx, meta.Thread)
			if e != nil {
				return registry.Session{}, e
			}
			if d.meshExcluded(current) {
				return registry.Session{}, errors.New("amesh is turned off for this directory")
			}
			if current.LaunchSession == "" {
				if e = bind(ctx, current); e != nil {
					return registry.Session{}, e
				}
			}
			d.mu.Lock()
			reg.key = current.Key
			d.mu.Unlock()
			// T3 sender notes are visible only in the rollout, not in tool metadata.
			if current.T3ThreadID != "" {
				_ = d.mesh.HumanTurn(ctx, current)
			} else if meta.Turn != "" && meta.Trigger == "user" && meta.Message == "" {
				current.HumanTurn = meta.Turn
				_ = d.mesh.HumanTurn(ctx, current)
			}
			return current, nil
		}
		if reg.bindAgy != nil {
			current, e := d.registry.AgyCall(reg.key, mcpserver.AgyCall(ctx))
			if e != nil {
				return registry.Session{}, e
			}
			if d.meshExcluded(current) {
				return registry.Session{}, errors.New("amesh is turned off for this directory")
			}
			if e = reg.bindAgy(ctx, current); e != nil {
				return registry.Session{}, e
			}
			_ = d.mesh.HumanTurn(ctx, current)
			return current, nil
		}
		current, e := d.registry.Resolve(ctx, pid)
		if e != nil {
			return registry.Session{}, e
		}
		if current.Key != s.Key || (parent == "" && d.meshExcluded(current)) {
			return registry.Session{}, errors.New("registered caller changed")
		}
		return current, nil
	}
	_ = mcpserver.Serve(r.Context(), &bufferedConn{conn, rw.Reader}, caller, parent, reconnect, d.lane, d.mesh)
}

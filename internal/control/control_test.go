package control

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tenequm/amesh/internal/config"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/hub/hubtest"

	"github.com/tenequm/amesh/internal/mcpserver"

	"github.com/tenequm/amesh/internal/registry"
)

func request(t *testing.T, query string) *http.Request {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/amesh/mcp?"+query, nil)
	r.Header.Set("Connection", "keep-alive, Upgrade")
	r.Header.Set("Upgrade", "mcp-stdio")
	return r
}

func TestUpgradeArgumentsAndRefusals(t *testing.T) {
	for _, q := range []string{"arg=--parnet", "reconnect=0", "reconnect=1&reconnect=1", "arg=--parent&arg=", "unknown=2", "t3Thread=-flag", "t3Thread=a&t3Thread=b", "launch=", "launch=a&launch=b", "launch=a&arg=--parent&arg=x", "arg=--parent&arg=x&t3Thread=a"} {
		if _, _, err := mode(request(t, q)); err == nil {
			t.Fatal(q)
		}
	}
	parent, reconnect, err := mode(request(t, "arg=--parent&arg=a%2Bb&reconnect=1"))
	if err != nil || parent != "a+b" || !reconnect {
		t.Fatal(parent, reconnect, err)
	}
	d := daemon{registry: registry.New(nil)}
	w := httptest.NewRecorder()
	d.upgrade(w, request(t, ""))
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
	if !(registry.Session{CWD: "/tmp/amesh-identity/sub"}).MeshExcluded([]string{"/tmp/amesh-identity"}) || (registry.Session{CWD: "/tmp/amesh-identity-other"}).MeshExcluded([]string{"/tmp/amesh-identity"}) {
		t.Fatal("directory boundary")
	}
	dir, key := liveEntry(t)
	var logs bytes.Buffer
	prior := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(prior)
	d.cfg.ExcludeRoots = []string{dir}
	d.registry = registry.New([]string{dir})
	r := request(t, "")
	w = httptest.NewRecorder()
	d.upgrade(w, r.WithContext(context.WithValue(r.Context(), peerPID{}, key.PID)))
	var refusal contract.LocalError
	if err := json.Unmarshal(w.Body.Bytes(), &refusal); err != nil || w.Code != http.StatusForbidden || refusal.Error != "excluded" {
		t.Fatal(w.Code, refusal, err)
	}
	if got := logs.String(); strings.Count(got, "pipe upgrade refused") != 1 || !strings.Contains(got, "cause=excluded") || !strings.Contains(got, "root="+dir) || !strings.Contains(got, fmt.Sprintf("pid=%d", key.PID)) {
		t.Fatal(got)
	}
}

type admissionLane struct{ laneService }

func (admissionLane) Connect(context.Context, registry.Session, string) (io.Closer, error) {
	return io.NopCloser(strings.NewReader("")), nil
}

func TestPipeWaitsForRegistryEntry(t *testing.T) {
	const socket = "admission.sock"
	const childSeat = "AMESH_TEST_ADMISSION_SEAT"
	connect := func() error {
		conn, err := dialPipe(t.Context(), socket, []string{"--parent", "parent"}, false)
		if err != nil {
			return err
		}
		return conn.Close()
	}
	writeEntry := func(dir string, pid int, withStatus bool) {
		t.Helper()
		start, err := registry.ProcessStart(pid)
		if err != nil {
			t.Fatal(err)
		}
		entry := map[string]any{"pid": pid, "procStart": start, "sessionId": strconv.Itoa(pid), "name": "lane", "cwd": dir, "messagingSocketPath": "/tmp/inbox.sock", "peerProtocol": 1}
		if withStatus {
			entry["status"] = "idle"
		}
		b, err := json.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "sessions", strconv.Itoa(pid)+".json"), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if seat := os.Getenv(childSeat); seat != "" {
		writeEntry(seat, os.Getpid(), true)
		if err := connect(); err != nil {
			t.Fatal(err)
		}
		return
	}

	t.Chdir(t.TempDir())
	seat := t.TempDir()
	if err := os.Mkdir(filepath.Join(seat, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	dirs := []string{t.TempDir(), seat}
	d := daemon{ctx: t.Context(), registry: registry.New(dirs), lane: admissionLane{}, pipes: make(map[*registration]struct{})}
	started := make(chan struct{}, 1)
	server := http.Server{ConnContext: connContext, ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Context().Value(peerPID{}) == os.Getpid() {
			started <- struct{}{}
		}
		d.upgrade(w, r)
	})}
	ln, err := listen(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close(); <-stopped; d.work.Wait() })
	first := make(chan error, 1)
	go func() { first <- connect() }()
	select {
	case <-started:
	case err := <-first:
		t.Fatalf("first pipe did not reach admission: %v", err)
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPipeWaitsForRegistryEntry$")
	cmd.Env = append(os.Environ(), childSeat+"="+seat, "GORACE=atexit_sleep_ms=0")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ready pipe: %v: %s", err, output)
	}
	writeEntry(seat, os.Getppid(), false)
	if err := <-first; err != nil {
		t.Fatalf("original pipe: %v", err)
	}
}

type admissionMesh struct {
	meshService
	admitted chan registry.Session
}

func (m admissionMesh) Connect(_ context.Context, s registry.Session) (io.Closer, error) {
	m.admitted <- s
	return io.NopCloser(strings.NewReader("")), nil
}

func TestPipeReportsT3Thread(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("T3CODE_THREAD_ID", "mcp:00000000-0000-4000-8000-000000000001")
	dir, key := liveEntry(t)
	mesh := admissionMesh{admitted: make(chan registry.Session, 1)}
	d := daemon{ctx: t.Context(), registry: registry.New([]string{dir}), mesh: mesh, pipes: make(map[*registration]struct{})}
	server := http.Server{ConnContext: connContext, ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(d.upgrade)}
	ln, err := listen(t.Context(), "test.sock")
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close(); <-stopped; d.work.Wait() })
	check := func(want string, reconnect bool) {
		t.Helper()
		c, e := dialPipe(t.Context(), "test.sock", nil, reconnect)
		if e != nil {
			t.Fatal(e)
		}
		_ = c.Close()
		if got := <-mesh.admitted; got.T3ThreadID != want || got.Key != key {
			t.Fatalf("admission %v, want thread %q", got.Key, want)
		}
	}
	check("", false)
	path := filepath.Join(dir, "sessions", strconv.Itoa(key.PID)+".json")
	entry, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	entry = bytes.Replace(entry, []byte(`"entrypoint":""`), []byte(`"entrypoint":"t3-code"`), 1)
	if err = os.WriteFile(path, entry, 0o600); err != nil {
		t.Fatal(err)
	}
	check("mcp:00000000-0000-4000-8000-000000000001", false)
	check("mcp:00000000-0000-4000-8000-000000000001", true)
	ppid := os.Getppid()
	start, err := registry.ProcessStart(ppid)
	if err != nil {
		t.Fatal(err)
	}
	outer, _ := json.Marshal(map[string]any{"pid": ppid, "procStart": start, "sessionId": "outer", "name": "outer", "cwd": dir, "messagingSocketPath": "/tmp/amesh-outer.sock", "peerProtocol": 1, "status": "idle", "entrypoint": "t3-code"})
	if err = os.WriteFile(filepath.Join(dir, "sessions", strconv.Itoa(ppid)+".json"), outer, 0o600); err != nil {
		t.Fatal(err)
	}
	check("", false)
}

type closingMesh struct {
	meshService
	closed atomic.Bool
}

func (m *closingMesh) Connect(context.Context, registry.Session) (io.Closer, error) {
	return closerFunc(func() { time.Sleep(100 * time.Millisecond); m.closed.Store(true) }), nil
}

func TestStoppingDaemonWaitsForMemberClose(t *testing.T) {
	t.Chdir(t.TempDir())
	dir, _ := liveEntry(t)
	mesh := new(closingMesh)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d := daemon{ctx: ctx, registry: registry.New([]string{dir}), mesh: mesh, pipes: make(map[*registration]struct{})}
	server := http.Server{ConnContext: connContext, ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(d.upgrade)}
	ln, err := listen(t.Context(), "test.sock")
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close(); <-stopped })
	conn, err := dialPipe(t.Context(), "test.sock", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cancel()
	d.work.Wait()
	if !mesh.closed.Load() {
		t.Fatal("the daemon stopped before its member was closed")
	}
}

type agentMesh struct {
	meshService
	t *testing.T
}

func (m agentMesh) Connect(context.Context, registry.Session) (io.Closer, error) {
	m.t.Error("agent pipe registered a session")
	return nil, errors.New("unexpected registration")
}

func (agentMesh) SpawnEnabled() bool { return false }

func (agentMesh) ListPeers(_ context.Context, s registry.Session, _ string, _ bool) (mcpserver.Directory, error) {
	return mcpserver.Directory{You: mcpserver.Identity{Name: "agent " + s.LaunchSession}}, nil
}

func TestLaunchedCodexPipe(t *testing.T) {
	const thread = "00000000-0000-4000-8000-000000000001"
	const socket = "agent.sock"
	const childDir = "AMESH_TEST_AGENT_DIR"
	if dir := os.Getenv(childDir); dir != "" {
		t.Chdir(dir)
		t.Setenv("T3CODE_THREAD_ID", "inherited")
		conn, err := dialPipe(t.Context(), socket, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err = io.WriteString(conn, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_peers","arguments":{},"_meta":{"threadId":"`+thread+`"}}}
`); err != nil {
			t.Fatal(err)
		}
		for {
			line, err := conn.reader.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(line, `"id":2`) {
				if !strings.Contains(line, "agent "+thread) {
					t.Fatal("wrong identity", line)
				}
				return
			}
		}
	}
	dir, home := t.TempDir(), t.TempDir()
	t.Chdir(dir)
	locks := filepath.Join(home, "thread-writer-locks")
	if err := os.Mkdir(locks, 0o700); err != nil {
		t.Fatal(err)
	}
	lock, err := os.Create(filepath.Join(locks, thread+".lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	sessions := registry.New(nil, home)
	sessions.CodexManaged = func(id string) (string, string) {
		if id == thread {
			return "launch", dir
		}
		return "", ""
	}
	sessions.CodexLaunch = func(id string) (registry.Session, bool) {
		return registry.Session{SessionID: id, LaunchSession: id, ConfigDir: home, Codex: true}, true
	}
	d := daemon{ctx: t.Context(), registry: sessions, mesh: agentMesh{t: t}, lane: admissionLane{}, pipes: make(map[*registration]struct{})}
	server := http.Server{ConnContext: connContext, ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(d.upgrade)}
	ln, err := listen(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close(); <-stopped; d.work.Wait() })
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLaunchedCodexPipe$")
	cmd.Env = append(os.Environ(), childDir+"="+dir, "AMESH_LAUNCH=launch", "GORACE=atexit_sleep_ms=0")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("agent pipe: %v: %s", err, output)
	}
}

func TestJoinT3(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	run := func(ctx context.Context, errs ...error) (int, time.Duration) {
		calls, start := 0, time.Now()
		joinT3(ctx, log, os.ErrNotExist, func() error {
			err := errs[min(calls, len(errs)-1)]
			calls++
			return err
		})
		return calls, time.Since(start)
	}
	synctest.Test(t, func(t *testing.T) {
		if calls, took := run(t.Context(), os.ErrNotExist, errors.New("taken"), nil); calls != 3 || took != 7*joinRetry {
			t.Fatal("wrong retries", calls, took)
		}
		if calls, _ := run(t.Context(), os.ErrPermission); calls != 1 {
			t.Fatal("retried a subagent", calls)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if calls, took := run(ctx, os.ErrNotExist); calls != 9 || took != time.Minute {
			t.Fatal("wrong backoff", calls, took)
		}
	})
}

type closerFunc func()

func (f closerFunc) Close() error { f(); return nil }

type lateMesh struct {
	meshService
	refused          atomic.Bool
	admitted, closed chan registry.Session
}

func (*lateMesh) SpawnEnabled() bool { return false }

func (m *lateMesh) Connect(_ context.Context, s registry.Session) (io.Closer, error) {
	if !m.refused.Swap(true) {
		return nil, errors.New("T3 thread already hosted by another session")
	}
	m.admitted <- s
	return closerFunc(func() { m.closed <- s }), nil
}

// A T3 thread that never calls a tool joins once its lock appears and the mesh accepts it, and leaves with its pipe.
func TestT3PipeJoinsWithoutCall(t *testing.T) {
	const thread, t3, socket = "00000000-0000-4000-8000-000000000001", "mcp:00000000-0000-4000-8000-000000000002", "late.sock"
	const child = "AMESH_TEST_LATE_PIPE"
	if os.Getenv(child) != "" {
		conn, err := dialPipe(t.Context(), socket, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		fmt.Println("connected")
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}
	dir, home := t.TempDir(), t.TempDir()
	t.Chdir(dir)
	locks := filepath.Join(home, "thread-writer-locks")
	if err := os.Mkdir(locks, 0o700); err != nil {
		t.Fatal(err)
	}
	lock, err := os.Create(filepath.Join(locks, thread+".lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	mesh := &lateMesh{admitted: make(chan registry.Session, 1), closed: make(chan registry.Session, 1)}
	d := daemon{ctx: t.Context(), registry: registry.New(nil, home), mesh: mesh, lane: admissionLane{}, pipes: make(map[*registration]struct{})}
	server := http.Server{ConnContext: connContext, ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(d.upgrade)}
	ln, err := listen(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close(); <-stopped; d.work.Wait() })

	// The shell stands in for T3 Code's app-server: it has the arguments, holds the lock file and starts the pipe.
	if err = os.WriteFile("app-server", []byte("\"$AMESH_TEST_BINARY\" '-test.run=^TestT3PipeJoinsWithoutCall$'\nexit $?\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	host := exec.CommandContext(t.Context(), "/bin/sh", "app-server", "-c", "thread_unload_delay_secs=0")
	host.Env = append(os.Environ(), child+"=1", "AMESH_TEST_BINARY="+os.Args[0], "T3CODE_THREAD_ID="+t3, "GORACE=atexit_sleep_ms=0")
	host.ExtraFiles = []*os.File{lock}
	in, err := host.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := host.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = host.Start(); err != nil {
		t.Fatal(err)
	}
	if line, e := bufio.NewReader(out).ReadString('\n'); e != nil || line != "connected\n" {
		t.Fatal("pipe did not open", line, e)
	}
	if len(mesh.admitted) != 0 || mesh.refused.Load() {
		t.Fatal("joined without a lock")
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	wait := func(c chan registry.Session, what string) registry.Session {
		t.Helper()
		select {
		case s := <-c:
			return s
		case <-time.After(30 * time.Second):
			t.Fatal(what)
			return registry.Session{}
		}
	}
	s := wait(mesh.admitted, "never joined")
	if s.SessionID != thread || s.T3ThreadID != t3 {
		t.Fatal("wrong session", s)
	}
	d.mu.Lock()
	for reg := range d.pipes {
		if reg.key != s.Key {
			t.Error("status does not know the joined pipe", reg.key)
		}
	}
	d.mu.Unlock()
	_ = in.Close()
	if got := wait(mesh.closed, "member kept after its pipe closed"); got.Key != s.Key {
		t.Fatal("released another member", got)
	}
	if err = host.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestPipeT3ThreadFallsBackForOlderDaemon(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("T3CODE_THREAD_ID", "mcp:00000000-0000-4000-8000-000000000001")
	queries := make(chan url.Values, 3)
	server := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries <- r.URL.Query()
		if r.URL.Query().Has("t3Thread") {
			reject(w, 400, contract.LocalErrorErrorBadRequest, `unknown parameter "t3Thread"`)
			return
		}
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: mcp-stdio\r\n\r\n")
		_ = rw.Flush()
	})}
	ln, err := listen(t.Context(), "test.sock")
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close(); <-stopped })
	dial := func() {
		t.Helper()
		c, e := dialPipe(t.Context(), "test.sock", nil, false)
		if e != nil {
			t.Fatal(e)
		}
		_ = c.Close()
	}
	dial()
	if first, second := <-queries, <-queries; !first.Has("t3Thread") || second.Has("t3Thread") {
		t.Fatal("no fallback without the thread id", first, second)
	}
	t.Setenv("T3CODE_THREAD_ID", "-flag")
	dial()
	if q := <-queries; q.Has("t3Thread") || len(queries) != 0 {
		t.Fatal("an invalid thread id was offered", q)
	}
}

func TestUnregisteredPipeRefusedAfterBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		prior := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
		defer slog.SetDefault(prior)
		d := daemon{registry: registry.New([]string{t.TempDir()})}
		r := request(t, "")
		w := httptest.NewRecorder()
		start := time.Now()
		d.upgrade(w, r.WithContext(context.WithValue(r.Context(), peerPID{}, os.Getpid())))
		var refusal contract.LocalError
		if err := json.Unmarshal(w.Body.Bytes(), &refusal); err != nil || w.Code != http.StatusForbidden || refusal.Error != contract.LocalErrorErrorNotInSession {
			t.Fatal(w.Code, refusal, err)
		}
		if elapsed := time.Since(start); elapsed != pipeAdmissionWait {
			t.Fatalf("refused after %s", elapsed)
		}
		if got := logs.String(); strings.Count(got, "pipe upgrade refused") != 1 || !strings.Contains(got, fmt.Sprintf("pid=%d", os.Getpid())) || !strings.Contains(got, "no live Claude session") {
			t.Fatal(got)
		}
	})
}

func TestInitialDialBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refusal := localError{contract.LocalErrorErrorNotInSession, "try inside a session"}
		attempts := 0
		start := time.Now()
		_, err := initialDial(t.Context(), func(ctx context.Context) (*bufferedConn, error) {
			attempts++
			if attempts == 1 {
				time.Sleep(3 * time.Second)
				return nil, refusal
			}
			<-ctx.Done()
			return nil, ctx.Err()
		})
		if !errors.Is(err, refusal) || err.Error() != refusal.Error() || attempts != 2 || time.Since(start) != 10*time.Second {
			t.Fatal(attempts, time.Since(start), err)
		}

		for _, terminal := range []error{
			os.ErrNotExist,
			localError{contract.LocalErrorErrorExcluded, refusal.message},
			localError{contract.LocalErrorErrorBadRequest, refusal.message},
		} {
			start := time.Now()
			_, err := initialDial(t.Context(), func(context.Context) (*bufferedConn, error) { return nil, terminal })
			if !errors.Is(err, terminal) || time.Since(start) != 0 {
				t.Fatal(time.Since(start), err)
			}
		}
	})
}

func TestReconnectBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var times []time.Duration
		start := time.Now()
		_, err := redial(t.Context(), func(context.Context) (*bufferedConn, error) {
			times = append(times, time.Since(start))
			return nil, os.ErrNotExist
		})
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 30*time.Second || len(times) < 5 || times[0] != 250*time.Millisecond || times[1] != 750*time.Millisecond || times[4]-times[3] != 2*time.Second {
			t.Fatal(times, err)
		}
	})
}

func TestPipeForwardsArgvAndBytes(t *testing.T) {
	t.Chdir(t.TempDir())
	socket := "amesh-identity.sock"
	ln, e := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if e != nil {
		t.Fatal(e)
	}
	defer ln.Close()
	done := make(chan error, 1)
	go func() {
		c, err := ln.AcceptUnix()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		reader := bufio.NewReader(c)
		req, err := http.ReadRequest(reader)
		if err != nil {
			done <- err
			return
		}
		if !slices.Equal(req.URL.Query()["arg"], []string{"--parent", "x +&/"}) {
			done <- errors.New("changed argv")
			return
		}
		_, err = c.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: mcp-stdio\r\n\r\nearly\n"))
		if err == nil {
			_, err = io.Copy(c, reader)
		}
		done <- err
	}()
	var out bytes.Buffer
	err := Pipe(t.Context(), socket, []string{"--parent", "x +&/"}, strings.NewReader("one\x00two\n"), &out)
	if err != nil || out.String() != "early\none\x00two\n" {
		t.Fatal(out.String(), err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestPipeRetriesInitialNotInSession(t *testing.T) {
	t.Chdir(t.TempDir())
	const socket = "initial.sock"
	ln, err := listen(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	server := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("reconnect") || !slices.Equal(r.URL.Query()["arg"], []string{"--parent", "parent"}) {
			t.Errorf("unexpected query %q", r.URL.RawQuery)
		}
		if attempts.Add(1) == 1 {
			reject(w, http.StatusForbidden, contract.LocalErrorErrorNotInSession, "registry entry unavailable")
			return
		}
		conn, rw, hijackErr := http.NewResponseController(w).Hijack()
		if hijackErr != nil {
			t.Error(hijackErr)
			return
		}
		defer conn.Close()
		if _, writeErr := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: mcp-stdio\r\n\r\n"); writeErr != nil {
			t.Error(writeErr)
			return
		}
		if _, copyErr := io.Copy(conn, rw.Reader); copyErr != nil {
			t.Error(copyErr)
		}
	})}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close(); <-stopped })
	var out bytes.Buffer
	err = Pipe(t.Context(), socket, []string{"--parent", "parent"}, strings.NewReader("initialize\n"), &out)
	if err != nil || out.String() != "initialize\n" {
		t.Fatal(out.String(), err)
	}
}

func TestPipeAnswersRequestsLostWithDaemon(t *testing.T) {
	t.Chdir(t.TempDir())
	const socket = "lost.sock"
	ln, err := listen(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accept := func() (net.Conn, *bufio.Reader) {
		t.Helper()
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			t.Fatal(acceptErr)
		}
		in := bufio.NewReader(conn)
		if _, acceptErr = http.ReadRequest(in); acceptErr != nil {
			t.Fatal(acceptErr)
		}
		if _, acceptErr = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: mcp-stdio\r\n\r\n"); acceptErr != nil {
			t.Fatal(acceptErr)
		}
		return conn, in
	}
	stdin, input := io.Pipe()
	output, stdout := io.Pipe()
	defer output.Close()
	done := make(chan error, 1)
	go func() { done <- Pipe(t.Context(), socket, nil, stdin, stdout) }()
	conn, in := accept()
	out := bufio.NewReader(output)
	for _, line := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":"a\/b","method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call"}`,
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2}}`,
		`{"jsonrpc":"2.0","id":7,"result":{}}`,
		`{"jsonrpc":"2.0","id":"three","method":"tools/call"}`,
	} {
		if _, err = io.WriteString(input, line+"\n"); err != nil {
			t.Fatal(err)
		}
		if got, readErr := in.ReadString('\n'); readErr != nil || got != line+"\n" {
			t.Fatal(got, readErr)
		}
	}
	answers := []string{`{"jsonrpc":"2.0","id":1,"result":{}}` + "\n", `{"jsonrpc":"2.0","id":"a/b","result":{}}` + "\n"}
	if _, err = io.WriteString(conn, strings.Join(answers, "")+`{"jsonrpc":"2.0","id":"thr`); err != nil {
		t.Fatal(err)
	}
	for _, answer := range answers {
		if got, readErr := out.ReadString('\n'); readErr != nil || got != answer {
			t.Fatal(got, readErr)
		}
	}
	_ = conn.Close()
	var lost struct {
		ID    string `json:"id"`
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if line, readErr := out.ReadBytes('\n'); readErr != nil || json.Unmarshal(line, &lost) != nil || lost.ID != "three" || lost.Error.Message != lostRequest {
		t.Fatal(string(line), readErr)
	}
	conn, in = accept()
	defer conn.Close()
	const next = `{"jsonrpc":"2.0","id":4,"method":"tools/call"}` + "\n"
	if _, err = io.WriteString(input, next); err != nil {
		t.Fatal(err)
	}
	if got, readErr := in.ReadString('\n'); readErr != nil || got != next {
		t.Fatal(got, readErr)
	}
	const last = `{"jsonrpc":"2.0","id":4,"result":{}}` + "\n"
	if _, err = io.WriteString(conn, last); err != nil {
		t.Fatal(err)
	}
	if got, readErr := out.ReadString('\n'); readErr != nil || got != last {
		t.Fatal(got, readErr)
	}
	_ = input.Close()
	if _, err = in.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected stdin EOF, got %v", err)
	}
	_ = conn.Close()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestPipeCancelWithBlockedStdout(t *testing.T) {
	t.Chdir(t.TempDir())
	const socket = "pipe.sock"
	ln, err := listen(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	reader, stdout := io.Pipe()
	defer reader.Close()
	defer stdout.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Pipe(ctx, socket, nil, strings.NewReader(""), stdout) }()

	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	in := bufio.NewReader(conn)
	if _, err := http.ReadRequest(in); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: mcp-stdio\r\n\r\nok\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := in.ReadByte(); err != io.EOF {
		t.Fatalf("expected stdin EOF, got %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Pipe waited for blocked stdout after cancellation")
	}
}

func TestPipeStopsOnOutputError(t *testing.T) {
	for _, tc := range []struct {
		err, want error
	}{
		{io.EOF, nil},
		{io.ErrClosedPipe, nil},
		{net.ErrClosed, nil},
		{syscall.EPIPE, nil},
		{io.ErrShortWrite, io.ErrShortWrite},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			conn, daemon := net.Pipe()
			defer daemon.Close()
			reader, stdout := io.Pipe()
			defer stdout.Close()
			reader.CloseWithError(fmt.Errorf("stdout: %w", tc.err))
			go func() { _, _ = io.WriteString(daemon, "response\n") }()
			needInput := true
			stop, err := forward(t.Context(), &bufferedConn{conn, bufio.NewReader(conn)}, nil, nil, stdout, &needInput, new(openRequests))
			if !stop || !errors.Is(err, tc.want) {
				t.Fatalf("forward returned stop=%t err=%v, want stop=true err=%v", stop, err, tc.want)
			}
		})
	}
}

type humanBackend struct {
	mcpserver.MeshBackend
	human       chan registry.Session
	member      registry.Key
	memberSince time.Time
}

func (b humanBackend) Status(s *contract.DaemonStatus) error {
	s.Sessions = append(s.Sessions, contract.DaemonStatusSessionsItem{Key: b.member.MeshKey(), Address: "amesh-a2@project:mac", Role: "member"})
	return nil
}

func (b humanBackend) IsMember(key registry.Key) bool {
	return b.member == key && !time.Now().Before(b.memberSince)
}

func (humanBackend) AgentStop(context.Context, string, registry.Session, string, bool, bool) error {
	return nil
}
func (humanBackend) SessionKey(s registry.Session) string { return s.MeshKey() }

func (humanBackend) OwnsRelay(addr string) bool { return addr == "uds:/tmp/amesh-identity-relay.sock" }

func (b humanBackend) HumanTurn(_ context.Context, s registry.Session) error {
	b.human <- s
	return nil
}

func TestFirstPromptHookWithoutStatus(t *testing.T) {
	dir, key := liveEntry(t)
	path := filepath.Join(dir, "sessions", strconv.Itoa(key.PID)+".json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, bytes.Replace(raw, []byte(`,"status":"idle"`), nil, 1), 0o600); err != nil {
		t.Fatal(err)
	}
	d := daemon{ctx: t.Context(), registry: registry.New([]string{dir}), mesh: humanBackend{member: key}}
	ctx := context.WithValue(t.Context(), peerPID{}, key.PID)
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/amesh/hooks", strings.NewReader(`{"hook_event_name":"UserPromptSubmit","session_id":"id","prompt":"hello"}`))
	w := httptest.NewRecorder()
	d.hook(w, r)
	if w.Code != http.StatusAccepted {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestHookGuardAndHumanTurns(t *testing.T) {
	dir, key := liveEntry(t)
	dirs := []string{t.TempDir(), dir}
	sessions := registry.New(dirs)
	s, err := sessions.Resolve(t.Context(), key.PID)
	if err != nil {
		t.Fatal(err)
	}
	backend := humanBackend{human: make(chan registry.Session, 1), member: key}
	d := daemon{ctx: t.Context(), cfg: config.Config{ClaudeConfigDirs: dirs}, mesh: &backend, ownsRelay: backend.OwnsRelay, registry: sessions}
	if s.FromMode != "" {
		t.Fatal("classified before first hook")
	}
	call := func(input string, code int) {
		t.Helper()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/amesh/hooks", strings.NewReader(input))
		w := httptest.NewRecorder()
		d.applyHook(w, r, s)
		if w.Code != code || (code == 200 && w.Body.String() != denySubagent) || ((code == 204 || code == 202) && w.Body.Len() != 0) {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	for _, tool := range []string{"list_peers", "send_message", "send_to_parent"} {
		call(fmt.Sprintf(`{"hook_event_name":"PreToolUse","session_id":"claimed","tool_name":"mcp__amesh__%s","agent_id":""}`, tool), 200)
	}
	call(`{"hook_event_name":"PreToolUse","session_id":"claimed","tool_name":"mcp__amesh__list_peers"}`, 204)
	prompt := func(p string) string {
		return fmt.Sprintf(`{"hook_event_name":"UserPromptSubmit","session_id":"claimed","prompt":%q}`, p)
	}
	for _, p := range []string{"<task-notification>", "<agent-message from", "<cross-session-message from"} {
		call(prompt(p), 204)
	}
	call(prompt("hello"), 202)
	d.work.Wait()
	if len(backend.human) != 0 {
		t.Fatal("reported without transcript")
	}
	transcript := filepath.Join(dir, "projects", "amesh-identity", "id.jsonl")
	if e := os.MkdirAll(filepath.Dir(transcript), 0o700); e != nil {
		t.Fatal(e)
	}
	row := `{"type":"user","sessionId":"id","promptId":"candidate","message":{"content":"hello"},"origin":{"kind":"human"}}` + "\n"
	if e := os.WriteFile(transcript, []byte(row), 0o600); e != nil {
		t.Fatal(e)
	}
	call(fmt.Sprintf(`{"session_id":"claimed","hook_event_name":"UserPromptSubmit","prompt":"hello","prompt_id":"candidate","transcript_path":%q,"permission_mode":"bypassPermissions"}`, transcript), 202)
	file, err := os.OpenFile(transcript, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteString(row); err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	d.work.Wait()
	if got := <-backend.human; got.SessionID != "id" || got.FromMode != "bypass" {
		t.Fatal(got)
	}
	call(`{"hook_event_name":"PreToolUse","session_id":"id","tool_name":"SendMessage","agent_id":"sub","tool_input":{"to":"uds:/tmp/amesh-identity-relay.sock"}}`, 200)
	call(`{"hook_event_name":"PreToolUse","session_id":"id","tool_name":"SendMessage","agent_id":"sub","tool_input":{"to":"uds:/tmp/amesh-identity-other.sock"}}`, 204)
	call(`{"hook_event_name":"PreToolUse","session_id":"id","tool_name":"SendMessage","tool_input":{"to":"uds:/tmp/amesh-identity-relay.sock"}}`, 204)
	if current, err := sessions.Resolve(t.Context(), key.PID); err != nil || current.FromMode != "prompting" {
		t.Fatal("hook without bypass permission retained elevated class", current, err)
	}
	call(`{"hook_event_name":"PreToolUse","session_id":"id","tool_name":"SendMessage","agent_id":"sub","permission_mode":"bypassPermissions"}`, 204)
	if current, err := sessions.Resolve(t.Context(), key.PID); err != nil || current.FromMode != "prompting" {
		t.Fatal(current, err)
	}
	d.cfg.ExcludeRoots = []string{dir}
	call(prompt("hello"), 204)
	d.cfg.ExcludeRoots = nil
	backend.member = registry.Key{}
	d.pipes = map[*registration]struct{}{{key: key, parent: "parent"}: {}}
	call(prompt("hello"), 204)
	clear(d.pipes)
	call(prompt("hello"), 204)
	call("{}", 400)
}

func TestPromptBeforeMembership(t *testing.T) {
	for _, tc := range []struct {
		name, entrypoint string
		bindFirst, bind  bool
		wantStatus       int
	}{
		{"row_first", registry.T3Entrypoint, false, true, 202},
		{"membership_first", registry.T3Entrypoint, true, true, 202},
		{"membership_timeout", registry.T3Entrypoint, false, false, 202},
		{"ordinary_nonmember", "cli", false, false, 204},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, key := liveEntryWithEntrypoint(t, tc.entrypoint)
			sessions := registry.New([]string{dir})
			s, err := sessions.Resolve(t.Context(), key.PID)
			if err != nil {
				t.Fatal(err)
			}
			transcript := filepath.Join(dir, "projects", "example", "id.jsonl")
			if err = os.MkdirAll(filepath.Dir(transcript), 0o700); err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				backend := humanBackend{human: make(chan registry.Session, 2)}
				if tc.bind {
					backend.member = key
					backend.memberSince = start.Add(2 * time.Second)
				}
				d := daemon{ctx: t.Context(), registry: sessions, mesh: &backend}
				input := fmt.Sprintf(`{"hook_event_name":"UserPromptSubmit","session_id":"id","prompt_id":"candidate","prompt":"hello","transcript_path":%q}`, transcript)
				w := httptest.NewRecorder()
				d.applyHook(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/amesh/hooks", strings.NewReader(input)), s)
				if w.Code != tc.wantStatus {
					t.Fatalf("hook status %d, want %d", w.Code, tc.wantStatus)
				}
				synctest.Wait()
				if tc.bindFirst {
					time.Sleep(3 * time.Second)
					synctest.Wait()
				}
				if err := os.WriteFile(transcript, []byte(`{"type":"user","sessionId":"id","promptId":"candidate","message":{"content":"hello"},"origin":{"kind":"human"}}`+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Second)
				synctest.Wait()
				if !tc.bindFirst && len(backend.human) != 0 {
					t.Fatal("reported before membership")
				}
				d.work.Wait()
				if !tc.bind && tc.wantStatus == http.StatusAccepted && time.Since(start) != 30*time.Second {
					t.Fatalf("confirmation ended after %s", time.Since(start))
				}
				if tc.bind {
					if len(backend.human) != 1 || (<-backend.human).Key != key {
						t.Fatal("expected one report for the admitted process")
					}
				} else if len(backend.human) != 0 {
					t.Fatal("reported without membership")
				}
			})
		})
	}
}

func liveEntry(t *testing.T) (string, registry.Key) {
	t.Helper()
	return liveEntryWithEntrypoint(t, "")
}

func liveEntryWithEntrypoint(t *testing.T, entrypoint string) (string, registry.Key) {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	pid := os.Getpid()
	var start string
	if runtime.GOOS == "darwin" {
		cmd := exec.CommandContext(ctx, "ps", "-o", "lstart=", "-p", strconv.Itoa(pid))
		cmd.Env = append(os.Environ(), "LC_ALL=C", "TZ=UTC")
		out, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		start = strings.TrimSpace(string(out))
	} else {
		b, err := os.ReadFile("/proc/self/stat")
		if err != nil {
			t.Fatal(err)
		}
		start = strings.Fields(string(b[strings.LastIndexByte(string(b), ')')+1:]))[19]
	}

	if err := os.Mkdir(filepath.Join(dir, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	entry := map[string]any{"pid": pid, "procStart": start, "sessionId": "id", "entrypoint": entrypoint, "name": "amesh-identity", "cwd": dir, "messagingSocketPath": "/tmp/amesh-identity.sock", "peerProtocol": 1, "status": "idle"}
	b, _ := json.Marshal(entry)
	if err := os.WriteFile(filepath.Join(dir, "sessions", strconv.Itoa(pid)+".json"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, registry.Key{PID: pid, ProcStart: start}
}

func TestStatusShowsSeatsAndConnectedPipes(t *testing.T) {
	dir, key := liveEntry(t)
	if err := os.Mkdir(filepath.Join(dir, "sessions", strconv.Itoa(os.Getppid())+".json"), 0o700); err != nil {
		t.Fatal(err)
	}
	dirs := []string{dir, filepath.Join(dir, "empty")}
	d := daemon{mesh: humanBackend{member: key}, registry: registry.New(dirs), cfg: config.Config{ClaudeConfigDirs: dirs}, started: time.Now(), pipes: map[*registration]struct{}{{key: key}: {}, {key: key, parent: "parent"}: {}}}
	w := httptest.NewRecorder()
	d.status(w, request(t, ""))
	var got struct {
		Dirs    []contract.DaemonStatusConfigDirsItem `json:"configDirs"`
		Pipes   []pipeStatus                          `json:"pipes"`
		Members []contract.DaemonStatusSessionsItem   `json:"sessions"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Dirs) != 2 || got.Dirs[0].Sessions != 1 || got.Dirs[1].Sessions != 0 || len(got.Pipes) != 2 || got.Pipes[1].Parent != "parent" || len(got.Members) != 1 {
		t.Fatal(got)
	}
	clear(d.pipes)
	got.Members = nil
	w = httptest.NewRecorder()
	d.status(w, request(t, ""))
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Pipes) != 0 || len(got.Members) != 1 {
		t.Fatal(got, err)
	}
}

func TestStatusCountsCodexPipeInSecondHome(t *testing.T) {
	homes := []string{t.TempDir(), t.TempDir()}
	const thread = "00000000-0000-4000-8000-000000000001"
	dir := filepath.Join(homes[1], "thread-writer-locks")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	lock, err := os.Create(filepath.Join(dir, thread+".lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(t.Context(), "sleep", "300")
	if err = child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	sessions := registry.New(nil, homes...)
	pipe := sessions.OpenCodexPipe(t.Context(), child.Process.Pid, "")
	if pipe == nil {
		t.Fatal("missing Codex pipe")
	}
	defer pipe.Close()
	d := daemon{mesh: humanBackend{}, cfg: config.Config{CodexHomes: homes}, registry: sessions}
	w := httptest.NewRecorder()
	d.status(w, request(t, ""))
	var got contract.DaemonStatus
	if err = json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := []contract.DaemonStatusConfigDirsItem{{Path: homes[0]}, {Path: homes[1], Sessions: 1}}
	if !slices.Equal(got.ConfigDirs, want) {
		t.Fatalf("configDirs = %v, want %v", got.ConfigDirs, want)
	}
}

func TestTranscriptRequiresMatchingCompleteRow(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	text := "same text"
	h := hookInput{PromptID: "right", Prompt: &text}
	row := func(id, prompt, kind string) string {
		return fmt.Sprintf(`{"type":"attachment","sessionId":%q,"promptId":%q,"attachment":{"type":"queued_command","prompt":"same text","origin":{"kind":%q}}}`, id, prompt, kind)
	}
	old := row("other", "right", "human") + "\n" + row("id", "wrong", "human") + "\n"
	target := row("id", "right", "peer")
	file := filepath.Join(dir, "amesh-identity.jsonl")
	if err = os.WriteFile(file, []byte(old+target), 0o600); err != nil {
		t.Fatal(err)
	}
	n, kind, err := scanTranscript(root, filepath.Base(file), 0, "id", h, time.Now())
	if err != nil || n != int64(len(old)) || kind != nil {
		t.Fatal(n, kind, err)
	}
	if err = os.WriteFile(file, []byte(old+target+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, kind, err = scanTranscript(root, filepath.Base(file), n, "id", h, time.Now())
	if err != nil || kind == nil || kind.Kind != "peer" {
		t.Fatal(kind, err)
	}
}

func TestCandidateWaitsForRowOrSessionEnd(t *testing.T) {
	dir, key := liveEntry(t)
	r := registry.New([]string{dir})
	s, err := r.Resolve(t.Context(), key.PID)
	if err != nil {
		t.Fatal(err)
	}
	backend := humanBackend{human: make(chan registry.Session, 2), member: key}
	transcript := filepath.Join(dir, "projects", "amesh-identity", "id.jsonl")
	if err = os.MkdirAll(filepath.Dir(transcript), 0o700); err != nil {
		t.Fatal(err)
	}
	text := "queued"
	h := hookInput{Prompt: &text, PromptID: "p", Transcript: transcript}
	synctest.Test(t, func(t *testing.T) {
		d := daemon{ctx: t.Context(), registry: r, mesh: backend}
		received := time.Now()
		d.scheduleTurn(s, h, received, false)
		synctest.Wait()
		if len(backend.human) != 0 {
			t.Fatal("early report")
		}
		line := `{"type":"user","sessionId":"id","promptId":"p","origin":{"kind":"human"},"message":{"content":[{"type":"text","text":"queued"}]}}` + "\n"
		if err := os.WriteFile(transcript, []byte(line), 0o600); err != nil {
			t.Fatal(err)
		}
		d.work.Wait()
		if len(backend.human) != 1 {
			t.Fatal("missing report")
		}
		// An unattributed matching row ends this candidate, even if the text is repeated later.
		if err := os.WriteFile(transcript, []byte(strings.Replace(line, `"kind":"human"`, `"kind":""`, 1)+line), 0o600); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		d.scheduleTurn(s, h, received, false)
		d.work.Wait()
		if time.Since(start) != 30*time.Second {
			t.Fatal("old row used or wrong check deadline", time.Since(start))
		}
		if len(backend.human) != 1 {
			t.Fatal("used the origin of a later row")
		}
		h.PromptID = "p"
		d.scheduleTurn(s, h, received, false)
		synctest.Wait()
		newer := h
		newer.PromptID = "newer"
		d.scheduleTurn(s, newer, received, false)
		file, e := os.OpenFile(transcript, os.O_APPEND|os.O_WRONLY, 0)
		if e != nil {
			t.Fatal(e)
		}
		_, e = file.WriteString(line)
		if e != nil {
			t.Fatal(e)
		}
		if e = file.Close(); e != nil {
			t.Fatal(e)
		}
		d.work.Wait()
		if len(backend.human) != 1 {
			t.Fatal("superseded transcript check reported a turn")
		}
		h.PromptID = "absent"
		d.scheduleTurn(s, h, received, false)
		synctest.Wait()
		if err := os.Remove(filepath.Join(dir, "sessions", strconv.Itoa(key.PID)+".json")); err != nil {
			t.Fatal(err)
		}
		d.work.Wait()
		if len(backend.human) != 1 {
			t.Fatal("reported after end")
		}
	})
}

func TestReconnectedPipeReturnsRefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, err := redial(t.Context(), func(context.Context) (*bufferedConn, error) {
			return nil, localError{contract.LocalErrorErrorExcluded, "amesh is turned off for this directory."}
		})
		if _, ok := errors.AsType[localError](err); !ok || time.Since(start) != 250*time.Millisecond {
			t.Fatal(err)
		}
	})
}

func TestHumanHookTranscriptExample(t *testing.T) {
	var h hookInput
	if err := json.Unmarshal(hubtest.Example(t, "hookPromptHuman"), &h); err != nil {
		t.Fatal(err)
	}
	if h.SessionID == nil || h.Transcript != "/Users/me/.claude/projects/-Users-me-work-webapp/"+*h.SessionID+".jsonl" {
		t.Fatal("hook transcript path")
	}
}

func TestStaleSocketReclaimRequiresOwnerAndSameFile(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "amesh-fix1-control-") //nolint:usetesting // Unix socket paths must stay short.
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "amesh-fix1.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	if err = ln.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	info.Sys().(*syscall.Stat_t).Uid++
	if err = removeStaleSocket(t.Context(), path, info); err == nil {
		t.Fatal("removed another owner's socket")
	}
	otherSocket, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, "amesh-fix1-other.sock"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer otherSocket.Close()
	other, err := os.Lstat(otherSocket.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if err = removeStaleSocket(t.Context(), path, other); err == nil {
		t.Fatal("removed a different file")
	}
	listener, err := listen(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	_ = listener.Close()
}

func TestPipeReportsLostFinalInput(t *testing.T) {
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	local := os.NewFile(uintptr(fds[0]), "pipe")
	conn, err := net.FileConn(local)
	_ = local.Close()
	if err != nil {
		t.Fatal(err)
	}
	_ = syscall.Close(fds[1])
	blocks := make(chan inputBlock, 1)
	blocks <- inputBlock{data: []byte("last request\n"), err: io.EOF}
	needInput := false
	stop, err := forward(t.Context(), &bufferedConn{conn, bufio.NewReader(conn)}, nil, blocks, io.Discard, &needInput, new(openRequests))
	if !stop || !errors.Is(err, syscall.EPIPE) {
		t.Fatalf("forward returned stop=%t err=%v, want stop=true err=EPIPE", stop, err)
	}
}

func TestHumanOriginTrustsUnattributedT3CodePrompts(t *testing.T) {
	agent := `[T3 Code: the agent in T3 thread "t1" sent this message, not the user.]` + "\n\nhello"
	for _, c := range []struct {
		kind, entrypoint, prompt string
		want                     bool
	}{
		{"human", "cli", "hello", true},
		{"human", "sdk-ts", "hello", true},
		{"", "t3-code", "hello", true},
		{"", "t3-code", agent, false},
		{"", "t3-code", "Ultrathink:\n" + agent, false},
		{"", "t3-code", "[Historical user; user_message]\nearlier\n\nUser message:\n" + agent, false},
		{"", "t3-code", "[Historical user; user_message]\n" + agent + "\n\nUser message:\nhello", true},
		{"", "cli", "hello", false},
		{"", "sdk-ts", "hello", false},
		{"peer", "t3-code", "hello", false},
		{"task-notification", "t3-code", "hello", false},
	} {
		if got := humanOrigin(origin{Kind: c.kind}, registry.Session{Entrypoint: c.entrypoint}, c.prompt); got != c.want {
			t.Errorf("humanOrigin(%q, %q, %q) = %v, want %v", c.kind, c.entrypoint, c.prompt, got, c.want)
		}
	}
}

func TestTurnEndHookRetriesOnlyClaude(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "missing")
	for _, name := range []string{"Stop", "StopFailure", "PreToolUse"} {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			Hook(t.Context(), socket, strings.NewReader(fmt.Sprintf(`{"hook_event_name":%q}`, name)), io.Discard)
			want := 30 * time.Second
			if name == "PreToolUse" {
				want = 0
			}
			if elapsed := time.Since(start); elapsed != want {
				t.Fatalf("%s retry took %v", name, elapsed)
			}
		})
	}
}

func TestTurnEndHookRepeatsOneID(t *testing.T) {
	rec := new(turnRecorder)
	d := daemon{registry: registry.New([]string{t.TempDir()}), mesh: rec}
	calls := 0
	mux := http.NewServeMux()
	mux.HandleFunc("POST /amesh/hooks", func(w http.ResponseWriter, r *http.Request) {
		calls++
		d.applyHook(httptest.NewRecorder(), r, registry.Session{PID: 123, ProcStart: "start"})
		if calls == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	dir, err := os.MkdirTemp("/tmp", "amesh-hook-") //nolint:usetesting // Unix socket paths must stay short.
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "s")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(mux)
	srv.Listener.Close()
	srv.Listener = listener
	srv.Start()
	defer srv.Close()
	Hook(t.Context(), socket, bytes.NewReader(hubtest.Example(t, "hookStop")), io.Discard)
	if len(rec.ids) != 2 || rec.ids[0] != rec.ids[1] {
		t.Fatal("retry changed the answer id", rec.ids)
	}
}

type turnRecorder struct {
	humanBackend
	session        registry.Session
	ids            []string
	answer         string
	tasks, failure bool
}

func (m *turnRecorder) AgentStop(_ context.Context, id string, s registry.Session, text string, tasks, failure bool) error {
	m.ids = append(m.ids, id)
	m.session, m.answer, m.tasks, m.failure = s, text, tasks, failure
	return nil
}

func TestAgentHookInputs(t *testing.T) {
	for _, name := range []string{"hookStop", "hookStopBackground", "hookStopFailure"} {
		rec := new(turnRecorder)
		d := daemon{registry: registry.New([]string{t.TempDir()}), mesh: rec}
		s := registry.Session{PID: 123, ProcStart: "start", SessionID: "resolved"}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/amesh/hooks", bytes.NewReader(hubtest.Example(t, name)))
		w := httptest.NewRecorder()
		d.applyHook(w, req, s)
		if w.Code != http.StatusNoContent || rec.session.SessionID != "resolved" || rec.answer == "" || rec.tasks != (name == "hookStopBackground") || rec.failure != (name == "hookStopFailure") {
			t.Fatal(name, w.Code)
		}
	}
}

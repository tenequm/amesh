package control

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tenequm/amesh/internal/registry"
)

type agyMesh struct {
	meshService
	mu       sync.Mutex
	admitted []registry.Session
	held     []string
	members  int
}

// IsMember reports the member as dropped once, on its second check.
func (m *agyMesh) IsMember(registry.Key) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.members++
	return m.members != 2
}

func (m *agyMesh) Connect(_ context.Context, s registry.Session) (io.Closer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.admitted = append(m.admitted, s)
	return io.NopCloser(strings.NewReader("")), nil
}

func (m *agyMesh) DeliverHeld(_ registry.Session, write func([]string) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.held) == 0 {
		return nil
	}
	if m.held[0] == "slow" {
		m.held[0] = "first"
		time.Sleep(time.Second)
	}
	err := write(m.held[:1])
	if err == nil {
		m.held = m.held[1:]
	}
	return err
}

// runAsAgy runs the named test in a copy of this binary called agy, because the daemon identifies agy by its executable.
func runAsAgy(t *testing.T, test, env string) {
	t.Helper()
	self, err := os.ReadFile(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	agy := filepath.Join(t.TempDir(), "agy")
	if err = os.WriteFile(agy, self, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), agy, "-test.run=^"+test+"$")
	cmd.Env = append(os.Environ(), env, "GORACE=atexit_sleep_ms=0")
	if output, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("agy: %v: %s", e, output)
	}
}

func TestAgyPipeAndHooks(t *testing.T) {
	const child, id = "AMESH_TEST_AGY_DIR", "0b0f3c2d-1e9a-4c8b-a7d6-5e4f3a2b1c0d"
	hook := func(ctx context.Context, socket, dir, event, root, reason string) string {
		var out bytes.Buffer
		execution := 0
		if reason == "limit" {
			reason, execution = "NO_TOOL_CALL", maxAgyContinuations
		}
		input := fmt.Sprintf(`{"hookEventName":%q,"conversationId":%q,"rootConversationId":%q,"artifactDirectoryPath":%q,"cwd":%q,"terminationReason":%q,"executionNum":%d}`, event, id, root, filepath.Join(dir, "brain", id), dir, reason, execution)
		Hook(ctx, socket, strings.NewReader(input), &out)
		return strings.TrimSpace(out.String())
	}
	if dir := os.Getenv(child); dir != "" {
		conn, err := dialPipe(t.Context(), "agy.sock", nil, false)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err = dialPipe(t.Context(), "agy.sock", []string{"--parent", "someone"}, false); err == nil {
			t.Fatal("an agy lane pipe was admitted")
		}
		// The hook process gives up before the daemon answers.
		short, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		if got := hook(short, "agy.sock", dir, "PreInvocation", id, ""); got != "{}" {
			t.Fatal(got)
		}
		for _, step := range []struct{ event, root, reason, want string }{
			{"PreInvocation", "another-root", "", `{}`},
			{"PreInvocation", id, "", `{"injectSteps":[{"systemMessage":{"systemMessage":"first"}}]}`},
			{"Stop", id, "USER_CANCELED", `{}`},
			{"Stop", id, "limit", `{}`},
			{"Stop", id, "NO_TOOL_CALL", `{"decision":"continue","reason":"second"}`},
			{"Stop", id, "NO_TOOL_CALL", `{}`},
			{"SessionStart", id, "", `{}`},
		} {
			if got := hook(t.Context(), "agy.sock", dir, step.event, step.root, step.reason); got != step.want {
				t.Fatalf("%s %s: got %s, want %s", step.event, step.reason, got, step.want)
			}
		}
		return
	}

	t.Chdir(t.TempDir())
	t.Setenv("T3CODE_THREAD_ID", "inherited-thread")
	dir := t.TempDir()
	mesh := &agyMesh{held: []string{"slow", "second"}}
	d := daemon{ctx: t.Context(), registry: registry.New([]string{t.TempDir()}), mesh: mesh, pipes: make(map[*registration]struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /amesh/mcp", d.upgrade)
	mux.HandleFunc("POST /amesh/hooks", d.hook)
	server := http.Server{ConnContext: connContext, ReadHeaderTimeout: time.Second, Handler: mux}
	ln, err := listen(t.Context(), "agy.sock")
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close(); <-stopped; d.work.Wait() })

	runAsAgy(t, "TestAgyPipeAndHooks", child+"="+dir)
	mesh.mu.Lock()
	defer mesh.mu.Unlock()
	if len(mesh.admitted) != 2 || mesh.admitted[1].MeshKey() != mesh.admitted[0].MeshKey() || mesh.admitted[0].SessionID != id || mesh.admitted[0].T3ThreadID != "" || mesh.admitted[0].CWD != dir {
		t.Fatal("one admission by the first hook of the main conversation, and one after the mesh dropped it", mesh.admitted)
	}
}

func TestHookWithoutDaemon(t *testing.T) {
	for input, want := range map[string]string{`{"hookEventName":"Stop"}`: "{}\n", `{"hook_event_name":"PreToolUse"}`: "", `not json`: ""} {
		var out bytes.Buffer
		Hook(t.Context(), filepath.Join(t.TempDir(), "none.sock"), strings.NewReader(input), &out)
		if out.String() != want {
			t.Fatalf("%s printed %q", input, out.String())
		}
	}
}

func TestClaudeStartedByAgyIsAwaited(t *testing.T) {
	const child = "AMESH_TEST_CLAUDE_UNDER_AGY"
	if os.Getenv(child) == "" {
		runAsAgy(t, "TestClaudeStartedByAgyIsAwaited", child+"=1")
		return
	}
	// The shell stands for a Claude Code process, and its child for that session's amesh pipe.
	shell := exec.CommandContext(t.Context(), "/bin/sh", "-c", "sleep 30 & echo $!; wait")
	out, err := shell.StdoutPipe()
	if err == nil {
		err = shell.Start()
	}
	if err != nil {
		t.Fatal(err)
	}
	var pipe int
	if _, err = fmt.Fscan(out, &pipe); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pipe, syscall.SIGKILL); _ = shell.Wait() })
	dir := t.TempDir()
	d := daemon{registry: registry.New([]string{dir})}
	began := time.Now()
	if s, e := d.resolvePipe(t.Context(), shell.Process.Pid); e != nil || !s.Agy || time.Since(began) >= pipeAdmissionWait {
		t.Fatal("a direct child of agy needs no wait", s, e)
	}
	if _, e := d.resolvePipe(t.Context(), pipe); !errors.Is(e, errAgyPending) {
		t.Fatal("agy answered for a process it did not start", e)
	}
	start, err := registry.ProcessStart(shell.Process.Pid)
	if err == nil {
		err = os.Mkdir(filepath.Join(dir, "sessions"), 0o700)
	}
	if err != nil {
		t.Fatal(err)
	}
	entry := fmt.Sprintf(`{"pid":%d,"procStart":%q,"sessionId":"claude","name":"claude","cwd":%q,"messagingSocketPath":"/tmp/claude.sock","peerProtocol":1}`, shell.Process.Pid, start, dir)
	timer := time.AfterFunc(300*time.Millisecond, func() {
		_ = os.WriteFile(filepath.Join(dir, "sessions", strconv.Itoa(shell.Process.Pid)+".json"), []byte(entry), 0o600)
	})
	defer timer.Stop()
	if s, e := d.resolvePipe(t.Context(), pipe); e != nil || s.Agy || s.SessionID != "claude" {
		t.Fatal("the pipe took the identity of the agy above its session", s, e)
	}
}

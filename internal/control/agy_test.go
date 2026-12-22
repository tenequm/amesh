package control

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tenequm/amesh/internal/registry"
)

type agyMesh struct {
	meshService
	mu       sync.Mutex
	admitted []registry.Session
	held     []string
}

func (m *agyMesh) Connect(_ context.Context, s registry.Session) (io.Closer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.admitted = append(m.admitted, s)
	return io.NopCloser(strings.NewReader("")), nil
}

func (m *agyMesh) TakeHeld(registry.Session) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.held) == 0 {
		return nil, nil
	}
	text := m.held[0]
	m.held = m.held[1:]
	return []string{text}, nil
}

// The test runs a copy of itself named agy, because the daemon identifies agy by the executable above the caller.
func TestAgyPipeAndHooks(t *testing.T) {
	const child, id = "AMESH_TEST_AGY_DIR", "0b0f3c2d-1e9a-4c8b-a7d6-5e4f3a2b1c0d"
	hook := func(socket, dir, event, root, reason string) string {
		var out bytes.Buffer
		input := fmt.Sprintf(`{"hookEventName":%q,"conversationId":%q,"rootConversationId":%q,"artifactDirectoryPath":%q,"cwd":%q,"terminationReason":%q}`, event, id, root, filepath.Join(dir, "brain", id), dir, reason)
		Hook(t.Context(), socket, strings.NewReader(input), &out)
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
		for _, step := range []struct{ event, root, reason, want string }{
			{"PreInvocation", "another-root", "", `{}`},
			{"PreInvocation", id, "", `{"injectSteps":[{"systemMessage":{"systemMessage":"first"}}]}`},
			{"Stop", id, "USER_CANCELED", `{}`},
			{"Stop", id, "NO_TOOL_CALL", `{"decision":"continue","reason":"second"}`},
			{"Stop", id, "NO_TOOL_CALL", `{}`},
			{"SessionStart", id, "", `{}`},
		} {
			if got := hook("agy.sock", dir, step.event, step.root, step.reason); got != step.want {
				t.Fatalf("%s %s: got %s, want %s", step.event, step.reason, got, step.want)
			}
		}
		return
	}

	t.Chdir(t.TempDir())
	t.Setenv("T3CODE_THREAD_ID", "inherited-thread")
	dir := t.TempDir()
	mesh := &agyMesh{held: []string{"first", "second"}}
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

	self, err := os.ReadFile(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	agy := filepath.Join(t.TempDir(), "agy")
	if err = os.WriteFile(agy, self, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), agy, "-test.run=^TestAgyPipeAndHooks$")
	cmd.Env = append(os.Environ(), child+"="+dir, "GORACE=atexit_sleep_ms=0")
	if output, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("agy: %v: %s", e, output)
	}
	mesh.mu.Lock()
	defer mesh.mu.Unlock()
	if len(mesh.admitted) != 1 || mesh.admitted[0].SessionID != id || mesh.admitted[0].T3ThreadID != "" || mesh.admitted[0].CWD != dir {
		t.Fatal("one admission, by the first hook of the main conversation", mesh.admitted)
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

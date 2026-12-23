package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/codex"
	"github.com/tenequm/amesh/internal/config"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/control"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/hub/hubtest"
	"github.com/tenequm/amesh/internal/mcpserver"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
	"github.com/tenequm/amesh/internal/relay/relaytest"
)

func t3Session() registry.Session {
	s := testSession()
	s.Entrypoint = registry.T3Entrypoint
	s.T3ThreadID = "thread-one"
	s.SocketPath = "/tmp/amesh-example.sock"
	s.Status = "busy"
	s.ConfigDir = "/example/claude"
	return s
}

func TestT3Membership(t *testing.T) {
	s := t3Session()
	key := s.MeshKey()
	var puts, ends atomic.Int32
	beats := make(chan contract.HeartbeatRequest, 4)
	b, r := fixture(t, map[string]http.HandlerFunc{
		"PUT /peer/sessions/{key}": func(w http.ResponseWriter, req *http.Request) {
			puts.Add(1)
			if req.PathValue("key") != key {
				t.Error("registered another key")
			}
			_ = json.NewEncoder(w).Encode(contract.SessionRegisterResponse{Session: contract.SessionInfo{Key: key, Address: "review@webapp:mac"}})
		},
		"POST /peer/heartbeat": func(w http.ResponseWriter, req *http.Request) {
			var beat contract.HeartbeatRequest
			_ = json.NewDecoder(req.Body).Decode(&beat)
			beats <- beat
			_, _ = w.Write([]byte("{}"))
		},
		"POST /peer/sessions/{key}/end": func(w http.ResponseWriter, _ *http.Request) {
			ends.Add(1)
			_, _ = w.Write([]byte("{}"))
		},
	})
	probe := func(want string) {
		t.Helper()
		b.lastHeartbeat = time.Time{}
		if err := b.reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		sessions := (<-beats).Sessions
		if want == "" && len(sessions) == 0 {
			return
		}
		if len(sessions) != 1 || sessions[0].Key != key || sessions[0].Status != want {
			t.Fatalf("heartbeat %v, want %q", sessions, want)
		}
	}
	b.cfg.ClaudeConfigDirs = []string{s.ConfigDir}
	b.synchronized = true
	raw := s
	raw.T3ThreadID = ""
	*r = testRegistry{raw}
	first, err := b.Connect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	probe("busy")
	saved, err := os.ReadFile(filepath.Join(b.cfg.StateDir, "delivered.json"))
	if err != nil {
		t.Fatal(err)
	}
	(*r)[0].Status = "idle"
	probe("idle")
	if again, e := os.ReadFile(filepath.Join(b.cfg.StateDir, "delivered.json")); e != nil || string(again) != string(saved) {
		t.Fatal("a status change rewrote the state file", e)
	}
	b.localHops[[2]string{"other", key}] = 3
	*r = nil
	probe("idle")
	m := b.members[key]
	b.members = map[string]member{}
	if err = b.restore(t.Context()); err != nil || b.members[key].idleSince != m.idleSince {
		t.Fatalf("restore idle deadline: %v", err)
	}
	dir, err := b.ListPeers(t.Context(), registry.Session{}, "", false)
	if err != nil || len(dir.Peers) != 1 || dir.Peers[0].Status != "idle" || dir.Peers[0].Name != m.address {
		t.Fatalf("idle directory %v: %v", dir, err)
	}
	s.PID++
	s.ProcStart += "-resumed"
	raw.Key = s.Key
	*r = testRegistry{raw}
	second, err := b.Connect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	_ = first.Close()
	probe("busy")
	if puts.Load() != 1 || ends.Load() != 0 || !b.IsMember(raw.Key) || b.boundSession(raw).MeshKey() != key ||
		b.members[key].pipes != 1 || b.members[key].address != m.address || b.localHops[[2]string{"other", key}] != 3 {
		t.Fatal("restart changed membership, registration or hops")
	}
	_ = second.Close()
	*r = nil
	m = b.members[key]
	m.idleSince = time.Now().Add(-t3IdleTTL)
	b.members[key] = m
	probe("")
	if ends.Load() != 1 || len(b.members) != 0 || len(b.localHops) != 0 {
		t.Fatal("expired thread retained")
	}
}

func TestT3PromptBeforePipe(t *testing.T) {
	const human = `,"origin":{"kind":"human"}`
	const noted = "[T3 Code: the agent in T3 thread \"00000000-0000-4000-8000-000000000002\" sent this message, not the user.]\n\nhello"
	t.Run("thread", func(t *testing.T) { testT3PromptBeforePipe(t, false, human, "hello", true) })
	t.Run("nested", func(t *testing.T) { testT3PromptBeforePipe(t, true, human, "hello", true) })
	// Stock T3 Code writes its user's prompts with no origin, and marks other senders' prompts with a note.
	t.Run("unattributed", func(t *testing.T) { testT3PromptBeforePipe(t, false, "", "hello", true) })
	t.Run("senderNoted", func(t *testing.T) { testT3PromptBeforePipe(t, false, "", noted, false) })
	t.Run("nestedUnattributed", func(t *testing.T) { testT3PromptBeforePipe(t, true, "", "hello", false) })
}

func testT3PromptBeforePipe(t *testing.T, nested bool, origin, prompt string, want bool) {
	t.Helper()
	const thread = "00000000-0000-4000-8000-000000000001"
	t.Setenv("T3CODE_THREAD_ID", thread)
	inbox, _, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	dir := meshDir(t)
	s := processSession(t, inbox, dir, registry.T3Entrypoint)
	processPair := [2]string{"other", s.MeshKey()}
	s.T3ThreadID = thread
	threadPair := [2]string{"other", s.MeshKey()}
	reports := make(chan string, 2)
	b, _ := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/sessions/{key}/human": func(w http.ResponseWriter, r *http.Request) {
			reports <- r.PathValue("key")
			_, _ = io.WriteString(w, "{}")
		},
	})
	b.localHops[processPair], b.localHops[threadPair] = 3, 3
	b.cfg.ClaudeConfigDirs = []string{dir}
	b.cfg.SocketPath = filepath.Join(dir, "control.sock")
	sessions := registry.New(b.cfg.ClaudeConfigDirs)
	b.sessions = sessions
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	stopped := make(chan error, 1)
	go func() { stopped <- control.Serve(ctx, b.cfg, sessions, nil, b, nil) }()
	defer func() {
		cancel()
		if e := <-stopped; e != nil {
			t.Error(e)
		}
	}()
	for control.Status(ctx, b.cfg.SocketPath, io.Discard) != nil {
		if ctx.Err() != nil {
			t.Fatal("control socket unavailable")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if nested {
		pid := os.Getppid()
		start, e := registry.ProcessStart(pid)
		if e != nil {
			t.Fatal(e)
		}
		entry, _ := json.Marshal(map[string]any{"pid": pid, "procStart": start, "sessionId": "outer", "name": "outer", "cwd": dir, "messagingSocketPath": inbox, "peerProtocol": 1, "status": "idle"})
		if err = os.WriteFile(filepath.Join(dir, "sessions", strconv.Itoa(pid)+".json"), entry, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	reset, keep := threadPair, processPair
	if nested {
		reset, keep = processPair, threadPair
	}
	transcript := filepath.Join(dir, "projects", "example", s.SessionID+".jsonl")
	if err = os.MkdirAll(filepath.Dir(transcript), 0o700); err != nil {
		t.Fatal(err)
	}
	input := fmt.Sprintf(`{"hook_event_name":"UserPromptSubmit","session_id":%q,"prompt":%q,"prompt_id":"candidate","transcript_path":%q}`, s.SessionID, prompt, transcript)
	control.Hook(ctx, b.cfg.SocketPath, strings.NewReader(input), io.Discard)
	row := fmt.Sprintf(`{"type":"user","sessionId":%q,"promptId":"candidate","message":{"content":%q}%s}`, s.SessionID, prompt, origin)
	if err = os.WriteFile(transcript, []byte(row+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = control.Pipe(ctx, b.cfg.SocketPath, nil, strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	if !want {
		select {
		case key := <-reports:
			t.Fatalf("reported %s for a prompt another thread sent", key)
		case <-time.After(time.Second):
		}
		b.mu.RLock()
		defer b.mu.RUnlock()
		if b.localHops[reset] != 3 || b.localHops[keep] != 3 {
			t.Fatal("a prompt another thread sent reset a hop count", b.localHops)
		}
		return
	}
	select {
	case key := <-reports:
		if key != reset[1] {
			t.Fatalf("reported %s, want %s", key, reset[1])
		}
	case <-ctx.Done():
		t.Fatal("no human turn after pipe admission")
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.localHops[reset] != 0 || b.localHops[keep] != 3 {
		t.Fatal("human turn reset the wrong hop count", b.localHops)
	}
}

func TestT3KeyNamespace(t *testing.T) {
	s := t3Session()
	process := s
	process.T3ThreadID = ""
	codex := registry.Session{Codex: true, SessionID: s.T3ThreadID}
	other := s
	other.T3ThreadID += "-other"
	if slices.Contains([]string{process.MeshKey(), codex.MeshKey(), other.MeshKey()}, s.MeshKey()) {
		t.Fatal("thread identity aliases another member")
	}
}

const (
	t3ShowArgs = "thread\nshow\nthread-one\n--messages\n0\n--json\n"
	t3SendArgs = "thread\nsend\nthread-one\n-\n"
)

func fakeT3(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("T3_RECORD", dir)
	t.Setenv("T3_TEST_EXIT", "0")
	t.Setenv("T3_TEST_SHOW", `{"thread":{"pendingRequestCount":0},"messages":[]}`)
	cmd := filepath.Join(dir, "t3")
	if err := os.WriteFile(cmd, []byte(`#!/bin/sh
printf '%s\n' "$@" >> "$T3_RECORD/argv"
if [ "$2" = show ]; then
    case "$T3_TEST_SHOW" in
        fail) printf 'thread unavailable\nsecond line\n' >&2; exit 2 ;;
        signal) kill -TERM $$ ;;
    esac
    printf '%s\n' "$T3_TEST_SHOW"
    exit 0
fi
cat > "$T3_RECORD/stdin"
[ "$T3_TEST_EXIT" = 0 ] || echo "thread not found" >&2
exit "${T3_TEST_EXIT:-0}"
`), 0o700); err != nil {
		t.Fatal(err)
	}
	return cmd
}

func TestT3ShowFailure(t *testing.T) {
	for _, tt := range []struct{ name, output, want string }{
		{"exit", "fail", "exit status 2: thread unavailable"},
		{"signal", "signal", "signal:"},
		{"invalidJSON", `{"thread":{}} trailing`, "invalid character"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b, _ := fixture(t, map[string]http.HandlerFunc{})
			b.cfg.T3Bin = fakeT3(t)
			t.Setenv("T3_TEST_SHOW", tt.output)
			s := t3Session()
			s.SocketPath = ""
			d := relay.Delivery{ID: uuid.NewString()}
			d.Message.From = "uds:/tmp/sender.sock"
			d.Message.Body = "example"
			queued, err := b.deliverThread(t.Context(), s, d)
			if queued || err == nil || errors.Is(err, codex.ErrUnconfirmed) || !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), "second line") {
				t.Fatalf("show failure: queued=%v err=%v", queued, err)
			}
			if known, e := b.store.Contains("", d.ID); e != nil || known {
				t.Fatal("show failure retained the write claim", e)
			}
			argv, err := os.ReadFile(filepath.Join(filepath.Dir(b.cfg.T3Bin), "argv"))
			if err != nil || string(argv) != t3ShowArgs {
				t.Fatalf("argv %q: %v", argv, err)
			}
		})
	}
}

func TestT3LocalWake(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	b.client = hub.New(config.Config{})
	bin := fakeT3(t)
	b.cfg.T3Bin = bin
	s := t3Session()
	b.cfg.ClaudeConfigDirs = []string{s.ConfigDir}
	inbox, lines, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	s.SocketPath = inbox
	raw := s
	raw.T3ThreadID = ""
	sender := testSession()
	sender.PID++
	sender.Name = "sender"
	sender.SocketPath = "/tmp/sender.sock"
	*r = testRegistry{raw, sender}
	p, err := b.Connect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := b.Connect(t.Context(), sender)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	to := b.members[s.MeshKey()].address
	send := func() mcpserver.SendResult {
		t.Helper()
		res, e := b.SendMessage(t.Context(), sender, mcpserver.SendArgs{To: to, Message: "example\nsecond line"})
		if e != nil {
			t.Fatal(e)
		}
		return res
	}
	if got := send(); !got.Accepted {
		t.Fatal(got)
	}
	var frame contract.NativeUserFrame
	if err = json.Unmarshal(<-lines, &frame); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(filepath.Dir(bin), "argv")); !os.IsNotExist(err) {
		t.Fatal("live send invoked T3")
	}
	_ = p.Close()
	*r = testRegistry{sender}
	if err = b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Setenv("T3_TEST_SHOW", `{"thread":{"status":"idle"},"messages":[]}`)
	if got := send(); !got.Accepted || !strings.Contains(value(got.Note), "Queued") {
		t.Fatalf("idle send: %v", value(got.Reason))
	}
	argv, err := os.ReadFile(filepath.Join(filepath.Dir(bin), "argv"))
	if err != nil || string(argv) != t3ShowArgs+t3SendArgs {
		t.Fatalf("argv %q: %v", argv, err)
	}
	content, err := os.ReadFile(filepath.Join(filepath.Dir(bin), "stdin"))
	if err != nil || string(content) != frame.Message.Content {
		t.Fatal("queued and native envelopes differ", err)
	}
	t.Setenv("T3_TEST_SHOW", `{"thread":{"pendingRequestCount":1}}`)
	if got := send(); got.Accepted || !strings.Contains(value(got.Reason), "waiting") {
		t.Fatalf("pending request: %v", got)
	}
	t.Setenv("T3_TEST_SHOW", `{"thread":{"pendingRequestCount":0}}`)
	t.Setenv("T3_TEST_EXIT", "3")
	if got := send(); got.Accepted || !strings.Contains(value(got.Reason), "exit status 3: thread not found") {
		t.Fatalf("failed send: %v", value(got.Reason))
	}
	if err = os.Remove(bin); err != nil {
		t.Fatal(err)
	}
	if got := send(); got.Accepted || !strings.Contains(value(got.Reason), "AMESH_T3_BIN") {
		t.Fatalf("missing CLI: %v", value(got.Reason))
	}
	pair := [2]string{s.MeshKey(), sender.MeshKey()}
	slices.Sort(pair[:])
	if b.localHops[pair] != 2 {
		t.Fatal("failed sends charged hops", b.localHops)
	}
}

func TestUnreportedT3ProcessEnds(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	b.client = hub.New(config.Config{})
	s := t3Session()
	s.T3ThreadID = ""
	*r = testRegistry{s}
	p, err := b.Connect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := b.member(s.Key.MeshKey()); !ok {
		t.Fatal("unreported thread lost its process identity")
	}
	_ = p.Close()
	*r = nil
	if err = b.reconcile(t.Context()); err != nil || len(b.members) != 0 {
		t.Fatalf("unreported T3 process retained after exit: %v", err)
	}
}

func TestT3HubWakeAndReplay(t *testing.T) {
	t.Run("Claude", func(t *testing.T) { testT3HubWakeAndReplay(t, t3Session()) })
	t.Run("Codex", func(t *testing.T) {
		s := t3Session()
		s.Codex, s.Entrypoint, s.SocketPath, s.ConfigDir = true, "codex", "", "/example/codex"
		testT3HubWakeAndReplay(t, s)
	})
}

func testT3HubWakeAndReplay(t *testing.T, s registry.Session) {
	t.Helper()
	reports := make(chan contract.StateReport, 3)
	var attempts atomic.Int32
	b, _ := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/reports": func(w http.ResponseWriter, r *http.Request) {
			var req contract.ReportsRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			var report contract.StateReport
			_ = json.Unmarshal(req.Reports[0], &report)
			reports <- report
			if attempts.Add(1) == 1 {
				_, _ = w.Write([]byte("{}"))
				return
			}
			current := contract.DeliveryState(report.State)
			_ = json.NewEncoder(w).Encode(contract.ReportsResponse{Results: []contract.ReportsResponseResultsItem{{ID: report.ID, Applied: true, State: &current}}})
		},
	})
	b.cfg.T3Bin = fakeT3(t)
	b.cfg.ClaudeConfigDirs = []string{"/example/claude"}
	b.cfg.CodexHomes = []string{"/example/codex"}
	p, err := b.Connect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Close()
	conn, _ := b.client.Connection()
	if err = b.prepareLog(t.Context(), conn); err != nil {
		t.Fatal(err)
	}
	var msg contract.MessageEvent
	_ = json.Unmarshal(hubtest.Example(t, "eventMessage"), &msg)
	msg.Session = s.MeshKey()
	msg.ExpiresAt = time.Now().Add(time.Hour).UnixMilli()
	if _, err = b.bind(conn, msg.Endpoint, []string{msg.Session}, true); err != nil {
		t.Fatal(err)
	}
	if err = b.receive(t.Context(), conn, msg); err == nil {
		t.Fatal("missing report acknowledgement ignored")
	}
	if err = b.receive(t.Context(), conn, msg); err != nil {
		t.Fatal(err)
	}
	if err = b.receive(t.Context(), conn, msg); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if got := <-reports; got.ID != msg.ID || got.State != "accepted" || got.Session != msg.Session {
			t.Fatal("unexpected queued delivery report", got)
		}
	}
	argv, err := os.ReadFile(filepath.Join(filepath.Dir(b.cfg.T3Bin), "argv"))
	if err != nil || string(argv) != t3ShowArgs+t3SendArgs {
		t.Fatalf("argv %q: %v", argv, err)
	}
	content, err := os.ReadFile(filepath.Join(filepath.Dir(b.cfg.T3Bin), "stdin"))
	if err != nil || !strings.Contains(string(content), `reply_to="`+msg.Endpoint.ID+`"`) {
		t.Fatal("missing conversation endpoint", err)
	}
	msg.ID = uuid.NewString()
	t.Setenv("T3_TEST_EXIT", "1")
	if err = b.receive(t.Context(), conn, msg); err != nil {
		t.Fatal(err)
	}
	if got := <-reports; got.State != "dropped" || value(got.Reason) != contract.DropReasonRouteFailed {
		t.Fatal(got)
	}
	msg.ID = uuid.NewString()
	t.Setenv("T3_TEST_EXIT", "0")
	t.Setenv("T3_TEST_SHOW", `{"thread":{"pendingRequestCount":2}}`)
	if err = b.receive(t.Context(), conn, msg); err != nil {
		t.Fatal("a pending request stalled the event stream:", err)
	}
	if got := <-reports; got.ID != msg.ID || got.State != "dropped" || value(got.Reason) != contract.DropReasonRouteFailed {
		t.Fatal("pending request was not dropped", got)
	}
	if known, e := b.store.Contains(conn.Log, msg.ID); e != nil || known {
		t.Fatal("pending request retained the write claim", e)
	}
	argv, err = os.ReadFile(filepath.Join(filepath.Dir(b.cfg.T3Bin), "argv"))
	if err != nil || string(argv) != t3ShowArgs+t3SendArgs+t3ShowArgs+t3SendArgs+t3ShowArgs {
		t.Fatalf("pending request reached thread send: argv %q: %v", argv, err)
	}
	n, err := noticeEvent(contract.EventStreamItem{Event: "limit", Data: string(hubtest.Example(t, "eventLimit"))})
	if err != nil {
		t.Fatal(err)
	}
	n.session = s.MeshKey()
	if err = b.writeNotice(t.Context(), conn, n); err != nil {
		t.Fatal("a notice to a thread waiting on its user stalled the event stream:", err)
	}
	argv, err = os.ReadFile(filepath.Join(filepath.Dir(b.cfg.T3Bin), "argv"))
	if err != nil || string(argv) != t3ShowArgs+t3SendArgs+t3ShowArgs+t3SendArgs+t3ShowArgs+t3ShowArgs {
		t.Fatalf("pending request reached thread send with a notice: argv %q: %v", argv, err)
	}
}

func TestQueueT3Outcomes(t *testing.T) {
	var b Backend
	dir := t.TempDir()
	run := func(name, show, script string) error {
		t.Helper()
		b.cfg.T3Bin = filepath.Join(dir, name)
		if err := os.WriteFile(b.cfg.T3Bin, []byte(`#!/bin/sh
if [ "$2" = show ]; then `+show+`echo '{"thread":{}}'; exit 0; fi
cat > /dev/null
`+script+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		return b.queueT3(t.Context(), "thread-one", "example")
	}
	if err := run("stderr-held", "", "sleep 3 >&2 &"); err != nil {
		t.Fatal("a successful send with stderr held open failed:", err)
	}
	if err := run("show-stderr-held", "sleep 3 >&2 & ", ""); err != nil {
		t.Fatal("a successful show with stderr held open failed:", err)
	}
	if err := run("signaled", "", "kill -TERM $$"); !errors.Is(err, codex.ErrUnconfirmed) {
		t.Fatal("a signaled CLI was treated as a definite failure:", err)
	}
	if err := run("chatty", "", "head -c 4096 /dev/zero | tr '\\0' x >&2; exit 1"); err == nil || len(err.Error()) > 1100 {
		t.Fatal("unbounded stderr in the refusal:", err)
	}
	if err := b.queueT3(t.Context(), "-flag", "example"); err == nil {
		t.Fatal("an invalid thread id reached the CLI")
	}
}

func TestRunningT3HolderKeepsThread(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	b.client = hub.New(config.Config{})
	s := t3Session()
	b.cfg.ClaudeConfigDirs = []string{s.ConfigDir}
	holder := s
	holder.T3ThreadID = ""
	reparented := holder
	reparented.PID++
	reparented.ProcStart = "reparented"
	reparented.SocketPath = "/tmp/amesh-reparented.sock"
	*r = testRegistry{holder, reparented}
	connect := func(s registry.Session) {
		t.Helper()
		p, err := b.Connect(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
	}
	connect(s)
	claim := reparented
	claim.T3ThreadID = s.T3ThreadID
	connect(claim)
	if m, ok := b.member(s.MeshKey()); !ok || m.session.Key != holder.Key {
		t.Fatal("a reparented session took over a running thread")
	}
	if _, ok := b.member(reparented.Key.MeshKey()); !ok {
		t.Fatal("the reparented session lost its process identity")
	}
	*r = testRegistry{reparented}
	connect(claim)
	if m, ok := b.member(s.MeshKey()); !ok || m.session.Key != reparented.Key {
		t.Fatal("the thread stayed with an exited process")
	}
}

func TestRunningCodexHolderKeepsThread(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	b.client = hub.New(config.Config{})
	claude := t3Session()
	b.cfg.ClaudeConfigDirs = []string{claude.ConfigDir}
	b.cfg.CodexHomes = []string{"/example/codex"}
	holder := registry.Session{Codex: true, ConfigDir: "/example/codex", Entrypoint: "codex", T3ThreadID: claude.T3ThreadID, PID: claude.PID + 1, ProcStart: "codex", SessionID: "00000000-0000-4000-8000-000000000001", Name: "worker", Project: "demo"}
	agy := registry.Session{Agy: true, Entrypoint: registry.T3Entrypoint, T3ThreadID: claude.T3ThreadID, PID: claude.PID + 2, ProcStart: "agy", SessionID: "00000000-0000-4000-8000-000000000002", Name: "worker", Project: "demo", CWD: t.TempDir()}
	*r = testRegistry{claude, holder, agy}
	connect := func(s registry.Session) {
		t.Helper()
		p, err := b.Connect(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
	}
	connect(holder)
	connect(claude)
	if m, ok := b.member(holder.MeshKey()); !ok || m.session.Key != holder.Key {
		t.Fatal("Claude took over a running Codex thread")
	}
	if _, ok := b.member(claude.Key.MeshKey()); !ok {
		t.Fatal("Claude lost its process identity")
	}
	connect(agy)
	if m, ok := b.member(holder.MeshKey()); !ok || m.session.Key != agy.Key {
		t.Fatal("the newest agy process did not take the thread")
	}
}

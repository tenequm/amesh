package mesh

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/tenequm/amesh/internal/hub/hubtest"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/envelope"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
	"github.com/tenequm/amesh/internal/relay/relaytest"
)

func putFake(t *testing.T, name, text string) {
	t.Helper()
	if err := os.WriteFile(name, []byte(text), 0o700); err != nil {
		t.Fatal(err)
	}
}

func fakeClaude(t *testing.T, b *Backend) string {
	t.Helper()
	dir := b.cfg.StateDir
	b.cfg.SpawnRoots = []string{dir + "/work"}
	b.cfg.ClaudeConfigDirs = []string{dir}
	b.cfg.ClaudeBin = dir + "/fake"
	b.cfg.SpawnMax = 5
	if err := os.MkdirAll(dir+"/work/app", 0o700); err != nil {
		t.Fatal(err)
	}
	putFake(t, dir+"/.claude.json", fmt.Sprintf(`{"projects":{%q:{"hasTrustDialogAccepted":true}}}`, dir+"/work/app"))
	putFake(t, dir+"/fake", `#!/bin/sh
set -eu
cd "$CLAUDE_CONFIG_DIR"
printed() {
  printf 'backgrounded \302\267 %s \302\267 worker (idle)\n' "$1"
  printf '  claude agents             list sessions\n'
  printf '  claude attach %s    open in this terminal\n' "$1"
  printf '  claude stop %s      stop this session\n' "$1"
}
printf '%s\n' "$*" >>calls
case "$1" in
--bg) if test -f launched; then printed second; else touch launched; printed first; fi ;;
agents) test "$*" = "agents --json --all"; cat rows ;;
--resume) if test -f copy; then rm copy; printed copied; else printed first; fi ;;
stop) touch "stop-$2" ;;
rm) test ! -f keep ;;
*) exit 2 ;;
esac
`)
	putFake(t, dir+"/rows", `[{"id":"second","sessionId":"two"},{"id":"first","sessionId":"one"}]`)
	t.Cleanup(b.wakes.Wait)
	return dir
}

func waitAgent(t *testing.T, ready func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for !ready() {
		if pause(ctx, 10*time.Millisecond) != nil {
			t.Fatal("agent did not reach expected state")
		}
	}
}

func inboxFrame(t *testing.T, lines <-chan []byte) string {
	t.Helper()
	select {
	case line := <-lines:
		var frame contract.NativeUserFrame
		if err := json.Unmarshal(line, &frame); err != nil {
			t.Fatal(err)
		}
		return frame.Message.Content
	case <-time.After(4 * time.Second):
		t.Fatal("missing frame")
	}
	return ""
}

func localAgent(t *testing.T) (*Backend, *testRegistry, registry.Session, registry.Session, <-chan []byte, <-chan []byte) {
	t.Helper()
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	dir := fakeClaude(t, b)
	caller := testSession()
	caller.ConfigDir = dir
	caller.SessionID = "owner"
	inbox, replies, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	caller.SocketPath = inbox
	child := caller
	child.PID++
	child.SessionID = "one"
	child.Name = "worker"
	child.Project = "app"
	child.CWD = dir + "/work/app"
	inbox, lines, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	child.SocketPath = inbox
	*r = testRegistry{caller, child}
	connect(t, b, caller)
	return b, r, caller, child, lines, replies
}

func launchLocal(t *testing.T, b *Backend, caller, child registry.Session) launch {
	t.Helper()
	done := make(chan contract.McpSpawnAgentResult, 1)
	go func() {
		done <- b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Brief: "review files", Model: new("fast")})
	}()
	waitAgent(t, func() bool { _, err := os.Stat(b.cfg.StateDir + "/launched"); return err == nil })
	connect(t, b, child)
	result := <-done
	if !result.Started || value(result.Address) != "worker@app:mac" {
		t.Fatal(result, value(result.Reason))
	}
	b.wakes.Wait()
	a, ok := b.agent(b.SessionKey(child))
	if !ok || a.Brief != "" || a.Background != "first" || a.State != "running" {
		t.Fatal("incorrect launch record")
	}
	return a
}

func TestLocalAgentLifecycle(t *testing.T) {
	b, r, caller, child, lines, replies := localAgent(t)
	dir := b.cfg.StateDir
	for _, text := range []string{" /help", strings.Repeat("x", 32769), " "} {
		if b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Brief: text, Project: "app", Name: "worker"}).Started {
			t.Fatal("invalid brief")
		}
	}
	if _, err := os.Stat(dir + "/calls"); !os.IsNotExist(err) {
		t.Fatal("ran for invalid brief")
	}
	a := launchLocal(t, b, caller, child)
	frame := inboxFrame(t, lines)
	if !strings.Contains(frame, `from-name="review"`) || !strings.Contains(frame, "review files\n\n(amesh: from review, which launched you.") {
		t.Fatal("wrong brief framing")
	}
	calls, _ := os.ReadFile(dir + "/calls")
	for _, part := range []string{"--bg --name=worker --permission-mode auto --settings " + launchSettings, "--append-system-prompt " + fmt.Sprintf(launchNote, "review"), "--model=fast"} {
		if !strings.Contains(string(calls), part) || strings.Contains(string(calls), "review files") {
			t.Fatal("wrong launch arguments")
		}
	}
	if err := b.AgentStop(t.Context(), uuid.NewString(), child, "/done", true, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(inboxFrame(t, replies), "> /done\n[amesh: background work is still running]") {
		t.Fatal("wrong answer")
	}
	if err := b.AgentStop(t.Context(), uuid.NewString(), child, "unavailable", false, true); err != nil || !strings.Contains(inboxFrame(t, replies), "worker stopped: unavailable") {
		t.Fatal("failure answer", err)
	}
	b.cfg.SpawnMax = 1
	if result := b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Brief: "work", Name: "worker", Project: "app"}); !strings.Contains(value(result.Reason), "limit") {
		t.Fatal("limit")
	}
	for _, s := range []registry.Session{child, caller} {
		if b.StopAgent(t.Context(), s, contract.McpStopAgentArguments{Address: "review@webapp:mac"}).Stopped {
			t.Fatal("closed ordinary session or self")
		}
	}
	if b.StopAgent(t.Context(), child, contract.McpStopAgentArguments{Address: a.Address}).Stopped {
		t.Fatal("closed self")
	}
	*r = (*r)[:1]
	if err := b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if b.record(a.ID).State != "idle" {
		t.Fatal("not idle")
	}
	list, err := b.ListPeers(t.Context(), caller, "", true)
	if err != nil || len(list.Peers) != 1 || value(list.Peers[0].SpawnedBy) != "review@webapp:mac" || !slices.Equal(*(*list.Machines)[0].Projects, []string{"app"}) {
		t.Fatal("wrong directory", err)
	}
	for _, text := range []string{"one", "two"} {
		res, e := b.SendMessage(t.Context(), caller, contract.McpSendMessageArguments{To: a.Address, Message: text})
		if e != nil || !res.Accepted {
			t.Fatal("message not held", e)
		}
	}
	waitAgent(t, func() bool {
		raw, _ := os.ReadFile(dir + "/calls")
		return strings.Contains(string(raw), "--resume one --bg")
	})
	child.PID++
	*r = append(*r, child)
	connect(t, b, child)
	b.wakes.Wait()
	for _, text := range []string{"one", "two"} {
		if !strings.Contains(inboxFrame(t, lines), "\n"+text+"\n") {
			t.Fatal("wake order")
		}
	}
	calls, _ = os.ReadFile(dir + "/calls")
	if strings.Count(string(calls), "--resume") != 1 || b.SessionKey(child) != a.Session.MeshKey() {
		t.Fatal("duplicate wake or changed identity")
	}
	putFake(t, dir+"/keep", "")
	for range 2 {
		result := b.StopAgent(t.Context(), caller, contract.McpStopAgentArguments{Address: a.Address})
		if !result.Stopped || value(result.Kept) != child.CWD {
			t.Fatal("lost retained path", result)
		}
	}
	putFake(t, dir+"/rows", fmt.Sprintf(`[{"id":"first","sessionId":"one","state":"working","status":"idle","pid":%d}]`, child.PID))
	if _, err = b.Connect(t.Context(), child); err == nil {
		t.Fatal("closed background rejoined")
	}
	// A kept worktree keeps the row, without a process.
	putFake(t, dir+"/rows", `[{"id":"first","sessionId":"one","state":"done"}]`)
	child.PID++
	connect(t, b, child)
	if b.SessionKey(child) != child.Key.MeshKey() {
		t.Fatal("manual resume inherited background key")
	}
}

func TestAgentRecoveryAndRollback(t *testing.T) {
	b, r, caller, child, lines, replies := localAgent(t)
	a := launchLocal(t, b, caller, child)
	inboxFrame(t, lines)
	raw, err := os.ReadFile(b.cfg.StateDir + "/delivered.json")
	var legacy struct {
		Members map[string]json.RawMessage `json:"members"`
	}
	if err != nil || json.Unmarshal(raw, &legacy) != nil || len(legacy.Members) != 1 || legacy.Members[caller.MeshKey()] == nil {
		t.Fatal("background identity visible to old daemon")
	}
	b.members = map[string]member{}
	b.agents = map[string]launch{}
	if err = b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.runAgents()
	b.wakes.Wait()
	if !b.record(a.ID).Turn || len(replies) != 0 {
		t.Fatal("did not wait for the retrying hook")
	}
	b.settled[a.ID] = time.Now().Add(-36 * time.Second)
	b.runAgents()
	b.wakes.Wait()
	if !strings.Contains(inboxFrame(t, replies), "finished a turn while amesh was down") || b.record(a.ID).Turn {
		t.Fatal("lost turn")
	}
	*r = (*r)[:1]
	if err = b.update(a.ID, func(v *launch) { v.State = "closing"; v.CloseID = uuid.NewString() }); err != nil {
		t.Fatal(err)
	}
	if err = b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.runAgents()
	b.wakes.Wait()
	if b.record(a.ID).State != "closed" {
		t.Fatal("close did not finish")
	}
}

func TestAgentTimeBounds(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		q := asking{ID: uuid.NewString(), Name: "worker", Session: caller.MeshKey(), Machine: "mac"}
		res := b.ask(t.Context(), q, true, func(context.Context) (contract.AgentResponse, error) { return contract.AgentResponse{}, nil })
		if time.Since(start) != 45*time.Second || !strings.Contains(value(res.Message), "still starting") {
			t.Fatal("wrong deadline")
		}
		a := launch{ID: q.ID, Background: "first", State: "launching", Started: start.UnixMilli(), Session: registry.Session{LaunchSession: "one"}}
		if err := b.saveLocked(a); err != nil {
			t.Fatal(err)
		}
		if b.startAgent(t.Context(), a) == nil || time.Since(start) != 75*time.Second {
			t.Fatal("wrong startup deadline")
		}
	})
	for _, limit := range []int64{9, 128} {
		text := answerText(strings.Repeat("界", 120), false, limit)
		if !utf8.ValidString(text) || int64(len(text)) > limit || limit > 100 && !strings.HasSuffix(text, "conversation]") {
			t.Fatal("bad answer cut")
		}
	}
}

func TestRemoteAgentRequests(t *testing.T) {
	var hello contract.HelloResponse
	if err := json.Unmarshal(hubtest.Example(t, "helloResponse"), &hello); err != nil {
		t.Fatal(err)
	}
	hello.Features = append(hello.Features, "spawn", "spawn-clients")
	var calls atomic.Int32
	requests := make(chan contract.SpawnRequest, 8)
	b, r := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/hello": func(w http.ResponseWriter, _ *http.Request) { _ = json.NewEncoder(w).Encode(hello) },
		"POST /peer/spawns": func(w http.ResponseWriter, r *http.Request) {
			var req contract.SpawnRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			requests <- req
			switch req.Machine {
			case "away", "old", "busy":
				code := map[string]int{"away": 409, "old": 409, "busy": 429}[req.Machine]
				w.WriteHeader(code)
				_ = json.NewEncoder(w).Encode(contract.ErrorBody{Error: map[string]contract.ErrorCode{"away": "machine_offline", "old": "spawn_unsupported", "busy": "rate_limited"}[req.Machine], Message: req.Machine})
			default:
				if calls.Add(1) == 1 {
					panic(http.ErrAbortHandler)
				}
				_ = json.NewEncoder(w).Encode(contract.AgentResponse{Result: contract.AgentResult{ID: req.ID, State: "failed", Reason: new(contract.AgentReasonTimedOut)}})
			}
		},
		"GET /peer/peers": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"peers":[],"machines":[{"name":"server","status":"online","projects":["app"]},{"name":"codex-host","status":"online","projects":["app"],"clients":["claude","codex"]}]}`)
		},
		"POST /peer/stops": func(w http.ResponseWriter, r *http.Request) {
			var req contract.StopRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = json.NewEncoder(w).Encode(contract.AgentResponse{Result: contract.AgentResult{ID: req.ID, State: "stopped", Address: &req.Address}})
		},
	})
	fakeClaude(t, b)
	caller := testSession()
	inbox, lines, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	caller.SocketPath = inbox
	*r = testRegistry{caller}
	connect(t, b, caller)
	launchOn := func(machine string) contract.McpSpawnAgentResult {
		return b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "worker", Brief: "review", Machine: &machine, Project: "app"})
	}
	for _, machine := range []string{"away", "old", "busy"} {
		result := launchOn(machine)
		if value(result.Reason) != machine || slices.Contains(*result.Known, "server") != (machine == "old") {
			t.Fatal(result)
		}
		<-requests
	}
	refused := b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "worker", Brief: "review", Machine: new("old"), Project: "app", Client: new("codex")})
	if !slices.Equal(*refused.Known, []string{"codex-host"}) {
		t.Fatal(*refused.Known)
	}
	<-requests
	result := launchOn("server")
	one, two := <-requests, <-requests
	if one.ID != two.ID || one.Brief != two.Brief || one.From.Session != caller.MeshKey() || !strings.Contains(value(result.Reason), "still starting") {
		t.Fatal("launch retry changed")
	}
	if n, e := b.client.Pending(caller.MeshKey()); e != nil || n != 0 {
		t.Fatal("launch entered outbox")
	}
	b.asks = map[string]asking{}
	if err = b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	conn, _ := b.client.Connection()
	if err = b.prepareLog(t.Context(), conn); err != nil {
		t.Fatal(err)
	}
	late := contract.AgentEvent{ID: one.ID, Seq: 78, Op: "spawn", State: "failed", Session: caller.MeshKey(), Reason: new(contract.AgentReasonTimedOut), Message: new("no outcome in time")}
	if err = b.agentEvent(t.Context(), conn, late); err != nil {
		t.Fatal(err)
	}
	if text := inboxFrame(t, lines); !strings.Contains(text, "launching worker on server failed: no outcome in time. No reply needed.") {
		t.Fatal("wrong failure notice", text)
	}
	event := contract.AgentEvent{ID: one.ID, Seq: 79, Op: "spawn", State: "started", Session: caller.MeshKey(), Address: new("worker@app:server")}
	if err = b.agentEvent(t.Context(), conn, event); err != nil {
		t.Fatal(err)
	}
	if text := inboxFrame(t, lines); !strings.Contains(text, "worker@app:server is up.") || strings.Contains(text, ` from="`) {
		t.Fatal("wrong outcome notice")
	}
	event.Seq = 80
	if err = b.agentEvent(t.Context(), conn, event); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lines:
		t.Fatal("repeated outcome")
	default:
	}
	if res := b.StopAgent(t.Context(), caller, contract.McpStopAgentArguments{Address: *event.Address}); !res.Stopped {
		t.Fatal(res)
	}
}

func TestAgentOldHubAndTrust(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	dir := fakeClaude(t, b)
	caller := testSession()
	*r = testRegistry{caller}
	connect(t, b, caller)
	res := b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Machine: new("server"), Name: "worker", Project: "app", Brief: "review"})
	if !strings.Contains(value(res.Reason), "support") {
		t.Fatal(res)
	}
	if err := os.MkdirAll(dir+"/work/.git", 0o700); err != nil {
		t.Fatal(err)
	}
	if len(b.offer().Projects) != 0 {
		t.Fatal("trusted subfolder bypassed repository root")
	}
	putFake(t, dir+"/.claude.json", fmt.Sprintf(`{"projects":{%q:{"hasTrustDialogAccepted":true}}}`, dir+"/work"))
	if !slices.Contains(b.offer().Projects, "app") {
		t.Fatal("missing trusted project")
	}
	t.Setenv("HOME", dir)
	b.cfg.ClaudeConfigDirs = []string{dir + "/.claude"}
	if !slices.Contains(b.offer().Projects, "app") {
		t.Fatal("default seat")
	}
	b.cfg.SpawnRoots = nil
	if b.offer() != nil {
		t.Fatal("spawn enabled without roots")
	}
}

func TestAgentLaunchStreamAndReplies(t *testing.T) {
	var applied atomic.Bool
	var registrations atomic.Int32
	sends := make(chan contract.SendRequest, 3)
	reports := make(chan contract.AgentReport, 10)
	b, r := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/reports": func(w http.ResponseWriter, r *http.Request) {
			var req contract.ReportsRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			var report contract.AgentReport
			_ = json.Unmarshal(req.Reports[0], &report)
			reports <- report
			_ = json.NewEncoder(w).Encode(contract.ReportsResponse{Results: []contract.ReportsResponseResultsItem{{ID: report.ID, Applied: applied.Load()}}})
		},
		"PUT /peer/sessions/{key}": func(w http.ResponseWriter, r *http.Request) {
			var req contract.SessionRegisterRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Spawn == nil || req.Spawn.By != "atlas" {
				t.Error("wrong registration")
			}
			if registrations.Add(1) == 1 {
				panic(http.ErrAbortHandler)
			}
			_ = json.NewEncoder(w).Encode(contract.SessionRegisterResponse{Session: contract.SessionInfo{Key: r.PathValue("key"), Address: "worker@app:mac"}})
		},
		"POST /peer/heartbeat": func(w http.ResponseWriter, r *http.Request) {
			var req contract.HeartbeatRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Spawn == nil || !slices.Contains(req.Spawn.Projects, "app") {
				t.Error("missing offer")
			}
			_, _ = io.WriteString(w, "{}")
		},
		"POST /peer/messages": func(w http.ResponseWriter, r *http.Request) {
			var req contract.SendRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			sends <- req
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":"unknown_endpoint","message":"ended"}`)
		},
		"POST /peer/sessions/{key}/end": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{}") },
	})
	dir := fakeClaude(t, b)
	conn, _ := b.client.Connection()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	b.ack = func(context.Context, int64) error { return nil }
	run := streamRun{b: b, cancel: cancel, tails: map[string]chan struct{}{}, slots: make(chan struct{}, 8)}
	e := contract.SpawnEvent{ID: uuid.NewString(), Kind: "spawn", Name: "worker", Project: "app", Launcher: contract.EndpointRef{ID: "pe_abcdefghijk", Name: "atlas-telegram", Peer: "atlas"}, ExpiresAt: 1, Seq: 10}
	raw, _ := json.Marshal(e)
	spawn := func() {
		t.Helper()
		if err := run.handle(ctx, contract.EventStreamItem{Event: "spawn", ID: new("10"), Data: string(raw)}); err != nil {
			t.Fatal(err)
		}
		run.wg.Wait()
		if ctx.Err() != nil {
			t.Fatal(context.Cause(ctx))
		}
		if report := <-reports; report.State != "starting" || report.ID != e.ID {
			t.Fatal(report)
		}
	}
	spawn()
	if _, err := os.Stat(dir + "/calls"); !os.IsNotExist(err) {
		t.Fatal("unapplied launch executed")
	}
	applied.Store(true)
	spawn()
	spawn()
	if err := run.handle(ctx, contract.EventStreamItem{Event: "endpoint", Data: `{"id":"pe_other","state":"closed"}`}); err != nil {
		t.Fatal(err)
	}
	child := testSession()
	child.ConfigDir = dir
	child.CWD = dir + "/work/app"
	inbox, lines, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	child.SocketPath = inbox
	*r = testRegistry{child}
	connect(t, b, child)
	key := b.SessionKey(child)
	if key == child.MeshKey() {
		t.Fatal("pipe escaped launch binding")
	}
	if err = b.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	b.wakes.Wait()
	if registrations.Load() != 2 {
		t.Fatal("lost register not retried")
	}
	calls, _ := os.ReadFile(dir + "/calls")
	if strings.Count(string(calls), "--bg") != 1 || !strings.Contains(string(calls), fmt.Sprintf(launchNote, e.Launcher.Name)) {
		t.Fatal("duplicate launch or wrong note")
	}
	if _, err = b.bind(conn, e.Launcher, []string{key}, true); err != nil {
		t.Fatal(err)
	}
	msg := contract.MessageEvent{ID: uuid.NewString(), Session: key, Text: "work", Endpoint: e.Launcher, ExpiresAt: time.Now().Add(time.Hour).UnixMilli()}
	for range 2 {
		if err = b.receive(ctx, conn, msg); err != nil {
			t.Fatal(err)
		}
	}
	text := inboxFrame(t, lines)
	if !strings.Contains(text, `from-name="atlas-telegram"`) || !strings.Contains(text, "from atlas-telegram, which launched you") {
		t.Fatal("wrong conversation")
	}
	if err = b.AgentStop(ctx, uuid.NewString(), child, "done", false, false); err != nil {
		t.Fatal(err)
	}
	if n, pendingErr := b.client.Pending(key); pendingErr != nil || n != 1 {
		t.Fatal("answer not durable")
	}
	drain, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- b.client.Drain(drain, b.reregister, b.completed) }()
	defer func() { stop(); <-done }()
	req := <-sends
	if value(req.To.Endpoint) != e.Launcher.ID || req.Origin != "unknown" || req.Text != "done" {
		t.Fatal("wrong automatic reply")
	}
	waitAgent(t, func() bool { n, _ := b.client.Pending(key); return n == 0 })
	for _, kind := range []string{"delivery", "limit"} {
		if err = b.writeNotice(ctx, conn, notice{kind: kind, messageID: req.ID, session: key, cause: "limit"}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-lines:
		t.Fatal("duplicate brief or refusal loop")
	default:
	}
	if err = b.take(ctx, conn.Log, contract.SpawnEvent{}, contract.StopEvent{ID: uuid.NewString(), Session: key}); err != nil {
		t.Fatal(err)
	}
	b.wakes.Wait()
	if b.record(e.ID).State != "closed" {
		t.Fatal("launcher gone stop did not close")
	}
}

func TestAgentConcurrentNamesAndEarlyPipe(t *testing.T) {
	b, r, caller, child, _, _ := localAgent(t)
	dir := b.cfg.StateDir
	putFake(t, dir+"/rows", "[]")
	second := child
	second.PID++
	second.SessionID = "two"
	*r = append(*r, second)
	results := make(chan contract.McpSpawnAgentResult, 2)
	for range 2 {
		go func() {
			results <- b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Brief: uuid.NewString()})
		}()
	}
	waitAgent(t, func() bool { raw, _ := os.ReadFile(dir + "/calls"); return strings.Count(string(raw), "--bg") == 2 })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := b.admitAgent(ctx, child); err == nil {
		t.Fatal("pipe did not wait for identity")
	}
	if _, ok := b.member(child.MeshKey()); ok {
		t.Fatal("ordinary key leaked")
	}
	putFake(t, dir+"/rows", `[{"id":"second","sessionId":"two"},{"id":"first","sessionId":"one"}]`)
	connect(t, b, child)
	connect(t, b, second)
	firstResult, secondResult := <-results, <-results
	if !firstResult.Started || !secondResult.Started || value(firstResult.Address) == value(secondResult.Address) {
		t.Fatal("launch collision")
	}
	for s, id := range map[registry.Session]string{child: "first", second: "second"} {
		a, ok := b.agent(b.SessionKey(s))
		if !ok || a.Background != id {
			t.Fatal("launch matched by name")
		}
	}
}

func TestAgentWakeCopyAndClose(t *testing.T) {
	for _, copyWake := range []bool{false, true} {
		t.Run(fmt.Sprint(copyWake), func(t *testing.T) {
			b, r, caller, child, lines, _ := localAgent(t)
			a := launchLocal(t, b, caller, child)
			inboxFrame(t, lines)
			*r = (*r)[:1]
			if err := b.reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			dir := b.cfg.StateDir
			if copyWake {
				putFake(t, dir+"/copy", "")
			}
			result, err := b.SendMessage(t.Context(), caller, contract.McpSendMessageArguments{To: a.Address, Message: "wake"})
			if err != nil || !result.Accepted {
				t.Fatal("not held")
			}
			waitAgent(t, func() bool { raw, _ := os.ReadFile(dir + "/calls"); return strings.Contains(string(raw), "--resume") })
			if copyWake {
				waitAgent(t, func() bool {
					raw, _ := os.ReadFile(dir + "/calls")
					return strings.Contains(string(raw), "stop copied\nrm copied\n--resume one --bg")
				})
				child.PID++
				*r = append(*r, child)
				connect(t, b, child)
				if !strings.Contains(inboxFrame(t, lines), "wake") {
					t.Fatal("message lost to a copy")
				}
				b.wakes.Wait()
			} else {
				if !b.StopAgent(t.Context(), caller, contract.McpStopAgentArguments{Address: a.Address}).Stopped {
					t.Fatal("close during wake failed")
				}
				if b.record(a.ID).State != "closed" || len(b.record(a.ID).Held) != 0 {
					t.Fatal("close left pending messages")
				}
			}
			select {
			case <-lines:
				t.Fatal("message written without live pipe")
			default:
			}
		})
	}
}

func TestAgentCrashAdoption(t *testing.T) {
	for _, count := range []int{0, 1, 2} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			b, _, caller, child, lines, _ := localAgent(t)
			a := launch{State: "launching", Folder: child.CWD, Started: time.Now().UnixMilli(), Local: caller.MeshKey(), Brief: "recover", ID: uuid.NewString(), Name: "worker", Project: "app", Launcher: contract.EndpointRef{Peer: "review@webapp:mac", Name: "review"}}
			rows := []map[string]any{}
			for i := range count {
				rows = append(rows, map[string]any{"id": fmt.Sprint(i + 1), "name": "worker", "sessionId": "one", "cwd": child.CWD, "startedAt": a.Started + 1})
			}
			raw, _ := json.Marshal(rows)
			putFake(t, b.cfg.StateDir+"/rows", string(raw))
			if err := b.store.PutAgent(a.ID, a); err != nil {
				t.Fatal(err)
			}
			if err := b.restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			b.runAgents()
			if count == 1 {
				connect(t, b, child)
			}
			b.wakes.Wait()
			got := b.record(a.ID)
			if count == 1 {
				if got.State != "running" || got.Background != "1" || !strings.Contains(inboxFrame(t, lines), "recover") {
					t.Fatal("session was not adopted")
				}
			} else if got.State != "failed" || value(got.Result.Reason) != "launch_failed" {
				t.Fatal("unsafe adoption")
			}
			if _, err := os.Stat(b.cfg.StateDir + "/launched"); !os.IsNotExist(err) {
				t.Fatal("re-launched after crash")
			}
		})
	}
}

func TestAgentMidTurnDeath(t *testing.T) {
	b, r, caller, child, lines, replies := localAgent(t)
	a := launchLocal(t, b, caller, child)
	inboxFrame(t, lines)
	*r = (*r)[:1]
	if err := b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, gone := range []time.Duration{0, 58 * time.Second, time.Minute} {
		if gone > 0 {
			if err := b.update(a.ID, func(v *launch) { v.Gone = time.Now().Add(-gone) }); err != nil {
				t.Fatal(err)
			}
		}
		b.runAgents()
		b.wakes.Wait()
		if b.record(a.ID).Turn != (gone < time.Minute) {
			t.Fatal("wrong time of report")
		}
	}
	if !strings.Contains(inboxFrame(t, replies), "worker stopped: process exited mid-turn") {
		t.Fatal("missing failure")
	}
}

func TestAgentOfferRefresh(t *testing.T) {
	hellos := make(chan contract.HelloRequest, 4)
	var fetches atomic.Int32
	b, _ := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/hello": func(w http.ResponseWriter, r *http.Request) {
			var req contract.HelloRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			hellos <- req
			hubtest.Reply(t, "helloResponse")(w, r)
		},
		"GET /peer/peers": func(w http.ResponseWriter, _ *http.Request) {
			if fetches.Add(1) == 3 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			_, _ = io.WriteString(w, `{"machines":[{"name":"server","status":"online","projects":["app"]}]}`)
		},
	})
	<-hellos
	dir := fakeClaude(t, b)
	b.client.SpawnOffer = b.offer
	b.synchronized = true
	for _, trusted := range []bool{true, false} {
		if !trusted {
			putFake(t, dir+"/.claude.json", "{}")
		}
		if _, err := b.client.Hello(t.Context(), contract.HelloRequest{}); err != nil {
			t.Fatal(err)
		}
		req := <-hellos
		if !slices.Contains(req.Capabilities, "spawn") || req.Spawn == nil || slices.Contains(req.Spawn.Projects, "app") != trusted {
			t.Fatal("stale hello")
		}
	}
	for _, projects := range []bool{false, true, true} {
		res, err := b.ListPeers(t.Context(), testSession(), "", projects)
		if err != nil || res.Machines == nil {
			t.Fatal("no machines")
		}
		machines := *res.Machines
		if len(machines) == 0 || machines[0].Name != "mac" || (machines[0].Projects != nil) != projects {
			t.Fatal("wrong project visibility")
		}
		if fetches.Load() == 3 && len(machines) != 1 || fetches.Load() < 3 && len(machines) != 2 {
			t.Fatal("wrong machine fallback")
		}
	}
}

func TestAgentStartLostAndForeignStop(t *testing.T) {
	var attempts atomic.Int32
	reports := make(chan contract.AgentReport, 4)
	b, _ := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/reports": func(w http.ResponseWriter, r *http.Request) {
			var req contract.ReportsRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			var report contract.AgentReport
			_ = json.Unmarshal(req.Reports[0], &report)
			reports <- report
			if attempts.Add(1) == 1 {
				panic(http.ErrAbortHandler)
			}
			_ = json.NewEncoder(w).Encode(contract.ReportsResponse{Results: []contract.ReportsResponseResultsItem{{ID: report.ID, Applied: attempts.Load() > 2}}})
		},
	})
	dir := fakeClaude(t, b)
	conn, _ := b.client.Connection()
	e := contract.SpawnEvent{ID: uuid.NewString(), Name: "worker", Project: "app"}
	if err := b.take(t.Context(), conn.Log, e, contract.StopEvent{}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if report := <-reports; report.ID != e.ID || report.State != "starting" {
			t.Fatal("wrong replay")
		}
	}
	if err := b.take(t.Context(), conn.Log, contract.SpawnEvent{}, contract.StopEvent{ID: uuid.NewString(), Session: testSession().MeshKey()}); err != nil {
		t.Fatal(err)
	}
	first, last := <-reports, <-reports
	if first.State != "starting" || last.State != "failed" || value(last.Reason) != "stop_failed" || first.ID != last.ID {
		t.Fatal("unknown close accepted")
	}
	if _, err := os.Stat(dir + "/calls"); !os.IsNotExist(err) {
		t.Fatal("unexpected CLI call")
	}
}

func TestAgentKnownBackgroundAfterCrash(t *testing.T) {
	b, _, caller, child, lines, _ := localAgent(t)
	a := launch{State: "launching", Folder: child.CWD, Started: time.Now().UnixMilli(), Local: caller.MeshKey(), Brief: "resume", Background: "first", ID: uuid.NewString(), Name: "worker", Project: "app", Launcher: contract.EndpointRef{Peer: "review@webapp:mac", Name: "review"}}
	if err := b.store.PutAgent(a.ID, a); err != nil {
		t.Fatal(err)
	}
	if err := b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.runAgents()
	connect(t, b, child)
	b.wakes.Wait()
	if !strings.Contains(inboxFrame(t, lines), "resume") || b.record(a.ID).State != "running" {
		t.Fatal("recorded launch did not finish")
	}
	if _, err := os.Stat(b.cfg.StateDir + "/launched"); !os.IsNotExist(err) {
		t.Fatal("ran background command again")
	}
}

func TestAgentNoticeOnlyAndOtherSender(t *testing.T) {
	b, _, caller, child, lines, replies := localAgent(t)
	a := launchLocal(t, b, caller, child)
	inboxFrame(t, lines)
	if err := b.AgentStop(t.Context(), uuid.NewString(), child, "", false, false); err != nil {
		t.Fatal(err)
	}
	conn, _ := b.client.Connection()
	conn.Machine.ID = "local"
	conn.Log = "local"
	if err := b.writeNotice(t.Context(), conn, notice{kind: "agent", cause: "agent", source: "9", session: a.Session.MeshKey(), detail: "closed"}); err != nil {
		t.Fatal(err)
	}
	inboxFrame(t, lines)
	if err := b.AgentStop(t.Context(), uuid.NewString(), child, "notice only", false, false); err != nil {
		t.Fatal(err)
	}
	select {
	case <-replies:
		t.Fatal("answered notice")
	default:
	}
	d := relay.Delivery{ID: uuid.NewString(), Inbox: child.SocketPath, ReplyAddress: "other@app:mac", Message: envelope.Message{From: envelope.Address(caller.SocketPath), FromName: "other", Body: "normal"}}
	if _, err := b.deliverAgent(t.Context(), a.Session, d, "another"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(inboxFrame(t, lines), "call send_message") {
		t.Fatal("other sender lost reply line")
	}
}

func agentUp(t *testing.T) (*Backend, *testRegistry, registry.Session, registry.Session, launch, <-chan []byte, <-chan []byte) {
	t.Helper()
	b, r, caller, child, lines, replies := localAgent(t)
	a := launchLocal(t, b, caller, child)
	inboxFrame(t, lines)
	return b, r, caller, child, a, lines, replies
}

func noFrame(t *testing.T, lines <-chan []byte, reason string) {
	t.Helper()
	select {
	case line := <-lines:
		t.Fatal(reason, string(line))
	case <-time.After(100 * time.Millisecond):
	}
}

func TestAgentAnswerOncePerTurnEnd(t *testing.T) {
	b, _, _, child, a, _, replies := agentUp(t)
	id := uuid.NewString()
	for range 2 {
		if err := b.AgentStop(t.Context(), id, child, "done", false, false); err != nil {
			t.Fatal(err)
		}
		b.wakes.Wait()
	}
	if !strings.Contains(inboxFrame(t, replies), "done") {
		t.Fatal("missing answer")
	}
	noFrame(t, replies, "repeated hook doubled the answer")
	if len(b.record(a.ID).Replies) != 0 {
		t.Fatal("answer still waits")
	}
}

func TestAgentAnswerSurvivesRestart(t *testing.T) {
	b, _, _, child, a, _, replies := agentUp(t)
	b.jobs[a.ID] = true
	if err := b.AgentStop(t.Context(), uuid.NewString(), child, "kept answer", false, false); err != nil {
		t.Fatal(err)
	}
	b.agents, b.members, b.jobs = map[string]launch{}, map[string]member{}, map[string]bool{}
	if err := b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.runAgents()
	b.wakes.Wait()
	if !strings.Contains(inboxFrame(t, replies), "kept answer") || len(b.record(a.ID).Replies) != 0 {
		t.Fatal("stored answer was not delivered")
	}
}

func TestAgentNoticeDuringTurnKeepsAnswer(t *testing.T) {
	b, r, _, child, a, lines, replies := agentUp(t)
	if err := b.AgentStop(t.Context(), uuid.NewString(), child, "started a build", true, false); err != nil {
		t.Fatal(err)
	}
	inboxFrame(t, replies)
	// Finished background work starts a turn that amesh did not open.
	(*r)[1].Status = "busy"
	if err := b.writeNotice(t.Context(), b.localConnection(), notice{kind: "agent", cause: "agent", source: "9", session: a.Session.MeshKey(), detail: "closed"}); err != nil {
		t.Fatal(err)
	}
	inboxFrame(t, lines)
	if err := b.AgentStop(t.Context(), uuid.NewString(), child, "build passed", false, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(inboxFrame(t, replies), "build passed") {
		t.Fatal("notice swallowed the answer")
	}
}

func TestAgentQueuedMessageKeepsTurnOpen(t *testing.T) {
	b, r, caller, child, a, lines, replies := agentUp(t)
	(*r)[1].Status = "busy"
	if res, err := b.SendMessage(t.Context(), caller, contract.McpSendMessageArguments{To: a.Address, Message: "next"}); err != nil || !res.Accepted {
		t.Fatal("not sent", err)
	}
	inboxFrame(t, lines)
	if err := b.AgentStop(t.Context(), uuid.NewString(), child, "first", false, false); err != nil {
		t.Fatal(err)
	}
	inboxFrame(t, replies)
	if !b.record(a.ID).Turn {
		t.Fatal("second turn is not open")
	}
	// Claude Code can answer both messages in one turn. No hook follows then.
	(*r)[1].Status = "idle"
	if err := b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.runAgents()
	b.wakes.Wait()
	b.settled[a.ID] = b.settled[a.ID].Add(-36 * time.Second)
	b.runAgents()
	b.wakes.Wait()
	if b.record(a.ID).Turn {
		t.Fatal("merged turn stayed open")
	}
	noFrame(t, replies, "false report for a merged turn")
}

func TestAgentMessageAtProcessExitWakes(t *testing.T) {
	b, r, caller, child, a, lines, _ := agentUp(t)
	live := child.SocketPath
	(*r)[1].SocketPath = b.cfg.StateDir + "/gone.sock"
	b.mu.Lock()
	b.jobs[a.ID] = true
	b.mu.Unlock()
	if res, err := b.SendMessage(t.Context(), caller, contract.McpSendMessageArguments{To: a.Address, Message: "last moment"}); err != nil || !res.Accepted {
		t.Fatal("message to an exiting process refused", err)
	}
	*r = (*r)[:1]
	b.mu.Lock()
	delete(b.jobs, a.ID)
	b.mu.Unlock()
	b.runAgents()
	waitAgent(t, func() bool {
		raw, _ := os.ReadFile(b.cfg.StateDir + "/calls")
		return strings.Contains(string(raw), "--resume one --bg")
	})
	child.PID++
	child.SocketPath = live
	*r = append(*r, child)
	connect(t, b, child)
	if !strings.Contains(inboxFrame(t, lines), "last moment") {
		t.Fatal("message lost")
	}
	b.wakes.Wait()
}

func TestAgentWakeFailureTellsLocalSender(t *testing.T) {
	b, r, caller, _, a, _, replies := agentUp(t)
	*r = (*r)[:1]
	if err := b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	putFake(t, b.cfg.StateDir+"/rows", "[]")
	if res, err := b.SendMessage(t.Context(), caller, contract.McpSendMessageArguments{To: a.Address, Message: "wake"}); err != nil || !res.Accepted {
		t.Fatal("not held", err)
	}
	if text := inboxFrame(t, replies); !strings.Contains(text, "your message to worker@app:mac did not arrive: The agent could not be started again. No reply needed.") {
		t.Fatal("wrong notice", text)
	}
	b.wakes.Wait()
}

func TestAgentLaunchWithoutIDIsStopped(t *testing.T) {
	b, _, caller, child, _, _ := localAgent(t)
	dir := b.cfg.StateDir
	script, err := os.ReadFile(dir + "/fake")
	if err != nil {
		t.Fatal(err)
	}
	putFake(t, dir+"/fake", strings.ReplaceAll(string(script), "touch launched; printed first", "touch launched; exit 1"))
	putFake(t, dir+"/rows", fmt.Sprintf(`[{"id":"first","sessionId":"one","name":"worker","cwd":%q,"startedAt":%d,"pid":%d}]`, child.CWD, time.Now().Add(time.Minute).UnixMilli(), child.PID))
	res := b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Brief: "review"})
	b.wakes.Wait()
	if _, err = os.Stat(dir + "/stop-first"); res.Started || err != nil {
		t.Fatal("failed launch left its session running", err)
	}
	if _, err = b.Connect(t.Context(), child); err == nil {
		t.Fatal("session of a failed launch joined the mesh")
	}
}

func TestAgentCloseFailureKeepsIdle(t *testing.T) {
	b, r, caller, _, a, _, _ := agentUp(t)
	*r = (*r)[:1]
	if err := b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	putFake(t, b.cfg.StateDir+"/rows", "broken")
	if res := b.StopAgent(t.Context(), caller, contract.McpStopAgentArguments{Address: a.Address}); res.Stopped || res.Reason == nil {
		t.Fatal("close did not fail")
	}
	b.wakes.Wait()
	if b.record(a.ID).State != "idle" {
		t.Fatal("agent without a process counts as running")
	}
}

func TestAgentAfterHubLogChange(t *testing.T) {
	reports := make(chan contract.StateReport, 4)
	b, r := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/reports": func(w http.ResponseWriter, r *http.Request) {
			var req contract.ReportsRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			var report contract.StateReport
			_ = json.Unmarshal(req.Reports[0], &report)
			reports <- report
			_ = json.NewEncoder(w).Encode(contract.ReportsResponse{Results: []contract.ReportsResponseResultsItem{{ID: report.ID, Applied: true, State: new(contract.DeliveryState(report.State))}}})
		},
		"POST /peer/sessions/{key}/end": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{}") },
	})
	dir := fakeClaude(t, b)
	conn, _ := b.client.Connection()
	if err := b.prepareLog(t.Context(), conn); err != nil {
		t.Fatal(err)
	}
	child := testSession()
	child.ConfigDir = dir
	child.LaunchSession = "one"
	inbox, lines, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	child.SocketPath = inbox
	*r = testRegistry{child}
	a := launch{ID: uuid.NewString(), Name: "worker", State: "running", Background: "first", Log: "lg_replaced", Session: child, Address: "worker@app:mac", Launcher: contract.EndpointRef{ID: "pe_abcdefghijk", Name: "atlas", Peer: "atlas"}}
	a.Held = []relay.Delivery{{ID: uuid.NewString(), Log: "lg_replaced", Session: child.MeshKey(), ReplyAddress: "atlas", ReplyTo: a.Launcher.ID, Message: envelope.Message{From: "uds:/tmp/relay.sock", FromName: "atlas", Body: "held before the change"}}}
	if err = b.store.PutAgent(a.ID, a); err != nil {
		t.Fatal(err)
	}
	if err = b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.runAgents()
	b.wakes.Wait()
	noFrame(t, lines, "wrote before the relays were bound")
	b.synchronized = true
	b.runAgents()
	if !strings.Contains(inboxFrame(t, lines), "held before the change") {
		t.Fatal("held message lost")
	}
	b.wakes.Wait()
	if err = b.update(a.ID, func(v *launch) { v.State = "closing"; v.CloseID = uuid.NewString(); v.CloseLog = "lg_replaced" }); err != nil {
		t.Fatal(err)
	}
	b.runAgents()
	b.wakes.Wait()
	if b.record(a.ID).State != "closed" {
		t.Fatal("close of a replaced log never finished")
	}
}

func TestHubMessageToIdleAgentIsHeld(t *testing.T) {
	reports := make(chan contract.StateReport, 4)
	b, _ := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/reports": func(w http.ResponseWriter, r *http.Request) {
			var req contract.ReportsRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			var report contract.StateReport
			_ = json.Unmarshal(req.Reports[0], &report)
			reports <- report
			_ = json.NewEncoder(w).Encode(contract.ReportsResponse{Results: []contract.ReportsResponseResultsItem{{ID: report.ID, Applied: true, State: new(contract.DeliveryState(report.State))}}})
		},
	})
	dir := fakeClaude(t, b)
	putFake(t, dir+"/rows", "[]")
	conn, _ := b.client.Connection()
	if err := b.prepareLog(t.Context(), conn); err != nil {
		t.Fatal(err)
	}
	b.synchronized = true
	child := testSession()
	child.ConfigDir = dir
	child.LaunchSession = "one"
	a := launch{ID: uuid.NewString(), Name: "worker", State: "idle", Background: "first", Session: child, Launcher: contract.EndpointRef{ID: "pe_abcdefghijk", Name: "atlas", Peer: "atlas"}}
	if err := b.store.PutAgent(a.ID, a); err != nil {
		t.Fatal(err)
	}
	if err := b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.bind(conn, a.Launcher, []string{child.MeshKey()}, true); err != nil {
		t.Fatal(err)
	}
	msg := contract.MessageEvent{ID: uuid.NewString(), Session: child.MeshKey(), Text: "work", Endpoint: a.Launcher, ExpiresAt: time.Now().Add(time.Hour).UnixMilli()}
	b.jobs[a.ID] = true
	for range 2 {
		if err := b.receive(t.Context(), conn, msg); err != nil {
			t.Fatal(err)
		}
	}
	if len(b.record(a.ID).Held) != 1 || len(reports) != 0 {
		t.Fatal("message was not held once")
	}
	delete(b.jobs, a.ID)
	b.runAgents()
	b.wakes.Wait()
	if report := <-reports; report.ID != msg.ID || report.State != "dropped" || value(report.Reason) != "route_failed" {
		t.Fatal("wrong report", report)
	}
}

func TestAgentTextsMatchContract(t *testing.T) {
	var frame contract.NativeUserFrame
	if err := json.Unmarshal(hubtest.Example(t, "nativeBriefFrame"), &frame); err != nil {
		t.Fatal(err)
	}
	const body = "Find out why the nightly index build got slower this week and tell me the cause. Do not change anything yet."
	d := relay.Delivery{FromLauncher: true, ID: frame.MsgID, Message: envelope.Message{From: "uds:/tmp/cc-socks/a2d2eceb4c54a110.sock", FromSession: "pe_H6c0Zr8fYt2u", FromName: "review@webapp:mac", FromMode: "prompting", Body: body}}
	if text, err := d.NativeText(); err != nil || text != frame.Message.Content {
		t.Fatal("brief differs from the contract", err, text)
	}
}

func TestSpawnRepeatNeedsNewHello(t *testing.T) {
	for _, rolledBack := range []bool{false, true} {
		var hello contract.HelloResponse
		if err := json.Unmarshal(hubtest.Example(t, "helloResponse"), &hello); err != nil {
			t.Fatal(err)
		}
		hello.Features = []string{"spawn", "spawn-clients"}
		var mu sync.Mutex
		hellos, spawns := 0, 0
		b, _ := fixture(t, map[string]http.HandlerFunc{
			"POST /peer/hello": func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				hellos++
				json.NewEncoder(w).Encode(hello)
			},
			"POST /peer/spawns": func(w http.ResponseWriter, r *http.Request) {
				var req contract.SpawnRequest
				json.NewDecoder(r.Body).Decode(&req)
				mu.Lock()
				defer mu.Unlock()
				spawns++
				if spawns == 1 {
					if rolledBack {
						hello.Features = []string{"spawn"}
					}
					panic(http.ErrAbortHandler)
				}
				json.NewEncoder(w).Encode(contract.AgentResponse{Result: contract.AgentResult{ID: req.ID, State: "started", Address: new("worker@app:server")}})
			},
		})
		fakeClaude(t, b)
		s := testSession()
		connect(t, b, s)
		mu.Lock()
		before := hellos
		mu.Unlock()
		res := b.SpawnAgent(t.Context(), s, contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Brief: "check", Machine: new("server"), Client: new("codex")})
		mu.Lock()
		if hellos != before+1 || res.Started == rolledBack || rolledBack && (spawns != 1 || !strings.Contains(value(res.Reason), "still starting")) {
			t.Error("unsafe repetition", rolledBack, hellos, spawns, value(res.Reason))
		}
		mu.Unlock()
	}
}

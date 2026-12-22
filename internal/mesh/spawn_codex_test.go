package mesh

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/codex"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/hub/hubtest"
	"github.com/tenequm/amesh/internal/registry"
)

func TestSpawnClientNegotiation(t *testing.T) {
	for _, supported := range []bool{false, true} {
		var hello contract.HelloResponse
		if err := json.Unmarshal(hubtest.Example(t, "helloResponse"), &hello); err != nil {
			t.Fatal(err)
		}
		hello.Features = []string{"spawn"}
		if supported {
			hello.Features = append(hello.Features, "spawn-clients")
		}
		requests := make(chan contract.SpawnRequest, 2)
		b, _ := fixture(t, map[string]http.HandlerFunc{
			"POST /peer/hello": func(w http.ResponseWriter, _ *http.Request) { json.NewEncoder(w).Encode(hello) },
			"POST /peer/spawns": func(w http.ResponseWriter, r *http.Request) {
				var req contract.SpawnRequest
				json.NewDecoder(r.Body).Decode(&req)
				requests <- req
				json.NewEncoder(w).Encode(contract.AgentResponse{Result: contract.AgentResult{ID: req.ID, State: "started", Address: new("worker@app:server")}})
			},
		})
		fakeClaude(t, b)
		s := testSession()
		connect(t, b, s)
		in := contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Brief: "check", Machine: new("server"), Client: new("codex")}
		res := b.SpawnAgent(t.Context(), s, in)
		if res.Started != supported || !supported && len(requests) != 0 {
			t.Fatal("unsafe client negotiation")
		}
		if supported && value((<-requests).Client) != "codex" {
			t.Fatal("missing client")
		}
		in.Client = new("claude")
		if !b.SpawnAgent(t.Context(), s, in).Started || (<-requests).Client != nil {
			t.Fatal("explicit default must be omitted")
		}
		in.Client = new("codex")
		in.Machine = nil
		if got := b.SpawnAgent(t.Context(), s, in); value(got.Reason) != "mac does not launch Codex agents." {
			t.Fatal("missing executable was not refused")
		}
	}
}

type (
	wire       = map[string]any
	fakeServer struct {
		t                                    *testing.T
		home                                 string
		mu                                   sync.Mutex
		ws                                   *websocket.Conn
		calls                                map[string]int
		loaded                               map[string]bool
		turns                                map[string][]wire
		latest, lose, archiveError, reviewer string
		replay                               bool
		refused                              chan string
	}
)

func (f *fakeServer) change(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

func (f *fakeServer) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

func (f *fakeServer) serve(w http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer ws.CloseNow()
	f.change(func() { f.ws = ws })
	for {
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
			Params wire   `json:"params"`
			Error  wire   `json:"error"`
		}
		if wsjson.Read(r.Context(), ws, &req) != nil {
			return
		}
		if req.Method == "initialized" {
			continue
		}
		if req.Method == "" {
			if req.Error == nil {
				f.t.Error("expected JSON-RPC refusal")
			}
			f.refused <- fmt.Sprint(req.ID)
			continue
		}
		var response []byte
		var lost, replay bool
		f.change(func() {
			f.calls[req.Method]++
			var result, fail wire
			result, fail, lost = f.respond(req.Method, req.Params)
			response, _ = json.Marshal(wire{"id": req.ID, "result": result, "error": fail})
			if req.Method == "thread/resume" && f.replay {
				replay = true
				f.replay = false
			}
		})
		if lost {
			return
		}
		if replay {
			for _, id := range []string{"foreign", "descendant", req.Params["threadId"].(string)} {
				if wsjson.Write(r.Context(), ws, wire{"method": "item/tool/requestUserInput", "id": id, "params": wire{"threadId": id}}) != nil {
					return
				}
			}
		}
		if ws.Write(r.Context(), websocket.MessageText, response) != nil {
			return
		}
	}
}

func (f *fakeServer) respond(method string, p wire) (wire, wire, bool) {
	id, _ := p["threadId"].(string)
	switch method {
	case "initialize", "thread/name/set", "turn/interrupt", "thread/unsubscribe":
	case "thread/read":
		parent := ""
		if id == "descendant" {
			parent = f.latest
		}
		return wire{"thread": wire{"id": id, "parentThreadId": parent}}, nil, false
	case "thread/start", "thread/resume":
		if p["sandbox"] != "workspace-write" || p["approvalPolicy"] != "on-request" || p["approvalsReviewer"] != "auto_review" || !strings.Contains(fmt.Sprint(p["developerInstructions"]), "launched through amesh") {
			f.t.Error("missing launch policy")
		}
		config := p["config"].(wire)["mcp_servers.amesh"].(wire)
		env := config["env"].(wire)
		exe, _ := os.Executable()
		if config["command"] != exe || fmt.Sprint(config["args"]) != "[mcp]" || config["enabled"] != true || env["AMESH_LAUNCH"] == nil || env["AMESH_SOCKET_PATH"] != f.home+"/mesh.sock" {
			f.t.Error("wrong MCP configuration")
		}
		if method == "thread/start" {
			if !sameFolder(fmt.Sprint(p["cwd"]), f.home+"/work/app") || p["threadSource"] != "user" || p["model"] != "fast" {
				f.t.Error("wrong launch arguments")
			}
			id = uuid.NewString()
			f.latest = id
		}
		f.loaded[id] = true
		status := "idle"
		if turns := f.turns[id]; len(turns) > 0 && turns[0]["status"] == "inProgress" {
			status = "active"
		}
		return wire{"thread": wire{"id": id, "status": wire{"type": status}}, "approvalsReviewer": f.reviewer, "sandbox": wire{"type": "workspaceWrite"}}, nil, false
	case "thread/loaded/list":
		return wire{"data": slices.Collect(maps.Keys(f.loaded))}, nil, false
	case "thread/turns/list":
		if p["itemsView"] != "full" || p["sortDirection"] != "desc" {
			f.t.Error("incomplete history")
		}
		turns := f.turns[id]
		if p["cursor"] != nil {
			turns = turns[1:]
		} else if len(turns) > 1 {
			return wire{"data": turns[:1], "nextCursor": "older"}, nil, false
		}
		return wire{"data": turns}, nil, false
	case "turn/start":
		if p["turnTrigger"] != "amesh" || p["clientUserMessageId"] == nil || p["approvalPolicy"] != "on-request" || p["approvalsReviewer"] != "auto_review" {
			f.t.Error("wrong submission")
		}
		if !strings.Contains(fmt.Sprint(p["input"]), "amesh notice:") && !strings.Contains(fmt.Sprint(p["input"]), "which launched you") {
			f.t.Error("missing launcher trailer")
		}
		loss := f.lose
		f.lose = ""
		if loss == "closing" || loss == "ActiveTurnNotSteerable" {
			return nil, wire{"code": -32600, "message": "thread is " + loss}, false
		}
		if loss == "before" {
			return nil, nil, true
		}
		turns := f.turns[id]
		if len(turns) == 0 || turns[0]["status"] != "inProgress" {
			u, _ := uuid.NewV7()
			turns = append([]wire{{"id": u.String(), "status": "inProgress", "items": []wire{}}}, turns...)
		}
		turn := turns[0]
		turn["items"] = append(turn["items"].([]wire), wire{"type": "userMessage", "clientId": p["clientUserMessageId"]})
		f.turns[id] = turns
		return wire{"turn": maps.Clone(turn)}, nil, loss == "after"
	case "thread/archive":
		if f.archiveError != "" {
			fail := wire{"code": -32600, "message": f.archiveError}
			if f.archiveError == "draining" {
				fail["data"] = wire{"reason": "serverShuttingDown"}
			}
			f.archiveError = ""
			return nil, fail, false
		}
		delete(f.loaded, id)
	default:
		f.t.Errorf("unexpected method %s", method)
	}
	return wire{}, nil, false
}

func fakeCodex(t *testing.T, b *Backend) *fakeServer {
	t.Helper()
	home := b.cfg.StateDir
	dir := home + "/app-server-control"
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f := &fakeServer{t: t, home: home, calls: map[string]int{}, loaded: map[string]bool{}, turns: map[string][]wire{}, reviewer: "auto_review", refused: make(chan string, 8)}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", home+"/app.sock")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(f.serve))
	server.Listener.Close()
	server.Listener = ln
	server.Start()
	t.Cleanup(server.Close)
	b.cfg.SocketPath = home + "/mesh.sock"
	b.cfg.CodexHomes = []string{home}
	b.cfg.CodexBin = home + "/codex"
	putFake(t, b.cfg.CodexBin, `#!/bin/sh
set -eu
test "$*" = "app-server daemon start"
ln -s "$CODEX_HOME/app.sock" "$CODEX_HOME/app-server-control/app-server-control.sock"
`)
	app := codex.New(home, b.cfg.CodexBin)
	b.threads[home] = app
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); app.Watch(ctx) }()
	t.Cleanup(func() { cancel(); <-done; b.wakes.Wait() })
	return f
}

func spawnCodex(t *testing.T, b *Backend, caller registry.Session) launch {
	t.Helper()
	res := b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Client: new("codex"), Model: new("fast"), Brief: "check"})
	if !res.Started {
		t.Fatal(value(res.Reason))
	}
	b.wakes.Wait()
	m, ok := b.localTarget(*res.Address)
	a, launched := b.agent(m.session.MeshKey())
	if !ok || !launched || a.Address != *res.Address || len(a.Held) != 0 || a.ActiveTurn == "" {
		t.Fatal("missing launch or brief")
	}
	return a
}

func (f *fakeServer) finish(thread, status string, final bool) {
	f.change(func() {
		turn := f.turns[thread][0]
		turn["status"] = status
		turn["items"] = append(turn["items"].([]wire), wire{"type": "agentMessage", "text": "first"}, wire{"type": "agentMessage", "text": "answer"})
		if status == "failed" {
			turn["error"] = wire{"message": "limit"}
		}
		if final {
			turn["completedAt"] = 1
		}
	})
}

func (f *fakeServer) notify(t *testing.T, thread, status string) {
	t.Helper()
	f.mu.Lock()
	ws := f.ws
	f.mu.Unlock()
	if err := wsjson.Write(t.Context(), ws, wire{"method": "thread/status/changed", "params": wire{"threadId": thread, "status": wire{"type": status}}}); err != nil {
		t.Fatal(err)
	}
}

func runUntil(t *testing.T, b *Backend, ready func() bool) {
	t.Helper()
	waitAgent(t, func() bool { b.runAgents(); b.wakes.Wait(); return ready() })
}

func TestCodexLaunchAndUnload(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	list, err := b.ListPeers(t.Context(), caller, "", false)
	if err != nil || !slices.Equal(*(*list.Machines)[0].Clients, []string{"claude", "codex"}) {
		t.Fatal("offer", err)
	}
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	if f.count("initialize") != 1 || f.count("thread/name/set") != 1 || f.count("turn/start") != 1 || len(b.links) != 0 {
		t.Fatal("duplicate connection or fallback")
	}
	if _, err = b.Connect(t.Context(), registry.Session{Codex: true, SessionID: id}); err == nil {
		t.Fatal("registered ordinary thread")
	}
	send := func() {
		res, e := b.SendMessage(t.Context(), caller, contract.McpSendMessageArguments{To: a.Address, Message: "more"})
		if e != nil || !res.Accepted {
			t.Error("send failed", e)
		}
	}
	send()
	b.wakes.Wait()
	if f.count("turn/start") != 2 || b.record(a.ID).ActiveTurn != a.ActiveTurn {
		t.Fatal("message did not join turn")
	}
	f.finish(id, "completed", true)
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return f.count("thread/unsubscribe") == 1 })
	if !strings.Contains(inboxFrame(t, replies), "answer") || len(replies) != 0 {
		t.Fatal("wrong number of answers")
	}
	b.cfg.SpawnMax = 1
	if b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "other", Brief: "check", Project: "app", Client: new("codex")}).Started {
		t.Fatal("loaded thread not counted")
	}
	b.wakes.Wait()
	f.change(func() { delete(f.loaded, id) })
	f.notify(t, id, "notLoaded")
	runUntil(t, b, func() bool { return b.record(a.ID).State == "idle" })
	if b.record(a.ID).countsTowardLimit() {
		t.Fatal("unloaded agent held the limit")
	}
	var sends sync.WaitGroup
	sends.Go(send)
	sends.Go(send)
	sends.Wait()
	runUntil(t, b, func() bool { return f.count("turn/start") == 4 })
	if f.count("thread/resume") != 1 {
		t.Fatal("expected a single resume")
	}
	res := b.StopAgent(t.Context(), caller, contract.McpStopAgentArguments{Address: a.Address})
	if !res.Stopped || res.Kept != nil || f.count("turn/interrupt") != 1 || f.count("thread/archive") != 1 || len(replies) > 0 {
		t.Fatal("close during turn", value(res.Reason))
	}
}

func TestCodexInterrupted(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.finish(id, "interrupted", false)
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return !b.record(a.ID).Interrupted.IsZero() })
	if len(replies) > 0 {
		t.Fatal("premature interruption")
	}
	f.finish(id, "completed", true)
	runUntil(t, b, func() bool { return b.record(a.ID).LastTurn == a.ActiveTurn })
	if !strings.Contains(inboxFrame(t, replies), "answer") {
		t.Fatal("lost completion")
	}
}

func TestCodexCrashGrace(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	f.finish(a.Session.SessionID, "interrupted", false)
	f.disconnect(t)
	runUntil(t, b, func() bool { return !b.record(a.ID).Interrupted.IsZero() })
	c := codexAgent{b, b.app(a)}
	synctest.Test(t, func(t *testing.T) {
		if err := b.update(a.ID, func(v *launch) { v.Interrupted = time.Now() }); err != nil {
			t.Fatal(err)
		}
		turn := codex.Turn{ID: a.ActiveTurn, Status: "interrupted"}
		time.Sleep(29 * time.Second)
		if err := c.handleTurn(a.ID, turn, false, false); err != nil || len(b.record(a.ID).Replies) != 0 {
			t.Fatal("early failure", err)
		}
		time.Sleep(time.Second)
		if err := c.handleTurn(a.ID, turn, false, false); err != nil {
			t.Fatal(err)
		}
		out := b.record(a.ID).Replies
		if len(out) != 1 || !out[0].Failure || out[0].Text != "worker stopped: Codex ended during its turn." {
			t.Fatal("missing failure")
		}
	})
}

func restartMesh(t *testing.T, b *Backend) {
	t.Helper()
	b.wakes.Wait()
	b.members = map[string]member{}
	b.agents = map[string]launch{}
	if err := b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.runAgents()
	b.wakes.Wait()
}

func TestCodexRestoreAndRollback(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	orphan := launch{ID: uuid.NewString(), Client: new(contract.SpawnClientCodex), State: "launching", Started: time.Now().UnixMilli()}
	if err := b.saveLocked(orphan); err != nil {
		t.Fatal(err)
	}
	for _, raw := range b.store.Agents() {
		var old struct {
			State  string            `json:"state"`
			Held   []json.RawMessage `json:"held"`
			Report bool              `json:"report"`
		}
		if json.Unmarshal(raw, &old) != nil || old.State != "" || len(old.Held) > 0 || old.Report {
			t.Fatal("old daemon would run a Codex launch")
		}
	}
	restartMesh(t, b)
	if value(b.record(orphan.ID).Result.Reason) != "launch_failed" || f.count("thread/start") != 1 || len(replies) > 0 {
		t.Fatal("unsafe adoption")
	}
	f.finish(id, "completed", true)
	restartMesh(t, b)
	restartMesh(t, b)
	if !strings.Contains(inboxFrame(t, replies), "answer") || len(replies) != 0 {
		t.Fatal("missing or duplicate answer")
	}
	if err := b.writeNotice(t.Context(), b.localConnection(), notice{session: a.Session.MeshKey(), kind: "agent", cause: "agent", source: "notice", detail: "closed"}); err != nil {
		t.Fatal(err)
	}
	b.wakes.Wait()
	if f.count("turn/start") != 2 {
		t.Fatal("notice not submitted")
	}
	f.finish(id, "completed", true)
	restartMesh(t, b)
	if len(replies) != 0 || b.record(a.ID).LastTurn == a.ActiveTurn {
		t.Fatal("notice-only turn was answered or missed")
	}
}

func TestCodexLostSubmission(t *testing.T) {
	for _, loss := range []string{"before", "after", "closing", "ActiveTurnNotSteerable"} {
		t.Run(loss, func(t *testing.T) {
			b, _, caller, _, _, replies := localAgent(t)
			f := fakeCodex(t, b)
			f.change(func() { f.lose = loss })
			res := b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Client: new("codex"), Model: new("fast"), Brief: "check"})
			if !res.Started {
				t.Fatal(value(res.Reason))
			}
			b.wakes.Wait()
			m, _ := b.localTarget(*res.Address)
			a, _ := b.agent(m.session.MeshKey())
			if a.Pending == "" {
				t.Fatal("lost message not retained")
			}
			runUntil(t, b, func() bool { return len(b.record(a.ID).Held) == 0 })
			want := 1
			if loss != "after" {
				want++
			}
			if f.count("turn/start") != want {
				t.Fatal("wrong number of attempts")
			}
			f.finish(a.Session.SessionID, "failed", true)
			f.notify(t, a.Session.SessionID, "systemError")
			runUntil(t, b, func() bool { return len(replies) > 0 })
			if !strings.Contains(inboxFrame(t, replies), "worker stopped: limit") || len(replies) != 0 {
				t.Fatal("failed turn")
			}
		})
	}
}

func (f *fakeServer) disconnect(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	ws := f.ws
	f.mu.Unlock()
	n := f.count("initialize")
	ws.CloseNow()
	waitAgent(t, func() bool { return f.count("initialize") > n })
}

func TestCodexReconnectAndRequests(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.change(func() { f.replay = true })
	f.disconnect(t)
	runUntil(t, b, func() bool { return len(f.refused) >= 2 })
	answers := []string{<-f.refused, <-f.refused}
	if !slices.Contains(answers, id) || !slices.Contains(answers, "descendant") {
		t.Fatal("wrong request refused")
	}
	f.finish(id, "interrupted", false)
	f.change(func() {
		next, _ := uuid.NewV7()
		f.turns[id] = append([]wire{{"id": next.String(), "status": "completed", "items": []wire{{"type": "agentMessage", "text": "continued"}}}}, f.turns[id]...)
	})
	f.disconnect(t)
	runUntil(t, b, func() bool { return len(replies) > 0 })
	if !strings.Contains(inboxFrame(t, replies), "continued") || len(replies) != 0 {
		t.Fatal("continuation failure")
	}
	f.disconnect(t)
	runUntil(t, b, func() bool { return f.count("thread/unsubscribe") >= 2 })
	if len(f.refused) != 0 || len(replies) != 0 {
		t.Fatal("foreign refusal or replayed answer")
	}
}

func TestCodexArchive(t *testing.T) {
	for _, refusal := range []string{"thread is archived", "no rollout found", "draining", "already has an active writer"} {
		t.Run(refusal, func(t *testing.T) {
			b, _, caller, _, _, replies := localAgent(t)
			f := fakeCodex(t, b)
			a := spawnCodex(t, b, caller)
			f.finish(a.Session.SessionID, "completed", true)
			f.change(func() { f.archiveError = refusal })
			if err := b.acceptStop(t.Context(), a.Session.MeshKey(), uuid.NewString(), ""); err != nil {
				t.Fatal(err)
			}
			b.wakes.Wait()
			if refusal == "draining" {
				if b.record(a.ID).State != "closing" {
					t.Fatal("drain ended close")
				}
				b.runAgents()
				b.wakes.Wait()
			}
			if (b.record(a.ID).State == "closed") == strings.Contains(refusal, "writer") {
				t.Fatal("wrong close result")
			}
			if !strings.Contains(inboxFrame(t, replies), "answer") || len(replies) != 0 {
				t.Fatal("close lost unread answer")
			}
		})
	}
}

func TestCodexReviewer(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.finish(id, "interrupted", true)
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return len(replies) > 0 })
	if !strings.Contains(inboxFrame(t, replies), "its turn was interrupted.") {
		t.Fatal("missing interruption")
	}
	f.change(func() { f.reviewer = "user"; delete(f.loaded, id) })
	f.notify(t, id, "notLoaded")
	runUntil(t, b, func() bool { return b.record(a.ID).State == "idle" })
	_, err := b.SendMessage(t.Context(), caller, contract.McpSendMessageArguments{To: a.Address, Message: "more"})
	if err != nil {
		t.Fatal(err)
	}
	b.wakes.Wait()
	if f.count("turn/start") != 1 || !strings.Contains(inboxFrame(t, replies), "did not arrive") || len(b.record(a.ID).Held) > 0 {
		t.Fatal("unsafe resume")
	}
	res := b.SpawnAgent(t.Context(), caller, contract.McpSpawnAgentArguments{Name: "other", Project: "app", Client: new("codex"), Model: new("fast"), Brief: "check"})
	if res.Started || f.count("thread/archive") != 1 || f.count("turn/start") != 1 {
		t.Fatal("unsafe start")
	}
}

func TestCodexToolIdentity(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	home := f.home
	r := registry.New(nil, home)
	r.CodexLaunch = b.codexCaller
	r.CodexManaged = b.managedThread
	dir := home + "/thread-writer-locks"
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	hold := func(id string) *os.File {
		file, err := os.Create(dir + "/" + id + ".lock")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { file.Close() })
		if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		return file
	}
	child := func() int {
		cmd := exec.CommandContext(t.Context(), "sleep", "60")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		return cmd.Process.Pid
	}
	owner := uuid.NewString()
	hold(owner)
	ordinary := r.OpenCodexPipe(t.Context(), child())
	if ordinary == nil {
		t.Fatal("missing owner")
	}
	defer ordinary.Close()
	s, err := ordinary.Session(t.Context(), owner)
	if err != nil {
		t.Fatal(err)
	}
	connect(t, b, s)
	one := spawnCodex(t, b, caller)
	two := spawnCodex(t, b, caller)
	first := hold(one.Session.SessionID)
	hold(two.Session.SessionID)
	marked := r.OpenCodexAgent(child())
	unmarked := r.OpenCodexPipe(t.Context(), child())
	for _, pipe := range []*registry.CodexPipe{marked, unmarked} {
		if pipe == nil {
			t.Fatal("missing agent pipe")
		}
		defer pipe.Close()
		if _, err = pipe.Session(t.Context(), ""); err == nil {
			t.Fatal("registered duplicate agent")
		}
		for _, a := range []launch{one, two} {
			current, e := pipe.Session(t.Context(), a.Session.SessionID)
			if e != nil {
				t.Fatal(e)
			}
			list, e := b.ListPeers(t.Context(), current, "", false)
			if e != nil || list.You.Name != a.Address || current.MeshKey() != a.Session.MeshKey() {
				t.Fatal("wrong agent identity")
			}
		}
	}
	if err = syscall.Flock(int(first.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if _, err = marked.Session(t.Context(), one.Session.SessionID); err == nil {
		t.Fatal("accepted after unlock")
	}
	if current, e := ordinary.Session(t.Context(), owner); e != nil || current.MeshKey() != s.MeshKey() || current.LaunchSession != "" || f.count("initialize") != 1 {
		t.Fatal("owner displaced", e)
	}
}

func TestCodexHubLaunch(t *testing.T) {
	accepted := make(chan string, 4)
	sent := make(chan contract.SendRequest, 4)
	b, _ := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/reports": func(w http.ResponseWriter, r *http.Request) {
			var req contract.ReportsRequest
			json.NewDecoder(r.Body).Decode(&req)
			var report contract.StateReport
			json.Unmarshal(req.Reports[0], &report)
			row := contract.ReportsResponseResultsItem{ID: report.ID, Applied: true}
			if report.Kind == "state" {
				accepted <- report.State
				row.State = new(contract.DeliveryState(report.State))
			}
			json.NewEncoder(w).Encode(contract.ReportsResponse{Results: []contract.ReportsResponseResultsItem{row}})
		},
		"PUT /peer/sessions/{key}": func(w http.ResponseWriter, r *http.Request) {
			var req contract.SessionRegisterRequest
			json.NewDecoder(r.Body).Decode(&req)
			if req.Spawn == nil || req.Spawn.By != "atlas" || req.Entrypoint != "codex" {
				t.Error("wrong registration")
			}
			json.NewEncoder(w).Encode(contract.SessionRegisterResponse{Session: contract.SessionInfo{Key: r.PathValue("key"), Address: "worker@app:mac"}})
		},
		"POST /peer/heartbeat": func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("{}")) },
		"POST /peer/messages": func(w http.ResponseWriter, r *http.Request) {
			var req contract.SendRequest
			json.NewDecoder(r.Body).Decode(&req)
			sent <- req
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"error":"unknown_endpoint","message":"ended"}`))
		},
	})
	fakeClaude(t, b)
	f := fakeCodex(t, b)
	ctx := t.Context()
	conn, _ := b.client.Connection()
	if err := b.prepareLog(ctx, conn); err != nil {
		t.Fatal(err)
	}
	b.synchronized = true
	e := contract.SpawnEvent{ID: uuid.NewString(), Name: "worker", Project: "app", Client: new(contract.SpawnClientCodex), Model: new("fast"), Launcher: contract.EndpointRef{ID: "pe_abcdefghijk", Name: "atlas-chat", Peer: "atlas"}}
	if err := b.take(ctx, conn.Log, e, contract.StopEvent{}); err != nil {
		t.Fatal(err)
	}
	waitAgent(t, func() bool { _, ok := b.member(b.record(e.ID).Session.MeshKey()); return ok })
	if err := b.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	b.wakes.Wait()
	key := b.record(e.ID).Session.MeshKey()
	if _, err := b.bind(conn, e.Launcher, []string{key}, true); err != nil {
		t.Fatal(err)
	}
	msg := contract.MessageEvent{ID: e.ID, Session: key, Endpoint: e.Launcher, Text: "work", ExpiresAt: time.Now().Add(time.Hour).UnixMilli()}
	if err := b.receive(ctx, conn, msg); err != nil {
		t.Fatal(err)
	}
	b.wakes.Wait()
	a := b.record(e.ID)
	if len(accepted) != 1 || <-accepted != "accepted" || f.count("turn/start") != 1 {
		t.Fatal("missing delivery report")
	}
	f.finish(a.Session.SessionID, "failed", true)
	f.notify(t, a.Session.SessionID, "systemError")
	runUntil(t, b, func() bool { return b.record(e.ID).LastTurn == a.ActiveTurn })
	drain, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = b.client.Drain(drain, b.reregister, b.completed) }()
	defer func() { stop(); <-done }()
	waitAgent(t, func() bool { return len(sent) > 0 })
	req := <-sent
	if req.ID != a.ActiveTurn || uuid.MustParse(req.ID).Version() != 7 || !req.FailureNotice || value(req.To.Endpoint) != e.Launcher.ID || req.Text != "worker stopped: limit" {
		t.Fatal("wrong answer")
	}
	waitAgent(t, func() bool { n, _ := b.client.Pending(key); return n == 0 })
	if f.count("turn/start") != 1 {
		t.Fatal("refusal triggered another turn")
	}
}

func TestCodexTurnEventAndRevert(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.finish(id, "completed", true)
	f.mu.Lock()
	ws := f.ws
	f.mu.Unlock()
	completed := func() {
		t.Helper()
		if err := wsjson.Write(t.Context(), ws, wire{"method": "turn/completed", "params": wire{"threadId": id}}); err != nil {
			t.Fatal(err)
		}
	}
	completed()
	runUntil(t, b, func() bool { return len(replies) > 0 })
	inboxFrame(t, replies)
	turn := func(id, text string) wire {
		return wire{"id": id, "status": "completed", "items": []wire{{"type": "agentMessage", "text": text}}}
	}
	next, _ := uuid.NewV7()
	last, _ := uuid.NewV7()
	f.change(func() {
		f.turns[id] = []wire{turn(last.String(), "newest"), turn(next.String(), "earlier"), turn(uuid.Nil.String(), "reverted")}
	})
	completed()
	runUntil(t, b, func() bool { return b.record(a.ID).LastTurn == last.String() })
	if !strings.Contains(inboxFrame(t, replies), "earlier") || !strings.Contains(inboxFrame(t, replies), "newest") || len(replies) > 0 {
		t.Fatal("wrong replay order")
	}
}

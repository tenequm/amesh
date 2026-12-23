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
	"strconv"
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
	"github.com/tenequm/amesh/internal/relay"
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
		replay, unread, hangInterrupt        bool
		unrecorded                           int
		resumeError                          string
		full                                 []string
		refused                              chan string
		stopWatch                            func()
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
		if req.Method == "turn/interrupt" && f.hangInterrupt {
			continue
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
	case "initialize", "thread/name/set", "thread/unsubscribe":
	case "turn/interrupt":
		turn := f.turns[id][0]
		if turn["status"] != "inProgress" {
			return nil, wire{"code": -32600, "message": "no active turn to interrupt"}, false
		}
		if !f.hangInterrupt {
			turn["status"], turn["completedAt"] = "interrupted", 1
		}
	case "thread/read":
		if f.unread {
			f.unread = false
			return nil, wire{"code": -32001, "message": "Server overloaded; retry later."}, false
		}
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
		if method == "thread/resume" && f.resumeError != "" {
			return nil, wire{"code": -32600, "message": f.resumeError}, false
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
		if p["itemsView"] != "full" && p["itemsView"] != "notLoaded" || p["sortDirection"] != "desc" || p["limit"] != 1.0 {
			f.t.Error("incomplete history")
		}
		at := 0
		if p["cursor"] != nil {
			at, _ = strconv.Atoi(p["cursor"].(string))
		}
		if at >= len(f.turns[id]) {
			return wire{"data": []wire{}}, nil, false
		}
		turn := maps.Clone(f.turns[id][at])
		if p["itemsView"] == "notLoaded" {
			turn["items"] = []wire{}
		} else {
			f.full = append(f.full, turn["id"].(string))
		}
		page := wire{"data": []wire{turn}}
		if at+1 < len(f.turns[id]) {
			page["nextCursor"] = strconv.Itoa(at + 1)
		}
		return page, nil, false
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
		if f.unrecorded > 0 {
			f.unrecorded--
			f.turns[id] = turns
			return wire{"turn": maps.Clone(turn)}, nil, false
		}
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
	f.watch(b)
	t.Cleanup(func() { f.stopWatch(); b.wakes.Wait() })
	return f
}

func (f *fakeServer) watch(b *Backend) {
	app := codex.New(f.home, b.cfg.CodexBin)
	b.threads[f.home] = app
	ctx, cancel := context.WithCancel(f.t.Context())
	done := make(chan struct{})
	go func() { defer close(done); app.Watch(ctx) }()
	f.stopWatch = func() { cancel(); <-done }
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
		if e != nil || !res.Accepted || !strings.Contains(value(res.Note), "joins the running turn") {
			t.Error("send failed", e, value(res.Note))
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
	if b.countsTowardLimit(b.record(a.ID)) {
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
	f.restart(t)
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

func restartMesh(t *testing.T, b *Backend, f *fakeServer) {
	t.Helper()
	b.wakes.Wait()
	f.stopWatch()
	f.watch(b)
	b.members = map[string]member{}
	b.agents = map[string]launch{}
	if err := b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	waitAgent(t, b.threads[f.home].(*codex.App).Connected)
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
	restartMesh(t, b, f)
	if value(b.record(orphan.ID).Result.Reason) != "launch_failed" || f.count("thread/start") != 1 || len(replies) > 0 {
		t.Fatal("unsafe adoption")
	}
	f.finish(id, "completed", true)
	restartMesh(t, b, f)
	restartMesh(t, b, f)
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
	restartMesh(t, b, f)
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

// restart loses the loaded threads too, as a new app-server process does.
func (f *fakeServer) restart(t *testing.T) {
	t.Helper()
	f.change(func() { clear(f.loaded) })
	f.disconnect(t)
}

func TestCodexReconnectAndRequests(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.change(func() { f.replay = true; f.unread = true })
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
	r.CodexManaged = b.managedLaunch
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
	childDir := home
	child := func() int {
		cmd := exec.CommandContext(t.Context(), "sleep", "60")
		cmd.Dir = childDir
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		return cmd.Process.Pid
	}
	owner := uuid.NewString()
	hold(owner)
	ordinary := r.OpenCodexPipe(t.Context(), child(), "")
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
	childDir = home + "/work/app"
	marked := r.OpenCodexAgent(child(), one.ID)
	unmarked := r.OpenCodexPipe(t.Context(), child(), "")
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

func (f *fakeServer) next(thread, text string) string {
	id, _ := uuid.NewV7()
	f.change(func() {
		f.turns[thread] = append([]wire{{"id": id.String(), "status": "completed", "completedAt": 1, "items": []wire{{"type": "agentMessage", "text": text}}}}, f.turns[thread]...)
	})
	return id.String()
}

func sendMore(t *testing.T, b *Backend, caller registry.Session, a launch) {
	t.Helper()
	res, err := b.SendMessage(t.Context(), caller, contract.McpSendMessageArguments{To: a.Address, Message: "more"})
	if err != nil || !res.Accepted {
		t.Fatal("send failed", err)
	}
	b.wakes.Wait()
}

func hostLauncher(b *Backend, key string, hosted bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	m := b.members[key]
	m.hosted = hosted
	b.members[key] = m
}

func TestCodexAnswerWaitsForLauncher(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	hostLauncher(b, a.Local, false)
	f.finish(id, "completed", true)
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return b.record(a.ID).LastTurn == a.ActiveTurn })
	if len(b.record(a.ID).Replies) != 1 {
		t.Fatal("answer dropped while the launcher reconnects")
	}
	hostLauncher(b, a.Local, true)
	runUntil(t, b, func() bool { return len(b.record(a.ID).Replies) == 0 })
	if !strings.Contains(inboxFrame(t, replies), "answer") {
		t.Fatal("missing answer")
	}
	hostLauncher(b, a.Local, false)
	last := f.next(id, "unwanted")
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return b.record(a.ID).LastTurn == last })
	b.mu.Lock()
	b.away[a.ID] = time.Now().Add(-launcherGrace)
	b.mu.Unlock()
	runUntil(t, b, func() bool { return len(b.record(a.ID).Replies) == 0 })
	if len(replies) != 0 {
		t.Fatal("answer to an ended launcher")
	}
}

func TestCodexMessageWaitsForContinuation(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.finish(id, "interrupted", false)
	f.restart(t)
	runUntil(t, b, func() bool { return !b.record(a.ID).Interrupted.IsZero() })
	sendMore(t, b, caller, a)
	if f.count("turn/start") != 1 {
		t.Fatal("message replaced the turn that Codex continues")
	}
	f.next(id, "continued")
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return f.count("turn/start") == 2 })
	if !strings.Contains(inboxFrame(t, replies), "continued") || len(b.record(a.ID).Held) != 0 {
		t.Fatal("message or continuation lost")
	}
}

func TestCodexRevertedInterruption(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.finish(id, "interrupted", false)
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return !b.record(a.ID).Interrupted.IsZero() })
	f.change(func() { f.turns[id] = nil })
	runUntil(t, b, func() bool { return b.record(a.ID).Interrupted.IsZero() })
	if f.count("thread/unsubscribe") != 1 {
		t.Fatal("reverted turn keeps the thread loaded")
	}
}

func TestCodexLostQueuedMessage(t *testing.T) {
	for _, losses := range []int{1, 2} {
		b, _, caller, _, _, replies := localAgent(t)
		f := fakeCodex(t, b)
		a := spawnCodex(t, b, caller)
		id := a.Session.SessionID
		f.change(func() { f.unrecorded = losses })
		sendMore(t, b, caller, a)
		if len(b.record(a.ID).Held) != 0 || len(b.record(a.ID).Unseen) == 0 {
			t.Fatal("queued message not remembered")
		}
		f.finish(id, "interrupted", false)
		f.next(id, "continued")
		f.restart(t)
		runUntil(t, b, func() bool { return f.count("turn/start") == 3 })
		if !strings.Contains(inboxFrame(t, replies), "continued") {
			t.Fatal("missing continuation")
		}
		f.finish(id, "completed", true)
		f.notify(t, id, "idle")
		runUntil(t, b, func() bool { return len(b.record(a.ID).Unseen) == 0 })
		restartMesh(t, b, f)
		if !strings.Contains(inboxFrame(t, replies), "answer") || f.count("turn/start") != 3 || len(b.record(a.ID).Held) != 0 {
			t.Fatal("message repeated more than once")
		}
	}
}

func TestCodexPendingAcrossLogs(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	if err := b.store.SetLog("old"); err != nil {
		t.Fatal(err)
	}
	a := spawnCodex(t, b, caller)
	d := relay.Delivery{ID: uuid.NewString(), Log: "old", Session: a.Session.MeshKey()}
	if err := b.update(a.ID, func(v *launch) { v.Held = []relay.Delivery{d}; v.Pending = d.ID }); err != nil {
		t.Fatal(err)
	}
	if err := b.store.SetLog("new"); err != nil {
		t.Fatal(err)
	}
	f.change(func() {
		turn := f.turns[a.Session.SessionID][0]
		turn["items"] = append(turn["items"].([]wire), wire{"type": "userMessage", "clientId": d.ID})
	})
	c := codexAgent{b, b.app(a)}
	if err := c.recoverTurn(t.Context(), a.ID); err != nil {
		t.Fatal(err)
	}
	if known, err := b.store.Contains("new", d.ID); !known || err != nil {
		t.Fatal("submitted message would be sent again", err)
	}
}

func TestCodexLargeTurn(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.change(func() {
		turn := f.turns[id][0]
		turn["items"] = append(turn["items"].([]wire), wire{"type": "imageGeneration", "result": strings.Repeat("A", 33<<20)})
	})
	f.finish(id, "completed", true)
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return len(replies) > 0 })
	inboxFrame(t, replies)
	f.change(func() { f.full = nil })
	f.notify(t, id, "idle")
	loads := f.count("thread/turns/list")
	runUntil(t, b, func() bool { return f.count("thread/turns/list") > loads })
	f.change(func() {
		if len(f.full) != 0 || f.calls["initialize"] != 1 {
			t.Error("handled turn loaded again or connection lost")
		}
	})
}

func TestCodexUnavailable(t *testing.T) {
	stop := func(b *Backend, a launch) launch {
		if err := b.acceptStop(t.Context(), a.Session.MeshKey(), uuid.NewString(), ""); err != nil {
			t.Fatal(err)
		}
		b.wakes.Wait()
		return b.record(a.ID)
	}
	t.Run("home", func(t *testing.T) {
		b, _, caller, _, _, replies := localAgent(t)
		f := fakeCodex(t, b)
		a := spawnCodex(t, b, caller)
		app := b.threads[f.home]
		delete(b.threads, f.home)
		sendMore(t, b, caller, a)
		if len(b.record(a.ID).Held) != 0 || !strings.Contains(inboxFrame(t, replies), "did not arrive") {
			t.Fatal("undeliverable message held")
		}
		if got := stop(b, a); got.State == "closing" || got.State == "closed" {
			t.Fatal("close did not fail", got.State)
		}
		b.threads[f.home] = app
	})
	t.Run("resume", func(t *testing.T) {
		b, _, caller, _, _, replies := localAgent(t)
		f := fakeCodex(t, b)
		a := spawnCodex(t, b, caller)
		f.finish(a.Session.SessionID, "completed", true)
		f.change(func() { f.resumeError = "invalid config" })
		f.disconnect(t)
		runUntil(t, b, func() bool { return b.record(a.ID).LastTurn == a.ActiveTurn })
		if !strings.Contains(inboxFrame(t, replies), "answer") {
			t.Fatal("refused resume lost the answer")
		}
		sendMore(t, b, caller, a)
		if len(b.record(a.ID).Held) != 0 || !strings.Contains(inboxFrame(t, replies), "did not arrive") {
			t.Fatal("undeliverable message held")
		}
		if got := stop(b, a); got.State != "closed" {
			t.Fatal("refused resume blocked the close", got.State)
		}
	})
}

func TestCodexStuckInterrupt(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	f.change(func() { f.hangInterrupt = true })
	res := b.StopAgent(t.Context(), caller, contract.McpStopAgentArguments{Address: a.Address})
	if !res.Stopped || f.count("thread/archive") != 1 || f.count("initialize") != 1 {
		t.Fatal("close waited for the turn", value(res.Reason))
	}
}

func TestCodexIdleAgentLeavesDaemonStopped(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.finish(id, "completed", true)
	f.notify(t, id, "idle")
	runUntil(t, b, func() bool { return f.count("thread/unsubscribe") == 1 })
	if err := os.Remove(f.home + "/app-server-control/app-server-control.sock"); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	ws := f.ws
	f.mu.Unlock()
	ws.CloseNow()
	runUntil(t, b, func() bool { return b.app(a).Absent() })
	b.runAgents()
	b.wakes.Wait()
	if b.app(a).Connected() || b.countsTowardLimit(b.record(a.ID)) {
		t.Fatal("idle agent restarted the daemon or holds the limit")
	}
	sendMore(t, b, caller, a)
	runUntil(t, b, func() bool { return f.count("turn/start") == 2 })
}

func TestCodexCloseRetryAfterInterrupt(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	f.change(func() { f.archiveError = "draining" })
	if err := b.acceptStop(t.Context(), a.Session.MeshKey(), uuid.NewString(), ""); err != nil {
		t.Fatal(err)
	}
	runUntil(t, b, func() bool { return b.record(a.ID).State == "closed" })
	if f.count("turn/interrupt") != 1 || f.count("thread/archive") != 2 || len(replies) != 0 {
		t.Fatal("close reported its own interruption")
	}
}

func TestCodexNoticeLeavesAgentUnloaded(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.finish(id, "completed", true)
	f.change(func() { delete(f.loaded, id) })
	f.notify(t, id, "notLoaded")
	runUntil(t, b, func() bool { return b.record(a.ID).State == "idle" })
	if err := b.update(a.ID, func(v *launch) { v.Held = []relay.Delivery{{ID: uuid.NewString(), Notice: true}} }); err != nil {
		t.Fatal(err)
	}
	runUntil(t, b, func() bool { return len(b.record(a.ID).Held) == 0 })
	if f.count("turn/start") != 1 || f.count("thread/resume") != 0 {
		t.Fatal("notice loaded the agent")
	}
}

func TestCodexOfferConditions(t *testing.T) {
	b, _, _, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	if !b.offersCodex() {
		t.Fatal("missing offer")
	}
	b.cfg.CodexHomes = []string{f.home + "/missing"}
	if b.offersCodex() {
		t.Fatal("offered without a Codex home")
	}
	b.cfg.CodexHomes = []string{f.home}
	b.cfg.CodexBin = f.home + "/missing"
	if b.offersCodex() {
		t.Fatal("offered without the Codex CLI")
	}
}

func TestCodexUnsavedTurn(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	f := fakeCodex(t, b)
	a := spawnCodex(t, b, caller)
	id := a.Session.SessionID
	f.change(func() { f.unrecorded = 2 })
	sendMore(t, b, caller, a)
	sendMore(t, b, caller, a)
	want := b.record(a.ID).Unseen
	f.change(func() { f.turns[id] = nil })
	f.restart(t)
	runUntil(t, b, func() bool { return f.count("turn/start") == 5 && len(b.record(a.ID).Held) == 0 })
	var got []string
	f.change(func() {
		for _, item := range f.turns[id][0]["items"].([]wire) {
			got = append(got, item["clientId"].(string))
		}
	})
	if len(want) != 2 || len(got) != 2 || got[0] != want[0].Delivery.ID || got[1] != want[1].Delivery.ID {
		t.Fatal("messages of a turn that was never saved are lost or out of order")
	}
}

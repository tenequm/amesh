package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/hub/hubtest"
	"github.com/tenequm/amesh/internal/mcpserver"
	"github.com/tenequm/amesh/internal/registry"
)

func fakeAgy(t *testing.T, b *Backend, mode string) string {
	t.Helper()
	dir := b.cfg.StateDir + "/work/app"
	b.cfg.AgyBin = dir + "/agy"
	putFake(t, dir+"/mode", mode+"\n")
	putFake(t, b.cfg.AgyBin, `#!/bin/sh
set -eu
echo "$*" >>args
echo "$$" >>starts
read -r mode < mode
case "$mode" in
 login) echo 'sign in required' >&2; exit 1 ;;
 early) printf 'starting\ninvalid model\n' >&2; exit 1 ;;
 auto) echo 'Auto mode is not available here' >&2 ;;
esac
echo '{"event":"init","conversation_id":"11111111-2222-4333-8444-555555555555"}'
IFS= read -r line || exit 1
printf '%s\n' "$line" >>inputs
if read -r extra; then exit 2; fi
case "$mode" in
 child)
   sh -c 'trap "" TERM; echo $$ >child; exec sleep 30' &
   wait ;;
 wait) while test ! -f finish; do sleep .02; done ;;
 fail) echo '{"event":"result","result":{"status":"ERROR","error":"limit"}}'; exit 1 ;;
 crash) exit 1 ;;
 denied) echo '{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[{"tool":"write_file"}]}}'; exit ;;
esac
printf '{"event":"result","result":{"status":"SUCCESS","response":"answer %s"}}\n' "$$"
`)
	t.Cleanup(func() {
		b.wakes.Wait()
		for _, a := range b.agents {
			if a.AgyRun != nil {
				if err := a.AgyRun.terminate(context.Background()); err != nil {
					t.Error(err)
				}
				a.AgyRun.remove()
			}
		}
	})
	return dir
}

func agyArgs() contract.McpSpawnAgentArguments {
	return contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Client: new("agy"), Brief: "check files", Model: new("fast")}
}

func spawnAgy(t *testing.T, b *Backend, caller registry.Session) launch {
	t.Helper()
	res := b.SpawnAgent(t.Context(), caller, agyArgs())
	if !res.Started {
		t.Fatal(value(res.Reason))
	}
	b.wakes.Wait()
	m, ok := b.localTarget(value(res.Address))
	a, found := b.agent(m.session.MeshKey())
	if !ok || !found || !a.agy() || !a.Turn || a.AgyRun == nil {
		t.Fatal("agent not started")
	}
	return a
}

func agyFile(dir, name string) string {
	raw, _ := os.ReadFile(dir + "/" + name)
	return string(raw)
}

func noAgyFiles(t *testing.T, b *Backend) {
	t.Helper()
	files, err := filepath.Glob(b.cfg.StateDir + "/agy-*")
	if err != nil || len(files) != 0 {
		t.Fatal("leftover output", files, err)
	}
}

func TestAgyLaunchRefused(t *testing.T) {
	for mode, want := range map[string]string{"auto": "Auto mode is not available here", "login": "sign in required", "early": "invalid model"} {
		t.Run(mode, func(t *testing.T) {
			b, _, caller, _, _, _ := localAgent(t)
			dir := fakeAgy(t, b, mode)
			res := b.SpawnAgent(t.Context(), caller, agyArgs())
			b.wakes.Wait()
			if res.Started || value(res.Reason) != want || agyFile(dir, "inputs") != "" {
				t.Fatal("unsafe launch", value(res.Reason))
			}
			for _, a := range b.agents {
				if value(a.Result.Reason) != "launch_failed" {
					t.Fatal("wrong reason")
				}
			}
			noAgyFiles(t, b)
		})
	}
}

func TestAgyOffer(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	dir := fakeAgy(t, b, "wait")
	if !slices.Equal(*b.offer().Clients, []contract.SpawnClient{"claude", "agy"}) {
		t.Fatal("missing offer")
	}
	b.cfg.AgyBin = dir + "/missing"
	if b.offersAgy() || b.SpawnAgent(t.Context(), caller, agyArgs()).Started {
		t.Fatal("offered without executable")
	}
	b.cfg.SpawnRoots = nil
	b.cfg.AgyBin = dir + "/agy"
	if b.offersAgy() {
		t.Fatal("offered without root")
	}
}

func TestAgyTurnResults(t *testing.T) {
	for mode, want := range map[string]string{"ok": "answer", "fail": "worker stopped: limit", "crash": "worker stopped: agy ended during its turn.", "denied": "write_file"} {
		t.Run(mode, func(t *testing.T) {
			b, _, caller, _, _, replies := localAgent(t)
			dir := fakeAgy(t, b, mode)
			a := spawnAgy(t, b, caller)
			runUntil(t, b, func() bool { return b.record(a.ID).State == "idle" })
			if !strings.Contains(inboxFrame(t, replies), want) {
				t.Fatal("wrong result")
			}
			args := agyFile(dir, "args")
			if args != "--no-server --mode auto --settings "+agySettings+" --input-format stream-json --output-format stream-json --model fast\n" {
				t.Fatal("incorrect launch command")
			}
			var msg struct {
				Event   string `json:"event"`
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			}
			err := json.Unmarshal([]byte(agyFile(dir, "inputs")), &msg)
			if err != nil || msg.Event != "user" || !strings.Contains(msg.Message.Content, "check files") || !strings.Contains(msg.Message.Content, "which launched you") || !strings.HasSuffix(msg.Message.Content, "\n\n"+fmt.Sprintf(launchNote, "review")) {
				t.Fatal("wrong stdin", err)
			}
			noAgyFiles(t, b)
		})
	}
}

func restoreAgy(t *testing.T, b *Backend) {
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

func TestAgyRestartBeforeBrief(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	dir := fakeAgy(t, b, "wait")
	projects, _ := b.projects()
	event := contract.SpawnEvent{ID: uuid.NewString(), Name: "worker", Project: "app", Client: new(contract.SpawnClientAgy)}
	a := launch{SpawnEvent: event, State: "launching", Folder: projects["app"], Local: caller.MeshKey(), Started: time.Now().UnixMilli()}
	if err := b.saveLocked(a); err != nil {
		t.Fatal(err)
	}
	if err := b.driver(a).startAndFind(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	r := b.record(a.ID).AgyRun
	defer r.input.Close()
	restoreAgy(t, b)
	if alive, err := r.alive(); err != nil || alive || value(b.record(a.ID).Result.Reason) != "launch_failed" || agyFile(dir, "inputs") != "" {
		t.Fatal("launch survived restart", err)
	}
	noAgyFiles(t, b)
}

func TestAgyRestartTurn(t *testing.T) {
	for _, mode := range []string{"during", "after"} {
		t.Run(mode, func(t *testing.T) {
			b, _, caller, _, _, replies := localAgent(t)
			dir := fakeAgy(t, b, "wait")
			a := spawnAgy(t, b, caller)
			for _, file := range []string{a.AgyRun.Out, a.AgyRun.Err} {
				if info, err := os.Stat(file); err != nil || info.Mode().Perm() != 0o600 {
					t.Fatal("output not private")
				}
			}
			if mode == "during" {
				restoreAgy(t, b)
				if b.record(a.ID).AgyRun.ID != a.AgyRun.ID {
					t.Fatal("lost source id")
				}
			}
			putFake(t, dir+"/finish", "")
			waitAgent(t, func() bool { live, _ := a.AgyRun.alive(); return !live })
			restoreAgy(t, b)
			if !strings.Contains(inboxFrame(t, replies), "answer") {
				t.Fatal("answer lost")
			}
			restoreAgy(t, b)
			if len(replies) != 0 || wakes(t, dir+"/starts") != 1 || b.countsTowardLimit(b.record(a.ID)) {
				t.Fatal("replayed turn")
			}
			noAgyFiles(t, b)
		})
	}
}

func TestAgyJoinAndIdentity(t *testing.T) {
	b, r, caller, _, _, replies := localAgent(t)
	dir := fakeAgy(t, b, "wait")
	sessions := registry.New(nil)
	b.trackAgy = sessions.TrackAgy
	a := spawnAgy(t, b, caller)
	if !b.countsTowardLimit(a) {
		t.Fatal("missing running agent")
	}
	owner, log := agySession(t, agyAccepted)
	*r = append(*r, owner)
	connect(t, b, owner)
	id := a.Session.SessionID
	c := registry.AgyConversation{ID: id, Root: id, CWD: dir, Artifacts: filepath.Join(dir, "brain", id)}
	s, err := sessions.AgyHook(a.Session.Key, c, "busy")
	if err != nil {
		t.Fatal(err)
	}
	connect(t, b, s)
	tool, err := sessions.AgyCall(s.Key, c)
	if err != nil || b.SessionKey(tool) != a.Session.MeshKey() {
		t.Fatal("wrong tool identity", err)
	}
	wrongID := uuid.NewString()
	other := registry.AgyConversation{ID: wrongID, Root: wrongID, Artifacts: filepath.Join(dir, "brain", wrongID)}
	if _, err = sessions.AgyHook(s.Key, other, "idle"); err == nil {
		t.Fatal("hook replaced agent identity")
	}
	if _, err = sessions.AgyCall(s.Key, other); err == nil {
		t.Fatal("tool accepted foreign identity")
	}
	if _, ok := b.member(s.MeshKey()); ok || b.SessionKey(s) != a.Session.MeshKey() || b.SessionKey(owner) != owner.MeshKey() {
		t.Fatal("wrong identity")
	}
	wrong := s
	wrong.SessionID = uuid.NewString()
	if _, err := b.Connect(t.Context(), wrong); err == nil {
		t.Fatal("accepted wrong conversation")
	}
	if err := b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	sendMore(t, b, caller, a)
	b.wakes.Wait()
	if err := b.DeliverHeld(owner, func([]string) error { t.Fatal("owner took message"); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := b.DeliverHeld(s, func([]string) error { return errors.New("lost hook") }); err == nil {
		t.Fatal("lost delivery")
	}
	if err := b.DeliverHeld(s, func(texts []string) error {
		if len(texts) != 1 || !strings.Contains(texts[0], "which launched you") {
			t.Fatal("wrong injection")
		}
		putFake(t, dir+"/finish", "")
		waitAgent(t, func() bool { live, _ := a.AgyRun.alive(); return !live })
		b.runAgents()
		b.wakes.Wait()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	runUntil(t, b, func() bool { return b.record(a.ID).State == "idle" })
	if !strings.Contains(inboxFrame(t, replies), "answer") || len(replies) != 0 || wakes(t, dir+"/starts") != 1 || wakes(t, log) != 0 || len(b.record(a.ID).Held) != 0 {
		t.Fatal("duplicate delivery")
	}
}

func TestAgyUntakenAndConcurrent(t *testing.T) {
	b, _, caller, _, _, replies := localAgent(t)
	dir := fakeAgy(t, b, "wait")
	a := spawnAgy(t, b, caller)
	sendMore(t, b, caller, a)
	b.wakes.Wait()
	putFake(t, dir+"/finish", "")
	runUntil(t, b, func() bool { return b.record(a.ID).State == "idle" && wakes(t, dir+"/starts") == 2 })
	for range 2 {
		inboxFrame(t, replies)
	}
	if !strings.Contains(agyFile(dir, "args"), "--conversation "+a.Session.SessionID) {
		t.Fatal("did not resume")
	}
	if err := os.Remove(dir + "/finish"); err != nil {
		t.Fatal(err)
	}
	var sends sync.WaitGroup
	for _, text := range []string{"left", "right"} {
		sends.Go(func() {
			res, err := b.SendMessage(t.Context(), caller, mcpserver.SendArgs{To: a.Address, Message: text})
			if err != nil || !res.Accepted {
				t.Error("send failed", err)
			}
		})
	}
	sends.Wait()
	runUntil(t, b, func() bool { return wakes(t, dir+"/inputs") == 3 })
	s := b.record(a.ID).Session
	joined := ""
	if err := b.DeliverHeld(s, func(texts []string) error { joined = strings.Join(texts, ""); return nil }); err != nil {
		t.Fatal(err)
	}
	combined := joined + agyFile(dir, "inputs")
	if strings.Count(combined, "left") != 1 || strings.Count(combined, "right") != 1 || joined == "" || wakes(t, dir+"/starts") != 3 {
		t.Fatal("concurrent processes")
	}
	putFake(t, dir+"/finish", "")
	runUntil(t, b, func() bool { return b.record(a.ID).State == "idle" })
	if wakes(t, dir+"/starts") != 3 {
		t.Fatal("message replayed")
	}
}

func TestAgyCloseGroup(t *testing.T) {
	b, _, caller, _, _, _ := localAgent(t)
	dir := fakeAgy(t, b, "child")
	a := spawnAgy(t, b, caller)
	waitAgent(t, func() bool { return agyFile(dir, "child") != "" })
	child, err := strconv.Atoi(strings.TrimSpace(agyFile(dir, "child")))
	if err != nil {
		t.Fatal(err)
	}
	start, err := registry.ProcessStart(child)
	if err != nil {
		t.Fatal(err)
	}
	reused := *a.AgyRun
	reused.Key.ProcStart += "different"
	if err = reused.terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if live, _ := a.AgyRun.alive(); !live {
		t.Fatal("signalled reused PID")
	}
	res := b.StopAgent(t.Context(), caller, contract.McpStopAgentArguments{Address: a.Address})
	if !res.Stopped || res.Kept != nil {
		t.Fatal("close", value(res.Reason))
	}
	waitAgent(t, func() bool { s, _ := registry.ProcessStart(child); return s != start })
	noAgyFiles(t, b)
}

func TestAgyKillGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := waitAgyGroup(t.Context(), func(kill bool) (bool, error) { return !kill, nil })
		if err != nil || time.Since(start) != 5*time.Second {
			t.Fatal("wrong kill delay", err)
		}
	})
}

func TestAgyHubLaunch(t *testing.T) {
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
			if req.Spawn == nil || req.Spawn.By != "atlas" || req.Entrypoint != "agy" || req.SessionID != "11111111-2222-4333-8444-555555555555" {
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
	dir := fakeAgy(t, b, "fail")
	ctx := t.Context()
	conn, _ := b.client.Connection()
	if err := b.prepareLog(ctx, conn); err != nil {
		t.Fatal(err)
	}
	b.synchronized = true
	e := contract.SpawnEvent{ID: uuid.NewString(), Name: "worker", Project: "app", Client: new(contract.SpawnClientAgy), Model: new("fast"), Launcher: contract.EndpointRef{ID: "pe_abcdefghijk", Name: "atlas-chat", Peer: "atlas"}}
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
	if a.AgyRun == nil || len(accepted) != 1 || <-accepted != "accepted" || wakes(t, dir+"/starts") != 1 {
		t.Fatal("missing delivery report")
	}
	runUntil(t, b, func() bool { return b.record(e.ID).State == "idle" })
	drain, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = b.client.Drain(drain, b.reregister, b.completed) }()
	defer func() { stop(); <-done }()
	waitAgent(t, func() bool { return len(sent) > 0 })
	req := <-sent
	if req.ID != a.AgyRun.ID || !req.FailureNotice || value(req.To.Endpoint) != e.Launcher.ID || req.Text != "worker stopped: limit" {
		t.Fatal("wrong answer")
	}
	waitAgent(t, func() bool { n, _ := b.client.Pending(key); return n == 0 })
	if wakes(t, dir+"/starts") != 1 {
		t.Fatal("refusal triggered another turn")
	}
}

func TestAgyNegotiation(t *testing.T) {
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
		in := contract.McpSpawnAgentArguments{Name: "worker", Project: "app", Brief: "check", Machine: new("server"), Client: new("agy")}
		res := b.SpawnAgent(t.Context(), s, in)
		if res.Started != supported || !supported && len(requests) != 0 {
			t.Fatal("unsafe client negotiation")
		}
		if supported && value((<-requests).Client) != "agy" {
			t.Fatal("missing client")
		}
	}
}

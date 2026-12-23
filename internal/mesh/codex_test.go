package mesh

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/config"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/hub/hubtest"
	"github.com/tenequm/amesh/internal/mcpserver"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay/relaytest"
)

type threadRecorder struct {
	thread, id, text string
	queued           bool
	writes           int
}

func (*threadRecorder) Status(string) string  { return "" }
func (*threadRecorder) Watch(context.Context) {}

func (r *threadRecorder) Deliver(_ context.Context, thread, id, text string, live func() bool) (bool, error) {
	if !live() {
		return false, os.ErrNotExist
	}
	r.thread, r.id, r.text = thread, id, text
	r.writes++
	return r.queued, nil
}

func TestCodexLocalHopsAndReplyAttribution(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	cfg := b.cfg
	cfg.HubURL = ""
	b.client = hub.New(cfg)
	record := &threadRecorder{queued: true}
	b.threads[""] = record
	native := testSession()
	inbox, lines, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	native.SocketPath = inbox
	thread := registry.Session{Codex: true, PID: native.PID + 1, ProcStart: "start", SessionID: uuid.NewString(), Name: "worker", Project: "demo", Status: "idle"}
	*r = testRegistry{native, thread}
	for _, s := range *r {
		handle, e := b.Connect(t.Context(), s)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { handle.Close() })
	}
	dir, e := b.ListPeers(t.Context(), native, "", false)
	if e != nil || len(dir.Peers) != 1 || dir.Peers[0].Name != "worker@demo:mac" || dir.Peers[0].Kind != contract.KindCodex || dir.Stale != nil {
		t.Fatal(dir, e)
	}
	res, e := b.SendMessage(t.Context(), native, mcpserver.SendArgs{To: dir.Peers[0].Name, Message: "ping"})
	if e != nil || !res.Accepted || !strings.Contains(value(res.Note), "Queued") || record.id != value(res.ID) || record.thread != thread.SessionID || !strings.HasSuffix(record.text, `and reply_to="`+record.id+`".)`) {
		t.Fatal(res, e)
	}
	first := record.id
	var saved struct {
		IDs map[string]struct {
			Kind string `json:"kind"`
		} `json:"ids"`
	}
	if raw, readErr := os.ReadFile(filepath.Join(b.cfg.StateDir, "delivered.json")); readErr != nil || json.Unmarshal(raw, &saved) != nil || saved.IDs[first].Kind != "message" {
		t.Fatal("a Codex delivery changed its entry kind", saved.IDs[first], readErr)
	}
	res, e = b.SendMessage(t.Context(), thread, mcpserver.SendArgs{To: dir.You.Name, Message: "pong", ReplyTo: &first})
	if e != nil || !res.Accepted {
		t.Fatal(res, e)
	}
	<-lines
	hash := sha256.Sum256([]byte(record.text))
	b.completedThread(thread, hash, "second reply")
	if b.links[first].answer != "" {
		t.Fatal("explicit reply did not suppress fallback")
	}
	pair := [2]string{thread.MeshKey(), native.MeshKey()}
	slices.Sort(pair[:])
	if b.localHops[pair] != 2 {
		t.Fatal("reply bypassed hop count")
	}
	b.localHops[pair] = defaultHopLimit
	res, e = b.SendMessage(t.Context(), thread, mcpserver.SendArgs{To: dir.You.Name, Message: "again", ReplyTo: &first})
	if e != nil || res.Accepted || !strings.Contains(value(res.Reason), "paused") {
		t.Fatal(res, e)
	}
	thread.HumanTurn = "new-turn"
	if e = b.HumanTurn(t.Context(), thread); e != nil {
		t.Fatal(e)
	}
	res, e = b.SendMessage(t.Context(), native, mcpserver.SendArgs{To: dir.Peers[0].Name, Message: "another ping"})
	if e != nil || !res.Accepted {
		t.Fatal(res, e)
	}
	b.completedThread(thread, sha256.Sum256([]byte(record.text)), "fallback")
	b.flushThreadReplies(t.Context())
	<-lines
	if e = b.HumanTurn(t.Context(), thread); e != nil || b.localHops[pair] != 2 {
		t.Fatal("same turn reset a second time", e)
	}
}

func TestCodexHubRegistrationAndConversationReply(t *testing.T) {
	thread := registry.Session{Codex: true, SessionID: uuid.NewString(), PID: 12, ProcStart: "start", Entrypoint: "codex", Name: "review", Project: "demo", Status: "idle"}
	key := thread.MeshKey()
	resumed := thread
	resumed.PID++
	resumed.ProcStart = "resumed"
	if resumed.MeshKey() != key {
		t.Fatal("process change lost thread identity")
	}
	const peer = "atlas"
	sent := make(chan contract.SendRequest, 1)
	registered := false
	b, r := fixture(t, map[string]http.HandlerFunc{
		"PUT /peer/sessions/{key}": func(w http.ResponseWriter, r *http.Request) {
			var v contract.SessionRegisterRequest
			_ = json.NewDecoder(r.Body).Decode(&v)
			registered = r.PathValue("key") == key && v.SessionID == thread.SessionID && v.Entrypoint == "codex" && v.ClaudeCode == ""
			_ = json.NewEncoder(w).Encode(contract.SessionRegisterResponse{Session: contract.SessionInfo{Key: key, Address: "review@demo:mac"}})
		},
		"POST /peer/heartbeat": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("{}")) },
		"POST /peer/reports": func(w http.ResponseWriter, r *http.Request) {
			var req contract.ReportsRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			var rep contract.StateReport
			_ = json.Unmarshal(req.Reports[0], &rep)
			if rep.State != "accepted" {
				t.Error("wrong Codex receipt", rep.State)
			}
			_ = json.NewEncoder(w).Encode(contract.ReportsResponse{Results: []contract.ReportsResponseResultsItem{{ID: rep.ID, Applied: true, State: optional(contract.DeliveryStateAccepted)}}})
		},
		"POST /peer/messages": func(w http.ResponseWriter, r *http.Request) {
			var req contract.SendRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			sent <- req
			var res contract.SendResponse
			_ = json.Unmarshal(hubtest.Example(t, "sendResponse"), &res)
			res.Message.ID = req.ID
			_ = json.NewEncoder(w).Encode(res)
		},
	})
	*r = testRegistry{thread}
	record := new(threadRecorder)
	b.threads[""] = record
	handle, err := b.Connect(t.Context(), thread)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if err = b.reconcile(t.Context()); err != nil || !registered {
		t.Fatal("registration", err)
	}
	conn, _ := b.client.Connection()
	if err = b.prepareLog(t.Context(), conn); err != nil {
		t.Fatal(err)
	}
	var msg contract.MessageEvent
	_ = json.Unmarshal(hubtest.Example(t, "eventMessage"), &msg)
	msg.Session = key
	msg.ExpiresAt = time.Now().Add(time.Hour).UnixMilli()
	msg.Endpoint = contract.EndpointRef{ID: "pe_demo", Peer: peer, Name: "atlas"}
	if _, err = b.bind(conn, msg.Endpoint, []string{key}, true); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = b.receive(t.Context(), conn, msg); err != nil {
			t.Fatal(err)
		}
	}
	if record.writes != 1 || record.id != msg.ID || !strings.Contains(record.text, `reply_to="pe_demo"`) {
		t.Fatal("incorrect delivery or duplicate")
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- b.client.Drain(ctx, b.reregister, b.completed) }()
	defer func() { cancel(); <-done }()
	res, err := b.SendMessage(ctx, thread, mcpserver.SendArgs{To: peer, Message: "answer", ReplyTo: &msg.ID})
	if err != nil || !res.Accepted {
		t.Fatal(res, err)
	}
	req := <-sent
	if value(req.To.Endpoint) != "pe_demo" || req.From.Session != key || req.To.Address != nil {
		t.Fatal("reply left the hub conversation")
	}
}

func TestCodexFallbackAnswerIsNotAnsweredAgain(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	cfg := b.cfg
	cfg.HubURL = ""
	b.client = hub.New(cfg)
	firstApp, secondApp := new(threadRecorder), new(threadRecorder)
	b.threads["/one"], b.threads["/two"] = firstApp, secondApp
	first := registry.Session{Codex: true, PID: 50, ConfigDir: "/one", ProcStart: "start", SessionID: uuid.NewString(), Name: "first", Project: "demo", Status: "idle"}
	second := first
	second.PID, second.ConfigDir, second.SessionID, second.Name = 51, "/two", uuid.NewString(), "second"
	*r = testRegistry{first, second}
	for _, s := range *r {
		handle, err := b.Connect(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { handle.Close() })
	}
	dir, err := b.ListPeers(t.Context(), first, "", false)
	if err != nil || len(dir.Peers) != 1 {
		t.Fatal(dir, err)
	}
	if res, e := b.SendMessage(t.Context(), first, mcpserver.SendArgs{To: dir.Peers[0].Name, Message: "ping"}); e != nil || !res.Accepted {
		t.Fatal(res, e)
	}
	if firstApp.writes != 0 || secondApp.writes != 1 || secondApp.thread != second.SessionID {
		t.Fatal("message delivered to wrong home")
	}
	b.completedThread(second, sha256.Sum256([]byte(secondApp.text)), "pong")
	b.flushThreadReplies(t.Context())
	if firstApp.writes != 1 || firstApp.thread != first.SessionID {
		t.Fatal("final answer did not return to the sender")
	}
	b.completedThread(first, sha256.Sum256([]byte(firstApp.text)), "pong again")
	b.flushThreadReplies(t.Context())
	if secondApp.writes != 1 {
		t.Fatal("a fallback answer was answered automatically")
	}
}

func TestCodexMemberSurvivesMissedScanWhilePipeOpen(t *testing.T) {
	thread := registry.Session{Codex: true, SessionID: uuid.NewString(), PID: 12, ProcStart: "start", Entrypoint: "codex", Name: "review", Project: "demo", Status: "idle"}
	key := thread.MeshKey()
	registrations, ends := 0, 0
	b, r := fixture(t, map[string]http.HandlerFunc{
		"PUT /peer/sessions/{key}": func(w http.ResponseWriter, _ *http.Request) {
			registrations++
			_ = json.NewEncoder(w).Encode(contract.SessionRegisterResponse{Session: contract.SessionInfo{Key: key, Address: "review@demo:mac"}})
		},
		"POST /peer/sessions/{key}/end": func(w http.ResponseWriter, r *http.Request) {
			ends++
			hubtest.Reply(t, "sessionEndResponse")(w, r)
		},
		"POST /peer/heartbeat": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("{}")) },
	})
	b.threads[""] = new(threadRecorder)
	*r = testRegistry{thread}
	handle, err := b.Connect(t.Context(), thread)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if err = b.reconcile(t.Context()); err != nil || registrations != 1 {
		t.Fatal("registration", registrations, err)
	}
	*r = testRegistry{}
	for range 2 {
		if err = b.reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if _, kept := b.members[key]; !kept || ends != 1 {
		t.Fatal("open pipe lost its membership", kept, ends)
	}
	*r = testRegistry{thread}
	if err = b.reconcile(t.Context()); err != nil || registrations != 2 {
		t.Fatal("thread did not register again", registrations, err)
	}
	if _, ok := b.member(key); !ok {
		t.Fatal("thread is not a member after it reappeared")
	}
}

func TestWarnMissingCodexTools(t *testing.T) {
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "lsof"), []byte("#!/bin/sh\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	cfg := config.Config{CodexHomes: []string{filepath.Join(t.TempDir(), "absent")}, CodexBin: "codex"}
	if missing := warnMissingCodexTools(cfg); missing != nil {
		t.Fatalf("checked without a Codex home: %v", missing)
	}
	cfg.CodexHomes = append(cfg.CodexHomes, t.TempDir())
	if missing := warnMissingCodexTools(cfg); !slices.Equal(missing, []string{"sqlite3", "codex"}) {
		t.Fatal(missing)
	}
}

func TestCodexT3WakeResumeAndReplies(t *testing.T) {
	ctx := t.Context()
	b, r := fixture(t, map[string]http.HandlerFunc{})
	b.client = hub.New(config.Config{})
	b.cfg.T3Bin = fakeT3(t)
	thread := registry.Session{Codex: true, ConfigDir: "/example/codex", Entrypoint: "codex", T3ThreadID: "thread-one", PID: 50, ProcStart: "start", SessionID: uuid.NewString(), Name: "worker", Project: "demo", Status: "busy"}
	b.cfg.CodexHomes = []string{thread.ConfigDir}
	app := new(threadRecorder)
	b.threads[thread.ConfigDir] = app
	sender := testSession()
	inbox, lines, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	sender.SocketPath = inbox
	*r = testRegistry{sender, thread}
	p, err := b.Connect(ctx, sender)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	first, err := b.Connect(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	key := thread.MeshKey()
	raw := thread
	raw.T3ThreadID = ""
	if b.SessionKey(raw) != key {
		t.Fatal("lost the binding on a registry lookup")
	}
	raw.SessionID = uuid.NewString()
	if b.SessionKey(raw) != raw.MeshKey() {
		t.Fatal("an unrelated Codex thread inherited the binding")
	}
	raw.T3ThreadID = thread.T3ThreadID
	raw.PID++
	if _, e := b.Connect(ctx, raw); e == nil {
		t.Fatal("a second thread took over the running holder")
	}
	pair := [2]string{sender.MeshKey(), key}
	slices.Sort(pair[:])
	dir := filepath.Dir(b.cfg.T3Bin)
	check := func(status contract.PeerStatus) {
		t.Helper()
		out, e := b.ListPeers(ctx, sender, "", false)
		if e != nil || len(out.Peers) != 1 || out.Peers[0].Name != "worker@demo:mac" || out.Peers[0].Kind != contract.KindCodex || out.Peers[0].Status != status {
			t.Fatal("directory", out, e)
		}
	}
	send := func() (string, [32]byte) {
		t.Helper()
		res, e := b.SendMessage(ctx, sender, mcpserver.SendArgs{To: "worker@demo:mac", Message: "ping"})
		if e != nil || !res.Accepted || app.writes != 0 {
			t.Fatal("wrong delivery route", res, e)
		}
		raw, e := os.ReadFile(filepath.Join(dir, "stdin"))
		if e != nil || !strings.Contains(string(raw), `reply_to="`+value(res.ID)+`"`) || !strings.Contains(string(raw), "Message "+value(res.ID)) {
			t.Fatal("missing message identity", e)
		}
		return value(res.ID), sha256.Sum256(raw)
	}
	check("busy")
	_, hash := send()
	b.completedThread(thread, hash, "answer")
	b.flushThreadReplies(ctx)
	if b.localHops[pair] != 2 {
		t.Fatal("running thread did not return its final answer")
	}
	<-lines
	_ = first.Close()
	*r = testRegistry{sender}
	check("idle")
	if err = b.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	idle := b.members[key].idleSince
	if idle.IsZero() || b.localHops[pair] != 2 {
		t.Fatal("missing idle deadline or lost hops")
	}
	id, hash := send()
	thread.PID++
	thread.SessionID = uuid.NewString()
	thread.Name = "changed"
	*r = testRegistry{sender, thread}
	second, err := b.Connect(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	if err = b.reconcile(ctx); err != nil || !b.members[key].idleSince.IsZero() || b.localHops[pair] != 3 {
		t.Fatal("reattach lost the conversation", err)
	}
	check("busy")
	res, err := b.SendMessage(ctx, thread, mcpserver.SendArgs{To: b.members[sender.MeshKey()].address, Message: "reply", ReplyTo: &id})
	if err != nil || !res.Accepted {
		t.Fatal(res, err)
	}
	<-lines
	b.completedThread(thread, hash, "duplicate")
	b.flushThreadReplies(ctx)
	if b.localHops[pair] != 4 {
		t.Fatal("explicit reply did not suppress fallback")
	}
	thread.HumanTurn = "turn"
	if err = b.HumanTurn(ctx, thread); err != nil || b.localHops[pair] != 0 {
		t.Fatal("human turn did not reset hops", err)
	}
	_ = second.Close()
	*r = testRegistry{sender}
	if err = b.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	idle = b.members[key].idleSince
	if err = b.store.Close(); err != nil {
		t.Fatal(err)
	}
	if err = b.store.Lock(); err != nil {
		t.Fatal(err)
	}
	b.members = map[string]member{}
	if err = b.restore(ctx); err != nil || !b.members[key].idleSince.Equal(idle) {
		t.Fatal("restore lost deadline", err)
	}
	check("idle")
	_, hash = send()
	thread.PID++
	*r = testRegistry{sender, thread}
	third, err := b.Connect(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	_ = third.Close()
	*r = testRegistry{sender}
	b.completedThread(thread, hash, "awake")
	b.flushThreadReplies(ctx)
	if b.localHops[pair] != 2 {
		t.Fatal("idle wake lost final answer")
	}
	<-lines
	argv, err := os.ReadFile(filepath.Join(dir, "argv"))
	if err != nil || string(argv) != strings.Repeat(t3ShowArgs+t3SendArgs, 3) {
		t.Fatal("expected one T3 write per message", err)
	}
	m := b.members[key]
	m.idleSince = time.Now().Add(-t3IdleTTL)
	b.members[key] = m
	if err = b.reconcile(ctx); err != nil || len(b.members) != 1 || b.localHops[pair] != 0 {
		t.Fatal("expired member or hops retained", err)
	}
}

package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/envelope"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/mcpserver"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
	"github.com/tenequm/amesh/internal/relay/relaytest"
	"github.com/tenequm/amesh/internal/state"
)

// agySession returns a session whose executable records each wake in the returned file and answers with reply.
func agySession(t *testing.T, reply string) (registry.Session, string) {
	t.Helper()
	data := t.TempDir()
	log := filepath.Join(data, "wakes")
	s := registry.Session{
		Agy: true, PID: os.Getpid(), ProcStart: "agy", SessionID: uuid.NewString(), Name: "worker", Project: "demo", CWD: "/example/demo",
		Status: "idle", Entrypoint: registry.AgyEntrypoint, AgyData: data, AgyExe: filepath.Join(data, "agy"),
	}
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s|' \"$ANTIGRAVITY_LS_ADDRESS\" \"$ANTIGRAVITY_CSRF_TOKEN\" \"$@\" >> '%s'\necho >> '%s'\necho '%s'\n", log, log, strings.ReplaceAll(reply, "ID", s.SessionID))
	server := fmt.Sprintf(`{"pid":%d,"httpPort":4400,"csrfToken":"secret"}`, s.PID)
	err := os.Mkdir(filepath.Join(data, "daemon"), 0o700)
	if err == nil {
		err = os.WriteFile(s.AgyExe, []byte(script), 0o700)
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(data, "daemon", "cli_4400.json"), []byte(server), 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
	return s, log
}

const agyAccepted = `{"response":{"sendMessage":{"recipientId":"ID"}}}`

func wakes(t *testing.T, log string) int {
	t.Helper()
	raw, err := os.ReadFile(log)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return strings.Count(string(raw), "\n")
}

func connect(t *testing.T, b *Backend, s registry.Session) {
	t.Helper()
	handle, err := b.Connect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { handle.Close() })
}

func deliver(b *Backend, s registry.Session) ([]string, error) {
	var texts []string
	err := b.DeliverHeld(s, func(held []string) error { texts = held; return nil })
	return texts, err
}

func wakePass(t *testing.T, b *Backend) {
	t.Helper()
	b.wakeHeldAgy(t.Context())
	b.wakes.Wait()
}

func localOnly(b *Backend) {
	cfg := b.cfg
	cfg.HubURL = ""
	b.client = hub.New(cfg)
}

func TestAgyLocalMessageAndReply(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	native := testSession()
	native.PID++
	inbox, lines, err := relaytest.Inbox(t)
	if err != nil {
		t.Fatal(err)
	}
	native.SocketPath = inbox
	s, log := agySession(t, agyAccepted)
	*r = testRegistry{native, s}
	connect(t, b, native)
	connect(t, b, s)
	dir, err := b.ListPeers(t.Context(), native, "", false)
	if err != nil || len(dir.Peers) != 1 || dir.Peers[0].Name != "worker@demo:mac" || dir.Peers[0].Kind != contract.KindAgy {
		t.Fatal(dir, err)
	}
	res, err := b.SendMessage(t.Context(), native, mcpserver.SendArgs{To: "worker@demo", Message: "private question"})
	if err != nil || !res.Accepted || !strings.HasPrefix(value(res.Note), "Sent.") {
		t.Fatal(res, err)
	}
	raw, err := os.ReadFile(log)
	if err != nil || !strings.HasPrefix(string(raw), "localhost:4400|secret|agentapi|send-message|--title=amesh|"+s.SessionID+"|") || strings.Contains(string(raw), "private question") {
		t.Fatal("wake", string(raw), err)
	}
	texts, err := deliver(b, s)
	if err != nil || len(texts) != 1 || !strings.Contains(texts[0], "private question") || !strings.HasSuffix(texts[0], `and reply_to="`+value(res.ID)+`".)`) {
		t.Fatal(texts, err)
	}
	if texts, err = deliver(b, s); err != nil || len(texts) != 0 {
		t.Fatal("delivered twice", texts, err)
	}
	res, err = b.SendMessage(t.Context(), s, mcpserver.SendArgs{To: dir.You.Name, Message: "answer", ReplyTo: res.ID})
	if err != nil || !res.Accepted {
		t.Fatal(res, err)
	}
	<-lines

	(*r)[1].Status = "busy"
	res, err = b.SendMessage(t.Context(), native, mcpserver.SendArgs{To: "worker@demo", Message: "second"})
	if err != nil || !res.Accepted || !strings.Contains(value(res.Note), "next model call") || wakes(t, log) != 1 {
		t.Fatal("a busy session needs no wake", res, err)
	}
	b.agyWakes = map[string]agyWake{}
	wakePass(t, b)
	if wakes(t, log) != 1 {
		t.Fatal("woke before the retry interval")
	}
	if err = b.store.Hold(s.MeshKey()+"x", state.Held{ID: "x", At: 1, Expires: time.Now().Add(time.Hour).UnixNano()}); err != nil {
		t.Fatal(err)
	}
	if texts, err = deliver(b, s); err != nil || len(texts) != 1 {
		t.Fatal(texts, err)
	}
	if err = b.store.Hold(s.MeshKey(), state.Held{ID: "old", Text: "old", At: time.Now().Add(-agyWakeRetry).UnixNano(), Expires: time.Now().Add(time.Hour).UnixNano()}); err != nil {
		t.Fatal(err)
	}
	wakePass(t, b)
	wakePass(t, b)
	if wakes(t, log) != 2 {
		t.Fatal("a stuck message must wake its busy session once")
	}
}

func TestAgyWakesAreBounded(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	s, log := agySession(t, agyAccepted)
	*r = testRegistry{s}
	connect(t, b, s)
	for i := range 3 {
		if _, err := b.holdAgy(t.Context(), s, fmt.Sprint(i), "text"); err != nil {
			t.Fatal(err)
		}
	}
	if wakes(t, log) != 1 {
		t.Fatal("one wake delivers every message of a burst", wakes(t, log))
	}
	key := s.MeshKey()
	refused := errors.New("hook gone")
	if err := b.DeliverHeld(s, func([]string) error { return refused }); !errors.Is(err, refused) {
		t.Fatal(err)
	}
	if texts, err := deliver(b, s); err != nil || len(texts) != 3 {
		t.Fatal("an undelivered message must stay", texts, err)
	}
	now := time.Now()
	if err := b.store.Hold(key, state.Held{ID: "old", At: now.Add(-time.Hour).UnixNano(), Expires: now.Add(time.Hour).UnixNano()}); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		status string
		last   time.Duration
		failed bool
		want   int
	}{{"idle", 5 * time.Minute, false, 1}, {"busy", 50 * time.Minute, false, 1}, {"idle", 31 * time.Minute, false, 2}, {"busy", 5 * time.Minute, true, 2}, {"busy", 31 * time.Minute, true, 3}} {
		(*r)[0].Status = step.status
		b.agyWakes[key] = agyWake{at: now.Add(-step.last), failed: step.failed}
		wakePass(t, b)
		if got := wakes(t, log); got != step.want {
			t.Fatal(step, got)
		}
	}
}

type adoptions struct {
	*testRegistry
	ids []string
}

func (a *adoptions) AdoptAgy(_ registry.Key, id, _, _ string) {
	a.ids = append(a.ids, id)
}

func TestAgyRestoreWithReplacedConversation(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	old, _ := agySession(t, agyAccepted)
	current := old
	current.SessionID = uuid.NewString()
	connect(t, b, old)
	connect(t, b, current)
	*r = testRegistry{current}
	recorded := &adoptions{testRegistry: r}
	b.sessions = recorded
	b.members = map[string]member{}
	if err := b.restore(t.Context()); err != nil {
		t.Fatal("the daemon cannot start", err)
	}
	if len(recorded.ids) != 0 || b.members[old.MeshKey()].hosted || !b.members[current.MeshKey()].hosted {
		t.Fatal("only the running conversation is hosted, and none is guessed", recorded.ids)
	}
}

func TestAgyRejoinsAfterSecondProcess(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	first, _ := agySession(t, agyAccepted)
	second := first
	second.PID++
	*r = testRegistry{first, second}
	connect(t, b, first)
	if !b.IsMember(first.Key) {
		t.Fatal("not a member")
	}
	connect(t, b, second)
	if b.IsMember(first.Key) || !b.IsMember(second.Key) {
		t.Fatal("the newest process has the conversation")
	}
	*r = testRegistry{first}
	if err := b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, hosted := b.member(first.MeshKey()); hosted {
		t.Fatal("the exited process is still a member")
	}
	connect(t, b, first)
	if !b.IsMember(first.Key) {
		t.Fatal("the surviving process cannot rejoin")
	}
}

func TestAgyWakeFailureKeepsMessage(t *testing.T) {
	for name, reply := range map[string]string{"error": `{"error":"token secret refused"}`, "other": `{"response":{}}`} {
		t.Run(name, func(t *testing.T) {
			b, r := fixture(t, map[string]http.HandlerFunc{})
			localOnly(b)
			sender := registry.Session{Codex: true, PID: os.Getpid() + 1, ProcStart: "codex", SessionID: uuid.NewString(), Name: "sender", Project: "demo"}
			s, _ := agySession(t, reply)
			*r = testRegistry{sender, s}
			connect(t, b, sender)
			connect(t, b, s)
			if err := b.store.Hold(s.MeshKey(), state.Held{ID: "first", At: 1, Expires: time.Now().Add(time.Hour).UnixNano()}); err != nil {
				t.Fatal(err)
			}
			if err := b.sendAgyWake(t.Context(), s); err == nil || strings.Contains(err.Error(), "secret") {
				t.Fatal("wake error", err)
			}
			res, err := b.SendMessage(t.Context(), sender, mcpserver.SendArgs{To: "worker@demo", Message: "hello"})
			if err != nil || !res.Accepted || !strings.HasPrefix(value(res.Note), "Queued") {
				t.Fatal(res, err)
			}
			if texts, e := deliver(b, s); e != nil || len(texts) != 2 {
				t.Fatal(texts, e)
			}
		})
	}
}

func TestAgyMembershipSurvivesRestartAndEndsWithConversation(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	s, _ := agySession(t, agyAccepted)
	*r = testRegistry{s}
	first, err := b.Connect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(b.cfg.StateDir, "delivered.json"))
	var saved struct {
		Members    map[string]json.RawMessage `json:"members"`
		AgyMembers map[string]json.RawMessage `json:"agyMembers"`
	}
	if err != nil || json.Unmarshal(raw, &saved) != nil || len(saved.Members) != 0 || saved.AgyMembers[s.MeshKey()] == nil {
		t.Fatal("an older daemon would reject this member", string(raw), err)
	}
	b.members = map[string]member{}
	if err = b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m, ok := b.member(s.MeshKey()); !ok || m.session.SessionID != s.SessionID {
		t.Fatal("running session not restored", m)
	}
	next := s
	next.SessionID = uuid.NewString()
	*r = testRegistry{next}
	_ = first.Close()
	connect(t, b, next)
	if err = b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, old := b.member(s.MeshKey()); old {
		t.Fatal("the replaced conversation is still a member")
	}
	if _, current := b.member(next.MeshKey()); !current {
		t.Fatal("the current conversation is not a member")
	}
	b.members = map[string]member{}
	*r = nil
	if err = b.restore(t.Context()); err != nil || b.members[next.MeshKey()].hosted {
		t.Fatal("an exited session is hosted", err)
	}
}

func TestAgyT3Thread(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	s, log := agySession(t, agyAccepted)
	s.SessionID = ""
	s.Entrypoint = registry.T3Entrypoint
	*r = testRegistry{s}
	thread := s
	thread.T3ThreadID = "thread-one"
	connect(t, b, thread)
	if got := registration(thread).SessionID; got != "thread-one" {
		t.Fatal("registered without a session id", got)
	}
	dir := t.TempDir()
	b.cfg.T3Bin = filepath.Join(dir, "t3")
	script := "#!/bin/sh\nif [ \"$2\" = show ]; then echo '{\"thread\":{\"pendingRequestCount\":0}}'; else cat > '" + dir + "/sent'; fi\n"
	if err := os.WriteFile(b.cfg.T3Bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	d := relay.Delivery{ID: uuid.NewString(), ReplyAddress: "sender@demo", Message: envelope.Message{Body: "to the thread"}}
	target, live, err := b.targetSession(t.Context(), thread.MeshKey())
	if err != nil || !live {
		t.Fatal(target, err)
	}
	if queued, e := b.writeThread(t.Context(), target, d); e != nil || !queued {
		t.Fatal(queued, e)
	}
	if raw, e := os.ReadFile(filepath.Join(dir, "sent")); e != nil || !strings.Contains(string(raw), "to the thread") || wakes(t, log) != 0 {
		t.Fatal("a T3 thread is only reached through T3 Code", string(raw), e)
	}
	replacement := thread
	replacement.PID++
	*r = append(*r, replacement)
	connect(t, b, replacement)
	if len(b.members) != 1 || !b.IsMember(replacement.Key) {
		t.Fatal("a new T3 process must take the thread", b.members)
	}
	*r = testRegistry{s}
	connect(t, b, thread)
	pair := [2]string{"other", thread.MeshKey()}
	b.localHops[pair] = 5
	(*r)[0].HumanTurn = "2026-01-01T00:00:00Z/000000001"
	if err = b.reconcile(t.Context()); err != nil || b.localHops[pair] != 0 {
		t.Fatal("a prompt in a running T3 thread must reset the hop limit", err)
	}
	*r = nil
	if err = b.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m, ok := b.member(thread.MeshKey()); !ok || m.idleSince.IsZero() {
		t.Fatal("a stopped T3 thread stays listed as idle")
	}
	b.members = map[string]member{}
	if err = b.restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m, ok := b.member(thread.MeshKey()); !ok || !m.session.Agy {
		t.Fatal("idle agy thread not restored")
	}
}

func TestAgyHubDelivery(t *testing.T) {
	reports := make(chan contract.StateReport, 2)
	s, log := agySession(t, agyAccepted)
	b, r := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/reports": func(w http.ResponseWriter, r *http.Request) {
			var req contract.ReportsRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			var rep contract.StateReport
			_ = json.Unmarshal(req.Reports[0], &rep)
			reports <- rep
			_ = json.NewEncoder(w).Encode(contract.ReportsResponse{Results: []contract.ReportsResponseResultsItem{{ID: rep.ID, Applied: true, State: optional(contract.DeliveryStateAccepted)}}})
		},
	})
	*r = testRegistry{s}
	connect(t, b, s)
	conn, _ := b.client.Connection()
	if err := b.prepareLog(t.Context(), conn); err != nil {
		t.Fatal(err)
	}
	if _, err := b.bind(conn, contract.EndpointRef{ID: "pe_one", Name: "Atlas", Peer: "atlas"}, []string{s.MeshKey()}, true); err != nil {
		t.Fatal(err)
	}
	msg := contract.MessageEvent{ID: uuid.NewString(), Session: s.MeshKey(), Text: "from the hub", ExpiresAt: time.Now().Add(time.Hour).UnixMilli()}
	msg.Endpoint.ID, msg.Endpoint.Name, msg.Endpoint.Peer = "pe_one", "Atlas", "atlas"
	for range 2 {
		if err := b.receive(t.Context(), conn, msg); err != nil {
			t.Fatal(err)
		}
	}
	if rep := <-reports; rep.State != string(contract.DeliveryStateAccepted) {
		t.Fatal(rep)
	}
	if texts, err := deliver(b, s); err != nil || len(texts) != 1 || !strings.Contains(texts[0], `reply_to="pe_one"`) || wakes(t, log) != 1 {
		t.Fatal("a replayed event must not deliver twice", texts, err)
	}
	for i := 0; ; i++ {
		if err := b.store.Hold(s.MeshKey(), state.Held{ID: fmt.Sprint(i), At: 1, Expires: time.Now().Add(time.Hour).UnixNano()}); err != nil {
			break
		}
	}
	if err := b.writeNotice(t.Context(), conn, notice{seq: 9, session: s.MeshKey(), source: "9", kind: "limit", cause: "limit", endpoint: "pe_one", peer: "atlas", detail: "paused"}); err != nil {
		t.Fatal("a notice that cannot be stored must not stop the event stream", err)
	}
}

func TestAgyHumanTurnCountsOnce(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{
		"POST /peer/sessions/{key}/human": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "down", http.StatusServiceUnavailable) },
	})
	s, _ := agySession(t, agyAccepted)
	s.HumanTurn = "2026-01-01T00:00:00Z/000000001"
	*r = testRegistry{s}
	connect(t, b, s)
	key := s.MeshKey()
	pair := [2]string{key, "other"}
	hops := func(turn string, want int64) {
		t.Helper()
		b.localHops[pair] = 5
		s.HumanTurn = turn
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		_ = b.HumanTurn(ctx, s)
		if b.localHops[pair] != want {
			t.Fatal("local count after turn", turn, b.localHops[pair])
		}
	}
	hops(s.HumanTurn, 0)
	hops(s.HumanTurn, 5) // The hub has not accepted the turn, so it is reported again.
	b.mu.Lock()
	b.forgetMember(key, s)
	b.mu.Unlock()
	connect(t, b, s)
	if b.localHops[pair] != 5 {
		t.Fatal("ending the member cleared its count")
	}
	hops(s.HumanTurn, 5)
	hops("2026-01-01T00:00:01Z/000000004", 0)
}

func TestAgyHeldMessageOfEndedSession(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	s, _ := agySession(t, agyAccepted)
	*r = testRegistry{s}
	connect(t, b, s)
	*r = nil
	if _, err := b.holdAgy(t.Context(), s, "late", "text"); !errors.Is(err, os.ErrNotExist) || len(b.store.Held(s.MeshKey())) != 0 {
		t.Fatal("accepted a message for a session that has ended", err)
	}
	if err := b.store.Hold(s.MeshKey(), state.Held{ID: "old", At: 1, Expires: 2}); err != nil {
		t.Fatal(err)
	}
	wakePass(t, b)
	if len(b.store.HeldSince()) != 0 {
		t.Fatal("an expired message stays in the state file")
	}
}

func TestAgyWakeAfterDeliveryIsSkipped(t *testing.T) {
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	s, log := agySession(t, agyAccepted)
	*r = testRegistry{s}
	connect(t, b, s)
	if err := b.sendAgyWake(t.Context(), s); err != nil || wakes(t, log) != 0 {
		t.Fatal("woke a session with nothing to deliver", err)
	}
}

func TestAgyDeliveryWhileStateCannotBeSaved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	b, r := fixture(t, map[string]http.HandlerFunc{})
	localOnly(b)
	s, log := agySession(t, agyAccepted)
	*r = testRegistry{s}
	connect(t, b, s)
	now := time.Now()
	for id, expires := range map[string]time.Time{"waiting": now.Add(time.Hour), "expired": now.Add(-time.Second)} {
		if err := b.store.Hold(s.MeshKey(), state.Held{ID: id, Text: id, At: now.Add(-time.Hour).UnixNano(), Expires: expires.UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(b.cfg.StateDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(b.cfg.StateDir, 0o700) })
	if texts, err := deliver(b, s); err == nil || len(texts) != 1 {
		t.Fatal("the message must arrive and the failure be reported", texts, err)
	}
	if texts, err := deliver(b, s); err != nil || len(texts) != 0 {
		t.Fatal("delivered again", texts, err)
	}
	if ids, err := b.store.ExpireHeld(); err == nil || len(ids) != 1 {
		t.Fatal(ids, err)
	}
	if ids, err := b.store.ExpireHeld(); err != nil || len(ids) != 0 {
		t.Fatal("expired again", ids, err)
	}
	wakePass(t, b)
	if wakes(t, log) != 0 {
		t.Fatal("woke a session with nothing to deliver")
	}
}

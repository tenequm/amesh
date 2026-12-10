package mesh

import (
	"encoding/json"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/registry"
)

func t3Session() registry.Session {
	s := testSession()
	s.Entrypoint = "t3-code"
	s.T3ThreadID = "thread-one"
	s.SocketPath = "/tmp/amesh-example.sock"
	s.Status = "busy"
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
	b.synchronized = true
	raw := s
	raw.T3ThreadID = ""
	*r = testRegistry{raw}
	first, err := b.Connect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	probe("busy")
	b.localHops[[2]string{"other", key}] = 3
	*r = nil
	probe("idle")
	m := b.members[key]
	b.members = map[string]member{}
	if err = b.restore(t.Context()); err != nil || b.members[key].idleSince != m.idleSince {
		t.Fatalf("restore idle deadline: %v", err)
	}
	dir, err := b.ListPeers(t.Context(), registry.Session{}, "")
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

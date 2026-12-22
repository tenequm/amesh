package state

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestLockSurvivesRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "amesh-wire-state")
	a, b := New(dir), New(dir)
	if err := a.Lock(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	if err := b.Lock(); err == nil {
		t.Fatal("second daemon acquired lock")
	}
	end := time.Now().Add(25 * time.Hour)
	var wins atomic.Int64
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			ok, err := a.Claim("message", end)
			if err != nil {
				t.Error(err)
			}
			if ok {
				wins.Add(1)
			}
		})
	}
	group.Wait()
	if wins.Load() != 1 {
		t.Fatal(wins.Load())
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Lock(); err != nil {
		t.Fatal(err)
	}
	if ok, err := b.Claim("message", end); err != nil || ok {
		t.Fatalf("replay %t, %v", ok, err)
	}
	if err := b.Forget("message"); err != nil {
		t.Fatal(err)
	}
	if ok, err := b.Claim("message", end); err != nil || !ok {
		t.Fatalf("released claim %t, %v", ok, err)
	}
	for file, mode := range map[string]os.FileMode{".": 0o700, recordFile: 0o600, "daemon.lock": 0o600} {
		info, err := os.Stat(filepath.Join(dir, file))
		if err != nil || info.Mode().Perm() != mode {
			t.Fatal(file, info, err)
		}
	}
}

func TestExpiryAndBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(t.TempDir())
		if err := s.Lock(); err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		now := time.Now()
		if ok, err := s.Claim("id", now.Add(time.Hour)); !ok || err != nil {
			t.Fatal(ok, err)
		}
		for i := range maxClaims - 1 {
			s.data.IDs[string(rune(0x1000+i))] = Entry{Phase: Written, Expires: now.Add(2 * time.Hour).UnixNano()}
		}
		if _, err := s.Claim("new", now.Add(3*time.Hour)); err == nil {
			t.Fatal("evicted live claim")
		}
		time.Sleep(time.Hour)
		if ok, err := s.Claim("id", now.Add(3*time.Hour)); !ok || err != nil {
			t.Fatal(ok, err)
		}
	})
}

func TestCorruptRecordBlocksStartup(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, recordFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := New(dir)
	if err := s.Lock(); err == nil {
		t.Fatal("discarded corrupt record")
	}
	if _, err := s.Claim("id", time.Now().Add(time.Hour)); err == nil {
		t.Fatal("claim without lock")
	}
}

func TestRecoveryAndLogReplacement(t *testing.T) {
	s := New(t.TempDir())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(s.Lock())
	defer s.Close()
	check(s.SetLog("old"))
	member := Member{Key: "7-d8e20301", PID: 7, ProcStart: "83", Address: "peer@project"}
	check(s.PutMember(member))
	expiry := time.Now().Add(time.Hour)
	for _, id := range []string{"partial", "complete", "final", "notice"} {
		session := member.Key
		if id == "notice" {
			session = ""
		}
		kind := "message"
		if id == "notice" {
			kind = "notice"
		}
		ok, err := s.BeginWrite("old", id, session, expiry, kind)
		if !ok || err != nil {
			t.Fatal(id, ok, err)
		}
	}
	check(s.MarkWritten("old", "complete"))
	check(s.MarkWritten("old", "final"))
	check(s.MarkReported("old", "final"))
	check(s.Close())
	check(s.Lock())
	check(s.SetLog("old"))
	entries, err := s.OpenEntries("old")
	check(err)
	if len(entries) != 2 || entries["complete"].Phase != Written || entries["partial"].Phase != Writing || entries["partial"].Session != member.Key {
		t.Fatal(entries)
	}
	check(s.SetLog("new"))
	entries, err = s.OpenEntries("new")
	check(err)
	if len(entries) != 0 {
		t.Fatalf("previous log has reportable entries: %v", entries)
	}
	ok, err := s.BeginWrite("new", "partial", member.Key, expiry, "message")
	if ok || err != nil {
		t.Fatal(ok, err)
	}
	if s.MarkReported("old", "partial") == nil || s.ForgetWrite("old", "partial") == nil {
		t.Fatal("stale log mutated new record")
	}
	check(s.Close())
	check(s.Lock())
	members, err := s.Members()
	check(err)
	if len(members) != 1 || members[0] != member || len(s.data.IDs) != 3 {
		t.Fatal(members, s.data.IDs)
	}
	check(s.DeleteMember(member.Key))
	check(s.Close())
	check(s.Lock())
	members, err = s.Members()
	check(err)
	if len(members) != 0 {
		t.Fatal(members)
	}
}

func TestLegacyClaimsStillSuppressReplay(t *testing.T) {
	dir := t.TempDir()
	expiry := time.Now().Add(time.Hour)
	raw, err := json.Marshal(map[string]int64{"legacy": expiry.UnixNano()})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, recordFile), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	s := New(dir)
	if err = s.Lock(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if ok, err := s.Claim("legacy", expiry); ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestFailedDirectorySyncLeavesClaimUncommitted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "amesh-fix1-state")
	store := New(dir)
	if err := store.Lock(); err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	// Write and rename still succeed, but the directory cannot be opened for fsync.
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o700)
	if _, err := store.Claim("delivery", time.Now().Add(time.Hour)); err == nil {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permissions")
		}
		t.Fatal("directory sync unexpectedly succeeded")
	}
	if ok, err := store.Contains("", "delivery"); err != nil || ok {
		t.Fatalf("failed claim is visible: %t, %v", ok, err)
	}
}

func TestUntaggedHubEntriesOnlySuppressReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "amesh-fix1-legacy")
	s := New(dir)
	if err := s.Lock(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw := fmt.Sprintf(`{"version":1,"log":"current","members":{},"ids":{"open":{"kind":"message","session":"s","phase":"written","expires":%[1]d},"pending":{"kind":"message","session":"s","phase":"written","expires":%[1]d,"rewrite":{}}}}`, time.Now().Add(time.Hour).UnixNano())
	if err := os.WriteFile(filepath.Join(dir, recordFile), []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.Lock(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, id := range []string{"open", "pending"} {
		if ok, err := s.Contains("current", id); !ok || err != nil {
			t.Fatal(id, ok, err)
		}
	}
	open, err := s.OpenEntries("current")
	if len(open) != 0 || err != nil || len(s.PendingRewrites()) != 0 {
		t.Fatal("untagged hub entries selected for recovery", err)
	}
}

func TestT3SnapshotDowngrade(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, recordFile)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	// Start with a released snapshot containing both kinds of legacy member.
	check(os.WriteFile(path, []byte(`{"version":1,"log":"log","ids":{},"members":{
		"7-cced28c6":{"key":"7-cced28c6","pid":7,"procStart":"start"},
		"4511298924-a649396e":{"key":"4511298924-a649396e","pid":8,"procStart":"start","threadId":"codex-thread"}
	}}`), 0o600))
	store := New(dir)
	check(store.Lock())
	defer store.Close()
	idle := Member{
		Key: "4294967296-00000001", PID: 9, ProcStart: "start",
		T3: T3Member{ID: "test-thread", CWD: "/work/project", IdleSince: time.Now().UTC()},
	}
	check(store.PutMember(idle))
	claimed, err := store.BeginWrite("log", "delivery", idle.Key, time.Now().Add(time.Hour), ThreadMessage)
	check(err)
	if !claimed {
		t.Fatal("thread delivery already claimed")
	}
	check(store.MarkWritten("log", "delivery"))
	check(store.Close())

	// Decode only the fields used by the released v1 reader and its mesh restore with no live processes.
	raw, err := os.ReadFile(path)
	check(err)
	var old struct {
		Version int              `json:"version"`
		IDs     map[string]Entry `json:"ids"`
		Members map[string]struct {
			Key       string `json:"key"`
			PID       int    `json:"pid"`
			ProcStart string `json:"procStart"`
			ThreadID  string `json:"threadId"`
		} `json:"members"`
	}
	check(json.Unmarshal(raw, &old))
	if old.Version != 1 || old.Members == nil || old.IDs == nil || len(old.IDs) > 32768 {
		t.Fatal("invalid released snapshot header")
	}
	for id, entry := range old.IDs {
		if id == "" || len(id) > 128 || entry.Expires <= 0 ||
			(entry.Phase != "writing" && entry.Phase != "written" && entry.Phase != "reported") {
			t.Fatalf("invalid released delivery %q", id)
		}
	}
	if e := old.IDs["delivery"]; e.Session != idle.Key || e.Kind != "thread-message" || e.Phase != "written" {
		t.Fatalf("missing thread delivery: %+v", e)
	}
	for key, m := range old.Members {
		digest := sha256.Sum256([]byte(m.ProcStart))
		want := fmt.Sprintf("%d-%x", m.PID, digest[:4])
		if m.ThreadID != "" {
			digest = sha256.Sum256([]byte(m.ThreadID))
			want = fmt.Sprintf("%d-%x", 1<<32+uint64(binary.BigEndian.Uint32(digest[:4])), digest[4:8])
		}
		if m.PID <= 0 || m.ProcStart == "" || key != m.Key || key != want {
			t.Fatalf("released reader rejects member %q with derived key %q", key, want)
		}
	}
	if len(old.Members) != 2 || old.Members["7-cced28c6"].PID != 7 || old.Members["4511298924-a649396e"].PID != 8 {
		t.Fatal("released members lost")
	}
	check(store.Lock())
	members, err := store.Members()
	check(err)
	if len(members) != 3 || !slices.Contains(members, idle) {
		t.Fatalf("missing members after restart: %+v", members)
	}
}

func TestHeldMessages(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(s.Lock())
	now := time.Now()
	check(s.Hold("one", Held{ID: "expired", At: 1, Expires: 2}))
	if len(s.Held("one")) != 0 {
		t.Fatal("an expired message is delivered")
	}
	if ids, err := s.ExpireHeld(); err != nil || !slices.Equal(ids, []string{"expired"}) || len(s.HeldSince()) != 0 {
		t.Fatal("an expired message still waits", ids, err)
	}
	for i := range maxHeld {
		check(s.Hold("one", Held{ID: fmt.Sprint(i), Text: "text", At: now.UnixNano() + int64(i), Expires: now.Add(time.Hour).UnixNano()}))
	}
	check(s.Hold("one", Held{ID: "0", Text: "again"}))
	if s.Hold("one", Held{ID: "more", Expires: now.Add(time.Hour).UnixNano()}) == nil {
		t.Fatal("no limit on waiting messages")
	}
	check(s.Close())
	check(s.Lock())
	if since := s.HeldSince(); len(since) != 1 || !since["one"].Equal(time.Unix(0, now.UnixNano())) {
		t.Fatal(since)
	}
	held := s.Held("one")
	if len(held) != maxHeld || held[0].ID != "0" || held[0].Text != "text" {
		t.Fatal(len(held))
	}
	for _, want := range []bool{true, false} {
		if dropped, err := s.DropHeld("one", "0", "1"); err != nil || dropped != want {
			t.Fatal(dropped, err)
		}
	}
	check(s.Close())
	check(s.Lock())
	if held = s.Held("one"); len(held) != maxHeld-2 || held[0].ID != "2" {
		t.Fatal("a dropped message came back", len(held))
	}
	check(s.Close())
}

package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const agyID = "0b0f3c2d-1e9a-4c8b-a7d6-5e4f3a2b1c0d"

func agyRegistry(t *testing.T, args ...string) (*Registry, Key, AgyConversation) {
	t.Helper()
	data := t.TempDir()
	key := Key{os.Getpid(), "start"}
	r := New(nil)
	r.lookup = func(pid int) (int, string, error) {
		if pid == key.PID+1 {
			return key.PID, "child", nil
		}
		if pid != key.PID {
			return 0, "", os.ErrNotExist
		}
		return 1, key.ProcStart, nil
	}
	r.command = func(pid int) (string, []string, error) {
		if pid != key.PID {
			return "/bin/sh", nil, nil
		}
		return "/opt/bin/agy", args, nil
	}
	artifacts := filepath.Join(data, "brain", agyID)
	if err := os.MkdirAll(filepath.Join(artifacts, ".system_generated", "logs"), 0o700); err != nil {
		t.Fatal(err)
	}
	return r, key, AgyConversation{ID: agyID, Root: agyID, Artifacts: artifacts, CWD: data}
}

func appendRow(t *testing.T, c AgyConversation, row string) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(c.Artifacts, ".system_generated", "logs", "transcript.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err == nil {
		_, err = f.WriteString(row + "\n")
		err = errors.Join(err, f.Close())
	}
	if err != nil {
		t.Fatal(err)
	}
}

func promptRow(step int, at time.Time, content string) string {
	raw, _ := json.Marshal(content)
	return fmt.Sprintf(`{"step_index":%d,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":%q,"content":%s}`, step, at.UTC().Format(time.RFC3339), raw)
}

func TestAgyIdentity(t *testing.T) {
	r, key, c := agyRegistry(t)
	s, err := r.Resolve(t.Context(), key.PID+1)
	if err != nil || !s.Agy || s.Key != key || s.SessionID != "" || s.Entrypoint != AgyEntrypoint || s.AgyExe != "/opt/bin/agy" {
		t.Fatal("process above the pipe", s, err)
	}
	if got := r.agySessions(t.Context()); len(got) != 0 {
		t.Fatal("listed a process without a conversation", got)
	}
	if _, err = r.AgyCall(key, c); err == nil || !strings.Contains(err.Error(), "hooks.json") {
		t.Fatal("call without hooks", err)
	}
	for name, bad := range map[string]AgyConversation{
		"no root":        {ID: c.ID, Artifacts: c.Artifacts},
		"other artifact": {ID: c.ID, Root: c.ID, Artifacts: filepath.Dir(c.Artifacts)},
		"not a uuid":     {ID: "..", Root: "..", Artifacts: c.Artifacts},
	} {
		if _, err = r.AgyHook(key, bad, "busy"); !errors.Is(err, errAgyLayout) {
			t.Fatal(name, err)
		}
	}
	child := c
	child.Root = "1b0f3c2d-1e9a-4c8b-a7d6-5e4f3a2b1c0d"
	if _, err = r.AgyHook(key, child, "busy"); !errors.Is(err, ErrAgySubagent) {
		t.Fatal("subagent hook", err)
	}
	s, err = r.AgyHook(key, c, "busy")
	if err != nil || s.SessionID != agyID || s.Status != "busy" || s.CWD != c.CWD || !strings.HasSuffix(s.Name, "-3a2b1c0d") || s.MeshKey() == s.Key.MeshKey() {
		t.Fatal(s, err)
	}
	if _, err = r.AgyCall(key, child); !errors.Is(err, ErrAgySubagent) {
		t.Fatal("subagent call", err)
	}
	if err = os.Mkdir(filepath.Join(s.AgyData, "annotations"), 0o700); err == nil {
		err = os.WriteFile(filepath.Join(s.AgyData, "annotations", agyID+".pbtxt"), []byte("pinned:true\ntitle:\"Review \\\"auth\\\"\"\n"), 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
	if got := r.agySessions(t.Context()); len(got) != 1 || got[0].Name != `Review "auth"` {
		t.Fatal(got)
	}
	r.lookup = func(int) (int, string, error) { return 1, "reused pid", nil }
	if got := r.agySessions(t.Context()); len(got) != 0 || len(r.agy) != 0 {
		t.Fatal("kept a dead process", got)
	}
}

func TestAgyHumanTurnsAndStatus(t *testing.T) {
	const note = "[T3 Code: this message came through T3 Code's tools.]\n\nhi"
	for name, tc := range map[string]struct {
		args   []string
		prompt string
		human  bool
	}{
		"terminal":       {nil, "hi", true},
		"terminal peer":  {nil, "<cross-session-message>\nhi", false},
		"ACP lane":       {[]string{"acp"}, "hi", false},
		"print":          {[]string{"--print=hi"}, "hi", false},
		"T3 user":        {[]string{"acp", "--app-data-dir", "antigravity-acp"}, "hi", true},
		"T3 sender note": {[]string{"acp", "--app-data-dir", "antigravity-acp"}, note, false},
	} {
		t.Run(name, func(t *testing.T) {
			r, key, c := agyRegistry(t, tc.args...)
			appendRow(t, c, promptRow(0, time.Now().Add(-time.Hour), "<USER_REQUEST>\nold"))
			if _, err := r.AgyHook(key, c, ""); err != nil {
				t.Fatal(err)
			}
			if s, _ := r.Resolve(t.Context(), key.PID); s.HumanTurn != "" || s.Status != "busy" {
				t.Fatal("history counted", s)
			}
			appendRow(t, c, promptRow(1, time.Now().Add(time.Second), "<USER_REQUEST>\n"+tc.prompt))
			appendRow(t, c, `{"step_index":2,"source":"SYSTEM","type":"SYSTEM_MESSAGE","created_at":"2099-01-01T00:00:00Z","content":"peer"}`)
			appendRow(t, c, `{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2099-01-01T00:00:00Z","tool_calls":[{}]}`)
			if s, _ := r.Resolve(t.Context(), key.PID); (s.HumanTurn != "") != tc.human || s.Status != "busy" {
				t.Fatal(s.HumanTurn, s.Status)
			}
			appendRow(t, c, `{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2099-01-01T00:00:00Z","content":"done"}`)
			if s, _ := r.Resolve(t.Context(), key.PID); s.Status != "idle" {
				t.Fatal("finished turn", s.Status)
			}
			if s, err := r.AgyHook(key, c, "busy"); err != nil || s.Status != "busy" {
				t.Fatal("hook status must win", s.Status, err)
			}
		})
	}
}

func TestAgyT3CallNamesConversation(t *testing.T) {
	r, key, c := agyRegistry(t, "acp", "--app-data-dir=antigravity-acp")
	r.agy[key] = &agyProcess{exe: "/opt/bin/agy", cwd: c.CWD, t3: true, headless: true, nextProbe: time.Now().Add(time.Hour)}
	if got := r.agySessions(t.Context()); len(got) != 1 || got[0].Entrypoint != T3Entrypoint || got[0].SessionID != "" {
		t.Fatal("T3 thread is known before its conversation", got)
	}
	s, err := r.AgyCall(key, c)
	if err != nil || s.SessionID != agyID || s.Entrypoint != T3Entrypoint {
		t.Fatal(s, err)
	}
}

func TestAgyServer(t *testing.T) {
	r, key, c := agyRegistry(t)
	s, err := r.AgyHook(key, c, "idle")
	if err != nil {
		t.Fatal(err)
	}
	daemon := filepath.Join(s.AgyData, "daemon")
	if err = os.Mkdir(daemon, 0o700); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string, mode os.FileMode) {
		t.Helper()
		if e := os.WriteFile(filepath.Join(daemon, name), []byte(body), mode); e != nil {
			t.Fatal(e)
		}
	}
	// A server in another process would run a second copy of the conversation.
	write("cli_1.json", fmt.Sprintf(`{"pid":%d,"httpPort":1,"csrfToken":"other"}`, key.PID+7), 0o600)
	if _, _, err = AgyServer(t.Context(), s); err == nil {
		t.Fatal("used another process's server")
	}
	write("cli_2.json", fmt.Sprintf(`{"pid":%d,"httpPort":2,"csrfToken":"exposed"}`, key.PID), 0o644)
	if _, _, err = AgyServer(t.Context(), s); err == nil || !strings.Contains(err.Error(), "not private") || strings.Contains(err.Error(), "exposed") {
		t.Fatal(err)
	}
	write("cli_3.json", fmt.Sprintf(`{"pid":%d,"httpPort":3,"csrfToken":"own"}`, key.PID), 0o600)
	if address, token, e := AgyServer(t.Context(), s); e != nil || address != "localhost:3" || token != "own" {
		t.Fatal(address, token, e)
	}
	write("cli_4.json", fmt.Sprintf(`{"pid":%d,"httpPort":4,"csrfToken":"stale"}`, key.PID), 0o600)
	if err = os.Chtimes(filepath.Join(daemon, "cli_4.json"), time.Time{}, time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if address, _, e := AgyServer(t.Context(), s); e != nil || address != "localhost:3" {
		t.Fatal("used the file of a crashed process", address, e)
	}
	open := func(id string) *os.File {
		t.Helper()
		f, e := os.Create(filepath.Join(s.AgyData, "presence", id+".lock"))
		if e != nil {
			t.Fatal(e)
		}
		return f
	}
	if err = os.Mkdir(filepath.Join(s.AgyData, "presence"), 0o700); err != nil {
		t.Fatal(err)
	}
	other := open("1b0f3c2d-1e9a-4c8b-a7d6-5e4f3a2b1c0d")
	if _, _, err = AgyServer(t.Context(), s); err == nil || !strings.Contains(err.Error(), "another conversation") {
		t.Fatal("woke a conversation that the terminal left", err)
	}
	_ = other.Close()
	defer open(agyID).Close()
	if _, _, err = AgyServer(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	write("cli-server.json", fmt.Sprintf(`{"pid":%d}`, key.PID), 0o600)
	if _, err = r.AgyHook(key, c, "idle"); !errors.Is(err, errAgyShared) {
		t.Fatal("shared server", err)
	}
}

func TestAdoptAgyChecksTheProcess(t *testing.T) {
	r, key, c := agyRegistry(t)
	stale := key
	stale.ProcStart = "earlier"
	r.AdoptAgy(stale, agyID, c.CWD, c.CWD)
	if len(r.agy) != 0 {
		t.Fatal("adopted a reused pid")
	}
	r.AdoptAgy(key, agyID, c.CWD, c.CWD)
	if s, err := r.AgyCall(key, c); err != nil || s.SessionID != agyID {
		t.Fatal(s, err)
	}
}

func TestProcessCommand(t *testing.T) {
	exe, args, err := command(os.Getpid())
	if err != nil || !filepath.IsAbs(exe) || len(args) != len(os.Args)-1 || len(args) > 0 && args[0] != os.Args[1] {
		t.Fatal(exe, args, err)
	}
}

func TestAgyExecutable(t *testing.T) {
	for _, tc := range []struct {
		exe  string
		args []string
		want bool
	}{{"/opt/agy", nil, true}, {"/opt/antigravity", []string{"acp"}, true}, {"/opt/antigravity", nil, false}, {"agy", nil, false}, {"/opt/agy-helper", nil, false}} {
		if got := isAgy(tc.exe, tc.args); got != tc.want {
			t.Fatal(tc, got)
		}
	}
}

func TestSlowAgyProbeDoesNotBlockOtherSessions(t *testing.T) {
	bin := t.TempDir()
	started := filepath.Join(bin, "started")
	if err := os.WriteFile(filepath.Join(bin, lsofCommand), []byte("#!/bin/sh\n: > '"+started+"'\nexec /bin/sleep 5\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	r, key, _ := agyRegistry(t)
	probed := make(chan struct{})
	go func() { defer close(probed); _, _ = r.Resolve(t.Context(), key.PID) }()
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	began := time.Now()
	if s, err := r.Resolve(t.Context(), key.PID+1); err != nil || !s.Agy || time.Since(began) > time.Second {
		t.Fatal("waited for another caller's probe", time.Since(began), err)
	}
	<-probed
}

func TestAgyStatusOfReplacedConversation(t *testing.T) {
	r, key, c := agyRegistry(t)
	if _, err := r.AgyHook(key, c, "busy"); err != nil {
		t.Fatal(err)
	}
	r.SetAgyStatus(key, "earlier conversation", "idle")
	if s, _ := r.Resolve(t.Context(), key.PID); s.Status != "busy" {
		t.Fatal(s.Status)
	}
	r.SetAgyStatus(key, c.ID, "idle")
	if s, _ := r.Resolve(t.Context(), key.PID); s.Status != "idle" {
		t.Fatal(s.Status)
	}
}

package registry

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCodexPipeRequiresHeldLockAndNewestSibling(t *testing.T) {
	home := t.TempDir()
	firstHome := t.TempDir()
	t.Setenv("CODEX_HOME", firstHome)
	dir := filepath.Join(home, "thread-writer-locks")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	r := New(nil, firstHome, home)
	r.CodexStatus = func(dir, _ string) string {
		if dir == home {
			return "busy"
		}
		return "idle"
	}
	lock := func(dir, id string) *os.File {
		f, err := os.Create(filepath.Join(dir, id+".lock"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		return f
	}
	pipe := func() *CodexPipe {
		cmd := exec.CommandContext(t.Context(), "sleep", "300")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		p := r.OpenCodexPipe(t.Context(), cmd.Process.Pid, "")
		if p == nil {
			t.Fatal("parent lock not recognized")
		}
		t.Cleanup(p.Close)
		return p
	}
	first := uuid.NewString()
	lock(dir, first)
	sql := fmt.Sprintf("create table threads(id, name, title, cwd, rollout_path, created_at, thread_source); insert into threads values('%s','review','','/work/demo','',0,'user')", first)
	if err := exec.CommandContext(t.Context(), "sqlite3", filepath.Join(home, stateDB), sql).Run(); err != nil {
		t.Fatal(err)
	}
	old := pipe()
	orig, err := old.Session(t.Context(), "")
	if err != nil || orig.SessionID != first || orig.ConfigDir != home || orig.Status != "busy" || orig.Name != "review" || orig.Project != "demo" {
		t.Fatal(orig, err)
	}
	second := uuid.NewString()
	secondLock := lock(dir, second)
	current := pipe()
	active, err := current.Session(t.Context(), "")
	if err != nil || active.SessionID != second {
		t.Fatal(active, err)
	}
	if _, err = old.Session(t.Context(), first); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("hidden thread remained reachable", err)
	}
	if _, err = current.Session(t.Context(), uuid.NewString()); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("accepted unrelated metadata", err)
	}
	otherDir := filepath.Join(firstHome, writerLocks)
	if err = os.Mkdir(otherDir, 0o700); err != nil {
		t.Fatal(err)
	}
	otherID := uuid.NewString()
	otherLock := lock(otherDir, otherID)
	otherPipe := pipe()
	if s, e := otherPipe.Session(t.Context(), ""); e != nil || s.ConfigDir != firstHome || s.SessionID != otherID || s.Status != "idle" {
		t.Fatal(s, e)
	}
	if _, e := current.Session(t.Context(), second); e != nil {
		t.Fatal("new pipe in another home hid a live thread", e)
	}
	otherPipe.Close()
	if err = otherLock.Close(); err != nil {
		t.Fatal(err)
	}
	lock(otherDir, second)
	duplicate := pipe()
	if _, err = duplicate.Session(t.Context(), second); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("claimed another home's active thread UUID", err)
	}
	duplicate.Close()
	if err = syscall.Flock(int(secondLock.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if _, err = current.Session(t.Context(), second); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unlocked open descriptor was accepted", err)
	}
	current.Close()
	old.Close()
	if _, err = old.Session(t.Context(), first); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("closed pipe remained reachable", err)
	}
	third := uuid.NewString()
	lock(dir, third)
	unresolved := pipe()
	if _, err = unresolved.Session(t.Context(), ""); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("guessed among multiple locks", err)
	}
	if got, e := unresolved.Session(t.Context(), third); e != nil || got.SessionID != third {
		t.Fatal(got, e)
	}
}

func TestOwnerPipeBesideLaunchedThread(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, writerLocks)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	r := New(nil, home)
	agent, owner := uuid.NewString(), uuid.NewString()
	folder := t.TempDir()
	cwd := folder
	r.CodexManaged = func(id string) (string, string) {
		if id == agent {
			return "launch", folder
		}
		return "", ""
	}
	r.CodexLaunch = func(id string) (Session, bool) {
		return Session{SessionID: id, LaunchSession: id, ConfigDir: home, Codex: true}, true
	}
	for _, id := range []string{agent, owner} {
		f, err := os.Create(filepath.Join(dir, id+".lock"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
	}
	child := func() int {
		cmd := exec.CommandContext(t.Context(), "sleep", "300")
		cmd.Dir = cwd
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		return cmd.Process.Pid
	}
	open := func() *CodexPipe {
		p := r.OpenCodexPipe(t.Context(), child(), "")
		if p == nil {
			t.Fatal("parent lock not recognized")
		}
		t.Cleanup(p.Close)
		return p
	}
	unmarked := open()
	if s, err := unmarked.Session(t.Context(), ""); err == nil {
		t.Fatal("agent pipe registered as the owner's thread", s.SessionID)
	}
	own := open()
	if s, err := own.Session(t.Context(), owner); err != nil || s.SessionID != owner || s.LaunchSession != "" {
		t.Fatal("owner's own pipe refused", err)
	}
	if s, err := unmarked.Session(t.Context(), agent); err != nil || s.LaunchSession != agent {
		t.Fatal("agent call refused", err)
	}
	unmarked.Close()
	var marked *CodexPipe
	late, opened := child(), make(chan struct{})
	go func() {
		defer close(opened)
		time.Sleep(200 * time.Millisecond)
		marked = r.OpenCodexAgent(late, "launch")
	}()
	replacement := open()
	if <-opened; marked == nil || replacement.undecided {
		t.Fatal("agent's returning pipe not awaited")
	}
	if s, err := replacement.Session(t.Context(), owner); err != nil || s.SessionID != owner {
		t.Fatal("replacement pipe refused", err)
	}
	replacement.Close()
	own.Close()
	beside := open()
	if s, err := beside.Session(t.Context(), ""); err != nil || s.SessionID != owner {
		t.Fatal("owner's thread not registered beside a marked agent", err)
	}
	beside.Close()
	marked.Close()
	cwd = t.TempDir()
	elsewhere := open()
	if s, err := elsewhere.Session(t.Context(), ""); err != nil || s.SessionID != owner {
		t.Fatal("owner's thread in another folder not registered", err)
	}
	if len(r.agentPipes) != 0 {
		t.Fatal("closed agent pipe kept")
	}
}

func TestCodexRolloutMatchesDedicatedPeerTurn(t *testing.T) {
	for _, tc := range []struct {
		trigger         string
		steer, complete bool
	}{{"queue", false, true}, {"amesh", false, true}, {"user", false, false}, {"amesh", true, false}} {
		t.Run(tc.trigger, func(t *testing.T) {
			const thread = "thread"
			const input = "<cross-session-message>\nhello\n</cross-session-message>"
			received := false
			p := CodexPipe{registry: &Registry{CodexComplete: func(s Session, hash [32]byte, answer string) {
				received = s.SessionID == thread && s.T3ThreadID == "" && hash == sha256.Sum256([]byte(input)) && answer == "reply"
			}}}
			emit := func(kind string, payload any) {
				line, err := json.Marshal(map[string]any{"timestamp": time.Now(), "type": kind, "payload": payload})
				if err != nil {
					t.Fatal(err)
				}
				p.readEvent(thread, line)
			}
			emit("event_msg", map[string]any{"type": "task_started", "turn_id": "turn", "turn_attribution": map[string]string{"turn_trigger": tc.trigger}})
			if p.status != "busy" || (p.human == "turn") != (tc.trigger == "user") {
				t.Fatal("turn attribution", p.status, p.human)
			}
			user := map[string]any{"type": "message", "role": "user", "content": []map[string]string{{"text": input}}}
			emit("response_item", user)
			if tc.steer {
				emit("response_item", user)
			}
			emit("event_msg", map[string]string{"type": "task_complete", "turn_id": "turn", "last_agent_message": "reply"})
			if p.status != "idle" || received != tc.complete {
				t.Fatal("completion", p.status, received)
			}
		})
	}
}

func TestCodexT3SharedHostResume(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, writerLocks)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	r := New(nil, home)
	r.command = func(pid int) (string, []string, error) {
		if pid == os.Getpid() {
			return "/bin/codex", []string{"app-server", "-c", "thread_unload_delay_secs=0"}, nil
		}
		return "/bin/other", nil, nil
	}
	lock := func(id string) {
		t.Helper()
		f, err := os.Create(filepath.Join(dir, id+".lock"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
	}
	open := func(t3 string) *CodexPipe {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "sleep", "300")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		p := r.OpenCodexPipe(t.Context(), cmd.Process.Pid, t3)
		if p == nil {
			t.Fatal("missing pipe", t3)
		}
		t.Cleanup(p.Close)
		return p
	}
	one, two := uuid.NewString(), uuid.NewString()
	first := open("one")
	if _, err := first.Session(t.Context(), ""); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("joined before acquiring a writer lock", err)
	}
	lock(one)
	if _, err := first.Session(t.Context(), one); err != nil {
		t.Fatal(err)
	}
	first.Close()
	lock(two)
	resumed := open("one")
	if _, err := resumed.Session(t.Context(), ""); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("guessed among locks", err)
	}
	other := open("two")
	if _, err := other.Session(t.Context(), two); err != nil {
		t.Fatal(err)
	}
	got, err := resumed.Session(t.Context(), one)
	if err != nil || got.SessionID != one || got.T3ThreadID != "one" {
		t.Fatal("resumed caller hidden by newer sibling", got, err)
	}
	if _, err = resumed.Session(t.Context(), two); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("pipe switched to its sibling", err)
	}
	got, err = other.Session(t.Context(), two)
	if err != nil || got.T3ThreadID != "two" {
		t.Fatal("other caller lost", got, err)
	}
	live, err := r.Snapshot(t.Context())
	if err != nil || len(live.Sessions) != 2 {
		t.Fatal("expected both T3 threads", live, err)
	}
	resumed.Close()
	r.CodexResume = func(t3 string) (string, string) {
		if t3 != "one" {
			t.Fatal("wrong T3 thread")
		}
		return home, one
	}
	again := open("one")
	if s, e := again.Session(t.Context(), ""); e != nil || s.T3ThreadID != "one" || s.SessionID != one {
		t.Fatal("did not recover the known binding before the first tool call", s, e)
	}
}

func TestCodexT3Host(t *testing.T) {
	r := New(nil)
	r.lookup = func(pid int) (int, string, error) { return pid - 1, "start", nil }
	args := []string{"exec"}
	r.command = func(pid int) (string, []string, error) {
		if pid == 10 {
			return "/bin/codex", args, nil
		}
		return "/bin/other", nil, nil
	}
	if r.t3CodexHost(t.Context(), 10) {
		t.Fatal("terminal inherited T3 identity")
	}
	args = []string{"app-server", "-c", "thread_unload_delay_secs=0"}
	if !r.t3CodexHost(t.Context(), 10) {
		t.Fatal("top-level app-server refused")
	}
	r.codex[20] = &CodexPipe{parent: 8}
	if r.t3CodexHost(t.Context(), 10) {
		t.Fatal("nested app-server inherited T3 identity")
	}
	delete(r.codex, 20)
	r.agentPipes[&CodexPipe{parent: 8}] = true
	if r.t3CodexHost(t.Context(), 10) {
		t.Fatal("agent child inherited T3 identity")
	}
}

func TestCodexT3PromptBeforePipe(t *testing.T) {
	home := t.TempDir()
	if err := os.Mkdir(filepath.Join(home, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(home, "sessions", "rollout-one.jsonl")
	p := CodexPipe{t3: "thread-one", rollout: file, opened: time.Now()}
	const prompt = `{"type":"event_msg","payload":{"type":"task_started","turn_id":"turn","turn_attribution":{"turn_trigger":"user"}}}
{"type":"response_item","payload":{"role":"user","content":[{"text":"continue"}]}}
`
	const done = `{"type":"event_msg","payload":{"type":"task_complete","turn_id":"turn"}}
`
	if err := os.WriteFile(file, []byte(prompt+done), 0o600); err != nil {
		t.Fatal(err)
	}
	p.readStatus(t.Context(), home, "one")
	if p.human != "" {
		t.Fatal("replayed completed human turn")
	}
	if err := os.WriteFile(file, []byte(prompt+done+prompt), 0o600); err != nil {
		t.Fatal(err)
	}
	p.readStatus(t.Context(), home, "one")
	if p.human != "turn" {
		t.Fatal("missed human turn on resume")
	}
}

func TestCodexT3Turns(t *testing.T) {
	const input = "<cross-session-message>\nping\n</cross-session-message>"
	const note = "[T3 Code: sent by another thread.]\n\n"
	for _, tc := range []struct {
		name, trigger, prompt string
		human, reply, steer   bool
	}{
		{"human", "user", "continue", true, false, false},
		{"sender", "user", note + "continue", false, false, false},
		{"peer", "agent", note + input, false, true, false},
		{"user trigger", "user", note + input, false, true, false},
		{"unprefixed envelope", "user", input, false, true, false},
		{"steer", "agent", note + input, false, false, true},
		{"handoff", "user", "history\n\nUser message:\n" + note + input, false, true, false},
		{"handoff quoting an older message", "user", "history\n\n<cross-session-message>\nold\n</cross-session-message>\n\nUser message:\n" + note + input, false, true, false},
		{"unprefixed handoff", "user", "history\n\nUser message:\n" + input, false, true, false},
		{"human handoff", "user", "history\n\nUser message:\ncontinue", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replies := 0
			p := CodexPipe{t3: "thread-one", registry: &Registry{CodexComplete: func(s Session, digest [32]byte, answer string) {
				if s.T3ThreadID != "thread-one" || digest != sha256.Sum256([]byte(input)) || answer != "answer" {
					t.Fatal("wrong turn")
				}
				replies++
			}}}
			p.readEvent("one", []byte(`{"type":"event_msg","payload":{"type":"task_started","turn_id":"turn","turn_attribution":{"turn_trigger":"`+tc.trigger+`"}}}`))
			if p.human != "" {
				t.Fatal("counted before seeing the prompt")
			}
			p.readEvent("one", []byte(`{"type":"response_item","payload":{"role":"user","content":[{"text":"# AGENTS.md instructions for /work"},{"text":"<environment_context>"}]}}`))
			prompt := func(text string) {
				raw, _ := json.Marshal(text)
				p.readEvent("one", []byte(`{"type":"response_item","payload":{"role":"user","content":[{"text":`+string(raw)+`}]}}`))
			}
			prompt(tc.prompt)
			if tc.steer {
				prompt("follow up")
			}
			p.readEvent("one", []byte(`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"turn","last_agent_message":"answer"}}`))
			if (p.human == "turn") != tc.human || (replies == 1) != tc.reply {
				t.Fatal("human", p.human, "replies", replies)
			}
		})
	}
}

func TestCodexT3ImagePrompt(t *testing.T) {
	home := t.TempDir()
	if err := os.Mkdir(filepath.Join(home, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(home, "sessions", "rollout-one.jsonl")
	for _, size := range []int{1, 300 << 10} {
		for text, human := range map[string]bool{"look at this": true, "[T3 Code: sent by another thread.]\n\nlook": false} {
			p := CodexPipe{t3: "thread-one", rollout: file}
			raw, _ := json.Marshal(text)
			rows := `{"type":"event_msg","payload":{"type":"task_started","turn_id":"turn","turn_attribution":{"turn_trigger":"user"}}}
{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":` + string(raw) + `},{"type":"input_image","image_url":"data:image/png;base64,` + strings.Repeat("A", size) + `"}]}}
`
			if err := os.WriteFile(file, []byte(rows), 0o600); err != nil {
				t.Fatal(err)
			}
			p.readStatus(t.Context(), home, "one")
			if (p.human == "turn") != human {
				t.Fatal("wrong human turn", size, text, p.human)
			}
		}
	}
}

func TestCodexT3PipeBinding(t *testing.T) {
	type host struct {
		*Registry
		home string
		lock func() string
		open func(string) *CodexPipe
	}
	start := func(t *testing.T) host {
		t.Helper()
		home := t.TempDir()
		dir := filepath.Join(home, writerLocks)
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		r := New(nil, home)
		r.command = func(pid int) (string, []string, error) {
			if pid == os.Getpid() {
				return "/bin/codex", []string{"app-server", "-c", "thread_unload_delay_secs=0"}, nil
			}
			return "/bin/other", nil, nil
		}
		return host{r, home, func() string {
			t.Helper()
			id := uuid.NewString()
			f, err := os.Create(filepath.Join(dir, id+".lock"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { f.Close() })
			if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
				t.Fatal(err)
			}
			return id
		}, func(t3 string) *CodexPipe {
			t.Helper()
			cmd := exec.CommandContext(t.Context(), "sleep", "300")
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
			p := r.OpenCodexPipe(t.Context(), cmd.Process.Pid, t3)
			if p == nil {
				t.Fatal("missing pipe", t3)
			}
			t.Cleanup(p.Close)
			return p
		}}
	}
	want := func(t *testing.T, p *CodexPipe, call, thread string) {
		t.Helper()
		if s, err := p.Session(t.Context(), call); err != nil || s.SessionID != thread || s.T3ThreadID != p.t3 {
			t.Fatal("wrong binding", s, err)
		}
	}
	unbound := func(t *testing.T, p *CodexPipe) {
		t.Helper()
		if s, err := p.Session(t.Context(), ""); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("bound without proof", s, err)
		}
	}
	t.Run("second thread before its first call", func(t *testing.T) {
		h := start(t)
		one := h.lock()
		first := h.open("one")
		two := h.lock()
		second := h.open("two")
		want(t, first, "", one)
		want(t, second, "", two)
	})
	t.Run("lock after the pipe", func(t *testing.T) {
		h := start(t)
		p := h.open("one")
		unbound(t, p)
		one := h.lock()
		unbound(t, p)
		want(t, p, "", one)
	})
	t.Run("another thread's lock after the pipe", func(t *testing.T) {
		h := start(t)
		first := h.open("one")
		two := h.lock()
		unbound(t, first)
		second := h.open("two")
		unbound(t, first)
		one := h.lock()
		unbound(t, first)
		want(t, first, "", one)
		want(t, second, "", two)
	})
	t.Run("two pipes before their locks", func(t *testing.T) {
		h := start(t)
		first, second := h.open("one"), h.open("two")
		two := h.lock()
		for range 2 {
			unbound(t, first)
			unbound(t, second)
		}
		one := h.lock()
		want(t, second, two, two)
		unbound(t, first)
		want(t, first, one, one)
	})
	record := func(t *testing.T, h host, rows ...string) {
		t.Helper()
		h.T3State = filepath.Join(h.home, "statev2.sqlite")
		sql := "create table if not exists orchestration_v2_projection_provider_threads (thread_id text, driver text, payload_json text);"
		for i := 0; i < len(rows); i += 3 {
			sql += "insert into orchestration_v2_projection_provider_threads values ('" + rows[i] + "','" + rows[i+1] + "','{\"nativeThreadRef\":{\"nativeId\":\"" + rows[i+2] + "\"}}');"
		}
		if out, err := exec.CommandContext(t.Context(), sqliteCommand, h.T3State, sql).CombinedOutput(); err != nil {
			t.Fatal(string(out), err)
		}
	}
	t.Run("recorded threads that start together", func(t *testing.T) {
		h := start(t)
		one, two, three := h.lock(), h.lock(), h.lock()
		first, second, third := h.open("one"), h.open("two"), h.open("three")
		unbound(t, first)
		unbound(t, second)
		record(t, h, "one", "codex", one, "two", "codex", two, "three", "claudeAgent", three, "three", "codex", three)
		want(t, second, "", two)
		want(t, first, "", one)
		want(t, third, "", three)
	})
	t.Run("recorded thread at the pipe's start", func(t *testing.T) {
		h := start(t)
		old, current := h.lock(), h.lock()
		h.CodexResume = func(string) (string, string) { return h.home, old }
		record(t, h, "one", "codex", current)
		want(t, h.open("one"), "", current)
	})
	t.Run("records of a Codex account the thread left", func(t *testing.T) {
		h := start(t)
		one, two := h.lock(), h.lock()
		record(t, h, "one", "codex", uuid.NewString(), "one", "codex", one, "two", "codex", two)
		want(t, h.open("one"), "", one)
	})
	t.Run("recorded thread that another pipe took from the locks", func(t *testing.T) {
		h := start(t)
		first := h.open("one")
		two := h.lock()
		unbound(t, first)
		want(t, first, "", two)
		one := h.lock()
		record(t, h, "one", "codex", one, "two", "codex", two)
		second := h.open("two")
		want(t, second, "", two)
		want(t, first, "", one)
	})
	t.Run("recorded thread that another pipe proved", func(t *testing.T) {
		h := start(t)
		one := h.lock()
		first := h.open("one")
		want(t, first, one, one)
		h.lock()
		record(t, h, "two", "codex", one)
		second := h.open("two")
		unbound(t, second)
		want(t, first, "", one)
	})
	t.Run("record read with the user's sqliterc", func(t *testing.T) {
		h := start(t)
		one := h.lock()
		h.lock()
		record(t, h, "one", "codex", one)
		// sqlite3 reads the first of these on macOS and may read only the second elsewhere.
		config := t.TempDir()
		t.Setenv("XDG_CONFIG_HOME", config)
		t.Setenv("HOME", config)
		if err := os.Mkdir(filepath.Join(config, "sqlite3"), 0o700); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"sqlite3/sqliterc", ".sqliterc"} {
			if err := os.WriteFile(filepath.Join(config, name), []byte(".headers on\n.timer on\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		want(t, h.open("one"), "", one)
	})
	t.Run("record without a lock", func(t *testing.T) {
		h := start(t)
		one := h.lock()
		record(t, h, "one", "codex", uuid.NewString())
		want(t, h.open("one"), "", one)
	})
	t.Run("unusable records", func(t *testing.T) {
		h := start(t)
		one, two := h.lock(), h.lock()
		record(t, h, "one", "codex", one, "one", "codex", two)
		p := h.open("one")
		unbound(t, p)
		if err := os.WriteFile(h.T3State, []byte("not a database, so every query of it fails"), 0o600); err != nil {
			t.Fatal(err)
		}
		unbound(t, p)
		want(t, p, two, two)
	})
	t.Run("resumed among locks after the pipe", func(t *testing.T) {
		h := start(t)
		p := h.open("one")
		one := h.lock()
		h.lock()
		unbound(t, p)
		h.CodexResume = func(string) (string, string) { return h.home, one }
		want(t, p, "", one)
	})
	t.Run("agent lock after the pipe", func(t *testing.T) {
		h := start(t)
		p := h.open("one")
		agent := h.lock()
		h.CodexManaged = func(id string) (string, string) {
			if id == agent {
				return "launch", h.home
			}
			return "", ""
		}
		unbound(t, p)
		one := h.lock()
		unbound(t, p)
		want(t, p, "", one)
	})
	t.Run("unreadable state", func(t *testing.T) {
		h := start(t)
		one := h.lock()
		db := filepath.Join(h.home, stateDB)
		if err := os.WriteFile(db, []byte("not a database, so every query of it fails"), 0o600); err != nil {
			t.Fatal(err)
		}
		p := h.open("one")
		unbound(t, p)
		if err := os.Remove(db); err != nil {
			t.Fatal(err)
		}
		want(t, p, "", one)
	})
	t.Run("subagent", func(t *testing.T) {
		h := start(t)
		one := h.lock()
		first := h.open("one")
		h.CodexResume = func(string) (string, string) { return h.home, one }
		h.lock()
		second := h.open("one")
		unbound(t, second)
		want(t, first, "", one)
		first.Close()
		checked := second.checked
		unbound(t, second)
		if second.checked != checked {
			t.Fatal("probed the locks for a pipe that only a call can identify")
		}
	})
	t.Run("subagent beside an unidentified pipe", func(t *testing.T) {
		h := start(t)
		first := h.open("one")
		second := h.open("one")
		one := h.lock()
		second.Close()
		for range 2 {
			unbound(t, first)
		}
		want(t, first, one, one)
	})
	t.Run("replaced thread", func(t *testing.T) {
		h := start(t)
		old, current := h.lock(), h.lock()
		h.CodexResume = func(string) (string, string) { return h.home, old }
		p := h.open("one")
		want(t, p, current, current)
		if _, err := p.Session(t.Context(), old); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("a proven pipe switched threads", err)
		}
	})
	t.Run("sibling guessed the thread", func(t *testing.T) {
		h := start(t)
		first := h.open("one")
		one := h.lock()
		second := h.open("two")
		want(t, first, one, one)
		unbound(t, second)
		two := h.lock()
		want(t, second, two, two)
		want(t, first, "", one)
	})
}

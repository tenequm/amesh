package mesh

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
)

type agyAgent struct{ *Backend }

type agyRun struct {
	ID    string         `json:"id"`
	Key   registry.Key   `json:"key"`
	Out   string         `json:"out"`
	Err   string         `json:"err"`
	Group []registry.Key `json:"group,omitzero"`
	input io.WriteCloser
	exit  *agyExit  // Nil for a process that an earlier amesh started.
	seen  time.Time // Last time such a process was known to run. Only the agent's worker uses it.
}

// agyExit holds what was left in the process group when the process ended. It is readable once done is closed.
type agyExit struct {
	done chan struct{}
	left []registry.Key
	err  error
}

const (
	agyFiles     = "agy-"
	agyTimeout   = 60 * time.Second
	agyKillGrace = 5 * time.Second
	agySeen      = 10 * time.Second
)

// sweepAgyFiles removes output that no record names, left by an amesh that ended between two steps.
func (b *Backend) sweepAgyFiles() {
	entries, err := os.ReadDir(b.cfg.StateDir)
	if err != nil {
		slog.Warn("old agy output not looked up", "error", err)
		return
	}
	kept := map[string]bool{}
	for _, a := range b.agents {
		if a.AgyRun != nil {
			kept[a.AgyRun.ID] = true
		}
	}
	for _, entry := range entries {
		ext := filepath.Ext(entry.Name())
		id, ours := strings.CutPrefix(strings.TrimSuffix(entry.Name(), ext), agyFiles)
		if !ours || ext != ".out" && ext != ".err" || uuid.Validate(id) != nil || kept[id] {
			continue
		}
		if err = os.Remove(filepath.Join(b.cfg.StateDir, entry.Name())); err != nil { // #nosec G703 -- a name listed in the daemon's own state directory.
			slog.Warn("old agy output not removed", "error", err)
		}
	}
}

func (b *Backend) offersAgy() bool {
	_, err := exec.LookPath(b.cfg.AgyBin)
	return b.SpawnEnabled() && err == nil
}

func (b *Backend) agyProcessLocked(key registry.Key) (launch, bool) {
	for _, a := range b.agents {
		if a.AgyRun != nil && a.AgyRun.Key == key {
			return a, true
		}
	}
	return launch{}, false
}

func (r *agyRun) alive() (bool, error) {
	if r.Key.PID <= 1 || r.Key.ProcStart == "" {
		return false, nil
	}
	start, err := registry.ProcessStart(r.Key.PID)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return start == r.Key.ProcStart, err
}

func (r *agyRun) remove() {
	if r.input != nil {
		_ = r.input.Close()
	}
	_ = os.Remove(r.Out)
	_ = os.Remove(r.Err)
}

const agySettings = `{"toolPermission":"request-review","agentMode":"auto"}`

func (g agyAgent) start(ctx context.Context, a launch) (*agyRun, error) {
	args := []string{"--no-server", "--mode", "auto", "--settings", agySettings, "--input-format", "stream-json", "--output-format", "stream-json"}
	if a.Model != nil {
		args = append(args, "--model", *a.Model)
	}
	if a.Session.SessionID != "" {
		args = append(args, "--conversation", a.Session.SessionID)
	}
	// The turn owns its lifetime. Cancelling the daemon must leave it running.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), g.cfg.AgyBin, args...) // #nosec G204 -- configured CLI with separate arguments, prompts go over stdin.
	cmd.Dir = a.Folder
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if g.cfg.SocketPath != "" {
		cmd.Env = append(cmd.Environ(), "AMESH_SOCKET_PATH="+g.cfg.SocketPath)
	}
	r := &agyRun{ID: uuid.NewString()}
	base := filepath.Join(g.cfg.StateDir, agyFiles+r.ID)
	r.Out, r.Err = base+".out", base+".err"
	out, err := os.OpenFile(r.Out, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	defer out.Close()
	stderr, err := os.OpenFile(r.Err, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		r.remove()
		return nil, err
	}
	defer stderr.Close()
	cmd.Stdout, cmd.Stderr = out, stderr
	if err = g.launch(ctx, a.ID, cmd, r); err != nil {
		if r.Key.PID != 0 {
			// No record names this process, so it must not outlive the call.
			err = errors.Join(err, r.end(context.WithoutCancel(ctx)))
		}
		r.remove()
		return nil, err
	}
	return r, nil
}

// launch starts the process and records it in one step, so a close either prevents it or finds it.
func (g agyAgent) launch(ctx context.Context, id string, cmd *exec.Cmd, r *agyRun) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	a := g.agents[id]
	if err := ctx.Err(); err != nil {
		return err
	}
	if !a.open() {
		return errWaiting
	}
	var err error
	if r.input, err = cmd.StdinPipe(); err != nil {
		return err
	}
	if err = cmd.Start(); err != nil {
		return err
	}
	r.Key.PID = cmd.Process.Pid
	r.Key.ProcStart, err = registry.ProcessStart(r.Key.PID)
	exit := &agyExit{done: make(chan struct{})}
	r.exit = exit
	go func() {
		defer close(exit.done)
		_ = cmd.Wait()
		exit.left, exit.err = registry.ProcessGroup(cmd.Process.Pid)
	}()
	if err != nil {
		return err
	}
	a.AgyRun = r
	a.Session.Key = r.Key
	if a.State == "idle" {
		a.State = "running"
	}
	if err = g.saveLocked(a); err != nil {
		return err
	}
	if g.trackAgy != nil {
		g.trackAgy(r.Key, a.Session.SessionID, a.Folder)
	}
	g.agyStatusLocked(a, "busy")
	return nil
}

func (b *Backend) agyStatusLocked(a launch, status string) {
	key := a.Session.MeshKey()
	m, ok := b.members[key]
	if !ok {
		return
	}
	m.session = a.Session
	m.session.Status = status
	m.statusChanged = true
	b.members[key] = m
	b.changed()
}

func (r *agyRun) launchError(fallback string) error {
	raw, _ := os.ReadFile(r.Err) // #nosec G703 -- private file created for this turn.
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	return errors.New(cmp.Or(strings.TrimSpace(lines[len(lines)-1]), fallback))
}

const agyExited = "agy exited before the prompt"

// autoRefused recognises "warning: --mode auto is not available: <reason>", but no other line about something automatic.
func autoRefused(line string) bool {
	line = strings.ToLower(line)
	return (strings.Contains(line, "mode auto") || strings.Contains(line, "auto mode")) && (strings.Contains(line, "not available") || strings.Contains(line, "unavailable"))
}

func (r *agyRun) ready() error {
	raw, err := os.ReadFile(r.Err) // #nosec G703 -- private file created for this turn.
	if err != nil {
		return err
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		if autoRefused(line) {
			return errors.New(strings.TrimSpace(line))
		}
	}
	alive, err := r.alive()
	if err != nil {
		return err
	}
	if !alive {
		return r.launchError(agyExited)
	}
	return nil
}

func (r *agyRun) init(ctx context.Context) (string, error) {
	for {
		raw, err := os.ReadFile(r.Out) // #nosec G703 -- private file created for this turn.
		if err != nil {
			return "", err
		}
		if err = r.ready(); err != nil {
			return "", err
		}
		var event struct {
			Event        string `json:"event"`
			Conversation string `json:"conversation_id"`
		}
		if line, _, ok := strings.Cut(string(raw), "\n"); ok {
			if json.Unmarshal([]byte(line), &event) != nil || event.Event != "init" || uuid.Validate(event.Conversation) != nil {
				return "", r.launchError("agy did not name its conversation")
			}
			return event.Conversation, nil
		}
		if err = pause(ctx, memberPoll); err != nil {
			return "", err
		}
	}
}

func (g agyAgent) startAndFind(ctx context.Context, a launch) error {
	if a.Attempted {
		return errors.New("amesh restarted before sending the brief")
	}
	if a.AgyRun != nil {
		return nil
	}
	projects, _ := g.projects()
	if projects[a.Project] != a.Folder {
		return errors.New("project is no longer trusted")
	}
	r, err := g.start(ctx, a)
	if err != nil {
		return err
	}
	id, err := r.init(ctx)
	if err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	a = g.agents[a.ID]
	a.Session = registry.Session{Key: r.Key, Agy: true, SessionID: id, LaunchSession: id, Name: a.Name, NameSource: "user", Entrypoint: registry.AgyEntrypoint, Project: a.Project, CWD: a.Folder, StartedAt: a.Started, Status: "busy"}
	if err = g.saveLocked(a); err != nil {
		return err
	}
	if g.trackAgy != nil {
		g.trackAgy(r.Key, id, a.Folder)
	}
	g.hostThreadLocked(a)
	return nil
}

func (g agyAgent) writeAgent(ctx context.Context, id string, d relay.Delivery) error {
	a := g.record(id)
	if a.Taken > 0 {
		return g.delivered(d)
	}
	if a.Turn {
		return errWaiting
	}
	if a.AgyRun != nil {
		// It never got its message, and it may have opened another conversation.
		if err := g.discard(ctx, id); err != nil {
			slog.Warn("agy process not ended", "id", id, "error", err)
			return errWaiting
		}
		a = g.record(id)
	}
	if err := g.submit(ctx, a, d, ""); err != nil {
		return err
	}
	return g.delivered(d)
}

func (g agyAgent) submit(ctx context.Context, a launch, d relay.Delivery, address string) error {
	id := a.ID
	text, err := d.ThreadText()
	if err != nil {
		return err
	}
	// The stream does not certify that the previous note survived compaction.
	text += "\n\n" + fmt.Sprintf(launchNote, a.Launcher.Name)
	r := a.AgyRun
	if r == nil {
		wake, cancel := context.WithTimeout(ctx, agyTimeout)
		defer cancel()
		r, err = g.start(wake, a)
		if err != nil {
			return err
		}
		conversation, e := r.init(wake)
		if e != nil || conversation != a.Session.SessionID {
			return errors.Join(errors.New("agy could not resume the conversation"), e, g.discard(ctx, id))
		}
	}
	if err = r.ready(); err != nil {
		return errors.Join(err, g.discard(ctx, id))
	}
	// Reserve the first envelope before a very fast PreInvocation can collect the rest.
	if err = g.update(id, func(v *launch) {
		if v.open() {
			v.started(address)
			v.Turn = true
			v.Taken = 1
		}
	}); err != nil {
		return err
	}
	if !g.record(id).Turn {
		return errWaiting
	}
	writeCtx, cancel := context.WithTimeout(ctx, agyTimeout)
	defer cancel()
	stop := context.AfterFunc(writeCtx, func() { _ = r.input.Close() })
	defer stop()
	err = json.NewEncoder(r.input).Encode(map[string]any{"event": "user", "message": map[string]string{"content": text}})
	_ = r.input.Close()
	if err != nil {
		if e := g.update(id, func(v *launch) {
			v.Taken = 0
			v.Turn = false
			if address != "" && v.open() {
				v.State = "launching"
				v.Report = false
			}
		}); e != nil {
			return e
		}
		return errors.Join(r.launchError(agyExited), err, g.discard(ctx, id))
	}
	return nil
}

type agyResult struct {
	Status   string          `json:"status"`
	Response string          `json:"response"`
	Error    string          `json:"error"`
	Denied   json.RawMessage `json:"denied_actions"`
}

func (r *agyRun) result() (agyResult, error) {
	f, err := os.Open(r.Out)
	if errors.Is(err, os.ErrNotExist) {
		return agyResult{}, nil
	}
	if err != nil {
		return agyResult{}, err
	}
	defer f.Close()
	reader := bufio.NewReader(f)
	for {
		line, e := reader.ReadBytes('\n')
		var event struct {
			Event  string    `json:"event"`
			Result agyResult `json:"result"`
		}
		if json.Unmarshal(line, &event) == nil && event.Event == "result" {
			return event.Result, nil
		}
		if errors.Is(e, io.EOF) {
			return agyResult{}, nil
		}
		if e != nil {
			return agyResult{}, e
		}
	}
}

func (g agyAgent) recoverTurn(ctx context.Context, id string) error {
	a := g.record(id)
	r := a.AgyRun
	if r == nil || len(r.Group) > 0 {
		return nil
	}
	if !a.Turn {
		return g.discard(ctx, id)
	}
	if alive, err := r.alive(); err != nil {
		return err
	} else if alive {
		r.seen = time.Now()
		return nil
	}
	return g.settle(id)
}

// settle stores the answer of a process that has ended together with the end of its turn.
func (g agyAgent) settle(id string) error {
	a := g.record(id)
	r := a.AgyRun
	result, err := r.result()
	if err != nil {
		return err
	}
	left, err := r.survivors()
	if err != nil {
		return err
	}
	groups := map[int][]registry.Key{}
	if len(left) > 0 {
		groups[r.Key.PID] = left
	}
	for group, known := range a.AgyLeft {
		members, e := groupMembers(group, known)
		if e != nil {
			return e
		}
		if len(members) > 0 {
			groups[group] = members
		}
	}
	text := result.Response
	failure := result.Status != "SUCCESS"
	if failure {
		text = a.Name + " stopped: " + cmp.Or(result.Error, result.Status, "agy ended during its turn.")
	}
	if !failure && strings.TrimSpace(text) == "" && len(result.Denied) > 0 && string(result.Denied) != "[]" && string(result.Denied) != "null" {
		text = "agy refused: " + string(result.Denied)
	}
	conn, _ := g.client.Connection()
	text = answerText(text, false, conn.Limits.MaxTextBytes)
	g.mu.Lock()
	defer g.mu.Unlock()
	a = g.agents[id]
	if g.delivering[a.Session.MeshKey()] {
		return errWaiting
	}
	// A close interrupts the turn, and agy can report that as its result.
	interrupted := a.State == "closing" && failure && (result.Status == "" || len(r.Group) > 0)
	if text != "" && !interrupted {
		a.Replies = append(slices.Clone(a.Replies), agentReply{ID: r.ID, Text: text, Failure: failure})
		if a.Local == "" {
			a.rememberAnswer(r.ID)
		}
	}
	a.AgyLeft = groups
	return g.clearLocked(a)
}

func (g agyAgent) clearLocked(a launch) error {
	r := a.AgyRun
	a.AgyRun = nil
	a.Turn = false
	a.Session.Key = registry.Key{}
	if a.State == "running" {
		a.State = "idle"
	}
	if err := g.saveLocked(a); err != nil {
		return err
	}
	r.remove()
	if a.Session.SessionID != "" {
		g.agyStatusLocked(a, "idle")
	}
	return nil
}

func (g agyAgent) discard(ctx context.Context, id string) error {
	a := g.record(id)
	if a.AgyRun == nil {
		return nil
	}
	r := a.AgyRun
	if a.State == "closing" && len(r.Group) == 0 {
		group, err := r.members()
		if err != nil {
			return err
		}
		if len(group) > 0 {
			closing := *r
			closing.Group = group
			r = &closing
			if err = g.update(id, func(v *launch) { v.AgyRun = r }); err != nil {
				return err
			}
		}
	}
	if err := r.end(ctx); err != nil {
		return err
	}
	if a.Turn {
		return g.settle(id)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.clearLocked(g.agents[id])
}

func (g agyAgent) stopFailedLaunch(ctx context.Context, id string) error {
	return g.discard(ctx, id)
}

func (g agyAgent) stop(ctx context.Context, a launch) (string, error) {
	g.mu.RLock()
	delivering := g.delivering[a.Session.MeshKey()]
	g.mu.RUnlock()
	if delivering {
		return "", errWaiting
	}
	if err := g.recoverTurn(ctx, a.ID); err != nil {
		return "", err
	}
	if err := g.discard(ctx, a.ID); err != nil {
		return "", err
	}
	for group, members := range g.record(a.ID).AgyLeft {
		if err := endAgyGroup(ctx, group, members); err != nil {
			return "", err
		}
	}
	if err := g.update(a.ID, func(v *launch) { v.AgyLeft = nil }); err != nil {
		return "", err
	}
	if err := g.sendReplies(ctx, a.ID); err != nil && a.Local == "" {
		return "", err
	}
	return "", nil
}

// end stops the process and what it started. A record that was closing keeps its group, so it also works without the leader.
func (r *agyRun) end(ctx context.Context) error {
	members := r.Group
	if len(members) == 0 {
		var err error
		if members, err = r.members(); err != nil || len(members) == 0 {
			return err
		}
	}
	return endAgyGroup(ctx, r.Key.PID, members)
}

// members returns the live process and the rest of its group, or nothing when the process is gone.
func (r *agyRun) members() ([]registry.Key, error) {
	if alive, err := r.alive(); err != nil || !alive {
		return nil, err
	}
	group, err := registry.ProcessGroup(r.Key.PID)
	if err != nil || slices.Contains(group, r.Key) {
		return group, err
	}
	if alive, e := r.alive(); e != nil || !alive {
		return nil, e
	}
	return nil, errors.New("agy process group changed")
}

// survivors returns what the process left running in its group when it exited by itself.
func (r *agyRun) survivors() ([]registry.Key, error) {
	if len(r.Group) > 0 {
		return nil, nil
	}
	if r.exit != nil {
		<-r.exit.done
		if r.exit.err != nil {
			slog.Warn("commands left by an agy process not looked up", "group", r.Key.PID, "error", r.exit.err)
		}
		return r.exit.left, nil
	}
	group, err := registry.ProcessGroup(r.Key.PID)
	if err == nil && len(group) > 0 && time.Since(r.seen) > agySeen {
		// The number was free for other programs once the group was empty, so long after the last look it proves nothing.
		slog.Warn("commands of an agy process that ended while amesh was down may still run", "group", r.Key.PID)
		return nil, nil
	}
	if err != nil || slices.ContainsFunc(group, func(k registry.Key) bool { return k.PID == r.Key.PID }) {
		return nil, err
	}
	return group, nil
}

// groupMembers returns the current group while one of the known processes is still in it, which shows that its number was not reused.
func groupMembers(id int, known []registry.Key) ([]registry.Key, error) {
	group, err := registry.ProcessGroup(id)
	if err != nil || !slices.ContainsFunc(group, func(k registry.Key) bool { return slices.Contains(known, k) }) {
		return nil, err
	}
	return group, nil
}

// endAgyGroup also ends a command that ignores TERM and outlives its parent.
func endAgyGroup(ctx context.Context, id int, members []registry.Key) error {
	members, err := groupMembers(id, members)
	if err != nil || len(members) == 0 {
		return err
	}
	// macOS answers EPERM for a group whose processes have all just exited, so only the wait below decides.
	if err = syscall.Kill(-id, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) && !errors.Is(err, syscall.EPERM) {
		return err
	}
	return waitAgyGroup(ctx, func(kill bool) (bool, error) {
		live, e := groupMembers(id, members)
		if e != nil || len(live) == 0 {
			return false, e
		}
		members = live
		if !kill {
			return true, nil
		}
		e = syscall.Kill(-id, syscall.SIGKILL)
		if errors.Is(e, syscall.EPERM) {
			if live, err := groupMembers(id, members); err == nil && len(live) == 0 {
				return false, nil
			}
		}
		if errors.Is(e, syscall.ESRCH) {
			e = nil
		}
		return false, e
	})
}

func waitAgyGroup(ctx context.Context, check func(bool) (bool, error)) error {
	until := time.Now().Add(agyKillGrace)
	for {
		if live, err := check(!time.Now().Before(until)); err != nil || !live {
			return err
		}
		if err := pause(ctx, memberPoll); err != nil {
			return err
		}
	}
}

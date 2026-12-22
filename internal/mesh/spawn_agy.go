package mesh

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	base := filepath.Join(g.cfg.StateDir, "agy-"+r.ID)
	r.Out, r.Err = base+".out", base+".err"
	out, err := os.OpenFile(r.Out, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	defer out.Close()
	saved := false
	defer func() {
		if !saved {
			r.remove()
		}
	}()
	stderr, err := os.OpenFile(r.Err, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	defer stderr.Close()
	cmd.Stdout, cmd.Stderr = out, stderr
	r.input, err = cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	a = g.agents[a.ID]
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if !a.open() {
		return nil, errWaiting
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	r.Key.PID = cmd.Process.Pid
	r.Key.ProcStart, err = registry.ProcessStart(r.Key.PID)
	go func() { _ = cmd.Wait() }()
	if err != nil {
		return nil, r.launchError()
	}
	a.AgyRun = r
	a.Session.Key = r.Key
	if a.State == "idle" {
		a.State = "running"
	}
	if err = g.saveLocked(a); err != nil {
		return nil, errors.Join(err, r.terminate(ctx))
	}
	saved = true
	if g.trackAgy != nil {
		g.trackAgy(r.Key, a.Session.SessionID, a.Folder)
	}
	if a.Session.SessionID != "" {
		g.agyStatusLocked(a, "busy")
	}
	return r, nil
}

func (b *Backend) agyStatusLocked(a launch, status string) {
	key := a.Session.MeshKey()
	m := b.members[key]
	m.session = a.Session
	m.session.Status = status
	m.statusChanged = true
	b.members[key] = m
	b.changed()
}

func (r *agyRun) launchError() error {
	raw, _ := os.ReadFile(r.Err) // #nosec G703 -- private file created for this turn.
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	return errors.New(cmp.Or(strings.TrimSpace(lines[len(lines)-1]), "agy exited before the prompt"))
}

func (r *agyRun) ready() error {
	raw, err := os.ReadFile(r.Err) // #nosec G703 -- private file created for this turn.
	if err != nil {
		return err
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		lower := strings.ToLower(line)
		if strings.Contains(lower, "auto") && (strings.Contains(lower, "unavailable") || strings.Contains(lower, "not available") || strings.Contains(lower, "not supported") || strings.Contains(lower, "disabled")) {
			return errors.New(strings.TrimSpace(line))
		}
	}
	alive, err := r.alive()
	if err != nil {
		return err
	}
	if !alive {
		return r.launchError()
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
				return "", r.launchError()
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
		wake, cancel := context.WithTimeout(ctx, 60*time.Second)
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
	writeCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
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
		return errors.Join(r.launchError(), err, g.discard(ctx, id))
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
	if r == nil {
		return nil
	}
	if len(r.Group) > 0 {
		return nil
	}
	if !a.Turn {
		if r.input == nil {
			return g.discard(ctx, id)
		}
		return nil
	}
	if alive, err := r.alive(); err != nil || alive {
		return err
	}
	result, err := r.result()
	if err != nil {
		return err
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
	if text != "" && (a.State != "closing" || result.Status != "") {
		a.Replies = append(slices.Clone(a.Replies), agentReply{ID: r.ID, Text: text, Failure: failure})
		if a.Local == "" {
			a.rememberAnswer(r.ID)
		}
	}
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
		if alive, err := r.alive(); err != nil {
			return err
		} else if alive {
			group, e := registry.ProcessGroup(r.Key.PID)
			if e != nil {
				return e
			}
			if slices.Contains(group, r.Key) {
				closing := *r
				closing.Group = group
				r = &closing
				if e = g.update(id, func(v *launch) { v.AgyRun = r }); e != nil {
					return e
				}
			}
		}
	}
	if err := r.terminate(ctx); err != nil {
		return err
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
	if err := g.sendReplies(ctx, a.ID); err != nil && a.Local == "" {
		return "", err
	}
	return "", g.discard(ctx, a.ID)
}

// A command can ignore TERM and outlive its parent. Keep its identity as a witness
// to the original group so a recycled group number never suffices for KILL.
func (r *agyRun) terminate(ctx context.Context) error {
	members := r.Group
	alive, err := r.alive()
	if err != nil {
		return err
	}
	if alive {
		if len(members) == 0 {
			members, err = registry.ProcessGroup(r.Key.PID)
			if err != nil {
				return err
			}
		}
		if alive, e := r.alive(); e != nil {
			return e
		} else if alive {
			if !slices.Contains(members, r.Key) {
				return errors.New("agy process group changed")
			}
			if err = syscall.Kill(-r.Key.PID, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
				return err
			}
		}
	}
	if len(members) == 0 {
		return nil
	}
	return waitAgyGroup(ctx, func(kill bool) (bool, error) {
		group, e := registry.ProcessGroup(r.Key.PID)
		if e != nil {
			return false, e
		}
		for _, key := range group {
			if slices.Contains(members, key) {
				if !kill {
					return true, nil
				}
				start, lookupErr := registry.ProcessStart(key.PID)
				if errors.Is(lookupErr, os.ErrNotExist) || lookupErr == nil && start != key.ProcStart {
					continue
				}
				if lookupErr != nil {
					return false, lookupErr
				}
				e = syscall.Kill(-r.Key.PID, syscall.SIGKILL)
				if errors.Is(e, syscall.ESRCH) {
					return false, nil
				}
				return false, e
			}
		}
		return false, nil
	})
}

func waitAgyGroup(ctx context.Context, check func(bool) (bool, error)) error {
	until := time.Now().Add(5 * time.Second)
	for {
		if live, err := check(!time.Now().Before(until)); err != nil || !live {
			return err
		}
		if err := pause(ctx, memberPoll); err != nil {
			return err
		}
	}
}

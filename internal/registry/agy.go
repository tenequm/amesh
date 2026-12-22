package registry

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tenequm/amesh/internal/contract"
)

const (
	AgyEntrypoint = "agy"
	// T3 Code always starts agy with this data directory name, so it separates its threads from other agy children that inherit their environment.
	agyT3DataDir = "antigravity-acp"
	// A pipe waits for its process's directory, so a failed probe is retried within the pipe's admission wait.
	agyProbeRetry = time.Second
)

var (
	ErrAgySubagent = errors.New("peer messaging is for the main session only, not subagents")
	errAgyShared   = errors.New("amesh does not support conversations in agy's shared server")
	errAgyLayout   = errors.New("unrecognized agy conversation identity (agy 1.5.22 or later is needed)")
)

// AgyConversation is the identity agy states in its hook input and in the metadata of an MCP tool call.
type AgyConversation struct{ ID, Root, Artifacts, CWD string }

// dataDir returns the directory that holds the conversation as brain/<id>.
func (c AgyConversation) dataDir() (string, error) {
	brain := filepath.Dir(c.Artifacts)
	if !canonicalUUID(c.ID) || c.Root == "" || !filepath.IsAbs(c.Artifacts) || filepath.Base(c.Artifacts) != c.ID || filepath.Base(brain) != "brain" {
		return "", errAgyLayout
	}
	if c.Root != c.ID {
		return "", ErrAgySubagent
	}
	return filepath.Dir(brain), nil
}

type agyProcess struct {
	exe, cwd, id, dataDir  string
	t3, headless, launched bool
	hookStatus             string
	opened, nextProbe      time.Time
	probeFailed            bool
	offset                 int64
	rowStatus, human       string
}

// isAgy also accepts the name that T3 Code and the ACP registry give their own copy, which only runs as an ACP server.
func isAgy(exe string, args []string) bool {
	name := filepath.Base(exe)
	return filepath.IsAbs(exe) && (name == "agy" || name == "antigravity" && slices.Contains(args, "acp"))
}

// agyFlags reads how agy was started: by T3 Code for a thread, or by a program that writes its prompts.
func agyFlags(args []string) (bool, bool) {
	t3 := slices.Contains(args, "--app-data-dir="+agyT3DataDir)
	if i := slices.Index(args, "--app-data-dir"); i >= 0 && i+1 < len(args) {
		t3 = t3 || args[i+1] == agyT3DataDir
	}
	headless := slices.ContainsFunc(args, func(arg string) bool {
		name, _, _ := strings.Cut(arg, "=")
		return slices.Contains([]string{"acp", "-p", "--print", "--prompt", "--input-format"}, name)
	})
	return t3 && slices.Contains(args, "acp"), headless
}

// agyAt returns the agy process with this identity, or nil when the pid runs something else. The caller holds agyMu.
func (r *Registry) agyAt(key Key) *agyProcess {
	p := r.agy[key]
	if p == nil {
		exe, args, err := r.command(key.PID)
		if err != nil || !isAgy(exe, args) {
			return nil
		}
		p = &agyProcess{exe: exe, opened: time.Now().Truncate(time.Second)}
		p.t3, p.headless = agyFlags(args)
		r.agy[key] = p
	}
	return p
}

// probeAgy looks up what only the process's open files show. It runs without agyMu, which every session's lookup takes.
func (r *Registry) probeAgy(ctx context.Context, key Key) {
	r.agyMu.Lock()
	p := r.agyAt(key)
	// Only T3 Code threads run without the hooks that name the conversation, so their open database names it.
	due := p != nil && (p.cwd == "" || p.t3 && p.id == "") && !time.Now().Before(p.nextProbe)
	if due {
		p.nextProbe = time.Now().Add(codexRecheck)
	}
	r.agyMu.Unlock()
	if !due {
		return
	}
	files, err := processFiles(ctx, key.PID, nil)
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	if err != nil {
		p.nextProbe = time.Now().Add(agyProbeRetry)
		if !p.probeFailed && ctx.Err() == nil {
			slog.Warn("open files of an agy process not read", "tool", lsofCommand, "pid", key.PID, "error", err)
		}
		p.probeFailed = true
		return
	}
	if p.cwd == "" {
		p.cwd = files.cwd
	}
	if p.t3 && p.id == "" && len(files.agy) == 1 {
		p.id, p.dataDir = files.agy[0].id, files.agy[0].dataDir
	}
}

// agySession returns an agy process as a session. SessionID stays empty until agy names its conversation.
func (r *Registry) agySession(ctx context.Context, key Key) (Session, bool) {
	r.probeAgy(ctx, key)
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	p := r.agyAt(key)
	if p == nil {
		return Session{}, false
	}
	return p.session(key), true
}

func (p *agyProcess) session(key Key) Session {
	p.readTranscript()
	s := Session{
		Key: key, Agy: true, AgyExe: p.exe, AgyData: p.dataDir, SessionID: p.id, CWD: p.cwd, Project: project(p.cwd), HumanTurn: p.human,
		Entrypoint: AgyEntrypoint, NameSource: "derived", StartedAt: p.opened.UnixMilli(), Status: p.rowStatus,
	}
	if p.t3 {
		s.Entrypoint = T3Entrypoint
	}
	if p.hookStatus != "" {
		s.Status = p.hookStatus
	}
	s.Name = agyTitle(p.dataDir, p.id)
	if s.Name == "" {
		s.Name = strings.TrimSuffix(filepath.Base(s.CWD)+"-"+p.id[max(0, len(p.id)-8):], "-")
	}
	return s
}

func agyTitle(dataDir, id string) string {
	if id == "" || dataDir == "" {
		return ""
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return ""
	}
	defer root.Close()
	raw, err := root.ReadFile(filepath.Join("annotations", id+".pbtxt"))
	if err != nil {
		return ""
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), "title:"); ok {
			quoted, e := strconv.QuotedPrefix(strings.TrimSpace(value))
			if title, unquoteErr := strconv.Unquote(quoted); e == nil && unquoteErr == nil {
				return title
			}
		}
	}
	return ""
}

func (p *agyProcess) adopt(id, dataDir string) {
	if p.id != id || p.dataDir != dataDir {
		p.id, p.dataDir, p.offset, p.rowStatus, p.human, p.hookStatus = id, dataDir, 0, "", "", ""
	}
}

// AgyHook records the conversation whose turn runs in the agy process.
func (r *Registry) AgyHook(key Key, c AgyConversation, status contract.PeerStatus) (Session, error) {
	dataDir, err := c.dataDir()
	if err != nil {
		return Session{}, err
	}
	if agyShared(dataDir, key.PID) {
		return Session{}, errAgyShared
	}
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	p := r.agyAt(key)
	if p == nil {
		return Session{}, os.ErrNotExist
	}
	if p.launched && p.id != c.ID {
		return Session{}, errAgyLayout
	}
	p.adopt(c.ID, dataDir)
	p.hookStatus = string(status)
	if filepath.IsAbs(c.CWD) {
		p.cwd = c.CWD
	}
	return p.session(key), nil
}

// SetAgyStatus changes the status unless a newer hook named another conversation.
func (r *Registry) SetAgyStatus(key Key, id string, status contract.PeerStatus) {
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	if p := r.agy[key]; p != nil && p.id == id {
		p.hookStatus = string(status)
	}
}

// AgyCall checks the conversation of a tool call. A T3 Code thread has no hooks, so there the call also names it.
func (r *Registry) AgyCall(key Key, c AgyConversation) (Session, error) {
	dataDir, err := c.dataDir()
	if err != nil {
		return Session{}, err
	}
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	p := r.agyAt(key)
	switch {
	case p == nil:
		err = os.ErrNotExist
	case p.launched:
		if _, start, e := r.lookup(key.PID); e != nil || start != key.ProcStart || p.id != c.ID {
			return Session{}, os.ErrNotExist
		}
	case p.t3:
		p.adopt(c.ID, dataDir)
	case agyShared(dataDir, key.PID):
		err = errAgyShared
	case p.id == "":
		err = errors.New("amesh has not seen a hook from this agy session. Add the amesh hooks to agy's hooks.json")
	case p.id != c.ID:
		err = errors.New("another conversation is active in this agy process")
	}
	if err != nil {
		return Session{}, err
	}
	return p.session(key), nil
}

// TrackAgy binds the daemon's own child even when its configured executable has a different name.
func (r *Registry) TrackAgy(key Key, id, cwd string) {
	if _, start, err := r.lookup(key.PID); err != nil || start != key.ProcStart {
		return
	}
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	r.agy[key] = &agyProcess{id: id, cwd: cwd, launched: true, headless: true, opened: time.Now()}
}

// AdoptAgy restores a conversation that a previous daemon learned from the hooks of a process that still runs.
func (r *Registry) AdoptAgy(key Key, id, dataDir, cwd string) {
	if _, start, err := r.lookup(key.PID); err != nil || start != key.ProcStart {
		return
	}
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	if p := r.agyAt(key); p != nil {
		p.adopt(id, dataDir)
		p.cwd = cwd
	}
}

func (r *Registry) agySessions(ctx context.Context) []Session {
	r.agyMu.Lock()
	keys := make([]Key, 0, len(r.agy))
	for key := range r.agy {
		_, start, err := r.lookup(key.PID)
		if errors.Is(err, os.ErrNotExist) || err == nil && start != key.ProcStart {
			delete(r.agy, key)
			continue
		}
		keys = append(keys, key)
	}
	r.agyMu.Unlock()
	var out []Session
	for _, key := range keys {
		if s, ok := r.agySession(ctx, key); ok && s.CWD != "" && (s.SessionID != "" || s.Entrypoint == T3Entrypoint) {
			out = append(out, s)
		}
	}
	return out
}

type agyServer struct {
	PID   int    `json:"pid"`
	Port  int    `json:"httpPort"`
	Token string `json:"csrfToken"`

	written time.Time
}

func readAgyServer(root *os.Root, name string) (agyServer, error) {
	var server agyServer
	info, err := root.Lstat(name)
	if err != nil {
		return server, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return server, fmt.Errorf("agy server file %s is not private to its owner", name)
	}
	raw, err := root.ReadFile(name)
	if err != nil {
		return server, err
	}
	// The decoder's own error could quote part of the token.
	if json.Unmarshal(raw, &server) != nil {
		return agyServer{}, fmt.Errorf("agy server file %s is not valid JSON", name)
	}
	server.written = info.ModTime()
	return server, nil
}

func agyShared(dataDir string, pid int) bool {
	root, err := os.OpenRoot(filepath.Join(dataDir, "daemon"))
	if err != nil {
		return false
	}
	defer root.Close()
	server, err := readAgyServer(root, "cli-server.json")
	return err == nil && server.PID == pid
}

// AgyServer returns the address and token of the server inside the session's own process.
// Another process would load a second copy of the conversation and run it there, so no other server may be used,
// and neither may this one once its terminal has opened another conversation.
func AgyServer(ctx context.Context, s Session) (string, string, error) {
	files, err := processFiles(ctx, s.PID, nil)
	if err != nil {
		return "", "", fmt.Errorf("open files of the agy process: %w", err)
	}
	if len(files.presence) > 0 && !slices.Contains(files.presence, s.SessionID) {
		return "", "", errors.New("the agy terminal has another conversation open")
	}
	root, err := os.OpenRoot(filepath.Join(s.AgyData, "daemon"))
	if err != nil {
		return "", "", err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return "", "", err
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return "", "", err
	}
	// A crashed process can leave its file behind for a later process with the same pid.
	var own agyServer
	for _, name := range names {
		if !strings.HasPrefix(name, "cli_") || !strings.HasSuffix(name, ".json") {
			continue
		}
		server, e := readAgyServer(root, name)
		if e == nil && server.PID == s.PID && server.Port > 0 && server.Token != "" {
			if server.written.After(own.written) {
				own = server
			}
			continue
		}
		if !errors.Is(e, os.ErrNotExist) {
			err = errors.Join(err, e)
		}
	}
	if own.Token == "" {
		return "", "", errors.Join(errors.New("no local server file for this agy process"), err)
	}
	return "localhost:" + strconv.Itoa(own.Port), own.Token, nil
}

type agyRow struct {
	Step    int             `json:"step_index"`
	Source  string          `json:"source"`
	Type    string          `json:"type"`
	Created time.Time       `json:"created_at"`
	Content string          `json:"content"`
	Tools   json.RawMessage `json:"tool_calls"`
}

// readTranscript takes new rows for the latest human turn and, until a hook reports it, the status.
func (p *agyProcess) readTranscript() {
	if p.id == "" || p.dataDir == "" {
		return
	}
	root, err := os.OpenRoot(filepath.Join(p.dataDir, "brain", p.id))
	if err != nil {
		return
	}
	defer root.Close()
	f, err := root.Open(filepath.Join(".system_generated", "logs", "transcript.jsonl"))
	if err != nil {
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return
	}
	if info.Size() < p.offset {
		p.offset = 0
	}
	if _, err = f.Seek(p.offset, io.SeekStart); err != nil {
		return
	}
	reader := bufio.NewReader(f)
	for {
		line, e := reader.ReadBytes('\n')
		if e != nil {
			return
		}
		p.offset += int64(len(line))
		var row agyRow
		if json.Unmarshal(line, &row) == nil {
			p.readRow(row)
		}
	}
}

func (p *agyProcess) readRow(row agyRow) {
	p.rowStatus = "busy"
	if row.Type == "PLANNER_RESPONSE" && (len(row.Tools) == 0 || string(row.Tools) == "null" || string(row.Tools) == "[]") {
		p.rowStatus = "idle"
	}
	// Prompts from before this daemon saw the process are history. A program writes a headless agy's prompts, except T3 Code's user.
	if row.Source != "USER_EXPLICIT" || row.Type != "USER_INPUT" || row.Created.Before(p.opened) || p.headless && !p.t3 {
		return
	}
	prompt := strings.TrimPrefix(row.Content, "<USER_REQUEST>\n")
	if T3SenderNoted(prompt) || !HumanPrompt(prompt) {
		return
	}
	p.human = max(p.human, fmt.Sprintf("%s/%09d", row.Created.UTC().Format(time.RFC3339), row.Step))
}

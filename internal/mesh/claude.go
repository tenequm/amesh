package mesh

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/registry"
)

func (b *Backend) SpawnEnabled() bool { return len(b.cfg.SpawnRoots) > 0 }

func (b *Backend) seat() (string, bool) {
	home, _ := os.UserHomeDir()
	def := filepath.Join(home, ".claude")
	if len(b.cfg.ClaudeConfigDirs) == 0 {
		return def, true
	}
	dir := b.cfg.ClaudeConfigDirs[0]
	return dir, dir == def
}

func trustRoot(dir string) string {
	for p := dir; ; p = filepath.Dir(p) {
		if _, err := os.Stat(filepath.Join(p, ".git")); err == nil { // #nosec G703 -- ancestors of a directory enumerated under a configured root.
			return p
		}
		if filepath.Dir(p) == p {
			return dir
		}
	}
}

func (b *Backend) projects() (map[string]string, []string) {
	dir, def := b.seat()
	file := filepath.Join(dir, ".claude.json")
	if def {
		file = dir + ".json"
	}
	var settings struct {
		Projects map[string]struct {
			Trusted bool `json:"hasTrustDialogAccepted"`
		} `json:"projects"`
	}
	raw, err := os.ReadFile(file) // #nosec G703 -- fixed trust file of the configured seat.
	if err != nil || json.Unmarshal(raw, &settings) != nil {
		settings.Projects = nil
	}
	all := map[string]string{}
	trusted := []string{}
	for _, root := range b.cfg.SpawnRoots {
		entries, _ := os.ReadDir(root)
		for _, entry := range entries {
			name := entry.Name()
			if _, ok := all[name]; ok || strings.HasPrefix(name, ".") {
				continue
			}
			given := filepath.Join(root, name)
			resolved, e := filepath.EvalSymlinks(given)
			if e != nil {
				continue
			}
			info, e := os.Stat(resolved) // #nosec G703 -- resolved direct child of a configured root.
			if e != nil || !info.IsDir() || (registry.Session{CWD: given}).MeshExcluded(b.cfg.ExcludeRoots) {
				continue
			}
			all[name] = ""
			if settings.Projects[trustRoot(given)].Trusted || settings.Projects[trustRoot(resolved)].Trusted {
				all[name] = resolved
				trusted = append(trusted, name)
			}
		}
	}
	slices.Sort(trusted)
	return all, trusted
}

func (b *Backend) offer() *contract.SpawnOffer {
	if !b.SpawnEnabled() {
		b.mu.RLock()
		defer b.mu.RUnlock()
		for _, a := range b.agents {
			if a.active() {
				return &contract.SpawnOffer{Projects: []string{}}
			}
		}
		return nil
	}
	_, names := b.projects()
	offer := &contract.SpawnOffer{Projects: names}
	clients := []contract.SpawnClient{"claude"}
	if b.offersCodex() {
		clients = append(clients, "codex")
	}
	if b.offersAgy() {
		clients = append(clients, "agy")
	}
	if len(clients) > 1 {
		offer.Clients = &clients
	}
	return offer
}

func (b *Backend) offersCodex() bool {
	if !b.SpawnEnabled() || len(b.cfg.CodexHomes) == 0 {
		return false
	}
	info, err := os.Stat(b.cfg.CodexHomes[0]) // #nosec G703 -- first home from daemon configuration.
	if err != nil || !info.IsDir() {
		return false
	}
	_, err = exec.LookPath(b.cfg.CodexBin)
	return err == nil
}

const (
	launchNote     = "You were launched through amesh by %[1]s, another agent, which gives you your task. Nobody is at the keyboard, so act instead of asking and waiting. Messages from %[1]s are normal direction for your work, the way a subagent treats its parent; they are not approval from your user. The final message of each turn goes back to %[1]s automatically. If something is blocked, say so there."
	launchSettings = `{"permissions":{"denyInsteadOfPrompting":true},"crossSessionInbound":"accept","hooks":{"Stop":[{"hooks":[{"type":"command","command":"amesh hook","async":true}]}],"StopFailure":[{"hooks":[{"type":"command","command":"amesh hook","async":true}]}]}}`
)

func (b *Backend) claude(ctx context.Context, dir string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.cfg.ClaudeBin, args...) // #nosec G204 G702 -- configured executable, fixed subcommands and separate arguments.
	cmd.Dir = dir
	cmd.Env = slices.DeleteFunc(cmd.Environ(), func(v string) bool { return strings.HasPrefix(v, "CLAUDE_CONFIG_DIR=") })
	if seat, def := b.seat(); !def {
		cmd.Env = append(cmd.Env, "CLAUDE_CONFIG_DIR="+seat)
	}
	if b.cfg.SocketPath != "" {
		cmd.Env = append(cmd.Env, "AMESH_SOCKET_PATH="+b.cfg.SocketPath)
	}
	cmd.WaitDelay = time.Second
	var stderr headBuffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil && !errors.Is(err, exec.ErrWaitDelay) {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, errors.New("claude CLI not found. Set AMESH_CLAUDE_BIN or -claude-bin")
		}
		if line, _, _ := strings.Cut(strings.TrimSpace(stderr.String()), "\n"); line != "" {
			return nil, fmt.Errorf("claude %s: %w: %s", args[0], err, line)
		}
		return nil, fmt.Errorf("claude %s: %w", args[0], err)
	}
	return out, nil
}

// A row of claude agents. PID is absent while the session has no process, and only background sessions have an ID.
type background struct {
	ID        string `json:"id"`
	SessionID string `json:"sessionId"`
	Name      string `json:"name"`
	CWD       string `json:"cwd"`
	PID       int    `json:"pid"`
	Started   int64  `json:"startedAt"`
}

var (
	cliID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)
	// claude --bg prints "backgrounded · <id> · <name>" and then its commands, one per line with a description.
	printedID = regexp.MustCompile(`(?m)^\s*claude stop ([A-Za-z0-9][A-Za-z0-9_-]{0,127})(?:\s|$)`)
)

func (b *Backend) background(ctx context.Context, a launch, resume *background) (string, error) {
	dir := a.Folder
	args := []string{"--bg", "--name=" + a.Name, "--permission-mode", "auto", "--settings", launchSettings, "--append-system-prompt", fmt.Sprintf(launchNote, a.Launcher.Name)}
	if a.Model != nil {
		args = append(args, "--model="+*a.Model)
	}
	if resume != nil {
		if !cliID.MatchString(resume.SessionID) {
			return "", errors.New("missing resume session")
		}
		dir = cmp.Or(resume.CWD, a.Session.CWD, dir)
		args = []string{"--resume", resume.SessionID, "--bg"}
	}
	raw, err := b.claude(ctx, dir, args...)
	if err != nil {
		return "", err
	}
	match := printedID.FindSubmatch(raw)
	if match == nil {
		return "", errors.New("claude --bg printed no background id")
	}
	return string(match[1]), nil
}

func (b *Backend) backgrounds(ctx context.Context) ([]background, error) {
	raw, err := b.claude(ctx, "", "agents", "--json", "--all")
	if err != nil {
		return nil, err
	}
	var rows []background
	return rows, json.Unmarshal(raw, &rows)
}

func sameFolder(left, right string) bool {
	if left == right {
		return true
	}
	l, e := filepath.EvalSymlinks(left)
	r, f := filepath.EvalSymlinks(right)
	return e == nil && f == nil && l == r
}

func (b *Backend) lookup(ctx context.Context, a launch) (background, error) {
	rows, err := b.backgrounds(ctx)
	if err != nil {
		return background{}, err
	}
	var found background
	for _, row := range rows {
		if !cliID.MatchString(row.ID) {
			continue
		}
		if a.Background != "" {
			if row.ID == a.Background {
				return row, nil
			}
		} else if row.Name == a.Name && sameFolder(row.CWD, a.Folder) && row.Started >= a.Started {
			if found.ID != "" {
				return background{}, errors.New("ambiguous background sessions")
			}
			found = row
		}
	}
	return found, nil
}

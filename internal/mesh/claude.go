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
			if _, ok := all[name]; ok || name == ".git" {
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
	return &contract.SpawnOffer{Projects: names}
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
		line, _, _ := strings.Cut(strings.TrimSpace(stderr.String()), "\n")
		return nil, fmt.Errorf("claude %s: %w: %s", args[0], err, line)
	}
	return out, nil
}

type background struct {
	ID        string          `json:"id"`
	SessionID string          `json:"sessionId"`
	Name      string          `json:"name"`
	CWD       string          `json:"cwd"`
	Status    string          `json:"status"`
	PID       int             `json:"pid"`
	Started   json.RawMessage `json:"startedAt"`
}

func (a background) startedAt() int64 {
	var ms int64
	if json.Unmarshal(a.Started, &ms) == nil {
		return ms
	}
	var stamp time.Time
	if json.Unmarshal(a.Started, &stamp) == nil {
		return stamp.UnixMilli()
	}
	return 0
}

var (
	cliID     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)
	printedID = regexp.MustCompile(`(?im)(?:\b(?:agent|background|session)(?: id)?[ :]+|claude (?:attach|logs|stop) +)([a-z0-9_-]+)[ \t]*$`)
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
	id := strings.TrimSpace(string(raw))
	if !cliID.MatchString(id) {
		if match := printedID.FindStringSubmatch(id); match != nil && cliID.MatchString(match[1]) {
			return match[1], nil
		}
		return "", errors.New("missing background id")
	}
	return id, nil
}

func (b *Backend) backgrounds(ctx context.Context) ([]background, error) {
	raw, err := b.claude(ctx, "", "agents", "--json", "--all")
	if err != nil {
		return nil, err
	}
	var rows []background
	if err = json.Unmarshal(raw, &rows); err != nil {
		var result struct {
			Agents []background `json:"agents"`
		}
		if json.Unmarshal(raw, &result) != nil || result.Agents == nil {
			return nil, err
		}
		rows = result.Agents
	}
	return rows, nil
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
		} else if row.Name == a.Name && sameFolder(row.CWD, a.Folder) && row.startedAt() >= a.Started {
			if found.ID != "" {
				return background{}, errors.New("ambiguous background sessions")
			}
			found = row
		}
	}
	return found, nil
}

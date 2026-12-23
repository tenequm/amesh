package config

import (
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

type Config struct {
	SpawnRoots       []string
	SpawnMax         int
	ClaudeBin        string
	AgyBin           string
	StateDir         string
	SocketPath       string
	ClaudeConfigDirs []string
	CodexHomes       []string
	CodexBin         string
	T3Bin            string
	T3Home           string
	ExcludeRoots     []string
	MachineName      string
	HubURL           string
}

type Flags struct {
	spawnRoots, spawnMax, claudeBin, agyBin                                         string
	codexHomes                                                                      *string
	stateDir, socketPath, configDirs, exclude, machineName, hubURL, codexBin, t3Bin string
}

func Bind(fs *flag.FlagSet) *Flags {
	f := new(Flags)
	bind := func(target *string, name, env, fallback, usage string) {
		value, ok := os.LookupEnv(env)
		if !ok {
			value = fallback
		}
		fs.StringVar(target, name, value, usage)
		fs.Lookup(name).DefValue = fallback // Keep environment values out of help and flag errors.
	}
	bind(&f.stateDir, "state-dir", "AMESH_STATE_DIR", "~/.local/state/amesh", "daemon state directory")
	bind(&f.socketPath, "socket-path", "AMESH_SOCKET_PATH", "", "Unix socket (default: amesh.sock in state directory)")
	bind(&f.configDirs, "claude-config-dirs", "AMESH_CLAUDE_CONFIG_DIRS", "~/.claude", "colon-separated Claude config directories")
	if homes, ok := os.LookupEnv("AMESH_CODEX_HOMES"); ok {
		f.codexHomes = &homes
	}
	fs.Func("codex-homes", "colon-separated Codex homes (default: CODEX_HOME or ~/.codex)", func(homes string) error {
		f.codexHomes = &homes
		return nil
	})
	bind(&f.codexBin, "codex-bin", "AMESH_CODEX_BIN", "codex", "Codex CLI for queued delivery and launched agents: a command name looked up in PATH, or an absolute or ~/ path")
	bind(&f.spawnRoots, "spawn-roots", "AMESH_SPAWN_ROOTS", "", "colon-separated project roots for launched agents (empty disables launching)")
	bind(&f.spawnMax, "spawn-max", "AMESH_SPAWN_MAX", "5", "maximum running agents")
	bind(&f.agyBin, "agy-bin", "AMESH_AGY_BIN", "agy", "Antigravity CLI for launched agents")
	bind(&f.claudeBin, "claude-bin", "AMESH_CLAUDE_BIN", "claude", "Claude Code CLI for launched agents")
	bind(&f.t3Bin, "t3-bin", "AMESH_T3_BIN", "t3", "T3 Code CLI for idle thread delivery: a command name looked up in PATH, or an absolute or ~/ path")
	bind(&f.exclude, "exclude", "AMESH_EXCLUDE", "", "colon-separated mesh exclusion roots (empty for none)")
	bind(&f.machineName, "machine-name", "AMESH_MACHINE_NAME", "", "enrolled machine name")
	bind(&f.hubURL, "hub-url", "AMESH_HUB_URL", "", "hub API base including /peer (empty: same-machine peers only)")
	return f
}

func absolute(s string) (string, error) {
	if s == "~" || strings.HasPrefix(s, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		s = filepath.Join(home, strings.TrimPrefix(strings.TrimPrefix(s, "~"), "/"))
	}
	if !filepath.IsAbs(s) || strings.ContainsRune(s, 0) {
		return "", errors.New("expected an absolute path or ~/ path")
	}
	return filepath.Clean(s), nil
}

func paths(s string) ([]string, error) {
	values := filepath.SplitList(s)
	if len(values) == 0 {
		return nil, errors.New("empty directory list")
	}
	for i, value := range values {
		p, err := absolute(value)
		if err != nil {
			return nil, err
		}
		values[i] = p
	}
	return values, nil
}

func (f *Flags) SocketPath() (string, error) {
	if f.socketPath != "" {
		return absolute(f.socketPath)
	}
	dir, err := absolute(f.stateDir)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "amesh.sock"), nil
}

var machineName = regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,15}$")

func (f *Flags) Resolve() (Config, error) {
	c := Config{MachineName: f.machineName, HubURL: f.hubURL}
	var err error
	if c.StateDir, err = absolute(f.stateDir); err != nil {
		return Config{}, fmt.Errorf("state-dir: %w", err)
	}
	if c.SocketPath, err = f.SocketPath(); err != nil {
		return Config{}, fmt.Errorf("socket-path: %w", err)
	}
	if c.ClaudeConfigDirs, err = paths(f.configDirs); err != nil {
		return Config{}, fmt.Errorf("claude-config-dirs: %w", err)
	}
	if f.codexHomes != nil {
		c.CodexHomes, err = paths(*f.codexHomes)
	} else {
		home := os.Getenv("CODEX_HOME")
		if !filepath.IsAbs(home) {
			home = "~/.codex"
		}
		home, err = absolute(home)
		c.CodexHomes = []string{home}
	}
	if err != nil {
		return Config{}, fmt.Errorf("codex-homes: %w", err)
	}
	if c.CodexBin, err = command(f.codexBin); err != nil {
		return Config{}, fmt.Errorf("codex-bin: %w", err)
	}
	if c.T3Bin, err = command(f.t3Bin); err != nil {
		return Config{}, fmt.Errorf("t3-bin: %w", err)
	}
	// The t3 CLI reads the same variable, so both use one data directory.
	if c.T3Home, err = absolute(strings.TrimSpace(os.Getenv("T3CODE_HOME"))); err != nil {
		if c.T3Home, err = absolute("~/.t3"); err != nil {
			return Config{}, fmt.Errorf("t3 home: %w", err)
		}
	}
	if c.AgyBin, err = command(f.agyBin); err != nil {
		return Config{}, fmt.Errorf("agy-bin: %w", err)
	}
	if c.ClaudeBin, err = command(f.claudeBin); err != nil {
		return Config{}, fmt.Errorf("claude-bin: %w", err)
	}
	if c.SpawnMax, err = strconv.Atoi(f.spawnMax); err != nil || c.SpawnMax < 1 {
		return Config{}, errors.New("spawn-max must be a positive integer")
	}
	if f.spawnRoots != "" {
		if c.SpawnRoots, err = paths(f.spawnRoots); err != nil {
			return Config{}, fmt.Errorf("spawn-roots: %w", err)
		}
	}
	if f.exclude != "" {
		if c.ExcludeRoots, err = paths(f.exclude); err != nil {
			return Config{}, fmt.Errorf("exclude: %w", err)
		}
	}
	if c.MachineName != "" && !machineName.MatchString(c.MachineName) {
		return Config{}, errors.New("invalid machine-name")
	}
	if c.HubURL == "" {
		return c, nil
	}
	u, err := url.Parse(c.HubURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return Config{}, errors.New("hub-url must be an HTTP(S) base URL without credentials, query or fragment")
	}
	c.HubURL = strings.TrimRight(c.HubURL, "/")
	return c, nil
}

func command(s string) (string, error) {
	if s == "" {
		return "", errors.New("empty command")
	}
	if strings.HasPrefix(s, "~") || strings.ContainsRune(s, '/') {
		return absolute(s)
	}
	return s, nil
}

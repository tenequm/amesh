package mesh

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/tenequm/amesh/internal/codex"
	"github.com/tenequm/amesh/internal/config"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/mcpserver"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
	"github.com/tenequm/amesh/internal/state"
)

var _ mcpserver.SpawnBackend = (*Backend)(nil)

type Backend struct {
	agents    map[string]launch
	recovered map[string]bool
	settled   map[string]time.Time
	// away holds when the launcher of an agent with an unsent answer was first missing.
	away      map[string]time.Time
	jobs      map[string]bool
	launching sync.Mutex
	asks      map[string]asking
	waiting   map[string]chan contract.AgentResult

	threads          map[string]threadDelivery
	trackAgy         func(registry.Key, string, string)
	agyWakes         map[string]agyWake
	delivering       map[string]bool
	wakes            sync.WaitGroup
	turns            map[string]countedTurn // outlives membership, so a session that rejoins cannot count an old prompt again
	links            map[string]replyLink
	ctx              context.Context
	socketDir        string
	endpointMu       sync.Mutex
	endpoints        map[string]endpoint
	logMu            sync.Mutex
	resumeRewrites   func(string)
	log              string
	ack              func(context.Context, int64) error
	cfg              config.Config
	sessions         sessionRegistry
	relays           *relay.Manager
	client           *hub.Client
	store            *state.Store
	mu               sync.RWMutex
	members          map[string]member
	localHops        map[[2]string]int64 // same-machine sends per session pair since either side's last human turn
	wake             chan struct{}
	peers            []contract.Peer
	synchronized     bool
	directoryVersion uint64
	offlineSince     time.Time
	presence         sync.Mutex
	lastHeartbeat    time.Time
	presenceLog      string
	heartbeatDue     bool
}

type countedTurn struct{ local, reported string }

type sessionRegistry interface {
	SelfCheck(context.Context) error
	AdoptAgy(key registry.Key, id, dataDir, cwd string)
	Snapshot(context.Context) (registry.Listing, error)
	Resolve(context.Context, int) (registry.Session, error)
}

var _ mcpserver.MeshBackend = (*Backend)(nil)

func New(cfg config.Config, sessions *registry.Registry, relays *relay.Manager, client *hub.Client) *Backend {
	apps := make(map[string]threadDelivery, len(cfg.CodexHomes))
	for _, home := range cfg.CodexHomes {
		apps[home] = codex.New(home, cfg.CodexBin)
	}
	b := &Backend{
		agents: map[string]launch{}, jobs: map[string]bool{}, recovered: map[string]bool{}, settled: map[string]time.Time{}, away: map[string]time.Time{}, asks: map[string]asking{}, waiting: map[string]chan contract.AgentResult{},
		threads: apps, agyWakes: map[string]agyWake{}, delivering: map[string]bool{}, turns: map[string]countedTurn{}, links: map[string]replyLink{},
		endpoints: make(map[string]endpoint), ack: client.Ack, cfg: cfg, sessions: sessions, relays: relays, client: client,
		members: make(map[string]member), localHops: make(map[[2]string]int64), wake: make(chan struct{}, 1),
	}
	if sessions != nil {
		b.trackAgy = sessions.TrackAgy
		sessions.CodexStatus = func(home, thread string) string {
			if app := apps[home]; app != nil {
				return app.Status(thread)
			}
			return ""
		}
		sessions.CodexResume = func(t3 string) (string, string) {
			m, ok := b.member((registry.Session{T3ThreadID: t3}).MeshKey())
			if ok && m.session.Codex && m.session.T3ThreadID == t3 {
				return m.session.ConfigDir, m.session.SessionID
			}
			return "", ""
		}
		sessions.CodexComplete = b.completedThread
		sessions.CodexManaged = b.managedLaunch
		sessions.CodexLaunch = b.codexCaller
	}
	return b
}

func (b *Backend) HumanTurn(ctx context.Context, s registry.Session) error {
	s = b.boundSession(s)
	key := s.MeshKey()
	if s.Threaded() && !b.newHumanTurn(key, s.HumanTurn) {
		return nil
	}
	find := b.liveSession
	if s.Agy || s.Codex && s.T3ThreadID != "" {
		// T3 threads without native sockets are excluded by liveSession.
		find = b.targetSession
	}
	current, live, err := find(ctx, key)
	if err != nil || !live || current.SessionID != s.SessionID {
		return err
	}
	b.mu.Lock()
	// A turn is reported again until the hub accepts it, but clears the local count only once.
	if turn := b.turns[key]; !s.Threaded() || s.HumanTurn > turn.local {
		b.forgetLocalHops(key)
		if s.Threaded() {
			turn.local = s.HumanTurn
			b.turns[key] = turn
		}
	}
	b.mu.Unlock()
	if a, ok := b.agent(key); ok && !a.threaded() {
		if err = b.update(a.ID, func(v *launch) { v.Turn = true; v.Notice = false }); err != nil {
			return err
		}
	}
	if _, halt := b.client.Connection(); !errors.Is(halt, hub.ErrNoHub) {
		req := contract.HumanTurnRequest{At: time.Now().UnixMilli(), Source: "prompt"}
		_, err = b.client.HumanTurn(ctx, key, req)
		if unknownSession(err) {
			if err = b.reregister(ctx, key); err == nil {
				_, err = b.client.HumanTurn(ctx, key, req)
			}
		}
		if err != nil {
			return err
		}
	}
	if s.Threaded() {
		b.mu.Lock()
		if turn := b.turns[key]; s.HumanTurn > turn.reported {
			turn.reported = s.HumanTurn
			b.turns[key] = turn
		}
		b.mu.Unlock()
	}
	return nil
}

// newHumanTurn compares turn IDs as strings: a Codex UUIDv7, or the time and step of an agy prompt.
func (b *Backend) newHumanTurn(key, turn string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return turn != "" && turn > b.turns[key].reported
}

// forgetMember drops what belongs to an ended member. The caller holds b.mu.
func (b *Backend) forgetMember(key string, s registry.Session) {
	delete(b.members, key)
	delete(b.agyWakes, key)
	// An agent can end and resume an agy conversation, so only a human turn clears its count.
	if !s.Agy || s.T3ThreadID != "" {
		b.forgetLocalHops(key)
	}
}

// forgetLocalHops clears every same-machine pair count that includes key. The caller holds b.mu.
func (b *Backend) forgetLocalHops(key string) {
	maps.DeleteFunc(b.localHops, func(pair [2]string, _ int64) bool { return slices.Contains(pair[:], key) })
}

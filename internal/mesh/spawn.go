package mesh

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/envelope"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/registry"
)

func unsupportedHub(client string) string {
	if client == "agy" {
		return "The hub does not support launching Antigravity agents."
	}
	return "The hub does not support launching Codex agents."
}

type asking struct {
	Client  string `json:"client,omitzero"`
	ID      string `json:"id"`
	At      int64  `json:"at"`
	Session string `json:"session,omitzero"`
	Machine string `json:"machine,omitzero"`
	Name    string `json:"name,omitzero"`
	Address string `json:"address,omitzero"`
}

func (b *Backend) reportAgent(ctx context.Context, log string, result contract.AgentResult) (bool, error) {
	raw, err := json.Marshal(contract.AgentReport{ID: result.ID, Kind: "agent", State: string(result.State), At: time.Now().UnixMilli(), Reason: result.Reason, Message: result.Message, Known: append([]string{}, result.Known...), Kept: result.Kept})
	if err != nil {
		return false, err
	}
	if b.replacedLog(log) {
		return false, nil
	}
	resp, err := b.client.Report(ctx, log, contract.ReportsRequest{Reports: []contract.Report{raw}})
	if err != nil {
		return false, err
	}
	if len(resp.Results) != 1 || resp.Results[0].ID != result.ID {
		return false, errors.New("invalid agent report response")
	}
	return resp.Results[0].Applied, nil
}

// replacedLog reports whether the hub no longer knows what this log named, so nothing about it can be reported.
func (b *Backend) replacedLog(log string) bool {
	conn, _ := b.client.Connection()
	return conn.Log != "" && conn.Log != log
}

func (b *Backend) take(ctx context.Context, log string, spawn contract.SpawnEvent, stop contract.StopEvent) error {
	id := cmp.Or(spawn.ID, stop.ID)
	a := b.record(id)
	if a.State == "failed" {
		return b.finish(ctx, log, a.Result)
	}
	if stop.ID != "" {
		if closed, ok := b.agent(stop.Session); ok && closed.State == "closed" && closed.CloseID == id {
			return b.finish(ctx, log, closed.Result)
		}
	}
	started := time.Now().UnixMilli()
	applied, err := b.reportAgent(ctx, log, contract.AgentResult{ID: id, State: "starting"})
	if err != nil || !applied {
		return err
	}
	if stop.ID != "" {
		return b.acceptStop(ctx, stop.Session, id, log)
	}
	return b.acceptLaunch(spawn, log, "", "", started)
}

func (b *Backend) finish(ctx context.Context, log string, r contract.AgentResult) error {
	if log != "" {
		_, err := b.reportAgent(ctx, log, r)
		return err
	}
	b.mu.RLock()
	q := b.asks[r.ID]
	b.mu.RUnlock()
	if q.ID == "" {
		return nil
	}
	return b.outcome(ctx, b.localConnection(), q.Session, r, 0)
}

// localConnection names a notice's source when no hub has given this machine an id or a log.
func (b *Backend) localConnection() contract.HelloResponse {
	conn, _ := b.client.Connection()
	conn.Machine.ID = cmp.Or(conn.Machine.ID, b.cfg.StateDir)
	conn.Log = cmp.Or(conn.Log, "local")
	return conn
}

func (b *Backend) outcome(ctx context.Context, conn contract.HelloResponse, key string, r contract.AgentResult, seq int64) error {
	b.mu.Lock()
	q := b.asks[r.ID]
	if ch := b.waiting[r.ID]; ch != nil {
		select {
		case ch <- r:
		default:
		}
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	if q.ID == "" {
		return nil // The tool call already answered with this outcome.
	}
	source := r.ID
	if seq != 0 {
		source = strconv.FormatInt(seq, 10)
	}
	var detail string
	switch {
	case r.State == "started":
		detail = value(r.Address) + " is up."
	case r.State == "stopped":
		detail = value(r.Address) + " is closed."
		if r.Kept != nil {
			detail += " Its worktree was kept at " + *r.Kept + "."
		}
	case r.Op == "stop":
		detail = "closing " + cmp.Or(q.Address, value(r.Address), "agent") + " failed: " + value(r.Message)
	default:
		detail = "launching " + q.Name + " on " + q.Machine + " failed: " + value(r.Message)
	}
	if !strings.HasSuffix(detail, ".") {
		detail += "."
	}
	if err := b.writeNotice(ctx, conn, notice{seq: seq, kind: "agent", cause: "agent", session: key, source: source, detail: detail}); err != nil {
		return err
	}
	if value(r.Reason) != "timed_out" {
		b.forgetAsk(r.ID)
	}
	return nil
}

func (b *Backend) forgetAsk(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.forgetAskLocked(id)
}

func (b *Backend) forgetAskLocked(id string) {
	delete(b.asks, id)
	_ = b.store.PutAgent("ask:"+id, nil)
}

func (b *Backend) agentEvent(ctx context.Context, conn contract.HelloResponse, e contract.AgentEvent) error {
	return b.outcome(ctx, conn, e.Session, contract.AgentResult{ID: e.ID, Op: contract.AgentResultOp(e.Op), State: e.State, Address: e.Address, Reason: e.Reason, Message: e.Message, Known: e.Known, Kept: e.Kept}, e.Seq)
}

func failed(message string) contract.AgentResult {
	return contract.AgentResult{State: "failed", Message: &message, Known: []string{}}
}

func (b *Backend) ask(ctx context.Context, q asking, local bool, request func(context.Context) (contract.AgentResponse, error)) contract.AgentResult {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	ch := make(chan contract.AgentResult, 1)
	q.At = time.Now().UnixMilli()
	b.mu.Lock()
	if err := b.store.PutAgent("ask:"+q.ID, q); err != nil {
		b.mu.Unlock()
		return failed("Could not save this request.")
	}
	b.asks[q.ID] = q
	b.waiting[q.ID] = ch
	b.mu.Unlock()
	var result contract.AgentResult
	possible := false
	registered := false
	for ctx.Err() == nil {
		conn, halt := b.client.Connection()
		if !local && (halt != nil || conn.Epoch == 0 || !slices.Contains(conn.Features, "spawn")) {
			if !possible {
				result = failed("The hub is unavailable or does not support launching agents.")
			}
			break
		}
		resp, err := request(ctx)
		if err == nil {
			possible = true
			if resp.Result.ID == q.ID && resp.Result.State != "" && resp.Result.State != "pending" {
				result = resp.Result
				break
			}
		} else if local {
			result = failed(err.Error())
			break
		} else if errors.Is(err, hub.ErrSpawnClients) {
			if !possible {
				result = failed(unsupportedHub(q.Client))
			}
			break
		} else if errors.Is(err, hub.ErrNoHello) {
			slog.Debug("launch not repeated yet", "id", q.ID, "error", err)
		} else if h, ok := errors.AsType[*hub.HTTPError](err); ok && h.Body.Error != "" && h.Status < 500 && h.Status != 408 && h.Status != 401 && h.Body.Error != "superseded" {
			if unknownSession(err) && !registered && b.reregister(ctx, q.Session) == nil {
				registered = true
				continue
			}
			result = failed(cmp.Or(h.Body.Message, h.Error()))
			if h.Body.Error == contract.ErrorCodeMachineNotFound || h.Body.Error == contract.ErrorCodeSpawnUnsupported {
				_, machines := b.directory(ctx)
				for _, m := range machines {
					if q.Client == "" || q.Client == "claude" || m.Clients != nil && slices.Contains(*m.Clients, contract.SpawnClient(q.Client)) {
						result.Known = append(result.Known, m.Name)
					}
				}
			}
			break
		} else if dial, ok := errors.AsType[*net.OpError](err); !ok || dial.Op != "dial" {
			possible = true
		}
		var retry <-chan time.Time
		if !local {
			retry = time.After(time.Second)
		}
		select {
		case result = <-ch:
		case <-retry:
			continue
		case <-ctx.Done():
		}
		break
	}
	b.mu.Lock()
	delete(b.waiting, q.ID)
	select {
	case result = <-ch:
	default:
	}
	b.mu.Unlock()
	if result.State == "" && possible || value(result.Reason) == "timed_out" {
		if q.Address != "" {
			return failed("Closing " + q.Address + " is still pending. A message will tell you the outcome.")
		}
		return failed(fmt.Sprintf("%s is still starting %s. Do not launch it again; a message tells you when it is up or has failed.", q.Machine, q.Name))
	}
	b.forgetAsk(q.ID)
	if result.State == "" {
		return failed("The request did not reach the hub.")
	}
	return result
}

func (b *Backend) SpawnAgent(ctx context.Context, s registry.Session, in contract.McpSpawnAgentArguments) contract.McpSpawnAgentResult {
	s = b.boundSession(s)
	conn, _ := b.client.Connection()
	caller, ok := b.member(s.MeshKey())
	machine := cmp.Or(value(in.Machine), b.machineName(conn))
	q := asking{ID: uuid.NewString(), Session: s.MeshKey(), Machine: machine, Name: in.Name, Client: value(in.Client)}
	var result contract.AgentResult
	switch text := strings.TrimSpace(in.Brief); {
	case !ok:
		result = failed("This session cannot launch agents.")
	case (q.Client == "codex" || q.Client == "agy") && machine != b.machineName(conn) && !slices.Contains(conn.Features, "spawn-clients"):
		result = failed(unsupportedHub(q.Client))
	case text == "":
		result = failed("Enter a brief.")
	case strings.HasPrefix(text, "/"):
		result = failed("Slash commands cannot be sent.")
	case int64(len(in.Brief)) > min(32768, conn.Limits.MaxTextBytes):
		result = failed("The brief is too large.")
	default:
		var client *contract.SpawnClient
		if c := value(in.Client); c != "" && c != "claude" {
			client = new(contract.SpawnClient(c))
		}
		local := machine == b.machineName(conn)
		var unanswered uint64
		result = b.ask(ctx, q, local, func(ctx context.Context) (contract.AgentResponse, error) {
			if local {
				launcher := contract.EndpointRef{Peer: caller.address, Name: envelope.NormalizeName(s.Name)}
				e := contract.SpawnEvent{ID: q.ID, Launcher: launcher, Project: in.Project, Name: in.Name, Client: client, Model: in.Model}
				return contract.AgentResponse{}, b.acceptLaunch(e, "", q.Session, in.Brief, time.Now().UnixMilli())
			}
			return b.client.Spawn(ctx, contract.SpawnRequest{ID: q.ID, From: contract.SpawnRequestFrom{Session: q.Session}, Machine: machine, Project: in.Project, Name: in.Name, Client: client, Model: in.Model, Brief: in.Brief, FromMode: optional(s.FromMode)}, &unanswered)
		})
	}
	if result.State == "started" {
		return contract.McpSpawnAgentResult{Started: true, Address: result.Address, Note: new("Started. Its answer arrives later as a message from " + value(result.Address) + ".")}
	}
	known := append([]string{}, result.Known...)
	return contract.McpSpawnAgentResult{Reason: result.Message, Known: &known}
}

func (b *Backend) StopAgent(ctx context.Context, s registry.Session, in contract.McpStopAgentArguments) contract.McpStopAgentResult {
	s = b.boundSession(s)
	conn, _ := b.client.Connection()
	caller, ok := b.member(s.MeshKey())
	addr := normalizeAddress(in.Address)
	if !ok || !address.MatchString(addr) || matches(addr, caller.address) {
		return contract.McpStopAgentResult{Reason: new("Choose a launched agent other than this session.")}
	}
	_, machine, qualified := strings.Cut(addr, ":")
	target, found := b.localTarget(addr)
	key := target.session.MeshKey()
	if !found {
		b.mu.RLock()
		for _, a := range b.agents {
			if a.State == "closed" && matches(addr, a.Address) {
				key = a.Session.MeshKey()
				found = true
				break
			}
		}
		b.mu.RUnlock()
	}
	local := found || qualified && machine == b.machineName(conn)
	if local {
		machine = b.machineName(conn)
		if _, launched := b.agent(key); !launched || key == s.MeshKey() {
			return contract.McpStopAgentResult{Reason: new(addr + " was not launched through the mesh, so it cannot be closed from here.")}
		}
	}
	q := asking{ID: uuid.NewString(), Session: s.MeshKey(), Machine: machine, Address: addr}
	result := b.ask(ctx, q, local, func(ctx context.Context) (contract.AgentResponse, error) {
		if local {
			return contract.AgentResponse{}, b.acceptStop(ctx, key, q.ID, "")
		}
		return b.client.Stop(ctx, contract.StopRequest{ID: q.ID, From: contract.StopRequestFrom{Session: q.Session}, Address: addr})
	})
	if result.State != "stopped" {
		return contract.McpStopAgentResult{Reason: result.Message}
	}
	if _, host, ok := strings.Cut(value(result.Address), ":"); ok {
		machine = host
	}
	note := "Closed. Its conversation stays on " + machine + "."
	if result.Kept != nil {
		note = "Closed. Its worktree on " + machine + " was kept because it may hold unsaved work."
	}
	return contract.McpStopAgentResult{Stopped: true, Address: result.Address, Kept: result.Kept, Note: &note}
}

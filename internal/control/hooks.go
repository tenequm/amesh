package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/registry"
)

type hookInput struct {
	Answer     string            `json:"last_assistant_message"`
	Tasks      []json.RawMessage `json:"background_tasks"`
	Failure    string            `json:"error"`
	Details    string            `json:"error_details"`
	Mode       string            `json:"permission_mode"`
	Transcript string            `json:"transcript_path"`
	PromptID   string            `json:"prompt_id"`
	Input      struct {
		To json.RawMessage `json:"to"`
	} `json:"tool_input"`
	Event     string  `json:"hook_event_name"`
	SessionID *string `json:"session_id"`
	Tool      *string `json:"tool_name"`
	Agent     *string `json:"agent_id"`
	Prompt    *string `json:"prompt"`
}

const maxHookInput = 8 << 20

// agy ignores a continuation after 10 in a row by default, and the message in it would be lost. A held one wakes the session later.
const maxAgyContinuations = 8

const denySubagent = `{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":"peer messaging is for the main session only, not subagents"}}`

func (d *daemon) hook(w http.ResponseWriter, r *http.Request) {
	pid, _ := r.Context().Value(peerPID{}).(int)
	session, err := d.registry.Resolve(r.Context(), pid)
	if err != nil {
		reject(w, 403, contract.LocalErrorErrorNotInSession, "This only works inside a Claude Code or agy session.")
		return
	}
	if session.Agy {
		d.agyHook(w, r, session)
		return
	}
	d.applyHook(w, r, session)
}

type agyHookInput struct {
	Event        string `json:"hookEventName"`
	Conversation string `json:"conversationId"`
	Root         string `json:"rootConversationId"`
	Artifacts    string `json:"artifactDirectoryPath"`
	CWD          string `json:"cwd"`
	Termination  string `json:"terminationReason"`
	Execution    int    `json:"executionNum"`
}

type (
	agySystemMessage struct {
		SystemMessage struct {
			SystemMessage string `json:"systemMessage"`
		} `json:"systemMessage"`
	}
	agyInjection struct {
		InjectSteps []agySystemMessage `json:"injectSteps"`
	}
	agyContinue struct {
		Decision string `json:"decision"`
		Reason   string `json:"reason"`
	}
)

// agyHook delivers the messages that wait for the conversation, before a model call or instead of ending the turn.
func (d *daemon) agyHook(w http.ResponseWriter, r *http.Request, s registry.Session) {
	var h agyHookInput
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHookInput))
	if err != nil || json.Unmarshal(b, &h) != nil || h.Event != "PreInvocation" && h.Event != "Stop" {
		reject(w, 400, contract.LocalErrorErrorBadRequest, "Invalid agy hook input.")
		return
	}
	stop := h.Event == "Stop"
	// A turn the user interrupted, or one that failed, must not be continued.
	ended := stop && (h.Termination != "NO_TOOL_CALL" || h.Execution >= maxAgyContinuations)
	status := contract.PeerStatusBusy
	if ended {
		status = contract.PeerStatusIdle
	}
	c := registry.AgyConversation{ID: h.Conversation, Root: h.Root, Artifacts: h.Artifacts, CWD: h.CWD}
	pid := s.PID
	s, err = d.registry.AgyHook(s.Key, c, status)
	if err != nil || d.meshExcluded(s) {
		if err != nil && !errors.Is(err, registry.ErrAgySubagent) {
			slog.Warn("agy hook ignored", "pid", pid, "error", err)
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	d.mu.Lock()
	var binds []func(context.Context, registry.Session) error
	for reg := range d.pipes {
		if reg.bindAgy != nil && reg.key == s.Key {
			binds = append(binds, reg.bindAgy)
		}
	}
	d.mu.Unlock()
	for _, bind := range binds {
		if err = bind(r.Context(), s); err != nil {
			slog.Warn("agy session not registered", "pid", s.PID, "error", err)
		}
	}
	written := false
	if !ended {
		written, err = d.deliverAgy(w, s, stop)
	}
	if stop && !ended && !written && err == nil {
		// A message stored before this is found now, and one stored after it finds an idle session and wakes it.
		d.registry.SetAgyStatus(s.Key, s.SessionID, contract.PeerStatusIdle)
		if written, err = d.deliverAgy(w, s, stop); written && err == nil {
			d.registry.SetAgyStatus(s.Key, s.SessionID, contract.PeerStatusBusy)
		}
	}
	if err != nil {
		slog.Warn("waiting agy messages not delivered", "pid", s.PID, "error", err)
		if stop {
			d.registry.SetAgyStatus(s.Key, s.SessionID, contract.PeerStatusIdle)
		}
	}
	if !written {
		w.WriteHeader(http.StatusNoContent)
	}
}

// deliverAgy reports whether it wrote a response, which an error can follow.
func (d *daemon) deliverAgy(w http.ResponseWriter, s registry.Session, stop bool) (bool, error) {
	written := false
	err := d.mesh.DeliverHeld(s, func(texts []string) error {
		written = true
		var out any = agyContinue{Decision: "continue", Reason: strings.Join(texts, "\n\n")}
		if !stop {
			steps := make([]agySystemMessage, len(texts))
			for i, text := range texts {
				steps[i].SystemMessage.SystemMessage = text
			}
			out = agyInjection{InjectSteps: steps}
		}
		w.Header().Set("Content-Type", "application/json")
		// Only a flush shows that the hook process is gone, for example after agy's timeout.
		return errors.Join(json.NewEncoder(w).Encode(out), http.NewResponseController(w).Flush())
	})
	return written, err
}

func (d *daemon) applyHook(w http.ResponseWriter, r *http.Request, s registry.Session) {
	received := time.Now().Truncate(time.Millisecond)
	var h hookInput
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHookInput))
	if err != nil || json.Unmarshal(b, &h) != nil || h.SessionID == nil {
		reject(w, 400, contract.LocalErrorErrorBadRequest, "Invalid hook input.")
		return
	}
	switch {
	case h.Event == "Stop" || h.Event == "StopFailure" && h.Failure != "":
		if h.Agent == nil && !d.meshExcluded(s) {
			s.FromMode = d.registry.RecordPermissionMode(s.Key, h.Mode)
			if h.Event == "StopFailure" {
				h.Answer = cmp.Or(h.Details, h.Failure)
			}
			id := r.URL.Query().Get("id")
			if uuid.Validate(id) != nil {
				id = uuid.NewString()
			}
			if err = d.mesh.AgentStop(r.Context(), id, s, h.Answer, len(h.Tasks) > 0, h.Event == "StopFailure"); err != nil {
				http.Error(w, "cannot queue answer", http.StatusServiceUnavailable)
				return
			}
		}
	case h.Event == "PreToolUse" && h.Tool != nil:
		if h.Agent == nil {
			d.registry.RecordPermissionMode(s.Key, h.Mode)
		}
		if h.Agent != nil && (strings.HasPrefix(*h.Tool, "mcp__amesh__") || (*h.Tool == "SendMessage" && d.relayTarget(h.Input.To))) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, denySubagent)
			return
		}
	case h.Event == "UserPromptSubmit" && h.Prompt != nil:
		if h.Agent == nil {
			d.registry.RecordPermissionMode(s.Key, h.Mode)
		}
		if !registry.HumanPrompt(*h.Prompt) || d.meshExcluded(s) {
			break
		}
		member := d.mesh.IsMember(s.Key)
		if member || s.Entrypoint == registry.T3Entrypoint {
			d.scheduleTurn(s, h, received, !member)
			w.WriteHeader(http.StatusAccepted)
			return
		}
	default:
		reject(w, 400, contract.LocalErrorErrorBadRequest, "Unknown or malformed hook event.")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (d *daemon) relayTarget(raw json.RawMessage) bool {
	var address string
	if json.Unmarshal(raw, &address) != nil || !strings.HasPrefix(address, "uds:") {
		return false
	}
	return d.ownsRelay != nil && d.ownsRelay(address)
}

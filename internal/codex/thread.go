package codex

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

type Launch struct {
	ID, Socket, Folder, Note string
	Model                    *string
}

func (l Launch) config() (map[string]any, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	env := map[string]string{"AMESH_LAUNCH": l.ID}
	if l.Socket != "" {
		env["AMESH_SOCKET_PATH"] = l.Socket
	}
	return map[string]any{"mcp_servers.amesh": map[string]any{"enabled": true, "command": exe, "args": []string{"mcp"}, "env": env}}, nil
}

var (
	ErrPermissions = errors.New("unexpected Codex launch permissions")
	// ErrFinal marks a failure that a repeated call cannot fix.
	ErrFinal = errors.New("codex agent unavailable")
)

type threadResult struct {
	Reviewer string `json:"approvalsReviewer"`
	Sandbox  struct {
		Type string `json:"type"`
	} `json:"sandbox"`
	Thread struct {
		Parent string `json:"parentThreadId"`
		ID     string `json:"id"`
		Status struct {
			Type string `json:"type"`
		} `json:"status"`
	} `json:"thread"`
}

func (res threadResult) validate() error {
	if res.Reviewer != "auto_review" || res.Sandbox.Type != "workspaceWrite" && res.Sandbox.Type != "readOnly" {
		return ErrPermissions
	}
	return nil
}

func (a *App) Start(ctx context.Context, l Launch) (string, error) {
	cfg, err := l.config()
	if err != nil {
		return "", err
	}
	r, err := a.connection(ctx, true)
	if err != nil {
		return "", err
	}
	params := map[string]any{"cwd": l.Folder, "approvalPolicy": "on-request", "approvalsReviewer": "auto_review", "sandbox": "workspace-write", "developerInstructions": l.Note, "threadSource": "user", "config": cfg}
	if l.Model != nil {
		params["model"] = *l.Model
	}
	var res threadResult
	if err = r.call(ctx, "thread/start", params, &res); err != nil {
		return "", err
	}
	id := res.Thread.ID
	if u, e := uuid.Parse(id); e != nil || u.String() != id {
		return "", errors.New("invalid app-server thread id")
	}
	a.Manage(id)
	r.subscribed.Store(id, true)
	return id, res.validate()
}

func (a *App) Name(ctx context.Context, id, name string) error {
	r, err := a.connection(ctx, false)
	if err != nil {
		return err
	}
	return r.call(ctx, "thread/name/set", map[string]string{"threadId": id, "name": name}, nil)
}

type Turn struct {
	Completed *int64 `json:"completedAt"`
	ID        string `json:"id"`
	Status    string `json:"status"`
	Error     struct {
		Message string `json:"message"`
	} `json:"error"`
	Items []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		ClientID string `json:"clientId"`
	} `json:"items"`
}

func rpcMessage(err error, parts ...string) bool {
	e, ok := errors.AsType[*rpcError](err)
	if !ok {
		return false
	}
	return slices.ContainsFunc(parts, func(s string) bool { return strings.Contains(strings.ToLower(e.Message), s) })
}

func gone(err error) bool {
	return rpcMessage(err, "is archived", "no rollout found")
}

func (r *rpc) history(ctx context.Context, id, last string) ([]Turn, error) {
	type turnPage struct {
		Data []Turn `json:"data"`
		Next string `json:"nextCursor"`
	}
	params := map[string]any{"threadId": id, "itemsView": "notLoaded", "sortDirection": "desc", "limit": 1}
	list := func() (turnPage, error) {
		var page turnPage
		err := r.call(ctx, "thread/turns/list", params, &page)
		if rpcMessage(err, "not materialized yet") || gone(err) {
			err = nil
		}
		return page, err
	}
	// The items of a handled turn can be many megabytes, so they are not read again.
	newest, err := list()
	if err != nil || len(newest.Data) == 0 || newest.Data[0].ID != "" && newest.Data[0].ID <= last {
		return nil, err
	}
	params["itemsView"] = "full"
	var turns []Turn
	for {
		page, err := list()
		if err != nil {
			return nil, err
		}
		for _, turn := range page.Data {
			if turn.ID == "" {
				return nil, fmt.Errorf("%w: missing turn id", ErrFinal)
			}
			// Codex turn IDs are UUIDv7. A revert may have removed the cursor itself.
			if turn.ID <= last {
				page.Next = ""
				break
			}
			turns = append(turns, turn)
		}
		if page.Next == "" {
			break
		}
		params["cursor"] = page.Next
	}
	slices.Reverse(turns)
	return turns, nil
}

// Resume also subscribes a replacement connection to an already loaded thread.
func (a *App) subscribe(ctx context.Context, r *rpc, id string, l Launch, loaded bool) error {
	if attached, ok := r.subscribed.Load(id); ok && (attached == true || loaded && a.Status(id) != "busy") {
		return nil
	}
	cfg, err := l.config()
	if err != nil {
		return err
	}
	var res threadResult
	if err = r.call(ctx, "thread/resume", map[string]any{"threadId": id, "config": cfg, "excludeTurns": true, "approvalPolicy": "on-request", "approvalsReviewer": "auto_review", "sandbox": "workspace-write", "developerInstructions": l.Note}, &res); err != nil {
		return err
	}
	if res.Thread.ID != id {
		return fmt.Errorf("%w: wrong thread resumed", ErrFinal)
	}
	if err = res.validate(); err != nil {
		r.subscribed.Store(id, false)
		_ = r.call(ctx, "thread/unsubscribe", map[string]string{"threadId": id}, nil)
		return err
	}
	a.mu.Lock()
	if !a.managed[id] {
		a.status[id] = "idle"
		if res.Thread.Status.Type == "active" {
			a.status[id] = "busy"
		}
	}
	a.mu.Unlock()
	r.subscribed.Store(id, true)
	return nil
}

// A View is what Codex holds of a thread. Refused is why the thread cannot take messages, although its turns were read.
type View struct {
	Loaded  bool
	Turns   []Turn
	Refused error
}

func (a *App) Inspect(ctx context.Context, id, last string, l Launch) (View, error) {
	a.mu.Lock()
	a.managed[id] = false
	a.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var v View
	r, err := a.connection(ctx, false)
	if err != nil {
		return v, err
	}
	v.Loaded, err = r.hosts(ctx, id)
	if err != nil {
		return v, err
	}
	if v.Loaded {
		err = a.subscribe(ctx, r, id, l, true)
		switch {
		case Retry(err):
			return v, err
		case gone(err):
			v.Loaded = false
		default:
			v.Refused = err
		}
	} else {
		r.subscribed.Delete(id)
	}
	v.Turns, err = r.history(ctx, id, last)
	return v, err
}

func (a *App) Wake(ctx context.Context, id string, l Launch) error {
	r, err := a.connection(ctx, false)
	if err != nil {
		return err
	}
	return a.subscribe(ctx, r, id, l, false)
}

func (a *App) Write(ctx context.Context, thread, id, content string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	r, err := a.connection(ctx, false)
	if err != nil {
		return "", err
	}
	if attached, _ := r.subscribed.Load(thread); attached != true {
		return "", ErrDisconnected
	}
	var res struct {
		Turn Turn `json:"turn"`
	}
	params := map[string]any{"threadId": thread, "approvalPolicy": "on-request", "approvalsReviewer": "auto_review", "turnTrigger": TurnTrigger, "input": []map[string]string{{"type": "text", "text": content}}, "clientUserMessageId": id, "responsesapiClientMetadata": map[string]string{MessageKey: id}}
	if err = r.call(ctx, "turn/start", params, &res); err != nil {
		if _, rejected := errors.AsType[*rpcError](err); !rejected {
			return "", errors.Join(ErrUnconfirmed, err)
		}
		if rpcMessage(err, "thread not found", "not loaded", "is closing") {
			r.subscribed.Delete(thread)
			return "", ErrDisconnected
		}
		return "", err
	}
	if res.Turn.ID == "" {
		return "", ErrUnconfirmed
	}
	return res.Turn.ID, nil
}

func (a *App) Archive(ctx context.Context, id, active string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r, err := a.connection(ctx, false)
	if err != nil {
		return err
	}
	if active != "" {
		// Codex answers once the turn has ended. The archive ends a turn that does not stop in time.
		stopCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		_ = r.call(stopCtx, "turn/interrupt", map[string]string{"threadId": id, "turnId": active}, nil)
		stop()
	}
	err = r.call(ctx, "thread/archive", map[string]string{"threadId": id}, nil)
	if err != nil && !gone(err) {
		return err
	}
	a.Forget(id)
	return nil
}

const overloaded = -32001

func TemporarilyRefused(err error) bool {
	e, ok := errors.AsType[*rpcError](err)
	return ok && (e.Code == overloaded || e.Data.Reason == "serverShuttingDown" || rpcMessage(err, "is closing", "activeturnnotsteerable", "turn input: superseded"))
}

func Retry(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := errors.AsType[*rpcError](err); ok {
		return TemporarilyRefused(err)
	}
	return !errors.Is(err, ErrPermissions) && !errors.Is(err, ErrFinal)
}

func (a *App) Unsubscribe(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	r, err := a.connection(ctx, false)
	if err != nil {
		return err
	}
	if attached, _ := r.subscribed.Load(id); attached != true {
		return nil
	}
	if err = r.call(ctx, "thread/unsubscribe", map[string]string{"threadId": id}, nil); err != nil {
		return err
	}
	r.subscribed.Store(id, false)
	return nil
}

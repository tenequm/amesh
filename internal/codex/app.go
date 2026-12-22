package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/tenequm/amesh/internal/version"
)

// TurnTrigger marks the turns amesh starts, and MessageKey carries the message ID back on their tool calls.
const (
	TurnTrigger = "amesh"
	MessageKey  = "amesh_msg"
)

var ErrUnconfirmed = errors.New("app-server delivery was not confirmed")

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		Reason string `json:"reason"`
	} `json:"data"`
}

func (e *rpcError) Error() string { return fmt.Sprintf("app-server request failed (%d)", e.Code) }

type App struct {
	home, socket, bin string
	mu                sync.RWMutex
	status            map[string]string
	managed           map[string]bool
	requests          chan connectRequest
	current           *rpc
	watching          bool
}

func New(home, bin string) *App {
	return &App{home: home, bin: bin, socket: filepath.Join(home, "app-server-control", "app-server-control.sock"), status: map[string]string{}, managed: map[string]bool{}, requests: make(chan connectRequest)}
}

type rpc struct {
	send       func(context.Context, any) error
	read       func(context.Context, *packet) error
	close      func()
	stderr     func() string
	id         int
	mu         sync.Mutex
	pending    map[string]chan packet
	done       chan struct{}
	subscribed sync.Map
}

// withStderr stops a spawned app-server and adds the end of its stderr, since its stdout alone only shows EOF.
func (r *rpc) withStderr(err error) error {
	if r.stderr == nil {
		return err
	}
	r.close()
	if tail := r.stderr(); tail != "" {
		return fmt.Errorf("%w (codex stderr: %s)", err, tail)
	}
	return err
}

const stderrTail = 1 << 10

type tailBuffer struct {
	mu sync.Mutex
	b  []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.b = append(t.b, p...)
	if len(t.b) > stderrTail {
		t.b = t.b[len(t.b)-stderrTail:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(string(t.b))
}

type packet struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

func (r *rpc) call(ctx context.Context, method string, params, out any) error {
	r.mu.Lock()
	r.id++
	id := r.id
	key := strconv.Itoa(id)
	var reply chan packet
	if r.pending != nil {
		reply = make(chan packet, 1)
		r.pending[key] = reply
		defer func() { r.mu.Lock(); delete(r.pending, key); r.mu.Unlock() }()
	}
	r.mu.Unlock()
	if err := r.send(ctx, map[string]any{"id": id, "method": method, "params": params}); err != nil {
		return err
	}
	for {
		var p packet
		if reply != nil {
			select {
			case p = <-reply:
			case <-ctx.Done():
				return ctx.Err()
			case <-r.done:
				select {
				case p = <-reply:
				default:
					return ErrDisconnected
				}
			}
		} else if err := r.read(ctx, &p); err != nil {
			return err
		}
		if p.Method != "" || string(p.ID) != key {
			continue
		}
		if p.Error != nil {
			return fmt.Errorf("%s: %w", method, p.Error)
		}
		if out != nil {
			return json.Unmarshal(p.Result, out)
		}
		return nil
	}
}

func (a *App) dial(ctx context.Context) (*rpc, error) {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		path, err := filepath.EvalSymlinks(a.socket)
		if err != nil {
			return nil, err
		}
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
	//nolint:bodyclose // websocket.Dial owns the upgrade response body.
	conn, _, err := websocket.Dial(ctx, "ws://localhost/", &websocket.DialOptions{HTTPClient: &http.Client{Transport: tr}})
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(32 << 20)
	return &rpc{
		send:  func(ctx context.Context, v any) error { return wsjson.Write(ctx, conn, v) },
		read:  func(ctx context.Context, p *packet) error { return wsjson.Read(ctx, conn, p) },
		close: func() { _ = conn.CloseNow(); tr.CloseIdleConnections() },
	}, nil
}

func stdio(ctx context.Context, home, bin string) (*rpc, error) {
	cmd := exec.CommandContext(ctx, bin, "app-server", "--listen", "stdio://")
	cmd.Env = append(cmd.Environ(), "CODEX_HOME="+home)
	stderr := new(tailBuffer)
	cmd.Stderr = stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		_ = in.Close()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		_ = in.Close()
		_ = out.Close()
		return nil, err
	}
	enc, dec := json.NewEncoder(in), json.NewDecoder(out)
	return &rpc{
		send: func(_ context.Context, v any) error { return enc.Encode(v) },
		read: func(_ context.Context, p *packet) error { return dec.Decode(p) },
		close: sync.OnceFunc(func() {
			_ = in.Close()
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}),
		stderr: stderr.String,
	}, nil
}

func (r *rpc) init(ctx context.Context) error {
	err := r.call(ctx, "initialize", map[string]any{"clientInfo": map[string]string{"name": "amesh", "version": version.Value}, "capabilities": map[string]bool{"experimentalApi": true}}, nil)
	if err != nil {
		return err
	}
	return r.send(ctx, map[string]string{"method": "initialized"})
}

func (r *rpc) hosts(ctx context.Context, thread string) (bool, error) {
	params := map[string]string{}
	for {
		var page struct {
			Data       []string `json:"data"`
			NextCursor string   `json:"nextCursor"`
		}
		if err := r.call(ctx, "thread/loaded/list", params, &page); err != nil {
			return false, err
		}
		if slices.Contains(page.Data, thread) {
			return true, nil
		}
		if page.NextCursor == "" {
			return false, nil
		}
		params["cursor"] = page.NextCursor
	}
}

func (a *App) Deliver(ctx context.Context, thread, id, content string, live func() bool) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	a.mu.RLock()
	shared := a.watching
	a.mu.RUnlock()
	var r *rpc
	var err error
	if shared {
		r, err = a.connection(ctx, false)
	} else {
		r, err = a.dial(ctx)
	}
	daemon := err == nil
	if err != nil {
		if _, statErr := os.Stat(a.socket); !errors.Is(statErr, os.ErrNotExist) && !errors.Is(err, syscall.ECONNREFUSED) {
			return false, err
		}
		r, err = stdio(ctx, a.home, a.bin)
		if err != nil {
			return false, err
		}
	}
	if !daemon || !shared {
		defer r.close()
		if err = r.init(ctx); err != nil {
			return false, r.withStderr(err)
		}
	}
	hosted := false
	if daemon {
		hosted, err = r.hosts(ctx, thread)
		if err != nil {
			return false, err
		}
	}
	if !live() {
		return false, os.ErrNotExist
	}
	params := map[string]any{"threadId": thread, "input": []map[string]string{{"type": "text", "text": content}}, "clientUserMessageId": id, "responsesapiClientMetadata": map[string]string{MessageKey: id}}
	method := "thread/queue/add"
	if hosted {
		method = "turn/start"
		params["turnTrigger"] = TurnTrigger
	}
	err = r.call(ctx, method, params, nil)
	if err != nil {
		if _, rejected := errors.AsType[*rpcError](err); !rejected {
			err = errors.Join(ErrUnconfirmed, err)
		}
		err = r.withStderr(err)
	}
	// Only a hosting app-server starts or steers the turn now; the durable queue waits for the next idle turn.
	return !hosted, err
}

func (a *App) Status(thread string) string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.status[thread]
}

var ErrDisconnected = errors.New("app-server disconnected")

type connectRequest struct {
	start  bool
	result chan connection
}
type connection struct {
	r   *rpc
	err error
}

func (a *App) connection(ctx context.Context, start bool) (*rpc, error) {
	a.mu.RLock()
	r := a.current
	a.mu.RUnlock()
	if r != nil {
		select {
		case <-r.done:
			return nil, ErrDisconnected
		default:
			return r, nil
		}
	}
	req := connectRequest{start, make(chan connection, 1)}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case a.requests <- req:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-req.result:
		return res.r, res.err
	}
}

func (a *App) Manage(thread string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.managed[thread] = true
}

func (a *App) Forget(thread string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.managed, thread)
	if a.current != nil {
		a.current.subscribed.Delete(thread)
	}
}

func (a *App) Changed(thread string) bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.managed[thread]
}

func (a *App) connect(ctx context.Context, start bool) (*rpc, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	r, err := a.dial(ctx)
	if err != nil && start && (errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED)) {
		cmd := exec.CommandContext(ctx, a.bin, "app-server", "daemon", "start") // #nosec G204 G702 -- configured executable with fixed arguments.
		cmd.Env = append(cmd.Environ(), "CODEX_HOME="+a.home)
		if err = cmd.Run(); err != nil {
			return nil, fmt.Errorf("codex app-server daemon start: %w", err)
		}
		for {
			r, err = a.dial(ctx)
			if err == nil || (!errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ECONNREFUSED)) {
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if err = r.init(ctx); err != nil {
		r.close()
		return nil, err
	}
	r.pending = map[string]chan packet{}
	r.done = make(chan struct{})
	return r, nil
}

// Watch owns the socket. Concurrent callers share the same initialization and reader.
func (a *App) Watch(ctx context.Context) {
	a.mu.Lock()
	a.watching = true
	a.mu.Unlock()
	var r *rpc
	var done <-chan struct{}
	retry := time.NewTimer(0)
	defer retry.Stop()
	for {
		var req connectRequest
		select {
		case <-ctx.Done():
			if r != nil {
				r.close()
				<-done
			}
			return
		case <-done:
			a.mu.Lock()
			a.current = nil
			clear(a.status)
			a.mu.Unlock()
			r = nil
			done = nil
			retry.Reset(time.Second)
			continue
		case req = <-a.requests:
		case <-retry.C:
		}
		var err error
		if r == nil {
			a.mu.RLock()
			start := req.start || len(a.managed) > 0
			a.mu.RUnlock()
			r, err = a.connect(ctx, start)
			if err != nil {
				retry.Reset(time.Second)
			} else {
				retry.Stop()
				done = r.done
				a.mu.Lock()
				a.current = r
				for id := range a.managed {
					a.managed[id] = true
				}
				a.mu.Unlock()
				go a.readLoop(ctx, r)
			}
		}
		if req.result != nil {
			req.result <- connection{r, err}
		}
	}
}

func (a *App) readLoop(ctx context.Context, r *rpc) {
	var writers sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)
	defer close(r.done)
	defer writers.Wait()
	defer r.close()
	defer cancel()
	for {
		var p packet
		if r.read(ctx, &p) != nil {
			return
		}
		if p.Method == "" {
			r.mu.Lock()
			if reply := r.pending[string(p.ID)]; reply != nil {
				delete(r.pending, string(p.ID))
				reply <- p
			}
			r.mu.Unlock()
			continue
		}
		var v struct {
			Thread       string `json:"threadId"`
			Conversation string `json:"conversationId"`
			Status       struct {
				Type string `json:"type"`
			} `json:"status"`
		}
		if json.Unmarshal(p.Params, &v) != nil {
			continue
		}
		id := v.Thread
		if id == "" {
			id = v.Conversation
		}
		if id == "" {
			continue
		}
		a.mu.Lock()
		_, managed := a.managed[id]
		switch p.Method {
		case "thread/closed", "thread/status/changed", "turn/completed", "turn/started":
			switch {
			case v.Status.Type == "active" || p.Method == "turn/started":
				a.status[id] = "busy"
			case v.Status.Type == "idle" || v.Status.Type == "systemError" || p.Method == "turn/completed":
				a.status[id] = "idle"
			default:
				delete(a.status, id)
				r.subscribed.Delete(id)
			}
			if managed {
				a.managed[id] = true
			}
		}
		a.mu.Unlock()
		if len(p.ID) > 0 && string(p.ID) != "null" {
			writers.Go(func() {
				sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if !managed && !a.descendant(sendCtx, r, id) {
					return
				}
				refusal := map[string]any{"id": p.ID, "error": map[string]any{"code": -32603, "message": "Request declined"}}
				if r.send(sendCtx, refusal) != nil {
					r.close()
				}
			})
		}
	}
}

func (a *App) descendant(ctx context.Context, r *rpc, id string) bool {
	seen := map[string]bool{}
	for id != "" && !seen[id] {
		seen[id] = true
		var res threadResult
		if r.call(ctx, "thread/read", map[string]string{"threadId": id}, &res) != nil {
			return false
		}
		id = res.Thread.Parent
		a.mu.RLock()
		_, ok := a.managed[id]
		a.mu.RUnlock()
		if ok {
			return true
		}
	}
	return false
}

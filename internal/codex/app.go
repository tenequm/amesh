package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	managed           map[string]bool // Launched threads, true when one has to be read.
	requests          chan connectRequest
	current           *rpc
	absent            bool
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
	// Writing with an ended context can close the connection that every other call shares.
	if err := ctx.Err(); err != nil {
		return err
	}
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
		if reply != nil {
			err = errors.Join(ErrDisconnected, err)
		}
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
	// One turn can carry images of any size, and a refused message would end the shared connection each time it is read.
	conn.SetReadLimit(-1)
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
	r := a.live()
	hosted := false
	var err error
	if r != nil {
		hosted, err = r.hosts(ctx, thread)
		if errors.Is(err, ErrDisconnected) {
			r = nil
		} else if err != nil {
			return false, err
		}
	}
	if r == nil {
		r, err = a.dial(ctx)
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
		defer r.close()
		if err = r.init(ctx); err != nil {
			return false, r.withStderr(err)
		}
		if daemon {
			hosted, err = r.hosts(ctx, thread)
			if err != nil {
				return false, err
			}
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

// A connectRequest may start the daemon. Only force ignores the wait after a failed start.
type connectRequest struct {
	force  bool
	result chan connection
}
type connection struct {
	r   *rpc
	err error
}

func (a *App) live() *rpc {
	a.mu.RLock()
	r := a.current
	a.mu.RUnlock()
	if r == nil {
		return nil
	}
	select {
	case <-r.done:
		return nil
	default:
		return r
	}
}

func (a *App) Connected() bool { return a.live() != nil }

// Absent reports that no app-server listens, so Codex holds no thread loaded.
func (a *App) Absent() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.absent
}

func (a *App) connection(ctx context.Context, force bool) (*rpc, error) {
	if r := a.live(); r != nil {
		return r, nil
	}
	req := connectRequest{force, make(chan connection, 1)}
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

func missing(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED)
}

func (a *App) connect(ctx context.Context) (*rpc, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	r, err := a.dial(ctx)
	a.mu.Lock()
	a.absent = err != nil && missing(err)
	a.mu.Unlock()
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

func (a *App) start(ctx context.Context) (*rpc, error) {
	// A first start copies the CLI, and Codex waits up to 30 seconds for readiness after that.
	startCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(startCtx, a.bin, "app-server", "daemon", "start") // #nosec G204 G702 -- configured executable with fixed arguments.
	cmd.Env = append(cmd.Environ(), "CODEX_HOME="+a.home)
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("codex app-server daemon start: %w", err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		r, err := a.connect(ctx)
		if err == nil || !missing(err) || time.Now().After(deadline) {
			return r, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

const maxStartWait = time.Minute

// Watch owns the socket. Concurrent callers share the same initialization and reader.
// It reconnects by itself, but only a caller with work for an agent starts the daemon.
func (a *App) Watch(ctx context.Context) {
	var r *rpc
	var done <-chan struct{}
	var next time.Time
	var wait time.Duration
	var startErr error
	retry := time.NewTimer(0)
	defer retry.Stop()
	lost := func() {
		a.mu.Lock()
		a.current = nil
		clear(a.status)
		a.markManaged()
		a.mu.Unlock()
		r, done = nil, nil
		retry.Reset(time.Second)
	}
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
			lost()
			continue
		case req = <-a.requests:
			if r != nil && a.live() == nil {
				lost()
			}
		case <-retry.C:
		}
		var err error
		if r == nil {
			r, err = a.connect(ctx)
			if req.result != nil && missing(err) {
				if req.force || !time.Now().Before(next) {
					r, startErr = a.start(ctx)
					if startErr == nil {
						err = nil
					} else {
						wait = min(max(time.Second, 2*wait), maxStartWait)
						next = time.Now().Add(wait)
						slog.Warn("Codex app-server unavailable", "home", a.home, "retry", wait, "error", startErr)
					}
				}
				err = errors.Join(err, startErr)
			}
			if err != nil {
				retry.Reset(time.Second)
			} else {
				retry.Stop()
				next, wait, startErr = time.Time{}, 0, nil
				done = r.done
				a.mu.Lock()
				a.current = r
				a.markManaged()
				a.mu.Unlock()
				go a.readLoop(ctx, r)
			}
		}
		if req.result != nil {
			req.result <- connection{r, err}
		}
	}
}

func (a *App) markManaged() {
	for id := range a.managed {
		a.managed[id] = true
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
		switch {
		case p.Method == "thread/closed" || p.Method == "thread/status/changed" || managed && (p.Method == "turn/completed" || p.Method == "turn/started"):
			switch {
			case v.Status.Type == "active" || p.Method == "turn/started":
				a.status[id] = "busy"
			case v.Status.Type == "idle" || managed && v.Status.Type == "systemError" || p.Method == "turn/completed":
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
				if !managed && !a.descendant(ctx, r, id) {
					return
				}
				sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				refusal := map[string]any{"id": p.ID, "error": map[string]any{"code": -32603, "message": "Request declined"}}
				if r.send(sendCtx, refusal) != nil {
					r.close()
				}
			})
		}
	}
}

// descendant repeats a lookup that got no answer, because a request that nobody refuses holds up its turn for good.
func (a *App) descendant(ctx context.Context, r *rpc, id string) bool {
	seen := map[string]bool{}
	for id != "" && !seen[id] {
		var res threadResult
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := r.call(callCtx, "thread/read", map[string]string{"threadId": id}, &res)
		cancel()
		if TemporarilyRefused(err) || errors.Is(err, context.DeadlineExceeded) {
			select {
			case <-ctx.Done():
				return false
			case <-time.After(time.Second):
			}
			continue
		}
		if err != nil {
			return false
		}
		seen[id] = true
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

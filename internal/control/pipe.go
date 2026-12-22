package control

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/mcpserver"
	"github.com/tenequm/amesh/internal/registry"
)

func dialPipe(ctx context.Context, socket string, args []string, reconnect bool) (*bufferedConn, error) {
	thread := os.Getenv("T3CODE_THREAD_ID")
	if len(args) != 0 || !registry.ValidT3ThreadID(thread) {
		thread = ""
	}
	conn, status, err := upgradePipe(ctx, socket, args, thread, reconnect)
	if thread != "" && status == http.StatusBadRequest {
		// A daemon older than T3 thread support refuses the parameter; the session still joins under its process identity.
		conn, _, err = upgradePipe(ctx, socket, args, "", reconnect)
	}
	return conn, err
}

func upgradePipe(ctx context.Context, socket string, args []string, thread string, reconnect bool) (*bufferedConn, int, error) {
	q := url.Values{"arg": args}
	if launch := os.Getenv("AMESH_LAUNCH"); launch != "" && len(args) == 0 {
		q.Set("launch", launch)
	} else if thread != "" {
		q.Set("t3Thread", thread)
	}
	if reconnect {
		q.Set("reconnect", "1")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://amesh.localhost/amesh/mcp?"+q.Encode(), nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "mcp-stdio")
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, 0, err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	reader := bufio.NewReader(conn)
	status := 0
	if err = req.Write(conn); err == nil {
		var resp *http.Response
		resp, err = http.ReadResponse(reader, req)
		if err == nil {
			defer resp.Body.Close()
			status = resp.StatusCode
			if resp.StatusCode == http.StatusSwitchingProtocols && strings.EqualFold(resp.Header.Get("Upgrade"), "mcp-stdio") && headerToken(resp.Header.Values("Connection"), "upgrade") {
				return &bufferedConn{conn, reader}, status, nil
			}
			var refusal contract.LocalError
			if e := json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&refusal); e == nil && refusal.Message != "" {
				err = localError{refusal.Error, refusal.Message}
			} else {
				err = fmt.Errorf("daemon refused upgrade (%s)", resp.Status)
			}
		}
	}
	_ = conn.Close()
	return nil, status, err
}

func initialDial(ctx context.Context, dial func(context.Context) (*bufferedConn, error)) (*bufferedConn, error) {
	retry, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := dial(ctx)
	for err != nil {
		refusal, ok := errors.AsType[localError](err)
		if !ok || refusal.code != contract.LocalErrorErrorNotInSession {
			return nil, err
		}
		select {
		case <-retry.Done():
			return nil, errors.Join(ctx.Err(), refusal)
		case <-time.After(250 * time.Millisecond):
		}
		conn, err = dial(retry)
		if err != nil && retry.Err() != nil {
			return nil, errors.Join(ctx.Err(), refusal)
		}
	}
	return conn, nil
}

func redial(ctx context.Context, dial func(context.Context) (*bufferedConn, error)) (*bufferedConn, error) {
	retry, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var last error
	for delay := 250 * time.Millisecond; ; delay = min(delay*2, 2*time.Second) {
		select {
		case <-retry.Done():
			return nil, fmt.Errorf("MCP reconnect: %w", errors.Join(retry.Err(), last))
		case <-time.After(delay):
			if retry.Err() != nil {
				continue
			}
			conn, err := dial(retry)
			if err == nil {
				return conn, nil
			}
			if _, refused := errors.AsType[localError](err); refused {
				return nil, err
			}
			last = err
		}
	}
}

type inputBlock struct {
	data []byte
	err  error
}

func readInput(ctx context.Context, in io.Reader, requests <-chan struct{}, blocks chan<- inputBlock) {
	lines := bufio.NewReader(in)
	for {
		select {
		case <-ctx.Done():
			return
		case <-requests:
		}
		line, err := lines.ReadBytes('\n')
		select {
		case <-ctx.Done():
			return
		case blocks <- inputBlock{line, err}:
		}
		if err != nil {
			return
		}
	}
}

// openRequests holds requests that the daemon has not answered. It maps the decoded id, because the
// daemon may encode an id differently in its answer, to the id as the client wrote it.
type openRequests struct {
	mu  sync.Mutex
	ids map[any]json.RawMessage
}

type rpcFrame struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params struct {
		RequestID json.RawMessage `json:"requestId"`
	} `json:"params"`
}

func requestID(raw json.RawMessage) any {
	var id any
	_ = json.Unmarshal(raw, &id)
	switch id.(type) {
	case string, float64:
		return id
	}
	return nil
}

func (o *openRequests) sent(line []byte) {
	var f rpcFrame
	if json.Unmarshal(line, &f) != nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	switch {
	case f.Method == "notifications/cancelled":
		delete(o.ids, requestID(f.Params.RequestID))
	case f.Method != "":
		id := requestID(f.ID)
		if id == nil {
			return
		}
		if o.ids == nil {
			o.ids = map[any]json.RawMessage{}
		}
		o.ids[id] = f.ID
	}
}

func (o *openRequests) received(line []byte) {
	var f rpcFrame
	if json.Unmarshal(line, &f) != nil || f.Method != "" {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.ids, requestID(f.ID))
}

// fail answers every open request with an error, because the next daemon connection knows nothing of them.
func (o *openRequests) fail(ctx context.Context, out io.Writer) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	var answers bytes.Buffer
	for _, id := range o.ids {
		fmt.Fprintf(&answers, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32603,"message":%q}}`+"\n", id, lostRequest)
	}
	clear(o.ids)
	if answers.Len() == 0 {
		return nil
	}
	done := make(chan error, 1)
	go func() { _, err := out.Write(answers.Bytes()); done <- err }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

const lostRequest = "The connection to the amesh daemon was lost before it answered. The request may still have taken effect, so do not assume that it failed."

func Pipe(ctx context.Context, socket string, args []string, in io.Reader, out io.Writer) error {
	conn, err := initialDial(ctx, func(ctx context.Context) (*bufferedConn, error) { return dialPipe(ctx, socket, args, false) })
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	requests := make(chan struct{})
	blocks := make(chan inputBlock)
	go readInput(ctx, in, requests, blocks)
	needInput := true
	var open openRequests
	for {
		eof, copyErr := forward(ctx, conn, requests, blocks, out, &needInput, &open)
		if copyErr != nil || eof {
			return copyErr
		}
		if err = open.fail(ctx, out); err != nil {
			return mcpserver.IgnorePeerClose(err)
		}
		conn, err = redial(ctx, func(ctx context.Context) (*bufferedConn, error) { return dialPipe(ctx, socket, args, true) })
		if err != nil {
			return err
		}
	}
}

// copyLines forwards whole lines only, so a daemon that dies mid-line cannot corrupt the next one.
func copyLines(out io.Writer, conn *bufferedConn, open *openRequests) error {
	lines := bufio.NewReader(conn)
	for {
		line, err := lines.ReadBytes('\n')
		if err != nil {
			return nil //nolint:nilerr // A lost daemon connection is not an output error: Pipe reconnects.
		}
		open.received(line)
		n, err := out.Write(line)
		if err == nil && n < len(line) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return err
		}
	}
}

func forward(ctx context.Context, conn *bufferedConn, requests chan<- struct{}, blocks <-chan inputBlock, out io.Writer, needInput *bool, open *openRequests) (bool, error) {
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	done := make(chan error, 1)
	go func() { done <- copyLines(out, conn, open) }()
	defer conn.Close()
	waitOutput := func() error {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return nil
		}
	}
	for {
		var grant chan<- struct{}
		if *needInput {
			grant = requests
		}
		select {
		case grant <- struct{}{}:
			*needInput = false
		case outputErr := <-done:
			return outputErr != nil, errors.Join(ctx.Err(), mcpserver.IgnorePeerClose(outputErr))
		case block := <-blocks:
			open.sent(block.data)
			_, writeErr := conn.Write(block.data)
			if block.err != nil {
				inputErr := mcpserver.IgnorePeerClose(block.err)
				if inputErr == nil && writeErr == nil {
					writeErr = conn.Conn.(*net.UnixConn).CloseWrite()
				}
				if inputErr != nil || writeErr != nil {
					_ = conn.Close()
				}
				outputErr := waitOutput()
				return true, errors.Join(ctx.Err(), inputErr, writeErr, mcpserver.IgnorePeerClose(outputErr))
			}
			*needInput = true
			if writeErr != nil {
				_ = conn.Close()
				outputErr := waitOutput()
				return outputErr != nil, errors.Join(ctx.Err(), mcpserver.IgnorePeerClose(outputErr))
			}
		}
	}
}

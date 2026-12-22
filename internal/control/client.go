package control

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/google/uuid"
)

func localRequest(ctx context.Context, socket, method, path string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://amesh.localhost"+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	transport := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	return (&http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}).Do(req) // #nosec G704 -- the host is fixed and every connection goes to the daemon's Unix socket.
}

// Hook fails open: a missing or failing daemon must never block the agent.
func Hook(ctx context.Context, socket string, in io.Reader, out io.Writer) {
	input, err := io.ReadAll(in)
	if err != nil {
		return
	}
	var hook struct {
		Event string `json:"hook_event_name"`
	}
	retry := json.Unmarshal(input, &hook) == nil && (hook.Event == "Stop" || hook.Event == "StopFailure")
	path := "/amesh/hooks"
	if retry {
		// A repeated request can follow one that the daemon already took.
		path += "?id=" + uuid.NewString()
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	resp, err := localRequest(ctx, socket, http.MethodPost, path, bytes.NewReader(input))
	for retry && (err != nil || resp.StatusCode >= 500 || resp.StatusCode == http.StatusForbidden) {
		if err == nil {
			_ = resp.Body.Close()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
		resp, err = localRequest(ctx, socket, http.MethodPost, path, bytes.NewReader(input))
	}
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			_, _ = io.Copy(out, resp.Body)
			return
		}
	}
	// agy parses every hook's output, so it needs an empty object where Claude Code takes no output.
	var agy struct {
		Event string `json:"hookEventName"`
	}
	if json.Unmarshal(input, &agy) == nil && agy.Event != "" {
		_, _ = io.WriteString(out, "{}\n")
	}
}

func Status(ctx context.Context, socket string, out io.Writer) error {
	resp, err := localRequest(ctx, socket, http.MethodGet, "/amesh/status", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("daemon status: %s", resp.Status)
	}
	_, err = io.Copy(out, resp.Body)
	return err
}

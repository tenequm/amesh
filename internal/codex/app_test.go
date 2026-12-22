package codex

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestThreadDeliverySelectsHostAndBindsMetadata(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		hosted, held, shared bool
	}{{"hosted", true, true, false}, {"embedded", false, true, false}, {"unlocked", true, false, false}, {"shared", true, true, true}, {"shared embedded", false, true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			const thread = "thread"
			const id = "message"
			dir, err := os.MkdirTemp("/tmp", "amesh-app-") //nolint:usetesting // The Unix socket path must fit on Darwin.
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.RemoveAll(dir) })
			sock := filepath.Join(dir, "app.sock")
			ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			sent := make(chan string, 1)
			var connections atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ws, e := websocket.Accept(w, r, nil)
				if e != nil {
					t.Error(e)
					return
				}
				defer ws.CloseNow()
				connections.Add(1)
				for {
					var req struct {
						ID     int
						Method string
						Params json.RawMessage
					}
					if wsjson.Read(r.Context(), ws, &req) != nil {
						return
					}
					var result any = map[string]any{}
					switch req.Method {
					case "initialize":
						var params struct {
							Capabilities struct {
								ExperimentalAPI bool `json:"experimentalApi"`
							} `json:"capabilities"`
						}
						if json.Unmarshal(req.Params, &params) != nil || !params.Capabilities.ExperimentalAPI {
							t.Error("experimental API disabled")
						}
					case "initialized":
						continue
					case "thread/loaded/list":
						var p struct {
							Cursor string `json:"cursor"`
						}
						_ = json.Unmarshal(req.Params, &p)
						ids := []string{"other"}
						if p.Cursor == "" {
							result = map[string]any{"data": ids, "nextCursor": "next"}
						} else {
							if tc.hosted {
								ids = []string{thread}
							}
							result = map[string]any{"data": ids}
						}
						if e = wsjson.Write(r.Context(), ws, map[string]any{"method": "other/notification", "params": map[string]string{"status": "ok"}}); e != nil {
							return
						}
					case "turn/start", "thread/queue/add":
						var p struct {
							ThreadID                   string            `json:"threadId"`
							ClientUserMessageID        string            `json:"clientUserMessageId"`
							TurnTrigger                string            `json:"turnTrigger"`
							ResponsesapiClientMetadata map[string]string `json:"responsesapiClientMetadata"`
							Input                      []struct {
								Text string `json:"text"`
							} `json:"input"`
						}
						if json.Unmarshal(req.Params, &p) != nil || p.ThreadID != thread || p.ClientUserMessageID != id || p.ResponsesapiClientMetadata["amesh_msg"] != id || len(p.Input) != 1 || p.Input[0].Text != "body" || (p.TurnTrigger == "amesh") != tc.hosted {
							t.Error("incorrect thread delivery parameters")
						}
						sent <- req.Method
					default:
						t.Error(req.Method)
						return
					}
					if wsjson.Write(r.Context(), ws, map[string]any{"id": req.ID, "result": result}) != nil {
						return
					}
				}
			}))
			_ = server.Listener.Close()
			server.Listener = ln
			server.Start()
			t.Cleanup(server.Close)
			app := New(dir, "")
			app.socket = sock
			if tc.shared {
				watched(t, app)
				for !app.Connected() {
					time.Sleep(10 * time.Millisecond)
				}
			}
			queued, err := app.Deliver(t.Context(), thread, id, "body", func() bool { return tc.held })
			if !tc.held {
				if !errors.Is(err, os.ErrNotExist) || len(sent) != 0 {
					t.Fatal("sent after release", err)
				}
				return
			}
			if err != nil || queued == tc.hosted || connections.Load() != 1 {
				t.Fatal(queued, err, connections.Load())
			}
			select {
			case method := <-sent:
				if (method == "turn/start") != tc.hosted {
					t.Fatal(method)
				}
			default:
				t.Fatal("no delivery")
			}
		})
	}
}

func TestQueueFallbackUsesThreadHome(t *testing.T) {
	daemonHome, threadHome := t.TempDir(), t.TempDir()
	t.Setenv("CODEX_HOME", daemonHome)
	bin := t.TempDir()
	script := `#!/bin/sh
set -eu
read -r init
echo '{"id":1,"result":{}}'
read -r initialized
read -r request
echo "$request" > "$CODEX_HOME/request"
echo '{"id":2,"result":{}}'
`
	if err := os.WriteFile(filepath.Join(bin, "codex"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", "")
	queued, err := New(threadHome, filepath.Join(bin, "codex")).Deliver(t.Context(), "thread", "id", "hello", func() bool { return true })
	if err != nil || !queued {
		t.Fatal(queued, err)
	}
	raw, err := os.ReadFile(filepath.Join(threadHome, "request"))
	if err != nil {
		t.Fatal(err)
	}
	var req struct {
		Method string `json:"method"`
		Params struct {
			ThreadID string `json:"threadId"`
		} `json:"params"`
	}
	if err = json.Unmarshal(raw, &req); err != nil || req.Method != "thread/queue/add" || req.Params.ThreadID != "thread" {
		t.Fatal(req, err)
	}
}

func TestQueueFallbackReportsStderr(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "codex")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\necho 'not logged in' >&2\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", "")
	_, err := New(t.TempDir(), bin).Deliver(t.Context(), "thread", "id", "hello", func() bool { return true })
	if err == nil || !strings.Contains(err.Error(), "codex stderr: not logged in") {
		t.Fatal(err)
	}
}

func watched(t *testing.T, app *App) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); app.Watch(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

func TestStoppedDaemonBesideAgent(t *testing.T) {
	home := t.TempDir()
	bin := filepath.Join(home, "codex")
	script := `#!/bin/sh
if [ "$2" = daemon ]; then echo start >> "$CODEX_HOME/starts"; exit 1; fi
read -r init
echo '{"id":1,"result":{}}'
read -r initialized
read -r request
echo '{"id":2,"result":{}}'
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	app := New(home, bin)
	app.Manage("agent")
	watched(t, app)
	starts := func() int {
		raw, err := os.ReadFile(filepath.Join(home, "starts"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return strings.Count(string(raw), "start")
	}
	for !app.Absent() {
		time.Sleep(10 * time.Millisecond)
	}
	queued, err := app.Deliver(t.Context(), "thread", "id", "hello", func() bool { return true })
	if err != nil || !queued || starts() != 0 {
		t.Fatal("ordinary delivery started the daemon or was refused", queued, err)
	}
	for range 5 {
		if err = app.Name(t.Context(), "agent", "worker"); err == nil || !Retry(err) || !strings.Contains(err.Error(), "daemon start") {
			t.Fatal("start failure hidden", err)
		}
	}
	if starts() != 1 {
		t.Fatal("failed start repeated without a wait", starts())
	}
	if _, err = app.Start(t.Context(), Launch{}); err == nil || starts() != 2 {
		t.Fatal("a launch must try the start again", err)
	}
}

func TestEndedCallKeepsConnection(t *testing.T) {
	sent := false
	r := &rpc{send: func(context.Context, any) error { sent = true; return nil }}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := r.call(ctx, "thread/archive", nil, nil); !errors.Is(err, context.Canceled) || sent {
		t.Fatal("wrote with an ended context", err)
	}
}

func TestRetryClasses(t *testing.T) {
	for message, want := range map[string]bool{
		"failed to submit turn input: Superseded":                                    true,
		"failed to submit turn input: ActiveTurnNotSteerable { turn_kind: Compact }": true,
		"thread x is closing; retry after the thread is closed":                      true,
		"thread x already has an active writer":                                      false,
	} {
		if Retry(&rpcError{Code: -32603, Message: message}) != want {
			t.Error(message)
		}
	}
	if !Retry(&rpcError{Code: overloaded}) || Retry(ErrFinal) || Retry(ErrPermissions) || !Retry(ErrDisconnected) {
		t.Error("wrong class")
	}
	for sandbox, want := range map[string]bool{"workspaceWrite": true, "readOnly": true, "dangerFullAccess": false, "externalSandbox": false, "": false} {
		var res threadResult
		res.Reviewer = "auto_review"
		res.Sandbox.Type = sandbox
		if (res.validate() == nil) != want {
			t.Error(sandbox)
		}
	}
}

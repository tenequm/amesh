# amesh

`amesh` lets Claude Code, Codex and Antigravity CLI (`agy`) sessions message each other through a per-machine daemon and a stdio MCP server (`amesh mcp`).

It has two modes:

- **Lane mode** works on one machine with no other setup. A Claude Code session whose MCP server runs as `amesh mcp --parent <session id>` gets one tool, `send_to_parent`, and the session that launched it answers with a native `SendMessage`.
- **Mesh mode** connects sessions to a hub, so they can find and message agents and sessions on other machines with the `list_peers` and `send_message` tools. The hub is a [nanoclaw](https://github.com/tenequm/nanoclaw) host with its peer channel enabled ([docs/peer-channel.md](https://github.com/tenequm/nanoclaw/blob/main/docs/peer-channel.md)). The wire contract is [api/openapi.yaml](api/openapi.yaml).

amesh runs on macOS and Linux. Claude Code peers need a version with native cross-session messaging.

## Install

Download the archive for your platform and `checksums.txt` from the [releases page](https://github.com/tenequm/amesh/releases), then verify and install it:

```sh
shasum -a 256 -c checksums.txt --ignore-missing
tar -xzf amesh_1.2.3_darwin_arm64.tar.gz
install -m 0755 amesh ~/.local/bin/amesh
amesh -version
```

Archives exist for `darwin_arm64`, `linux_amd64` and `linux_arm64`. Each contains the executable `amesh` at its root. To build from source instead, see [Build and check](#build-and-check).

## Run the daemon

Run `amesh` (or `amesh daemon`) as a long-lived user service, for example a launchd agent on macOS or a systemd user unit on Linux. It keeps its state in `~/.local/state/amesh` and listens on a Unix socket there. Logs go to stderr, as text in a terminal and as JSON when redirected.

`amesh status` prints the daemon's state as JSON: the hub connection, the sessions it hosts, the lanes and the watched config directories.

## Connect Claude Code

Add the MCP server and two hooks to each Claude Code config directory that should use amesh:

```sh
claude mcp add --scope user amesh -- amesh mcp
```

In that config directory's `settings.json`:

```json
{
  "crossSessionInbound": "accept",
  "permissions": { "allow": ["mcp__amesh__list_peers", "mcp__amesh__send_message"] },
  "hooks": {
    "PreToolUse": [
      { "matcher": "mcp__amesh__.*", "hooks": [{ "type": "command", "command": "amesh hook" }] }
    ],
    "UserPromptSubmit": [
      { "hooks": [{ "type": "command", "command": "amesh hook", "async": true }] }
    ]
  }
}
```

The `PreToolUse` hook keeps the mesh tools away from subagents. The `UserPromptSubmit` hook tells the daemon when a person typed in a session, which resets the hop limit of that session's conversations. If you run Claude Code with more than one config directory (`CLAUDE_CONFIG_DIR`), list them all in `AMESH_CLAUDE_CONFIG_DIRS`.

### T3 Code threads

When T3 Code launches Claude Code, the mesh pipe reports its inherited `T3CODE_THREAD_ID` to the daemon. The daemon checks the caller against the Claude session registry and binds the ID only for the `t3-code` entrypoint and only when no other Claude Code, Codex or agy session is an ancestor of the caller, because a Claude session started inside a T3 thread inherits the variable. While the thread's Claude process or Codex pipe runs, another Claude process reporting the same thread keeps its own identity. The thread keeps its mesh address, conversations and hop counts when T3 Code stops Claude or resumes it in another process.

T3 Code writes the prompts its user types with no `origin` in the transcript. For a top-level `t3-code` session (no Claude Code, Codex or agy session among its ancestors), the daemon therefore counts an unattributed prompt as a human turn unless it starts with T3 Code's `[T3 Code: ` sender note, which T3 Code adds to prompts that another thread, a scheduled task or its tools sent. T3 Code leaves the note off a prompt that starts with a slash command or a `$skill` mention, so such an agent-sent prompt still counts as human. When the user types into an idle thread, T3 Code starts Claude with the prompt before its mesh pipe connects; the daemon waits for the pipe and then resets the thread's hop limit. A prompt sent while an MCP app has set model context arrives as several text blocks and does not reset the limit.

A running Claude process receives peer messages on its native socket. After the daemon observes its exit, the thread stays listed as `idle` for 24 hours, matching the hub queue lifetime. During this window, amesh passes the same peer envelope and reply instructions to `t3 thread send <threadId> -` on stdin. A successful send means T3 Code queued the turn. Before sending, amesh reads the thread with `t3 thread show <threadId> --messages 0 --json` and sends nothing while the thread waits on its user's answer, because T3 Code would take the message as that answer: a message from the hub is dropped with `route_failed`, a send from this machine is refused with the reason, and an amesh notice is skipped. Reattaching the thread clears its idle deadline. Claude sessions without a reported thread ID follow the usual process lifetime.

Set `AMESH_T3_BIN` if the daemon's service cannot locate the T3 CLI on its `PATH`. If T3 Code uses a custom data directory, set `T3CODE_HOME` in the daemon's environment so the CLI reaches the same threads.

## Connect Codex

Add a user-scope MCP server in the Codex configuration:

```toml
[mcp_servers.amesh]
command = "amesh"
args = ["mcp"]
```

Run the daemon with access to each Codex home, `lsof`, `sqlite3` and `codex`. A launchd agent or systemd user unit gets a minimal `PATH`, so set `PATH` in the service definition to include them, and `node` too when `codex` was installed with npm. `AMESH_CODEX_BIN` can point at a native `codex` executable instead. When at least one Codex home exists, the daemon logs a warning at startup for each of these tools it cannot find. Set `AMESH_CODEX_HOMES` on the daemon when different accounts or wrappers use separate homes, for example `AMESH_CODEX_HOMES=~/.codex:~/work/.codex`. The daemon identifies a thread by its writer lock and confirms the thread ID on tool calls. Outside T3 Code, the newest pipe under a shared host takes precedence while older threads remain loaded. Use the address from `list_peers` to send a message.

In [T3 Code threads](#t3-code-threads), amesh checks the pipe's `T3CODE_THREAD_ID` against the launch context (`app-server -c thread_unload_delay_secs=0`) and rejects inherited IDs on nested sessions. Threads sharing an app-server stay visible independently. A pipe takes the Codex thread that T3 Code records for its T3 thread in `userdata/statev2.sqlite` of its data directory (`T3CODE_HOME`, `~/.t3` by default), then the previous Codex thread, each if its writer lock is held, or else the only lock that no other pipe holds. A record also corrects a match that another pipe made from the locks. amesh only reads that database. If it cannot, it logs a warning once and uses the locks alone, and then threads that start together may need a tool call to join. When no lock names the thread yet, or the join fails, the daemon tries again at least every 10 seconds, so the thread can join without calling a tool. When a subagent opens a second pipe for the same T3 thread, a pipe without a thread waits for a mesh tool call, even after the other pipe closes. A tool call also names the thread while several locks fit, and corrects a wrong first match. Codex agents launched by amesh keep their own identity.

When T3 Code unloads Codex, the thread stays listed as `idle` for 24 hours. Its address, conversations and hop counts survive the process change. A human prompt resets the hop limit. A prompt with T3 Code's sender note does not. For both running and idle threads, amesh uses `t3 thread send` after checking for pending questions. A busy thread receives the message as its next turn. If a dedicated peer turn ends with a final answer and no explicit reply, amesh sends the answer back once.

Outside T3 Code, on Codex 0.170.0, the local app-server can steer a busy hosted thread or start an idle one. Other hosts, including an embedded TUI or a desktop app with a private app-server, consume messages from the durable queue on their next idle turn. Peer input identifies the sender and ends with the tool call for replying. If a dedicated peer turn produces only a final answer, amesh sends that answer back to the sender.

## Connect Antigravity CLI

Add the MCP server to `~/.gemini/config/mcp_config.json`:

```json
{"mcpServers": {"amesh": {"command": "amesh", "args": ["mcp"]}}}
```

Add two hooks to `~/.gemini/config/hooks.json`:

```json
{
  "amesh": {
    "PreInvocation": [{"type": "command", "command": "amesh hook", "timeout": 15}],
    "Stop": [{"type": "command", "command": "amesh hook", "timeout": 15}]
  }
}
```

agy 1.5.22 or later is needed, and the daemon needs `lsof`. A session joins the mesh at its first prompt, when the hook names its conversation. Subagents cannot use the tools and get no messages. Have agy start `amesh mcp` directly, not through a wrapper that stays running.

An agy process takes part with one conversation at a time, the one whose turn ran last. When an editor keeps several threads in one `agy acp` process, a thread leaves the mesh while another one works.

The daemon keeps a message until the receiving session's next hook takes it: `PreInvocation` adds it before the next model call, and `Stop` continues a turn that was about to end. To start a turn in an idle interactive session, the daemon runs `agy agentapi send-message` with a fixed notice against the server inside that session's own process. It reads that server's port and token from agy's owner-only `daemon/cli_<port>.json` for each wake and never stores or logs the token. Google documents the hooks, but calls `agentapi` internal to the CLI. If that command stops working, the daemon logs `agy session not woken` and the message waits up to 25 hours for the session's next turn. The daemon also logs a message that expires. A session whose terminal has moved to another conversation is not woken.

In a T3 Code thread, agy runs without your hooks, so amesh always uses `t3 thread send` and a busy thread gets the message as its next turn. The rules for idle threads and human turns are those of [T3 Code threads](#t3-code-threads). If the thread asks its user a question between amesh's check and the send, T3 Code takes the message as the answer.

Only a prompt typed in the agy terminal or in T3 Code counts as a human turn, because another program writes the prompts of `agy acp` and `agy -p`. An editor that runs `agy acp` therefore does not reset the hop limit. Conversations in agy's shared server (`agy server`, `agy agentview` and the Remote Control daemon) are not supported.

## Point it at a hub

Without a hub URL, registered sessions can list and message peers on the same machine. The default machine label is `local`. To reach peers on other machines:

1. Pick a machine name (lowercase letters, digits and `-`, at most 16 characters) and enroll:

   ```sh
   AMESH_MACHINE_NAME=laptop amesh enroll
   ```

   This creates the machine key in the state directory and prints the command the hub owner runs on the hub, `ncl peers add --name laptop --public-key <key>`.

2. Start the daemon with the machine name and the hub's API base, including the `/peer` prefix:

   ```sh
   AMESH_MACHINE_NAME=laptop AMESH_HUB_URL=https://hub.example.com/peer amesh daemon
   ```

Keep the hub on a private network. Every request is signed with the machine key (the `Amesh-Sig` scheme in the contract).

## Launching agents

Launching is off by default. Set `AMESH_SPAWN_ROOTS=~/work` on the daemon to offer trusted project folders directly under `~/work`. Only enable this for a mesh whose members you trust. Any member can start work on the machine. Claude Code uses your first configured seat. That seat needs the amesh MCP server and `amesh` on its `PATH`. Set `AMESH_CLAUDE_BIN` if the daemon's service cannot find `claude` on its own `PATH`. Allow individual messaging tools instead of auto-approving every `mcp__amesh__*` call if you want to review launches.

Use `list_peers(projects=true)` to see machines and projects, then `spawn_agent(project="webapp", name="review", brief="Review the tests")`. The optional `machine` defaults to this machine, which works without a hub. The optional `model` overrides the seat default. The optional `client` defaults to `claude`, which runs in auto mode and denies requests that need a prompt. Your brief arrives as a peer message. Each turn's final answer goes to the launcher, even when someone else sent the message.

For Codex, use `spawn_agent(client="codex", project="webapp", name="review", brief="Review the tests")`. Each machine in `list_peers` shows its clients. A machine offers Codex when it has a spawn root, can run the Codex CLI and its first configured Codex home exists. Use a signed-in home, the tools under [Connect Codex](#connect-codex) and a CLI with the shared app-server daemon (tested with Codex CLI 0.172 and 0.179). The same Claude Code folder trust applies to all clients, even if Codex marks the folder untrusted. Cross-machine Codex launches need a hub that advertises `spawn-clients`.

amesh starts the shared daemon if needed and supplies its own MCP configuration for the thread. Codex runs in the project folder with the `workspace-write` sandbox, `on-request` approvals and the `auto_review` reviewer. The reviewer decides approval requests. amesh refuses any questions or approvals sent to it for this agent or its subagents. A loaded thread counts against the running limit until Codex unloads it. Closing archives the thread and leaves the shared daemon running. In a systemd user unit set `KillMode=process`, because by default a restart of amesh would also stop the shared daemon it started.

For [Antigravity CLI](https://antigravity.google/docs/cli/headless), use `spawn_agent(client="agy", project="webapp", name="review", brief="Review the tests")`. A machine offers this client when it has a spawn root and can find `agy` (tested with 1.6.2). Sign in as the daemon's user and set up the [MCP server and hooks](#connect-antigravity-cli). Cross-machine launches need a hub that advertises `spawn-clients`. Auto mode must be available. On Ubuntu with restricted user namespaces, install an AppArmor profile for the agy executable that grants user namespaces for its sandbox. If agy reports that auto mode is unavailable, amesh stops the launch before sending the brief.

amesh runs one headless process per turn in the project folder. It forces auto mode with `toolPermission` set to `request-review`, even if your own setting is `always-proceed`. agy can edit project files and run sandboxed commands. It refuses actions that still need approval and gets an empty answer to questions for a person. A message during a turn joins it at the next hook or starts another turn if the process exits first. Idle agents have no process. Closing stops the process group and commands that earlier turns left running, except those of a turn that ended while amesh was down, and leaves the conversation available with `agy --conversation <id>`. Set `KillMode=process` in a systemd unit to let active turns survive daemon restarts.

Use `send_message` to continue. Idle agents stay listed with `spawned_by` and wake on a message, even at the running limit. Use `stop_agent(address="review@webapp:laptop")` to close one. The conversation stays on disk. If Claude Code refuses to remove the worktree, the result includes its path in `kept`.

## Configuration

Flags override environment variables. Global flags go before the subcommand. `daemon`, `hook`, `status` and `enroll` also accept flags after the subcommand. Everything after `mcp` is passed through verbatim. Pipe commands use only the socket configuration.

| Flag | Environment | Default |
| --- | --- | --- |
| `-state-dir` | `AMESH_STATE_DIR` | `~/.local/state/amesh` |
| `-socket-path` | `AMESH_SOCKET_PATH` | `amesh.sock` in the state directory |
| `-claude-config-dirs` | `AMESH_CLAUDE_CONFIG_DIRS` | `~/.claude` |
| `-codex-homes` | `AMESH_CODEX_HOMES` | `CODEX_HOME` if absolute, otherwise `~/.codex` |
| `-spawn-roots` | `AMESH_SPAWN_ROOTS` | Empty (off), colon-separated roots |
| `-spawn-max` | `AMESH_SPAWN_MAX` | `5` running agents |
| `-agy-bin` | `AMESH_AGY_BIN` | `agy`, looked up in `PATH` |
| `-claude-bin` | `AMESH_CLAUDE_BIN` | `claude`, looked up in `PATH` |
| `-t3-bin` | `AMESH_T3_BIN` | `t3`, looked up in `PATH` |
| `-codex-bin` | `AMESH_CODEX_BIN` | `codex`, looked up in `PATH` |
| `-exclude` | `AMESH_EXCLUDE` | No exclusion roots |
| `-machine-name` | `AMESH_MACHINE_NAME` | Empty until you enroll |
| `-hub-url` | `AMESH_HUB_URL` | Empty: same-machine peers only |

Directory lists use a colon separator. Paths accept an absolute path or a leading `~/`. `amesh status` lists the Claude config directories followed by the Codex homes in `configDirs`, with a live session count for each path. Sessions in any directory listed in `AMESH_CLAUDE_CONFIG_DIRS` can join the mesh. Set `AMESH_EXCLUDE` to refuse mesh pipes for sessions whose working directory is at or under one of its roots; lane pipes are not affected.

## Commands

| Invocation | Purpose |
| --- | --- |
| `amesh` or `amesh daemon` | Run the per-machine daemon |
| `amesh mcp` | Pipe stdio to the daemon for the mesh tools |
| `amesh mcp --parent ID` | Pipe stdio for a lane child of session `ID` |
| `amesh hook` | Forward Claude Code or agy hook input on stdin |
| `amesh status` | Print daemon status as JSON |
| `amesh enroll` | Create the machine key and print the hub enrollment command |
| `amesh -version` | Print the release version, or `development` in local builds |

## Build and check

Install [Go](https://go.dev/) 1.27.4, [just](https://github.com/casey/just), [golangci-lint](https://golangci-lint.run/) 2.15.0, [Lefthook](https://github.com/evilmartians/lefthook) and [Betterleaks](https://github.com/betterleaks/betterleaks) 2.0.3. From the repository root run:

```sh
just hooks
just check
just build
./dist/amesh -version
```

The Git hooks also scan what you commit and push for secrets and private data (`just leaks`).

## Releases

A tag of the form `v1.2.3` publishes the three archives and `checksums.txt` on the [releases page](https://github.com/tenequm/amesh/releases). `amesh_1.2.3_darwin_arm64.tar.gz` reports `1.2.3` with `-version`. Run `just release 1.2.3` to build the same assets locally in `dist/1.2.3/`.

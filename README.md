# ⚡ Fulcrum

English · [简体中文](README.zh-CN.md)

> “Give me a fulcrum, and I shall move the world.”

Fulcrum lets you delegate work on your computer to a personal assistant backed by a dynamic multi-Agent CLI worker pool. You provide a goal, the material it can use and the decisions you want to keep. The assistant dynamically spawns and orchestrates local CLI instances (Claude Code, Codex, Gemini CLI, or custom `AgentCliAdapter` plugins) within your concurrency budget, follows up across turns and returns the result to the original conversation. A deliverable can be a written answer, a file or an action completed on your behalf.

For example, “Compare these three supplier quotes. I need delivery by Monday. Give me a recommendation and ask me before placing an order.” If only one supplier meets the deadline, the assistant recommends it directly. If meeting the deadline would exceed your budget, it explains the price and delivery trade-off and asks you to choose. The assistant must stop any action you have forbidden.

Pair a private WeChat or Feishu conversation to delegate work, answer decisions and receive the result in the same chat. The assistant runs on your workstation. The local Web interface provides setup, direct chat and execution history.

[![MIT license](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-blue.svg)](pyproject.toml)

## Quick start

From a source checkout on macOS or Linux, Python 3.9+ is enough to open the cockpit. Use the commands below as an ordinary user. For a first installation as Linux root, see **Server account** below. Fulcrum uses the Python standard library and serves its own HTML, CSS and JavaScript.

```sh
mkdir -p ~/workspace
cd ~/workspace
git clone https://github.com/Jaysong2012/fulcrum.git
cd fulcrum
python3 -m fulcrum serve
```

Web listens exclusively on loopback, by default `127.0.0.1:7788`. Use the local browser for setup or direct assistant chat. An optional `adapters.web.auth_token` adds authentication for local clients. To test a remote instance, run `ssh -N -L 127.0.0.1:7788:127.0.0.1:7788 user@server` on your computer and open the local address below. When upgrading an installation that used an external listener, set `adapters.web.host` to `127.0.0.1` or `::1` and restart.

1. Open **http://127.0.0.1:7788**. On a fresh installation Fulcrum sends one short model request per installed CLI from an empty temporary directory, with a 30-second timeout per client. These requests may count toward your account usage. A successful reply opens chat using the CLI’s existing login, endpoint and default model. Codex runs the fleet when it is the only working client. When both work, Claude Code is the default and individual seats can use Codex.
2. If the check fails, sign in to the CLI under the account running Fulcrum and select **重新检测本机 CLI** in Settings. To use a managed gateway, enter its **Base URL**, **API Key** and **model ID**, select Messages (Claude Code) or Responses (Codex), then select **保存并准备环境**. Setup reuses installed clients and installs missing ones via npm. The default fleet has one assistant, three workers, `full_auto` permissions and `~/workspace`.
3. Once setup is ready, the assistant conversation opens. Send your request there. Decisions and results return to the same conversation. Open **执行记录** in the sidebar to inspect the work. A short first goal verifies inference with your gateway.

Try asking “Read the fulcrum README and tell me what this project does and how to start it.” The checkout above is inside the default workspace. For another Git checkout, give the assistant its absolute path so the kernel can prepare an isolated worktree.

For a remote trial, keep the server running, for example in tmux. If local port 7788 is busy, forward local port 7789 and open `http://127.0.0.1:7789`. For Responses alone, enter the API prefix to which the client appends `/responses`, usually ending in `/v1`. Use separate gateway entries for protocols with different prefixes or model IDs.

### Connect your phone

Install the channel extras from the repository root and start the service with the same Python environment. You can also install just `.[wechat]` or `.[feishu]`.

```sh
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -e '.[wechat,feishu]'
python3 -m fulcrum serve
```

Open **设置 → 手机渠道** in the local Web interface.

- **WeChat** — Request a QR code, scan it with your personal account and confirm on your phone. If WeChat displays a pairing code, enter it on the local page. Once paired, send `/status` in the assistant chat to establish the reply context.
- **Feishu** — Select **连接飞书** and scan the QR code or open the Feishu authorization page. Confirm creation of your personal bot. If prompted to confirm your identity again, use the same Feishu account. Once the settings page shows **已绑定**, send `/status` privately to the bot. Feishu issues the app credentials. The workstation initiates all connections.

**Existing organization apps.** An operator can set `FULCRUM_FEISHU_APP_ID` and `FULCRUM_FEISHU_APP_SECRET` in the service environment. Members can then select **组织应用** and authorize with their own account. Enable the bot, grant `im:message.p2p_msg:readonly` and `im:message:send_as_bot`, select long connection mode, subscribe to `im.message.receive_v1` and publish the app to the intended members.

Each channel accepts private text from its paired owner. Delegate in plain language and reply with `/approve <id> [choice]` or `/reject <id> [reason]`. Keep the workstation and service online to receive notifications. Bindings persist in the workstation data directory under `channels/`. Unlink the account from the same settings page. Each new pairing has its own delivery destination.

### Server account

For a fresh installation as Linux root, place the code in a root-managed, service-readable directory such as `/opt/fulcrum` and run `python3 -m fulcrum serve` there. On systems with `useradd`, the first `init`, `serve`, `setup` or bootstrap script creates or reuses a system account named `fulcrum`. A new account has a non-login shell and home `/var/lib/fulcrum`. The kernel drops root privileges and supplementary groups before running Web, package installation or agent CLIs. Ordinary users run under their own identities. CLI detection runs as the service user. A newly created service account needs its own CLI login or gateway configuration.

The new account uses `/var/lib/fulcrum/.fulcrum/config.json` and `/var/lib/fulcrum/workspace`. Enter the generated `adapters.web.auth_token` in the Web connection dialog on first use. For tasks that modify Fulcrum itself, use a separate Git checkout in the service account’s workspace and keep the administrator installation root-owned. For a fresh ordinary-user installation on a shared host, `python3 -m fulcrum init --with-token` generates a token. An empty token allows other local processes to call the Web API.

Existing root-owned installations with all seats explicitly using or inheriting `safe` or `read_only` can continue under root. To test a separate instance alongside one, run `python3 -m fulcrum --config /var/lib/fulcrum/.fulcrum/config.json serve --port 7789` from the root-managed checkout and configure the gateway there. Each instance has its own credentials, database and worktrees. Stop the old service and back it up before migrating existing history.

### Configure the kernel in natural language

Ask the assistant in chat, for example “Set max concurrent workers to 4”, “Add a reviewer profile using Codex”, “Change the primary model to my-model”, or “Set the planning budget to 20 turns”. The kernel validates, persists and reports the change. You can also ask about the current configuration.

This covers `agents` (enable/disable, binary path, default model, gateway protocols), reusable `profiles` (role/agent/model/effort/prompt presets), `execution` (`max_concurrent_workers`, `default_agent`, `idle_warm_sec`, `auto_release`), gateway profiles, Web, plugins and storage paths. Legacy `fleet.workers` configurations are automatically migrated into `profiles` and `execution.max_concurrent_workers`. To rotate a key, ask in chat and enter its value in the private field on the authorization card. Changing a gateway’s Base URL or proxy also requires its credentials. Gateway-specific environment settings, including custom authentication headers, apply to their original destination. Specify any overrides needed for the new destination. Sensitive changes show the proposed fields for approval. The service reloads approved startup changes and restores the preceding configuration on startup failure. Changing the data directory switches the active state database. The advanced forms remain available.

For interactive installation, run `bash scripts/bootstrap.sh` from the checkout, or use `python3 -m fulcrum setup`. The script can install the selected CLIs via npm, create the workspace and write the configuration. Run `python3 -m fulcrum doctor` to check readiness. An editable install (`python3 -m pip install -e .`) also makes the `fulcrum` command available from other directories.

The CLI checks `--config` first, followed by `FULCRUM_CONFIG`, an existing `./config.json`, then `~/.fulcrum/config.json`. Fulcrum writes the configuration with mode `0600` and supports environment references such as `${ANTHROPIC_API_KEY}` for gateway keys. [Example configuration](config.example.json)

### Customize agents and dynamic profiles

Configure the assistant in `fleet.chief`, registered CLI adapters in `agents.<id>`, pool budget in `execution`, and reusable worker presets in `profiles.<id>` (either via Web **设置** or natural language). Use `system_prompt` to add a specialty, working preferences or a reporting format. An empty inline field selects `system_prompt_file`. Leaving both empty uses the built-in prompt alone. Both sources accept `{seat_name}` and `{task_id}`. Kernel rules take precedence when instructions conflict.

Set `workspace` on a profile or the assistant to override the global `workspace_root`. Work orders accept a repository name under the workspace or an absolute Git checkout path. The service account needs permission to create branches and worktrees in that repository. Different tasks in the same goal can run concurrently on different CLIs (e.g. Claude Code, Codex, Gemini CLI, or custom registered adapters). [Assistant kernel design and capability inventory (Chinese)](docs/ASSISTANT_KERNEL.zh-CN.md)

## Delegate a goal or manage dynamic CLI instances from the CLI

With the server running (`python3 -m fulcrum serve`), you can delegate a durable multi-step goal, inspect/probe registered Agent CLIs, or spawn and control dynamic worker instances directly:

```sh
# Inspect and live-probe registered Agent CLI adapters
python3 -m fulcrum agents list
python3 -m fulcrum agents probe

# Recommended: delegate a durable goal managed end-to-end by your personal assistant
python3 -m fulcrum goal create \
  --brief "Compare the supplier quotes in my workspace and write a recommendation" \
  --boundary "Read the quotes and prepare a draft. Ask me before contacting a supplier."

python3 -m fulcrum goal list

# Or: spawn and manage a dynamic worker CLI instance directly
python3 -m fulcrum worker spawn --agent codex --model gpt-5-codex --effort high \
  --repo my-repo --title "Review test coverage" \
  --prompt "Inspect the tests and report one important untested behavior."
python3 -m fulcrum worker list
python3 -m fulcrum worker read <instance_id>
python3 -m fulcrum worker stop <instance_id>
python3 -m fulcrum worker release <instance_id>
```

Within a delegated goal, sequential tasks targeting the same repository automatically reuse the goal's feature branch and worktree, while concurrent tasks on the same repository isolate onto separate worktrees. Before the next batch the kernel applies each child’s file changes to the goal worktree. Conflicts require a verified integration work order before delivery. After reviewing changes, run `python3 -m fulcrum worktree-clean --task-id <task_id>` to remove a completed worktree.

## How it works

| Component | Current behavior |
| --- | --- |
| Seats and channels | Each worker can have its own role, runtime, permission mode and preferred gateway. Conversations are matched by seat and channel ID. A message for a different channel queues in SQLite when its seat is busy. Use distinct channel IDs across adapters. |
| Claude Code | On worker seats the runtime can inject a same-session follow-up into a running process, keep it warm after a conversational turn (five minutes by default), and resume a saved session. The default reuse window is 90 minutes, with rotation at 35 turns or 4 MB of Claude session history. |
| Codex CLI | Each turn sends its prompt on stdin to `codex exec --json`. Chats and goal planners resume their own threads. The kernel supplies current goal state on each planning turn and refreshes the status snapshot on each assistant chat turn. |
| Gateways | The cockpit can add, edit, reorder, pin and probe gateways. In automatic mode, recognized errors can put a gateway on cooldown and trigger one failover retry for the turn. The Claude driver also checks for known quota messages in otherwise successful responses. |
| Decisions and L3 | L1 records audits. L2 records owner decisions and authorizations. On Claude Code, a native `PreToolUse` hook blocks dangerous commands and secret-file reads synchronously before execution; stream monitoring and secret redaction cover all runtimes. |
| Storage and context | SQLite in WAL mode persists state; full worker reports are archived to `0600` files under `reports/` with bounded context summaries fed to the assistant. SSE streams live updates to the cockpit. |

The assistant can turn an owner's chat message into a durable goal without shell access. Solo goals open a feature worktree when the assistant's workspace is a Git checkout. From a directory containing repositories, the assistant can select the target before editing. A goal pauses after `runtime.max_planning_turns` planning turns (default 15). Resuming grants another planning budget.

Each gateway stores its native protocols in `protocols`, for example `["messages", "responses"]`. With both selected, enter the shared API root (optionally ending in `/v1`) and a model available through both protocols. The clients use `/v1/messages` and `/v1/responses` under that root. If the gateway uses separate prefixes or model IDs, add two single-protocol entries. For Responses alone, enter the API prefix to which Codex appends `/responses`. To use Codex on one seat, ask the assistant “Switch worker B to Codex”. Chat Completions is deferred until a native CLI supports it. Legacy gateway `provider` values remain readable. Automatic failover uses compatible endpoints. Older configurations infer the protocol from seat pins, recognizable model names, then the default runtime. HTTP 404 or 405 on the model listing establishes reachability. A completed model turn verifies inference.

The default `full_auto` mode passes `--dangerously-skip-permissions` to Claude Code and `--dangerously-bypass-approvals-and-sandbox` to Codex. Choose `safe` or `read_only` globally or per seat in advanced settings. Claude Code 2.1.353 rejects its skip-permissions flag under root. The dedicated service account can use full-auto mode.

Choose `managed` in advanced settings to use the local CLI’s native permissions. Claude Code can send a tool permission request to the original conversation. Codex runs through non-interactive `codex exec`. The tool permission card is currently available for Claude. For decisions you reserved in the goal, Fulcrum records your answer and returns it to the assistant to continue the work.

Claude's `safe` mode preapproves specific common verification commands, including `git status`, `pytest -q`, `python3 -m unittest discover -s tests` and `npm test`. Running tests executes the workspace's code. When Claude requests permission for a tool, the original conversation shows its input. Your answer applies once to the waiting CLI call. Cancellation or restart expires the request. Read-only seats keep Bash disabled.

### Local chat commands

The kernel handles these commands directly for messages marked as coming from the owner across Web and any attached IM adapter.

| Command | Effect |
| --- | --- |
| `/goal <brief> \| <scope>` | Delegate a new durable goal from the current chat channel. |
| `/goals` | List recent delegated goals, task progress and pending request IDs. |
| `/todo` | List pending L2 decisions and authorizations. |
| `/approve <id> [note]`, `/reject <id> [reason]` | Sign off (defaults to recommendation) or reject a pending L2 item directly in chat. |
| `/status` | Show concurrency budget, registered Agent CLIs, active dynamic instances, goal counts, adapters, active gateway and pending decision count. |
| `/workers` | Show concurrency budget, registered Agent CLIs and active dynamic instances (`instance_id`, `agent_id`, `model`, `status`, `keep_open`). |
| `/agents` | Show registered Agent CLI adapters (`/agents probe` runs live probes). |
| `/gateway`, `/gateway auto`, `/gateway <id>` | Probe gateways, restore automatic selection, or pin compatible protocols to a configured gateway. Other protocols continue automatic selection. |
| `/stop` | Stop the selected seat (pausing any active goal turn) and clear its queued messages. |
| `/new` | Stop the selected seat, clear its queue and start fresh in the current channel. |

### Connect another channel

Web, WeChat and Feishu are bundled. To connect another service, implement `ChannelAdapter` to translate incoming messages and deliver replies. The example has hooks for polling and sending. Supply the calls to your service's API. [Example adapter](examples/custom_adapter_example.py)

To load the example when starting from the repository root, include this fragment in your configuration and restart Fulcrum.

```json
{
  "adapters": {
    "plugins": [{
      "name": "example-im",
      "enabled": true,
      "entrypoint": "examples/custom_adapter_example.py:ExampleCustomIMAdapter",
      "settings": { "poll_interval_sec": 15 }
    }]
  }
}
```

## Operational limits

- Each session retains two raw CLI event segments of up to 4 MiB each. Conversations, goals, decisions, audits and complete reports are retained. To archive an installation, stop the kernel and back up its data directory, repositories and any external worktrees. A new data directory can hold the next period of activity.
- **Restart recovery.** Goals and pending requests persist in SQLite. A step interrupted during execution requires inspection before resuming. Queued seat chats resume from SQLite after restart.
- **Permissions and logs.** An authorization answer preserves the configured CLI sandbox. Claude’s PreToolUse hook denies matching calls before execution and returns feedback to the model. Codex monitoring reacts to CLI events and an operation may already have started. These checks cover recognized patterns. Filesystem and process isolation depend on the CLI sandbox and OS permissions. With guardrails enabled Fulcrum filters recognized secrets from its transcripts and stderr logs. Model clients and repositories manage their own files.

## Tests and roadmap

```sh
python3 -m unittest discover -s tests -v
```

The suite exercises dispatch, channel queues, failure callbacks, gateway selection, the Web API and worktree cleanup. The subprocess scenarios launch local scripts that emit representative Claude and Codex events. When Claude Code is installed, the suite also runs its native permission engine against a loopback Messages endpoint. These tests run without paid model calls. [Native CLI test](tests/test_claude_permissions.py) · [End-to-end scenarios](tests/test_end_to_end_scenarios.py)

The current kernel runs on one workstation. Web, WeChat and Feishu use the same kernel. Multi-node federation, additional runtimes, scheduled jobs and webhook triggers are roadmap items. [Architecture notes](docs/ARCHITECTURE.md)

## License

[MIT © 2026 Jaysong2012](LICENSE)

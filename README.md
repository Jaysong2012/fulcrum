# ⚡ Fulcrum

English · [简体中文](README.zh-CN.md)

> “Give me a fulcrum, and I shall move the world.”

Fulcrum is a **3-layer single-workstation Agent Kernel** that lets you delegate work to a personal assistant backed by a **multi-instance `LeaderPool`**, **first-class Projects & Multi-Workspace Registry**, and a **tiered read/write dynamic multi-Agent CLI `WorkerPool`**. You provide a goal, the material it can use and the decisions you want to keep. Layer 1 handles channels and 0-token workbench commands (`/board`, `/team`, `/done`, `/projects`, `#N` sign-off, message-recall emergency stop); Layer 2 coordinates concurrent, scope-isolated Leader shards (`owner:main`, `owner:project:<id>`, `owner:topic:*`, `owner:ch:*`, `ext:*`); Layer 3 dynamically spawns and verifies native coding CLIs (**Claude Code**, **OpenAI Codex**, **Google Gemini CLI**, or custom `AgentCliAdapter` plugins) within separate total and write quotas—automatically preparing an isolated Git worktree for every writable repository across linked projects—with automatic `required_checks` 2-round repair and L2 circuit breaking.

For example, “Compare these three supplier quotes. I need delivery by Monday. Give me a recommendation and ask me before placing an order.” If only one supplier meets the deadline, the assistant recommends it directly. If meeting the deadline would exceed your budget, it explains the price and delivery trade-off and asks you to choose. The assistant must stop any action you have forbidden.

Pair a private WeChat or Feishu conversation to delegate work, answer decisions and receive the result in the same chat. The assistant runs on your workstation. The local Web cockpit provides setup, direct chat, execution history, and a live dynamic multi-CLI instance view.

[![MIT license](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-blue.svg)](pyproject.toml)
[![Platform](https://img.shields.io/badge/Platform-macOS%20%7C%20Linux%20%7C%20WSL2-brightgreen.svg)](docs/QUICKSTART.zh-CN.md)

![Fulcrum 3-Layer Super Agent Workbench Cockpit](docs/assets/cockpit-instances.png)

<details>
<summary>📸 More Cockpit Screenshots (Multi-Topic Chat · Heterogeneous Triad Workers · L2 Decision Inbox · Automations & Blackboard)</summary>

![Chat & 0-Token /board](docs/assets/cockpit-chat.png)
![Heterogeneous Role-Based Workers](docs/assets/cockpit-workers.png)
![L2 Decision Inbox](docs/assets/cockpit-decisions.png)
![Automations, 4-State Items & Topic Locks](docs/assets/cockpit-ops.png)

</details>

## Quick start ([3-Minute Chinese Quickstart](docs/QUICKSTART.zh-CN.md))

> **Supported Platforms:** **macOS**, **Linux**, and **Windows WSL2** (native Windows is not supported). Fulcrum relies only on the Python 3.9+ standard library and serves its Web Cockpit and terminal `fulcrum chat` without any frontend build step.

### Option A: Install & run as an always-on background service (recommended, `uv` or `pipx`)

```sh
# Using uv (recommended; drop [all] for stdlib-only Web + CLI without WeChat/Feishu)
uv tool install "fulcrum-os[all] @ git+https://github.com/Jaysong2012/fulcrum.git"

# Or using pipx:
# pipx install "fulcrum-os[all] @ git+https://github.com/Jaysong2012/fulcrum.git"

# Install and start OS-native login daemon (macOS launchd / Linux systemd --user)
fulcrum service install

# Chat anytime from your terminal (auto-attaches to the running service)
fulcrum chat
```

### Option B: Run directly from a source checkout

```sh
mkdir -p ~/workspace && cd ~/workspace
git clone https://github.com/Jaysong2012/fulcrum.git
cd fulcrum
python3 -m fulcrum serve
```

Web listens exclusively on loopback, by default `127.0.0.1:7788`. Use the local browser for setup or direct assistant chat. An optional `adapters.web.auth_token` adds authentication for local clients. To test a remote instance, run `ssh -N -L 127.0.0.1:7788:127.0.0.1:7788 user@server` on your computer and open the local address below. When upgrading an installation that used an external listener, set `adapters.web.host` to `127.0.0.1` or `::1` and restart.

1. Open **http://127.0.0.1:7788**. On a fresh installation (and when clicking **重新检测本机 CLI**), Fulcrum concurrently probes Claude Code and Codex from empty temporary directories (30-second timeout per CLI; probe turns may count toward your account usage). Verified CLIs reuse their existing login, endpoint and default model immediately. When multiple CLIs work, `execution.default_agent` (default `claude`, falling back to the available engine) serves as the default, while any task or profile can dynamically select another registered CLI (`claude`, `codex`, `gemini`, or custom plugins). To run live probes across *all* registered CLIs—including Gemini CLI and custom plugins—use `fulcrum agents probe`, `/agents probe`, or Web **动态实例 → 探活全部 CLI** (`AgentCliRegistry.probe_all()`).
2. If the check fails, sign in to your CLI under the account running Fulcrum and click **重新检测本机 CLI** in **设置**. To route Claude Code or Codex through a managed gateway, enter its **Base URL**, **API Key** and **model ID**, select `Messages` (Claude Code) and/or `Responses` (Codex), then select **保存并准备环境**. Setup reuses installed clients and installs missing ones via npm. Default pool settings provide a personal assistant (`fleet.chief`), `execution.max_concurrent_workers: 3`, `full_auto` permissions, and `~/workspace`.
3. Once ready, the assistant conversation opens. Send your goal directly—decisions and final results return to the same conversation. Open **执行记录** to inspect delegated batches and reports, or **动态实例** to monitor and control live CLI workers.

Try asking “Read the fulcrum README and tell me what this project does and how to start it.” The checkout above is inside the default workspace. For another Git checkout, pass its absolute path so the kernel can prepare an isolated worktree.

For a remote trial, keep the server running (for example in `tmux`). If local port 7788 is busy, forward local port 7789 and open `http://127.0.0.1:7789`. For `Responses` alone, enter the API prefix to which Codex appends `/responses` (usually ending in `/v1`). Use separate gateway entries for protocols with different prefixes or model IDs.

---

## Minimal configuration & legacy migration

The CLI resolves configuration in order: `--config`, `FULCRUM_CONFIG`, an existing `./config.json`, then `~/.fulcrum/config.json`. Fulcrum saves configuration with mode `0600` and preserves `${ENV_VAR}` placeholders for gateway keys. See [config.example.json](config.example.json).

```json
{
  "node_name": "local-workstation",
  "workspace_root": "~/workspace",
  "agents": {
    "claude": { "enabled": true, "bin": "claude", "default_model": "", "gateway_protocols": ["messages"] },
    "codex":  { "enabled": true, "bin": "codex",  "default_model": "", "gateway_protocols": ["responses"] },
    "gemini": { "enabled": true, "bin": "gemini", "default_model": "", "gateway_protocols": [] }
  },
  "execution": {
    "max_concurrent_workers": 3,
    "max_write_workers": 3,
    "default_agent": "claude",
    "idle_warm_sec": 300,
    "auto_release": true,
    "detached_workers": true,
    "worker_idle_timeout_sec": 900,
    "worker_max_wall_sec": 3600,
    "multi_identity_enabled": false,
    "max_active_leaders": 6,
    "leader_idle_sec": 300,
    "leader_per_channel": false,
    "waterline": {
      "hot_compact_tokens": 160000,
      "hot_rollover_tokens": 260000,
      "cache_hot_window_sec": 270,
      "cold_idle_sec": 2700,
      "overnight_idle_sec": 14400
    }
  },
  "profiles": {
    "reviewer": {
      "agent": "codex",
      "model": "",
      "effort": "high",
      "permission_mode": "read_only",
      "role": "Code reviewer focused on correctness and regressions",
      "system_prompt": ""
    }
  },
  "gateways": {
    "pool": [
      {
        "id": "primary",
        "protocols": ["messages"],
        "model": "claude-sonnet-4-5",
        "base_url": "https://api.anthropic.com",
        "api_key": "${ANTHROPIC_API_KEY}"
      }
    ]
  }
}
```

- **`projects.<id>`**: First-class Projects & Multi-Workspace Registry persisted in `~/.fulcrum/config.json` (`name`, `description`, `notes`, `workspaces: [{path, label, primary, access: "read_write"|"read_only", default_branch}]`, `default_agent`, `default_checks`, `domains`). Globally visible to `owner:main`, each project opens its own concurrent `owner:project:<id>` workspace; single Workers spanning `project_id` + `linked_projects` automatically receive an isolated Git worktree per writable Git repo (never mutating `master`/`main` directly) plus L3 write blocking on `read_only` workspaces.
- **`agents.<id>`**: Enable/disable built-in (`claude`, `codex`, `gemini`) or custom registered CLI adapters, set binary paths, default models, managed gateway protocols, and `extra_args`.
- **`execution`**: Controls Layer 3 `WorkerPool` quotas (`max_concurrent_workers`, `max_write_workers`), fallback engine (`default_agent`), warm standby idle window (`idle_warm_sec`), idle auto-release (`auto_release`), detached runner mode (`detached_workers`), dual-threshold watchdog (`worker_idle_timeout_sec`, `worker_max_wall_sec`), optional multi-identity isolation (`multi_identity_enabled`, default `false`), Layer 2 `LeaderPool` concurrency & hygiene (`max_active_leaders`, `leader_idle_sec`, `leader_per_channel`), and `waterline` token thresholds.
- **`profiles.<id>`**: Optional reusable presets (`agent`, `model`, `effort`, `permission_mode`, `role`, `workspace`, `system_prompt`, `system_prompt_file`, `gateway_id`). Empty inline `system_prompt` falls back to `system_prompt_file`, and leaving both empty uses built-in kernel rules alone. Both accept `{seat_name}` and `{task_id}`.
- **`gateways.pool`**: Ordered N-gateway failover pool for CLIs that declare `gateway_protocols` (`messages` / `responses`).
- **Automatic legacy migration**: Existing configurations using `fleet.workers` or `runtime.claude_bin`/`codex_bin` load losslessly—`max_concurrent_workers` inherits the legacy worker count, `default_agent` normalizes `runtime.provider`, legacy workers are projected into `profiles.<id>` when `profiles` is omitted, and SQLite tables upgrade automatically in place without data loss.

### Configure the kernel in natural language

Ask the assistant in chat, for example:
- “Set max concurrent workers to 4”
- “Add a reviewer profile using Codex with high effort and read_only permissions”
- “Enable Gemini CLI with default model gemini-2.5-pro”
- “Change the primary gateway model to my-model”
- “Set the planning budget to 20 turns”

The kernel validates, persists and reports the actual changes across `agents`, `execution`, `profiles`, `gateways.pool`, Web, plugins, and storage paths. To rotate a secret, ask in chat and enter the value in the private field on the authorization card. Sensitive changes require L2 approval; approved startup changes reload automatically and roll back to the previous configuration if restart verification fails.

---

## CLI quick reference

With Python 3.9+ from the repository root (or after `python3 -m pip install -e .` using `fulcrum ...`):

| Command | Description |
| --- | --- |
| `python3 -m fulcrum init [--force] [--with-token]` | Generate a `0600` starter config and probe installed local CLIs. |
| `python3 -m fulcrum setup [--runtime ...] [--workers N] [--workspace DIR]` | Interactive bootstrap wizard (`scripts/bootstrap.sh`) to install CLIs and initialize config. |
| `python3 -m fulcrum doctor` | Run environment and configuration readiness self-checks. |
| `python3 -m fulcrum serve [--host 127.0.0.1] [--port 7788]` | Start Fulcrum Kernel, Web Cockpit, and enabled ChannelAdapters. |
| `python3 -m fulcrum service install\|start\|stop\|restart\|status\|logs\|uninstall` | Manage OS-native background daemon (macOS `launchd` / Linux `systemd --user`) with captured `PATH` and proxy env. |
| `python3 -m fulcrum chat [-m <text> \| <text...> \| --prompt-file <path>] [--project <id>] [--topic <slug>] [--channel <id>] [--seat <id>] [--attach \| --standalone] [--no-stream] [--history N] [--json]` | Interactive terminal REPL or single-shot CLI chat with Fulcrum Leaders (auto-attaches to running `serve` via HTTP+SSE or runs an embedded standalone kernel; supports `/project` & `/topic` shards, live tool telemetry, 0-token commands, and `#N` sign-offs). |
| `python3 -m fulcrum project list\|show\|add\|add-dir\|rm-dir\|rm ...` | Manage first-class Projects & multi-workspace bindings persisted in `config.json` (attach multiple Git repos or read-only reference directories per project). |
| `python3 -m fulcrum status [--json]` | Show live pool budget, registered Agent CLIs, active dynamic instances, goals, gateways and pending L2 items. |
| `python3 -m fulcrum board [--json]` / `team [--json]` / `done [--json]` | Show the 3-layer real-time workbench board (`/board`), `Leader → Worker` ownership tree (`/team`), or today's autonomous closure ledger (`/done`). |
| `python3 -m fulcrum leaders list [--all] [--json]` / `leaders stop <leader_key> [--json]` | Inspect Layer 2 Leader shards & capacity, stop a non-resident shard, or abort active turns on `owner:main`. |
| `python3 -m fulcrum agents list [--json]` | List all registered `AgentCliAdapter` engines, binaries, protocols and capabilities. |
| `python3 -m fulcrum agents probe [--agent <id>] [--timeout 15] [--json]` | Run live health/login probes concurrently across registered Agent CLIs. |
| `python3 -m fulcrum worker spawn [--project <id>] [--link-project <id> ...] [--agent <id>] [--model <m>] [--effort <e>] [--profile <p>] [--role architect\|coding\|review\|research\|audit] [--mode\|--exec-mode auto\|read\|write] [--tier t0\|t1\|t2] [--cr-scope full\|incremental] [--domain ...] [--require-check <cmd>] [--topic <key>] [--leader <leader_key>] [--worktree <strategy>] [--repo <r>] [--branch <b>] [--keep-open] [--title <t>] (--prompt <p> \| --prompt-file <path>)` | Spawn a dynamic worker CLI instance with optional first-class Project & linked multi-repo Git worktree isolation, role-based prompt routing, tiered read/write mode, `required_checks`, `topic_key`, and owning `caller_leader_key` (queues automatically at concurrency budget). |
| `python3 -m fulcrum worker list [--all] [--agent <id>] [--status <s>] [--project <id>] [--json]` | List dynamic worker instances (optionally filtered by primary or linked `--project`) with live health icons, elapsed/silent timers, current tool, and `keep_open`. |
| `python3 -m fulcrum worker read <instance_id> [--since N] [--json]` | Read live status, health vitals, `stderr_tail`, last output and monotonic `after_id` incremental stream events. |
| `python3 -m fulcrum worker watch <instance_id> [--interval 1.5] [--once] [--json]` | Live-tail a worker's health vitals, elapsed/silent counters, and streaming tool/thinking/guidance timeline in the terminal. |
| `python3 -m fulcrum worker guide <instance_id> <instruction> [--mode auto\|live_inject\|interrupt_resume\|followup] [--interrupt] [--json]` | Directly steer a running or paused worker (`live_inject` on Claude, `--interrupt` for interrupt-and-resume on Codex/Claude, or in-place `followup`). |
| `python3 -m fulcrum worker stop <instance_id> [--json]` | Stop a running worker instance cleanly and free its slot. |
| `python3 -m fulcrum worker release <instance_id> [--json]` | Clear `keep_open`, stop and permanently release an instance. |
| `python3 -m fulcrum worker keep-open <instance_id> [--off] [--json]` | Enable or disable idle-reclamation protection on an instance. |
| `python3 -m fulcrum goal create --brief <text> [--boundary <scope>] [--require-check <cmd>]` | Delegate a durable multi-step goal managed end-to-end by the personal assistant. |
| `python3 -m fulcrum goal list [--json]` / `goal show <id>` | List goals or inspect full detail, tasks, reports and decisions for one goal. |
| `python3 -m fulcrum goal note <id> --text <note>` | Append owner instructions to an active or waiting goal. |
| `python3 -m fulcrum goal pause <id>` / `goal resume <id>` | Pause an executing goal or resume an interrupted/failed goal. |
| `python3 -m fulcrum dispatch --title <t> --prompt <p> [--agent ...] [--profile ...] [--role architect\|coding\|review\|research\|audit] [--tier t0\|t1\|t2] [--cr-scope full\|incremental] [--domain ...] [--require-check <cmd>] [--worktree ...]` | Dispatch a standalone work order with optional role-based prompt routing, tier governance, and domain checklists. |
| `python3 -m fulcrum prompts list [--json]` / `prompts preview [--profile ...] [--role ...] [--tier ...] [--cr-scope ...] [--domain ...] [--full] [--json]` | Inspect the role/domain/tier catalog or dry-run render the exact layered system prompt without spawning a worker. |
| `python3 -m fulcrum worktree --task-id <id> --repo <r> [--branch <b>]` / `worktree-clean --task-id <id> [--force]` | Attach or clean up isolated Git worktrees for a task. |
| `python3 -m fulcrum todo` / `decision log-l1\|ask-l2\|resolve-l2` / `gateway [auto\|<id>]` | Inspect pending L2 items, record/resolve decisions, or inspect/pin the gateway pool. |
| `python3 -m fulcrum automation list\|add\|run\|runs\|rm` | Manage stdlib 5-field `cron`, `interval`, and signed `webhook` automations with optional 0-token `--precheck` gates. |

### Examples

```sh
# 1. Inspect and live-probe registered Agent CLI adapters
python3 -m fulcrum agents list
python3 -m fulcrum agents probe

# 2. Delegate a durable goal with an acceptance command
python3 -m fulcrum goal create \
  --brief "Audit test coverage in my-repo and fix the top edge case" \
  --boundary "Edit inside the isolated worktree only; ask before changing public APIs." \
  --require-check "python3 -m unittest discover -s tests"

# 3. Spawn and manage a dynamic worker instance directly
python3 -m fulcrum worker spawn \
  --agent codex --model gpt-5-codex --effort high \
  --worktree new_child --repo my-repo --keep-open \
  --title "Review edge cases" \
  --prompt "Inspect the tests and report one important untested behavior."
python3 -m fulcrum worker list
python3 -m fulcrum worker watch <instance_id>
python3 -m fulcrum worker guide <instance_id> "Focus on thread-safety edge cases first"
python3 -m fulcrum worker read <instance_id>
python3 -m fulcrum worker keep-open <instance_id> --off
python3 -m fulcrum worker release <instance_id>
```

---

## IM & chat commands (0-token)

Messages from the verified owner across Web, WeChat and Feishu support these instant slash commands without consuming model tokens, plus natural-language configuration edits:

| Command | Effect |
| --- | --- |
| `/board` | 0-token 3-layer real-time workbench status board (Layer 1 queues, Layer 2 LeaderPool occupancy, Layer 3 total & write quotas, pending L2 items, active topics; owner-only). |
| `/team` | 0-token `Leader → Worker` ownership hierarchy tree (owner-only). |
| `/done` | 0-token today's autonomous closure ledger (completed goals, worker tasks, L1 audits, resolved L2 decisions; owner-only). |
| `/projects` | 0-token listing of all registered Projects, their bound directories, Git branches, and read-write/read-only permissions (owner-only). |
| `/status` | Show concurrency budget, registered Agent CLIs, active dynamic instances, goal counts, adapters, active gateways and pending L2 count. |
| `/workers` | Show dynamic pool occupancy (`active/max`, queued count), registered CLIs and active `WorkerInstance` rows (`instance_id`, `agent_id`, `model`, `status`, `keep_open`). |
| `/agents` / `/agents probe` | List registered Agent CLI adapters or trigger live probes. |
| `/goal <brief> \| <scope>` | Delegate a new durable goal from the current chat channel. |
| `/goals` | List recent delegated goals, task progress and pending decision IDs. |
| `/items [status]` | List 4-state triage items (`needs_you` / `in_progress` / `waiting` / `done`). |
| `/topics` | Show active `TopicCoordinator` inflight reads, exclusive write locks, subscribers and redacted public blackboard. |
| `/todo` | List all pending L2 decisions, task gates and authorization requests (with `#N` quick-reply numbers). |
| `#N 1` / `#N 2` / `#N 拒绝 <reason>` | 0-token shorthand sign-off for a 5-section L2 decision card by stable short number `#N`. |
| `/approve <id> [note]` | Sign off on a pending L2 item (defaults to the assistant's recommendation). |
| `/reject <id> [reason]` | Reject a pending L2 item (terminates a goal gate, or fails only the blocked task on a task-level gate). |
| `/watch [instance_id]` | 0-token live Worker observer overview (health state, elapsed/silent seconds, current tool) or single-worker step timeline & `stderr` tail (owner-only). |
| `/steer <instance_id> [--interrupt] <instruction>` | Directly guide a Worker (`live_inject` on running Claude, `--interrupt` to interrupt & resume Codex/Claude preserving worktree & context, or `followup` on idle/done workers; owner-only). |
| `/inject <instance_id> <instruction>` | 0-token live hot injection into an active streaming worker (returns explicit hint to use `/steer --interrupt` on non-streaming CLIs like Codex). |
| `/gateway` / `/gateway auto` / `/gateway <id>` | Probe gateways, restore automatic failover, or pin compatible protocols to a gateway ID. |
| `/stop` | Stop the active turn in the current seat/conversation and clear its queue. |
| `/new` | Stop the active turn, clear its queue and start a fresh session in the current channel. |

---

## Web cockpit & HTTP API

The loopback Web Cockpit (`http://127.0.0.1:7788`) includes **7 global navigation views** plus an Orca-style sidebar **「📁 项目」 (Projects)** rail & dedicated Project Workspace with real-time SSE (`/api/events`) updates:

0. **Sidebar Projects & Project Workspace (`project`)** — Click **`+`** to launch the OS-native folder picker (macOS Finder / Linux `zenity`/`kdialog`, with clickable local browser fallback) and register any local directory or Git repo in one click (no mandatory form). Inside a project, click any workspace chip to toggle `read_write` / `read_only`, chat inside an isolated concurrent `owner:project:<id>` Leader shard (without blocking global `owner:main`), inspect project Workers, or dispatch a single Worker across linked projects with automatic per-repo Git worktree isolation.
1. **助理对话 (`chat`)** — Direct conversation with the personal assistant, multi-topic Leader switcher, 0-token quick commands, live Chief/Worker status strip with one-click jump to Observer, inline L2 decision cards, Chief 1-step `dispatch` (auto Git worktree isolation + 0-token direct delivery), and natural-language configuration.
2. **执行记录 (`goals`)** — Multi-step delegated goals, per-task worktree & integration status, archived `report.md` viewer, live stream telemetry and L1 audit history.
3. **动态实例 (`instances`)** — 3-Layer Super Workbench Cockpit: top KPI bar (Layer 2 Leader occupancy, Layer 3 total/write worker quotas, pending L2 `#N` counter), `Leader → Worker` ownership tree with shard Stop and one-click Observer links, registered Agent CLI grid with one-click live probe (**探活全部 CLI**), manual dynamic dispatch form with Role/Tier prompt preview, and live instance cards with health pills & elapsed/silent timers.
4. **Worker 观测台 (`observer`)** — Dedicated split-pane live observer & direct steering cockpit: left Worker queue sorted by suspected-stuck / waiting-permission / running status (including active Goal Planners), right real-time SSE stream (`init` / `thinking` / expandable `tool_use` & `tool_result` / `owner_guidance` / `stderr` tail) with 5-state health engine (`active` / `quiet` / `waiting_permission` / `verifying` / `suspected_stuck`) and sticky smart steering bar (`⚡ 实时热注入` for Claude, `🔄 打断并改向续跑` for Codex/Claude, `▶️ 续跑指导` for idle/done instances).
5. **决策与授权 (`decisions`)** — Inbox Zero queue for pending `goal`, non-blocking `task`, and `tool` L2 cards.
6. **自动化与黑板 (`ops`)** — Visual management for Cron/Interval/Webhook automations, 4-state triage items, and `TopicCoordinator` locks / redacted public blackboard.
7. **设置 (`setup`)** — Native CLI detection, ordered N-gateway pool CRUD, `agents` / `execution` (including optional `chief_effort`) / `profiles` editor, and WeChat / Feishu phone & team authorization pairing.

### Key Workbench, LeaderPool & Dynamic Dispatch APIs

| Endpoint | Purpose |
| --- | --- |
| `GET /api/projects[?inspect_git=1]` · `POST /api/projects` · `POST /api/projects/<id>` · `DELETE /api/projects/<id>` | List, 1-click register (path-only or full payload), update, or unregister first-class Projects persisted in `config.json`; returns `403` for `external_readonly`. |
| `POST\|DELETE /api/projects/<id>/workspaces` · `POST /api/projects/<id>/toggle-workspace` | Attach/detach additional directories or toggle `read_write` ↔ `read_only` on a workspace chip; returns `403` for `external_readonly`. |
| `POST /api/fs/pick-directory` · `GET /api/fs/browse[?path=...]` | Invoke the OS-native local folder picker (single-flight) or browse non-protected local directories for 1-click project onboarding; returns `403` for `external_readonly`. |
| `GET /api/leaders[?include_stopped=1]` | List Layer 2 Leader shards (`leader_key`, `scope`, `label`, `status`, `ctx_tokens`, `active_turns`, `is_resident`, `last_active_at`) and capacity (`active_count` / `max_active_leaders`); returns `403` for `external_readonly`. |
| `POST /api/leaders/<leader_key>/stop` · `POST /api/leaders/stop` | Stop a non-resident Leader shard or abort active turns on a resident shard (`{"leader_key": "..."}` supported); returns `403` for `external_readonly`. |
| `GET /api/workbench/board` · `/team` · `/done` | Return structured JSON + Markdown summary for the 3-layer status board, `Leader → Worker` hierarchy tree, and today's closure ledger; returns `403` for `external_readonly`. |
| `POST /api/recall` | Trigger 0-token message-recall emergency stop (`{"adapter", "channel_id", "message_id"}`), enforcing strict `session_scope` isolation (`403` on cross-scope recall). |
| `GET /api/agents[?probe=1&agent=<id>&timeout=15]` | List or live-probe registered Agent CLI adapters and capabilities. |
| `GET /api/instances[?include_released=1&agent=<id>&status=<s>&limit=50]` | List dynamic worker instances along with total/write/read worker counts and `queued_dispatches_count`. |
| `GET /api/instances/<id>[?since=0&include_stderr=1]` | Read live instance vitals (`health_state`, `elapsed_sec`, `silent_sec`, `current_tool`, `tool_calls_count`, `steering_hint`), scrubbed `stderr_tail`, last output, and unified SQLite `after_id` incremental stream events. |
| `POST /api/instances/<id>/guide` | Unified direct-steering endpoint (`mode`: `auto` \| `live_inject` \| `interrupt_resume` \| `followup`) supporting non-interrupting stdin injection on Claude, explicit `409` + interrupt-and-resume preserving worktree/context on Codex/Claude, and in-place follow-up on non-running instances; returns `403` for `external_readonly`. |
| `POST /api/instances/<id>/stop` | Stop a running instance cleanly. |
| `POST /api/instances/<id>/release` | Clear `keep_open`, terminate and release an instance slot. |
| `POST /api/instances/<id>/keep-open` | Toggle idle-reclamation protection (`{"enabled": true\|false}`). |
| `POST /api/instances/<id>/inject` | 0-token hot injection into an active worker with optional live `tier`, `domains`, and `required_checks` governance delta updates. |
| `POST /api/dispatch` | Dynamically dispatch a worker task with `title`, `prompt`, and optional `agent`, `model`, `effort`, `profile`, `worker_role` (`normal`\|`research`\|`architect`\|`coding`\|`review`\|`cr`\|`audit`\|custom), `exec_mode` (`auto`\|`read`\|`write`), `tier` (`t0`\|`t1`\|`t2`), `cr_round`, `max_cr_rounds`, `cr_scope` (`full`\|`incremental`), `domains`, `base_ref`, `prior_review_summary`, `verification_evidence`, `required_checks`, `topic_key`, `topic_mode`, `exclusive_write`, `caller_leader_key`, `worktree` (`none`\|`inherit_goal`\|`new_child`\|`existing_path`), `repo`, `branch`, `workspace`, `permission_mode`, `keep_open`, `callback_chief`, `session_scope` (`external_readonly` hard-locks read-only and rejects write roles/modes or forged `caller_leader_key` with `403`). |
| `GET /api/prompts` / `POST /api/prompts/preview` | Inspect built-in/custom role & domain catalogs or dry-run render layered worker prompts and effective security boundaries. |
| `GET\|POST /api/automations`, `POST /api/automations/<id>/run`, `GET /api/automations/<id>/runs`, `DELETE /api/automations/<id>` | Create, inspect, run, and delete Cron/Interval/Webhook automations and run logs. |
| `POST /api/webhooks/<id>` | Signed inbound Webhook trigger (`X-Fulcrum-Token` or HMAC-SHA256 `X-Fulcrum-Signature`). |
| `GET\|POST /api/items`, `POST /api/items/<id>` | Query, create, and CAS-update 4-state triage items (`in_progress` / `waiting` / `needs_you` / `done`). |
| `GET /api/topics` | List active `TopicCoordinator` locks, inflight subscribers, and redacted public blackboard. |

All API routes enforce strict loopback binding, `Host`/`Origin` verification, and proxy-header rejection; set `adapters.web.auth_token` to require `Authorization: Bearer <token>`.

---

## Connect your phone (WeChat & Feishu)

Install the channel extras from the repository root and start the service with the same Python environment (or install just `.[wechat]` or `.[feishu]`):

```sh
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -e '.[wechat,feishu]'
python3 -m fulcrum serve
```

Open **设置 → 手机渠道** in the local Web interface:

- **WeChat** — Request a QR code, scan it with your personal account and confirm on your phone. If WeChat displays a pairing code, enter it on the local page. Once paired, send `/status` in the assistant chat to establish the reply context.
- **Feishu** — Select **连接飞书** and scan the QR code or open the Feishu authorization page to create your personal bot. If prompted to verify identity again, use the same Feishu account. Once **已绑定** appears, send `/status` privately to the bot. The workstation initiates all outbound long connections.

**Existing organization apps.** An operator can set `FULCRUM_FEISHU_APP_ID` and `FULCRUM_FEISHU_APP_SECRET` in the service environment so members can choose **组织应用** and authorize with their own account. Enable the bot, grant `im:message.p2p_msg:readonly` and `im:message:send_as_bot`, enable long connection mode, subscribe to `im.message.receive_v1` and publish the app to intended members.

Each channel accepts private text only from its paired owner and maintains an independent queue keyed by `(adapter, channel_id)`. Bindings persist with mode `0600` under `<data_dir>/channels/`. Unlink from the same settings page; each new pairing receives a fresh delivery destination.

### Connect another channel

To connect another messaging service, implement `ChannelAdapter` (`fulcrum/adapters/base.py`; see [examples/custom_adapter_example.py](examples/custom_adapter_example.py)) and register it under `adapters.plugins`:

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

---

## How it works

| Component | Current behavior |
| --- | --- |
| Layer 1 · Channels & 0-Token Fast Plane | Loopback Web, WeChat, Feishu and plugins share 0-token workbench commands (`/board`, `/team`, `/done`, `/status`, `/workers`, `/todo`, `/topics`), `#N` L2 sign-off, `/inject` hot injection, and message-recall emergency stop (`handle_recall`) with strict `session_scope` isolation. |
| Layer 2 · Multi-Instance `LeaderPool` & Group Window | Concurrent Leader shards (`owner:main` resident, `owner:topic:*`, `owner:ch:*`, `ext:*`) capped by `execution.max_active_leaders` (6), with `leader_idle_sec` (300s) warm reaping + SQLite `--resume`, isolated `<data_dir>/leaders/<slug>/handoff/HANDOFF_MEMO.md`, redacted public `GroupContextWindow`, and exact `caller_leader_key` worker callbacks. |
| Layer 3 · Tiered `WorkerPool` & `required_checks` Breaker | Workers spawn on demand up to `execution.max_concurrent_workers` with a dedicated `execution.max_write_workers` write quota (`exec_mode="read"` bypasses write slots), overflow queueing, and automatic reclamation. Write workers with `required_checks` run sanitized verification commands with up to 2 auto-repair rounds before tripping a task-scoped L2 Gate circuit breaker. |
| Pluggable `AgentCliAdapter` SPI | Built-in adapters cover **Claude Code** (`claude`, persistent `stream-json` warm standby + `--resume` + `PreToolUse` hook + stdio tool permissions), **OpenAI Codex** (`codex exec --json` + thread resume + OS sandbox), and **Google Gemini CLI** (`gemini --output-format stream-json` + `--resume` + sandbox). Custom adapters register via `AgentCliRegistry.register()`. |
| Per-channel isolation | Coordinator chats queue independently per `(source_adapter, channel_id)` in SQLite `pending_chats`, while external replies retry reliably through `delivery_outbox`. |
| Ordered N-Gateway pool | Gateways declare supported `protocols` (`messages` for Claude Code, `responses` for Codex). Automatic mode detects 401/429/5xx, transport errors and disguised HTTP 200 quota banners, cools down hourly quota walls to `:00:15`, probes recovered primary endpoints, and safely retries once on failover. |
| L1 / L2 / L3 & non-blocking Task Gates | L1 logs silent audits. L2 separates `goal`-level approvals, non-blocking `task`-level Gates (pausing only the blocked job while sibling workers keep running), and Claude `tool`-level permission cards. L3 uses synchronous `PreToolUse` hooks on Claude Code and degrades to stream-event monitoring + process-group termination on non-hook CLIs (Codex, Gemini, custom plugins), with secret redaction across all runtimes. |
| Detached Runner & Dual Watchdog | `detached_runner.py` supervises workers in `<data_dir>/runs/<instance_id>/` so kernel restarts seamlessly reattach live runs and collect offline `result.json`. Independent idle (`worker_idle_timeout_sec`) and max wall-time (`worker_max_wall_sec`) watchdogs use `CLOCK_UPTIME_RAW` and pause during tool permission waits. |
| 3-State `ctx_tokens` Waterline | Tracks real per-turn `ctx_tokens` across Claude/Codex/Gemini: hot-cache turns compact or write a `<=1500`-char `HANDOFF_MEMO`; cold-cache sessions perform **0-token** local SQLite rollover without waking the LLM. |
| Automations, 4-State Items & 0-Token UX | Built-in 5-field Cron, Interval, signed Webhook, and 0-token `--precheck` gates; 4-state triage `Items` with CAS locking; in-place live progress cards, 5-section L2 cards with `#N` quick sign-off, and `/inject` / reply-to hot injection. |
| Optional `SessionScope` & `TopicCoordinator` | Default single-owner mode (`multi_identity_enabled: false`) rejects non-owner `external_readonly` sessions (`multi_identity_disabled` / HTTP `403`). When enabled, `external_readonly` hard-converges to `read_only`, blocks write/wrapper/interpreter tools & sensitive path reads via readonly `PreToolUse` hook or stream kill, isolates owner `HANDOFF_MEMO` and private slash commands (injecting only explicitly public redacted blackboard entries), and denies config mutations, live injection, or L2 sign-off. `TopicCoordinator` deduplicates same-scope inflight reads (`subscribed_inflight` + broadcast), guards optional exclusive writes (`write_locked`), and self-heals zombie locks lock-free. |
| Role-Based Layered Prompts & CR Circuit Breaker | `role_prompts.py` layers `Base Prompt` + role policy (`research`, `architect`, `coding`, `review`/`cr`, `audit`, or custom via `prompts.{roles,domains,tiers}`) + `T0`/`T1`/`T2` tier rules + `cr_scope` (`full`/`incremental`) + optional domain checklists (`python`, `java`, `go`, `frontend`, `database`, `security`, `distributed`) with 100% backward compatibility when omitted. Enforces read-only boundaries (`external_readonly` cannot elevate to write/coding), parses fail-closed `READY_FOR_CODING`/`NEED_OWNER_DECISION` architect statuses and tri-state CR verdicts (`LGTM` / `LGTM_WITH_NITS` / `REQUEST_CHANGES`), supports dry-run `fulcrum prompts preview` and live tier/domain delta injection, and hard-blocks `cr_round > max_cr_rounds` by escalating a task-scoped L2 card via `DecisionCenter`. See [Role Prompts Guide](docs/ROLE_PROMPTS_GUIDE.md). |
| Worktrees, storage & bounded context | Four worktree strategies (`inherit_goal`, `new_child`, `existing_path`, `none`) with GC-safe snapshot refs and lossless cross-batch integration. SQLite WAL stores all state; full worker outputs archive to `0600` files under `reports/<job_id>/report.md` with bounded summaries fed to the assistant. |

The assistant can convert an owner's chat message into a durable goal without shell access. Each goal pauses after `runtime.max_planning_turns` turns (default `15`) and grants a fresh budget when resumed.

Permission modes apply consistently across CLIs:
- `full_auto` (default): `--dangerously-skip-permissions` (Claude Code), `--dangerously-bypass-approvals-and-sandbox` (Codex), `--yolo` (Gemini CLI). Note that Claude Code 2.1.353+ rejects skip-permissions under Linux `root`; use the dedicated service account below.
- `safe`: Claude Code `acceptEdits` with a verification command allowlist (`git status`, `pytest`, `unittest`, `npm test`), L3 `PreToolUse` hook and interactive tool permission cards; Codex `workspace-write` sandbox; Gemini `--sandbox --approval-mode auto_edit`.
- `read_only`: Claude Code plan mode with `Bash,Edit,Write,NotebookEdit` disabled; Codex `read-only` sandbox; Gemini `--sandbox --approval-mode plan`.
- `managed`: inherits each local CLI's native permission configuration (with interactive tool permission cards routed back to chat on Claude Code).

---

## Server account (Linux root)

For a fresh installation as Linux `root`, place the code in a root-managed, service-readable directory such as `/opt/fulcrum` and run `python3 -m fulcrum serve` there. On systems with `useradd`, the first `init`, `serve`, `setup` or bootstrap script creates or reuses a system account named `fulcrum` (non-login shell, home `/var/lib/fulcrum`). The kernel drops root privileges and supplementary groups before running Web, npm installation or agent CLIs. Ordinary users run under their own identities.

The service account uses `/var/lib/fulcrum/.fulcrum/config.json` and `/var/lib/fulcrum/workspace`. Enter the generated `adapters.web.auth_token` in **连接凭据** on first Web connection. For ordinary users on a shared host, run `python3 -m fulcrum init --with-token` to generate a token.

---

## Operational limits

- **Restart recovery.** Detached workers (`execution.detached_workers=true`) survive kernel restarts and reattach automatically via `<data_dir>/runs/<instance_id>/`; finished offline runs have their `result.json` collected on boot. Goals, pending chats, outbox deliveries, automations, items, topics and decisions persist in SQLite.
- **Retention.** Each session retains two raw CLI event segments up to 4 MiB each. Conversations, goals, decisions, audits and archived `report.md` files persist indefinitely until you stop the kernel and archive/rotate the data directory.
- **Permissions and logs.** Owner answers never escalate the configured CLI sandbox. Claude's `PreToolUse` hook denies matching calls before execution; non-hook CLIs react to stream events and kill the process group, so verify side effects after an `l3_blocked` event. Recognized secrets are scrubbed from transcripts and stderr logs.

---

## Tests and roadmap

```sh
python3 -m unittest discover -s tests -v
```

The 27-module test suite covers multi-instance `LeaderPool`, shard routing & public group window (`test_leader_pool.py`), 3-layer workbench orchestration, recall emergency stop, `/board`/`/team`/`/done`, tiered read/write quotas & `required_checks` 2-round circuit breaking (`test_three_layer_workbench.py`), interactive & single-shot `fulcrum chat` CLI (`test_cli_chat.py`), role-based layered prompts/tier governance/domain micro-checklists/incremental CR & CR circuit breaker (`test_role_prompts.py`), the `AgentCliAdapter` SPI and registry (`test_cli_adapters.py`), `WorkerPool` budgeting/reclamation/`keep_open` (`test_worker_pool.py`), detached runner reattach & dual-threshold watchdogs (`test_detached_runner.py`), 3-state `ctx_tokens` waterline & 0-token cold rollover (`test_waterline.py`), Cron/Webhook/`--precheck` & 4-state `Items` (`test_automations.py`), live progress cards/5-section L2 cards/`#N` sign-off/hot injection (`test_interactive_ux.py`), `SessionScope` isolation & `TopicCoordinator` (`test_topic_coordinator.py`), dynamic dispatch/worktree strategies/non-blocking task gates (`test_dynamic_dispatch.py`), goal workflows (`test_goal_workflow.py`), gateway failover (`test_gateway.py`), Web APIs (`test_web_api.py`), concurrency/lock regressions (`test_review_regressions.py`, `test_v2_review_regressions.py`, `test_multileader_review_regressions.py`), and end-to-end subprocess scenarios simulating Claude, Codex, Gemini, and custom third-party CLIs (`test_end_to_end_scenarios.py`). When Claude Code is installed locally, `test_claude_permissions.py` also exercises its native permission engine against a loopback endpoint without paid model calls.

The current kernel runs on a single workstation with built-in Cron, Interval and signed Webhook automations. Multi-workstation federation is planned next. See [Architecture Design](docs/ARCHITECTURE.md), [Role Prompts Guide](docs/ROLE_PROMPTS_GUIDE.md), and [Assistant Kernel Design (Chinese)](docs/ASSISTANT_KERNEL.zh-CN.md).

## License

[MIT © 2026 Jaysong2012](LICENSE)

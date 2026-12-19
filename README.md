# ⚡ Fulcrum

> *"Give me a fulcrum, and I shall move the world."*
>
> **Pluggable Multi-Agent OS Kernel & Web Cockpit** — turn local AI coding CLIs (**Claude Code** & **OpenAI Codex CLI**) into a coordinated, self-healing **1 Chief of Staff + 0..N Full-Stack Engineers** fleet that runs across any Web UI, IM channel, or multi-node workstation setup.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-green.svg)](pyproject.toml)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen.svg)](pyproject.toml)

---

## Why Fulcrum?

Modern AI coding CLIs (like Claude Code) are extraordinarily capable inside a single terminal, yet running them at real engineering scale hits four structural walls:

1. **Single-thread bottleneck**: One long refactor or test suite blocks every other question and task.
2. **Session lifecycle dilemma**: Spawning a fresh session on every message wastes cold-start latency and loses context; keeping one session forever hits context bloat, cold-cache token spikes, and `Prompt is too long` deadlocks.
3. **Branch & worktree collisions**: Parallel coding tasks inside one checkout constantly trample each other's git state.
4. **Channel & gateway fragility**: Your agent fleet shouldn't be locked to one IM app or die whenever a single LLM gateway hits hourly rate limits / 504 timeouts.

**Fulcrum separates the Multi-Agent Kernel from the Channel Surface**:

```text
   ┌───────────────────────────┐       ┌───────────────────────────┐       ┌───────────────────────────┐
   │  Built-in Web Cockpit     │       │  Custom / Private IM      │       │  Future Mesh Hub / CLI    │
   │  (Zero-build SPA + SSE)   │       │  Plugin (ChannelAdapter)  │       │  (Multi-Node Federation)  │
   └─────────────┬─────────────┘       └─────────────┬─────────────┘       └─────────────┬─────────────┘
                 └─────────────────────────┬─────────┴───────────────────────────────────┘
                                           │  Normalized InboundMessage / OutboundMessage / StreamEvent
                                           ▼
   ┌───────────────────────────────────────────────────────────────────────────────────────────────────┐
   │                                  Fulcrum Core Kernel (Platform-Agnostic)                          │
   │                                                                                                   │
   │  • Fleet Orchestrator  : 1 Chief of Staff + N Homogeneous Engineers (LRU dispatch + callbacks)    │
   │  • 4-State Session FSM : live_inject → 5m warm_standby → 90m sticky --resume → clean rollover     │
   │  • Worktree Isolation  : On-demand multi-repo git worktrees (<worktrees>/<task_id>/<repo>)        │
   │  • LLM Gateway HA      : Primary ⇄ Backup failover, synthetic-200 quota detection, hourly probe   │
   │  • Decision Center     : L1 Autonomous Audit Log / L2 Pending Decisions (Inbox Zero) / L3 Guard   │
   │  • SQLite WAL Store    : Durable single source of truth + in-process EventBus                     │
   └───────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Capabilities

- **Zero External Dependencies**: Runs out-of-the-box on Python 3.9+ standard library (`sqlite3`, `ThreadingHTTPServer`, SSE, `subprocess`) with a built-in zero-build Web Cockpit.
- **Heterogeneous `1 Chief + 0..8 Seats` Fleet (`Claude Code` + `OpenAI Codex CLI`)**:
  - **Solo Chief Mode (`0` workers)**: Run a single autonomous Chief of Staff with zero delegation overhead.
  - **Mixed Specialist Fleet (`1..8` workers)**: Assign each seat its own **Name**, **Role**, **Runtime Engine** (`claude-code` or `codex`), **Sandbox Permission Mode** (`safe` / `read_only` / `full_auto`), and **Preferred LLM Gateway** directly in the Web UI.
- **Trustworthy Unattended Execution (Verified via Real Subprocess E2E Tests)**:
  - **Zero False-Done**: Any non-zero exit code or `turn.failed` / `error` event is strictly marked `failed` (`needs_attention` red badge in UI + explicit `❌ Worker Failed Callback` to Chief), preserving partial progress alongside the exact error.
  - **Strict Cross-Channel Session Isolation**: Busy workers running background work orders NEVER cross-contaminate with direct follow-ups from another channel — incoming cross-channel messages queue cleanly in FIFO order and run in their own isolated session automatically.
  - **Programmatic L3 Guardrails & Sandboxes**: Defaults to safe execution (`--permission-mode acceptEdits` / `--sandbox workspace-write`, or `read_only` for reviewers) instead of blanket approval bypass; live secret redaction scrubs configured keys from all streams; dangerous shell commands (e.g., `git push --force origin main`, `rm -rf /`, reading `~/.fulcrum/config.json`) kill the subprocess in real time, log an L3 audit, and escalate an L2 decision card.
  - **Localhost CSRF & Worktree Safety**: Enforces `Host` / `Origin` / `Content-Type: application/json` guards on localhost Web APIs; blocks creating worktrees directly on `main`/`master`; provides Web UI & CLI (`fulcrum worktree-clean`) cleanup.
- **Auto-Preflight & Closed-Loop Web Setup Wizard**: Launch `python3 -m fulcrum serve` directly — if your CLI binary, workspace directory, or LLM gateway is missing, the Web Cockpit automatically opens **⚙️ Setup & Readiness** to guide you through configuration, live connection testing, and hot-reload persistence (`~/.fulcrum/config.json`, `0600`, preserving `${ENV_VAR}` placeholders).
- **4-State Elastic Session Lifecycle**:
  - `live_inject`: Inject follow-ups directly into an active turn's `stream-json` stdin without spawning a duplicate process (aligned via `queued_turn_count`).
  - `warm_standby`: Keep processes warm for 5 minutes (aligned with Prompt Cache TTL) for `<100ms` follow-ups; auto-retire to `0 MB` RAM when idle.
  - `sticky --resume`: Automatically resume same-channel sessions within 90 minutes while under size/turn caps (never hijacking closed background work orders).
  - Auto-healing rollover: Automatically rotates on `Prompt is too long` or volume caps with carryover summaries.
- **On-Demand Multi-Repo Git Worktrees**: Pure Q&A creates zero directories; code edits spin up isolated `~/.fulcrum/worktrees/<task_id>/<repo>` branches from `origin/main` or `origin/master`.
- **Ordered N-Gateway High Availability Pool**: Configure any number of prioritized LLM gateways directly in the Web UI (add / edit / delete / reorder ↑↓ / live probe). Seamless cascading failover on 429/5xx/timeouts *and* disguised HTTP 200 hourly quota banners, smart cooldown until `:00:15` of the next hour, and `/v1/models` health-probed failback.
- **Exception-Driven Decision Governance (L1 / L2 / L3)**:
  - **L1 Autonomous Log**: Low-risk actions finish quietly and record an auditable trace (`title + action + reason`) without spamming your inbox.
  - **L2 Pending Decisions (Inbox Zero)**: High-risk or multi-option trade-offs appear in the Web Cockpit's **Pending Decisions** panel (and `/todo`) with one-click Approve / Alternative / Custom actions.
- **Pluggable `ChannelAdapter` Architecture**: Run the open-source Web Cockpit standalone on your personal machine, or drop any custom/private IM adapter into `adapters.plugins` to run multiple channels in parallel on the exact same Kernel.

---

## Quick Start (Zero-Friction Closed Loop)

### Option A: One-Command Interactive Bootstrap (Recommended)

Installs your chosen coding agent CLI (**Claude Code** and/or **OpenAI Codex CLI**), creates your workspace directory, lets you pick **`0..8` worker seats** (`0` = Solo Chief mode), configures your **1..N LLM Gateways**, and saves everything locally into `~/.fulcrum/config.json` (`chmod 0600`, strictly outside git):

```bash
git clone https://github.com/Jaysong2012/fulcrum.git
cd fulcrum
bash scripts/bootstrap.sh
# or: python3 -m fulcrum setup
```

> Non-interactive example (e.g., Codex CLI + Solo Chief mode `0` workers):
> ```bash
> bash scripts/bootstrap.sh --runtime codex --workers 0 --workspace ~/workspace --non-interactive
> ```

### Option B: Launch Web Cockpit Directly & Configure in Browser

```bash
git clone https://github.com/Jaysong2012/fulcrum.git
cd fulcrum
python3 -m fulcrum serve
```

1. Open **`http://127.0.0.1:7788`** in your browser.
2. On first run, Fulcrum automatically detects your local environment and opens **⚙️ Setup & Readiness** if any prerequisite is missing.
3. Choose your **Runtime Engine** (`Claude Code` / `Codex`), set **Worker Count (`0` = Solo Chief, `1–8` = Fleet)**, set your **Workspace Directory**, and add/test your **LLM Gateways** right in the browser — all changes save securely to `~/.fulcrum/config.json` (`0600`) and take effect immediately without restarting.

Optional editable install for the global `fulcrum` CLI command:

```bash
pip install -e .
fulcrum doctor
fulcrum serve
```

---

## Built-in Slash Commands (0-Token)

Available in the Web Cockpit and any connected `ChannelAdapter`:

| Command | Effect |
|---|---|
| `/todo` | List all pending L2 decisions (Inbox Zero) |
| `/status` | Fleet health, active gateway, pending count, loaded adapters |
| `/workers` | Live status of Chief + all Engineer seats (`running` / `warm_standby` / `idle`) |
| `/gateway [auto\|primary\|backup]` | Live `/v1/models` probe or manual gateway pinning |
| `/stop` | Immediately abort the active turn on the current seat |
| `/new` | Seal current sticky session and start fresh |

---

## Writing a Custom or Private Channel Adapter

Fulcrum's core stays 100% open-source and vendor-neutral. To connect Slack, Telegram, Lark, Discord, or a private enterprise IM platform, implement `ChannelAdapter` (see [`examples/custom_adapter_example.py`](examples/custom_adapter_example.py)) and register it in `config.json`:

```json
{
  "adapters": {
    "web": { "enabled": true, "host": "127.0.0.1", "port": 7788, "auth_token": "..." },
    "plugins": [
      {
        "name": "my-private-im",
        "enabled": true,
        "entrypoint": "~/.fulcrum/plugins/my_im_adapter.py:MyIMAdapter",
        "settings": { "poll_interval_sec": 15 }
      }
    ]
  }
}
```

Both the built-in Web Cockpit and your custom IM plugin run **in parallel** on the same Kernel, sharing sessions, L1/L2 decision state, telemetry streams, and gateway failover.

---

## Roadmap

- [x] **v0.1 — Pluggable Kernel + Open-Source Web Cockpit**: 1 Chief + N Engineers, 4-state sticky sessions, multi-repo worktrees, dual-gateway HA, L1/L2 decision governance, SSE live `xwatch` stream, dynamic external plugin loader.
- [ ] **v0.2 — Multi-Runtime Providers**: Pluggable `BaseAgentRuntime` drivers for Codex CLI, OpenCode, and Gemini CLI alongside Claude Code.
- [ ] **v0.3 — Multi-Node Mesh Federation**: Outbound WebSocket worker-node registration so one Web Cockpit can orchestrate multiple personal workstations and cloud Linux nodes securely.
- [ ] **v0.4 — Cron & Event Triggers**: Built-in scheduled jobs, webhook triggers, and PR/CI event pipelines.

---

## Architecture Deep Dive

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full kernel specification, session state machine, and security boundaries.

## License

MIT © [Jaysong2012](https://github.com/Jaysong2012)

# Fulcrum Architecture Design

## 1. Design Philosophy: Personal Assistant + Dynamic Multi-Agent CLI Pool

Fulcrum is a single-workstation Agent Kernel that lets an owner delegate durable goals to a personal assistant (`fleet.chief`) backed by a **dynamic multi-Agent CLI worker pool**. Instead of pinning work to static seats or re-implementing agent tool loops, Fulcrum orchestrates native coding CLIs on the workstation through a pluggable adapter SPI.

1. **Exception-Driven Delegation.** The owner gives the assistant an objective, authority boundaries, and optional acceptance commands (`required_checks`). The assistant decomposes the goal, spawns dynamic workers within the concurrency budget, handles recoverable failures, and returns verified deliverables to the originating conversation. Only material trade-offs, unresolved uncertainty, unaccepted risks, or reserved authorizations escalate to the owner as L2 items.
2. **Pluggable BYO-CLI (`AgentCliAdapter`) + Ordered BYO-Gateway.** Fulcrum dispatches native local CLIs—Claude Code, OpenAI Codex, Google Gemini CLI, or third-party custom adapters—directly, inheriting their native toolchains, prompt caches, and OS sandboxes. For CLIs that declare managed gateway protocols (`messages` / `responses`), Fulcrum layers an ordered N-gateway failover pool that absorbs rate limits, hourly quota walls, and disguised HTTP 200 quota banners.
3. **One Durable Kernel, Pluggable Channels.** SQLite in WAL mode is the single source of truth for goals, dynamic worker sessions, messages, outbox deliveries, decisions, audits, and telemetry. Complete worker reports are archived under `~/.fulcrum/reports/<job_id>/report.md` (`0600`). Web is the loopback-only cockpit; any `ChannelAdapter` (including bundled WeChat and Feishu private text channels) shares the exact same delegation, L2 approval, and delivery lifecycle. See also: [Assistant kernel design and capability inventory (Chinese)](ASSISTANT_KERNEL.zh-CN.md).

---

## 2. High-Level Architecture & Component Responsibilities

```text
  Web Cockpit (5 views, HTTP + SSE)   WeChat (iLink)   Feishu (WS)   Custom ChannelAdapter
                 │                         │               │                  │
                 └─────────────────────────┴───────┬───────┴──────────────────┘
                                                   ▼
                                   ┌───────────────────────────────┐
                                   │         FulcrumKernel         │
                                   │ (orchestrator.py, commands.py)│
                                   │  • Per-(adapter, channel_id)  │
                                   │    independent chat queues    │
                                   │  • Concurrency budget queue   │
                                   └──────┬──────────┬────────┬────┘
                                          │          │        │
                 ┌────────────────────────┘          │        └──────────────────────┐
                 ▼                                   ▼                               ▼
     ┌───────────────────────┐        ┌──────────────────────────┐      ┌────────────────────────┐
     │      GoalEngine       │        │        WorkerPool        │      │  Governance & Config   │
     │       (goals.py)      │        │       (runtime.py)       │      │ decision.py            │
     │ • Multi-batch planner │        │ • WorkerInstance pool    │      │ guardrails.py          │
     │ • Non-blocking task   │        │ • max_concurrent_workers │      │ tool_permissions.py    │
     │   L2 Gates            │        │ • keep_open & reap_idle  │      │ config_service.py      │
     │ • WorktreeManager     │        │ • AgentCliRegistry SPI   │      │ config_changes.py      │
     └───────────┬───────────┘        └────────────┬─────────────┘      └───────────┬────────────┘
                 │                                 │                                │
                 │                    ┌────────────┴────────────┐                   │
                 │                    ▼                         ▼                   │
                 │         ┌────────────────────┐    ┌────────────────────┐         │
                 │         │  AgentCliAdapter   │    │   GatewayManager   │         │
                 │         │ claude|codex|gemini│    │   (gateway.py)     │         │
                 │         │ + custom plugins   │    │ N-gateway failover │         │
                 │         └────────────────────┘    └────────────────────┘         │
                 │                                                                  │
                 └──────────────────────────────┬───────────────────────────────────┘
                                                ▼
                      ┌──────────────────────────────────────────────────┐
                      │  StateStore (SQLite WAL) + EventBus + Reports    │
                      │  fulcrum.db · reports/<job_id>/report.md (0600)  │
                      └──────────────────────────────────────────────────┘
```

---

## 3. Pluggable CLI Adapter SPI & Registry (`fulcrum/core/cli_adapters/`)

All heterogeneous coding CLIs are abstracted behind `AgentCliAdapter` (`fulcrum/core/cli_adapters/base.py`) and managed by the thread-safe `AgentCliRegistry` (`fulcrum/core/cli_adapters/registry.py`).

### 3.1 Adapter SPI Contract

Every adapter declares static metadata and a frozen `AgentCapabilities` matrix:

| Capability flag | Meaning |
|---|---|
| `supports_stream_stdin` | Persistent subprocess accepts follow-up turns over stdin (`live_inject` and warm standby). |
| `supports_resume` | Can resume a prior session/thread ID across subprocess restarts. |
| `supports_pretool_hook` | Supports synchronous pre-execution tool hooks (Claude Code `PreToolUse`). |
| `supports_model_override` | Accepts per-task model overrides (`LaunchSpec.model`). |
| `supports_effort` | Accepts per-task reasoning effort overrides (`low` / `medium` / `high` / `max`). |
| `supports_os_sandbox` | Provides a native OS-level sandbox flag (e.g., Codex `--sandbox`, Gemini `--sandbox`). |
| `supports_permission_prompt_stdio` | Can emit interactive stdio tool permission requests (`control_request`) routed to the owner conversation. |

Each adapter implements four core methods:
- `probe(binary, env, timeout)` — runs an isolated health/auth probe in an empty temporary directory with process-group timeout cleanup (`run_probe_subprocess`), returning a `ProbeResult`.
- `build_launch(spec: LaunchSpec, gw: Optional[GatewayProfile]) -> LaunchPlan` — produces the exact command array, scrubbed environment (stripping `excluded_env_keys` and unrelated provider tokens), `cwd`, and stdin framing.
- `parse_stream_line(line, ...)` — decodes one line of CLI stdout into normalized `StreamEvent`s.
- `extract_result(events)` — aggregates turn events into a normalized `TurnOutcome` (`text`, `is_error`, `session_id`, `used_tool`, `turn_completed`, `queued_turn_count`, etc.).

### 3.2 Built-in Adapters (`create_default_registry()`)

| Adapter ID | Aliases | Default Binary | Gateway Protocols | Key Capabilities |
|---|---|---|---|---|
| `claude` (`ClaudeCodeAdapter`) | `claude-code` | `claude` | `["messages"]` | `stream_stdin`, `resume`, `pretool_hook`, `model_override`, `effort`, `permission_prompt_stdio` |
| `codex` (`CodexAdapter`) | `openai-codex` | `codex` | `["responses"]` | `resume`, `model_override`, `effort`, `os_sandbox` |
| `gemini` (`GeminiCliAdapter`) | `gemini-cli` | `gemini` | `[]` (native auth) | `resume`, `model_override`, `os_sandbox` |

### 3.3 Registering a Third-Party Custom CLI Adapter

1. Subclass `AgentCliAdapter`, set `id`, `display_name`, `default_bin`, `gateway_protocols`, `excluded_env_keys`, and `capabilities`, and implement `probe`, `build_launch`, `parse_stream_line`, and `extract_result`.
2. Register the instance into the kernel's `AgentCliRegistry` via `registry.register(MyCustomAdapter())`.
3. Optionally configure binary path, enablement, default model, gateway protocols, and extra CLI flags under `agents.<id>` in `config.json`.

Once registered, the custom CLI automatically participates in `fulcrum agents list|probe`, `fulcrum worker spawn --agent <id>`, Goal dynamic dispatch, `WorkerPool` budgeting, L3 degraded guardrails, and the Web **动态实例** cockpit.

---

## 4. Dynamic `WorkerPool` & Instance Lifecycle (`fulcrum/core/runtime.py`)

`WorkerPool` replaces fixed worker slots with on-demand `WorkerInstance` objects keyed by unique `instance_id` (`wrk_...`). At the runtime routing layer, `CompositeRuntime` delegates `claude` and `codex` executions to their specialized `ClaudeCodeRuntime` and `CodexRuntime` drivers (preserving native warm standby, `live_inject`, L3 `PreToolUse` hooks, and OS sandboxes), while routing all other registered `AgentCliAdapter` implementations (such as `gemini` and custom plugins) transparently through `WorkerPool`.

### 4.1 Concurrency Budget & Overflow Queueing

- **Budget enforcement.** `execution.max_concurrent_workers` (default `3`) caps total active worker instances (`starting`, `running`, `warm_standby`, `idle`, or `keep_open=True` / pending tool permissions).
- **Graceful slot reclamation.** Before rejecting or queueing a new dispatch at budget, the kernel calls `WorkerPool.reclaim_one_idle()` **outside** `_dispatch_lock` to evict the oldest idle/warm-standby instance that is neither `keep_open` nor waiting on an unresolved tool permission.
- **Overflow queue.** If all budget slots remain occupied, `FulcrumKernel.dispatch_worker_task()` persists the session with `status="queued"` and appends the dispatch entry to `_pending_dispatches` (and GoalEngine keeps excess batch jobs `queued`). Whenever any worker finishes, stops, releases, or clears `keep_open`, `on_slot_freed` triggers `_drain_pending_dispatches()` and wakes `GoalEngine` to immediately fill the freed capacity.

### 4.2 `keep_open` & Idle Reclamation Protection

- Each persistent streaming instance runs its own per-instance watchdog that closes idle processes once idle time exceeds `execution.idle_warm_sec` (default `300s`), transitioning the exited instance to `done` while protecting instances with `keep_open=True` or unresolved tool permissions.
- `WorkerPool` also exposes `reap_idle()` for explicit idle reclamation (transitioning reclaimed instances to `released` when `execution.auto_release` is `true`, default), and `FulcrumKernel` proactively invokes `reclaim_one_idle()` before overflow queueing when the concurrency budget is full.
- Instances marked `keep_open=True` (via CLI `fulcrum worker keep-open`, API `POST /api/instances/<id>/keep-open`, or dispatch option) or holding active `pending_permissions` are **strictly protected** from the per-instance watchdog, `reap_idle()`, and budget eviction (`reclaim_one_idle()`). Explicit `release(instance_id)` clears `keep_open`, terminates the process group, and frees the concurrency slot.

### 4.3 Conversational & Persistent Session Lifecycle

Adapters with `supports_stream_stdin=True` (such as Claude Code) follow the persistent warm-standby lifecycle:

```text
                ┌───────────────┐
   new topic ──▶│   spawn/new   │
                └───────┬───────┘
                        │ turn active
                        ▼
                ┌───────────────┐   follow-up arrives
                │    running    │◀── live_inject (stdin stream-json)
                └───────┬───────┘
                        │ result (queued_turn_count == 0)
                        ▼
                ┌───────────────┐   follow-up < idle_warm_sec (300s)
                │ warm_standby  │──────────────────────▶ running (reuse process)
                └───────┬───────┘
                        │ idle >= idle_warm_sec (unless keep_open=True)
                        ▼
                ┌───────────────┐   follow-up < 90 min & < 4MB / 35 turns
                │  sticky_idle  │────────────────────────────────────────▶ --resume
                └───────┬───────┘
                        │ expired window, size/turn limit reached, or /new
                        ▼
                   new session (carries recent context summary)
```

Adapters with `supports_stream_stdin=False` and `supports_resume=True` (such as Codex and Gemini CLI) queue follow-ups cleanly and spawn the next turn using their native resume flags (`codex exec resume`, `gemini --resume`) when a session/thread ID is saved.

### 4.4 Detached Worker Runner & Dual-Threshold Watchdog (`fulcrum/core/detached_runner.py`)

When `execution.detached_workers` is enabled (default `true`), `WorkerPool` decouples CLI execution from the control-plane lifecycle by spawning an independent supervisor (`python3 -m fulcrum.core.detached_runner --run-dir <data_dir>/runs/<instance_id>`):

- **Standardized run directory (`<data_dir>/runs/<instance_id>/`, directory mode `0700`, files mode `0600`):** `spec.json` (redacted, no plaintext secrets), `meta.json` (atomic `os.replace` heartbeats, command fingerprint & status), `cursor.json` (persisted event offset & handled control IDs preventing restart replays), `events.jsonl` (per-line flushed & fully secret-redacted `StreamEvent`s), `live_inbox.jsonl` (0-token append-only hot injection queue), `stderr.log` (`0600`), and `result.json` (atomic terminal outcome & usage). Redaction secret lists pass over an inherited read-only pipe fd (`--secrets-fd`) with `try...finally` cleanup so no plaintext credential files remain on disk.
- **Restart reconciliation:** On kernel restart, `WorkerPool.reconcile_detached_runs()` scans `<data_dir>/runs/*` before recovery: live runners verified via `is_detached_runner_alive(pid, run_dir)` (checking both PID liveness and `fulcrum.core.detached_runner` command line to prevent PID-reuse mis-reattach/mis-kill) seamlessly reattach from `cursor.json` without marking sessions `interrupted`, finished offline runs have their `result.json` collected into SQLite and Goal state, and dead runs without `result.json` are cleaned up cleanly.
- **Dual-threshold watchdog:** Both detached runners and in-process `WorkerPool` handles enforce independent idle (`execution.worker_idle_timeout_sec`, default `900s`) and max wall-time (`execution.worker_max_wall_sec`, default `3600s`) ceilings using `CLOCK_UPTIME_RAW` (pauses across macOS sleep). Waiting on a pending tool permission pauses both idle and max-wall watchdog timers automatically.

### 4.5 Real `ctx_tokens` 3-State Waterline & 0-Token Cold Rollover (`fulcrum/core/waterline.py`)

`FulcrumKernel` tracks real per-turn `ctx_tokens` extracted from Claude (`input_tokens + cache_read_input_tokens + cache_creation_input_tokens`), Codex (`input_tokens` / `cached_input_tokens`), and Gemini (`usageMetadata` / `stats`), with conservative character estimation fallback when a CLI omits usage metrics:

- **Hot cache (`idle_sec <= cache_hot_window_sec`, default `270s`):** Soft threshold (`hot_compact_tokens: 160000` / `hot_compact_turns: 45`, up to `max_hot_compacts: 2`) triggers `hot_compact`; hard ceilings (`hot_rollover_tokens: 260000` / `hot_rollover_turns: 80` / `hot_rollover_size_mb: 15.0`) trigger `hot_rollover` requesting a `<=1500`-char redacted `HANDOFF_MEMO` while prompt cache is still warm.
- **Cold cache (`idle_sec > cache_hot_window_sec`):** Never wakes the LLM for compaction or handoff. On overnight idle (`overnight_idle_sec: 14400`), cold high tokens (`cold_idle_sec: 2700` + `cold_idle_tokens: 140000`), or hard ceilings, `cold_zero_token_rollover` builds a `0600` redacted `HANDOFF_MEMO` locally from SQLite (`<data_dir>/handoff/<scope_key>.md`) at **0 LLM tokens** and rotates cleanly into a fresh session.

---

## 5. Orchestrator Routing, Locking & Channel Isolation (`fulcrum/core/orchestrator.py`)

### 5.1 Per-`(adapter, channel_id)` Independent Queueing

- **Coordinator chat isolation.** Chief conversations are keyed by `chat:<seat_id>:<source_adapter>:<channel_id>`. Simultaneous chats on Web, WeChat, and Feishu maintain independent sessions and persistent queues (`pending_chats`) so a busy turn in one channel never blocks another channel.
- **Channel matching & deduplication.** Inbound messages require unique `message_id`s for idempotent deduplication. `/new` seals only the active `(seat, adapter, channel_id)` conversation.
- **Ordered outbound delivery.** Outbound messages run on a dedicated thread per adapter. External channel replies are committed atomically to SQLite `delivery_outbox` alongside their message/decision/goal state, retrying with backoff across send failures and restarts.

### 5.2 Lock Hierarchy & Lock-Free I/O Scheduling

To prevent AB-BA deadlocks and keep the control plane responsive:

- **Canonical lock order:** `_setup_lock` → `_dispatch_lock` → `gateway._lock`.
- **Lock-free I/O:** Concurrency slot reservations and Goal state transitions occur atomically under `_dispatch_lock`; Git worktree operations (`_worktree_lock`, `GIT_TERMINAL_PROMPT=0`), CLI subprocess spawning, and process termination (`_finalize_terminated_handle`) execute **outside** `_dispatch_lock` and `WorkerPool._lock`.
- **Single-kernel exclusivity:** `kernel.lock` (`fcntl.flock`) prevents two kernel processes from sharing the same SQLite database and worktree root.

### 5.3 Reusable `profiles`, Role-Based Layered Prompts & Legacy Config Migration

- `profiles.<id>` stores optional presets (`agent`, `model`, `effort`, `permission_mode`, `worker_role`, `exec_mode`, `tier`, `domains`, `system_prompt`, `system_prompt_file`, `name`, `role`, `workspace`, `gateway_id`) that the assistant or user can reference during dispatch. `config_from_dict()` validates profile role/tier/domain/permission combinations eagerly at load time.
- **Role-Based Layered Prompt Routing (`fulcrum/core/role_prompts.py`; see [Role Prompts Guide](ROLE_PROMPTS_GUIDE.md)):** Assembles worker prompts cleanly as `Base Prompt (guardrails/worktree/privacy)` + `Role Policy` + `Tier Rules (T0/T1/T2)` + `Review Scope (full/incremental)` + `Domain Micro-checklists` (`python`, `java`, `go`, `frontend`, `database`, `security`, `distributed`, extensible via `prompts.{roles,domains,tiers}`), while isolating untrusted per-turn review inputs and `required_checks` in delimited task data blocks:
  - Omitting role parameters remains 100% backward compatible (base prompt only, zero attention dilution).
  - Read-only roles (`research`, `architect`, `audit`, or `normal` + `exec_mode="read"`) converge to `read_only` without creating worktrees; `architect` enforces tiered design budgets (`T0` `<=10` lines / `T1` `<=1,500` chars / `T2` `<=4,500` chars + `<=600`-char top assumptions card) and fail-closed `READY_FOR_CODING` / `NEED_OWNER_DECISION` parsing.
  - Coding (`coding`, or `normal` + `exec_mode="write"`) injects language-agnostic anti-entropy rules, high-risk concurrency/lock-order/failure-bound checklists, L2 Stop Rules, 3-way review triage, semantic self-diff checks, real-test verification, no-double-run guidance, and structured delivery + `Next-Step Handoff` format tailored to `T0`/`T1`/`T2`.
  - Adversarial Code Review (`review` / `cr`) locks `read_only`, supports `cr_round`, `cr_scope` (`full` 5-cut vs. lean `incremental`), `base_ref`, `prior_review_summary`, and `verification_evidence` (automatically adapting verification rules for no-Bash read-only sandboxes like Claude), separates external release prerequisites from Nit counts, and parses tri-state verdicts (`LGTM` / `LGTM_WITH_NITS` / `REQUEST_CHANGES`) with fail-closed cross-checks against conflicting standalone verdicts and uncounted `[P0]`/`[P1]` blocking findings.
  - **Dry-run introspection, live delta injection & hard circuit breaker:** `fulcrum prompts list|preview` (`GET /api/prompts`, `POST /api/prompts/preview`) renders exact resolved prompts without spawning workers; `POST /api/instances/<id>/inject` supports live `tier`/`domains`/`required_checks` delta updates; `external_readonly` sessions requesting write/coding/`requires_write` roles are rejected (`readonly_scope_cannot_write`); `review`/`cr` dispatches exceeding `max_cr_rounds` (default `T0=2`, `T1=2`, `T2=3`) are blocked (`cr_round_limit_reached`) and automatically escalate a task-scoped 5-section L2 decision card via `DecisionCenter`.
- Legacy `fleet.workers` configurations load losslessly: when `execution` is omitted, `max_concurrent_workers` inherits `len(fleet.workers)` and `default_agent` normalizes `runtime.provider`; when `profiles` is omitted, each legacy worker entry is projected into `profiles.<id>`.

### 5.4 Bundled Mobile Channels (WeChat & Feishu)

- **WeChat** (`fulcrum/adapters/wechat.py`): pairs the owner via QR code, polls iLink with a persistent cursor, and replies with the latest context token.
- **Feishu** (`fulcrum/adapters/feishu.py`): defaults to PersonalAgent device registration (with same-open-ID re-verification when tenant is omitted) and also supports operator-configured organization apps (`FULCRUM_FEISHU_APP_ID` / `FULCRUM_FEISHU_APP_SECRET`). Receives private text events over an outbound WebSocket long connection and verifies app, tenant, and open ID before entering the kernel.
- Each new pairing creates a fresh `channel_id` so stale outbox items cannot leak to a replacement account. Binding files are stored with mode `0600` under `<data_dir>/channels/`.

---

## 6. Git Worktree Isolation & Lossless Snapshot Integration (`fulcrum/core/worktree.py`, `fulcrum/core/goals.py`)

Work orders and Goal batches support four explicit `worktree` strategies:

| Strategy | Behavior |
|---|---|
| `inherit_goal` | Default when `repo` is provided. Sequential tasks on the same repository within a goal share the goal's worktree and `feat/<goal_id>` branch so committed and uncommitted changes carry forward. Concurrent tasks on the same repository automatically fork isolated child worktrees from a shared local snapshot. |
| `new_child` | Always creates a fresh isolated worktree/branch (`feat/<task_id>-...`), even when the goal already has a primary worktree on that repository. |
| `existing_path` | Executes directly inside an existing verified directory without creating a new Git worktree. |
| `none` | Default when `repo` is omitted. Runs in the resolved workspace directory without Git worktree preparation. |

**Snapshot integration & safety:**
- Fork snapshots are anchored by Git refs so garbage collection cannot prune them while child worktrees exist; cleanup removes temporary snapshot refs.
- Protected branches (`main`, `master`, `head`) are blocked by L3 worktree guardrails.
- Before the next batch, a clean primary worktree at the original fork fast-forwards to a clean child's commits; otherwise the kernel applies the file delta losslessly (passing binary patches via temp files, guarding against >256 MiB unignored build artifacts) while preserving the child branch and its commits.
- Conflicts keep both copies intact, mark integration as `needs_review`, and require the assistant to dispatch a verified integration task (`"integrates": "<job_id>"`) before goal completion.
- Hourly maintenance cleans up completed goals older than 7 days whose worktrees are clean and unused, retaining feature branches and archived reports.

**Bounded long-task context:** Complete worker outputs persist to `~/.fulcrum/reports/<job_id>/report.md` (`0600`). The assistant's planning context receives full text up to 4,000 chars for the 4 most recent jobs and 1,200-char head/tail summaries with `report_path` pointers for older or oversized jobs.

---

## 7. SQLite WAL Single-Source Persistence (`fulcrum/core/store.py`)

`StateStore` manages `<data_dir>/fulcrum.db` (`0600`, `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`) across fifteen core tables:

- `sessions`, `goals`, `messages`, `execution_checks`, `pending_chats`, `delivery_outbox`, `decisions`, `decision_continuations`, `audit_logs`, `stream_events`, `automations`, `automation_runs`, `items`, `topics`, `topic_subscribers`.

**Idempotent incremental schema migration (`_migrate_schema_locked`):**
Existing databases upgrade automatically on startup via `ALTER TABLE ... ADD COLUMN` without data loss:
- `sessions` adds: `instance_id`, `agent_id`, `model`, `effort`, `keep_open`, `profile_id`, `ctx_tokens`, `compact_count`, `session_scope`, `worker_role`, `exec_mode`, `tier`, `cr_round`, `max_cr_rounds`, `cr_scope`, `domains_json`, `cr_verdict`, `architect_status` (indexed by `idx_sessions_instance_id`).
- `decisions` adds: `scope` (`goal` | `task` | `tool`), `dispatch_id`, `short_no`, `initiator`, `source_channel`, `origin_quote`, `impact_summary` (indexed by `idx_decisions_dispatch_id`, `idx_decisions_short_no`).
- `automations`, `automation_runs`, `items`, `topics`, and `topic_subscribers` are created idempotently with `CREATE TABLE IF NOT EXISTS`.

**Transactional boundaries:**
- A goal's decision card and its chat notification commit in one SQLite transaction.
- A terminal goal state and its delivery outbox message commit in one SQLite transaction.
- Claiming a `pending_chat` or `decision_continuation` and upserting the active `session` occur in one transaction.

---

## 8. Ordered N-Gateway Failover Pool (`fulcrum/core/gateway.py`)

On first initialization (or when clicking **重新检测本机 CLI**), Fulcrum concurrently probes Claude Code and Codex from isolated temporary directories (`discover_native_clis`, 30-second timeout per CLI). Verified native CLIs inherit their local login and default model without requiring a managed gateway. Full live probing across all registered CLIs—including Gemini CLI and custom plugins—runs on demand via `fulcrum agents probe`, `/agents probe`, or Web **动态实例 → 探活全部 CLI** (`AgentCliRegistry.probe_all()`). Explicitly configuring entries in `gateways.pool` activates managed routing for protocol-compatible CLIs.

- **Protocol matching.** Each gateway declares `protocols`: `"messages"` routes Claude Code (`ANTHROPIC_BASE_URL` → `/v1/messages`) and `"responses"` routes Codex (`OPENAI_BASE_URL` → `/v1/responses`). CLIs with empty `gateway_protocols` (such as Gemini CLI) continue using native authentication.
- **Error & fake-200 detection.** Drivers detect HTTP 401/429/5xx, transport errors, synthetic quota message IDs (`cost-quota-*`, `rate-limit-*`, `quota-exceeded-*`, etc.), and known provider quota banners disguised as short HTTP 200 responses (`FAKE_200_QUOTA_BANNERS`).
- **Cooldown & probing.** Automatic mode switches to the next protocol-compatible gateway on recognized failure. Hourly quota signals cool down until `max(now + 120s, next_hour + 15s)`. Higher-priority endpoints are automatically probed once cooldown expires.
- **Safe retry.** A turn retries at most once after failover. Once tool execution has been observed, automatic failover requires a resumable session/thread ID so side effects are not blindly replayed. Codex delivery additionally requires exit code `0` and a `turn.completed` event.

---

## 9. Exception-Driven L1 / L2 / L3 Governance (`fulcrum/core/decision.py`, `guardrails.py`, `tool_permissions.py`)

| Tier | Scope & Mechanism | Channel & Runtime Effect |
|---|---|---|
| **L1 Audit** | Autonomous action + rationale logged by kernel or agent | Written quietly to `audit_logs` and streamed via SSE; never interrupts owner DMs. |
| **L2 Goal Decision / Auth (`scope="goal"`)** | Material trade-offs, unresolved uncertainty, unaccepted risk, sensitive config changes, or extra authority | Pauses the goal, pushes deduplicated decision card to originating channel; owner `/approve` or `/reject` resolves once and resumes/terminates the goal. |
| **L2 Non-Blocking Task Gate (`scope="task"`)** | Created via `GoalEngine.create_task_gate()` when a specific task hits a blocker | Pauses **only** the affected task (`status="waiting_gate"`) and stops its worker process while sibling workers in the same goal batch keep running concurrently. Resolving re-queues the task with `gate_resolution`; rejecting fails only that task so the assistant can replan. |
| **L2 Native Tool Permission (`scope="tool"`)** | Supported on CLIs with `supports_permission_prompt_stdio=True` (Claude Code `safe`/`managed`) | Routes the live `control_request` to the originating conversation for single-call sign-off. Pending instances are protected from idle reclamation; cancellation or restart expires the card. |
| **L3 Guardrails (Hook vs. Degraded Stream Guard)** | Blocks dangerous shell commands, protected credential/config paths, and protected Git branches; redacts secrets in transcripts and stderr | **Hook-capable CLIs (`supports_pretool_hook=True`, Claude Code):** synchronous `PreToolUse` hook denies matching tool calls *before* execution and returns feedback to the model.<br>**Non-Hook CLIs (`supports_pretool_hook=False`, Codex, Gemini CLI, generic plugins):** degrades cleanly to kernel stream inspection (`check_tool_invocation`), emitting `l3_blocked` and terminating the subprocess group (`kill_process_group`) upon matching `tool_use` events; operators should verify any already-started side effects. |

---

## 10. Event Automations, 4-State Triage Items & 0-Token Interactive UX

- **Declarative Automations (`fulcrum/core/automations.py`):** Supports stdlib 5-field `cron`, `interval` (`30s`/`5m`/`1h`), and signed inbound `webhook` (`POST /api/webhooks/<id>` validated via `X-Fulcrum-Token` or HMAC-SHA256 `X-Fulcrum-Signature`; secrets reference env vars only and are never persisted in SQLite). Optional `--precheck` shell commands run in a minimal sanitized environment—non-zero exits skip worker launch at **0 LLM tokens** (`status="skipped_precheck"`).
- **4-State Decision Triage (`fulcrum/core/items.py`):** Tracks work items across `in_progress`, `waiting` (`waiting_note` + optional `automation_id`), `needs_you` (strictly requires a pending L2 `decision_id`), and `done` (`canceled`), with optimistic-lock CAS updates (`expected_version`, HTTP `409` on conflict) and automatic bidirectional sync with `DecisionCenter`.
- **0-Token Interactive UX (`orchestrator.py`, `commands.py`, `decision.py`):**
  - **Live progress cards:** `upsert_progress_card()` edits a single status message in place via `ChannelAdapter.edit_message()` (gracefully falling back to new status messages when unsupported).
  - **Self-contained 5-section L2 cards & `#N` quick sign-off:** Every L2 decision receives a stable incremental `short_no`; owners reply `#N 1`, `#N 2`, or `#N 拒绝 <reason>` at 0 LLM tokens (with optional emoji reaction via `react_message()`).
  - **Live worker hot injection:** Replying directly to a progress card or sending `/inject <instance_id> <instruction>` appends straight to a detached runner's `live_inbox.jsonl` (or persistent stdin) at 0 tokens.

---

## 11. Optional Multi-Identity `SessionScope` & `TopicCoordinator` Middleware

- **Optional `SessionScope` (`owner` | `external_readonly`):** Default `execution.multi_identity_enabled = false` rejects non-owner `external_readonly` inbound/dispatch/API requests (`multi_identity_disabled` / HTTP `403`), keeping the single-owner model strictly closed. When `execution.multi_identity_enabled = true` and `external_readonly` is passed on `InboundMessage.session_scope` or `DispatchSpec.session_scope` (or `is_owner=False`):
  - **Permission convergence & readonly guardrails:** Forces `permission_mode="read_only"`, installs a synchronous readonly `PreToolUse` hook on Claude Code (blocking `Edit`/`Write`/`NotebookEdit`, mutating/wrapper/interpreter `Bash` commands, and sensitive config/key/runtime-dir/handoff reads), and enforces readonly sandbox + stream-level process-group termination on non-hook CLIs.
  - **Physical memory isolation:** Never reads or writes owner `HANDOFF_MEMO`, never injects owner live digest or configuration, restricts 0-token slash commands to `/agents` and public `/topics`, and only attaches explicitly public (`is_public=1`) redacted blackboard entries.
  - **Mutation & approval hard deny:** `ConfigService` and `DecisionCenter.resolve_l2` / `FulcrumKernel.resolve_decision` raise `PermissionError` (HTTP `403` on Web API), and chat `/approve` / `#N` / `/inject` / reply-to-progress-card commands are hard-rejected at 0 tokens.
- **`TopicCoordinator` (`fulcrum/core/topic_coordinator.py`):** Optional SQLite-backed anti-collision plugin mounted on `FulcrumKernel` (zero overhead when `topic_key` is omitted, lock-free external liveness probing eliminating AB-BA deadlocks with `_dispatch_lock`):
  - **`read` deduplication & scope isolation:** Active inflight read workers on the same `topic_key` within the same `session_scope` (or explicitly marked `is_public=True`) register concurrent callers into `topic_subscribers` (`decision="subscribed_inflight"`). Private `owner` inflight reads are physically isolated from `external_readonly` callers (`ext_ro::` namespace).
  - **`write` coordination & zombie self-healing:** Preserves snapshot-fork parallel writes by default (`exclusive_write=False`), enforces `decision="write_locked"` when an active exclusive write lock exists, and automatically reclaims expired or dead-holder zombie locks.
  - **Redacted public blackboard:** `settle_topic()` runs `guardrails.redact_secrets()` before storing `public_summary` with TTL and scope visibility (`is_public`); exposed via `/topics`, `GET /api/topics`, and `format_public_blackboard()`.

---

## 12. Multi-Channel Control Plane & Evolution

- **Web Cockpit (`fulcrum/adapters/web/server.py`, `static/`):** Loopback-only (`127.0.0.1` / `::1`) HTTP + SSE interface with strict `Host`/`Origin` and proxy-header validation against DNS rebinding and CSRF. Exposes five views: **助理对话**, **执行记录**, **动态实例**, **决策与授权**, and **设置**, alongside REST APIs (`/api/agents`, `/api/instances`, `/api/instances/<id>/{stop,release,keep-open}`, `/api/dispatch`, `/api/automations`, `/api/webhooks/<id>`, `/api/items`, `/api/topics`).
- **Natural-language configuration (`config_service.py`, `config_changes.py`):** Owners can modify `agents`, `execution`, `profiles`, `gateways.pool`, Web, and plugin settings via chat; sensitive fields go through L2 approval with private secret input and automatic rollback if a restart check fails.
- **Future direction:** Authenticated multi-workstation federation allowing one coordinator to dispatch dynamic CLI instances across remote worker nodes.

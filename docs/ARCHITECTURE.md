# Fulcrum Architecture Design

## 1. Design Philosophy: Personal Chief-of-Staff Kernel

Claude Code and Codex execute work using the tools and accounts available on the workstation. Fulcrum coordinates the goal across turns and conversations.

1. **Exception-Driven Delegation.** The owner gives the assistant (`fleet.chief`) an objective and the scope of its authority. The assistant assigns work, handles recoverable failures and delivers the requested result. When a choice belongs to the owner, the kernel records the answer and resumes the same goal. A text deliverable can go directly to the original conversation. The owner can also request a file or specify a command that must succeed.
2. **BYO-CLI + BYO-Gateway.** Rather than re-implementing agent tool loops, Fulcrum schedules native Claude Code and OpenAI Codex CLI processes directly—inheriting their sandboxes, prompt caching, and native tools—while adding an ordered N-gateway failover pool that absorbs rate limits, hourly quota walls, and disguised HTTP 200 quota banners.
3. **One Durable Kernel, Pluggable Channels.** SQLite in WAL mode stores goal state, worktree references, decisions, and undelivered decision continuations. Worker reports live under `~/.fulcrum/reports/<job_id>/report.md`. Web is the loopback-only interface for setup, assistant chat and execution history; any `ChannelAdapter` (including the bundled WeChat and Feishu private text channels) automatically gains `/goal`, `/goals`, `/approve`, `/reject`, deduplicated L2 prompts, and final delivery notifications without duplicating orchestration logic. [Goal state machine and capability inventory (Chinese)](ASSISTANT_KERNEL.zh-CN.md)

- **Lock-free I/O scheduling.** Seat reservations and goal transitions occur atomically under the kernel lock; Git worktree preparation and CLI subprocess spawning execute outside the lock with `GIT_TERMINAL_PROMPT=0` so repository I/O never stalls the control plane.
- **Goal worktree continuity.** Sequential tasks on the same repository within a goal share its worktree and `feat/<goal_id>` branch so uncommitted and committed changes carry forward; concurrent tasks start in separate worktrees from the same snapshot. Shared Git refs retain the fork snapshots through garbage collection. Worktree cleanup removes its snapshot refs. A clean primary at the original fork can fast-forward to a clean worker’s commits. In other cases the kernel applies the file delta and preserves the worker branch with its commits. A conflict keeps both copies and requires an integration work order before delivery.
- **Bounded long-task context.** Complete worker outputs persist to `report.md` (`0600`), while older or oversized reports are compacted with file pointers in the assistant's planning context.

---

## 2. Claude Code conversational sessions (`fulcrum/core/runtime.py`)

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
                ┌───────────────┐   follow-up < 5 min
                │ warm_standby  │──────────────────────▶ running (reuse process)
                │  (0..300s)    │
                └───────┬───────┘
                        │ idle >= 300s (release idle CLI process)
                        ▼
                ┌───────────────┐   follow-up < 90 min & < 4MB / 35 turns
                │  sticky_idle  │────────────────────────────────────────▶ --resume
                └───────┬───────┘
                        │ expired window, size/turn limit reached, or /new
                        ▼
                   new session (may carry over last result preview)
```

The diagram uses the default time and size limits.

- **Work orders.** A dispatched task has `conversational=False`. A chat arriving while that task is busy queues on the seat. Follow-ups to a running session with attached worktrees also queue so an active CLI can finish in its original directory. The next turn uses the bound worktree.
- Outbound adapter calls run in order on a dedicated thread per channel. A goal’s decision card and its chat message commit in one SQLite transaction. A terminal goal and its delivery message also commit together. Web can recover both from history after a restart. External delivery uses a SQLite outbox, with ordered retries after send failures and restarts. Adapters should deduplicate using the outbound message ID. A slow transport can delay its own deliveries. Live telemetry can be dropped under backlog.
- **Channel matching.** SQLite finds the latest session for the seat, adapter, channel ID and conversation type. A chat `/new` seals that conversation. Adapters should supply globally unique message IDs so a repeated delivery can be acknowledged without repeating the command.
- **Follow-ups.** When a Claude result supplies `queued_turn_count`, the driver uses it to update the number of in-flight turns. Codex queues follow-ups and attempts to resume using the saved thread ID.

---

The WeChat adapter pairs the owner by QR code, polls iLink with a persistent cursor and replies using the owner's latest context token. The Feishu adapter uses PersonalAgent device registration by default. When registration omits the tenant, a second device authorization must identify the same open ID. An operator-provided organization app can use device authorization directly. New bindings match the recipient app, sender open ID and tenant before accepting private text, and address replies to the verified open ID. Older bindings retain their original chat destination. Pending device codes and user access tokens stay in memory. Personal app secrets persist in the local binding file. Organization app secrets come from the service environment. Its SDK process receives WebSocket events and acknowledges private text events after the kernel handles them. The adapters filter identities before entering the kernel, derive inbound IDs from platform message IDs and provide stable per-part outbound IDs on retries. Platform-side duplicate suppression depends on the transport. Each pairing receives a fresh channel ID so old outbox entries cannot be sent to a replacement account. Binding files use mode `0600` under the data directory's `channels/` folder.

## 3. Ordered gateway pool (`fulcrum/core/gateway.py`)

On first initialization a short model turn checks each installed CLI. Native sessions inherit that client’s provider and model settings. Fulcrum still supplies seat permissions, the workspace and Claude tool hooks. The saved readiness result is reused on Web reads. Explicitly configuring a managed gateway replaces native routing.

Each gateway declares the native protocols it serves in `protocols`. Messages maps to Claude Code and Responses maps to Codex. During setup each selected CLI is located or installed before the configuration is saved. A seat runs one CLI per turn and can be reassigned through the assistant.

- **Error detection.** The drivers look for rate-limit, server and connection errors reported by the CLI. The Claude driver also recognizes certain synthetic message IDs and known quota banners in short successful responses.
- **Cooldown.** Automatic mode selects a protocol-compatible alternative from the ordered pool when a failure is recognized. An hourly-quota signal sets cooldown to the later of two minutes from detection and 15 seconds past the next hour. Gateway selection can probe a higher-priority endpoint after cooldown.
- A manual pin applies to the protocols supported by that gateway. Status shows the selected endpoint and mode for each runtime.
- **Retry.** A runtime can retry a turn once after a gateway switch. Claude can resume if it finds the saved transcript and includes a continuation instruction after a mid-turn interruption. Codex resumes the saved thread when one is available. After observed tool use, either driver requires a resumable session for automatic failover. A failed or truncated Codex stream preserves partial output. Delivery requires a successful exit and a `turn.completed` event.

---

## 4. Exception-Driven L1 / L2 / L3 Governance (`fulcrum/core/decision.py`)

| Tier | Scope | Channel Projection |
|---|---|---|
| **L1 audit** | An agent or operator records an action and its rationale | Stored in `audit_logs` and exposed to the cockpit and adapter hooks |
| **L2 decision** | The assistant pauses for material trade-offs, unresolved uncertainty, unaccepted risk, a reserved decision or extra authority | The owner receives the question with a recommendation. Resolving it records the answer and resumes the goal within that scope |
| **L3 guardrails** | Claude PreToolUse denies matching calls. Codex stops the process when it observes a matching event, which can arrive after the operation started | The kernel records the stop and its reason. A worker reports the blocker to the assistant, which can pursue a permitted alternative |

---

## 5. Proposed multi-node federation

Version 0.4.0 runs one kernel per workstation. The proposed design would let a remote worker node register its name, seats and workspace tags with a central hub over an authenticated WebSocket connection. This would allow one cockpit to select among several workstations.

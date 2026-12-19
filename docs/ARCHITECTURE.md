# Fulcrum Architecture Design

## 1. Design Philosophy

Fulcrum treats local coding CLIs not as disposable one-shot commands, but as **managed long-lived agent processes** scheduled by a minimal, durable kernel:

1. **Kernel / Adapter Separation**: The kernel owns session state, worktree isolation, LLM gateway resilience, and L1/L2/L3 decision governance. Channels (Web UI, IM bots, future Mesh hubs) are thin `ChannelAdapter` plugins communicating through normalized dataclasses (`InboundMessage`, `OutboundMessage`, `StreamEvent`, `DecisionItem`, `AuditLogEntry`).
2. **Single Source of Truth (SQLite WAL)**: Every session, message, L2 decision, L1 audit record, and telemetry event is persisted in local SQLite WAL (`~/.fulcrum/fulcrum.db`). Any number of parallel adapters observe the exact same state via the in-process `EventBus`.
3. **Zero-Friction Deployment**: Zero third-party Python or Node build dependencies in core, making it trivial to deploy on macOS laptops, headless Linux boxes, or isolated environments.

---

## 2. 4-State Sticky Session Machine (`fulcrum/core/runtime.py`)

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
                │ warm_standby  │──────────────────────▶ running (<100ms, hot cache)
                │  (0..300s)    │
                └───────┬───────┘
                        │ idle >= 300s (process exits, 0 MB RAM)
                        ▼
                ┌───────────────┐   follow-up < 90 min & < 4MB / 35 turns
                │  sticky_idle  │────────────────────────────────────────▶ --resume
                └───────┬───────┘
                        │ idle > 90m OR >= 4MB/35 turns OR /new
                        ▼
                   clean rollover (carryover summary if oversized)
```

Key invariants:
- **Work-order isolation**: Non-conversational tasks dispatched by Chief (`conversational=False`) never get hijacked by subsequent conversational chats on the same seat.
- **Channel isolation**: Sticky sessions are scoped by `(seat_id, channel_id)` so separate chats never cross-contaminate.
- **Coalesced `live_inject` safety**: When Claude Code coalesces a mid-turn injected message into the current turn, it emits a single `result` with `queued_turn_count: 0`. Fulcrum synchronizes `inflight_turns` directly against `queued_turn_count`, eliminating hung-turn deadlocks.

---

## 3. Dual-Gateway High Availability (`fulcrum/core/gateway.py`)

- **Standard errors**: HTTP 429, 500/502/503/504, connection timeouts, process crashes.
- **Synthetic HTTP 200 quota banners**: Some enterprise/proxy gateways return `HTTP 200 OK` (`is_error=false`) with synthetic message IDs (`cost-quota-*`) or short rate-limit banners. Fulcrum intercepts these exclusively on synthetic IDs or short replies (`<= 160` chars), guaranteeing zero false positives on normal engineering reports.
- **Smart hourly cooldown**: Hourly quota walls keep `/v1/models` returning `200 OK` mid-hour. Fulcrum computes cooldown directly until `:00:15` of the next hour before probing and failing back.
- **Mid-turn checkpoint resume**: On mid-turn interruption (`num_turns > 1`), Fulcrum switches to `backup`, resumes the existing session, and instructs the agent to continue directly from completed tool calls.

---

## 4. Exception-Driven L1 / L2 / L3 Governance (`fulcrum/core/decision.py`)

| Tier | Scope | Channel Projection |
|---|---|---|
| **L1 Autonomous** | Read-only research, isolated worktree edits/tests, PR creation, low-risk reversible flows | Quietly written to `audit_logs` + broadcast to Web `L1 Autonomous Log` & muted IM audit channel |
| **L2 Escalation** | Production deploys/rollbacks, irreversible DB/config mutations, multi-option trade-offs, external deadline commitments | Written to `decisions` (`status=pending`) + highlighted in Web `Pending Decisions` & `/todo`; one-click resolve removes from queue |
| **L3 Hard Guard** | Credential/privacy leaks, force-push protected branches, bypassing verification, untrusted prompt injection | Strictly forbidden regardless of sender |

---

## 5. Multi-Node Mesh Extension Path (Planned v0.3)

Because `BaseAgentRuntime` and `ChannelAdapter` are already decoupled via `EventBus` and `types.py`:
- A **remote worker node** can expose its local `FulcrumKernel` over an outbound authenticated WebSocket tunnel to a central **Fulcrum Hub**.
- Each node registers its `node_name`, available seats, and workspace tags; the Web Cockpit gains a node selector without changing any core session, gateway, or decision code.

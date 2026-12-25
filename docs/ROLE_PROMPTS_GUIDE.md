# Fulcrum Role-Based Prompting & Extension Guide

English · [简体中文](ROLE_PROMPTS_GUIDE.zh-CN.md)

> **Purpose**: Authoritative operational guide for using, previewing, tuning, and extending Fulcrum's layered worker prompts, governance tiers (`T0`/`T1`/`T2`), domain micro-checklists (`domains`), Architect → Coding → Review workflows, and CR circuit breakers.
>
> **Core Layering Principle**: Never repeat baseline guardrails, coding standards, 5-cut review checklists, or tier rules inside per-task `--prompt` bodies. Fulcrum injects those cleanly based on role and tier; keep your task prompt focused on concrete facts, acceptance criteria (DoD), explicit non-goals, and task-specific constraints.

---

## 1. Role Overview & Layered Assembly Pipeline

### 1.1 Built-In Roles at a Glance

| # | Role | Trigger / Key Flags | Automatic Baseline (`fulcrum/core/`) | Permission & Isolation Boundary | Typical Use Cases |
|---|---|---|---|---|---|
| 1 | **Personal Assistant Coordinator** | `fleet.chief` (`owner` scope via Web / WeChat / Feishu) | `FulcrumKernel._builtin_prompt()` + `CHARTER` / `SOLO_CHARTER` (`goals.py`) | Full `owner` orchestration; L1 autonomous logging, L2 `DecisionCenter`, L3 hard guardrails | Goal decomposition, concurrent worker scheduling, triad progression, `#N` L2 sign-off |
| 2 | **External Read-Only Session** | `session_scope="external_readonly"` (opt-in via `execution.multi_identity_enabled: true`) | `[SessionScope: external_readonly]` boundary + redacted public blackboard (`TopicCoordinator`) | Locked `read_only`; blocks config edits, L2 approval, owner handoff memos, and any `coding`/`write`/`requires_write` role elevation | Read-only Q&A, bounded investigation, escalating write/owner requests to L2 |
| 3 | **Independent Architect (`architect`)** | `--role architect --tier t0\|t1\|t2 [--domain ...]` or `--profile architect` | `ARCHITECT_POLICY_PROMPT` + `ARCHITECT_TIER_RULES[tier]` (`role_prompts.py`) | Forced read-only (rejects `exec_mode=write`, skips worktree creation); parses `READY_FOR_CODING` / `NEED_OWNER_DECISION` | Pre-coding design convergence, SSOT & state-machine invariants, zero-ambiguity coding contracts |
| 4 | **Independent Developer (`coding`)** | `--role coding --tier t0\|t1\|t2 [--domain ...] [--require-check ...]` or `--exec-mode write` | `CODING_STANDARD_PROMPT` + `CODING_TIER_RULES[tier]` + `format_required_checks_prompt_block()` | Isolated Git worktree write execution; includes Stop Rule, 3-way review triage, Self-Diff, and `Next-Step Handoff` | Scoped implementation, CR fix turns, multi-stage approval/staging handoffs |
| 5 | **Independent Code Reviewer (`review` / `cr`)** | `--role review --tier t0\|t1\|t2 --cr-round N [--cr-scope full\|incremental] [--base-ref <ref>] [--domain ...]` | `CR_ARCHITECT_PROMPT` (5-cut full) or `CR_INCREMENTAL_PROMPT` (lean re-review) + `CR_TIER_GATING_RULES[tier]` | Forced read-only (skips worktree creation); hard circuit breaker when `cr_round > max_cr_rounds`; fail-closed tri-state verdict parsing | Round-1 full 5-cut review; Round-2+ incremental convergence re-review |
| 6 | **Read-Only Research / Audit (`research` / `audit`)** | `--role research` / `--exec-mode read` / `--role audit [--domain ...]` | `RESEARCH_POLICY_PROMPT` or `AUDIT_POLICY_PROMPT` + optional `DOMAIN_MICRO_CHECKLISTS` | Forced read-only (skips worktree creation); `research` deduplicates inflight reads via `TopicCoordinator`; `audit` provides independent review | Root-cause incident triage, cross-repo dependency research, security/compliance audits |

> **100% Backward Compatibility**: Omitting `worker_role`, `exec_mode`, and `domains` (with no role fields on the chosen `profile`) resolves to `strategy="base_only"` and injects zero extra text into the base system prompt.

### 1.2 Assembly Pipeline

```text
System Prompt Assembly (FulcrumKernel.build_system_prompt)
├── 1. Profile / Seat custom prompt (system_prompt or protected-path-checked system_prompt_file)
├── 2. Immutable Kernel Base Prompt (permissions / worktree rules / L3 privacy / SessionScope)
└── 3. Orthogonal Role Policy Section (compose_role_prompt_section, non-chief workers only)
    ├── strategy == "architect"                    → ARCHITECT_POLICY_PROMPT + ARCHITECT_TIER_RULES[tier]
    ├── strategy == "coding"                       → CODING_STANDARD_PROMPT + CODING_TIER_RULES[tier]
    ├── strategy == "review" && cr_scope=="full"   → CR_ARCHITECT_PROMPT + CR_TIER_GATING_RULES[tier]
    ├── strategy == "review" && cr_scope=="incremental"
    │                                              → CR_INCREMENTAL_PROMPT + CR_TIER_GATING_RULES[tier]
    ├── strategy == "research"                     → RESEARCH_POLICY_PROMPT
    ├── strategy == "audit"                        → AUDIT_POLICY_PROMPT
    ├── strategy == "custom"                       → prompts.roles.<id> custom template
    └── (optional) + DOMAIN_MICRO_CHECKLISTS / prompts.domains micro-checklists

Per-Turn Task Data Blocks (strictly separated from System Prompt to prevent prompt/placeholder injection)
├── [Required Acceptance Checks]  ← format_required_checks_prompt_block(required_checks)
└── [Review Task Data]            ← format_review_task_data_block(cr_round, cr_scope, base_ref, prior_review_summary, verification_evidence)
```

---

## 2. When to Use Single-Step vs. Triad Workflows

| Change Shape | Recommended Orchestration | Tier |
|---|---|---|
| Pure documentation, one-line typo, or read-only Q&A | Direct `research` or `coding` (skip Architect) | omit or `t0` |
| Production hotfix (`<= 150` lines net, no DDL) | `architect (t0, <=10 lines)` → `coding (t0)` → `review (t0, full)` | `t0` |
| Routine feature or bugfix | `architect (t1, <=1,500 chars)` → `coding (t1)` → `review (t1, full)` → `review (t1, incremental)` if needed | `t1` |
| Core infra, concurrency, security, or online schema migration | `architect (t2, full RFC)` → `coding (t2)` → heterogeneous CLI `review (t2)` (e.g., Claude coding + Codex review) | `t2` |

---

## 3. Tier Governance Matrix (`T0` / `T1` / `T2`)

### 3.1 Architect Budgets & Two-State Convergence

| Tier | Length / Time Budget | Investigation Depth | Deliverable |
|---|---|---|---|
| `t0` | `<= 3 min`, `<= 10 lines / <= 400 chars` | 1–3 directly relevant files | 5-element hotfix cut sheet (decision status, root trigger, minimal patch boundary `<= 150` lines, non-goals, rollback + verification command) |
| `t1` | `<= 1,500 chars` (`<= 1 page`) | Current code + key storage/config metadata | Compact design contract: SSOT, invariants, single opinionated recommendation, rejected alternatives, explicit Non-Goals, recommended dispatch params, measurable DoD |
| `t2` | Target `<= 4,500 chars` (hard cap `6,000 chars`) + top `<= 600 char` summary & assumptions card | Real table/index/quota/topology metadata | Full root-cause RFC: state machine, worst-case failure matrix, Expand-Contract online migration, one-click rollback, phased rollout order |

`parse_architect_status()` parses anchored `READY_FOR_CODING` vs. `NEED_OWNER_DECISION` headings and fails closed to `UNKNOWN` whenever conflicting statuses appear across labeled or standalone lines.

### 3.2 Coding Standards

- **Tier targets**: `t0` `<= 150` net lines (hard cap, no DDL/unrequested refactors); `t1` `<= 400` net lines (recommended); `t2` requires an approved contract plus fault-injection tests (timeouts, interrupts, rejections, shutdown, concurrency races).
- **Stop Rule**: Stop immediately and escalate to L2 on business ambiguity, boundary/DDL breaches, or 2 consecutive failed fix loops on the same root cause.
- **3-Way Review Triage**: Fix confirmed defects with regression tests; decline unfounded or contract-violating suggestions with exact `file:line` citations; escalate via Stop Rule if the original design itself has a flaw.
- **No-Double-Run & Next-Step Handoff**: Run targeted fast tests during iterative edits before running heavy `required_checks` suites; include a 3–5 line `Next-Step Handoff` block for multi-stage approval-gated work.

### 3.3 Code Review Gating, Incremental Scope & Hard Circuit Breaker

| Tier | Default `max_cr_rounds` | Default `nit_cap` | `REQUEST_CHANGES` Threshold | Approval (`LGTM` / `LGTM_WITH_NITS`) | Circuit Breaker |
|---|---|---|---|---|---|
| `t0` | `2` | `3` | `P0` or confirmed production-failure / missing-requirement `P1` only | Zero blockers always approve; final round with `P0 == 0` approves as `LGTM_WITH_NITS` | When `cr_round > max_cr_rounds`, kernel refuses to spawn another CR worker and escalates a task-scoped L2 decision card |
| `t1` | `2` | `5` | `>= 1` `P0` or `P1` | `Nit` / `Pre-existing` only → always `LGTM_WITH_NITS` (never reopen for Nits) | Same — escalates to L2 |
| `t2` | `3` | `5` | `>= 1` `P0` or `P1` (including the 3 objective over-engineering criteria or unverified worst-case bounds) | `Nit` / `Pre-existing` only → `LGTM_WITH_NITS` | Same — escalates to L2 human architecture review |

- Use `--cr-scope full` (default) for Round 1 and `--cr-scope incremental --base-ref <prev_sha>` for Round 2+ convergence re-reviews.
- External pre-release prerequisites (unpublished upstream packages, pending DDL/config approvals) live in their own report section and **do not count toward `nit_cap`**.
- `parse_cr_verdict()` fails closed to `UNKNOWN` whenever labeled and standalone verdicts contradict, `LGTM*` is paired with `blocking_count > 0`, or concrete uncounted `[P0]` / `BLOCKING`-section `[P1]` findings appear under an `LGTM*` header.

---

## 4. Built-In Domain Micro-Checklists (`--domain`)

Pass `--domain` repeatedly or comma-separated (aliases are normalized automatically):

| Canonical Name | Aliases | Focus Areas |
|---|---|---|
| `python` | `py` | Global lock ordering (anti AB-BA deadlock), no blocking I/O under dispatch locks, explicit timeouts & context managers, `realpath+commonpath` traversal bounds, Python 3.9+ syntax |
| `java` | `java-concurrency`, `jvm` | Monotonic `System.nanoTime()` deadlines, `volatile` shutdown flags & interrupt restoration, JMM visibility, `AtomicBoolean` accounting, bounded pools/MDC isolation, no `concurrency==1` bypasses |
| `go` | `golang` | `context.Context` propagation & cancellation, goroutine/channel leak prevention, consistent `Mutex` ordering, `%w` error handling, HTTP client timeouts & `Body.Close()` |
| `frontend` | `web`, `ui` | `AbortController`/sequence race guards & unmount cleanup, stable list keys, backward-compatible optional fields, XSS escaping, render/bundle hygiene |
| `database` | `db`, `db-tx`, `sql` | No external RPC inside DB transactions, deterministic multi-row lock ordering, unique index / CAS idempotency, zero N+1 or unbounded queries, index verification |
| `security` | `security-auth`, `auth` | Authentication + resource ownership checks (anti-IDOR), allowlist/root-bound validation against traversal/injection/SSRF, zero secret logging, fail-closed switches |
| `distributed` | `distributed-consistency`, `consistency`, `migration` | Single Source of Truth (SSOT), explicit terminal state machines + idempotency keys + reentrant compensation, Expand-Contract online migrations with bidirectional rollout compatibility |

---

## 5. Copy-Paste CLI Recipes

Both `python3 -m fulcrum worker spawn` and `python3 -m fulcrum dispatch` accept the full role-prompt flag set.

### 5.1 Architect (T1 Compact Design Contract)

```sh
python3 -m fulcrum worker spawn \
  --role architect --tier t1 \
  --domain python,distributed-consistency \
  --repo my-service \
  --title "T1 Design: Idempotent State Machine" \
  --prompt "$(cat <<'EOF'
[Goal]
- Consolidate webhook handling and scheduled retries onto one authoritative state machine.
- Constraint: Preserve existing external HTTP response compatibility; introduce no new middleware.

[Inspection Focus]
1. Verify handlers, service layer, and DB unique constraints with exact file:line citations.
2. Deliver a <= 1,500-char design contract covering SSOT, invariants, file boundaries, non-goals, and measurable DoD.
EOF
)"
```

### 5.2 Developer (Coding + Upfront Acceptance Checks)

```sh
python3 -m fulcrum worker spawn \
  --role coding --tier t1 \
  --domain python,database \
  --repo my-service --branch feat/idempotent-state-machine \
  --worktree new_child \
  --require-check "python3 -m unittest discover -s tests -p 'test_order*.py'" \
  --title "Implement: Idempotent State Machine" \
  --prompt "$(cat <<'EOF'
[Approved Design Contract (READY_FOR_CODING)]
- Scope: order/state_machine.py, order/repository.py, and matching unit tests only.
- Out of scope: payment/ and existing public route paths.

[DoD]
1. Add real boundary tests for concurrent reentry and duplicate callbacks (no mocks short-circuiting core transactions).
2. Run the 3-item semantic Self-Diff and report commit SHA, net line counts, and exact verification exit codes.
EOF
)"
```

### 5.3 Code Reviewer (Round-1 Full 5-Cut & Multi-CLI Sandbox Awareness)

> **No-Bash Read-Only Sandbox Handling**: Under `read_only` mode, `claude` disables shell execution (`--disallowedTools Bash,Edit,Write,NotebookEdit`). Fulcrum detects this via `agent_supports_command_execution()` and automatically instructs the reviewer to verify coordinator-supplied `--verification-evidence` instead of demanding Bash runs. Use `--agent codex` (or `--profile reviewer`) when you want a heterogeneous reviewer that can also execute read-only verification commands.

```sh
python3 -m fulcrum worker spawn \
  --profile reviewer \
  --role review --tier t1 --cr-round 1 --cr-scope full \
  --base-ref origin/main \
  --domain python,database \
  --repo my-service \
  --verification-evidence "HEAD=a1b2c3d4 clean=true unittest=48/48 exit=0" \
  --title "CR1 Full Review: Idempotent State Machine" \
  --prompt "Verify contract alignment, transaction lock ordering, and failure contracts. Start with `### 最终裁决：<LGTM|LGTM_WITH_NITS|REQUEST_CHANGES>`."
```

### 5.4 Round-2+ Incremental Re-Review

```sh
python3 -m fulcrum worker spawn \
  --profile reviewer \
  --role review --tier t1 --cr-round 2 --cr-scope incremental \
  --base-ref a1b2c3d4 \
  --prior-review-summary "[P1 | db-tx] order/repository.py:88 external notification inside DB transaction" \
  --verification-evidence "HEAD=e5f6g7h8 clean=true unittest=50/50 exit=0" \
  --repo my-service \
  --title "CR2 Incremental Review: Idempotent State Machine" \
  --prompt "Verify only that the prior P1 is resolved and that a1b2c3d4..HEAD introduces no new regressions."
```

---

## 6. Customization, Dry-Run Preview & Live Hot-Injection

### 6.1 Extending `profiles` and `prompts` in `config.json`

`config_from_dict()` validates every profile's `(worker_role, exec_mode, tier, domains, permission_mode)` eagerly at load time (rejecting conflicts such as `architect + write` or `coding + read_only` and normalizing aliases).

```json
{
  "profiles": {
    "architect": {
      "agent": "claude",
      "effort": "high",
      "permission_mode": "read_only",
      "worker_role": "architect",
      "tier": "t1"
    },
    "reviewer": {
      "agent": "codex",
      "effort": "high",
      "permission_mode": "read_only",
      "worker_role": "review",
      "tier": "t1",
      "domains": ["python", "security"]
    }
  },
  "prompts": {
    "roles": {
      "coding": "### Team Appendix\nAll new public functions must include type annotations.",
      "release_auditor": {
        "mode": "replace",
        "file": "~/workspace/prompts/release_auditor.md",
        "requires_write": false
      }
    },
    "domains": {
      "rust": "### [Domain: rust] Rust Concurrency & Safety\n- Reject unreviewed `unsafe` blocks and locks held across `.await`."
    },
    "tiers": {
      "t1": { "max_cr_rounds": 2, "nit_cap": 4 },
      "t2": { "max_cr_rounds": 3, "nit_cap": 5 }
    }
  }
}
```

- Built-in role overrides default to `"mode": "append"` (set `"mode": "replace"` to override completely).
- Supported single-pass placeholders: `{tier}`, `{cr_round}`, `{max_cr_rounds}`, `{cr_scope}`, `{nit_cap}`.
- `prompts.roles.<id>.file` is checked against L3 `check_protected_file_path` so secrets, configs, and runtime databases can never be loaded as prompts.
- Any role or override with `"requires_write": true` is hard-blocked under `session_scope="external_readonly"`.

### 6.2 Offline & Online Dry-Run Preview (`fulcrum prompts`)

Inspect exact resolved policies, security locks, prompt length, and rendered text before dispatching:

```sh
# List built-in & custom roles, domains, aliases, tier caps, and profiles
python3 -m fulcrum prompts list

# Dry-run render exact layered system prompt & task data blocks (add --full or --json as needed)
python3 -m fulcrum prompts preview \
  --profile reviewer \
  --cr-round 2 --cr-scope incremental \
  --base-ref origin/main \
  --domain distributed-consistency \
  --require-check "python3 -m unittest discover -s tests"
```

HTTP equivalents: `GET /api/prompts` and `POST /api/prompts/preview`.

### 6.3 0-Token Live Tier / Domain Hot-Injection

Update a running worker's tier, mounted domains, or required checks mid-flight via `POST /api/instances/<instance_id>/inject` (automatically prepends a `[Live Governance Update]` delta block and persists updated metadata to SQLite):

```sh
curl -X POST http://127.0.0.1:7788/api/instances/<instance_id>/inject \
  -H "Content-Type: application/json" \
  -d '{
    "instruction": "Treat this change as T2 and add idempotency fault-injection tests.",
    "tier": "t2",
    "domains": ["distributed"],
    "required_checks": ["python3 -m unittest discover -s tests"]
  }'
```

---

## 7. Verification

```sh
python3 -m unittest discover -s tests -p 'test_role_prompts.py' -v
python3 -m unittest discover -s tests
```

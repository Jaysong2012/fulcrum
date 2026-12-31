"""Canonical platform-agnostic protocol models for Fulcrum Kernel & Adapters."""

from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional


def new_id(prefix: str) -> str:
    return f"{prefix}_{int(time.time() * 1000)}_{uuid.uuid4().hex[:6]}"


@dataclass
class InboundMessage:
    """Normalized message coming from ANY ChannelAdapter (Web, IM, CLI, Mesh)."""

    source: str
    channel_id: str
    text: str
    target_seat: str = "chief"
    sender_id: str = "owner"
    sender_name: str = "Owner"
    is_owner: bool = True
    session_scope: str = "owner"  # owner | external_readonly
    message_id: str = field(default_factory=lambda: new_id("in"))
    reply_to: str = ""
    attachments: List[Dict[str, Any]] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class DispatchSpec:
    """Structured dispatch specification supporting dynamic CLI selection, Role Prompts, SessionScope & TopicCoordinator."""

    title: str
    prompt: str
    worker: str = "auto"
    task_id: str = ""
    repo: str = ""
    branch: str = ""
    source_adapter: str = "web"
    channel_id: str = "chief"
    callback_chief: bool = True
    agent: str = ""
    model: str = ""
    effort: str = ""
    profile: str = ""
    worktree: str = ""
    workspace: str = ""
    keep_open: bool = False
    permission_mode: str = ""
    system_prompt: str = ""
    session_scope: str = "owner"  # owner | external_readonly
    topic_key: str = ""
    topic_mode: str = ""  # "" (auto-derive from exec_mode) | read | write
    exclusive_write: bool = False
    caller_key: str = ""
    exec_mode: str = ""  # "" | auto | read | write
    required_checks: List[str] = field(default_factory=list)
    check_timeout_sec: float = 120.0
    caller_leader_key: str = ""
    peer_id: str = ""
    trigger_message_id: str = ""
    worker_role: str = ""  # "" | normal | research | architect | coding | review | cr | audit | custom
    tier: str = ""         # "" | t0 | t1 | t2
    cr_round: int = 1
    max_cr_rounds: Optional[int] = None
    cr_scope: str = ""     # "" | full | incremental
    domains: List[str] = field(default_factory=list)
    base_ref: str = ""
    prior_review_summary: str = ""
    verification_evidence: str = ""
    project_id: str = ""
    linked_projects: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class OutboundMessage:
    """Normalized message emitted by the Kernel back to one or more ChannelAdapters."""

    target_adapter: str
    channel_id: str
    seat_id: str
    seat_name: str
    text: str
    message_id: str = field(default_factory=lambda: new_id("out"))
    reply_to: str = ""
    session_id: str = ""
    task_id: str = ""
    kind: str = "reply"  # reply | status | decision | audit | error
    metadata: Dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class StreamEvent:
    """Real-time execution telemetry emitted during agent turns (powers Web Observer & IM status)."""

    seat_id: str
    seat_name: str
    task_id: str
    kind: str  # thinking | tool_use | tool_result | text | owner_guidance | system | state | done | error
    summary: str
    detail: Dict[str, Any] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)
    instance_id: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class DecisionItem:
    """L2 Exception-Driven decision card awaiting owner sign-off (Inbox Zero)."""

    decision_id: str
    title: str
    question: str
    recommend: str
    alternatives: str = ""
    context: str = ""
    status: str = "pending"  # pending | resolved | rejected
    resolution: str = ""
    source_seat: str = "chief"
    links: List[Dict[str, str]] = field(default_factory=list)
    scope: str = "goal"  # task | goal | tool
    dispatch_id: str = ""
    short_no: int = 0
    initiator: str = ""
    source_channel: str = ""
    origin_quote: str = ""
    impact_summary: str = ""
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class AuditLogEntry:
    """L1 Autonomous decision trace — visible on demand without interrupting the owner."""

    audit_id: str
    level: str  # L1 | L2_RESOLVE | SYSTEM
    title: str
    action: str
    reason: str
    seat_id: str = "chief"
    decision_id: str = ""
    links: List[Dict[str, str]] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class SessionRecord:
    """Durable state for an assistant conversation or dynamic worker dispatch session."""

    task_id: str
    seat_id: str
    seat_name: str
    session_id: str
    title: str
    source_adapter: str = "web"
    channel_id: str = ""
    status: str = "idle"  # starting | running | warm_standby | done | stopped | failed | timeout
    conversational: bool = True
    callback_chief: bool = False
    initialized: bool = False
    sticky_closed: bool = False
    turn_count: int = 0
    worktrees: Dict[str, Dict[str, str]] = field(default_factory=dict)
    last_step: str = ""
    last_result_preview: str = ""
    gateway_slot: str = "primary"
    instance_id: str = ""
    agent_id: str = ""
    model: str = ""
    effort: str = ""
    keep_open: bool = False
    profile_id: str = ""
    ctx_tokens: int = 0
    compact_count: int = 0
    session_scope: str = "owner"  # owner | external_readonly
    leader_key: str = "owner:main"
    caller_leader_key: str = ""
    exec_mode: str = ""  # read | write | ""
    trigger_message_id: str = ""
    worker_role: str = ""
    tier: str = ""
    cr_round: int = 1
    max_cr_rounds: int = 0
    cr_scope: str = ""
    domains: List[str] = field(default_factory=list)
    cr_verdict: str = ""
    architect_status: str = ""
    workspace: str = ""
    required_checks: List[str] = field(default_factory=list)
    project_id: str = ""
    linked_projects: List[str] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    @property
    def execution_slot(self) -> str:
        return self.instance_id or self.task_id

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

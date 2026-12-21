"""Exception-driven L1/L2/L3 Decision & Audit Center backed by StateStore + EventBus."""

from __future__ import annotations

import re
import time
from typing import Any, Callable, Dict, List, Optional

from fulcrum.core.event_bus import EventBus
from fulcrum.core.store import StateStore
from fulcrum.core.types import AuditLogEntry, DecisionItem, OutboundMessage, new_id


VALID_DECISION_SCOPES = ("task", "goal", "tool")


def _slug(text: str) -> str:
    s = re.sub(r"[^a-zA-Z0-9_-]+", "-", (text or "").strip()).strip("-").lower()
    return s[:48] or new_id("dec")


class DecisionCenter:
    """
    Separates signal from noise across all connected adapters:
    - L1 (`log_l1`): Autonomous closure written quietly to audit timeline (never interrupts owner DM).
    - L2 (`ask_l2` / `resolve_l2`): Pending owner decisions tracked to Inbox Zero across Web & IM.
    """

    def __init__(self, store: StateStore, event_bus: EventBus,
                 publish_outbound: Optional[Callable[[OutboundMessage], None]] = None) -> None:
        self.store = store
        self.event_bus = event_bus
        self.publish_outbound = publish_outbound

    def log_l1(
        self,
        *,
        title: str,
        action: str,
        reason: str,
        seat_id: str = "chief",
        decision_id: str = "",
        links: Optional[List[Dict[str, str]]] = None,
        level: str = "L1",
    ) -> AuditLogEntry:
        lvl = (level or "L1").strip().upper()
        entry = AuditLogEntry(
            audit_id=new_id(lvl.lower()),
            level=lvl,
            title=title.strip(),
            action=action.strip(),
            reason=reason.strip(),
            seat_id=seat_id,
            decision_id=decision_id,
            links=list(links or []),
            created_at=time.time(),
        )
        self.store.append_audit(entry)
        self.event_bus.publish("audit.created", entry.to_dict())
        return entry

    def ask_l2(
        self,
        *,
        title: str,
        question: str,
        recommend: str,
        alternatives: str = "",
        context: str = "",
        decision_id: str = "",
        source_seat: str = "chief",
        source_task_id: str = "",
        links: Optional[List[Dict[str, str]]] = None,
        message: Optional[OutboundMessage] = None,
        scope: str = "goal",
        dispatch_id: str = "",
    ) -> DecisionItem:
        now = time.time()
        norm_scope = (scope or "goal").strip().lower()
        if norm_scope not in VALID_DECISION_SCOPES:
            raise ValueError(f"Invalid decision scope: {scope}")
        did = _slug(decision_id) if decision_id else new_id("dec")
        links = list(links or [])
        if not all(isinstance(link, dict) for link in links):
            raise ValueError("Decision links must be objects")
        if any("source_task_id" in link for link in links):
            raise ValueError("Specify the originating session with source_task_id")
        if source_task_id:
            origin = self.store.get_session(source_task_id)
            if not origin or origin.source_adapter == "kernel":
                raise ValueError("Standalone decision requires a channel session")
            source_seat = origin.seat_id
            links.append({"source_task_id": origin.task_id})
            if (message is None and origin.source_adapter != "internal"
                    and not any(link.get("kind") == "config_change" for link in links)):
                text = question + "\n建议 · " + recommend
                if origin.source_adapter != "web":
                    if alternatives:
                        text += "\n备选 · " + alternatives
                    text += f"\n/approve {did} [说明] 或 /reject {did} [原因]"
                message = OutboundMessage(target_adapter=origin.source_adapter, channel_id=origin.channel_id,
                    seat_id=origin.seat_id, seat_name=origin.seat_name, kind="decision",
                    text=text, metadata={"decision_id": did})
        item = DecisionItem(
            decision_id=did,
            title=title.strip(),
            question=question.strip(),
            recommend=recommend.strip(),
            alternatives=alternatives.strip(),
            context=context.strip(),
            status="pending",
            resolution="",
            source_seat=source_seat,
            links=list(links or []),
            scope=norm_scope,
            dispatch_id=(dispatch_id or "").strip(),
            created_at=now,
            updated_at=now,
        )
        if not self.store.upsert_decision(item, create_only=True, message=message):
            existing = self.store.get_decision(did)
            if existing and existing.question == item.question and existing.links == item.links:
                return existing
            raise ValueError("Decision ID already belongs to another request")
        self.event_bus.publish("decision.created", item.to_dict())
        if message and self.publish_outbound:
            self.publish_outbound(message)
        return item

    def resolve_l2(
        self,
        decision_id: str,
        *,
        resolution: str,
        status: str = "resolved",
        actor: str = "owner",
        notify_chief: bool = True,
        config_handled: bool = False,
        tool_handled: bool = False,
    ) -> DecisionItem:
        existing = self.store.get_decision(decision_id)
        if not existing:
            raise KeyError(f"Decision not found: {decision_id}")
        if not tool_handled and any(link.get("kind") == "tool_permission" for link in existing.links):
            raise ValueError("请通过正在运行的内核签批 CLI 工具请求。")
        if not config_handled and any(link.get("kind") == "config_change" for link in existing.links):
            raise ValueError("请通过运行中的内核签批配置变更。")
        if status not in ("resolved", "rejected") or not resolution.strip():
            raise ValueError("A decision requires a resolution and a resolved or rejected status")
        existing.status = status
        existing.resolution = resolution.strip()
        existing.updated_at = time.time()

        audit = AuditLogEntry(
            audit_id=new_id("l2r"),
            level="L2_RESOLVE",
            title=f"Resolved: {existing.title}",
            action=existing.resolution,
            reason=f"Signed off by {actor} ({existing.status})",
            seat_id=existing.source_seat,
            decision_id=existing.decision_id,
            links=existing.links,
            created_at=time.time(),
        )
        notify = (
            notify_chief
            and existing.scope != "task"
            and not any(link.get("goal_id") for link in existing.links)
        )
        if not self.store.finish_decision(existing, audit, notify=notify):
            raise ValueError("This decision has already been answered")
        self.event_bus.publish("decision.resolved", existing.to_dict())
        self.event_bus.publish("audit.created", audit.to_dict())
        return existing

    def list_decisions(self, status: Optional[str] = None) -> List[DecisionItem]:
        return self.store.list_decisions(status=status)

    def list_audits(self, limit: int = 80) -> List[AuditLogEntry]:
        return self.store.list_audits(limit=limit)

    def format_todo_markdown(self) -> str:
        pending = self.list_decisions(status="pending")
        lines = ["**待决事项**"]
        if not pending:
            lines.append("\n当前没有需要你答复的事项。")
            return "\n".join(lines)

        count = self.store.pending_decision_count()
        page = f"（列出最近 {len(pending)} 项）" if count > len(pending) else ""
        lines.append(f"\n有 {count} 项需要你答复。{page}")
        for idx, item in enumerate(pending, 1):
            lines.append(f"\n**{idx}. {item.title}** (`{item.decision_id}`)")
            lines.append(f"   - **问题**　 {item.question}")
            lines.append(f"   - **建议**　 {item.recommend}")
            if item.alternatives:
                lines.append(f"   - **其他选择**　 {item.alternatives}")
        return "\n".join(lines)

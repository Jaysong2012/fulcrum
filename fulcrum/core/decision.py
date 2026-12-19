"""Exception-driven L1/L2/L3 Decision & Audit Center backed by StateStore + EventBus."""

from __future__ import annotations

import re
import time
from typing import Any, Dict, List, Optional

from fulcrum.core.event_bus import EventBus
from fulcrum.core.store import StateStore
from fulcrum.core.types import AuditLogEntry, DecisionItem, new_id


def _slug(text: str) -> str:
    s = re.sub(r"[^a-zA-Z0-9_-]+", "-", (text or "").strip()).strip("-").lower()
    return s[:48] or new_id("dec")


class DecisionCenter:
    """
    Separates signal from noise across all connected adapters:
    - L1 (`log_l1`): Autonomous closure written quietly to audit timeline (never interrupts owner DM).
    - L2 (`ask_l2` / `resolve_l2`): Pending owner decisions tracked to Inbox Zero across Web & IM.
    """

    def __init__(self, store: StateStore, event_bus: EventBus) -> None:
        self.store = store
        self.event_bus = event_bus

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
        links: Optional[List[Dict[str, str]]] = None,
    ) -> DecisionItem:
        now = time.time()
        did = _slug(decision_id) if decision_id else new_id("dec")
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
            created_at=now,
            updated_at=now,
        )
        self.store.upsert_decision(item)
        self.event_bus.publish("decision.created", item.to_dict())
        return item

    def resolve_l2(
        self,
        decision_id: str,
        *,
        resolution: str,
        status: str = "resolved",
        actor: str = "owner",
    ) -> DecisionItem:
        existing = self.store.get_decision(decision_id)
        if not existing:
            raise KeyError(f"Decision not found: {decision_id}")
        existing.status = status if status in ("resolved", "rejected") else "resolved"
        existing.resolution = resolution.strip()
        existing.updated_at = time.time()
        self.store.upsert_decision(existing)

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
        self.store.append_audit(audit)
        self.event_bus.publish("decision.resolved", existing.to_dict())
        self.event_bus.publish("audit.created", audit.to_dict())
        return existing

    def list_decisions(self, status: Optional[str] = None) -> List[DecisionItem]:
        return self.store.list_decisions(status=status)

    def list_audits(self, limit: int = 80) -> List[AuditLogEntry]:
        return self.store.list_audits(limit=limit)

    def format_todo_markdown(self) -> str:
        pending = self.list_decisions(status="pending")
        lines = ["🎯 **Pending Decisions (Inbox Zero)**"]
        if not pending:
            lines.append("\n🎉 **0 pending decisions.** All ongoing work is handled autonomously by the fleet.")
            return "\n".join(lines)

        lines.append(f"\n🟠 **{len(pending)} item(s) awaiting your sign-off**:")
        for idx, item in enumerate(pending, 1):
            lines.append(f"\n**{idx}. {item.title}** (`{item.decision_id}`)")
            lines.append(f"   - **Question**: {item.question}")
            lines.append(f"   - **✅ Recommended (1)**: {item.recommend}")
            if item.alternatives:
                lines.append(f"   - **🔀 Alternative (2)**: {item.alternatives}")
        return "\n".join(lines)

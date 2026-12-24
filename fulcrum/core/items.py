"""4-state decision triage (`Items`) aligned with Orca: in_progress / waiting / needs_you / done (+ canceled)."""

from __future__ import annotations

import time
from typing import Any, Dict, List, Optional

from fulcrum.core.event_bus import EventBus
from fulcrum.core.store import StateStore
from fulcrum.core.types import new_id


VALID_ITEM_STATUSES = ("in_progress", "waiting", "needs_you", "done", "canceled")

_STATUS_SECTIONS = (
    ("needs_you", "🔴 需要你拍板 (needs_you)"),
    ("in_progress", "⚙️ 进行中 (in_progress)"),
    ("waiting", "⏳ 等待外部触发 (waiting)"),
    ("done", "✅ 已完成 (done)"),
    ("canceled", "🚫 已取消 (canceled)"),
)


class ItemVersionConflictError(ValueError):
    """Raised when an optimistic-lock CAS update fails because the item was concurrently modified."""

    def __init__(self, item_id: str, expected_version: int, actual_version: int) -> None:
        self.item_id = item_id
        self.expected_version = int(expected_version)
        self.actual_version = int(actual_version)
        super().__init__(
            f"version_conflict: item {item_id} expected version {self.expected_version}, "
            f"actual version {self.actual_version}"
        )


class ItemManager:
    """
    Manages durable triage items with optimistic locking and clean separation of owner attention:
    - `in_progress`: actively worked on by assistant or dynamic workers.
    - `waiting`: parked on an external condition (`waiting_note` + optional `automation_id`).
    - `needs_you`: strictly bound to a pending L2 `DecisionCenter` request (never polluted by routine progress).
    - `done` / `canceled`: terminal states.
    """

    def __init__(self, store: StateStore, event_bus: EventBus, decisions: Any = None) -> None:
        self.store = store
        self.event_bus = event_bus
        self.decisions = decisions
        self.event_bus.subscribe_callback("decision.created", self._on_decision_created)
        self.event_bus.subscribe_callback("decision.resolved", self._on_decision_resolved)

    def _validate_status(self, status: str) -> str:
        norm = str(status or "").strip().lower()
        if norm not in VALID_ITEM_STATUSES:
            raise ValueError(f"Invalid item status: {status}. Must be one of {', '.join(VALID_ITEM_STATUSES)}")
        return norm

    def _require_pending_decision(self, decision_id: str) -> None:
        did = str(decision_id or "").strip()
        if not did:
            raise ValueError("needs_you status requires a pending L2 decision_id (routine progress cannot enter needs_you)")
        dec = self.store.get_decision(did)
        if dec is None or dec.status != "pending":
            raise ValueError(
                f"needs_you status requires an existing pending L2 decision (got: {did})"
            )

    def create_item(
        self,
        *,
        title: str,
        done_means: str = "",
        status: str = "in_progress",
        waiting_note: str = "",
        automation_id: str = "",
        decision_id: str = "",
        links: Optional[List[Dict[str, Any]]] = None,
        note: str = "",
        item_id: str = "",
    ) -> Dict[str, Any]:
        clean_title = str(title or "").strip()
        if not clean_title:
            raise ValueError("Item title is required")
        norm_status = self._validate_status(status)
        if norm_status == "needs_you":
            self._require_pending_decision(decision_id)
        if links is not None and (not isinstance(links, list) or not all(isinstance(x, dict) for x in links)):
            raise ValueError("links must be a list of objects")

        now = time.time()
        created = self.store.create_item(
            {
                "item_id": (item_id or "").strip() or new_id("itm"),
                "title": clean_title[:240],
                "done_means": str(done_means or "").strip(),
                "status": norm_status,
                "version": 1,
                "waiting_note": str(waiting_note or "").strip(),
                "automation_id": str(automation_id or "").strip(),
                "decision_id": str(decision_id or "").strip(),
                "links": list(links or []),
                "note": str(note or "").strip(),
                "created_at": now,
                "updated_at": now,
            }
        )
        self.event_bus.publish("item.created", created)
        return created

    def get_item(self, item_ref: str) -> Dict[str, Any]:
        item = self.store.get_item(item_ref)
        if not item:
            raise KeyError(f"Item not found: {item_ref}")
        return item

    def list_items(self, *, status: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        norm_status = self._validate_status(status) if status else None
        return self.store.list_items(status=norm_status, limit=limit)

    def update_item(
        self,
        item_ref: str,
        *,
        expected_version: Optional[int] = None,
        title: Optional[str] = None,
        done_means: Optional[str] = None,
        status: Optional[str] = None,
        waiting_note: Optional[str] = None,
        automation_id: Optional[str] = None,
        decision_id: Optional[str] = None,
        links: Optional[List[Dict[str, Any]]] = None,
        note: Optional[str] = None,
    ) -> Dict[str, Any]:
        current = self.get_item(item_ref)
        fields: Dict[str, Any] = {}
        if title is not None:
            clean_title = str(title).strip()
            if not clean_title:
                raise ValueError("Item title cannot be empty")
            fields["title"] = clean_title[:240]
        if done_means is not None:
            fields["done_means"] = str(done_means).strip()
        if waiting_note is not None:
            fields["waiting_note"] = str(waiting_note).strip()
        if automation_id is not None:
            fields["automation_id"] = str(automation_id).strip()
        if decision_id is not None:
            fields["decision_id"] = str(decision_id).strip()
        if links is not None:
            if not isinstance(links, list) or not all(isinstance(x, dict) for x in links):
                raise ValueError("links must be a list of objects")
            fields["links"] = list(links)
        if note is not None:
            fields["note"] = str(note).strip()

        target_status = self._validate_status(status) if status is not None else current["status"]
        if status is not None:
            fields["status"] = target_status

        effective_decision_id = fields.get("decision_id", current["decision_id"])
        if target_status == "needs_you":
            self._require_pending_decision(effective_decision_id)
        elif status is not None and target_status != "waiting" and waiting_note is None:
            # Clear stale waiting_note once item resumes or finishes
            if current["status"] == "waiting":
                fields.setdefault("waiting_note", "")

        max_attempts = 1 if expected_version is not None else 3
        for attempt in range(max_attempts):
            if attempt > 0:
                current = self.get_item(item_ref)
                target_status = self._validate_status(status) if status is not None else current["status"]
                effective_decision_id = fields.get("decision_id", current["decision_id"])
                if target_status == "needs_you":
                    self._require_pending_decision(effective_decision_id)
            updated, actual_version = self.store.update_item_cas(
                current["item_id"],
                expected_version=expected_version,
                fields=fields,
            )
            if updated is not None:
                self.event_bus.publish("item.updated", updated)
                return updated
            if expected_version is not None or attempt == max_attempts - 1:
                exp_v = expected_version if expected_version is not None else current["version"]
                act_v = actual_version if actual_version is not None else current["version"]
                raise ItemVersionConflictError(current["item_id"], exp_v, act_v)
        raise ItemVersionConflictError(current["item_id"], current["version"], current["version"])

    def _on_decision_created(self, envelope: Dict[str, Any]) -> None:
        data = envelope.get("data") or {}
        did = str(data.get("decision_id") or "").strip()
        if not did:
            return
        links = data.get("links") or []
        linked_item_ids = {
            str(link.get("item_id")).strip()
            for link in links
            if isinstance(link, dict) and link.get("item_id")
        }
        for ref in linked_item_ids:
            try:
                cur = self.store.get_item(ref)
                if cur and cur["status"] not in ("done", "canceled"):
                    self.update_item(
                        cur["item_id"],
                        expected_version=cur["version"],
                        status="needs_you",
                        decision_id=did,
                    )
            except Exception:
                continue

    def _on_decision_resolved(self, envelope: Dict[str, Any]) -> None:
        data = envelope.get("data") or {}
        did = str(data.get("decision_id") or "").strip()
        resolution = str(data.get("resolution") or "").strip()
        dec_status = str(data.get("status") or "resolved").strip()
        if not did:
            return
        for cur in self.store.list_items(decision_id=did, limit=50):
            if cur["status"] != "needs_you":
                continue
            note_suffix = f"决策 {did} ({dec_status}): {resolution}" if resolution else f"决策 {did} ({dec_status})"
            merged_note = f"{cur['note']}\n{note_suffix}".strip() if cur.get("note") else note_suffix
            try:
                self.update_item(
                    cur["item_id"],
                    expected_version=cur["version"],
                    status="in_progress",
                    note=merged_note,
                )
            except Exception:
                continue

    def wake_from_automation(self, item_ref: str, *, automation_id: str, summary: str = "") -> Optional[Dict[str, Any]]:
        """Transitions a waiting item back to in_progress when its bound automation fires."""
        cur = self.store.get_item(item_ref)
        if not cur or cur["status"] != "waiting":
            return None
        note_line = f"[automation:{automation_id}] {summary}".strip()
        merged_note = f"{cur['note']}\n{note_line}".strip() if cur.get("note") else note_line
        try:
            return self.update_item(
                cur["item_id"],
                expected_version=cur["version"],
                status="in_progress",
                waiting_note="",
                note=merged_note,
            )
        except Exception:
            return None

    def format_markdown(self, *, status: Optional[str] = None, limit: int = 40) -> str:
        items = self.list_items(status=status, limit=limit)
        lines = ["**事项分流面板 (Items)**"]
        if not items:
            suffix = f"（状态 `{status}`）" if status else ""
            lines.append(f"\n当前没有记录的事项{suffix}。")
            return "\n".join(lines)

        grouped: Dict[str, List[Dict[str, Any]]] = {st: [] for st, _ in _STATUS_SECTIONS}
        for it in items:
            grouped.setdefault(it["status"], []).append(it)

        for st, header in _STATUS_SECTIONS:
            bucket = grouped.get(st) or []
            if not bucket:
                continue
            lines.append(f"\n**{header}** ({len(bucket)})")
            for it in bucket:
                extras: List[str] = [f"v{it['version']}"]
                if it.get("decision_id") and st == "needs_you":
                    extras.append(f"decision=`{it['decision_id']}`")
                if it.get("waiting_note") and st == "waiting":
                    extras.append(f"等待: {it['waiting_note'][:60]}")
                if it.get("automation_id"):
                    extras.append(f"auto=`{it['automation_id']}`")
                extra_s = f" · {' · '.join(extras)}" if extras else ""
                lines.append(f"- **#{it['number']} {it['title']}** (`{it['item_id']}`){extra_s}")
        return "\n".join(lines)

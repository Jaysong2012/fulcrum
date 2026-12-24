"""TopicCoordinator: anti-collision middleware for inflight read dedup, exclusive write locks & redacted public blackboard."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional

from fulcrum.core.event_bus import EventBus
from fulcrum.core.guardrails import redact_secrets
from fulcrum.core.store import StateStore

VALID_TOPIC_MODES = ("read_inflight", "write_locked", "settled")
VALID_REQUEST_MODES = ("read", "write")


def normalize_topic_key(topic_key: str) -> str:
    key = " ".join(str(topic_key or "").strip().split())
    if not key:
        raise ValueError("topic_key cannot be empty")
    return key[:160]


def build_repo_branch_key(repo: str = "", branch: str = "") -> str:
    r = str(repo or "").strip()
    b = str(branch or "").strip()
    if r and b:
        return f"{r}:{b}"
    return r or b


@dataclass
class CoordinationResult:
    """Structured outcome of `TopicCoordinator.coordinate()`."""

    decision: str  # proceed | subscribed_inflight | write_locked
    topic_key: str
    mode: str  # read_inflight | write_locked | write_parallel | settled
    holder_instance_id: str = ""
    repo_branch_key: str = ""
    subscriber_count: int = 0
    recovered_zombie: bool = False
    reason: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class TopicCoordinator:
    """
    Lightweight SQLite-backed coordination middleware preventing duplicate reads and conflicting exclusive writes:
    - `read`: reuses active inflight read workers by subscribing callers (`subscribed_inflight`) and broadcasting once settled.
    - `write`: preserves Fulcrum's snapshot-fork parallel editing by default, and enforces mutual exclusion (`write_locked`)
      when `exclusive_write=True` or an active exclusive write lock already exists for the same `topic_key`.
    - Zombie lock self-healing: reclaims expired locks or locks held by terminated/crashed worker instances automatically.
    - Redacted public blackboard: `settle_topic()` enforces `guardrails.redact_secrets()` before persisting `public_summary`.
    """

    def __init__(
        self,
        store: StateStore,
        *,
        is_holder_alive: Optional[Callable[[str], bool]] = None,
        extra_secrets_provider: Optional[Callable[[], Iterable[str]]] = None,
        on_broadcast: Optional[Callable[[str, Dict[str, Any], str], None]] = None,
        event_bus: Optional[EventBus] = None,
        default_lock_ttl_sec: float = 1800.0,
        default_blackboard_ttl_sec: float = 7200.0,
    ) -> None:
        self.store = store
        self._is_holder_alive = is_holder_alive
        self._extra_secrets_provider = extra_secrets_provider
        self._on_broadcast = on_broadcast
        self.event_bus = event_bus
        self.default_lock_ttl_sec = max(1.0, float(default_lock_ttl_sec))
        self.default_blackboard_ttl_sec = max(0.0, float(default_blackboard_ttl_sec))
        self._lock = threading.RLock()

    def _extra_secrets(self) -> Iterable[str]:
        if self._extra_secrets_provider is None:
            return ()
        try:
            return list(self._extra_secrets_provider() or ())
        except Exception:
            return ()

    def _holder_is_alive(self, holder_instance_id: str) -> bool:
        hid = str(holder_instance_id or "").strip()
        if not hid:
            return False
        if self._is_holder_alive is None:
            return True
        try:
            return bool(self._is_holder_alive(hid))
        except Exception:
            return False

    def _reclaim_if_zombie_locked(self, topic: Optional[Dict[str, Any]], now: float) -> tuple[Optional[Dict[str, Any]], bool]:
        if topic is None:
            return None, False
        mode = topic.get("mode") or "settled"
        if mode not in ("read_inflight", "write_locked"):
            return topic, False

        expires_at = float(topic.get("expires_at") or 0.0)
        holder = str(topic.get("holder_instance_id") or "").strip()
        expired = expires_at > 0.0 and now >= expires_at
        holder_dead = bool(holder) and not self._holder_is_alive(holder)
        if not (expired or holder_dead):
            return topic, False

        # Reclaim zombie lock cleanly while preserving any previously settled non-expired summary.
        self.store.clear_topic_subscribers(topic["topic_key"])
        reclaimed = self.store.upsert_topic(
            {
                "topic_key": topic["topic_key"],
                "mode": "settled",
                "holder_instance_id": "",
                "repo_branch_key": topic.get("repo_branch_key", ""),
                "public_summary": topic.get("public_summary", ""),
                "expires_at": 0.0 if expired else expires_at,
                "updated_at": now,
            }
        )
        if self.event_bus is not None:
            self.event_bus.publish(
                "topic.recovered",
                {
                    "topic_key": topic["topic_key"],
                    "previous_mode": mode,
                    "previous_holder": holder,
                    "reason": "expired" if expired else "holder_dead",
                },
            )
        return reclaimed, True

    def coordinate(
        self,
        topic_key: str,
        mode: str,
        caller_key: str,
        repo: str = "",
        branch: str = "",
        holder_instance_id: str = "",
        exclusive_write: bool = False,
        *,
        channel_id: str = "",
        adapter_name: str = "",
        lock_ttl_sec: Optional[float] = None,
        now: Optional[float] = None,
    ) -> CoordinationResult:
        """Coordinates read deduplication and optional exclusive write locking for `topic_key`."""
        tkey = normalize_topic_key(topic_key)
        req_mode = str(mode or "read").strip().lower()
        if req_mode not in VALID_REQUEST_MODES:
            raise ValueError(f"Invalid topic coordination mode: {mode}. Must be 'read' or 'write'.")
        caller = str(caller_key or "").strip() or "anonymous"
        holder = str(holder_instance_id or "").strip()
        rb_key = build_repo_branch_key(repo, branch)
        ttl = self.default_lock_ttl_sec if lock_ttl_sec is None else max(1.0, float(lock_ttl_sec))
        now_ts = time.time() if now is None else float(now)

        with self._lock:
            existing = self.store.get_topic(tkey)
            existing, recovered = self._reclaim_if_zombie_locked(existing, now_ts)
            prev_summary = existing["public_summary"] if existing else ""

            if req_mode == "read":
                if (
                    existing is not None
                    and existing["mode"] == "read_inflight"
                    and (not holder or existing["holder_instance_id"] != holder)
                ):
                    self.store.add_topic_subscriber(
                        tkey,
                        caller,
                        channel_id=str(channel_id or ""),
                        adapter_name=str(adapter_name or ""),
                        subscribed_at=now_ts,
                    )
                    subs = self.store.list_topic_subscribers(tkey)
                    result = CoordinationResult(
                        decision="subscribed_inflight",
                        topic_key=tkey,
                        mode="read_inflight",
                        holder_instance_id=existing["holder_instance_id"],
                        repo_branch_key=existing["repo_branch_key"] or rb_key,
                        subscriber_count=len(subs),
                        recovered_zombie=recovered,
                        reason="Subscribed to active inflight read worker",
                    )
                    if self.event_bus is not None:
                        self.event_bus.publish("topic.subscribed", result.to_dict())
                    return result

                # Do not clobber an active exclusive write lock when a reader arrives;
                # register read_inflight when no active exclusive write lock holds the topic.
                if existing is not None and existing["mode"] == "write_locked":
                    return CoordinationResult(
                        decision="write_locked",
                        topic_key=tkey,
                        mode="write_locked",
                        holder_instance_id=existing["holder_instance_id"],
                        repo_branch_key=existing["repo_branch_key"] or rb_key,
                        recovered_zombie=recovered,
                        reason="Topic is currently write_locked",
                    )

                self.store.upsert_topic(
                    {
                        "topic_key": tkey,
                        "mode": "read_inflight",
                        "holder_instance_id": holder,
                        "repo_branch_key": rb_key or (existing["repo_branch_key"] if existing else ""),
                        "public_summary": prev_summary,
                        "expires_at": now_ts + ttl,
                        "updated_at": now_ts,
                    }
                )
                result = CoordinationResult(
                    decision="proceed",
                    topic_key=tkey,
                    mode="read_inflight",
                    holder_instance_id=holder,
                    repo_branch_key=rb_key,
                    subscriber_count=len(self.store.list_topic_subscribers(tkey)),
                    recovered_zombie=recovered,
                    reason="Registered as inflight read holder",
                )
                if self.event_bus is not None:
                    self.event_bus.publish("topic.updated", result.to_dict())
                return result

            # req_mode == "write"
            if (
                existing is not None
                and existing["mode"] == "write_locked"
                and (not holder or existing["holder_instance_id"] != holder)
            ):
                return CoordinationResult(
                    decision="write_locked",
                    topic_key=tkey,
                    mode="write_locked",
                    holder_instance_id=existing["holder_instance_id"],
                    repo_branch_key=existing["repo_branch_key"] or rb_key,
                    recovered_zombie=recovered,
                    reason="Exclusive write lock held by another active worker",
                )

            if exclusive_write:
                self.store.upsert_topic(
                    {
                        "topic_key": tkey,
                        "mode": "write_locked",
                        "holder_instance_id": holder,
                        "repo_branch_key": rb_key or (existing["repo_branch_key"] if existing else ""),
                        "public_summary": prev_summary,
                        "expires_at": now_ts + ttl,
                        "updated_at": now_ts,
                    }
                )
                result = CoordinationResult(
                    decision="proceed",
                    topic_key=tkey,
                    mode="write_locked",
                    holder_instance_id=holder,
                    repo_branch_key=rb_key,
                    recovered_zombie=recovered,
                    reason="Acquired exclusive write lock",
                )
                if self.event_bus is not None:
                    self.event_bus.publish("topic.updated", result.to_dict())
                return result

            # Default write mode preserves Fulcrum's snapshot-fork parallel editing capability.
            return CoordinationResult(
                decision="proceed",
                topic_key=tkey,
                mode="write_parallel",
                holder_instance_id=holder,
                repo_branch_key=rb_key,
                recovered_zombie=recovered,
                reason="Parallel write permitted (snapshot-fork compatible)",
            )

    def settle_topic(
        self,
        topic_key: str,
        summary: str,
        ttl_sec: Optional[float] = None,
        *,
        holder_instance_id: str = "",
        is_error: bool = False,
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Settles a topic, redacts secrets before writing to the public blackboard,
        and broadcasts the redacted summary to all registered subscribers.
        """
        tkey = normalize_topic_key(topic_key)
        ttl = self.default_blackboard_ttl_sec if ttl_sec is None else max(0.0, float(ttl_sec))
        now_ts = time.time() if now is None else float(now)
        safe_summary = redact_secrets(str(summary or "").strip(), self._extra_secrets())
        if len(safe_summary) > 2000:
            safe_summary = safe_summary[:1984].rstrip() + "\n...(truncated)"

        with self._lock:
            existing = self.store.get_topic(tkey)
            # If holder_instance_id is specified and a different active holder owns the topic, don't clobber it.
            if (
                holder_instance_id
                and existing is not None
                and existing["holder_instance_id"]
                and existing["holder_instance_id"] != holder_instance_id
                and existing["mode"] in ("read_inflight", "write_locked")
            ):
                return {"topic": existing, "summary": safe_summary, "notified_subscribers": []}

            subs = self.store.clear_topic_subscribers(tkey)
            # Preserve prior valid summary if settling an empty error
            stored_summary = safe_summary if (safe_summary and not is_error) else (
                safe_summary or (existing["public_summary"] if existing else "")
            )
            expires_at = (now_ts + ttl) if (stored_summary and ttl > 0.0) else 0.0
            settled = self.store.upsert_topic(
                {
                    "topic_key": tkey,
                    "mode": "settled",
                    "holder_instance_id": "",
                    "repo_branch_key": existing["repo_branch_key"] if existing else "",
                    "public_summary": stored_summary,
                    "expires_at": expires_at,
                    "updated_at": now_ts,
                }
            )

        if self.event_bus is not None:
            self.event_bus.publish(
                "topic.settled",
                {
                    "topic": settled,
                    "subscriber_count": len(subs),
                    "is_error": bool(is_error),
                },
            )

        broadcast_text = safe_summary or ("(任务失败，未返回结果)" if is_error else "(已完成，无摘要)")
        if self._on_broadcast is not None and subs:
            for sub in subs:
                try:
                    self._on_broadcast(tkey, sub, broadcast_text)
                except Exception:
                    pass

        return {
            "topic": settled,
            "summary": broadcast_text,
            "notified_subscribers": subs,
        }

    def release_holder(
        self,
        holder_instance_id: str,
        *,
        summary: str = "",
        ttl_sec: Optional[float] = None,
        is_error: bool = False,
    ) -> List[Dict[str, Any]]:
        """Settles all active topics currently held by `holder_instance_id`."""
        hid = str(holder_instance_id or "").strip()
        if not hid:
            return []
        held = self.store.list_topics(holder_instance_id=hid, limit=50)
        results: List[Dict[str, Any]] = []
        for item in held:
            if item["mode"] in ("read_inflight", "write_locked"):
                results.append(
                    self.settle_topic(
                        item["topic_key"],
                        summary,
                        ttl_sec=ttl_sec,
                        holder_instance_id=hid,
                        is_error=is_error,
                    )
                )
        return results

    def list_topics(
        self,
        *,
        include_expired: bool = False,
        limit: int = 50,
        now: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        """Lists topics with live zombie-lock healing and attached subscribers."""
        now_ts = time.time() if now is None else float(now)
        out: List[Dict[str, Any]] = []
        with self._lock:
            rows = self.store.list_topics(limit=max(1, int(limit)))
            for row in rows:
                healed, _ = self._reclaim_if_zombie_locked(row, now_ts)
                assert healed is not None
                exp = float(healed.get("expires_at") or 0.0)
                is_expired = (healed["mode"] == "settled") and exp > 0.0 and now_ts >= exp
                if is_expired and not include_expired:
                    continue
                subs = self.store.list_topic_subscribers(healed["topic_key"])
                entry = dict(healed)
                entry["subscribers"] = subs
                entry["subscriber_count"] = len(subs)
                entry["expired"] = is_expired
                out.append(entry)
        return out

    def format_public_blackboard(self, limit: int = 8, *, now: Optional[float] = None) -> str:
        """
        Returns a secret-redacted Markdown summary of non-expired settled public blackboard entries,
        safe for injection into `external_readonly` or cross-session contexts.
        """
        now_ts = time.time() if now is None else float(now)
        secrets = self._extra_secrets()
        entries: List[Dict[str, Any]] = []
        with self._lock:
            for row in self.store.list_topics(limit=max(limit * 3, 24)):
                healed, _ = self._reclaim_if_zombie_locked(row, now_ts)
                assert healed is not None
                summary = str(healed.get("public_summary") or "").strip()
                if not summary:
                    continue
                exp = float(healed.get("expires_at") or 0.0)
                if exp > 0.0 and now_ts >= exp:
                    continue
                entries.append(healed)
                if len(entries) >= max(1, int(limit)):
                    break
        if not entries:
            return ""
        lines = ["[Public Blackboard — redacted cross-session reference]"]
        for item in entries:
            clean = redact_secrets(" ".join(item["public_summary"].split()), secrets)[:320]
            rb = f" ({item['repo_branch_key']})" if item.get("repo_branch_key") else ""
            lines.append(f"- **`{item['topic_key']}`**{rb}: {clean}")
        return "\n".join(lines)

    def format_topics_markdown(self, limit: int = 20, *, now: Optional[float] = None) -> str:
        """Formats active topics, inflight subscribers, and non-expired blackboard entries for `/topics`."""
        topics = self.list_topics(include_expired=False, limit=limit, now=now)
        lines = ["**活跃议题与公共黑板 (`/topics`)**"]
        if not topics:
            lines.append("\n当前没有活跃议题或有效期内的公共黑板摘要。")
            return "\n".join(lines)

        active = [t for t in topics if t["mode"] in ("read_inflight", "write_locked")]
        settled = [t for t in topics if t["mode"] == "settled" and t.get("public_summary")]

        if active:
            lines.append("\n**在途协调与写锁**")
            for t in active:
                badge = "📖 读在途" if t["mode"] == "read_inflight" else "🔒 独占写锁"
                holder = f" · holder=`{t['holder_instance_id']}`" if t.get("holder_instance_id") else ""
                rb = f" · `{t['repo_branch_key']}`" if t.get("repo_branch_key") else ""
                sub_part = f" · 订阅者 `{t['subscriber_count']}`" if t.get("subscriber_count") else ""
                lines.append(f"- **`{t['topic_key']}`** [{badge}]{holder}{rb}{sub_part}")

        if settled:
            lines.append("\n**脱敏公共黑板**")
            for t in settled[:8]:
                snippet = " ".join(str(t["public_summary"]).split())[:180]
                rb = f" (`{t['repo_branch_key']}`)" if t.get("repo_branch_key") else ""
                lines.append(f"- **`{t['topic_key']}`**{rb}: {snippet}")

        if not active and not settled:
            lines.append("\n当前没有活跃议题或有效期内的公共黑板摘要。")
        return "\n".join(lines)

"""TopicCoordinator: anti-collision middleware for inflight read dedup, exclusive write locks & redacted public blackboard."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from fulcrum.core.event_bus import EventBus
from fulcrum.core.guardrails import normalize_session_scope, redact_secrets
from fulcrum.core.store import StateStore

VALID_TOPIC_MODES = ("read_inflight", "write_locked", "settled")
VALID_REQUEST_MODES = ("read", "write")
_EXT_RO_PREFIX = "ext_ro::"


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
    session_scope: str = "owner"

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class TopicCoordinator:
    """
    Lightweight SQLite-backed coordination middleware preventing duplicate reads and conflicting exclusive writes:
    - `read`: reuses active inflight read workers within the same `session_scope` (or explicitly public topics)
      by subscribing callers (`subscribed_inflight`) and broadcasting once settled.
    - `write`: preserves Fulcrum's snapshot-fork parallel editing by default, and enforces mutual exclusion (`write_locked`)
      when `exclusive_write=True` or an active exclusive write lock already exists for the same `topic_key`.
    - Lock-order safety: NEVER invokes external liveness callbacks (`is_holder_alive`), `event_bus.publish`,
      or `on_broadcast` while holding `self._lock`, eliminating AB-BA deadlocks with `FulcrumKernel._dispatch_lock`.
    - Scope isolation: `owner` private inflight reads/summaries are strictly isolated from `external_readonly` callers.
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

    def _publish_events(self, events: List[Tuple[str, Dict[str, Any]]]) -> None:
        if self.event_bus is None or not events:
            return
        for ev_name, payload in events:
            try:
                self.event_bus.publish(ev_name, payload)
            except Exception:
                pass

    @staticmethod
    def _is_visible_to_scope(topic: Dict[str, Any], caller_scope: str) -> bool:
        norm = normalize_session_scope(caller_scope)
        if norm == "owner":
            return True
        return bool(topic.get("is_public")) or normalize_session_scope(str(topic.get("session_scope") or "owner")) == "external_readonly"

    def _reclaim_topic_unlocked(
        self,
        topic: Dict[str, Any],
        now: float,
        *,
        expected_holder: str,
        reason: str,
    ) -> Tuple[Optional[Dict[str, Any]], bool, Optional[Tuple[str, Dict[str, Any]]]]:
        """Must be called with `self._lock` held. Re-checks holder identity before reclaiming."""
        latest = self.store.get_topic(topic["topic_key"])
        if latest is None:
            return None, False, None
        mode = latest.get("mode") or "settled"
        if mode not in ("read_inflight", "write_locked"):
            return latest, False, None
        cur_holder = str(latest.get("holder_instance_id") or "").strip()
        expires_at = float(latest.get("expires_at") or 0.0)
        expired = expires_at > 0.0 and now >= expires_at
        if not expired and cur_holder != expected_holder:
            return latest, False, None

        self.store.clear_topic_subscribers(latest["topic_key"])
        reclaimed = self.store.upsert_topic(
            {
                "topic_key": latest["topic_key"],
                "mode": "settled",
                "holder_instance_id": "",
                "repo_branch_key": latest.get("repo_branch_key", ""),
                "public_summary": latest.get("public_summary", ""),
                "session_scope": latest.get("session_scope", "owner"),
                "is_public": bool(latest.get("is_public", False)),
                "expires_at": 0.0 if expired else expires_at,
                "updated_at": now,
            }
        )
        ev = (
            "topic.recovered",
            {
                "topic_key": latest["topic_key"],
                "previous_mode": mode,
                "previous_holder": cur_holder,
                "reason": "expired" if expired else reason,
            },
        )
        return reclaimed, True, ev

    def _probe_and_reclaim_single(self, topic_key: str, now: float) -> Tuple[Optional[Dict[str, Any]], bool]:
        """Lock-safe zombie check for a single topic: probes liveness strictly OUTSIDE `self._lock`."""
        with self._lock:
            topic = self.store.get_topic(topic_key)
        if topic is None:
            return None, False
        mode = topic.get("mode") or "settled"
        if mode not in ("read_inflight", "write_locked"):
            return topic, False

        expires_at = float(topic.get("expires_at") or 0.0)
        holder = str(topic.get("holder_instance_id") or "").strip()
        expired = expires_at > 0.0 and now >= expires_at
        holder_dead = False
        if not expired and holder:
            # Critical: probe holder liveness completely outside `self._lock`
            holder_dead = not self._holder_is_alive(holder)
        if not (expired or holder_dead):
            return topic, False

        ev: Optional[Tuple[str, Dict[str, Any]]] = None
        with self._lock:
            reclaimed, did_reclaim, ev = self._reclaim_topic_unlocked(
                topic,
                now,
                expected_holder=holder,
                reason="expired" if expired else "holder_dead",
            )
        if ev is not None:
            self._publish_events([ev])
        return reclaimed, did_reclaim

    def _probe_and_reclaim_batch(self, rows: List[Dict[str, Any]], now: float) -> List[Dict[str, Any]]:
        """Lock-safe batch zombie healing: probes all active holders strictly OUTSIDE `self._lock`."""
        if not rows:
            return []
        to_reclaim: List[Tuple[Dict[str, Any], str, str]] = []
        alive_cache: Dict[str, bool] = {}

        for row in rows:
            mode = row.get("mode") or "settled"
            if mode not in ("read_inflight", "write_locked"):
                continue
            expires_at = float(row.get("expires_at") or 0.0)
            holder = str(row.get("holder_instance_id") or "").strip()
            if expires_at > 0.0 and now >= expires_at:
                to_reclaim.append((row, holder, "expired"))
                continue
            if holder:
                if holder not in alive_cache:
                    alive_cache[holder] = self._holder_is_alive(holder)
                if not alive_cache[holder]:
                    to_reclaim.append((row, holder, "holder_dead"))

        if not to_reclaim:
            return rows

        reclaimed_map: Dict[str, Dict[str, Any]] = {}
        events: List[Tuple[str, Dict[str, Any]]] = []
        with self._lock:
            for row, expected_holder, reason in to_reclaim:
                healed, _, ev = self._reclaim_topic_unlocked(
                    row,
                    now,
                    expected_holder=expected_holder,
                    reason=reason,
                )
                if healed is not None:
                    reclaimed_map[row["topic_key"]] = healed
                if ev is not None:
                    events.append(ev)

        self._publish_events(events)
        return [reclaimed_map.get(r["topic_key"], r) for r in rows]

    def _resolve_scoped_topic_key(self, raw_tkey: str, eff_scope: str) -> str:
        """
        Ensures `external_readonly` callers never collide with or subscribe to private `owner` topics.
        If `raw_tkey` is already an explicitly public inflight read topic, external callers may reuse it;
        otherwise external callers operate in the physically isolated `ext_ro::` namespace.
        """
        if eff_scope != "external_readonly":
            return raw_tkey
        if raw_tkey.startswith(_EXT_RO_PREFIX):
            return raw_tkey
        with self._lock:
            existing = self.store.get_topic(raw_tkey)
        if existing is not None and bool(existing.get("is_public")) and existing.get("mode") == "read_inflight":
            return raw_tkey
        return normalize_topic_key(f"{_EXT_RO_PREFIX}{raw_tkey}")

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
        session_scope: str = "owner",
        is_public: bool = False,
        now: Optional[float] = None,
    ) -> CoordinationResult:
        """Coordinates read deduplication and optional exclusive write locking for `topic_key`."""
        raw_tkey = normalize_topic_key(topic_key)
        eff_scope = normalize_session_scope(session_scope)
        req_mode = str(mode or "read").strip().lower()
        if req_mode not in VALID_REQUEST_MODES:
            raise ValueError(f"Invalid topic coordination mode: {mode}. Must be 'read' or 'write'.")
        if eff_scope == "external_readonly" and (req_mode == "write" or exclusive_write):
            raise PermissionError("external_readonly scope cannot coordinate write topics")

        caller = str(caller_key or "").strip() or "anonymous"
        holder = str(holder_instance_id or "").strip()
        rb_key = build_repo_branch_key(repo, branch)
        ttl = self.default_lock_ttl_sec if lock_ttl_sec is None else max(1.0, float(lock_ttl_sec))
        now_ts = time.time() if now is None else float(now)

        tkey = self._resolve_scoped_topic_key(raw_tkey, eff_scope)
        eff_public = True if eff_scope == "external_readonly" else bool(is_public)

        # Phase 1 (outside self._lock): probe and self-heal any expired/dead zombie holder.
        _, recovered = self._probe_and_reclaim_single(tkey, now_ts)

        events: List[Tuple[str, Dict[str, Any]]] = []
        result: Optional[CoordinationResult] = None

        for _attempt in range(2):
            probe_holder = ""
            with self._lock:
                existing = self.store.get_topic(tkey)
                if existing is not None and existing["mode"] in ("read_inflight", "write_locked"):
                    expires_at = float(existing.get("expires_at") or 0.0)
                    cur_holder = str(existing.get("holder_instance_id") or "").strip()
                    if expires_at > 0.0 and now_ts >= expires_at:
                        existing, did_rec, ev = self._reclaim_topic_unlocked(
                            existing,
                            now_ts,
                            expected_holder=cur_holder,
                            reason="expired",
                        )
                        recovered = recovered or did_rec
                        if ev is not None:
                            events.append(ev)
                    elif cur_holder and cur_holder != holder and _attempt == 0:
                        # If another holder raced in between Phase 1 and lock acquisition, probe it outside lock once.
                        probe_holder = cur_holder

                if not probe_holder:
                    prev_summary = existing["public_summary"] if existing else ""
                    prev_scope = normalize_session_scope(
                        str(existing.get("session_scope") or "owner") if existing else eff_scope
                    )
                    prev_public = bool(existing.get("is_public", False)) if existing else eff_public

                    if req_mode == "read":
                        # Double-check scope boundary: external_readonly MUST NEVER subscribe to private owner inflight reads.
                        can_subscribe = (
                            existing is not None
                            and existing["mode"] == "read_inflight"
                            and (not holder or existing["holder_instance_id"] != holder)
                            and (prev_scope == eff_scope or prev_public)
                        )
                        if can_subscribe:
                            assert existing is not None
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
                                session_scope=eff_scope,
                            )
                            events.append(("topic.subscribed", result.to_dict()))
                            break

                        # Do not clobber an active exclusive write lock when a reader arrives.
                        if existing is not None and existing["mode"] == "write_locked":
                            result = CoordinationResult(
                                decision="write_locked",
                                topic_key=tkey,
                                mode="write_locked",
                                holder_instance_id=existing["holder_instance_id"],
                                repo_branch_key=existing["repo_branch_key"] or rb_key,
                                recovered_zombie=recovered,
                                reason="Topic is currently write_locked",
                                session_scope=eff_scope,
                            )
                            break

                        self.store.upsert_topic(
                            {
                                "topic_key": tkey,
                                "mode": "read_inflight",
                                "holder_instance_id": holder,
                                "repo_branch_key": rb_key or (existing["repo_branch_key"] if existing else ""),
                                "public_summary": prev_summary,
                                "session_scope": eff_scope,
                                "is_public": eff_public,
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
                            session_scope=eff_scope,
                        )
                        events.append(("topic.updated", result.to_dict()))
                        break

                    # req_mode == "write" (owner only)
                    if (
                        existing is not None
                        and existing["mode"] == "write_locked"
                        and (not holder or existing["holder_instance_id"] != holder)
                    ):
                        result = CoordinationResult(
                            decision="write_locked",
                            topic_key=tkey,
                            mode="write_locked",
                            holder_instance_id=existing["holder_instance_id"],
                            repo_branch_key=existing["repo_branch_key"] or rb_key,
                            recovered_zombie=recovered,
                            reason="Exclusive write lock held by another active worker",
                            session_scope=eff_scope,
                        )
                        break

                    if exclusive_write:
                        self.store.upsert_topic(
                            {
                                "topic_key": tkey,
                                "mode": "write_locked",
                                "holder_instance_id": holder,
                                "repo_branch_key": rb_key or (existing["repo_branch_key"] if existing else ""),
                                "public_summary": prev_summary,
                                "session_scope": eff_scope,
                                "is_public": eff_public,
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
                            session_scope=eff_scope,
                        )
                        events.append(("topic.updated", result.to_dict()))
                        break

                    # Default write mode preserves Fulcrum's snapshot-fork parallel editing capability.
                    result = CoordinationResult(
                        decision="proceed",
                        topic_key=tkey,
                        mode="write_parallel",
                        holder_instance_id=holder,
                        repo_branch_key=rb_key,
                        recovered_zombie=recovered,
                        reason="Parallel write permitted (snapshot-fork compatible)",
                        session_scope=eff_scope,
                    )
                    break

            # Probe newly seen holder strictly outside `self._lock`
            if probe_holder and not self._holder_is_alive(probe_holder):
                _, did_rec = self._probe_and_reclaim_single(tkey, now_ts)
                recovered = recovered or did_rec

        self._publish_events(events)
        assert result is not None
        return result

    def settle_topic(
        self,
        topic_key: str,
        summary: str,
        ttl_sec: Optional[float] = None,
        *,
        holder_instance_id: str = "",
        is_error: bool = False,
        is_public: Optional[bool] = None,
        session_scope: Optional[str] = None,
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Settles a topic, redacts secrets before writing summary, preserves scope visibility,
        and broadcasts the redacted summary to registered same-scope subscribers outside locks.
        """
        tkey = normalize_topic_key(topic_key)
        ttl = self.default_blackboard_ttl_sec if ttl_sec is None else max(0.0, float(ttl_sec))
        now_ts = time.time() if now is None else float(now)
        safe_summary = redact_secrets(str(summary or "").strip(), self._extra_secrets())
        if len(safe_summary) > 2000:
            safe_summary = safe_summary[:1984].rstrip() + "\n...(truncated)"

        with self._lock:
            existing = self.store.get_topic(tkey)
            if (
                holder_instance_id
                and existing is not None
                and existing["holder_instance_id"]
                and existing["holder_instance_id"] != holder_instance_id
                and existing["mode"] in ("read_inflight", "write_locked")
            ):
                return {"topic": existing, "summary": safe_summary, "notified_subscribers": []}

            subs = self.store.clear_topic_subscribers(tkey)
            eff_scope = (
                normalize_session_scope(session_scope)
                if session_scope is not None
                else (normalize_session_scope(existing.get("session_scope", "owner")) if existing else "owner")
            )
            if is_public is not None:
                eff_public = bool(is_public)
            elif existing is not None:
                eff_public = bool(existing.get("is_public", False)) or eff_scope == "external_readonly"
            else:
                # Direct settle_topic() publish (without prior private coordinate) publishes to public blackboard
                eff_public = True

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
                    "session_scope": eff_scope,
                    "is_public": eff_public,
                    "expires_at": expires_at,
                    "updated_at": now_ts,
                }
            )

        self._publish_events(
            [
                (
                    "topic.settled",
                    {
                        "topic": settled,
                        "subscriber_count": len(subs),
                        "is_error": bool(is_error),
                    },
                )
            ]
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
        session_scope: str = "owner",
        now: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        """Lists topics visible to `session_scope` with lock-free zombie-lock healing and attached subscribers."""
        now_ts = time.time() if now is None else float(now)
        eff_scope = normalize_session_scope(session_scope)
        with self._lock:
            rows = self.store.list_topics(limit=max(1, int(limit)))

        healed_rows = self._probe_and_reclaim_batch(rows, now_ts)

        out: List[Dict[str, Any]] = []
        with self._lock:
            for healed in healed_rows:
                if not self._is_visible_to_scope(healed, eff_scope):
                    continue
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

    def format_public_blackboard(
        self,
        limit: int = 8,
        *,
        session_scope: str = "external_readonly",
        now: Optional[float] = None,
    ) -> str:
        """
        Returns a secret-redacted Markdown summary of non-expired settled blackboard entries visible to `session_scope`.
        For `external_readonly`, strictly excludes private `owner` topics (`is_public=False`).
        """
        now_ts = time.time() if now is None else float(now)
        eff_scope = normalize_session_scope(session_scope)
        secrets = self._extra_secrets()
        with self._lock:
            rows = self.store.list_topics(limit=max(limit * 3, 24))

        healed_rows = self._probe_and_reclaim_batch(rows, now_ts)

        entries: List[Dict[str, Any]] = []
        for healed in healed_rows:
            if not self._is_visible_to_scope(healed, eff_scope):
                continue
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

    def format_topics_markdown(
        self,
        limit: int = 20,
        *,
        session_scope: str = "owner",
        now: Optional[float] = None,
    ) -> str:
        """Formats active topics, inflight subscribers, and non-expired blackboard entries for `/topics`."""
        eff_scope = normalize_session_scope(session_scope)
        topics = self.list_topics(include_expired=False, limit=limit, session_scope=eff_scope, now=now)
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
                holder = (
                    f" · holder=`{t['holder_instance_id']}`"
                    if (eff_scope == "owner" and t.get("holder_instance_id"))
                    else ""
                )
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

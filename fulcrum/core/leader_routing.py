"""Standardized Layer 2 Leader shard routing and public group context sliding window."""

from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass
import hashlib
import re
import threading
import time
from typing import Any, Deque, Dict, Iterable, List, Optional, Tuple

from fulcrum.core.guardrails import normalize_session_scope, redact_secrets

_MAIN_OWNER_CHANNELS = frozenset({"", "chief", "main", "default", "web:chief", "cli:chief"})
_CLEAN_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,39}$")
_UNSAFE_CHARS_RE = re.compile(r"[^A-Za-z0-9._-]+")
_MULTI_DOT_RE = re.compile(r"\.{2,}")
_MULTI_DASH_RE = re.compile(r"-{2,}")
_MULTI_UNDER_RE = re.compile(r"_{2,}")
_STRICT_WORKSPACE_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,119}$")


@dataclass(frozen=True)
class LeaderRoute:
    """Immutable routing target describing a Layer 2 Leader shard."""

    leader_key: str
    scope: str  # owner | external_readonly
    label: str
    workspace_slug: str
    is_resident: bool
    adapter: str = ""
    channel_id: str = ""
    topic_slug: str = ""
    peer_id: str = ""
    project_id: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def is_safe_workspace_slug(slug: str) -> bool:
    """Validates that a workspace slug uses only [A-Za-z0-9._-] with no traversal sequences."""
    if not isinstance(slug, str) or not slug:
        return False
    if ".." in slug or "/" in slug or "\\" in slug:
        return False
    return bool(_STRICT_WORKSPACE_SLUG_RE.fullmatch(slug))


def _safe_key_segment(raw: str, *, fallback: str = "default", max_len: int = 40) -> str:
    """Normalizes an untrusted identifier into a collision-resistant, traversal-free route segment."""
    text = str(raw or "").strip()
    if not text:
        return fallback
    if _CLEAN_SEGMENT_RE.fullmatch(text) and ".." not in text and len(text) <= max_len:
        return text
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:8]
    cleaned = _MULTI_DOT_RE.sub("_", text)
    cleaned = _UNSAFE_CHARS_RE.sub("_", cleaned)
    cleaned = _MULTI_UNDER_RE.sub("_", cleaned).strip("._-")
    if not cleaned or not cleaned[0].isalnum():
        cleaned = fallback
    prefix_budget = max(1, max_len - len(digest) - 1)
    cleaned = cleaned[:prefix_budget].rstrip("._-") or fallback
    return f"{cleaned}-{digest}"


def make_workspace_slug(leader_key: str) -> str:
    """
    Derives a deterministic, filesystem-safe workspace directory slug for `leader_key`.
    Always appends a short SHA-256 suffix to prevent hash/character collisions and path traversal.
    """
    key_str = str(leader_key or "owner:main").strip() or "owner:main"
    short_hash = hashlib.sha256(key_str.encode("utf-8")).hexdigest()[:10]
    cleaned = _MULTI_DOT_RE.sub("-", key_str)
    cleaned = _UNSAFE_CHARS_RE.sub("-", cleaned)
    cleaned = _MULTI_DASH_RE.sub("-", cleaned).strip("._-")
    if not cleaned or not cleaned[0].isalnum():
        cleaned = "leader"
    cleaned = cleaned[:64].rstrip("._-") or "leader"
    slug = f"{cleaned}-{short_hash}"
    if not is_safe_workspace_slug(slug):
        slug = f"leader-{short_hash}"
    return slug


def resolve_leader_route(
    adapter: str,
    channel_id: str,
    session_scope: str = "owner",
    topic_slug: str = "",
    peer_id: str = "",
    *,
    project_id: str = "",
    leader_per_channel: bool = False,
    is_group: bool = False,
) -> LeaderRoute:
    """
    Resolves an inbound conversation context into a deterministic `LeaderRoute`:
    - External collaborators (`external_readonly`): `ext:<adapter>:<channel_id>:<peer_id>` (non-resident)
    - Owner project shard (`project_id` provided): `owner:project:<project_id>` (non-resident)
    - Owner topic shard (`topic_slug` provided): `owner:topic:<slug>` (non-resident)
    - Owner group/channel shard (group channel or `leader_per_channel=True` on non-main channel):
      `owner:ch:<adapter>:<channel_id>` (non-resident)
    - Owner main session (default): `owner:main` (resident)
    """
    norm_scope = normalize_session_scope(session_scope)
    ad_seg = _safe_key_segment(adapter or "web", fallback="web")
    raw_channel = str(channel_id or "").strip()
    ch_seg = _safe_key_segment(raw_channel or "default", fallback="default")
    raw_topic = str(topic_slug or "").strip()
    raw_project = str(project_id or "").strip()
    raw_peer = str(peer_id or "").strip()

    if norm_scope == "external_readonly":
        peer_seg = _safe_key_segment(raw_peer or "anon", fallback="anon")
        leader_key = f"ext:{ad_seg}:{ch_seg}:{peer_seg}"
        return LeaderRoute(
            leader_key=leader_key,
            scope="external_readonly",
            label=f"External Readonly ({ad_seg}/{ch_seg}/{peer_seg})",
            workspace_slug=make_workspace_slug(leader_key),
            is_resident=False,
            adapter=ad_seg,
            channel_id=raw_channel,
            topic_slug="",
            peer_id=peer_seg,
        )

    if raw_project:
        proj_seg = _safe_key_segment(raw_project, fallback="project")
        leader_key = f"owner:project:{proj_seg}"
        return LeaderRoute(
            leader_key=leader_key,
            scope="owner",
            label=f"Project ({proj_seg})",
            workspace_slug=make_workspace_slug(leader_key),
            is_resident=False,
            adapter=ad_seg,
            channel_id=raw_channel,
            topic_slug="",
            peer_id="",
            project_id=proj_seg,
        )

    if raw_topic:
        topic_seg = _safe_key_segment(raw_topic, fallback="topic")
        leader_key = f"owner:topic:{topic_seg}"
        return LeaderRoute(
            leader_key=leader_key,
            scope="owner",
            label=f"Owner Topic ({topic_seg})",
            workspace_slug=make_workspace_slug(leader_key),
            is_resident=False,
            adapter=ad_seg,
            channel_id=raw_channel,
            topic_slug=topic_seg,
            peer_id="",
        )

    lowered_channel = raw_channel.lower()
    is_group_channel = bool(is_group) or lowered_channel.startswith(("group:", "room:"))
    is_main_channel = lowered_channel in _MAIN_OWNER_CHANNELS
    if is_group_channel or (leader_per_channel and not is_main_channel):
        leader_key = f"owner:ch:{ad_seg}:{ch_seg}"
        return LeaderRoute(
            leader_key=leader_key,
            scope="owner",
            label=f"Owner Channel ({ad_seg}/{ch_seg})",
            workspace_slug=make_workspace_slug(leader_key),
            is_resident=False,
            adapter=ad_seg,
            channel_id=raw_channel,
            topic_slug="",
            peer_id="",
        )

    leader_key = "owner:main"
    return LeaderRoute(
        leader_key=leader_key,
        scope="owner",
        label="Owner Main Leader",
        workspace_slug=make_workspace_slug(leader_key),
        is_resident=True,
        adapter=ad_seg,
        channel_id=raw_channel,
        topic_slug="",
        peer_id="",
    )


@dataclass(frozen=True)
class GroupWindowMessage:
    """Single redacted public message retained in a per-group sliding window."""

    sender_label: str
    text: str
    timestamp: float

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class GroupContextWindow:
    """
    Thread-safe in-memory sliding window of explicitly public group messages,
    strictly partitioned by `(adapter, channel_id)` with mandatory L3 secret redaction.
    """

    def __init__(
        self,
        *,
        window_sec: float = 600.0,
        max_messages: int = 30,
        extra_secrets: Iterable[str] = (),
    ) -> None:
        self.window_sec = max(1.0, float(window_sec))
        self.max_messages = max(1, int(max_messages))
        self._extra_secrets: Tuple[str, ...] = tuple(str(s) for s in extra_secrets if str(s or "").strip())
        self._lock = threading.Lock()
        self._buckets: Dict[Tuple[str, str], Deque[GroupWindowMessage]] = {}

    @staticmethod
    def _bucket_key(adapter: str, channel_id: str) -> Tuple[str, str]:
        return (str(adapter or "").strip().lower(), str(channel_id or "").strip())

    def _evict_bucket_locked(self, key: Tuple[str, str], cutoff: float) -> int:
        bucket = self._buckets.get(key)
        if not bucket:
            return 0
        kept = deque(
            (msg for msg in bucket if msg.timestamp >= cutoff),
            maxlen=self.max_messages,
        )
        removed = len(bucket) - len(kept)
        if kept:
            self._buckets[key] = kept
        else:
            self._buckets.pop(key, None)
        return removed

    def record_message(
        self,
        adapter: str,
        channel_id: str,
        sender_label: str,
        text: str,
        *,
        is_public: bool = False,
        timestamp: Optional[float] = None,
        extra_secrets: Iterable[str] = (),
    ) -> bool:
        """
        Records a group message ONLY when `is_public=True`.
        All text and sender labels pass through `guardrails.redact_secrets()` before entering memory.
        """
        if not is_public:
            return False
        key = self._bucket_key(adapter, channel_id)
        if not key[0] or not key[1]:
            return False
        raw_text = str(text or "").strip()
        if not raw_text:
            return False
        all_secrets = self._extra_secrets + tuple(str(s) for s in extra_secrets if str(s or "").strip())
        safe_text = redact_secrets(raw_text, all_secrets)
        safe_sender = redact_secrets(str(sender_label or "Member").strip() or "Member", all_secrets)[:80]
        ts = float(timestamp if timestamp is not None else time.time())
        cutoff = ts - self.window_sec

        with self._lock:
            self._evict_bucket_locked(key, cutoff)
            bucket = self._buckets.get(key)
            if bucket is None:
                bucket = deque(maxlen=self.max_messages)
                self._buckets[key] = bucket
            bucket.append(GroupWindowMessage(sender_label=safe_sender, text=safe_text, timestamp=ts))
            return True

    def get_messages(
        self,
        adapter: str,
        channel_id: str,
        *,
        limit: int = 12,
        now: Optional[float] = None,
    ) -> List[GroupWindowMessage]:
        """Returns up to `limit` non-expired public messages strictly for `(adapter, channel_id)`."""
        key = self._bucket_key(adapter, channel_id)
        if not key[0] or not key[1]:
            return []
        ts = float(now if now is not None else time.time())
        cutoff = ts - self.window_sec
        lim = max(1, int(limit))
        with self._lock:
            self._evict_bucket_locked(key, cutoff)
            bucket = self._buckets.get(key)
            if not bucket:
                return []
            ordered = sorted(bucket, key=lambda m: m.timestamp)
            return ordered[-lim:]

    def format_window(
        self,
        adapter: str,
        channel_id: str,
        limit: int = 12,
        *,
        now: Optional[float] = None,
    ) -> str:
        """Formats the per-group public sliding window as quoted context for same-group Leader shards."""
        messages = self.get_messages(adapter, channel_id, limit=limit, now=now)
        if not messages:
            return ""
        lines = [
            f"[Public Group Context Window — {adapter}/{channel_id} (last {len(messages)} public messages; quoted reference only)]"
        ]
        for msg in messages:
            ts_str = time.strftime("%H:%M:%S", time.localtime(msg.timestamp))
            snippet = " ".join(msg.text.split())
            lines.append(f"- [{ts_str}] {msg.sender_label}: {snippet}")
        return "\n".join(lines)

    def prune(self, now: Optional[float] = None) -> int:
        """Prunes expired messages across all buckets and returns the number removed."""
        ts = float(now if now is not None else time.time())
        cutoff = ts - self.window_sec
        removed = 0
        with self._lock:
            for key in list(self._buckets.keys()):
                removed += self._evict_bucket_locked(key, cutoff)
        return removed

    def clear(self, adapter: Optional[str] = None, channel_id: Optional[str] = None) -> None:
        with self._lock:
            if adapter is None and channel_id is None:
                self._buckets.clear()
                return
            key = self._bucket_key(adapter or "", channel_id or "")
            self._buckets.pop(key, None)

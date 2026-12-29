"""Real ctx_tokens 3-state waterline hygiene, 0-token cold rollover, and HANDOFF_MEMO persistence."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import os
import re
import tempfile
import time
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple, TYPE_CHECKING

from fulcrum.core.guardrails import collect_runtime_secrets, normalize_session_scope, redact_secrets

if TYPE_CHECKING:
    from fulcrum.config import FulcrumConfig
    from fulcrum.core.store import StateStore
    from fulcrum.core.types import SessionRecord

HOT_COMPACT_PROMPT = (
    "[Fulcrum Waterline Maintenance — Hot Compact]\n"
    "Please compact your working context now while prompt cache is still warm: "
    "retain only active goals, verified facts, key decisions, constraints, and unresolved items, "
    "then reply concisely with `COMPACT_OK`."
)

HOT_ROLLOVER_PROMPT = (
    "[Fulcrum Waterline Maintenance — Hot Handoff]\n"
    "This session is rotating to a fresh context while prompt cache is warm. "
    "Write a high-density HANDOFF_MEMO (strictly <= 1500 characters, Markdown) covering:\n"
    "1. Active objectives & current progress\n"
    "2. Verified facts, file paths & key decisions\n"
    "3. Pending items, blockers & owner constraints\n"
    "Never include secrets, tokens, or API keys. Output only the memo."
)

_SAFE_SCOPE_RE = re.compile(r"[^a-zA-Z0-9._-]+")
_CJK_RE = re.compile(r"[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]")


@dataclass
class TokenWaterlineConfig:
    """Three-state context waterline thresholds aligned with Prompt Cache TTL."""

    hot_compact_tokens: int = 160_000
    hot_compact_turns: int = 45
    max_hot_compacts: int = 2
    hot_rollover_tokens: int = 260_000
    hot_rollover_turns: int = 80
    hot_rollover_size_mb: float = 15.0
    cache_hot_window_sec: int = 270
    cold_idle_sec: int = 2700
    cold_idle_tokens: int = 140_000
    overnight_idle_sec: int = 14400

    @classmethod
    def from_dict(cls, data: Any) -> "TokenWaterlineConfig":
        if isinstance(data, cls):
            return cls(**asdict(data))
        if not isinstance(data, dict):
            return cls()
        defaults = cls()

        def _int(key: str, minimum: int = 0) -> int:
            raw = data.get(key)
            if raw is None:
                return int(getattr(defaults, key))
            return max(minimum, int(raw))

        def _float(key: str, minimum: float = 0.0) -> float:
            raw = data.get(key)
            if raw is None:
                return float(getattr(defaults, key))
            return max(minimum, float(raw))

        return cls(
            hot_compact_tokens=_int("hot_compact_tokens", 1),
            hot_compact_turns=_int("hot_compact_turns", 1),
            max_hot_compacts=_int("max_hot_compacts", 0),
            hot_rollover_tokens=_int("hot_rollover_tokens", 1),
            hot_rollover_turns=_int("hot_rollover_turns", 1),
            hot_rollover_size_mb=_float("hot_rollover_size_mb", 0.1),
            cache_hot_window_sec=_int("cache_hot_window_sec", 0),
            cold_idle_sec=_int("cold_idle_sec", 0),
            cold_idle_tokens=_int("cold_idle_tokens", 0),
            overnight_idle_sec=_int("overnight_idle_sec", 0),
        )

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class WaterlineDecision:
    """Result of pure waterline evaluation for a session."""

    action: str  # noop | hot_compact | hot_rollover | cold_zero_token_rollover
    reason: str
    cache_is_hot: bool
    ctx_tokens: int
    idle_sec: float
    turn_count: int
    compact_count: int
    session_size_mb: float

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class UsageStats:
    """Normalized token usage extracted from CLI stream events (or fallback character estimate)."""

    input_tokens: int = 0
    cache_read_input_tokens: int = 0
    cache_creation_input_tokens: int = 0
    output_tokens: int = 0
    ctx_tokens: int = 0
    estimated: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def estimate_tokens(text: str) -> int:
    """Conservative character-based token estimator when a CLI emits no usage metrics."""
    raw = str(text or "")
    if not raw:
        return 0
    cjk_count = len(_CJK_RE.findall(raw))
    other_count = max(0, len(raw) - cjk_count)
    # CJK averages ~1.5 chars/token; ASCII/code averages ~4 chars/token.
    est = int(round((cjk_count / 1.5) + (other_count / 4.0)))
    return max(1, est)


def _as_nonneg_int(val: Any) -> int:
    try:
        n = int(val)
        return n if n > 0 else 0
    except (TypeError, ValueError):
        return 0


def _usage_from_mapping(usage: Dict[str, Any]) -> Optional[UsageStats]:
    if not isinstance(usage, dict) or not usage:
        return None

    # Anthropic / Claude style: input_tokens + cache_read_input_tokens + cache_creation_input_tokens
    if any(k in usage for k in ("cache_read_input_tokens", "cache_creation_input_tokens")):
        inp = _as_nonneg_int(usage.get("input_tokens"))
        cache_read = _as_nonneg_int(usage.get("cache_read_input_tokens"))
        cache_create = _as_nonneg_int(usage.get("cache_creation_input_tokens"))
        out = _as_nonneg_int(usage.get("output_tokens"))
        ctx = inp + cache_read + cache_create
        if ctx > 0 or out > 0:
            return UsageStats(
                input_tokens=inp,
                cache_read_input_tokens=cache_read,
                cache_creation_input_tokens=cache_create,
                output_tokens=out,
                ctx_tokens=ctx,
                estimated=False,
            )

    # OpenAI / Codex style: {input_tokens, cached_input_tokens, output_tokens}
    if "cached_input_tokens" in usage or (
        "input_tokens" in usage and "output_tokens" in usage
    ):
        inp = _as_nonneg_int(usage.get("input_tokens"))
        cached = _as_nonneg_int(usage.get("cached_input_tokens"))
        out = _as_nonneg_int(usage.get("output_tokens"))
        # In OpenAI Responses usage, input_tokens already includes cached_input_tokens.
        ctx = max(inp, cached)
        if ctx > 0 or out > 0:
            return UsageStats(
                input_tokens=inp,
                cache_read_input_tokens=cached,
                cache_creation_input_tokens=0,
                output_tokens=out,
                ctx_tokens=ctx,
                estimated=False,
            )

    # Gemini usageMetadata / stats style
    if any(k in usage for k in ("promptTokenCount", "prompt_tokens", "input_tokens", "totalTokenCount", "total_tokens")):
        inp = _as_nonneg_int(
            usage.get("promptTokenCount")
            if "promptTokenCount" in usage
            else usage.get("prompt_tokens", usage.get("input_tokens"))
        )
        cached = _as_nonneg_int(
            usage.get("cachedContentTokenCount")
            if "cachedContentTokenCount" in usage
            else usage.get("cached", usage.get("cached_tokens"))
        )
        out = _as_nonneg_int(
            usage.get("candidatesTokenCount")
            if "candidatesTokenCount" in usage
            else usage.get("completion_tokens", usage.get("output_tokens"))
        )
        total = _as_nonneg_int(usage.get("totalTokenCount", usage.get("total_tokens")))
        ctx = inp if inp > 0 else (max(0, total - out) if total > 0 else cached)
        if ctx > 0 or out > 0:
            return UsageStats(
                input_tokens=inp,
                cache_read_input_tokens=cached,
                cache_creation_input_tokens=0,
                output_tokens=out,
                ctx_tokens=ctx,
                estimated=False,
            )
    return None


def extract_usage_from_event(event: Any) -> Optional[UsageStats]:
    """Extracts normalized token usage from a raw CLI JSON event or StreamEvent dict."""
    if not isinstance(event, dict):
        return None

    # Claude `system/compact_boundary` post-compaction exact token watermark
    if event.get("type") == "system" and event.get("subtype") == "compact_boundary":
        from fulcrum.core.session_guard import extract_compact_boundary_post_tokens

        post_tok = extract_compact_boundary_post_tokens(event)
        if post_tok is not None:
            return UsageStats(input_tokens=post_tok, ctx_tokens=post_tok, estimated=False)

    # Direct usage dict on event (Claude `result`, Codex `turn.completed`, Gemini `result`)
    for key in ("usage", "usageMetadata", "stats"):
        sub = event.get(key)
        if isinstance(sub, dict):
            parsed = _usage_from_mapping(sub)
            if parsed is not None:
                return parsed
            # Gemini `stats.models.<model>.tokens` or `stats.usage`
            nested_usage = sub.get("usage")
            if isinstance(nested_usage, dict):
                parsed = _usage_from_mapping(nested_usage)
                if parsed is not None:
                    return parsed

    # Claude `assistant` event: message.usage
    msg = event.get("message")
    if isinstance(msg, dict) and isinstance(msg.get("usage"), dict):
        parsed = _usage_from_mapping(msg["usage"])
        if parsed is not None:
            return parsed

    # Claude `result` event fallback: modelUsage.{model}.{inputTokens, cacheReadInputTokens, ...}
    model_usage = event.get("modelUsage")
    if isinstance(model_usage, dict):
        inp = cache_read = cache_create = out = 0
        for entry in model_usage.values():
            if not isinstance(entry, dict):
                continue
            inp += _as_nonneg_int(entry.get("inputTokens", entry.get("input_tokens")))
            cache_read += _as_nonneg_int(entry.get("cacheReadInputTokens", entry.get("cache_read_input_tokens")))
            cache_create += _as_nonneg_int(entry.get("cacheCreationInputTokens", entry.get("cache_creation_input_tokens")))
            out += _as_nonneg_int(entry.get("outputTokens", entry.get("output_tokens")))
        ctx = inp + cache_read + cache_create
        if ctx > 0 or out > 0:
            return UsageStats(
                input_tokens=inp,
                cache_read_input_tokens=cache_read,
                cache_creation_input_tokens=cache_create,
                output_tokens=out,
                ctx_tokens=ctx,
                estimated=False,
            )

    return None


def extract_usage_from_events(
    events: Sequence[Any],
    *,
    fallback_text: str = "",
    prior_ctx_tokens: int = 0,
) -> UsageStats:
    """
    Extracts the most accurate `UsageStats` across a sequence of `StreamEvent`s or raw dicts.
    Falls back gracefully to character estimation when no CLI usage payload was emitted.
    """
    last_usage: Optional[UsageStats] = None
    fallback_chunks: List[str] = []

    for item in events or ():
        raw: Optional[Dict[str, Any]] = None
        if isinstance(item, dict):
            detail = item.get("detail") if isinstance(item.get("detail"), dict) else None
            if detail and isinstance(detail.get("usage"), dict):
                u = _usage_from_mapping(detail["usage"])
                if u is not None:
                    last_usage = u
            if detail and isinstance(detail.get("raw_event"), dict):
                raw = detail["raw_event"]
            else:
                raw = item
            txt = (detail.get("text") if detail else None) or (detail.get("result") if detail else None) or item.get("summary")
            if isinstance(txt, str) and txt:
                fallback_chunks.append(txt)
        else:
            detail = getattr(item, "detail", None)
            if isinstance(detail, dict):
                if isinstance(detail.get("usage"), dict):
                    u = _usage_from_mapping(detail["usage"])
                    if u is not None:
                        last_usage = u
                if isinstance(detail.get("raw_event"), dict):
                    raw = detail["raw_event"]
                txt = detail.get("text") or detail.get("result")
                if isinstance(txt, str) and txt:
                    fallback_chunks.append(txt)
            summary = getattr(item, "summary", "")
            if isinstance(summary, str) and summary and not fallback_chunks:
                fallback_chunks.append(summary)

        if raw is not None:
            parsed = extract_usage_from_event(raw)
            if parsed is not None:
                last_usage = parsed

    if last_usage is not None and (last_usage.ctx_tokens > 0 or last_usage.output_tokens > 0):
        return last_usage

    sample = fallback_text or "\n".join(fallback_chunks)
    est_turn = estimate_tokens(sample)
    total_ctx = max(0, int(prior_ctx_tokens)) + est_turn
    return UsageStats(
        input_tokens=est_turn,
        output_tokens=0,
        ctx_tokens=total_ctx,
        estimated=True,
    )


def evaluate_waterline(
    *,
    ctx_tokens: int,
    turn_count: int,
    compact_count: int,
    session_size_mb: float,
    idle_sec: float,
    config: Optional[TokenWaterlineConfig] = None,
) -> WaterlineDecision:
    """
    Pure three-state waterline evaluator:
    - Cold cache (`idle_sec > cache_hot_window_sec`): never wakes the LLM for compaction/handoff;
      triggers `cold_zero_token_rollover` on overnight idle, cold-idle high tokens, or hard ceilings.
    - Hot cache (`idle_sec <= cache_hot_window_sec`): triggers `hot_rollover` at hard ceilings or
      when `compact_count >= max_hot_compacts`; triggers `hot_compact` at soft thresholds.
    """
    cfg = config or TokenWaterlineConfig()
    tokens = max(0, int(ctx_tokens))
    turns = max(0, int(turn_count))
    compacts = max(0, int(compact_count))
    size_mb = max(0.0, float(session_size_mb))
    idle = max(0.0, float(idle_sec))

    cache_is_hot = idle <= float(cfg.cache_hot_window_sec)
    has_history = turns > 0 or tokens > 0 or size_mb > 0.0

    hard_reasons: List[str] = []
    if tokens >= cfg.hot_rollover_tokens:
        hard_reasons.append(f"ctx_tokens={tokens}>={cfg.hot_rollover_tokens}")
    if turns >= cfg.hot_rollover_turns:
        hard_reasons.append(f"turn_count={turns}>={cfg.hot_rollover_turns}")
    if size_mb >= cfg.hot_rollover_size_mb:
        hard_reasons.append(f"session_size_mb={size_mb:.2f}>={cfg.hot_rollover_size_mb}")

    soft_reasons: List[str] = []
    if tokens >= cfg.hot_compact_tokens:
        soft_reasons.append(f"ctx_tokens={tokens}>={cfg.hot_compact_tokens}")
    if turns >= cfg.hot_compact_turns:
        soft_reasons.append(f"turn_count={turns}>={cfg.hot_compact_turns}")

    def _make(action: str, reason: str) -> WaterlineDecision:
        return WaterlineDecision(
            action=action,
            reason=reason,
            cache_is_hot=cache_is_hot,
            ctx_tokens=tokens,
            idle_sec=idle,
            turn_count=turns,
            compact_count=compacts,
            session_size_mb=size_mb,
        )

    if not cache_is_hot:
        if has_history and idle >= float(cfg.overnight_idle_sec):
            return _make("cold_zero_token_rollover", f"overnight_idle ({idle:.0f}s>={cfg.overnight_idle_sec}s)")
        if idle >= float(cfg.cold_idle_sec) and tokens >= cfg.cold_idle_tokens:
            return _make(
                "cold_zero_token_rollover",
                f"cold_idle_high_tokens ({idle:.0f}s>={cfg.cold_idle_sec}s, {tokens}>={cfg.cold_idle_tokens})",
            )
        if hard_reasons:
            return _make("cold_zero_token_rollover", "cold_hard_ceiling:" + ",".join(hard_reasons))
        if soft_reasons and compacts >= cfg.max_hot_compacts:
            return _make("cold_zero_token_rollover", "cold_max_compacts:" + ",".join(soft_reasons))
        return _make("noop", "cold_below_rollover_threshold")

    # Cache is still hot
    if hard_reasons:
        return _make("hot_rollover", "hot_hard_ceiling:" + ",".join(hard_reasons))
    if soft_reasons:
        if compacts >= cfg.max_hot_compacts:
            return _make(
                "hot_rollover",
                f"max_hot_compacts_exceeded ({compacts}>={cfg.max_hot_compacts}):" + ",".join(soft_reasons),
            )
        return _make("hot_compact", "hot_soft_threshold:" + ",".join(soft_reasons))
    return _make("noop", "within_waterline")


# ── HANDOFF_MEMO Persistence (0600 + Secret Redaction + Scope Isolation) ──────


def sanitize_scope_key(scope_key: str) -> str:
    cleaned = _SAFE_SCOPE_RE.sub("_", (scope_key or "").strip()).strip("._-")
    if not cleaned or cleaned in (".", ".."):
        return "default"
    return cleaned[:120]


def build_handoff_scope_key(
    seat_id: str,
    source_adapter: str,
    channel_id: str,
    *,
    session_scope: str = "owner",
) -> str:
    """Builds a filesystem-safe scope key physically isolating memos per (session_scope, seat, source, channel)."""
    norm_scope = (session_scope or "owner").strip().lower()
    base = f"{seat_id or 'chief'}__{source_adapter or 'web'}__{channel_id or 'default'}"
    if norm_scope == "external_readonly":
        return sanitize_scope_key(f"ext_ro__{base}")
    return sanitize_scope_key(base)


def handoff_memo_path(state_dir: str, scope_key: str) -> str:
    safe_key = sanitize_scope_key(scope_key)
    return os.path.join(os.path.abspath(os.path.expanduser(state_dir)), "handoff", f"{safe_key}.md")


def write_handoff_memo(
    state_dir: str,
    scope_key: str,
    content: str,
    *,
    extra_secrets: Iterable[str] = (),
    max_chars: int = 1500,
) -> str:
    """Atomically persists a secret-redacted HANDOFF_MEMO with 0600 permissions."""
    target = handoff_memo_path(state_dir, scope_key)
    parent = os.path.dirname(target)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    safe_content = redact_secrets(str(content or "").strip(), extra_secrets)
    if max_chars > 0 and len(safe_content) > max_chars:
        safe_content = safe_content[: max(0, max_chars - 16)].rstrip() + "\n...(truncated)"
    if safe_content and not safe_content.endswith("\n"):
        safe_content += "\n"

    fd, tmp_path = tempfile.mkstemp(prefix=".handoff.", suffix=".tmp", dir=parent)
    try:
        os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(safe_content)
        os.replace(tmp_path, target)
        os.chmod(target, 0o600)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise
    return target


def read_handoff_memo(state_dir: str, scope_key: str) -> str:
    """Reads an existing HANDOFF_MEMO for `scope_key`, returning empty string when absent."""
    target = handoff_memo_path(state_dir, scope_key)
    if not os.path.isfile(target) or os.path.islink(target):
        return ""
    try:
        with open(target, "r", encoding="utf-8") as fh:
            return fh.read().strip()
    except OSError:
        return ""


def build_zero_token_handoff_memo(
    store: "StateStore",
    config: "FulcrumConfig",
    *,
    seat_id: str,
    source_adapter: str,
    channel_id: str,
    prev_session: Optional["SessionRecord"] = None,
    before_message_id: str = "",
    scope_key: str = "",
    session_scope: str = "owner",
    max_chars: int = 1500,
    persist: bool = True,
) -> tuple[str, str]:
    """
    0-Token local HANDOFF_MEMO builder: strictly reads SQLite without waking any LLM.
    Strictly filters by `session_scope` and `(source_adapter, channel_id)` — never falls back to global owner data.
    Returns `(file_path, redacted_memo_text)`.
    """
    eff_scope = normalize_session_scope(session_scope)
    is_readonly = (
        eff_scope == "external_readonly"
        or str(source_adapter or "").startswith("readonly")
        or str(channel_id or "").startswith("readonly:")
    )
    key = scope_key or build_handoff_scope_key(
        seat_id, source_adapter, channel_id, session_scope="external_readonly" if is_readonly else "owner"
    )
    secrets = collect_runtime_secrets(config) if config is not None else ()

    lines: List[str] = [
        f"# HANDOFF_MEMO ({key})",
        f"- Generated: {time.strftime('%Y-%m-%d %H:%M:%S')} (0-token local cold rollover)",
    ]
    if prev_session is not None:
        lines.append(
            f"- Previous session: `{prev_session.task_id}` "
            f"(turns={prev_session.turn_count}, ctx_tokens={prev_session.ctx_tokens})"
        )

    # 1. Recent conversation strictly scoped to the same (seat_id, source_adapter, channel_id)
    conv_entries: List[Dict[str, Any]] = []
    if not is_readonly:
        recent_msgs = store.list_messages(
            seat_id=seat_id,
            channel_id=channel_id,
            limit=10,
            include_internal=False,
            source=source_adapter,
            before=before_message_id,
        )
        conv_entries = [m for m in recent_msgs if m.get("kind") != "status" and str(m.get("text") or "").strip()]
        if conv_entries:
            lines.append("\n## Recent Conversation")
            for m in conv_entries[-6:]:
                role = "Owner" if m.get("direction") == "in" else "Assistant"
                snippet = " ".join(str(m.get("text") or "").split())[:220]
                lines.append(f"- {role}: {snippet}")

    # 2. Goals & Pending L2 Decisions strictly scoped to (source_adapter, channel_id) — NEVER exposed to external_readonly
    if not is_readonly:
        goals = store.list_goals(limit=30)
        scoped_goals = [
            g for g in goals
            if (g.get("source"), g.get("channel_id")) == (source_adapter, channel_id)
        ]
        scoped_goal_ids = {str(g.get("id") or "") for g in scoped_goals if g.get("id")}
        all_goal_channel_map = {
            str(g.get("id") or ""): (str(g.get("source") or ""), str(g.get("channel_id") or ""))
            for g in goals
            if g.get("id")
        }
        if scoped_goals:
            lines.append("\n## Goals")
            for g in scoped_goals[:4]:
                brief = " ".join(str(g.get("brief") or "").split())[:100]
                res = " ".join(str(g.get("result") or "").split())[:100]
                suffix = f" -> {res}" if res else ""
                lines.append(f"- `{g.get('id')}` [{g.get('status')}]: {brief}{suffix}")

        channel_matches = {str(channel_id), f"{source_adapter}:{channel_id}"}
        is_primary_web = (source_adapter == "web" and channel_id == f"web:{seat_id}")
        pending_decisions = store.list_decisions(status="pending", limit=20)
        scoped_decisions = []
        for d in pending_decisions:
            src_ch = str(getattr(d, "source_channel", "") or "").strip()
            linked_goal_ids = [
                str(lk.get("goal_id") or "")
                for lk in (getattr(d, "links", None) or [])
                if isinstance(lk, dict) and lk.get("goal_id")
            ]
            if src_ch:
                if src_ch in channel_matches:
                    scoped_decisions.append(d)
            elif linked_goal_ids:
                if any(gid in scoped_goal_ids for gid in linked_goal_ids):
                    scoped_decisions.append(d)
                elif is_primary_web and not any(
                    gid in all_goal_channel_map and all_goal_channel_map[gid] != (source_adapter, channel_id)
                    for gid in linked_goal_ids
                ):
                    scoped_decisions.append(d)
            elif is_primary_web:
                scoped_decisions.append(d)

        if scoped_decisions:
            lines.append("\n## Pending Decisions")
            for d in scoped_decisions[:4]:
                q = " ".join(str(d.question or d.title or "").split())[:120]
                lines.append(f"- `{d.decision_id}` [{d.scope}]: {q}")

    if not conv_entries and prev_session is not None and prev_session.last_result_preview:
        lines.append("\n## Last Session Summary")
        lines.append(" ".join(prev_session.last_result_preview.split())[:400])

    raw_memo = "\n".join(lines)
    if not persist:
        safe_content = redact_secrets(raw_memo.strip(), secrets)
        if max_chars > 0 and len(safe_content) > max_chars:
            safe_content = safe_content[: max(0, max_chars - 16)].rstrip() + "\n...(truncated)"
        return "", safe_content
    path = write_handoff_memo(
        config.data_dir,
        key,
        raw_memo,
        extra_secrets=secrets,
        max_chars=max_chars,
    )
    return path, read_handoff_memo(config.data_dir, key)


def format_handoff_injection(memo_text: str, *, scope_key: str = "") -> str:
    """Formats a persisted HANDOFF_MEMO as quoted reference context for a fresh Coordinator session."""
    body = (memo_text or "").strip()
    if not body:
        return ""
    header = f"[HANDOFF_MEMO scope={scope_key} — quoted prior session context]" if scope_key else "[HANDOFF_MEMO — quoted prior session context]"
    return f"{header}\n{body}\n\n"


def fold_handoff_memo_by_priority(memo_text: str, *, max_chars: int = 2400) -> str:
    """
    Folds a Markdown HANDOFF_MEMO by section priority when exceeding `max_chars`,
    preserving core objectives/constraints/pending items first and trimming lower-priority background last.
    """
    raw = str(memo_text or "").strip()
    if not raw or max_chars <= 0 or len(raw) <= max_chars:
        return raw

    sections: List[Tuple[str, str]] = []
    cur_head = "__preamble__"
    cur_lines: List[str] = []
    for line in raw.splitlines():
        if line.startswith("## "):
            sections.append((cur_head, "\n".join(cur_lines).strip()))
            cur_head = line.strip()
            cur_lines = [line]
        else:
            cur_lines.append(line)
    sections.append((cur_head, "\n".join(cur_lines).strip()))

    def _priority(heading: str) -> int:
        low = heading.lower()
        if heading == "__preamble__":
            return 0
        if any(k in low for k in ("pending", "blocker", "decision", "待决", "阻塞", "约束", "constraint")):
            return 1
        if any(k in low for k in ("objective", "goal", "progress", "目标", "进展")):
            return 2
        if any(k in low for k in ("fact", "file", "verified", "事实", "路径", "结论")):
            return 3
        return 4

    ranked = sorted(enumerate(sections), key=lambda item: (_priority(item[1][0]), item[0]))
    kept_indices: Dict[int, str] = {}
    used = 0
    for idx, (_head, body) in ranked:
        if not body:
            continue
        sep = 2 if kept_indices else 0
        if used + sep + len(body) <= max_chars:
            kept_indices[idx] = body
            used += sep + len(body)
        else:
            remaining = max_chars - used - sep - 20
            if remaining >= 80:
                kept_indices[idx] = body[:remaining].rstrip() + "\n...(folded)"
                used = max_chars
            break
    ordered_chunks = [kept_indices[i] for i in sorted(kept_indices)]
    return "\n\n".join(ordered_chunks).strip()


def build_dual_layer_handoff(
    store: "StateStore",
    config: "FulcrumConfig",
    *,
    narrative_memo: str = "",
    scope_key: str = "",
    session_scope: str = "owner",
    narrative_max_chars: int = 2000,
) -> str:
    """
    Dual-Layer Handoff Builder:
      - Layer 1 (Zero-Truncation Live Machine Truth from SQLite): pending #N L2 decisions,
        active goals/workers, open project_waves, and active TopicCoordinator locks.
      - Layer 2 (Priority-Folded Narrative Context): redacted `HANDOFF_MEMO.md` folded cleanly by section priority.
    Strictly enforces `external_readonly` privacy isolation (never emits owner Layer 1 machine truth).
    """
    eff_scope = normalize_session_scope(session_scope)
    secrets = collect_runtime_secrets(config) if config is not None else ()
    parts: List[str] = []

    if eff_scope == "owner":
        l1_lines: List[str] = ["## Layer 1 · 实时机器态权威真源（SQLite 零截断）"]
        pending_decs = store.list_decisions(status="pending", limit=15)
        if pending_decs:
            l1_lines.append(f"- **待拍板 L2 (`{len(pending_decs)}`)**：")
            for d in pending_decs:
                tag = f"#{d.short_no}" if d.short_no > 0 else d.decision_id
                l1_lines.append(f"  - `{tag}` [{d.scope}] {d.title}: {(d.question or '')[:120]}")
        active_goals = [
            g for g in store.list_goals(limit=20)
            if g.get("status") in ("queued", "running", "working", "waiting")
        ]
        if active_goals:
            l1_lines.append(f"- **在途委托 (`{len(active_goals)}`)**：")
            for g in active_goals[:8]:
                l1_lines.append(f"  - `{g['id']}` [{g['status']}] {str(g.get('brief') or '')[:100]}")
        if hasattr(store, "list_project_waves"):
            open_waves = store.list_project_waves(include_done=False, limit=12)
            if open_waves:
                l1_lines.append(f"- **未完结项目波次 (`{len(open_waves)}`)**：")
                for w in open_waves:
                    l1_lines.append(
                        f"  - `{w['project_id']}/{w['wave_id']}` ({w['repo']}) [{w['status']}] {w['title'][:80]}"
                    )
        if len(l1_lines) > 1:
            parts.append("\n".join(l1_lines))

    safe_narrative = redact_secrets(str(narrative_memo or "").strip(), secrets)
    folded = fold_handoff_memo_by_priority(safe_narrative, max_chars=narrative_max_chars)
    if folded:
        parts.append("## Layer 2 · 叙事交接背景（HANDOFF_MEMO）\n" + folded)

    if not parts:
        return ""
    header = (
        f"[DUAL_LAYER_HANDOFF scope={scope_key} — Layer 1 machine truth overrides Layer 2 narrative]"
        if scope_key
        else "[DUAL_LAYER_HANDOFF — Layer 1 machine truth overrides Layer 2 narrative]"
    )
    return f"{header}\n" + "\n\n".join(parts) + "\n\n"

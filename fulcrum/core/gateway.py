"""High-availability N-gateway ordered failover pool with synthetic-200 quota detection & live CRUD."""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import replace
from typing import Any, Dict, List, Optional, Tuple

from fulcrum.config import (
    DEFAULT_PERMISSION_MODE,
    FulcrumConfig,
    GatewayProfile,
    expand_env_vars,
    gateway_base_url,
    legacy_provider_name,
    mask_secret,
    persist_config,
    provider_for_protocols,
    write_json_secure,
)
from fulcrum.core.event_bus import EventBus
from fulcrum.core.native_cli import native_environment
from fulcrum.core.guardrails import collect_protected_paths, normalize_session_scope, write_claude_pretool_hook
from fulcrum.core.sleep_gate import DarkWakeGateTracker

FORBIDDEN_COOLDOWN_SEC = 1800
MODEL_404_COOLDOWN_SEC = 1800
DUAL_FAIL_BACKOFF_SCHEDULE = (15, 30, 60, 120, 300)

_MODEL_NOT_FOUND_RE = re.compile(
    r"(?:\b(?:404|not_found_error)\b.*\bmodel\b|\bmodel\b.*(?:\bnot found\b|does not exist|not supported|unavailable|404))",
    re.I,
)

MANAGED_LLM_ENV_KEYS = (
    "CLAUDE_CODE_OAUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_CUSTOM_HEADERS",
    "ANTHROPIC_MODEL",
    "ANTHROPIC_MODEL_IMAGE",
    "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
    "OPENAI_BASE_URL",
    "OPENAI_API_KEY",
    "CODEX_API_KEY",
    "OPENAI_ORG_ID",
    "OPENAI_PROJECT",
    "CLAUDE_CODE_SUBAGENT_MODEL",
    "CLAUDE_CODE_THINKING_TYPE",
    "CLAUDE_CODE_THINKING_EFFORT",
    "CLAUDE_CODE_EXTRA_BODY",
    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC",
    "CLAUDE_CODE_AUTO_COMPACT_WINDOW",
)

FAKE_200_QUOTA_BANNERS = (
    "当前小时请求过于频繁",
    "请下个整点重试",
    "下个整点重试",
    "请求过于频繁",
    "触发限流",
    "配额已用尽",
    "额度已用尽",
    "hourly request limit",
    "hourly quota exceeded",
    "rate limit exceeded",
    "too many requests",
)

SYNTHETIC_QUOTA_MSG_ID_PREFIXES = (
    "cost-quota-",
    "rate-limit-",
    "ratelimit-",
    "quota-exceeded-",
    "quota-limit-",
)

# Successful turns must match an entire known provider banner.
_QUOTA_NOTICE = re.compile(
    "(?:" + "|".join(map(re.escape, FAKE_200_QUOTA_BANNERS)) + ")"
    r"(?:[，,。.!：: ]+(?:please retry next hour|please try again later|请下个整点重试|请稍后重试))?[。.! ]*",
    re.I,
)
_GATEWAY_FAILURE = re.compile(
    r"(?:\b(?:http(?:/1\.[01]|/2)?|status(?: code)?|api error)[: =]+(?:401|429|50[0234])\b"
    r"|\b(?:429 +(?:rate limit|too many requests)|50[0234] +(?:internal server error|bad gateway|service unavailable|gateway time.?out))"
    r"|\b(?:rate_limit_error|overloaded_error|authentication_error|insufficient_quota|econnrefused|etimedout|enotfound|econnreset)\b"
    r"|(?:^|\n)(?:api error[: ]+)?(?:rate limit exceeded|too many requests|invalid api key|socket hang up|fetch failed|connection error|"
    r"upstream (?:connect error|request timeout)|额度不足|系统繁忙|服务暂不可用|网关错误)(?:[:.，。\s]|$))",
    re.I,
)


def is_gateway_failover_error(
    result_ev: Optional[Dict[str, Any]] = None,
    stderr_text: str = "",
    rc: Optional[int] = None,
    assistant_msg_id: str = "",
) -> Tuple[bool, str]:
    """
    Detects both standard HTTP 429/5xx/network errors AND disguised HTTP 200 quota banners,
    while never false-triggering on long normal reports or prompt-too-long context errors.
    """
    aid = str(assistant_msg_id or "").strip().lower()
    if any(aid.startswith(p) for p in SYNTHETIC_QUOTA_MSG_ID_PREFIXES):
        preview = str((result_ev or {}).get("result") or "")[:100].strip()
        return True, f"synthetic_msg_id({aid}): {preview}"

    chunks = []
    if isinstance(result_ev, dict):
        raw_res = str(result_ev.get("result") or "").strip()
        raw_err = str(result_ev.get("error") or "").strip()
        if not result_ev.get("is_error") and rc in (0, None):
            if len(raw_res) <= 160 and _QUOTA_NOTICE.fullmatch(raw_res):
                return True, f"fake_200_quota: {raw_res[:120]}"
            return False, ""
        chunks.append(raw_res)
        chunks.append(raw_err)
    if stderr_text:
        chunks.append(str(stderr_text)[-1500:])

    combined = " ".join(chunks).lower()
    if any(k in combined for k in ("prompt is too long", "context_length_exceeded", "too many tokens")):
        return False, ""

    match = _GATEWAY_FAILURE.search(combined)
    if match or _QUOTA_NOTICE.fullmatch(combined.strip()):
        return True, " ".join(combined.split())[:140]
    return False, ""


def is_model_not_found_error(
    result_ev: Optional[Dict[str, Any]] = None,
    stderr_text: str = "",
) -> Tuple[bool, str]:
    """Detects single-model HTTP 404 / unknown-model errors that should NOT poison the entire gateway."""
    chunks: List[str] = []
    if isinstance(result_ev, dict):
        if result_ev.get("is_error"):
            chunks.append(str(result_ev.get("result") or ""))
            chunks.append(str(result_ev.get("error") or ""))
    if stderr_text:
        chunks.append(str(stderr_text)[-1200:])
    combined = " ".join(c for c in chunks if c).strip()
    if combined and _MODEL_NOT_FOUND_RE.search(combined):
        return True, " ".join(combined.split())[:140]
    return False, ""


def compute_smart_cooldown_until(now_ts: float, default_sec: int, reason_text: str) -> float:
    """Computes smart cooldown: hourly quota walls align to :00:15, HTTP 403 uses long 30m cooldown."""
    low = str(reason_text or "").lower()
    if any(k in low for k in ("整点", "当前小时", "小时配额", "cost-quota", "hourly")):
        next_hour_ts = ((int(now_ts) // 3600) + 1) * 3600 + 15
        return float(max(now_ts + 120, next_hour_ts))
    if re.search(r"\b(?:http[/ 1.2]*403|status[: =]+403|forbidden|permission_error)\b", low):
        return float(now_ts + max(default_sec, FORBIDDEN_COOLDOWN_SEC))
    return float(now_ts + default_sec)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """Authenticated control and probe requests must stay at the configured destination."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def gateway_credentials(existing: Optional[GatewayProfile], base_url: str, proxy: str,
                        api_key: str) -> Tuple[str, Dict[str, str]]:
    saved = existing if existing and existing.matches_destination(base_url, proxy) else None
    key = expand_env_vars(api_key.strip())
    if not api_key.strip() and saved:
        key = saved.api_key
    if not key:
        raise ValueError("首次连接或更换网关地址、代理时需要填写 API Key。")
    return key, saved.extra_env if saved else {}


def probe_endpoint(
    base_url: str,
    api_key: str,
    proxy: str = "",
    extra_env: Optional[Dict[str, str]] = None,
    timeout: float = 4.0,
) -> Tuple[bool, str, int]:
    """Tests connectivity against `<base_url>/v1/models` with Bearer + x-api-key headers."""
    base = (base_url or "").strip().rstrip("/")
    tok = (api_key or "").strip()
    if not base or not tok:
        return False, "missing base_url or api_key", 0

    headers = {
        "Authorization": f"Bearer {tok}",
        "x-api-key": tok,
        "anthropic-version": "2023-06-01",
    }
    custom_hdr = (extra_env or {}).get("ANTHROPIC_CUSTOM_HEADERS") or ""
    for line in custom_hdr.splitlines():
        if ":" in line:
            hk, hv = line.split(":", 1)
            headers[hk.strip()] = hv.strip()

    models_url = f"{base}/models" if base.endswith("/v1") else f"{base}/v1/models"
    req = urllib.request.Request(models_url, headers=headers, method="GET")
    proxies = {"http": proxy, "https": proxy} if proxy else {}
    opener = urllib.request.build_opener(urllib.request.ProxyHandler(proxies), NoRedirect())
    t0 = time.time()
    try:
        with opener.open(req, timeout=timeout) as resp:
            ms = int((time.time() - t0) * 1000)
            return (200 <= resp.status < 300), f"HTTP {resp.status}", ms
    except urllib.error.HTTPError as he:
        ms = int((time.time() - t0) * 1000)
        if he.code in (401, 403):
            return False, f"Auth rejected (HTTP {he.code})", ms
        # Some Anthropic-compatible proxies reject /v1/models with 405 Method Not Allowed while reachable
        if he.code in (404, 405):
            return True, f"Reachable; model listing unavailable (HTTP {he.code})", ms
        return False, f"HTTP {he.code} on {models_url}", ms
    except Exception as exc:
        return False, str(exc)[:90], int((time.time() - t0) * 1000)


class GatewayManager:
    """
    Coordinates an ordered pool of N LLM gateways across all seats:
    - Always selects the highest-priority enabled, configured, non-cooled-down gateway;
    - On failure, cools down the failed gateway and cascades to the next healthy peer;
    - When a higher-priority gateway's cooldown expires, probes `/v1/models` before failing back;
    - Supports hot CRUD & priority reordering directly from Web Cockpit (persists 0600 to config.json).
    """

    def __init__(self, config: FulcrumConfig, event_bus: Optional[EventBus] = None) -> None:
        self.config = config
        self.event_bus = event_bus
        self._lock = threading.RLock()
        self._state_path = os.path.join(config.data_dir, "gateway_state.json")
        self._state = self._load_state()
        self.sleep_gate = DarkWakeGateTracker()
        self._all_down_streak = 0

    def report_model_not_found(self, gateway_id: str, model: str, *, cooldown_sec: int = MODEL_404_COOLDOWN_SEC) -> None:
        """Isolates a single 404 model on `gateway_id` without putting the entire gateway into cooldown."""
        gid = str(gateway_id or "").strip().lower()
        mod = str(model or "").strip()
        if not gid or not mod:
            return
        until = time.time() + max(60, int(cooldown_sec))
        with self._lock:
            m_cd: Dict[str, float] = self._state.setdefault("model_cooldowns", {})
            m_cd[f"{gid}:{mod}"] = max(float(m_cd.get(f"{gid}:{mod}") or 0.0), until)
            self._save_state_locked()

    def is_model_cooled_down(self, gateway_id: str, model: str) -> bool:
        gid = str(gateway_id or "").strip().lower()
        mod = str(model or "").strip()
        if not gid or not mod:
            return False
        with self._lock:
            until = float((self._state.get("model_cooldowns") or {}).get(f"{gid}:{mod}") or 0.0)
        return time.time() < until

    def next_all_down_backoff_sec(self, *, reset: bool = False) -> int:
        """Returns progressive backoff seconds (15 -> 30 -> 60 -> 120 -> 300) when all gateways are failing."""
        with self._lock:
            if reset:
                self._all_down_streak = 0
                return 0
            idx = min(self._all_down_streak, len(DUAL_FAIL_BACKOFF_SCHEDULE) - 1)
            self._all_down_streak += 1
            return int(DUAL_FAIL_BACKOFF_SCHEDULE[idx])

    def _load_state(self) -> Dict[str, Any]:
        default_active = self.config.gateway_pool[0].id if self.config.gateway_pool else "primary"
        if os.path.exists(self._state_path):
            try:
                with open(self._state_path, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                if isinstance(data, dict):
                    data.setdefault("cooldowns", {})
                    # Migrate legacy primary/backup cooldown fields if present
                    for legacy in ("primary", "backup"):
                        val = float(data.get(f"{legacy}_cooldown_until") or 0.0)
                        if val > 0 and legacy not in data["cooldowns"]:
                            data["cooldowns"][legacy] = val
                    return data
            except Exception:
                pass
        return {
            "mode": "auto",  # auto | pin:<gateway_id>
            "active_slot": default_active,
            "cooldowns": {},
            "last_switch_at": "",
            "last_switch_reason": "",
            "switch_count": 0,
        }

    def _save_state_locked(self) -> None:
        write_json_secure(self._state_path, self._state)

    def configured_pool(self, provider: str = "") -> List[GatewayProfile]:
        norm = legacy_provider_name(provider) if provider else ""
        return [g for g in self.config.gateway_pool if g.configured and (not norm or g.supports(norm))]

    def configured_pool_for_protocols(self, protocols: List[str]) -> List[GatewayProfile]:
        wanted = {str(p).strip().lower() for p in (protocols or []) if str(p).strip()}
        if not wanted:
            return []
        return [g for g in self.config.gateway_pool if g.configured and any(p in wanted for p in g.protocols)]

    def is_cooling_down(self, gateway_id: str) -> bool:
        with self._lock:
            cd = float((self._state.get("cooldowns") or {}).get(gateway_id) or 0.0)
        return time.time() < cd

    def has_failover_peer(self) -> bool:
        return len(self.configured_pool()) >= 2

    def probe_health(self, gateway_id: str, timeout: float = 4.0) -> Tuple[bool, str, int]:
        prof = self.config.gateways.get(gateway_id)
        if not prof or not prof.configured:
            return False, "not_configured", 0
        return probe_endpoint(prof.base_url, prof.api_key, proxy=prof.proxy, extra_env=prof.extra_env, timeout=timeout)

    def _pinned_id(self, mode: str) -> Optional[str]:
        if mode == "force_primary":
            return self.config.gateway_pool[0].id if self.config.gateway_pool else "primary"
        if mode == "force_backup":
            return self.config.gateway_pool[1].id if len(self.config.gateway_pool) >= 2 else None
        if mode.startswith("pin:"):
            return mode[4:].strip()
        return None

    def select_active(self, allow_probe: bool = True, *, provider: str = "") -> Tuple[str, GatewayProfile, Optional[str]]:
        provider = legacy_provider_name(provider) if provider else ""
        pool = self.configured_pool(provider)
        if not pool:
            if provider:
                raise ValueError(f"No configured gateway supports {provider}")
            fallback = self.config.gateway_pool[0]
            return fallback.id, fallback, None

        now = time.time()
        probe_candidates: List[GatewayProfile] = []

        with self._lock:
            active = self._state.setdefault("active_by_provider", {}) if provider else self._state
            key = provider or "active_slot"
            mode = str(self._state.get("mode") or "auto")
            pinned_id = self._pinned_id(mode)
            if pinned_id and pinned_id in {g.id for g in pool}:
                chosen = self.config.gateways[pinned_id]
                if active.get(key) != chosen.id:
                    active[key] = chosen.id
                    self._save_state_locked()
                return chosen.id, chosen, None

            cooldowns: Dict[str, float] = self._state.setdefault("cooldowns", {})
            cur_id = str(active.get(key) or pool[0].id)
            cur_idx = next((i for i, g in enumerate(pool) if g.id == cur_id), len(pool))

            # Check if any higher-priority gateway's cooldown has just expired
            for i, g in enumerate(pool):
                cd_until = float(cooldowns.get(g.id) or 0.0)
                if cd_until > 0 and now >= cd_until and i < cur_idx:
                    probe_candidates.append(g)

            if not probe_candidates or not allow_probe:
                for g in pool:
                    if now >= float(cooldowns.get(g.id) or 0.0):
                        if active.get(key) != g.id:
                            active[key] = g.id
                            self._save_state_locked()
                        return g.id, g, None
                # All gateways cooling down -> pick the one whose cooldown expires earliest
                soonest = min(pool, key=lambda g: float(cooldowns.get(g.id) or 0.0))
                return soonest.id, soonest, None

        # Outside lock: actively probe higher-priority gateway(s) before failing back
        for cand in probe_candidates:
            ok, detail, ms = self.probe_health(cand.id, timeout=4.0)
            with self._lock:
                cooldowns = self._state.setdefault("cooldowns", {})
                if ok:
                    cooldowns[cand.id] = 0.0
                    active[key] = cand.id
                    self._state["last_switch_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
                    self._state["last_switch_reason"] = f"{cand.id} recovered ({detail}, {ms}ms); failed back"
                    self._save_state_locked()
                    self._emit_status()
                    return cand.id, cand, self._state["last_switch_reason"]
                ext = int(self.config.gateway_timings.get("extend_cooldown_sec", 300))
                cooldowns[cand.id] = time.time() + ext
                self._state["last_switch_reason"] = f"{cand.id} still unhealthy ({detail}); extended +{ext}s"
                self._save_state_locked()

        return self.select_active(allow_probe=False, provider=provider)

    def record_failure(self, failed_id: str, reason: str, *, provider: str = "") -> Tuple[str, GatewayProfile, bool]:
        provider = legacy_provider_name(provider) if provider else ""
        pool = self.configured_pool(provider)
        if len(pool) < 2:
            fb = pool[0] if pool else self.config.gateway_pool[0]
            return fb.id, fb, False

        now = time.time()
        # Suppress false gateway cooldowns when a transient network error hits right after host sleep/wake.
        low_reason = str(reason or "").lower()
        is_transient_net = any(k in low_reason for k in ("econnrefused", "etimedout", "enotfound", "econnreset", "socket hang up", "fetch failed", "connection error"))
        if is_transient_net and self.sleep_gate.recently_woke(window_sec=45.0):
            cur = self.config.gateways.get(failed_id) or pool[0]
            return cur.id, cur, False

        with self._lock:
            mode = str(self._state.get("mode") or "auto")
            pinned_id = self._pinned_id(mode)
            if pinned_id and pinned_id in {g.id for g in pool}:
                return pinned_id, self.config.gateways[pinned_id], False

            cooldowns: Dict[str, float] = self._state.setdefault("cooldowns", {})
            is_top = pool[0].id == failed_id
            default_cd = int(
                self.config.gateway_timings.get("primary_cooldown_sec", 600)
                if is_top
                else self.config.gateway_timings.get("backup_cooldown_sec", 180)
            )
            cd_until = compute_smart_cooldown_until(now, default_cd, reason)
            cooldowns[failed_id] = max(float(cooldowns.get(failed_id) or 0.0), cd_until)

            # Pick the next healthy gateway in priority order (excluding failed_id)
            next_gw: Optional[GatewayProfile] = None
            for g in pool:
                if g.id == failed_id:
                    continue
                if now >= float(cooldowns.get(g.id) or 0.0):
                    next_gw = g
                    break
            if next_gw is None:
                peers = [g for g in pool if g.id != failed_id]
                next_gw = min(peers, key=lambda g: float(cooldowns.get(g.id) or 0.0))
                cooldowns[next_gw.id] = 0.0

            delta = max(1, int(cd_until - now))
            if provider:
                self._state.setdefault("active_by_provider", {})[provider] = next_gw.id
            else:
                self._state["active_slot"] = next_gw.id
            self._state["last_switch_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
            self._state["last_switch_reason"] = f"{failed_id} tripped ({reason[:90]}, cooldown {delta}s) -> {next_gw.id}"
            self._state["switch_count"] = int(self._state.get("switch_count") or 0) + 1
            self._save_state_locked()
            self._emit_status()
            return next_gw.id, next_gw, True

    def set_mode(self, mode_arg: str) -> Dict[str, Any]:
        m = (mode_arg or "auto").strip()
        m_low = m.lower()
        with self._lock:
            if m_low == "auto":
                self._state["mode"] = "auto"
                self._state["cooldowns"] = {}
                pool = self.configured_pool() or self.config.gateway_pool
                self._state["active_slot"] = pool[0].id
                self._state["last_switch_reason"] = "Restored automatic ordered failover mode"
            else:
                target_id = m_low
                if target_id == "force_primary" or (target_id == "primary" and "primary" not in self.config.gateways):
                    target_id = self.config.gateway_pool[0].id
                elif target_id in ("force_backup", "backup") and target_id not in self.config.gateways:
                    if len(self.config.gateway_pool) < 2:
                        raise ValueError("No backup gateway configured")
                    target_id = self.config.gateway_pool[1].id
                elif target_id.startswith("pin:"):
                    target_id = target_id[4:]

                prof = self.config.gateways.get(target_id)
                if not prof or not prof.configured:
                    raise ValueError(f"Gateway '{target_id}' is not configured or disabled")
                self._state["mode"] = f"pin:{prof.id}"
                self._state["active_slot"] = prof.id
                self._state.setdefault("cooldowns", {})[prof.id] = 0.0
                self._state["last_switch_reason"] = f"Manually pinned to {prof.id} ({prof.label})"
            self._state["active_by_provider"] = {}
            self._state["last_switch_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
            self._save_state_locked()
            self._emit_status()
            return self.status_dict(do_live_probe=False)

    # ── Live Multi-Gateway Pool CRUD (Hot-Persisted 0600) ─────────────────────

    def upsert_gateway(
        self,
        *,
        gateway_id: str = "",
        label: str,
        base_url: str,
        api_key: str = "",
        model: str = "claude-sonnet-4-5",
        proxy: Optional[str] = None,
        provider: str = "",
        protocols: Optional[List[str]] = None,
        enabled: bool = True,
        extra_env: Optional[Dict[str, str]] = None,
        runtime_paths: Optional[Dict[str, str]] = None,
        default_engine: str = "",
    ) -> GatewayProfile:
        if protocols is not None:
            provider = provider_for_protocols(protocols)
        if provider and provider not in ("claude-code", "codex", "both"):
            raise ValueError(f"Unknown gateway provider: {provider}")
        clean_url = gateway_base_url(base_url)
        with self._lock:
            existing = self.config.gateways.get(gateway_id.strip().lower()) if gateway_id else None
            if proxy is None:
                proxy = existing.proxy if existing else ""
            key, overrides = gateway_credentials(existing, clean_url, proxy, api_key)
            if existing:
                target = replace(existing)
            else:
                slug = re.sub(r"[^a-zA-Z0-9_-]+", "-", gateway_id or label or "gw").strip("-").lower()[:28]
                slug = slug or f"gw-{len(self.config.gateway_pool) + 1}"
                gid = slug
                idx = 2
                while gid in self.config.gateways:
                    gid = f"{slug}-{idx}"
                    idx += 1
                target = GatewayProfile(gid, gid, "", "", "", provider=self.config.runtime["provider"])
            target.api_key = key
            if api_key.strip():
                target.raw_api_key = api_key.strip()
            target.label = (label or target.label).strip()
            target.base_url = clean_url
            target.model = (model or target.model or "claude-sonnet-4-5").strip()
            target.proxy = (proxy or "").strip()
            target.enabled = bool(enabled)
            target.provider = provider or target.provider
            target.extra_env = overrides if extra_env is None else {str(k): str(v) for k, v in extra_env.items()}

            pool = [target if g.id == target.id else g for g in self.config.gateway_pool]
            if not existing:
                pool.append(target)
            cfg = replace(self.config, gateway_pool=pool, runtime={**self.config.runtime, **(runtime_paths or {})})
            if target.configured and "native_cli" in cfg.runtime:
                cfg.runtime["native_cli"] = []
            if default_engine:
                cfg.runtime["provider"] = default_engine
                # Quick setup may switch the only gateway to a different native protocol.
                def compatible_seat(seat):
                    pinned = cfg.gateways.get(seat.gateway_id)
                    gateways = [pinned] if pinned and pinned.configured else [g for g in pool if g.configured]
                    if any(g.supports(seat.runtime_provider or default_engine) for g in gateways):
                        return seat
                    engine = next(e for e in ("claude-code", "codex") if any(g.supports(e) for g in gateways))
                    return replace(seat, runtime_provider="" if engine == default_engine else engine)
                cfg.chief = compatible_seat(cfg.chief)
                cfg.workers = [compatible_seat(s) for s in cfg.workers]
            persist_config(cfg)
            self.config.__dict__.update(cfg.__dict__)

            # Reset cooldown on updated gateway & switch active slot if it's the first ready one
            self._state.setdefault("cooldowns", {})[target.id] = 0.0
            ready = self.configured_pool()
            if ready and self._state.get("active_slot") not in {g.id for g in ready}:
                self._state["active_slot"] = ready[0].id
            self._save_state_locked()
            self._emit_status()
            return target

    def delete_gateway(self, gateway_id: str) -> None:
        with self._lock:
            pool = [g for g in self.config.gateway_pool if g.id != gateway_id]
            if len(pool) == len(self.config.gateway_pool):
                raise KeyError(f"Gateway not found: {gateway_id}")
            if not pool:
                pool.append(
                    GatewayProfile(
                        id="primary",
                        label="Primary Gateway",
                        model="claude-sonnet-4-5",
                        base_url="https://api.anthropic.com",
                        api_key="",
                        enabled=True,
                    )
                )

            def unbind(seat):
                return replace(seat, gateway_id="") if seat.gateway_id == gateway_id else seat

            profiles = {
                pid: (replace(prof, gateway_id="") if prof.gateway_id == gateway_id else prof)
                for pid, prof in (self.config.profiles or {}).items()
            }
            cfg = replace(self.config, gateway_pool=pool, chief=unbind(self.config.chief),
                          workers=[unbind(s) for s in self.config.workers], profiles=profiles)
            persist_config(cfg)
            self.config.__dict__.update(cfg.__dict__)
            self._state.setdefault("cooldowns", {}).pop(gateway_id, None)
            if self._state.get("mode") == f"pin:{gateway_id}":
                self._state["mode"] = "auto"
            if self._state.get("active_slot") == gateway_id:
                ready = self.configured_pool() or self.config.gateway_pool
                self._state["active_slot"] = ready[0].id
            by_provider = self._state.get("active_by_provider")
            if isinstance(by_provider, dict):
                for engine in list(by_provider.keys()):
                    if by_provider[engine] == gateway_id:
                        compat = self.configured_pool(engine)
                        if compat:
                            by_provider[engine] = compat[0].id
                        else:
                            by_provider.pop(engine, None)
            self._save_state_locked()
            self._emit_status()

    def reorder_gateways(self, ordered_ids: List[str]) -> List[GatewayProfile]:
        with self._lock:
            by_id = self.config.gateways
            new_pool: List[GatewayProfile] = []
            for gid in ordered_ids:
                if gid in by_id and by_id[gid] not in new_pool:
                    new_pool.append(by_id[gid])
            for g in self.config.gateway_pool:
                if g not in new_pool:
                    new_pool.append(g)
            self.config.gateway_pool = new_pool
            if self._state.get("mode") == "auto":
                self._state["active_by_provider"] = {}
                ready = self.configured_pool()
                if ready:
                    self._state["active_slot"] = ready[0].id
            persist_config(self.config)
            self._save_state_locked()
            self._emit_status()
            return list(self.config.gateway_pool)

    # ── Subprocess Runtime Materialization ────────────────────────────────────

    def materialize_runtime(
        self, run_dir: str, slot: Optional[str] = None, preferred_slot: str = "",
        *, provider: str = "claude-code", permission_mode: str = DEFAULT_PERMISSION_MODE,
        readable_reports: str = "", session_scope: str = "owner",
    ) -> Tuple[str, str, str, Dict[str, str]]:
        provider = legacy_provider_name(provider) or "claude-code"
        prof: Optional[GatewayProfile] = None
        if slot:
            prof = self.config.gateways.get(slot)
            if not prof or not prof.configured or not prof.supports(provider):
                raise ValueError(f"Gateway {slot} is unavailable for {provider}")
        elif preferred_slot and preferred_slot in self.config.gateways:
            cand = self.config.gateways[preferred_slot]
            with self._lock:
                cd = float((self._state.get("cooldowns") or {}).get(cand.id) or 0.0)
            if cand.configured and cand.supports(provider) and time.time() >= cd:
                prof = cand
        native = not (slot or preferred_slot) and provider in self.config.native_providers
        if prof is None and not native:
            _, prof, _ = self.select_active(provider=provider)

        settings_path = ""
        extra_env = self.config.runtime.get("extra_env") or {}
        if native:
            proc_env = native_environment(provider, extra_env)
        else:
            proc_env = {k: v for k, v in os.environ.items() if k not in MANAGED_LLM_ENV_KEYS}
            proc_env.update(extra_env)
            if provider == "codex":
                payload = {"OPENAI_BASE_URL": prof.api_base_for(provider), "OPENAI_API_KEY": prof.api_key, **prof.extra_env}
                payload.setdefault("CODEX_API_KEY", payload["OPENAI_API_KEY"])
                excluded = ("ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_API_KEY", "ANTHROPIC_CUSTOM_HEADERS", "CLAUDE_CODE_OAUTH_TOKEN")
            else:
                payload = {"ANTHROPIC_BASE_URL": prof.api_base_for(provider), "ANTHROPIC_MODEL": prof.model,
                           "ANTHROPIC_AUTH_TOKEN": prof.api_key, "ANTHROPIC_API_KEY": prof.api_key, **prof.extra_env}
                excluded = ("OPENAI_API_KEY", "CODEX_API_KEY")
            proc_env.update(payload)
            excluded = (*excluded, "FULCRUM_FEISHU_APP_SECRET")
            for key in excluded:
                proc_env.pop(key, None)
            if prof.proxy:
                proc_env.update(http_proxy=prof.proxy, https_proxy=prof.proxy)
            else:
                for key in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
                    proc_env.pop(key, None)

        if provider == "claude-code":
            cdir = os.path.join(run_dir, ".claude")
            os.makedirs(cdir, mode=0o700, exist_ok=True)
            settings_path = os.path.join(cdir, "runtime_gateway_settings.json")
            settings_payload: Dict[str, Any] = {}
            if prof:
                settings_payload.update(env={k: v for k, v in payload.items() if k not in excluded},
                                        model=prof.model, autoCompactWindow=500000)
            norm_scope = normalize_session_scope(session_scope)
            is_ext_ro = norm_scope == "external_readonly"
            eff_perm = "read_only" if is_ext_ro else permission_mode
            if eff_perm == "safe":
                commands = ("python3 --version", "python3 -m fulcrum --help", "git --version", "git status", "git status --short", "git diff --stat", "pytest", "pytest -q",
                            "python3 -m pytest", "python3 -m pytest -q", "python3 -m unittest discover -s tests",
                            "python3 -m unittest discover -s tests -v", "npm test")
                settings_payload["permissions"] = {"allow": [f"Bash({cmd})" for cmd in commands]}
            if bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro:
                hook_path = write_claude_pretool_hook(
                    cdir,
                    collect_protected_paths(self.config),
                    readable_reports="" if is_ext_ro else readable_reports,
                    session_scope=norm_scope,
                    read_only=is_ext_ro,
                )
                hook_cmd = f"{shlex.quote(sys.executable)} {shlex.quote(hook_path)}"
                settings_payload["hooks"] = {
                    "PreToolUse": [{"hooks": [{"type": "command", "command": hook_cmd}]}]
                }
            write_json_secure(settings_path, settings_payload)

        return (prof.id if prof else ""), (prof.model if prof else ""), settings_path, proc_env

    # ── Status & Formatting ───────────────────────────────────────────────────

    def status_dict(self, do_live_probe: bool = False) -> Dict[str, Any]:
        with self._lock:
            st = dict(self._state)
            cooldowns = dict(st.get("cooldowns") or {})
            pool = list(self.config.gateway_pool)
            pin = self._pinned_id(st.get("mode", "auto"))
            now = time.time()
            routes = {}
            for engine in ("claude-code", "codex"):
                compatible = self.configured_pool(engine)
                if not compatible:
                    if engine in self.config.native_providers:
                        routes[engine] = {"slot": "CLI 默认连接", "mode": "native"}
                    continue
                pinned = next((g for g in compatible if g.id == pin), None)
                active = (st.get("active_by_provider") or {}).get(engine)
                healthy = [g for g in compatible if cooldowns.get(g.id, 0) <= now]
                current = next((g for g in healthy if g.id == active), None)
                selected = pinned or current or next(iter(healthy), None) or min(compatible, key=lambda g: cooldowns.get(g.id, 0.0))
                routes[engine] = {"slot": selected.id, "mode": "pinned" if pinned else "auto"}
        slots: Dict[str, Dict[str, Any]] = {}
        pool_list: List[Dict[str, Any]] = []
        for idx, prof in enumerate(pool):
            cd_until = float(cooldowns.get(prof.id) or 0.0)
            entry: Dict[str, Any] = {
                "id": prof.id,
                "slot": prof.id,
                "provider": prof.provider,
                "protocols": prof.protocols,
                "priority": idx + 1,
                "label": prof.label,
                "model": prof.model,
                "base_url": prof.base_url,
                "proxy": prof.proxy,
                "enabled": prof.enabled,
                "api_key_masked": mask_secret(prof.api_key),
                "has_api_key": bool(prof.api_key),
                "configured": prof.configured,
                "active": any(r["slot"] == prof.id for r in routes.values()),
                "cooldown_remaining_sec": max(0, int(cd_until - now)),
            }
            if do_live_probe and prof.configured:
                ok, detail, ms = self.probe_health(prof.id, timeout=3.5)
                entry["probe"] = {"ok": ok, "detail": detail, "latency_ms": ms}
            slots[prof.id] = entry
            pool_list.append(entry)

        return {
            "mode": st.get("mode", "auto"),
            "active_slot": routes.get(self.config.runtime.get("provider", "claude-code"), {}).get("slot", ""),
            "routes": routes,
            "switch_count": int(st.get("switch_count") or 0),
            "last_switch_at": st.get("last_switch_at", ""),
            "last_switch_reason": st.get("last_switch_reason", ""),
            "config_path": self.config.config_path,
            "pool": pool_list,
            "slots": slots,
        }

    def format_markdown(self, do_live_probe: bool = True) -> str:
        st = self.status_dict(do_live_probe=do_live_probe)
        lines = [
            "🌐 **Fulcrum Multi-Gateway HA Pool**",
            f"- **Mode**: `{st['mode']}` | **Active**: **`{st['active_slot']}`** | **Switches**: `{st['switch_count']}`",
            f"- **Config File**: `{st['config_path']}` (mode 0600)",
        ]
        lines.extend(f"- {engine}: {route['slot']} ({route['mode']})" for engine, route in st["routes"].items())
        if st["last_switch_reason"]:
            lines.append(f"- **Last Event**: `{st['last_switch_at']}` — {st['last_switch_reason']}")
        for info in st["pool"]:
            tag = " 👈 **ACTIVE**" if info["active"] else ""
            cd = f" ⏳cooldown `{info['cooldown_remaining_sec']}s`" if info["cooldown_remaining_sec"] > 0 else ""
            dis = " [DISABLED]" if not info["enabled"] else ""
            probe = ""
            if "probe" in info:
                pr = info["probe"]
                probe = f" · {'🟢' if pr['ok'] else '🔴'} {pr['detail']} (`{pr['latency_ms']}ms`)"
            lines.append(
                f"- **#{info['priority']} `{info['id']}`** ({info['label']}){dis}{tag}{cd}\n"
                f"  URL: `{info['base_url'] or '(unset)'}` · Model: `{info['model']}` · Key: `{info['api_key_masked']}`{probe}"
            )
        return "\n".join(lines)

    def _emit_status(self) -> None:
        if self.event_bus:
            self.event_bus.publish("gateway.changed", self.status_dict(do_live_probe=False))

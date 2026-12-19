"""High-availability primary/backup LLM gateway controller with synthetic-200 quota detection."""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, Optional, Tuple

from fulcrum.config import FulcrumConfig, GatewayProfile, mask_secret, write_json_secure
from fulcrum.core.event_bus import EventBus

MANAGED_LLM_ENV_KEYS = (
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_CUSTOM_HEADERS",
    "ANTHROPIC_MODEL",
    "ANTHROPIC_MODEL_IMAGE",
    "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
    "CLAUDE_CODE_SUBAGENT_MODEL",
    "CLAUDE_CODE_THINKING_TYPE",
    "CLAUDE_CODE_THINKING_EFFORT",
    "CLAUDE_CODE_EXTRA_BODY",
    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC",
    "CLAUDE_CODE_AUTO_COMPACT_WINDOW",
)

# Short gateway quota banners sometimes disguised inside HTTP 200 OK assistant payloads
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

GATEWAY_ERROR_MARKERS = (
    "当前小时请求过于频繁",
    "下个整点重试",
    "请求过于频繁",
    "触发限流",
    "配额",
    "额度不足",
    "额度已用尽",
    "系统繁忙",
    "服务暂不可用",
    "网关错误",
    "429",
    "rate limit",
    "rate_limit",
    "too many requests",
    "quota",
    "500 internal",
    "status code 500",
    "502",
    "bad gateway",
    "503",
    "service unavailable",
    "504",
    "gateway time-out",
    "gateway timeout",
    "overloaded",
    "upstream",
    "econnrefused",
    "etimedout",
    "enotfound",
    "econnreset",
    "socket hang up",
    "fetch failed",
    "connection error",
    "api error",
    "invalid api key",
    "authentication_error",
    "401 unauthorized",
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
            if raw_res and len(raw_res) <= 160:
                low_res = raw_res.lower()
                for banner in FAKE_200_QUOTA_BANNERS:
                    if banner in low_res:
                        return True, f"fake_200_quota({banner}): {raw_res[:120]}"
            return False, ""
        chunks.append(raw_res)
        chunks.append(raw_err)
    if stderr_text:
        chunks.append(str(stderr_text)[-1500:])

    combined = " ".join(chunks).lower()
    if not combined.strip() and rc not in (0, None):
        return True, f"process_exit_rc_{rc}"

    if any(k in combined for k in ("prompt is too long", "context_length_exceeded", "too many tokens")):
        return False, ""

    for mk in GATEWAY_ERROR_MARKERS:
        if mk in combined:
            snippet = " ".join(combined.split())[:140]
            return True, f"{mk}: {snippet}"
    return False, ""


def compute_smart_cooldown_until(now_ts: float, default_sec: int, reason_text: str) -> float:
    """For hourly quota walls, cools down directly to :00:15 of the next hour."""
    low = str(reason_text or "").lower()
    if any(k in low for k in ("整点", "当前小时", "小时配额", "cost-quota", "hourly")):
        next_hour_ts = ((int(now_ts) // 3600) + 1) * 3600 + 15
        return float(max(now_ts + 120, next_hour_ts))
    return float(now_ts + default_sec)


class GatewayManager:
    """Coordinates primary/backup LLM gateways across all seats with automatic health failback."""

    def __init__(self, config: FulcrumConfig, event_bus: Optional[EventBus] = None) -> None:
        self.config = config
        self.event_bus = event_bus
        self._lock = threading.RLock()
        self._state_path = os.path.join(config.data_dir, "gateway_state.json")
        self._state = self._load_state()

    def _load_state(self) -> Dict[str, Any]:
        if os.path.exists(self._state_path):
            try:
                with open(self._state_path, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                if isinstance(data, dict):
                    return data
            except Exception:
                pass
        return {
            "mode": "auto",
            "active_slot": "primary",
            "primary_cooldown_until": 0.0,
            "backup_cooldown_until": 0.0,
            "last_switch_at": "",
            "last_switch_reason": "",
            "switch_count": 0,
        }

    def _save_state_locked(self) -> None:
        write_json_secure(self._state_path, self._state)

    def has_backup(self) -> bool:
        bk = self.config.gateways.get("backup")
        return bool(bk and bk.configured)

    def probe_health(self, slot: str, timeout: float = 4.0) -> Tuple[bool, str, int]:
        prof = self.config.gateways.get(slot)
        if not prof or not prof.configured:
            return False, "not_configured", 0

        headers = {"Authorization": f"Bearer {prof.api_key}", "x-api-key": prof.api_key}
        custom_hdr = prof.extra_env.get("ANTHROPIC_CUSTOM_HEADERS") or ""
        for line in custom_hdr.splitlines():
            if ":" in line:
                hk, hv = line.split(":", 1)
                headers[hk.strip()] = hv.strip()

        req = urllib.request.Request(f"{prof.base_url}/v1/models", headers=headers, method="GET")
        opener = (
            urllib.request.build_opener(urllib.request.ProxyHandler({"http": prof.proxy, "https": prof.proxy}))
            if prof.proxy
            else urllib.request.build_opener(urllib.request.ProxyHandler({}))
        )
        t0 = time.time()
        try:
            with opener.open(req, timeout=timeout) as resp:
                ms = int((time.time() - t0) * 1000)
                return (200 <= resp.status < 300), f"HTTP {resp.status}", ms
        except urllib.error.HTTPError as he:
            return False, f"HTTP {he.code}", int((time.time() - t0) * 1000)
        except Exception as exc:
            return False, str(exc)[:80], int((time.time() - t0) * 1000)

    def select_active(self, allow_probe: bool = True) -> Tuple[str, GatewayProfile, Optional[str]]:
        primary = self.config.gateways["primary"]
        if not self.has_backup():
            return "primary", primary, None

        backup = self.config.gateways["backup"]
        now = time.time()
        need_probe = False

        with self._lock:
            mode = self._state.get("mode") or "auto"
            if mode == "force_primary":
                return "primary", primary, None
            if mode == "force_backup":
                return "backup", backup, None

            p_cd = float(self._state.get("primary_cooldown_until") or 0.0)
            b_cd = float(self._state.get("backup_cooldown_until") or 0.0)
            cur = self._state.get("active_slot") or "primary"

            if now < p_cd:
                chosen = "backup" if (now >= b_cd or b_cd <= p_cd) else "primary"
                if cur != chosen:
                    self._state["active_slot"] = chosen
                    self._save_state_locked()
                return chosen, self.config.gateways[chosen], None

            if cur == "backup":
                if not allow_probe:
                    return "backup", backup, None
                need_probe = True

        if need_probe:
            ok, detail, ms = self.probe_health("primary", timeout=4.0)
            with self._lock:
                if (self._state.get("mode") or "auto") != "auto":
                    s = "backup" if self._state.get("mode") == "force_backup" else "primary"
                    return s, self.config.gateways[s], None
                if ok:
                    self._state["active_slot"] = "primary"
                    self._state["primary_cooldown_until"] = 0.0
                    self._state["last_switch_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
                    self._state["last_switch_reason"] = f"Primary recovered ({detail}, {ms}ms); failed back to primary"
                    self._save_state_locked()
                    self._emit_status()
                    return "primary", primary, self._state["last_switch_reason"]
                ext = int(self.config.gateway_timings.get("extend_cooldown_sec", 300))
                self._state["primary_cooldown_until"] = time.time() + ext
                self._state["last_switch_reason"] = f"Primary probe failed ({detail}); staying on backup (+{ext}s)"
                self._save_state_locked()
                return "backup", backup, None

        return "primary", primary, None

    def record_failure(self, failed_slot: str, reason: str) -> Tuple[str, GatewayProfile, bool]:
        primary = self.config.gateways["primary"]
        if not self.has_backup():
            return "primary", primary, False

        now = time.time()
        with self._lock:
            mode = self._state.get("mode") or "auto"
            if mode in ("force_primary", "force_backup"):
                forced = "backup" if mode == "force_backup" else "primary"
                return forced, self.config.gateways[forced], False

            if failed_slot == "primary":
                cd_sec = int(self.config.gateway_timings.get("primary_cooldown_sec", 600))
                cd_until = compute_smart_cooldown_until(now, cd_sec, reason)
                self._state["primary_cooldown_until"] = max(float(self._state.get("primary_cooldown_until") or 0.0), cd_until)
                next_slot = "backup"
            else:
                cd_sec = int(self.config.gateway_timings.get("backup_cooldown_sec", 180))
                cd_until = compute_smart_cooldown_until(now, cd_sec, reason)
                self._state["backup_cooldown_until"] = max(float(self._state.get("backup_cooldown_until") or 0.0), cd_until)
                next_slot = "primary"
                self._state["primary_cooldown_until"] = 0.0

            delta = max(1, int(cd_until - now))
            self._state["active_slot"] = next_slot
            self._state["last_switch_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
            self._state["last_switch_reason"] = f"{failed_slot} tripped ({reason[:90]}, cooldown {delta}s) -> {next_slot}"
            self._state["switch_count"] = int(self._state.get("switch_count") or 0) + 1
            self._save_state_locked()
            self._emit_status()
            return next_slot, self.config.gateways[next_slot], True

    def set_mode(self, mode_arg: str) -> Dict[str, Any]:
        m = (mode_arg or "auto").strip().lower()
        with self._lock:
            if m in ("primary", "force_primary"):
                self._state["mode"] = "force_primary"
                self._state["active_slot"] = "primary"
                self._state["primary_cooldown_until"] = 0.0
                self._state["last_switch_reason"] = "Manually pinned to primary"
            elif m in ("backup", "force_backup"):
                if not self.has_backup():
                    raise ValueError("Backup gateway is not configured in config.json")
                self._state["mode"] = "force_backup"
                self._state["active_slot"] = "backup"
                self._state["last_switch_reason"] = "Manually pinned to backup"
            else:
                self._state["mode"] = "auto"
                self._state["active_slot"] = "primary"
                self._state["primary_cooldown_until"] = 0.0
                self._state["backup_cooldown_until"] = 0.0
                self._state["last_switch_reason"] = "Restored automatic failover mode"
            self._state["last_switch_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
            self._save_state_locked()
            self._emit_status()
            return self.status_dict(do_live_probe=False)

    def materialize_runtime(self, run_dir: str, slot: Optional[str] = None) -> Tuple[str, str, str, Dict[str, str]]:
        if not slot:
            slot, prof, _ = self.select_active()
        else:
            prof = self.config.gateways.get(slot) or self.config.gateways["primary"]

        env_payload: Dict[str, str] = {}
        if prof.base_url:
            env_payload["ANTHROPIC_BASE_URL"] = prof.base_url
        if prof.api_key:
            env_payload["ANTHROPIC_AUTH_TOKEN"] = prof.api_key
            env_payload["ANTHROPIC_API_KEY"] = prof.api_key
        if prof.model:
            env_payload["ANTHROPIC_MODEL"] = prof.model
        env_payload.update(prof.extra_env)

        cdir = os.path.join(run_dir, ".claude")
        os.makedirs(cdir, mode=0o700, exist_ok=True)
        settings_obj = {
            "env": env_payload,
            "model": prof.model,
            "autoCompactWindow": 500000,
            "permissions": {
                "allow": ["Bash", "Read", "Edit", "Write", "WebFetch"],
                "defaultMode": "bypassPermissions",
            },
            "skipDangerousModePermissionPrompt": True,
        }
        settings_path = os.path.join(cdir, "runtime_gateway_settings.json")
        write_json_secure(settings_path, settings_obj)

        proc_env = os.environ.copy()
        for k in MANAGED_LLM_ENV_KEYS:
            proc_env.pop(k, None)
        proc_env.update(self.config.runtime.get("extra_env") or {})
        proc_env.update(env_payload)

        if prof.proxy:
            proc_env["http_proxy"] = prof.proxy
            proc_env["https_proxy"] = prof.proxy
        else:
            for pv in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
                proc_env.pop(pv, None)

        return slot, prof.model, settings_path, proc_env

    def status_dict(self, do_live_probe: bool = False) -> Dict[str, Any]:
        with self._lock:
            st = dict(self._state)
        now = time.time()
        slots = {}
        for s in ("primary", "backup"):
            prof = self.config.gateways.get(s)
            if not prof:
                continue
            cd_until = float(st.get(f"{s}_cooldown_until") or 0.0)
            entry: Dict[str, Any] = {
                "slot": s,
                "label": prof.label,
                "model": prof.model,
                "base_url": prof.base_url,
                "api_key_masked": mask_secret(prof.api_key),
                "configured": prof.configured,
                "active": st.get("active_slot") == s,
                "cooldown_remaining_sec": max(0, int(cd_until - now)),
            }
            if do_live_probe and prof.configured:
                ok, detail, ms = self.probe_health(s, timeout=3.5)
                entry["probe"] = {"ok": ok, "detail": detail, "latency_ms": ms}
            slots[s] = entry
        return {
            "mode": st.get("mode", "auto"),
            "active_slot": st.get("active_slot", "primary"),
            "switch_count": int(st.get("switch_count") or 0),
            "last_switch_at": st.get("last_switch_at", ""),
            "last_switch_reason": st.get("last_switch_reason", ""),
            "slots": slots,
        }

    def format_markdown(self, do_live_probe: bool = True) -> str:
        st = self.status_dict(do_live_probe=do_live_probe)
        lines = [
            "🌐 **Fulcrum LLM Gateway HA Status**",
            f"- **Mode**: `{st['mode']}` | **Active**: **`{st['active_slot']}`** | **Switches**: `{st['switch_count']}`",
        ]
        if st["last_switch_reason"]:
            lines.append(f"- **Last Event**: `{st['last_switch_at']}` — {st['last_switch_reason']}")
        for s, info in st["slots"].items():
            tag = " 👈 **ACTIVE**" if info["active"] else ""
            cd = f" ⏳cooldown `{info['cooldown_remaining_sec']}s`" if info["cooldown_remaining_sec"] > 0 else ""
            probe = ""
            if "probe" in info:
                pr = info["probe"]
                probe = f" · {'🟢' if pr['ok'] else '🔴'} {pr['detail']} (`{pr['latency_ms']}ms`)"
            lines.append(
                f"- **`{s}`** ({info['label']}){tag}{cd}\n"
                f"  URL: `{info['base_url'] or '(unset)'}` · Model: `{info['model']}` · Key: `{info['api_key_masked']}`{probe}"
            )
        return "\n".join(lines)

    def _emit_status(self) -> None:
        if self.event_bus:
            self.event_bus.publish("gateway.changed", self.status_dict(do_live_probe=False))

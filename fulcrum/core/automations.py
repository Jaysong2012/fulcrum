"""Declarative event automations: stdlib 5-field cron, interval scheduler, 0-token --precheck gate, and signed webhooks."""

from __future__ import annotations

import calendar
import datetime
import hashlib
import hmac
import json
import logging
import os
import re
import subprocess
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from fulcrum.core.detached_runner import terminate_process_group
from fulcrum.core.guardrails import collect_runtime_secrets, redact_secrets
from fulcrum.core.types import new_id


VALID_TRIGGER_TYPES = ("cron", "interval", "webhook")
_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ENV_PLACEHOLDER_RE = re.compile(r"^\$\{([A-Za-z_][A-Za-z0-9_]*)\}$")
_INTERVAL_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*(s|sec|secs|m|min|mins|h|hr|hrs|d|day|days)?$", re.IGNORECASE)
_PRECHECK_SAFE_ENV_KEYS = ("PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LC_ALL", "LC_CTYPE", "TMPDIR", "TZ")


@dataclass(frozen=True)
class CronSchedule:
    """Parsed 5-field cron expression: minute hour day_of_month month day_of_week."""

    expr: str
    minutes: Set[int]
    hours: Set[int]
    days_of_month: Set[int]
    months: Set[int]
    days_of_week: Set[int]  # 0 = Sunday .. 6 = Saturday
    dom_any: bool
    dow_any: bool

    def matches(self, dt: datetime.datetime) -> bool:
        if dt.minute not in self.minutes or dt.hour not in self.hours or dt.month not in self.months:
            return False
        # Python weekday(): Mon=0..Sun=6 -> standard cron dow: Sun=0, Mon=1..Sat=6
        cron_dow = (dt.weekday() + 1) % 7
        dom_hit = dt.day in self.days_of_month
        dow_hit = cron_dow in self.days_of_week
        if not self.dom_any and not self.dow_any:
            return dom_hit or dow_hit
        return dom_hit and dow_hit


def _parse_cron_field(raw: str, min_val: int, max_val: int, *, is_dow: bool = False) -> Tuple[Set[int], bool]:
    token = raw.strip()
    if not token:
        raise ValueError("Empty cron field")
    is_any = token == "*"
    out: Set[int] = set()
    for part in token.split(","):
        part = part.strip()
        if not part:
            raise ValueError(f"Empty item in cron field '{raw}'")
        step = 1
        if "/" in part:
            base, step_str = part.split("/", 1)
            if not step_str.isdigit() or int(step_str) <= 0:
                raise ValueError(f"Invalid step in cron field '{raw}'")
            step = int(step_str)
        else:
            base = part

        if base == "*":
            start, end = min_val, max_val
        elif "-" in base:
            lo_s, hi_s = base.split("-", 1)
            if not (lo_s.isdigit() and hi_s.isdigit()):
                raise ValueError(f"Invalid range in cron field '{raw}'")
            start, end = int(lo_s), int(hi_s)
            if start > end:
                raise ValueError(f"Descending range in cron field '{raw}'")
        else:
            if not base.isdigit():
                raise ValueError(f"Invalid value in cron field '{raw}'")
            start = int(base)
            end = max_val if "/" in part else start

        upper_bound = 7 if is_dow else max_val
        if start < min_val or end > upper_bound:
            raise ValueError(f"Cron value out of bounds [{min_val}, {upper_bound}] in '{raw}'")

        for val in range(start, end + 1, step):
            out.add(0 if (is_dow and val == 7) else val)

    if not out:
        raise ValueError(f"Cron field '{raw}' matched no values")
    return out, is_any


def parse_cron_expr(expr: str) -> CronSchedule:
    fields = str(expr or "").strip().split()
    if len(fields) != 5:
        raise ValueError(f"Cron expression must have exactly 5 fields (got {len(fields)}): '{expr}'")
    minutes, _ = _parse_cron_field(fields[0], 0, 59)
    hours, _ = _parse_cron_field(fields[1], 0, 23)
    doms, dom_any = _parse_cron_field(fields[2], 1, 31)
    months, _ = _parse_cron_field(fields[3], 1, 12)
    dows, dow_any = _parse_cron_field(fields[4], 0, 6, is_dow=True)
    return CronSchedule(
        expr=" ".join(fields),
        minutes=minutes,
        hours=hours,
        days_of_month=doms,
        months=months,
        days_of_week=dows,
        dom_any=dom_any,
        dow_any=dow_any,
    )


def cron_matches(expr_or_sched: Any, dt: datetime.datetime) -> bool:
    sched = expr_or_sched if isinstance(expr_or_sched, CronSchedule) else parse_cron_expr(str(expr_or_sched))
    return sched.matches(dt)


def next_cron_time(expr_or_sched: Any, after: float) -> float:
    """Computes the earliest unix timestamp strictly after `after` (rounded to minute) matching the 5-field cron."""
    sched = expr_or_sched if isinstance(expr_or_sched, CronSchedule) else parse_cron_expr(str(expr_or_sched))
    base_dt = datetime.datetime.fromtimestamp(float(after))
    candidate = base_dt.replace(second=0, microsecond=0) + datetime.timedelta(minutes=1)
    limit = candidate + datetime.timedelta(days=366 * 4)

    while candidate <= limit:
        if candidate.month not in sched.months:
            if candidate.month == 12:
                candidate = candidate.replace(year=candidate.year + 1, month=1, day=1, hour=0, minute=0)
            else:
                candidate = candidate.replace(month=candidate.month + 1, day=1, hour=0, minute=0)
            continue

        cron_dow = (candidate.weekday() + 1) % 7
        dom_hit = candidate.day in sched.days_of_month
        dow_hit = cron_dow in sched.days_of_week
        day_ok = (dom_hit or dow_hit) if (not sched.dom_any and not sched.dow_any) else (dom_hit and dow_hit)
        if not day_ok:
            days_in_month = calendar.monthrange(candidate.year, candidate.month)[1]
            if candidate.day < days_in_month:
                candidate = candidate.replace(day=candidate.day + 1, hour=0, minute=0)
            elif candidate.month == 12:
                candidate = candidate.replace(year=candidate.year + 1, month=1, day=1, hour=0, minute=0)
            else:
                candidate = candidate.replace(month=candidate.month + 1, day=1, hour=0, minute=0)
            continue

        if candidate.hour not in sched.hours:
            next_hours = [h for h in sorted(sched.hours) if h > candidate.hour]
            if next_hours:
                candidate = candidate.replace(hour=next_hours[0], minute=0)
            else:
                candidate = (candidate + datetime.timedelta(days=1)).replace(hour=0, minute=0)
            continue

        if candidate.minute not in sched.minutes:
            next_mins = [m for m in sorted(sched.minutes) if m > candidate.minute]
            if next_mins:
                candidate = candidate.replace(minute=next_mins[0])
            else:
                candidate = (candidate + datetime.timedelta(hours=1)).replace(minute=0)
            continue

        return candidate.timestamp()

    raise ValueError(f"Cron expression has no matching time within 4 years: '{sched.expr}'")


def parse_interval_seconds(expr: str) -> float:
    raw = str(expr or "").strip()
    m = _INTERVAL_RE.fullmatch(raw)
    if not m:
        raise ValueError(f"Invalid interval expression '{expr}' (examples: '30s', '5m', '1h', '120')")
    amount = float(m.group(1))
    unit = (m.group(2) or "s").lower()
    if unit in ("s", "sec", "secs"):
        sec = amount
    elif unit in ("m", "min", "mins"):
        sec = amount * 60.0
    elif unit in ("h", "hr", "hrs"):
        sec = amount * 3600.0
    else:
        sec = amount * 86400.0
    if sec <= 0:
        raise ValueError("Interval must be strictly positive")
    return sec


def normalize_secret_env_spec(spec: str) -> str:
    """Validates and normalizes `webhook_secret_env` so raw secrets are NEVER persisted to SQLite."""
    raw = str(spec or "").strip()
    if not raw:
        return ""
    m = _ENV_PLACEHOLDER_RE.fullmatch(raw)
    if m:
        return "${" + m.group(1) + "}"
    if _ENV_NAME_RE.fullmatch(raw):
        return raw
    raise ValueError(
        "webhook_secret_env must be an environment variable name (e.g. FULCRUM_HOOK_SECRET) "
        "or ${ENV_VAR} placeholder; never store plaintext secrets in automations"
    )


def resolve_webhook_secret(spec: str) -> str:
    """Resolves the webhook secret exclusively from process environment variables."""
    raw = str(spec or "").strip()
    if not raw:
        return ""
    m = _ENV_PLACEHOLDER_RE.fullmatch(raw)
    env_name = m.group(1) if m else (raw if _ENV_NAME_RE.fullmatch(raw) else "")
    if not env_name:
        return ""
    return str(os.environ.get(env_name) or "").strip()


def verify_webhook_auth(
    automation: Dict[str, Any],
    headers: Dict[str, str],
    raw_body: bytes,
) -> Tuple[bool, int, str]:
    """
    Verifies inbound webhook requests via `X-Fulcrum-Token` or HMAC-SHA256 `X-Fulcrum-Signature`.
    Returns `(ok, http_status, error_code)`.
    """
    secret = resolve_webhook_secret(str(automation.get("webhook_secret_env") or ""))
    if not secret:
        return False, 403, "webhook_secret_not_configured"

    norm_headers = {str(k).lower(): str(v).strip() for k, v in (headers or {}).items()}
    token_hdr = norm_headers.get("x-fulcrum-token", "")
    sig_hdr = norm_headers.get("x-fulcrum-signature", "")

    if not token_hdr and not sig_hdr:
        return False, 401, "missing_webhook_auth"

    if token_hdr:
        if hmac.compare_digest(token_hdr.encode("utf-8"), secret.encode("utf-8")):
            return True, 200, ""

    if sig_hdr:
        candidate = sig_hdr[7:].strip() if sig_hdr.lower().startswith("sha256=") else sig_hdr
        expected = hmac.new(secret.encode("utf-8"), raw_body or b"", hashlib.sha256).hexdigest()
        if hmac.compare_digest(candidate.lower().encode("utf-8"), expected.encode("utf-8")):
            return True, 200, ""

    return False, 403, "invalid_webhook_auth"


def compute_next_run(trigger_type: str, schedule_expr: str, now: float) -> float:
    if trigger_type == "interval":
        return float(now) + parse_interval_seconds(schedule_expr)
    if trigger_type == "cron":
        return next_cron_time(schedule_expr, now)
    return 0.0


def _isolated_precheck_env() -> Dict[str, str]:
    env = {k: os.environ[k] for k in _PRECHECK_SAFE_ENV_KEYS if k in os.environ}
    env.setdefault("PATH", "/usr/bin:/bin:/usr/local/bin")
    env["FULCRUM_PRECHECK"] = "1"
    return env


def run_precheck(
    cmd: str,
    *,
    cwd: str,
    timeout_sec: int = 60,
    extra_secrets: Iterable[str] = (),
) -> Tuple[int, str]:
    """Executes `--precheck` in an isolated process group with zero LLM calls and cleans up child processes on timeout."""
    timeout = max(1, int(timeout_sec or 60))
    proc: Optional[subprocess.Popen] = None
    try:
        proc = subprocess.Popen(
            ["/bin/sh", "-c", cmd],
            cwd=cwd if cwd and os.path.isdir(cwd) else None,
            env=_isolated_precheck_env(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        stdout, stderr = proc.communicate(timeout=timeout)
        out = (stdout or "").strip()
        err = (stderr or "").strip()
        rc = int(proc.returncode if proc.returncode is not None else 1)
        detail = out if rc == 0 else (err or out or f"precheck exited with code {rc}")
        return rc, redact_secrets(detail, extra_secrets)[:1200]
    except subprocess.TimeoutExpired:
        if proc is not None:
            terminate_process_group(proc.pid, grace_sec=1.0)
            try:
                proc.communicate(timeout=1.0)
            except Exception:
                pass
        return 124, f"precheck timed out after {timeout}s"
    except OSError as exc:
        return 127, redact_secrets(f"precheck failed to launch: {exc}", extra_secrets)[:1200]


class AutomationEngine:
    """Background tick scheduler + 0-token precheck gate + signed webhook dispatcher."""

    def __init__(
        self,
        kernel: Any,
        *,
        tick_interval: float = 1.0,
        trigger_handler: Optional[Callable[[Dict[str, Any], str, Optional[Dict[str, Any]]], Dict[str, Any]]] = None,
    ) -> None:
        self.kernel = kernel
        self.store = kernel.store
        self.event_bus = kernel.event_bus
        self.tick_interval = max(0.05, float(tick_interval))
        self._trigger_handler = trigger_handler
        self._stop_ev = threading.Event()
        self._wake_ev = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._run_lock = threading.Lock()
        self._inflight: Set[str] = set()

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_ev.clear()
        self._wake_ev.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="fulcrum-automations")
        self._thread.start()

    def stop(self) -> None:
        self._stop_ev.set()
        self._wake_ev.set()
        if self._thread and self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=2.0)
        self._thread = None

    def _loop(self) -> None:
        while not self._stop_ev.is_set():
            try:
                self.tick()
            except Exception:
                logging.exception("AutomationEngine tick failed")
            self._wake_ev.wait(self.tick_interval)
            self._wake_ev.clear()

    def create_automation(
        self,
        *,
        name: str,
        trigger_type: str,
        prompt: str,
        schedule_expr: str = "",
        webhook_secret_env: str = "",
        precheck_cmd: str = "",
        precheck_timeout_sec: int = 60,
        agent_id: str = "",
        profile_id: str = "",
        item_id: str = "",
        enabled: bool = True,
        automation_id: str = "",
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        clean_name = str(name or "").strip()
        if not clean_name:
            raise ValueError("Automation name is required")
        ttype = str(trigger_type or "").strip().lower()
        if ttype not in VALID_TRIGGER_TYPES:
            raise ValueError(f"Invalid trigger_type: {trigger_type}. Must be cron, interval, or webhook")
        clean_prompt = str(prompt or "").strip()
        if not clean_prompt:
            raise ValueError("Automation prompt is required")
        clean_sched = str(schedule_expr or "").strip()
        if ttype in ("cron", "interval") and not clean_sched:
            raise ValueError(f"schedule_expr is required for trigger_type='{ttype}'")

        norm_secret_env = normalize_secret_env_spec(webhook_secret_env)
        if ttype == "webhook" and not norm_secret_env:
            raise ValueError("webhook_secret_env is required for trigger_type='webhook' (e.g. MY_WEBHOOK_SECRET or ${MY_WEBHOOK_SECRET})")

        now_ts = time.time() if now is None else float(now)
        next_run = compute_next_run(ttype, clean_sched, now_ts) if enabled and ttype in ("cron", "interval") else 0.0
        timeout = max(1, int(precheck_timeout_sec or 60))
        aid = (automation_id or "").strip() or new_id("auto")

        created = self.store.upsert_automation(
            {
                "automation_id": aid,
                "name": clean_name[:120],
                "trigger_type": ttype,
                "schedule_expr": clean_sched,
                "webhook_secret_env": norm_secret_env,
                "precheck_cmd": str(precheck_cmd or "").strip(),
                "precheck_timeout_sec": timeout,
                "prompt": clean_prompt,
                "agent_id": str(agent_id or "").strip(),
                "profile_id": str(profile_id or "").strip(),
                "item_id": str(item_id or "").strip(),
                "enabled": bool(enabled),
                "last_run_at": 0.0,
                "next_run_at": next_run,
                "created_at": now_ts,
            }
        )
        self.event_bus.publish("automation.created", created)
        self._wake_ev.set()
        return created

    def list_automations(self) -> List[Dict[str, Any]]:
        return self.store.list_automations()

    def get_automation(self, automation_id: str) -> Dict[str, Any]:
        auto = self.store.get_automation(automation_id)
        if not auto:
            raise KeyError(f"Automation not found: {automation_id}")
        return auto

    def delete_automation(self, automation_id: str) -> bool:
        deleted = self.store.delete_automation(automation_id)
        if not deleted:
            raise KeyError(f"Automation not found: {automation_id}")
        self.event_bus.publish("automation.deleted", {"automation_id": automation_id})
        return True

    def list_runs(self, automation_id: str, limit: int = 50) -> List[Dict[str, Any]]:
        self.get_automation(automation_id)
        return self.store.list_automation_runs(automation_id, limit=limit)

    def tick(self, now: Optional[float] = None) -> List[Dict[str, Any]]:
        now_ts = time.time() if now is None else float(now)
        due = self.store.list_due_automations(now_ts)
        runs: List[Dict[str, Any]] = []
        for auto in due:
            aid = auto["automation_id"]
            with self._run_lock:
                if aid in self._inflight:
                    continue
                self._inflight.add(aid)
            try:
                run = self._execute(auto, bypass_precheck=False, payload=None, trigger_source=auto["trigger_type"], now=now_ts)
                runs.append(run)
            finally:
                with self._run_lock:
                    self._inflight.discard(aid)
        return runs

    def run_now(
        self,
        automation_id: str,
        *,
        bypass_precheck: bool = True,
        payload: Optional[Dict[str, Any]] = None,
        trigger_source: str = "manual",
    ) -> Dict[str, Any]:
        auto = self.get_automation(automation_id)
        return self._execute(
            auto,
            bypass_precheck=bool(bypass_precheck),
            payload=payload,
            trigger_source=trigger_source,
            now=time.time(),
        )

    def handle_webhook(
        self,
        automation_id: str,
        *,
        headers: Dict[str, str],
        raw_body: bytes,
    ) -> Tuple[int, Dict[str, Any]]:
        auto = self.store.get_automation(automation_id)
        if not auto:
            return 404, {"error": f"Automation not found: {automation_id}"}
        if auto["trigger_type"] != "webhook":
            return 400, {"error": "Automation is not a webhook trigger"}
        if not auto["enabled"]:
            return 403, {"error": "Automation is disabled"}

        ok, status_code, err = verify_webhook_auth(auto, headers, raw_body)
        if not ok:
            return status_code, {"error": err}

        payload: Optional[Dict[str, Any]] = None
        if raw_body:
            try:
                parsed = json.loads(raw_body.decode("utf-8"))
                payload = parsed if isinstance(parsed, dict) else {"body": parsed}
            except (UnicodeDecodeError, ValueError):
                payload = {"raw": raw_body.decode("utf-8", errors="replace")[:2000]}

        run = self._execute(
            auto,
            bypass_precheck=False,
            payload=payload,
            trigger_source="webhook",
            now=time.time(),
        )
        return 200, {"ok": True, "automation_id": automation_id, "run": run}

    def _dispatch_trigger(
        self,
        auto: Dict[str, Any],
        prompt: str,
        payload: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        if self._trigger_handler is not None:
            return self._trigger_handler(auto, prompt, payload)

        if auto.get("agent_id") or auto.get("profile_id"):
            res = self.kernel.dispatch_dynamic(
                title=f"[Automation] {auto['name']}",
                prompt=prompt,
                agent=auto.get("agent_id") or "",
                profile=auto.get("profile_id") or "",
                source_adapter="internal",
                channel_id=f"automation:{auto['automation_id']}",
                callback_chief=False,
            )
            if not res.get("ok"):
                raise RuntimeError(str(res.get("error") or "dynamic dispatch failed"))
            return {"mode": "dispatch", "task_id": res.get("task_id", ""), "instance_id": res.get("instance_id", "")}

        goal = self.kernel.goals.create(
            prompt,
            source="internal",
            channel_id=f"automation:{auto['automation_id']}",
        )
        return {"mode": "goal", "goal_id": goal["id"]}

    def _execute(
        self,
        auto: Dict[str, Any],
        *,
        bypass_precheck: bool,
        payload: Optional[Dict[str, Any]],
        trigger_source: str,
        now: float,
    ) -> Dict[str, Any]:
        aid = auto["automation_id"]
        run_id = new_id("arun")
        started_at = float(now)

        # Only scheduled cron/interval ticks advance `next_run_at`; manual `run_now()` preserves the scheduled cadence.
        if trigger_source in ("cron", "interval") and auto["enabled"] and auto["trigger_type"] in ("cron", "interval"):
            next_run = compute_next_run(auto["trigger_type"], auto["schedule_expr"], started_at)
        else:
            next_run = float(auto.get("next_run_at") or 0.0)
        self.store.update_automation_schedule(aid, last_run_at=started_at, next_run_at=next_run)

        run_rec = self.store.upsert_automation_run(
            {
                "run_id": run_id,
                "automation_id": aid,
                "status": "running",
                "exit_code": 0,
                "summary": f"Triggered by {trigger_source}",
                "started_at": started_at,
                "finished_at": 0.0,
            }
        )
        self.event_bus.publish("automation.run.updated", run_rec)

        precheck_output = ""
        precheck_cmd = str(auto.get("precheck_cmd") or "").strip()
        if precheck_cmd and not bypass_precheck:
            rc, detail = run_precheck(
                precheck_cmd,
                cwd=self.kernel.config.workspace_root,
                timeout_sec=int(auto.get("precheck_timeout_sec") or 60),
                extra_secrets=collect_runtime_secrets(self.kernel.config),
            )
            if rc != 0:
                finished = self.store.upsert_automation_run(
                    {
                        "run_id": run_id,
                        "automation_id": aid,
                        "status": "skipped_precheck",
                        "exit_code": rc,
                        "summary": f"Precheck exited {rc}: {detail}",
                        "started_at": started_at,
                        "finished_at": time.time(),
                    }
                )
                self.event_bus.publish("automation.run.updated", finished)
                return finished
            precheck_output = detail

        prompt_parts = [auto["prompt"]]
        if precheck_output:
            prompt_parts.append(f"\n[Precheck output]:\n{precheck_output[:1000]}")
        if payload:
            prompt_parts.append(f"\n[Webhook payload]:\n{json.dumps(payload, ensure_ascii=False)[:1500]}")
        if auto.get("item_id"):
            prompt_parts.append(f"\n[Linked item]: {auto['item_id']}")
        final_prompt = "\n".join(prompt_parts)

        try:
            dispatch_info = self._dispatch_trigger(auto, final_prompt, payload)
            if auto.get("item_id") and hasattr(self.kernel, "items"):
                self.kernel.items.wake_from_automation(
                    auto["item_id"],
                    automation_id=aid,
                    summary=f"Triggered ({trigger_source})",
                )
            summary = f"Triggered ({trigger_source}) -> {json.dumps(dispatch_info, ensure_ascii=False)}"
            finished = self.store.upsert_automation_run(
                {
                    "run_id": run_id,
                    "automation_id": aid,
                    "status": "succeeded",
                    "exit_code": 0,
                    "summary": summary,
                    "started_at": started_at,
                    "finished_at": time.time(),
                }
            )
        except Exception as exc:
            finished = self.store.upsert_automation_run(
                {
                    "run_id": run_id,
                    "automation_id": aid,
                    "status": "failed",
                    "exit_code": 1,
                    "summary": f"Trigger failed: {exc}",
                    "started_at": started_at,
                    "finished_at": time.time(),
                }
            )
        self.event_bus.publish("automation.run.updated", finished)
        return finished

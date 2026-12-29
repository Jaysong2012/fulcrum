"""Dual-clock sleep/wake jump detection, macOS DarkWake clamshell probe & post-wake network readiness gate."""

from __future__ import annotations

import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Callable, Optional, Tuple


DARKWAKE_GATE_DISABLE_ENV = "FULCRUM_DARKWAKE_GATE_DISABLE"
DEFAULT_SLEEP_JUMP_THRESHOLD_SEC = 15.0
DEFAULT_REQUIRED_OK = 3
DEFAULT_PROBE_INTERVAL_SEC = 4.0
DEFAULT_PROBE_TIMEOUT_SEC = 3.0
DEFAULT_CLAMSHELL_TTL_SEC = 5.0

_CLAMSHELL_STATE_YES_RE = re.compile(r'"?AppleClamshellState"?\s*=\s*Yes\b', re.IGNORECASE)
_USER_ACTIVE_YES_RE = re.compile(r'"?IOPMUserIsActive"?\s*=\s*Yes\b', re.IGNORECASE)

_CLAMSHELL_CACHE_LOCK = threading.Lock()
_CLAMSHELL_CACHE: Tuple[float, bool] = (-1e9, False)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def default_awake_clock() -> float:
    """Returns a sleep-pausing monotonic clock (macOS CLOCK_UPTIME_RAW, falling back to time.monotonic)."""
    if hasattr(time, "CLOCK_UPTIME_RAW") and hasattr(time, "clock_gettime"):
        try:
            return float(time.clock_gettime(time.CLOCK_UPTIME_RAW))
        except OSError:
            pass
    return float(time.monotonic())


def is_gate_disabled() -> bool:
    """Allows instant bypass via FULCRUM_DARKWAKE_GATE_DISABLE=1."""
    val = str(os.environ.get(DARKWAKE_GATE_DISABLE_ENV) or "").strip().lower()
    return val in ("1", "true", "yes", "on")


def _reset_clamshell_cache() -> None:
    global _CLAMSHELL_CACHE
    with _CLAMSHELL_CACHE_LOCK:
        _CLAMSHELL_CACHE = (-1e9, False)


def is_macos_darkwake_clamshell(
    *,
    ttl_sec: float = DEFAULT_CLAMSHELL_TTL_SEC,
    force_refresh: bool = False,
) -> bool:
    """Probes macOS clamshell-closed non-interactive DarkWake state via ioreg with TTL caching."""
    global _CLAMSHELL_CACHE
    if sys.platform != "darwin":
        return False

    now_mono = time.monotonic()
    ttl = max(0.0, float(ttl_sec))
    if not force_refresh and ttl > 0.0:
        with _CLAMSHELL_CACHE_LOCK:
            cached_ts, cached_val = _CLAMSHELL_CACHE
            if (now_mono - cached_ts) < ttl:
                return cached_val

    val = False
    try:
        proc = subprocess.run(
            ["ioreg", "-r", "-k", "AppleClamshellState", "-d", "4"],
            capture_output=True,
            text=True,
            timeout=2.0,
            shell=False,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout:
            is_closed = bool(_CLAMSHELL_STATE_YES_RE.search(proc.stdout))
            user_active = bool(_USER_ACTIVE_YES_RE.search(proc.stdout))
            val = bool(is_closed and not user_active)
    except Exception:
        val = False

    with _CLAMSHELL_CACHE_LOCK:
        _CLAMSHELL_CACHE = (time.monotonic(), val)
    return val


def probe_url_reachable(url: str, *, timeout: float = DEFAULT_PROBE_TIMEOUT_SEC) -> bool:
    """
    Lightweight secret-free HEAD reachability check (ProxyHandler({}), no redirect, timeout <= 3s).
    Any HTTP status < 500 (including 2xx/3xx/401/403/404/405) proves DNS/TCP/TLS/endpoint reachability.
    """
    parsed = urllib.parse.urlsplit(str(url or "").strip())
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return False
    target = f"{parsed.scheme}://{parsed.netloc}/"
    eff_timeout = min(DEFAULT_PROBE_TIMEOUT_SEC, max(0.2, float(timeout or DEFAULT_PROBE_TIMEOUT_SEC)))
    req = urllib.request.Request(target, method="HEAD")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    try:
        with opener.open(req, timeout=eff_timeout) as resp:
            code = int(getattr(resp, "status", None) or resp.getcode() or 0)
            return 0 < code < 500
    except urllib.error.HTTPError as he:
        return 0 < int(he.code or 0) < 500
    except Exception:
        return False


class SleepJumpDetector:
    """Compares wall clock against sleep-pausing monotonic clock to detect host sleep/wake jumps."""

    def __init__(
        self,
        *,
        threshold_sec: float = DEFAULT_SLEEP_JUMP_THRESHOLD_SEC,
        wall_clock: Callable[[], float] = time.time,
        awake_clock: Callable[[], float] = default_awake_clock,
    ) -> None:
        self.threshold_sec = max(1.0, float(threshold_sec))
        self._wall = wall_clock
        self._awake = awake_clock
        self._lock = threading.Lock()
        self._prev_wall = self._wall()
        self._prev_awake = self._awake()

    def check_jump(self) -> float:
        """Returns detected sleep gap seconds (>= threshold_sec) or 0.0 if no sleep jump occurred."""
        with self._lock:
            now_wall = self._wall()
            now_awake = self._awake()
            d_wall = now_wall - self._prev_wall
            d_awake = max(0.0, now_awake - self._prev_awake)
            self._prev_wall = now_wall
            self._prev_awake = now_awake
            gap = d_wall - d_awake
            return gap if gap >= self.threshold_sec else 0.0


class DarkWakeGateTracker:
    """
    Coordinates post-wake network stabilization so laptop sleep/wake transients do not
    falsely trip LLM gateway cooldowns or burst-fail IM polling loops.
    """

    def __init__(
        self,
        *,
        threshold_sec: float = DEFAULT_SLEEP_JUMP_THRESHOLD_SEC,
        required_ok: int = DEFAULT_REQUIRED_OK,
        probe_interval_sec: float = DEFAULT_PROBE_INTERVAL_SEC,
        wall_clock: Callable[[], float] = time.time,
        awake_clock: Callable[[], float] = default_awake_clock,
        clamshell_fn: Callable[[], bool] = is_macos_darkwake_clamshell,
    ) -> None:
        self.detector = SleepJumpDetector(
            threshold_sec=threshold_sec,
            wall_clock=wall_clock,
            awake_clock=awake_clock,
        )
        self.required_ok = max(1, int(required_ok))
        self.probe_interval_sec = max(0.1, float(probe_interval_sec))
        self._wall = wall_clock
        self._clamshell_fn = clamshell_fn
        self._lock = threading.Lock()
        self._gate_open = True
        self._last_wake_wall = 0.0
        self._prev_clamshell = False

    def observe(self) -> bool:
        """Polls sleep jump & clamshell transition; returns True if a fresh wake/DarkWake event closed the gate."""
        if is_gate_disabled():
            with self._lock:
                self._gate_open = True
            return False
        gap = self.detector.check_jump()
        clamshell_now = False
        try:
            clamshell_now = bool(self._clamshell_fn())
        except Exception:
            clamshell_now = False
        with self._lock:
            edge = clamshell_now and not self._prev_clamshell
            self._prev_clamshell = clamshell_now
            if gap > 0.0 or edge:
                self._gate_open = False
                self._last_wake_wall = self._wall()
                return True
            return False

    def recently_woke(self, window_sec: float = 45.0) -> bool:
        """Returns True if a host sleep/wake transition occurred within `window_sec`."""
        if is_gate_disabled():
            return False
        self.observe()
        with self._lock:
            if self._last_wake_wall <= 0.0:
                return False
            return (self._wall() - self._last_wake_wall) <= max(0.0, float(window_sec))

    @property
    def is_gated(self) -> bool:
        if is_gate_disabled():
            return False
        with self._lock:
            return not self._gate_open

    def wait_until_network_ready(
        self,
        probe_fn: Callable[[], bool],
        *,
        stop_event: Optional[threading.Event] = None,
        max_wait_sec: float = 90.0,
    ) -> bool:
        """Blocks until `required_ok` consecutive probes pass (or returns fast on `stop_event` / bypass)."""
        if is_gate_disabled():
            with self._lock:
                self._gate_open = True
            return True
        self.observe()
        with self._lock:
            if self._gate_open:
                return True

        deadline = time.monotonic() + max(0.5, float(max_wait_sec))
        streak = 0
        while time.monotonic() < deadline:
            if stop_event is not None and stop_event.is_set():
                return False
            try:
                ok = bool(probe_fn())
            except Exception:
                ok = False
            if ok:
                streak += 1
                if streak >= self.required_ok:
                    with self._lock:
                        self._gate_open = True
                    return True
            else:
                streak = 0
            sleep_for = min(self.probe_interval_sec, max(0.05, deadline - time.monotonic()))
            if stop_event is not None:
                if stop_event.wait(timeout=sleep_for):
                    return False
            else:
                time.sleep(sleep_for)
        return False

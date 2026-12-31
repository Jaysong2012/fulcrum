"""Detached Worker Runner: decouples CLI execution from the Fulcrum control plane.

Runnable standalone via:
    python3 -m fulcrum.core.detached_runner --run-dir <state_dir>/runs/<instance_id>

Standardized files in `<run_dir>`:
    - spec.json       (read-only launch specification, no plaintext secrets)
    - meta.json       (atomic os.replace metadata & heartbeats, mode 0600)
    - events.jsonl    (append-only normalized StreamEvent JSONL, flushed per line)
    - live_inbox.jsonl (control-plane 0-token append queue polled by runner)
    - result.json     (atomic os.replace terminal outcome, exit code & usage)
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from fulcrum.core.cli_adapters import AgentCliAdapter, TurnOutcome, create_default_registry
from fulcrum.core.guardrails import check_tool_invocation, normalize_session_scope, redact_secrets
from fulcrum.core.types import StreamEvent
from fulcrum.core.waterline import extract_usage_from_events

SPEC_FILE = "spec.json"
META_FILE = "meta.json"
EVENTS_FILE = "events.jsonl"
INBOX_FILE = "live_inbox.jsonl"
RESULT_FILE = "result.json"
STDERR_FILE = "stderr.log"
SECRETS_TMP_FILE = ".secrets.tmp.json"
CURSOR_FILE = "cursor.json"


def awake_clock() -> float:
    """Monotonic clock pausing across macOS sleep to prevent false timeouts."""
    if hasattr(time, "CLOCK_UPTIME_RAW") and hasattr(time, "clock_gettime"):
        return time.clock_gettime(time.CLOCK_UPTIME_RAW)
    return time.monotonic()


def atomic_write_json(path: str, payload: Dict[str, Any]) -> None:
    """Atomically persists JSON with 0600 permissions via temp file + os.replace."""
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, mode=0o700, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".det.", suffix=".tmp", dir=parent)
    try:
        os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
            fh.flush()
        os.replace(tmp_path, path)
        os.chmod(path, 0o600)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def read_json_file(path: str) -> Optional[Dict[str, Any]]:
    if not os.path.isfile(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
            return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def append_jsonl_line(path: str, payload: Dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, mode=0o700, exist_ok=True)
    line = json.dumps(payload, ensure_ascii=False) + "\n"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, line.encode("utf-8"))
    finally:
        os.close(fd)


def is_pid_alive(pid: Optional[int]) -> bool:
    """Returns True iff `pid` is a live non-zombie process."""
    if not pid or pid <= 1:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # Exclude zombie processes (`Z`) that have exited but have not been reaped yet.
    try:
        out = subprocess.check_output(
            ["ps", "-o", "stat=", "-p", str(pid)],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=2.0,
        ).strip()
        if not out or out.startswith("Z"):
            return False
    except Exception:
        pass
    return True


def get_pid_cmdline(pid: Optional[int]) -> str:
    """Returns the command line of `pid` (empty string if unavailable)."""
    if not pid or pid <= 1:
        return ""
    try:
        return subprocess.check_output(
            ["ps", "-o", "args=", "-p", str(pid)],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=2.0,
        ).strip()
    except Exception:
        return ""


def is_detached_runner_alive(pid: Optional[int], run_dir: str) -> bool:
    """
    Returns True iff `pid` is alive AND its process command line matches
    `fulcrum.core.detached_runner` supervising `run_dir` (prevents PID-reuse false reattach/kill).
    """
    if not is_pid_alive(pid):
        return False
    cmdline = get_pid_cmdline(pid)
    if not cmdline:
        return False
    if "fulcrum.core.detached_runner" not in cmdline:
        return False
    target_abs = os.path.abspath(run_dir)
    target_real = os.path.realpath(run_dir)
    return (target_abs in cmdline) or (target_real in cmdline) or (os.path.basename(target_abs) in cmdline and "--run-dir" in cmdline)


def unlink_transient_secrets(run_dir: str) -> None:
    """Best-effort immediate removal of any transient `.secrets.tmp.json` file."""
    path = os.path.join(os.path.abspath(run_dir), SECRETS_TMP_FILE)
    if os.path.exists(path) or os.path.islink(path):
        try:
            os.unlink(path)
        except OSError:
            pass


def terminate_process_group(pid: Optional[int], *, grace_sec: float = 5.0) -> None:
    """Terminates an entire process group cleanly: SIGTERM -> grace_sec -> SIGKILL."""
    if not pid or pid <= 1 or pid == os.getpgrp():
        return
    try:
        pgid = os.getpgid(pid)
    except ProcessLookupError:
        return
    except PermissionError:
        pgid = pid

    use_pg = pgid == pid
    send = os.killpg if use_pg else os.kill
    target = pgid if use_pg else pid

    try:
        send(target, signal.SIGTERM)
    except ProcessLookupError:
        return
    except PermissionError:
        try:
            os.kill(pid, signal.SIGTERM)
            send = os.kill
            target = pid
        except (ProcessLookupError, PermissionError):
            return

    deadline = time.monotonic() + max(0.05, float(grace_sec))
    while time.monotonic() < deadline:
        try:
            send(target, 0)
            if not is_pid_alive(pid):
                break
        except ProcessLookupError:
            return
        except PermissionError:
            break
        time.sleep(0.05)

    try:
        send(target, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def _stderr_tail(path: str, limit: int = 1200) -> str:
    try:
        with open(path, "rb") as fh:
            size = fh.seek(0, os.SEEK_END)
            fh.seek(max(0, size - limit))
            return fh.read(limit).decode("utf-8", errors="replace").strip()
    except OSError:
        return ""


class DetachedWorkerRunner:
    """Standalone supervisor for a single detached CLI worker process."""

    def __init__(self, run_dir: str, *, secrets_fd: Optional[int] = None) -> None:
        self.run_dir = os.path.abspath(run_dir)
        self.spec_path = os.path.join(self.run_dir, SPEC_FILE)
        self.meta_path = os.path.join(self.run_dir, META_FILE)
        self.events_path = os.path.join(self.run_dir, EVENTS_FILE)
        self.inbox_path = os.path.join(self.run_dir, INBOX_FILE)
        self.result_path = os.path.join(self.run_dir, RESULT_FILE)
        self.stderr_path = os.path.join(self.run_dir, STDERR_FILE)
        self.secrets_tmp_path = os.path.join(self.run_dir, SECRETS_TMP_FILE)

        # Always consume & unlink transient secrets FIRST inside try...finally so even an invalid/missing
        # spec.json or startup exception NEVER leaves plaintext credentials on disk.
        try:
            self._secrets: List[str] = self._consume_transient_secrets(secrets_fd=secrets_fd)
        finally:
            unlink_transient_secrets(self.run_dir)

        spec = read_json_file(self.spec_path)
        if not spec:
            raise RuntimeError(f"Missing or invalid spec.json in {self.run_dir}")
        self.spec: Dict[str, Any] = spec
        self.registry = create_default_registry()
        self.agent_id = str(spec.get("agent_id") or "claude")
        self.adapter: Optional[AgentCliAdapter] = self.registry.get(self.agent_id)
        self.instance_id = str(spec.get("instance_id") or os.path.basename(self.run_dir))
        self.task_id = str(spec.get("task_id") or self.instance_id)
        self.seat_name = str(spec.get("seat_name") or spec.get("profile_id") or self.agent_id)
        self.supports_stream_stdin = bool(
            spec.get("supports_stream_stdin", self.adapter.capabilities.supports_stream_stdin if self.adapter else False)
        )
        self.supports_pretool_hook = bool(
            spec.get("supports_pretool_hook", self.adapter.capabilities.supports_pretool_hook if self.adapter else False)
        )
        self.l3_guardrails = bool(spec.get("l3_guardrails", True))
        self.session_scope = normalize_session_scope(str(spec.get("session_scope") or "owner"))
        self.protected_paths = list(spec.get("protected_paths") or [])
        self.readable_reports = "" if self.session_scope == "external_readonly" else str(spec.get("readable_reports") or "")
        self.idle_warm_sec = max(0, int(spec.get("idle_warm_sec", 300)))
        self.worker_idle_timeout_sec = max(0.05, float(spec.get("worker_idle_timeout_sec", 900)))
        self.worker_max_wall_sec = max(0.05, float(spec.get("worker_max_wall_sec", 3600)))
        self.kill_grace_sec = max(0.05, float(spec.get("kill_grace_sec", 5.0)))

        self._lock = threading.RLock()
        self._stop_ev = threading.Event()
        self._proc: Optional[subprocess.Popen] = None
        self._seq = 0
        self._inflight_turns = 1
        self._batch_completed_turns = 0
        self._batch_results: List[str] = []
        self._turn_count = int(spec.get("initial_turn_count") or 0)
        self._session_id = str(spec.get("session_id") or "")
        self._keep_open = bool(spec.get("keep_open", False))
        self._started_wall = time.time()
        self._last_output_wall = self._started_wall
        self._started_mono = awake_clock()
        self._turn_start_mono = self._started_mono
        self._last_output_mono = self._started_mono
        self._idle_since_mono = self._started_mono
        self._pending_control_ids: set[str] = set()
        self._external_waiting_permission = False
        self._permission_wait_start_mono = 0.0
        self._status = "starting"
        self._timeout_reason = ""
        self._stopped_by_control = False
        self._last_outcome: Optional[TurnOutcome] = None
        self._last_usage: Dict[str, Any] = {}
        self._l3_blocked: Optional[Tuple[str, str]] = None
        self._inbox_offset = 0

    def _consume_transient_secrets(self, *, secrets_fd: Optional[int] = None) -> List[str]:
        """Reads transient secret redaction list from inherited pipe fd or temp file and unlinks immediately."""
        secrets: List[str] = []
        if secrets_fd is not None and secrets_fd >= 0:
            try:
                with os.fdopen(secrets_fd, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                if isinstance(data, dict) and isinstance(data.get("secrets"), list):
                    secrets.extend(str(s) for s in data["secrets"] if str(s))
            except Exception:
                try:
                    os.close(secrets_fd)
                except OSError:
                    pass
        if os.path.isfile(self.secrets_tmp_path) or os.path.islink(self.secrets_tmp_path):
            try:
                data = read_json_file(self.secrets_tmp_path)
                if isinstance(data, dict) and isinstance(data.get("secrets"), list):
                    secrets.extend(str(s) for s in data["secrets"] if str(s))
            finally:
                unlink_transient_secrets(self.run_dir)
        return list(dict.fromkeys(secrets))

    def _scrub(self, text: str) -> str:
        if not self.l3_guardrails:
            return text
        return redact_secrets(text, self._secrets)

    def _scrub_obj(self, obj: Any) -> Any:
        if not self.l3_guardrails:
            return obj
        if isinstance(obj, str):
            return self._scrub(obj)
        if isinstance(obj, dict):
            return {
                (self._scrub(k) if isinstance(k, str) else k): self._scrub_obj(v)
                for k, v in obj.items()
            }
        if isinstance(obj, list):
            return [self._scrub_obj(v) for v in obj]
        if isinstance(obj, tuple):
            return [self._scrub_obj(v) for v in obj]
        return obj

    def _is_waiting_permission_locked(self) -> bool:
        return bool(self._pending_control_ids) or self._external_waiting_permission

    def _enter_permission_wait_locked(self) -> None:
        if self._permission_wait_start_mono <= 0.0:
            self._permission_wait_start_mono = awake_clock()

    def _maybe_exit_permission_wait_locked(self) -> None:
        if not self._is_waiting_permission_locked() and self._permission_wait_start_mono > 0.0:
            now = awake_clock()
            waited = max(0.0, now - self._permission_wait_start_mono)
            self._permission_wait_start_mono = 0.0
            self._started_mono += waited
            self._turn_start_mono += waited
            self._last_output_mono = now
            self._last_output_wall = time.time()

    def _write_meta(self, *, status: Optional[str] = None, consumed: Optional[bool] = None) -> None:
        now = time.time()
        with self._lock:
            if status is not None:
                self._status = status
            prev = read_json_file(self.meta_path) or {}
            child_pid = self._proc.pid if self._proc is not None else prev.get("child_pid")
            payload = {
                "instance_id": self.instance_id,
                "task_id": self.task_id,
                "pid": os.getpid(),
                "pgid": os.getpgrp(),
                "cmdline": " ".join(sys.argv),
                "run_dir": self.run_dir,
                "child_pid": child_pid,
                "child_pgid": child_pid,
                "agent_id": self.agent_id,
                "model": str(self.spec.get("model") or ""),
                "effort": str(self.spec.get("effort") or ""),
                "profile_id": str(self.spec.get("profile_id") or ""),
                "workspace": str(self.spec.get("workspace") or ""),
                "session_id": self._session_id,
                "status": self._status,
                "started_at": self._started_wall,
                "last_heartbeat_at": now,
                "last_output_at": self._last_output_wall,
                "keep_open": self._keep_open,
                "turn_count": self._turn_count,
                "waiting_permission": self._is_waiting_permission_locked(),
                "timeout_reason": self._timeout_reason,
                "consumed": bool(prev.get("consumed", False)) if consumed is None else bool(consumed),
            }
        atomic_write_json(self.meta_path, payload)

    def _append_event(self, ev: StreamEvent) -> None:
        with self._lock:
            self._seq += 1
            seq = self._seq
        row = {
            "seq": seq,
            "seat_id": ev.seat_id or self.instance_id,
            "seat_name": ev.seat_name or self.seat_name,
            "task_id": ev.task_id or self.task_id,
            "kind": ev.kind,
            "summary": self._scrub(ev.summary),
            "detail": self._scrub_obj(ev.detail or {}),
            "timestamp": ev.timestamp,
        }
        append_jsonl_line(self.events_path, row)

    def _write_child_stdin_locked(self, payload: str) -> bool:
        proc = self._proc
        if proc is None or proc.stdin is None or proc.stdin.closed or proc.poll() is not None:
            return False
        try:
            proc.stdin.write(payload)
            proc.stdin.flush()
            return True
        except (OSError, ValueError):
            return False

    def _close_child_stdin_locked(self) -> None:
        proc = self._proc
        if proc is not None and proc.stdin is not None and not proc.stdin.closed:
            try:
                proc.stdin.close()
            except Exception:
                pass

    def _handle_sigterm(self, signum: int, _frame: Any) -> None:
        with self._lock:
            self._stopped_by_control = True
            proc = self._proc
        self._stop_ev.set()
        if proc is not None:
            terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)

    def _inbox_loop(self) -> None:
        while not self._stop_ev.is_set():
            try:
                if os.path.isfile(self.inbox_path):
                    with open(self.inbox_path, "rb") as fh:
                        fh.seek(self._inbox_offset)
                        chunk = fh.read()
                        if chunk:
                            # Process only complete newline-terminated lines to avoid partial reads.
                            last_nl = chunk.rfind(b"\n")
                            if last_nl >= 0:
                                complete = chunk[: last_nl + 1]
                                self._inbox_offset += len(complete)
                                for raw_line in complete.decode("utf-8", errors="replace").splitlines():
                                    raw_line = raw_line.strip()
                                    if not raw_line:
                                        continue
                                    try:
                                        cmd = json.loads(raw_line)
                                    except ValueError:
                                        continue
                                    if isinstance(cmd, dict):
                                        self._process_inbox_command(cmd)
            except OSError:
                pass
            self._stop_ev.wait(0.03)

    def _process_inbox_command(self, cmd: Dict[str, Any]) -> None:
        ctype = str(cmd.get("type") or "").strip().lower()
        if ctype == "message":
            content = str(cmd.get("content") or "")
            if not content or not self.supports_stream_stdin:
                return
            frame = (
                self.adapter.format_stdin_message(content)
                if self.adapter is not None
                else (content + "\n")
            )
            with self._lock:
                if self._write_child_stdin_locked(frame):
                    now_mono = awake_clock()
                    if self._inflight_turns == 0:
                        self._turn_start_mono = now_mono
                    self._last_output_mono = now_mono
                    self._last_output_wall = time.time()
                    self._inflight_turns += 1
                    self._status = "running"
            self._write_meta()
        elif ctype == "control_response":
            rid = str(cmd.get("request_id") or "")
            frame = cmd.get("frame")
            with self._lock:
                if rid:
                    self._pending_control_ids.discard(rid)
                self._maybe_exit_permission_wait_locked()
                if isinstance(frame, dict):
                    self._write_child_stdin_locked(json.dumps(frame, ensure_ascii=False) + "\n")
            self._write_meta()
        elif ctype == "permission_state":
            waiting = bool(cmd.get("waiting"))
            with self._lock:
                self._external_waiting_permission = waiting
                if waiting:
                    self._enter_permission_wait_locked()
                else:
                    self._maybe_exit_permission_wait_locked()
            self._write_meta()
        elif ctype == "keep_open":
            enabled = bool(cmd.get("enabled"))
            with self._lock:
                self._keep_open = enabled
                if not enabled:
                    self._idle_since_mono = awake_clock()
                    if self._inflight_turns == 0 and self.idle_warm_sec <= 0:
                        self._close_child_stdin_locked()
            self._write_meta()
        elif ctype == "close_stdin":
            with self._lock:
                self._close_child_stdin_locked()
        elif ctype == "stop":
            with self._lock:
                self._stopped_by_control = True
                proc = self._proc
            self._stop_ev.set()
            if proc is not None:
                terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)

    def _watchdog_loop(self) -> None:
        last_hb = awake_clock()
        while not self._stop_ev.wait(0.05):
            now = awake_clock()
            kill_pid: Optional[int] = None
            timeout_reason = ""
            close_stdin = False

            with self._lock:
                proc = self._proc
                if proc is None or proc.poll() is not None:
                    break

                waiting_perm = self._is_waiting_permission_locked()
                # Wall-clock ceiling applies to total runner execution time (pausing during permission wait via _turn_start_mono if desired,
                # while total elapsed wall time also honors worker_max_wall_sec).
                wall_elapsed = now - self._started_mono
                if not waiting_perm and wall_elapsed >= self.worker_max_wall_sec:
                    timeout_reason = f"worker_max_wall_sec exceeded ({wall_elapsed:.1f}s >= {self.worker_max_wall_sec:.1f}s)"
                    self._timeout_reason = timeout_reason
                    kill_pid = proc.pid
                elif self._inflight_turns > 0:
                    # Dual-threshold: streaming idle silence timeout, strictly paused while awaiting owner permission!
                    if not waiting_perm:
                        idle_elapsed = now - self._last_output_mono
                        if idle_elapsed >= self.worker_idle_timeout_sec:
                            timeout_reason = (
                                f"worker_idle_timeout_sec exceeded ({idle_elapsed:.1f}s >= {self.worker_idle_timeout_sec:.1f}s)"
                            )
                            self._timeout_reason = timeout_reason
                            kill_pid = proc.pid
                else:
                    # Warm standby idle release (respect keep_open and pending permissions)
                    if not self._keep_open and not waiting_perm:
                        if self.idle_warm_sec <= 0 or (now - self._idle_since_mono) >= self.idle_warm_sec:
                            close_stdin = True

            if kill_pid is not None:
                self._append_event(
                    StreamEvent(
                        seat_id=self.instance_id,
                        seat_name=self.seat_name,
                        task_id=self.task_id,
                        kind="error",
                        summary=f"Watchdog timeout: {timeout_reason}",
                        detail={"timeout_reason": timeout_reason},
                    )
                )
                self._write_meta(status="timeout")
                terminate_process_group(kill_pid, grace_sec=self.kill_grace_sec)
                break

            if close_stdin:
                with self._lock:
                    self._close_child_stdin_locked()
                break

            if now - last_hb >= 1.0:
                last_hb = now
                self._write_meta()

    def _capture_stderr(self, proc: subprocess.Popen) -> threading.Thread:
        def _drain() -> None:
            assert proc.stderr is not None
            fd = os.open(self.stderr_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.chmod(self.stderr_path, 0o600)
            except OSError:
                pass
            with proc.stderr, os.fdopen(fd, "w", encoding="utf-8") as log:
                for line in proc.stderr:
                    with self._lock:
                        self._last_output_mono = awake_clock()
                        self._last_output_wall = time.time()
                    log.write(self._scrub(line))
                    log.flush()

        t = threading.Thread(target=_drain, daemon=True, name="detached-stderr")
        t.start()
        return t

    def _cleanup_paths(self) -> None:
        for p in self.spec.get("cleanup_paths") or []:
            try:
                if os.path.isdir(p) and not os.path.islink(p):
                    shutil.rmtree(p, ignore_errors=True)
                elif os.path.exists(p):
                    os.unlink(p)
            except OSError:
                pass

    def run(self) -> int:
        signal.signal(signal.SIGTERM, self._handle_sigterm)
        cmd = list(self.spec.get("cmd") or [])
        if not cmd:
            raise RuntimeError("Empty cmd in spec.json")
        cwd = str(self.spec.get("cwd") or self.spec.get("workspace") or os.getcwd())
        stdin_mode = str(self.spec.get("stdin_mode") or "pipe")
        stdin_payload = self.spec.get("stdin_payload")

        # Touch events & inbox files with 0600 before launching child
        for p in (self.events_path, self.inbox_path):
            if not os.path.exists(p):
                fd = os.open(p, os.O_WRONLY | os.O_CREAT, 0o600)
                os.close(fd)

        self._write_meta(status="starting")

        stdin_file = None
        if stdin_mode == "temp_file" and stdin_payload is not None:
            stdin_file = tempfile.TemporaryFile()
            stdin_file.write(str(stdin_payload).encode("utf-8"))
            stdin_file.seek(0)
            stdin_arg: Any = stdin_file
        elif stdin_mode == "pipe":
            stdin_arg = subprocess.PIPE
        else:
            stdin_arg = subprocess.DEVNULL

        rc = -1
        stderr_thread: Optional[threading.Thread] = None
        turn_events: List[StreamEvent] = []
        guard_enabled = self.l3_guardrails and not self.supports_pretool_hook

        try:
            proc = subprocess.Popen(
                cmd,
                cwd=cwd,
                env=dict(os.environ),
                stdin=stdin_arg,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                start_new_session=True,
            )
            if stdin_file is not None:
                stdin_file.close()
                stdin_file = None
            with self._lock:
                self._proc = proc
                self._status = "running"
                self._started_mono = awake_clock()
                self._turn_start_mono = self._started_mono
                self._last_output_mono = self._started_mono
                self._started_wall = time.time()
                self._last_output_wall = self._started_wall
            self._write_meta(status="running")

            stderr_thread = self._capture_stderr(proc)

            if stdin_mode == "pipe" and proc.stdin is not None:
                if stdin_payload is not None:
                    with self._lock:
                        self._write_child_stdin_locked(str(stdin_payload))
                if not self.supports_stream_stdin:
                    with self._lock:
                        self._close_child_stdin_locked()

            inbox_thread = threading.Thread(target=self._inbox_loop, daemon=True, name="detached-inbox")
            inbox_thread.start()
            watchdog_thread = threading.Thread(target=self._watchdog_loop, daemon=True, name="detached-watchdog")
            watchdog_thread.start()

            assert proc.stdout is not None
            stop_reading = False
            for raw_line in iter(proc.stdout.readline, ""):
                with self._lock:
                    self._last_output_mono = awake_clock()
                    self._last_output_wall = time.time()
                if self.adapter is not None:
                    parsed = self.adapter.parse_stream_line(
                        raw_line,
                        seat_id=self.instance_id,
                        seat_name=self.seat_name,
                        task_id=self.task_id,
                    )
                else:
                    stripped = raw_line.strip()
                    parsed = (
                        [
                            StreamEvent(
                                seat_id=self.instance_id,
                                seat_name=self.seat_name,
                                task_id=self.task_id,
                                kind="text",
                                summary=stripped[:180],
                                detail={"text": stripped, "raw_line": raw_line},
                            )
                        ]
                        if stripped
                        else []
                    )

                for ev in parsed:
                    detail = ev.detail or {}
                    if detail.get("session_id"):
                        with self._lock:
                            self._session_id = str(detail["session_id"])

                    # Track native stdio tool permission requests so watchdog pauses idle timeout!
                    if detail.get("control_type") == "control_request":
                        raw_ev = detail.get("raw_event") or {}
                        rid = str(raw_ev.get("request_id") or "")
                        with self._lock:
                            if rid:
                                self._pending_control_ids.add(rid)
                            self._enter_permission_wait_locked()
                        self._write_meta()
                        self._append_event(ev)
                        continue
                    if detail.get("control_type") == "control_cancel_request":
                        rid = str(detail.get("request_id") or "")
                        with self._lock:
                            if rid:
                                self._pending_control_ids.discard(rid)
                            self._maybe_exit_permission_wait_locked()
                        self._write_meta()
                        self._append_event(ev)
                        continue

                    if (guard_enabled or self.session_scope == "external_readonly") and ev.kind == "tool_use":
                        tool_name = str(detail.get("tool") or "tool")
                        tool_input = detail.get("input") or detail.get("item") or {"command": detail.get("command") or ""}
                        hit = check_tool_invocation(
                            tool_name,
                            tool_input if isinstance(tool_input, dict) else {"command": str(tool_input)},
                            protected_paths=self.protected_paths,
                            cwd=cwd,
                            readable_reports=self.readable_reports,
                            session_scope=self.session_scope,
                            read_only=(self.session_scope == "external_readonly"),
                        )
                        if hit:
                            self._l3_blocked = hit
                            self._append_event(
                                StreamEvent(
                                    seat_id=self.instance_id,
                                    seat_name=self.seat_name,
                                    task_id=self.task_id,
                                    kind="l3_blocked",
                                    summary=f"L3 guardrail blocked `{hit[0]}`: {self._scrub(hit[1])}",
                                    detail={"rule_id": hit[0], "snippet": self._scrub(hit[1])},
                                )
                            )
                            terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)
                            stop_reading = True
                            break

                    turn_events.append(ev)
                    self._append_event(ev)

                    # Persistent streaming CLI turn boundary
                    if self.supports_stream_stdin and ev.kind in ("done", "error") and "raw_event" in detail:
                        outcome = (
                            self.adapter.extract_result(turn_events)
                            if self.adapter is not None
                            else TurnOutcome(text=ev.summary, is_error=(ev.kind == "error"))
                        )
                        outcome.text = self._scrub(outcome.text)
                        outcome.error_detail = self._scrub(outcome.error_detail)
                        usage = outcome.usage or extract_usage_from_events(turn_events, fallback_text=outcome.text).to_dict()
                        outcome.usage = usage
                        turn_events = []

                        with self._lock:
                            self._pending_control_ids.clear()
                            self._maybe_exit_permission_wait_locked()
                            self._batch_completed_turns += 1
                            if outcome.text:
                                self._batch_results.append(outcome.text)
                            if outcome.queued_turn_count is not None:
                                self._inflight_turns = max(0, outcome.queued_turn_count)
                            else:
                                self._inflight_turns = max(0, self._inflight_turns - 1)
                            finished = self._inflight_turns == 0
                            completed_turns = 0
                            if finished:
                                completed_turns = max(1, self._batch_completed_turns)
                                self._batch_completed_turns = 0
                                if self._batch_results:
                                    outcome.text = "\n\n".join(self._batch_results)
                                self._batch_results = []
                                self._idle_since_mono = awake_clock()
                                if outcome.session_id:
                                    self._session_id = outcome.session_id
                                if not outcome.is_error:
                                    self._turn_count += 1
                                self._last_outcome = outcome
                                self._last_usage = usage
                                can_warm = (not outcome.is_error) and (self._keep_open or self.idle_warm_sec > 0)
                                self._status = (
                                    "warm_standby" if can_warm else ("failed" if outcome.is_error else "done")
                                )
                            else:
                                can_warm = True

                        if finished:
                            self._append_event(
                                StreamEvent(
                                    seat_id=self.instance_id,
                                    seat_name=self.seat_name,
                                    task_id=self.task_id,
                                    kind="turn_complete",
                                    summary=outcome.text[:180],
                                    detail={
                                        "outcome": outcome.to_dict(),
                                        "turn_count": self._turn_count,
                                        "completed_turns": completed_turns,
                                        "can_warm": can_warm,
                                        "status": self._status,
                                        "usage": usage,
                                    },
                                )
                            )
                            self._write_meta()
                            if not can_warm:
                                with self._lock:
                                    if self._inflight_turns == 0:
                                        self._close_child_stdin_locked()
                                        stop_reading = True
                                        break
                if stop_reading:
                    break

            try:
                rc = proc.wait(timeout=max(5.0, self.kill_grace_sec + 2.0))
            except subprocess.TimeoutExpired:
                terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)
                rc = proc.poll() if proc.poll() is not None else -1
        except Exception as exc:
            err_msg = self._scrub(str(exc))
            self._write_terminal_result(
                text=err_msg,
                error_detail=err_msg,
                is_error=True,
                exit_code=-1,
                status="failed",
                used_tool=False,
                turn_completed=False,
                usage={},
            )
            return 1
        finally:
            self._stop_ev.set()
            if stdin_file is not None:
                try:
                    stdin_file.close()
                except Exception:
                    pass
            if self._proc is not None:
                if self._proc.stdout and not self._proc.stdout.closed:
                    try:
                        self._proc.stdout.close()
                    except Exception:
                        pass
            if stderr_thread is not None:
                stderr_thread.join(timeout=2.0)
            self._cleanup_paths()

        # Finalize terminal result.json
        err_tail = self._scrub(_stderr_tail(self.stderr_path, 1200))
        if self._stopped_by_control and self._last_outcome is None:
            self._write_terminal_result(
                text="",
                error_detail="Stopped by control plane",
                is_error=True,
                exit_code=rc,
                status="stopped",
                used_tool=False,
                turn_completed=False,
                usage=self._last_usage,
            )
            return 0

        if self._l3_blocked is not None:
            rule_id, snippet = self._l3_blocked
            msg = (
                f"🛑 [L3 Guardrail Blocked: {rule_id}]\n"
                f"CLI reported a prohibited operation: `{self._scrub(snippet)}`. Execution stopped."
            )
            self._write_terminal_result(
                text=msg,
                error_detail=msg,
                is_error=True,
                exit_code=rc,
                status="failed",
                used_tool=True,
                turn_completed=False,
                usage=self._last_usage,
            )
            return 1

        if self._timeout_reason:
            msg = f"Execution timed out: {self._timeout_reason}"
            self._write_terminal_result(
                text=msg,
                error_detail=msg,
                is_error=True,
                exit_code=rc,
                status="timeout",
                used_tool=False,
                turn_completed=False,
                usage=self._last_usage,
            )
            return 1

        if self.supports_stream_stdin:
            if self._inflight_turns > 0 or self._last_outcome is None:
                detail_msg = err_tail or f"Agent exited with code {rc}"
                self._write_terminal_result(
                    text=detail_msg,
                    error_detail=detail_msg,
                    is_error=True,
                    exit_code=rc,
                    status="failed",
                    used_tool=False,
                    turn_completed=False,
                    usage=self._last_usage,
                )
                return 1
            out = self._last_outcome
            self._write_terminal_result(
                text=out.text,
                error_detail=out.error_detail,
                is_error=out.is_error,
                exit_code=rc,
                status="failed" if out.is_error else "done",
                used_tool=out.used_tool,
                turn_completed=out.turn_completed,
                usage=self._last_usage,
            )
            return 0 if not out.is_error else 1

        # Single-turn CLI aggregation
        if self.adapter is not None:
            outcome = self.adapter.extract_result(turn_events)
        else:
            texts = [str((e.detail or {}).get("text") or e.summary) for e in turn_events if e.kind == "text"]
            outcome = TurnOutcome(text="\n".join(texts), is_error=(rc != 0), turn_completed=(rc == 0))

        if rc != 0:
            outcome.is_error = True
            detail_msg = outcome.error_detail or err_tail or f"{self.agent_id} exited with code {rc}"
            outcome.error_detail = detail_msg
            if not outcome.text:
                outcome.text = detail_msg
        outcome.text = self._scrub(outcome.text)
        outcome.error_detail = self._scrub(outcome.error_detail)
        usage = outcome.usage or extract_usage_from_events(turn_events, fallback_text=outcome.text).to_dict()
        if not outcome.is_error:
            with self._lock:
                self._turn_count += 1
                if outcome.session_id:
                    self._session_id = outcome.session_id
        self._write_terminal_result(
            text=outcome.text,
            error_detail=outcome.error_detail,
            is_error=outcome.is_error,
            exit_code=rc,
            status="failed" if outcome.is_error else "done",
            used_tool=outcome.used_tool,
            turn_completed=outcome.turn_completed,
            usage=usage,
        )
        return 0 if not outcome.is_error else 1

    def _write_terminal_result(
        self,
        *,
        text: str,
        error_detail: str,
        is_error: bool,
        exit_code: int,
        status: str,
        used_tool: bool,
        turn_completed: bool,
        usage: Dict[str, Any],
    ) -> None:
        now = time.time()
        payload = {
            "instance_id": self.instance_id,
            "task_id": self.task_id,
            "agent_id": self.agent_id,
            "session_id": self._session_id,
            "text": text,
            "error_detail": error_detail,
            "is_error": bool(is_error),
            "exit_code": int(exit_code),
            "status": status,
            "turn_count": self._turn_count,
            "used_tool": bool(used_tool),
            "turn_completed": bool(turn_completed),
            "usage": dict(usage or {}),
            "timeout_reason": self._timeout_reason,
            "completed_at": now,
        }
        atomic_write_json(self.result_path, payload)
        self._write_meta(status=status)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Fulcrum detached worker runner")
    parser.add_argument("--run-dir", required=True, help="Directory holding spec.json for this worker instance")
    parser.add_argument("--secrets-fd", type=int, default=None, help="Inherited read-only pipe fd carrying redaction secrets JSON")
    args = parser.parse_args(argv)
    runner = DetachedWorkerRunner(args.run_dir, secrets_fd=args.secrets_fd)
    return runner.run()


if __name__ == "__main__":
    raise SystemExit(main())

"""Pluggable agent execution runtimes: Claude Code, OpenAI Codex CLI, and Heterogeneous Composite router."""

from __future__ import annotations

import abc
import collections
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from fulcrum.config import (
    DEFAULT_PERMISSION_MODE,
    AgentSeatConfig,
    FulcrumConfig,
    detect_claude_binary,
    detect_codex_binary,
    normalize_agent_id,
)
from fulcrum.core.cli_adapters import (
    AgentCliAdapter,
    AgentCliRegistry,
    ClaudeCodeAdapter,
    CodexAdapter,
    LaunchSpec,
    TurnOutcome,
    create_default_registry,
)
from fulcrum.core.detached_runner import (
    CURSOR_FILE,
    EVENTS_FILE,
    INBOX_FILE,
    META_FILE,
    RESULT_FILE,
    SECRETS_TMP_FILE,
    SPEC_FILE,
    append_jsonl_line,
    atomic_write_json,
    is_detached_runner_alive,
    is_pid_alive,
    read_json_file,
    terminate_process_group,
    unlink_transient_secrets,
)
from fulcrum.core.gateway import GatewayManager, is_gateway_failover_error
from fulcrum.core.guardrails import (
    check_tool_invocation,
    collect_protected_paths,
    collect_runtime_secrets,
    normalize_permission_mode,
    normalize_session_scope,
    redact_secrets,
)
from fulcrum.core.observer import read_safe_stderr_tail
from fulcrum.core.types import SessionRecord, StreamEvent, new_id
from fulcrum.core.waterline import estimate_tokens, extract_usage_from_event


@contextmanager
def stream_transcript(path, limit=4 * 1024 * 1024):
    """Keep the two most recent diagnostic segments for a session."""
    log = open(path, "ab")
    size = log.tell()

    def append(line):
        nonlocal log, size
        data = line.encode("utf-8")
        if len(data) > limit:
            data = (json.dumps({"type": "oversized_event", "bytes": len(data)}) + "\n").encode()
        if size and size + len(data) > limit:
            log.close()
            os.replace(path, path + ".1")
            log = open(path, "ab")
            size = 0
        log.write(data)
        size += len(data)

    try:
        yield append
    finally:
        log.close()


def capture_stderr(proc, path, scrub):
    def drain():
        with proc.stderr, open(path, "w", encoding="utf-8") as log:
            for line in proc.stderr:
                log.write(scrub(line))
                log.flush()
    thread = threading.Thread(target=drain, daemon=True)
    thread.start()
    return thread


def stderr_tail(path: str, limit: int) -> str:
    try:
        with open(path, "rb") as log:
            size = log.seek(0, os.SEEK_END)
            log.seek(max(0, size - limit))
            return log.read(limit).decode("utf-8", errors="replace").strip()
    except OSError:
        return ""


def awake_clock() -> float:
    """Monotonic clock that pauses during macOS sleep (prevents false sleep-wake timeouts)."""
    if hasattr(time, "CLOCK_UPTIME_RAW") and hasattr(time, "clock_gettime"):
        return time.clock_gettime(time.CLOCK_UPTIME_RAW)
    return time.monotonic()


def kill_process_group(pid: Optional[int]) -> None:
    # All managed CLIs use start_new_session=True. Their process group survives the leader.
    if not pid or pid <= 1 or pid == os.getpgrp():
        return
    send = os.killpg
    try:
        send(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    except PermissionError:
        # Darwin can report EPERM for a group whose last accessible member already exited.
        try:
            if os.getpgid(pid) != pid:
                return
            send = os.kill
            send(pid, signal.SIGTERM)
        except ProcessLookupError:
            return

    deadline = time.monotonic() + 0.25
    try:
        while time.monotonic() < deadline:
            send(pid, 0)
            time.sleep(0.025)
        send(pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def claude_session_jsonl_path(run_dir: str, session_id: str) -> str:
    if not session_id:
        return ""
    slug = re.sub(r"[^a-zA-Z0-9]", "-", os.path.abspath(run_dir))
    return os.path.expanduser(f"~/.claude/projects/{slug}/{session_id}.jsonl")


def claude_session_size_mb(run_dir: str, session_id: str) -> float:
    p = claude_session_jsonl_path(run_dir, session_id)
    if p and os.path.exists(p):
        try:
            return os.path.getsize(p) / (1024.0 * 1024.0)
        except OSError:
            pass
    return 0.0


def effective_permission_mode(config: FulcrumConfig, seat: AgentSeatConfig) -> str:
    return normalize_permission_mode(seat.permission_mode or str(config.runtime.get("permission_mode") or DEFAULT_PERMISSION_MODE))


def resolve_exec_mode(
    exec_mode: str = "",
    permission_mode: str = "",
    session_scope: str = "owner",
) -> str:
    """Classifies a worker task into `read` vs `write` for Layer 3 tiered concurrency gating."""
    if normalize_session_scope(session_scope) == "external_readonly":
        return "read"
    raw = str(exec_mode or "").strip().lower()
    if raw in ("read", "readonly", "read_only"):
        return "read"
    if raw == "write":
        return "write"
    if permission_mode and normalize_permission_mode(permission_mode) == "read_only":
        return "read"
    return "write"


def effective_runtime_provider(config: FulcrumConfig, seat: AgentSeatConfig) -> str:
    p = (seat.runtime_provider or str(config.runtime.get("provider") or "claude-code")).strip().lower()
    if p in ("claude", "claude-code", ""):
        return "claude-code"
    if p in ("codex", "openai-codex"):
        return "codex"
    return normalize_agent_id(p)


_DEFAULT_CLAUDE_ADAPTER = ClaudeCodeAdapter()
_DEFAULT_CODEX_ADAPTER = CodexAdapter()


def build_claude_permission_flags(permission_mode: str) -> List[str]:
    return _DEFAULT_CLAUDE_ADAPTER.permission_flags(permission_mode)


def build_codex_permission_flags(permission_mode: str) -> List[str]:
    return _DEFAULT_CODEX_ADAPTER.permission_flags(permission_mode)


class BaseAgentRuntime(abc.ABC):
    """Pluggable interface for executing local or remote coding CLI runtimes."""

    @abc.abstractmethod
    def submit(
        self,
        *,
        seat: AgentSeatConfig,
        session: SessionRecord,
        prompt: str,
        system_prompt: str,
        work_dir: str,
        on_event: Callable[[StreamEvent], None],
        on_complete: Callable[[SessionRecord, str, bool], None],
    ) -> str:
        """Submits a prompt into a seat session; returns mode (`spawn`|`resume`|`warm_wakeup`|`live_inject`|`queued`)."""

    @abc.abstractmethod
    def stop_seat(self, seat_id: str) -> bool:
        """Immediately aborts any active or warm-standby process for `seat_id`."""

    @abc.abstractmethod
    def is_seat_busy(self, seat_id: str) -> bool:
        """Returns True if `seat_id` is currently executing a turn (not merely warm-standby)."""

    @abc.abstractmethod
    def is_seat_warm(self, seat_id: str) -> bool:
        """Returns True if `seat_id` has a live idle warm-standby process ready for <100ms wakeup."""

    @abc.abstractmethod
    def shutdown(self) -> None:
        """Gracefully terminates all managed subprocesses."""


class _LiveHandle:
    """In-memory handle for a single running or 5-min warm-standby Claude Code subprocess."""

    def __init__(self, seat: AgentSeatConfig, session: SessionRecord, run_dir: str, gw_slot: str) -> None:
        self.seat = seat
        self.session = session
        self.run_dir = run_dir
        self.gw_slot = gw_slot
        self.settings_dir = None
        self.permission_mode = ""
        self.proc: Optional[subprocess.Popen] = None
        self.lock = threading.RLock()
        self.pending_permissions: Dict[str, str] = {}
        self.permission_wait_start = 0.0
        self.inflight_turns = 0
        self.idle_since = awake_clock()
        self.batch_start = awake_clock()
        now_wall = time.time()
        self.started_wall = now_wall
        self.last_output_wall = now_wall
        self.last_thinking_emit_mono = 0.0
        self.current_tool = ""
        self.tool_calls_count = 0
        self.done_ev = threading.Event()
        self.aborted = False
        self.last_user_prompt = ""
        self.last_assistant_msg_id = ""
        self.failover_retried = False
        self.system_prompt = ""
        self.work_dir = ""
        self.extra_dirs: List[str] = []
        self.writable_extra_dirs: List[str] = []
        self.on_event: Optional[Callable[[StreamEvent], None]] = None
        self.on_complete: Optional[Callable[[SessionRecord, str, bool], None]] = None

    def finish_permission(self, request_id):
        decision = self.pending_permissions.pop(request_id, None)
        if decision and not self.pending_permissions:
            self.batch_start += awake_clock() - self.permission_wait_start
        return decision


class ClaudeCodeRuntime(BaseAgentRuntime):
    """
    Production stream-json runtime for Claude Code CLI featuring:
    - Live stdin injection (`live_inject`) for same-session follow-ups;
    - 5-minute warm standby (`warm_standby`) aligned with Prompt Cache TTL for <100ms followups;
    - Configurable permission modes (`safe` | `read_only` | `full_auto`) + live L3 command interception;
    - `queued_turn_count` alignment & transparent N-Gateway failover + secret redaction.
    """

    def __init__(
        self,
        config: FulcrumConfig,
        gateway_manager: GatewayManager,
        adapter: Optional[ClaudeCodeAdapter] = None,
    ) -> None:
        self.config = config
        self.gateway = gateway_manager
        self.adapter: ClaudeCodeAdapter = adapter or ClaudeCodeAdapter()
        self.tool_permissions = None
        self._handles: Dict[str, _LiveHandle] = {}
        self._lock = threading.RLock()

    def _matching_handles_locked(self, key: str) -> List[Tuple[str, _LiveHandle]]:
        if key in self._handles:
            return [(key, self._handles[key])]
        return [
            (k, h)
            for k, h in self._handles.items()
            if h.seat.id == key or h.session.task_id == key or (h.session.instance_id and h.session.instance_id == key)
        ]

    def send_live(self, key: str, content: str, *, sender: str = "owner") -> Tuple[bool, str, str]:
        """0-Token hot injection directly into an active Claude Code stream-json stdin pipe."""
        text = str(content or "").strip()
        if not text:
            return False, "", "empty_instruction"
        with self._lock:
            matches = self._matching_handles_locked(key)
        payload = f"[Owner live injection ({sender})]:\n{text}"
        for _, h in matches:
            with h.lock:
                if (
                    h.proc
                    and h.proc.poll() is None
                    and not h.done_ev.is_set()
                    and not h.aborted
                    and h.inflight_turns > 0
                ):
                    if self._write_stdin_unlocked(h, payload):
                        now_wall = time.time()
                        h.last_output_wall = now_wall
                        h.session.updated_at = now_wall
                        h.inflight_turns += 1
                        return True, "stream_stdin", h.session.instance_id or h.session.task_id
        return False, "", "instance_not_streaming"

    def get_live_telemetry(self, key: str) -> Optional[Dict[str, Any]]:
        """Returns live observer telemetry for a ClaudeCodeRuntime handle, if active or warm."""
        with self._lock:
            matches = self._matching_handles_locked(key)
        if not matches:
            return None
        _, h = matches[0]
        with h.lock:
            proc = h.proc
            pid = proc.pid if proc is not None else None
            alive = bool(proc is not None and proc.poll() is None)
            waiting_perm = bool(h.pending_permissions)
            pending_n = len(h.pending_permissions)
            inflight = int(h.inflight_turns)
            started_at = float(h.started_wall)
            last_output_at = float(h.last_output_wall)
            current_tool = str(h.current_tool or "")
            tool_calls = int(h.tool_calls_count)
            run_dir = h.run_dir
        return {
            "alive": alive,
            "child_pid": pid,
            "child_alive": alive if pid is not None else None,
            "inflight_turns": inflight,
            "started_at": started_at,
            "last_output_at": last_output_at,
            "last_heartbeat_at": time.time() if alive else last_output_at,
            "waiting_permission": waiting_perm,
            "pending_permissions": pending_n,
            "current_tool": current_tool,
            "tool_calls_count": tool_calls,
            "supports_live_inject": bool(alive and inflight > 0),
            "supports_stream_stdin": True,
            "run_dir": run_dir,
            "stderr_filename": "claude_stderr.log",
        }

    def is_seat_busy(self, seat_id: str) -> bool:
        with self._lock:
            handles = [h for _, h in self._matching_handles_locked(seat_id)]
        for h in handles:
            if not h.proc or h.proc.poll() is not None:
                continue
            with h.lock:
                if h.inflight_turns > 0:
                    return True
        return False

    def is_seat_warm(self, seat_id: str) -> bool:
        with self._lock:
            handles = [h for _, h in self._matching_handles_locked(seat_id)]
        for h in handles:
            if not h.proc or h.proc.poll() is not None:
                continue
            with h.lock:
                if h.inflight_turns == 0:
                    return True
        return False

    def _stop_live_handle(self, h: _LiveHandle) -> None:
        self._cancel_permissions(h)
        proc: Optional[subprocess.Popen] = None
        with h.lock:
            h.aborted = True
            h.done_ev.set()
            proc = h.proc
        if proc:
            kill_process_group(proc.pid)

    def stop_seat(self, seat_id: str) -> bool:
        with self._lock:
            matches = self._matching_handles_locked(seat_id)
            popped = [self._handles.pop(k, None) for k, _ in matches]
        stopped = False
        for h in popped:
            if not h:
                continue
            stopped = True
            self._stop_live_handle(h)
        return stopped

    def set_keep_open(self, key: str, enabled: bool) -> bool:
        with self._lock:
            handles = [h for _, h in self._matching_handles_locked(key)]
        updated = False
        idle_warm_sec = int(self.config.runtime.get("idle_warm_sec", 300))
        for h in handles:
            with h.lock:
                h.session.keep_open = bool(enabled)
                if not enabled:
                    h.idle_since = awake_clock()
                    if h.inflight_turns == 0 and idle_warm_sec <= 0:
                        self._close_stdin_unlocked(h)
                updated = True
        return updated

    def shutdown(self) -> None:
        with self._lock:
            seat_ids = list(self._handles.keys())
        for sid in seat_ids:
            self.stop_seat(sid)

    def submit(
        self,
        *,
        seat: AgentSeatConfig,
        session: SessionRecord,
        prompt: str,
        system_prompt: str,
        work_dir: str,
        on_event: Callable[[StreamEvent], None],
        on_complete: Callable[[SessionRecord, str, bool], None],
        extra_dirs: Optional[List[str]] = None,
        writable_extra_dirs: Optional[List[str]] = None,
    ) -> str:
        slot = session.execution_slot
        req_extra_dirs = list(extra_dirs or [])
        req_writable_dirs = list(writable_extra_dirs or [])
        handles_to_stop: List[_LiveHandle] = []
        reused_mode = ""
        with self._lock:
            if session.source_adapter == "kernel" and seat.is_chief and slot not in self._handles:
                planners = [h for h in self._handles.values() if h.session.source_adapter == "kernel" and h.seat.is_chief]
                idle = [h for h in planners if h.session.status == "warm_standby" and not h.inflight_turns]
                if len(planners) >= 4 and idle:
                    victim_slot = min(idle, key=lambda h: h.idle_since).session.execution_slot
                    victim = self._handles.pop(victim_slot, None)
                    if victim:
                        handles_to_stop.append(victim)
            existing = self._handles.get(slot)
            existing_key = slot
            if existing is None and session.conversational:
                # Reuse warm process for the same conversation task_id even if instance_id rotated
                for k, h in list(self._handles.items()):
                    if h.session.task_id == session.task_id and h.session.session_id == session.session_id:
                        existing = h
                        existing_key = k
                        break
            if existing and existing.proc and existing.proc.poll() is None:
                if (existing.session.task_id == session.task_id and existing.session.session_id == session.session_id
                        and existing.work_dir == work_dir and existing.system_prompt == system_prompt
                        and existing.extra_dirs == req_extra_dirs
                        and existing.writable_extra_dirs == req_writable_dirs):
                    with existing.lock:
                        was_idle = existing.inflight_turns == 0
                        if was_idle:
                            existing.batch_start = awake_clock()
                            now_wall = time.time()
                            existing.started_wall = now_wall
                            existing.last_output_wall = now_wall
                            existing.current_tool = ""
                            payload_txt = prompt
                            mode = "warm_wakeup"
                        else:
                            existing.last_output_wall = time.time()
                            payload_txt = f"[Live follow-up injected during active turn]:\n{prompt}"
                            mode = "live_inject"
                        if not existing.done_ev.is_set() and self._write_stdin_unlocked(existing, payload_txt):
                            existing.session = session
                            if existing_key != slot:
                                self._handles[slot] = self._handles.pop(existing_key)
                            existing.on_event = on_event
                            existing.on_complete = on_complete
                            existing.last_user_prompt = prompt
                            existing.inflight_turns += 1
                            reused_mode = mode
                if not reused_mode:
                    popped = self._handles.pop(existing_key, None)
                    if popped:
                        handles_to_stop.append(popped)

        for h in handles_to_stop:
            self._stop_live_handle(h)
        if reused_mode:
            return reused_mode

        run_dir = os.path.join(self.config.tasks_dir, session.task_id)
        os.makedirs(run_dir, mode=0o700, exist_ok=True)
        has_prev = session.initialized or os.path.exists(claude_session_jsonl_path(run_dir, session.session_id))
        mode = "resume" if has_prev else "spawn"
        self._launch_handle(
            seat=seat,
            session=session,
            prompt=prompt,
            system_prompt=system_prompt,
            work_dir=work_dir,
            run_dir=run_dir,
            use_resume=has_prev,
            failover_retried=False,
            on_event=on_event,
            on_complete=on_complete,
            extra_dirs=req_extra_dirs,
            writable_extra_dirs=req_writable_dirs,
        )
        return mode

    def _write_stdin_unlocked(self, h: _LiveHandle, content: str) -> bool:
        if not h.proc or not h.proc.stdin or h.proc.stdin.closed or h.proc.poll() is not None:
            return False
        line = self.adapter.format_stdin_message(content)
        try:
            h.proc.stdin.write(line)
            h.proc.stdin.flush()
        except (OSError, ValueError):
            return False
        return True

    def _launch_handle(
        self,
        *,
        seat: AgentSeatConfig,
        session: SessionRecord,
        prompt: str,
        system_prompt: str,
        work_dir: str,
        run_dir: str,
        use_resume: bool,
        failover_retried: bool,
        on_event: Callable[[StreamEvent], None],
        on_complete: Callable[[SessionRecord, str, bool], None],
        previous_handle: Optional[_LiveHandle] = None,
        extra_dirs: Optional[List[str]] = None,
        writable_extra_dirs: Optional[List[str]] = None,
    ) -> None:
        norm_scope = normalize_session_scope(getattr(session, "session_scope", "owner"))
        is_ext_ro = norm_scope == "external_readonly"
        perm_mode = "read_only" if is_ext_ro else effective_permission_mode(self.config, seat)
        # Retries and resumed turns share transcripts but each live process owns its hook/settings.
        settings_dir = tempfile.TemporaryDirectory(prefix="settings-", dir=run_dir)
        try:
            gw_slot, gw_model, settings_path, proc_env = self.gateway.materialize_runtime(
                settings_dir.name, preferred_slot=seat.gateway_id, permission_mode=perm_mode,
                readable_reports="" if is_ext_ro else (self.config.reports_dir if seat.is_chief else ""),
                session_scope=norm_scope,
            )
        except Exception:
            settings_dir.cleanup()
            raise
        session.gateway_slot = gw_slot

        if seat.is_chief and not is_ext_ro:
            os.makedirs(self.config.reports_dir, mode=0o700, exist_ok=True)
        configured_bin = str(self.config.runtime.get("claude_bin") or "claude")
        claude_bin = detect_claude_binary(configured_bin) or configured_bin
        cwd = work_dir
        if use_resume and os.path.isfile(claude_session_jsonl_path(run_dir, session.session_id)):
            cwd = run_dir
        agent_cfg = (getattr(self.config, "agents", None) or {}).get("claude")
        plan = self.adapter.build_launch(
            LaunchSpec(
                prompt=prompt,
                work_dir=work_dir,
                run_dir=run_dir,
                session_id=session.session_id,
                system_prompt=system_prompt,
                model=session.model,
                effort=session.effort,
                permission_mode=perm_mode,
                use_resume=use_resume,
                binary=claude_bin,
                extra_args=list(agent_cfg.extra_args) if agent_cfg else [],
                settings_path=settings_path,
                cwd=cwd,
                extra_dirs=(
                    ([self.config.reports_dir] if (seat.is_chief and not is_ext_ro) else [])
                    + list(extra_dirs or [])
                ),
                writable_extra_dirs=list(writable_extra_dirs or []),
                enable_permission_prompt_stdio=bool(self.tool_permissions) and not is_ext_ro,
                gateway_env=proc_env,
                gateway_slot=gw_slot,
                gateway_model=gw_model,
                task_id=session.task_id,
                seat_id=seat.id,
                seat_name=seat.name,
                config_path=self.config.config_path,
                l3_guardrails=bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro,
                readable_reports="" if is_ext_ro else (self.config.reports_dir if seat.is_chief else ""),
                session_scope=norm_scope,
            )
        )
        cmd = plan.cmd
        proc_env = plan.env
        cwd = plan.cwd

        stderr_path = os.path.join(run_dir, "claude_stderr.log")

        handle = _LiveHandle(seat, session, run_dir, gw_slot)
        handle.permission_mode = perm_mode
        handle.settings_dir = settings_dir
        handle.inflight_turns = 1
        handle.last_user_prompt = prompt
        handle.failover_retried = failover_retried
        handle.system_prompt = system_prompt
        handle.work_dir = work_dir
        handle.cwd = cwd
        handle.extra_dirs = list(extra_dirs or [])
        handle.writable_extra_dirs = list(writable_extra_dirs or [])
        handle.on_event = on_event
        handle.on_complete = on_complete

        with self._lock:
            current = self._handles.get(session.execution_slot)
            if previous_handle and current is not previous_handle:
                settings_dir.cleanup()
                return
            try:
                proc = subprocess.Popen(
                    cmd, cwd=cwd, env=proc_env,
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, bufsize=1, start_new_session=True,
                )
            except OSError:
                settings_dir.cleanup()
                raise
            handle.proc = proc
            self._handles[session.execution_slot] = handle
        stderr_reader = capture_stderr(proc, stderr_path, self._scrub)

        with handle.lock:
            try:
                self._write_stdin_unlocked(handle, prompt)
            except BrokenPipeError:
                pass  # The reader delivers the startup error and releases the seat.

        threading.Thread(
            target=self._reader_loop,
            args=(handle, stderr_reader, stderr_path),
            daemon=True,
            name=f"fulcrum-reader-{seat.id}",
        ).start()
        threading.Thread(
            target=self._idle_and_watchdog_loop,
            args=(handle,),
            daemon=True,
            name=f"fulcrum-guard-{seat.id}",
        ).start()

    def _idle_and_watchdog_loop(self, h: _LiveHandle) -> None:
        idle_warm_sec = int(self.config.runtime.get("idle_warm_sec", 300))
        timeout_sec = int(self.config.runtime.get("timeout_sec", 1800))
        last_gw_check = awake_clock()

        while not h.done_ev.wait(1.0):
            if not h.proc:
                break
            if h.proc.poll() is not None:
                kill_process_group(h.proc.pid)  # Children may still hold the output pipe.
                break
            now = awake_clock()
            with h.lock:
                if h.inflight_turns > 0:
                    if not h.pending_permissions and now - h.batch_start > timeout_sec:
                        h.done_ev.set()
                        kill_process_group(h.proc.pid)
                        break
                    continue
                if h.session.keep_open is not True and (idle_warm_sec <= 0 or now - h.idle_since >= idle_warm_sec):
                    self._close_stdin_unlocked(h)
                    break
            if now - last_gw_check >= 5.0 and not h.seat.gateway_id:
                last_gw_check = now
                try:
                    desired = ""
                    if h.gw_slot or "claude-code" not in self.config.native_providers:
                        desired, _, _ = self.gateway.select_active(allow_probe=False, provider="claude-code")
                except ValueError:
                    desired = None
                with h.lock:
                    if not h.inflight_turns and desired != h.gw_slot:
                        self._close_stdin_unlocked(h)
                        break

    @staticmethod
    def _close_stdin_unlocked(h: _LiveHandle) -> None:
        h.done_ev.set()
        if h.proc and h.proc.stdin and not h.proc.stdin.closed:
            try:
                h.proc.stdin.close()
            except Exception:
                pass

    def _scrub(self, text: str) -> str:
        if not self.config.runtime.get("l3_guardrails", True):
            return text
        return redact_secrets(text, collect_runtime_secrets(self.config))

    def _permission_request(self, h, event):
        req = event.get("request") or {}
        rid = event.get("request_id")
        if not isinstance(rid, str) or not isinstance(req, dict):
            return
        inputs = req.get("input")
        tool = req.get("tool_name")
        did = new_id("tool")
        with h.lock:
            if rid in h.pending_permissions:
                return
            if not h.pending_permissions:
                h.permission_wait_start = awake_clock()
            h.pending_permissions[rid] = did

        def respond(allow, message="负责人拒绝了这一次工具调用。"):
            with h.lock:
                if h.finish_permission(rid) != did:
                    return False
                if h.aborted or h.done_ev.is_set() or not h.proc or h.proc.poll() is not None:
                    return False
                answer = {"behavior": "allow", "updatedInput": inputs} if allow else {"behavior": "deny", "message": message}
                frame = {"type": "control_response", "response": {"subtype": "success",
                         "request_id": rid, "response": answer}}
                try:
                    h.proc.stdin.write(json.dumps(frame, ensure_ascii=False) + "\n")
                    h.proc.stdin.flush()
                    return True
                except (OSError, ValueError):
                    return False

        if (req.get("subtype") != "can_use_tool" or not isinstance(inputs, dict) or not isinstance(tool, str)
                or not self.tool_permissions or h.permission_mode not in ("safe", "managed")):
            respond(False, "当前席位不支持此工具请求。")
            return
        h_scope = normalize_session_scope(getattr(h.session, "session_scope", "owner"))
        is_ext_ro = h_scope == "external_readonly"
        if self.config.runtime.get("l3_guardrails", True) or is_ext_ro:
            hit = check_tool_invocation(
                tool, inputs, collect_protected_paths(self.config), cwd=h.cwd,
                readable_reports="" if is_ext_ro else (self.config.reports_dir if h.seat.is_chief else ""),
                session_scope=h_scope, read_only=is_ext_ro,
            )
            if hit:
                respond(False, f"L3 guardrail blocked: {hit[0]}")
                return
        self.tool_permissions.request(did, h.session, h.cwd, tool, inputs, respond)

    def _cancel_permissions(self, h, request_id=None):
        if not isinstance(getattr(h, "pending_permissions", None), dict):
            return
        with h.lock:
            keys = list(h.pending_permissions) if request_id is None else [request_id]
            expired = [h.finish_permission(k) for k in keys if k in h.pending_permissions]
        for did in expired:
            if self.tool_permissions:
                self.tool_permissions.expire(did)

    def _reader_loop(self, h: _LiveHandle, stderr_reader: threading.Thread, stderr_path: str) -> None:
        try:
            self._read_handle(h, stderr_reader, stderr_path)
        except Exception as exc:
            if not h.aborted and h.inflight_turns and h.on_complete:
                h.session.status = "failed"
                h.on_complete(h.session, self._scrub(f"Claude stream failed: {exc}"), True)
        finally:
            with self._lock:
                if self._handles.get(h.session.execution_slot) is h:
                    self._handles.pop(h.session.execution_slot, None)
                else:
                    for k, v in list(self._handles.items()):
                        if v is h:
                            self._handles.pop(k, None)

    def _read_handle(self, h: _LiveHandle, stderr_reader: threading.Thread, stderr_path: str) -> None:
        transcript_path = os.path.join(h.run_dir, "stream.jsonl")
        batch_results: List[str] = []
        batch_texts: List[str] = []
        last_turn_usage = None
        pending_tools = {}
        needs_failover = False
        failover_reason = ""
        interrupted_mid_turn = False
        stream_error = ""
        needs_overflow_heal = False
        h_scope = normalize_session_scope(getattr(h.session, "session_scope", "owner"))
        is_ext_ro = h_scope == "external_readonly"
        guard_enabled = bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro
        protected_paths = collect_protected_paths(self.config) if guard_enabled else []

        try:
            assert h.proc is not None and h.proc.stdout is not None
            with stream_transcript(transcript_path) as append_transcript:
                for raw_line in iter(h.proc.stdout.readline, ""):
                    append_transcript(self._scrub(raw_line))
                    line = raw_line.strip()
                    if not line.startswith("{"):
                        continue
                    try:
                        ev = json.loads(line)
                    except ValueError:
                        continue

                    etype = ev.get("type")
                    if etype == "system":
                        subtype = str(ev.get("subtype") or "")
                        if subtype == "init":
                            model_lbl = str(ev.get("model") or "default")
                            self._emit(h, "system", f"CLI 就绪 · 模型 {model_lbl}", {"subtype": "init", "model": model_lbl})
                        elif subtype == "thinking_tokens":
                            now_m = awake_clock()
                            now_w = time.time()
                            should_emit = False
                            with h.lock:
                                h.last_output_wall = now_w
                                if not h.current_tool:
                                    h.current_tool = "🧠 模型推理思考中…"
                                if now_m - h.last_thinking_emit_mono >= 3.0:
                                    h.last_thinking_emit_mono = now_m
                                    should_emit = True
                            if should_emit:
                                self._emit(h, "thinking", "模型正在推理思考中…", {"subtype": "thinking_tokens"})
                    elif etype == "control_request":
                        self._permission_request(h, ev)
                    elif etype == "control_cancel_request" and isinstance(ev.get("request_id"), str):
                        self._cancel_permissions(h, ev["request_id"])
                    elif etype == "assistant":
                        ev_usage = extract_usage_from_event(ev)
                        if ev_usage is not None and ev_usage.ctx_tokens > 0:
                            last_turn_usage = ev_usage
                        msg_obj = ev.get("message") or {}
                        if msg_obj.get("id"):
                            h.last_assistant_msg_id = str(msg_obj["id"])
                        for blk in msg_obj.get("content") or []:
                            if not isinstance(blk, dict):
                                continue
                            btype = blk.get("type")
                            if btype == "tool_use":
                                interrupted_mid_turn = True
                                tname = str(blk.get("name") or "tool")
                                inp = blk.get("input") if isinstance(blk.get("input"), dict) else {}
                                cmd_str = str(inp.get("command") or "")
                                if guard_enabled:
                                    hit = check_tool_invocation(
                                        tname, inp, protected_paths, cwd=h.cwd,
                                        readable_reports="" if is_ext_ro else (self.config.reports_dir if h.seat.is_chief else ""),
                                        session_scope=h_scope, read_only=is_ext_ro,
                                        readonly_dirs=h.extra_dirs,
                                    )
                                    if hit:
                                        # This stream contains the proposed call. Claude's synchronous
                                        # PreToolUse hook handles denial and returns feedback to the model.
                                        self._emit(h, "l3_match", f"PreToolUse policy: {hit[0]}",
                                                   {"rule_id": hit[0], "snippet": self._scrub(hit[1])})
                                        continue
                                if blk.get("id"):
                                    pending_tools[blk["id"]] = {"tool": tname, "command": self._scrub(cmd_str)}
                                desc = inp.get("description") or cmd_str or inp.get("file_path") or inp.get("path") or ""
                                summary = f"{tname}: {' '.join(str(desc).split())[:80]}" if desc else f"Calling {tname}"
                                tool_detail: Dict[str, Any] = {"tool": tname}
                                if cmd_str:
                                    tool_detail["command"] = self._scrub(cmd_str)[:400]
                                fpath = str(inp.get("file_path") or inp.get("path") or "")
                                if fpath:
                                    tool_detail["file_path"] = self._scrub(fpath)[:300]
                                pat = str(inp.get("pattern") or "")
                                if pat:
                                    tool_detail["pattern"] = self._scrub(pat)[:200]
                                self._emit(h, "tool_use", self._scrub(summary), tool_detail)
                            elif btype == "thinking" and blk.get("thinking"):
                                think_txt = self._scrub(str(blk["thinking"]).strip())
                                if think_txt:
                                    self._emit(h, "thinking", think_txt[:180], {"thinking": think_txt[:1200]})
                            elif btype == "text" and blk.get("text"):
                                txt = self._scrub(str(blk["text"]).strip())
                                batch_texts.append(txt)
                                self._emit(h, "text", txt[:180], {"text": txt[:1200]})
                    elif etype == "user":
                        for block in (ev.get("message") or {}).get("content", []):
                            if not isinstance(block, dict) or block.get("type") != "tool_result":
                                continue
                            tool = pending_tools.pop(block.get("tool_use_id"), None)
                            if tool:
                                raw_content = block.get("content")
                                out_preview = ""
                                if isinstance(raw_content, str):
                                    out_preview = self._scrub(raw_content.strip())[:400]
                                elif isinstance(raw_content, list):
                                    parts = [str(c.get("text") or "") for c in raw_content if isinstance(c, dict) and c.get("text")]
                                    out_preview = self._scrub("\n".join(parts).strip())[:400]
                                res_detail = dict(tool, success=not bool(block.get("is_error")))
                                if out_preview:
                                    res_detail["output_preview"] = out_preview
                                self._emit(h, "tool_result", (tool["command"] or tool["tool"])[:180], res_detail)
                    elif etype == "result":
                        self._cancel_permissions(h)
                        res_usage = extract_usage_from_event(ev)
                        if res_usage is not None and res_usage.ctx_tokens > 0:
                            last_turn_usage = res_usage
                        r_txt = self._scrub(str(ev.get("result") or "").strip())
                        low = r_txt.lower()
                        aid = h.last_assistant_msg_id
                        h.last_assistant_msg_id = ""

                        if h.session.initialized and ev.get("is_error") and any(
                            k in low for k in ("prompt is too long", "context_length_exceeded", "too many tokens")
                        ):
                            needs_overflow_heal = True
                            h.done_ev.set()
                            break

                        if not h.failover_retried:
                            is_gw, rsn = is_gateway_failover_error(ev, "", assistant_msg_id=aid)
                            if is_gw and not h.gw_slot:
                                ev["is_error"] = True
                            elif is_gw:
                                needs_failover = True
                                failover_reason = rsn
                                interrupted_mid_turn = interrupted_mid_turn or int(ev.get("num_turns") or 1) > 1
                                h.done_ev.set()
                                break

                        if r_txt:
                            batch_results.append(r_txt)

                        with h.lock:
                            if "queued_turn_count" in ev and ev.get("queued_turn_count") is not None:
                                h.inflight_turns = max(0, int(ev.get("queued_turn_count") or 0))
                            else:
                                h.inflight_turns = max(0, h.inflight_turns - 1)
                            finished = h.inflight_turns == 0
                            if finished:
                                h.idle_since = awake_clock()

                        if finished:
                            final_text = "\n\n".join(batch_results) if batch_results else (batch_texts[-1] if batch_texts else "")
                            is_err = bool(ev.get("is_error"))
                            h.session.initialized = True
                            if not is_err:
                                h.session.turn_count += 1
                                if last_turn_usage is not None and last_turn_usage.ctx_tokens > 0:
                                    h.session.ctx_tokens = int(last_turn_usage.ctx_tokens)
                                else:
                                    h.session.ctx_tokens += estimate_tokens((h.last_user_prompt or "") + "\n" + final_text)
                            last_turn_usage = None
                            h.failover_retried = False
                            batch_results = []
                            batch_texts = []
                            interrupted_mid_turn = False

                            max_mb = float(self.config.runtime.get("max_session_mb", 4.0))
                            max_turns = int(self.config.runtime.get("max_turns", 35))
                            can_warm = (
                                (
                                    h.session.keep_open
                                    or h.session.conversational
                                    or (h.seat.is_chief and h.session.source_adapter == "kernel")
                                )
                                and not is_err
                                and (h.session.keep_open or int(self.config.runtime.get("idle_warm_sec", 300)) > 0)
                                and claude_session_size_mb(h.cwd, h.session.session_id) < max_mb
                                and h.session.turn_count < max_turns
                            )
                            h.session.status = "warm_standby" if can_warm else ("failed" if is_err else "done")
                            if h.on_complete:
                                h.on_complete(h.session, final_text, is_err)
                            if not can_warm:
                                with h.lock:
                                    if h.inflight_turns == 0:
                                        self._close_stdin_unlocked(h)
                                        break
        except (TypeError, ValueError, AttributeError, UnicodeError) as exc:
            stream_error = self._scrub(f"Claude stream failed: {exc}")
            kill_process_group(h.proc.pid)
        finally:
            h.done_ev.set()
            self._cancel_permissions(h)
            if h.proc:
                with h.lock:
                    if h.proc.stdin and not h.proc.stdin.closed:
                        try:
                            h.proc.stdin.close()
                        except Exception:
                            pass
                try:
                    h.proc.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    kill_process_group(h.proc.pid)
                if h.proc.stdout and not h.proc.stdout.closed:
                    try:
                        h.proc.stdout.close()
                    except Exception:
                        pass
            try:
                stderr_reader.join(timeout=2)
            except Exception:
                pass
            h.settings_dir.cleanup()

        if h.aborted:
            return

        with h.lock:
            has_undelivered_turn = h.inflight_turns > 0

        if h.gw_slot and has_undelivered_turn and not (stream_error or needs_failover or needs_overflow_heal or h.failover_retried):
            rc = h.proc.returncode if h.proc else -1
            if rc not in (0, None):
                err_tail = stderr_tail(stderr_path, 1500)
                is_gw, rsn = is_gateway_failover_error(None, err_tail, rc=rc)
                if is_gw:
                    needs_failover = True
                    failover_reason = rsn

        if needs_failover:
            next_slot, _next_prof, flipped = self.gateway.record_failure(h.gw_slot, failover_reason, provider="claude-code")
            if flipped:
                has_prev = os.path.exists(claude_session_jsonl_path(h.cwd, h.session.session_id))
                if interrupted_mid_turn and not has_prev:
                    h.session.status = "failed"
                    h.on_complete(h.session, "\n".join(batch_texts + [
                        "Gateway interrupted tool execution. Check the worktree before retrying.",
                        self._scrub(failover_reason),
                    ]), True)
                    return
                self._emit(h, "system", f"Gateway {h.gw_slot} failed ({failover_reason[:60]}); failing over to {next_slot}", {})
                retry_prompt = h.last_user_prompt
                if interrupted_mid_turn:
                    retry_prompt = (
                        "[Gateway failover recovery: the previous turn was interrupted mid-execution by a gateway "
                        "rate limit / error. Ignore that synthetic gateway error text and continue directly from "
                        "your completed tool steps.]\n\nOriginal request:\n" + retry_prompt
                    )
                self._restart_handle(h, retry_prompt, use_resume=has_prev, failover_retried=True)
                return

        if needs_overflow_heal:
            import uuid

            prev_summary = h.session.last_result_preview
            h.session.session_id = str(uuid.uuid4())
            h.session.initialized = False
            h.session.turn_count = 0
            healed_prompt = (
                (f"[Auto-rotated session summary]:\n{prev_summary}\n\n" if prev_summary else "")
                + h.last_user_prompt
            )
            self._emit(h, "system", "Context limit hit; auto-rotating to fresh session", {})
            self._restart_handle(h, healed_prompt, use_resume=False, failover_retried=h.failover_retried)
            return

        if has_undelivered_turn and h.on_complete:
            rc = h.proc.returncode if h.proc else -1
            err_tail = stream_error or self._scrub(stderr_tail(stderr_path, 800))
            if "cannot be used with root/sudo privileges" in err_tail and "skip-permissions" in err_tail:
                err_tail += "\nClaude Code 拒绝以 root 启动 full_auto。请用普通系统用户运行服务，或在设置中为 Claude 席位选择 safe。"
            parts = []
            if batch_texts:
                parts.append("[Partial progress before failure]\n" + "\n\n".join(batch_texts))
            parts.append(f"[Execution Error (exit={rc})]\n{err_tail or 'Agent subprocess exited unexpectedly without a result.'}")
            h.session.status = "failed"
            h.on_complete(h.session, "\n\n".join(parts), True)

    def _restart_handle(self, h: _LiveHandle, prompt: str, *, use_resume: bool, failover_retried: bool) -> None:
        try:
            self._launch_handle(
                seat=h.seat, session=h.session, prompt=prompt, system_prompt=h.system_prompt,
                work_dir=h.work_dir, run_dir=h.run_dir, use_resume=use_resume,
                failover_retried=failover_retried, on_event=h.on_event, on_complete=h.on_complete,
                previous_handle=h, extra_dirs=h.extra_dirs, writable_extra_dirs=h.writable_extra_dirs,
            )
        except Exception as exc:
            h.session.status = "failed"
            if h.on_complete:
                h.on_complete(h.session, self._scrub(str(exc)), True)

    @staticmethod
    def _emit(h: _LiveHandle, kind: str, summary: str, detail: Dict[str, Any]) -> None:
        now_wall = time.time()
        with h.lock:
            h.last_output_wall = now_wall
            if kind == "tool_use":
                h.current_tool = summary[:160]
                h.tool_calls_count += 1
            elif kind in ("tool_result", "done"):
                h.current_tool = ""
        if h.on_event:
            h.on_event(
                StreamEvent(
                    seat_id=h.seat.id,
                    seat_name=h.seat.name,
                    task_id=h.session.task_id,
                    kind=kind,
                    summary=summary,
                    detail=detail,
                    timestamp=now_wall,
                    instance_id=h.session.instance_id or "",
                )
            )


class CodexRuntime(BaseAgentRuntime):
    """
    Production JSONL runtime for OpenAI Codex CLI (`codex exec --json` / `codex exec resume --json`):
    - Per-seat serialized FIFO runner (zero concurrent process races or overwritten handles);
    - Strict failure semantics: ANY `turn.failed` / `error` event OR non-zero exit code ALWAYS marks `failed` & `is_error=True`,
      preserving partial progress text alongside the exact error detail;
    - Configurable OS sandbox (`safe` = `--sandbox workspace-write`, `read_only` = `--sandbox read-only`, `full_auto`);
    - Real-time L3 dangerous command interception + secret redaction + N-Gateway failover.
    """

    def __init__(
        self,
        config: FulcrumConfig,
        gateway_manager: GatewayManager,
        adapter: Optional[CodexAdapter] = None,
    ) -> None:
        self.config = config
        self.gateway = gateway_manager
        self.adapter: CodexAdapter = adapter or CodexAdapter()
        self._procs: Dict[str, subprocess.Popen] = {}
        self._active: Dict[str, bool] = {}
        self._in_turn: Dict[str, bool] = {}
        self._seat_by_slot: Dict[str, str] = {}
        self._instance_by_slot: Dict[str, str] = {}
        self._task_by_slot: Dict[str, str] = {}
        self._telemetry: Dict[str, Dict[str, Any]] = {}
        self._threads: Dict[str, threading.Thread] = {}
        self._aborted: Dict[str, bool] = {}
        self._queues: Dict[str, Deque[Tuple[Any, ...]]] = collections.defaultdict(collections.deque)
        self._last_charter: Dict[str, Tuple[str, str]] = {}
        self._lock = threading.RLock()

    def _matching_slots_locked(self, key: str) -> List[str]:
        all_slots = (
            set(self._procs.keys())
            | set(self._active.keys())
            | set(self._in_turn.keys())
            | set(self._queues.keys())
            | set(self._telemetry.keys())
        )
        if key in all_slots:
            return [key]
        return [
            s
            for s in all_slots
            if self._seat_by_slot.get(s) == key
            or self._instance_by_slot.get(s) == key
            or self._task_by_slot.get(s) == key
        ]

    def get_live_telemetry(self, key: str) -> Optional[Dict[str, Any]]:
        """Returns live observer telemetry for a CodexRuntime slot."""
        with self._lock:
            slots = self._matching_slots_locked(key)
            if not slots:
                return None
            slot = slots[0]
            t = dict(self._telemetry.get(slot) or {})
            proc = self._procs.get(slot)
            in_turn = bool(self._in_turn.get(slot))
            active = bool(self._active.get(slot))
        if not t and not active and proc is None:
            return None
        pid: Optional[int] = proc.pid if proc is not None else None
        alive: Optional[bool] = bool(proc.poll() is None) if proc is not None else None
        now = time.time()
        return {
            "alive": bool(alive) if alive is not None else active,
            "child_pid": pid,
            "child_alive": alive,
            "inflight_turns": 1 if in_turn else 0,
            "started_at": float(t.get("started_at") or now),
            "last_output_at": float(t.get("last_output_at") or t.get("started_at") or now),
            "last_heartbeat_at": now if alive else float(t.get("last_output_at") or now),
            "waiting_permission": False,
            "pending_permissions": 0,
            "current_tool": str(t.get("current_tool") or ""),
            "tool_calls_count": int(t.get("tool_calls_count") or 0),
            "supports_live_inject": False,
            "supports_stream_stdin": False,
            "run_dir": str(t.get("run_dir") or ""),
            "stderr_filename": "codex_stderr.log",
        }

    def is_seat_busy(self, seat_id: str) -> bool:
        with self._lock:
            slots = self._matching_slots_locked(seat_id)
            return any(bool(self._in_turn.get(s)) or bool(self._queues.get(s)) for s in slots)

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def stop_seat(self, seat_id: str) -> bool:
        with self._lock:
            slots = self._matching_slots_locked(seat_id)
            procs = []
            was_active = False
            for s in slots:
                self._aborted[s] = True
                if s in self._queues:
                    self._queues[s].clear()
                self._last_charter.pop(s, None)
                t_rec = self._telemetry.get(s)
                if t_rec is not None:
                    t_rec["current_tool"] = ""
                    t_rec["child_pid"] = None
                p = self._procs.pop(s, None)
                if p:
                    procs.append(p)
                was_active = was_active or bool(self._active.get(s))
        for p in procs:
            kill_process_group(p.pid)
        return bool(procs) or was_active

    def shutdown(self) -> None:
        with self._lock:
            sids = list(set(self._procs.keys()) | set(self._active.keys()))
        for sid in sids:
            self.stop_seat(sid)
        with self._lock:
            threads = list(self._threads.values())
        for thread in threads:
            thread.join(timeout=8)

    def _scrub(self, text: str) -> str:
        if not self.config.runtime.get("l3_guardrails", True):
            return text
        return redact_secrets(text, collect_runtime_secrets(self.config))

    def submit(
        self,
        *,
        seat: AgentSeatConfig,
        session: SessionRecord,
        prompt: str,
        system_prompt: str,
        work_dir: str,
        on_event: Callable[[StreamEvent], None],
        on_complete: Callable[[SessionRecord, str, bool], None],
        extra_dirs: Optional[List[str]] = None,
        writable_extra_dirs: Optional[List[str]] = None,
    ) -> str:
        run_dir = os.path.join(self.config.tasks_dir, session.task_id)
        os.makedirs(run_dir, mode=0o700, exist_ok=True)
        job = (
            seat,
            session,
            prompt,
            system_prompt,
            work_dir,
            run_dir,
            on_event,
            on_complete,
            list(extra_dirs or []),
            list(writable_extra_dirs or []),
        )
        with self._lock:
            slot = session.execution_slot
            self._seat_by_slot[slot] = seat.id
            if session.instance_id:
                self._instance_by_slot[slot] = session.instance_id
            self._task_by_slot[slot] = session.task_id
            if self._active.get(slot):
                self._queues[slot].append(job)
                return "queued"
            self._active[slot] = True
            self._in_turn[slot] = True
            self._aborted[slot] = False
            now_wall = time.time()
            self._telemetry[slot] = {
                "started_at": now_wall,
                "last_output_at": now_wall,
                "current_tool": "",
                "tool_calls_count": 0,
                "run_dir": run_dir,
                "child_pid": None,
            }

            thread = threading.Thread(target=self._drain_seat_loop, args=(slot, job),
                                      daemon=True, name=f"fulcrum-codex-{seat.id}")
            self._threads[slot] = thread
            mode = "resume" if session.initialized and session.session_id else "spawn"
            thread.start()
        return mode

    def _drain_seat_loop(self, seat_id: str, job: Tuple[Any, ...]) -> None:
        while True:
            seat, session, prompt, system_prompt, work_dir, run_dir, on_event, on_complete = job[:8]
            extra_dirs = list(job[8]) if len(job) > 8 else []
            writable_extra_dirs = list(job[9]) if len(job) > 9 else []
            try:
                with self._lock:
                    self._in_turn[seat_id] = True
                self._run_turn(
                    seat, session, prompt, system_prompt, work_dir, run_dir,
                    bool(session.initialized and session.session_id), False, on_event, on_complete,
                    extra_dirs=extra_dirs, writable_extra_dirs=writable_extra_dirs,
                )
            except Exception as exc:
                with self._lock:
                    self._in_turn.pop(seat_id, None)
                if not self._aborted.get(seat_id):
                    session.status = "failed"
                    on_complete(session, self._scrub(str(exc)), True)
            with self._lock:
                self._in_turn.pop(seat_id, None)
                if not self._queues.get(seat_id):
                    self._active.pop(seat_id, None)
                    self._aborted.pop(seat_id, None)
                    self._queues.pop(seat_id, None)
                    self._threads.pop(seat_id, None)
                    self._seat_by_slot.pop(seat_id, None)
                    self._instance_by_slot.pop(seat_id, None)
                    self._task_by_slot.pop(seat_id, None)
                    self._telemetry.pop(seat_id, None)
                    return
                self._aborted[seat_id] = False
                job = self._queues[seat_id].popleft()
                now_next = time.time()
                self._telemetry[seat_id] = {
                    "started_at": now_next,
                    "last_output_at": now_next,
                    "current_tool": "",
                    "tool_calls_count": 0,
                    "run_dir": job[5],
                    "child_pid": None,
                }

    def _run_turn(
        self,
        seat: AgentSeatConfig,
        session: SessionRecord,
        prompt: str,
        system_prompt: str,
        work_dir: str,
        run_dir: str,
        use_resume: bool,
        failover_retried: bool,
        on_event: Callable[[StreamEvent], None],
        on_complete: Callable[[SessionRecord, str, bool], None],
        *,
        extra_dirs: Optional[List[str]] = None,
        writable_extra_dirs: Optional[List[str]] = None,
    ) -> None:
        norm_scope = normalize_session_scope(getattr(session, "session_scope", "owner"))
        is_ext_ro = norm_scope == "external_readonly"
        perm_mode = "read_only" if is_ext_ro else effective_permission_mode(self.config, seat)
        gw_slot, gw_model, _settings_path, proc_env = self.gateway.materialize_runtime(
            run_dir, preferred_slot=seat.gateway_id, provider="codex", permission_mode=perm_mode, session_scope=norm_scope
        )
        session.gateway_slot = gw_slot

        configured_bin = str(self.config.runtime.get("codex_bin") or "codex")
        codex_bin = detect_codex_binary(configured_bin) or configured_bin
        # A resumed thread may predate this daemon or an edit to the seat's prompt file.
        previous = self._last_charter.pop(session.execution_slot, None)
        include_charter = (not use_resume) or (previous != (session.session_id, system_prompt))
        agent_cfg = (getattr(self.config, "agents", None) or {}).get("codex")
        plan = self.adapter.build_launch(
            LaunchSpec(
                prompt=prompt,
                work_dir=work_dir,
                run_dir=run_dir,
                session_id=session.session_id,
                system_prompt=system_prompt,
                model=session.model,
                effort=session.effort,
                permission_mode=perm_mode,
                use_resume=use_resume,
                binary=codex_bin,
                extra_args=list(agent_cfg.extra_args) if agent_cfg else [],
                extra_dirs=list(extra_dirs or []),
                writable_extra_dirs=list(writable_extra_dirs or []),
                include_charter=include_charter,
                gateway_env=proc_env,
                gateway_slot=gw_slot,
                gateway_model=gw_model,
                task_id=session.task_id,
                seat_id=seat.id,
                seat_name=seat.name,
                config_path=self.config.config_path,
                l3_guardrails=bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro,
                session_scope=norm_scope,
            )
        )
        cmd = plan.cmd
        proc_env = plan.env
        full_prompt = plan.stdin_payload or ""

        stderr_path = os.path.join(run_dir, "codex_stderr.log")
        transcript_path = os.path.join(run_dir, "stream.jsonl")
        agent_messages: List[str] = []
        last_turn_usage = None
        turn_completed = False
        used_tool = False
        had_failure_event = False
        failure_messages: List[str] = []
        l3_blocked: Optional[Tuple[str, str]] = None
        guard_enabled = bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro
        protected_paths = collect_protected_paths(self.config) if guard_enabled else []

        # A temporary stdin file avoids both argv size limits and pipe backpressure.
        with tempfile.TemporaryFile() as prompt_input:
            prompt_input.write(full_prompt.encode("utf-8"))
            prompt_input.seek(0)
            with self._lock:
                if self._aborted.get(session.execution_slot):
                    return
                proc = subprocess.Popen(
                    cmd,
                    cwd=work_dir,
                    env=proc_env,
                    stdin=prompt_input,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    bufsize=1,
                    start_new_session=True,
                )
                self._procs[session.execution_slot] = proc
                self._in_turn[session.execution_slot] = True
                now_wall = time.time()
                self._telemetry[session.execution_slot] = {
                    "started_at": now_wall,
                    "last_output_at": now_wall,
                    "current_tool": "",
                    "tool_calls_count": 0,
                    "run_dir": run_dir,
                    "child_pid": proc.pid,
                }
        stderr_reader = capture_stderr(proc, stderr_path, self._scrub)

        timed_out = threading.Event()
        def expire():
            timed_out.set()
            kill_process_group(proc.pid)
        watchdog = threading.Timer(int(self.config.runtime.get("timeout_sec", 1800)), expire)
        watchdog.daemon = True
        watchdog.start()
        rc = -1
        started_tool_keys: set[str] = set()
        try:
            assert proc.stdout is not None
            with stream_transcript(transcript_path) as append_transcript:
                for raw_line in iter(proc.stdout.readline, ""):
                    append_transcript(self._scrub(raw_line))
                    line = raw_line.strip()
                    if not line.startswith("{"):
                        continue
                    try:
                        ev = json.loads(line)
                    except ValueError:
                        continue
                    etype = str(ev.get("type") or "")
                    now_ev = time.time()
                    with self._lock:
                        t_rec = self._telemetry.get(session.execution_slot)
                        if t_rec is not None:
                            t_rec["last_output_at"] = now_ev
                    if etype == "thread.started" and ev.get("thread_id"):
                        session.session_id = str(ev["thread_id"])
                        session.initialized = True
                    elif etype == "turn.completed":
                        turn_completed = True
                        with self._lock:
                            t_rec = self._telemetry.get(session.execution_slot)
                            if t_rec is not None:
                                t_rec["current_tool"] = ""
                        ev_usage = extract_usage_from_event(ev)
                        if ev_usage is not None and ev_usage.ctx_tokens > 0:
                            last_turn_usage = ev_usage
                    elif etype in ("item.completed", "item.started"):
                        item = ev.get("item") or {}
                        itype = str(item.get("type") or "")
                        if itype == "reasoning":
                            rtxt = self._scrub(str(item.get("text") or item.get("summary") or "").strip())
                            if rtxt:
                                on_event(
                                    StreamEvent(
                                        seat_id=seat.id,
                                        seat_name=seat.name,
                                        task_id=session.task_id,
                                        kind="thinking",
                                        summary=rtxt[:180],
                                        detail={"thinking": rtxt[:1200]},
                                        timestamp=now_ev,
                                        instance_id=session.instance_id or "",
                                    )
                                )
                        elif itype == "agent_message" and item.get("text"):
                            txt = self._scrub(str(item["text"]).strip())
                            agent_messages.append(txt)
                            on_event(
                                StreamEvent(
                                    seat_id=seat.id,
                                    seat_name=seat.name,
                                    task_id=session.task_id,
                                    kind="text",
                                    summary=txt[:180],
                                    detail={"text": txt[:1200]},
                                    timestamp=now_ev,
                                    instance_id=session.instance_id or "",
                                )
                            )
                        elif itype in ("command_execution", "mcp_tool_call", "file_change"):
                            used_tool = True
                            cmd_str = str(item.get("command") or item.get("tool") or item.get("path") or itype)
                            if guard_enabled:
                                hit = check_tool_invocation(
                                    itype, item, protected_paths=protected_paths, cwd=work_dir,
                                    readable_reports="" if is_ext_ro else (self.config.reports_dir if seat.is_chief else ""),
                                    session_scope=norm_scope, read_only=is_ext_ro,
                                    readonly_dirs=extra_dirs or (),
                                )
                                if hit:
                                    l3_blocked = hit
                                    on_event(
                                        StreamEvent(
                                            seat_id=seat.id,
                                            seat_name=seat.name,
                                            task_id=session.task_id,
                                            kind="l3_blocked",
                                            summary=f"L3 guardrail blocked `{hit[0]}`: {self._scrub(hit[1])}",
                                            detail={"rule_id": hit[0], "snippet": self._scrub(hit[1])},
                                            timestamp=now_ev,
                                            instance_id=session.instance_id or "",
                                        )
                                    )
                                    kill_process_group(proc.pid)
                                    break
                            tool_sum = self._scrub(f"{itype}: {' '.join(cmd_str.split())[:80]}")
                            item_key = str(item.get("id") or f"{itype}:{cmd_str}")
                            use_det: Dict[str, Any] = {"tool": itype}
                            if item.get("command"):
                                use_det["command"] = self._scrub(str(item.get("command")))[:400]
                            if item.get("path"):
                                use_det["file_path"] = self._scrub(str(item.get("path")))[:300]
                            already_started = etype == "item.completed" and item_key in started_tool_keys
                            if etype == "item.started":
                                started_tool_keys.add(item_key)
                                with self._lock:
                                    t_rec = self._telemetry.get(session.execution_slot)
                                    if t_rec is not None:
                                        t_rec["current_tool"] = tool_sum
                                        t_rec["tool_calls_count"] = int(t_rec.get("tool_calls_count") or 0) + 1
                                on_event(
                                    StreamEvent(
                                        seat_id=seat.id,
                                        seat_name=seat.name,
                                        task_id=session.task_id,
                                        kind="tool_use",
                                        summary=tool_sum,
                                        detail=use_det,
                                        timestamp=now_ev,
                                        instance_id=session.instance_id or "",
                                    )
                                )
                            else:
                                started_tool_keys.discard(item_key)
                                with self._lock:
                                    t_rec = self._telemetry.get(session.execution_slot)
                                    if t_rec is not None:
                                        if not already_started:
                                            t_rec["tool_calls_count"] = int(t_rec.get("tool_calls_count") or 0) + 1
                                        t_rec["current_tool"] = ""
                                if not already_started:
                                    on_event(
                                        StreamEvent(
                                            seat_id=seat.id,
                                            seat_name=seat.name,
                                            task_id=session.task_id,
                                            kind="tool_use",
                                            summary=tool_sum,
                                            detail=use_det,
                                            timestamp=now_ev,
                                            instance_id=session.instance_id or "",
                                        )
                                    )
                                if itype == "command_execution":
                                    code = item.get("exit_code")
                                    try:
                                        words = shlex.split(cmd_str)
                                    except ValueError:
                                        words = []
                                    command = (words[2] if len(words) == 3 and os.path.basename(words[0]) in ("sh", "zsh", "bash")
                                               and words[1] in ("-c", "-lc") else cmd_str)
                                    out_prev = self._scrub(str(item.get("aggregated_output") or item.get("output") or "").strip())[:400]
                                    res_det: Dict[str, Any] = {
                                        "tool": itype,
                                        "command": self._scrub(command),
                                        "exit_code": code,
                                        "success": type(code) is int and code == 0,
                                    }
                                    if out_prev:
                                        res_det["output_preview"] = out_prev
                                    on_event(
                                        StreamEvent(
                                            seat.id,
                                            seat.name,
                                            session.task_id,
                                            "tool_result",
                                            self._scrub(cmd_str)[:180],
                                            res_det,
                                            now_ev,
                                            session.instance_id or "",
                                        )
                                    )
                    elif etype in ("error", "turn.failed"):
                        had_failure_event = True
                        err_obj = ev.get("error")
                        err_msg = err_obj.get("message") if isinstance(err_obj, dict) else err_obj
                        msg = str(ev.get("message") or err_msg or ev)[:400]
                        failure_messages.append(self._scrub(msg))
            try:
                rc = proc.wait(timeout=int(self.config.runtime.get("timeout_sec", 1800)))
            except subprocess.TimeoutExpired:
                kill_process_group(proc.pid)
                had_failure_event = True
                failure_messages.append("Codex execution timed out")
                rc = -1
        except Exception:
            kill_process_group(proc.pid)
            proc.wait()
            raise
        finally:
            watchdog.cancel()
            if proc.stdout and not proc.stdout.closed:
                try:
                    proc.stdout.close()
                except Exception:
                    pass
            try:
                stderr_reader.join(timeout=2)
            except Exception:
                pass
            with self._lock:
                if self._procs.get(session.execution_slot) is proc:
                    self._procs.pop(session.execution_slot, None)
                self._in_turn.pop(session.execution_slot, None)
                t_rec = self._telemetry.get(session.execution_slot)
                if t_rec is not None:
                    t_rec["current_tool"] = ""
                    t_rec["child_pid"] = None

        if timed_out.is_set():
            failure_messages.append("Codex execution timed out")
            had_failure_event = True

        if self._aborted.get(session.execution_slot):
            return

        if l3_blocked:
            rule_id, snippet = l3_blocked
            session.status = "failed"
            on_complete(
                session,
                f"🛑 [L3 Guardrail Blocked: {rule_id}]\nCLI reported a prohibited operation: `{self._scrub(snippet)}`. "
                "Execution stopped. Check for side effects and continue only with permitted steps.",
                True,
            )
            return

        if not turn_completed and not had_failure_event:
            failure_messages.append("Codex stream ended before turn.completed")
        failure_messages.append(self._scrub(stderr_tail(stderr_path, 1200)))
        err_tail = "\n".join(filter(None, failure_messages))
        is_err = rc != 0 or had_failure_event or not turn_completed

        if gw_slot and is_err and not failover_retried:
            is_gw, rsn = is_gateway_failover_error(None, err_tail, rc=rc)
            if is_gw:
                next_slot, _prof, flipped = self.gateway.record_failure(gw_slot, rsn, provider="codex")
                if flipped and (not used_tool or session.initialized):
                    on_event(
                        StreamEvent(
                            seat_id=seat.id,
                            seat_name=seat.name,
                            task_id=session.task_id,
                            kind="system",
                            summary=f"Gateway {gw_slot} failed; failing over to {next_slot}",
                        )
                    )
                    retry_prompt = prompt
                    if used_tool:
                        retry_prompt = ("The gateway interrupted this turn. Check the results of previous tool calls "
                                        "before continuing the original request. Avoid repeating completed steps.\n" + prompt)
                    self._run_turn(
                        seat, session, retry_prompt, system_prompt, work_dir, run_dir,
                        session.initialized, True, on_event, on_complete,
                        extra_dirs=extra_dirs, writable_extra_dirs=writable_extra_dirs,
                    )
                    return

        if is_err:
            session.status = "failed"
            parts: List[str] = []
            if used_tool:
                parts.append("A tool ran during this turn. Verify its effects before retrying.")
            if agent_messages:
                parts.append("[Partial progress before failure]\n" + "\n\n".join(agent_messages))
            parts.append(f"[Execution Error (exit={rc})]\n{err_tail or 'Codex exited with failure.'}")
            on_complete(session, "\n\n".join(parts), True)
            return

        session.turn_count += 1
        session.status = "done"
        self._last_charter[session.execution_slot] = (session.session_id, system_prompt)
        final_text = "\n\n".join(agent_messages) if agent_messages else "(completed with no text output)"
        if seat.is_chief and agent_messages:
            final_text = agent_messages[-1]
        if last_turn_usage is not None and last_turn_usage.ctx_tokens > 0:
            session.ctx_tokens = int(last_turn_usage.ctx_tokens)
        else:
            session.ctx_tokens += estimate_tokens(prompt + "\n" + final_text)
        on_complete(session, final_text, False)


class WorkerCapacityError(RuntimeError):
    """Raised when `WorkerPool.spawn()` exceeds `max_concurrent_workers` and no idle slot can be reclaimed."""


@dataclass
class WorkerInstance:
    """Dynamic worker instance managed by `WorkerPool` (keyed by `instance_id`)."""

    instance_id: str
    agent_id: str
    model: str = ""
    effort: str = ""
    profile_id: str = ""
    workspace: str = ""
    keep_open: bool = False
    status: str = "idle"  # starting | running | warm_standby | idle | done | stopped | failed | timeout | interrupted | released
    session_id: str = ""
    task_id: str = ""
    permission_mode: str = ""
    session_scope: str = "owner"  # owner | external_readonly
    exec_mode: str = "write"  # read | write
    system_prompt: str = ""
    gateway_slot: str = ""
    turn_count: int = 0
    ctx_tokens: int = 0
    last_result: str = ""
    last_error: str = ""
    detached: bool = False
    runner_pid: Optional[int] = None
    created_at: float = field(default_factory=time.time)
    last_active_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class _PoolHandle:
    """Internal runtime state for a single dynamic `WorkerInstance`."""

    def __init__(
        self,
        instance: WorkerInstance,
        adapter: AgentCliAdapter,
        run_dir: str,
        *,
        extra_args: Optional[List[str]] = None,
        extra_env: Optional[Dict[str, str]] = None,
        preferred_gateway: str = "",
        is_chief: bool = False,
        seat_name: str = "",
        session: Optional[SessionRecord] = None,
        extra_dirs: Optional[List[str]] = None,
        writable_extra_dirs: Optional[List[str]] = None,
    ) -> None:
        self.instance = instance
        self.adapter = adapter
        self.run_dir = run_dir
        self.extra_args = list(extra_args or [])
        self.extra_env = dict(extra_env or {})
        self.extra_dirs = list(extra_dirs or [])
        self.writable_extra_dirs = list(writable_extra_dirs or [])
        self.preferred_gateway = preferred_gateway
        self.is_chief = is_chief
        self.seat_name = seat_name or instance.profile_id or instance.agent_id
        self.session = session
        self.cwd = instance.workspace
        self.lock = threading.RLock()
        self.proc: Optional[subprocess.Popen] = None
        self.settings_dir: Optional[tempfile.TemporaryDirectory] = None
        self.events: List[StreamEvent] = []
        self.pending_permissions: Dict[str, str] = {}
        self.permission_wait_start = 0.0
        self.inflight_turns = 0
        now_mono = awake_clock()
        now_wall = time.time()
        self.idle_since = now_mono
        self.batch_start = now_mono
        self.wall_start_mono = now_mono
        self.last_output_mono = now_mono
        self.started_wall = now_wall
        self.last_output_wall = now_wall
        self.last_thinking_emit_mono = 0.0
        self.current_tool = ""
        self.tool_calls_count = 0
        self.done_ev = threading.Event()
        self.turn_done_ev = threading.Event()
        self.turn_done_ev.set()
        self.aborted = False
        self.timeout_reason = ""
        self.detached = False
        self.detached_run_dir = ""
        self.runner_pid: Optional[int] = None
        self.runner_proc: Optional[subprocess.Popen] = None
        self.events_offset = 0
        self.last_event_seq = 0
        self.handled_control_ids: set[str] = set()
        self.detached_stop_ev = threading.Event()
        self.last_turn_completed_delivered = False
        self.queue: Deque[Tuple[str, Optional[Callable[[StreamEvent], None]], Optional[Callable[[WorkerInstance, TurnOutcome], None]]]] = collections.deque()
        self.on_event: Optional[Callable[[StreamEvent], None]] = None
        self.on_complete: Optional[Callable[[WorkerInstance, TurnOutcome], None]] = None
        self.reader_thread: Optional[threading.Thread] = None

    def finish_permission(self, request_id: str) -> Optional[str]:
        decision = self.pending_permissions.pop(request_id, None)
        if decision and not self.pending_permissions and self.permission_wait_start > 0.0:
            now = awake_clock()
            waited = max(0.0, now - self.permission_wait_start)
            self.permission_wait_start = 0.0
            self.batch_start += waited
            self.wall_start_mono += waited
            self.last_output_mono = now
        return decision

    def cleanup_settings_dir(self) -> None:
        sdir = self.settings_dir
        self.settings_dir = None
        if sdir is not None:
            try:
                sdir.cleanup()
            except Exception:
                pass


_BUILTIN_DETACHED_ADAPTERS = frozenset({"claude", "codex", "gemini"})
_FULCRUM_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class WorkerPool:
    """
    Dynamic multi-CLI worker instance pool governed by `max_concurrent_workers`.

    Supports `spawn`, `send`, `read`, `wait`, `stop`, `release`, `keep_open`, `list_instances`,
    `active_count`, `reap_idle`, detached runner decoupling (`reconcile_detached_runs`),
    and dual-threshold watchdog (`worker_idle_timeout_sec` & `worker_max_wall_sec`).
    """

    def __init__(
        self,
        config: FulcrumConfig,
        gateway_manager: Optional[GatewayManager] = None,
        registry: Optional[AgentCliRegistry] = None,
        *,
        tool_permissions: Any = None,
        max_concurrent_workers: Optional[int] = None,
        max_write_workers: Optional[int] = None,
        idle_warm_sec: Optional[int] = None,
        auto_release: Optional[bool] = None,
        detached_workers: Optional[bool] = None,
        worker_idle_timeout_sec: Optional[float] = None,
        worker_max_wall_sec: Optional[float] = None,
        kill_grace_sec: float = 5.0,
        on_slot_freed: Optional[Callable[[], None]] = None,
    ) -> None:
        self.config = config
        self.gateway = gateway_manager
        self.registry = registry or create_default_registry()
        self.tool_permissions = tool_permissions
        self.on_slot_freed = on_slot_freed
        exec_cfg = getattr(config, "execution", None)
        self._max_concurrent_override = (
            max(1, int(max_concurrent_workers)) if max_concurrent_workers is not None else None
        )
        self._max_write_override = (
            max(1, int(max_write_workers)) if max_write_workers is not None else None
        )
        self.idle_warm_sec = max(
            0,
            int(
                idle_warm_sec
                if idle_warm_sec is not None
                else (exec_cfg.idle_warm_sec if exec_cfg else config.runtime.get("idle_warm_sec", 300))
            ),
        )
        self.auto_release = bool(
            auto_release if auto_release is not None else (exec_cfg.auto_release if exec_cfg else True)
        )
        self.detached_workers = bool(
            detached_workers
            if detached_workers is not None
            else (exec_cfg.detached_workers if exec_cfg else True)
        )
        self.worker_idle_timeout_sec = max(
            0.05,
            float(
                worker_idle_timeout_sec
                if worker_idle_timeout_sec is not None
                else (exec_cfg.worker_idle_timeout_sec if exec_cfg else 900)
            ),
        )
        self.worker_max_wall_sec = max(
            0.05,
            float(
                worker_max_wall_sec
                if worker_max_wall_sec is not None
                else (exec_cfg.worker_max_wall_sec if exec_cfg else config.runtime.get("timeout_sec", 3600))
            ),
        )
        self.kill_grace_sec = max(0.05, float(kill_grace_sec))
        self._handles: Dict[str, _PoolHandle] = {}
        self._lock = threading.RLock()

    def _should_use_detached(self, adapter: AgentCliAdapter) -> bool:
        return bool(self.detached_workers and adapter.id in _BUILTIN_DETACHED_ADAPTERS)

    def _notify_slot_freed(self) -> None:
        cb = self.on_slot_freed
        if callable(cb):
            try:
                cb()
            except Exception:
                pass

    def _has_external_pending_permissions(self, instance_id: str) -> bool:
        if self.tool_permissions:
            checker = getattr(self.tool_permissions, "has_pending_for_dispatch", None)
            if callable(checker) and checker(instance_id):
                return True
        return False

    def _active_count_unlocked(self) -> int:
        return sum(1 for h in self._handles.values() if self._is_handle_active_unlocked(h))

    def _active_write_count_unlocked(self) -> int:
        return sum(
            1
            for h in self._handles.values()
            if self._is_handle_active_unlocked(h) and h.instance.exec_mode != "read"
        )

    @property
    def max_concurrent_workers(self) -> int:
        if self._max_concurrent_override is not None:
            return self._max_concurrent_override
        exec_cfg = getattr(self.config, "execution", None)
        if exec_cfg is not None:
            return max(1, int(exec_cfg.max_concurrent_workers))
        return max(1, len(self.config.workers))

    @max_concurrent_workers.setter
    def max_concurrent_workers(self, value: int) -> None:
        self._max_concurrent_override = max(1, int(value))

    @property
    def max_write_workers(self) -> int:
        total = self.max_concurrent_workers
        if self._max_write_override is not None:
            return min(self._max_write_override, total)
        if self._max_concurrent_override is not None:
            return total
        exec_cfg = getattr(self.config, "execution", None)
        if exec_cfg is not None:
            return min(max(1, int(getattr(exec_cfg, "max_write_workers", total))), total)
        return total

    @max_write_workers.setter
    def max_write_workers(self, value: int) -> None:
        self._max_write_override = max(1, int(value))

    def _scrub(self, text: str) -> str:
        if not self.config.runtime.get("l3_guardrails", True):
            return text
        return redact_secrets(text, collect_runtime_secrets(self.config))

    def _is_handle_active_unlocked(self, h: _PoolHandle) -> bool:
        with h.lock:
            st = h.instance.status
            if st in ("released", "stopped"):
                return False
            if st in ("starting", "running", "warm_standby", "idle"):
                return True
            if h.inflight_turns > 0 or h.instance.keep_open or bool(h.pending_permissions):
                return True
            return False

    def active_count(self) -> int:
        with self._lock:
            return sum(1 for h in self._handles.values() if self._is_handle_active_unlocked(h))

    def active_write_count(self) -> int:
        with self._lock:
            return self._active_write_count_unlocked()

    def active_read_count(self) -> int:
        with self._lock:
            return sum(
                1
                for h in self._handles.values()
                if self._is_handle_active_unlocked(h) and h.instance.exec_mode == "read"
            )

    def get_instance(self, instance_id: str) -> Optional[WorkerInstance]:
        with self._lock:
            h = self._handles.get(instance_id)
            return h.instance if h else None

    def has_pending_permissions(self, instance_id: str) -> bool:
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            return False
        with h.lock:
            if h.pending_permissions:
                return True
        if self.tool_permissions:
            checker = getattr(self.tool_permissions, "has_pending_for_dispatch", None)
            if callable(checker) and checker(instance_id):
                return True
        return False

    def add_pending_permission(self, instance_id: str, request_id: str, decision_id: str) -> None:
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            raise KeyError(f"Unknown worker instance: {instance_id}")
        detached_inbox = ""
        with h.lock:
            if not h.pending_permissions:
                h.permission_wait_start = awake_clock()
            h.pending_permissions[request_id] = decision_id
            if h.detached and h.detached_run_dir:
                detached_inbox = os.path.join(h.detached_run_dir, INBOX_FILE)
        if detached_inbox:
            try:
                append_jsonl_line(detached_inbox, {"type": "permission_state", "waiting": True})
            except OSError:
                pass

    def clear_pending_permission(self, instance_id: str, request_id: str) -> Optional[str]:
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            return None
        detached_inbox = ""
        still_waiting = False
        with h.lock:
            res = h.finish_permission(request_id)
            if h.detached and h.detached_run_dir:
                detached_inbox = os.path.join(h.detached_run_dir, INBOX_FILE)
                still_waiting = bool(h.pending_permissions)
        if detached_inbox:
            try:
                append_jsonl_line(detached_inbox, {"type": "permission_state", "waiting": still_waiting})
            except OSError:
                pass
        return res

    def list_instances(
        self,
        *,
        include_released: bool = False,
        agent_id: str = "",
        status: str = "",
    ) -> List[WorkerInstance]:
        norm_agent = self.registry.canonical_id(agent_id) if agent_id else ""
        norm_status = (status or "").strip().lower()
        with self._lock:
            items = [h.instance for h in self._handles.values()]
        out: List[WorkerInstance] = []
        for inst in items:
            if not include_released and inst.status == "released":
                continue
            if norm_agent and inst.agent_id != norm_agent:
                continue
            if norm_status and inst.status != norm_status:
                continue
            out.append(inst)
        return out

    def _try_claim_reclaimable_handle(
        self,
        h: _PoolHandle,
        *,
        final_status: str,
        now_ts: Optional[float] = None,
        min_idle_sec: Optional[float] = None,
        allowed_statuses: Tuple[str, ...] = ("warm_standby", "idle"),
    ) -> Tuple[bool, Optional[subprocess.Popen]]:
        """
        Atomically verifies reclaim eligibility and transitions the handle to `final_status`
        under `h.lock`, returning `(claimed, proc)` so blocking termination and external
        permission callbacks always run outside `WorkerPool._lock` and `h.lock`.
        """
        if self._has_external_pending_permissions(h.instance.instance_id):
            return False, None
        with h.lock:
            st = h.instance.status
            if st not in allowed_statuses:
                return False, None
            if h.inflight_turns > 0:
                return False, None
            if h.instance.keep_open or h.pending_permissions:
                return False, None
            if min_idle_sec is not None:
                check_now = time.time() if now_ts is None else float(now_ts)
                if check_now - h.instance.last_active_at < float(min_idle_sec):
                    return False, None
            h.aborted = True
            h.queue.clear()
            h.done_ev.set()
            h.detached_stop_ev.set()
            h.inflight_turns = 0
            h.current_tool = ""
            h.instance.status = final_status
            h.instance.last_active_at = time.time()
            proc = h.proc
            h.turn_done_ev.set()
            return True, proc

    def _finalize_terminated_handle(self, h: _PoolHandle, proc: Optional[subprocess.Popen]) -> None:
        """Executes external permission expiry and process termination outside all pool/handle locks."""
        self._cancel_handle_permissions(h)
        if proc is not None and proc.poll() is None:
            terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)
        with h.lock:
            detached = h.detached
            runner_pid = h.runner_pid
            runner_proc = h.runner_proc
            detached_run_dir = h.detached_run_dir
        if detached:
            if detached_run_dir:
                unlink_transient_secrets(detached_run_dir)
                try:
                    append_jsonl_line(os.path.join(detached_run_dir, INBOX_FILE), {"type": "stop"})
                except OSError:
                    pass
            if runner_pid and (
                is_detached_runner_alive(runner_pid, detached_run_dir)
                if detached_run_dir
                else is_pid_alive(runner_pid)
            ):
                terminate_process_group(runner_pid, grace_sec=self.kill_grace_sec)
            if runner_proc is not None:
                try:
                    runner_proc.wait(timeout=2.0)
                except Exception:
                    pass
                with h.lock:
                    if h.runner_proc is runner_proc:
                        h.runner_proc = None
            if detached_run_dir:
                meta_path = os.path.join(detached_run_dir, META_FILE)
                meta = read_json_file(meta_path)
                if meta is not None:
                    meta["status"] = h.instance.status
                    meta["consumed"] = True
                    try:
                        atomic_write_json(meta_path, meta)
                    except OSError:
                        pass
        h.cleanup_settings_dir()

    def _collect_eviction_candidates_locked(self, *, exclude_id: str = "", exec_mode: str = "") -> List[_PoolHandle]:
        candidates: List[Tuple[float, _PoolHandle]] = []
        for h in self._handles.values():
            if exclude_id and h.instance.instance_id == exclude_id:
                continue
            with h.lock:
                if exec_mode and h.instance.exec_mode != exec_mode:
                    continue
                if (
                    h.instance.status in ("warm_standby", "idle")
                    and h.inflight_turns == 0
                    and not h.instance.keep_open
                    and not h.pending_permissions
                ):
                    candidates.append((h.instance.last_active_at, h))
        candidates.sort(key=lambda item: item[0])
        return [h for _, h in candidates]

    def reclaim_one_idle(self, *, exclude_id: str = "", exec_mode: str = "") -> bool:
        """Reclaims the oldest non-keep_open, permission-free idle/warm_standby slot outside `self._lock`."""
        with self._lock:
            candidates = self._collect_eviction_candidates_locked(exclude_id=exclude_id, exec_mode=exec_mode)
        final_status = "released" if self.auto_release else "done"
        for victim in candidates:
            claimed, proc = self._try_claim_reclaimable_handle(
                victim,
                final_status=final_status,
                allowed_statuses=("warm_standby", "idle"),
            )
            if claimed:
                self._finalize_terminated_handle(victim, proc)
                return True
        return False

    def spawn(
        self,
        *,
        agent_id: str = "",
        prompt: str = "",
        profile_id: str = "",
        model: str = "",
        effort: str = "",
        workspace: str = "",
        system_prompt: str = "",
        permission_mode: str = "",
        session_scope: str = "owner",
        exec_mode: str = "",
        keep_open: bool = False,
        gateway_slot: str = "",
        task_id: str = "",
        session_id: str = "",
        instance_id: str = "",
        extra_args: Optional[List[str]] = None,
        extra_env: Optional[Dict[str, str]] = None,
        is_chief: bool = False,
        seat_name: str = "",
        session: Optional[SessionRecord] = None,
        initial_turn_count: int = 0,
        extra_dirs: Optional[List[str]] = None,
        writable_extra_dirs: Optional[List[str]] = None,
        on_event: Optional[Callable[[StreamEvent], None]] = None,
        on_complete: Optional[Callable[[WorkerInstance, TurnOutcome], None]] = None,
    ) -> WorkerInstance:
        profile = (getattr(self.config, "profiles", None) or {}).get(profile_id) if profile_id else None
        exec_cfg = getattr(self.config, "execution", None)
        default_agent = exec_cfg.default_agent if exec_cfg else normalize_agent_id(
            str(self.config.runtime.get("provider") or "claude-code")
        )
        chosen_agent = agent_id or (profile.agent if profile and profile.agent else "") or default_agent or "claude"
        adapter = self.registry.require(chosen_agent)
        if not self.registry.is_enabled(adapter.id, self.config):
            raise ValueError(f"Agent CLI '{adapter.id}' is disabled in configuration")

        agent_cfg = (getattr(self.config, "agents", None) or {}).get(adapter.id)
        eff_model = model or (profile.model if profile else "") or (agent_cfg.default_model if agent_cfg else "")
        eff_effort = effort or (profile.effort if profile else "")
        norm_scope = normalize_session_scope(
            session_scope if session_scope else (getattr(session, "session_scope", "owner") if session is not None else "owner")
        )
        eff_perm = (
            "read_only"
            if norm_scope == "external_readonly"
            else normalize_permission_mode(
                permission_mode
                or (profile.permission_mode if profile else "")
                or str(self.config.runtime.get("permission_mode") or DEFAULT_PERMISSION_MODE)
            )
        )
        eff_sys_prompt = system_prompt or (profile.system_prompt if profile else "")
        eff_workspace = os.path.abspath(
            os.path.expanduser(workspace or (profile.workspace if profile and profile.workspace else "") or self.config.workspace_root)
        )
        eff_gateway = gateway_slot or (profile.gateway_id if profile else "")
        merged_args = list(agent_cfg.extra_args if agent_cfg else []) + list(extra_args or [])

        iid = instance_id or new_id("wrk")
        tid = task_id or iid
        sid = session_id or (str(uuid.uuid4()) if adapter.id == "claude" else "")
        run_dir = os.path.join(self.config.tasks_dir, tid)
        os.makedirs(run_dir, mode=0o700, exist_ok=True)
        os.makedirs(eff_workspace, mode=0o700, exist_ok=True)

        eff_exec_mode = resolve_exec_mode(exec_mode, eff_perm, norm_scope)
        now = time.time()
        instance = WorkerInstance(
            instance_id=iid,
            agent_id=adapter.id,
            model=eff_model,
            effort=eff_effort,
            profile_id=profile_id,
            workspace=eff_workspace,
            keep_open=bool(keep_open),
            status="starting" if prompt else "idle",
            session_id=sid,
            task_id=tid,
            permission_mode=eff_perm,
            session_scope=norm_scope,
            exec_mode=eff_exec_mode,
            system_prompt=eff_sys_prompt,
            gateway_slot=eff_gateway,
            turn_count=max(0, int(initial_turn_count)),
            created_at=now,
            last_active_at=now,
        )
        handle = _PoolHandle(
            instance,
            adapter,
            run_dir,
            extra_args=merged_args,
            extra_env=extra_env,
            preferred_gateway=eff_gateway,
            is_chief=is_chief,
            seat_name=seat_name or (profile.name if profile and profile.name else ""),
            session=session,
            extra_dirs=extra_dirs,
            writable_extra_dirs=writable_extra_dirs,
        )

        while True:
            with self._lock:
                prev_handle = self._handles.get(iid)
                if prev_handle is not None and self._is_handle_active_unlocked(prev_handle):
                    raise ValueError(f"Worker instance already active: {iid}")
                total_ok = self._active_count_unlocked() < self.max_concurrent_workers
                write_ok = (eff_exec_mode == "read") or (self._active_write_count_unlocked() < self.max_write_workers)
                if total_ok and write_ok:
                    if prev_handle is not None:
                        with prev_handle.lock:
                            if prev_handle.events:
                                handle.events = list(prev_handle.events)
                                handle.tool_calls_count = prev_handle.tool_calls_count
                    self._handles[iid] = handle
                    break
                evict_mode = "write" if not write_ok else ""
                candidates = self._collect_eviction_candidates_locked(exclude_id=iid, exec_mode=evict_mode)

            if not candidates:
                raise WorkerCapacityError(
                    f"WorkerPool capacity reached ({self.max_concurrent_workers} active workers)"
                )
            evicted = False
            final_status = "released" if self.auto_release else "done"
            for victim in candidates:
                claimed, proc = self._try_claim_reclaimable_handle(
                    victim,
                    final_status=final_status,
                    allowed_statuses=("warm_standby", "idle"),
                )
                if claimed:
                    self._finalize_terminated_handle(victim, proc)
                    evicted = True
                    break
            if not evicted:
                raise WorkerCapacityError(
                    f"WorkerPool capacity reached ({self.max_concurrent_workers} active workers)"
                )

        if prompt:
            try:
                self._dispatch_turn(handle, prompt, on_event=on_event, on_complete=on_complete)
            except Exception:
                with handle.lock:
                    handle.instance.status = "failed"
                    handle.inflight_turns = 0
                    handle.turn_done_ev.set()
                self._notify_slot_freed()
                raise
        return instance

    def send(
        self,
        instance_id: str,
        prompt: str,
        *,
        allow_stopped: bool = False,
        on_event: Optional[Callable[[StreamEvent], None]] = None,
        on_complete: Optional[Callable[[WorkerInstance, TurnOutcome], None]] = None,
    ) -> str:
        while True:
            with self._lock:
                h = self._handles.get(instance_id)
                if not h:
                    raise KeyError(f"Unknown worker instance: {instance_id}")
                with h.lock:
                    if h.instance.status == "released" or (h.instance.status == "stopped" and not allow_stopped):
                        raise ValueError(f"Cannot send to {h.instance.status} worker instance: {instance_id}")
                    now_wall = time.time()
                    h.instance.last_active_at = now_wall
                    # Detached persistent stdin streaming adapter -> 0-Token hot injection via live_inbox.jsonl
                    if (
                        h.detached
                        and h.adapter.capabilities.supports_stream_stdin
                        and h.detached_run_dir
                        and h.runner_pid
                        and not h.done_ev.is_set()
                        and not os.path.exists(os.path.join(h.detached_run_dir, RESULT_FILE))
                        and is_pid_alive(h.runner_pid)
                    ):
                        was_idle = h.inflight_turns == 0
                        payload = prompt if was_idle else f"[Live follow-up injected during active turn]:\n{prompt}"
                        try:
                            append_jsonl_line(
                                os.path.join(h.detached_run_dir, INBOX_FILE),
                                {"type": "message", "content": payload, "id": new_id("inb")},
                            )
                            if on_event is not None:
                                h.on_event = on_event
                            if on_complete is not None:
                                h.on_complete = on_complete
                            if was_idle:
                                h.batch_start = awake_clock()
                                h.started_wall = now_wall
                                h.current_tool = ""
                            h.last_output_mono = awake_clock()
                            h.last_output_wall = now_wall
                            h.inflight_turns += 1
                            h.turn_done_ev.clear()
                            h.instance.status = "running"
                            return "warm_wakeup" if was_idle else "live_inject"
                        except OSError:
                            pass

                    # Persistent stdin streaming adapter (in-process mode, e.g., Claude Code)
                    if h.adapter.capabilities.supports_stream_stdin and h.proc and h.proc.poll() is None and not h.done_ev.is_set():
                        was_idle = h.inflight_turns == 0
                        payload = prompt if was_idle else f"[Live follow-up injected during active turn]:\n{prompt}"
                        if self._write_handle_stdin_unlocked(h, payload):
                            if on_event is not None:
                                h.on_event = on_event
                            if on_complete is not None:
                                h.on_complete = on_complete
                            if was_idle:
                                h.batch_start = awake_clock()
                                h.started_wall = now_wall
                                h.current_tool = ""
                            h.last_output_mono = awake_clock()
                            h.last_output_wall = now_wall
                            h.inflight_turns += 1
                            h.turn_done_ev.clear()
                            h.instance.status = "running"
                            return "warm_wakeup" if was_idle else "live_inject"

                    # Single-turn adapter: serialize turns on the same instance via FIFO queue
                    if not h.adapter.capabilities.supports_stream_stdin and h.inflight_turns > 0:
                        h.queue.append((prompt, on_event, on_complete))
                        return "queued"

                    already_active = self._is_handle_active_unlocked(h)
                    total_ok = already_active or self._active_count_unlocked() < self.max_concurrent_workers
                    write_ok = (
                        already_active
                        or h.instance.exec_mode == "read"
                        or self._active_write_count_unlocked() < self.max_write_workers
                    )
                    if total_ok and write_ok:
                        h.instance.status = "starting"
                        h.instance.last_active_at = now_wall
                        h.started_wall = now_wall
                        h.last_output_wall = now_wall
                        h.current_tool = ""
                        break

                evict_mode = "write" if not write_ok else ""
                candidates = self._collect_eviction_candidates_locked(exclude_id=instance_id, exec_mode=evict_mode)

            if not candidates:
                raise WorkerCapacityError(
                    f"WorkerPool capacity reached ({self.max_concurrent_workers} active workers)"
                )
            evicted = False
            final_status = "released" if self.auto_release else "done"
            for victim in candidates:
                claimed, proc = self._try_claim_reclaimable_handle(
                    victim,
                    final_status=final_status,
                    allowed_statuses=("warm_standby", "idle"),
                )
                if claimed:
                    self._finalize_terminated_handle(victim, proc)
                    evicted = True
                    break
            if not evicted:
                raise WorkerCapacityError(
                    f"WorkerPool capacity reached ({self.max_concurrent_workers} active workers)"
                )

        try:
            return self._dispatch_turn(h, prompt, on_event=on_event, on_complete=on_complete)
        except Exception:
            with h.lock:
                h.instance.status = "failed"
                h.inflight_turns = 0
                h.turn_done_ev.set()
            self._notify_slot_freed()
            raise

    def get_live_telemetry(self, instance_id: str) -> Optional[Dict[str, Any]]:
        """Returns live observer telemetry for a WorkerPool handle (merging detached meta.json only while live)."""
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            return None
        with h.lock:
            inst_status = h.instance.status
            agent_id = h.instance.agent_id
            detached = bool(h.detached)
            det_dir = h.detached_run_dir
            run_dir = h.run_dir
            proc = h.proc
            runner_pid = h.runner_pid
            started_at = float(h.started_wall)
            last_output_at = float(h.last_output_wall)
            current_tool = str(h.current_tool or "")
            tool_calls = int(h.tool_calls_count)
            waiting_perm = bool(h.pending_permissions)
            pending_n = len(h.pending_permissions)
            supports_stdin = bool(h.adapter.capabilities.supports_stream_stdin)
            inflight = int(h.inflight_turns)

        is_live_status = inst_status in ("starting", "running", "warm_standby") or inflight > 0
        stderr_dir = det_dir if (detached and det_dir) else run_dir
        stderr_name = "stderr.log" if (detached and det_dir) else f"{agent_id}_stderr.log"
        last_hb = last_output_at
        child_pid: Optional[int] = None
        child_alive: Optional[bool] = None

        if is_live_status:
            if detached and det_dir:
                meta = read_json_file(os.path.join(det_dir, META_FILE))
                if isinstance(meta, dict):
                    if meta.get("started_at"):
                        started_at = float(meta["started_at"])
                    if meta.get("last_output_at"):
                        last_output_at = max(last_output_at, float(meta["last_output_at"]))
                    if meta.get("last_heartbeat_at"):
                        last_hb = float(meta["last_heartbeat_at"])
                    if meta.get("waiting_permission"):
                        waiting_perm = True
                    mpid = meta.get("child_pid") or meta.get("pid")
                    if isinstance(mpid, int) and mpid > 1:
                        child_pid = mpid
            if proc is not None:
                child_pid = proc.pid
                child_alive = bool(proc.poll() is None)
            else:
                target_pid = child_pid or runner_pid
                if target_pid:
                    child_pid = target_pid
                    child_alive = is_pid_alive(target_pid)
            if child_alive:
                last_hb = max(last_hb, time.time())

        if not waiting_perm and is_live_status and self._has_external_pending_permissions(instance_id):
            waiting_perm = True
            pending_n = max(1, pending_n)

        is_running = inst_status in ("starting", "running") or inflight > 0
        return {
            "alive": bool(child_alive) if child_alive is not None else is_running,
            "child_pid": child_pid,
            "child_alive": child_alive,
            "inflight_turns": inflight,
            "started_at": started_at,
            "last_output_at": last_output_at,
            "last_heartbeat_at": last_hb,
            "waiting_permission": waiting_perm,
            "pending_permissions": pending_n,
            "current_tool": current_tool if is_running else "",
            "tool_calls_count": tool_calls,
            "supports_live_inject": bool(supports_stdin and is_running),
            "supports_stream_stdin": supports_stdin,
            "run_dir": stderr_dir,
            "stderr_filename": stderr_name,
        }

    def read(self, instance_id: str, *, since: int = 0, include_events: bool = True, include_stderr: bool = True) -> Dict[str, Any]:
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            raise KeyError(f"Unknown worker instance: {instance_id}")
        with h.lock:
            start = max(0, int(since))
            ev_slice = h.events[start:] if include_events else []
            payload = {
                "instance": h.instance.to_dict(),
                "status": h.instance.status,
                "turn_count": h.instance.turn_count,
                "last_result": h.instance.last_result,
                "last_error": h.instance.last_error,
                "pending_permissions": len(h.pending_permissions),
                "events": [e.to_dict() for e in ev_slice],
                "next_offset": len(h.events),
            }
        tel = self.get_live_telemetry(instance_id)
        if tel:
            payload["telemetry"] = tel
            if include_stderr and tel.get("run_dir"):
                secrets = collect_runtime_secrets(self.config) if self.config.runtime.get("l3_guardrails", True) else []
                payload["stderr_tail"] = read_safe_stderr_tail(
                    str(tel["run_dir"]),
                    secrets=secrets,
                    filename=str(tel.get("stderr_filename") or "stderr.log"),
                )
        return payload

    def wait(self, instance_id: str, timeout: Optional[float] = None) -> WorkerInstance:
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            raise KeyError(f"Unknown worker instance: {instance_id}")
        h.turn_done_ev.wait(timeout=timeout)
        return h.instance

    def keep_open(self, instance_id: str, enabled: bool = True) -> WorkerInstance:
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            raise KeyError(f"Unknown worker instance: {instance_id}")
        notify = False
        detached_inbox = ""
        with h.lock:
            if h.instance.status == "released":
                raise ValueError(f"Cannot modify keep_open on released instance: {instance_id}")
            h.instance.keep_open = bool(enabled)
            h.instance.last_active_at = time.time()
            if h.detached and h.detached_run_dir:
                detached_inbox = os.path.join(h.detached_run_dir, INBOX_FILE)
            if not enabled:
                h.idle_since = awake_clock()
                if h.inflight_turns == 0 and not h.pending_permissions:
                    if h.instance.status == "idle" and h.instance.turn_count > 0 and (
                        (not h.detached and (h.proc is None or h.proc.poll() is not None))
                        or (h.detached and (not h.runner_pid or not is_pid_alive(h.runner_pid)))
                    ):
                        h.instance.status = "done"
                    elif (
                        h.instance.status == "warm_standby"
                        and self.idle_warm_sec <= 0
                        and not h.detached
                        and h.proc is not None
                        and h.proc.stdin
                        and not h.proc.stdin.closed
                    ):
                        h.done_ev.set()
                        try:
                            h.proc.stdin.close()
                        except Exception:
                            pass
                notify = True
            inst = h.instance
        if detached_inbox:
            try:
                append_jsonl_line(detached_inbox, {"type": "keep_open", "enabled": bool(enabled)})
            except OSError:
                pass
        if notify:
            self._notify_slot_freed()
        return inst

    def send_live(self, instance_id: str, content: str, *, sender: str = "owner") -> Tuple[bool, str, str]:
        """0-token hot injection into an active worker via detached `live_inbox.jsonl` or streaming stdin."""
        text = str(content or "").strip()
        if not text:
            return False, "", "empty_instruction"
        with self._lock:
            h = self._handles.get(instance_id)
        if h is None:
            return False, "", "instance_not_found"
        payload = f"[Owner live injection ({sender})]:\n{text}"
        with h.lock:
            if h.instance.status in ("released", "stopped"):
                return False, "", f"instance_{h.instance.status}"
            if not h.adapter.capabilities.supports_stream_stdin:
                return False, "", "live_inject_not_supported"
            if h.detached and h.detached_run_dir and not os.path.exists(os.path.join(h.detached_run_dir, RESULT_FILE)):
                inbox_path = os.path.join(h.detached_run_dir, INBOX_FILE)
                try:
                    append_jsonl_line(
                        inbox_path,
                        {
                            "type": "message",
                            "content": payload,
                            "id": new_id("inb"),
                            "ts": time.time(),
                            "source": "owner_inject",
                        },
                    )
                    now_mono = awake_clock()
                    now_wall = time.time()
                    if h.inflight_turns == 0:
                        h.wall_start_mono = now_mono
                        h.started_wall = now_wall
                        h.current_tool = ""
                    h.inflight_turns += 1
                    h.turn_done_ev.clear()
                    h.last_turn_completed_delivered = False
                    h.instance.status = "running"
                    h.instance.last_active_at = now_wall
                    h.last_output_mono = now_mono
                    h.last_output_wall = now_wall
                    return True, "live_inbox", inbox_path
                except OSError as exc:
                    return False, "", str(exc)
            if (
                h.adapter.capabilities.supports_stream_stdin
                and h.proc
                and h.proc.poll() is None
                and not h.done_ev.is_set()
            ):
                if self._write_handle_stdin_unlocked(h, payload):
                    now_mono = awake_clock()
                    now_wall = time.time()
                    if h.inflight_turns == 0:
                        h.wall_start_mono = now_mono
                        h.started_wall = now_wall
                        h.current_tool = ""
                    h.inflight_turns += 1
                    h.turn_done_ev.clear()
                    h.last_turn_completed_delivered = False
                    h.instance.status = "running"
                    h.instance.last_active_at = now_wall
                    h.last_output_mono = now_mono
                    h.last_output_wall = now_wall
                    return True, "stream_stdin", instance_id
        return False, "", "instance_not_streaming"

    def stop(self, instance_id: str) -> bool:
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            return False
        self._terminate_handle(h, final_status="stopped")
        self._notify_slot_freed()
        return True

    def release(self, instance_id: str) -> bool:
        with self._lock:
            h = self._handles.get(instance_id)
        if not h:
            return False
        with h.lock:
            h.instance.keep_open = False
        self._terminate_handle(h, final_status="released")
        self._notify_slot_freed()
        return True

    def reap_idle(
        self,
        *,
        now: Optional[float] = None,
        max_idle_sec: Optional[float] = None,
    ) -> List[str]:
        """Reclaims idle instances exceeding `max_idle_sec`; never kills `keep_open` or pending-permission instances."""
        threshold = float(self.idle_warm_sec if max_idle_sec is None else max_idle_sec)
        now_ts = time.time() if now is None else float(now)
        reclaimed: List[str] = []
        with self._lock:
            handles = list(self._handles.values())
        final_status = "released" if self.auto_release else "stopped"
        for h in handles:
            claimed, proc = self._try_claim_reclaimable_handle(
                h,
                final_status=final_status,
                now_ts=now_ts,
                min_idle_sec=threshold,
                allowed_statuses=("warm_standby", "idle", "done", "failed"),
            )
            if claimed:
                self._finalize_terminated_handle(h, proc)
                reclaimed.append(h.instance.instance_id)
        if reclaimed:
            self._notify_slot_freed()
        return reclaimed

    def detach_all(self) -> List[str]:
        """Stops control-plane tail threads while leaving detached worker processes running."""
        with self._lock:
            handles = list(self._handles.values())
        detached_ids: List[str] = []
        threads: List[threading.Thread] = []
        for h in handles:
            with h.lock:
                if not h.detached:
                    continue
                h.detached_stop_ev.set()
                t = h.reader_thread
                # Intentionally detach without killing the child; suppress Popen.__del__ ResourceWarning.
                if h.runner_proc is not None and h.runner_proc.returncode is None:
                    h.runner_proc.returncode = 0
                    h.runner_proc = None
                detached_ids.append(h.instance.instance_id)
            if t is not None and t.is_alive() and t is not threading.current_thread():
                threads.append(t)
        for t in threads:
            t.join(timeout=2.0)
        return detached_ids

    def shutdown(self, *, preserve_detached: bool = False) -> None:
        with self._lock:
            handles = list(self._handles.values())
        if preserve_detached:
            self.detach_all()
            for h in handles:
                with h.lock:
                    is_det = h.detached
                    iid = h.instance.instance_id
                if not is_det:
                    self.stop(iid)
            return
        for h in handles:
            self.stop(h.instance.instance_id)

    def _cancel_handle_permissions(self, h: _PoolHandle, request_id: Optional[str] = None) -> None:
        with h.lock:
            keys = list(h.pending_permissions) if request_id is None else [request_id]
            expired = [h.finish_permission(k) for k in keys if k in h.pending_permissions]
        for did in expired:
            if did and self.tool_permissions:
                self.tool_permissions.expire(did)
        if request_id is None and self.tool_permissions:
            expire_dispatch = getattr(self.tool_permissions, "expire_for_dispatch", None)
            if callable(expire_dispatch):
                expire_dispatch(h.instance.instance_id)
            expire_task = getattr(self.tool_permissions, "expire_for_task", None)
            if callable(expire_task) and h.instance.task_id:
                expire_task(h.instance.task_id)

    def _terminate_handle(self, h: _PoolHandle, *, final_status: str) -> None:
        proc: Optional[subprocess.Popen] = None
        with h.lock:
            h.aborted = True
            h.queue.clear()
            h.done_ev.set()
            h.detached_stop_ev.set()
            h.inflight_turns = 0
            h.current_tool = ""
            h.instance.status = final_status
            h.instance.last_active_at = time.time()
            proc = h.proc
            h.turn_done_ev.set()
        self._finalize_terminated_handle(h, proc)

    def _write_handle_stdin_unlocked(self, h: _PoolHandle, content: str) -> bool:
        if not h.proc or not h.proc.stdin or h.proc.stdin.closed or h.proc.poll() is not None:
            return False
        frame = h.adapter.format_stdin_message(content)
        try:
            h.proc.stdin.write(frame)
            h.proc.stdin.flush()
            return True
        except (OSError, ValueError):
            return False

    def _build_launch_for_handle(
        self,
        h: _PoolHandle,
        prompt: str,
        *,
        use_resume: bool,
        persistent_settings_dir: str = "",
    ) -> Tuple[LaunchSpec, Any]:
        inst = h.instance
        adapter = h.adapter
        gw_slot = ""
        gw_model = ""
        settings_path = ""
        gw_env: Dict[str, str] = {}
        gw_profile = None

        def _ensure_claude_settings_dir() -> str:
            if persistent_settings_dir:
                os.makedirs(persistent_settings_dir, mode=0o700, exist_ok=True)
                return persistent_settings_dir
            h.cleanup_settings_dir()
            h.settings_dir = tempfile.TemporaryDirectory(prefix="pool-settings-", dir=h.run_dir)
            return h.settings_dir.name

        protocols = self.registry.protocols_for_agent(adapter.id, config=self.config)
        if self.gateway is not None and protocols:
            native_ok = (not h.preferred_gateway) and (
                adapter.id in self.config.native_providers
                or (adapter.id == "claude" and "claude-code" in self.config.native_providers)
            )
            norm_scope = normalize_session_scope(inst.session_scope)
            is_ext_ro = norm_scope == "external_readonly"
            if adapter.id == "claude":
                sdir = _ensure_claude_settings_dir()
                if native_ok or self.gateway.configured_pool_for_protocols(protocols):
                    gw_slot, gw_model, settings_path, gw_env = self.gateway.materialize_runtime(
                        sdir,
                        preferred_slot=h.preferred_gateway,
                        provider="claude-code",
                        permission_mode=inst.permission_mode,
                        readable_reports="" if is_ext_ro else (self.config.reports_dir if h.is_chief else ""),
                        session_scope=norm_scope,
                    )
                else:
                    settings_path = ClaudeCodeAdapter().materialize_settings(
                        sdir,
                        config=self.config,
                        permission_mode=inst.permission_mode,
                        l3_guardrails=bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro,
                        readable_reports="" if is_ext_ro else (self.config.reports_dir if h.is_chief else ""),
                        session_scope=norm_scope,
                    )
            elif adapter.id == "codex":
                if native_ok or self.gateway.configured_pool_for_protocols(protocols):
                    gw_slot, gw_model, settings_path, gw_env = self.gateway.materialize_runtime(
                        h.run_dir,
                        preferred_slot=h.preferred_gateway,
                        provider="codex",
                        permission_mode=inst.permission_mode,
                        session_scope=norm_scope,
                    )
            else:
                gw_profile = self.registry.resolve_gateway_for_agent(
                    adapter.id, self.gateway, preferred_slot=h.preferred_gateway, config=self.config
                )
                if gw_profile:
                    gw_slot = gw_profile.id
                    gw_model = gw_profile.model

        # Always materialize Claude settings (including L3 PreToolUse hook & safe allowlist) even without GatewayManager
        norm_scope = normalize_session_scope(inst.session_scope)
        is_ext_ro = norm_scope == "external_readonly"
        if adapter.id == "claude" and not settings_path:
            sdir = _ensure_claude_settings_dir()
            settings_path = ClaudeCodeAdapter().materialize_settings(
                sdir,
                config=self.config,
                permission_mode=inst.permission_mode,
                l3_guardrails=bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro,
                readable_reports="" if is_ext_ro else (self.config.reports_dir if h.is_chief else ""),
                session_scope=norm_scope,
            )

        binary = self.registry.configured_binary(adapter.id, config=self.config)
        merged_extra_env = dict(self.config.runtime.get("extra_env") or {})
        merged_extra_env.update(h.extra_env)
        if gw_env and h.extra_env:
            gw_env.update(h.extra_env)

        inst.gateway_slot = gw_slot
        spec = LaunchSpec(
            prompt=prompt,
            work_dir=inst.workspace,
            run_dir=h.run_dir,
            session_id=inst.session_id,
            system_prompt=inst.system_prompt,
            model=inst.model,
            effort=inst.effort,
            permission_mode="read_only" if is_ext_ro else inst.permission_mode,
            use_resume=use_resume,
            binary=binary,
            extra_args=list(h.extra_args),
            extra_env=merged_extra_env,
            settings_path=settings_path,
            extra_dirs=(
                ([self.config.reports_dir] if (h.is_chief and adapter.id == "claude" and not is_ext_ro) else [])
                + list(h.extra_dirs or [])
            ),
            writable_extra_dirs=list(h.writable_extra_dirs or []),
            enable_permission_prompt_stdio=bool(
                self.tool_permissions and adapter.capabilities.supports_permission_prompt_stdio and not is_ext_ro
            ),
            include_charter=(not use_resume) or inst.turn_count == 0,
            gateway_env=gw_env,
            gateway_slot=gw_slot,
            gateway_model=gw_model,
            task_id=inst.task_id,
            seat_id=inst.instance_id,
            seat_name=h.seat_name,
            config_path=self.config.config_path,
            l3_guardrails=bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro,
            readable_reports="" if is_ext_ro else (self.config.reports_dir if h.is_chief else ""),
            session_scope=norm_scope,
        )
        plan = adapter.build_launch(spec, gw_profile)
        return spec, plan

    def _dispatch_turn(
        self,
        h: _PoolHandle,
        prompt: str,
        *,
        on_event: Optional[Callable[[StreamEvent], None]] = None,
        on_complete: Optional[Callable[[WorkerInstance, TurnOutcome], None]] = None,
    ) -> str:
        use_resume = bool(
            h.adapter.capabilities.supports_resume and h.instance.session_id and h.instance.turn_count > 0
        )
        mode = "resume" if use_resume else "spawn"
        now_mono = awake_clock()
        now_wall = time.time()
        with h.lock:
            h.aborted = False
            h.timeout_reason = ""
            h.done_ev.clear()
            h.detached_stop_ev.clear()
            h.turn_done_ev.clear()
            h.inflight_turns = 1
            h.batch_start = now_mono
            h.wall_start_mono = now_mono
            h.last_output_mono = now_mono
            h.started_wall = now_wall
            h.last_output_wall = now_wall
            h.current_tool = ""
            h.last_turn_completed_delivered = False
            h.instance.status = "running"
            h.instance.last_active_at = now_wall
            h.on_event = on_event
            h.on_complete = on_complete

        if self._should_use_detached(h.adapter):
            self._start_detached_handle(h, prompt, use_resume=use_resume)
            return mode

        if h.adapter.capabilities.supports_stream_stdin:
            self._start_persistent_handle(h, prompt, use_resume=use_resume)
        else:
            t = threading.Thread(
                target=self._single_turn_drain_loop,
                args=(h, prompt, use_resume),
                daemon=True,
                name=f"fulcrum-pool-{h.instance.agent_id}-{h.instance.instance_id[-6:]}",
            )
            h.reader_thread = t
            t.start()
        return mode

    def _detached_run_dir_for(self, instance_id: str) -> str:
        base = getattr(self.config, "runs_dir", None) or os.path.join(self.config.data_dir, "runs")
        os.makedirs(base, mode=0o700, exist_ok=True)
        run_dir = os.path.join(base, instance_id)
        os.makedirs(run_dir, mode=0o700, exist_ok=True)
        return run_dir

    def _start_detached_handle(self, h: _PoolHandle, prompt: str, *, use_resume: bool) -> None:
        det_dir = self._detached_run_dir_for(h.instance.instance_id)
        settings_dir = os.path.join(det_dir, ".settings")
        if os.path.isdir(settings_dir):
            shutil.rmtree(settings_dir, ignore_errors=True)

        # Clean previous turn artifacts when re-launching a single-turn detached instance
        for fname in (RESULT_FILE, EVENTS_FILE, INBOX_FILE, META_FILE, CURSOR_FILE, SECRETS_TMP_FILE):
            fpath = os.path.join(det_dir, fname)
            if os.path.exists(fpath) or os.path.islink(fpath):
                try:
                    os.unlink(fpath)
                except OSError:
                    pass

        _, plan = self._build_launch_for_handle(
            h,
            prompt,
            use_resume=use_resume,
            persistent_settings_dir=settings_dir if h.adapter.id == "claude" else "",
        )
        guard_enabled = bool(self.config.runtime.get("l3_guardrails", True))
        protected_paths = collect_protected_paths(self.config) if guard_enabled else []
        cleanup_paths = [settings_dir] if (h.adapter.id == "claude" and os.path.isdir(settings_dir)) else []
        secrets = list(collect_runtime_secrets(self.config)) if guard_enabled else []

        safe_cmd = [redact_secrets(str(c), secrets) for c in plan.cmd] if guard_enabled else list(plan.cmd)
        safe_stdin_payload = (
            redact_secrets(str(plan.stdin_payload), secrets)
            if (guard_enabled and plan.stdin_payload is not None)
            else plan.stdin_payload
        )

        # Write read-only spec.json WITHOUT any plaintext secrets or environment credentials!
        spec_payload: Dict[str, Any] = {
            "instance_id": h.instance.instance_id,
            "task_id": h.instance.task_id,
            "agent_id": h.instance.agent_id,
            "model": h.instance.model,
            "effort": h.instance.effort,
            "profile_id": h.instance.profile_id,
            "seat_id": h.instance.instance_id,
            "seat_name": h.seat_name,
            "session_id": h.instance.session_id,
            "workspace": h.instance.workspace,
            "cwd": plan.cwd,
            "cmd": safe_cmd,
            "stdin_mode": plan.stdin_mode,
            "stdin_payload": safe_stdin_payload,
            "supports_stream_stdin": bool(h.adapter.capabilities.supports_stream_stdin),
            "supports_pretool_hook": bool(h.adapter.capabilities.supports_pretool_hook),
            "permission_mode": h.instance.permission_mode,
            "session_scope": normalize_session_scope(h.instance.session_scope),
            "keep_open": bool(h.instance.keep_open),
            "initial_turn_count": int(h.instance.turn_count),
            "idle_warm_sec": int(self.idle_warm_sec),
            "worker_idle_timeout_sec": float(self.worker_idle_timeout_sec),
            "worker_max_wall_sec": float(self.worker_max_wall_sec),
            "kill_grace_sec": float(self.kill_grace_sec),
            "l3_guardrails": guard_enabled or (normalize_session_scope(h.instance.session_scope) == "external_readonly"),
            "protected_paths": protected_paths,
            "readable_reports": "" if normalize_session_scope(h.instance.session_scope) == "external_readonly" else (self.config.reports_dir if h.is_chief else ""),
            "is_chief": bool(h.is_chief),
            "config_path": self.config.config_path,
            "gateway_slot": h.instance.gateway_slot,
            "cleanup_paths": cleanup_paths,
        }
        atomic_write_json(os.path.join(det_dir, SPEC_FILE), spec_payload)

        runner_env = dict(plan.env)
        existing_py = runner_env.get("PYTHONPATH", "")
        py_parts = [_FULCRUM_REPO_ROOT] + ([existing_py] if existing_py else [])
        runner_env["PYTHONPATH"] = os.pathsep.join(py_parts)

        runner_cmd = [sys.executable, "-m", "fulcrum.core.detached_runner", "--run-dir", det_dir]
        pass_fds: Tuple[int, ...] = ()
        r_fd: Optional[int] = None
        w_fd: Optional[int] = None
        wrote_secrets_tmp = False
        popen_succeeded = False
        try:
            if guard_enabled and secrets:
                secrets_bytes = json.dumps({"secrets": secrets}, ensure_ascii=False).encode("utf-8")
                if len(secrets_bytes) <= 32 * 1024:
                    r_fd, w_fd = os.pipe()
                    os.write(w_fd, secrets_bytes)
                    os.close(w_fd)
                    w_fd = None
                    runner_cmd.extend(["--secrets-fd", str(r_fd)])
                    pass_fds = (r_fd,)
                else:
                    atomic_write_json(os.path.join(det_dir, SECRETS_TMP_FILE), {"secrets": secrets})
                    wrote_secrets_tmp = True

            proc = subprocess.Popen(
                runner_cmd,
                cwd=plan.cwd,
                env=runner_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
                close_fds=True,
                pass_fds=pass_fds,
            )
            popen_succeeded = True
        finally:
            if w_fd is not None:
                try:
                    os.close(w_fd)
                except OSError:
                    pass
            if r_fd is not None:
                try:
                    os.close(r_fd)
                except OSError:
                    pass
            if wrote_secrets_tmp and not popen_succeeded:
                unlink_transient_secrets(det_dir)

        # Pre-write initial meta.json with runner pid so immediate crash/reattach sees the pid
        now_ts = time.time()
        meta_path = os.path.join(det_dir, META_FILE)
        if not os.path.exists(meta_path):
            atomic_write_json(
                meta_path,
                {
                    "instance_id": h.instance.instance_id,
                    "task_id": h.instance.task_id,
                    "pid": proc.pid,
                    "pgid": proc.pid,
                    "cmdline": " ".join(runner_cmd),
                    "run_dir": det_dir,
                    "agent_id": h.instance.agent_id,
                    "model": h.instance.model,
                    "effort": h.instance.effort,
                    "profile_id": h.instance.profile_id,
                    "workspace": h.instance.workspace,
                    "session_id": h.instance.session_id,
                    "status": "starting",
                    "started_at": now_ts,
                    "last_heartbeat_at": now_ts,
                    "last_output_at": now_ts,
                    "keep_open": bool(h.instance.keep_open),
                    "turn_count": int(h.instance.turn_count),
                    "waiting_permission": False,
                    "consumed": False,
                },
            )

        with h.lock:
            h.detached = True
            h.detached_run_dir = det_dir
            h.runner_pid = proc.pid
            h.runner_proc = proc
            h.events_offset = 0
            h.last_event_seq = 0
            h.handled_control_ids.clear()
            h.cwd = plan.cwd
            h.instance.detached = True
            h.instance.runner_pid = proc.pid

        reader = threading.Thread(
            target=self._detached_tail_loop,
            args=(h, proc),
            daemon=True,
            name=f"fulcrum-det-tail-{h.instance.instance_id[-6:]}",
        )
        h.reader_thread = reader
        reader.start()

    def _handle_detached_control_request(self, h: _PoolHandle, event: Dict[str, Any]) -> None:
        req = event.get("request") or {}
        rid = event.get("request_id")
        if not isinstance(rid, str) or not isinstance(req, dict):
            return
        inputs = req.get("input")
        tool = req.get("tool_name")
        did = new_id("tool")
        with h.lock:
            if rid in h.pending_permissions or rid in h.handled_control_ids:
                return
            h.handled_control_ids.add(rid)
            if not h.pending_permissions:
                h.permission_wait_start = awake_clock()
            h.pending_permissions[rid] = did
            inbox_path = os.path.join(h.detached_run_dir, INBOX_FILE)

        def respond(allow: bool, message: str = "负责人拒绝了这一次工具调用。") -> bool:
            with h.lock:
                if h.finish_permission(rid) != did:
                    return False
                runner_alive = (
                    is_detached_runner_alive(h.runner_pid, h.detached_run_dir)
                    if (h.runner_pid and h.detached_run_dir)
                    else is_pid_alive(h.runner_pid)
                )
                if h.aborted or h.done_ev.is_set() or not h.runner_pid or not runner_alive:
                    return False
            answer = (
                {"behavior": "allow", "updatedInput": inputs}
                if allow
                else {"behavior": "deny", "message": message}
            )
            frame = {
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": rid,
                    "response": answer,
                },
            }
            try:
                append_jsonl_line(inbox_path, {"type": "control_response", "request_id": rid, "frame": frame})
                return True
            except OSError:
                return False

        if (
            req.get("subtype") != "can_use_tool"
            or not isinstance(inputs, dict)
            or not isinstance(tool, str)
            or not self.tool_permissions
            or h.instance.permission_mode not in ("safe", "managed")
        ):
            respond(False, "当前席位不支持此工具请求。")
            return
        cwd = h.cwd or h.instance.workspace
        h_scope = normalize_session_scope(h.instance.session_scope)
        is_ext_ro = h_scope == "external_readonly"
        if self.config.runtime.get("l3_guardrails", True) or is_ext_ro:
            hit = check_tool_invocation(
                tool,
                inputs,
                collect_protected_paths(self.config),
                cwd=cwd,
                readable_reports="" if is_ext_ro else (self.config.reports_dir if h.is_chief else ""),
                session_scope=h_scope,
                read_only=is_ext_ro,
            )
            if hit:
                respond(False, f"L3 guardrail blocked: {hit[0]}")
                return
        self.tool_permissions.request(did, self._session_for_handle(h), cwd, tool, inputs, respond)

    def _persist_detached_cursor(self, h: _PoolHandle) -> None:
        if not h.detached_run_dir:
            return
        with h.lock:
            payload = {
                "events_offset": int(h.events_offset),
                "last_seq": int(h.last_event_seq),
                "handled_control_ids": sorted(h.handled_control_ids)[-128:],
                "updated_at": time.time(),
            }
        try:
            atomic_write_json(os.path.join(h.detached_run_dir, CURSOR_FILE), payload)
        except OSError:
            pass

    def _consume_detached_events(self, h: _PoolHandle) -> None:
        events_path = os.path.join(h.detached_run_dir, EVENTS_FILE)
        if not os.path.isfile(events_path):
            return
        try:
            with open(events_path, "rb") as fh:
                fh.seek(h.events_offset)
                chunk = fh.read()
        except OSError:
            return
        if not chunk:
            return
        last_nl = chunk.rfind(b"\n")
        if last_nl < 0:
            return
        complete = chunk[: last_nl + 1]
        h.events_offset += len(complete)

        for raw_line in complete.decode("utf-8", errors="replace").splitlines():
            raw_line = raw_line.strip()
            if not raw_line:
                continue
            try:
                row = json.loads(raw_line)
            except ValueError:
                continue
            if not isinstance(row, dict):
                continue
            seq = int(row.get("seq") or 0)
            if seq > 0 and seq <= h.last_event_seq:
                continue
            if seq > h.last_event_seq:
                h.last_event_seq = seq
            kind = str(row.get("kind") or "system")
            detail = row.get("detail") if isinstance(row.get("detail"), dict) else {}
            ev = StreamEvent(
                seat_id=str(row.get("seat_id") or h.instance.instance_id),
                seat_name=str(row.get("seat_name") or h.seat_name),
                task_id=str(row.get("task_id") or h.instance.task_id),
                kind=kind,
                summary=str(row.get("summary") or ""),
                detail=detail,
                timestamp=float(row.get("timestamp") or time.time()),
            )
            if detail.get("session_id"):
                with h.lock:
                    h.instance.session_id = str(detail["session_id"])

            if detail.get("control_type") == "control_request":
                self._handle_detached_control_request(h, detail.get("raw_event") or {})
                self._persist_detached_cursor(h)
                continue
            if detail.get("control_type") == "control_cancel_request" and isinstance(detail.get("request_id"), str):
                self._cancel_handle_permissions(h, detail["request_id"])
                self._persist_detached_cursor(h)
                continue

            if kind == "turn_complete":
                self._cancel_handle_permissions(h)
                out_dict = detail.get("outcome") if isinstance(detail.get("outcome"), dict) else {}
                usage = detail.get("usage") if isinstance(detail.get("usage"), dict) else out_dict.get("usage") or {}
                outcome = TurnOutcome(
                    text=self._scrub(str(out_dict.get("text") or ev.summary)),
                    is_error=bool(out_dict.get("is_error", False)),
                    session_id=str(out_dict.get("session_id") or ""),
                    error_detail=self._scrub(str(out_dict.get("error_detail") or "")),
                    used_tool=bool(out_dict.get("used_tool", False)),
                    turn_completed=bool(out_dict.get("turn_completed", True)),
                    assistant_msg_id=str(out_dict.get("assistant_msg_id") or ""),
                    queued_turn_count=out_dict.get("queued_turn_count"),
                    usage=dict(usage) if isinstance(usage, dict) else {},
                )
                completed_turns = max(1, int(detail.get("completed_turns") or 1))
                can_warm = bool(detail.get("can_warm", False))
                # Persist cursor BEFORE releasing turn_done_ev / invoking on_complete so an immediate restart never replays!
                self._persist_detached_cursor(h)
                with h.lock:
                    had_inflight = h.inflight_turns > 0
                    h.inflight_turns = max(0, h.inflight_turns - completed_turns)
                    finished = had_inflight and (h.inflight_turns == 0)
                    if outcome.session_id:
                        h.instance.session_id = outcome.session_id
                    if usage and int(usage.get("ctx_tokens") or 0) > 0:
                        h.instance.ctx_tokens = int(usage["ctx_tokens"])
                    if not outcome.is_error:
                        h.instance.turn_count = max(h.instance.turn_count + (1 if had_inflight else 0), int(detail.get("turn_count") or 0))
                        h.instance.last_result = outcome.text
                        h.instance.last_error = ""
                    else:
                        h.instance.last_error = outcome.error_detail or outcome.text
                    h.instance.last_active_at = time.time()
                    cb = None
                    if finished:
                        h.idle_since = awake_clock()
                        h.last_turn_completed_delivered = True
                        h.instance.status = (
                            "warm_standby" if can_warm else ("failed" if outcome.is_error else "done")
                        )
                        cb = h.on_complete
                        h.turn_done_ev.set()
                if finished and cb and not h.aborted:
                    cb(h.instance, outcome)
                continue

            self._record_event(h, ev)

        self._persist_detached_cursor(h)

    def _detached_tail_loop(self, h: _PoolHandle, proc: Optional[subprocess.Popen] = None) -> None:
        result_path = os.path.join(h.detached_run_dir, RESULT_FILE)
        meta_path = os.path.join(h.detached_run_dir, META_FILE)
        dead_checks = 0
        try:
            while not h.detached_stop_ev.is_set() and not h.done_ev.is_set():
                self._consume_detached_events(h)
                if os.path.isfile(result_path):
                    # Drain any trailing events written right before result.json
                    self._consume_detached_events(h)
                    res = read_json_file(result_path)
                    if res is not None:
                        self._finalize_detached_result(h, res, meta_path)
                        break
                if proc is not None and proc.poll() is not None:
                    # Process exited; give filesystem a brief tick to settle result.json
                    dead_checks += 1
                    if dead_checks >= 5:
                        self._consume_detached_events(h)
                        res = read_json_file(result_path)
                        if res is not None:
                            self._finalize_detached_result(h, res, meta_path)
                        else:
                            self._finalize_detached_crash(h, meta_path)
                        break
                elif proc is None and h.runner_pid and not is_detached_runner_alive(h.runner_pid, h.detached_run_dir):
                    dead_checks += 1
                    if dead_checks >= 5:
                        self._consume_detached_events(h)
                        res = read_json_file(result_path)
                        if res is not None:
                            self._finalize_detached_result(h, res, meta_path)
                        else:
                            self._finalize_detached_crash(h, meta_path)
                        break
                else:
                    dead_checks = 0
                h.detached_stop_ev.wait(0.03)
        finally:
            if proc is not None and not h.detached_stop_ev.is_set():
                try:
                    proc.wait(timeout=1.0)
                except Exception:
                    pass
                if proc.poll() is not None:
                    with h.lock:
                        if h.runner_proc is proc:
                            h.runner_proc = None

        # Single-turn queued follow-ups on detached handle
        if h.detached_stop_ev.is_set() or h.aborted:
            return
        next_job = None
        with h.lock:
            if not h.adapter.capabilities.supports_stream_stdin and h.queue and not h.aborted:
                next_job = h.queue.popleft()
                nxt_prompt, nxt_ev, nxt_done = next_job
                if nxt_ev is not None:
                    h.on_event = nxt_ev
                if nxt_done is not None:
                    h.on_complete = nxt_done
                h.inflight_turns = 1
                h.done_ev.clear()
                h.turn_done_ev.clear()
                h.last_turn_completed_delivered = False
                h.instance.status = "running"
        if next_job is not None:
            nxt_prompt = next_job[0]
            use_resume = bool(
                h.adapter.capabilities.supports_resume and h.instance.session_id and h.instance.turn_count > 0
            )
            self._start_detached_handle(h, nxt_prompt, use_resume=use_resume)

    def _finalize_detached_result(self, h: _PoolHandle, res: Dict[str, Any], meta_path: str) -> None:
        self._cancel_handle_permissions(h)
        meta = read_json_file(meta_path)
        if meta is not None and not meta.get("consumed"):
            meta["consumed"] = True
            meta["status"] = str(res.get("status") or meta.get("status") or "done")
            try:
                atomic_write_json(meta_path, meta)
            except OSError:
                pass

        usage = res.get("usage") if isinstance(res.get("usage"), dict) else {}
        outcome = TurnOutcome(
            text=self._scrub(str(res.get("text") or "")),
            is_error=bool(res.get("is_error", False)),
            session_id=str(res.get("session_id") or ""),
            error_detail=self._scrub(str(res.get("error_detail") or "")),
            used_tool=bool(res.get("used_tool", False)),
            turn_completed=bool(res.get("turn_completed", not res.get("is_error", False))),
            usage=dict(usage),
        )
        res_status = str(res.get("status") or ("failed" if outcome.is_error else "done"))
        cb = None
        should_deliver = False
        slot_freed = False
        with h.lock:
            h.done_ev.set()
            if h.aborted:
                return
            if outcome.session_id:
                h.instance.session_id = outcome.session_id
            if usage and int(usage.get("ctx_tokens") or 0) > 0:
                h.instance.ctx_tokens = int(usage["ctx_tokens"])
            if not h.last_turn_completed_delivered or h.inflight_turns > 0:
                should_deliver = True
                h.inflight_turns = 0
                if outcome.is_error:
                    h.instance.status = "timeout" if res_status == "timeout" else "failed"
                    h.instance.last_error = outcome.error_detail or outcome.text
                else:
                    h.instance.turn_count = max(h.instance.turn_count + 1, int(res.get("turn_count") or 0))
                    h.instance.last_result = outcome.text
                    h.instance.last_error = ""
                    h.instance.status = "idle" if h.instance.keep_open else "done"
                cb = h.on_complete
            elif h.instance.status == "warm_standby":
                h.instance.status = "idle" if h.instance.keep_open else "done"
            h.instance.last_active_at = time.time()
            h.idle_since = awake_clock()
            if not h.queue:
                h.turn_done_ev.set()
                if not h.instance.keep_open:
                    slot_freed = True
        if should_deliver and cb:
            cb(h.instance, outcome)
        if slot_freed:
            self._notify_slot_freed()

    def _finalize_detached_crash(self, h: _PoolHandle, meta_path: str) -> None:
        self._cancel_handle_permissions(h)
        meta = read_json_file(meta_path)
        if meta is not None:
            meta["status"] = "interrupted"
            meta["consumed"] = True
            try:
                atomic_write_json(meta_path, meta)
            except OSError:
                pass
        msg = "Detached worker runner exited unexpectedly without result.json"
        outcome = TurnOutcome(text=msg, is_error=True, error_detail=msg, turn_completed=False)
        cb = None
        should_deliver = False
        slot_freed = False
        with h.lock:
            h.done_ev.set()
            if h.aborted:
                return
            if not h.last_turn_completed_delivered or h.inflight_turns > 0:
                should_deliver = True
                h.inflight_turns = 0
                h.instance.status = "interrupted"
                h.instance.last_error = msg
                cb = h.on_complete
            h.instance.last_active_at = time.time()
            h.turn_done_ev.set()
            slot_freed = not h.instance.keep_open
        if should_deliver and cb:
            cb(h.instance, outcome)
        if slot_freed:
            self._notify_slot_freed()

    def reconcile_detached_runs(
        self,
        *,
        on_event_factory: Optional[Callable[[WorkerInstance, Dict[str, Any]], Optional[Callable[[StreamEvent], None]]]] = None,
        on_complete_factory: Optional[Callable[[WorkerInstance, Dict[str, Any]], Optional[Callable[[WorkerInstance, TurnOutcome], None]]]] = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """
        Scans `<state_dir>/runs/*` at control-plane startup:
        1. If `result.json` exists and is unconsumed -> recovers outcome & marks `consumed=True`.
        2. If `pid` is still alive and unfinished -> reattaches handle & tails `events.jsonl` without marking interrupted.
        3. If `pid` is dead and no `result.json` -> marks `interrupted` & expires dangling ToolPermissions.
        """
        runs_root = getattr(self.config, "runs_dir", None) or os.path.join(self.config.data_dir, "runs")
        summary: Dict[str, List[Dict[str, Any]]] = {"reattached": [], "recovered": [], "crashed": []}
        if not os.path.isdir(runs_root):
            return summary

        for entry in sorted(os.listdir(runs_root)):
            det_dir = os.path.join(runs_root, entry)
            if not os.path.isdir(det_dir) or os.path.islink(det_dir):
                continue
            meta_path = os.path.join(det_dir, META_FILE)
            spec_path = os.path.join(det_dir, SPEC_FILE)
            result_path = os.path.join(det_dir, RESULT_FILE)
            meta = read_json_file(meta_path)
            spec = read_json_file(spec_path)
            if not meta and not spec:
                continue
            meta = meta or {}
            spec = spec or {}
            if meta.get("consumed"):
                continue

            iid = str(meta.get("instance_id") or spec.get("instance_id") or entry)
            with self._lock:
                if iid in self._handles and self._is_handle_active_unlocked(self._handles[iid]):
                    continue

            agent_id = str(meta.get("agent_id") or spec.get("agent_id") or "claude")
            adapter = self.registry.get(agent_id)
            if adapter is None:
                continue
            tid = str(meta.get("task_id") or spec.get("task_id") or iid)
            workspace = str(meta.get("workspace") or spec.get("workspace") or self.config.workspace_root)
            pid = meta.get("pid")
            try:
                pid_int = int(pid) if pid is not None else None
            except (TypeError, ValueError):
                pid_int = None

            # Case 1: result.json already landed while control plane was down -> auto-recover!
            if os.path.isfile(result_path):
                unlink_transient_secrets(det_dir)
                res = read_json_file(result_path)
                if res is not None:
                    usage = res.get("usage") if isinstance(res.get("usage"), dict) else {}
                    is_err = bool(res.get("is_error", False))
                    res_status = str(res.get("status") or ("failed" if is_err else "done"))
                    inst = WorkerInstance(
                        instance_id=iid,
                        agent_id=adapter.id,
                        model=str(meta.get("model") or spec.get("model") or ""),
                        effort=str(meta.get("effort") or spec.get("effort") or ""),
                        profile_id=str(meta.get("profile_id") or spec.get("profile_id") or ""),
                        workspace=workspace,
                        keep_open=bool(meta.get("keep_open", spec.get("keep_open", False))),
                        status=res_status,
                        session_id=str(res.get("session_id") or meta.get("session_id") or ""),
                        task_id=tid,
                        permission_mode=str(spec.get("permission_mode") or ""),
                        session_scope=normalize_session_scope(str(spec.get("session_scope") or "owner")),
                        gateway_slot=str(spec.get("gateway_slot") or ""),
                        turn_count=int(res.get("turn_count") or meta.get("turn_count") or 0),
                        ctx_tokens=int(usage.get("ctx_tokens") or 0),
                        last_result="" if is_err else self._scrub(str(res.get("text") or "")),
                        last_error=self._scrub(str(res.get("error_detail") or res.get("text") or "")) if is_err else "",
                        detached=True,
                        runner_pid=pid_int,
                        created_at=float(meta.get("started_at") or time.time()),
                        last_active_at=float(res.get("completed_at") or time.time()),
                    )
                    handle = _PoolHandle(inst, adapter, os.path.join(self.config.tasks_dir, tid), seat_name=str(spec.get("seat_name") or ""))
                    handle.detached = True
                    handle.detached_run_dir = det_dir
                    handle.runner_pid = pid_int
                    handle.done_ev.set()
                    handle.turn_done_ev.set()
                    handle.last_turn_completed_delivered = True
                    with self._lock:
                        self._handles[iid] = handle

                    meta["consumed"] = True
                    meta["status"] = res_status
                    try:
                        atomic_write_json(meta_path, meta)
                    except OSError:
                        pass

                    summary["recovered"].append(
                        {
                            "instance_id": iid,
                            "task_id": tid,
                            "agent_id": adapter.id,
                            "status": res_status,
                            "is_error": is_err,
                            "text": self._scrub(str(res.get("text") or "")),
                            "error_detail": self._scrub(str(res.get("error_detail") or "")),
                            "session_id": inst.session_id,
                            "turn_count": inst.turn_count,
                            "usage": usage,
                            "spec": spec,
                            "meta": meta,
                            "result": res,
                        }
                    )
                    continue

            # Case 2: runner pid is alive AND verified as matching detached_runner for this run_dir -> reattach seamlessly!
            if pid_int and is_detached_runner_alive(pid_int, det_dir):
                cur_status = str(meta.get("status") or "running")
                if cur_status not in ("starting", "running", "warm_standby"):
                    cur_status = "running"
                inst = WorkerInstance(
                    instance_id=iid,
                    agent_id=adapter.id,
                    model=str(meta.get("model") or spec.get("model") or ""),
                    effort=str(meta.get("effort") or spec.get("effort") or ""),
                    profile_id=str(meta.get("profile_id") or spec.get("profile_id") or ""),
                    workspace=workspace,
                    keep_open=bool(meta.get("keep_open", spec.get("keep_open", False))),
                    status=cur_status,
                    session_id=str(meta.get("session_id") or spec.get("session_id") or ""),
                    task_id=tid,
                    permission_mode=str(spec.get("permission_mode") or ""),
                    session_scope=normalize_session_scope(str(spec.get("session_scope") or "owner")),
                    gateway_slot=str(spec.get("gateway_slot") or ""),
                    turn_count=int(meta.get("turn_count") or 0),
                    detached=True,
                    runner_pid=pid_int,
                    created_at=float(meta.get("started_at") or time.time()),
                    last_active_at=float(meta.get("last_heartbeat_at") or time.time()),
                )
                handle = _PoolHandle(
                    inst,
                    adapter,
                    os.path.join(self.config.tasks_dir, tid),
                    is_chief=bool(spec.get("is_chief", False)),
                    seat_name=str(spec.get("seat_name") or ""),
                )
                handle.detached = True
                handle.detached_run_dir = det_dir
                handle.runner_pid = pid_int
                handle.cwd = str(spec.get("cwd") or workspace)
                handle.inflight_turns = 0 if cur_status == "warm_standby" else 1
                if handle.inflight_turns > 0:
                    handle.turn_done_ev.clear()
                else:
                    handle.turn_done_ev.set()

                # Restore persisted cursor to avoid replaying historical events, turn_complete, or control_request cards
                events_path = os.path.join(det_dir, EVENTS_FILE)
                cursor_doc = read_json_file(os.path.join(det_dir, CURSOR_FILE))
                if cursor_doc is not None:
                    saved_off = max(0, int(cursor_doc.get("events_offset") or 0))
                    try:
                        fsize = os.path.getsize(events_path) if os.path.isfile(events_path) else 0
                    except OSError:
                        fsize = 0
                    handle.events_offset = min(saved_off, fsize)
                    handle.last_event_seq = max(0, int(cursor_doc.get("last_seq") or 0))
                    for cid in cursor_doc.get("handled_control_ids") or []:
                        if isinstance(cid, str) and cid:
                            handle.handled_control_ids.add(cid)
                elif cur_status == "warm_standby" and os.path.isfile(events_path):
                    try:
                        handle.events_offset = os.path.getsize(events_path)
                    except OSError:
                        handle.events_offset = 0

                if callable(on_event_factory):
                    handle.on_event = on_event_factory(inst, spec)
                if callable(on_complete_factory):
                    handle.on_complete = on_complete_factory(inst, spec)
                with self._lock:
                    self._handles[iid] = handle

                reader = threading.Thread(
                    target=self._detached_tail_loop,
                    args=(handle, None),
                    daemon=True,
                    name=f"fulcrum-reattach-{iid[-6:]}",
                )
                handle.reader_thread = reader
                reader.start()

                summary["reattached"].append(
                    {
                        "instance_id": iid,
                        "task_id": tid,
                        "agent_id": adapter.id,
                        "pid": pid_int,
                        "status": cur_status,
                        "spec": spec,
                        "meta": meta,
                    }
                )
                continue

            # Case 3: runner pid is dead (or PID reused by an unrelated process) and no result.json -> crashed cleanup
            unlink_transient_secrets(det_dir)
            if self.tool_permissions:
                expire_dispatch = getattr(self.tool_permissions, "expire_for_dispatch", None)
                if callable(expire_dispatch):
                    expire_dispatch(iid)
                expire_task = getattr(self.tool_permissions, "expire_for_task", None)
                if callable(expire_task) and tid:
                    expire_task(tid)
            meta["status"] = "interrupted"
            meta["consumed"] = True
            try:
                atomic_write_json(meta_path, meta)
            except OSError:
                pass
            summary["crashed"].append(
                {
                    "instance_id": iid,
                    "task_id": tid,
                    "agent_id": adapter.id,
                    "pid": pid_int,
                    "spec": spec,
                    "meta": meta,
                }
            )

        return summary

    def _start_persistent_handle(self, h: _PoolHandle, prompt: str, *, use_resume: bool) -> None:
        _, plan = self._build_launch_for_handle(h, prompt, use_resume=use_resume)
        stderr_path = os.path.join(h.run_dir, f"{h.instance.agent_id}_stderr.log")
        try:
            proc = subprocess.Popen(
                plan.cmd,
                cwd=plan.cwd,
                env=plan.env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                start_new_session=True,
            )
        except OSError:
            h.cleanup_settings_dir()
            raise

        with h.lock:
            h.proc = proc
            h.cwd = plan.cwd
        stderr_reader = capture_stderr(proc, stderr_path, self._scrub)
        if plan.stdin_payload is not None:
            with h.lock:
                try:
                    proc.stdin.write(plan.stdin_payload)
                    proc.stdin.flush()
                except (OSError, ValueError):
                    pass

        reader = threading.Thread(
            target=self._persistent_reader_loop,
            args=(h, proc, stderr_reader, stderr_path),
            daemon=True,
            name=f"fulcrum-pool-read-{h.instance.instance_id[-6:]}",
        )
        h.reader_thread = reader
        reader.start()
        threading.Thread(
            target=self._persistent_watchdog_loop,
            args=(h, proc),
            daemon=True,
            name=f"fulcrum-pool-guard-{h.instance.instance_id[-6:]}",
        ).start()

    def _persistent_watchdog_loop(self, h: _PoolHandle, proc: subprocess.Popen) -> None:
        max_wall = min(float(self.worker_max_wall_sec), float(self.config.runtime.get("timeout_sec", 3600)))
        idle_limit = float(self.worker_idle_timeout_sec)
        perm_wait_since = 0.0
        while not h.done_ev.wait(0.05):
            if proc.poll() is not None:
                kill_process_group(proc.pid)
                break
            now_mono = awake_clock()
            has_pending = self.has_pending_permissions(h.instance.instance_id)
            timed_out_reason = ""
            close_stdin = False
            with h.lock:
                waiting_perm = has_pending or bool(h.pending_permissions)
                if waiting_perm:
                    if perm_wait_since <= 0.0:
                        perm_wait_since = now_mono
                    h.last_output_mono = now_mono
                    continue
                elif perm_wait_since > 0.0:
                    waited = max(0.0, now_mono - perm_wait_since)
                    perm_wait_since = 0.0
                    h.batch_start += waited
                    h.wall_start_mono += waited
                    h.last_output_mono = now_mono

                if h.inflight_turns > 0:
                    if now_mono - h.wall_start_mono >= max_wall:
                        timed_out_reason = f"worker_max_wall_sec exceeded ({now_mono - h.wall_start_mono:.1f}s >= {max_wall:.1f}s)"
                    elif now_mono - h.last_output_mono >= idle_limit:
                        timed_out_reason = f"worker_idle_timeout_sec exceeded ({now_mono - h.last_output_mono:.1f}s >= {idle_limit:.1f}s)"
                    if timed_out_reason:
                        h.timeout_reason = timed_out_reason
                        h.done_ev.set()
                    else:
                        continue
                else:
                    if h.instance.keep_open:
                        continue
                    if self.idle_warm_sec > 0 and now_mono - h.idle_since >= self.idle_warm_sec:
                        h.done_ev.set()
                        close_stdin = True

            if timed_out_reason:
                self._cancel_handle_permissions(h)
                terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)
                break
            if close_stdin:
                if proc.stdin and not proc.stdin.closed:
                    try:
                        proc.stdin.close()
                    except Exception:
                        pass
                break

    def _record_event(self, h: _PoolHandle, ev: StreamEvent) -> None:
        scrubbed = StreamEvent(
            seat_id=ev.seat_id or h.instance.instance_id,
            seat_name=ev.seat_name or h.seat_name,
            task_id=ev.task_id or h.instance.task_id,
            kind=ev.kind,
            summary=self._scrub(ev.summary),
            detail=dict(ev.detail or {}),
            timestamp=ev.timestamp,
            instance_id=ev.instance_id or h.instance.instance_id,
        )
        with h.lock:
            h.events.append(scrubbed)
            h.last_output_wall = max(h.last_output_wall, float(scrubbed.timestamp or time.time()))
            if scrubbed.kind == "tool_use":
                h.current_tool = scrubbed.summary[:160]
                h.tool_calls_count += 1
            elif scrubbed.kind in ("tool_result", "done"):
                h.current_tool = ""
            cb = h.on_event
        if cb:
            cb(scrubbed)

    def _session_for_handle(self, h: _PoolHandle) -> SessionRecord:
        if h.session is not None:
            return h.session
        inst = h.instance
        chief_id = self.config.chief.id if getattr(self.config, "chief", None) else "chief"
        return SessionRecord(
            task_id=inst.task_id or inst.instance_id,
            seat_id=inst.profile_id or inst.agent_id,
            seat_name=h.seat_name or inst.profile_id or inst.agent_id,
            session_id=inst.session_id,
            title=inst.profile_id or f"{inst.agent_id} instance",
            source_adapter="web",
            channel_id=f"web:{chief_id}",
            status=inst.status,
            conversational=False,
            instance_id=inst.instance_id,
            agent_id=inst.agent_id,
            model=inst.model,
            effort=inst.effort,
            keep_open=inst.keep_open,
            profile_id=inst.profile_id,
        )

    def _handle_control_request(self, h: _PoolHandle, proc: subprocess.Popen, event: Dict[str, Any]) -> None:
        req = event.get("request") or {}
        rid = event.get("request_id")
        if not isinstance(rid, str) or not isinstance(req, dict):
            return
        inputs = req.get("input")
        tool = req.get("tool_name")
        did = new_id("tool")
        with h.lock:
            if rid in h.pending_permissions:
                return
            if not h.pending_permissions:
                h.permission_wait_start = awake_clock()
            h.pending_permissions[rid] = did

        def respond(allow: bool, message: str = "负责人拒绝了这一次工具调用。") -> bool:
            with h.lock:
                if h.finish_permission(rid) != did:
                    return False
                if h.aborted or h.done_ev.is_set() or proc.poll() is not None or not proc.stdin or proc.stdin.closed:
                    return False
                answer = (
                    {"behavior": "allow", "updatedInput": inputs}
                    if allow
                    else {"behavior": "deny", "message": message}
                )
                frame = {
                    "type": "control_response",
                    "response": {
                        "subtype": "success",
                        "request_id": rid,
                        "response": answer,
                    },
                }
                try:
                    proc.stdin.write(json.dumps(frame, ensure_ascii=False) + "\n")
                    proc.stdin.flush()
                    return True
                except (OSError, ValueError):
                    return False

        if (
            req.get("subtype") != "can_use_tool"
            or not isinstance(inputs, dict)
            or not isinstance(tool, str)
            or not self.tool_permissions
            or h.instance.permission_mode not in ("safe", "managed")
        ):
            respond(False, "当前席位不支持此工具请求。")
            return
        cwd = h.cwd or h.instance.workspace
        h_scope = normalize_session_scope(h.instance.session_scope)
        is_ext_ro = h_scope == "external_readonly"
        if self.config.runtime.get("l3_guardrails", True) or is_ext_ro:
            hit = check_tool_invocation(
                tool,
                inputs,
                collect_protected_paths(self.config),
                cwd=cwd,
                readable_reports="" if is_ext_ro else (self.config.reports_dir if h.is_chief else ""),
                session_scope=h_scope,
                read_only=is_ext_ro,
            )
            if hit:
                respond(False, f"L3 guardrail blocked: {hit[0]}")
                return
        self.tool_permissions.request(did, self._session_for_handle(h), cwd, tool, inputs, respond)

    def _persistent_reader_loop(
        self,
        h: _PoolHandle,
        proc: subprocess.Popen,
        stderr_reader: threading.Thread,
        stderr_path: str,
    ) -> None:
        transcript_path = os.path.join(h.run_dir, "stream.jsonl")
        h_scope = normalize_session_scope(h.instance.session_scope)
        is_ext_ro = h_scope == "external_readonly"
        guard_enabled = (bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro) and not h.adapter.capabilities.supports_pretool_hook
        protected_paths = collect_protected_paths(self.config) if guard_enabled else []
        turn_events: List[StreamEvent] = []
        l3_blocked: Optional[Tuple[str, str]] = None
        stop_reading = False
        try:
            assert proc.stdout is not None
            with stream_transcript(transcript_path) as append_transcript:
                for raw_line in iter(proc.stdout.readline, ""):
                    with h.lock:
                        h.last_output_mono = awake_clock()
                    append_transcript(self._scrub(raw_line))
                    parsed = h.adapter.parse_stream_line(
                        raw_line,
                        seat_id=h.instance.instance_id,
                        seat_name=h.seat_name,
                        task_id=h.instance.task_id,
                    )
                    for ev in parsed:
                        detail = ev.detail or {}
                        if detail.get("session_id"):
                            h.instance.session_id = str(detail["session_id"])
                        if detail.get("control_type") == "control_request":
                            self._handle_control_request(h, proc, detail.get("raw_event") or {})
                            continue
                        if detail.get("control_type") == "control_cancel_request" and isinstance(detail.get("request_id"), str):
                            self._cancel_handle_permissions(h, detail["request_id"])
                            continue
                        if guard_enabled and ev.kind == "tool_use":
                            tool_name = str(detail.get("tool") or "tool")
                            tool_input = detail.get("input") or detail.get("item") or {"command": detail.get("command") or ""}
                            hit = check_tool_invocation(
                                tool_name,
                                tool_input if isinstance(tool_input, dict) else {"command": str(tool_input)},
                                protected_paths=protected_paths,
                                cwd=h.cwd or h.instance.workspace,
                                readable_reports="" if is_ext_ro else (self.config.reports_dir if h.is_chief else ""),
                                session_scope=h_scope,
                                read_only=is_ext_ro,
                            )
                            if hit:
                                l3_blocked = hit
                                self._record_event(
                                    h,
                                    StreamEvent(
                                        seat_id=h.instance.instance_id,
                                        seat_name=h.seat_name,
                                        task_id=h.instance.task_id,
                                        kind="l3_blocked",
                                        summary=f"L3 guardrail blocked `{hit[0]}`: {self._scrub(hit[1])}",
                                        detail={"rule_id": hit[0], "snippet": self._scrub(hit[1])},
                                    ),
                                )
                                kill_process_group(proc.pid)
                                stop_reading = True
                                break
                        turn_events.append(ev)
                        self._record_event(h, ev)
                        if ev.kind in ("done", "error") and "raw_event" in detail:
                            self._cancel_handle_permissions(h)
                            outcome = h.adapter.extract_result(turn_events)
                            outcome.text = self._scrub(outcome.text)
                            outcome.error_detail = self._scrub(outcome.error_detail)
                            turn_events = []
                            with h.lock:
                                if outcome.queued_turn_count is not None:
                                    h.inflight_turns = max(0, outcome.queued_turn_count)
                                else:
                                    h.inflight_turns = max(0, h.inflight_turns - 1)
                                finished = h.inflight_turns == 0
                                if finished:
                                    h.idle_since = awake_clock()
                                    h.instance.last_active_at = time.time()
                                    if outcome.session_id:
                                        h.instance.session_id = outcome.session_id
                                    if outcome.usage and int(outcome.usage.get("ctx_tokens") or 0) > 0:
                                        h.instance.ctx_tokens = int(outcome.usage["ctx_tokens"])
                                    if not outcome.is_error:
                                        h.instance.turn_count += 1
                                        h.instance.last_result = outcome.text
                                        h.instance.last_error = ""
                                    else:
                                        h.instance.last_error = outcome.error_detail or outcome.text
                                    can_warm = (not outcome.is_error) and (h.instance.keep_open or self.idle_warm_sec > 0)
                                    h.instance.status = (
                                        "warm_standby" if can_warm else ("failed" if outcome.is_error else "done")
                                    )
                                    cb = h.on_complete
                                    h.turn_done_ev.set()
                                else:
                                    can_warm = True
                                    cb = None
                            if finished and cb:
                                cb(h.instance, outcome)
                            if finished and not can_warm:
                                with h.lock:
                                    if h.inflight_turns == 0:
                                        h.done_ev.set()
                                        if proc.stdin and not proc.stdin.closed:
                                            try:
                                                proc.stdin.close()
                                            except Exception:
                                                pass
                                        stop_reading = True
                                        break
                    if stop_reading:
                        break
        finally:
            h.done_ev.set()
            self._cancel_handle_permissions(h)
            if proc.stdin and not proc.stdin.closed:
                try:
                    proc.stdin.close()
                except Exception:
                    pass
            try:
                proc.wait(timeout=6)
            except subprocess.TimeoutExpired:
                kill_process_group(proc.pid)
            if proc.stdout and not proc.stdout.closed:
                try:
                    proc.stdout.close()
                except Exception:
                    pass
            try:
                stderr_reader.join(timeout=2)
            except Exception:
                pass
            h.cleanup_settings_dir()
            undelivered = False
            slot_freed = False
            cb = None
            outcome_to_send: Optional[TurnOutcome] = None
            with h.lock:
                if h.proc is proc:
                    h.proc = None
                if not h.aborted and h.inflight_turns > 0:
                    undelivered = True
                    h.inflight_turns = 0
                    if l3_blocked:
                        rule_id, snippet = l3_blocked
                        msg = (
                            f"🛑 [L3 Guardrail Blocked: {rule_id}]\n"
                            f"CLI reported a prohibited operation: `{self._scrub(snippet)}`. Execution stopped."
                        )
                        h.instance.status = "failed"
                        h.instance.last_error = msg
                        outcome_to_send = TurnOutcome(
                            text=msg, is_error=True, error_detail=msg, used_tool=True, turn_completed=False
                        )
                    elif h.timeout_reason:
                        msg = f"Execution timed out: {h.timeout_reason}"
                        h.instance.status = "timeout"
                        h.instance.last_error = msg
                        outcome_to_send = TurnOutcome(
                            text=msg, is_error=True, error_detail=msg, turn_completed=False
                        )
                    else:
                        rc = proc.returncode if proc.returncode is not None else -1
                        err_tail = self._scrub(stderr_tail(stderr_path, 800)) or f"Agent exited with code {rc}"
                        h.instance.status = "failed"
                        h.instance.last_error = err_tail
                        outcome_to_send = TurnOutcome(
                            text=err_tail, is_error=True, error_detail=err_tail, turn_completed=False
                        )
                    h.instance.last_active_at = time.time()
                    cb = h.on_complete
                    h.turn_done_ev.set()
                    if not h.instance.keep_open:
                        slot_freed = True
                elif not h.aborted and h.instance.status == "warm_standby":
                    h.instance.status = "idle" if h.instance.keep_open else "done"
                    h.turn_done_ev.set()
                    if not h.instance.keep_open:
                        slot_freed = True
                elif not h.aborted and h.instance.status in ("done", "failed") and not h.instance.keep_open:
                    slot_freed = True
            if undelivered and cb and outcome_to_send is not None:
                cb(h.instance, outcome_to_send)
            if slot_freed:
                self._notify_slot_freed()

    def _single_turn_drain_loop(self, h: _PoolHandle, prompt: str, use_resume: bool) -> None:
        cur_prompt = prompt
        cur_resume = use_resume
        while True:
            self._execute_single_turn(h, cur_prompt, use_resume=cur_resume)
            with h.lock:
                if h.aborted or not h.queue:
                    return
                nxt_prompt, nxt_ev, nxt_done = h.queue.popleft()
                if nxt_ev is not None:
                    h.on_event = nxt_ev
                if nxt_done is not None:
                    h.on_complete = nxt_done
                now_wall = time.time()
                h.inflight_turns = 1
                h.started_wall = now_wall
                h.last_output_wall = now_wall
                h.current_tool = ""
                h.turn_done_ev.clear()
                h.instance.status = "running"
                h.instance.last_active_at = now_wall
                cur_prompt = nxt_prompt
                cur_resume = bool(h.adapter.capabilities.supports_resume and h.instance.session_id and h.instance.turn_count > 0)

    def _execute_single_turn(self, h: _PoolHandle, prompt: str, *, use_resume: bool) -> None:
        stderr_path = os.path.join(h.run_dir, f"{h.instance.agent_id}_stderr.log")
        transcript_path = os.path.join(h.run_dir, "stream.jsonl")
        h_scope = normalize_session_scope(h.instance.session_scope)
        is_ext_ro = h_scope == "external_readonly"
        guard_enabled = (bool(self.config.runtime.get("l3_guardrails", True)) or is_ext_ro) and not h.adapter.capabilities.supports_pretool_hook
        protected_paths = collect_protected_paths(self.config) if guard_enabled else []
        turn_events: List[StreamEvent] = []
        l3_blocked: Optional[Tuple[str, str]] = None
        proc: Optional[subprocess.Popen] = None
        stderr_reader: Optional[threading.Thread] = None
        timed_out = threading.Event()
        watchdog_stop = threading.Event()
        watchdog_thread: Optional[threading.Thread] = None
        rc = -1

        try:
            _, plan = self._build_launch_for_handle(h, prompt, use_resume=use_resume)
            stdin_file = None
            if plan.stdin_mode == "temp_file" and plan.stdin_payload is not None:
                stdin_file = tempfile.TemporaryFile()
                stdin_file.write(plan.stdin_payload.encode("utf-8"))
                stdin_file.seek(0)
                stdin_arg: Any = stdin_file
            elif plan.stdin_mode == "pipe":
                stdin_arg = subprocess.PIPE
            else:
                stdin_arg = subprocess.DEVNULL

            try:
                with h.lock:
                    if h.aborted:
                        return
                    proc = subprocess.Popen(
                        plan.cmd,
                        cwd=plan.cwd,
                        env=plan.env,
                        stdin=stdin_arg,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        bufsize=1,
                        start_new_session=True,
                    )
                    h.proc = proc
            finally:
                if stdin_file is not None:
                    stdin_file.close()

            if plan.stdin_mode == "pipe" and proc.stdin is not None:
                if plan.stdin_payload:
                    try:
                        proc.stdin.write(plan.stdin_payload)
                        proc.stdin.flush()
                    except (OSError, ValueError):
                        pass
                try:
                    proc.stdin.close()
                except Exception:
                    pass

            stderr_reader = capture_stderr(proc, stderr_path, self._scrub)
            max_wall = min(float(self.worker_max_wall_sec), float(self.config.runtime.get("timeout_sec", 3600)))
            idle_limit = float(self.worker_idle_timeout_sec)
            now_start = awake_clock()
            with h.lock:
                h.wall_start_mono = now_start
                h.last_output_mono = now_start
                h.timeout_reason = ""

            def _single_watchdog() -> None:
                perm_wait_since = 0.0
                while not watchdog_stop.wait(0.05):
                    if proc is None or proc.poll() is not None:
                        break
                    now_mono = awake_clock()
                    has_pending = self.has_pending_permissions(h.instance.instance_id)
                    reason = ""
                    with h.lock:
                        waiting_perm = has_pending or bool(h.pending_permissions)
                        if waiting_perm:
                            if perm_wait_since <= 0.0:
                                perm_wait_since = now_mono
                            h.last_output_mono = now_mono
                            continue
                        elif perm_wait_since > 0.0:
                            waited = max(0.0, now_mono - perm_wait_since)
                            perm_wait_since = 0.0
                            h.wall_start_mono += waited
                            h.last_output_mono = now_mono
                        if now_mono - h.wall_start_mono >= max_wall:
                            reason = f"worker_max_wall_sec exceeded ({now_mono - h.wall_start_mono:.1f}s >= {max_wall:.1f}s)"
                        elif now_mono - h.last_output_mono >= idle_limit:
                            reason = f"worker_idle_timeout_sec exceeded ({now_mono - h.last_output_mono:.1f}s >= {idle_limit:.1f}s)"
                        if reason:
                            h.timeout_reason = reason
                    if reason:
                        timed_out.set()
                        self._cancel_handle_permissions(h)
                        terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)
                        break

            watchdog_thread = threading.Thread(
                target=_single_watchdog,
                daemon=True,
                name=f"fulcrum-single-guard-{h.instance.instance_id[-6:]}",
            )
            watchdog_thread.start()

            assert proc.stdout is not None
            with stream_transcript(transcript_path) as append_transcript:
                for raw_line in iter(proc.stdout.readline, ""):
                    with h.lock:
                        h.last_output_mono = awake_clock()
                    append_transcript(self._scrub(raw_line))
                    parsed = h.adapter.parse_stream_line(
                        raw_line,
                        seat_id=h.instance.instance_id,
                        seat_name=h.seat_name,
                        task_id=h.instance.task_id,
                    )
                    for ev in parsed:
                        detail = ev.detail or {}
                        if detail.get("session_id"):
                            h.instance.session_id = str(detail["session_id"])
                        if (guard_enabled or normalize_session_scope(h.instance.session_scope) == "external_readonly") and ev.kind == "tool_use":
                            tool_name = str(detail.get("tool") or "tool")
                            tool_input = detail.get("input") or detail.get("item") or {"command": detail.get("command") or ""}
                            h_scope = normalize_session_scope(h.instance.session_scope)
                            is_ext_ro = h_scope == "external_readonly"
                            hit = check_tool_invocation(
                                tool_name,
                                tool_input if isinstance(tool_input, dict) else {"command": str(tool_input)},
                                protected_paths=protected_paths or collect_protected_paths(self.config),
                                cwd=h.instance.workspace,
                                readable_reports="" if is_ext_ro else (self.config.reports_dir if h.is_chief else ""),
                                session_scope=h_scope,
                                read_only=is_ext_ro,
                            )
                            if hit:
                                l3_blocked = hit
                                self._record_event(
                                    h,
                                    StreamEvent(
                                        seat_id=h.instance.instance_id,
                                        seat_name=h.seat_name,
                                        task_id=h.instance.task_id,
                                        kind="l3_blocked",
                                        summary=f"L3 guardrail blocked `{hit[0]}`: {self._scrub(hit[1])}",
                                        detail={"rule_id": hit[0], "snippet": self._scrub(hit[1])},
                                    ),
                                )
                                kill_process_group(proc.pid)
                                break
                        turn_events.append(ev)
                        self._record_event(h, ev)
                    if l3_blocked:
                        break

            try:
                rc = proc.wait(timeout=max(5.0, self.kill_grace_sec + 2.0))
            except subprocess.TimeoutExpired:
                terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)
                timed_out.set()
                rc = -1
        except Exception as exc:
            if proc is not None and proc.poll() is None:
                terminate_process_group(proc.pid, grace_sec=self.kill_grace_sec)
            err_msg = self._scrub(str(exc))
            with h.lock:
                h.inflight_turns = 0
                h.instance.status = "failed"
                h.instance.last_error = err_msg
                h.instance.last_active_at = time.time()
                cb = h.on_complete
                h.turn_done_ev.set()
                freed = not h.instance.keep_open
            if cb and not h.aborted:
                cb(h.instance, TurnOutcome(text=err_msg, is_error=True, error_detail=err_msg, turn_completed=False))
            if freed:
                self._notify_slot_freed()
            return
        finally:
            watchdog_stop.set()
            if watchdog_thread is not None:
                watchdog_thread.join(timeout=1.0)
            if proc is not None and proc.stdout and not proc.stdout.closed:
                try:
                    proc.stdout.close()
                except Exception:
                    pass
            if stderr_reader is not None:
                try:
                    stderr_reader.join(timeout=2)
                except Exception:
                    pass
            with h.lock:
                if h.proc is proc:
                    h.proc = None

        if h.aborted:
            return

        if l3_blocked:
            rule_id, snippet = l3_blocked
            msg = (
                f"🛑 [L3 Guardrail Blocked: {rule_id}]\n"
                f"CLI reported a prohibited operation: `{self._scrub(snippet)}`. Execution stopped."
            )
            outcome = TurnOutcome(text=msg, is_error=True, error_detail=msg, used_tool=True, turn_completed=False)
        else:
            outcome = h.adapter.extract_result(turn_events)
            err_tail = self._scrub(stderr_tail(stderr_path, 1200))
            if timed_out.is_set():
                outcome.is_error = True
                reason_txt = h.timeout_reason or "Execution timed out"
                outcome.error_detail = (outcome.error_detail + "\n" if outcome.error_detail else "") + f"Execution timed out: {reason_txt}"
            elif rc != 0:
                outcome.is_error = True
                detail_msg = outcome.error_detail or err_tail or f"{h.instance.agent_id} exited with code {rc}"
                outcome.error_detail = detail_msg
                if not outcome.text:
                    outcome.text = detail_msg
            outcome.text = self._scrub(outcome.text)
            outcome.error_detail = self._scrub(outcome.error_detail)

        with h.lock:
            h.inflight_turns = 0
            h.idle_since = awake_clock()
            h.instance.last_active_at = time.time()
            if outcome.session_id:
                h.instance.session_id = outcome.session_id
            if outcome.usage and int(outcome.usage.get("ctx_tokens") or 0) > 0:
                h.instance.ctx_tokens = int(outcome.usage["ctx_tokens"])
            if outcome.is_error:
                h.instance.status = "timeout" if timed_out.is_set() else "failed"
                h.instance.last_error = outcome.error_detail or outcome.text
            else:
                h.instance.turn_count += 1
                h.instance.last_result = outcome.text
                h.instance.last_error = ""
                h.instance.status = "idle" if h.instance.keep_open else "done"
            cb = h.on_complete
            freed = (not h.queue) and (not h.instance.keep_open)
            if not h.queue:
                h.turn_done_ev.set()
        if cb:
            cb(h.instance, outcome)
        if freed:
            self._notify_slot_freed()


class CompositeRuntime(BaseAgentRuntime):
    """
    Heterogeneous runtime router backed by `AgentCliRegistry` and dynamic `WorkerPool`.

    In Phase 1, delegates `claude-code` and `codex` seats to their specialized runtimes
    (preserving 5-min warm standby, L3 PreToolUse hooks, live_inject, and OS sandboxes)
    while routing any additional registered CLI adapter (e.g. `gemini` or custom adapters)
    transparently through `WorkerPool`.
    """

    def __init__(
        self,
        config: FulcrumConfig,
        gateway_manager: GatewayManager,
        registry: Optional[AgentCliRegistry] = None,
    ) -> None:
        self.config = config
        self.gateway = gateway_manager
        self.registry = registry or create_default_registry()
        claude_adapter = self.registry.get("claude")
        codex_adapter = self.registry.get("codex")
        self.claude = ClaudeCodeRuntime(
            config,
            gateway_manager,
            adapter=claude_adapter if isinstance(claude_adapter, ClaudeCodeAdapter) else None,
        )
        self.codex = CodexRuntime(
            config,
            gateway_manager,
            adapter=codex_adapter if isinstance(codex_adapter, CodexAdapter) else None,
        )
        self.pool = WorkerPool(config, gateway_manager, self.registry)
        self._seat_instances: Dict[str, str] = {}
        self._slot_meta: Dict[str, Tuple[str, str]] = {}
        self._seat_lock = threading.RLock()

    def set_tool_permissions(self, tool_permissions: Any) -> None:
        self.claude.tool_permissions = tool_permissions
        self.pool.tool_permissions = tool_permissions

    def set_keep_open(self, key: str, enabled: bool) -> bool:
        return self.claude.set_keep_open(key, enabled)

    def _matching_pool_slots_locked(self, key: str) -> List[str]:
        if key in self._seat_instances:
            return [key]
        return [
            slot
            for slot, iid in self._seat_instances.items()
            if iid == key
            or (slot in self._slot_meta and (self._slot_meta[slot][0] == key or self._slot_meta[slot][1] == key))
        ]

    def _for_seat(self, seat: AgentSeatConfig) -> Optional[BaseAgentRuntime]:
        provider = effective_runtime_provider(self.config, seat)
        if provider == "codex":
            return self.codex
        if provider in ("claude-code", "claude"):
            return self.claude
        return None

    def submit(
        self,
        *,
        seat: AgentSeatConfig,
        session: SessionRecord,
        prompt: str,
        system_prompt: str,
        work_dir: str,
        on_event: Callable[[StreamEvent], None],
        on_complete: Callable[[SessionRecord, str, bool], None],
        extra_dirs: Optional[List[str]] = None,
        writable_extra_dirs: Optional[List[str]] = None,
    ) -> str:
        legacy_rt = self._for_seat(seat)
        if legacy_rt is not None:
            return legacy_rt.submit(
                seat=seat,
                session=session,
                prompt=prompt,
                system_prompt=system_prompt,
                work_dir=work_dir,
                on_event=on_event,
                on_complete=on_complete,
                extra_dirs=extra_dirs,
                writable_extra_dirs=writable_extra_dirs,
            )

        # Route any third-party registered CLI adapter (e.g. gemini / mock adapter) via WorkerPool
        agent_id = effective_runtime_provider(self.config, seat)
        slot = session.execution_slot
        self.pool.tool_permissions = self.claude.tool_permissions

        def bridge_event(ev: StreamEvent) -> None:
            on_event(
                StreamEvent(
                    seat_id=seat.id,
                    seat_name=seat.name,
                    task_id=session.task_id,
                    kind=ev.kind,
                    summary=ev.summary,
                    detail=ev.detail,
                    timestamp=ev.timestamp,
                    instance_id=ev.instance_id or session.instance_id or "",
                )
            )

        def bridge_complete(inst: WorkerInstance, outcome: TurnOutcome) -> None:
            if outcome.session_id:
                session.session_id = outcome.session_id
            session.initialized = True
            if outcome.usage and int(outcome.usage.get("ctx_tokens") or 0) > 0:
                session.ctx_tokens = int(outcome.usage["ctx_tokens"])
            elif inst.ctx_tokens > 0:
                session.ctx_tokens = int(inst.ctx_tokens)
            if not outcome.is_error:
                session.turn_count += 1
            session.status = "failed" if outcome.is_error else ("warm_standby" if inst.status == "warm_standby" else "done")
            on_complete(session, outcome.text if not outcome.is_error else (outcome.error_detail or outcome.text), outcome.is_error)

        with self._seat_lock:
            existing_iid = self._seat_instances.get(slot)
        if existing_iid:
            existing = self.pool.get_instance(existing_iid)
            if existing and existing.task_id == session.task_id and existing.agent_id == self.registry.canonical_id(agent_id) and existing.status not in ("released", "stopped"):
                return self.pool.send(existing_iid, prompt, on_event=bridge_event, on_complete=bridge_complete)
            self.pool.release(existing_iid)

        inst = self.pool.spawn(
            agent_id=agent_id,
            prompt=prompt,
            profile_id=session.profile_id,
            model=session.model,
            effort=session.effort,
            workspace=work_dir,
            system_prompt=system_prompt,
            permission_mode=effective_permission_mode(self.config, seat),
            session_scope=normalize_session_scope(getattr(session, "session_scope", "owner")),
            exec_mode=getattr(session, "exec_mode", ""),
            keep_open=session.keep_open,
            gateway_slot=seat.gateway_id,
            task_id=session.task_id,
            session_id=session.session_id if session.initialized else "",
            instance_id=session.instance_id or "",
            is_chief=seat.is_chief,
            seat_name=seat.name,
            session=session,
            initial_turn_count=max(int(session.turn_count or 0), 1 if (session.initialized and session.session_id) else 0),
            extra_dirs=extra_dirs,
            writable_extra_dirs=writable_extra_dirs,
            on_event=bridge_event,
            on_complete=bridge_complete,
        )
        if not session.instance_id:
            session.instance_id = inst.instance_id
        with self._seat_lock:
            self._seat_instances[slot] = inst.instance_id
            self._slot_meta[slot] = (seat.id, session.task_id)
        return "resume" if session.initialized and session.session_id else "spawn"

    def stop_seat(self, seat_id: str) -> bool:
        a = self.claude.stop_seat(seat_id)
        b = self.codex.stop_seat(seat_id)
        c = False
        with self._seat_lock:
            slots = self._matching_pool_slots_locked(seat_id)
            iids: List[str] = []
            for slot in slots:
                iid = self._seat_instances.pop(slot, None)
                self._slot_meta.pop(slot, None)
                if iid:
                    iids.append(iid)
        for iid in iids:
            if self.pool.stop(iid):
                c = True
        return a or b or c

    def is_seat_busy(self, seat_id: str) -> bool:
        if self.claude.is_seat_busy(seat_id) or self.codex.is_seat_busy(seat_id):
            return True
        with self._seat_lock:
            iids = [self._seat_instances[s] for s in self._matching_pool_slots_locked(seat_id)]
        for iid in iids:
            inst = self.pool.get_instance(iid)
            if inst and inst.status in ("starting", "running"):
                return True
        return False

    def is_seat_warm(self, seat_id: str) -> bool:
        if self.claude.is_seat_warm(seat_id) or self.codex.is_seat_warm(seat_id):
            return True
        with self._seat_lock:
            iids = [self._seat_instances[s] for s in self._matching_pool_slots_locked(seat_id)]
        for iid in iids:
            inst = self.pool.get_instance(iid)
            if inst and inst.status == "warm_standby":
                return True
        return False

    def get_live_telemetry(self, key: str) -> Optional[Dict[str, Any]]:
        """Unified observer telemetry probe across ClaudeCodeRuntime, CodexRuntime, and WorkerPool."""
        tel = self.claude.get_live_telemetry(key)
        if tel is not None:
            return tel
        tel = self.codex.get_live_telemetry(key)
        if tel is not None:
            return tel
        with self._seat_lock:
            iids = [self._seat_instances[s] for s in self._matching_pool_slots_locked(key)]
        for iid in [key, *iids]:
            tel = self.pool.get_live_telemetry(iid)
            if tel is not None:
                return tel
        return None

    def send_live(self, key: str, content: str, *, sender: str = "owner") -> Tuple[bool, str, str]:
        """Unified 0-Token live stdin steering across active streaming ClaudeCodeRuntime and WorkerPool handles."""
        ok, method, detail = self.claude.send_live(key, content, sender=sender)
        if ok:
            return ok, method, detail
        if self.codex.is_seat_busy(key):
            return False, "", "live_inject_not_supported"
        with self._seat_lock:
            iids = [self._seat_instances[s] for s in self._matching_pool_slots_locked(key)]
        for iid in [key, *iids]:
            ok, method, detail = self.pool.send_live(iid, content, sender=sender)
            if ok or detail == "live_inject_not_supported":
                return ok, method, detail
        return False, "", detail or "instance_not_streaming"

    def shutdown(self, *, preserve_detached: bool = False) -> None:
        self.claude.shutdown()
        self.codex.shutdown()
        self.pool.shutdown(preserve_detached=preserve_detached)


def create_runtime(config: FulcrumConfig, gateway_manager: GatewayManager) -> BaseAgentRuntime:
    """Instantiates the heterogeneous CompositeRuntime supporting pluggable CLI adapters & WorkerPool."""
    return CompositeRuntime(config, gateway_manager)

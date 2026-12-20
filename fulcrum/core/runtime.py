"""Pluggable agent execution runtimes: Claude Code, OpenAI Codex CLI, and Heterogeneous Composite router."""

from __future__ import annotations

import abc
import collections
from contextlib import contextmanager
import json
import os
import re
import shlex
import signal
import subprocess
import tempfile
import threading
import time
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from fulcrum.config import DEFAULT_PERMISSION_MODE, AgentSeatConfig, FulcrumConfig, detect_claude_binary, detect_codex_binary
from fulcrum.core.gateway import GatewayManager, is_gateway_failover_error
from fulcrum.core.guardrails import (
    check_tool_invocation,
    collect_protected_paths,
    collect_runtime_secrets,
    normalize_permission_mode,
    redact_secrets,
)
from fulcrum.core.types import SessionRecord, StreamEvent, new_id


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


def effective_runtime_provider(config: FulcrumConfig, seat: AgentSeatConfig) -> str:
    p = (seat.runtime_provider or str(config.runtime.get("provider") or "claude-code")).strip().lower()
    return "codex" if p == "codex" else "claude-code"


def build_claude_permission_flags(permission_mode: str) -> List[str]:
    mode = normalize_permission_mode(permission_mode)
    if mode == "managed":
        return []  # Delegate tool permissions to the CLI configuration.
    if mode == "read_only":
        return ["--permission-mode", "plan", "--disallowedTools", "Bash,Edit,Write,NotebookEdit"]
    if mode == "full_auto":
        return ["--dangerously-skip-permissions"]
    # "safe": allow non-interactive workspace edits without disabling safety guardrails
    return ["--permission-mode", "acceptEdits"]


def build_codex_permission_flags(permission_mode: str) -> List[str]:
    mode = normalize_permission_mode(permission_mode)
    if mode == "managed":
        return []  # codex exec applies its own sandbox and approval settings.
    if mode == "read_only":
        return ["--sandbox", "read-only"]
    if mode == "full_auto":
        return ["--dangerously-bypass-approvals-and-sandbox"]
    # "safe": official Codex workspace-write OS sandbox
    return ["--sandbox", "workspace-write"]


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
        self.done_ev = threading.Event()
        self.aborted = False
        self.last_user_prompt = ""
        self.last_assistant_msg_id = ""
        self.failover_retried = False
        self.system_prompt = ""
        self.work_dir = ""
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

    def __init__(self, config: FulcrumConfig, gateway_manager: GatewayManager) -> None:
        self.config = config
        self.gateway = gateway_manager
        self.tool_permissions = None
        self._handles: Dict[str, _LiveHandle] = {}
        self._lock = threading.RLock()

    def is_seat_busy(self, seat_id: str) -> bool:
        with self._lock:
            h = self._handles.get(seat_id)
            if not h or not h.proc or h.proc.poll() is not None:
                return False
            with h.lock:
                return h.inflight_turns > 0

    def is_seat_warm(self, seat_id: str) -> bool:
        with self._lock:
            h = self._handles.get(seat_id)
            if not h or not h.proc or h.proc.poll() is not None:
                return False
            with h.lock:
                return h.inflight_turns == 0

    def stop_seat(self, seat_id: str) -> bool:
        with self._lock:
            h = self._handles.pop(seat_id, None)
        if not h:
            return False
        with h.lock:
            h.aborted = True
            h.done_ev.set()
            if h.proc:
                kill_process_group(h.proc.pid)
        return True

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
    ) -> str:
        with self._lock:
            if session.execution_slot != seat.id and session.execution_slot not in self._handles:
                planners = [h for h in self._handles.values() if h.session.execution_slot != h.seat.id]
                idle = [h for h in planners if h.session.status == "warm_standby" and not h.inflight_turns]
                if len(planners) >= 4 and idle:
                    self.stop_seat(min(idle, key=lambda h: h.idle_since).session.execution_slot)
            existing = self._handles.get(session.execution_slot)
            if existing and existing.proc and existing.proc.poll() is None:
                if (existing.session.task_id == session.task_id and existing.session.session_id == session.session_id
                        and existing.work_dir == work_dir and existing.system_prompt == system_prompt):
                    with existing.lock:
                        was_idle = existing.inflight_turns == 0
                        if was_idle:
                            existing.batch_start = awake_clock()
                            payload_txt = prompt
                            mode = "warm_wakeup"
                        else:
                            payload_txt = f"[Live follow-up injected during active turn]:\n{prompt}"
                            mode = "live_inject"
                        if not existing.done_ev.is_set() and self._write_stdin_unlocked(existing, payload_txt):
                            existing.session = session
                            existing.on_event = on_event
                            existing.on_complete = on_complete
                            existing.last_user_prompt = prompt
                            existing.inflight_turns += 1
                            return mode
                self.stop_seat(session.execution_slot)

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
        )
        return mode

    def _write_stdin_unlocked(self, h: _LiveHandle, content: str) -> bool:
        if not h.proc or not h.proc.stdin or h.proc.stdin.closed or h.proc.poll() is not None:
            return False
        line = json.dumps({"type": "user", "message": {"role": "user", "content": content}}, ensure_ascii=False)
        try:
            h.proc.stdin.write(line + "\n")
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
    ) -> None:
        perm_mode = effective_permission_mode(self.config, seat)
        # Retries and resumed turns share transcripts but each live process owns its hook/settings.
        settings_dir = tempfile.TemporaryDirectory(prefix="settings-", dir=run_dir)
        try:
            gw_slot, gw_model, settings_path, proc_env = self.gateway.materialize_runtime(
                settings_dir.name, preferred_slot=seat.gateway_id, permission_mode=perm_mode,
                readable_reports=self.config.reports_dir if seat.is_chief else ""
            )
        except Exception:
            settings_dir.cleanup()
            raise
        proc_env.update(FULCRUM_TASK_ID=session.task_id, FULCRUM_CONFIG=self.config.config_path)
        session.gateway_slot = gw_slot

        if seat.is_chief:
            os.makedirs(self.config.reports_dir, mode=0o700, exist_ok=True)
        configured_bin = str(self.config.runtime.get("claude_bin") or "claude")
        claude_bin = detect_claude_binary(configured_bin) or configured_bin
        cmd = [
            claude_bin,
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
            "--settings",
            settings_path,
            *(["--model", gw_model] if gw_slot else []),
            "--append-system-prompt",
            system_prompt,
            "--add-dir",
            work_dir,
            *(["--add-dir", self.config.reports_dir] if seat.is_chief else []),
            *build_claude_permission_flags(perm_mode),
            *(["--permission-prompt-tool", "stdio"] if self.tool_permissions and perm_mode in ("safe", "managed") else []),
        ]
        cwd = work_dir
        if use_resume and os.path.isfile(claude_session_jsonl_path(run_dir, session.session_id)):
            cwd = run_dir
        if use_resume:
            cmd.extend(["--resume", session.session_id])
        else:
            cmd.extend(["--session-id", session.session_id])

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
                if now - h.idle_since >= idle_warm_sec:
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
        if self.config.runtime.get("l3_guardrails", True):
            hit = check_tool_invocation(tool, inputs, collect_protected_paths(self.config), cwd=h.cwd,
                                        readable_reports=self.config.reports_dir if h.seat.is_chief else "")
            if hit:
                respond(False, f"L3 guardrail blocked: {hit[0]}")
                return
        self.tool_permissions.request(did, h.session, h.cwd, tool, inputs, respond)

    def _cancel_permissions(self, h, request_id=None):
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
                    self._handles.pop(h.session.execution_slot)

    def _read_handle(self, h: _LiveHandle, stderr_reader: threading.Thread, stderr_path: str) -> None:
        transcript_path = os.path.join(h.run_dir, "stream.jsonl")
        batch_results: List[str] = []
        batch_texts: List[str] = []
        pending_tools = {}
        needs_failover = False
        failover_reason = ""
        interrupted_mid_turn = False
        stream_error = ""
        needs_overflow_heal = False
        guard_enabled = bool(self.config.runtime.get("l3_guardrails", True))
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
                    if etype == "control_request":
                        self._permission_request(h, ev)
                    elif etype == "control_cancel_request" and isinstance(ev.get("request_id"), str):
                        self._cancel_permissions(h, ev["request_id"])
                    elif etype == "assistant":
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
                                        readable_reports=self.config.reports_dir if h.seat.is_chief else "",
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
                                self._emit(h, "tool_use", self._scrub(summary), {"tool": tname})
                            elif btype == "text" and blk.get("text"):
                                txt = self._scrub(str(blk["text"]).strip())
                                batch_texts.append(txt)
                                self._emit(h, "text", txt[:180], {})
                    elif etype == "user":
                        for block in (ev.get("message") or {}).get("content", []):
                            if not isinstance(block, dict) or block.get("type") != "tool_result":
                                continue
                            tool = pending_tools.pop(block.get("tool_use_id"), None)
                            if tool:
                                self._emit(h, "tool_result", (tool["command"] or tool["tool"])[:180],
                                           dict(tool, success=not bool(block.get("is_error"))))
                    elif etype == "result":
                        self._cancel_permissions(h)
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
                            h.failover_retried = False
                            batch_results = []
                            batch_texts = []
                            interrupted_mid_turn = False

                            max_mb = float(self.config.runtime.get("max_session_mb", 4.0))
                            max_turns = int(self.config.runtime.get("max_turns", 35))
                            can_warm = (
                                (h.session.conversational or (h.seat.is_chief and h.session.source_adapter == "kernel"))
                                and not is_err
                                and int(self.config.runtime.get("idle_warm_sec", 300)) > 0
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
                failover_retried=failover_retried, on_event=h.on_event, on_complete=h.on_complete, previous_handle=h,
            )
        except Exception as exc:
            h.session.status = "failed"
            if h.on_complete:
                h.on_complete(h.session, self._scrub(str(exc)), True)

    @staticmethod
    def _emit(h: _LiveHandle, kind: str, summary: str, detail: Dict[str, Any]) -> None:
        if h.on_event:
            h.on_event(
                StreamEvent(
                    seat_id=h.seat.id,
                    seat_name=h.seat.name,
                    task_id=h.session.task_id,
                    kind=kind,
                    summary=summary,
                    detail=detail,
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

    def __init__(self, config: FulcrumConfig, gateway_manager: GatewayManager) -> None:
        self.config = config
        self.gateway = gateway_manager
        self._procs: Dict[str, subprocess.Popen] = {}
        self._active: Dict[str, bool] = {}
        self._threads: Dict[str, threading.Thread] = {}
        self._aborted: Dict[str, bool] = {}
        self._queues: Dict[str, Deque[Tuple[Any, ...]]] = collections.defaultdict(collections.deque)
        self._last_charter: Dict[str, Tuple[str, str]] = {}
        self._lock = threading.RLock()

    def is_seat_busy(self, seat_id: str) -> bool:
        with self._lock:
            return bool(self._active.get(seat_id)) or bool(self._queues.get(seat_id))

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def stop_seat(self, seat_id: str) -> bool:
        with self._lock:
            self._aborted[seat_id] = True
            self._queues[seat_id].clear()
            p = self._procs.pop(seat_id, None)
            was_active = bool(self._active.get(seat_id))
        if p:
            kill_process_group(p.pid)
            return True
        return was_active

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
    ) -> str:
        run_dir = os.path.join(self.config.tasks_dir, session.task_id)
        os.makedirs(run_dir, mode=0o700, exist_ok=True)
        job = (seat, session, prompt, system_prompt, work_dir, run_dir, on_event, on_complete)
        with self._lock:
            if self._active.get(session.execution_slot):
                self._queues[session.execution_slot].append(job)
                return "queued"
            self._active[session.execution_slot] = True
            self._aborted[session.execution_slot] = False

            thread = threading.Thread(target=self._drain_seat_loop, args=(session.execution_slot, job),
                                      daemon=True, name=f"fulcrum-codex-{seat.id}")
            self._threads[session.execution_slot] = thread
            mode = "resume" if session.initialized and session.session_id else "spawn"
            thread.start()
        return mode

    def _drain_seat_loop(self, seat_id: str, job: Tuple[Any, ...]) -> None:
        while True:
            seat, session, prompt, system_prompt, work_dir, run_dir, on_event, on_complete = job
            try:
                self._run_turn(seat, session, prompt, system_prompt, work_dir, run_dir,
                               bool(session.initialized and session.session_id), False, on_event, on_complete)
            except Exception as exc:
                if not self._aborted.get(seat_id):
                    session.status = "failed"
                    on_complete(session, self._scrub(str(exc)), True)
            with self._lock:
                if not self._queues[seat_id]:
                    self._active.pop(seat_id, None)
                    self._aborted.pop(seat_id, None)
                    self._queues.pop(seat_id, None)
                    self._threads.pop(seat_id, None)
                    return
                self._aborted[seat_id] = False
                job = self._queues[seat_id].popleft()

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
    ) -> None:
        perm_mode = effective_permission_mode(self.config, seat)
        gw_slot, gw_model, _settings_path, proc_env = self.gateway.materialize_runtime(
            run_dir, preferred_slot=seat.gateway_id, provider="codex", permission_mode=perm_mode
        )
        proc_env.update(FULCRUM_TASK_ID=session.task_id, FULCRUM_CONFIG=self.config.config_path)
        session.gateway_slot = gw_slot

        configured_bin = str(self.config.runtime.get("codex_bin") or "codex")
        codex_bin = detect_codex_binary(configured_bin) or configured_bin
        cmd = [codex_bin, "exec", *build_codex_permission_flags(perm_mode)]
        if gw_slot:
            cmd.extend([
                "-c", 'model_provider="fulcrum"',
                "-c", 'model_providers.fulcrum.name="Fulcrum"',
                "-c", f"model_providers.fulcrum.base_url={json.dumps(proc_env['OPENAI_BASE_URL'], ensure_ascii=False)}",
                "-c", 'model_providers.fulcrum.wire_api="responses"',
                "-c", 'model_providers.fulcrum.env_key="CODEX_API_KEY"',
            ])
        # A resumed thread may predate this daemon or an edit to the seat's prompt file.
        previous = self._last_charter.pop(seat.id, None)
        full_prompt = prompt
        if not use_resume or previous != (session.session_id, system_prompt):
            full_prompt = f"[System Charter]\n{system_prompt}\n\n[User Instruction]\n{prompt}"
        if use_resume:
            cmd.extend(["resume", session.session_id])
        else:
            cmd.extend(["-C", work_dir])
        cmd.extend(["--json", "--skip-git-repo-check"])
        if gw_slot:
            cmd.extend(["-m", gw_model])
        cmd.append("-")

        stderr_path = os.path.join(run_dir, "codex_stderr.log")
        transcript_path = os.path.join(run_dir, "stream.jsonl")
        agent_messages: List[str] = []
        turn_completed = False
        used_tool = False
        had_failure_event = False
        failure_messages: List[str] = []
        l3_blocked: Optional[Tuple[str, str]] = None
        guard_enabled = bool(self.config.runtime.get("l3_guardrails", True))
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
        stderr_reader = capture_stderr(proc, stderr_path, self._scrub)

        timed_out = threading.Event()
        def expire():
            timed_out.set()
            kill_process_group(proc.pid)
        watchdog = threading.Timer(int(self.config.runtime.get("timeout_sec", 1800)), expire)
        watchdog.daemon = True
        watchdog.start()
        rc = -1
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
                    if etype == "thread.started" and ev.get("thread_id"):
                        session.session_id = str(ev["thread_id"])
                        session.initialized = True
                    elif etype == "turn.completed":
                        turn_completed = True
                    elif etype in ("item.completed", "item.started"):
                        item = ev.get("item") or {}
                        itype = str(item.get("type") or "")
                        if itype == "agent_message" and item.get("text"):
                            txt = self._scrub(str(item["text"]).strip())
                            agent_messages.append(txt)
                            on_event(
                                StreamEvent(
                                    seat_id=seat.id,
                                    seat_name=seat.name,
                                    task_id=session.task_id,
                                    kind="text",
                                    summary=txt[:180],
                                )
                            )
                        elif itype in ("command_execution", "mcp_tool_call", "file_change"):
                            used_tool = True
                            cmd_str = str(item.get("command") or item.get("tool") or item.get("path") or itype)
                            if guard_enabled:
                                hit = check_tool_invocation(itype, item, protected_paths=protected_paths, cwd=work_dir,
                                        readable_reports=self.config.reports_dir if seat.is_chief else "")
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
                                        )
                                    )
                                    kill_process_group(proc.pid)
                                    break
                            if etype == "item.completed" and itype == "command_execution":
                                code = item.get("exit_code")
                                try:
                                    words = shlex.split(cmd_str)
                                except ValueError:
                                    words = []
                                command = (words[2] if len(words) == 3 and os.path.basename(words[0]) in ("sh", "zsh", "bash")
                                           and words[1] in ("-c", "-lc") else cmd_str)
                                on_event(StreamEvent(seat.id, seat.name, session.task_id, "tool_result",
                                    self._scrub(cmd_str)[:180], {"command": self._scrub(command),
                                    "exit_code": code, "success": type(code) is int and code == 0}))
                            on_event(
                                StreamEvent(
                                    seat_id=seat.id,
                                    seat_name=seat.name,
                                    task_id=session.task_id,
                                    kind="tool_use",
                                    summary=self._scrub(f"{itype}: {' '.join(cmd_str.split())[:80]}"),
                                )
                            )
                    elif etype in ("error", "turn.failed"):
                        had_failure_event = True
                        msg = str(ev.get("message") or (ev.get("error") or {}).get("message") or ev)[:400]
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
                    self._run_turn(seat, session, retry_prompt, system_prompt, work_dir, run_dir,
                                   session.initialized, True, on_event, on_complete)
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
        self._last_charter[seat.id] = (session.session_id, system_prompt)
        final_text = "\n\n".join(agent_messages) if agent_messages else "(completed with no text output)"
        if seat.is_chief and agent_messages:
            final_text = agent_messages[-1]
        on_complete(session, final_text, False)


class CompositeRuntime(BaseAgentRuntime):
    """
    Heterogeneous runtime router that dispatches each seat to its configured local CLI engine
    (`claude-code` or `codex`), allowing mixed fleets (e.g. Chief=Claude, Worker A=Claude, Worker B=Codex).
    """

    def __init__(self, config: FulcrumConfig, gateway_manager: GatewayManager) -> None:
        self.config = config
        self.gateway = gateway_manager
        self.claude = ClaudeCodeRuntime(config, gateway_manager)
        self.codex = CodexRuntime(config, gateway_manager)

    def _for_seat(self, seat: AgentSeatConfig) -> BaseAgentRuntime:
        if effective_runtime_provider(self.config, seat) == "codex":
            return self.codex
        return self.claude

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
        return self._for_seat(seat).submit(
            seat=seat,
            session=session,
            prompt=prompt,
            system_prompt=system_prompt,
            work_dir=work_dir,
            on_event=on_event,
            on_complete=on_complete,
        )

    def stop_seat(self, seat_id: str) -> bool:
        a = self.claude.stop_seat(seat_id)
        b = self.codex.stop_seat(seat_id)
        return a or b

    def is_seat_busy(self, seat_id: str) -> bool:
        return self.claude.is_seat_busy(seat_id) or self.codex.is_seat_busy(seat_id)

    def is_seat_warm(self, seat_id: str) -> bool:
        return self.claude.is_seat_warm(seat_id) or self.codex.is_seat_warm(seat_id)

    def shutdown(self) -> None:
        self.claude.shutdown()
        self.codex.shutdown()


def create_runtime(config: FulcrumConfig, gateway_manager: GatewayManager) -> BaseAgentRuntime:
    """Instantiates the heterogeneous CompositeRuntime supporting per-seat Claude Code & Codex CLI."""
    return CompositeRuntime(config, gateway_manager)

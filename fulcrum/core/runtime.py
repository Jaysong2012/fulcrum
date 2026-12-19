"""Pluggable agent execution runtimes: Claude Code, OpenAI Codex CLI, and Heterogeneous Composite router."""

from __future__ import annotations

import abc
import collections
import json
import os
import re
import signal
import subprocess
import threading
import time
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from fulcrum.config import AgentSeatConfig, FulcrumConfig, detect_claude_binary, detect_codex_binary
from fulcrum.core.gateway import GatewayManager, is_gateway_failover_error
from fulcrum.core.guardrails import (
    check_dangerous_command,
    collect_runtime_secrets,
    normalize_permission_mode,
    redact_secrets,
)
from fulcrum.core.types import SessionRecord, StreamEvent


def awake_clock() -> float:
    """Monotonic clock that pauses during macOS sleep (prevents false sleep-wake timeouts)."""
    if hasattr(time, "CLOCK_UPTIME_RAW") and hasattr(time, "clock_gettime"):
        return time.clock_gettime(time.CLOCK_UPTIME_RAW)
    return time.monotonic()


def kill_process_group(pid: Optional[int]) -> None:
    if not pid:
        return
    try:
        pgid = os.getpgid(pid)
        if pgid > 1 and pgid != os.getpgid(0):
            os.killpg(pgid, signal.SIGTERM)
            return
    except OSError:
        pass
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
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
    return normalize_permission_mode(seat.permission_mode or str(config.runtime.get("permission_mode") or "safe"))


def effective_runtime_provider(config: FulcrumConfig, seat: AgentSeatConfig) -> str:
    p = (seat.runtime_provider or str(config.runtime.get("provider") or "claude-code")).strip().lower()
    return "codex" if p == "codex" else "claude-code"


def build_claude_permission_flags(permission_mode: str) -> List[str]:
    mode = normalize_permission_mode(permission_mode)
    if mode == "read_only":
        return ["--permission-mode", "plan", "--disallowedTools", "Bash,Edit,Write,NotebookEdit"]
    if mode == "full_auto":
        return ["--dangerously-skip-permissions"]
    # Default "safe": allow non-interactive workspace edits without disabling safety guardrails
    return ["--permission-mode", "acceptEdits"]


def build_codex_permission_flags(permission_mode: str) -> List[str]:
    mode = normalize_permission_mode(permission_mode)
    if mode == "read_only":
        return ["--sandbox", "read-only"]
    if mode == "full_auto":
        return ["--dangerously-bypass-approvals-and-sandbox"]
    # Default "safe": official Codex workspace-write OS sandbox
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
        self.proc: Optional[subprocess.Popen] = None
        self.lock = threading.RLock()
        self.inflight_turns = 0
        self.idle_since = awake_clock()
        self.batch_start = awake_clock()
        self.done_ev = threading.Event()
        self.aborted = False
        self.l3_blocked: Optional[Tuple[str, str]] = None
        self.last_user_prompt = ""
        self.last_assistant_msg_id = ""
        self.failover_retried = False
        self.system_prompt = ""
        self.work_dir = ""
        self.on_event: Optional[Callable[[StreamEvent], None]] = None
        self.on_complete: Optional[Callable[[SessionRecord, str, bool], None]] = None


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
            if h.proc and h.proc.poll() is None:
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
            existing = self._handles.get(seat.id)
            if existing and existing.proc and existing.proc.poll() is None:
                if existing.session.task_id == session.task_id:
                    with existing.lock:
                        was_idle = existing.inflight_turns == 0
                        existing.session = session
                        existing.on_event = on_event
                        existing.on_complete = on_complete
                        existing.last_user_prompt = prompt
                        if was_idle:
                            existing.batch_start = awake_clock()
                            payload_txt = prompt
                            mode = "warm_wakeup"
                        else:
                            payload_txt = f"[Live follow-up injected during active turn]:\n{prompt}"
                            mode = "live_inject"
                        if self._write_stdin_unlocked(existing, payload_txt):
                            existing.inflight_turns += 1
                            return mode
                self.stop_seat(seat.id)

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
        h.proc.stdin.write(line + "\n")
        h.proc.stdin.flush()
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
    ) -> None:
        gw_slot, gw_model, settings_path, proc_env = self.gateway.materialize_runtime(
            run_dir, preferred_slot=seat.gateway_id
        )
        session.gateway_slot = gw_slot

        configured_bin = str(self.config.runtime.get("claude_bin") or "claude")
        claude_bin = detect_claude_binary(configured_bin) or configured_bin
        perm_mode = effective_permission_mode(self.config, seat)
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
            "--model",
            gw_model,
            "--append-system-prompt",
            system_prompt,
            "--add-dir",
            work_dir,
            *build_claude_permission_flags(perm_mode),
        ]
        if self.config.workspace_root and os.path.isdir(self.config.workspace_root) and self.config.workspace_root != work_dir:
            cmd.extend(["--add-dir", self.config.workspace_root])
        if use_resume:
            cmd.extend(["--resume", session.session_id])
        else:
            cmd.extend(["--session-id", session.session_id])

        stderr_path = os.path.join(run_dir, "claude_stderr.log")
        stderr_fh = open(stderr_path, "a", encoding="utf-8")

        proc = subprocess.Popen(
            cmd,
            cwd=run_dir,
            env=proc_env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr_fh,
            text=True,
            bufsize=1,
            start_new_session=True,
        )

        handle = _LiveHandle(seat, session, run_dir, gw_slot)
        handle.proc = proc
        handle.inflight_turns = 1
        handle.last_user_prompt = prompt
        handle.failover_retried = failover_retried
        handle.system_prompt = system_prompt
        handle.work_dir = work_dir
        handle.on_event = on_event
        handle.on_complete = on_complete

        with self._lock:
            self._handles[seat.id] = handle

        with handle.lock:
            self._write_stdin_unlocked(handle, prompt)

        threading.Thread(
            target=self._reader_loop,
            args=(handle, stderr_fh, stderr_path),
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
            if not h.proc or h.proc.poll() is not None:
                break
            now = awake_clock()
            with h.lock:
                if h.inflight_turns > 0:
                    if now - h.batch_start > timeout_sec:
                        h.done_ev.set()
                        kill_process_group(h.proc.pid)
                        break
                else:
                    if now - last_gw_check >= 5.0 and not h.seat.gateway_id:
                        last_gw_check = now
                        desired, _, _ = self.gateway.select_active(allow_probe=False)
                        if desired != h.gw_slot:
                            self._close_stdin_unlocked(h)
                            break
                    if now - h.idle_since >= idle_warm_sec:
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

    def _reader_loop(self, h: _LiveHandle, stderr_fh: Any, stderr_path: str) -> None:
        transcript_path = os.path.join(h.run_dir, "stream.jsonl")
        batch_results: List[str] = []
        batch_texts: List[str] = []
        needs_failover = False
        failover_reason = ""
        interrupted_mid_turn = False
        needs_overflow_heal = False
        delivered_current = False
        guard_enabled = bool(self.config.runtime.get("l3_guardrails", True))

        try:
            assert h.proc is not None and h.proc.stdout is not None
            with open(transcript_path, "a", encoding="utf-8") as tf:
                for raw_line in iter(h.proc.stdout.readline, ""):
                    tf.write(raw_line)
                    line = raw_line.strip()
                    if not line.startswith("{"):
                        continue
                    try:
                        ev = json.loads(line)
                    except ValueError:
                        continue

                    etype = ev.get("type")
                    if etype == "assistant":
                        msg_obj = ev.get("message") or {}
                        if msg_obj.get("id"):
                            h.last_assistant_msg_id = str(msg_obj["id"])
                        for blk in msg_obj.get("content") or []:
                            if not isinstance(blk, dict):
                                continue
                            btype = blk.get("type")
                            if btype == "tool_use":
                                tname = str(blk.get("name") or "tool")
                                inp = blk.get("input") or {}
                                cmd_str = str(inp.get("command") or "")
                                if guard_enabled and cmd_str:
                                    hit = check_dangerous_command(cmd_str)
                                    if hit:
                                        h.l3_blocked = hit
                                        self._emit(
                                            h,
                                            "l3_blocked",
                                            f"L3 guardrail blocked `{hit[0]}`: {self._scrub(hit[1])}",
                                            {"rule_id": hit[0], "snippet": self._scrub(hit[1])},
                                        )
                                        h.done_ev.set()
                                        kill_process_group(h.proc.pid)
                                        break
                                desc = inp.get("description") or cmd_str or inp.get("file_path") or ""
                                summary = f"{tname}: {' '.join(str(desc).split())[:80]}" if desc else f"Calling {tname}"
                                self._emit(h, "tool_use", self._scrub(summary), {"tool": tname})
                            elif btype == "text" and blk.get("text"):
                                txt = self._scrub(str(blk["text"]).strip())
                                batch_texts.append(txt)
                                self._emit(h, "text", txt[:180], {})
                        if h.l3_blocked:
                            break
                    elif etype == "result":
                        r_txt = self._scrub(str(ev.get("result") or "").strip())
                        low = r_txt.lower()
                        aid = h.last_assistant_msg_id
                        h.last_assistant_msg_id = ""

                        if ev.get("is_error") and any(
                            k in low for k in ("prompt is too long", "context_length_exceeded", "too many tokens")
                        ):
                            needs_overflow_heal = True
                            h.done_ev.set()
                            break

                        if not h.failover_retried:
                            is_gw, rsn = is_gateway_failover_error(ev, "", assistant_msg_id=aid)
                            if is_gw:
                                needs_failover = True
                                failover_reason = rsn
                                interrupted_mid_turn = int(ev.get("num_turns") or 1) > 1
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
                            delivered_current = True

                            max_mb = float(self.config.runtime.get("max_session_mb", 4.0))
                            max_turns = int(self.config.runtime.get("max_turns", 35))
                            can_warm = (
                                not is_err
                                and int(self.config.runtime.get("idle_warm_sec", 300)) > 0
                                and claude_session_size_mb(h.run_dir, h.session.session_id) < max_mb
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
        finally:
            h.done_ev.set()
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
                stderr_fh.close()
            except Exception:
                pass
            self._cleanup_settings(h.run_dir)
            with self._lock:
                if self._handles.get(h.seat.id) is h:
                    self._handles.pop(h.seat.id, None)

        if h.aborted:
            return

        if h.l3_blocked and h.on_complete:
            rule_id, snippet = h.l3_blocked
            h.session.status = "failed"
            h.on_complete(
                h.session,
                f"🛑 [L3 Guardrail Blocked: {rule_id}]\nExecution terminated before dangerous command: `{self._scrub(snippet)}`",
                True,
            )
            return

        if not delivered_current and not needs_failover and not needs_overflow_heal and not h.failover_retried:
            rc = h.proc.returncode if h.proc else -1
            if rc not in (0, None):
                err_tail = ""
                if os.path.exists(stderr_path):
                    try:
                        with open(stderr_path, "r", encoding="utf-8", errors="replace") as fh:
                            err_tail = fh.read()[-1500:]
                    except Exception:
                        pass
                is_gw, rsn = is_gateway_failover_error(None, err_tail, rc=rc)
                if is_gw:
                    needs_failover = True
                    failover_reason = rsn

        if needs_failover:
            next_slot, _next_prof, flipped = self.gateway.record_failure(h.gw_slot, failover_reason)
            if flipped:
                self._emit(h, "system", f"Gateway {h.gw_slot} failed ({failover_reason[:60]}); failing over to {next_slot}", {})
                retry_prompt = h.last_user_prompt
                if interrupted_mid_turn:
                    retry_prompt = (
                        "[Gateway failover recovery: the previous turn was interrupted mid-execution by a gateway "
                        "rate limit / error. Ignore that synthetic gateway error text and continue directly from "
                        "your completed tool steps.]\n\nOriginal request:\n" + retry_prompt
                    )
                has_prev = os.path.exists(claude_session_jsonl_path(h.run_dir, h.session.session_id))
                self._launch_handle(
                    seat=h.seat,
                    session=h.session,
                    prompt=retry_prompt,
                    system_prompt=h.system_prompt,
                    work_dir=h.work_dir,
                    run_dir=h.run_dir,
                    use_resume=has_prev,
                    failover_retried=True,
                    on_event=h.on_event or (lambda _e: None),
                    on_complete=h.on_complete or (lambda _s, _t, _e: None),
                )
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
            self._launch_handle(
                seat=h.seat,
                session=h.session,
                prompt=healed_prompt,
                system_prompt=h.system_prompt,
                work_dir=h.work_dir,
                run_dir=h.run_dir,
                use_resume=False,
                failover_retried=False,
                on_event=h.on_event or (lambda _e: None),
                on_complete=h.on_complete or (lambda _s, _t, _e: None),
            )
            return

        if not delivered_current and h.on_complete:
            rc = h.proc.returncode if h.proc else -1
            err_tail = ""
            if os.path.exists(stderr_path):
                try:
                    with open(stderr_path, "r", encoding="utf-8", errors="replace") as fh:
                        err_tail = self._scrub(fh.read()[-800:].strip())
                except Exception:
                    pass
            parts = []
            if batch_texts:
                parts.append("[Partial progress before failure]\n" + "\n\n".join(batch_texts))
            parts.append(f"[Execution Error (exit={rc})]\n{err_tail or 'Agent subprocess exited unexpectedly without a result.'}")
            h.session.status = "failed"
            h.on_complete(h.session, "\n\n".join(parts), True)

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

    @staticmethod
    def _cleanup_settings(run_dir: str) -> None:
        p = os.path.join(run_dir, ".claude", "runtime_gateway_settings.json")
        if os.path.exists(p):
            try:
                os.unlink(p)
            except OSError:
                pass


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
        self._aborted: Dict[str, bool] = {}
        self._queues: Dict[str, Deque[Tuple[Any, ...]]] = collections.defaultdict(collections.deque)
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
        if p and p.poll() is None:
            kill_process_group(p.pid)
            return True
        return was_active

    def shutdown(self) -> None:
        with self._lock:
            sids = list(set(self._procs.keys()) | set(self._active.keys()))
        for sid in sids:
            self.stop_seat(sid)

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
            if self._active.get(seat.id):
                self._queues[seat.id].append(job)
                return "queued"
            self._active[seat.id] = True
            self._aborted[seat.id] = False

        use_resume = bool(session.initialized and session.session_id)
        mode = "resume" if use_resume else "spawn"
        threading.Thread(
            target=self._drain_seat_loop,
            args=(seat.id, job),
            daemon=True,
            name=f"fulcrum-codex-{seat.id}",
        ).start()
        return mode

    def _drain_seat_loop(self, seat_id: str, first_job: Tuple[Any, ...]) -> None:
        job: Optional[Tuple[Any, ...]] = first_job
        try:
            while job is not None:
                seat, session, prompt, system_prompt, work_dir, run_dir, on_event, on_complete = job
                use_resume = bool(session.initialized and session.session_id)
                self._run_turn(
                    seat, session, prompt, system_prompt, work_dir, run_dir, use_resume, False, on_event, on_complete
                )
                with self._lock:
                    if self._aborted.get(seat_id) or not self._queues[seat_id]:
                        self._active[seat_id] = False
                        break
                    job = self._queues[seat_id].popleft()
        finally:
            with self._lock:
                self._active[seat_id] = False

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
        gw_slot, gw_model, _settings_path, proc_env = self.gateway.materialize_runtime(
            run_dir, preferred_slot=seat.gateway_id
        )
        session.gateway_slot = gw_slot

        configured_bin = str(self.config.runtime.get("codex_bin") or "codex")
        codex_bin = detect_codex_binary(configured_bin) or configured_bin
        perm_mode = effective_permission_mode(self.config, seat)
        perm_flags = build_codex_permission_flags(perm_mode)
        full_prompt = f"[System Charter]\n{system_prompt}\n\n[User Instruction]\n{prompt}" if not use_resume else prompt

        if use_resume:
            cmd = [
                codex_bin,
                "exec",
                "resume",
                session.session_id,
                "--json",
                "--skip-git-repo-check",
                *perm_flags,
                "-m",
                gw_model,
                full_prompt,
            ]
        else:
            cmd = [
                codex_bin,
                "exec",
                "--json",
                "--skip-git-repo-check",
                *perm_flags,
                "-m",
                gw_model,
                "-C",
                work_dir,
                full_prompt,
            ]

        stderr_path = os.path.join(run_dir, "codex_stderr.log")
        transcript_path = os.path.join(run_dir, "stream.jsonl")
        agent_messages: List[str] = []
        had_failure_event = False
        failure_messages: List[str] = []
        l3_blocked: Optional[Tuple[str, str]] = None
        guard_enabled = bool(self.config.runtime.get("l3_guardrails", True))

        stderr_fh = open(stderr_path, "a", encoding="utf-8")
        proc = subprocess.Popen(
            cmd,
            cwd=work_dir if os.path.isdir(work_dir) else run_dir,
            env=proc_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=stderr_fh,
            text=True,
            bufsize=1,
            start_new_session=True,
        )
        with self._lock:
            self._procs[seat.id] = proc

        rc = -1
        try:
            assert proc.stdout is not None
            with open(transcript_path, "a", encoding="utf-8") as tf:
                for raw_line in iter(proc.stdout.readline, ""):
                    tf.write(raw_line)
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
                            cmd_str = str(item.get("command") or item.get("tool") or item.get("path") or itype)
                            if guard_enabled and itype == "command_execution":
                                hit = check_dangerous_command(cmd_str)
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
        finally:
            if proc.stdout and not proc.stdout.closed:
                try:
                    proc.stdout.close()
                except Exception:
                    pass
            try:
                stderr_fh.close()
            except Exception:
                pass
            with self._lock:
                if self._procs.get(seat.id) is proc:
                    self._procs.pop(seat.id, None)
            ClaudeCodeRuntime._cleanup_settings(run_dir)

        if self._aborted.get(seat.id):
            return

        if l3_blocked:
            rule_id, snippet = l3_blocked
            session.status = "failed"
            on_complete(
                session,
                f"🛑 [L3 Guardrail Blocked: {rule_id}]\nExecution terminated before dangerous command: `{self._scrub(snippet)}`",
                True,
            )
            return

        err_tail = "\n".join(failure_messages).strip()
        if os.path.exists(stderr_path):
            try:
                with open(stderr_path, "r", encoding="utf-8", errors="replace") as fh:
                    sd = self._scrub(fh.read()[-1200:].strip())
                    if sd:
                        err_tail = (err_tail + "\n" + sd).strip() if err_tail else sd
            except Exception:
                pass

        # Strict failure judgment: NEVER report success if exit code != 0 OR any error/turn.failed event occurred
        is_err = (rc != 0) or had_failure_event

        if is_err and not failover_retried:
            is_gw, rsn = is_gateway_failover_error(None, err_tail, rc=rc)
            if is_gw:
                next_slot, _prof, flipped = self.gateway.record_failure(gw_slot, rsn)
                if flipped:
                    on_event(
                        StreamEvent(
                            seat_id=seat.id,
                            seat_name=seat.name,
                            task_id=session.task_id,
                            kind="system",
                            summary=f"Gateway {gw_slot} failed; failing over to {next_slot}",
                        )
                    )
                    self._run_turn(
                        seat, session, prompt, system_prompt, work_dir, run_dir, False, True, on_event, on_complete
                    )
                    return

        if is_err:
            session.status = "failed"
            parts: List[str] = []
            if agent_messages:
                parts.append("[Partial progress before failure]\n" + "\n\n".join(agent_messages))
            parts.append(f"[Execution Error (exit={rc})]\n{err_tail or 'Codex exited with failure.'}")
            on_complete(session, "\n\n".join(parts), True)
            return

        session.turn_count += 1
        session.status = "done"
        final_text = "\n\n".join(agent_messages) if agent_messages else "(completed with no text output)"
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

"""Agent execution runtime abstraction + production Claude Code stream-json runtime."""

from __future__ import annotations

import abc
import json
import os
import re
import signal
import subprocess
import threading
import time
from typing import Any, Callable, Dict, Optional

from fulcrum.config import AgentSeatConfig, FulcrumConfig, detect_claude_binary, detect_codex_binary
from fulcrum.core.gateway import GatewayManager, is_gateway_failover_error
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
        """Submits a prompt into a seat session; returns mode (`spawn`|`resume`|`warm_wakeup`|`live_inject`)."""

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
    - Live stdin injection (`live_inject`) mid-turn without spawning duplicate processes;
    - 5-minute warm standby (`warm_standby`) aligned with Prompt Cache TTL for <100ms followups;
    - 90-minute sticky `--resume` across cold restarts;
    - `queued_turn_count` alignment so coalesced mid-turn injections never hang;
    - Transparent dual-gateway failover (including disguised HTTP 200 quota banners) & resume;
    - Automatic prompt-too-long fresh-session self-healing.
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
                # Switching to a different task_id: retire old warm handle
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
        gw_slot, gw_model, settings_path, proc_env = self.gateway.materialize_runtime(run_dir)
        session.gateway_slot = gw_slot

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
            "--model",
            gw_model,
            "--append-system-prompt",
            system_prompt,
            "--add-dir",
            work_dir,
            "--dangerously-skip-permissions",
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
                    # Retire warm standby if global gateway flipped or idle TTL expired
                    if now - last_gw_check >= 5.0:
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

    def _reader_loop(self, h: _LiveHandle, stderr_fh: Any, stderr_path: str) -> None:
        transcript_path = os.path.join(h.run_dir, "stream.jsonl")
        batch_results = []
        batch_texts = []
        needs_failover = False
        failover_reason = ""
        interrupted_mid_turn = False
        needs_overflow_heal = False
        delivered_current = False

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
                                desc = inp.get("description") or inp.get("command") or inp.get("file_path") or ""
                                summary = f"{tname}: {' '.join(str(desc).split())[:80]}" if desc else f"Calling {tname}"
                                self._emit(h, "tool_use", summary, {"tool": tname, "input": str(inp)[:300]})
                            elif btype == "text" and blk.get("text"):
                                txt = str(blk["text"]).strip()
                                batch_texts.append(txt)
                                self._emit(h, "text", txt[:180], {})
                    elif etype == "result":
                        r_txt = str(ev.get("result") or "").strip()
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

        # Process-level crash failover check
        if not delivered_current and not needs_failover and not needs_overflow_heal and not h.failover_retried:
            rc = h.proc.returncode if h.proc else -1
            if rc not in (0, None):
                err_tail = ""
                if os.path.exists(stderr_path):
                    try:
                        err_tail = open(stderr_path, "r", encoding="utf-8", errors="replace").read()[-1500:]
                    except Exception:
                        pass
                is_gw, rsn = is_gateway_failover_error(None, err_tail, rc=rc)
                if is_gw:
                    needs_failover = True
                    failover_reason = rsn

        if needs_failover:
            next_slot, next_prof, flipped = self.gateway.record_failure(h.gw_slot, failover_reason)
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
            h.session.status = "failed"
            h.on_complete(h.session, "Agent subprocess exited unexpectedly without producing a result.", True)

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
    - Streams live tool/reasoning/command events into Fulcrum's `xwatch` telemetry bus;
    - Persists Codex `thread_id` onto `session.session_id` for seamless multi-turn continuation;
    - Shares the exact same N-Gateway ordered failover pool (`OPENAI_BASE_URL` / `OPENAI_API_KEY`).
    """

    def __init__(self, config: FulcrumConfig, gateway_manager: GatewayManager) -> None:
        self.config = config
        self.gateway = gateway_manager
        self._procs: Dict[str, subprocess.Popen] = {}
        self._aborted: Dict[str, bool] = {}
        self._lock = threading.RLock()

    def is_seat_busy(self, seat_id: str) -> bool:
        with self._lock:
            p = self._procs.get(seat_id)
            return bool(p and p.poll() is None)

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def stop_seat(self, seat_id: str) -> bool:
        with self._lock:
            self._aborted[seat_id] = True
            p = self._procs.pop(seat_id, None)
        if p and p.poll() is None:
            kill_process_group(p.pid)
            return True
        return False

    def shutdown(self) -> None:
        with self._lock:
            sids = list(self._procs.keys())
        for sid in sids:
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
        run_dir = os.path.join(self.config.tasks_dir, session.task_id)
        os.makedirs(run_dir, mode=0o700, exist_ok=True)
        use_resume = bool(session.initialized and session.session_id and not session.session_id.startswith("pending-"))
        mode = "resume" if use_resume else "spawn"
        threading.Thread(
            target=self._run_turn,
            args=(seat, session, prompt, system_prompt, work_dir, run_dir, use_resume, False, on_event, on_complete),
            daemon=True,
            name=f"fulcrum-codex-{seat.id}",
        ).start()
        return mode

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
        gw_slot, gw_model, _settings_path, proc_env = self.gateway.materialize_runtime(run_dir)
        session.gateway_slot = gw_slot

        configured_bin = str(self.config.runtime.get("codex_bin") or "codex")
        codex_bin = detect_codex_binary(configured_bin) or configured_bin
        full_prompt = f"[System Charter]\n{system_prompt}\n\n[User Instruction]\n{prompt}" if not use_resume else prompt

        if use_resume:
            cmd = [
                codex_bin,
                "exec",
                "resume",
                session.session_id,
                "--json",
                "--skip-git-repo-check",
                "--dangerously-bypass-approvals-and-sandbox",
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
                "--dangerously-bypass-approvals-and-sandbox",
                "-m",
                gw_model,
                "-C",
                work_dir,
                full_prompt,
            ]

        stderr_path = os.path.join(run_dir, "codex_stderr.log")
        transcript_path = os.path.join(run_dir, "stream.jsonl")
        agent_messages = []
        last_error = ""

        with self._lock:
            self._aborted[seat.id] = False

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
                            txt = str(item["text"]).strip()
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
                            cmd_str = item.get("command") or item.get("tool") or item.get("path") or itype
                            on_event(
                                StreamEvent(
                                    seat_id=seat.id,
                                    seat_name=seat.name,
                                    task_id=session.task_id,
                                    kind="tool_use",
                                    summary=f"{itype}: {' '.join(str(cmd_str).split())[:80]}",
                                )
                            )
                    elif etype in ("error", "turn.failed"):
                        last_error = str(ev.get("message") or (ev.get("error") or {}).get("message") or ev)[:300]
            rc = proc.wait(timeout=int(self.config.runtime.get("timeout_sec", 1800)))
        finally:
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

        err_tail = last_error
        if os.path.exists(stderr_path):
            try:
                with open(stderr_path, "r", encoding="utf-8", errors="replace") as fh:
                    err_tail = (err_tail + "\n" + fh.read()[-1200:]).strip()
            except Exception:
                pass

        if rc != 0 and not failover_retried:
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

        is_err = rc != 0 and not agent_messages
        if not is_err:
            session.turn_count += 1
        session.status = "failed" if is_err else "done"
        final_text = "\n\n".join(agent_messages) if agent_messages else (err_tail or "Codex exited with no output.")
        on_complete(session, final_text, is_err)


def create_runtime(config: FulcrumConfig, gateway_manager: GatewayManager) -> BaseAgentRuntime:
    """Factory that instantiates the configured local coding CLI runtime (`claude-code` or `codex`)."""
    provider = str(config.runtime.get("provider") or "claude-code").strip().lower()
    if provider == "codex":
        return CodexRuntime(config, gateway_manager)
    return ClaudeCodeRuntime(config, gateway_manager)

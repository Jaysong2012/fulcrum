"""Fulcrum Kernel Orchestrator: 1 Chief of Staff + N homogeneous engineers across pluggable adapters."""

from __future__ import annotations

import os
import re
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.config import (
    AgentSeatConfig,
    FulcrumConfig,
    build_workers_by_count,
    persist_config,
    run_preflight_checks,
)
from fulcrum.core.decision import DecisionCenter
from fulcrum.core.event_bus import EventBus
from fulcrum.core.gateway import GatewayManager
from fulcrum.core.runtime import (
    BaseAgentRuntime,
    ClaudeCodeRuntime,
    CodexRuntime,
    claude_session_size_mb,
    create_runtime,
)
from fulcrum.core.store import StateStore
from fulcrum.core.types import (
    InboundMessage,
    OutboundMessage,
    SessionRecord,
    StreamEvent,
    new_id,
)
from fulcrum.core.worktree import WorktreeManager

ACTIVE_STATUSES = ("starting", "running")


def _slugify(text: str) -> str:
    s = re.sub(r"[^a-zA-Z0-9_-]+", "-", (text or "").strip()).strip("-").lower()
    return s[:36] or f"task-{int(time.time()) % 100000}"


class FulcrumKernel:
    """
    Platform-agnostic Multi-Agent OS Kernel.

    Responsibilities:
    - Manages 1 Chief of Staff + N homogeneous Engineer seats;
    - Routes messages with 4-state sticky session lifecycle (live_inject / warm_standby / sticky --resume / fresh);
    - Executes 0-token slash commands (/status, /workers, /todo, /gateway, /stop, /new);
    - Coordinates L1/L2/L3 exception-driven decisions & broadcasts state to all attached ChannelAdapters.
    """

    def __init__(
        self,
        config: FulcrumConfig,
        runtime: Optional[BaseAgentRuntime] = None,
    ) -> None:
        self.config = config
        self.event_bus = EventBus()
        self.store = StateStore(config.db_path)
        self.store.recover_interrupted_sessions()
        self.gateway = GatewayManager(config, event_bus=self.event_bus)
        self.worktrees = WorktreeManager(config.workspace_root, config.worktrees_root)
        self.decisions = DecisionCenter(self.store, self.event_bus)
        self._custom_runtime = runtime is not None
        self.runtime: BaseAgentRuntime = runtime or create_runtime(config, self.gateway)

        self._adapters: Dict[str, ChannelAdapter] = {}
        self._dispatch_lock = threading.RLock()
        self._started = False

        # Wire decision & audit events to all registered adapters
        self.event_bus.subscribe_callback("decision.created", self._broadcast_decision)
        self.event_bus.subscribe_callback("decision.resolved", self._broadcast_decision)
        self.event_bus.subscribe_callback("audit.created", self._broadcast_audit)

    # ── Adapter Lifecycle ─────────────────────────────────────────────────────

    def register_adapter(self, adapter: ChannelAdapter) -> None:
        self._adapters[adapter.name] = adapter

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        for adapter in self._adapters.values():
            adapter.start(self.handle_inbound)

    def stop(self) -> None:
        if not self._started:
            return
        self._started = False
        for adapter in self._adapters.values():
            try:
                adapter.stop()
            except Exception:
                pass
        self.runtime.shutdown()
        self.store.close()

    # ── System Prompts ────────────────────────────────────────────────────────

    def _load_prompt_file(self, path: str) -> str:
        if not path:
            return ""
        full = os.path.abspath(os.path.expanduser(path))
        if os.path.exists(full):
            try:
                with open(full, "r", encoding="utf-8") as fh:
                    return fh.read().strip()
            except Exception:
                return ""
        return ""

    def build_system_prompt(self, seat: AgentSeatConfig, task_id: str) -> str:
        custom = self._load_prompt_file(seat.system_prompt_file)
        if custom:
            return custom.replace("{seat_name}", seat.name).replace("{task_id}", task_id)

        web_cfg = self.config.web_adapter
        api_base = f"http://{web_cfg.get('host', '127.0.0.1')}:{web_cfg.get('port', 7788)}"
        worker_ids = ", ".join(w.id for w in self.config.workers)

        if seat.is_chief:
            if not self.config.workers:
                return (
                    f"You are [{seat.name}] — running in Solo Autonomous Mode (0 worker seats configured) inside "
                    f"the Fulcrum Multi-Agent OS (node: {self.config.node_name}, workspace: {self.config.workspace_root}).\n\n"
                    "Operating Charter (Solo Chief · Exception-Driven L1 / L2 / L3 Governance):\n"
                    "1. Solo Execution: There are 0 delegated worker seats configured. Execute all analysis, coding, "
                    "debugging, testing, and verification directly yourself end-to-end. Before editing any git repository, "
                    f"isolate changes via `python3 -m fulcrum --config \"{self.config.config_path}\" worktree --task-id {task_id} --repo <repo> --branch feat/<name>`.\n"
                    "2. L1 Autonomous Closure: Execute clear, low-risk, reversible engineering work without bothering "
                    "the owner; log concise traces via `python3 -m fulcrum decision log-l1 --title ... --action ... --reason ...`.\n"
                    "3. L2 Escalation: Only escalate irreversible production changes, multi-option architectural trade-offs, "
                    "or external commitments using `python3 -m fulcrum decision ask-l2 ...` with a concrete recommendation.\n"
                    "4. L3 Hard Boundaries: Never leak credentials, private chats, or secrets; never force-push protected branches.\n"
                    "5. Keep responses crisp, factual, and verified."
                )

            return (
                f"You are [{seat.name}] — the Chief of Staff & Lead Orchestrator of the Fulcrum Multi-Agent OS "
                f"(node: {self.config.node_name}, workspace: {self.config.workspace_root}, workers: {len(self.config.workers)}).\n\n"
                "Operating Charter (Exception-Driven L1 / L2 / L3 Governance):\n"
                "1. Delegate heavy coding, debugging, code reviews, and multi-file investigations by default to idle "
                f"engineers ({worker_ids}) via `python3 -m fulcrum --config \"{self.config.config_path}\" dispatch ...` "
                "(or via the local control API at "
                f"{api_base}/api/dispatch) so you stay responsive.\n"
                "2. L1 Autonomous Closure: Execute clear, low-risk, reversible engineering work end-to-end without "
                "bothering the owner; log concise traces via `python3 -m fulcrum decision log-l1 --title ... --action ... --reason ...`.\n"
                "3. L2 Escalation: Only escalate irreversible production changes, multi-option architectural trade-offs, "
                "or external deadline commitments using `python3 -m fulcrum decision ask-l2 ...` with a concrete recommendation.\n"
                "4. L3 Hard Boundaries: Never leak credentials, private chats, or secrets; never force-push protected branches "
                "or bypass verification.\n"
                "5. Keep responses crisp, factual, and free of hype."
            )

        return (
            f"You are [{seat.name}] (slot: {seat.id}, task_id: {task_id}) — a Full-Stack Autonomous Engineer "
            f"in the Fulcrum Multi-Agent OS (workspace: {self.config.workspace_root}).\n\n"
            "Engineering Rules:\n"
            "1. For read-only investigation, Q&A, log analysis, or docs, operate directly without creating git worktrees.\n"
            "2. Before editing any git repository, create an isolated worktree via:\n"
            f"   `python3 -m fulcrum --config \"{self.config.config_path}\" worktree --task-id {task_id} --repo <repo_name> --branch feat/<name>`\n"
            "   Never mutate the main workspace checkout or push directly to main/master.\n"
            "3. Never block waiting on interactive terminal prompts. If blocked on an ambiguous L2 trade-off, state verified facts and options clearly.\n"
            "4. Never leak secrets or credentials. Report exact file paths, line numbers, test counts, and commit SHAs."
        )

    # ── Inbound Message Routing & 0-Token Commands ────────────────────────────

    def handle_inbound(self, msg: InboundMessage) -> Dict[str, Any]:
        seat = self.config.get_seat(msg.target_seat) or self.config.chief
        text = (msg.text or "").strip()
        if not text:
            return {"ok": False, "error": "empty_message"}

        self.store.append_message(
            message_id=msg.message_id,
            direction="in",
            source=msg.source,
            channel_id=msg.channel_id,
            seat_id=seat.id,
            sender_name=msg.sender_name,
            text=text,
            reply_to=msg.reply_to,
            metadata=msg.metadata,
            created_at=msg.created_at,
        )
        self.event_bus.publish(
            "message.inbound",
            {
                "message_id": msg.message_id,
                "source": msg.source,
                "channel_id": msg.channel_id,
                "seat_id": seat.id,
                "sender_name": msg.sender_name,
                "text": text,
                "created_at": msg.created_at,
            },
        )

        # 0-Token Slash Command Interception
        if msg.is_owner and text.startswith("/"):
            cmd_reply = self._try_handle_slash_command(msg, seat, text)
            if cmd_reply is not None:
                return cmd_reply

        # Guard: if using live local CLI runtime and prerequisites are incomplete, guide user cleanly instead of crashing
        if isinstance(self.runtime, (ClaudeCodeRuntime, CodexRuntime)):
            pf = self.preflight()
            if not pf["ready"]:
                missing_lines = [
                    f"- **{c['title']}**: {c['detail']} ({c['fix_hint']})"
                    for c in pf["checks"]
                    if c["required"] and not c["ok"]
                ]
                guide = (
                    "⚠️ **Fulcrum is not ready to run agents yet** — please complete the missing setup items "
                    "in **⚙️ Setup & Readiness** (or `~/.fulcrum/config.json`):\n\n"
                    + "\n".join(missing_lines)
                )
                self._emit_outbound(
                    OutboundMessage(
                        target_adapter=msg.source,
                        channel_id=msg.channel_id,
                        seat_id=seat.id,
                        seat_name=seat.name,
                        text=guide,
                        reply_to=msg.message_id,
                        kind="error",
                    )
                )
                return {"ok": False, "error": "preflight_not_ready", "missing": pf["missing"]}

        return self.submit_to_seat(
            seat_id=seat.id,
            prompt=text,
            source_adapter=msg.source,
            channel_id=msg.channel_id,
            reply_to=msg.message_id,
            conversational=True,
            callback_chief=False,
        )

    def _try_handle_slash_command(
        self, msg: InboundMessage, seat: AgentSeatConfig, text: str
    ) -> Optional[Dict[str, Any]]:
        parts = text.split()
        cmd = parts[0].lower()

        if cmd == "/status":
            reply = self.format_status_markdown()
        elif cmd in ("/workers", "/fleet", "/eng"):
            reply = self.format_fleet_markdown()
        elif cmd in ("/todo", "/decisions"):
            reply = self.decisions.format_todo_markdown()
        elif cmd == "/gateway":
            if len(parts) >= 2:
                try:
                    self.gateway.set_mode(parts[1])
                except Exception as exc:
                    reply = f"⚠️ Gateway switch failed: {exc}"
                else:
                    reply = self.gateway.format_markdown(do_live_probe=True)
            else:
                reply = self.gateway.format_markdown(do_live_probe=True)
        elif cmd == "/stop":
            stopped = self.stop_seat(seat.id)
            reply = f"⏹️ Stopped active task on **{seat.name}**." if stopped else f"🟢 **{seat.name}** is already idle."
        elif cmd in ("/new", "/clear", "/reset"):
            self.reset_seat_session(seat.id, channel_id=msg.channel_id)
            reply = f"🧹 Started a clean fresh session for **{seat.name}**."
        else:
            return None

        self._emit_outbound(
            OutboundMessage(
                target_adapter=msg.source,
                channel_id=msg.channel_id,
                seat_id=seat.id,
                seat_name=seat.name,
                text=reply,
                reply_to=msg.message_id,
                kind="status",
            )
        )
        return {"ok": True, "mode": "command", "command": cmd, "seat_id": seat.id}

    # ── Core Dispatch & 4-State Sticky Session Engine ─────────────────────────

    def pick_idle_worker(self, requested: str = "auto") -> Optional[AgentSeatConfig]:
        req = (requested or "auto").strip()
        if req.lower() != "auto":
            seat = self.config.get_seat(req)
            if not seat or seat.is_chief:
                raise ValueError(f"Unknown worker slot: {requested}")
            if self.runtime.is_seat_busy(seat.id):
                return None
            return seat

        candidates = [w for w in self.config.workers if not self.runtime.is_seat_busy(w.id)]
        if not candidates:
            return None

        def _lru_key(w: AgentSeatConfig) -> Tuple[int, float, str]:
            warm = 1 if self.runtime.is_seat_warm(w.id) else 0
            recent = self.store.list_sessions(seat_id=w.id, limit=1)
            ts = recent[0].updated_at if recent else 0.0
            return (warm, ts, w.id)

        candidates.sort(key=_lru_key)
        return candidates[0]

    def dispatch_worker_task(
        self,
        *,
        worker: str = "auto",
        title: str,
        prompt: str,
        task_id: str = "",
        repo: str = "",
        branch: str = "",
        source_adapter: str = "web",
        channel_id: str = "chief",
        callback_chief: bool = True,
    ) -> Dict[str, Any]:
        """Dedicated Chief-to-Worker dispatch creating an isolated non-conversational work order."""
        with self._dispatch_lock:
            if not self.config.workers:
                return {"ok": False, "error": "no_workers_configured"}
            seat = self.pick_idle_worker(worker)
            if not seat:
                return {"ok": False, "error": "all_workers_busy"}

            tid = _slugify(task_id or f"{title}-{int(time.time()) % 100000}")
            worktrees: Dict[str, Dict[str, str]] = {}
            work_dir = self.config.workspace_root
            if repo:
                rpath, wt_path, br = self.worktrees.prepare(tid, repo, branch)
                rname = os.path.basename(rpath)
                worktrees[rname] = {"repo_path": rpath, "worktree_path": wt_path, "branch": br}
                work_dir = wt_path

            now = time.time()
            rec = SessionRecord(
                task_id=tid,
                seat_id=seat.id,
                seat_name=seat.name,
                session_id=str(uuid.uuid4()),
                title=title.strip()[:120],
                source_adapter=source_adapter,
                channel_id=channel_id or f"seat:{seat.id}",
                status="running",
                conversational=False,
                callback_chief=callback_chief,
                initialized=False,
                sticky_closed=False,
                turn_count=0,
                worktrees=worktrees,
                last_step=f"Dispatched: {title[:60]}",
                created_at=now,
                updated_at=now,
            )
            self.store.upsert_session(rec)

        return self._run_session(seat, rec, prompt, work_dir=work_dir)

    def submit_to_seat(
        self,
        *,
        seat_id: str,
        prompt: str,
        source_adapter: str = "web",
        channel_id: str = "",
        reply_to: str = "",
        conversational: bool = True,
        callback_chief: bool = False,
        task_id: str = "",
    ) -> Dict[str, Any]:
        seat = self.config.get_seat(seat_id)
        if not seat:
            raise ValueError(f"Unknown seat: {seat_id}")

        ch = channel_id or f"seat:{seat.id}"
        with self._dispatch_lock:
            session, carryover = self._resolve_sticky_session(
                seat=seat,
                channel_id=ch,
                source_adapter=source_adapter,
                prompt=prompt,
                conversational=conversational,
                callback_chief=callback_chief,
                explicit_task_id=task_id,
            )
            session.status = "running"
            session.source_adapter = source_adapter
            session.channel_id = ch
            session.callback_chief = callback_chief or session.callback_chief
            session.last_step = f"Processing: {prompt[:60]}"
            session.updated_at = time.time()
            self.store.upsert_session(session)

        final_prompt = f"{carryover}{prompt}" if carryover else prompt
        work_dir = self.config.workspace_root
        if session.worktrees:
            first_wt = next(iter(session.worktrees.values()))
            if first_wt.get("worktree_path") and os.path.isdir(first_wt["worktree_path"]):
                work_dir = first_wt["worktree_path"]

        return self._run_session(seat, session, final_prompt, work_dir=work_dir, reply_to=reply_to)

    def _resolve_sticky_session(
        self,
        *,
        seat: AgentSeatConfig,
        channel_id: str,
        source_adapter: str,
        prompt: str,
        conversational: bool,
        callback_chief: bool,
        explicit_task_id: str = "",
    ) -> Tuple[SessionRecord, str]:
        if explicit_task_id:
            found = self.store.get_session(explicit_task_id)
            if found:
                return found, ""

        sticky_window = int(self.config.runtime.get("sticky_window_sec", 5400))
        max_mb = float(self.config.runtime.get("max_session_mb", 4.0))
        max_turns = int(self.config.runtime.get("max_turns", 35))
        now = time.time()

        recent_list = self.store.list_sessions(seat_id=seat.id, limit=10)
        # 1. If currently running, always live_inject into the active session
        for rec in recent_list:
            if rec.status in ACTIVE_STATUSES and self.runtime.is_seat_busy(seat.id):
                return rec, ""

        # 2. Match latest sticky conversational session on the same channel (never hijack closed work orders)
        carryover = ""
        for rec in recent_list:
            if conversational and not rec.conversational:
                continue
            if channel_id and rec.channel_id and rec.channel_id != channel_id:
                continue
            if rec.sticky_closed or rec.status == "stopped":
                break
            if now - rec.updated_at > sticky_window:
                break
            run_dir = os.path.join(self.config.tasks_dir, rec.task_id)
            sz_mb = claude_session_size_mb(run_dir, rec.session_id)
            if sz_mb >= max_mb or rec.turn_count >= max_turns:
                if rec.last_result_preview:
                    carryover = (
                        f"[Auto-rotated carryover from session `{rec.task_id}`]:\n"
                        f"{rec.last_result_preview[:900]}\n\n"
                    )
                break
            return rec, ""

        # 3. Create clean fresh session
        title = " ".join((prompt.splitlines() or [prompt])[0].split())[:48] or f"{seat.name} session"
        tid = f"chat-{seat.id.lower()}-{time.strftime('%m%d-%H%M%S')}-{uuid.uuid4().hex[:3]}"
        fresh = SessionRecord(
            task_id=tid,
            seat_id=seat.id,
            seat_name=seat.name,
            session_id=str(uuid.uuid4()),
            title=title,
            source_adapter=source_adapter,
            channel_id=channel_id,
            status="starting",
            conversational=conversational,
            callback_chief=callback_chief,
            initialized=False,
            sticky_closed=False,
            turn_count=0,
            created_at=now,
            updated_at=now,
        )
        return fresh, carryover

    def _run_session(
        self,
        seat: AgentSeatConfig,
        session: SessionRecord,
        prompt: str,
        *,
        work_dir: str,
        reply_to: str = "",
    ) -> Dict[str, Any]:
        sys_prompt = self.build_system_prompt(seat, session.task_id)

        def _on_event(ev: StreamEvent) -> None:
            session.last_step = ev.summary[:100]
            session.updated_at = time.time()
            self.store.upsert_session(session)
            self.store.append_stream_event(ev)
            self.event_bus.publish("stream.event", ev.to_dict())
            for adapter in self._adapters.values():
                try:
                    adapter.on_stream_event(ev)
                except Exception:
                    pass

        def _on_complete(done_session: SessionRecord, final_text: str, is_error: bool) -> None:
            done_session.last_result_preview = (final_text or "")[:800]
            done_session.last_step = "Failed" if is_error else f"Completed turn #{done_session.turn_count}"
            done_session.updated_at = time.time()
            self.store.upsert_session(done_session)

            done_ev = StreamEvent(
                seat_id=seat.id,
                seat_name=seat.name,
                task_id=done_session.task_id,
                kind="error" if is_error else "done",
                summary=done_session.last_step,
                detail={"turn_count": done_session.turn_count, "status": done_session.status},
            )
            self.store.append_stream_event(done_ev)
            self.event_bus.publish("stream.event", done_ev.to_dict())
            self.event_bus.publish("seat.updated", self.seat_snapshot(seat.id))

            self._emit_outbound(
                OutboundMessage(
                    target_adapter=done_session.source_adapter,
                    channel_id=done_session.channel_id,
                    seat_id=seat.id,
                    seat_name=seat.name,
                    text=final_text or "(no output)",
                    reply_to=reply_to,
                    session_id=done_session.session_id,
                    task_id=done_session.task_id,
                    kind="error" if is_error else "reply",
                )
            )

            # Auto-callback Chief of Staff when a Chief-dispatched worker completes
            if not seat.is_chief and done_session.callback_chief:
                cb_prompt = (
                    f"[Worker Completed Callback] {seat.name} finished task `{done_session.task_id}` "
                    f"(status: `{done_session.status}`).\n"
                    "Continue any next L1 pipeline step or report concise final results:\n\n"
                    f"{final_text[:2500]}"
                )
                self.submit_to_seat(
                    seat_id=self.config.chief.id,
                    prompt=cb_prompt,
                    source_adapter=done_session.source_adapter,
                    channel_id=done_session.channel_id,
                    conversational=True,
                    callback_chief=False,
                )

        mode = self.runtime.submit(
            seat=seat,
            session=session,
            prompt=prompt,
            system_prompt=sys_prompt,
            work_dir=work_dir if os.path.isdir(work_dir) else os.getcwd(),
            on_event=_on_event,
            on_complete=_on_complete,
        )
        self.event_bus.publish("seat.updated", self.seat_snapshot(seat.id))
        return {
            "ok": True,
            "mode": mode,
            "seat_id": seat.id,
            "seat_name": seat.name,
            "task_id": session.task_id,
            "session_id": session.session_id,
        }

    # ── Seat Controls & Snapshots ─────────────────────────────────────────────

    def stop_seat(self, seat_id: str) -> bool:
        stopped = self.runtime.stop_seat(seat_id)
        for rec in self.store.list_sessions(seat_id=seat_id, limit=3):
            if rec.status in ("starting", "running", "warm_standby"):
                rec.status = "stopped"
                rec.last_step = "Stopped by owner"
                rec.updated_at = time.time()
                self.store.upsert_session(rec)
        self.event_bus.publish("seat.updated", self.seat_snapshot(seat_id))
        return stopped

    def reset_seat_session(self, seat_id: str, channel_id: str = "") -> None:
        self.runtime.stop_seat(seat_id)
        self.store.mark_seat_sessions_closed(seat_id, channel_id=channel_id)
        self.event_bus.publish("seat.updated", self.seat_snapshot(seat_id))

    def attach_worktree(self, task_id: str, repo: str, branch: str = "") -> Dict[str, str]:
        rec = self.store.get_session(task_id)
        if not rec:
            raise KeyError(f"Task session not found: {task_id}")
        rpath, wt_path, br = self.worktrees.prepare(task_id, repo, branch)
        rname = os.path.basename(rpath)
        rec.worktrees[rname] = {"repo_path": rpath, "worktree_path": wt_path, "branch": br}
        rec.updated_at = time.time()
        self.store.upsert_session(rec)
        self.event_bus.publish("seat.updated", self.seat_snapshot(rec.seat_id))
        return {"repo": rname, "worktree_path": wt_path, "branch": br}

    def seat_snapshot(self, seat_id: str) -> Dict[str, Any]:
        seat = self.config.get_seat(seat_id)
        if not seat:
            return {}
        busy = self.runtime.is_seat_busy(seat.id)
        warm = self.runtime.is_seat_warm(seat.id)
        recent = self.store.list_sessions(seat_id=seat.id, limit=1)
        latest = recent[0] if recent else None
        state = "running" if busy else ("warm_standby" if warm else "idle")
        return {
            "id": seat.id,
            "name": seat.name,
            "role": seat.role,
            "is_chief": seat.is_chief,
            "state": state,
            "latest_task": latest.to_dict() if latest else None,
        }

    def preflight(self) -> Dict[str, Any]:
        return run_preflight_checks(self.config)

    def update_settings(
        self,
        *,
        node_name: Optional[str] = None,
        workspace_root: Optional[str] = None,
        runtime_provider: Optional[str] = None,
        claude_bin: Optional[str] = None,
        codex_bin: Optional[str] = None,
        idle_warm_sec: Optional[int] = None,
        worker_count: Optional[int] = None,
        workers: Optional[List[Dict[str, Any]]] = None,
        chief_name: Optional[str] = None,
        create_workspace_dir: bool = False,
    ) -> Dict[str, Any]:
        with self._dispatch_lock:
            if node_name is not None and node_name.strip():
                self.config.node_name = node_name.strip()[:64]
            if chief_name is not None and chief_name.strip():
                self.config.chief.name = chief_name.strip()[:64]
            if workspace_root is not None and workspace_root.strip():
                ws = os.path.abspath(os.path.expanduser(workspace_root.strip()))
                if create_workspace_dir and not os.path.exists(ws):
                    os.makedirs(ws, exist_ok=True)
                self.config.workspace_root = ws
                self.worktrees.workspace_root = ws

            prev_provider = str(self.config.runtime.get("provider") or "claude-code").strip().lower()
            if runtime_provider is not None and runtime_provider.strip():
                rp = runtime_provider.strip().lower()
                if rp not in ("claude-code", "codex"):
                    raise ValueError("runtime_provider must be 'claude-code' or 'codex'")
                self.config.runtime["provider"] = rp
            if claude_bin is not None and claude_bin.strip():
                self.config.runtime["claude_bin"] = claude_bin.strip()
            if codex_bin is not None and codex_bin.strip():
                self.config.runtime["codex_bin"] = codex_bin.strip()
            if idle_warm_sec is not None:
                self.config.runtime["idle_warm_sec"] = max(0, int(idle_warm_sec))

            # Flexible 0..8 worker fleet topology customization
            old_worker_ids = {w.id for w in self.config.workers}
            if isinstance(workers, list):
                new_workers: List[AgentSeatConfig] = []
                seen = {self.config.chief.id.lower()}
                for item in workers[:8]:
                    if not isinstance(item, dict):
                        continue
                    wid = str(item.get("id") or "").strip()
                    if not wid or wid.lower() in seen:
                        continue
                    seen.add(wid.lower())
                    new_workers.append(
                        AgentSeatConfig(
                            id=wid,
                            name=str(item.get("name") or f"Engineer {wid}").strip(),
                            role=str(item.get("role") or "Full-stack autonomous software engineer").strip(),
                            is_chief=False,
                            system_prompt_file=str(item.get("system_prompt_file") or ""),
                        )
                    )
                self.config.workers = new_workers
            elif worker_count is not None:
                self.config.workers = build_workers_by_count(int(worker_count), self.config.workers)

            new_worker_ids = {w.id for w in self.config.workers}
            for removed_id in old_worker_ids - new_worker_ids:
                self.runtime.stop_seat(removed_id)

            new_provider = str(self.config.runtime.get("provider") or "claude-code").strip().lower()
            if not self._custom_runtime and new_provider != prev_provider:
                self.runtime.shutdown()
                self.runtime = create_runtime(self.config, self.gateway)

            persist_config(self.config)
            pf = self.preflight()
            self.event_bus.publish("preflight.updated", pf)
            self.event_bus.publish("fleet.updated", self.fleet_snapshot())
            return pf

    def fleet_snapshot(self) -> Dict[str, Any]:
        pf = self.preflight()
        return {
            "node_name": self.config.node_name,
            "ready": pf["ready"],
            "missing": pf["missing"],
            "seats": [self.seat_snapshot(s.id) for s in self.config.all_seats()],
            "pending_decisions_count": len(self.decisions.list_decisions(status="pending")),
            "gateway": self.gateway.status_dict(do_live_probe=False),
            "adapters": list(self._adapters.keys()),
        }

    def format_fleet_markdown(self) -> str:
        snap = self.fleet_snapshot()
        lines = [f"👷 **Fulcrum Fleet Status** (`{snap['node_name']}`)"]
        for s in snap["seats"]:
            st = s["state"]
            badge = "⏳ Running" if st == "running" else ("🔥 Warm Standby" if st == "warm_standby" else "🟢 Idle")
            lt = s.get("latest_task")
            extra = f" — `{lt['task_id']}` ({lt['turn_count']} turns): {lt['last_step']}" if lt else ""
            lines.append(f"- **{s['name']}** (`{s['id']}`): {badge}{extra}")
        return "\n".join(lines)

    def format_status_markdown(self) -> str:
        snap = self.fleet_snapshot()
        gw = snap["gateway"]
        lines = [
            f"⚡ **Fulcrum Multi-Agent OS** — Node `{snap['node_name']}`",
            f"- **Adapters**: `{', '.join(snap['adapters']) or 'none'}`",
            f"- **Active Gateway**: `{gw['active_slot']}` (mode=`{gw['mode']}`, switches=`{gw['switch_count']}`)",
            f"- **Pending Decisions (L2)**: `{snap['pending_decisions_count']}`",
            "",
            self.format_fleet_markdown(),
            "",
            "Commands: `/todo` · `/status` · `/workers` · `/gateway [auto|primary|backup]` · `/stop` · `/new`",
        ]
        return "\n".join(lines)

    # ── Outbound Broadcast Helpers ────────────────────────────────────────────

    def _emit_outbound(self, msg: OutboundMessage) -> None:
        self.store.append_message(
            message_id=msg.message_id,
            direction="out",
            source=msg.target_adapter,
            channel_id=msg.channel_id,
            seat_id=msg.seat_id,
            sender_name=msg.seat_name,
            text=msg.text,
            task_id=msg.task_id,
            kind=msg.kind,
            reply_to=msg.reply_to,
            metadata=msg.metadata,
            created_at=msg.created_at,
        )
        self.event_bus.publish("message.outbound", msg.to_dict())
        adapter = self._adapters.get(msg.target_adapter)
        if adapter:
            try:
                adapter.send_message(msg)
            except Exception:
                pass

    def _broadcast_decision(self, envelope: Dict[str, Any]) -> None:
        kind = envelope.get("topic", "decision.created")
        data = envelope.get("data") or {}
        item = self.store.get_decision(str(data.get("decision_id") or ""))
        if not item:
            return
        for adapter in self._adapters.values():
            try:
                adapter.on_decision_event(kind, item)
            except Exception:
                pass

    def _broadcast_audit(self, envelope: Dict[str, Any]) -> None:
        data = envelope.get("data") or {}
        from fulcrum.core.types import AuditLogEntry

        entry = AuditLogEntry(
            audit_id=str(data.get("audit_id") or ""),
            level=str(data.get("level") or "L1"),
            title=str(data.get("title") or ""),
            action=str(data.get("action") or ""),
            reason=str(data.get("reason") or ""),
            seat_id=str(data.get("seat_id") or "chief"),
            decision_id=str(data.get("decision_id") or ""),
            links=list(data.get("links") or []),
            created_at=float(data.get("created_at") or time.time()),
        )
        for adapter in self._adapters.values():
            try:
                adapter.on_audit_event(entry)
            except Exception:
                pass

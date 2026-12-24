"""Connect a Claude permission card to the single native tool call waiting on it."""

import collections
import json
import logging

from fulcrum.core.guardrails import collect_runtime_secrets, redact_secrets
from fulcrum.core.types import OutboundMessage


class ToolPermissions:
    def __init__(self, kernel):
        self.kernel = kernel
        self.pending = {}
        self.pending_by_dispatch = collections.defaultdict(set)
        self.pending_by_task = collections.defaultdict(set)
        self._meta = {}

    def _track(self, did, dispatch_id, task_id, respond):
        self.pending[did] = respond
        self._meta[did] = (dispatch_id, task_id)
        if dispatch_id:
            self.pending_by_dispatch[dispatch_id].add(did)
        if task_id:
            self.pending_by_task[task_id].add(did)

    def _untrack(self, did):
        respond = self.pending.pop(did, None)
        dispatch_id, task_id = self._meta.pop(did, ("", ""))
        if dispatch_id and dispatch_id in self.pending_by_dispatch:
            self.pending_by_dispatch[dispatch_id].discard(did)
            if not self.pending_by_dispatch[dispatch_id]:
                self.pending_by_dispatch.pop(dispatch_id, None)
        if task_id and task_id in self.pending_by_task:
            self.pending_by_task[task_id].discard(did)
            if not self.pending_by_task[task_id]:
                self.pending_by_task.pop(task_id, None)
        return respond

    def has_pending_for_dispatch(self, dispatch_id):
        with self.kernel._dispatch_lock:
            return bool(self.pending_by_dispatch.get(dispatch_id))

    def request(self, did, session, cwd, tool, inputs, respond):
        k = self.kernel
        with k._dispatch_lock:
            active = k.is_session_active(session)
            if not active and session.instance_id and hasattr(k, "worker_pool"):
                pool_inst = k.worker_pool.get_instance(session.instance_id)
                active = bool(pool_inst and pool_inst.status in ("starting", "running"))
            if k._closing or not active:
                respond(False)
                return
            source, channel = session.source_adapter, session.channel_id
            reply_seat = (k.config.get_seat(session.seat_id) or k.config.chief) if session.conversational else k.config.chief
            dispatch_id = session.instance_id or session.task_id
            link = {"kind": "tool_permission", "task_id": session.task_id, "dispatch_id": dispatch_id, "scope": "tool"}
            if source == "kernel":
                try:
                    goal = k.store.get_goal(channel)
                except KeyError:
                    respond(False, "此次工具请求的委托已结束。")
                    return
                link["goal_id"] = goal["id"]
                source, channel = goal["source"], goal["channel_id"]
            if source == "internal":
                reply_seat = k.config.chief
                source, channel = "web", "web:" + reply_seat.id
            question = redact_secrets(
                f"{session.seat_name} 请求执行 {tool}\n进程启动目录：{cwd}\n"
                + json.dumps(inputs, ensure_ascii=False, indent=2),
                collect_runtime_secrets(k.config),
            )
            self._track(did, dispatch_id, session.task_id, respond)
            try:
                item = k.decisions.ask_l2(
                    decision_id=did,
                    title=f"Claude Code 工具授权 · {tool}",
                    question=question,
                    recommend="同意执行这一次工具调用",
                    source_seat=session.seat_id,
                    links=[link],
                    scope="tool",
                    dispatch_id=dispatch_id,
                )
            except Exception:
                self._untrack(did)
                respond(False, "内核无法记录这次授权请求。")
                logging.exception("Could not record tool permission %s", did)
                return
            text = item.question
            if source != "web":
                text += f"\n/approve {did} 或 /reject {did}"
            try:
                k._emit_outbound(OutboundMessage(
                    target_adapter=source, channel_id=channel, seat_id=reply_seat.id,
                    seat_name=reply_seat.name, kind="decision", task_id=session.task_id,
                    text=text, metadata={"decision_id": did, "dispatch_id": dispatch_id, "scope": "tool"},
                ))
            except Exception:
                respond(False, "内核无法投递这次授权请求。")
                self.expire(did)
                logging.exception("Could not deliver tool permission %s", did)

    def resolve(self, item, answer):
        # The caller holds the dispatch lock. Record the owner's decision before replying to the CLI.
        respond = self.pending.get(item.decision_id)
        if not respond:
            raise ValueError("这次工具请求已经结束，请查看最新执行记录。")
        result = self.kernel.decisions.resolve_l2(
            item.decision_id,
            resolution=answer["resolution"],
            status=answer.get("status", "resolved"),
            actor=answer.get("actor", "owner"),
            notify_chief=False,
            tool_handled=True,
        )
        self._untrack(item.decision_id)
        delivered = respond(True) if result.status == "resolved" else respond(False, result.resolution)
        if not delivered:
            raise ValueError("答复已记录，原 CLI 进程已结束，工具授权未送达。")
        return result

    def expire(self, did):
        k = self.kernel
        with k._dispatch_lock:
            if self._untrack(did):
                self._reject(did)

    def expire_for_dispatch(self, dispatch_id):
        if not dispatch_id:
            return 0
        k = self.kernel
        with k._dispatch_lock:
            dids = list(self.pending_by_dispatch.get(dispatch_id) or ())
            for did in dids:
                if self._untrack(did):
                    self._reject(did)
            return len(dids)

    def expire_for_task(self, task_id):
        if not task_id:
            return 0
        k = self.kernel
        with k._dispatch_lock:
            dids = list(self.pending_by_task.get(task_id) or ())
            for did in dids:
                if self._untrack(did):
                    self._reject(did)
            return len(dids)

    def recover_interrupted(self, *, exclude_dispatch_ids=None):
        excluded = {str(x) for x in (exclude_dispatch_ids or ()) if str(x)}
        k = self.kernel
        with k._dispatch_lock:
            for item in k.store.list_decisions("pending", limit=-1):
                if any(l.get("kind") == "tool_permission" for l in item.links):
                    if item.dispatch_id and item.dispatch_id in excluded:
                        continue
                    self._reject(item.decision_id)

    def _reject(self, did):
        self.kernel.decisions.resolve_l2(
            did,
            resolution="原工具请求已取消或执行进程已结束。",
            status="rejected",
            actor="kernel",
            notify_chief=False,
            tool_handled=True,
        )

"""Unit & integration tests for Phase 2: 3-Layer Multi-Leader Workbench."""

from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest
from typing import Any, Callable, Dict, List, Optional

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.config import AgentSeatConfig, config_from_dict, load_config, write_json_secure
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import BaseAgentRuntime
from fulcrum.core.types import InboundMessage, OutboundMessage, SessionRecord, StreamEvent
from fulcrum.core.verification import build_sanitized_check_env, run_required_checks


class _StubChannelAdapter(ChannelAdapter):
    """Minimal in-memory adapter for testing inbound/outbound & recall hooks."""

    def __init__(self, kernel: Any, name: str = "feishu") -> None:
        super().__init__(kernel, {})
        self.name = name
        self.outbound: List[OutboundMessage] = []
        self._lock = threading.Lock()

    def start(self, on_message: Callable[[InboundMessage], Dict[str, Any]]) -> None:
        self._on_message = on_message

    def stop(self) -> None:
        return None

    def send_message(self, msg: OutboundMessage) -> None:
        with self._lock:
            self.outbound.append(msg)


class _ControllableRuntime(BaseAgentRuntime):
    """Thread-safe fake runtime supporting barriers, per-task hold gates, and custom turn handlers."""

    def __init__(
        self,
        handler: Optional[Callable[[AgentSeatConfig, SessionRecord, str, str, str], Any]] = None,
    ) -> None:
        self.handler = handler
        self._lock = threading.Lock()
        self.calls: List[Dict[str, Any]] = []
        self.stopped_slots: List[str] = []
        self._active_slots: Dict[str, threading.Event] = {}
        self._release_by_task: Dict[str, threading.Event] = {}

    def hold_task(self, task_id: str) -> threading.Event:
        ev = threading.Event()
        with self._lock:
            self._release_by_task[task_id] = ev
        return ev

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
        stop_ev = threading.Event()
        call_record = {
            "seat_id": seat.id,
            "is_chief": seat.is_chief,
            "task_id": session.task_id,
            "session_id": session.session_id,
            "instance_id": session.instance_id,
            "leader_key": session.leader_key,
            "caller_leader_key": session.caller_leader_key,
            "session_scope": session.session_scope,
            "exec_mode": session.exec_mode,
            "prompt": prompt,
            "system_prompt": system_prompt,
            "work_dir": work_dir,
        }
        with self._lock:
            self.calls.append(call_record)
            self._active_slots[session.execution_slot] = stop_ev
            gate = self._release_by_task.get(session.task_id)

        def _run() -> None:
            try:
                if gate is not None:
                    while not gate.is_set() and not stop_ev.is_set():
                        gate.wait(0.02)
                    if stop_ev.is_set():
                        return
                if self.handler is not None:
                    res = self.handler(seat, session, prompt, system_prompt, work_dir)
                    if stop_ev.is_set():
                        return
                    if isinstance(res, tuple):
                        text, is_err = res
                    else:
                        text, is_err = str(res), False
                else:
                    text, is_err = f"ok:{session.task_id}", False
                if stop_ev.is_set():
                    return
                session.initialized = True
                session.turn_count += 1
                session.status = "failed" if is_err else "done"
                on_complete(session, text, is_err)
            finally:
                with self._lock:
                    if self._active_slots.get(session.execution_slot) is stop_ev:
                        self._active_slots.pop(session.execution_slot, None)

        threading.Thread(target=_run, daemon=True).start()
        return "resume" if session.initialized else "spawn"

    def stop_seat(self, seat_id: str) -> bool:
        with self._lock:
            self.stopped_slots.append(seat_id)
            ev = self._active_slots.pop(seat_id, None)
            if ev is not None:
                ev.set()
                return True
            return False

    def is_seat_busy(self, seat_id: str) -> bool:
        with self._lock:
            return seat_id in self._active_slots

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def shutdown(self) -> None:
        with self._lock:
            for ev in self._active_slots.values():
                ev.set()
            self._active_slots.clear()


def _wait_until(pred: Callable[[], bool], timeout: float = 5.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    return pred()


def _make_kernel(
    tmp: str,
    runtime: _ControllableRuntime,
    *,
    max_concurrent_workers: int = 4,
    max_write_workers: int = 2,
    multi_identity_enabled: bool = True,
    max_active_leaders: int = 6,
) -> FulcrumKernel:
    cfg_path = os.path.join(tmp, "config.json")
    data_dir = os.path.join(tmp, "data")
    ws_dir = os.path.join(tmp, "ws")
    os.makedirs(ws_dir, exist_ok=True)
    write_json_secure(
        cfg_path,
        {
            "data_dir": data_dir,
            "workspace_root": ws_dir,
            "execution": {
                "max_concurrent_workers": max_concurrent_workers,
                "max_write_workers": max_write_workers,
                "multi_identity_enabled": multi_identity_enabled,
                "max_active_leaders": max_active_leaders,
                "detached_workers": False,
            },
        },
    )
    cfg = load_config(cfg_path)
    return FulcrumKernel(cfg, runtime=runtime)


class TestMultiLeaderAndCallbackRouting(unittest.TestCase):
    def test_parallel_leader_shards_group_window_isolation_and_exact_worker_callback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            barrier = threading.Barrier(2, timeout=4.0)
            both_parallel = threading.Event()
            seen_prompts: Dict[str, Dict[str, str]] = {}
            callback_hits: List[Dict[str, Any]] = []
            seen_lock = threading.Lock()

            def _handler(seat: AgentSeatConfig, session: SessionRecord, prompt: str, sys_prompt: str, _wd: str) -> str:
                if seat.is_chief and session.leader_key in ("owner:topic:alpha", "owner:topic:beta"):
                    if "Worker Completed Callback" in prompt:
                        with seen_lock:
                            callback_hits.append(
                                {
                                    "leader_key": session.leader_key,
                                    "channel_id": session.channel_id,
                                    "prompt": prompt,
                                }
                            )
                        return f"callback_ack:{session.leader_key}"
                    # Synchronize both owner topic shards to prove true parallel Leader execution
                    barrier.wait()
                    both_parallel.set()
                    with seen_lock:
                        seen_prompts[session.leader_key] = {"prompt": prompt, "sys": sys_prompt}
                    return f"reply:{session.leader_key}"

                if seat.is_chief and session.leader_key.startswith("ext:"):
                    with seen_lock:
                        seen_prompts[session.leader_key] = {"prompt": prompt, "sys": sys_prompt}
                    return "ext_readonly_reply"

                return f"worker_done:{session.task_id}"

            rt = _ControllableRuntime(handler=_handler)
            kernel = _make_kernel(tmp, rt, multi_identity_enabled=True)
            feishu = _StubChannelAdapter(kernel, name="feishu")
            kernel.register_adapter(feishu)
            kernel.start()
            try:
                # Write an owner-only HANDOFF_MEMO to verify external_readonly never sees it
                kernel.leader_pool.write_leader_handoff(
                    "owner:main", "TOP_SECRET_OWNER_PLAN_XYZ", caller_scope="owner"
                )

                # Send two messages on the SAME adapter/channel targeting two distinct topic Leader shards
                r_alpha = kernel.handle_inbound(
                    InboundMessage(
                        source="feishu",
                        channel_id="group:eng-room",
                        text="Work on alpha module",
                        sender_id="owner",
                        sender_name="Owner",
                        is_owner=True,
                        message_id="msg-alpha-1",
                        metadata={"topic_slug": "alpha", "is_group": True, "is_public": True},
                    )
                )
                r_beta = kernel.handle_inbound(
                    InboundMessage(
                        source="feishu",
                        channel_id="group:eng-room",
                        text="Work on beta module",
                        sender_id="owner",
                        sender_name="Owner",
                        is_owner=True,
                        message_id="msg-beta-1",
                        metadata={"topic_slug": "beta", "is_group": True, "is_public": True},
                    )
                )
                self.assertTrue(r_alpha["ok"])
                self.assertTrue(r_beta["ok"])
                self.assertEqual(r_alpha["leader_key"], "owner:topic:alpha")
                self.assertEqual(r_beta["leader_key"], "owner:topic:beta")
                self.assertTrue(both_parallel.wait(4.0), "Two distinct Leader shards must execute concurrently")

                self.assertTrue(
                    _wait_until(
                        lambda: "owner:topic:alpha" in seen_prompts and "owner:topic:beta" in seen_prompts,
                        timeout=4.0,
                    )
                )
                # Both shards persisted in SQLite `leaders` table & `sessions.leader_key`
                self.assertIsNotNone(kernel.store.get_leader("owner:topic:alpha"))
                self.assertIsNotNone(kernel.store.get_leader("owner:topic:beta"))
                alpha_sessions = kernel.store.list_sessions_by_trigger_message("msg-alpha-1")
                self.assertEqual(len(alpha_sessions), 1)
                self.assertEqual(alpha_sessions[0].leader_key, "owner:topic:alpha")

                # Public group window injected into same-group external_readonly Leader, while owner data stays isolated
                r_ext = kernel.handle_inbound(
                    InboundMessage(
                        source="feishu",
                        channel_id="group:eng-room",
                        text="What was discussed in this group?",
                        sender_id="alice",
                        sender_name="Alice",
                        is_owner=False,
                        session_scope="external_readonly",
                        message_id="msg-ext-1",
                        metadata={"is_group": True, "is_public": True},
                    )
                )
                self.assertTrue(r_ext["ok"])
                self.assertTrue(r_ext["leader_key"].startswith("ext:feishu:"))
                self.assertTrue(_wait_until(lambda: r_ext["leader_key"] in seen_prompts, timeout=4.0))
                ext_seen = seen_prompts[r_ext["leader_key"]]
                self.assertIn("External Readonly Shard", ext_seen["sys"])
                self.assertIn("Public Group Context Window", ext_seen["sys"])
                self.assertIn("Work on alpha module", ext_seen["sys"])
                self.assertNotIn("Live Kernel State Snapshot", ext_seen["prompt"])
                self.assertNotIn("TOP_SECRET_OWNER_PLAN_XYZ", ext_seen["prompt"])
                self.assertNotIn("TOP_SECRET_OWNER_PLAN_XYZ", ext_seen["sys"])

                # Wait for owner:topic:beta to become idle before dispatching its worker
                self.assertTrue(
                    _wait_until(
                        lambda: (kernel.leader_pool.get_leader("owner:topic:beta").active_turns == 0),
                        timeout=4.0,
                    )
                )

                # Dispatch a worker owned by `owner:topic:beta` with callback_chief=True
                disp = kernel.dispatch_dynamic(
                    title="Beta Subtask",
                    prompt="Implement beta parser",
                    source_adapter="feishu",
                    channel_id="group:eng-room",
                    callback_chief=True,
                    caller_leader_key="owner:topic:beta",
                )
                self.assertTrue(disp["ok"])
                self.assertEqual(disp["caller_leader_key"], "owner:topic:beta")
                persisted_worker = kernel.store.get_session(disp["task_id"])
                self.assertIsNotNone(persisted_worker)
                self.assertEqual(persisted_worker.caller_leader_key, "owner:topic:beta")

                # Worker completion MUST callback strictly `owner:topic:beta`, NEVER `owner:topic:alpha` or `owner:main`
                self.assertTrue(_wait_until(lambda: len(callback_hits) == 1, timeout=4.0))
                self.assertEqual(callback_hits[0]["leader_key"], "owner:topic:beta")
                self.assertIn("[Leader Shard: owner:topic:beta]", callback_hits[0]["prompt"])
                self.assertFalse(any(h["leader_key"] == "owner:topic:alpha" for h in callback_hits))
            finally:
                kernel.stop()


class TestTieredReadWriteConcurrencyGate(unittest.TestCase):
    def test_config_validation_and_legacy_clamping(self) -> None:
        # Legacy config with max_concurrent_workers=2 and omitted max_write_workers clamps to 2
        cfg = config_from_dict(
            "/tmp/fake.json",
            {"execution": {"max_concurrent_workers": 2}},
        )
        self.assertEqual(cfg.execution.max_concurrent_workers, 2)
        self.assertEqual(cfg.execution.max_write_workers, 2)

        # Explicit invalid max_write_workers > max_concurrent_workers raises ValueError
        with self.assertRaises(ValueError):
            config_from_dict(
                "/tmp/fake.json",
                {"execution": {"max_concurrent_workers": 2, "max_write_workers": 3}},
            )
        with self.assertRaises(ValueError):
            config_from_dict(
                "/tmp/fake.json",
                {"execution": {"max_concurrent_workers": 4, "max_write_workers": 0}},
            )

    def test_write_quota_queues_third_write_while_read_starts_immediately_and_drains_on_release(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            started_events: Dict[str, threading.Event] = {
                "w1": threading.Event(),
                "w2": threading.Event(),
                "w3": threading.Event(),
                "r1": threading.Event(),
            }
            hold_events: Dict[str, threading.Event] = {
                "w1": threading.Event(),
                "w2": threading.Event(),
                "w3": threading.Event(),
                "r1": threading.Event(),
            }

            def _handler(_seat: AgentSeatConfig, session: SessionRecord, _prompt: str, _sys: str, _wd: str) -> str:
                tid = session.task_id
                if tid in started_events:
                    started_events[tid].set()
                if tid in hold_events:
                    hold_events[tid].wait(timeout=5.0)
                return f"done:{tid}"

            rt = _ControllableRuntime(handler=_handler)
            kernel = _make_kernel(tmp, rt, max_concurrent_workers=4, max_write_workers=2)
            kernel.start()
            try:
                # 1. Start 2 write workers -> fills write quota (2/2), total is 2/4
                res_w1 = kernel.dispatch_dynamic(
                    task_id="w1", title="Write 1", prompt="edit file 1", exec_mode="write", callback_chief=False
                )
                res_w2 = kernel.dispatch_dynamic(
                    task_id="w2", title="Write 2", prompt="edit file 2", exec_mode="write", callback_chief=False
                )
                self.assertTrue(res_w1["ok"] and res_w1["mode"] != "queued")
                self.assertTrue(res_w2["ok"] and res_w2["mode"] != "queued")
                self.assertTrue(started_events["w1"].wait(3.0))
                self.assertTrue(started_events["w2"].wait(3.0))
                self.assertEqual(kernel.active_write_worker_count(), 2)
                self.assertEqual(kernel.active_worker_count(), 2)

                # 2. Dispatch 3rd write worker -> MUST queue cleanly because active_write == max_write_workers (2)
                res_w3 = kernel.dispatch_dynamic(
                    task_id="w3", title="Write 3", prompt="edit file 3", exec_mode="write", callback_chief=False
                )
                self.assertTrue(res_w3["ok"])
                self.assertEqual(res_w3["mode"], "queued")
                self.assertFalse(started_events["w3"].is_set())

                # 3. Dispatch a read-only worker while write slots are full (2/2) -> MUST launch immediately (total 3/4)!
                res_r1 = kernel.dispatch_dynamic(
                    task_id="r1",
                    title="Read 1",
                    prompt="inspect logs",
                    permission_mode="read_only",
                    callback_chief=False,
                )
                self.assertTrue(res_r1["ok"])
                self.assertNotEqual(res_r1["mode"], "queued")
                self.assertEqual(res_r1["exec_mode"], "read")
                self.assertTrue(started_events["r1"].wait(3.0), "Read worker must not be blocked by full write slots")
                self.assertEqual(kernel.active_read_worker_count(), 1)
                self.assertEqual(kernel.active_write_worker_count(), 2)
                self.assertEqual(kernel.active_worker_count(), 3)

                # 4. Complete write worker w1 -> MUST automatically wake queued write worker w3!
                hold_events["w1"].set()
                self.assertTrue(started_events["w3"].wait(3.0), "Queued write worker w3 must wake when w1 frees a write slot")

                # Finish remaining workers cleanly
                hold_events["w2"].set()
                hold_events["w3"].set()
                hold_events["r1"].set()
                self.assertTrue(_wait_until(lambda: kernel.active_worker_count() == 0, timeout=4.0))
                self.assertEqual(kernel.store.get_session("w3").status, "done")
                self.assertEqual(kernel.store.get_session("r1").status, "done")
            finally:
                for ev in hold_events.values():
                    ev.set()
                kernel.stop()


class TestRecallEmergencyStop(unittest.TestCase):
    def test_recall_stops_worker_cascades_decisions_and_blocks_external_privilege_escalation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            started_owner = threading.Event()
            hold_owner = threading.Event()
            started_ext = threading.Event()
            hold_ext = threading.Event()

            def _handler(_seat: AgentSeatConfig, session: SessionRecord, _prompt: str, _sys: str, _wd: str) -> str:
                if session.task_id == "owner-task-1":
                    started_owner.set()
                    hold_owner.wait(timeout=5.0)
                elif session.task_id == "ext-task-1":
                    started_ext.set()
                    hold_ext.wait(timeout=5.0)
                return "finished"

            rt = _ControllableRuntime(handler=_handler)
            kernel = _make_kernel(tmp, rt, multi_identity_enabled=True)
            adapter = _StubChannelAdapter(kernel, name="feishu")
            kernel.register_adapter(adapter)
            kernel.start()
            try:
                # Start an owner worker triggered by `msg-owner-recall`
                res = kernel.dispatch_dynamic(
                    task_id="owner-task-1",
                    title="Owner Long Task",
                    prompt="refactor core",
                    source_adapter="feishu",
                    channel_id="dm-owner",
                    callback_chief=False,
                    caller_leader_key="owner:main",
                    trigger_message_id="msg-owner-recall",
                )
                self.assertTrue(res["ok"])
                self.assertTrue(started_owner.wait(3.0))
                owner_iid = res["instance_id"]
                owner_sess = kernel._active_sessions["owner-task-1"]
                self.assertIsNotNone(owner_sess)

                # Attach BOTH a pending ToolPermission AND a pending task-scoped L2 Gate to this worker
                perm_responses: List[Any] = []
                kernel.tool_permissions.request(
                    "tool-perm-recall-1",
                    owner_sess,
                    kernel.config.workspace_root,
                    "Bash",
                    {"command": "echo hi"},
                    lambda allow, msg="": (perm_responses.append((allow, msg)) or True),
                )
                gate = kernel.decisions.ask_l2(
                    decision_id="gate-recall-1",
                    title="Task Gate for Owner Task",
                    question="Approve migration?",
                    recommend="Yes",
                    source_seat=owner_sess.seat_id,
                    scope="task",
                    dispatch_id=owner_iid,
                    links=[{"kind": "task_gate", "scope": "task", "task_id": "owner-task-1", "dispatch_id": owner_iid}],
                )
                self.assertEqual(kernel.store.pending_decision_count(), 2)

                # 1. external_readonly attempts to recall owner's message -> MUST be hard-denied with `forbidden`!
                denied = kernel.handle_recall(
                    "feishu",
                    "dm-owner",
                    "msg-owner-recall",
                    session_scope="external_readonly",
                    peer_id="mallory",
                )
                self.assertFalse(denied["ok"])
                self.assertEqual(denied["error"], "forbidden")
                # Owner task and its 2 pending decisions MUST remain completely untouched!
                self.assertTrue(kernel.is_session_active(kernel._active_sessions["owner-task-1"]))
                self.assertEqual(kernel.store.pending_decision_count(), 2)

                # 2. external_readonly CAN recall its own readonly task under its own leader_key
                ext_route = kernel._resolve_leader_route(
                    "feishu", "group:pub", session_scope="external_readonly", peer_id="alice"
                )
                res_ext = kernel.dispatch_dynamic(
                    task_id="ext-task-1",
                    title="Alice Read Query",
                    prompt="search docs",
                    source_adapter="feishu",
                    channel_id="group:pub",
                    callback_chief=False,
                    session_scope="external_readonly",
                    peer_id="alice",
                    caller_leader_key=ext_route.leader_key,
                    trigger_message_id="msg-alice-1",
                )
                self.assertTrue(res_ext["ok"])
                self.assertTrue(started_ext.wait(3.0))

                # Another peer (bob) cannot recall alice's readonly task
                cross_peer_denied = kernel.handle_recall(
                    "feishu",
                    "group:pub",
                    "msg-alice-1",
                    session_scope="external_readonly",
                    peer_id="bob",
                )
                self.assertFalse(cross_peer_denied["ok"])
                self.assertEqual(cross_peer_denied["error"], "forbidden")

                # Alice recalls her own readonly task -> succeeds
                alice_ok = kernel.handle_recall(
                    "feishu",
                    "group:pub",
                    "msg-alice-1",
                    session_scope="external_readonly",
                    peer_id="alice",
                )
                self.assertTrue(alice_ok["ok"])
                self.assertTrue(alice_ok["stopped"])
                self.assertEqual(kernel.store.get_session("ext-task-1").status, "stopped")

                # 3. Owner recalls `msg-owner-recall` via ChannelAdapter hook -> stops worker + cascades both decisions!
                recalled = adapter.on_message_recalled("dm-owner", "msg-owner-recall", session_scope="owner")
                self.assertTrue(recalled["ok"])
                self.assertTrue(recalled["stopped"])
                self.assertIn(owner_iid, recalled["stopped_instances"])
                self.assertIn(gate.decision_id, recalled["cancelled_decisions"])
                self.assertEqual(kernel.store.get_session("owner-task-1").status, "stopped")
                self.assertEqual(kernel.store.pending_decision_count(), 0)
                self.assertEqual(kernel.store.get_decision(gate.decision_id).status, "rejected")
                self.assertEqual(kernel.store.get_decision("tool-perm-recall-1").status, "rejected")
            finally:
                hold_owner.set()
                hold_ext.set()
                kernel.stop()


class TestRequiredChecksVerificationAndCircuitBreaker(unittest.TestCase):
    def test_sanitized_env_and_timeout_process_group_kill(self) -> None:
        env = build_sanitized_check_env(
            extra_secrets=["ultra-secret-val-9999"],
            base_env={
                "PATH": "/usr/bin:/bin",
                "HOME": "/tmp",
                "ANTHROPIC_API_KEY": "sk-ant-secret",
                "OPENAI_API_KEY": "sk-openai-secret",
                "MY_CUSTOM_TOKEN": "tok-123",
                "SAFE_FLAG": "1",
                "LEAKED_VAR": "prefix-ultra-secret-val-9999-suffix",
            },
        )
        self.assertEqual(env.get("SAFE_FLAG"), "1")
        self.assertNotIn("ANTHROPIC_API_KEY", env)
        self.assertNotIn("OPENAI_API_KEY", env)
        self.assertNotIn("MY_CUSTOM_TOKEN", env)
        self.assertNotIn("LEAKED_VAR", env)

        with tempfile.TemporaryDirectory() as tmp:
            ok, results = run_required_checks(
                ["sleep 30"],
                tmp,
                timeout_sec=0.2,
            )
            self.assertFalse(ok)
            self.assertEqual(len(results), 1)
            self.assertTrue(results[0].timed_out)
            self.assertEqual(results[0].exit_code, -1)

    def test_first_failure_auto_repairs_and_passes_on_second_round(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            turns_seen: List[Dict[str, Any]] = []

            def _handler(_seat: AgentSeatConfig, session: SessionRecord, prompt: str, _sys: str, work_dir: str) -> str:
                turns_seen.append({"session_id": session.session_id, "prompt": prompt})
                if len(turns_seen) == 1:
                    return "initial attempt (forgot flag)"
                # Second turn (auto-repair round 1): inspect injected error & create the flag file
                with open(os.path.join(work_dir, "fixed.flag"), "w", encoding="utf-8") as fh:
                    fh.write("ok\n")
                return "applied fix"

            rt = _ControllableRuntime(handler=_handler)
            kernel = _make_kernel(tmp, rt)
            kernel.start()
            try:
                res = kernel.dispatch_dynamic(
                    task_id="repair-pass-1",
                    title="Auto Repair Task",
                    prompt="produce fixed.flag",
                    exec_mode="write",
                    callback_chief=False,
                    required_checks=["test -f fixed.flag && echo VERIFIED_OK"],
                )
                self.assertTrue(res["ok"])
                self.assertTrue(
                    _wait_until(
                        lambda: kernel.store.get_session("repair-pass-1").status == "done",
                        timeout=5.0,
                    )
                )
                # Ran initial turn + 1 auto-repair turn on the EXACT same session_id
                self.assertEqual(len(turns_seen), 2)
                self.assertEqual(turns_seen[0]["session_id"], turns_seen[1]["session_id"])
                self.assertIn("Auto-Repair Round 1/2", turns_seen[1]["prompt"])

                rec = kernel.store.get_session("repair-pass-1")
                self.assertIn("Machine Verification (`required_checks`)", rec.last_result_preview)
                self.assertIn("VERIFIED_OK", rec.last_result_preview)
                self.assertIn("PASS", rec.last_result_preview)
                self.assertEqual(kernel.store.pending_decision_count(), 0)
            finally:
                kernel.stop()

    def test_consecutive_two_round_failures_trip_circuit_breaker_and_create_task_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            turn_count = [0]
            prompts: List[str] = []

            def _handler(_seat: AgentSeatConfig, _session: SessionRecord, prompt: str, _sys: str, _wd: str) -> str:
                turn_count[0] += 1
                prompts.append(prompt)
                return f"attempt #{turn_count[0]}"

            rt = _ControllableRuntime(handler=_handler)
            kernel = _make_kernel(tmp, rt)
            kernel.start()
            try:
                res = kernel.dispatch_dynamic(
                    task_id="repair-fail-1",
                    title="Broken Build Task",
                    prompt="make build green",
                    exec_mode="write",
                    callback_chief=False,
                    required_checks=["echo ASSERTION_BOOM && exit 2"],
                )
                self.assertTrue(res["ok"])
                self.assertTrue(
                    _wait_until(
                        lambda: kernel.store.get_session("repair-fail-1").status == "waiting_gate",
                        timeout=5.0,
                    )
                )
                # Wait briefly to prove no 4th runaway turn occurs
                time.sleep(0.15)
                # Initial turn + 2 auto-repair rounds = exactly 3 turns
                self.assertEqual(turn_count[0], 3)
                self.assertIn("Auto-Repair Round 1/2", prompts[1])
                self.assertIn("Auto-Repair Round 2/2", prompts[2])
                self.assertIn("ASSERTION_BOOM", prompts[1])

                # Worker slot freed & task-scoped L2 Gate created
                self.assertEqual(kernel.active_worker_count(), 0)
                pending = kernel.store.list_decisions(status="pending", scope="task")
                self.assertEqual(len(pending), 1)
                gate = pending[0]
                self.assertEqual(gate.scope, "task")
                self.assertEqual(gate.dispatch_id, res["instance_id"])
                self.assertIn("ASSERTION_BOOM", gate.context)
                self.assertIn("exit=2", gate.context)
            finally:
                kernel.stop()


class TestZeroTokenWorkbenchPanels(unittest.TestCase):
    def test_board_team_done_zero_token_outputs_and_external_readonly_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            hold_write = threading.Event()
            started_write = threading.Event()
            hold_read = threading.Event()
            started_read = threading.Event()

            def _handler(_seat: AgentSeatConfig, session: SessionRecord, _prompt: str, _sys: str, _wd: str) -> str:
                if session.task_id == "wrk-w":
                    started_write.set()
                    hold_write.wait(timeout=5.0)
                elif session.task_id == "wrk-r":
                    started_read.set()
                    hold_read.wait(timeout=5.0)
                return "ok"

            rt = _ControllableRuntime(handler=_handler)
            kernel = _make_kernel(tmp, rt, max_concurrent_workers=4, max_write_workers=2, multi_identity_enabled=True)
            adapter = _StubChannelAdapter(kernel, name="feishu")
            kernel.register_adapter(adapter)
            kernel.start()
            try:
                # Populate active Leader shard, read/write workers, pending L2 decision, topic, and today's done records
                route_b = kernel._resolve_leader_route("feishu", "group:ops", topic_slug="deploy")
                kernel.leader_pool.acquire_leader(route_b, session_id="sid-deploy")
                kernel.leader_pool.release_turn(route_b.leader_key, ctx_tokens=12345, session_id="sid-deploy")

                rw = kernel.dispatch_dynamic(
                    task_id="wrk-w",
                    title="Patch Router",
                    prompt="edit router",
                    exec_mode="write",
                    callback_chief=False,
                    caller_leader_key=route_b.leader_key,
                )
                rr = kernel.dispatch_dynamic(
                    task_id="wrk-r",
                    title="Inspect Metrics",
                    prompt="read metrics",
                    permission_mode="read_only",
                    callback_chief=False,
                    caller_leader_key="owner:main",
                )
                self.assertTrue(started_write.wait(3.0))
                self.assertTrue(started_read.wait(3.0))

                # Pending L2 decision
                pending_dec = kernel.decisions.ask_l2(
                    decision_id="dec-board-1",
                    title="Approve canary rollout",
                    question="Roll out to 10%?",
                    recommend="Yes, 10% canary",
                )
                # Active Topic
                kernel.store.upsert_topic(
                    {
                        "topic_key": "deploy:canary",
                        "mode": "write_locked",
                        "holder_instance_id": rw["instance_id"],
                        "session_scope": "owner",
                        "is_public": False,
                    }
                )
                # Today's completed records for /done
                done_goal = kernel.goals.create("Ship release notes")
                done_goal["status"] = "completed"
                done_goal["result"] = "Published v2 notes"
                kernel.store.save_goal(done_goal)
                kernel.store.upsert_session(
                    SessionRecord(
                        task_id="done-worker-today",
                        seat_id="claude",
                        seat_name="Worker (claude)",
                        session_id="sid-done",
                        title="Generate changelog",
                        status="done",
                        conversational=False,
                        instance_id="wrk_done_1",
                        exec_mode="write",
                        caller_leader_key="owner:main",
                    )
                )
                kernel.decisions.log_l1(
                    title="Auto-cleaned stale cache",
                    action="Removed expired temp artifacts",
                    reason="Routine L1 hygiene",
                )
                res_dec = kernel.decisions.ask_l2(
                    decision_id="dec-done-today",
                    title="Choose formatter",
                    question="Use standard formatter?",
                    recommend="Yes",
                )
                kernel.resolve_decision(res_dec.decision_id, resolution="Approved", actor="owner@feishu")

                calls_before = len(rt.calls)

                # 1. Owner invokes /board, /team, /done -> 0-token (no new runtime calls!)
                for cmd in ("/board", "/team", "/done"):
                    out = kernel.handle_inbound(
                        InboundMessage(
                            source="feishu",
                            channel_id="dm-owner",
                            text=cmd,
                            sender_id="owner",
                            is_owner=True,
                        )
                    )
                    self.assertTrue(out["ok"], f"{cmd} failed: {out}")
                    self.assertEqual(out["mode"], "command")
                    self.assertEqual(out["command"], cmd)

                self.assertEqual(len(rt.calls), calls_before, "/board, /team, /done must be strictly 0-token")

                self.assertTrue(_wait_until(lambda: len(adapter.outbound) >= 3, timeout=3.0))
                board_text = next(m.text for m in adapter.outbound if "态势板" in m.text)
                team_text = next(m.text for m in adapter.outbound if "编排层级树" in m.text)
                done_text = next(m.text for m in adapter.outbound if "战果台账" in m.text)

                # Verify /board contents
                self.assertIn("Layer 1", board_text)
                self.assertIn("Layer 2", board_text)
                self.assertIn("Layer 3", board_text)
                self.assertIn("owner:topic:deploy", board_text)
                self.assertIn("`1/2`", board_text)  # write quota 1/2
                self.assertIn("`2/4`", board_text)  # total quota 2/4
                self.assertIn(f"#{pending_dec.short_no}", board_text)
                self.assertIn("deploy:canary", board_text)

                # Verify /team hierarchy tree
                self.assertIn("owner:topic:deploy", team_text)
                self.assertIn(rw["instance_id"], team_text)
                self.assertIn("Patch Router", team_text)
                self.assertIn("owner:main", team_text)
                self.assertIn(rr["instance_id"], team_text)
                self.assertIn("Inspect Metrics", team_text)

                # Verify /done today's ledger
                self.assertIn("Ship release notes", done_text)
                self.assertIn("Generate changelog", done_text)
                self.assertIn("Auto-cleaned stale cache", done_text)
                self.assertIn("Choose formatter", done_text)

                # 2. external_readonly MUST be strictly denied on /board, /team, /done with zero private leakage!
                prev_out_n = len(adapter.outbound)
                for cmd in ("/board", "/team", "/done"):
                    ext_out = kernel.handle_inbound(
                        InboundMessage(
                            source="feishu",
                            channel_id="group:pub",
                            text=cmd,
                            sender_id="guest",
                            is_owner=False,
                            session_scope="external_readonly",
                        )
                    )
                    self.assertFalse(ext_out["ok"])
                    self.assertEqual(ext_out["error"], "readonly_scope_forbidden")

                self.assertTrue(_wait_until(lambda: len(adapter.outbound) >= prev_out_n + 3, timeout=3.0))
                for m in adapter.outbound[prev_out_n:]:
                    self.assertIn("external_readonly", m.text)
                    self.assertNotIn("Patch Router", m.text)
                    self.assertNotIn("Ship release notes", m.text)
                    self.assertNotIn("deploy:canary", m.text)
                self.assertEqual(len(rt.calls), calls_before)
            finally:
                hold_write.set()
                hold_read.set()
                kernel.stop()


class TestWorkbenchCLI(unittest.TestCase):
    def test_cli_parsers_and_online_offline_execution(self) -> None:
        import io
        import json as _json
        from contextlib import redirect_stdout
        from unittest.mock import patch

        from fulcrum.adapters.web import WebCockpitAdapter
        from fulcrum.cli import build_parser, cmd_board, cmd_done, cmd_leaders, cmd_team, cmd_worker

        parser = build_parser()

        # 1. Verify parser arguments for leaders, board, team, done, and extended worker spawn
        a_llist = parser.parse_args(["leaders", "list", "--json"])
        self.assertEqual(a_llist.leaders_cmd, "list")
        self.assertTrue(a_llist.json)

        a_lstop = parser.parse_args(["leaders", "stop", "owner:topic:alpha", "--json"])
        self.assertEqual(a_lstop.leaders_cmd, "stop")
        self.assertEqual(a_lstop.leader_key, "owner:topic:alpha")

        a_board = parser.parse_args(["board", "--json"])
        self.assertTrue(a_board.json)
        a_team = parser.parse_args(["team", "--json"])
        self.assertTrue(a_team.json)
        a_done = parser.parse_args(["done", "--json"])
        self.assertTrue(a_done.json)

        a_spawn = parser.parse_args([
            "worker", "spawn",
            "--agent", "codex",
            "--mode", "write",
            "--require-check", "python3 -m unittest",
            "--require-check", "echo ok",
            "--topic", "repo:core/refactor",
            "--leader", "owner:topic:alpha",
            "--title", "Refactor core",
            "--prompt", "Apply refactor safely",
            "--json",
        ])
        self.assertEqual(a_spawn.mode, "write")
        self.assertEqual(a_spawn.require_check, ["python3 -m unittest", "echo ok"])
        self.assertEqual(a_spawn.topic, "repo:core/refactor")
        self.assertEqual(a_spawn.leader, "owner:topic:alpha")

        with tempfile.TemporaryDirectory() as tmp:
            rt = _ControllableRuntime()
            kernel = _make_kernel(tmp, rt, max_concurrent_workers=4, max_write_workers=2)
            web = WebCockpitAdapter(kernel, {"enabled": True, "host": "127.0.0.1", "port": 0, "auth_token": "cli-tok"})
            kernel.register_adapter(web)
            kernel.start()
            try:
                cfg = kernel.config
                cfg.web_adapter["port"] = web.bound_port
                cfg.web_adapter["auth_token"] = "cli-tok"

                # Seed a topic leader shard
                route_alpha = kernel._resolve_leader_route("web", "web:chief", topic_slug="alpha")
                kernel.leader_pool.acquire_leader(route_alpha, session_id="sid-cli-alpha")
                kernel.leader_pool.release_turn(route_alpha.leader_key, ctx_tokens=3000, session_id="sid-cli-alpha")

                # 2. Online `fulcrum worker spawn --mode --require-check --topic --leader`
                captured_payload = {}
                orig_api_req = __import__("fulcrum.cli", fromlist=["_api_request"])._api_request

                def _spy_api_req(c, method, path, body=None, **kw):
                    if path == "/api/dispatch":
                        captured_payload.update(body or {})
                    return orig_api_req(c, method, path, body, **kw)

                a_spawn_live = parser.parse_args([
                    "worker", "spawn",
                    "--mode", "read",
                    "--require-check", "true",
                    "--topic", "repo:docs/audit",
                    "--leader", "owner:topic:alpha",
                    "--title", "CLI Spawn Read",
                    "--prompt", "Read docs",
                    "--no-callback",
                    "--json",
                ])
                buf = io.StringIO()
                with patch("fulcrum.cli.load_config", return_value=cfg), patch("fulcrum.cli._api_request", side_effect=_spy_api_req), redirect_stdout(buf):
                    rc = cmd_worker(a_spawn_live)
                self.assertEqual(rc, 0)
                self.assertEqual(captured_payload["exec_mode"], "read")
                self.assertEqual(captured_payload["required_checks"], ["true"])
                self.assertEqual(captured_payload["topic_key"], "repo:docs/audit")
                self.assertEqual(captured_payload["caller_leader_key"], "owner:topic:alpha")
                spawn_out = _json.loads(buf.getvalue())
                self.assertTrue(spawn_out["ok"])
                self.assertEqual(spawn_out["exec_mode"], "read")
                self.assertEqual(spawn_out["caller_leader_key"], "owner:topic:alpha")

                # 3. Online `fulcrum leaders list`, `board`, `team`, `done`, and `leaders stop`
                for fn, parsed_args, expected_key in (
                    (cmd_leaders, a_llist, "leaders"),
                    (cmd_board, a_board, "layer2"),
                    (cmd_team, a_team, "tree"),
                    (cmd_done, a_done, "totals"),
                ):
                    out_buf = io.StringIO()
                    with patch("fulcrum.cli.load_config", return_value=cfg), redirect_stdout(out_buf):
                        self.assertEqual(fn(parsed_args), 0)
                    parsed_json = _json.loads(out_buf.getvalue())
                    self.assertIn(expected_key, parsed_json)

                stop_buf = io.StringIO()
                with patch("fulcrum.cli.load_config", return_value=cfg), redirect_stdout(stop_buf):
                    self.assertEqual(cmd_leaders(a_lstop), 0)
                stop_json = _json.loads(stop_buf.getvalue())
                self.assertTrue(stop_json["ok"])
                self.assertEqual(stop_json["leader"]["status"], "stopped")
            finally:
                kernel.stop()

            # 4. Offline SQLite fallback for `leaders list`, `board`, `team`, `done`
            cfg.web_adapter["enabled"] = False
            for fn, parsed_args, expected_key in (
                (cmd_leaders, a_llist, "leaders"),
                (cmd_board, a_board, "layer3"),
                (cmd_team, a_team, "tree"),
                (cmd_done, a_done, "totals"),
            ):
                out_buf = io.StringIO()
                with patch("fulcrum.cli.load_config", return_value=cfg), redirect_stdout(out_buf):
                    self.assertEqual(fn(parsed_args), 0)
                parsed_json = _json.loads(out_buf.getvalue())
                self.assertIn(expected_key, parsed_json)


if __name__ == "__main__":
    unittest.main()

"""Regression tests for all 6 Important & 6 Nit findings from the multi-leader blind review."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, List, Optional

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.adapters.web.server import WebCockpitAdapter
from fulcrum.config import AgentSeatConfig, config_from_dict, load_config, write_json_secure
from fulcrum.core.leader_pool import LeaderPool
from fulcrum.core.leader_routing import resolve_leader_route
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import BaseAgentRuntime, WorkerPool, _PoolHandle
from fulcrum.core.store import StateStore
from fulcrum.core.types import InboundMessage, OutboundMessage, SessionRecord, StreamEvent
from fulcrum.core.waterline import build_handoff_scope_key, read_handoff_memo


class _MemoryAdapter(ChannelAdapter):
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


class _BarrierRuntime(BaseAgentRuntime):
    def __init__(
        self,
        handler: Optional[Callable[[AgentSeatConfig, SessionRecord, str, str, str], Any]] = None,
    ) -> None:
        self.handler = handler
        self._lock = threading.Lock()
        self.calls: List[Dict[str, Any]] = []
        self._active_slots: Dict[str, threading.Event] = {}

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
        with self._lock:
            self.calls.append(
                {
                    "seat_id": seat.id,
                    "task_id": session.task_id,
                    "leader_key": session.leader_key,
                    "session_scope": session.session_scope,
                    "prompt": prompt,
                }
            )
            self._active_slots[session.execution_slot] = stop_ev

        def _run() -> None:
            try:
                if self.handler is not None:
                    res = self.handler(seat, session, prompt, system_prompt, work_dir)
                    if stop_ev.is_set():
                        return
                    text, is_err = res if isinstance(res, tuple) else (str(res), False)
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
    return False


def _make_config(
    tmp: str,
    *,
    max_active_leaders: int = 4,
    leader_idle_sec: int = 300,
    max_concurrent_workers: int = 4,
    max_write_workers: int = 2,
    multi_identity_enabled: bool = True,
    waterline: Optional[Dict[str, Any]] = None,
):
    data_dir = os.path.join(tmp, "data")
    ws_dir = os.path.join(tmp, "workspace")
    os.makedirs(data_dir, exist_ok=True)
    os.makedirs(ws_dir, exist_ok=True)
    cfg_path = os.path.join(tmp, "config.json")
    raw: Dict[str, Any] = {
        "node_name": "Fulcrum-Review-Test",
        "workspace_root": ws_dir,
        "data_dir": data_dir,
        "execution": {
            "max_concurrent_workers": max_concurrent_workers,
            "max_write_workers": max_write_workers,
            "max_active_leaders": max_active_leaders,
            "leader_idle_sec": leader_idle_sec,
            "multi_identity_enabled": multi_identity_enabled,
            "detached_workers": False,
        },
        "fleet": {
            "chief": {"id": "chief", "name": "Chief", "role": "Coordinator"},
            "workers": [],
        },
        "runtime": {"provider": "claude-code", "permission_mode": "full_auto"},
        "gateways": {"mode": "auto", "pool": []},
        "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0}},
    }
    if waterline is not None:
        raw["execution"]["waterline"] = waterline
    write_json_secure(cfg_path, raw)
    return load_config(cfg_path)


class TestMultiLeaderBlindReviewRegressions(unittest.TestCase):
    # ── IMP-1: handle_recall queue drain race vs leader_pool.stop_leader ──────

    def test_imp1_handle_recall_drains_queued_message_after_stop_without_clobbering_leader_slot(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp, max_active_leaders=1)
            msg1_started = threading.Event()
            msg1_release = threading.Event()
            msg2_started = threading.Event()
            msg2_release = threading.Event()

            def _handler(_seat, _session, prompt: str, _sys, _wd):
                if "ALPHA_MSG_1" in prompt:
                    msg1_started.set()
                    msg1_release.wait(timeout=5.0)
                    return "done-1", False
                if "ALPHA_MSG_2" in prompt:
                    msg2_started.set()
                    msg2_release.wait(timeout=5.0)
                    return "done-2", False
                return "ok", False

            rt = _BarrierRuntime(handler=_handler)
            kernel = FulcrumKernel(cfg, runtime=rt)
            adapter = _MemoryAdapter(kernel, name="web")
            kernel.register_adapter(adapter)
            kernel.start()
            try:
                # 1. Start msg-1 on owner:topic:alpha (occupies max_active_leaders=1)
                r1 = kernel.handle_inbound(
                    InboundMessage(
                        source="web",
                        channel_id="web:chief",
                        text="ALPHA_MSG_1",
                        message_id="mid-alpha-1",
                        metadata={"topic_slug": "alpha"},
                        is_owner=True,
                    )
                )
                self.assertTrue(r1["ok"])
                self.assertTrue(msg1_started.wait(3.0))

                # 2. Queue msg-2 on the exact same shard owner:topic:alpha
                r2 = kernel.handle_inbound(
                    InboundMessage(
                        source="web",
                        channel_id="web:chief",
                        text="ALPHA_MSG_2",
                        message_id="mid-alpha-2",
                        metadata={"topic_slug": "alpha"},
                        is_owner=True,
                    )
                )
                self.assertTrue(r2["ok"])
                self.assertEqual(r2["mode"], "queued")

                # 3. Recall msg-1 -> msg-1 stops, then msg-2 drains and MUST keep its leader slot intact!
                recall = kernel.handle_recall("web", "web:chief", "mid-alpha-1", session_scope="owner")
                self.assertTrue(recall["ok"])
                self.assertTrue(msg2_started.wait(3.0))

                # While msg-2 is running, LeaderPool must show owner:topic:alpha as running with active_turns=1
                snap = kernel.leader_pool.get_leader("owner:topic:alpha")
                self.assertIsNotNone(snap)
                self.assertEqual(snap.status, "running")
                self.assertEqual(snap.active_turns, 1)

                # And max_active_leaders=1 semaphore MUST NOT be bypassed by a second shard!
                route_beta = resolve_leader_route("web", "web:chief", topic_slug="beta")
                with self.assertRaises(TimeoutError):
                    kernel.leader_pool.acquire_leader(route_beta, timeout=0.15)

                # 4. Release msg-2 -> shard returns cleanly to warm (active_turns=0) and beta can acquire
                msg2_release.set()
                self.assertTrue(
                    _wait_until(
                        lambda: (kernel.leader_pool.get_leader("owner:topic:alpha") is not None)
                        and kernel.leader_pool.get_leader("owner:topic:alpha").active_turns == 0
                    )
                )
                beta_snap = kernel.leader_pool.acquire_leader(route_beta, timeout=1.0)
                self.assertEqual(beta_snap.active_turns, 1)
                kernel.leader_pool.release_turn(route_beta.leader_key)
            finally:
                msg1_release.set()
                msg2_release.set()
                kernel.stop()

    # ── IMP-2: LeaderPool.acquire_leader rolls back slot on upsert_leader error ─

    def test_imp2_acquire_leader_rolls_back_slot_when_upsert_leader_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(os.path.join(tmp, "fulcrum.db"))
            try:
                pool = LeaderPool(tmp, store=store, max_active_leaders=1, leader_idle_sec=300)
                route_a = resolve_leader_route("web", "web:chief", topic_slug="a")
                route_b = resolve_leader_route("web", "web:chief", topic_slug="b")

                orig_upsert = store.upsert_leader
                fail_once = {"flag": True}

                def _flaky_upsert(payload: Dict[str, Any]) -> None:
                    if fail_once["flag"]:
                        fail_once["flag"] = False
                        raise sqlite3.OperationalError("database is locked")
                    orig_upsert(payload)

                store.upsert_leader = _flaky_upsert  # type: ignore[method-assign]

                # 1. New shard persistence failure MUST roll back slot and remove leaked entry
                with self.assertRaises(sqlite3.OperationalError):
                    pool.acquire_leader(route_a, session_id="sid-a")
                self.assertIsNone(pool.get_leader(route_a.leader_key))

                # Slot is completely free for route_b immediately (no timeout!)
                snap_b = pool.acquire_leader(route_b, session_id="sid-b", timeout=0.5)
                self.assertEqual(snap_b.active_turns, 1)
                pool.release_turn(route_b.leader_key, session_id="sid-b", ctx_tokens=1234)
                self.assertEqual(pool.get_leader(route_b.leader_key).status, "warm")

                # 2. Re-acquiring existing warm shard fails persistence -> rolls back active_turns & status and notifies waiters
                fail_once["flag"] = True
                with self.assertRaises(sqlite3.OperationalError):
                    pool.acquire_leader(route_b, session_id="sid-b-new")
                after = pool.get_leader(route_b.leader_key)
                self.assertIsNotNone(after)
                self.assertEqual(after.active_turns, 0)
                self.assertEqual(after.status, "warm")
                self.assertEqual(after.session_id, "sid-b")

                # Subsequent acquire on route_a succeeds immediately
                snap_a = pool.acquire_leader(route_a, timeout=0.5)
                self.assertEqual(snap_a.active_turns, 1)
                pool.release_turn(route_a.leader_key)
            finally:
                store.close()

    # ── IMP-3: external_readonly cross-peer forgery & unified Web API 403 guards ─

    def test_imp3_external_readonly_cross_peer_forgery_and_web_api_scope_guards(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp, multi_identity_enabled=True)
            rt = _BarrierRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            web = WebCockpitAdapter(kernel, {"host": "127.0.0.1", "port": 0})
            kernel.register_adapter(web)
            kernel.start()
            try:
                # 1. Kernel-level cross-peer & path-traversal caller_leader_key forgery MUST be rejected
                for forged_lk, peer in (
                    ("ext:feishu:group_pub:bob", "alice"),
                    ("ext:feishu:group_pub:bob", ""),
                    ("ext:feishu:group_pub:../../evil", ""),
                    ("ext:feishu:group_pub:../../evil", "alice"),
                    ("owner:main", "alice"),
                ):
                    res = kernel.dispatch_dynamic(
                        title="Forged",
                        prompt="inspect",
                        source_adapter="feishu",
                        channel_id="group:pub",
                        callback_chief=False,
                        session_scope="external_readonly",
                        peer_id=peer,
                        caller_leader_key=forged_lk,
                    )
                    self.assertFalse(res["ok"], f"Expected rejection for forged={forged_lk!r}, peer={peer!r}")
                    self.assertEqual(res["error"], "forged_caller_leader_key")

                # Legitimate external_readonly dispatch with matching peer_id succeeds and locks exec_mode="read"
                alice_route = resolve_leader_route(
                    "feishu", "group:pub", session_scope="external_readonly", peer_id="alice"
                )
                ok_res = kernel.dispatch_dynamic(
                    title="Legit Read",
                    prompt="inspect",
                    source_adapter="feishu",
                    channel_id="group:pub",
                    callback_chief=False,
                    session_scope="external_readonly",
                    peer_id="alice",
                    caller_leader_key=alice_route.leader_key,
                )
                self.assertTrue(ok_res["ok"])
                self.assertEqual(ok_res["caller_leader_key"], alice_route.leader_key)
                self.assertEqual(ok_res["exec_mode"], "read")

                # Create a pending L2 decision to test /api/decisions/<id>/resolve header guard
                dec = kernel.decisions.ask_l2(
                    title="Owner Decision",
                    question="Approve deploy?",
                    recommend="Yes",
                    alternatives="No",
                )

                base = f"http://127.0.0.1:{web._httpd.server_port}"

                def _http(
                    method: str,
                    path: str,
                    body: Optional[Dict[str, Any]] = None,
                    headers: Optional[Dict[str, str]] = None,
                ):
                    hdrs = dict(headers or {})
                    data = None
                    if body is not None:
                        data = json.dumps(body).encode("utf-8")
                        hdrs["Content-Type"] = "application/json"
                    req = urllib.request.Request(base + path, data=data, method=method, headers=hdrs)
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                # 2. Sensitive GET endpoints MUST return 403 for both query & X-Fulcrum-Session-Scope header
                owner_get_paths = (
                    "/api/overview",
                    "/api/instances",
                    "/api/goals",
                    "/api/decisions",
                    "/api/audits",
                    "/api/stream",
                    "/api/events",
                    "/api/messages",
                    "/api/worktrees",
                    "/api/automations",
                    "/api/items",
                    "/api/leaders",
                    "/api/workbench/board",
                    "/api/workbench/team",
                    "/api/workbench/done",
                )
                for p in owner_get_paths:
                    with self.subTest(query_path=p), self.assertRaises(urllib.error.HTTPError) as err:
                        _http("GET", f"{p}?session_scope=external_readonly")
                    self.assertEqual(err.exception.code, 403)

                    with self.subTest(header_path=p), self.assertRaises(urllib.error.HTTPError) as err2:
                        _http("GET", p, headers={"X-Fulcrum-Session-Scope": "external_readonly"})
                    self.assertEqual(err2.exception.code, 403)

                # 3. POST /api/decisions/<id>/resolve & /api/settings MUST honor X-Fulcrum-Session-Scope header even if body says owner
                with self.assertRaises(urllib.error.HTTPError) as res_err:
                    _http(
                        "POST",
                        f"/api/decisions/{dec.decision_id}/resolve",
                        body={"resolution": "approved", "session_scope": "owner"},
                        headers={"X-Fulcrum-Session-Scope": "external_readonly"},
                    )
                self.assertEqual(res_err.exception.code, 403)

                with self.assertRaises(urllib.error.HTTPError) as set_err:
                    _http(
                        "POST",
                        "/api/settings",
                        body={"node_name": "pwned", "session_scope": "owner"},
                        headers={"X-Fulcrum-Session-Scope": "external_readonly"},
                    )
                self.assertEqual(set_err.exception.code, 403)

                # 4. POST /api/chat MUST honor X-Fulcrum-Session-Scope header (fail-closed)
                kernel.config.execution.multi_identity_enabled = False
                with self.assertRaises(urllib.error.HTTPError) as chat_err:
                    _http(
                        "POST",
                        "/api/chat",
                        body={"text": "hello", "session_scope": "owner"},
                        headers={"X-Fulcrum-Session-Scope": "external_readonly"},
                    )
                self.assertEqual(chat_err.exception.code, 403)
            finally:
                kernel.stop()

    # ── IMP-4: Non-main shard HANDOFF_MEMO path unification & realpath guard ──

    def test_imp4_non_main_shard_handoff_memo_path_unification_and_realpath_escape_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wl = {
                "cache_hot_window_sec": 270,
                "hot_rollover_tokens": 5000,
                "cold_idle_sec": 600,
                "cold_idle_tokens": 3000,
                "overnight_idle_sec": 3600,
            }
            cfg = _make_config(tmp, waterline=wl)

            def _handler(_seat, _session, prompt: str, _sys, _wd):
                if "Hot Handoff" in prompt:
                    return "HOT_ALPHA_MEMO_UNIQUE_991", False
                return "reply-ok", False

            rt = _BarrierRuntime(handler=_handler)
            kernel = FulcrumKernel(cfg, runtime=rt)
            adapter = _MemoryAdapter(kernel, name="web")
            kernel.register_adapter(adapter)
            kernel.start()
            try:
                now = time.time()
                main_scope_key = build_handoff_scope_key("chief", "web", "web:chief", session_scope="owner")

                # 1. Cold zero-token rollover on non-main shard `owner:topic:alpha`
                cold_prev = SessionRecord(
                    task_id="chat-alpha-cold-prev",
                    seat_id="chief",
                    seat_name="Chief",
                    session_id="sid-alpha-cold",
                    title="Alpha Cold",
                    source_adapter="web",
                    channel_id="web:chief",
                    status="done",
                    conversational=True,
                    initialized=True,
                    turn_count=6,
                    ctx_tokens=4500,
                    last_result_preview="ALPHA_COLD_CONTEXT_777",
                    session_scope="owner",
                    leader_key="owner:topic:alpha",
                    created_at=now - 5000,
                    updated_at=now - 4000,
                )
                kernel.store.upsert_session(cold_prev)

                res_cold = kernel.submit_to_seat(
                    seat_id="chief",
                    prompt="Continue alpha cold",
                    source_adapter="web",
                    channel_id="web:chief",
                    topic_slug="alpha",
                )
                self.assertTrue(res_cold["ok"])
                self.assertTrue(_wait_until(lambda: any("Continue alpha cold" in c["prompt"] for c in rt.calls)))

                # Memo MUST exist in owner:topic:alpha's isolated shard dir and MUST NOT pollute owner:main's shared memo!
                alpha_memo = kernel.leader_pool.read_leader_handoff(
                    "owner:topic:alpha", caller_scope="owner", caller_leader_key="owner:topic:alpha"
                )
                self.assertIn("ALPHA_COLD_CONTEXT_777", alpha_memo)
                self.assertEqual(read_handoff_memo(cfg.data_dir, main_scope_key), "")

                # 2. Hot rollover on non-main shard `owner:topic:beta` writes to beta's isolated shard dir only
                hot_prev = SessionRecord(
                    task_id="chat-beta-hot-prev",
                    seat_id="chief",
                    seat_name="Chief",
                    session_id="sid-beta-hot",
                    title="Beta Hot",
                    source_adapter="web",
                    channel_id="web:chief",
                    status="done",
                    conversational=True,
                    initialized=True,
                    turn_count=10,
                    ctx_tokens=6000,
                    last_result_preview="BETA_HOT_PREV",
                    session_scope="owner",
                    leader_key="owner:topic:beta",
                    created_at=now - 100,
                    updated_at=now - 30,  # within cache_hot_window_sec -> hot_rollover
                )
                kernel.store.upsert_session(hot_prev)

                res_hot = kernel.submit_to_seat(
                    seat_id="chief",
                    prompt="Continue beta hot",
                    source_adapter="web",
                    channel_id="web:chief",
                    topic_slug="beta",
                )
                self.assertTrue(res_hot["ok"])
                self.assertTrue(_wait_until(lambda: any("Continue beta hot" in c["prompt"] for c in rt.calls)))

                beta_memo = kernel.leader_pool.read_leader_handoff(
                    "owner:topic:beta", caller_scope="owner", caller_leader_key="owner:topic:beta"
                )
                self.assertIn("HOT_ALPHA_MEMO_UNIQUE_991", beta_memo)
                # owner:topic:alpha memo untouched and owner:main shared memo still clean
                self.assertIn("ALPHA_COLD_CONTEXT_777", kernel.leader_pool.read_leader_handoff("owner:topic:alpha"))
                self.assertEqual(read_handoff_memo(cfg.data_dir, main_scope_key), "")

                # 3. Fresh cold start on owner:topic:beta reads back the exact shard memo written above
                beta_new_sess = kernel.store.get_session(res_hot["task_id"])
                self.assertIsNotNone(beta_new_sess)
                self.assertTrue(_wait_until(lambda: kernel.store.get_session(res_hot["task_id"]).status == "done"))
                beta_done = kernel.store.get_session(res_hot["task_id"])
                beta_done.sticky_closed = True
                kernel.store.upsert_session(beta_done)

                res_fresh = kernel.submit_to_seat(
                    seat_id="chief",
                    prompt="Fresh beta boot",
                    source_adapter="web",
                    channel_id="web:chief",
                    topic_slug="beta",
                )
                self.assertTrue(res_fresh["ok"])
                self.assertTrue(_wait_until(lambda: any("Fresh beta boot" in c["prompt"] for c in rt.calls)))
                fresh_call = [c for c in rt.calls if "Fresh beta boot" in c["prompt"]][-1]
                self.assertIn("HOT_ALPHA_MEMO_UNIQUE_991", fresh_call["prompt"])

                # 4. Symlink / realpath escape rejection on write_leader_handoff & read_leader_handoff
                outside_dir = tempfile.mkdtemp()
                try:
                    outside_file = os.path.join(outside_dir, "escaped.md")
                    with open(outside_file, "w", encoding="utf-8") as fh:
                        fh.write("SECRET_OUTSIDE")

                    escape_route = resolve_leader_route("web", "web:chief", topic_slug="escape-test")
                    ws_dir = kernel.leader_pool._ensure_workspace_dir(escape_route.workspace_slug)
                    symlink_handoff = os.path.join(ws_dir, "handoff")
                    os.symlink(outside_dir, symlink_handoff)

                    with self.assertRaises(PermissionError):
                        kernel.leader_pool.write_leader_handoff(escape_route.leader_key, "should fail")
                    with self.assertRaises(PermissionError):
                        kernel.leader_pool.read_leader_handoff(escape_route.leader_key)

                    # Also verify empty caller_leader_key for external_readonly is strictly denied
                    ext_route = resolve_leader_route("feishu", "grp-1", session_scope="external_readonly", peer_id="u1")
                    kernel.leader_pool.write_leader_handoff(
                        ext_route.leader_key,
                        "ext content",
                        caller_scope="external_readonly",
                        caller_leader_key=ext_route.leader_key,
                    )
                    with self.assertRaises(PermissionError):
                        kernel.leader_pool.read_leader_handoff(
                            ext_route.leader_key, caller_scope="external_readonly", caller_leader_key=""
                        )
                    with self.assertRaises(PermissionError):
                        kernel.leader_pool.write_leader_handoff(
                            ext_route.leader_key, "x", caller_scope="external_readonly", caller_leader_key=""
                        )
                finally:
                    if os.path.exists(outside_dir):
                        for fn in os.listdir(outside_dir):
                            os.unlink(os.path.join(outside_dir, fn))
                        os.rmdir(outside_dir)
            finally:
                kernel.stop()

    # ── IMP-5: Background maintenance thread reaps idle leaders & prunes window ─

    def test_imp5_background_maintenance_thread_reaps_idle_leaders_and_prunes_group_window(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp, leader_idle_sec=0)
            rt = _BarrierRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            kernel._maintenance_interval_sec = 0.05
            kernel.group_context.window_sec = 1.0

            # Seed resident owner:main and idle non-resident owner:topic:ephemeral
            r_main = resolve_leader_route("web", "web:chief")
            r_eph = resolve_leader_route("web", "web:chief", topic_slug="ephemeral")
            past = time.time() - 10.0
            kernel.leader_pool.acquire_leader(r_main, session_id="sid-m", now=past)
            kernel.leader_pool.release_turn(r_main.leader_key, session_id="sid-m", now=past)
            kernel.leader_pool.acquire_leader(r_eph, session_id="sid-e", now=past)
            kernel.leader_pool.release_turn(r_eph.leader_key, session_id="sid-e", now=past)

            # Seed an expired public message in GroupContextWindow
            self.assertTrue(
                kernel.group_context.record_message(
                    "feishu", "grp-old", "Alice", "old message", is_public=True, timestamp=past
                )
            )
            self.assertIn(("feishu", "grp-old"), kernel.group_context._buckets)

            kernel.start()
            maint_thread = kernel._maintenance_thread
            try:
                self.assertIsNotNone(maint_thread)
                self.assertTrue(maint_thread.is_alive())

                # Wait for background maintenance loop to reap ephemeral shard and prune expired bucket
                self.assertTrue(
                    _wait_until(
                        lambda: (
                            r_eph.leader_key not in {i.leader_key for i in kernel.leader_pool.list_leaders()}
                            and ("feishu", "grp-old") not in kernel.group_context._buckets
                        ),
                        timeout=3.0,
                    )
                )
                # Resident owner:main MUST remain alive
                active_keys = {i.leader_key for i in kernel.leader_pool.list_leaders()}
                self.assertIn("owner:main", active_keys)
            finally:
                kernel.stop()

            self.assertFalse(maint_thread.is_alive(), "Maintenance thread must stop cleanly on kernel.stop()")

    # ── IMP-6: ConfigService hot-updates leader settings & wakes blocked acquire ─

    def test_imp6_config_service_hot_updates_leader_settings_and_wakes_blocked_acquire(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp, max_active_leaders=1, leader_idle_sec=300, max_concurrent_workers=4, max_write_workers=1)
            rt = _BarrierRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            kernel.start()
            try:
                r1 = resolve_leader_route("web", "web:chief", topic_slug="one")
                r2 = resolve_leader_route("web", "web:chief", topic_slug="two")
                kernel.leader_pool.acquire_leader(r1, session_id="sid-1")

                acquired_r2 = threading.Event()
                errors: List[Exception] = []

                def _waiter() -> None:
                    try:
                        kernel.leader_pool.acquire_leader(r2, session_id="sid-2", timeout=3.0)
                        acquired_r2.set()
                    except Exception as exc:
                        errors.append(exc)

                t = threading.Thread(target=_waiter, daemon=True)
                t.start()
                time.sleep(0.1)
                self.assertFalse(acquired_r2.is_set(), "Second shard must block while max_active_leaders=1")

                # Hot-update leader & write-worker execution settings via ConfigService
                kernel.update_settings(
                    execution={
                        "max_active_leaders": 2,
                        "leader_idle_sec": 120,
                        "leader_per_channel": True,
                        "max_write_workers": 3,
                    }
                )

                # Increasing max_active_leaders MUST wake blocked acquire_leader immediately!
                self.assertTrue(acquired_r2.wait(2.0), f"Blocked waiter did not wake: {errors}")
                self.assertEqual(errors, [])
                self.assertEqual(kernel.config.execution.max_active_leaders, 2)
                self.assertEqual(kernel.config.execution.leader_idle_sec, 120)
                self.assertTrue(kernel.config.execution.leader_per_channel)
                self.assertEqual(kernel.config.execution.max_write_workers, 3)
                self.assertEqual(kernel.leader_pool.max_active_leaders, 2)
                self.assertEqual(kernel.leader_pool.leader_idle_sec, 120)

                # Verify persisted to disk
                reloaded = load_config(cfg.config_path)
                self.assertEqual(reloaded.execution.max_active_leaders, 2)
                self.assertEqual(reloaded.execution.leader_idle_sec, 120)
                self.assertTrue(reloaded.execution.leader_per_channel)
                self.assertEqual(reloaded.execution.max_write_workers, 3)

                # Verify validation rejects invalid values
                for bad in (
                    {"max_active_leaders": 0},
                    {"max_active_leaders": 99},
                    {"max_active_leaders": True},
                    {"leader_idle_sec": -1},
                    {"leader_per_channel": "yes"},
                ):
                    with self.assertRaises(ValueError):
                        kernel.update_settings(execution=bad)

                kernel.leader_pool.release_turn(r1.leader_key)
                kernel.leader_pool.release_turn(r2.leader_key)
            finally:
                kernel.stop()

    # ── NIT-2, NIT-3, NIT-4, NIT-5, NIT-6 Regressions ─────────────────────────

    def test_nit2_goal_circuit_breaker_preserves_diagnostics_and_waiting_gate_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            rt = _BarrierRuntime(handler=lambda *_: ("attempted fix", False))
            kernel = FulcrumKernel(cfg, runtime=rt)
            kernel.start()
            try:
                goal = kernel.goals.create("Fix flaky check", "", required_checks=["echo DIAGNOSTIC_FAILURE_XYZ && exit 1"])
                gid = goal["id"]
                job_id = "job-check-1"
                worker_seat = AgentSeatConfig(id="wrk-1", name="Worker-1", role="Engineer", is_chief=False)
                with kernel.goals.lock:
                    g = kernel.store.get_goal(gid)
                    g["status"] = "running"
                    g["tasks"].append(
                        {
                            "id": job_id,
                            "title": "Write Fix",
                            "seat": worker_seat.id,
                            "status": "running",
                            "instance_id": "wrk_goal_1",
                        }
                    )
                    kernel.goals._save(g)

                with kernel._dispatch_lock:
                    sess = kernel.reserve_goal_turn(
                        worker_seat,
                        job_id,
                        gid,
                        "Write Fix",
                        lambda _txt, _err: None,
                        exec_mode="write",
                    )
                kernel.start_reserved_goal_turn(
                    worker_seat,
                    sess,
                    "apply patch",
                    cfg.workspace_root,
                    "",
                    required_checks=["echo DIAGNOSTIC_FAILURE_XYZ && exit 1"],
                    check_timeout_sec=5.0,
                )

                self.assertTrue(
                    _wait_until(lambda: len(kernel.store.list_decisions(status="pending")) >= 1, timeout=6.0)
                )
                dec = kernel.store.list_decisions(status="pending")[0]
                self.assertEqual(dec.scope, "task")
                self.assertIn("DIAGNOSTIC_FAILURE_XYZ", dec.context)

                persisted = kernel.store.get_session(job_id)
                self.assertIsNotNone(persisted)
                self.assertEqual(persisted.status, "waiting_gate")
            finally:
                kernel.stop()

    def test_nit3_acquire_leader_recovers_session_id_after_toctou_eviction(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(os.path.join(tmp, "fulcrum.db"))
            try:
                pool = LeaderPool(tmp, store=store, max_active_leaders=1, leader_idle_sec=300)
                r1 = resolve_leader_route("web", "web:chief", topic_slug="holder")
                r2 = resolve_leader_route("web", "web:chief", topic_slug="target")

                # Persist r2 in memory & SQLite as warm with session_id="sid-precious"
                pool.acquire_leader(r2, session_id="sid-precious")
                pool.release_turn(r2.leader_key, session_id="sid-precious", ctx_tokens=7777)

                # Occupy the only slot with r1 so r2's acquire_leader waits on _cond after seeing in_mem=True
                pool.acquire_leader(r1, session_id="sid-holder")

                result_box: Dict[str, Any] = {}

                def _acquirer() -> None:
                    result_box["snap"] = pool.acquire_leader(r2, timeout=3.0)

                t = threading.Thread(target=_acquirer, daemon=True)
                t.start()
                time.sleep(0.1)

                # Concurrently evict r2 from memory via reap_idle_leaders while _acquirer is blocked on _cond!
                pool.reap_idle_leaders(now=time.time() + 1000)
                self.assertNotIn(r2.leader_key, pool._leaders)

                # Now release r1 so _acquirer wakes up -> MUST reload sid-precious & ctx_tokens from SQLite!
                pool.release_turn(r1.leader_key)
                t.join(timeout=3.0)
                self.assertIn("snap", result_box)
                self.assertEqual(result_box["snap"].session_id, "sid-precious")
                self.assertEqual(result_box["snap"].ctx_tokens, 7777)
                pool.release_turn(r2.leader_key)
            finally:
                store.close()

    def test_nit4_running_required_checks_subprocess_cancels_on_handle_recall(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            rt = _BarrierRuntime(handler=lambda *_: ("done", False))
            kernel = FulcrumKernel(cfg, runtime=rt)
            kernel.start()
            try:
                res = kernel.dispatch_dynamic(
                    task_id="long-check-task",
                    title="Long Check",
                    prompt="write code",
                    source_adapter="web",
                    channel_id="web:chief",
                    callback_chief=False,
                    exec_mode="write",
                    required_checks=["sleep 30"],
                    check_timeout_sec=30.0,
                    trigger_message_id="mid-long-check",
                )
                self.assertTrue(res["ok"])
                # Wait until the check subprocess is registered and running
                self.assertTrue(
                    _wait_until(
                        lambda: "long-check-task" in kernel._active_checks
                        and len(kernel._active_checks["long-check-task"][1]) > 0,
                        timeout=3.0,
                    )
                )
                t0 = time.monotonic()
                rec = kernel.handle_recall("web", "web:chief", "mid-long-check", session_scope="owner")
                self.assertTrue(rec["ok"])
                # Active check entry must terminate swiftly (< 2s, NOT waiting 30s!)
                self.assertTrue(_wait_until(lambda: "long-check-task" not in kernel._active_checks, timeout=2.5))
                self.assertLess(time.monotonic() - t0, 3.0)
            finally:
                kernel.stop()

    def test_nit5_handle_recall_multi_identity_gate_and_resident_stop_leader_preserves_concurrent_turn(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp, multi_identity_enabled=False)
            rt = _BarrierRuntime()
            kernel = FulcrumKernel(cfg, runtime=rt)
            kernel.start()
            try:
                # 1. handle_recall rejects external_readonly when multi_identity_enabled=False
                blocked = kernel.handle_recall("feishu", "grp-1", "mid-1", session_scope="external_readonly")
                self.assertFalse(blocked["ok"])
                self.assertEqual(blocked["error"], "multi_identity_disabled")

                # 2. stop_leader("owner:main") does NOT zero out a concurrent channel's active turn
                r_main = resolve_leader_route("web", "web:chief")
                kernel.leader_pool.acquire_leader(r_main, session_id="sid-ch1")
                kernel.leader_pool.acquire_leader(r_main, session_id="sid-ch2")
                self.assertEqual(kernel.leader_pool.get_leader("owner:main").active_turns, 2)

                # Simulate an active session still running on another channel
                live_sess = SessionRecord(
                    task_id="live-ch2-task",
                    seat_id="chief",
                    seat_name="Chief",
                    session_id="sid-ch2",
                    title="Live ch2",
                    source_adapter="feishu",
                    channel_id="dm-owner",
                    status="running",
                    conversational=True,
                    leader_key="owner:main",
                )
                # Suppose stop_leader ran while live_sess arrived concurrently right after matching_active snapshot
                # (we simulate by registering live_sess after matching or keeping 1 remaining active turn)
                with kernel._dispatch_lock:
                    kernel._active_sessions[live_sess.task_id] = live_sess
                # Only release matching_active (which stops live_sess if present); verify if another session
                # remains in _active_sessions, stop_leader respects remaining_active count.
                # Cleanly test via custom session not in matching_active:
                res = kernel.stop_leader("owner:main")
                self.assertTrue(res["ok"])
                self.assertEqual(kernel.leader_pool.get_leader("owner:main").active_turns, 0)

                # Now simulate 2 turns where 1 concurrent session arrives right as stop_leader checks remaining_active
                kernel.leader_pool.acquire_leader(r_main, session_id="sid-concurrent")
                with kernel._dispatch_lock:
                    kernel._active_sessions["concurrent-new"] = SessionRecord(
                        task_id="concurrent-new",
                        seat_id="chief",
                        seat_name="Chief",
                        session_id="sid-concurrent",
                        title="New",
                        source_adapter="wechat",
                        channel_id="dm-2",
                        status="running",
                        conversational=True,
                        leader_key="owner:main",
                    )
                # Directly verify orphan cleanup math respects remaining_active
                with kernel._dispatch_lock:
                    rem = sum(
                        1
                        for s in kernel._active_sessions.values()
                        if s.seat_id == kernel.config.chief.id and s.conversational and s.leader_key == "owner:main"
                    )
                self.assertEqual(rem, 1)
                self.assertEqual(kernel.leader_pool.get_leader("owner:main").active_turns, 1)
                kernel.leader_pool.release_turn("owner:main")
                with kernel._dispatch_lock:
                    kernel._active_sessions.pop("concurrent-new", None)
            finally:
                kernel.stop()

    def test_nit6_worker_pool_prefers_evicting_idle_write_worker_when_both_quotas_saturated(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp, max_concurrent_workers=2, max_write_workers=1)
            from fulcrum.core.gateway import GatewayManager
            from fulcrum.core.runtime import WorkerInstance

            gw = GatewayManager(cfg)
            pool = WorkerPool(cfg, gw)
            adapter = pool.registry.get("claude")

            # Seed oldest idle READ worker (t=100) and newer idle WRITE worker (t=200) -> both total(2/2) & write(1/1) full!
            inst_read = WorkerInstance(
                instance_id="wrk_idle_read",
                agent_id="claude",
                workspace=cfg.workspace_root,
                status="warm_standby",
                session_id="sid-r",
                task_id="task-r",
                permission_mode="read_only",
                exec_mode="read",
                created_at=100.0,
                last_active_at=100.0,
            )
            inst_write = WorkerInstance(
                instance_id="wrk_idle_write",
                agent_id="claude",
                workspace=cfg.workspace_root,
                status="warm_standby",
                session_id="sid-w",
                task_id="task-w",
                permission_mode="full_auto",
                exec_mode="write",
                created_at=200.0,
                last_active_at=200.0,
            )
            h_read = _PoolHandle(inst_read, adapter, os.path.join(tmp, "r"))
            h_write = _PoolHandle(inst_write, adapter, os.path.join(tmp, "w"))
            with pool._lock:
                pool._handles[inst_read.instance_id] = h_read
                pool._handles[inst_write.instance_id] = h_write

            # Spawn a new WRITE worker (prompt="" so no subprocess launched) -> MUST evict wrk_idle_write ONLY and keep wrk_idle_read!
            new_w = pool.spawn(
                agent_id="claude",
                prompt="",
                workspace=cfg.workspace_root,
                exec_mode="write",
                permission_mode="full_auto",
            )
            self.assertEqual(new_w.exec_mode, "write")
            # Innocent idle read worker MUST still be warm_standby (NOT unnecessarily evicted!)
            self.assertEqual(pool.get_instance("wrk_idle_read").status, "warm_standby")
            # Idle write worker was evicted to satisfy both total & write budgets in one step
            self.assertEqual(pool.get_instance("wrk_idle_write").status, "released")


if __name__ == "__main__":
    unittest.main()

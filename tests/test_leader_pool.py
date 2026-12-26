"""Unit tests for Phase 1: Layer 2 Multi-Instance LeaderPool, shard routing, public group window & SQLite migration."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
import tempfile
import threading
import time
import unittest

from fulcrum.config import config_from_dict, load_config, persist_config, write_json_secure
from fulcrum.core.leader_pool import LeaderInstance, LeaderPool, format_leader_role_prompt
from fulcrum.core.leader_routing import (
    GroupContextWindow,
    LeaderRoute,
    is_safe_workspace_slug,
    make_workspace_slug,
    resolve_leader_route,
)
from fulcrum.core.store import StateStore
from fulcrum.core.types import SessionRecord


class TestLeaderRouting(unittest.TestCase):
    def test_owner_main_default_and_backward_compat(self) -> None:
        r_web = resolve_leader_route("web", "web:chief")
        self.assertEqual(r_web.leader_key, "owner:main")
        self.assertEqual(r_web.scope, "owner")
        self.assertTrue(r_web.is_resident)
        self.assertTrue(is_safe_workspace_slug(r_web.workspace_slug))

        # Single-owner private chat defaults to owner:main unless leader_per_channel=True
        r_dm = resolve_leader_route("wechat", "dm-owner-01")
        self.assertEqual(r_dm.leader_key, "owner:main")
        self.assertTrue(r_dm.is_resident)

        # Immutable dataclass
        with self.assertRaises(Exception):
            r_web.leader_key = "owner:hacked"  # type: ignore[misc]

    def test_owner_topic_and_channel_and_group_sharding(self) -> None:
        r_topic = resolve_leader_route("web", "web:chief", topic_slug="release-v2")
        self.assertEqual(r_topic.leader_key, "owner:topic:release-v2")
        self.assertEqual(r_topic.scope, "owner")
        self.assertFalse(r_topic.is_resident)
        self.assertTrue(is_safe_workspace_slug(r_topic.workspace_slug))

        # Group channels shard automatically even with leader_per_channel=False
        r_group = resolve_leader_route("feishu", "group:team-alpha")
        self.assertTrue(r_group.leader_key.startswith("owner:ch:feishu:"))
        self.assertFalse(r_group.is_resident)

        r_group_flag = resolve_leader_route("feishu", "chat-99", is_group=True)
        self.assertEqual(r_group_flag.leader_key, "owner:ch:feishu:chat-99")
        self.assertFalse(r_group_flag.is_resident)

        # Explicit leader_per_channel=True shards non-main channels, while keeping main channel resident
        r_ch = resolve_leader_route("feishu", "dm-proj-x", leader_per_channel=True)
        self.assertEqual(r_ch.leader_key, "owner:ch:feishu:dm-proj-x")
        self.assertFalse(r_ch.is_resident)

        r_main_still = resolve_leader_route("web", "web:chief", leader_per_channel=True)
        self.assertEqual(r_main_still.leader_key, "owner:main")
        self.assertTrue(r_main_still.is_resident)

    def test_external_readonly_sharding(self) -> None:
        r_ext = resolve_leader_route(
            "feishu",
            "group-101",
            session_scope="external_readonly",
            topic_slug="ignored-for-ext",
            peer_id="user_alice",
        )
        self.assertEqual(r_ext.leader_key, "ext:feishu:group-101:user_alice")
        self.assertEqual(r_ext.scope, "external_readonly")
        self.assertFalse(r_ext.is_resident)
        self.assertTrue(is_safe_workspace_slug(r_ext.workspace_slug))

    def test_path_traversal_sanitization_and_collision_resistance(self) -> None:
        evil_inputs = [
            "../../etc/passwd",
            "..\\..\\Windows\\System32",
            "/etc/shadow",
            "../../../.fulcrum/config.json",
            "topic/../../owner:main",
            "....",
        ]
        slugs = set()
        for bad in evil_inputs:
            r_topic = resolve_leader_route("web", "web:chief", topic_slug=bad)
            r_ext = resolve_leader_route(
                bad,
                bad,
                session_scope="external_readonly",
                peer_id=bad,
            )
            for route in (r_topic, r_ext):
                self.assertNotIn("..", route.workspace_slug)
                self.assertNotIn("/", route.workspace_slug)
                self.assertNotIn("\\", route.workspace_slug)
                self.assertRegex(route.workspace_slug, r"^[A-Za-z0-9][A-Za-z0-9._-]+$")
                self.assertTrue(is_safe_workspace_slug(route.workspace_slug))
                self.assertNotIn("..", route.leader_key)
                self.assertNotIn("/", route.leader_key)
                slugs.add(route.workspace_slug)

        # Similar strings with different traversal characters must not collide
        r_a = resolve_leader_route("web", "c1", topic_slug="../../etc/passwd")
        r_b = resolve_leader_route("web", "c1", topic_slug="etc_passwd")
        self.assertNotEqual(r_a.leader_key, r_b.leader_key)
        self.assertNotEqual(r_a.workspace_slug, r_b.workspace_slug)
        self.assertEqual(len(slugs), len(evil_inputs) * 2)


class TestGroupContextWindow(unittest.TestCase):
    def test_expiration_redaction_public_gate_and_cross_group_isolation(self) -> None:
        win = GroupContextWindow(
            window_sec=600.0,
            max_messages=30,
            extra_secrets=["my-custom-super-secret-value-1234"],
        )
        t0 = 1_700_000_000.0

        # Non-public (private/unmarked) messages MUST NOT enter the window
        self.assertFalse(win.record_message("feishu", "grp-A", "Owner", "private DM text", timestamp=t0))
        self.assertEqual(win.get_messages("feishu", "grp-A", now=t0), [])

        # Public messages enter and secrets are redacted
        secret_msg = (
            "Check key sk-ant-api03-1234567890abcdef1234567890 and "
            "ghp_1234567890abcdefghij1234567890 and my-custom-super-secret-value-1234"
        )
        self.assertTrue(
            win.record_message("feishu", "grp-A", "Alice", secret_msg, is_public=True, timestamp=t0)
        )
        self.assertTrue(
            win.record_message("feishu", "grp-A", "Bob", "second message", is_public=True, timestamp=t0 + 200)
        )
        # Different group must be completely isolated
        self.assertTrue(
            win.record_message("feishu", "grp-B", "Charlie", "group B only", is_public=True, timestamp=t0 + 205)
        )

        formatted_a = win.format_window("feishu", "grp-A", limit=12, now=t0 + 300)
        self.assertIn("Alice", formatted_a)
        self.assertIn("Bob", formatted_a)
        self.assertNotIn("Charlie", formatted_a)
        self.assertNotIn("group B only", formatted_a)
        self.assertNotIn("sk-ant-api03", formatted_a)
        self.assertNotIn("ghp_1234567890", formatted_a)
        self.assertNotIn("my-custom-super-secret-value-1234", formatted_a)
        self.assertIn("[REDACTED:L3_ANTHROPIC_KEY]", formatted_a)
        self.assertIn("[REDACTED:L3_GITHUB_PAT]", formatted_a)
        self.assertIn("[REDACTED:L3_CONFIG_SECRET]", formatted_a)

        # After 601s from t0, first message expires while second (at t0+200) remains
        msgs_after = win.get_messages("feishu", "grp-A", now=t0 + 601)
        self.assertEqual(len(msgs_after), 1)
        self.assertEqual(msgs_after[0].sender_label, "Bob")

        # After 900s from t0, all messages in grp-A expire
        self.assertEqual(win.format_window("feishu", "grp-A", now=t0 + 900), "")

    def test_ring_buffer_capacity_limit(self) -> None:
        win = GroupContextWindow(window_sec=600.0, max_messages=30)
        t0 = 1_700_000_000.0
        for i in range(45):
            win.record_message("wechat", "grp-ring", f"U{i}", f"msg-{i}", is_public=True, timestamp=t0 + i)
        all_msgs = win.get_messages("wechat", "grp-ring", limit=50, now=t0 + 50)
        self.assertEqual(len(all_msgs), 30)
        self.assertEqual(all_msgs[0].text, "msg-15")
        self.assertEqual(all_msgs[-1].text, "msg-44")

        # format_window respects default limit=12
        recent = win.get_messages("wechat", "grp-ring", limit=12, now=t0 + 50)
        self.assertEqual(len(recent), 12)
        self.assertEqual(recent[0].text, "msg-33")


class TestLeaderPool(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = self.tmp.name
        self.store = StateStore(os.path.join(self.data_dir, "fulcrum.db"))

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_concurrency_semaphore_queue_and_wakeup(self) -> None:
        pool = LeaderPool(self.data_dir, store=self.store, max_active_leaders=2, leader_idle_sec=300)
        r_main = resolve_leader_route("web", "web:chief")
        r_t1 = resolve_leader_route("web", "web:chief", topic_slug="alpha")
        r_t2 = resolve_leader_route("web", "web:chief", topic_slug="beta")

        inst_main = pool.acquire_leader(r_main, session_id="sid-main")
        inst_t1 = pool.acquire_leader(r_t1, session_id="sid-alpha")
        self.assertEqual(inst_main.status, "running")
        self.assertEqual(inst_t1.status, "running")

        # Verify timeout when budget is full
        with self.assertRaises(TimeoutError):
            pool.acquire_leader(r_t2, timeout=0.05)

        # Spawn a 3rd shard waiter that blocks until r_t1 releases its turn
        started = threading.Event()
        acquired = threading.Event()
        result_holder: list[LeaderInstance] = []

        def _waiter() -> None:
            started.set()
            inst = pool.acquire_leader(r_t2, session_id="sid-beta", timeout=3.0)
            result_holder.append(inst)
            acquired.set()

        th = threading.Thread(target=_waiter, daemon=True)
        th.start()
        started.wait(timeout=1.0)
        time.sleep(0.08)
        self.assertFalse(acquired.is_set(), "Third shard must stay queued while 2 leaders are active")

        # Releasing r_t1 wakes waiter immediately
        released = pool.release_turn(r_t1.leader_key, ctx_tokens=12000)
        self.assertIsNotNone(released)
        self.assertEqual(released.status, "warm")
        self.assertEqual(released.ctx_tokens, 12000)

        self.assertTrue(acquired.wait(timeout=2.0), "Queued shard should wake up after release_turn")
        th.join(timeout=2.0)
        self.assertEqual(len(result_holder), 1)
        self.assertEqual(result_holder[0].leader_key, r_t2.leader_key)
        self.assertEqual(result_holder[0].status, "running")

        # Cleanup
        pool.release_turn(r_main.leader_key, ctx_tokens=5000)
        pool.release_turn(r_t2.leader_key, ctx_tokens=8000)

    def test_reap_idle_leaders_and_resident_immunity_and_resume_window(self) -> None:
        pool = LeaderPool(
            self.data_dir,
            store=self.store,
            max_active_leaders=4,
            leader_idle_sec=300,
            resume_window_sec=5400,
        )
        t0 = 1_700_000_000.0
        r_main = resolve_leader_route("web", "web:chief")
        r_topic = resolve_leader_route("web", "web:chief", topic_slug="perf")
        r_ext = resolve_leader_route("feishu", "grp-1", session_scope="external_readonly", peer_id="u_bob")

        pool.acquire_leader(r_main, session_id="sid-main", now=t0)
        pool.acquire_leader(r_topic, session_id="sid-perf", now=t0)
        pool.acquire_leader(r_ext, session_id="sid-bob", now=t0)

        pool.release_turn(r_main.leader_key, ctx_tokens=200_000, now=t0 + 10)
        pool.release_turn(r_topic.leader_key, ctx_tokens=40_000, now=t0 + 10)
        pool.release_turn(r_ext.leader_key, ctx_tokens=15_000, now=t0 + 10)

        # Before 300s idle threshold: nothing reaped
        self.assertEqual(pool.reap_idle_leaders(now=t0 + 250), [])

        # At t0 + 320 (>= 300s idle): non-resident shards reaped, owner:main stays resident!
        reaped = set(pool.reap_idle_leaders(now=t0 + 320))
        self.assertEqual(reaped, {r_topic.leader_key, r_ext.leader_key})

        active_keys = {i.leader_key for i in pool.list_leaders(include_stopped=False)}
        self.assertEqual(active_keys, {"owner:main"})
        main_inst = pool.get_leader("owner:main")
        self.assertIsNotNone(main_inst)
        self.assertTrue(main_inst.is_resident)
        self.assertEqual(main_inst.status, "idle")

        # Resident owner:main integrates with 3-state waterline evaluation
        wl = pool.evaluate_leader_waterline("owner:main", now=t0 + 100)
        self.assertIsNotNone(wl)
        self.assertEqual(wl.action, "hot_compact")

        # Reaped shard preserves session_id in SQLite for 90min --resume
        stored_topic = self.store.get_leader(r_topic.leader_key)
        self.assertIsNotNone(stored_topic)
        self.assertEqual(stored_topic["status"], "stopped")
        self.assertEqual(stored_topic["session_id"], "sid-perf")

        # Re-acquiring within 90min (5400s) resumes the saved session_id
        resumed = pool.acquire_leader(r_topic, now=t0 + 1200)
        self.assertEqual(resumed.session_id, "sid-perf")
        self.assertEqual(resumed.ctx_tokens, 40_000)
        pool.release_turn(r_topic.leader_key, now=t0 + 1210)
        pool.reap_idle_leaders(now=t0 + 1600)

        # Re-acquiring AFTER 90min (5400s) starts a fresh session without stale session_id
        fresh = pool.acquire_leader(r_topic, now=t0 + 1210 + 5500)
        self.assertEqual(fresh.session_id, "")
        pool.release_turn(r_topic.leader_key, now=t0 + 1210 + 5510)

    def test_external_readonly_physical_isolation_and_role_prompts(self) -> None:
        pool = LeaderPool(
            self.data_dir,
            store=self.store,
            extra_secrets=["top-secret-gateway-key-9999"],
        )
        r_main = resolve_leader_route("web", "web:chief")
        r_ext_a = resolve_leader_route("feishu", "grp-1", session_scope="external_readonly", peer_id="alice")
        r_ext_b = resolve_leader_route("feishu", "grp-1", session_scope="external_readonly", peer_id="bob")

        inst_main = pool.acquire_leader(r_main)
        inst_ext_a = pool.acquire_leader(r_ext_a)
        inst_ext_b = pool.acquire_leader(r_ext_b)

        # Each shard gets a distinct 0700 workspace directory under <data_dir>/leaders/
        self.assertNotEqual(inst_main.workspace_dir, inst_ext_a.workspace_dir)
        self.assertNotEqual(inst_ext_a.workspace_dir, inst_ext_b.workspace_dir)
        for inst in (inst_main, inst_ext_a, inst_ext_b):
            self.assertTrue(os.path.isdir(inst.workspace_dir))
            mode = stat.S_IMODE(os.stat(inst.workspace_dir).st_mode)
            self.assertEqual(mode, 0o700)

        # Owner writes HANDOFF_MEMO (with secret redaction & 0600 permissions)
        owner_memo_path = pool.write_leader_handoff(
            r_main.leader_key,
            "Owner private plan with top-secret-gateway-key-9999",
        )
        self.assertEqual(stat.S_IMODE(os.stat(owner_memo_path).st_mode), 0o600)
        owner_memo = pool.read_leader_handoff(r_main.leader_key, caller_scope="owner")
        self.assertIn("Owner private plan", owner_memo)
        self.assertNotIn("top-secret-gateway-key-9999", owner_memo)
        self.assertIn("[REDACTED:L3_CONFIG_SECRET]", owner_memo)

        # External readonly shard can read/write its OWN isolated memo
        pool.write_leader_handoff(
            r_ext_a.leader_key,
            "Public FAQ context for Alice",
            caller_scope="external_readonly",
            caller_leader_key=r_ext_a.leader_key,
        )
        self.assertEqual(
            pool.read_leader_handoff(
                r_ext_a.leader_key,
                caller_scope="external_readonly",
                caller_leader_key=r_ext_a.leader_key,
            ),
            "Public FAQ context for Alice",
        )

        # External readonly shard is PHYSICALLY FORBIDDEN from reading owner:main or another ext shard's memo
        with self.assertRaises(PermissionError):
            pool.read_leader_handoff(
                r_main.leader_key,
                caller_scope="external_readonly",
                caller_leader_key=r_ext_a.leader_key,
            )
        with self.assertRaises(PermissionError):
            pool.read_leader_handoff(
                r_main.leader_key,
                caller_scope="owner",
                caller_leader_key=r_ext_a.leader_key,
            )
        with self.assertRaises(PermissionError):
            pool.read_leader_handoff(
                r_ext_b.leader_key,
                caller_scope="external_readonly",
                caller_leader_key=r_ext_a.leader_key,
            )
        with self.assertRaises(PermissionError):
            pool.write_leader_handoff(
                r_main.leader_key,
                "tamper attempt",
                caller_scope="external_readonly",
                caller_leader_key=r_ext_a.leader_key,
            )

        # Role prompt enforces 3-layer separation and external_readonly boundaries
        owner_prompt = pool.format_leader_role_prompt(r_main)
        self.assertIn("Layer 2", owner_prompt)
        self.assertIn("WorkerPool", owner_prompt)
        self.assertIn("Do NOT directly perform large business code modifications", owner_prompt)

        ext_prompt = format_leader_role_prompt(r_ext_a, group_context="[Public Group Context Window]")
        self.assertIn("STRICT READ-ONLY", ext_prompt)
        self.assertIn("ask-l2", ext_prompt)
        self.assertIn("owner:*", ext_prompt)
        self.assertIn("[Public Group Context Window]", ext_prompt)


class TestLeaderSqliteAndConfig(unittest.TestCase):
    def test_leaders_crud_and_legacy_db_idempotent_migration(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "legacy.db")
            # Construct a minimal pre-Phase-1 SQLite schema without `leaders` table or `leader_key` columns
            conn = sqlite3.connect(db_path)
            conn.executescript(
                """
                CREATE TABLE sessions (
                    task_id TEXT PRIMARY KEY,
                    seat_id TEXT NOT NULL,
                    seat_name TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    source_adapter TEXT NOT NULL DEFAULT 'web',
                    channel_id TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'idle',
                    conversational INTEGER NOT NULL DEFAULT 1,
                    callback_chief INTEGER NOT NULL DEFAULT 0,
                    initialized INTEGER NOT NULL DEFAULT 0,
                    sticky_closed INTEGER NOT NULL DEFAULT 0,
                    turn_count INTEGER NOT NULL DEFAULT 0,
                    worktrees_json TEXT NOT NULL DEFAULT '{}',
                    last_step TEXT NOT NULL DEFAULT '',
                    last_result_preview TEXT NOT NULL DEFAULT '',
                    gateway_slot TEXT NOT NULL DEFAULT 'primary',
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                INSERT INTO sessions (
                    task_id, seat_id, seat_name, session_id, title, created_at, updated_at
                ) VALUES ('legacy-t1', 'chief', 'Assistant', 's-old', 'Legacy Chat', 100.0, 100.0);
                """
            )
            conn.commit()
            conn.close()

            # First open triggers migration; second open verifies idempotency
            store1 = StateStore(db_path)
            store1.close()
            store = StateStore(db_path)
            try:
                # Legacy session row receives safe default leader_key='owner:main' & caller_leader_key=''
                legacy = store.get_session("legacy-t1")
                self.assertIsNotNone(legacy)
                self.assertEqual(legacy.leader_key, "owner:main")
                self.assertEqual(legacy.caller_leader_key, "")

                # Index idx_sessions_leader_key exists
                indexes = {
                    r[1]
                    for r in store._conn.execute("PRAGMA index_list(sessions)").fetchall()
                }
                self.assertIn("idx_sessions_leader_key", indexes)

                # New session persists custom leader_key and caller_leader_key
                rec = SessionRecord(
                    task_id="worker-t2",
                    seat_id="worker",
                    seat_name="Worker",
                    session_id="sid-w2",
                    title="Shard task",
                    leader_key="owner:topic:billing",
                    caller_leader_key="owner:topic:billing",
                )
                store.upsert_session(rec)
                loaded = store.get_session("worker-t2")
                self.assertIsNotNone(loaded)
                self.assertEqual(loaded.leader_key, "owner:topic:billing")
                self.assertEqual(loaded.caller_leader_key, "owner:topic:billing")
                by_leader = store.list_sessions_by_leader("owner:topic:billing")
                self.assertEqual([s.task_id for s in by_leader], ["worker-t2"])

                # Leaders table CRUD
                saved = store.upsert_leader(
                    {
                        "leader_key": "owner:main",
                        "scope": "owner",
                        "label": "Owner Main Leader",
                        "adapter": "web",
                        "channel_id": "web:chief",
                        "workspace_dir": os.path.join(tmp, "leaders", "owner-main"),
                        "status": "idle",
                        "session_id": "sid-main-1",
                        "ctx_tokens": 12345,
                        "is_resident": True,
                        "last_active_at": 1000.0,
                        "created_at": 900.0,
                    }
                )
                self.assertEqual(saved["leader_key"], "owner:main")
                self.assertTrue(saved["is_resident"])
                self.assertEqual(saved["ctx_tokens"], 12345)

                store.upsert_leader(
                    {
                        "leader_key": "ext:feishu:g1:u1",
                        "scope": "external_readonly",
                        "label": "External U1",
                        "adapter": "feishu",
                        "channel_id": "g1",
                        "workspace_dir": os.path.join(tmp, "leaders", "ext-1"),
                        "status": "warm",
                        "session_id": "sid-ext-1",
                        "ctx_tokens": 500,
                        "is_resident": False,
                        "last_active_at": 1050.0,
                        "created_at": 1000.0,
                    }
                )

                all_leaders = store.list_leaders()
                self.assertEqual(len(all_leaders), 2)
                self.assertEqual(all_leaders[0]["leader_key"], "owner:main")  # resident first

                ext_only = store.list_leaders(scope="external_readonly")
                self.assertEqual([x["leader_key"] for x in ext_only], ["ext:feishu:g1:u1"])

                self.assertTrue(store.delete_leader("ext:feishu:g1:u1"))
                self.assertIsNone(store.get_leader("ext:feishu:g1:u1"))
            finally:
                store.close()

    def test_execution_config_leader_fields_and_example_config(self) -> None:
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        example_path = os.path.join(repo_root, "config.example.json")
        with open(example_path, "r", encoding="utf-8") as fh:
            example_data = json.load(fh)
        self.assertEqual(example_data["execution"]["max_active_leaders"], 6)
        self.assertEqual(example_data["execution"]["leader_idle_sec"], 300)
        self.assertFalse(example_data["execution"]["leader_per_channel"])

        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": tmp,
                    "execution": {
                        "max_active_leaders": 8,
                        "leader_idle_sec": 420,
                        "leader_per_channel": True,
                    },
                },
            )
            cfg = load_config(cfg_path)
            self.assertEqual(cfg.execution.max_active_leaders, 8)
            self.assertEqual(cfg.execution.leader_idle_sec, 420)
            self.assertTrue(cfg.execution.leader_per_channel)
            self.assertEqual(cfg.leaders_dir, os.path.join(cfg.data_dir, "leaders"))

            # Round-trip persist_config preserves new execution fields
            persist_config(cfg)
            reloaded = load_config(cfg_path)
            self.assertEqual(reloaded.execution.max_active_leaders, 8)
            self.assertEqual(reloaded.execution.leader_idle_sec, 420)
            self.assertTrue(reloaded.execution.leader_per_channel)


if __name__ == "__main__":
    unittest.main()

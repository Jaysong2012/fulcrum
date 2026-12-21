"""Phase 2 tests: dynamic seatless dispatch, concurrency budget queuing, non-blocking task gates, and SQLite migration."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
import threading
import time
import unittest

from fulcrum.config import load_config, write_json_secure
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.store import StateStore
from fulcrum.core.types import InboundMessage, SessionRecord

HETEROGENEOUS_CLIS = """#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path

name = Path(sys.argv[0]).name
args = sys.argv[1:]
delay = float(os.environ.get("MOCK_DELAY", "0"))
log_path = os.environ.get("MOCK_CALL_LOG", "")

if name == "claude":
    line = sys.stdin.readline().strip()
    prompt = str((json.loads(line).get("message") or {}).get("content") or "") if line else ""
elif name == "codex":
    prompt = sys.stdin.read()
else:
    prompt = args[args.index("-p") + 1] if "-p" in args else ""

model = ""
for flag in ("--model", "-m"):
    if flag in args and args.index(flag) + 1 < len(args):
        model = args[args.index(flag) + 1]

if log_path:
    with open(log_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"cli": name, "pid": os.getpid(), "model": model, "args": args, "ts": time.time()}) + "\\n")

if "HOLD_FILE:" in prompt:
    marker = prompt.split("HOLD_FILE:", 1)[1].split()[0].strip()
    started = marker + ".started"
    Path(started).write_text(str(os.getpid()), encoding="utf-8")
    deadline = time.monotonic() + 8.0
    while not Path(marker).exists() and time.monotonic() < deadline:
        time.sleep(0.02)

if delay > 0:
    time.sleep(delay)

if name == "claude":
    if '"brief":' in prompt and '"tasks": []' in prompt and "DISPATCH_THREE_CLI" in prompt:
        reply = json.dumps({
            "action": "dispatch",
            "tasks": [
                {"agent": "claude", "model": "claude-opus-4-5", "effort": "high", "title": "Claude Task", "prompt": "run on claude"},
                {"agent": "codex", "model": "gpt-5-codex", "effort": "medium", "title": "Codex Task", "prompt": "run on codex"},
                {"agent": "gemini", "model": "gemini-2.5-pro", "title": "Gemini Task", "prompt": "run on gemini"},
            ],
        })
    elif '"brief":' in prompt and "DISPATCH_THREE_CLI" in prompt:
        reply = json.dumps({"action": "complete", "result": "all three heterogeneous CLIs finished"})
    else:
        reply = f"claude-done model={model} pid={os.getpid()}"
    print(json.dumps({"type": "result", "is_error": False, "session_id": f"cl-{os.getpid()}", "result": reply}), flush=True)
elif name == "codex":
    print(json.dumps({"type": "thread.started", "thread_id": f"cx-{os.getpid()}"}), flush=True)
    print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": f"codex-done model={model} pid={os.getpid()}"}}), flush=True)
    print(json.dumps({"type": "turn.completed"}), flush=True)
else:
    sid = f"gm-{os.getpid()}"
    print(json.dumps({"type": "init", "session_id": sid}), flush=True)
    print(json.dumps({"type": "message", "role": "assistant", "content": f"gemini-done model={model} pid={os.getpid()}"}), flush=True)
    print(json.dumps({"type": "result", "status": "success", "session_id": sid}), flush=True)
"""


def _wait_until(pred, timeout=8.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    return bool(pred())


class TestPhase2DynamicDispatch(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.ws = self.root / "workspace"
        self.ws.mkdir()
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        for name in ("claude", "codex", "gemini"):
            script = self.bin_dir / name
            script.write_text(HETEROGENEOUS_CLIS, encoding="utf-8")
            script.chmod(stat.S_IRWXU)
        self.call_log = self.root / "calls.jsonl"

    def _make_zero_worker_kernel(self, *, max_concurrent_workers=3, extra_env=None):
        cfg_path = self.root / "config.json"
        env = {"MOCK_CALL_LOG": str(self.call_log), **(extra_env or {})}
        write_json_secure(
            str(cfg_path),
            {
                "data_dir": str(self.root / "data"),
                "workspace_root": str(self.ws),
                "runtime": {
                    "provider": "claude-code",
                    "claude_bin": str(self.bin_dir / "claude"),
                    "codex_bin": str(self.bin_dir / "codex"),
                    "idle_warm_sec": 0,
                    "native_cli": ["claude-code", "codex"],
                    "extra_env": env,
                },
                "fleet": {
                    "chief": {"id": "chief", "name": "Assistant", "role": "Coordinator"},
                    "workers": [],
                },
                "agents": {
                    "claude": {"bin": str(self.bin_dir / "claude"), "enabled": True, "gateway_protocols": ["messages"]},
                    "codex": {"bin": str(self.bin_dir / "codex"), "enabled": True, "gateway_protocols": ["responses"]},
                    "gemini": {"bin": str(self.bin_dir / "gemini"), "enabled": True, "gateway_protocols": []},
                },
                "execution": {
                    "max_concurrent_workers": max_concurrent_workers,
                    "default_agent": "claude",
                    "idle_warm_sec": 0,
                    "auto_release": True,
                },
                "profiles": {},
                "gateways": {
                    "pool": [
                        {
                            "id": "primary",
                            "label": "Primary",
                            "model": "claude-sonnet-4-5",
                            "base_url": "https://api.anthropic.com",
                            "api_key": "",
                        }
                    ]
                },
            },
        )
        cfg = load_config(str(cfg_path))
        self.assertEqual(cfg.workers, [])
        kernel = FulcrumKernel(cfg)
        self.addCleanup(kernel.stop)
        return kernel

    def test_zero_static_workers_goal_dispatches_three_heterogeneous_clis_in_parallel(self):
        kernel = self._make_zero_worker_kernel(max_concurrent_workers=4)
        kernel.start()
        goal = kernel.goals.create("DISPATCH_THREE_CLI run across claude codex gemini")
        gid = goal["id"]

        ok = _wait_until(lambda: kernel.store.get_goal(gid)["status"] == "completed", timeout=10.0)
        final = kernel.store.get_goal(gid)
        self.assertTrue(ok, f"Goal did not complete: {final}")
        self.assertEqual(final["result"], "all three heterogeneous CLIs finished")
        self.assertEqual(len(final["tasks"]), 3)
        agents_ran = {t["agent"] for t in final["tasks"]}
        self.assertEqual(agents_ran, {"claude", "codex", "gemini"})
        for task in final["tasks"]:
            self.assertEqual(task["status"], "done")
            self.assertTrue(task.get("instance_id"))
            sess = kernel.store.get_session(task["id"])
            self.assertIsNotNone(sess)
            self.assertEqual(sess.instance_id, task["instance_id"])
            self.assertEqual(sess.agent_id, task["agent"])
            self.assertIsNotNone(kernel.store.get_session_by_instance(task["instance_id"]))

        # Verify actual models & CLIs were invoked via real subprocesses
        calls = [json.loads(line) for line in self.call_log.read_text(encoding="utf-8").splitlines()]
        worker_clis = {c["cli"]: c["model"] for c in calls if c["model"]}
        self.assertEqual(worker_clis.get("claude"), "claude-opus-4-5")
        self.assertEqual(worker_clis.get("codex"), "gpt-5-codex")
        self.assertEqual(worker_clis.get("gemini"), "gemini-2.5-pro")

    def test_concurrency_budget_queues_overflow_and_auto_backfills_on_release(self):
        kernel = self._make_zero_worker_kernel(max_concurrent_workers=2)
        kernel.start()

        m1 = self.root / "release_1"
        m2 = self.root / "release_2"
        r1 = kernel.dispatch_dynamic(title="Job 1", prompt=f"HOLD_FILE:{m1}", agent="gemini", callback_chief=False)
        r2 = kernel.dispatch_dynamic(title="Job 2", prompt=f"HOLD_FILE:{m2}", agent="gemini", callback_chief=False)
        self.assertTrue(r1["ok"] and r2["ok"])
        self.assertEqual(r1["mode"], "spawn")
        self.assertEqual(r2["mode"], "spawn")
        self.assertTrue(_wait_until(lambda: Path(f"{m1}.started").exists() and Path(f"{m2}.started").exists()))
        self.assertEqual(kernel.active_worker_count(), 2)

        # 3rd dispatch exceeds max_concurrent_workers=2 -> queues smoothly instead of returning all_workers_busy
        r3 = kernel.dispatch_dynamic(title="Job 3", prompt="run after slot frees", agent="codex", callback_chief=False)
        self.assertTrue(r3["ok"])
        self.assertEqual(r3["mode"], "queued")
        self.assertEqual(r3["queue_position"], 1)
        self.assertEqual(kernel.store.get_session(r3["task_id"]).status, "queued")

        # Release Job 1 -> Job 3 must automatically backfill and complete even while Job 2 is still running
        m1.write_text("go", encoding="utf-8")
        self.assertTrue(_wait_until(lambda: kernel.store.get_session(r1["task_id"]).status == "done"))
        self.assertTrue(_wait_until(lambda: kernel.store.get_session(r3["task_id"]).status == "done"))
        self.assertEqual(kernel.store.get_session(r2["task_id"]).status, "running")

        m2.write_text("go", encoding="utf-8")
        self.assertTrue(_wait_until(lambda: kernel.store.get_session(r2["task_id"]).status == "done"))
        self.assertEqual(kernel.active_worker_count(), 0)

    def test_task_scoped_non_blocking_gate_does_not_block_sibling_worker_or_chief_chat(self):
        kernel = self._make_zero_worker_kernel(max_concurrent_workers=3)
        kernel.start()

        m_gated = self.root / "hold_gated"
        m_sibling = self.root / "hold_sibling"
        with kernel._dispatch_lock:
            goal = kernel.goals.create("parallel tasks with single task gate")
            goal["status"] = "working"
            goal["tasks"] = [
                {
                    "id": "job-gated",
                    "worker": "auto",
                    "agent": "gemini",
                    "title": "Gated Task",
                    "prompt": f"HOLD_FILE:{m_gated}",
                    "repo": "",
                    "branch": "",
                    "worktree": "none",
                    "status": "queued",
                    "result": "",
                },
                {
                    "id": "job-sibling",
                    "worker": "auto",
                    "agent": "codex",
                    "title": "Sibling Task",
                    "prompt": f"HOLD_FILE:{m_sibling}",
                    "repo": "",
                    "branch": "",
                    "worktree": "none",
                    "status": "queued",
                    "result": "",
                },
            ]
            kernel.store.save_goal(goal)
            kernel.goals.wake.set()

        self.assertTrue(_wait_until(lambda: Path(f"{m_gated}.started").exists() and Path(f"{m_sibling}.started").exists()))

        # Suspend ONLY job-gated on a task-scoped L2 Gate
        gate = kernel.goals.create_task_gate(
            goal["id"],
            "job-gated",
            question="Proceed with schema migration?",
            recommend="Yes, apply migration",
            kind="decision",
        )
        self.assertEqual(gate.scope, "task")
        self.assertTrue(gate.dispatch_id)

        # Goal stays working (NOT paused in waiting); sibling worker completes freely; chief chat responds freely!
        g_mid = kernel.store.get_goal(goal["id"])
        self.assertEqual(g_mid["status"], "working")
        self.assertEqual(next(t for t in g_mid["tasks"] if t["id"] == "job-gated")["status"], "waiting_gate")

        m_sibling.write_text("go", encoding="utf-8")
        self.assertTrue(
            _wait_until(
                lambda: next(t for t in kernel.store.get_goal(goal["id"])["tasks"] if t["id"] == "job-sibling")["status"] == "done"
            )
        )

        # Coordinator chat on independent channel works while task gate is still pending
        chat_res = kernel.handle_inbound(
            InboundMessage(source="web", channel_id="web:chief", target_seat="chief", text="status check")
        )
        self.assertTrue(chat_res["ok"])
        self.assertTrue(_wait_until(lambda: kernel.store.get_session(chat_res["task_id"]).status == "done"))

        # Resolve the task gate -> gated task resumes and completes cleanly
        m_gated.write_text("go", encoding="utf-8")
        kernel.resolve_decision(gate.decision_id, resolution="Approved by owner", status="resolved", actor="owner")
        kernel.goals.wake.set()
        self.assertTrue(
            _wait_until(
                lambda: next(t for t in kernel.store.get_goal(goal["id"])["tasks"] if t["id"] == "job-gated")["status"] == "done"
            )
        )

    def test_coordinator_channels_queue_independently_without_blocking_each_other(self):
        kernel = self._make_zero_worker_kernel(max_concurrent_workers=2)
        kernel.start()

        m_web = self.root / "hold_web_chief"
        res_web = kernel.handle_inbound(
            InboundMessage(source="web", channel_id="web:chief", target_seat="chief", text=f"HOLD_FILE:{m_web}")
        )
        self.assertTrue(res_web["ok"])
        self.assertTrue(_wait_until(lambda: Path(f"{m_web}.started").exists()))

        # Same channel (web, web:chief) queues behind active turn
        res_web_2 = kernel.handle_inbound(
            InboundMessage(source="web", channel_id="web:chief", target_seat="chief", text="second web msg")
        )
        self.assertEqual(res_web_2["mode"], "queued")

        # Different channel (wechat, wx:owner) runs concurrently without waiting for web:chief!
        res_wx = kernel.handle_inbound(
            InboundMessage(source="wechat", channel_id="wx:owner", target_seat="chief", text="quick mobile ping")
        )
        self.assertTrue(res_wx["ok"])
        self.assertNotEqual(res_wx["mode"], "queued")
        self.assertTrue(_wait_until(lambda: kernel.store.get_session(res_wx["task_id"]).status == "done"))
        # Web turn is still running while mobile channel already finished!
        self.assertEqual(kernel.store.get_session(res_web["task_id"]).status, "running")

        m_web.write_text("go", encoding="utf-8")
        self.assertTrue(_wait_until(lambda: kernel.store.get_session(res_web["task_id"]).status == "done"))

    def test_cancelling_instance_expires_pending_tool_permissions_cleanly(self):
        kernel = self._make_zero_worker_kernel(max_concurrent_workers=2)
        kernel.start()

        m_hold = self.root / "hold_perm"
        res = kernel.dispatch_dynamic(title="Perm Task", prompt=f"HOLD_FILE:{m_hold}", agent="gemini", callback_chief=False)
        self.assertTrue(_wait_until(lambda: Path(f"{m_hold}.started").exists()))
        session = kernel._active_sessions[res["task_id"]]

        # Attach a pending tool permission to this running instance
        responded = []
        kernel.tool_permissions.request(
            "tool_perm_test_1",
            session,
            str(self.ws),
            "Bash",
            {"command": "rm -rf /tmp/foo"},
            lambda allow, msg="": responded.append((allow, msg)) or True,
        )
        self.assertTrue(kernel.tool_permissions.has_pending_for_dispatch(session.instance_id))
        self.assertEqual(kernel.store.get_decision("tool_perm_test_1").scope, "tool")
        self.assertEqual(kernel.store.get_decision("tool_perm_test_1").dispatch_id, session.instance_id)

        # Stopping the instance must automatically expire the pending card (preventing dangling approvals)
        kernel.stop_reserved_session(session)
        self.assertFalse(kernel.tool_permissions.has_pending_for_dispatch(session.instance_id))
        self.assertEqual(kernel.store.get_decision("tool_perm_test_1").status, "rejected")

    def test_legacy_sqlite_database_migrates_losslessly(self):
        db_path = str(self.root / "legacy.db")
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
            CREATE TABLE decisions (
                decision_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                question TEXT NOT NULL,
                recommend TEXT NOT NULL,
                alternatives TEXT NOT NULL DEFAULT '',
                context TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'pending',
                resolution TEXT NOT NULL DEFAULT '',
                source_seat TEXT NOT NULL DEFAULT 'chief',
                links_json TEXT NOT NULL DEFAULT '[]',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            INSERT INTO sessions VALUES (
                'legacy-t1', 'A', 'Worker A', 'sid-legacy', 'Old Task', 'web', 'web:A',
                'done', 1, 0, 1, 0, 3, '{}', 'Completed', 'legacy preview', 'primary', 100.0, 200.0
            );
            INSERT INTO decisions VALUES (
                'dec-legacy', 'Old Decision', 'Proceed?', 'Yes', '', '', 'pending', '', 'chief', '[]', 100.0, 200.0
            );
            """
        )
        conn.commit()
        conn.close()

        # Opening legacy DB via StateStore must idempotently ALTER TABLE & preserve all rows
        store = StateStore(db_path)
        self.addCleanup(store.close)
        legacy_sess = store.get_session("legacy-t1")
        self.assertIsNotNone(legacy_sess)
        self.assertEqual(legacy_sess.seat_id, "A")
        self.assertEqual(legacy_sess.last_result_preview, "legacy preview")
        self.assertEqual(legacy_sess.instance_id, "")
        self.assertFalse(legacy_sess.keep_open)

        legacy_dec = store.get_decision("dec-legacy")
        self.assertIsNotNone(legacy_dec)
        self.assertEqual(legacy_dec.scope, "goal")
        self.assertEqual(legacy_dec.dispatch_id, "")

        # Verify new dynamic fields & instance_id index work cleanly after migration
        new_rec = SessionRecord(
            task_id="dyn-t2",
            seat_id="gemini",
            seat_name="Worker (gemini)",
            session_id="sid-new",
            title="Dynamic Task",
            instance_id="wrk_999",
            agent_id="gemini",
            model="gemini-2.5-pro",
            effort="high",
            keep_open=True,
            profile_id="reviewer",
        )
        store.upsert_session(new_rec)
        found = store.get_session_by_instance("wrk_999")
        self.assertIsNotNone(found)
        self.assertEqual(found.task_id, "dyn-t2")
        self.assertEqual(found.agent_id, "gemini")
        self.assertEqual(found.model, "gemini-2.5-pro")
        self.assertEqual(found.effort, "high")
        self.assertTrue(found.keep_open)
        self.assertEqual(found.profile_id, "reviewer")


if __name__ == "__main__":
    unittest.main()

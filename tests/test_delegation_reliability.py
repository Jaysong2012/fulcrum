import json
from pathlib import Path
import subprocess
import tempfile
import sqlite3
import threading
import time
import unittest
from unittest.mock import Mock, patch

from fulcrum.config import load_config, write_json_secure
from fulcrum.core.gateway import is_gateway_failover_error
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import ClaudeCodeRuntime, build_claude_permission_flags, build_codex_permission_flags
from fulcrum.core.types import InboundMessage, OutboundMessage, StreamEvent
from test_orchestrator import FakeRuntime, MemoryAdapter


class TestReliableDelegation(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = str(self.root / "config.json")
        write_json_secure(self.path, {"data_dir": str(self.root / "data"), "workspace_root": tmp.name,
                                      "worktrees_root": str(self.root / "worktrees")})
        self.restart()

    def restart(self):
        if hasattr(self, "kernel"):
            self.kernel.stop()
        self.runtime = FakeRuntime()
        self.kernel = FulcrumKernel(load_config(self.path), runtime=self.runtime)
        self.addCleanup(self.kernel.stop)

    def wait(self, check):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            value = check()
            if value:
                return value
            time.sleep(.01)
        self.fail("condition did not become true")

    def test_accepted_chats_recover_in_order_and_duplicate_is_not_replayed(self):
        self.kernel.start()
        messages = [InboundMessage("web", "web:chief", text) for text in ("first", "second", "third")]
        with patch.object(self.runtime, "submit", return_value="spawn"):
            self.assertEqual([self.kernel.handle_inbound(m)["mode"] for m in messages], ["spawn", "queued", "queued"])
        self.restart()
        self.kernel.start()
        self.wait(lambda: len(self.runtime.calls) == 2)
        self.assertEqual([call["prompt"].splitlines()[0] for call in self.runtime.calls], ["second", "third"])
        self.assertEqual(self.kernel.handle_inbound(messages[1])["mode"], "duplicate")
        self.assertEqual(self.kernel.store.pending_chats(), [])

    def test_chat_delegation_carries_current_conversation_and_soft_errors(self):
        rt = self.runtime
        rt.submit = Mock(return_value="spawn")

        def chat(channel, text, reply):
            self.kernel.handle_inbound(InboundMessage("web", channel, text))
            call = rt.submit.call_args.kwargs
            call["session"].status = "done"
            call["on_complete"](call["session"], reply, False)
            return self.kernel.store.get_session(call["session"].task_id)

        chat("one", "previous topic", "previous reply")
        self.kernel.handle_inbound(InboundMessage("web", "one", "/new"))
        chat("two", "unrelated", "other channel")
        chat("one", "测一下银杏仓库", "用 smoke.sh 作为验收")
        chat("one", "按刚才的方案做", '好的，我来帮你建委托：\n{"action":"delegate"}')
        goal, = self.kernel.store.list_goals()
        context = self.kernel.goals._build_chief_context(goal)["conversation"]
        self.assertEqual([m["text"] for m in context], ["测一下银杏仓库", "用 smoke.sh 作为验收"])
        session = chat("one", "补充要求", '{"action":"note_goal","goal_id":"missing"}')
        self.assertEqual(session.status, "done")
        self.assertIn("未执行", session.last_result_preview)

    def test_external_delivery_persists_until_acknowledged(self):
        adapter = MemoryAdapter(self.kernel, {})
        failed = threading.Event()

        def unavailable(msg):
            failed.set()
            raise OSError("offline")

        adapter.send_message = unavailable
        self.kernel.register_adapter(adapter)
        msg = OutboundMessage(adapter.name, "dm", "chief", "Chief", "approval required")
        self.kernel._emit_outbound(msg)
        self.assertTrue(failed.wait(2))
        self.restart()
        adapter = MemoryAdapter(self.kernel, {})
        self.kernel.register_adapter(adapter)
        self.kernel.start()
        self.wait(lambda: adapter.sent and self.kernel.store.next_delivery(adapter.name) is None)
        self.assertEqual([m.message_id for m in adapter.sent], [msg.message_id])

    def test_config_removal_does_not_wait_for_launch_lock_under_dispatch(self):
        entered, finished = threading.Event(), threading.Event()
        def save():
            entered.set()
            self.kernel.update_settings(worker_count=2)
            finished.set()

        with self.kernel._launch_locks["C"]:
            thread = threading.Thread(target=save, daemon=True)
            thread.start()
            self.assertTrue(entered.wait(2))
            self.assertTrue(finished.wait(2))
        thread.join(2)
        self.kernel.retire_removed_workers()
        self.assertIsNone(self.kernel.config.get_seat("C"))

    def test_planner_keeps_attached_tree_and_observes_new_seat_permissions(self):
        repo = self.root / "repo"
        repo.mkdir()
        self.git(repo, "init", "-q")
        self.git(repo, "commit", "--allow-empty", "-qm", "initial")
        k = self.kernel
        chief = k.config.chief
        planner = k.reserve_goal_turn(chief, "assistant-g", "g", "plan", lambda *_: None, planner=True)
        tree = k.attach_worktree(planner.task_id, str(repo), "feat/plan")
        k.update_settings(chief={"permission_mode": "read_only"})
        planner.status = "done"
        k.store.upsert_session(planner)  # The active turn completes after the owner changes the settings.
        saved = k.store.get_session(planner.task_id)
        self.assertEqual(saved.worktrees.get("repo", {}).get("worktree_path"), tree["worktree_path"])
        self.assertTrue(saved.sticky_closed)
        later = k.reserve_goal_turn(chief, planner.task_id, "g", "verify", lambda *_: None, planner=True)
        self.assertNotEqual(later.session_id, planner.session_id)

    def test_outbox_retries_a_transient_database_ack_error(self):
        k = self.kernel
        adapter = MemoryAdapter(k, {})
        k.register_adapter(adapter)
        acknowledge = k.store.acknowledge_delivery
        calls = []
        def busy_once(message_id):
            calls.append(message_id)
            if len(calls) == 1:
                raise sqlite3.OperationalError("database is locked")
            acknowledge(message_id)
        msg = OutboundMessage(adapter.name, "dm", "chief", "Chief", "result")
        with patch.object(k.store, "acknowledge_delivery", busy_once):
            k._emit_outbound(msg)
            self.wait(lambda: len(calls) >= 2 and k.store.next_delivery(adapter.name) is None)
        self.assertEqual([m.message_id for m in adapter.sent], [msg.message_id, msg.message_id])

    def test_stop_chief_chat_after_three_newer_planner_turns(self):
        k = self.kernel
        seat = k.config.chief
        with patch.object(self.runtime, "submit", return_value="spawn"):
            chat = k.handle_inbound(InboundMessage("web", "web:chief", "review"))
        for gid in ("one", "two", "three"):
            plan = k.reserve_goal_turn(seat, "assistant-" + gid, gid, "plan", lambda *_: None, planner=True)
            k.abort_reserved_goal_turn(seat.id, plan, "fixture")
        self.assertTrue(k.stop_seat(seat.id))
        self.assertEqual(k.store.get_session(chat["task_id"]).status, "stopped")

    def test_short_business_reports_are_not_gateway_failures(self):
        for report in ("HTTP 429 means too many requests", "已通过触发限流单测", "rate limit exceeded is expected"):
            self.assertFalse(is_gateway_failover_error({"result": report})[0])
        for log in ("fixture_502_test failed", "upstream module assertion failed", "quota field missing"):
            self.assertFalse(is_gateway_failover_error(None, log, rc=1)[0])
        for log in ("HTTP 503", "429 rate limit", "ECONNRESET"):
            self.assertTrue(is_gateway_failover_error(None, log, rc=1)[0])

    def test_closed_warm_pipe_falls_back_to_launch(self):
        driver = ClaudeCodeRuntime(self.kernel.config, self.kernel.gateway)
        seat = self.kernel.config.chief
        session = self.kernel.reserve_goal_turn(seat, "assistant-g", "g", "plan", lambda *_: None)
        handle = Mock(session=session, work_dir=str(self.root), system_prompt="rules", inflight_turns=0)
        handle.lock = threading.RLock()
        handle.done_ev = threading.Event()
        handle.proc.poll.return_value = None
        handle.proc.stdin.closed = False
        driver._handles[session.execution_slot] = handle
        for error in (ValueError("closed"), BrokenPipeError()):
            with self.subTest(error=error):
                driver._handles[session.execution_slot] = handle
                handle.done_ev.clear()
                handle.proc.stdin.write.side_effect = error
                with patch("fulcrum.core.runtime.kill_process_group"), patch.object(driver, "_launch_handle") as launch:
                    self.assertEqual(driver.submit(seat=seat, session=session, prompt="continue", system_prompt="rules",
                                     work_dir=str(self.root), on_event=Mock(), on_complete=Mock()), "spawn")
                    launch.assert_called_once()

    def test_explicit_check_requires_latest_success_for_requested_command(self):
        goal = self.kernel.goals.create("run checks", required_checks=["test-all"])
        complete = json.dumps({"action": "complete", "evidence": "已检查", "result": "green"})
        goal["tasks"].append({"id": "one", "status": "done", "report_path": "/a/report.md"})
        for code in (0, 1):
            event = StreamEvent("A", "Worker", "one", "tool_result", "test-all",
                                {"command": "test-all", "success": code == 0, "exit_code": code})
            self.kernel.store.append_stream_event(event, goal_id=goal["id"])
        other_tool = StreamEvent("A", "Worker", "one", "tool_result", "test-all",
                                 {"tool": "test-all", "success": True})
        self.kernel.store.append_stream_event(other_tool, goal_id=goal["id"])
        with self.assertRaisesRegex(ValueError, "Missing successful"):
            self.kernel.goals._apply_action(goal, complete)
        check = StreamEvent("A", "Worker", "one", "tool_result", "test-all",
                            {"command": "test-all", "success": True, "exit_code": 0})
        self.kernel.store.append_stream_event(check, goal_id=goal["id"])
        self.kernel.goals._apply_action(goal, complete)
        self.assertEqual(goal["evidence_records"][-1]["exit_code"], 0)

    def git(self, where, *args):
        return subprocess.run(["git", "-C", str(where), "-c", "user.name=Fixture", "-c", "user.email=test@invalid",
            "-c", "commit.gpgSign=false", "-c", "core.hooksPath=/dev/null", *args],
            check=True, text=True, capture_output=True).stdout.strip()

    def test_collect_clean_old_tree_preserve_dirty_and_restore_branch(self):
        repo = self.root / "repo"
        repo.mkdir()
        self.git(repo, "init", "-q")
        self.git(repo, "commit", "--allow-empty", "-qm", "initial")
        k = self.kernel
        g = k.goals.create("maintain")
        _, wt, branch = k.worktrees.prepare("job-test", str(repo), branch_name="feat/maintenance")
        info = dict(repo_path=str(repo), worktree_path=wt, branch=branch)
        g.update(status="completed", worktrees={"repo": info})
        k.store.save_goal(g)
        k.worktrees.snapshot(wt)
        with k.store._conn:
            k.store._conn.execute("UPDATE goals SET updated_at=0 WHERE id=?", (g["id"],))
        (Path(wt) / "uncommitted").touch()
        k.goals.collect_completed_worktrees()
        self.assertTrue(Path(wt).is_dir())
        (Path(wt) / "uncommitted").unlink()
        k.goals.collect_completed_worktrees()
        self.assertFalse(Path(wt).exists())
        self.assertFalse(self.git(repo, "for-each-ref", "refs/fulcrum/snapshots"))
        k.goals.add_note(g["id"], "resume")
        path, _ = k.goals._prepare_goal_worktree(g["id"], "new-job", k.config.workers[0], str(repo), "")
        self.assertEqual(self.git(path, "branch", "--show-current"), branch)

    def test_snapshot_rejects_oversized_untracked_output_before_adding_blobs(self):
        self.git(self.root, "init", "-q")
        self.git(self.root, "commit", "--allow-empty", "-qm", "base")
        with (self.root / "build.bin").open("wb") as out:
            out.truncate(257 * 1024 * 1024)
        before = self.git(self.root, "count-objects", "-v")
        with self.assertRaisesRegex(ValueError, "256 MiB"):
            self.kernel.worktrees.snapshot(str(self.root))
        self.assertEqual(self.git(self.root, "count-objects", "-v"), before)

    def test_stream_burst_has_one_checkpoint_and_records_terminal_state(self):
        rt = self.runtime
        rt.submit = Mock(return_value="spawn")
        self.kernel.submit_to_seat(seat_id="A", prompt="work")
        call = rt.submit.call_args.kwargs
        session = call["session"]
        with patch.object(self.kernel.store, "append_stream_event",
                          wraps=self.kernel.store.append_stream_event) as append, \
             patch.object(self.kernel.store, "upsert_session", wraps=self.kernel.store.upsert_session) as save, \
             patch("fulcrum.core.orchestrator.time.monotonic", return_value=1234):
            for n in range(100):
                call["on_event"](StreamEvent("A", "A", session.task_id, "text", str(n), {"long": "x" * 3000}))
            self.assertEqual(sum(c.kwargs["checkpoint"] for c in append.call_args_list), 1)
            save.assert_not_called()
            session.status = "done"
            call["on_complete"](session, "finished", False)
            save.assert_called_once()
        self.assertEqual(self.kernel.store.get_session(session.task_id).status, "done")
        self.assertTrue(self.kernel.store.list_stream_events("A", limit=2)[0]["detail"]["truncated"])

    def test_managed_is_opt_in_and_persisted(self):
        k = self.kernel
        self.assertEqual(k.config.runtime["permission_mode"], "full_auto")
        k.update_settings(chief={"permission_mode":"managed"})
        self.assertEqual(load_config(self.path).chief.permission_mode, "managed")
        self.assertEqual(build_claude_permission_flags("managed"), [])
        self.assertEqual(build_codex_permission_flags("managed"), [])
        self.assertEqual(k.config.runtime["permission_mode"], "full_auto")

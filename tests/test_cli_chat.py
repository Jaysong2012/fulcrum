"""Comprehensive unit & integration tests for `fulcrum chat` CLI (Daemon Attach, Standalone, and REPL)."""

from __future__ import annotations

import io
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
from unittest.mock import patch

from fulcrum.adapters.cli_chat import (
    ChatSession,
    CliChatAdapter,
    DaemonChatTransport,
    StandaloneChatTransport,
)
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.cli import build_parser, cmd_chat
from fulcrum.config import AgentSeatConfig, load_config, write_json_secure
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import BaseAgentRuntime
from fulcrum.core.types import SessionRecord, StreamEvent
from tests.test_orchestrator import FakeRuntime


class AsyncControllableRuntime(BaseAgentRuntime):
    """Test runtime supporting background turns, manual release gates, and mid-turn stops."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.busy: Dict[str, bool] = {}
        self.calls: List[Dict[str, Any]] = []
        self.stopped_slots: List[str] = []
        self.block_first_turn = False
        self.first_turn_started = threading.Event()
        self.release_first_turn = threading.Event()
        self._turn_seq = 0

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
        slot = session.execution_slot
        with self._lock:
            self._turn_seq += 1
            seq = self._turn_seq
            self.busy[slot] = True
            self.calls.append({"seq": seq, "seat_id": seat.id, "task_id": session.task_id, "prompt": prompt})

        def _worker() -> None:
            on_event(StreamEvent(seat.id, seat.name, session.task_id, "thinking", "planning response"))
            on_event(StreamEvent(seat.id, seat.name, session.task_id, "tool_use", "Read: fulcrum/cli.py"))
            if seq == 1 and self.block_first_turn:
                self.first_turn_started.set()
                self.release_first_turn.wait(timeout=5.0)
                with self._lock:
                    if not self.busy.get(slot):
                        return
            else:
                time.sleep(0.03)
            with self._lock:
                if not self.busy.pop(slot, False):
                    return
            session.initialized = True
            session.turn_count += 1
            session.status = "done"
            on_complete(session, f"[{seat.id}#{seq}] Reply: {prompt}", False)

        t = threading.Thread(target=_worker, daemon=True)
        t.start()
        return "spawn" if session.turn_count == 0 else "resume"

    def stop_seat(self, seat_id: str) -> bool:
        with self._lock:
            self.stopped_slots.append(seat_id)
            was = bool(self.busy.pop(seat_id, False))
        self.release_first_turn.set()
        return was

    def is_seat_busy(self, seat_id: str) -> bool:
        with self._lock:
            return bool(self.busy.get(seat_id))

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def shutdown(self) -> None:
        self.release_first_turn.set()
        with self._lock:
            self.busy.clear()


class TestCliChatDaemonAttach(unittest.TestCase):
    """Tests `fulcrum chat` attached over HTTP + SSE to a running FulcrumKernel + WebCockpitAdapter."""

    def setUp(self) -> None:
        env_patch = patch.dict(os.environ, {"ANTHROPIC_API_KEY": ""})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self._tmp = tempfile.TemporaryDirectory()
        self.cfg_path = os.path.join(self._tmp.name, "config.json")
        self.token = "cli-chat-secret-token"
        write_json_secure(
            self.cfg_path,
            {
                "data_dir": os.path.join(self._tmp.name, "data"),
                "workspace_root": self._tmp.name,
                "worktrees_root": os.path.join(self._tmp.name, "worktrees"),
                "execution": {"multi_identity_enabled": True},
                "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0, "auth_token": self.token}},
            },
        )
        self.cfg = load_config(self.cfg_path)
        self.runtime = AsyncControllableRuntime()
        self.kernel = FulcrumKernel(self.cfg, runtime=self.runtime)
        self.web = WebCockpitAdapter(self.kernel, self.cfg.web_adapter)
        self.kernel.register_adapter(self.web)
        self.kernel.start()
        # Update config port to the ephemeral bound port for CLI attach client
        self.cfg.web_adapter["port"] = self.web.bound_port

    def tearDown(self) -> None:
        self.kernel.stop()
        self._tmp.cleanup()

    def test_single_shot_stream_and_json_output(self) -> None:
        out, err = io.StringIO(), io.StringIO()
        sess = ChatSession(
            self.cfg,
            attach=True,
            stream_enabled=True,
            no_color=True,
            interactive=False,
            timeout=10.0,
            out=out,
            err=err,
        )
        sess.open()
        try:
            rc = sess.run_once("hello daemon")
        finally:
            sess.close()

        self.assertEqual(rc, 0)
        self.assertIn("Reply: hello daemon", out.getvalue())
        # Streaming telemetry goes to stderr in non-interactive mode so stdout stays clean for piping
        self.assertIn("Read: fulcrum/cli.py", err.getvalue())

        # Verify --json structured output
        jout, jerr = io.StringIO(), io.StringIO()
        jsess = ChatSession(
            self.cfg,
            attach=True,
            json_mode=True,
            no_color=True,
            interactive=False,
            timeout=10.0,
            out=jout,
            err=jerr,
        )
        jsess.open()
        try:
            jrc = jsess.run_once("json check")
        finally:
            jsess.close()

        self.assertEqual(jrc, 0)
        payload = json.loads(jout.getvalue())
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["leader_key"], "owner:main")
        self.assertIn("Reply: json check", payload["reply"])
        self.assertTrue(any(ev.get("kind") == "tool_use" for ev in payload["events"]))

    def test_zero_token_slash_commands_and_shorthand_l2_decision(self) -> None:
        # Create an L2 decision so `#1 1` can approve it at 0 tokens
        item = self.kernel.decisions.ask_l2(
            title="发布审批测试",
            question="是否继续下一步？",
            recommend="采用方案 A",
            alternatives="1. 采用方案 A\n2. 延后处理",
            source_seat="chief",
        )
        self.assertGreater(item.short_no, 0)

        out, err = io.StringIO(), io.StringIO()
        sess = ChatSession(
            self.cfg,
            attach=True,
            no_color=True,
            interactive=False,
            timeout=10.0,
            out=out,
            err=err,
        )
        sess.open()
        try:
            # 1) /board instant 0-token panel
            rc_board = sess.run_once("/board")
            self.assertEqual(rc_board, 0)
            self.assertIn("Layer 2", out.getvalue())
            # 0 LLM turns were invoked by /board
            self.assertEqual(len(self.runtime.calls), 0)

            # 2) #N 1 shorthand sign-off
            out.truncate(0)
            out.seek(0)
            rc_approve = sess.run_once(f"#{item.short_no} 1")
            self.assertEqual(rc_approve, 0)
            self.assertIn("已批准", out.getvalue())

            # 3) Non-existent #999 1 should still capture the friendly outbound error message
            out.truncate(0)
            out.seek(0)
            err.truncate(0)
            err.seek(0)
            rc_missing = sess.run_once("#999 1")
            self.assertEqual(rc_missing, 1)
            combined = out.getvalue() + err.getvalue()
            self.assertIn("#999", combined)
        finally:
            sess.close()

        resolved = self.kernel.store.get_decision(item.decision_id)
        self.assertIsNotNone(resolved)
        self.assertEqual(resolved.status, "resolved")

    def test_topic_leader_shard_routing_and_readonly_scope_isolation(self) -> None:
        jout, jerr = io.StringIO(), io.StringIO()
        sess = ChatSession(
            self.cfg,
            topic_slug="alpha-shard",
            attach=True,
            json_mode=True,
            no_color=True,
            interactive=False,
            timeout=10.0,
            out=jout,
            err=jerr,
        )
        sess.open()
        try:
            rc = sess.run_once("topic scoped prompt")
        finally:
            sess.close()

        self.assertEqual(rc, 0)
        payload = json.loads(jout.getvalue())
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["leader_key"], "owner:topic:alpha-shard")
        self.assertEqual(payload["channel_id"], "cli:chief:alpha-shard")

        # Security regression: external_readonly MUST NOT forge topic_slug to enter owner:topic:*
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.web.bound_port}/api/chat",
            data=json.dumps({
                "text": "readonly probe",
                "topic_slug": "alpha-shard",
                "session_scope": "external_readonly",
                "sender_id": "guest1",
            }).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.token}",
            },
            method="POST",
        )
        with opener.open(req, timeout=5) as resp:
            ro_res = json.loads(resp.read().decode("utf-8"))
        self.assertTrue(ro_res["ok"])
        self.assertTrue(str(ro_res.get("leader_key") or "").startswith("ext:"))

    def test_queued_turn_waits_for_final_reply_not_queue_status_ack(self) -> None:
        self.runtime.block_first_turn = True

        # Start turn #1 in background so channel cli:chief is busy
        sess1 = ChatSession(
            self.cfg,
            attach=True,
            no_color=True,
            interactive=False,
            timeout=10.0,
            out=io.StringIO(),
            err=io.StringIO(),
        )
        sess1.open()
        res1_box: Dict[str, Any] = {}

        def _run_first() -> None:
            res1_box["res"] = sess1.send_and_wait("first long turn")

        t1 = threading.Thread(target=_run_first, daemon=True)
        t1.start()
        self.assertTrue(self.runtime.first_turn_started.wait(timeout=3.0))

        # Send turn #2 on the SAME channel -> kernel responds mode="queued" + status ack first!
        out2, err2 = io.StringIO(), io.StringIO()
        sess2 = ChatSession(
            self.cfg,
            attach=True,
            no_color=True,
            interactive=False,
            timeout=10.0,
            out=out2,
            err=err2,
        )
        sess2.open()
        res2_box: Dict[str, Any] = {}

        def _run_second() -> None:
            res2_box["res"] = sess2.send_and_wait("second queued turn")

        t2 = threading.Thread(target=_run_second, daemon=True)
        t2.start()

        # Wait briefly so turn #2 receives the queue ack, then verify it has NOT finished prematurely
        time.sleep(0.25)
        self.assertTrue(t2.is_alive(), "Queued turn should wait for real reply instead of exiting on status ack")

        # Release turn #1 -> turn #1 finishes -> turn #2 automatically runs and completes
        self.runtime.release_first_turn.set()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)
        sess1.close()
        sess2.close()

        self.assertTrue(res1_box["res"]["ok"])
        self.assertIn("Reply: first long turn", res1_box["res"]["reply"])
        self.assertTrue(res2_box["res"]["ok"])
        self.assertEqual(res2_box["res"]["mode"], "queued")
        self.assertIn("Reply: second queued turn", res2_box["res"]["reply"])
        # Queue ack notice was printed to stderr while waiting
        self.assertIn("已收到", err2.getvalue())

    def test_auth_token_mismatch_fails_fast(self) -> None:
        bad_cfg = load_config(self.cfg_path)
        bad_cfg.web_adapter["port"] = self.web.bound_port
        bad_cfg.web_adapter["auth_token"] = "wrong-token"
        sess = ChatSession(bad_cfg, attach=True, no_color=True, interactive=False, out=io.StringIO(), err=io.StringIO())
        with self.assertRaises(RuntimeError) as ctx:
            sess.open()
        self.assertIn("鉴权失败", str(ctx.exception))

    def test_attach_mode_fails_cleanly_when_daemon_offline(self) -> None:
        offline_cfg = load_config(self.cfg_path)
        offline_cfg.web_adapter["port"] = 1  # Unreachable loopback port
        sess = ChatSession(offline_cfg, attach=True, no_color=True, interactive=False, out=io.StringIO(), err=io.StringIO())
        with self.assertRaises(RuntimeError) as ctx:
            sess.open()
        self.assertIn("fulcrum serve", str(ctx.exception))


class TestCliChatStandaloneAndRepl(unittest.TestCase):
    """Tests embedded StandaloneChatTransport, CliChatAdapter, and Interactive REPL flows."""

    def setUp(self) -> None:
        env_patch = patch.dict(os.environ, {"ANTHROPIC_API_KEY": ""})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self._tmp = tempfile.TemporaryDirectory()
        self.cfg_path = os.path.join(self._tmp.name, "config.json")
        write_json_secure(
            self.cfg_path,
            {
                "data_dir": os.path.join(self._tmp.name, "data"),
                "workspace_root": self._tmp.name,
                "worktrees_root": os.path.join(self._tmp.name, "worktrees"),
                "adapters": {"web": {"enabled": False, "host": "127.0.0.1", "port": 7788}},
            },
        )
        self.cfg = load_config(self.cfg_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_standalone_single_shot_zero_outbox_and_lock_release(self) -> None:
        out, err = io.StringIO(), io.StringIO()
        sess = ChatSession(
            self.cfg,
            standalone=True,
            no_color=True,
            interactive=False,
            timeout=10.0,
            out=out,
            err=err,
            kernel_factory=lambda c: FulcrumKernel(c, runtime=FakeRuntime()),
        )
        sess.open()
        try:
            # Verify CliChatAdapter live hooks publish onto EventBus cleanly
            tr = sess.transport
            assert isinstance(tr, StandaloneChatTransport)
            assert tr.adapter is not None
            self.assertEqual(tr.adapter.name, "cli")
            self.assertTrue(tr.adapter.react_message("cli:chief", "m1", "⚡"))

            # Normal turn
            rc = sess.run_once("standalone ping")
            self.assertEqual(rc, 0)
            self.assertIn("Echo: standalone ping", out.getvalue())

            # 0-token /status
            out.truncate(0)
            out.seek(0)
            rc_st = sess.run_once("/status")
            self.assertEqual(rc_st, 0)
            self.assertIn("Fulcrum Multi-Agent OS", out.getvalue())

            # Verify no rows leaked into delivery_outbox for `cli`
            conn = sqlite3.connect(self.cfg.db_path)
            try:
                cnt = conn.execute("SELECT COUNT(*) FROM delivery_outbox WHERE adapter = 'cli'").fetchone()[0]
                self.assertEqual(cnt, 0)
            finally:
                conn.close()

            # While held, a second standalone kernel MUST fail cleanly on kernel.lock
            sess2 = ChatSession(
                self.cfg,
                standalone=True,
                no_color=True,
                interactive=False,
                out=io.StringIO(),
                err=io.StringIO(),
                kernel_factory=lambda c: FulcrumKernel(c, runtime=FakeRuntime()),
            )
            with self.assertRaises(RuntimeError) as lock_err:
                sess2.open()
            self.assertIn("Another kernel", str(lock_err.exception))
        finally:
            sess.close()

        # After close(), kernel.lock is released so a fresh standalone session succeeds
        sess3 = ChatSession(
            self.cfg,
            standalone=True,
            no_color=True,
            interactive=False,
            out=io.StringIO(),
            err=io.StringIO(),
            kernel_factory=lambda c: FulcrumKernel(c, runtime=FakeRuntime()),
        )
        sess3.open()
        try:
            self.assertEqual(sess3.run_once("/board"), 0)
        finally:
            sess3.close()

    def test_repl_local_commands_multiline_and_turns(self) -> None:
        scripted_input = io.StringIO(
            "\n".join([
                "/help",
                "/stream off",
                "/topic demo-sprint",
                "hello topic shard",
                "/topic main",
                "/channel web:chief",
                '"""',
                "line one",
                "line two",
                '"""',
                "cont line \\",
                "second half",
                "/history 5",
                "/status",
                "/quit",
            ]) + "\n"
        )
        out, err = io.StringIO(), io.StringIO()
        sess = ChatSession(
            self.cfg,
            standalone=True,
            no_color=True,
            interactive=True,
            timeout=10.0,
            out=out,
            err=err,
            inp=scripted_input,
            kernel_factory=lambda c: FulcrumKernel(c, runtime=FakeRuntime()),
        )
        sess.open()
        try:
            rc = sess.run_repl(history_limit=0)
        finally:
            sess.close()

        self.assertEqual(rc, 0)
        text = out.getvalue()
        self.assertIn("Fulcrum Chat", text)
        self.assertIn("可用本地终端指令", text)
        self.assertIn("owner:topic:demo-sprint", text)
        self.assertIn("Echo: hello topic shard", text)
        self.assertIn("已切回主 Leader", text)
        self.assertIn("已切换频道：`web:chief`", text)
        self.assertIn("Echo: line one\nline two", text)
        self.assertIn("Echo: cont line \nsecond half", text)
        self.assertIn("最近", text)
        self.assertIn("Fulcrum Multi-Agent OS", text)

    def test_repl_ctrl_c_aborts_active_turn_and_continues(self) -> None:
        runtime = AsyncControllableRuntime()
        runtime.block_first_turn = True
        out, err = io.StringIO(), io.StringIO()
        sess = ChatSession(
            self.cfg,
            standalone=True,
            no_color=True,
            interactive=True,
            timeout=10.0,
            out=out,
            err=err,
            inp=io.StringIO("long task\n/status\n/quit\n"),
            kernel_factory=lambda c: FulcrumKernel(c, runtime=runtime),
        )
        sess.open()
        orig_wait = sess.coordinator.wait_turn
        calls = {"n": 0}

        def _interrupt_first_wait(timeout: float = 600.0) -> Dict[str, Any]:
            calls["n"] += 1
            if calls["n"] == 1:
                runtime.first_turn_started.wait(timeout=2.0)
                raise KeyboardInterrupt()
            return orig_wait(timeout=timeout)

        try:
            with patch.object(sess.coordinator, "wait_turn", side_effect=_interrupt_first_wait):
                rc = sess.run_repl()
        finally:
            sess.close()

        self.assertEqual(rc, 0)
        self.assertIn("已请求中止当前轮次", out.getvalue())
        self.assertIn("Fulcrum Multi-Agent OS", out.getvalue())
        self.assertTrue(len(runtime.stopped_slots) >= 1)

    def test_stop_turn_routes_worker_seat_vs_topic_leader_shard(self) -> None:
        # Non-chief seat (e.g. --seat A) must stop the seat, NOT call stop_leader("A")
        tr_daemon = DaemonChatTransport(self.cfg, lambda _: None)
        calls: List[Any] = []
        with patch.object(tr_daemon, "_http_json", side_effect=lambda m, p, b=None, **kw: (calls.append((m, p, b)) or {"ok": True})):
            tr_daemon.stop_turn(seat_id="A", leader_key="A")
            tr_daemon.stop_turn(seat_id="chief", leader_key="owner:main")
            tr_daemon.stop_turn(seat_id="chief", leader_key="owner:topic:alpha")
            tr_daemon.stop_turn(seat_id="chief", leader_key="owner:ch:cli:room1")
        self.assertEqual(
            calls,
            [
                ("POST", "/api/seats/A/stop", {}),
                ("POST", "/api/seats/chief/stop", {}),
                ("POST", "/api/leaders/stop", {"leader_key": "owner:topic:alpha"}),
                ("POST", "/api/leaders/stop", {"leader_key": "owner:ch:cli:room1"}),
            ],
        )

        # Standalone transport enforces the exact same routing boundary
        sess = ChatSession(
            self.cfg,
            standalone=True,
            no_color=True,
            interactive=False,
            out=io.StringIO(),
            err=io.StringIO(),
            kernel_factory=lambda c: FulcrumKernel(c, runtime=FakeRuntime()),
        )
        sess.open()
        try:
            tr_local = sess.transport
            assert isinstance(tr_local, StandaloneChatTransport)
            assert tr_local.kernel is not None
            with patch.object(tr_local.kernel, "stop_seat", return_value=True) as mock_stop_seat, \
                 patch.object(tr_local.kernel, "stop_leader", return_value={"ok": True}) as mock_stop_leader:
                tr_local.stop_turn(seat_id="A", leader_key="A")
                tr_local.stop_turn(seat_id="chief", leader_key="owner:topic:alpha")
            mock_stop_seat.assert_called_once_with("A")
            mock_stop_leader.assert_called_once_with("owner:topic:alpha")
        finally:
            sess.close()


class TestCliChatCommandWiring(unittest.TestCase):
    """Tests `fulcrum chat` argparse options, input modes, and validation errors."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.cfg_path = os.path.join(self._tmp.name, "config.json")
        write_json_secure(
            self.cfg_path,
            {
                "data_dir": os.path.join(self._tmp.name, "data"),
                "workspace_root": self._tmp.name,
                "worktrees_root": os.path.join(self._tmp.name, "worktrees"),
                "adapters": {"web": {"enabled": False}},
            },
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_parser_and_validation_guards(self) -> None:
        parser = build_parser()

        # --attach and --standalone conflict
        args = parser.parse_args(["--config", self.cfg_path, "chat", "--attach", "--standalone", "-m", "hi"])
        with patch("sys.stderr", io.StringIO()) as err:
            self.assertEqual(cmd_chat(args), 1)
            self.assertIn("不能同时使用", err.getvalue())

        # Multiple prompt input sources conflict
        args2 = parser.parse_args(["--config", self.cfg_path, "chat", "-m", "hi", "extra"])
        with patch("sys.stderr", io.StringIO()) as err:
            self.assertEqual(cmd_chat(args2), 1)
            self.assertIn("仅使用一种消息输入方式", err.getvalue())

        # --json in REPL mode rejected cleanly
        args3 = parser.parse_args(["--config", self.cfg_path, "chat", "--json"])
        fake_tty = io.StringIO()
        fake_tty.isatty = lambda: True  # type: ignore[method-assign]
        with patch("sys.stdin", fake_tty), patch("sys.stderr", io.StringIO()) as err:
            self.assertEqual(cmd_chat(args3), 1)
            self.assertIn("--json", err.getvalue())

    def test_prompt_file_and_stdin_dash_modes(self) -> None:
        parser = build_parser()
        pfile = os.path.join(self._tmp.name, "prompt.txt")
        with open(pfile, "w", encoding="utf-8") as fh:
            fh.write("/board")

        captured_prompts: List[str] = []

        class _FakeSession:
            def __init__(self, *a: Any, **kw: Any) -> None:
                pass

            def open(self) -> None:
                pass

            def run_once(self, prompt: str) -> int:
                captured_prompts.append(prompt)
                return 0

            def close(self) -> None:
                pass

        # 1) --prompt-file
        args = parser.parse_args(["--config", self.cfg_path, "chat", "--standalone", "--prompt-file", pfile])
        with patch("fulcrum.cli.ChatSession", _FakeSession):
            self.assertEqual(cmd_chat(args), 0)

        # 2) positional '-' reads stdin
        args_stdin = parser.parse_args(["--config", self.cfg_path, "chat", "--standalone", "-"])
        with patch("sys.stdin", io.StringIO("from piped stdin\n")), patch("fulcrum.cli.ChatSession", _FakeSession):
            self.assertEqual(cmd_chat(args_stdin), 0)

        # 3) positional words join cleanly
        args_pos = parser.parse_args(["--config", self.cfg_path, "chat", "--standalone", "hello", "fulcrum"])
        with patch("fulcrum.cli.ChatSession", _FakeSession):
            self.assertEqual(cmd_chat(args_pos), 0)

        self.assertEqual(captured_prompts, ["/board", "from piped stdin\n", "hello fulcrum"])


if __name__ == "__main__":
    unittest.main()

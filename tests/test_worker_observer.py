"""Tests for Worker Observer vitals, stuck detection, live steering, Codex interrupt-resume, /watch, /steer, and CLI watch/guide."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
import stat
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

from fulcrum.adapters.web.server import WebCockpitAdapter
from fulcrum.cli import main as cli_main
from fulcrum.config import load_config
from fulcrum.core.goals import parse_chief_chat_action
from fulcrum.core.verification import run_required_checks
from fulcrum.core.observer import (
    compute_worker_health,
    format_duration,
    format_watch_markdown,
    read_safe_stderr_tail,
)
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import CompositeRuntime
from fulcrum.core.types import InboundMessage, SessionRecord, StreamEvent


def _write_exec(path: str, code: str) -> str:
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(code)
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def _http_json(url: str, *, method: str = "GET", body: dict | None = None, headers: dict | None = None):
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=raw, headers=hdrs, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as he:
        return he.code, json.loads(he.read().decode("utf-8"))


class TestObserverHealthEngine(unittest.TestCase):
    def test_health_states_and_thresholds(self) -> None:
        now = 1000.0
        # Active (<45s silent)
        h_active = compute_worker_health(
            status="running",
            started_at=now - 30,
            last_output_at=now - 5,
            now=now,
            agent_id="claude",
            supports_live_inject=True,
            can_interrupt_resume=True,
            current_tool="Bash: pytest tests/",
        )
        self.assertEqual(h_active["health_state"], "active")
        self.assertFalse(h_active["is_stuck"])
        self.assertEqual(h_active["elapsed_sec"], 30.0)
        self.assertEqual(h_active["silent_sec"], 5.0)
        self.assertIn("热注入", h_active["steering_hint"])

        # Quiet (45s..180s)
        h_quiet = compute_worker_health(
            status="running",
            started_at=now - 120,
            last_output_at=now - 70,
            now=now,
            agent_id="codex",
            supports_live_inject=False,
            can_interrupt_resume=True,
        )
        self.assertEqual(h_quiet["health_state"], "quiet")
        self.assertFalse(h_quiet["is_stuck"])
        self.assertIn("Codex", h_quiet["steering_hint"])
        self.assertIn("打断并改向续跑", h_quiet["steering_hint"])

        # Suspected stuck (>=180s)
        h_stuck = compute_worker_health(
            status="running",
            started_at=now - 300,
            last_output_at=now - 210,
            now=now,
            agent_id="claude",
            supports_live_inject=True,
            can_interrupt_resume=True,
            current_tool="Bash: sleep 999",
        )
        self.assertEqual(h_stuck["health_state"], "suspected_stuck")
        self.assertTrue(h_stuck["is_stuck"])
        self.assertIn("3m 30s", h_stuck["health_reason"])

        # Waiting permission overrides silence
        h_perm = compute_worker_health(
            status="running",
            started_at=now - 500,
            last_output_at=now - 400,
            now=now,
            waiting_permission=True,
            pending_permissions=1,
        )
        self.assertEqual(h_perm["health_state"], "waiting_permission")
        self.assertFalse(h_perm["is_stuck"])

        # Verifying overrides silence
        h_ver = compute_worker_health(
            status="running",
            started_at=now - 500,
            last_output_at=now - 400,
            now=now,
            verifying=True,
        )
        self.assertEqual(h_ver["health_state"], "verifying")
        self.assertFalse(h_ver["is_stuck"])

        # Dead child while marked running -> suspected_stuck immediately
        h_dead = compute_worker_health(
            status="running",
            started_at=now - 10,
            last_output_at=now - 2,
            now=now,
            child_pid=42424,
            child_alive=False,
        )
        self.assertEqual(h_dead["health_state"], "suspected_stuck")
        self.assertTrue(h_dead["is_stuck"])
        self.assertIn("42424", h_dead["health_reason"])

        self.assertEqual(format_duration(9), "9s")
        self.assertEqual(format_duration(125), "2m 05s")
        self.assertEqual(format_duration(3725), "1h 02m")

    def test_safe_stderr_tail_scrubs_secrets_and_blocks_symlinks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            err_file = os.path.join(tmp, "stderr.log")
            with open(err_file, "w", encoding="utf-8") as fh:
                fh.write("stderr boot\nfailed token=sk-super-secret-value-9999\n")
            tail = read_safe_stderr_tail(tmp, secrets=["sk-super-secret-value-9999"])
            self.assertIn("stderr boot", tail)
            self.assertNotIn("sk-super-secret-value-9999", tail)

            # Symlink must be refused
            outside = os.path.join(tmp, "outside.txt")
            with open(outside, "w", encoding="utf-8") as fh:
                fh.write("sensitive outside")
            sub = os.path.join(tmp, "run")
            os.makedirs(sub)
            os.symlink(outside, os.path.join(sub, "stderr.log"))
            self.assertEqual(read_safe_stderr_tail(sub), "")
            # Built-in secret patterns (e.g. sk-ant-...) MUST be redacted even when runtime secrets list is empty (native CLI mode)
            native_dir = os.path.join(tmp, "native_run")
            os.makedirs(native_dir)
            with open(os.path.join(native_dir, "stderr.log"), "w", encoding="utf-8") as fh:
                fh.write("auth failed key=sk-ant-api03-abcdefghijklmnopqrstuvwx123456\n")
            native_tail = read_safe_stderr_tail(native_dir, secrets=[])
            self.assertNotIn("sk-ant-api03-abcdefghijklmnopqrstuvwx123456", native_tail)
            self.assertIn("auth failed", native_tail)


class TestObserverAndLiveSteeringE2E(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = self._tmp.name
        self.ws = os.path.join(self.root, "ws")
        self.data_dir = os.path.join(self.root, "data")
        os.makedirs(self.ws, exist_ok=True)
        os.makedirs(self.data_dir, exist_ok=True)

        # Mock Claude stream-json CLI: emits thinking + tool_use + tool_result + stderr, then waits for a second stdin frame!
        self.claude_bin = _write_exec(
            os.path.join(self.root, "mock_claude.py"),
            f"""#!{sys.executable}
import json, sys, time
print("mock claude stderr startup notice", file=sys.stderr, flush=True)
first = sys.stdin.readline()
if not first:
    sys.exit(0)
# Emit thinking + tool_use + tool_result so observer sees rich steps
print(json.dumps({{
    "type": "assistant",
    "message": {{
        "id": "m1",
        "content": [
            {{"type": "thinking", "thinking": "Inspecting module layout before editing"}},
            {{"type": "tool_use", "id": "tu_1", "name": "Bash", "input": {{"command": "pytest tests/test_core.py", "description": "Run core tests"}}}}
        ]
    }}
}}), flush=True)
time.sleep(0.15)
print(json.dumps({{
    "type": "user",
    "message": {{"content": [{{"type": "tool_result", "tool_use_id": "tu_1", "content": "3 passed", "is_error": False}}]}}
}}), flush=True)

# Wait for a live-injected follow-up frame on stdin (up to 6s)
second = ""
deadline = time.time() + 6.0
import select
while time.time() < deadline:
    r, _, _ = select.select([sys.stdin], [], [], 0.1)
    if r:
        line = sys.stdin.readline()
        if line:
            second = line
            break
if second:
    obj = json.loads(second)
    txt = str(((obj.get("message") or {{}}).get("content") or ""))
    # Emit first result then second result confirming live injection arrived
    print(json.dumps({{"type": "result", "subtype": "success", "is_error": False, "result": "Turn1 completed"}}), flush=True)
    print(json.dumps({{"type": "assistant", "message": {{"id": "m2", "content": [{{"type": "text", "text": "ACK_LIVE: " + txt}}]}}}}), flush=True)
    print(json.dumps({{"type": "result", "subtype": "success", "is_error": False, "result": "ACK_LIVE: " + txt}}), flush=True)
else:
    print(json.dumps({{"type": "result", "subtype": "success", "is_error": False, "result": "Turn1 timeout without inject"}}), flush=True)
""",
        )

        # Mock Codex JSONL CLI: blocks on initial run so we can test 409 live_inject_not_supported + interrupt_resume!
        self.codex_bin = _write_exec(
            os.path.join(self.root, "mock_codex.py"),
            f"""#!{sys.executable}
import json, sys, time
prompt = sys.stdin.read()
args = sys.argv[1:]
print("mock codex stderr line", file=sys.stderr, flush=True)
print(json.dumps({{"type": "thread.started", "thread_id": "th_codex_obs_1"}}), flush=True)
if "resume" in args:
    print(json.dumps({{"type": "item.started", "item": {{"type": "command_execution", "command": "pytest -q"}}}}), flush=True)
    print(json.dumps({{"type": "item.completed", "item": {{"type": "command_execution", "command": "pytest -q", "exit_code": 0, "aggregated_output": "ok"}}}}), flush=True)
    print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "CODEX_RESUMED_OK: " + prompt.strip()[-120:]}}}}), flush=True)
    print(json.dumps({{"type": "turn.completed"}}), flush=True)
    sys.exit(0)
# Initial turn: emit started tool and stay alive waiting to be interrupted
print(json.dumps({{"type": "item.started", "item": {{"type": "command_execution", "command": "long_running_build"}}}}), flush=True)
time.sleep(15.0)
print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "CODEX_INITIAL_DONE"}}}}), flush=True)
print(json.dumps({{"type": "turn.completed"}}), flush=True)
""",
        )

        self.cfg_path = os.path.join(self.root, "config.json")
        cfg_data = {
            "node_name": "obs-test",
            "workspace_root": self.ws,
            "data_dir": self.data_dir,
            "runtime": {
                "provider": "claude-code",
                "claude_bin": self.claude_bin,
                "codex_bin": self.codex_bin,
                "idle_warm_sec": 30,
                "timeout_sec": 30,
            },
            "gateways": {
                "pool": [
                    {
                        "id": "gw-claude",
                        "label": "Claude",
                        "model": "claude-sonnet-4-5",
                        "base_url": "https://claude.example.com",
                        "api_key": "fixture-claude-key",
                    },
                    {
                        "id": "gw-codex",
                        "label": "Codex",
                        "model": "gpt-5-codex",
                        "base_url": "https://codex.example.com/v1",
                        "api_key": "fixture-codex-key",
                    },
                ]
            },
            "execution": {
                "default_agent": "claude",
                "max_concurrent_workers": 4,
                "max_write_workers": 4,
                "detached_workers": False,
                "multi_identity_enabled": True,
            },
            "agents": {
                "claude": {"bin": self.claude_bin, "enabled": True},
                "codex": {"bin": self.codex_bin, "enabled": True},
            },
            "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0}},
        }
        with open(self.cfg_path, "w", encoding="utf-8") as fh:
            json.dump(cfg_data, fh)

        self.cfg = load_config(self.cfg_path)
        self.kernel = FulcrumKernel(self.cfg)
        self.web = WebCockpitAdapter(self.kernel, {"host": "127.0.0.1", "port": 0})
        self.kernel.register_adapter(self.web)
        self.web.start(self.kernel.handle_inbound)
        bound_port = self.web._httpd.server_address[1]
        self.base_url = f"http://127.0.0.1:{bound_port}"
        # Save bound port into config so CLI helper can talk to the live test server
        cfg_data["adapters"]["web"]["port"] = bound_port
        with open(self.cfg_path, "w", encoding="utf-8") as fh:
            json.dump(cfg_data, fh)

    def tearDown(self) -> None:
        self.web.stop()
        self.kernel.stop()
        self._tmp.cleanup()

    def _wait_until(self, predicate, timeout: float = 8.0, interval: float = 0.08):
        deadline = time.time() + timeout
        while time.time() < deadline:
            val = predicate()
            if val:
                return val
            time.sleep(interval)
        return None

    def test_claude_live_observation_stderr_and_direct_live_inject(self) -> None:
        ev_q, unsub = self.kernel.event_bus.subscribe_queue("stream.event")
        try:
            disp = self.kernel.dispatch_worker_task(
                agent="claude",
                title="Observe Claude Worker",
                prompt="Run tests and wait for guidance",
                exec_mode="write",
                callback_chief=False,
            )
            self.assertTrue(disp.get("ok"), disp)
            iid = disp["instance_id"]

            # Wait until tool_use event arrives on observer API
            def _has_tool():
                d = self.kernel.read_instance(iid, include_stderr=True)
                return d if any(e.get("kind") == "tool_use" for e in d.get("events") or []) else None

            snap = self._wait_until(_has_tool)
            self.assertIsNotNone(snap)
            inst = snap["instance"]
            self.assertEqual(inst["health_state"], "active")
            self.assertTrue(inst["supports_live_inject"])
            self.assertGreaterEqual(inst["tool_calls_count"], 1)
            self.assertIsNotNone(inst["elapsed_sec"])
            self.assertIsNotNone(inst["silent_sec"])
            self.assertIn("mock claude stderr startup notice", snap.get("stderr_tail") or "")
            kinds = [e["kind"] for e in snap["events"]]
            self.assertIn("thinking", kinds)
            self.assertIn("tool_use", kinds)
            tool_ev = next(e for e in snap["events"] if e["kind"] == "tool_use")
            self.assertEqual(tool_ev["detail"].get("command"), "pytest tests/test_core.py")

            # Live direct guidance over HTTP POST /api/instances/<id>/guide (mode=auto -> live_inject)
            code, res = _http_json(
                f"{self.base_url}/api/instances/{iid}/guide",
                method="POST",
                body={"instruction": "Skip flaky test_slow and focus on auth", "mode": "auto"},
            )
            self.assertEqual(code, 200, res)
            self.assertTrue(res["ok"])
            self.assertEqual(res["mode"], "live_inject")
            self.assertEqual(res["method"], "stream_stdin")

            # Wait for completion reflecting the injected instruction
            def _got_ack():
                d = self.kernel.read_instance(iid)
                return d if "ACK_LIVE:" in (d.get("last_result") or "") else None

            done = self._wait_until(_got_ack, timeout=8.0)
            self.assertIsNotNone(done)
            self.assertIn("Skip flaky test_slow", done["last_result"])
            # Confirm owner_guidance was persisted and broadcast with instance_id
            self.assertTrue(any(e.get("kind") == "owner_guidance" for e in done["events"]))
            sse_events = []
            while not ev_q.empty():
                item = ev_q.get_nowait()
                sse_events.append(item.get("data") or {})
            self.assertTrue(any(e.get("kind") == "owner_guidance" and e.get("instance_id") == iid for e in sse_events))
        finally:
            unsub()

    def test_codex_rejects_live_inject_cleanly_and_supports_interrupt_resume(self) -> None:
        disp = self.kernel.dispatch_worker_task(
            agent="codex",
            title="Observe Codex Worker",
            prompt="Initial build task",
            exec_mode="write",
            callback_chief=False,
        )
        self.assertTrue(disp.get("ok"), disp)
        iid = disp["instance_id"]

        # Wait for Codex thread.started + command_execution item.started
        def _codex_running():
            d = self.kernel.read_instance(iid, include_stderr=True)
            return d if (d["instance"].get("current_tool") and d["status"] == "running") else None

        snap = self._wait_until(_codex_running, timeout=6.0)
        self.assertIsNotNone(snap)
        self.assertFalse(snap["instance"]["supports_live_inject"])
        self.assertTrue(snap["instance"]["can_interrupt_resume"])
        self.assertIn("long_running_build", snap["instance"]["current_tool"])

        # 1. mode=auto while Codex is running MUST NOT silently drop: returns 409 with suggested_mode=interrupt_resume
        code, res = _http_json(
            f"{self.base_url}/api/instances/{iid}/guide",
            method="POST",
            body={"instruction": "Stop build and run pytest -q instead", "mode": "auto"},
        )
        self.assertEqual(code, 409, res)
        self.assertFalse(res["ok"])
        self.assertEqual(res["error"], "live_inject_not_supported")
        self.assertEqual(res["suggested_mode"], "interrupt_resume")

        # 2. mode=interrupt_resume cleanly interrupts turn 1 and resumes same session_id with guidance
        code2, res2 = _http_json(
            f"{self.base_url}/api/instances/{iid}/guide",
            method="POST",
            body={"instruction": "Stop build and run pytest -q instead", "mode": "interrupt_resume"},
        )
        self.assertEqual(code2, 200, res2)
        self.assertTrue(res2["ok"])
        self.assertEqual(res2["mode"], "interrupt_resume")
        self.assertEqual(res2["instance_id"], iid)

        done = self._wait_until(
            lambda: (
                self.kernel.read_instance(iid)
                if "CODEX_RESUMED_OK:" in (self.kernel.read_instance(iid).get("last_result") or "")
                else None
            ),
            timeout=8.0,
        )
        self.assertIsNotNone(done)
        self.assertIn("Stop build and run pytest -q instead", done["last_result"])
        self.assertEqual(done["status"], "done")
        self.assertTrue(any(e.get("kind") == "owner_guidance" for e in done["events"]))

        # 3. Follow-up guidance on completed worker via mode=auto resumes in-place as followup
        code3, res3 = _http_json(
            f"{self.base_url}/api/instances/{iid}/guide",
            method="POST",
            body={"instruction": "Also check edge cases", "mode": "auto"},
        )
        self.assertEqual(code3, 200, res3)
        self.assertEqual(res3["mode"], "followup")
        done2 = self._wait_until(
            lambda: (
                self.kernel.read_instance(iid)
                if "Also check edge cases" in (self.kernel.read_instance(iid).get("last_result") or "")
                else None
            ),
            timeout=8.0,
        )
        self.assertIsNotNone(done2)

    def test_security_readonly_scope_and_slash_commands_and_web_ui(self) -> None:
        # Create a finished session record in store so we have a real instance target
        rec = SessionRecord(
            task_id="tsk_obs_sec",
            seat_id="codex",
            seat_name="Codex",
            session_id="th_sec_1",
            title="Security Check Task",
            status="done",
            conversational=False,
            instance_id="wrk_obs_sec",
            agent_id="codex",
            exec_mode="write",
            last_step="Completed checks",
        )
        self.kernel.store.upsert_session(rec)

        # HTTP external_readonly MUST be rejected with 403
        code, res = _http_json(
            f"{self.base_url}/api/instances/wrk_obs_sec/guide",
            method="POST",
            body={"instruction": "try hijack", "mode": "auto", "session_scope": "external_readonly"},
        )
        self.assertEqual(code, 403, res)
        self.assertEqual(res["error"], "readonly_scope_forbidden")

        # Chat /watch and /steer forbidden for external_readonly
        ro_watch = self.kernel.handle_inbound(
            InboundMessage(
                source="feishu",
                channel_id="feishu:ext1",
                text="/watch",
                is_owner=False,
                session_scope="external_readonly",
            )
        )
        self.assertEqual(ro_watch.get("error"), "readonly_scope_forbidden")

        ro_steer = self.kernel.handle_inbound(
            InboundMessage(
                source="feishu",
                channel_id="feishu:ext1",
                text="/steer wrk_obs_sec hi",
                is_owner=False,
                session_scope="external_readonly",
            )
        )
        self.assertEqual(ro_steer.get("error"), "readonly_scope_forbidden")

        # Owner /watch works 0-Token
        md_all = format_watch_markdown(self.kernel)
        self.assertIn("Worker 实时观测总览", md_all)
        md_one = format_watch_markdown(self.kernel, "wrk_obs_sec")
        self.assertIn("wrk_obs_sec", md_one)
        self.assertIn("健康状态", md_one)

        # Web HTML contains the new split-pane Observer view & controls
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(f"{self.base_url}/", timeout=5.0) as resp:
            html = resp.read().decode("utf-8")
        self.assertIn('id="view-observer"', html)
        self.assertIn('id="obs-guide-form"', html)
        self.assertIn('id="obs-btn-guide-interrupt"', html)
        self.assertIn('data-view="observer"', html)

        # CLI `worker watch --once --json` works against live server
        with redirect_stdout(io.StringIO()):
            rc = cli_main(["--config", self.cfg_path, "worker", "watch", "wrk_obs_sec", "--once", "--json"])
        self.assertEqual(rc, 0)

        # CLI `worker watch` on nonexistent id returns clean exit code 1 (no uncaught traceback)
        err_buf = io.StringIO()
        with redirect_stderr(err_buf):
            rc_404 = cli_main(["--config", self.cfg_path, "worker", "watch", "wrk_does_not_exist", "--once"])
        self.assertEqual(rc_404, 1)
        self.assertIn("Watch failed", err_buf.getvalue())

        # CLI `worker guide` on non-running worker triggers followup cleanly
        with redirect_stdout(io.StringIO()):
            rc_guide = cli_main(["--config", self.cfg_path, "worker", "guide", "wrk_obs_sec", "Verify edge cases", "--json"])
        self.assertEqual(rc_guide, 0)

        # Detached run_dir fallback MUST NOT write live_inbox.jsonl when spec.json says supports_stream_stdin=False
        det_iid = "wrk_det_codex_check"
        runs_root = getattr(self.cfg, "runs_dir", None) or os.path.join(self.cfg.data_dir, "runs")
        det_dir = os.path.join(runs_root, det_iid)
        os.makedirs(det_dir, exist_ok=True)
        with open(os.path.join(det_dir, "spec.json"), "w", encoding="utf-8") as fh:
            json.dump({"instance_id": det_iid, "agent_id": "codex", "supports_stream_stdin": False}, fh)
        with open(os.path.join(det_dir, "meta.json"), "w", encoding="utf-8") as fh:
            json.dump({"instance_id": det_iid, "status": "running", "consumed": False}, fh)
        det_res = self.kernel.inject_worker_live(det_iid, "should not silently drop")
        self.assertFalse(det_res["ok"])
        self.assertEqual(det_res["error"], "live_inject_not_supported")
        self.assertFalse(os.path.exists(os.path.join(det_dir, "live_inbox.jsonl")))

        # Owner /steer chat command parses `--interrupt\n...` cleanly across newlines
        steer_res = self.kernel.handle_inbound(
            InboundMessage(
                source="web",
                channel_id="web:chief",
                text="/steer wrk_obs_sec --interrupt\nRe-check boundary conditions",
                is_owner=True,
                session_scope="owner",
            )
        )
        self.assertTrue(steer_res.get("ok"), steer_res)
        self.assertEqual(steer_res.get("command"), "/steer")

    def test_blind_review_regressions_goal_gate_secrets_pagination_and_codex_cleanup(self) -> None:
        # 1. Goal-managed worker (`source_adapter="kernel"`) rejects interrupt_resume & followup without leaking slots
        goal_rec = SessionRecord(
            task_id="tsk_goal_w1",
            seat_id="codex",
            seat_name="Codex",
            session_id="th_g1",
            title="Goal Managed Worker",
            source_adapter="kernel",
            channel_id="goal_1",
            status="done",
            conversational=False,
            instance_id="wrk_goal_w1",
            agent_id="codex",
            exec_mode="write",
        )
        self.kernel.store.upsert_session(goal_rec)
        code, res = _http_json(
            f"{self.base_url}/api/instances/wrk_goal_w1/guide",
            method="POST",
            body={"instruction": "force rerun", "mode": "auto"},
        )
        self.assertEqual(code, 409, res)
        self.assertEqual(res["error"], "goal_managed_worker")
        self.assertNotIn("tsk_goal_w1", self.kernel._active_worker_tasks)

        # 2. waiting_gate & chief session are rejected cleanly
        gate_rec = SessionRecord(
            task_id="tsk_gate_1",
            seat_id="claude",
            seat_name="Claude",
            session_id="sid_gate",
            title="Waiting L2 Gate",
            status="waiting_gate",
            conversational=False,
            instance_id="wrk_gate_1",
            agent_id="claude",
            exec_mode="write",
        )
        self.kernel.store.upsert_session(gate_rec)
        code_g, res_g = _http_json(
            f"{self.base_url}/api/instances/wrk_gate_1/guide",
            method="POST",
            body={"instruction": "skip gate", "mode": "auto"},
        )
        self.assertEqual(code_g, 409, res_g)
        self.assertEqual(res_g["error"], "instance_waiting_gate")

        chief_rec = SessionRecord(
            task_id="tsk_chief_conv",
            seat_id=self.cfg.chief.id,
            seat_name="Chief",
            session_id="sid_chief",
            title="Chief Chat",
            status="idle",
            conversational=True,
            instance_id="wrk_chief_conv",
            agent_id="claude",
        )
        self.kernel.store.upsert_session(chief_rec)
        code_c, res_c = _http_json(
            f"{self.base_url}/api/instances/wrk_chief_conv/guide",
            method="POST",
            body={"instruction": "hi", "mode": "auto"},
        )
        self.assertEqual(code_c, 409, res_c)
        self.assertEqual(res_c["error"], "cannot_guide_chief_session")

        # 3. Secret scrubbing on owner_guidance & rec.last_step (fixture-claude-key MUST be redacted)
        sec_rec = SessionRecord(
            task_id="tsk_scrub_1",
            seat_id="codex",
            seat_name="Codex",
            session_id="th_scrub",
            title="Scrub Check",
            status="done",
            conversational=False,
            instance_id="wrk_scrub_1",
            agent_id="codex",
            exec_mode="read",
        )
        self.kernel.store.upsert_session(sec_rec)
        self.kernel._emit_owner_guidance_event(
            instance_id="wrk_scrub_1",
            task_id="tsk_scrub_1",
            seat_id="codex",
            seat_name="Codex",
            mode="followup",
            method="resume_session",
            sender="web",
            instruction="Use key fixture-claude-key for verification",
        )
        evs = self.kernel.store.list_stream_events(task_id="tsk_scrub_1", limit=10)
        self.assertEqual(len(evs), 1)
        self.assertNotIn("fixture-claude-key", evs[0]["summary"])
        self.assertNotIn("fixture-claude-key", evs[0]["detail"].get("instruction", ""))

        # 4. Monotonic SQLite pagination past 200 events never stalls
        pag_rec = SessionRecord(
            task_id="tsk_pag_250",
            seat_id="claude",
            seat_name="Claude",
            session_id="sid_pag",
            title="Pagination 250",
            status="running",
            conversational=False,
            instance_id="wrk_pag_250",
            agent_id="claude",
            exec_mode="read",
        )
        self.kernel.store.upsert_session(pag_rec)
        for i in range(215):
            self.kernel.store.append_stream_event(
                StreamEvent("claude", "Claude", "tsk_pag_250", "tool_use", f"step-{i}", {}, time.time(), "wrk_pag_250")
            )
        page1 = self.kernel.read_instance("wrk_pag_250", since=0)
        self.assertEqual(len(page1["events"]), 200)
        cursor1 = page1["next_offset"]
        self.assertGreater(cursor1, 0)
        for j in range(5):
            self.kernel.store.append_stream_event(
                StreamEvent("claude", "Claude", "tsk_pag_250", "text", f"tail-{j}", {}, time.time(), "wrk_pag_250")
            )
        page2 = self.kernel.read_instance("wrk_pag_250", since=cursor1)
        self.assertEqual(len(page2["events"]), 5)
        self.assertEqual([e["summary"] for e in page2["events"]], [f"tail-{j}" for j in range(5)])
        self.assertGreater(page2["next_offset"], cursor1)

        # 5. Codex item.started + item.completed produces exactly 1 tool_use (no duplicate) & cleans up _telemetry
        disp = self.kernel.dispatch_worker_task(
            agent="codex",
            title="Codex Single Count",
            prompt="Run quick resume",
            exec_mode="read",
            callback_chief=False,
        )
        self.assertTrue(disp.get("ok"), disp)
        ciid = disp["instance_id"]
        # Wait for Codex turn 1 to start, then interrupt_resume (turn 2 emits item.started + item.completed for pytest -q)
        started = self._wait_until(
            lambda: self.kernel.read_instance(ciid)["instance"].get("current_tool"),
            timeout=6.0,
        )
        self.assertTrue(started)
        res_ir = self.kernel.guide_worker(ciid, "run pytest -q now", mode="interrupt_resume")
        self.assertTrue(res_ir.get("ok"), res_ir)
        done = self._wait_until(
            lambda: self.kernel.read_instance(ciid)
            if self.kernel.read_instance(ciid)["status"] == "done"
            else None,
            timeout=8.0,
        )
        self.assertIsNotNone(done)
        pytest_tool_uses = [e for e in done["events"] if e["kind"] == "tool_use" and "pytest -q" in e["summary"]]
        self.assertEqual(len(pytest_tool_uses), 1)
        # Ensure CodexRuntime._telemetry cleaned up slot after loop exited
        cleaned = self._wait_until(lambda: not self.kernel.runtime.codex._telemetry, timeout=3.0)
        self.assertTrue(cleaned)

    def test_fast_dispatch_chief_effort_init_thinking_and_active_planner(self) -> None:
        # 1. parse_chief_chat_action accepts standalone {"action":"dispatch",...} and REJECTS prose-prefixed dispatch
        act = parse_chief_chat_action(
            '{"action":"dispatch","agent":"codex","title":"Fast Review","prompt":"Review now"}'
        )
        self.assertIsNotNone(act)
        self.assertEqual(act["action"], "dispatch")
        self.assertEqual(act["agent"], "codex")
        prose_act = parse_chief_chat_action(
            '好的，我来派发一个任务：{"action":"dispatch","agent":"codex","title":"Fast Review","prompt":"Review now"}'
        )
        self.assertIsNone(prose_act)

        # 2. ExecutionConfig defaults chief_effort to "" (opt-in, safe for older CLIs & complex Q&A)
        self.assertEqual(self.cfg.execution.chief_effort, "")

        # 3. Path boundary guard blocks sensitive/out-of-workspace paths & verification blocks L3 dangerous shell commands
        with self.assertRaises(ValueError):
            self.kernel._validate_chat_dispatch_path("~/.ssh", "check my workspace")
        with self.assertRaises(ValueError):
            self.kernel._validate_chat_dispatch_path(self.data_dir, "check my workspace")
        with self.assertRaises(ValueError):
            self.kernel._validate_chat_dispatch_path("/tmp/not_mentioned_in_prompt", "fix calc.py")
        ok_sub = os.path.join(self.ws, "subproj")
        os.makedirs(ok_sub, exist_ok=True)
        self.assertEqual(self.kernel._validate_chat_dispatch_path(ok_sub, "work on subproj"), os.path.realpath(ok_sub))

        l3_ok, l3_results = run_required_checks(["rm -rf /"], work_dir=self.ws)
        self.assertFalse(l3_ok)
        self.assertIn("L3 Guardrail Blocked", l3_results[0].output_tail)

        # 4. SessionRecord persists workspace & required_checks across SQLite round-trip
        persisted_rec = SessionRecord(
            task_id="tsk_ws_persist",
            seat_id="claude",
            seat_name="Claude",
            session_id="sid_ws_1",
            title="Persist WS",
            status="done",
            conversational=False,
            instance_id="wrk_ws_persist",
            agent_id="claude",
            workspace=ok_sub,
            required_checks=["@python-syntax-hygiene"],
        )
        self.kernel.store.upsert_session(persisted_rec)
        loaded_rec = self.kernel.store.get_session("tsk_ws_persist")
        self.assertEqual(loaded_rec.workspace, ok_sub)
        self.assertEqual(loaded_rec.required_checks, ["@python-syntax-hygiene"])
        snap_ws = self.kernel.read_instance("wrk_ws_persist")
        self.assertEqual(snap_ws["instance"]["workspace"], ok_sub)

        # 5. Active Goal Planner is surfaced in list_instances() with is_planner=True while running, hidden when done
        pln_rec = SessionRecord(
            task_id="assistant-goal-demo1",
            seat_id=self.cfg.chief.id,
            seat_name=self.cfg.chief.name,
            session_id="sid_pln_1",
            title="Plan complex goal",
            source_adapter="kernel",
            channel_id="goal-demo1",
            status="running",
            conversational=False,
            instance_id="pln_obs_live_1",
            agent_id="claude",
        )
        self.kernel.store.upsert_session(pln_rec)
        with self.kernel._dispatch_lock:
            self.kernel._active_sessions[pln_rec.task_id] = pln_rec
        try:
            items = self.kernel.list_instances(include_released=False, limit=30)
            pln_item = next((x for x in items if x["instance_id"] == "pln_obs_live_1"), None)
            self.assertIsNotNone(pln_item)
            self.assertTrue(pln_item["is_planner"])
            self.assertEqual(pln_item["worker_role"], "planner")
            self.assertEqual(pln_item["health_label"], "规划 / 汇总中")
            self.assertFalse(pln_item["can_interrupt_resume"])
            self.assertFalse(pln_item["supports_live_inject"])
        finally:
            with self.kernel._dispatch_lock:
                self.kernel._active_sessions.pop(pln_rec.task_id, None)
            pln_rec.status = "done"
            self.kernel.store.upsert_session(pln_rec)

        # Once done, historical planner is NOT cluttered into list_instances()
        items_after = self.kernel.list_instances(include_released=False, limit=30)
        self.assertFalse(any(x["instance_id"] == "pln_obs_live_1" for x in items_after))

        # 6. Direct-dispatched worker delivers 0-Token reply strictly to exact originating channel (even Feishu!)
        #    and surfaces in Chief live digest without burning an extra orphan LLM turn!
        disp = self.kernel.dispatch_worker_task(
            agent="codex",
            title="Instant Feishu Reply Worker",
            prompt="Quick check",
            exec_mode="read",
            source_adapter="feishu",
            channel_id="feishu:chat_exact_99",
            callback_chief=False,
            trigger_message_id="chatdisp_1",
        )
        self.assertTrue(disp.get("ok"), disp)
        iid = disp["instance_id"]
        self._wait_until(lambda: self.kernel.read_instance(iid)["instance"].get("current_tool"), timeout=5.0)
        res_go = self.kernel.guide_worker(iid, "finish fast", mode="interrupt_resume")
        self.assertTrue(res_go.get("ok"), res_go)
        delivered = self._wait_until(
            lambda: any(
                m.get("direction") == "out"
                and m.get("source") == "feishu"
                and m.get("channel_id") == "feishu:chat_exact_99"
                and (m.get("metadata") or {}).get("worker_delivery")
                and iid in m.get("text", "")
                for m in self.kernel.store.list_messages(
                    seat_id=self.cfg.chief.id,
                    channel_id="feishu:chat_exact_99",
                    source="feishu",
                    limit=20,
                    include_internal=False,
                )
            ),
            timeout=8.0,
        )
        self.assertTrue(delivered, "Expected 0-Token worker delivery reply strictly on originating feishu channel")
        digest = self.kernel._format_chief_live_digest()
        self.assertIn(iid, digest)


if __name__ == "__main__":
    unittest.main()

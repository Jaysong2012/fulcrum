"""Unit & real-subprocess tests for Detached Worker Runner, startup reattach, live_inbox, and dual-threshold watchdog."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import tempfile
import threading
import time
import unittest

from fulcrum.config import load_config, write_json_secure
from fulcrum.core.cli_adapters import create_default_registry
from fulcrum.core.detached_runner import (
    EVENTS_FILE,
    INBOX_FILE,
    META_FILE,
    RESULT_FILE,
    SPEC_FILE,
    append_jsonl_line,
    atomic_write_json,
    is_pid_alive,
    read_json_file,
)
from fulcrum.core.gateway import GatewayManager
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import WorkerPool
from fulcrum.core.types import SessionRecord

DETACHED_MOCK_CLI = """#!/usr/bin/env python3
import json, os, signal, subprocess, sys, time
from pathlib import Path

name = Path(sys.argv[0]).name
args = sys.argv[1:]
pid = os.getpid()

if name == "gemini":
    prompt = args[args.index("-p") + 1] if "-p" in args else ""
    sid = f"det-gem-{pid}"
    print(json.dumps({"type": "init", "session_id": sid}), flush=True)

    # Spawn a child sleeper if requested to verify whole process-group cleanup on timeout
    if "SPAWN_CHILD:" in prompt:
        child_pid_file = prompt.split("SPAWN_CHILD:", 1)[1].split()[0].strip()
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        Path(child_pid_file).write_text(str(child.pid), encoding="utf-8")

    # Wait on a marker file so the test can restart the control plane mid-flight
    if "WAIT_FILE:" in prompt:
        marker = prompt.split("WAIT_FILE:", 1)[1].split()[0].strip()
        Path(marker + ".started").write_text(str(pid), encoding="utf-8")
        print(json.dumps({"type": "message", "role": "assistant", "content": f"progress pid={pid}"}), flush=True)
        deadline = time.monotonic() + 15.0
        while not Path(marker).exists() and time.monotonic() < deadline:
            time.sleep(0.03)

    if "SILENT_HANG" in prompt:
        print(json.dumps({"type": "message", "role": "assistant", "content": "going silent now"}), flush=True)
        time.sleep(30.0)

    if "CHATTER_FOREVER" in prompt:
        for idx in range(500):
            print(json.dumps({"type": "message", "role": "assistant", "content": f"tick {idx}"}), flush=True)
            time.sleep(0.08)

    print(json.dumps({"type": "message", "role": "assistant", "content": f"detached-ok pid={pid} prompt={prompt}"}), flush=True)
    print(json.dumps({
        "type": "result",
        "status": "success",
        "session_id": sid,
        "usageMetadata": {"promptTokenCount": 12345, "candidatesTokenCount": 321},
    }), flush=True)
    sys.exit(0)

# Persistent Claude stream-json mock supporting live_inbox hot injection & stdio control_request
turn = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    if msg.get("type") == "control_response":
        continue
    content = str((msg.get("message") or {}).get("content") or "")
    turn += 1

    if "ASK_PERM_WAIT:" in content:
        req_id = f"perm_{turn}"
        print(json.dumps({
            "type": "control_request",
            "request_id": req_id,
            "request": {
                "subtype": "can_use_tool",
                "tool_name": "Bash",
                "input": {"command": "echo approved"},
            },
        }), flush=True)
        # Wait silently for control_response (longer than worker_idle_timeout_sec!)
        approved = False
        for ctrl_raw in sys.stdin:
            ctrl_raw = ctrl_raw.strip()
            if not ctrl_raw:
                continue
            ctrl = json.loads(ctrl_raw)
            if ctrl.get("type") == "control_response":
                ans = ((ctrl.get("response") or {}).get("response") or {})
                approved = ans.get("behavior") == "allow"
                break
        reply = f"perm_approved={approved} pid={pid}"
        print(json.dumps({
            "type": "result",
            "is_error": False,
            "session_id": f"cl-det-{pid}",
            "result": reply,
            "usage": {"input_tokens": 500, "cache_read_input_tokens": 1000, "cache_creation_input_tokens": 200, "output_tokens": 50},
        }), flush=True)
        continue

    if "SLOW:" in content:
        time.sleep(0.35)
    if "SILENT_HANG" in content:
        print(json.dumps({
            "type": "assistant",
            "message": {"id": f"m_{turn}", "content": [{"type": "text", "text": "claude hanging silently"}]},
        }), flush=True)
        time.sleep(30.0)
    if "LEAK_SECRET" in content:
        secret = os.environ.get("ANTHROPIC_API_KEY", "")
        reply = f"leaked={secret} pid={pid} turn={turn}"
    else:
        reply = f"claude-det pid={pid} turn={turn} content={content}"
    print(json.dumps({
        "type": "assistant",
        "message": {"id": f"m_{turn}", "content": [{"type": "text", "text": reply}]},
    }), flush=True)
    print(json.dumps({
        "type": "result",
        "is_error": False,
        "session_id": f"cl-det-{pid}",
        "result": reply,
        "usage": {"input_tokens": 1000, "cache_read_input_tokens": 4000, "cache_creation_input_tokens": 500, "output_tokens": 120},
    }), flush=True)
"""


def _wait_until(pred, timeout=8.0, interval=0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    return bool(pred())


class DummyToolPermissions:
    def __init__(self) -> None:
        self.requests = []
        self.expired = []

    def request(self, did, session, cwd, tool, inputs, respond):
        self.requests.append((did, session, cwd, tool, inputs, respond))

    def expire(self, did: str) -> None:
        self.expired.append(did)

    def expire_for_dispatch(self, dispatch_id: str) -> None:
        self.expired.append(f"dispatch:{dispatch_id}")

    def expire_for_task(self, task_id: str) -> None:
        self.expired.append(f"task:{task_id}")


class TestDetachedWorkerRunner(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.ws = self.root / "workspace"
        self.ws.mkdir()
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        for name in ("claude", "gemini"):
            script = self.bin_dir / name
            script.write_text(DETACHED_MOCK_CLI, encoding="utf-8")
            script.chmod(stat.S_IRWXU)

    def _write_config(
        self,
        *,
        detached_workers: bool = True,
        worker_idle_timeout_sec: float = 900,
        worker_max_wall_sec: float = 3600,
        idle_warm_sec: int = 30,
        api_key: str = "",
        permission_mode: str = "full_auto",
    ) -> str:
        cfg_path = self.root / "config.json"
        write_json_secure(
            str(cfg_path),
            {
                "data_dir": str(self.root / "data"),
                "workspace_root": str(self.ws),
                "runtime": {
                    "provider": "claude-code",
                    "permission_mode": permission_mode,
                    "claude_bin": str(self.bin_dir / "claude"),
                    "idle_warm_sec": idle_warm_sec,
                    "native_cli": ["claude-code"] if not api_key else [],
                },
                "fleet": {
                    "chief": {"id": "chief", "name": "Assistant", "role": "Coordinator"},
                    "workers": [],
                },
                "agents": {
                    "claude": {"bin": str(self.bin_dir / "claude"), "enabled": True, "gateway_protocols": ["messages"]},
                    "gemini": {"bin": str(self.bin_dir / "gemini"), "enabled": True, "gateway_protocols": []},
                },
                "execution": {
                    "max_concurrent_workers": 3,
                    "default_agent": "gemini",
                    "idle_warm_sec": idle_warm_sec,
                    "auto_release": True,
                    "detached_workers": detached_workers,
                    "worker_idle_timeout_sec": worker_idle_timeout_sec,
                    "worker_max_wall_sec": worker_max_wall_sec,
                },
                "gateways": {
                    "pool": [
                        {
                            "id": "primary",
                            "label": "Primary",
                            "model": "claude-sonnet-4-5",
                            "base_url": "https://api.anthropic.com",
                            "api_key": api_key,
                        }
                    ]
                },
            },
        )
        return str(cfg_path)

    def test_detached_spawn_control_plane_restart_and_reattach_inflight_worker(self):
        cfg_path = self._write_config(idle_warm_sec=0)
        marker = self.root / "release_inflight"

        kernel1 = FulcrumKernel(load_config(cfg_path))
        kernel1.start()

        # Create a goal and running session bound to a detached worker
        goal = kernel1.goals.create("Run long detached job", source="web", channel_id="web:chief")
        tid = "job-reattach-1"
        goal.update(status="working", tasks=[{"id": tid, "title": "Detached Step", "prompt": "work", "status": "running", "result": ""}])
        kernel1.store.save_goal(goal)

        inst = kernel1.worker_pool.spawn(
            agent_id="gemini",
            task_id=tid,
            prompt=f"WAIT_FILE:{marker} reattach-check",
        )
        rec = SessionRecord(
            task_id=tid,
            seat_id="gemini",
            seat_name="Gemini Worker",
            session_id="",
            title="Detached Step",
            source_adapter="kernel",
            channel_id=goal["id"],
            status="running",
            conversational=False,
            instance_id=inst.instance_id,
            agent_id="gemini",
        )
        kernel1.store.upsert_session(rec)

        # Wait until the detached child is actually running and wrote its progress event
        self.assertTrue(_wait_until(lambda: Path(str(marker) + ".started").exists(), timeout=6.0))
        det_dir = Path(kernel1.config.runs_dir) / inst.instance_id
        self.assertTrue((det_dir / SPEC_FILE).is_file())
        self.assertTrue((det_dir / META_FILE).is_file())
        self.assertTrue((det_dir / EVENTS_FILE).is_file())
        meta1 = read_json_file(str(det_dir / META_FILE))
        self.assertIsNotNone(meta1)
        runner_pid = int(meta1["pid"])
        self.assertTrue(is_pid_alive(runner_pid))

        # Simulate control-plane restart WITHOUT terminating detached workers!
        kernel1.stop(preserve_detached=True)
        self.assertTrue(is_pid_alive(runner_pid), "Detached runner must survive control-plane restart")

        # Boot brand new Kernel instance pointing at same data_dir & SQLite DB
        kernel2 = FulcrumKernel(load_config(cfg_path))
        self.addCleanup(kernel2.stop)
        kernel2.start()

        # Must reattach the live detached worker and NEVER mark its session or goal interrupted!
        reattached_ids = [r["instance_id"] for r in kernel2.last_reconcile_summary["reattached"]]
        self.assertIn(inst.instance_id, reattached_ids)
        sess_mid = kernel2.store.get_session(tid)
        self.assertIsNotNone(sess_mid)
        self.assertEqual(sess_mid.status, "running")
        goal_mid = kernel2.store.get_goal(goal["id"])
        self.assertEqual(goal_mid["status"], "working")
        self.assertEqual(goal_mid["tasks"][0]["status"], "running")

        # Release the worker so it finishes and writes result.json
        marker.write_text("go", encoding="utf-8")
        kernel2.worker_pool.wait(inst.instance_id, timeout=8.0)

        self.assertTrue(
            _wait_until(lambda: (kernel2.store.get_session(tid) or rec).status == "done", timeout=6.0)
        )
        sess_done = kernel2.store.get_session(tid)
        self.assertIn("detached-ok", sess_done.last_result_preview)
        self.assertEqual(sess_done.ctx_tokens, 12345)

        res_doc = read_json_file(str(det_dir / RESULT_FILE))
        self.assertIsNotNone(res_doc)
        self.assertFalse(res_doc["is_error"])
        self.assertEqual(res_doc["exit_code"], 0)
        meta2 = read_json_file(str(det_dir / META_FILE))
        self.assertTrue(meta2["consumed"])

        goal_done = kernel2.store.get_goal(goal["id"])
        self.assertEqual(goal_done["tasks"][0]["status"], "done")
        self.assertIn("detached-ok", goal_done["tasks"][0]["result"])

    def test_detached_recover_completed_result_during_restart_and_crashed_cleanup(self):
        cfg_path = self._write_config(idle_warm_sec=0)
        marker = self.root / "release_offline"

        kernel1 = FulcrumKernel(load_config(cfg_path))
        kernel1.start()

        tid = "job-offline-finish"
        goal = kernel1.goals.create("Offline completion goal", source="web", channel_id="web:chief")
        goal.update(status="working", tasks=[{"id": tid, "title": "Offline Job", "prompt": "work", "status": "running", "result": ""}])
        kernel1.store.save_goal(goal)

        inst = kernel1.worker_pool.spawn(
            agent_id="gemini",
            task_id=tid,
            prompt=f"WAIT_FILE:{marker} offline-complete",
        )
        kernel1.store.upsert_session(
            SessionRecord(
                task_id=tid,
                seat_id="gemini",
                seat_name="Gemini Worker",
                session_id="",
                title="Offline Job",
                source_adapter="kernel",
                channel_id=goal["id"],
                status="running",
                conversational=False,
                instance_id=inst.instance_id,
                agent_id="gemini",
            )
        )
        self.assertTrue(_wait_until(lambda: Path(str(marker) + ".started").exists(), timeout=6.0))

        # Control plane goes offline; worker completes while control plane is down
        kernel1.stop(preserve_detached=True)
        marker.write_text("finish-while-down", encoding="utf-8")
        det_dir = Path(self.root / "data" / "runs") / inst.instance_id
        self.assertTrue(_wait_until(lambda: (det_dir / RESULT_FILE).is_file(), timeout=8.0))

        # Also plant a crashed detached run (dead PID, no result.json) with a dangling tool permission
        dead_iid = "wrk_crashed_dead_1"
        dead_tid = "job-crashed-1"
        dead_dir = Path(self.root / "data" / "runs") / dead_iid
        dead_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(
            str(dead_dir / SPEC_FILE),
            {"instance_id": dead_iid, "task_id": dead_tid, "agent_id": "gemini", "workspace": str(self.ws)},
        )
        atomic_write_json(
            str(dead_dir / META_FILE),
            {"instance_id": dead_iid, "task_id": dead_tid, "agent_id": "gemini", "pid": 999999, "status": "running", "consumed": False},
        )

        # Boot kernel2: seed crashed session & dangling tool permission before start()
        kernel2 = FulcrumKernel(load_config(cfg_path))
        self.addCleanup(kernel2.stop)
        kernel2.store.upsert_session(
            SessionRecord(
                task_id=dead_tid,
                seat_id="gemini",
                seat_name="Gemini Worker",
                session_id="",
                title="Crashed Job",
                source_adapter="web",
                channel_id="web:chief",
                status="running",
                conversational=False,
                instance_id=dead_iid,
                agent_id="gemini",
            )
        )
        dangling_dec = kernel2.decisions.ask_l2(
            title="Dangling Tool Auth",
            question="Allow Bash?",
            recommend="Allow",
            scope="tool",
            dispatch_id=dead_iid,
            links=[{"kind": "tool_permission", "task_id": dead_tid, "dispatch_id": dead_iid}],
        )
        kernel2.start()

        # Verify offline-completed result was automatically recovered!
        recovered_ids = [r["instance_id"] for r in kernel2.last_reconcile_summary["recovered"]]
        self.assertIn(inst.instance_id, recovered_ids)
        sess_ok = kernel2.store.get_session(tid)
        self.assertEqual(sess_ok.status, "done")
        self.assertIn("offline-complete", sess_ok.last_result_preview)
        self.assertEqual(sess_ok.ctx_tokens, 12345)
        goal_after = kernel2.store.get_goal(goal["id"])
        self.assertEqual(goal_after["tasks"][0]["status"], "done")
        self.assertTrue(read_json_file(str(det_dir / META_FILE))["consumed"])

        # Verify crashed run was finalized as interrupted & dangling tool permission expired
        crashed_ids = [r["instance_id"] for r in kernel2.last_reconcile_summary["crashed"]]
        self.assertIn(dead_iid, crashed_ids)
        self.assertEqual(kernel2.store.get_session(dead_tid).status, "interrupted")
        self.assertEqual(read_json_file(str(dead_dir / META_FILE))["status"], "interrupted")
        self.assertEqual(kernel2.store.get_decision(dangling_dec.decision_id).status, "rejected")

    def test_detached_live_inbox_hot_injection_and_no_plaintext_secrets_in_spec(self):
        secret_key = "sk-ant-testsecret1234567890abcdef"
        cfg_path = self._write_config(idle_warm_sec=60, api_key=secret_key)
        cfg = load_config(cfg_path)
        pool = WorkerPool(cfg, GatewayManager(cfg), create_default_registry())
        self.addCleanup(pool.shutdown)

        inst = pool.spawn(agent_id="claude", prompt="first-turn", keep_open=True)
        pool.wait(inst.instance_id, timeout=8.0)
        self.assertEqual(inst.status, "warm_standby")
        self.assertEqual(inst.turn_count, 1)
        self.assertEqual(inst.ctx_tokens, 5500)  # 1000 + 4000 + 500

        # spec.json must NEVER contain plaintext secrets!
        det_dir = Path(cfg.runs_dir) / inst.instance_id
        spec_text = (det_dir / SPEC_FILE).read_text(encoding="utf-8")
        self.assertNotIn(secret_key, spec_text)

        first_pid = next(tok for tok in inst.last_result.split() if tok.startswith("pid="))

        # 0-Token hot injection via live_inbox.jsonl (warm_wakeup + live_inject)
        m1 = pool.send(inst.instance_id, "SLOW:LEAK_SECRET")
        self.assertEqual(m1, "warm_wakeup")
        m2 = pool.send(inst.instance_id, "injected-followup")
        self.assertEqual(m2, "live_inject")
        pool.wait(inst.instance_id, timeout=8.0)

        self.assertEqual(inst.status, "warm_standby")
        self.assertIn(first_pid, inst.last_result)
        self.assertIn("injected-followup", inst.last_result)
        self.assertNotIn(secret_key, inst.last_result)
        self.assertIn("[REDACTED:L3_", inst.last_result)

        # Verify live_inbox.jsonl actually recorded the hot-injected messages
        inbox_lines = (det_dir / INBOX_FILE).read_text(encoding="utf-8").splitlines()
        self.assertGreaterEqual(len(inbox_lines), 2)

    def test_dual_threshold_watchdog_idle_max_wall_and_permission_wait_exemption(self):
        # 1. Idle silence timeout (detached mode) cleans whole process group (including grandchild) & expires permissions
        cfg_idle = load_config(
            self._write_config(
                detached_workers=True,
                worker_idle_timeout_sec=0.4,
                worker_max_wall_sec=15.0,
                idle_warm_sec=0,
            )
        )
        perms = DummyToolPermissions()
        pool_idle = WorkerPool(
            cfg_idle,
            GatewayManager(cfg_idle),
            create_default_registry(),
            tool_permissions=perms,
            worker_idle_timeout_sec=0.4,
            worker_max_wall_sec=15.0,
            kill_grace_sec=0.3,
        )
        self.addCleanup(pool_idle.shutdown)
        child_pid_file = self.root / "grandchild.pid"
        t0 = time.monotonic()
        inst_idle = pool_idle.spawn(
            agent_id="gemini",
            prompt=f"SPAWN_CHILD:{child_pid_file} SILENT_HANG",
        )
        pool_idle.wait(inst_idle.instance_id, timeout=8.0)
        elapsed_idle = time.monotonic() - t0
        self.assertEqual(inst_idle.status, "timeout")
        self.assertIn("worker_idle_timeout_sec", inst_idle.last_error)
        self.assertLess(elapsed_idle, 6.0)
        self.assertTrue(any(f"dispatch:{inst_idle.instance_id}" in x for x in perms.expired))
        if child_pid_file.exists():
            grandchild_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
            self.assertTrue(_wait_until(lambda: not is_pid_alive(grandchild_pid), timeout=3.0))

        # 2. Waiting on owner tool permission MUST pause idle timeout (no false kill!)
        cfg_perm = load_config(
            self._write_config(
                detached_workers=True,
                worker_idle_timeout_sec=0.4,
                worker_max_wall_sec=15.0,
                idle_warm_sec=30,
                permission_mode="safe",
            )
        )
        perm_sink = DummyToolPermissions()
        pool_perm = WorkerPool(
            cfg_perm,
            GatewayManager(cfg_perm),
            create_default_registry(),
            tool_permissions=perm_sink,
            worker_idle_timeout_sec=0.4,
            worker_max_wall_sec=15.0,
            kill_grace_sec=0.3,
        )
        self.addCleanup(pool_perm.shutdown)
        inst_perm = pool_perm.spawn(
            agent_id="claude",
            prompt="ASK_PERM_WAIT:1",
            permission_mode="safe",
            keep_open=True,
        )
        # Wait for the control_request permission card to arrive
        self.assertTrue(_wait_until(lambda: len(perm_sink.requests) == 1, timeout=6.0))
        # Sleep longer than 2x worker_idle_timeout_sec while owner is deciding!
        time.sleep(0.95)
        self.assertEqual(inst_perm.status, "running", "Worker awaiting owner approval must NOT be killed by idle watchdog")
        # Now owner approves -> worker completes cleanly!
        _did, _sess, _cwd, _tool, _inp, respond = perm_sink.requests[0]
        self.assertTrue(respond(True))
        pool_perm.wait(inst_perm.instance_id, timeout=6.0)
        self.assertEqual(inst_perm.status, "warm_standby")
        self.assertIn("perm_approved=True", inst_perm.last_result)

        # 3. Wall-clock ceiling (worker_max_wall_sec) terminates constantly-chattering worker
        cfg_wall = load_config(
            self._write_config(
                detached_workers=True,
                worker_idle_timeout_sec=10.0,
                worker_max_wall_sec=0.7,
                idle_warm_sec=0,
            )
        )
        pool_wall = WorkerPool(
            cfg_wall,
            GatewayManager(cfg_wall),
            create_default_registry(),
            worker_idle_timeout_sec=10.0,
            worker_max_wall_sec=0.7,
            kill_grace_sec=0.3,
        )
        self.addCleanup(pool_wall.shutdown)
        t_wall = time.monotonic()
        inst_wall = pool_wall.spawn(agent_id="gemini", prompt="CHATTER_FOREVER")
        pool_wall.wait(inst_wall.instance_id, timeout=8.0)
        self.assertEqual(inst_wall.status, "timeout")
        self.assertIn("worker_max_wall_sec", inst_wall.last_error)
        self.assertLess(time.monotonic() - t_wall, 6.0)

        # 4. In-process mode (detached_workers=False) also enforces dual-threshold idle timeout
        cfg_inproc = load_config(
            self._write_config(
                detached_workers=False,
                worker_idle_timeout_sec=0.35,
                worker_max_wall_sec=10.0,
                idle_warm_sec=0,
            )
        )
        pool_inproc = WorkerPool(
            cfg_inproc,
            GatewayManager(cfg_inproc),
            create_default_registry(),
            detached_workers=False,
            worker_idle_timeout_sec=0.35,
            worker_max_wall_sec=10.0,
            kill_grace_sec=0.3,
        )
        self.addCleanup(pool_inproc.shutdown)
        inst_inproc = pool_inproc.spawn(agent_id="gemini", prompt="SILENT_HANG")
        pool_inproc.wait(inst_inproc.instance_id, timeout=6.0)
        self.assertEqual(inst_inproc.status, "timeout")
        self.assertIn("worker_idle_timeout_sec", inst_inproc.last_error)


if __name__ == "__main__":
    unittest.main()

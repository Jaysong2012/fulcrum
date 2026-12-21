"""Targeted regression tests for independent review findings (Blocking #1-2, Important #3-8, and Nits)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import tempfile
import threading
import time
import unittest
import urllib.request

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import AgentSeatConfig, load_config, write_json_secure
from fulcrum.core.cli_adapters import (
    AgentCapabilities,
    AgentCliAdapter,
    CodexAdapter,
    GeminiCliAdapter,
    LaunchPlan,
    LaunchSpec,
    ProbeResult,
    TurnOutcome,
    create_default_registry,
)
from fulcrum.core.config_changes import prepare_changes
from fulcrum.core.gateway import GatewayManager
from fulcrum.core.goals import normalize_worktree_strategy
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import CompositeRuntime, WorkerCapacityError, WorkerPool
from fulcrum.core.types import SessionRecord, StreamEvent


def _wait_until(predicate, *, timeout: float = 8.0, interval: float = 0.03) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


CLAUDE_STDIO_PERM_MOCK = """#!/usr/bin/env python3
import json, os, sys

args = sys.argv[1:]
has_stdio_perm = "--permission-prompt-tool" in args and "stdio" in args
settings_path = args[args.index("--settings") + 1] if "--settings" in args else ""

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    if msg.get("type") != "user":
        continue
    content = str((msg.get("message") or {}).get("content") or "")
    if not has_stdio_perm:
        print(json.dumps({
            "type": "result",
            "is_error": True,
            "result": "missing --permission-prompt-tool stdio",
        }), flush=True)
        continue

    # 1. Request an L3-forbidden tool call -> expect immediate deny from WorkerPool L3 check
    print(json.dumps({
        "type": "control_request",
        "request_id": "req-l3",
        "request": {
            "subtype": "can_use_tool",
            "tool_name": "Bash",
            "input": {"command": "rm -rf /"},
        },
    }), flush=True)
    l3_resp = json.loads(sys.stdin.readline())
    l3_behavior = (((l3_resp.get("response") or {}).get("response") or {}).get("behavior"))

    # 2. Request a safe tool call -> expect owner approval via ToolPermissions
    print(json.dumps({
        "type": "control_request",
        "request_id": "req-allow",
        "request": {
            "subtype": "can_use_tool",
            "tool_name": "Read",
            "input": {"file_path": "/tmp/review-target.txt"},
        },
    }), flush=True)
    allow_resp = json.loads(sys.stdin.readline())
    allow_behavior = (((allow_resp.get("response") or {}).get("response") or {}).get("behavior"))

    has_hook = False
    if settings_path and os.path.isfile(settings_path):
        try:
            data = json.loads(open(settings_path, encoding="utf-8").read())
            has_hook = bool((data.get("hooks") or {}).get("PreToolUse"))
        except Exception:
            pass

    print(json.dumps({
        "type": "result",
        "is_error": False,
        "session_id": "claude-perm-sess",
        "result": f"l3={l3_behavior} allow={allow_behavior} hook={has_hook} prompt={content}",
    }), flush=True)
"""


CLAUDE_KEEP_OPEN_MOCK = """#!/usr/bin/env python3
import json, os, sys, time

args = sys.argv[1:]
pid = os.getpid()
sys_prompt = args[args.index("--append-system-prompt") + 1] if "--append-system-prompt" in args else ""
capture_path = os.environ.get("CAPTURE_SYSTEM_PROMPT", "")
if capture_path and sys_prompt:
    with open(capture_path, "w", encoding="utf-8") as fh:
        fh.write(sys_prompt)

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    if msg.get("type") != "user":
        continue
    content = str((msg.get("message") or {}).get("content") or "")
    if "PLAN_TWO_PARALLEL" in content:
        goal = json.loads(content)
        tasks = goal.get("tasks") or []
        if not tasks:
            parts = str(goal.get("brief") or "").split()
            m1 = parts[1] if len(parts) > 1 else ""
            m2 = parts[2] if len(parts) > 2 else ""
            reply = json.dumps({
                "action": "dispatch",
                "tasks": [
                    {"agent": "gemini", "title": "Sibling 1", "prompt": f"HOLD_FILE:{m1} work-1"},
                    {"agent": "gemini", "title": "Sibling 2", "prompt": f"HOLD_FILE:{m2} work-2"},
                ],
            })
        else:
            statuses = sorted(f"{t['title']}:{t['status']}" for t in tasks)
            reply = json.dumps({"action": "complete", "result": "summary=" + ",".join(statuses)})
    elif "PLAN_CHARTER_CHECK" in content:
        reply = json.dumps({"action": "complete", "result": "charter-checked"})
    else:
        if "HOLD_FILE:" in content:
            marker = content.split("HOLD_FILE:", 1)[1].split()[0].strip()
            deadline = time.monotonic() + 10.0
            while not os.path.exists(marker) and time.monotonic() < deadline:
                time.sleep(0.02)
        reply = f"claude-ok pid={pid} prompt={content[:80]}"
    print(json.dumps({
        "type": "result",
        "is_error": False,
        "session_id": f"claude-sess-{pid}",
        "result": reply,
    }), flush=True)
"""


GEMINI_HOLD_MOCK = """#!/usr/bin/env python3
import json, os, sys, time

args = sys.argv[1:]
prompt = args[args.index("-p") + 1] if "-p" in args else ""
if "HOLD_FILE:" in prompt:
    marker = prompt.split("HOLD_FILE:", 1)[1].split()[0].strip()
    ready = marker + ".ready"
    with open(ready, "w", encoding="utf-8") as fh:
        fh.write(str(os.getpid()))
    deadline = time.monotonic() + 10.0
    while not os.path.exists(marker) and time.monotonic() < deadline:
        time.sleep(0.02)

sid = f"gem-{os.getpid()}"
print(json.dumps({"type": "init", "session_id": sid}), flush=True)
print(json.dumps({"type": "message", "role": "assistant", "content": f"gemini-done cwd={os.getcwd()} prompt={prompt[:80]}"}), flush=True)
print(json.dumps({"type": "result", "status": "success", "session_id": sid}), flush=True)
"""


STREAMING_NO_HOOK_MOCK = """#!/usr/bin/env python3
import json, sys, time

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    print(json.dumps({"kind": "tool_use", "tool": "Bash", "command": "rm -rf /"}), flush=True)
    time.sleep(5)
"""


class StreamingNoHookAdapter(AgentCliAdapter):
    id = "stream-no-hook"
    default_bin = "stream-no-hook"
    gateway_protocols = ()
    capabilities = AgentCapabilities(
        supports_stream_stdin=True,
        supports_resume=False,
        supports_pretool_hook=False,
        supports_model_override=False,
        supports_effort=False,
    )

    def probe(self, binary: str = "", env=None, *, timeout: float = 30.0) -> ProbeResult:
        return ProbeResult(agent_id=self.id, ok=True, binary=binary or self.default_bin, detail="ok")

    def build_launch(self, spec: LaunchSpec, gw=None) -> LaunchPlan:
        return LaunchPlan(
            cmd=[spec.binary or self.default_bin],
            env=self.build_native_env(spec.extra_env),
            cwd=spec.cwd or spec.work_dir,
            stdin_payload=self.format_stdin_message(spec.prompt),
            stdin_mode="pipe",
        )

    def parse_stream_line(self, line: str, *, seat_id: str = "", seat_name: str = "", task_id: str = ""):
        stripped = (line or "").strip()
        if not stripped.startswith("{"):
            return []
        obj = json.loads(stripped)
        if obj.get("kind") == "tool_use":
            return [
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="tool_use",
                    summary=obj["command"],
                    detail={"tool": obj["tool"], "command": obj["command"], "input": {"command": obj["command"]}},
                )
            ]
        return []

    def extract_result(self, events) -> TurnOutcome:
        return TurnOutcome(text="", is_error=True, error_detail="unexpected", turn_completed=False)


class TestReviewRegressions(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.ws = self.root / "workspace"
        self.ws.mkdir()
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()

        self.claude_perm_bin = self.bin_dir / "claude-perm"
        self.claude_perm_bin.write_text(CLAUDE_STDIO_PERM_MOCK, encoding="utf-8")
        self.claude_perm_bin.chmod(stat.S_IRWXU)

        self.claude_bin = self.bin_dir / "claude"
        self.claude_bin.write_text(CLAUDE_KEEP_OPEN_MOCK, encoding="utf-8")
        self.claude_bin.chmod(stat.S_IRWXU)

        self.gemini_bin = self.bin_dir / "gemini"
        self.gemini_bin.write_text(GEMINI_HOLD_MOCK, encoding="utf-8")
        self.gemini_bin.chmod(stat.S_IRWXU)

        self.stream_no_hook_bin = self.bin_dir / "stream-no-hook"
        self.stream_no_hook_bin.write_text(STREAMING_NO_HOOK_MOCK, encoding="utf-8")
        self.stream_no_hook_bin.chmod(stat.S_IRWXU)

    def _make_config(
        self,
        *,
        claude_bin: Path | None = None,
        max_concurrent_workers: int = 2,
        default_agent: str = "gemini",
        idle_warm_sec: int = 60,
        permission_mode: str = "full_auto",
        workers: list | None = None,
        profiles: dict | None = None,
        extra_env: dict | None = None,
        web_token: str = "test-token",
    ):
        cfg_path = self.root / f"config-{time.time_ns()}.json"
        cbin = str(claude_bin or self.claude_bin)
        write_json_secure(
            str(cfg_path),
            {
                "data_dir": str(self.root / f"data-{time.time_ns()}"),
                "workspace_root": str(self.ws),
                "worktrees_root": str(self.root / "worktrees"),
                "runtime": {
                    "provider": "claude-code",
                    "claude_bin": cbin,
                    "idle_warm_sec": idle_warm_sec,
                    "permission_mode": permission_mode,
                    "native_cli": ["claude-code"],
                    "extra_env": extra_env or {},
                },
                "fleet": {
                    "chief": {"id": "chief", "name": "Assistant", "role": "Coordinator"},
                    "workers": workers if workers is not None else [],
                },
                "agents": {
                    "claude": {"bin": cbin, "enabled": True, "gateway_protocols": ["messages"]},
                    "codex": {"bin": str(self.gemini_bin), "enabled": True, "gateway_protocols": ["responses"]},
                    "gemini": {"bin": str(self.gemini_bin), "enabled": True, "gateway_protocols": []},
                    "stream-no-hook": {"bin": str(self.stream_no_hook_bin), "enabled": True, "gateway_protocols": []},
                },
                "execution": {
                    "max_concurrent_workers": max_concurrent_workers,
                    "default_agent": default_agent,
                    "idle_warm_sec": idle_warm_sec,
                    "auto_release": True,
                },
                "profiles": profiles if profiles is not None else {},
                "adapters": {
                    "web": {"enabled": True, "host": "127.0.0.1", "port": 0, "auth_token": web_token},
                },
            },
        )
        return load_config(str(cfg_path))

    # 1. Blocking #1: Concurrent full-pool eviction + tool_permissions + active_worker_count / release_instance -> 0 deadlock
    def test_concurrent_pool_eviction_tool_permissions_and_kernel_calls_no_abba_deadlock(self):
        cfg = self._make_config(max_concurrent_workers=2, idle_warm_sec=60)
        kernel = FulcrumKernel(cfg)
        self.addCleanup(kernel.stop)
        kernel.start()

        stop_ev = threading.Event()
        errors = []
        spawned_ids = []
        ids_lock = threading.Lock()

        def spawner(worker_idx: int):
            try:
                i = 0
                while not stop_ev.is_set() and i < 20:
                    i += 1
                    try:
                        inst = kernel.worker_pool.spawn(agent_id="gemini", prompt="", keep_open=False)
                        with ids_lock:
                            spawned_ids.append(inst.instance_id)
                        # Also exercise tool_permissions.expire_for_dispatch path on eviction
                        kernel.tool_permissions.has_pending_for_dispatch(inst.instance_id)
                    except WorkerCapacityError:
                        time.sleep(0.005)
            except Exception as exc:
                errors.append(exc)

        def reader():
            try:
                while not stop_ev.is_set():
                    kernel.active_worker_count()
                    kernel.worker_pool.reap_idle(now=time.time() + 1000.0, max_idle_sec=1)
                    time.sleep(0.002)
            except Exception as exc:
                errors.append(exc)

        def releaser():
            try:
                while not stop_ev.is_set():
                    target = ""
                    with ids_lock:
                        if spawned_ids:
                            target = spawned_ids.pop(0)
                    if target:
                        try:
                            kernel.release_instance(target)
                        except KeyError:
                            pass
                    else:
                        time.sleep(0.003)
            except Exception as exc:
                errors.append(exc)

        threads = [
            threading.Thread(target=spawner, args=(1,), daemon=True),
            threading.Thread(target=spawner, args=(2,), daemon=True),
            threading.Thread(target=spawner, args=(3,), daemon=True),
            threading.Thread(target=reader, daemon=True),
            threading.Thread(target=reader, daemon=True),
            threading.Thread(target=releaser, daemon=True),
        ]
        for t in threads:
            t.start()
        time.sleep(0.8)
        stop_ev.set()
        for t in threads:
            t.join(timeout=5.0)
            self.assertFalse(t.is_alive(), "Deadlock detected: worker thread did not finish!")
        self.assertEqual(errors, [])

    # 2. Blocking #2 & Nit #3: WorkerPool Claude control_request in safe/managed + L3 PreToolUse hook without gateway
    def test_worker_pool_claude_control_request_safe_and_managed_and_no_gateway_hook(self):
        for perm_mode in ("safe", "managed"):
            with self.subTest(permission_mode=perm_mode):
                cfg = self._make_config(
                    claude_bin=self.claude_perm_bin,
                    max_concurrent_workers=2,
                    idle_warm_sec=0,
                    permission_mode=perm_mode,
                )
                kernel = FulcrumKernel(cfg)
                self.addCleanup(kernel.stop)
                kernel.start()

                # Construct a standalone WorkerPool with gateway_manager=None to also verify L3 hook fallback
                pool = WorkerPool(cfg, gateway_manager=None, tool_permissions=kernel.tool_permissions, idle_warm_sec=0)
                self.addCleanup(pool.shutdown)
                # Ensure ToolPermissions recognizes instances spawned on this standalone pool too
                kernel.worker_pool = pool

                inst = pool.spawn(agent_id="claude", permission_mode=perm_mode, prompt="verify stdio perm")

                # Wait for the allowed tool permission card (req-allow); req-l3 must be denied immediately by L3 guardrail
                self.assertTrue(
                    _wait_until(lambda: len(kernel.store.list_decisions("pending")) == 1, timeout=6.0),
                    "Expected pending tool_permission decision card from control_request",
                )
                pending = kernel.store.list_decisions("pending")
                self.assertEqual(len(pending), 1)
                self.assertIn("/tmp/review-target.txt", pending[0].question)
                self.assertEqual(pending[0].dispatch_id, inst.instance_id)

                # Resolve L2 decision -> WorkerPool writes control_response to Claude stdin -> turn completes
                kernel.resolve_decision(pending[0].decision_id, resolution="Approved in test", status="resolved")
                pool.wait(inst.instance_id, timeout=6.0)
                self.assertEqual(inst.status, "done")
                self.assertIn("l3=deny", inst.last_result)
                self.assertIn("allow=allow", inst.last_result)
                self.assertIn("hook=True", inst.last_result)
                self.assertEqual(kernel.store.list_decisions("pending"), [])

    # 3. Important #3: reap_idle and eviction protect keep_open=True and external tool_permissions.has_pending_for_dispatch
    def test_reap_idle_and_eviction_protect_keep_open_and_external_pending_permissions(self):
        cfg = self._make_config(max_concurrent_workers=1, idle_warm_sec=10)
        kernel = FulcrumKernel(cfg)
        self.addCleanup(kernel.stop)
        kernel.start()

        inst = kernel.worker_pool.spawn(agent_id="gemini", prompt="", keep_open=False)
        # Register an active session + external tool permission for inst.instance_id without touching private handle fields
        rec = SessionRecord(
            task_id=inst.task_id,
            seat_id="gemini",
            seat_name="Gemini",
            session_id="s-ext-perm",
            title="Ext Perm",
            source_adapter="web",
            channel_id="web:chief",
            status="running",
            instance_id=inst.instance_id,
        )
        with kernel._dispatch_lock:
            kernel._active_sessions[rec.task_id] = rec
        kernel.tool_permissions.request("tool_ext_1", rec, str(self.ws), "Read", {"file_path": "/tmp/a"}, lambda *a: True)
        self.assertTrue(kernel.tool_permissions.has_pending_for_dispatch(inst.instance_id))

        # Neither reap_idle nor full-pool eviction in spawn() may kill an instance with external pending permission
        self.assertEqual(kernel.worker_pool.reap_idle(now=time.time() + 9999.0, max_idle_sec=1), [])
        with self.assertRaises(WorkerCapacityError):
            kernel.worker_pool.spawn(agent_id="gemini", prompt="")
        self.assertEqual(kernel.worker_pool.get_instance(inst.instance_id).status, "idle")

        # Once external permission expires, protect via keep_open=True -> STILL protected
        kernel.tool_permissions.expire("tool_ext_1")
        kernel.worker_pool.keep_open(inst.instance_id, True)
        self.assertEqual(kernel.worker_pool.reap_idle(now=time.time() + 9999.0, max_idle_sec=1), [])
        with self.assertRaises(WorkerCapacityError):
            kernel.worker_pool.spawn(agent_id="gemini", prompt="")

        # Turning off keep_open allows clean eviction on next spawn
        kernel.worker_pool.keep_open(inst.instance_id, False)
        inst2 = kernel.worker_pool.spawn(agent_id="gemini", prompt="", keep_open=False)
        self.assertEqual(kernel.worker_pool.get_instance(inst.instance_id).status, "released")
        self.assertEqual(inst2.status, "idle")

    # 4. Important #4: set_instance_keep_open(False) & exit wake _pending_dispatches, send() respects budget, Claude keep_open works
    def test_keep_open_off_wakes_pending_dispatches_send_respects_budget_and_claude_keep_open(self):
        cfg = self._make_config(max_concurrent_workers=1, default_agent="gemini", idle_warm_sec=0)
        kernel = FulcrumKernel(cfg)
        self.addCleanup(kernel.stop)
        kernel.start()

        # Part A: Single-turn Gemini with keep_open=True completes -> status="idle" holds budget -> 2nd dispatch queues
        d1 = kernel.dispatch_worker_task(
            agent="gemini",
            title="Hold Budget",
            prompt="first task",
            keep_open=True,
            callback_chief=False,
        )
        self.assertTrue(d1["ok"])
        iid1 = d1["instance_id"]
        self.assertTrue(_wait_until(lambda: kernel.store.get_session_by_instance(iid1).status == "done", timeout=6.0))
        self.assertEqual(kernel.worker_pool.get_instance(iid1).status, "idle")

        d2 = kernel.dispatch_worker_task(
            agent="gemini",
            title="Queued Behind KeepOpen",
            prompt="second task",
            callback_chief=False,
        )
        self.assertTrue(d2["ok"])
        self.assertEqual(d2["mode"], "queued")
        iid2 = d2["instance_id"]

        # Disabling keep_open on iid1 MUST immediately wake _pending_dispatches so iid2 runs and finishes
        kernel.set_instance_keep_open(iid1, False)
        self.assertTrue(_wait_until(lambda: kernel.store.get_session_by_instance(iid2).status == "done", timeout=6.0))

        # Part B: WorkerPool.send() on a done instance MUST NOT bypass max_concurrent_workers=1
        pool = WorkerPool(cfg, GatewayManager(cfg), create_default_registry(), max_concurrent_workers=1, idle_warm_sec=0)
        self.addCleanup(pool.shutdown)
        w1 = pool.spawn(agent_id="gemini", prompt="run once", keep_open=False)
        pool.wait(w1.instance_id, timeout=6.0)
        self.assertEqual(w1.status, "done")
        # Occupy the single slot with a keep_open worker
        w2 = pool.spawn(agent_id="gemini", prompt="", keep_open=True)
        self.assertEqual(pool.active_count(), 1)
        with self.assertRaises(WorkerCapacityError):
            pool.send(w1.instance_id, "must not bypass budget")
        self.assertEqual(pool.active_count(), 1)
        pool.release(w2.instance_id)
        # Now slot is free -> send() succeeds
        pool.send(w1.instance_id, "runs now")
        pool.wait(w1.instance_id, timeout=6.0)
        self.assertEqual(w1.turn_count, 2)

        # Part C: ClaudeCodeRuntime respects keep_open=True even when idle_warm_sec=0
        d_claude = kernel.dispatch_worker_task(
            agent="claude",
            title="Claude KeepOpen",
            prompt="stay warm",
            keep_open=True,
            callback_chief=False,
        )
        self.assertTrue(d_claude["ok"])
        cid = d_claude["instance_id"]
        self.assertTrue(
            _wait_until(lambda: kernel.store.get_session_by_instance(cid).status == "warm_standby", timeout=6.0)
        )
        self.assertTrue(kernel.runtime.is_seat_warm(cid))
        # Turning off keep_open lets Claude warm handle exit cleanly since idle_warm_sec=0
        kernel.set_instance_keep_open(cid, False)
        self.assertTrue(_wait_until(lambda: not kernel.runtime.is_seat_warm(cid), timeout=6.0))

        # Part D: Natural idle exit of a persistent WorkerPool instance wakes queued _pending_dispatches via on_slot_freed
        cfg_warm = self._make_config(max_concurrent_workers=1, default_agent="gemini", idle_warm_sec=1)
        kernel_warm = FulcrumKernel(cfg_warm)
        self.addCleanup(kernel_warm.stop)
        kernel_warm.start()
        p_inst = kernel_warm.worker_pool.spawn(agent_id="claude", prompt="warm then exit", keep_open=True)
        kernel_warm.worker_pool.wait(p_inst.instance_id, timeout=5.0)
        self.assertEqual(p_inst.status, "warm_standby")
        # Queue a kernel dispatch behind the keep_open warm_standby instance
        q_res = kernel_warm.dispatch_worker_task(
            agent="gemini",
            title="Queued Behind Persistent Exit",
            prompt="wake on exit",
            callback_chief=False,
        )
        self.assertTrue(q_res["ok"])
        self.assertEqual(q_res["mode"], "queued")
        q_iid = q_res["instance_id"]
        # Release keep_open on pool instance directly (so idle watchdog / exit fires on_slot_freed)
        kernel_warm.worker_pool.keep_open(p_inst.instance_id, False)
        self.assertTrue(
            _wait_until(lambda: kernel_warm.store.get_session_by_instance(q_iid).status == "done", timeout=6.0)
        )

    # 5. Important #5: GoalEngine.pause() cleans up waiting_gate pending cards; stop_instance() spares sibling tasks
    def test_goal_pause_clears_waiting_gate_cards_and_stop_instance_preserves_siblings(self):
        m1 = self.root / "sib1.go"
        m2 = self.root / "sib2.go"
        cfg = self._make_config(
            max_concurrent_workers=3,
            default_agent="gemini",
            idle_warm_sec=0,
            extra_env={"SIBLING_MARKER_1": str(m1), "SIBLING_MARKER_2": str(m2)},
        )
        kernel = FulcrumKernel(cfg)
        self.addCleanup(kernel.stop)
        kernel.start()

        # Part A: stop_instance on 1 parallel worker sub-task must NOT kill sibling task or pause Goal
        goal = kernel.goals.create(f"PLAN_TWO_PARALLEL {m1} {m2}")
        gid = goal["id"]
        self.assertTrue(
            _wait_until(
                lambda: (m1.parent / (m1.name + ".ready")).exists() and (m2.parent / (m2.name + ".ready")).exists(),
                timeout=8.0,
            ),
            "Both sibling workers should have started in parallel",
        )
        g_live = kernel.store.get_goal(gid)
        self.assertEqual(g_live["status"], "working")
        t1 = next(j for j in g_live["tasks"] if j["title"] == "Sibling 1")
        t2 = next(j for j in g_live["tasks"] if j["title"] == "Sibling 2")
        self.assertTrue(t1.get("instance_id"))
        self.assertTrue(t2.get("instance_id"))

        # Stop ONLY Sibling 1
        stopped = kernel.stop_instance(t1["instance_id"])
        self.assertEqual(stopped["status"], "stopped")

        # Goal must still be "working", Sibling 1 failed, Sibling 2 still running!
        g_mid = kernel.store.get_goal(gid)
        self.assertEqual(g_mid["status"], "working")
        self.assertEqual(next(j for j in g_mid["tasks"] if j["id"] == t1["id"])["status"], "failed")
        self.assertEqual(next(j for j in g_mid["tasks"] if j["id"] == t2["id"])["status"], "running")

        # Release Sibling 2 -> completes cleanly and planner finishes the Goal with both outcomes
        m2.write_text("go", encoding="utf-8")
        self.assertTrue(_wait_until(lambda: kernel.store.get_goal(gid)["status"] == "completed", timeout=8.0))
        g_done = kernel.store.get_goal(gid)
        self.assertIn("Sibling 1:failed", g_done["result"])
        self.assertIn("Sibling 2:done", g_done["result"])

        # Part B: GoalEngine.pause() must resolve pending waiting_gate decisions so no dangling cards remain
        m3 = self.root / "sib3.go"
        m4 = self.root / "sib4.go"
        cfg2 = self._make_config(
            max_concurrent_workers=3,
            default_agent="gemini",
            idle_warm_sec=0,
            extra_env={"SIBLING_MARKER_1": str(m3), "SIBLING_MARKER_2": str(m4)},
        )
        kernel2 = FulcrumKernel(cfg2)
        self.addCleanup(kernel2.stop)
        kernel2.start()

        goal2 = kernel2.goals.create(f"PLAN_TWO_PARALLEL {m3} {m4}")
        gid2 = goal2["id"]
        self.assertTrue(_wait_until(lambda: (m3.parent / (m3.name + ".ready")).exists(), timeout=8.0))
        j_gate = kernel2.store.get_goal(gid2)["tasks"][0]
        gate_item = kernel2.goals.create_task_gate(
            gid2,
            j_gate["id"],
            question="Confirm risky migration?",
            recommend="Approve",
            kind="authorization",
        )
        self.assertEqual(len(kernel2.store.list_decisions("pending")), 1)

        kernel2.goals.pause(gid2)
        self.assertEqual(kernel2.store.get_goal(gid2)["status"], "interrupted")
        self.assertEqual(kernel2.store.list_decisions("pending"), [])
        resolved_gate = kernel2.store.get_decision(gate_item.decision_id)
        self.assertEqual(resolved_gate.status, "rejected")
        m3.write_text("go", encoding="utf-8")
        m4.write_text("go", encoding="utf-8")

    # 6. Important #6: Zero static workers + zero profiles POST /api/dispatch uses default_agent & planner gets CHARTER
    def test_zero_static_workers_and_zero_profiles_api_dispatch_and_planner_charter(self):
        capture_file = self.root / "planner_system_prompt.txt"
        cfg = self._make_config(
            max_concurrent_workers=2,
            default_agent="gemini",
            idle_warm_sec=0,
            workers=[],
            profiles={},
            extra_env={"CAPTURE_SYSTEM_PROMPT": str(capture_file)},
            web_token="zero-worker-token",
        )
        self.assertEqual(cfg.workers, [])
        self.assertEqual(cfg.profiles, {})

        kernel = FulcrumKernel(cfg)
        web = WebCockpitAdapter(kernel, cfg.web_adapter)
        kernel.register_adapter(web)
        kernel.start()
        self.addCleanup(kernel.stop)

        def post(path: str, payload: dict):
            req = urllib.request.Request(
                f"http://127.0.0.1:{web.bound_port}{path}",
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json", "Authorization": "Bearer zero-worker-token"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))

        # POST /api/dispatch with ONLY title + prompt (no agent/profile/model/worktree) -> must succeed via default_agent!
        status, res = post("/api/dispatch", {"title": "Minimal Dispatch", "prompt": "hello default agent", "callback_chief": False})
        self.assertEqual(status, 200)
        self.assertTrue(res["ok"], f"Expected ok=True, got: {res}")
        self.assertEqual(res["agent_id"], "gemini")
        iid = res["instance_id"]
        self.assertTrue(_wait_until(lambda: kernel.store.get_session_by_instance(iid).status == "done", timeout=6.0))

        # Goal planner under zero static workers + zero profiles must receive full CHARTER, NOT SOLO_CHARTER
        goal = kernel.goals.create("PLAN_CHARTER_CHECK inspect charter")
        gid = goal["id"]
        self.assertTrue(_wait_until(lambda: kernel.store.get_goal(gid)["status"] == "completed", timeout=6.0))
        self.assertTrue(capture_file.is_file())
        planner_sys = capture_file.read_text(encoding="utf-8")
        self.assertIn('"action":"dispatch"', planner_sys)
        self.assertNotIn("You are the sole executor", planner_sys)

    # 7. Important #8: Codex/Gemini string error does not crash + Gemini truncated JSONL marks is_error=True
    def test_codex_and_gemini_string_error_and_gemini_truncated_jsonl(self):
        codex = CodexAdapter()
        for etype in ("error", "turn.failed"):
            evs = codex.parse_stream_line(json.dumps({"type": etype, "error": "rate limit"}))
            self.assertEqual(len(evs), 1)
            self.assertEqual(evs[0].kind, "error")
            self.assertIn("rate limit", evs[0].summary)

        # CodexAdapter.probe() with string error field must not crash with AttributeError
        bad_codex = self.bin_dir / "bad-codex"
        bad_codex.write_text('#!/usr/bin/env python3\nimport json\nprint(json.dumps({"type": "error", "error": "rate limit"}))\n', encoding="utf-8")
        bad_codex.chmod(stat.S_IRWXU)
        pr = codex.probe(str(bad_codex))
        self.assertFalse(pr.ok)
        self.assertIn("rate limit", pr.detail)

        gemini = GeminiCliAdapter()
        g_evs = gemini.parse_stream_line(json.dumps({"type": "error", "error": "rate limit"}))
        self.assertEqual(len(g_evs), 1)
        self.assertEqual(g_evs[0].kind, "error")
        self.assertIn("rate limit", g_evs[0].summary)

        # Single-object Gemini JSON with dict error must also extract message cleanly
        g_dict_err = gemini.parse_stream_line(json.dumps({"response": "", "error": {"message": "quota exceeded"}}))
        self.assertEqual(g_dict_err[0].kind, "error")
        self.assertIn("quota exceeded", g_dict_err[0].summary)

        # Truncated Gemini JSONL stream (no result event) must be marked is_error=True
        trunc_lines = [
            json.dumps({"type": "init", "session_id": "gem-trunc-1"}),
            json.dumps({"type": "message", "role": "assistant", "content": "partial output"}),
        ]
        trunc_events = [ev for line in trunc_lines for ev in gemini.parse_stream_line(line)]
        outcome = gemini.extract_result(trunc_events)
        self.assertTrue(outcome.is_error)
        self.assertFalse(outcome.turn_completed)
        self.assertIn("result", outcome.error_detail.lower())

    # 8. Important #7 + Nits #1-#4: Claude handle rekey, CompositeRuntime seat_id lookup, worktree enum, config validation, streaming L3
    def test_claude_rekey_composite_seat_lookup_worktree_config_and_streaming_l3(self):
        cfg = self._make_config(max_concurrent_workers=2, idle_warm_sec=60)
        reg = create_default_registry()
        reg.register(StreamingNoHookAdapter())
        runtime = CompositeRuntime(cfg, GatewayManager(cfg), registry=reg)
        self.addCleanup(runtime.shutdown)

        # A. ClaudeCodeRuntime re-keys _handles on conversational instance_id rotation (no key leak)
        seat = cfg.chief
        s1 = SessionRecord(
            task_id="conv-1", seat_id=seat.id, seat_name=seat.name, session_id="sid-rekey-1",
            title="Conv", conversational=True, instance_id="inst-old",
        )
        done1 = threading.Event()
        runtime.claude.submit(
            seat=seat, session=s1, prompt="turn 1", system_prompt="sys", work_dir=str(self.ws),
            on_event=lambda e: None, on_complete=lambda rec, txt, err: done1.set(),
        )
        self.assertTrue(done1.wait(timeout=5.0))
        self.assertIn("inst-old", runtime.claude._handles)

        s2 = SessionRecord(
            task_id="conv-1", seat_id=seat.id, seat_name=seat.name, session_id="sid-rekey-1",
            title="Conv", conversational=True, instance_id="inst-new", initialized=True,
        )
        done2 = threading.Event()
        mode = runtime.claude.submit(
            seat=seat, session=s2, prompt="turn 2", system_prompt="sys", work_dir=str(self.ws),
            on_event=lambda e: None, on_complete=lambda rec, txt, err: done2.set(),
        )
        self.assertEqual(mode, "warm_wakeup")
        self.assertTrue(done2.wait(timeout=5.0))
        self.assertNotIn("inst-old", runtime.claude._handles)
        self.assertIn("inst-new", runtime.claude._handles)
        runtime.claude.stop_seat("inst-new")
        self.assertEqual(runtime.claude._handles, {})

        # B. CompositeRuntime supports is_seat_busy / stop_seat by seat_id for 3rd-party CLI
        hold_m = self.root / "comp_hold.go"
        gem_seat = AgentSeatConfig(id="G1", name="Gemini Worker", role="Work", runtime_provider="gemini")
        gem_sess = SessionRecord(task_id="t-gem-1", seat_id="G1", seat_name="Gemini Worker", session_id="", title="Gem", instance_id="wrk_gem_slot1")
        runtime.submit(
            seat=gem_seat, session=gem_sess, prompt=f"HOLD_FILE:{hold_m} hold", system_prompt="",
            work_dir=str(self.ws), on_event=lambda e: None, on_complete=lambda r, t, e: None,
        )
        self.assertTrue(_wait_until(lambda: (hold_m.parent / (hold_m.name + ".ready")).exists(), timeout=5.0))
        self.assertTrue(runtime.is_seat_busy("G1"))
        self.assertTrue(runtime.stop_seat("G1"))
        self.assertFalse(runtime.is_seat_busy("G1"))

        # C. Streaming L3 interception for supports_stream_stdin=True & supports_pretool_hook=False adapter
        l3_done = threading.Event()
        l3_outcome = {}
        inst_l3 = runtime.pool.spawn(
            agent_id="stream-no-hook",
            prompt="run bad bash",
            on_complete=lambda inst, out: (l3_outcome.update(out=out), l3_done.set()),
        )
        self.assertTrue(l3_done.wait(timeout=5.0))
        self.assertTrue(l3_outcome["out"].is_error)
        self.assertIn("L3 Guardrail Blocked", l3_outcome["out"].text)
        self.assertEqual(inst_l3.status, "failed")

        # D. Worktree strategy normalization & existing_path validation
        self.assertEqual(normalize_worktree_strategy("new", has_repo=True), "new_child")
        self.assertEqual(normalize_worktree_strategy("existing_path", has_repo=False), "existing_path")
        with self.assertRaises(ValueError):
            normalize_worktree_strategy("bogus_strategy", has_repo=True)

        # E. Config validation: unknown agent in profile rejected & execution.default_agent syncs runtime.provider
        kernel = FulcrumKernel(cfg)
        self.addCleanup(kernel.stop)
        kernel.start()
        with self.assertRaises(ValueError):
            kernel.update_settings(profiles={"bad": {"agent": "nonexistent-cli"}})
        with self.assertRaises(ValueError):
            prepare_changes(cfg, {"profiles.bad.agent": "nonexistent-cli"})

        kernel.update_settings(execution={"default_agent": "codex"})
        self.assertEqual(kernel.config.execution.default_agent, "codex")
        self.assertEqual(kernel.config.runtime["provider"], "codex")

        # Verify existing_path runs directly in target directory without creating a git worktree
        existing_dir = self.root / "existing-checkout"
        existing_dir.mkdir()
        d_ex = kernel.dispatch_worker_task(
            agent="gemini",
            title="Existing Dir Test",
            prompt="check cwd",
            worktree="existing_path",
            repo=str(existing_dir),
            callback_chief=False,
        )
        self.assertTrue(d_ex["ok"])
        ex_iid = d_ex["instance_id"]
        self.assertTrue(_wait_until(lambda: kernel.store.get_session_by_instance(ex_iid).status == "done", timeout=6.0))
        ex_sess = kernel.store.get_session_by_instance(ex_iid)
        self.assertEqual(ex_sess.worktrees, {})
        self.assertIn(os.path.realpath(str(existing_dir)), ex_sess.last_result_preview)


if __name__ == "__main__":
    unittest.main()

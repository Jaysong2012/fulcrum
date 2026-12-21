"""Unit tests for dynamic WorkerPool lifecycle, budget control, idle protection, and config schema migration."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from fulcrum.config import AgentSeatConfig, load_config, persist_config, write_json_secure
from fulcrum.core.cli_adapters import (
    AgentCapabilities,
    AgentCliAdapter,
    LaunchPlan,
    LaunchSpec,
    ProbeResult,
    TurnOutcome,
    create_default_registry,
)
from fulcrum.core.gateway import GatewayManager
from fulcrum.core.runtime import CompositeRuntime, WorkerCapacityError, WorkerPool
from fulcrum.core.types import SessionRecord, StreamEvent

PERSISTENT_CLAUDE_MOCK = """#!/usr/bin/env python3
import json, os, sys, time

args = sys.argv[1:]
pid = os.getpid()
turn = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    content = str((msg.get("message") or {}).get("content") or "")
    turn += 1
    if "SLOW:" in content:
        time.sleep(0.35)
    print(json.dumps({
        "type": "assistant",
        "message": {"id": f"m_{turn}", "content": [{"type": "text", "text": f"pid={pid} turn={turn} echo={content}"}]},
    }), flush=True)
    print(json.dumps({
        "type": "result",
        "is_error": False,
        "session_id": "claude-sess-1",
        "result": f"pid={pid} turn={turn} echo={content}",
    }), flush=True)
"""

SINGLE_TURN_GEMINI_MOCK = """#!/usr/bin/env python3
import json, os, sys, time

args = sys.argv[1:]
prompt = args[args.index("-p") + 1] if "-p" in args else ""
resumed = args[args.index("--resume") + 1] if "--resume" in args else ""
model = args[args.index("-m") + 1] if "-m" in args else ""

if "SLEEP:" in prompt:
    time.sleep(0.4)

sid = resumed or f"gem-sess-{os.getpid()}"
print(json.dumps({"type": "init", "session_id": sid, "model": model}), flush=True)
print(json.dumps({"type": "message", "role": "assistant", "content": f"model={model} resumed={resumed} prompt={prompt}"}), flush=True)
print(json.dumps({"type": "result", "status": "success", "session_id": sid}), flush=True)
"""

CUSTOM_MOCK_BIN = """#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
prompt = args[args.index("--prompt") + 1] if "--prompt" in args else ""
print(json.dumps({"reply": f"custom-ok:{prompt}"}), flush=True)
"""


class ThirdPartyMockAdapter(AgentCliAdapter):
    id = "mock-third"
    default_bin = "mock-third"
    gateway_protocols = ()
    capabilities = AgentCapabilities(
        supports_stream_stdin=False,
        supports_resume=False,
        supports_pretool_hook=False,
        supports_model_override=True,
        supports_effort=False,
    )

    def probe(self, binary: str = "", env=None, *, timeout: float = 30.0) -> ProbeResult:
        return ProbeResult(agent_id=self.id, ok=True, binary=binary or self.default_bin, detail="ok")

    def build_launch(self, spec: LaunchSpec, gw=None) -> LaunchPlan:
        return LaunchPlan(
            cmd=[spec.binary or self.default_bin, "--prompt", spec.prompt],
            env=self.build_native_env(spec.extra_env),
            cwd=spec.cwd or spec.work_dir,
            stdin_mode="devnull",
        )

    def parse_stream_line(self, line: str, *, seat_id: str = "", seat_name: str = "", task_id: str = ""):
        stripped = (line or "").strip()
        if not stripped.startswith("{"):
            return []
        data = json.loads(stripped)
        return [StreamEvent(seat_id=seat_id, seat_name=seat_name, task_id=task_id, kind="done", summary=data["reply"], detail=data)]

    def extract_result(self, events) -> TurnOutcome:
        replies = [str((e.detail or {}).get("reply") or e.summary) for e in events if e.kind == "done"]
        return TurnOutcome(text="\n".join(replies), is_error=not replies, turn_completed=bool(replies))


class DummyToolPermissions:
    def __init__(self) -> None:
        self.expired = []

    def expire(self, decision_id: str) -> None:
        self.expired.append(decision_id)


class TestConfigMigrationAndWorkerPool(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.ws = self.root / "workspace"
        self.ws.mkdir()
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()

        self.claude_bin = self.bin_dir / "claude"
        self.claude_bin.write_text(PERSISTENT_CLAUDE_MOCK, encoding="utf-8")
        self.claude_bin.chmod(stat.S_IRWXU)

        self.gemini_bin = self.bin_dir / "gemini"
        self.gemini_bin.write_text(SINGLE_TURN_GEMINI_MOCK, encoding="utf-8")
        self.gemini_bin.chmod(stat.S_IRWXU)

        self.third_bin = self.bin_dir / "mock-third"
        self.third_bin.write_text(CUSTOM_MOCK_BIN, encoding="utf-8")
        self.third_bin.chmod(stat.S_IRWXU)

    def _make_config(self, payload: dict):
        cfg_path = self.root / "config.json"
        base = {
            "data_dir": str(self.root / "data"),
            "workspace_root": str(self.ws),
            "runtime": {
                "provider": "claude-code",
                "claude_bin": str(self.claude_bin),
                "idle_warm_sec": 60,
                "native_cli": ["claude-code"],
            },
            "agents": {
                "claude": {"bin": str(self.claude_bin), "enabled": True, "gateway_protocols": ["messages"]},
                "gemini": {"bin": str(self.gemini_bin), "enabled": True, "default_model": "gemini-2.5-pro", "gateway_protocols": []},
                "mock-third": {"bin": str(self.third_bin), "enabled": True, "gateway_protocols": []},
            },
            "execution": {
                "max_concurrent_workers": 2,
                "default_agent": "gemini",
                "idle_warm_sec": 60,
                "auto_release": True,
            },
            "profiles": {
                "reviewer": {
                    "agent": "gemini",
                    "model": "gemini-2.5-flash",
                    "effort": "medium",
                    "permission_mode": "read_only",
                    "system_prompt": "Strict code reviewer",
                }
            },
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
        }
        base.update(payload)
        write_json_secure(str(cfg_path), base)
        return load_config(str(cfg_path)), cfg_path

    def test_legacy_fleet_workers_migration_and_env_placeholder_0600_persistence(self):
        cfg_path = self.root / "legacy_config.json"
        legacy_raw = {
            "data_dir": str(self.root / "legacy_data"),
            "workspace_root": str(self.ws),
            "runtime": {
                "provider": "codex",
                "claude_bin": str(self.claude_bin),
                "codex_bin": "/usr/local/bin/codex",
                "idle_warm_sec": 180,
            },
            "fleet": {
                "chief": {"id": "chief", "name": "Chief", "role": "Coordinator"},
                "workers": [
                    {
                        "id": "A",
                        "name": "Reviewer A",
                        "role": "Review code",
                        "runtime_provider": "codex",
                        "permission_mode": "read_only",
                        "system_prompt": "Keep ${UNEXPANDED_VAR} literal",
                    },
                    {"id": "B", "name": "Builder B", "role": "Build", "runtime_provider": "claude-code"},
                    {"id": "C", "name": "Tester C", "role": "Test"},
                    {"id": "D", "name": "Ops D", "role": "Ops"},
                ],
            },
            "gateways": {
                "pool": [
                    {
                        "id": "primary",
                        "label": "Primary",
                        "model": "claude-sonnet-4-5",
                        "base_url": "https://gw.example",
                        "api_key": "${FULCRUM_TEST_SECRET_KEY}",
                        "protocols": ["messages", "responses"],
                    }
                ]
            },
        }
        write_json_secure(str(cfg_path), legacy_raw)
        with patch.dict(os.environ, {"FULCRUM_TEST_SECRET_KEY": "sk-live-expanded-value", "UNEXPANDED_VAR": "SHOULD_NOT_EXPAND"}):
            cfg = load_config(str(cfg_path))
            self.assertEqual(cfg.execution.max_concurrent_workers, 4)
            self.assertEqual(cfg.execution.default_agent, "codex")
            self.assertEqual(cfg.execution.idle_warm_sec, 180)
            self.assertTrue(cfg.execution.auto_release)

            self.assertEqual(cfg.agents["claude"].bin, str(self.claude_bin))
            self.assertEqual(cfg.agents["claude"].gateway_protocols, ["messages"])
            self.assertEqual(cfg.agents["codex"].bin, "/usr/local/bin/codex")
            self.assertEqual(cfg.agents["codex"].gateway_protocols, ["responses"])
            self.assertIn("gemini", cfg.agents)

            self.assertEqual(set(cfg.profiles.keys()), {"A", "B", "C", "D"})
            self.assertEqual(cfg.profiles["A"].agent, "codex")
            self.assertEqual(cfg.profiles["A"].permission_mode, "read_only")
            self.assertEqual(cfg.profiles["A"].system_prompt, "Keep ${UNEXPANDED_VAR} literal")
            self.assertEqual(cfg.profiles["B"].agent, "claude")
            self.assertEqual(cfg.profiles["C"].agent, "")

            # Persist config and confirm ${ENV_VAR} placeholder & 0600 mode are strictly preserved
            persist_config(cfg)
            self.assertEqual(os.stat(cfg_path).st_mode & 0o777, 0o600)
            saved_text = cfg_path.read_text(encoding="utf-8")
            self.assertIn("${FULCRUM_TEST_SECRET_KEY}", saved_text)
            self.assertNotIn("sk-live-expanded-value", saved_text)
            self.assertIn("${UNEXPANDED_VAR}", saved_text)

    def test_single_turn_spawn_read_send_resume_and_profile_override(self):
        cfg, _ = self._make_config({})
        pool = WorkerPool(cfg, GatewayManager(cfg), create_default_registry())
        self.addCleanup(pool.shutdown)

        inst = pool.spawn(profile_id="reviewer", prompt="inspect module")
        self.assertEqual(inst.agent_id, "gemini")
        self.assertEqual(inst.model, "gemini-2.5-flash")
        self.assertEqual(inst.effort, "medium")
        self.assertEqual(inst.permission_mode, "read_only")
        pool.wait(inst.instance_id, timeout=5)

        snap1 = pool.read(inst.instance_id)
        self.assertEqual(snap1["status"], "done")
        self.assertEqual(snap1["turn_count"], 1)
        self.assertIn("model=gemini-2.5-flash", snap1["last_result"])
        self.assertIn("Strict code reviewer", snap1["last_result"])
        first_sid = snap1["instance"]["session_id"]
        self.assertTrue(first_sid.startswith("gem-sess-"))
        offset1 = snap1["next_offset"]
        self.assertGreater(offset1, 0)

        # Follow-up send must resume using the recorded session_id and produce incremental events
        mode = pool.send(inst.instance_id, "second check")
        self.assertEqual(mode, "resume")
        pool.wait(inst.instance_id, timeout=5)

        snap2 = pool.read(inst.instance_id, since=offset1)
        self.assertEqual(snap2["turn_count"], 2)
        self.assertIn(f"resumed={first_sid}", snap2["last_result"])
        self.assertGreater(len(snap2["events"]), 0)

        self.assertTrue(pool.release(inst.instance_id))
        self.assertEqual(pool.get_instance(inst.instance_id).status, "released")
        self.assertEqual(pool.list_instances(include_released=False), [])
        self.assertEqual(len(pool.list_instances(include_released=True)), 1)

    def test_persistent_stream_stdin_warm_wakeup_live_inject_and_stop(self):
        cfg, _ = self._make_config({})
        pool = WorkerPool(cfg, GatewayManager(cfg), create_default_registry())
        self.addCleanup(pool.shutdown)

        inst = pool.spawn(agent_id="claude", prompt="hello 1", keep_open=True)
        pool.wait(inst.instance_id, timeout=5)
        self.assertEqual(inst.status, "warm_standby")
        self.assertEqual(inst.turn_count, 1)
        first_pid = inst.last_result.split()[0]

        # Warm wakeup reuses exact same persistent process PID
        mode_warm = pool.send(inst.instance_id, "SLOW:hello 2")
        self.assertEqual(mode_warm, "warm_wakeup")
        # While turn 2 is executing, inject a live follow-up into stdin
        mode_live = pool.send(inst.instance_id, "hello 3")
        self.assertEqual(mode_live, "live_inject")
        pool.wait(inst.instance_id, timeout=5)
        self.assertEqual(inst.status, "warm_standby")
        self.assertIn(first_pid, inst.last_result)
        self.assertIn("hello 3", inst.last_result)

        self.assertTrue(pool.stop(inst.instance_id))
        self.assertEqual(inst.status, "stopped")
        with self.assertRaises(ValueError):
            pool.send(inst.instance_id, "after stop")

    def test_concurrency_budget_and_idle_reap_protection(self):
        cfg, _ = self._make_config({})
        perms = DummyToolPermissions()
        pool = WorkerPool(cfg, GatewayManager(cfg), create_default_registry(), tool_permissions=perms, max_concurrent_workers=2, idle_warm_sec=30)
        self.addCleanup(pool.shutdown)

        # Spawn 2 keep_open idle workers -> fills max_concurrent_workers=2
        w1 = pool.spawn(agent_id="gemini", prompt="", keep_open=True)
        w2 = pool.spawn(agent_id="gemini", prompt="", keep_open=True)
        self.assertEqual(pool.active_count(), 2)

        # 3rd spawn must fail with WorkerCapacityError because both slots are keep_open protected
        with self.assertRaises(WorkerCapacityError):
            pool.spawn(agent_id="gemini", prompt="blocked")

        # Mark w1 keep_open=False and add pending permission -> STILL protected from reap_idle & eviction!
        pool.keep_open(w1.instance_id, False)
        pool.add_pending_permission(w1.instance_id, "req-1", "dec-1")
        self.assertTrue(pool.has_pending_permissions(w1.instance_id))

        future_ts = time.time() + 1000.0
        # Neither w1 (pending permission) nor w2 (keep_open) may be reaped
        self.assertEqual(pool.reap_idle(now=future_ts), [])
        self.assertEqual(pool.active_count(), 2)

        # Stopping w1 expires its pending permission cleanly via tool_permissions.expire()
        pool.stop(w1.instance_id)
        self.assertEqual(perms.expired, ["dec-1"])
        self.assertEqual(pool.active_count(), 1)

        # Spawn a non-keep_open idle worker w3, then verify reap_idle reclaims it once idle threshold passes
        w3 = pool.spawn(agent_id="gemini", prompt="", keep_open=False)
        self.assertEqual(pool.active_count(), 2)
        reaped = pool.reap_idle(now=future_ts)
        self.assertEqual(reaped, [w3.instance_id])
        self.assertEqual(pool.get_instance(w3.instance_id).status, "released")
        self.assertEqual(pool.active_count(), 1)

        # Capacity now allows spawning a fresh worker
        w4 = pool.spawn(agent_id="gemini", prompt="runs now")
        pool.wait(w4.instance_id, timeout=5)
        self.assertEqual(w4.status, "done")
        self.assertIn("prompt=runs now", w4.last_result)

    def test_third_party_mock_adapter_runs_via_composite_runtime_without_core_changes(self):
        cfg, _ = self._make_config({})
        reg = create_default_registry()
        reg.register(ThirdPartyMockAdapter())
        runtime = CompositeRuntime(cfg, GatewayManager(cfg), registry=reg)
        self.addCleanup(runtime.shutdown)

        seat = AgentSeatConfig(id="X", name="Custom Worker", role="Echo", runtime_provider="mock-third")
        session = SessionRecord(task_id="t-custom-1", seat_id="X", seat_name="Custom Worker", session_id="", title="Custom")
        done_ev = threading.Event()
        captured = {}

        def on_complete(rec, text, is_err):
            captured["rec"] = rec
            captured["text"] = text
            captured["is_err"] = is_err
            done_ev.set()

        events = []
        mode = runtime.submit(
            seat=seat,
            session=session,
            prompt="hello-plugin",
            system_prompt="",
            work_dir=str(self.ws),
            on_event=events.append,
            on_complete=on_complete,
        )
        self.assertEqual(mode, "spawn")
        self.assertTrue(done_ev.wait(timeout=5))
        self.assertFalse(captured["is_err"])
        self.assertEqual(captured["text"], "custom-ok:hello-plugin")
        self.assertEqual(session.turn_count, 1)
        self.assertTrue(any(e.kind == "done" for e in events))


if __name__ == "__main__":
    unittest.main()

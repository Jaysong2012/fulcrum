"""Fresh installs use the service user's working CLI settings, including for real child processes."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from fulcrum.config import init_config_file, load_config, run_preflight_checks
from fulcrum.core.guardrails import collect_protected_paths, collect_runtime_secrets
from fulcrum.core.orchestrator import FulcrumKernel

CLI = '''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
name = Path(sys.argv[0]).name
args = sys.argv[1:]
probe = "--ephemeral" in args or "--no-session-persistence" in args
settings = json.loads(Path(args[args.index("--settings")+1]).read_text()) if "--settings" in args else {}
record = dict(name=name, args=args, cwd=os.getcwd(), probe=probe, settings=settings,
              anthropic=os.getenv("ANTHROPIC_BASE_URL"), openai=os.getenv("OPENAI_BASE_URL"),
              other_key=os.getenv("OPENAI_API_KEY" if name=="claude" else "ANTHROPIC_API_KEY"))
with open(os.environ["TEST_LOG"], "a") as log:
    print(json.dumps(record), file=log)
def emit(**event):
    print(json.dumps(event), flush=True)
if name not in os.environ["TEST_READY"].split(","):
    emit(type="result", is_error=True, result="login required")
    sys.exit(0)
reply = "FULCRUM_OK" if probe else "native chat reply"
if name == "claude":
    if not probe: sys.stdin.readline()
    emit(type="result", is_error=False, result=reply)
else:
    if not probe: sys.stdin.read()
    emit(type="thread.started", thread_id="fixture-thread")
    emit(type="item.completed", item={"type":"agent_message", "text":reply})
    emit(type="turn.completed")
'''


class NativeCliTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "config.json"
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        for name in ("codex", "claude"):
            script = bin_dir / name
            script.write_text(CLI)
            script.chmod(0o700)
        env = patch.dict(os.environ, dict(HOME=temp.name, PATH=str(bin_dir) + os.pathsep + os.environ["PATH"],
            TEST_READY="claude,codex", TEST_LOG=str(self.root / "calls"), ANTHROPIC_BASE_URL="https://cc.example",
            OPENAI_BASE_URL="https://codex.example", ANTHROPIC_API_KEY="fixture-local-claude",
            OPENAI_API_KEY="fixture-local-codex"), clear=True)
        env.start()
        self.addCleanup(env.stop)

    def calls(self):
        return [json.loads(line) for line in (self.root / "calls").read_text().splitlines()]

    def test_detect_both_then_run_each_without_provider_or_model_overrides(self):
        init_config_file(str(self.path))
        cfg = load_config(str(self.path))
        self.assertEqual(cfg.native_providers, ["claude-code", "codex"])
        self.assertEqual(cfg.runtime["provider"], "claude-code")
        self.assertEqual(len(cfg.workers), 3)
        self.assertNotIn("fixture-local-", self.path.read_text())
        self.assertEqual(len(self.calls()), 2)
        kernel = FulcrumKernel(cfg)
        try:
            self.assertTrue(kernel.preflight()["ready"])
            self.assertEqual(len(self.calls()), 2)
            self.assertIn(str(self.root / ".codex" / "auth.json"), collect_protected_paths(cfg))
            self.assertIn("fixture-local-claude", collect_runtime_secrets(cfg))
            workers = [seat.to_dict() for seat in cfg.workers]
            workers[1]["runtime_provider"] = "codex"
            kernel.update_settings(workers=workers)
            for worker in cfg.workers[:2]:
                res = kernel.submit_to_seat(seat_id=worker.id, prompt="hello")
                end = time.monotonic() + 5
                while not kernel.seat_available(worker.id) and time.monotonic() < end:
                    time.sleep(.02)
                self.assertEqual(kernel.store.get_session(res["task_id"]).last_result_preview, "native chat reply")
            actual = [call for call in self.calls() if not call["probe"]]
            self.assertEqual([call["name"] for call in actual], ["claude", "codex"])
            for call in actual:
                self.assertIsNone(call["other_key"])
                self.assertNotIn("--model", call["args"])
                self.assertNotIn("-m", call["args"])
            self.assertEqual(actual[0]["anthropic"], "https://cc.example")
            self.assertIn("hooks", actual[0]["settings"])
            self.assertNotIn("env", actual[0]["settings"])
            self.assertNotIn("model", actual[0]["settings"])
            self.assertEqual(actual[1]["openai"], "https://codex.example")
            self.assertNotIn("-c", actual[1]["args"])
            self.assertEqual(kernel.gateway.status_dict()["routes"]["codex"]["mode"], "native")
            kernel.quick_setup("https://managed.example/v1", "fixture-managed", "chosen", ["responses"])
            self.assertEqual(load_config(str(self.path)).native_providers, [])
            self.assertEqual(kernel.config.runtime["provider"], "codex")
            self.assertFalse(kernel.config.can_detect_native)
        finally:
            kernel.stop()

    def test_unsuccessful_model_reply_falls_back_and_login_can_be_rechecked(self):
        os.environ["TEST_READY"] = ""
        init_config_file(str(self.path))
        kernel = FulcrumKernel(load_config(str(self.path)))
        try:
            self.assertFalse(kernel.preflight()["ready"])
            self.assertIn("llm_gateway", kernel.preflight()["missing"])
            os.environ["TEST_READY"] = "codex"
            result = kernel.config_service.detect_native()
            self.assertTrue(result["ready"])
            self.assertEqual(result["settings"]["runtime_provider"], "codex")
            self.assertEqual(kernel.config.native_providers, ["codex"])
            self.assertEqual(load_config(str(self.path)).native_providers, ["codex"])
        finally:
            kernel.stop()

    def test_missing_clients_and_existing_unconfigured_installation(self):
        with patch("fulcrum.core.native_cli.detect_cli_binary", return_value=None):
            init_config_file(str(self.path))
        self.assertFalse((self.root / "calls").exists())
        self.assertFalse(run_preflight_checks(load_config(str(self.path)))["ready"])

        raw = json.loads(self.path.read_text())
        del raw["runtime"]["native_cli"]
        raw["gateways"]["pool"][0]["api_key"] = "${ANTHROPIC_API_KEY}"
        raw["fleet"]["chief"]["name"] = "我的助理"
        self.path.write_text(json.dumps(raw))
        os.environ["ANTHROPIC_API_KEY"] = ""
        kernel = FulcrumKernel(load_config(str(self.path)))
        try:
            self.assertTrue(kernel.config.can_detect_native)
            self.assertTrue(kernel.config_service.detect_native()["ready"])
            os.environ["ANTHROPIC_API_KEY"] = "fixture-new-login"
            saved = load_config(str(self.path))
            self.assertEqual(saved.chief.name, "我的助理")
            self.assertEqual(saved.native_providers, ["claude-code", "codex"])
            self.assertEqual(saved.gateway_pool[0].api_key, "")
        finally:
            kernel.stop()

    def test_first_run_preserves_config_written_during_probe(self):
        def configure_elsewhere(runtime):
            self.path.write_text(json.dumps({"node_name": "already configured"}))
            return {}
        with patch("fulcrum.core.native_cli.discover_native_clis", side_effect=configure_elsewhere):
            init_config_file(str(self.path))
        self.assertEqual(json.loads(self.path.read_text()), {"node_name": "already configured"})

    @unittest.skipIf(sys.platform.startswith("linux") and os.geteuid() == 0, "bootstrap changes the Linux root identity")
    def test_default_bootstrap_uses_working_codex_without_installing_or_prompting_for_model(self):
        os.environ["TEST_READY"] = "codex"
        script = Path(__file__).resolve().parents[1] / "scripts/bootstrap.sh"
        out = subprocess.run(["bash", str(script), "--config", str(self.path), "--non-interactive"],
                             capture_output=True, text=True, timeout=20)
        self.assertEqual(out.returncode, 0, out.stderr)
        cfg = load_config(str(self.path))
        self.assertEqual(cfg.runtime["provider"], "codex")
        self.assertEqual(cfg.native_providers, ["codex"])
        self.assertTrue(run_preflight_checks(cfg)["ready"])
        self.assertEqual(len(self.calls()), 2)

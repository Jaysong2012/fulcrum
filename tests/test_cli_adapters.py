"""Unit tests for pluggable AgentCliAdapter SPI, AgentCliRegistry, and Claude/Codex/Gemini/Custom adapters."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch

from fulcrum.config import load_config, write_json_secure
from fulcrum.core.cli_adapters import (
    PROBE_REPLY,
    AgentCapabilities,
    AgentCliAdapter,
    AgentCliRegistry,
    ClaudeCodeAdapter,
    CodexAdapter,
    GeminiCliAdapter,
    LaunchPlan,
    LaunchSpec,
    ProbeResult,
    TurnOutcome,
    create_default_registry,
    run_probe_subprocess,
)
from fulcrum.core.gateway import GatewayManager
from fulcrum.core.native_cli import discover_agent_clis
from fulcrum.core.types import StreamEvent

MOCK_CLIS = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

name = Path(sys.argv[0]).name
args = sys.argv[1:]
mode = os.environ.get("MOCK_MODE", "ok")

if mode == "fail":
    if name == "claude":
        print(json.dumps({"type": "result", "is_error": True, "result": "login required"}), flush=True)
    elif name == "codex":
        print(json.dumps({"type": "turn.failed", "error": {"message": "auth expired"}}), flush=True)
    elif name == "gemini":
        print(json.dumps({"error": "gemini auth failed"}), flush=True)
    else:
        print("ERROR: failed", flush=True)
        sys.exit(1)
    sys.exit(0)

if name == "claude":
    print(json.dumps({"type": "result", "is_error": False, "result": "FULCRUM_OK"}), flush=True)
elif name == "codex":
    print(json.dumps({"type": "thread.started", "thread_id": "thr-1"}), flush=True)
    print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": "FULCRUM_OK"}}), flush=True)
    print(json.dumps({"type": "turn.completed"}), flush=True)
elif name == "gemini":
    if mode == "jsonl":
        print(json.dumps({"type": "init", "session_id": "gem-s1"}), flush=True)
        print(json.dumps({"type": "message", "role": "assistant", "content": "FULCRUM_OK"}), flush=True)
        print(json.dumps({"type": "result", "status": "success"}), flush=True)
    else:
        print(json.dumps({"session_id": "gem-s1", "response": "FULCRUM_OK"}), flush=True)
else:
    print(json.dumps({"ok": True, "reply": "FULCRUM_OK", "args": args}), flush=True)
"""


class CustomEchoAdapter(AgentCliAdapter):
    """Minimal 3rd-party adapter verifying zero-core-change extensibility."""

    id = "echo-cli"
    aliases = ("echo",)
    default_bin = "echo-cli"
    gateway_protocols = ()
    capabilities = AgentCapabilities(
        supports_stream_stdin=False,
        supports_resume=False,
        supports_pretool_hook=False,
        supports_model_override=True,
        supports_effort=False,
    )
    excluded_env_keys = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY")

    def probe(self, binary: str = "", env=None, *, timeout: float = 30.0) -> ProbeResult:
        resolved = self.resolve_binary(binary)
        if not resolved:
            return ProbeResult(agent_id=self.id, ok=False, detail="binary missing")
        rc, out, ms, err = run_probe_subprocess([resolved, "--probe"], env=self.build_native_env(env), timeout=timeout)
        if err or rc != 0:
            return ProbeResult(agent_id=self.id, ok=False, binary=resolved, detail=err or f"exit {rc}", latency_ms=ms)
        data = json.loads(out.decode("utf-8"))
        ok = PROBE_REPLY in str(data.get("reply") or "")
        return ProbeResult(agent_id=self.id, ok=ok, binary=resolved, detail="ok" if ok else "bad reply", latency_ms=ms)

    def build_launch(self, spec: LaunchSpec, gw=None) -> LaunchPlan:
        binary = self.resolve_binary(spec.binary) or spec.binary or self.default_bin
        cmd = [binary, "--prompt", spec.prompt]
        if spec.model:
            cmd.extend(["--model", spec.model])
        return LaunchPlan(
            cmd=cmd,
            env=self.build_native_env(spec.extra_env),
            cwd=spec.cwd or spec.work_dir,
            stdin_mode="devnull",
            model=spec.model,
        )

    def parse_stream_line(self, line: str, *, seat_id: str = "", seat_name: str = "", task_id: str = ""):
        stripped = (line or "").strip()
        if not stripped.startswith("{"):
            return []
        obj = json.loads(stripped)
        reply = str(obj.get("reply") or "")
        return [
            StreamEvent(seat_id=seat_id, seat_name=seat_name, task_id=task_id, kind="done", summary=reply, detail={"text": reply})
        ]

    def extract_result(self, events) -> TurnOutcome:
        texts = [str((e.detail or {}).get("text") or e.summary) for e in events if e.kind == "done"]
        return TurnOutcome(text="\n".join(texts), is_error=not texts, turn_completed=bool(texts))


class TestCliAdapters(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        for name in ("claude", "codex", "gemini", "echo-cli"):
            p = self.bin_dir / name
            p.write_text(MOCK_CLIS, encoding="utf-8")
            p.chmod(stat.S_IRWXU)

    def _with_mock_path(self, extra=None):
        env = {
            "PATH": str(self.bin_dir) + os.pathsep + os.environ.get("PATH", ""),
            "ANTHROPIC_API_KEY": "sk-ant-fixture-secret",
            "OPENAI_API_KEY": "sk-openai-fixture-secret",
            "GEMINI_API_KEY": "gem-fixture-secret",
            "FULCRUM_FEISHU_APP_SECRET": "feishu-fixture-secret",
        }
        if extra:
            env.update(extra)
        return patch.dict(os.environ, env, clear=True)

    def test_registry_registration_aliases_enabled_and_gateway_resolution(self):
        cfg_path = self.root / "config.json"
        write_json_secure(
            str(cfg_path),
            {
                "data_dir": str(self.root / "data"),
                "workspace_root": str(self.root / "ws"),
                "agents": {
                    "claude": {"bin": str(self.bin_dir / "claude"), "enabled": True, "gateway_protocols": ["messages"]},
                    "codex": {"bin": str(self.bin_dir / "codex"), "enabled": False, "gateway_protocols": ["responses"]},
                    "gemini": {"bin": str(self.bin_dir / "gemini"), "enabled": True, "gateway_protocols": []},
                },
                "gateways": {
                    "pool": [
                        {
                            "id": "gw-msg",
                            "label": "Messages GW",
                            "model": "claude-sonnet-4-5",
                            "base_url": "https://msg.example",
                            "api_key": "fixture-msg-key",
                            "protocols": ["messages"],
                        },
                        {
                            "id": "gw-resp",
                            "label": "Responses GW",
                            "model": "gpt-5-codex",
                            "base_url": "https://resp.example/v1",
                            "api_key": "fixture-resp-key",
                            "protocols": ["responses"],
                        },
                    ]
                },
            },
        )
        cfg = load_config(str(cfg_path))
        gw_mgr = GatewayManager(cfg)
        reg = create_default_registry()

        self.assertIsInstance(reg.get("claude"), ClaudeCodeAdapter)
        self.assertIs(reg.get("claude-code"), reg.get("claude"))
        self.assertIs(reg.get("gemini-cli"), reg.get("gemini"))
        self.assertEqual(reg.canonical_id("claude-code"), "claude")
        self.assertEqual([a.id for a in reg.list_enabled(cfg)], ["claude", "gemini"])

        self.assertEqual(reg.adapter_for_protocol("messages").id, "claude")
        self.assertEqual(reg.adapter_for_protocol("responses").id, "codex")
        self.assertIsNone(reg.adapter_for_protocol("unknown"))

        self.assertEqual(reg.resolve_gateway_for_agent("claude", gw_mgr, config=cfg).id, "gw-msg")
        self.assertEqual(reg.resolve_gateway_for_agent("codex", gw_mgr, config=cfg).id, "gw-resp")
        self.assertIsNone(reg.resolve_gateway_for_agent("gemini", gw_mgr, config=cfg))

        # Register and unregister a custom 3rd-party adapter
        custom = CustomEchoAdapter()
        reg.register(custom)
        self.assertIs(reg.get("echo"), custom)
        self.assertTrue(reg.unregister("echo"))
        self.assertIsNone(reg.get("echo-cli"))

    def test_unified_probe_all_and_failure_reporting(self):
        reg = create_default_registry()
        reg.register(CustomEchoAdapter())
        with self._with_mock_path():
            results = reg.probe_all()
            self.assertEqual(set(results.keys()), {"claude", "codex", "gemini", "echo-cli"})
            for aid, res in results.items():
                self.assertTrue(res.ok, f"adapter {aid} failed: {res.detail}")
                self.assertTrue(res.binary)

            # Verify discover_agent_clis also works seamlessly
            discovered = discover_agent_clis({}, registry=reg)
            self.assertTrue(all(r.ok for r in discovered.values()))

        with self._with_mock_path({"MOCK_MODE": "fail"}):
            failed = reg.probe_all()
            for aid, res in failed.items():
                self.assertFalse(res.ok, f"adapter {aid} unexpectedly passed")

        with self._with_mock_path({"MOCK_MODE": "jsonl"}):
            gem = reg.probe("gemini")
            self.assertTrue(gem.ok)

    def test_claude_adapter_launch_and_stream_parsing(self):
        adapter = ClaudeCodeAdapter()
        self.assertTrue(adapter.capabilities.supports_stream_stdin)
        self.assertTrue(adapter.capabilities.supports_resume)
        self.assertTrue(adapter.capabilities.supports_pretool_hook)
        self.assertTrue(adapter.capabilities.supports_model_override)
        self.assertTrue(adapter.capabilities.supports_effort)

        with self._with_mock_path():
            plan = adapter.build_launch(
                LaunchSpec(
                    prompt="fix bug",
                    work_dir=str(self.root),
                    run_dir=str(self.root),
                    session_id="sess-1",
                    system_prompt="Be concise",
                    model="claude-opus-4-5",
                    effort="high",
                    permission_mode="safe",
                    use_resume=True,
                    binary=str(self.bin_dir / "claude"),
                    settings_path="/tmp/settings.json",
                    extra_dirs=["/tmp/reports"],
                    enable_permission_prompt_stdio=True,
                )
            )
            self.assertIn("--model", plan.cmd)
            self.assertIn("claude-opus-4-5", plan.cmd)
            self.assertIn("--effort", plan.cmd)
            self.assertIn("high", plan.cmd)
            self.assertIn("--resume", plan.cmd)
            self.assertIn("sess-1", plan.cmd)
            self.assertIn("--permission-prompt-tool", plan.cmd)
            self.assertIn("--permission-mode", plan.cmd)
            self.assertIn("acceptEdits", plan.cmd)
            self.assertNotIn("OPENAI_API_KEY", plan.env)
            self.assertNotIn("GEMINI_API_KEY", plan.env)
            self.assertNotIn("FULCRUM_FEISHU_APP_SECRET", plan.env)
            self.assertEqual(json.loads(plan.stdin_payload)["message"]["content"], "fix bug")

            # Native launch without explicit model omits --model
            native_plan = adapter.build_launch(
                LaunchSpec(prompt="hi", work_dir=str(self.root), run_dir=str(self.root), session_id="s2", binary="claude")
            )
            self.assertNotIn("--model", native_plan.cmd)
            self.assertIn("--session-id", native_plan.cmd)

        lines = [
            json.dumps({"type": "assistant", "message": {"id": "msg_1", "content": [
                {"type": "thinking", "thinking": "planning"},
                {"type": "tool_use", "id": "tu_1", "name": "Bash", "input": {"command": "pytest"}},
                {"type": "text", "text": "Running tests"},
            ]}}),
            json.dumps({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "tu_1", "is_error": False}]}}),
            json.dumps({"type": "result", "is_error": False, "result": "All tests passed", "queued_turn_count": 0, "session_id": "sess-1"}),
        ]
        events = []
        for line in lines:
            events.extend(adapter.parse_stream_line(line, seat_id="w1", task_id="t1"))
        outcome = adapter.extract_result(events)
        self.assertFalse(outcome.is_error)
        self.assertTrue(outcome.used_tool)
        self.assertEqual(outcome.text, "All tests passed")
        self.assertEqual(outcome.assistant_msg_id, "msg_1")
        self.assertEqual(outcome.session_id, "sess-1")
        self.assertEqual(outcome.queued_turn_count, 0)

    def test_codex_adapter_launch_and_strict_failure_parsing(self):
        adapter = CodexAdapter()
        self.assertFalse(adapter.capabilities.supports_stream_stdin)
        self.assertTrue(adapter.capabilities.supports_resume)
        self.assertFalse(adapter.capabilities.supports_pretool_hook)
        self.assertTrue(adapter.capabilities.supports_os_sandbox)

        with self._with_mock_path():
            plan = adapter.build_launch(
                LaunchSpec(
                    prompt="review diff",
                    work_dir=str(self.root),
                    run_dir=str(self.root),
                    system_prompt="Strict reviewer",
                    model="gpt-5-codex",
                    effort="high",
                    permission_mode="read_only",
                    binary=str(self.bin_dir / "codex"),
                )
            )
            self.assertIn("--sandbox", plan.cmd)
            self.assertIn("read-only", plan.cmd)
            self.assertIn("-m", plan.cmd)
            self.assertIn("gpt-5-codex", plan.cmd)
            self.assertIn('model_reasoning_effort="high"', plan.cmd)
            self.assertEqual(plan.stdin_mode, "temp_file")
            self.assertIn("[System Charter]\nStrict reviewer", plan.stdin_payload)
            self.assertNotIn("ANTHROPIC_API_KEY", plan.env)
            self.assertNotIn("GEMINI_API_KEY", plan.env)

        ok_lines = [
            json.dumps({"type": "thread.started", "thread_id": "thr-42"}),
            json.dumps({"type": "item.completed", "item": {"type": "command_execution", "command": "sh -c 'git status'", "exit_code": 0}}),
            json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": "LGTM"}}),
            json.dumps({"type": "turn.completed"}),
        ]
        events = [ev for line in ok_lines for ev in adapter.parse_stream_line(line)]
        outcome = adapter.extract_result(events)
        self.assertFalse(outcome.is_error)
        self.assertTrue(outcome.used_tool)
        self.assertEqual(outcome.session_id, "thr-42")
        self.assertEqual(outcome.text, "LGTM")

        # Strict failure: missing turn.completed must be treated as error
        incomplete_outcome = adapter.extract_result(events[:-1])
        self.assertTrue(incomplete_outcome.is_error)

    def test_gemini_adapter_launch_and_stream_and_plaintext_parsing(self):
        adapter = GeminiCliAdapter()
        self.assertFalse(adapter.capabilities.supports_stream_stdin)
        self.assertTrue(adapter.capabilities.supports_resume)
        self.assertTrue(adapter.capabilities.supports_model_override)
        self.assertFalse(adapter.capabilities.supports_pretool_hook)

        with self._with_mock_path():
            plan = adapter.build_launch(
                LaunchSpec(
                    prompt="summarize repo",
                    work_dir=str(self.root),
                    run_dir=str(self.root),
                    session_id="gem-9",
                    model="gemini-2.5-pro",
                    permission_mode="safe",
                    use_resume=True,
                    binary=str(self.bin_dir / "gemini"),
                )
            )
            self.assertIn("--output-format", plan.cmd)
            self.assertIn("stream-json", plan.cmd)
            self.assertIn("-m", plan.cmd)
            self.assertIn("gemini-2.5-pro", plan.cmd)
            self.assertIn("--resume", plan.cmd)
            self.assertIn("gem-9", plan.cmd)
            self.assertIn("--sandbox", plan.cmd)
            self.assertEqual(plan.env.get("GEMINI_API_KEY"), "gem-fixture-secret")
            self.assertNotIn("ANTHROPIC_API_KEY", plan.env)
            self.assertNotIn("OPENAI_API_KEY", plan.env)

        stream_lines = [
            json.dumps({"type": "init", "session_id": "gem-s99"}),
            json.dumps({"type": "tool_use", "tool_id": "t1", "tool_name": "read_file", "parameters": {"path": "README.md"}}),
            json.dumps({"type": "tool_result", "tool_id": "t1", "status": "success"}),
            json.dumps({"type": "message", "role": "assistant", "content": "Hello ", "delta": True}),
            json.dumps({"type": "message", "role": "assistant", "content": "Gemini!", "delta": True}),
            json.dumps({"type": "result", "status": "success"}),
        ]
        events = [ev for line in stream_lines for ev in adapter.parse_stream_line(line)]
        outcome = adapter.extract_result(events)
        self.assertFalse(outcome.is_error)
        self.assertTrue(outcome.used_tool)
        self.assertEqual(outcome.session_id, "gem-s99")
        self.assertEqual(outcome.text, "Hello Gemini!")

        # Plain-text fallback
        plain_events = [ev for line in ("line 1", "line 2") for ev in adapter.parse_stream_line(line)]
        plain_outcome = adapter.extract_result(plain_events)
        self.assertFalse(plain_outcome.is_error)
        self.assertEqual(plain_outcome.text, "line 1\nline 2")

    def test_phase3_config_changes_validation_and_offline_cli_commands(self):
        import io
        from contextlib import redirect_stdout
        from fulcrum.cli import main as cli_main
        from fulcrum.core.config_changes import prepare_changes
        from fulcrum.core.store import StateStore
        from fulcrum.core.types import SessionRecord

        ws = self.root / "p3_ws"
        ws.mkdir(exist_ok=True)
        cfg_path = self.root / "phase3_cfg.json"
        write_json_secure(
            str(cfg_path),
            {
                "data_dir": str(self.root / "p3_data"),
                "workspace_root": str(ws),
                "agents": {
                    "claude": {"bin": str(self.bin_dir / "claude"), "enabled": True, "gateway_protocols": ["messages"]},
                    "codex": {"bin": str(self.bin_dir / "codex"), "enabled": True, "gateway_protocols": ["responses"]},
                    "gemini": {"bin": str(self.bin_dir / "gemini"), "enabled": True, "gateway_protocols": []},
                    "custom-x": {"bin": "/tmp/custom-x", "enabled": True, "gateway_protocols": []},
                },
                "profiles": {
                    "qa": {"agent": "gemini", "model": "gemini-2.5-flash", "effort": "low", "role": "QA"},
                },
                "execution": {
                    "max_concurrent_workers": 3,
                    "default_agent": "claude",
                    "idle_warm_sec": 60,
                    "auto_release": True,
                },
                "adapters": {"web": {"enabled": False}},
            },
        )
        cfg = load_config(str(cfg_path))

        # Built-in agent deletion is rejected; custom agent deletion requires L2 auth and succeeds
        with self.assertRaises(ValueError):
            prepare_changes(cfg, {"agents.claude": None})
        doc_del, after_del, auth_del, _, _ = prepare_changes(cfg, {"agents.custom-x": None})
        self.assertTrue(auth_del)
        self.assertNotIn("custom-x", after_del.agents)
        self.assertNotIn("custom-x", doc_del["agents"])

        # Profile add/delete and L3 protected file guard
        _, after_pdel, auth_pdel, _, _ = prepare_changes(cfg, {"profiles.qa": None})
        self.assertFalse(auth_pdel)
        self.assertNotIn("qa", after_pdel.profiles)

        with self.assertRaises(ValueError):
            prepare_changes(cfg, {"profiles.bad.system_prompt_file": str(cfg_path)})

        # Execution validation: invalid max_concurrent_workers & disabled default_agent
        with self.assertRaises(ValueError):
            prepare_changes(cfg, {"execution.max_concurrent_workers": 0})
        with self.assertRaises(ValueError):
            prepare_changes(cfg, {"agents.claude.enabled": False})

        # Offline CLI commands: `fulcrum agents list`, `fulcrum worker list`, `fulcrum worker read`
        store = StateStore(cfg.db_path)
        try:
            store.upsert_session(
                SessionRecord(
                    task_id="offline-t1",
                    seat_id="qa",
                    seat_name="QA",
                    session_id="sess-off-1",
                    title="Offline Check",
                    source_adapter="web",
                    channel_id="web:chief",
                    status="done",
                    conversational=False,
                    turn_count=1,
                    last_step="Completed",
                    last_result_preview="offline-ok",
                    instance_id="wrk_offline_1",
                    agent_id="gemini",
                    model="gemini-2.5-flash",
                )
            )
        finally:
            store.close()

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--config", str(cfg_path), "agents", "list", "--json"])
        self.assertEqual(rc, 0)
        self.assertTrue({"claude", "codex", "gemini"}.issubset({a["id"] for a in json.loads(buf.getvalue())["agents"]}))

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--config", str(cfg_path), "worker", "list", "--json"])
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(buf.getvalue())["instances"][0]["instance_id"], "wrk_offline_1")

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--config", str(cfg_path), "worker", "read", "wrk_offline_1", "--json"])
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(buf.getvalue())["last_result"], "offline-ok")


if __name__ == "__main__":
    unittest.main()

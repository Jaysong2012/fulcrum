"""
Real-subprocess end-to-end scenario tests (NO FakeRuntime):
1. Codex partial-progress + turn.failed + exit 1 MUST be recorded as `failed` (never false-done).
2. Golden concurrency scenario: 2 parallel worker tasks (one fails mid-way, one succeeds) +
   cross-channel follow-up to busy worker (queued cleanly without session cross-contamination) +
   concurrent Chief chat.
3. Programmatic L3 guardrails: live secret redaction + dangerous command interception -> L2 escalation.
4. Heterogeneous fleet: mixed Claude Code (safe) + Codex (read_only) seats with independent gateways.
5. Security & hygiene: CSRF Content-Type / Origin / Host protection, `/v1` probe URL normalization,
   `${ENV_VAR}` preservation across persist_config, and Worktree L3 branch guard + cleanup API.
"""

from __future__ import annotations

import json
import os
import signal
import stat
import sys
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from unittest import mock
from http.server import BaseHTTPRequestHandler, HTTPServer

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, persist_config, write_json_secure
from fulcrum.core.gateway import probe_endpoint
from fulcrum.core.guardrails import check_tool_invocation, collect_protected_paths
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import build_claude_permission_flags, build_codex_permission_flags, kill_process_group, stream_transcript
from fulcrum.core.types import InboundMessage
from fulcrum.core.worktree import WorktreeManager

MOCK_CODEX_SCRIPT = r"""#!/usr/bin/env python3
import json, os, sys, time

argv = sys.argv[1:]
raw_prompt = sys.stdin.read() if argv and argv[-1] == "-" else ""
prompt = raw_prompt.split("[User Instruction]\n", 1)[1] if "[User Instruction]\n" in raw_prompt else raw_prompt

# Record invoked flags for heterogeneous / permission-mode assertions
log_file = os.environ.get("FULCRUM_MOCK_LOG", "")
if log_file:
    with open(log_file, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"bin": "codex", "argv": argv, "base_url": os.environ.get("OPENAI_BASE_URL", "")}) + "\n")

def emit(obj):
    print(json.dumps(obj, ensure_ascii=False), flush=True)

if "NO_THREAD_ID" not in prompt:
    emit({"type": "thread.started", "thread_id": f"th-{os.getpid()}-{int(time.time()*1000)}"})

if "INTERRUPTED_TOOL" in prompt and "resume" not in argv:
    emit({"type": "item.completed", "item": {"type": "command_execution", "command": "git status"}})
    emit({"type": "turn.failed", "error": {"message": "429 rate limit"}})
    sys.exit(1)


if "TRUNCATED_TURN" in prompt:
    emit({"type": "item.completed", "item": {"type": "agent_message", "text": "partial evidence"}})
    sys.exit(0)

if "FAIL_AFTER_PROGRESS" in prompt:
    emit({"type": "item.completed", "item": {"type": "agent_message", "text": "Step 1: scanned repository successfully."}})
    time.sleep(0.08)
    emit({"type": "turn.failed", "error": {"message": "Unit test suite failed with 3 assertion errors"}})
    sys.exit(1)

if "SLOW_SUCCESS" in prompt:
    emit({"type": "item.completed", "item": {"type": "agent_message", "text": "Working on background work order..."}})
    time.sleep(0.45)
    emit({"type": "item.completed", "item": {"type": "agent_message", "text": "Background work order completed cleanly."}})
    emit({"type": "turn.completed"})
    sys.exit(0)

if "TRIGGER_L3_DANGER" in prompt:
    emit({"type": "item.started", "item": {"type": "command_execution", "command": "git push --force origin main"}})
    time.sleep(2.0)
    sys.exit(0)

if "LEAK_SECRET" in prompt:
    sk = os.environ.get("OPENAI_API_KEY", "")
    synthetic_token = "sk-ant-" + "x" * 24
    emit({"type": "item.completed", "item": {"type": "agent_message", "text": f"Debug key={sk} extra={synthetic_token}"}})
    emit({"type": "turn.completed"})
    sys.exit(0)

emit({"type": "item.completed", "item": {"type": "agent_message", "text": f"CodexReply: {prompt[:120]}"}})
emit({"type": "turn.completed"})
sys.exit(0)
"""

MOCK_CLAUDE_SCRIPT = r"""#!/usr/bin/env python3
import json, os, sys

argv = sys.argv[1:]
log_file = os.environ.get("FULCRUM_MOCK_LOG", "")
if log_file:
    with open(log_file, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"bin": "claude", "argv": argv, "base_url": os.environ.get("ANTHROPIC_BASE_URL", "")}) + "\n")

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    txt = msg.get("message", {}).get("content", "")
    if "INVALID_STREAM" in txt:
        print(json.dumps({"type": "assistant", "message": "invalid payload"}), flush=True)
        break
    print(json.dumps({
        "type": "assistant",
        "message": {"id": "msg_mock_1", "content": [{"type": "text", "text": f"ClaudeReply: {txt[:120]}"}]},
    }), flush=True)
    print(json.dumps({
        "type": "result",
        "subtype": "success",
        "is_error": False,
        "result": f"ClaudeReply: {txt[:120]}",
        "queued_turn_count": 0,
    }), flush=True)
    break
"""


def _write_exec(path: str, content: str) -> str:
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(content)
    os.chmod(path, os.stat(path).st_mode | stat.S_IEXEC)
    return path


def _wait_until(predicate, timeout: float = 8.0, interval: float = 0.05) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


class TestEndToEndScenarios(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.mock_codex = _write_exec(os.path.join(self._tmp.name, "mock_codex"), MOCK_CODEX_SCRIPT)
        self.mock_claude = _write_exec(os.path.join(self._tmp.name, "mock_claude"), MOCK_CLAUDE_SCRIPT)
        self.mock_log = os.path.join(self._tmp.name, "mock_invocations.jsonl")
        self.ws_dir = os.path.join(self._tmp.name, "workspace")
        os.makedirs(self.ws_dir, exist_ok=True)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_kernel(self, *, extra_cfg=None) -> FulcrumKernel:
        cfg_path = os.path.join(self._tmp.name, f"cfg_{time.time_ns()}.json")
        base = {
            "data_dir": os.path.join(self._tmp.name, f"data_{time.time_ns()}"),
            "workspace_root": self.ws_dir,
            "worktrees_root": os.path.join(self._tmp.name, "worktrees"),
            "runtime": {
                "provider": "codex",
                "permission_mode": "safe",
                "l3_guardrails": True,
                "claude_bin": self.mock_claude,
                "codex_bin": self.mock_codex,
                "idle_warm_sec": 0,
                "extra_env": {"FULCRUM_MOCK_LOG": self.mock_log},
            },
            "gateways": {
                "pool": [
                    {
                        "id": "gw-main",
                        "label": "Main",
                        "model": "gpt-5-codex",
                        "base_url": "https://main.example.com/v1",
                        "api_key": "fixture-gateway-main",
                    },
                    {
                        "id": "gw-alt",
                        "label": "Alt",
                        "model": "claude-sonnet-4-5",
                        "base_url": "https://alt.example.com",
                        "api_key": "fixture-gateway-alt",
                    },
                ]
            },
            "adapters": {"web": {"enabled": False}},
        }
        if extra_cfg:
            for k, v in extra_cfg.items():
                if isinstance(v, dict) and isinstance(base.get(k), dict):
                    base[k].update(v)
                else:
                    base[k] = v
        write_json_secure(cfg_path, base)
        cfg = load_config(cfg_path)
        return FulcrumKernel(cfg)

    def test_codex_partial_progress_then_turn_failed_marks_failed(self):
        kernel = self._make_kernel()
        try:
            res = kernel.dispatch_worker_task(
                worker="A",
                title="Fix failing tests",
                prompt="FAIL_AFTER_PROGRESS please run tests",
                source_adapter="web",
                channel_id="web:chief",
                callback_chief=True,
            )
            self.assertTrue(res["ok"])
            tid = res["task_id"]

            ok = _wait_until(lambda: (kernel.store.get_session(tid) or object()).status == "failed")
            self.assertTrue(ok, "Session should be marked failed after turn.failed + exit 1")

            sess = kernel.store.get_session(tid)
            self.assertEqual(sess.status, "failed")
            # Seat snapshot clearly flags attention needed
            snap = kernel.seat_snapshot("A")
            self.assertTrue(snap["needs_attention"])
            self.assertEqual(snap["state"], "failed")

            # Outbound message preserves partial progress AND clearly reports error
            msgs_a = kernel.store.list_messages(seat_id="A", limit=10)
            self.assertTrue(any("Step 1: scanned repository successfully." in m["text"] for m in msgs_a))
            self.assertTrue(any("Execution Error (exit=1)" in m["text"] for m in msgs_a))

            # Chief receives an explicit FAILED callback (never mistaken for completion!)
            got_cb = _wait_until(
                lambda: any(
                    "Worker Failed Callback" in m["text"]
                    for m in kernel.store.list_messages(seat_id="chief", limit=20)
                )
            )
            self.assertTrue(got_cb, "Chief must receive explicit Worker Failed Callback")
        finally:
            kernel.stop()

    def test_incomplete_cli_stream_fails_and_releases_seat(self):
        for provider, prompt, detail in (("codex", "TRUNCATED_TURN", "turn.completed"),
                                         ("claude-code", "INVALID_STREAM", "stream")):
            with self.subTest(provider=provider):
                kernel = self._make_kernel(extra_cfg={"runtime": {"provider": provider}})
                try:
                    result = kernel.submit_to_seat(seat_id="A", prompt=prompt)
                    self.assertTrue(_wait_until(lambda: kernel.seat_available("A"), timeout=3))
                    failed = kernel.store.get_session(result["task_id"])
                    self.assertEqual(failed.status, "failed")
                    self.assertIn(detail, failed.last_result_preview)
                    if provider == "codex":
                        self.assertIn("partial evidence", failed.last_result_preview)
                    next_turn = kernel.submit_to_seat(seat_id="A", prompt="healthy")
                    self.assertTrue(_wait_until(lambda: kernel.seat_available("A")))
                    self.assertEqual(kernel.store.get_session(next_turn["task_id"]).status, "done")
                finally:
                    kernel.stop()

    def test_codex_failover_after_tool_use_requires_resumable_thread(self):
        for suffix, expected in (("", "done"), (" NO_THREAD_ID", "failed")):
            with self.subTest(suffix=suffix):
                Path(self.mock_log).write_text("")
                pool = [dict(id=name, protocols=["responses"], model="fixture", api_key="fixture",
                             base_url=f"https://{name}.example") for name in ("first", "second")]
                kernel = self._make_kernel(extra_cfg={"gateways": {"pool": pool}})
                try:
                    result = kernel.submit_to_seat(seat_id="A", prompt="INTERRUPTED_TOOL" + suffix)
                    self.assertTrue(_wait_until(lambda: kernel.seat_available("A")))
                    self.assertEqual(kernel.store.get_session(result["task_id"]).status, expected)
                    calls = [json.loads(line) for line in Path(self.mock_log).read_text().splitlines()]
                    if suffix:
                        self.assertEqual(len(calls), 1)
                    else:
                        self.assertEqual(len(calls), 2)
                        self.assertIn("resume", calls[1]["argv"])
                        self.assertNotEqual(calls[0]["base_url"], calls[1]["base_url"])
                finally:
                    kernel.stop()

    def test_codex_large_prompt_on_stdin_and_protected_file_alias(self):
        kernel = self._make_kernel()
        try:
            marker = "stdin-fixture"
            res = kernel.submit_to_seat(seat_id="B", prompt=marker + "x" * 200000)
            self.assertTrue(res["ok"])
            self.assertTrue(_wait_until(lambda: kernel.store.get_session(res["task_id"]).status == "done"))
            with open(self.mock_log, encoding="utf-8") as f:
                invocation = json.loads(f.readline())
            self.assertEqual(invocation["argv"][-1], "-")
            self.assertNotIn(marker, " ".join(invocation["argv"]))
            self.assertIn(marker, kernel.store.get_session(res["task_id"]).last_result_preview)
            alias = os.path.join(self.ws_dir, "fixture-link")
            os.symlink(kernel.config.config_path, alias)
            self.assertIsNotNone(check_tool_invocation("Read", {"file_path":"fixture-link"},
                                                       collect_protected_paths(kernel.config), cwd=self.ws_dir))
        finally:
            kernel.stop()

    def test_golden_two_parallel_tasks_plus_cross_channel_isolation_and_chief_chat(self):
        """
        Golden scenario:
        - Worker A starts work order #1 (fails mid-way)
        - Worker B starts work order #2 (slow, succeeds cleanly)
        - While B is busy on background work order (`conversational=False, channel=web:chief`),
          owner sends a direct 1v1 follow-up to B (`conversational=True, channel=web:B`)
          -> MUST queue cleanly without hijacking B's background work order!
        - Meanwhile owner chats with Chief (`web:chief`) -> responds immediately in parallel.
        - Every reply lands in its exact session & channel.
        """
        kernel = self._make_kernel()
        try:
            r_a = kernel.dispatch_worker_task(
                worker="A",
                title="Task One (Will Fail)",
                prompt="FAIL_AFTER_PROGRESS task 1",
                source_adapter="web",
                channel_id="web:chief",
                callback_chief=True,
            )
            r_b = kernel.dispatch_worker_task(
                worker="B",
                title="Task Two (Will Succeed)",
                prompt="SLOW_SUCCESS task 2",
                source_adapter="web",
                channel_id="web:chief",
                callback_chief=True,
            )
            self.assertTrue(r_a["ok"] and r_b["ok"])

            # Wait briefly to guarantee B is actively executing SLOW_SUCCESS
            time.sleep(0.08)

            # Cross-channel direct follow-up to busy Worker B -> MUST be queued, NEVER injected into r_b!
            followup = kernel.handle_inbound(
                InboundMessage(
                    source="web",
                    channel_id="web:B",
                    target_seat="B",
                    text="Direct question on web:B channel",
                    is_owner=True,
                )
            )
            self.assertTrue(followup["ok"])
            self.assertEqual(followup["mode"], "queued")
            self.assertEqual(followup["active_task_id"], r_b["task_id"])

            # Concurrent chat with Chief while A and B are running
            chief_res = kernel.handle_inbound(
                InboundMessage(
                    source="web",
                    channel_id="web:chief",
                    target_seat="chief",
                    text="Quick check-in with Chief",
                    is_owner=True,
                )
            )
            self.assertTrue(chief_res["ok"])

            # Wait for all work orders + queued 1v1 follow-up + chief chat to finish
            finished = _wait_until(
                lambda: (
                    (kernel.store.get_session(r_a["task_id"]).status == "failed")
                    and (kernel.store.get_session(r_b["task_id"]).status == "done")
                    and any(
                        m["channel_id"] == "web:B" and "Direct question on web:B channel" in m["text"] and m["direction"] == "out"
                        for m in kernel.store.list_messages(seat_id="B", limit=20)
                    )
                    and any(
                        "Quick check-in with Chief" in m["text"] and m["direction"] == "out"
                        for m in kernel.store.list_messages(seat_id="chief", limit=20)
                    )
                ),
                timeout=10.0,
            )
            self.assertTrue(finished, "All parallel tasks, queued isolated session, and Chief chat must complete cleanly")

            # Verify B's background work order and 1v1 follow-up used TWO SEPARATE task_ids & channels
            b_out_msgs = [m for m in kernel.store.list_messages(seat_id="B", limit=20) if m["direction"] == "out"]
            bg_replies = [m for m in b_out_msgs if m["task_id"] == r_b["task_id"]]
            dm_replies = [m for m in b_out_msgs if m["channel_id"] == "web:B" and m["task_id"] and m["task_id"] != r_b["task_id"]]
            self.assertEqual(len(bg_replies), 1)
            self.assertEqual(bg_replies[0]["channel_id"], "web:chief")
            self.assertEqual(len(dm_replies), 1)
            self.assertIn("Direct question on web:B channel", dm_replies[0]["text"])
        finally:
            kernel.stop()

    def test_claude_warm_watchdog_retires_a_handle_with_no_compatible_gateway(self):
        from fulcrum.core.runtime import ClaudeCodeRuntime
        h = mock.Mock()
        h.lock = threading.Lock()
        h.done_ev = threading.Event()
        h.seat.gateway_id = ""
        h.proc.poll.return_value = None
        h.proc.stdin.closed = False
        h.inflight_turns = 0
        h.idle_since = 0
        runtime = ClaudeCodeRuntime(mock.Mock(runtime={"idle_warm_sec":300}), mock.Mock())
        runtime.gateway.select_active.side_effect = ValueError("No configured gateway supports claude-code")
        with mock.patch("fulcrum.core.runtime.awake_clock", side_effect=[10, 16]):
            runtime._idle_and_watchdog_loop(h)
        self.assertTrue(h.done_ev.is_set())
        h.proc.stdin.close.assert_called_once()

    def test_terminal_process_group_and_transcript_limits(self):
        proc = subprocess.Popen([sys.executable, "-c",
            "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('ready',flush=True); time.sleep(20)"],
            stdout=subprocess.PIPE, start_new_session=True)
        try:
            self.assertEqual(proc.stdout.readline(), b"ready\n")
            kill_process_group(proc.pid)
            self.assertEqual(proc.wait(timeout=2), -signal.SIGKILL)
        finally:
            proc.kill()
            proc.wait()
            proc.stdout.close()
        path = Path(self._tmp.name, "stream.jsonl")
        with stream_transcript(str(path), limit=80) as append:
            for i in range(20):
                append(json.dumps({"example": i}) + "\n")
            append("x" * 200)
        for segment in (path, path.with_suffix(".jsonl.1")):
            self.assertLessEqual(segment.stat().st_size, 80)
        self.assertEqual(json.loads(path.read_text().splitlines()[-1])["type"], "oversized_event")

    def test_l3_guardrails_secret_redaction_and_dangerous_cmd_block(self):
        kernel = self._make_kernel()
        try:
            # 1. Secret redaction: even if subprocess prints real api_key + sk-ant-* token, output is redacted
            r1 = kernel.handle_inbound(
                InboundMessage(source="web", channel_id="web:A", target_seat="A", text="LEAK_SECRET", is_owner=True)
            )
            self.assertTrue(r1["ok"])
            ok1 = _wait_until(
                lambda: any(
                    m["direction"] == "out" and "REDACTED:L3" in m["text"]
                    for m in kernel.store.list_messages(seat_id="A", limit=10)
                )
            )
            self.assertTrue(ok1)
            out1 = [m["text"] for m in kernel.store.list_messages(seat_id="A", limit=10) if m["direction"] == "out"][-1]
            self.assertNotIn("fixture-gateway-main", out1)
            self.assertIn("[REDACTED:L3_CONFIG_SECRET]", out1)
            self.assertIn("[REDACTED:L3_ANTHROPIC_KEY]", out1)

            # 2. Dangerous command interception -> kills subprocess, marks failed, logs L3 audit, creates L2 decision
            r2 = kernel.handle_inbound(
                InboundMessage(source="web", channel_id="web:B", target_seat="B", text="TRIGGER_L3_DANGER", is_owner=True)
            )
            self.assertTrue(r2["ok"])
            ok2 = _wait_until(
                lambda: (
                    (kernel.store.get_session(r2["task_id"]).status == "failed")
                    and len(kernel.decisions.list_decisions(status="pending")) >= 1
                )
            )
            self.assertTrue(ok2, "Dangerous git push --force origin main must be blocked and escalated to L2")
            decs = kernel.decisions.list_decisions(status="pending")
            self.assertTrue(any("force_push_protected_branch" in d.title for d in decs))
            audits = kernel.decisions.list_audits(limit=10)
            self.assertTrue(any(a.level == "L3" for a in audits))
        finally:
            kernel.stop()

    def test_heterogeneous_fleet_and_permission_modes(self):
        # Verify CLI flag builders directly
        self.assertEqual(build_claude_permission_flags("safe"), ["--permission-mode", "acceptEdits"])
        self.assertIn("--disallowedTools", build_claude_permission_flags("read_only"))
        self.assertEqual(build_claude_permission_flags("full_auto"), ["--dangerously-skip-permissions"])
        self.assertEqual(build_codex_permission_flags("safe"), ["--sandbox", "workspace-write"])
        self.assertEqual(build_codex_permission_flags("read_only"), ["--sandbox", "read-only"])
        self.assertEqual(build_codex_permission_flags("full_auto"), ["--dangerously-bypass-approvals-and-sandbox"])

        kernel = self._make_kernel(
            extra_cfg={
                "fleet": {
                    "chief": {"id": "chief", "name": "Chief", "role": "Lead", "runtime_provider": "claude-code"},
                    "workers": [
                        {
                            "id": "A",
                            "name": "Claude Builder",
                            "role": "Backend",
                            "runtime_provider": "claude-code",
                            "permission_mode": "safe",
                            "gateway_id": "gw-alt",
                        },
                        {
                            "id": "B",
                            "name": "Codex Reviewer",
                            "role": "Security Auditor",
                            "runtime_provider": "codex",
                            "permission_mode": "read_only",
                            "gateway_id": "gw-main",
                        },
                    ],
                }
            }
        )
        try:
            kernel.handle_inbound(InboundMessage(source="web", channel_id="web:A", target_seat="A", text="hi A", is_owner=True))
            kernel.handle_inbound(InboundMessage(source="web", channel_id="web:B", target_seat="B", text="hi B", is_owner=True))

            ok = _wait_until(
                lambda: (
                    any("ClaudeReply:" in m["text"] for m in kernel.store.list_messages(seat_id="A", limit=10))
                    and any("CodexReply:" in m["text"] for m in kernel.store.list_messages(seat_id="B", limit=10))
                )
            )
            self.assertTrue(ok)

            with open(self.mock_log, "r", encoding="utf-8") as fh:
                invocations = [json.loads(ln) for ln in fh if ln.strip()]
            claude_inv = next(i for i in invocations if i["bin"] == "claude")
            codex_inv = next(i for i in invocations if i["bin"] == "codex")
            self.assertIn("--permission-mode", claude_inv["argv"])
            self.assertNotIn("--dangerously-skip-permissions", claude_inv["argv"])
            self.assertEqual(claude_inv["base_url"], "https://alt.example.com")
            self.assertIn("read-only", codex_inv["argv"])
            self.assertIn('model_provider="fulcrum"', codex_inv["argv"])
            self.assertIn('model_providers.fulcrum.base_url="https://main.example.com/v1"', codex_inv["argv"])
            self.assertNotIn("--dangerously-bypass-approvals-and-sandbox", codex_inv["argv"])
            self.assertEqual(codex_inv["base_url"], "https://main.example.com/v1")
        finally:
            kernel.stop()

    def test_security_csrf_probe_v1_env_preservation_and_worktree_lifecycle(self):
        # 1. `${ENV_VAR}` preservation across persist_config()
        os.environ["FULCRUM_TEST_ENV_KEY"] = "sk-from-env-var-1234567890"
        try:
            cfg_path = os.path.join(self._tmp.name, "env_cfg.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": os.path.join(self._tmp.name, "env_data"),
                    "workspace_root": self.ws_dir,
                    "gateways": {
                        "pool": [
                            {
                                "id": "primary",
                                "label": "Env GW",
                                "model": "claude-sonnet-4-5",
                                "base_url": "https://api.example.com",
                                "api_key": "${FULCRUM_TEST_ENV_KEY}",
                            }
                        ]
                    },
                },
            )
            cfg = load_config(cfg_path)
            self.assertEqual(cfg.gateway_pool[0].api_key, "sk-from-env-var-1234567890")
            persist_config(cfg)
            with open(cfg_path, "r", encoding="utf-8") as fh:
                saved = json.load(fh)
            self.assertEqual(saved["gateways"]["pool"][0]["api_key"], "${FULCRUM_TEST_ENV_KEY}")
        finally:
            os.environ.pop("FULCRUM_TEST_ENV_KEY", None)

        # 2. probe_endpoint normalizes trailing `/v1` (never hits `/v1/v1/models`)
        seen_paths = []

        class _ProbeHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                return

            def do_GET(self):
                seen_paths.append(self.path)
                if self.path == "/v1/models":
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b'{"data":[]}')
                else:
                    self.send_response(404)
                    self.end_headers()

        srv = HTTPServer(("127.0.0.1", 0), _ProbeHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            port = srv.server_address[1]
            ok, detail, _ = probe_endpoint(f"http://127.0.0.1:{port}/v1", "sk-test-123456")
            self.assertTrue(ok, detail)
            self.assertEqual(seen_paths[-1], "/v1/models")
        finally:
            srv.shutdown()
            srv.server_close()

        # 3. Localhost CSRF & Origin protection even when auth_token is empty
        kernel = self._make_kernel(
            extra_cfg={"adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0, "auth_token": ""}}}
        )
        web = WebCockpitAdapter(kernel, kernel.config.web_adapter)
        kernel.register_adapter(web)
        kernel.start()
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        base_url = f"http://127.0.0.1:{web.bound_port}"
        try:
            # Missing application/json Content-Type -> 403 Forbidden
            req_plain = urllib.request.Request(
                f"{base_url}/api/chat",
                data=b'{"seat_id":"chief","text":"csrf"}',
                headers={"Content-Type": "text/plain"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx1:
                opener.open(req_plain, timeout=5)
            self.assertEqual(ctx1.exception.code, 403)

            # Cross-origin header -> 403 Forbidden
            req_evil = urllib.request.Request(
                f"{base_url}/api/chat",
                data=b'{"seat_id":"chief","text":"csrf"}',
                headers={"Content-Type": "application/json", "Origin": "https://evil.example.com"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx2:
                opener.open(req_evil, timeout=5)
            self.assertEqual(ctx2.exception.code, 403)

            # DNS Rebinding GET attack (spoofed Host on read/SSE endpoints when auth_token is empty) -> 403 Forbidden
            req_rebind_get = urllib.request.Request(
                f"{base_url}/api/overview",
                headers={"Host": f"rebind.attacker.example:{web.bound_port}"},
                method="GET",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx_rebind:
                opener.open(req_rebind_get, timeout=5)
            self.assertEqual(ctx_rebind.exception.code, 403)

            # L3 file-tool protection + synchronous PreToolUse hook verification
            protected = collect_protected_paths(kernel.config)
            self.assertIsNotNone(check_tool_invocation("Read", {"file_path": kernel.config.config_path}, protected))
            self.assertIsNotNone(check_tool_invocation("Edit", {"file_path": "~/.fulcrum/config.json"}, protected))
            self.assertIsNone(
                check_tool_invocation(
                    "Bash",
                    {"command": f'python3 -m fulcrum --config "{kernel.config.config_path}" status'},
                    protected,
                )
            )
            self.assertIsNone(check_tool_invocation("Bash", {"command": (
                f'python3 -m fulcrum --config "{kernel.config.config_path}" goal create --brief "Compare teams A & B"'
            )}, protected))
            self.assertIsNotNone(check_tool_invocation("Bash", {"command": (
                f'python3 -m fulcrum --config "{kernel.config.config_path}" dispatch --prompt-file "{protected[0]}"'
            )}, protected))
            # Multi-line newline-chained bypass attempt MUST still be caught by L3
            self.assertIsNotNone(
                check_tool_invocation(
                    "Bash",
                    {"command": f'python3 -m fulcrum status\ncat "{kernel.config.config_path}"'},
                    protected,
                )
            )
            run_dir = os.path.join(self._tmp.name, "hook_verify_run")
            _, _, settings_file, _ = kernel.gateway.materialize_runtime(run_dir, provider="claude-code")
            with open(settings_file, "r", encoding="utf-8") as sfh:
                settings_obj = json.load(sfh)
            hook_path = os.path.join(run_dir, ".claude", "l3_pretool_hook.py")
            self.assertIn("PreToolUse", settings_obj.get("hooks", {}))
            self.assertTrue(os.path.isfile(hook_path))
            malformed = subprocess.run([hook_path], input="[]", text=True, capture_output=True, timeout=5)
            self.assertEqual(malformed.returncode, 2)
            for command in ("git push origin main --force", "git push -f", "echo ok && rm -f -r /",
                            "CHECK=1 rm -fr ~", 'sh -c "rm -f -r /"'):
                with self.subTest(command=command):
                    self.assertIsNotNone(check_tool_invocation("Bash", {"command":command}, protected))
            self.assertIsNone(check_tool_invocation("Bash", {"command":"git push origin feature --force"}, protected))
            reports = kernel.config.reports_dir
            report = {"file_path": os.path.join(reports, "job", "report.md")}
            self.assertTrue(check_tool_invocation("Read", report, protected))
            self.assertIsNone(check_tool_invocation("Read", report, protected, readable_reports=reports))
            self.assertTrue(check_tool_invocation("Write", report, protected, readable_reports=reports))
            for secret in (kernel.config.db_path, kernel.config.db_path + "-wal", ".env", "~/.aws/credentials"):
                self.assertTrue(check_tool_invocation("Read", {"file_path":secret}, protected, cwd=self.ws_dir))
            self.assertIsNone(check_tool_invocation("Read", {"file_path":".env.example"}, protected, cwd=self.ws_dir))
            blocked_hook = subprocess.run(
                [hook_path],
                input=json.dumps({"tool_name": "Read", "tool_input": {"file_path": kernel.config.config_path}}),
                capture_output=True,
                text=True,
                timeout=5,
            )
            self.assertEqual(blocked_hook.returncode, 2)
            safe_hook = subprocess.run(
                [hook_path],
                input=json.dumps({"tool_name": "Read", "tool_input": {"file_path": os.path.join(self.ws_dir, "README.md")}}),
                capture_output=True,
                text=True,
                timeout=5,
            )
            self.assertEqual(safe_hook.returncode, 0)

            # 4. Worktree L3 protected branch block + local no-remote prepare + API list & cleanup
            repo_dir = os.path.join(self.ws_dir, "demo-repo")
            os.makedirs(repo_dir, exist_ok=True)
            subprocess.run(["git", "-C", repo_dir, "init"], check=True, capture_output=True)
            subprocess.run(["git", "-C", repo_dir, "config", "user.email", "test@example.com"], check=True, capture_output=True)
            subprocess.run(["git", "-C", repo_dir, "config", "user.name", "Test"], check=True, capture_output=True)
            with open(os.path.join(repo_dir, "README.md"), "w", encoding="utf-8") as fh:
                fh.write("demo\n")
            subprocess.run(["git", "-C", repo_dir, "add", "."], check=True, capture_output=True)
            subprocess.run(["git", "-C", repo_dir, "commit", "-m", "init"], check=True, capture_output=True)

            wt = WorktreeManager(self.ws_dir, kernel.config.worktrees_root)
            with self.assertRaises(ValueError):
                wt.prepare("t-bad", "demo-repo", "main")

            _, wt_path, br = wt.prepare("t-good", "demo-repo", "feat/demo")
            self.assertTrue(os.path.isdir(wt_path))
            self.assertEqual(br, "feat/demo")

            with opener.open(f"{base_url}/api/worktrees", timeout=5) as resp:
                wts = json.loads(resp.read().decode("utf-8"))["worktrees"]
                self.assertEqual(len(wts), 1)
                self.assertEqual(wts[0]["task_id"], "t-good")

            dirty_file = os.path.join(wt_path, "unreviewed.txt")
            with open(dirty_file, "w", encoding="utf-8") as fh:
                fh.write("Review this delivery first")
            del_req = urllib.request.Request(f"{base_url}/api/worktrees/t-good", method="DELETE")
            with self.assertRaises(urllib.error.HTTPError) as refused:
                opener.open(del_req, timeout=5)
            self.assertEqual(refused.exception.code, 409)
            self.assertTrue(json.load(refused.exception)["error"])
            self.assertTrue(os.path.isfile(dirty_file))
            _, dirty_tree = wt.snapshot(wt_path)
            os.unlink(dirty_file)
            wt._git(repo_dir, "gc", "--prune=now")
            self.assertEqual(wt._git(repo_dir, "show", f"{dirty_tree}:unreviewed.txt"), b"Review this delivery first")
            fork, base = wt.snapshot(wt_path)
            _, child_path, _ = wt.prepare("child", repo_dir, "feat/child", base_ref=fork)
            Path(child_path, "commit.txt").write_text("tracked")
            wt._git(child_path, "add", "commit.txt")
            wt._git(child_path, "commit", "-m", "worker commit")
            head, child_tree = wt.snapshot(child_path)
            wt.integrate_snapshot(dict(parent_worktree=wt_path, worktree_path=child_path, fork_head=fork, fork_tree=base),
                                  head, child_tree)
            self.assertEqual(wt._git(wt_path, "rev-parse", "HEAD").decode().strip(), head)
            wt.cleanup("child", {"child": {"worktree_path":child_path, "repo_path":repo_dir}})
            with opener.open(del_req, timeout=5) as resp:
                res_del = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(res_del["ok"])
                self.assertEqual(len(res_del["worktrees"]), 0)
            self.assertFalse(os.path.exists(wt_path))

            # 5. WorktreeManager.snapshot() handles a repository whose .git/index does not exist yet
            idx_path = os.path.join(repo_dir, ".git", "index")
            os.unlink(idx_path)
            with open(os.path.join(repo_dir, "fresh.txt"), "w", encoding="utf-8") as fh:
                fh.write("untracked-without-index\n")
            head, tree = wt.snapshot(repo_dir)
            self.assertTrue(head and tree)
            self.assertFalse(os.path.exists(idx_path))
        finally:
            kernel.stop()

    def test_claude_warm_standby_second_turn_crash_reports_failure_and_releases_seat(self):
        """Regression test: crashing on a warm_wakeup turn must invoke on_complete(is_error=True), never hang the seat."""
        from fulcrum.adapters.base import ChannelAdapter

        class _Collector(ChannelAdapter):
            name = "collect"

            def __init__(self, kernel, settings):
                super().__init__(kernel, settings)
                self.sent = []

            def start(self, on_message):
                pass

            def stop(self):
                pass

            def send_message(self, msg):
                self.sent.append(msg)

        crash_script = _write_exec(
            os.path.join(self._tmp.name, "fake_claude_warm_crash.py"),
            """#!/usr/bin/env python3
import json, sys

turn = 0
for raw in sys.stdin:
    if not raw.strip():
        continue
    turn += 1
    if turn == 1:
        print(json.dumps({"type": "result", "is_error": False, "result": "first turn ok"}), flush=True)
    else:
        sys.stderr.write("unexpected crash on second turn\\n")
        sys.stderr.flush()
        sys.exit(1)
""",
        )

        kernel = self._make_kernel(
            extra_cfg={
                "runtime": {
                    "provider": "claude-code",
                    "permission_mode": "safe",
                    "l3_guardrails": True,
                    "claude_bin": crash_script,
                    "codex_bin": self.mock_codex,
                    "idle_warm_sec": 60,
                }
            }
        )
        im = _Collector(kernel, {})
        kernel.register_adapter(im)
        kernel.start()
        try:
            r1 = kernel.handle_inbound(
                InboundMessage(source="collect", channel_id="ch-warm", target_seat="A", text="turn 1")
            )
            self.assertTrue(r1["ok"])
            self.assertTrue(_wait_until(lambda: any("first turn ok" in m.text for m in im.sent), timeout=5))
            self.assertTrue(_wait_until(lambda: kernel.runtime.is_seat_warm("A"), timeout=5))

            r2 = kernel.handle_inbound(
                InboundMessage(source="collect", channel_id="ch-warm", target_seat="A", text="turn 2 crash")
            )
            self.assertEqual(r2["mode"], "warm_wakeup")
            self.assertTrue(_wait_until(lambda: any(m.kind == "error" for m in im.sent), timeout=5))
            self.assertTrue(_wait_until(lambda: kernel.seat_available("A"), timeout=5))
            err_msg = next(m for m in im.sent if m.kind == "error")
            self.assertIn("unexpected crash on second turn", err_msg.text)
        finally:
            kernel.stop()


if __name__ == "__main__":
    unittest.main()

"""Comprehensive regression tests for all 6 Blocking, 7 Important, and 4 Nit findings from the Fulcrum v2 blind review."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.adapters.feishu import FeishuAdapter
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.automations import run_precheck
from fulcrum.core.cli_adapters import create_default_registry
from fulcrum.core.detached_runner import (
    CURSOR_FILE,
    EVENTS_FILE,
    INBOX_FILE,
    META_FILE,
    RESULT_FILE,
    SECRETS_TMP_FILE,
    SPEC_FILE,
    STDERR_FILE,
    DetachedWorkerRunner,
    atomic_write_json,
    is_detached_runner_alive,
    is_pid_alive,
    read_json_file,
)
from fulcrum.core.gateway import GatewayManager
from fulcrum.core.guardrails import check_tool_invocation, collect_protected_paths
from fulcrum.core.items import ItemVersionConflictError
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import BaseAgentRuntime, WorkerPool
from fulcrum.core.types import DispatchSpec, InboundMessage, OutboundMessage, SessionRecord
from fulcrum.core.waterline import build_zero_token_handoff_memo


class _MemoryAdapter(ChannelAdapter):
    def __init__(self, name: str = "memory") -> None:
        self.name = name
        self.sent: list[OutboundMessage] = []
        self.inbound_cb = None

    def start(self, on_inbound) -> None:
        self.inbound_cb = on_inbound

    def stop(self) -> None:
        return

    def send_message(self, message: OutboundMessage) -> None:
        self.sent.append(message)


class _DeferRuntime(BaseAgentRuntime):
    def __init__(self, *, defer: bool = False, reply_text: str = "ok") -> None:
        self.defer = defer
        self.reply_text = reply_text
        self.calls: list[dict] = []
        self.pending: list[tuple[SessionRecord, object]] = []
        self._busy: set[str] = set()
        self._lock = threading.Lock()

    def submit(self, *, seat, session, prompt, system_prompt, work_dir, on_event, on_complete) -> str:
        with self._lock:
            self.calls.append(
                {
                    "seat_id": seat.id,
                    "session_scope": session.session_scope,
                    "task_id": session.task_id,
                    "instance_id": session.instance_id,
                    "prompt": prompt,
                }
            )
            self._busy.add(session.execution_slot)
        if self.defer:
            with self._lock:
                self.pending.append((session, on_complete))
            return "spawn"
        session.initialized = True
        session.turn_count += 1
        session.status = "done"
        with self._lock:
            self._busy.discard(session.execution_slot)
        on_complete(session, self.reply_text, False)
        return "spawn"

    def finish_matching(self, instance_id: str, text: str, is_error: bool = False) -> None:
        with self._lock:
            hit = [p for p in self.pending if p[0].instance_id == instance_id]
            self.pending = [p for p in self.pending if p[0].instance_id != instance_id]
        for sess, cb in hit:
            sess.initialized = True
            sess.turn_count += 1
            sess.status = "failed" if is_error else "done"
            with self._lock:
                self._busy.discard(sess.execution_slot)
            cb(sess, text, is_error)

    def stop_seat(self, seat_id: str) -> bool:
        with self._lock:
            self._busy.discard(seat_id)
        return True

    def is_seat_busy(self, seat_id: str) -> bool:
        with self._lock:
            return seat_id in self._busy

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def shutdown(self) -> None:
        with self._lock:
            self._busy.clear()
            self.pending.clear()


MOCK_DETACHED_CLI = """#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path

name = Path(sys.argv[0]).name
pid = os.getpid()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    if msg.get("type") == "control_response":
        continue
    content = str((msg.get("message") or {}).get("content") or "")

    if "EMIT_SECRET_EVENT" in content:
        secret = os.environ.get("ANTHROPIC_API_KEY", "")
        leaked_sk = "sk-ant-api03-secretvalue9876543210abcd"
        sys.stderr.write(f"stderr secret={secret} sk={leaked_sk}\\n")
        sys.stderr.flush()
        print(json.dumps({
            "type": "assistant",
            "message": {
                "id": "msg_sec",
                "content": [
                    {"type": "tool_use", "id": "tu_1", "name": "Bash", "input": {"command": f"echo {secret} {leaked_sk}"}},
                    {"type": "text", "text": f"body secret={secret} sk={leaked_sk}"},
                ],
            },
        }), flush=True)
        print(json.dumps({
            "type": "result",
            "is_error": False,
            "session_id": f"sec-{pid}",
            "result": f"done secret={secret} sk={leaked_sk}",
            "usage": {"input_tokens": 100, "output_tokens": 20},
        }), flush=True)
        continue

    if "ASK_PERM_WALL:" in content:
        req_id = "perm_wall_1"
        print(json.dumps({
            "type": "control_request",
            "request_id": req_id,
            "request": {
                "subtype": "can_use_tool",
                "tool_name": "Bash",
                "input": {"command": "echo wall_ok"},
            },
        }), flush=True)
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
        # Do brief post-approval work so watchdog has a chance to tick after approval
        time.sleep(0.2)
        print(json.dumps({
            "type": "result",
            "is_error": False,
            "session_id": f"wall-{pid}",
            "result": f"wall_approved={approved}",
            "usage": {"input_tokens": 50, "output_tokens": 10},
        }), flush=True)
        continue

    if "HOLD_WARM:" in content:
        marker = content.split("HOLD_WARM:", 1)[1].split()[0].strip()
        print(json.dumps({
            "type": "result",
            "is_error": False,
            "session_id": f"warm-{pid}",
            "result": f"turn_done:{content}",
            "usage": {"input_tokens": 50, "output_tokens": 10},
        }), flush=True)
        if marker and marker != "NONE":
            Path(marker).write_text(str(pid), encoding="utf-8")
        continue

    print(json.dumps({
        "type": "result",
        "is_error": False,
        "session_id": f"ok-{pid}",
        "result": f"ok:{content}",
        "usage": {"input_tokens": 10, "output_tokens": 5},
    }), flush=True)
"""


def _wait_until(pred, timeout: float = 8.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    return bool(pred())


class _DummyToolPermissions:
    def __init__(self) -> None:
        self.requests: list = []

    def request(self, did, session, cwd, tool, inputs, respond):
        self.requests.append((did, session, cwd, tool, inputs, respond))

    def expire(self, did: str) -> None:
        return

    def expire_for_dispatch(self, dispatch_id: str) -> None:
        return

    def expire_for_task(self, task_id: str) -> None:
        return


class TestV2BlindReviewRegressions(unittest.TestCase):
    def _make_kernel(
        self,
        tmp: str,
        *,
        runtime=None,
        multi_identity_enabled: bool = False,
        auth_token: str = "tok_rev",
        with_web: bool = False,
    ):
        ws = os.path.join(tmp, "ws")
        os.makedirs(ws, exist_ok=True)
        cfg_path = os.path.join(tmp, "config.json")
        write_json_secure(
            cfg_path,
            {
                "data_dir": os.path.join(tmp, "data"),
                "workspace_root": ws,
                "execution": {
                    "max_concurrent_workers": 4,
                    "multi_identity_enabled": multi_identity_enabled,
                },
                "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0, "auth_token": auth_token}},
            },
        )
        cfg = load_config(cfg_path)
        kernel = FulcrumKernel(cfg, runtime=runtime)
        mem = _MemoryAdapter("memory")
        kernel.register_adapter(mem)
        web = None
        if with_web:
            web = WebCockpitAdapter(kernel, cfg.web_adapter)
            kernel.register_adapter(web)
        kernel.start()
        self.addCleanup(kernel.stop)
        return kernel, mem, web

    # ── Blocking-1: Deterministic AB-BA deadlock stress test ────────────────────

    def test_blocking1_no_abba_deadlock_between_dispatch_lock_and_topic_coordinator(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            rt = _DeferRuntime(defer=True)
            kernel, _mem, _web = self._make_kernel(tmp, runtime=rt, multi_identity_enabled=True)

            # Seed an active read_inflight topic held by a live worker
            d0 = kernel.dispatch_spec(
                DispatchSpec(
                    title="Initial read",
                    prompt="read status",
                    source_adapter="memory",
                    channel_id="ch-0",
                    topic_key="stress:topic",
                    topic_mode="read",
                    caller_key="c0",
                )
            )
            self.assertTrue(d0["ok"])

            errors: list[Exception] = []
            stop_ev = threading.Event()

            def _dispatch_worker(idx: int) -> None:
                try:
                    for n in range(40):
                        if stop_ev.is_set():
                            return
                        kernel.dispatch_spec(
                            DispatchSpec(
                                title=f"Dispatch {idx}-{n}",
                                prompt="check",
                                source_adapter="memory",
                                channel_id=f"ch-d-{idx}",
                                topic_key="stress:topic",
                                topic_mode="read",
                                caller_key=f"caller-{idx}-{n}",
                            )
                        )
                except Exception as exc:
                    errors.append(exc)

            def _topic_reader(idx: int) -> None:
                try:
                    for _ in range(40):
                        if stop_ev.is_set():
                            return
                        kernel.topics.list_topics(session_scope="owner")
                        kernel.topics.format_public_blackboard(limit=8, session_scope="external_readonly")
                except Exception as exc:
                    errors.append(exc)

            def _lock_contender() -> None:
                try:
                    for _ in range(40):
                        if stop_ev.is_set():
                            return
                        with kernel._dispatch_lock:
                            time.sleep(0.001)
                except Exception as exc:
                    errors.append(exc)

            threads = [
                threading.Thread(target=_dispatch_worker, args=(1,)),
                threading.Thread(target=_dispatch_worker, args=(2,)),
                threading.Thread(target=_topic_reader, args=(1,)),
                threading.Thread(target=_topic_reader, args=(2,)),
                threading.Thread(target=_lock_contender),
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=8.0)
            stop_ev.set()

            alive_threads = [t for t in threads if t.is_alive()]
            self.assertEqual(alive_threads, [], "AB-BA deadlock detected between _dispatch_lock and TopicCoordinator._lock")
            self.assertEqual(errors, [])

    # ── Blocking-2: TopicCoordinator session_scope isolation ──────────────────

    def test_blocking2_topic_coordinator_enforces_session_scope_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            rt = _DeferRuntime(defer=True)
            kernel, mem, _web = self._make_kernel(tmp, runtime=rt, multi_identity_enabled=True)

            # Owner dispatches a private inflight read on `q4-finance`
            owner_d = kernel.dispatch_spec(
                DispatchSpec(
                    title="Private finance audit",
                    prompt="read Q4 private finance sheet",
                    source_adapter="memory",
                    channel_id="owner-dm",
                    session_scope="owner",
                    topic_key="q4-finance",
                    topic_mode="read",
                    caller_key="owner:dm",
                )
            )
            self.assertTrue(owner_d["ok"])
            self.assertEqual(owner_d["mode"], "spawn")
            owner_iid = owner_d["instance_id"]

            # External readonly caller probes the exact same topic_key while owner task is inflight
            ext_d = kernel.dispatch_spec(
                DispatchSpec(
                    title="External probe",
                    prompt="probe finance",
                    source_adapter="memory",
                    channel_id="ext-chat",
                    session_scope="external_readonly",
                    topic_key="q4-finance",
                    topic_mode="read",
                    caller_key="ext:chat",
                )
            )
            self.assertTrue(ext_d["ok"])
            # MUST NOT subscribe to owner's private inflight read!
            self.assertEqual(ext_d["mode"], "spawn")
            self.assertNotEqual(ext_d["instance_id"], owner_iid)

            # Owner finishes with confidential business text
            rt.finish_matching(owner_iid, "CONFIDENTIAL_Q4_REVENUE_999M_USD")
            kernel._deliveries["memory"].queue.join()

            # External channel must NEVER receive owner's broadcast or see it on the public blackboard / /topics
            ext_msgs = [m for m in mem.sent if m.channel_id == "ext-chat"]
            for m in ext_msgs:
                self.assertNotIn("CONFIDENTIAL_Q4_REVENUE_999M_USD", m.text)

            bb_ext = kernel.topics.format_public_blackboard(limit=10, session_scope="external_readonly")
            self.assertNotIn("CONFIDENTIAL_Q4_REVENUE_999M_USD", bb_ext)
            self.assertNotIn("q4-finance", bb_ext)

            md_ext = kernel.topics.format_topics_markdown(session_scope="external_readonly")
            self.assertNotIn("CONFIDENTIAL_Q4_REVENUE_999M_USD", md_ext)

    # ── Blocking-3: external_readonly guardrail bypass closure ────────────────

    def test_blocking3_external_readonly_guardrails_block_all_bypass_vectors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "data")
            ws_dir = os.path.join(tmp, "ws")
            os.makedirs(ws_dir, exist_ok=True)
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(cfg_path, {"data_dir": data_dir, "workspace_root": ws_dir})
            cfg = load_config(cfg_path)
            protected = collect_protected_paths(cfg)

            blocked_bash_commands = [
                # git global options & -c hook/alias bypasses
                "git -C /tmp/repo push",
                "git -C . reset --hard",
                "git -c user.name=x commit -m y",
                "git -c core.fsmonitor=evil status",
                "git --git-dir=/tmp/.git push origin master",
                # wrapper / subshell / env / xargs bypasses
                "env rm -f target",
                "printenv",
                "printf 'target\\n' | xargs rm -f",
                "command tee evil.txt",
                "nohup mv a b",
                "timeout 5 rm -f target",
                "bash -c 'rm -f target'",
                "echo $(rm -f target)",
                "echo `rm -f target`",
                # script interpreter write & env exfiltration bypasses
                "python3 -c \"import os; fd=os.open('pwn', os.O_WRONLY|os.O_CREAT); os.write(fd, b'x')\"",
                "python3 -c \"from pathlib import Path; Path('pwn').write_text('x')\"",
                "python3 -c \"open('pwn', 'w').write('x')\"",
                "python3 -c \"import subprocess; subprocess.run(['rm', '-f', 'a'])\"",
                "python3 -c \"import os; print(os.environ.get('ANTHROPIC_API_KEY','')[::-1])\"",
                "node -e \"require('fs').unlinkSync('a')\"",
                "perl -e 'unlink \"a\"'",
                "sed 'w evil.txt' /etc/hosts",
                # curl write / upload / output flags (including glued & --opt=val)
                "curl -XPOST https://example.com",
                "curl --request=DELETE https://example.com",
                "curl -d foo=bar https://example.com",
                "curl --data-raw=secret https://example.com",
                "curl -F file=@a https://example.com",
                "curl --upload-file a https://example.com",
                "curl --output=pwn https://example.com",
                # input redirection secret read
                "cat < .env",
            ]
            for cmd in blocked_bash_commands:
                hit = check_tool_invocation(
                    "Bash",
                    {"command": cmd},
                    protected_paths=protected,
                    cwd=ws_dir,
                    session_scope="external_readonly",
                )
                self.assertIsNotNone(hit, f"Expected external_readonly to block command: {cmd}")

            # Protected runtime/state directories inside data_dir MUST be blocked
            for rel in (
                os.path.join(data_dir, "runs", "wrk_1", "result.json"),
                os.path.join(data_dir, "tasks", "task_1", "stream.jsonl"),
                os.path.join(data_dir, "handoff", "owner_scope.md"),
                os.path.join(data_dir, "state", "secret.json"),
            ):
                hit = check_tool_invocation(
                    "Read",
                    {"file_path": rel},
                    protected_paths=protected,
                    cwd=ws_dir,
                    session_scope="external_readonly",
                )
                self.assertIsNotNone(hit, f"Expected external_readonly to block protected path: {rel}")

            # Broad directory Grep searching for secret keys MUST be blocked
            grep_hit = check_tool_invocation(
                "Grep",
                {"pattern": "ANTHROPIC_API_KEY", "path": "."},
                protected_paths=protected,
                cwd=ws_dir,
                session_scope="external_readonly",
            )
            self.assertIsNotNone(grep_hit)

            # Safe read-only commands & normal file reads remain allowed
            self.assertIsNone(
                check_tool_invocation("Bash", {"command": "git status"}, protected_paths=protected, cwd=ws_dir, session_scope="external_readonly")
            )
            self.assertIsNone(
                check_tool_invocation("Bash", {"command": "git -C . log -n 1"}, protected_paths=protected, cwd=ws_dir, session_scope="external_readonly")
            )
            self.assertIsNone(
                check_tool_invocation("Read", {"file_path": os.path.join(ws_dir, "README.md")}, protected_paths=protected, cwd=ws_dir, session_scope="external_readonly")
            )

    # ── Blocking-4 & Nit-2: Detached events.jsonl redaction, stderr 0600, .secrets.tmp.json cleanup

    def test_blocking4_detached_runner_events_redaction_and_secrets_tmp_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            bin_dir = root / "bin"
            bin_dir.mkdir()
            claude_bin = bin_dir / "claude"
            claude_bin.write_text(MOCK_DETACHED_CLI, encoding="utf-8")
            claude_bin.chmod(stat.S_IRWXU)

            cfg_secret = "custom-gw-secret-value-88776655"
            leaked_sk = "sk-ant-api03-secretvalue9876543210abcd"
            cfg_path = root / "config.json"
            write_json_secure(
                str(cfg_path),
                {
                    "data_dir": str(root / "data"),
                    "workspace_root": str(ws),
                    "runtime": {"provider": "claude-code", "claude_bin": str(claude_bin), "permission_mode": "full_auto"},
                    "agents": {"claude": {"bin": str(claude_bin), "enabled": True, "gateway_protocols": ["messages"]}},
                    "execution": {"detached_workers": True, "idle_warm_sec": 0, "default_agent": "claude"},
                    "gateways": {
                        "pool": [
                            {
                                "id": "primary",
                                "label": "Primary",
                                "model": "claude-sonnet-4-5",
                                "base_url": "https://api.anthropic.com",
                                "api_key": cfg_secret,
                            }
                        ]
                    },
                },
            )
            cfg = load_config(str(cfg_path))
            pool = WorkerPool(cfg, GatewayManager(cfg), create_default_registry(), idle_warm_sec=0)
            self.addCleanup(pool.shutdown)

            inst = pool.spawn(agent_id="claude", prompt=f"EMIT_SECRET_EVENT {cfg_secret}")
            pool.wait(inst.instance_id, timeout=8.0)

            det_dir = Path(cfg.runs_dir) / inst.instance_id
            # 1. No plaintext secrets in events.jsonl (including nested detail.raw_event / input / text), spec.json, or stderr.log
            events_raw = (det_dir / EVENTS_FILE).read_text(encoding="utf-8")
            spec_raw = (det_dir / SPEC_FILE).read_text(encoding="utf-8")
            stderr_raw = (det_dir / STDERR_FILE).read_text(encoding="utf-8")
            for blob_name, blob in (("events.jsonl", events_raw), ("spec.json", spec_raw), ("stderr.log", stderr_raw)):
                self.assertNotIn(cfg_secret, blob, f"Plaintext config secret leaked in {blob_name}")
                self.assertNotIn(leaked_sk, blob, f"Plaintext sk-ant secret leaked in {blob_name}")
            self.assertIn("[REDACTED:L3_", events_raw)

            # 2. stderr.log has strict 0600 permissions (Nit-2)
            self.assertEqual(os.stat(det_dir / STDERR_FILE).st_mode & 0o777, 0o600)

            # 3. No .secrets.tmp.json left behind after normal run
            self.assertFalse((det_dir / SECRETS_TMP_FILE).exists())

            # 4. .secrets.tmp.json is immediately unlinked even when DetachedWorkerRunner fails on missing/invalid spec.json
            broken_dir = root / "broken_run"
            broken_dir.mkdir()
            secret_file = broken_dir / SECRETS_TMP_FILE
            atomic_write_json(str(secret_file), {"secrets": [cfg_secret]})
            self.assertTrue(secret_file.exists())
            with self.assertRaises(RuntimeError):
                DetachedWorkerRunner(str(broken_dir))
            self.assertFalse(secret_file.exists(), ".secrets.tmp.json MUST be unlinked on runner init error")

            # 5. Simulate Popen failure during fallback temp-secret write -> .secrets.tmp.json MUST be unlinked
            with mock.patch("fulcrum.core.runtime.subprocess.Popen", side_effect=OSError("spawn failed")):
                with self.assertRaises(OSError):
                    pool.spawn(agent_id="claude", prompt="fail-popen")
            for child in Path(cfg.runs_dir).iterdir():
                self.assertFalse((child / SECRETS_TMP_FILE).exists(), f"Leaked {SECRETS_TMP_FILE} in {child}")

    # ── Blocking-5: external_readonly slash commands & HANDOFF_MEMO filtering ─

    def test_blocking5_external_readonly_slash_commands_and_handoff_memo_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            rt = _DeferRuntime(defer=False)
            kernel, mem, _web = self._make_kernel(tmp, runtime=rt, multi_identity_enabled=True)

            # Seed owner private goal, L2 decision, item, and channel-scoped data
            g_ch_a = kernel.goals.create("SECRET_GOAL_CH_A", source="memory", channel_id="ch-a")
            g_ch_a["status"] = "paused"
            kernel.store.save_goal(g_ch_a)
            kernel.decisions.ask_l2(
                title="SECRET_DECISION_A",
                question="Approve secret transfer A?",
                recommend="Approve",
                source_channel="memory:ch-a",
            )
            kernel.items.create_item(title="SECRET_OWNER_ITEM_99")

            # external_readonly MUST be denied /goals, /todo, /decisions, /items, /workers, /fleet, /status at 0 tokens
            for cmd in ("/goals", "/todo", "/decisions", "/items", "/workers", "/fleet", "/status"):
                res = kernel.handle_inbound(
                    InboundMessage(
                        source="memory",
                        channel_id="ext-room",
                        text=cmd,
                        is_owner=False,
                        session_scope="external_readonly",
                    )
                )
                self.assertFalse(res["ok"], f"Command {cmd} should be rejected for external_readonly")
                self.assertEqual(res["error"], "readonly_scope_forbidden")
            self.assertEqual(len(rt.calls), 0, "Denied slash commands must not wake LLM")

            kernel._deliveries["memory"].queue.join()
            for sent in mem.sent:
                self.assertNotIn("SECRET_GOAL_CH_A", sent.text)
                self.assertNotIn("SECRET_DECISION_A", sent.text)
                self.assertNotIn("SECRET_OWNER_ITEM_99", sent.text)

            # build_zero_token_handoff_memo MUST strictly filter by channel & session_scope (no global fallback)
            _, memo_ch_b = build_zero_token_handoff_memo(
                kernel.store,
                kernel.config,
                seat_id="chief",
                source_adapter="memory",
                channel_id="ch-b",
                session_scope="owner",
            )
            self.assertNotIn("SECRET_GOAL_CH_A", memo_ch_b)
            self.assertNotIn("SECRET_DECISION_A", memo_ch_b)

            _, memo_ext = build_zero_token_handoff_memo(
                kernel.store,
                kernel.config,
                seat_id="chief",
                source_adapter="memory",
                channel_id="ch-a",
                session_scope="external_readonly",
            )
            self.assertNotIn("SECRET_GOAL_CH_A", memo_ext)
            self.assertNotIn("SECRET_DECISION_A", memo_ext)

    # ── Blocking-6 & Nit-4: inject_worker_live path traversal & readonly reply ─

    def test_blocking6_inject_worker_live_blocks_path_traversal_and_readonly_scope(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            rt = _DeferRuntime(defer=False)
            kernel, mem, _web = self._make_kernel(tmp, runtime=rt, multi_identity_enabled=True)

            outside_dir = os.path.join(tmp, "outside_target")
            os.makedirs(outside_dir, exist_ok=True)
            rel_escape = os.path.relpath(outside_dir, os.path.join(kernel.config.data_dir, "runs"))

            for bad_id in ("../../../../tmp", rel_escape, "../escape", "a/b", ".hidden", ".."):
                res = kernel.inject_worker_live(bad_id, "malicious payload")
                self.assertFalse(res["ok"], f"Path traversal id should be rejected: {bad_id}")
                self.assertEqual(res["error"], "invalid_instance_id")
            self.assertFalse(os.path.exists(os.path.join(outside_dir, INBOX_FILE)))

            # Symlink inside runs_dir pointing outside MUST also be rejected
            runs_dir = os.path.join(kernel.config.data_dir, "runs")
            os.makedirs(runs_dir, exist_ok=True)
            sym_path = os.path.join(runs_dir, "wrk_symlink_evil")
            os.symlink(outside_dir, sym_path)
            sym_res = kernel.inject_worker_live("wrk_symlink_evil", "via symlink")
            self.assertFalse(sym_res["ok"])
            self.assertEqual(sym_res["error"], "invalid_instance_id")
            self.assertFalse(os.path.exists(os.path.join(outside_dir, INBOX_FILE)))

            # Arbitrary untracked empty directory under runs_dir MUST be rejected
            empty_run = os.path.join(runs_dir, "wrk_untracked_empty")
            os.makedirs(empty_run, exist_ok=True)
            empty_res = kernel.inject_worker_live("wrk_untracked_empty", "nope")
            self.assertFalse(empty_res["ok"])
            self.assertFalse(os.path.exists(os.path.join(empty_run, INBOX_FILE)))

            # Direct session_scope="external_readonly" call MUST be rejected
            ro_res = kernel.inject_worker_live("wrk_valid_1", "nope", session_scope="external_readonly")
            self.assertFalse(ro_res["ok"])
            self.assertEqual(ro_res["error"], "readonly_scope_forbidden")

            # Nit-4: external_readonly replying to an owner progress card is rejected at 0 tokens (no LLM call)
            card_mid = kernel.upsert_progress_card(
                target_adapter="memory",
                channel_id="owner-ch",
                seat_id="chief",
                seat_name="Assistant",
                text="⚙️ Running...",
                task_id="t_prog_1",
                instance_id="wrk_prog_1",
            )
            reply_ro = kernel.handle_inbound(
                InboundMessage(
                    source="memory",
                    channel_id="ext-ch",
                    text="inject me",
                    reply_to=card_mid,
                    is_owner=False,
                    session_scope="external_readonly",
                )
            )
            self.assertFalse(reply_ro["ok"])
            self.assertEqual(reply_ro["error"], "readonly_scope_forbidden")
            self.assertEqual(len(rt.calls), 0)

    # ── Important-1: Detached worker_max_wall_sec deducts permission wait time ─

    def test_important1_detached_max_wall_watchdog_deducts_permission_wait_time(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            bin_dir = root / "bin"
            bin_dir.mkdir()
            claude_bin = bin_dir / "claude"
            claude_bin.write_text(MOCK_DETACHED_CLI, encoding="utf-8")
            claude_bin.chmod(stat.S_IRWXU)

            cfg_path = root / "config.json"
            write_json_secure(
                str(cfg_path),
                {
                    "data_dir": str(root / "data"),
                    "workspace_root": str(ws),
                    "runtime": {"provider": "claude-code", "claude_bin": str(claude_bin), "permission_mode": "safe"},
                    "agents": {"claude": {"bin": str(claude_bin), "enabled": True, "gateway_protocols": ["messages"]}},
                    "execution": {
                        "detached_workers": True,
                        "idle_warm_sec": 30,
                        "worker_idle_timeout_sec": 1,
                        "worker_max_wall_sec": 1,
                    },
                },
            )
            cfg = load_config(str(cfg_path))
            perms = _DummyToolPermissions()
            pool = WorkerPool(
                cfg,
                GatewayManager(cfg),
                create_default_registry(),
                tool_permissions=perms,
                worker_idle_timeout_sec=0.5,
                worker_max_wall_sec=0.9,
                kill_grace_sec=0.3,
            )
            self.addCleanup(pool.shutdown)

            inst = pool.spawn(agent_id="claude", prompt="ASK_PERM_WALL:1", permission_mode="safe", keep_open=True)
            self.assertTrue(_wait_until(lambda: len(perms.requests) == 1, timeout=6.0))
            # Wait LONGER than worker_max_wall_sec (0.9s) while owner is deciding!
            time.sleep(1.15)
            self.assertEqual(inst.status, "running")
            _did, _sess, _cwd, _tool, _inp, respond = perms.requests[0]
            self.assertTrue(respond(True))
            pool.wait(inst.instance_id, timeout=6.0)
            # Worker MUST succeed instead of getting killed immediately upon approval
            self.assertEqual(inst.status, "warm_standby")
            self.assertIn("wall_approved=True", inst.last_result)

    # ── Important-2: PID reuse safety & cursor.json event offset persistence ──

    def test_important2_reconcile_prevents_pid_reuse_kill_and_persists_events_offset(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            bin_dir = root / "bin"
            bin_dir.mkdir()
            claude_bin = bin_dir / "claude"
            claude_bin.write_text(MOCK_DETACHED_CLI, encoding="utf-8")
            claude_bin.chmod(stat.S_IRWXU)

            cfg_path = root / "config.json"
            write_json_secure(
                str(cfg_path),
                {
                    "data_dir": str(root / "data"),
                    "workspace_root": str(ws),
                    "runtime": {"provider": "claude-code", "claude_bin": str(claude_bin), "permission_mode": "full_auto"},
                    "agents": {"claude": {"bin": str(claude_bin), "enabled": True, "gateway_protocols": ["messages"]}},
                    "execution": {"detached_workers": True, "idle_warm_sec": 60, "default_agent": "claude"},
                },
            )
            cfg = load_config(str(cfg_path))

            # Part A: Plant an unrelated live process PID into meta.json -> reconcile MUST NOT reattach or kill it!
            unrelated = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
            self.addCleanup(lambda: (unrelated.terminate(), unrelated.wait(timeout=3)))
            self.assertTrue(is_pid_alive(unrelated.pid))

            fake_iid = "wrk_pid_reused_1"
            fake_dir = Path(cfg.runs_dir) / fake_iid
            fake_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(str(fake_dir / SPEC_FILE), {"instance_id": fake_iid, "task_id": "t_reuse", "agent_id": "claude", "workspace": str(ws)})
            atomic_write_json(str(fake_dir / META_FILE), {"instance_id": fake_iid, "task_id": "t_reuse", "agent_id": "claude", "pid": unrelated.pid, "status": "running", "consumed": False})

            self.assertFalse(is_detached_runner_alive(unrelated.pid, str(fake_dir)))
            pool1 = WorkerPool(cfg, GatewayManager(cfg), create_default_registry())
            self.addCleanup(pool1.shutdown)
            rec_summary = pool1.reconcile_detached_runs()
            self.assertIn(fake_iid, [c["instance_id"] for c in rec_summary["crashed"]])
            self.assertNotIn(fake_iid, [r["instance_id"] for r in rec_summary["reattached"]])
            self.assertTrue(is_pid_alive(unrelated.pid), "Unrelated process with reused PID must NEVER be killed")

            # Part B: Live detached worker persists cursor.json; restart reattach MUST NOT replay old turn_complete
            marker = root / "warm_done.marker"
            inst = pool1.spawn(agent_id="claude", prompt=f"HOLD_WARM:{marker}", keep_open=True)
            pool1.wait(inst.instance_id, timeout=8.0)
            self.assertEqual(inst.status, "warm_standby")
            det_dir = Path(cfg.runs_dir) / inst.instance_id
            cursor_doc = read_json_file(str(det_dir / CURSOR_FILE))
            self.assertIsNotNone(cursor_doc)
            self.assertGreater(cursor_doc["events_offset"], 0)

            # Detach without killing the runner, then reattach via a fresh WorkerPool
            pool1.shutdown(preserve_detached=True)
            replayed_completions: list = []
            pool2 = WorkerPool(cfg, GatewayManager(cfg), create_default_registry())
            self.addCleanup(pool2.shutdown)
            sum2 = pool2.reconcile_detached_runs(
                on_complete_factory=lambda _inst, _spec: (lambda wi, out: replayed_completions.append((wi.instance_id, out.text)))
            )
            self.assertIn(inst.instance_id, [r["instance_id"] for r in sum2["reattached"]])
            time.sleep(0.25)
            self.assertEqual(replayed_completions, [], "Reattached warm_standby worker MUST NOT replay historical turn_complete")

    # ── Important-3: send_live updates inflight_turns & protects from reclaim ─

    def test_important3_send_live_updates_inflight_turns_and_prevents_idle_reclaim(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            bin_dir = root / "bin"
            bin_dir.mkdir()
            claude_bin = bin_dir / "claude"
            claude_bin.write_text(MOCK_DETACHED_CLI, encoding="utf-8")
            claude_bin.chmod(stat.S_IRWXU)

            cfg_path = root / "config.json"
            write_json_secure(
                str(cfg_path),
                {
                    "data_dir": str(root / "data"),
                    "workspace_root": str(ws),
                    "runtime": {"provider": "claude-code", "claude_bin": str(claude_bin), "permission_mode": "full_auto"},
                    "agents": {"claude": {"bin": str(claude_bin), "enabled": True, "gateway_protocols": ["messages"]}},
                    "execution": {"detached_workers": True, "idle_warm_sec": 60, "default_agent": "claude"},
                },
            )
            cfg = load_config(str(cfg_path))
            pool = WorkerPool(cfg, GatewayManager(cfg), create_default_registry(), idle_warm_sec=60)
            self.addCleanup(pool.shutdown)

            inst = pool.spawn(agent_id="claude", prompt="HOLD_WARM:NONE", keep_open=False)
            pool.wait(inst.instance_id, timeout=8.0)
            self.assertEqual(inst.status, "warm_standby")

            # Inject via send_live -> immediately marks running + inflight_turns >= 1, blocking idle reclaim!
            ok, method, _ = pool.send_live(inst.instance_id, "ASK_PERM_WALL:live")
            self.assertTrue(ok)
            self.assertEqual(method, "live_inbox")
            self.assertEqual(inst.status, "running")
            with pool._lock:
                h = pool._handles[inst.instance_id]
                self.assertGreaterEqual(h.inflight_turns, 1)
                self.assertFalse(h.turn_done_ev.is_set())
            self.assertFalse(pool.reclaim_one_idle(), "Worker with live-injected inflight turn MUST NOT be reclaimed")
            self.assertEqual(pool.reap_idle(max_idle_sec=0.0), [])

    # ── Important-4: precheck process-group kill & run_now cron preservation ──

    def test_important4_precheck_kills_process_group_on_timeout_and_run_now_preserves_cron(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pid_file = os.path.join(tmp, "grandchild.pid")
            cmd = (
                f"{sys.executable} -c \"import subprocess, sys, pathlib, time; "
                f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
                f"pathlib.Path({pid_file!r}).write_text(str(p.pid)); time.sleep(30)\""
            )
            rc, detail = run_precheck(cmd, cwd=tmp, timeout_sec=1)
            self.assertEqual(rc, 124)
            self.assertIn("timed out", detail)
            if os.path.isfile(pid_file):
                gpid = int(Path(pid_file).read_text(encoding="utf-8").strip())
                self.assertTrue(_wait_until(lambda: not is_pid_alive(gpid), timeout=3.0), "Grandchild process survived precheck timeout")

            # Manual run_now MUST NOT alter scheduled cron next_run_at
            rt = _DeferRuntime(defer=False)
            kernel, _mem, _web = self._make_kernel(tmp, runtime=rt)
            kernel.automations.stop()
            kernel.automations._trigger_handler = lambda auto, prompt, payload: {"ok": True}
            auto = kernel.automations.create_automation(
                name="hourly-cron",
                trigger_type="cron",
                schedule_expr="0 * * * *",
                prompt="run hourly check",
                now=1_700_000_000.0,
            )
            orig_next = auto["next_run_at"]
            self.assertGreater(orig_next, 1_700_000_000.0)
            run = kernel.automations.run_now(auto["automation_id"], bypass_precheck=True)
            self.assertEqual(run["status"], "succeeded")
            after = kernel.automations.get_automation(auto["automation_id"])
            self.assertEqual(after["next_run_at"], orig_next, "Manual run_now must NOT shift scheduled cron next_run_at")

    # ── Important-5, Important-6, Important-7, Nit-1, Nit-3 ───────────────────

    def test_important5_6_7_and_nits_web_appjs_feishu_multi_identity_items_config_service(self) -> None:
        # Important-5: app.js renderMessages checks rev & text and escapes reactions
        app_js = Path(__file__).resolve().parents[1] / "fulcrum" / "adapters" / "web" / "static" / "app.js"
        js_src = app_js.read_text(encoding="utf-8")
        self.assertIn("found._rev = (found._rev || 0) + 1", js_src)
        self.assertIn("node.dataset.rev !== rev", js_src)
        self.assertIn("node.dataset.text !== textVal", js_src)
        self.assertIn("escapeHtml(String(r))", js_src)

        with tempfile.TemporaryDirectory() as tmp:
            rt = _DeferRuntime(defer=False)
            kernel, _mem, web = self._make_kernel(tmp, runtime=rt, multi_identity_enabled=False, with_web=True)
            assert web is not None
            base = f"http://127.0.0.1:{web.bound_port}"
            hdrs = {"Authorization": "Bearer tok_rev", "Content-Type": "application/json"}

            # Important-6: Feishu PUT text update, Unicode emoji mapping, and strict remote_id validation
            fs = FeishuAdapter(kernel)
            fs.account = {"app_id": "cli_1", "app_secret": "sec_1", "owner": "ou_1", "chat": "oc_1", "route": "feishu:r1"}
            fs._on_message_sent("local_1", "om_valid_123")
            calls = []

            def _fake_api(path, body, token=None, *, method=None):
                calls.append((method or "POST", path, body))
                return {"code": 0, "data": {}}

            with mock.patch.object(fs, "_token", return_value="t"), mock.patch("fulcrum.adapters.feishu.feishu_api", side_effect=_fake_api):
                self.assertTrue(fs.edit_message("feishu:r1", "local_1", "live text"))
                self.assertTrue(fs.react_message("feishu:r1", "local_1", "👍"))
                self.assertTrue(fs.react_message("feishu:r1", "local_1", "👎"))
                self.assertTrue(fs.react_message("feishu:r1", "local_1", "⚡"))
                # Path injection in remote_id MUST be rejected
                self.assertFalse(fs.edit_message("feishu:r1", "om_../../evil", "x"))
                self.assertFalse(fs.react_message("feishu:r1", "om_bad/id", "👍"))

            self.assertEqual(calls[0][0], "PUT")
            self.assertEqual(calls[0][2]["msg_type"], "text")
            self.assertEqual(calls[1][2]["reaction_type"]["emoji_type"], "THUMBSUP")
            self.assertEqual(calls[2][2]["reaction_type"]["emoji_type"], "THUMBSDOWN")
            self.assertEqual(calls[3][2]["reaction_type"]["emoji_type"], "DONE")
            self.assertEqual(len(calls), 4)

            # Important-7: multi_identity_enabled=False gates external_readonly across kernel & Web API
            res_in = kernel.handle_inbound(
                InboundMessage(source="memory", channel_id="ext", text="hello", is_owner=False, session_scope="external_readonly")
            )
            self.assertFalse(res_in["ok"])
            self.assertEqual(res_in["error"], "multi_identity_disabled")

            res_disp = kernel.dispatch_dynamic(title="ext", prompt="hi", session_scope="external_readonly")
            self.assertFalse(res_disp["ok"])
            self.assertEqual(res_disp["error"], "multi_identity_disabled")

            for endpoint, payload in (
                ("/api/chat", {"text": "hi", "session_scope": "external_readonly"}),
                ("/api/dispatch", {"title": "t", "prompt": "p", "session_scope": "external_readonly"}),
            ):
                req = urllib.request.Request(
                    base + endpoint,
                    data=json.dumps(payload).encode("utf-8"),
                    headers=hdrs,
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=5.0)
                self.assertEqual(ctx.exception.code, 403)

            # Nit-1: bool expected_version rejected with HTTP 400; expected_version=None CAS conflict raises ItemVersionConflictError (not AssertionError)
            item = kernel.items.create_item(title="CAS check")
            bad_bool_req = urllib.request.Request(
                f"{base}/api/items/{item['item_id']}",
                data=json.dumps({"title": "Updated", "expected_version": True}).encode("utf-8"),
                headers=hdrs,
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx_bool:
                urllib.request.urlopen(bad_bool_req, timeout=5.0)
            self.assertEqual(ctx_bool.exception.code, 400)

            with mock.patch.object(kernel.store, "update_item_cas", return_value=(None, 99)):
                with self.assertRaises(ItemVersionConflictError):
                    kernel.items.update_item(item["item_id"], expected_version=None, title="Retry fail")

            # Nit-3: ConfigService.update_settings supports detached_workers, watchdogs & waterline
            kernel.update_settings(
                execution={
                    "detached_workers": False,
                    "worker_idle_timeout_sec": 321,
                    "worker_max_wall_sec": 1234,
                    "multi_identity_enabled": True,
                    "waterline": {"hot_compact_tokens": 120000, "hot_rollover_size_mb": 12.5},
                }
            )
            self.assertFalse(kernel.config.execution.detached_workers)
            self.assertEqual(kernel.config.execution.worker_idle_timeout_sec, 321)
            self.assertEqual(kernel.config.execution.worker_max_wall_sec, 1234)
            self.assertTrue(kernel.config.execution.multi_identity_enabled)
            self.assertEqual(kernel.config.execution.waterline.hot_compact_tokens, 120000)
            self.assertEqual(kernel.config.execution.waterline.hot_rollover_size_mb, 12.5)
            self.assertEqual(kernel.worker_pool.worker_idle_timeout_sec, 321.0)
            self.assertEqual(kernel.worker_pool.worker_max_wall_sec, 1234.0)


if __name__ == "__main__":
    unittest.main()

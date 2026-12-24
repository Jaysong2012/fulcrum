"""Unit and integration tests for Phase 3: SessionScope isolation & TopicCoordinator middleware."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.cli_adapters.base import LaunchSpec
from fulcrum.core.cli_adapters.claude import ClaudeCodeAdapter
from fulcrum.core.cli_adapters.codex import CodexAdapter
from fulcrum.core.cli_adapters.gemini import GeminiCliAdapter
from fulcrum.core.guardrails import check_tool_invocation, write_claude_pretool_hook
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import BaseAgentRuntime
from fulcrum.core.store import StateStore
from fulcrum.core.topic_coordinator import TopicCoordinator
from fulcrum.core.types import DispatchSpec, InboundMessage, OutboundMessage, SessionRecord, StreamEvent
from fulcrum.core.waterline import build_handoff_scope_key, write_handoff_memo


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


class _RecordingRuntime(BaseAgentRuntime):
    """Deterministic in-memory runtime capturing seat permissions, prompts, and deferred completions."""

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
                    "permission_mode": seat.permission_mode,
                    "session_scope": session.session_scope,
                    "task_id": session.task_id,
                    "instance_id": session.instance_id,
                    "prompt": prompt,
                    "system_prompt": system_prompt,
                    "work_dir": work_dir,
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

    def finish_all(self, text: str = "", is_error: bool = False) -> None:
        with self._lock:
            batch = list(self.pending)
            self.pending.clear()
        for sess, cb in batch:
            sess.initialized = True
            sess.turn_count += 1
            sess.status = "failed" if is_error else "done"
            with self._lock:
                self._busy.discard(sess.execution_slot)
            cb(sess, text or self.reply_text, is_error)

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


class TopicCoordinatorUnitTests(unittest.TestCase):
    def test_inflight_read_subscription_reuse_and_multi_subscriber_broadcast(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(os.path.join(tmp, "fulcrum.db"))
            self.addCleanup(store.close)
            alive = {"wrk_reader_1"}
            broadcasts: list[tuple[str, dict, str]] = []
            coord = TopicCoordinator(
                store,
                is_holder_alive=lambda hid: hid in alive,
                extra_secrets_provider=lambda: ["super-secret-token-9999"],
                on_broadcast=lambda tk, sub, text: broadcasts.append((tk, sub, text)),
            )

            # 1st caller acquires inflight read slot
            r1 = coord.coordinate(
                topic_key="repo:fulcrum:ci-status",
                mode="read",
                caller_key="owner:web",
                repo="fulcrum",
                branch="master",
                holder_instance_id="wrk_reader_1",
                channel_id="web:chief",
                adapter_name="web",
            )
            self.assertEqual(r1.decision, "proceed")
            self.assertEqual(r1.mode, "read_inflight")

            # 2nd & 3rd callers subscribe without spawning duplicate workers
            r2 = coord.coordinate(
                topic_key="repo:fulcrum:ci-status",
                mode="read",
                caller_key="ext:feishu:u1",
                holder_instance_id="wrk_reader_2",
                channel_id="feishu:c1",
                adapter_name="feishu",
            )
            r3 = coord.coordinate(
                topic_key="repo:fulcrum:ci-status",
                mode="read",
                caller_key="ext:wechat:u2",
                holder_instance_id="wrk_reader_3",
                channel_id="wechat:c2",
                adapter_name="wechat",
            )
            self.assertEqual(r2.decision, "subscribed_inflight")
            self.assertEqual(r2.holder_instance_id, "wrk_reader_1")
            self.assertEqual(r2.subscriber_count, 1)
            self.assertEqual(r3.decision, "subscribed_inflight")
            self.assertEqual(r3.subscriber_count, 2)

            # Settling redacts secrets and broadcasts to all subscribers
            settled = coord.settle_topic(
                "repo:fulcrum:ci-status",
                "CI green; leaked key sk-ant-abcdefghijklmnop123456 and super-secret-token-9999",
                ttl_sec=3600,
                holder_instance_id="wrk_reader_1",
            )
            self.assertEqual(len(settled["notified_subscribers"]), 2)
            self.assertEqual(len(broadcasts), 2)
            for tk, sub, body in broadcasts:
                self.assertEqual(tk, "repo:fulcrum:ci-status")
                self.assertNotIn("sk-ant-abcdefghijklmnop123456", body)
                self.assertNotIn("super-secret-token-9999", body)
                self.assertIn("[REDACTED:L3_ANTHROPIC_KEY]", body)
                self.assertIn("[REDACTED:L3_CONFIG_SECRET]", body)
            self.assertEqual(store.list_topic_subscribers("repo:fulcrum:ci-status"), [])

    def test_exclusive_write_lock_parallel_default_and_zombie_lock_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(os.path.join(tmp, "fulcrum.db"))
            self.addCleanup(store.close)
            alive = {"wrk_w1", "wrk_w2"}
            coord = TopicCoordinator(store, is_holder_alive=lambda hid: hid in alive)

            # Default write mode (exclusive_write=False) preserves snapshot-fork parallel writes
            p1 = coord.coordinate(
                topic_key="repo:fulcrum:refactor",
                mode="write",
                caller_key="job1",
                repo="fulcrum",
                branch="feat/a",
                holder_instance_id="wrk_w1",
                exclusive_write=False,
            )
            self.assertEqual(p1.decision, "proceed")
            self.assertEqual(p1.mode, "write_parallel")

            # Acquiring an exclusive write lock blocks subsequent writers on the same topic_key
            w1 = coord.coordinate(
                topic_key="repo:fulcrum:schema",
                mode="write",
                caller_key="job1",
                repo="fulcrum",
                branch="master",
                holder_instance_id="wrk_w1",
                exclusive_write=True,
                lock_ttl_sec=600,
            )
            self.assertEqual(w1.decision, "proceed")
            self.assertEqual(w1.mode, "write_locked")

            w2_blocked = coord.coordinate(
                topic_key="repo:fulcrum:schema",
                mode="write",
                caller_key="job2",
                holder_instance_id="wrk_w2",
                exclusive_write=False,
            )
            self.assertEqual(w2_blocked.decision, "write_locked")
            self.assertEqual(w2_blocked.holder_instance_id, "wrk_w1")

            # Simulate holder crash -> zombie lock self-heals automatically
            alive.discard("wrk_w1")
            w2_recovered = coord.coordinate(
                topic_key="repo:fulcrum:schema",
                mode="write",
                caller_key="job2",
                holder_instance_id="wrk_w2",
                exclusive_write=True,
                lock_ttl_sec=10,
                now=1000.0,
            )
            self.assertEqual(w2_recovered.decision, "proceed")
            self.assertTrue(w2_recovered.recovered_zombie)
            self.assertEqual(w2_recovered.holder_instance_id, "wrk_w2")

            # Simulate TTL expiry -> lock self-heals even if holder callback still says alive
            w3_after_ttl = coord.coordinate(
                topic_key="repo:fulcrum:schema",
                mode="write",
                caller_key="job3",
                holder_instance_id="wrk_w3",
                exclusive_write=True,
                now=1020.0,
            )
            self.assertEqual(w3_after_ttl.decision, "proceed")
            self.assertTrue(w3_after_ttl.recovered_zombie)
            self.assertEqual(w3_after_ttl.holder_instance_id, "wrk_w3")

    def test_public_blackboard_redaction_and_ttl_expiration(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(os.path.join(tmp, "fulcrum.db"))
            self.addCleanup(store.close)
            coord = TopicCoordinator(
                store,
                extra_secrets_provider=lambda: ["custom-gateway-secret-xyz"],
            )
            coord.settle_topic(
                "release:v2",
                "Build passed with ghp_1234567890abcdefghijklmno and custom-gateway-secret-xyz",
                ttl_sec=60,
                now=1000.0,
            )
            coord.settle_topic(
                "stale:topic",
                "Old summary that should expire",
                ttl_sec=5,
                now=1000.0,
            )

            bb_active = coord.format_public_blackboard(limit=8, now=1010.0)
            self.assertIn("release:v2", bb_active)
            self.assertNotIn("stale:topic", bb_active)
            self.assertNotIn("ghp_1234567890abcdefghijklmno", bb_active)
            self.assertNotIn("custom-gateway-secret-xyz", bb_active)
            self.assertIn("[REDACTED:L3_GITHUB_PAT]", bb_active)
            self.assertIn("[REDACTED:L3_CONFIG_SECRET]", bb_active)

            # After both expire, blackboard returns empty string
            self.assertEqual(coord.format_public_blackboard(limit=8, now=1100.0), "")


class ExternalReadonlyAndKernelIntegrationTests(unittest.TestCase):
    def test_readonly_guardrails_and_claude_pretool_hook_execution(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # 1. Structured guardrails checks under external_readonly
            self.assertIsNotNone(
                check_tool_invocation("Edit", {"file_path": os.path.join(tmp, "a.py")}, session_scope="external_readonly")
            )
            self.assertIsNotNone(
                check_tool_invocation("Write", {"file_path": os.path.join(tmp, "a.py")}, session_scope="external_readonly")
            )
            self.assertIsNotNone(
                check_tool_invocation("NotebookEdit", {"notebook_path": os.path.join(tmp, "n.ipynb")}, session_scope="external_readonly")
            )
            self.assertIsNotNone(
                check_tool_invocation("Bash", {"command": "echo hi > out.txt"}, session_scope="external_readonly")
            )
            self.assertIsNotNone(
                check_tool_invocation("Bash", {"command": "rm -f README.md"}, session_scope="external_readonly")
            )
            self.assertIsNotNone(
                check_tool_invocation("Bash", {"command": "git commit -m 'bad'"}, session_scope="external_readonly")
            )
            self.assertIsNotNone(
                check_tool_invocation("Read", {"file_path": os.path.join(tmp, ".env")}, session_scope="external_readonly")
            )
            self.assertIsNotNone(
                check_tool_invocation(
                    "Read",
                    {"file_path": os.path.join(tmp, ".fulcrum", "handoff", "owner.md")},
                    session_scope="external_readonly",
                )
            )
            # Safe read-only tools & commands are allowed
            self.assertIsNone(
                check_tool_invocation("Read", {"file_path": os.path.join(tmp, "README.md")}, session_scope="external_readonly")
            )
            self.assertIsNone(
                check_tool_invocation("Bash", {"command": "git status"}, session_scope="external_readonly")
            )

            # 2. Execute generated Claude PreToolUse readonly hook as a real subprocess
            hook_path = write_claude_pretool_hook(
                os.path.join(tmp, ".claude"),
                protected_paths=[os.path.join(tmp, "config.json")],
                readable_reports=os.path.join(tmp, "reports"),
                session_scope="external_readonly",
            )
            denied_edit = subprocess.run(
                [sys.executable, hook_path],
                input=json.dumps({"tool_name": "Write", "tool_input": {"file_path": "foo.txt"}, "cwd": tmp}),
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(denied_edit.returncode, 2)
            self.assertIn("readonly_write_tool_blocked", denied_edit.stderr)

            denied_secret = subprocess.run(
                [sys.executable, hook_path],
                input=json.dumps({"tool_name": "Read", "tool_input": {"file_path": ".env.local"}, "cwd": tmp}),
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(denied_secret.returncode, 2)
            self.assertIn("readonly_sensitive_file_blocked", denied_secret.stderr)

            allowed_read = subprocess.run(
                [sys.executable, hook_path],
                input=json.dumps({"tool_name": "Read", "tool_input": {"file_path": "README.md"}, "cwd": tmp}),
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(allowed_read.returncode, 0)

            # 3. Adapter-level launch plans force read_only flags even if LaunchSpec requests full_auto
            cl_plan = ClaudeCodeAdapter().build_launch(
                LaunchSpec(prompt="hi", work_dir=tmp, run_dir=tmp, permission_mode="full_auto", session_scope="external_readonly")
            )
            self.assertIn("--disallowedTools", cl_plan.cmd)
            self.assertNotIn("--dangerously-skip-permissions", cl_plan.cmd)

            cx_plan = CodexAdapter().build_launch(
                LaunchSpec(prompt="hi", work_dir=tmp, run_dir=tmp, permission_mode="full_auto", session_scope="external_readonly")
            )
            self.assertIn("read-only", cx_plan.cmd)
            self.assertNotIn("--dangerously-bypass-approvals-and-sandbox", cx_plan.cmd)

            gm_plan = GeminiCliAdapter().build_launch(
                LaunchSpec(prompt="hi", work_dir=tmp, run_dir=tmp, permission_mode="full_auto", session_scope="external_readonly")
            )
            self.assertIn("plan", gm_plan.cmd)
            self.assertNotIn("--yolo", gm_plan.cmd)

    def test_external_readonly_isolation_handoff_blackboard_config_and_l2_guards(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ws = os.path.join(tmp, "ws")
            os.makedirs(ws, exist_ok=True)
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": tmp,
                    "workspace_root": ws,
                    "execution": {"multi_identity_enabled": True, "max_concurrent_workers": 3},
                },
            )
            cfg = load_config(cfg_path)
            self.assertTrue(cfg.execution.multi_identity_enabled)

            # Verify default config has multi_identity_enabled=False
            default_cfg_path = os.path.join(tmp, "default.json")
            write_json_secure(default_cfg_path, {"data_dir": tmp, "workspace_root": ws})
            self.assertFalse(load_config(default_cfg_path).execution.multi_identity_enabled)

            rt = _RecordingRuntime(reply_text="readonly answer")
            kernel = FulcrumKernel(cfg, runtime=rt)
            self.addCleanup(kernel.stop)
            mem = _MemoryAdapter("memory")
            kernel.register_adapter(mem)
            kernel.start()

            # Persist an owner-private HANDOFF_MEMO and an owner-only Goal directly in store
            owner_scope_key = build_handoff_scope_key("chief", "memory", "shared-room")
            write_handoff_memo(tmp, owner_scope_key, "OWNER_PRIVATE_MEMO_XYZ_98765")
            kernel.store.save_goal(
                {
                    "id": "goal_private_1",
                    "brief": "OWNER_PRIVATE_GOAL_SECRET_4321",
                    "boundary": "",
                    "status": "paused",
                    "source": "memory",
                    "channel_id": "shared-room",
                    "tasks": [],
                    "decisions": [],
                    "updated_at": time.time(),
                }
            )

            # Publish a redacted topic summary onto the public blackboard
            kernel.topics.settle_topic(
                "docs:architecture",
                "Architecture summary with sk-ant-secretkey1234567890abcdef",
                ttl_sec=3600,
            )

            # External readonly inbound message on the same channel_id must NOT see owner HANDOFF_MEMO or private goal,
            # MUST receive read_only permission_mode, and ONLY sees redacted public blackboard.
            kernel.handle_inbound(
                InboundMessage(
                    source="memory",
                    channel_id="shared-room",
                    text="What is the architecture status?",
                    sender_id="guest-1",
                    sender_name="Guest",
                    is_owner=False,
                    session_scope="external_readonly",
                )
            )
            ro_calls = [c for c in rt.calls if c["session_scope"] == "external_readonly"]
            self.assertEqual(len(ro_calls), 1)
            ro_call = ro_calls[0]
            self.assertEqual(ro_call["permission_mode"], "read_only")
            self.assertEqual(ro_call["session_scope"], "external_readonly")
            self.assertNotIn("OWNER_PRIVATE_MEMO_XYZ_98765", ro_call["prompt"])
            self.assertNotIn("OWNER_PRIVATE_GOAL_SECRET_4321", ro_call["prompt"])
            self.assertIn("docs:architecture", ro_call["prompt"])
            self.assertNotIn("sk-ant-secretkey1234567890abcdef", ro_call["prompt"])
            self.assertIn("[REDACTED:L3_ANTHROPIC_KEY]", ro_call["prompt"])

            # External readonly DispatchSpec also converges permission_mode to read_only and blocks write topic mode
            blocked_write = kernel.dispatch_spec(
                DispatchSpec(
                    title="Attempt write",
                    prompt="edit code",
                    permission_mode="full_auto",
                    session_scope="external_readonly",
                    topic_key="repo:write-test",
                    topic_mode="write",
                    exclusive_write=True,
                )
            )
            self.assertFalse(blocked_write["ok"])
            self.assertEqual(blocked_write["error"], "readonly_scope_cannot_write")

            ro_dispatch = kernel.dispatch_spec(
                DispatchSpec(
                    title="Readonly audit",
                    prompt="inspect README",
                    permission_mode="full_auto",
                    session_scope="external_readonly",
                    source_adapter="memory",
                    channel_id="guest-room",
                )
            )
            self.assertTrue(ro_dispatch["ok"])
            self.assertEqual(rt.calls[-1]["permission_mode"], "read_only")
            self.assertNotIn("OWNER_PRIVATE_MEMO_XYZ_98765", rt.calls[-1]["prompt"])

            # External readonly MUST NOT mutate config or approve/reject L2 decisions
            with self.assertRaises(PermissionError):
                kernel.apply_config_changes({"node_name": "hacked"}, session_scope="external_readonly")
            with self.assertRaises(PermissionError):
                kernel.update_settings(node_name="hacked", session_scope="external_readonly")

            dec = kernel.decisions.ask_l2(
                title="Deploy change",
                question="Allow deploy?",
                recommend="Deploy to staging",
                alternatives="Hold release",
            )
            with self.assertRaises(PermissionError):
                kernel.resolve_decision(dec.decision_id, resolution="approved", session_scope="external_readonly")
            with self.assertRaises(PermissionError):
                kernel.decisions.resolve_l2(dec.decision_id, resolution="approved", session_scope="external_readonly")

            # Chat slash /approve and #N shorthand from external_readonly are hard-rejected
            res_slash = kernel.handle_inbound(
                InboundMessage(
                    source="memory",
                    channel_id="shared-room",
                    text=f"/approve {dec.decision_id}",
                    is_owner=False,
                    session_scope="external_readonly",
                )
            )
            self.assertFalse(res_slash["ok"])
            self.assertEqual(res_slash["error"], "readonly_scope_forbidden")

            res_short = kernel.handle_inbound(
                InboundMessage(
                    source="memory",
                    channel_id="shared-room",
                    text=f"#{dec.short_no} 1",
                    is_owner=False,
                    session_scope="external_readonly",
                )
            )
            self.assertFalse(res_short["ok"])
            self.assertEqual(res_short["error"], "readonly_scope_forbidden")
            self.assertEqual(kernel.store.get_decision(dec.decision_id).status, "pending")

            # Owner can still approve the L2 request cleanly
            resolved = kernel.resolve_decision(dec.decision_id, resolution="Deploy to staging", session_scope="owner")
            self.assertEqual(resolved.status, "resolved")

    def test_kernel_dispatch_topic_dedup_topics_command_and_web_api(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ws = os.path.join(tmp, "ws")
            os.makedirs(ws, exist_ok=True)
            cfg_path = os.path.join(tmp, "config.json")
            write_json_secure(
                cfg_path,
                {
                    "data_dir": tmp,
                    "workspace_root": ws,
                    "adapters": {"web": {"enabled": True, "host": "127.0.0.1", "port": 0, "auth_token": "tok123"}},
                },
            )
            rt = _RecordingRuntime(defer=True)
            kernel = FulcrumKernel(load_config(cfg_path), runtime=rt)
            self.addCleanup(kernel.stop)
            mem = _MemoryAdapter("memory")
            web = WebCockpitAdapter(kernel, kernel.config.web_adapter)
            kernel.register_adapter(mem)
            kernel.register_adapter(web)
            kernel.start()

            # Dispatch 1st read worker on topic_key -> spawns worker
            d1 = kernel.dispatch_spec(
                DispatchSpec(
                    title="Inspect build logs",
                    prompt="check logs",
                    source_adapter="memory",
                    channel_id="ch-1",
                    topic_key="ci:nightly",
                    topic_mode="read",
                    caller_key="caller-1",
                )
            )
            self.assertTrue(d1["ok"])
            self.assertEqual(d1["mode"], "spawn")
            self.assertEqual(len(rt.calls), 1)

            # Dispatch 2nd read on same topic_key -> subscribed_inflight, NO extra worker spawned!
            d2 = kernel.dispatch_spec(
                DispatchSpec(
                    title="Inspect build logs again",
                    prompt="check logs",
                    source_adapter="memory",
                    channel_id="ch-2",
                    topic_key="ci:nightly",
                    topic_mode="read",
                    caller_key="caller-2",
                )
            )
            self.assertTrue(d2["ok"])
            self.assertEqual(d2["mode"], "subscribed_inflight")
            self.assertEqual(d2["holder_instance_id"], d1["instance_id"])
            self.assertEqual(len(rt.calls), 1)

            # Default multi_identity_enabled=False rejects external_readonly inbound; owner /topics shows active topic
            ext_rejected = kernel.handle_inbound(
                InboundMessage(source="memory", channel_id="ch-3", text="/topics", is_owner=False, session_scope="external_readonly")
            )
            self.assertFalse(ext_rejected["ok"])
            self.assertEqual(ext_rejected["error"], "multi_identity_disabled")

            cmd_res = kernel.handle_inbound(
                InboundMessage(source="memory", channel_id="ch-3", text="/topics", is_owner=True, session_scope="owner")
            )
            self.assertTrue(cmd_res["ok"])
            kernel._deliveries["memory"].queue.join()
            topics_reply = mem.sent[-1].text
            self.assertIn("ci:nightly", topics_reply)
            self.assertIn("订阅者 `1`", topics_reply)

            # GET /api/topics returns live topic list and blackboard
            port = web.bound_port
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/topics",
                headers={"Authorization": "Bearer tok123"},
                method="GET",
            )
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                self.assertEqual(resp.status, 200)
                api_data = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(any(t["topic_key"] == "ci:nightly" and t["subscriber_count"] == 1 for t in api_data["topics"]))

            # Complete the inflight read worker -> subscriber ch-2 automatically receives broadcast!
            rt.finish_all("Nightly build passed cleanly")
            kernel._deliveries["memory"].queue.join()
            ch2_msgs = [m for m in mem.sent if m.channel_id == "ch-2" and m.metadata.get("topic_broadcast")]
            self.assertEqual(len(ch2_msgs), 1)
            self.assertIn("Nightly build passed cleanly", ch2_msgs[0].text)

            # After settling, GET /api/topics exposes the public blackboard entry
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                api_after = json.loads(resp.read().decode("utf-8"))
            self.assertIn("ci:nightly", api_after["blackboard"])
            self.assertIn("Nightly build passed cleanly", api_after["blackboard"])

            # Verify Web API rejects external_readonly settings mutation and L2 resolution with 403
            bad_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/settings",
                data=json.dumps({"node_name": "evil", "session_scope": "external_readonly"}).encode("utf-8"),
                headers={"Authorization": "Bearer tok123", "Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(bad_req, timeout=5.0)
            self.assertEqual(ctx.exception.code, 403)

            dec = kernel.decisions.ask_l2(
                title="External proposal",
                question="Approve external request?",
                recommend="Yes",
            )
            bad_dec_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/decisions/{dec.decision_id}/resolve",
                data=json.dumps({"resolution": "self-approved", "session_scope": "external_readonly"}).encode("utf-8"),
                headers={"Authorization": "Bearer tok123", "Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx2:
                urllib.request.urlopen(bad_dec_req, timeout=5.0)
            self.assertEqual(ctx2.exception.code, 403)


if __name__ == "__main__":
    unittest.main()

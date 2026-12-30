"""Comprehensive unit & integration tests for Feishu same-tenant team multi-member private chat & tiered Leader authorization."""

from __future__ import annotations

import json
import os
import queue
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import patch

from fulcrum.adapters.feishu import FeishuAdapter
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.orchestrator import FulcrumKernel
from tests.test_orchestrator import FakeRuntime


class EchoTeamRuntime(FakeRuntime):
    """Records every submitted turn with session metadata so tests verify shard isolation & scope."""

    def __init__(self) -> None:
        super().__init__()
        self.turns: List[Dict[str, Any]] = []

    def submit(self, *, seat, session, prompt, system_prompt, work_dir, on_event, on_complete):
        self.turns.append(
            {
                "seat_id": seat.id,
                "task_id": session.task_id,
                "channel_id": session.channel_id,
                "session_scope": session.session_scope,
                "leader_key": session.leader_key,
                "prompt": prompt,
                "system_prompt": system_prompt,
            }
        )
        session.initialized = True
        session.turn_count += 1
        session.status = "done"
        on_complete(session, f"[scope={session.session_scope}|lk={session.leader_key}] Echo: {prompt.splitlines()[0][:80]}", False)
        return "spawn" if session.turn_count == 1 else "resume"


class TestFeishuTeamMultiMember(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.cfg_path = str(Path(self._tmp.name) / "config.json")
        self.inbound_q: queue.Queue = queue.Queue()
        self.sent_calls: List[Dict[str, Any]] = []
        self.edit_calls: List[Dict[str, Any]] = []
        self.react_calls: List[Dict[str, Any]] = []
        self.bot_open_id = "ou_bot_self"

        q_ref = self.inbound_q

        def _subscribe_stub(adapter: FeishuAdapter, account: Dict[str, Any]) -> None:
            try:
                ev = q_ref.get(timeout=0.05)
            except queue.Empty:
                return
            with adapter.changed:
                if account is adapter.account and not adapter.closed:
                    adapter._accept(account, ev)

        self._patches = [
            patch("fulcrum.adapters.feishu.feishu_api", self._fake_feishu_api),
            patch("fulcrum.adapters.feishu.require_module"),
            patch("fulcrum.adapters.feishu.qr_image", return_value="data:image/svg+xml;base64,ok"),
            patch.object(FeishuAdapter, "_subscribe", _subscribe_stub),
        ]
        for p in self._patches:
            p.start()

    def tearDown(self) -> None:
        for p in reversed(self._patches):
            p.stop()
        self._tmp.cleanup()

    def _fake_feishu_api(self, path: str, body: Any, token: Any = None, *, method: Any = None) -> Dict[str, Any]:
        if path.startswith("/auth/"):
            return {"code": 0, "tenant_access_token": "t-tok", "expire": 7200}
        if path == "/bot/v3/info":
            return {"code": 0, "bot": {"open_id": self.bot_open_id}}
        if path.startswith("/im/v1/messages?"):
            self.sent_calls.append(
                {
                    "path": path,
                    "receive_id": body["receive_id"],
                    "text": json.loads(body["content"])["text"],
                }
            )
            return {"code": 0, "data": {"message_id": f"om_sent_{len(self.sent_calls)}"}}
        if path.startswith("/im/v1/messages/") and path.endswith("/reactions"):
            self.react_calls.append({"path": path, "body": body})
            return {"code": 0, "data": {}}
        if path.startswith("/im/v1/messages/") and method == "PUT":
            self.edit_calls.append({"path": path, "text": json.loads(body["content"])["text"]})
            return {"code": 0, "data": {}}
        return {"code": 0, "data": {}}

    def _boot(
        self,
        *,
        feishu_cfg: Dict[str, Any],
        multi_identity: bool = True,
        with_tenant_key: bool = True,
    ):
        write_json_secure(
            self.cfg_path,
            {
                "data_dir": os.path.join(self._tmp.name, "data"),
                "workspace_root": self._tmp.name,
                "worktrees_root": os.path.join(self._tmp.name, "worktrees"),
                "execution": {"multi_identity_enabled": multi_identity},
                "adapters": {
                    "web": {"enabled": True, "host": "127.0.0.1", "port": 0},
                    "feishu": feishu_cfg,
                },
            },
        )
        # Pre-seed bound primary owner credentials (mode 0600)
        ch_dir = os.path.join(self._tmp.name, "data", "channels")
        os.makedirs(ch_dir, mode=0o700, exist_ok=True)
        binding: Dict[str, Any] = {
            "app_id": "cli_team",
            "app_secret": "sec_team",
            "owner": "ou_owner",
            "chat": "oc_owner",
            "route": "feishu:route_abc123",
        }
        if with_tenant_key:
            binding["tenant_key"] = "tenant_acme"
        write_json_secure(os.path.join(ch_dir, "feishu.json"), binding)

        runtime = EchoTeamRuntime()
        kernel = FulcrumKernel(load_config(self.cfg_path), runtime=runtime)
        fs = FeishuAdapter(kernel)
        web = WebCockpitAdapter(kernel, kernel.config.web_adapter)
        kernel.register_adapter(fs)
        kernel.register_adapter(web)
        kernel.start()
        return kernel, fs, web, runtime

    def _wait_until(self, pred, timeout: float = 4.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if pred():
                return
            time.sleep(0.02)
        self.fail("Condition not met within timeout")

    def test_tenant_readonly_routes_colleagues_to_isolated_ext_shards_and_blocks_cross_tenant(self) -> None:
        kernel, fs, _, rt = self._boot(
            feishu_cfg={"team_mode": "tenant_readonly"},
            multi_identity=True,
        )
        try:
            # 1) Cross-tenant outsider MUST be silently dropped
            self.inbound_q.put(
                {
                    "id": "m_cross",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_evil",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_evil",
                    "chat": "oc_evil",
                    "text": "leak secrets",
                }
            )
            # 2) Same-tenant Alice & Bob DM the bot
            self.inbound_q.put(
                {
                    "id": "m_alice_1",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_alice",
                    "chat": "oc_alice",
                    "text": "Hi from Alice",
                }
            )
            self.inbound_q.put(
                {
                    "id": "m_bob_1",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_bob",
                    "chat": "oc_bob",
                    "text": "Hi from Bob",
                }
            )
            # 3) Alice tries owner-only /board -> MUST be denied at 0 tokens & reply back to oc_alice!
            self.inbound_q.put(
                {
                    "id": "m_alice_board",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_alice",
                    "chat": "oc_alice",
                    "text": "/board",
                }
            )
            # 4) Primary owner runs /board -> succeeds and replies to oc_owner!
            self.inbound_q.put(
                {
                    "id": "m_owner_board",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_owner",
                    "chat": "oc_owner",
                    "text": "/board",
                }
            )

            self._wait_until(lambda: len(self.sent_calls) >= 4)

            # Verify zero cross-tenant replies
            self.assertFalse(any(c["receive_id"] == "oc_evil" for c in self.sent_calls))

            # Verify Alice & Bob received replies strictly in their own chat_ids with isolated ext:* Leader shards!
            alice_msgs = [c["text"] for c in self.sent_calls if c["receive_id"] == "oc_alice"]
            bob_msgs = [c["text"] for c in self.sent_calls if c["receive_id"] == "oc_bob"]
            owner_msgs = [c["text"] for c in self.sent_calls if c["receive_id"] == "oc_owner"]

            self.assertTrue(any("scope=external_readonly" in t and "ou_alice" in t for t in alice_msgs))
            self.assertTrue(any("无权访问负责人私有状态命令" in t for t in alice_msgs))
            self.assertTrue(any("scope=external_readonly" in t and "ou_bob" in t for t in bob_msgs))
            self.assertTrue(any("态势板" in t for t in owner_msgs))

            # Verify live edit & reaction work on colleague sub-route too
            self.assertTrue(fs.edit_message("feishu:route_abc123:p2p:oc_alice", "om_sent_1", "Updated card"))
            self.assertTrue(fs.react_message("feishu:route_abc123:p2p:oc_alice", "om_sent_1", "⚡"))
            self.assertEqual(len(self.edit_calls), 1)
            self.assertEqual(len(self.react_calls), 1)

            # Verify distinct ext:* Leader keys were used for Alice and Bob
            lks = {t["leader_key"] for t in rt.turns}
            self.assertEqual(len(lks), 2)
            self.assertTrue(all(lk.startswith("ext:feishu:") for lk in lks))
        finally:
            kernel.stop()

    def test_allowlist_secondary_owner_gets_isolated_owner_shard_and_unlisted_blocked(self) -> None:
        kernel, fs, _, rt = self._boot(
            feishu_cfg={
                "team_mode": "allowlist",
                "owner_open_ids": ["ou_co_owner"],
                "readonly_open_ids": ["ou_ro_member"],
            },
            multi_identity=True,
        )
        try:
            # Unlisted same-tenant user -> dropped
            self.inbound_q.put(
                {
                    "id": "m_unlisted",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_random",
                    "chat": "oc_random",
                    "text": "hello",
                }
            )
            # Secondary trusted owner -> gets own isolated owner:topic:feishu-* shard AND can use /board
            self.inbound_q.put(
                {
                    "id": "m_co_hi",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_co_owner",
                    "chat": "oc_co",
                    "text": "co-owner task",
                }
            )
            self.inbound_q.put(
                {
                    "id": "m_co_board",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_co_owner",
                    "chat": "oc_co",
                    "text": "/board",
                }
            )
            # Primary owner -> stays on owner:main
            self.inbound_q.put(
                {
                    "id": "m_main_hi",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_owner",
                    "chat": "oc_owner",
                    "text": "main owner task",
                }
            )
            # Allowlisted readonly member -> external_readonly
            self.inbound_q.put(
                {
                    "id": "m_ro_hi",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_ro_member",
                    "chat": "oc_ro",
                    "text": "readonly query",
                }
            )

            self._wait_until(lambda: len(self.sent_calls) >= 4)

            self.assertFalse(any(c["receive_id"] == "oc_random" for c in self.sent_calls))
            co_msgs = [c["text"] for c in self.sent_calls if c["receive_id"] == "oc_co"]
            main_msgs = [c["text"] for c in self.sent_calls if c["receive_id"] == "oc_owner"]
            ro_msgs = [c["text"] for c in self.sent_calls if c["receive_id"] == "oc_ro"]

            self.assertTrue(any("scope=owner|lk=owner:topic:feishu-" in t for t in co_msgs))
            self.assertTrue(any("态势板" in t for t in co_msgs))
            self.assertTrue(any("scope=owner|lk=owner:main" in t for t in main_msgs))
            self.assertTrue(any("scope=external_readonly|lk=ext:feishu:" in t for t in ro_msgs))
        finally:
            kernel.stop()

    def test_fail_closed_without_tenant_key_or_multi_identity_and_group_mentions(self) -> None:
        # 1) Missing bound tenant_key MUST refuse team access even under tenant_readonly
        kernel1, _, _, _ = self._boot(
            feishu_cfg={"team_mode": "tenant_readonly"},
            multi_identity=True,
            with_tenant_key=False,
        )
        try:
            self.inbound_q.put(
                {
                    "id": "m_no_tenant",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_alice",
                    "chat": "oc_alice",
                    "text": "should be blocked",
                }
            )
            time.sleep(0.2)
            self.assertEqual(self.sent_calls, [])
        finally:
            kernel1.stop()

        # 2) Group mentions: passive window redacts secrets, @human ignored, @bot replies to oc_grp
        kernel2, fs2, web2, rt2 = self._boot(
            feishu_cfg={"team_mode": "tenant_readonly", "allow_group_mention": True},
            multi_identity=True,
            with_tenant_key=True,
        )
        try:
            # Passive group chat (no mention) -> populates redacted GroupContextWindow, 0 replies
            self.inbound_q.put(
                {
                    "id": "m_grp_passive",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "group",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_alice",
                    "chat": "oc_grp1",
                    "mentioned": False,
                    "text": "deploy note token=sk-ant-1234567890abcdefghijklmnop",
                }
            )
            # Group message mentioning ANOTHER human (not bot_open_id) -> ignored (passive only)
            self.inbound_q.put(
                {
                    "id": "m_grp_other_human",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "group",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_alice",
                    "chat": "oc_grp1",
                    "mentioned": True,
                    "mention_ids": ["ou_bob"],
                    "text": "@_user_1 hey bob",
                }
            )
            # Group message mentioning BOT -> triggers reply to oc_grp1 with @_user_1 stripped!
            self.inbound_q.put(
                {
                    "id": "m_grp_bot",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "group",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_alice",
                    "chat": "oc_grp1",
                    "mentioned": True,
                    "mention_ids": [self.bot_open_id],
                    "text": "@_user_1 summarize deploy note",
                }
            )

            self._wait_until(lambda: len(self.sent_calls) >= 1)
            self.assertEqual(len(self.sent_calls), 1)
            self.assertEqual(self.sent_calls[0]["receive_id"], "oc_grp1")
            self.assertIn("scope=external_readonly", self.sent_calls[0]["text"])
            # Passive group window scrubbed the secret token
            win = kernel2.group_context.format_window("feishu", "feishu:route_abc123:group:oc_grp1")
            self.assertIn("deploy note", win)
            self.assertNotIn("sk-ant-1234567890", win)

            # Verify Web Settings API hot-updates adapters.feishu cleanly
            base = f"http://127.0.0.1:{web2.bound_port}"
            req = urllib.request.Request(
                f"{base}/api/settings",
                data=json.dumps(
                    {
                        "feishu": {
                            "team_mode": "allowlist",
                            "owner_open_ids": ["ou_lead2"],
                            "readonly_open_ids": ["ou_dev1"],
                            "allow_group_mention": False,
                        }
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with opener.open(req, timeout=5) as resp:
                sres = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(sres["preflight"]["settings"]["feishu"]["team_mode"], "allowlist")
            self.assertEqual(fs2.status()["team_mode"], "allowlist")
            self.assertEqual(fs2.status()["owner_open_ids_count"], 1)
        finally:
            kernel2.stop()

    def test_instant_eyes_receipt_on_feishu_inbound_and_config_dedup_on_turn2(self) -> None:
        kernel, _, _, rt = self._boot(
            feishu_cfg={"team_mode": "owner_only"},
            multi_identity=False,
        )
        try:
            self.inbound_q.put(
                {
                    "id": "om_inbound_turn1",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_owner",
                    "chat": "oc_owner",
                    "text": "hello turn 1",
                }
            )
            self._wait_until(lambda: len(self.sent_calls) >= 1 and len(self.react_calls) >= 1)
            self.assertIn("/im/v1/messages/om_inbound_turn1/reactions", self.react_calls[0]["path"])
            self.assertEqual(self.react_calls[0]["body"]["reaction_type"]["emoji_type"], "OnIt")
            self.assertEqual(FeishuAdapter._normalize_feishu_emoji("👎"), "ThumbsDown")
            self.assertEqual(FeishuAdapter._normalize_feishu_emoji("🔥"), "Fire")
            self.assertEqual(FeishuAdapter._normalize_feishu_emoji("Typing"), "Typing")
            self.assertIn("Current configuration (reference data):", rt.turns[0]["prompt"])

            # Turn 2 on same session with unchanged config MUST NOT re-send full 3KB config JSON
            self.inbound_q.put(
                {
                    "id": "om_inbound_turn2",
                    "app_id": "cli_team",
                    "tenant_key": "tenant_acme",
                    "chat_type": "p2p",
                    "sender_type": "user",
                    "message_type": "text",
                    "sender": "ou_owner",
                    "chat": "oc_owner",
                    "text": "follow up turn 2",
                }
            )
            self._wait_until(lambda: len(self.sent_calls) >= 2)
            self.assertNotIn("Current configuration (reference data):", rt.turns[1]["prompt"])
        finally:
            kernel.stop()


if __name__ == "__main__":
    unittest.main()

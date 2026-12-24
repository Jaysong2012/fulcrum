"""Tests for Phase 2C: Live progress card edit/degradation, 5-section L2 card + #N 0-token sign-off, and live worker injection."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from unittest import mock

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.adapters.feishu import FeishuAdapter
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.decision import format_l2_card
from fulcrum.core.detached_runner import INBOX_FILE
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.runtime import BaseAgentRuntime
from fulcrum.core.types import InboundMessage, OutboundMessage


class _CountingRuntime(BaseAgentRuntime):
    def __init__(self) -> None:
        self.calls = []

    def submit(self, *, seat, session, prompt, system_prompt, work_dir, on_event, on_complete):
        self.calls.append({"seat_id": seat.id, "task_id": session.task_id, "prompt": prompt})
        session.initialized = True
        session.turn_count += 1
        session.status = "done"
        on_complete(session, "llm reply", False)
        return "spawn"

    def stop_seat(self, seat_id: str) -> bool:
        return False

    def is_seat_busy(self, seat_id: str) -> bool:
        return False

    def is_seat_warm(self, seat_id: str) -> bool:
        return False

    def shutdown(self) -> None:
        return


class _EditableAdapter(ChannelAdapter):
    name = "editable_im"

    def __init__(self, kernel, settings=None) -> None:
        super().__init__(kernel, settings or {})
        self.sent = []
        self.edits = []
        self.reactions = []

    def start(self, on_message) -> None:
        self.on_message = on_message

    def stop(self) -> None:
        return

    def send_message(self, msg: OutboundMessage) -> None:
        self.sent.append(msg)

    def edit_message(self, channel_id: str, message_id: str, text: str) -> bool:
        self.edits.append((channel_id, message_id, text))
        return True

    def react_message(self, channel_id: str, message_id: str, emoji: str) -> bool:
        self.reactions.append((channel_id, message_id, emoji))
        return True


class _PlainTextAdapter(ChannelAdapter):
    """Channel without edit_message/react_message overrides: inherits default False degradation."""

    name = "plain_im"

    def __init__(self, kernel, settings=None) -> None:
        super().__init__(kernel, settings or {})
        self.sent = []

    def start(self, on_message) -> None:
        self.on_message = on_message

    def stop(self) -> None:
        return

    def send_message(self, msg: OutboundMessage) -> None:
        self.sent.append(msg)


class InteractiveUxTests(unittest.TestCase):
    def _make_kernel(self, tmp: str):
        cfg_path = os.path.join(tmp, "config.json")
        write_json_secure(
            cfg_path,
            {
                "data_dir": os.path.join(tmp, "data"),
                "workspace_root": tmp,
                "adapters": {"web": {"host": "127.0.0.1", "port": 0}},
            },
        )
        cfg = load_config(cfg_path)
        rt = _CountingRuntime()
        kernel = FulcrumKernel(cfg, runtime=rt)
        web = WebCockpitAdapter(kernel, cfg.web_adapter)
        editable = _EditableAdapter(kernel)
        plain = _PlainTextAdapter(kernel)
        kernel.register_adapter(web)
        kernel.register_adapter(editable)
        kernel.register_adapter(plain)
        kernel.start()
        self.addCleanup(kernel.stop)
        return kernel, web, editable, plain, rt

    def test_live_progress_card_edit_in_place_and_graceful_degradation(self):
        with tempfile.TemporaryDirectory() as tmp:
            kernel, web, editable, plain, rt = self._make_kernel(tmp)

            # 1. Editable channel updates the same progress card in place without spamming new messages
            mid1 = kernel.upsert_progress_card(
                target_adapter="editable_im",
                channel_id="im:owner",
                seat_id="chief",
                seat_name="Assistant",
                text="⚙️ Step 1/3: Running tests...",
                task_id="task_live_1",
                instance_id="wrk_live_1",
            )
            mid2 = kernel.upsert_progress_card(
                target_adapter="editable_im",
                channel_id="im:owner",
                seat_id="chief",
                seat_name="Assistant",
                text="⚙️ Step 2/3: Building artifacts...",
                task_id="task_live_1",
                instance_id="wrk_live_1",
            )
            mid3 = kernel.upsert_progress_card(
                target_adapter="editable_im",
                channel_id="im:owner",
                seat_id="chief",
                seat_name="Assistant",
                text="✅ Step 3/3: Completed!",
                task_id="task_live_1",
                instance_id="wrk_live_1",
            )
            self.assertEqual(mid1, mid2)
            self.assertEqual(mid1, mid3)
            self.assertEqual(len(editable.edits), 2)
            self.assertEqual(editable.edits[-1], ("im:owner", mid1, "✅ Step 3/3: Completed!"))
            stored = kernel.store.get_message(mid1)
            self.assertIsNotNone(stored)
            self.assertEqual(stored["text"], "✅ Step 3/3: Completed!")

            # 2. WebCockpitAdapter publishes `message.updated` over EventBus SSE
            sse_updates = []
            kernel.event_bus.subscribe_callback("message.updated", sse_updates.append)
            web_mid = kernel.upsert_progress_card(
                target_adapter="web",
                channel_id="web:chief",
                seat_id="chief",
                seat_name="Assistant",
                text="⚙️ Initializing worker...",
                task_id="task_web_1",
                instance_id="wrk_web_1",
            )
            web_mid2 = kernel.upsert_progress_card(
                target_adapter="web",
                channel_id="web:chief",
                seat_id="chief",
                seat_name="Assistant",
                text="✅ Worker finished",
                task_id="task_web_1",
                instance_id="wrk_web_1",
            )
            self.assertEqual(web_mid, web_mid2)
            self.assertEqual(len(sse_updates), 1)
            self.assertEqual(sse_updates[0]["data"]["message_id"], web_mid)
            self.assertEqual(sse_updates[0]["data"]["text"], "✅ Worker finished")

            # 3. Plain channel without edit_message gracefully degrades to sending fresh messages
            plain_m1 = kernel.upsert_progress_card(
                target_adapter="plain_im",
                channel_id="plain:1",
                seat_id="chief",
                seat_name="Assistant",
                text="⚙️ Starting...",
                task_id="task_plain_1",
                instance_id="wrk_plain_1",
            )
            plain_m2 = kernel.upsert_progress_card(
                target_adapter="plain_im",
                channel_id="plain:1",
                seat_id="chief",
                seat_name="Assistant",
                text="✅ Finished!",
                task_id="task_plain_1",
                instance_id="wrk_plain_1",
            )
            self.assertNotEqual(plain_m1, plain_m2)
            self.assertEqual(kernel.store.get_message(plain_m1)["text"], "⚙️ Starting...")
            self.assertEqual(kernel.store.get_message(plain_m2)["text"], "✅ Finished!")
            self.assertEqual(len(rt.calls), 0)

    def test_feishu_adapter_edit_and_react_patch_and_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            kernel, *_ = self._make_kernel(tmp)
            fs = FeishuAdapter(kernel)
            # Unbound adapter degrades cleanly to False
            self.assertFalse(fs.edit_message("feishu:r1", "out_1", "new text"))
            self.assertFalse(fs.react_message("feishu:r1", "out_1", "THUMBSUP"))

            # Bound adapter with recorded remote message ID calls PUT /im/v1/messages/<id> with msg_type=text
            fs.account = {"app_id": "cli_1", "app_secret": "sec_1", "owner": "ou_1", "chat": "oc_1", "route": "feishu:r1"}
            fs._on_message_sent("out_local_1", "om_remote_999")
            calls = []

            def fake_api(path, body, token=None, *, method=None):
                calls.append((method or "POST", path, body, token))
                return {"code": 0, "data": {"message_id": "om_remote_999"}}

            with mock.patch.object(fs, "_token", return_value="t-token"), mock.patch("fulcrum.adapters.feishu.feishu_api", side_effect=fake_api):
                self.assertTrue(fs.edit_message("feishu:r1", "out_local_1", "Updated live card"))
                self.assertTrue(fs.react_message("feishu:r1", "out_local_1", "👍"))

            self.assertEqual(calls[0][0], "PUT")
            self.assertEqual(calls[0][1], "/im/v1/messages/om_remote_999")
            self.assertEqual(calls[0][2]["msg_type"], "text")
            self.assertIn("Updated live card", calls[0][2]["content"])
            self.assertEqual(calls[1][1], "/im/v1/messages/om_remote_999/reactions")
            self.assertEqual(calls[1][2]["reaction_type"]["emoji_type"], "THUMBSUP")

    def test_five_section_l2_card_and_shorthand_hash_n_zero_token_signoff(self):
        with tempfile.TemporaryDirectory() as tmp:
            kernel, _web, editable, _plain, rt = self._make_kernel(tmp)

            # Create 3 decisions and verify monotonic short_no + 5-section card rendering
            d1 = kernel.decisions.ask_l2(
                title="数据库索引在线变更",
                question="是否在低峰期执行 orders 表索引重建？",
                recommend="今晚 02:00 在线 DDL 执行",
                alternatives="推迟到周末维护窗 | 拆分为影子表切换",
                context="当前慢查询占比 18%，影响结算页 TP99。",
                scope="task",
                dispatch_id="disp_dba_1",
                initiator="DBA Worker",
                source_channel="feishu:p2p",
                origin_quote="请尽快把 orders 慢查询压到 50ms 以内",
                impact_summary="约 15 秒元数据锁抖动，可回滚。",
            )
            self.assertEqual(d1.short_no, 1)
            card1 = format_l2_card(d1, include_slash_hint=True)
            self.assertIn("【待拍板 #1】数据库索引在线变更", card1)
            self.assertIn("DBA Worker · feishu:p2p", card1)
            self.assertIn("原话：「请尽快把 orders 慢查询压到 50ms 以内」", card1)
            self.assertIn("核查事实", card1)
            self.assertIn("方案 1（推荐）：今晚 02:00 在线 DDL 执行", card1)
            self.assertIn("方案 2：推迟到周末维护窗", card1)
            self.assertIn("影响评估：约 15 秒元数据锁抖动，可回滚。", card1)
            self.assertIn("回复 #1 1 / #1 2 / #1 拒绝 原因", card1)

            d2 = kernel.decisions.ask_l2(
                title="前端打包工具选型",
                question="切换构建工具？",
                recommend="继续使用 Vite",
                alternatives="迁移至 Rspack",
                scope="task",
                dispatch_id="disp_fe_2",
            )
            self.assertEqual(d2.short_no, 2)

            d3 = kernel.decisions.ask_l2(
                title="清理历史冷数据",
                question="是否删除 2024 年归档快照？",
                recommend="删除超过 180 天的快照",
                alternatives="保留到下季度",
                scope="task",
                dispatch_id="disp_ops_3",
            )
            self.assertEqual(d3.short_no, 3)

            # 1. `#1 1` approves option 1 (recommend) with 0 LLM tokens + thumbs-up reaction
            res1 = kernel.handle_inbound(
                InboundMessage(source="editable_im", channel_id="im:owner", text="#1 1", message_id="in_dec_1")
            )
            self.assertTrue(res1["ok"])
            self.assertEqual(res1["mode"], "command")
            self.assertEqual(res1["short_no"], 1)
            self.assertEqual(res1["status"], "resolved")
            r1 = kernel.store.get_decision(d1.decision_id)
            self.assertEqual(r1.status, "resolved")
            self.assertEqual(r1.resolution, "今晚 02:00 在线 DDL 执行")
            self.assertIn(("im:owner", "in_dec_1", "👍"), editable.reactions)

            # 2. `#2 2` approves option 2 (first alternative) with 0 LLM tokens
            res2 = kernel.handle_inbound(
                InboundMessage(source="editable_im", channel_id="im:owner", text="#2 2", message_id="in_dec_2")
            )
            self.assertTrue(res2["ok"])
            r2 = kernel.store.get_decision(d2.decision_id)
            self.assertEqual(r2.status, "resolved")
            self.assertEqual(r2.resolution, "迁移至 Rspack")

            # 3. `#3 reject <reason>` rejects with reason, 0 LLM tokens + thumbs-down reaction
            res3 = kernel.handle_inbound(
                InboundMessage(
                    source="editable_im",
                    channel_id="im:owner",
                    text="#3 reject 审计未完成，暂缓删除",
                    message_id="in_dec_3",
                )
            )
            self.assertTrue(res3["ok"])
            self.assertEqual(res3["status"], "rejected")
            r3 = kernel.store.get_decision(d3.decision_id)
            self.assertEqual(r3.status, "rejected")
            self.assertEqual(r3.resolution, "审计未完成，暂缓删除")
            self.assertIn(("im:owner", "in_dec_3", "👎"), editable.reactions)

            # Strictly zero LLM turns executed across all #N sign-offs
            self.assertEqual(len(rt.calls), 0)

    def test_reply_to_progress_card_and_slash_inject_write_live_inbox_zero_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            kernel, _web, editable, _plain, rt = self._make_kernel(tmp)

            # Simulate an active detached worker run directory
            iid = "wrk_inflight_99"
            run_dir = os.path.join(kernel.config.data_dir, "runs", iid)
            os.makedirs(run_dir, exist_ok=True)
            inbox_path = os.path.join(run_dir, INBOX_FILE)

            # Emit a progress card bound to `wrk_inflight_99`
            card_mid = kernel.upsert_progress_card(
                target_adapter="editable_im",
                channel_id="im:owner",
                seat_id="chief",
                seat_name="Assistant",
                text="⚙️ Worker running integration tests...",
                task_id="task_inflight_99",
                instance_id=iid,
            )

            # 1. Owner replies directly to the progress card -> 0-token hot injection into live_inbox.jsonl
            res_reply = kernel.handle_inbound(
                InboundMessage(
                    source="editable_im",
                    channel_id="im:owner",
                    text="优先补齐边界条件单测，不要修改接口签名",
                    reply_to=card_mid,
                    message_id="in_reply_inject",
                )
            )
            self.assertTrue(res_reply["ok"])
            self.assertEqual(res_reply["mode"], "live_inject")
            self.assertEqual(res_reply["instance_id"], iid)
            self.assertEqual(res_reply["method"], "live_inbox")
            self.assertIn(("im:owner", "in_reply_inject", "⚡"), editable.reactions)

            # 2. Owner sends `/inject <instance_id> <instruction>` -> 0-token hot injection into live_inbox.jsonl
            res_cmd = kernel.handle_inbound(
                InboundMessage(
                    source="editable_im",
                    channel_id="im:owner",
                    text=f"/inject {iid} 跑完后顺手检查 SQLite WAL 清理",
                    message_id="in_cmd_inject",
                )
            )
            self.assertTrue(res_cmd["ok"])
            self.assertEqual(res_cmd["mode"], "command")
            self.assertEqual(res_cmd["command"], "/inject")
            self.assertIn(("im:owner", "in_cmd_inject", "⚡"), editable.reactions)

            # Strictly zero LLM calls to Coordinator
            self.assertEqual(len(rt.calls), 0)

            # Verify both injected instructions were durably written to live_inbox.jsonl
            self.assertTrue(os.path.isfile(inbox_path))
            with open(inbox_path, encoding="utf-8") as fh:
                entries = [json.loads(line) for line in fh if line.strip()]
            self.assertEqual(len(entries), 2)
            self.assertEqual(entries[0]["type"], "message")
            self.assertIn("优先补齐边界条件单测，不要修改接口签名", entries[0]["content"])
            self.assertEqual(entries[1]["type"], "message")
            self.assertIn("跑完后顺手检查 SQLite WAL 清理", entries[1]["content"])


if __name__ == "__main__":
    unittest.main()

import importlib.util
import json
import os
from pathlib import Path
import queue
import select
import stat
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import urllib.request
from unittest.mock import patch

from fulcrum.adapters import feishu_auth as auth
from fulcrum.adapters.feishu import FeishuAdapter
from fulcrum.adapters.wechat import WeChatAdapter, platform_base
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.guardrails import collect_protected_paths, check_protected_file_path
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.types import OutboundMessage
from test_orchestrator import FakeRuntime


class Assistant(FakeRuntime):
    def submit(self, *, session, prompt, on_complete, **kwargs):
        session.status = "done"
        if session.source_adapter == "kernel":
            goal = json.loads(prompt)
            answer = {"action": "decision", "question": "选交期还是价格？", "recommend": "交期"}
            if goal["decisions"]:
                answer = {"action": "complete", "result": "采购建议：" + goal["decisions"][-1]["resolution"]}
        else:
            answer = {"action": "delegate"}
        on_complete(session, json.dumps(answer, ensure_ascii=False), False)
        return "spawn"


class MobileFlow(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "config.json")
        write_json_secure(self.path, {"data_dir": tmp.name, "workspace_root": tmp.name})
        self.weixin = queue.Queue()
        self.feishu = queue.Queue()
        self.sent = {"wechat": [], "feishu": []}
        self.qr = {"qrcode": "ticket", "qrcode_img_content": "https://example.invalid/qr"}
        self.qr_status = {"status": "confirmed", "ilink_user_id": "wx-owner",
                          "ilink_bot_id": "bot-1", "bot_token": "private-wx-token"}
        self._enter(patch("fulcrum.adapters.wechat.api", self.wechat_api))
        self._enter(patch("fulcrum.adapters.feishu.feishu_api", self.feishu_api))
        self._enter(patch("fulcrum.adapters.feishu.require_module"))
        self._enter(patch.dict(os.environ, {"FULCRUM_FEISHU_APP_ID": "", "FULCRUM_FEISHU_APP_SECRET": ""}))
        if importlib.util.find_spec("qrcode") is None:
            self._enter(patch("fulcrum.adapters.feishu.qr_image", return_value="data:image/svg+xml;base64,test"))

        def receive(adapter, account):
            try:
                event = self.feishu.get(timeout=.05)
            except queue.Empty:
                return
            with adapter.changed:
                if account is adapter.account and not adapter.closed:
                    adapter._accept(account, event)
        self._enter(patch.object(FeishuAdapter, "_subscribe", receive))
        self.start()

    def _enter(self, context):
        value = context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        return value

    def start(self):
        self.kernel = FulcrumKernel(load_config(self.path), runtime=Assistant())
        self.wx, self.fs = WeChatAdapter(self.kernel), FeishuAdapter(self.kernel)
        web = WebCockpitAdapter(self.kernel, {"port": 0, "auth_token": "test-owner"})
        for adapter in (self.wx, self.fs, web):
            self.kernel.register_adapter(adapter)
        self.kernel.start()
        self.addCleanup(self.kernel.stop)
        self.url = f"http://127.0.0.1:{web.bound_port}/api/channels"

    def web(self, path="", body=None):
        req = urllib.request.Request(self.url + path, headers={"Content-Type": "application/json",
                                     "Authorization": "Bearer test-owner"},
                                     data=json.dumps(body).encode() if body is not None else None)
        with urllib.request.urlopen(req, timeout=3) as response:
            return json.load(response)

    def wait(self, check):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            result = check()
            if result:
                return result
            time.sleep(.02)
        self.fail("channel did not reach the expected state")

    def wechat_api(self, base, path, body=None, token=None, timeout=None):
        if path.startswith("get_bot_qrcode"):
            return self.qr
        if path.startswith("get_qrcode_status"):
            return self.qr_status
        self.assertEqual(token, "private-wx-token")
        if path == "sendmessage":
            self.sent["wechat"].append(body["msg"]["item_list"][0]["text_item"]["text"])
            self.assertEqual(body["msg"]["context_token"], "private-context")
            return {}
        self.assertEqual(path, "getupdates")
        try:
            return self.weixin.get(timeout=.04)
        except queue.Empty:
            return {}

    def feishu_api(self, path, body, token=None):
        if path.startswith("/auth/"):
            return {"tenant_access_token": "app-token", "expire": 7200}
        recipients = {"oc_1": "chat_id", "ou_1": "open_id"}
        self.assertEqual(path, "/im/v1/messages?receive_id_type=" + recipients[body["receive_id"]])
        self.assertEqual(token, "app-token")
        self.sent["feishu"].append(json.loads(body["content"])["text"])
        return {"code": 0, "data": {"message_id": "om_result"}}

    def message(self, channel, mid, text, *, outsider=False, group=False, tenant="tenant1", app="cli_1"):
        if channel == "wechat":
            self.weixin.put({"msgs": [{"message_id": mid, "from_user_id": "other" if outsider else "wx-owner",
                "message_type": 1, "context_token": "private-context", "group_id": "g" if group else "",
                "item_list": [{"type": 1, "text_item": {"text": text}}]}], "get_updates_buf": str(mid)})
        else:
            self.feishu.put({"id": mid, "app_id": app, "tenant_key": tenant,
                "chat_type": "group" if group else "p2p", "sender_type": "user",
                "message_type": "text", "sender": "other" if outsider else "ou_1", "chat": "oc_1", "text": text})

    def exercise(self, channel):
        self.message(channel, "1", "陌生人", outsider=True)
        self.message(channel, "2", "群聊", group=True)
        self.message(channel, "3", "比较报价")
        self.message(channel, "3", "比较报价")
        self.wait(lambda: any("选交期还是价格" in text for text in self.sent[channel]))
        goal, = self.kernel.store.list_goals()
        self.assertEqual(goal["brief"], "比较报价")
        did = goal["decisions"][-1]["id"]
        self.kernel.stop()
        self.start()
        self.assertTrue(self.web()[channel]["bound"])
        self.message(channel, "4", "/approve " + did + " 价格")
        self.wait(lambda: any("采购建议：价格" in text for text in self.sent[channel]))
        goal, = self.kernel.store.list_goals()
        self.assertEqual(goal["status"], "completed")
        records = self.kernel.store.list_messages(source=channel)
        self.assertEqual([m["text"] for m in records if m["direction"] == "in"], ["比较报价", "/approve " + did + " 价格"])
        adapter = self.fs if channel == "feishu" else self.wx
        file = Path(adapter.path)
        self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600)
        self.assertTrue(check_protected_file_path(str(file), collect_protected_paths(self.kernel.config)))
        self.assertFalse(self.web("/" + channel + "/unlink", {})["bound"])
        self.assertFalse(file.exists())
        before = list(self.sent[channel])
        adapter.send_message(OutboundMessage(channel, goal["channel_id"], "chief", "助理", "旧委托结果"))
        self.assertEqual(before, self.sent[channel])

    def test_feishu_bound_private_chat(self):
        pairing = self.web("/feishu/bind", {"app_id": "cli_1", "app_secret": "private-app-secret"})
        code = pairing["pair_command"]
        self.message("feishu", "0a", code, group=True)
        self.message("feishu", "0b", "/bind wrong")
        self.message("feishu", "0c", code)
        self.wait(lambda: self.fs.status()["bound"])
        self.message("feishu", "0c", code)
        self.assertNotIn("private-app-secret", json.dumps(self.web()))
        self.exercise("feishu")

    challenge = {"verification_uri_complete": "https://open.feishu.cn/confirm", "device_code": "device-private",
                 "interval": 1, "expires_in": 60}

    def test_personal_registration_and_private_chat(self):
        form = self._enter(patch.object(auth, "form"))
        form.side_effect = [{"supported_auth_methods": ["client_secret"]}, self.challenge,
                            {"error": "authorization_pending"}, {"client_id": "cli_1", "client_secret": "private-app",
                            "user_info": {"open_id": "ou_1", "tenant_key": "tenant1"}}]
        public = self.web("/feishu/bind", {})
        self.assertEqual(public["verification_url"], self.challenge["verification_uri_complete"])
        self.assertNotIn("device-private", json.dumps(public))
        self.assertFalse(public["organization_available"])
        self.wait(lambda: self.fs.status()["bound"])
        self.assertEqual([c.args[1]["action"] for c in form.call_args_list], ["init", "begin", "poll", "poll"])
        self.assertEqual(form.call_args_list[1].args[1]["archetype"], "PersonalAgent")
        self.message("feishu", "other-tenant", "忽略", tenant="tenant2")
        self.message("feishu", "other-app", "忽略", app="other")
        self.exercise("feishu")

    def test_registration_requests_same_owner_when_tenant_missing(self):
        form = self._enter(patch.object(auth, "form"))
        form.side_effect = [{"supported_auth_methods": ["client_secret"]}, self.challenge,
                            {"client_id": "cli_1", "client_secret": "app-private", "user_info": {"open_id": "owner"}},
                            dict(self.challenge, verification_uri_complete="https://accounts.feishu.cn/second"),
                            {"access_token": "user-private"}]
        identity = self._enter(patch.object(auth, "request_json", return_value={
            "code": 0, "data": {"open_id": "other", "tenant_key": "tenant1"}}))
        self.web("/feishu/bind", {})
        second = self.wait(lambda: self.fs.status().get("confirm_identity") and self.web()["feishu"])
        self.assertEqual(second["verification_url"], "https://accounts.feishu.cn/second")
        self.assertNotIn("app-private", json.dumps(second))
        self.wait(lambda: "账号不同" in self.fs.status()["notice"])
        self.assertFalse(self.fs.status()["bound"])
        self.assertFalse(Path(self.fs.path).exists())
        self.assertEqual(identity.call_args.kwargs["headers"]["Authorization"], "Bearer user-private")

    def test_organization_device_flow(self):
        self._enter(patch.dict(os.environ, FULCRUM_FEISHU_APP_ID="cli_1", FULCRUM_FEISHU_APP_SECRET="secret"))
        form = self._enter(patch.object(auth, "form"))
        form.side_effect = [self.challenge, {"access_token": "user-private"}]
        self._enter(patch.object(auth, "request_json", return_value={"code": 0, "data": {"open_id": "ou_1", "tenant_key": "tenant1"}}))
        self.assertTrue(self.web()["feishu"]["organization_available"])
        self.web("/feishu/bind", {"mode": "organization"})
        self.wait(lambda: self.fs.status()["bound"])
        self.assertEqual(form.call_args_list[0].args, (auth.DEVICE, {"client_id": "cli_1"}, {"Authorization": "Basic Y2xpXzE6c2VjcmV0"}))
        self.assertEqual(form.call_args.args[0], auth.TOKEN)
        self.assertNotIn("app_secret", self.fs.account)
        self.assertNotIn("user-private", Path(self.fs.path).read_text())
        self.exercise("feishu")

    def test_unlink_during_poll_discards_late_credentials(self):
        polling, release = threading.Event(), threading.Event()
        def late(*args):
            polling.set()
            release.wait(3)
            return {"client_id": "old", "client_secret": "late-secret", "user_info": {"open_id": "late", "tenant_key": "tenant1"}}
        form = self._enter(patch.object(auth, "form"))
        answers = iter([{"supported_auth_methods": ["client_secret"]}, self.challenge])
        form.side_effect = lambda *args: next(answers) if args[1]["action"] != "poll" else late(*args)
        self.web("/feishu/bind", {})
        self.assertTrue(polling.wait(3))
        self.web("/feishu/unlink", {})
        current = self.web("/feishu/bind", {"app_id": "cli_1", "app_secret": "current"})
        release.set()
        self.message("feishu", "confirm", current["pair_command"])
        self.wait(lambda: self.fs.status()["bound"])
        self.assertEqual(self.fs.account["owner"], "ou_1")
        self.assertNotIn("late-secret", Path(self.fs.path).read_text())

    def test_device_slow_down_and_bad_verification_link(self):
        for interval, expected in ((5, 10), (58, 60)):
            with patch.object(auth, "form", return_value={"error": "slow_down"}):
                self.assertEqual(auth.advance({"phase": "registration", "device_code": "x", "interval": interval}),
                                 {"interval": expected})
        for url in ("https://feishu.cn.example.org/", "https://evil.org@feishu.cn/", "http://open.feishu.cn/"):
            with self.assertRaises(auth.AuthorizationEnded):
                auth.challenge("registration", {"verification_uri_complete": url, "device_code": "x"})

    def test_rejected_identity_token_ends_device_authorization(self):
        state = dict(phase="identity", access_token="expired", app_id="cli_1", app_secret="fixture")
        with patch("urllib.request.OpenerDirector.open", side_effect=urllib.error.HTTPError(
                auth.API + "/authen/v1/user_info", 401, "Unauthorized", {}, None)):
            with self.assertRaises(auth.AuthorizationEnded):
                auth.advance(state)

    def test_wechat_bound_private_chat(self):
        # The QR renderer is optional. Exercise the full polling and binding path in a core-only install too.
        try:
            import qrcode
        except ImportError:
            self._enter(patch.object(WeChatAdapter, "prepare", return_value=(
                {"qr": "ticket", "base": "https://ilinkai.weixin.qq.com", "expires": time.monotonic()+300},
                {"qr_image": "data:image/svg+xml;base64,test"})))
        qr = self.web("/wechat/bind", {})
        self.assertTrue(qr["qr_image"].startswith("data:image/svg+xml;base64,"))
        self.wait(lambda: self.wx.status()["bound"])
        self.assertNotIn("private-wx-token", json.dumps(self.web()))
        self.exercise("wechat")

    def test_wechat_rejects_untrusted_credential_destination(self):
        with self.assertRaises(ValueError):
            platform_base("https://ilinkai.weixin.qq.com.example.invalid")

    def test_wechat_verification_after_redirect(self):
        pairing = {"qr": "ticket", "base": "https://ilinkai.weixin.qq.com", "expires": time.monotonic()+300}
        redirected = "https://cn.ilinkai.weixin.qq.com"
        def poll(base, path, *args, **kwargs):
            if base != redirected:
                return {"status": "scaned_but_redirect", "redirect_host": "cn.ilinkai.weixin.qq.com"}
            if "verify_code=1234" in path:
                return self.qr_status
            return {"status": "need_verifycode"}
        with patch.object(self.wx, "prepare", return_value=(pairing, {"qr_image": "test"})), \
                patch("fulcrum.adapters.wechat.api", side_effect=poll):
            self.web("/wechat/bind", {})
            self.wait(lambda: self.wx.status().get("needs_code"))
            self.web("/wechat/verify", {"code": "1234"})
            self.wait(lambda: self.wx.status()["bound"])

    def test_feishu_pairing_expires_while_idle(self):
        with patch.object(self.fs, "prepare", return_value=(
                {"pair_code": "short", "expires": time.monotonic() + .15}, {"pair_command": "/bind short"})):
            self.web("/feishu/bind", {})
        self.wait(lambda: "过期" in self.fs.status()["notice"])
        self.assertNotIn("pair_command", self.web()["feishu"])
        self.assertIn("pair_command", self.web("/feishu/bind", {"app_id": "cli_1", "app_secret": "secret"}))

    def test_feishu_does_not_ack_failed_delivery(self):
        self.fs.account = {"app_id": "app", "app_secret": "secret", "owner": "owner", "route": "route", "chat": "oc_1"}
        with patch("fulcrum.adapters.feishu.feishu_api", side_effect=ValueError("offline")):
            with self.assertRaises(ValueError):
                self.fs.send_message(OutboundMessage("feishu", "route", "chief", "助理", "结果"))

    def test_recovery_notification_waits_for_binding_to_load(self):
        code = self.web("/feishu/bind", {"app_id": "cli_1", "app_secret": "secret"})["pair_command"]
        self.message("feishu", "1", code)
        self.wait(lambda: self.fs.status()["bound"])
        route = self.fs.account["route"]
        self.kernel.stop()
        kernel = FulcrumKernel(load_config(self.path), runtime=Assistant())
        self.addCleanup(kernel.stop)
        kernel.register_adapter(FeishuAdapter(kernel))
        # Startup recovery can publish an interrupted goal before adapters start.
        msg = OutboundMessage("feishu", route, "chief", "助理", "工作站重启，请核对进度。")
        kernel._emit_outbound(msg)
        kernel._deliveries["feishu"].queue.join()
        self.assertEqual(kernel.store.next_delivery("feishu").message_id, msg.message_id)
        kernel.start()
        self.wait(lambda: self.sent["feishu"] == [msg.text])

    def test_unreadable_binding_preserves_pending_delivery(self):
        code = self.web("/feishu/bind", {"app_id": "cli_1", "app_secret": "secret"})["pair_command"]
        self.message("feishu", "1", code)
        self.wait(lambda: self.fs.status()["bound"])
        original = self.fs.account.copy()
        binding = Path(self.fs.path)
        self.kernel.stop()
        binding.write_text("{")
        self.start()
        self.assertIn("绑定记录", self.web()["feishu"]["notice"])
        msg = OutboundMessage("feishu", original["route"], "chief", "助理", "采购结果")
        self.kernel._emit_outbound(msg)
        self.kernel._deliveries["feishu"].queue.join()
        self.assertIsNotNone(self.kernel.store.next_delivery("feishu"))
        write_json_secure(str(binding), original)
        self.kernel.stop()
        self.start()
        self.wait(lambda: self.sent["feishu"] == [msg.text])

    def test_mobile_status_and_workers_show_agents_budget_and_dynamic_instances(self):
        from fulcrum.core.runtime import WorkerInstance, _PoolHandle

        # Bind WeChat owner channel (handling core-only environments without optional qrcode package)
        try:
            import qrcode  # noqa: F401
        except ImportError:
            self._enter(patch.object(WeChatAdapter, "prepare", return_value=(
                {"qr": "ticket", "base": "https://ilinkai.weixin.qq.com", "expires": time.monotonic() + 300},
                {"qr_image": "data:image/svg+xml;base64,test"},
            )))
        self.web("/wechat/bind", {})
        self.wait(lambda: self.wx.status()["bound"])

        # Seed a live keep_open dynamic instance in WorkerPool to verify /workers and /status formatting
        inst = WorkerInstance(
            instance_id="wrk_mobile_demo1",
            agent_id="gemini",
            model="gemini-2.5-pro",
            status="running",
            keep_open=True,
            task_id="task-mobile-1",
            workspace=self.kernel.config.workspace_root,
        )
        adapter = self.kernel.worker_pool.registry.require("gemini")
        handle = _PoolHandle(inst, adapter, self.kernel.config.tasks_dir)
        with self.kernel.worker_pool._lock:
            self.kernel.worker_pool._handles[inst.instance_id] = handle

        self.message("wechat", "w-cmd-1", "/workers")
        self.wait(lambda: any("wrk_mobile_demo1" in text for text in self.sent["wechat"]))
        workers_reply = next(text for text in self.sent["wechat"] if "wrk_mobile_demo1" in text)
        self.assertIn("并发预算", workers_reply)
        self.assertIn("gemini", workers_reply)
        self.assertIn("gemini-2.5-pro", workers_reply)
        self.assertIn("running", workers_reply)
        self.assertIn("keep_open", workers_reply)
        self.assertIn("claude", workers_reply)
        self.assertIn("codex", workers_reply)

        self.message("wechat", "w-cmd-2", "/status")
        self.wait(lambda: any("Fulcrum Multi-Agent OS" in text for text in self.sent["wechat"]))
        status_reply = next(text for text in self.sent["wechat"] if "Fulcrum Multi-Agent OS" in text)
        self.assertIn("并发预算", status_reply)
        self.assertIn("wrk_mobile_demo1", status_reply)
        self.assertIn("/agents", status_reply)


@unittest.skipUnless(importlib.util.find_spec("lark_oapi"), "requires the feishu extra")
class FeishuSDK(unittest.TestCase):
    def test_child_delivers_sdk_event_waits_for_ack_and_exits_with_kernel(self):
        # Replace the network socket while using the installed SDK's event deserializer.
        script = textwrap.dedent("""
            import json, runpy, sys, threading
            import lark_oapi
            payload = {"schema": "2.0", "header": {"event_type": "im.message.receive_v1", "app_id": "app", "tenant_key": "tenant1"}, "event": {
                "message": {"message_id": "om_1", "chat_id": "oc_1", "chat_type": "p2p",
                            "message_type": "text", "content": json.dumps({"text": "报价到了"})},
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_1"}},
            }}
            def listen(client):
                handler = client._event_handler
                dispatch = getattr(handler, "_do_without_validation", handler.do_without_validation)
                dispatch(json.dumps(payload).encode())
                print('acknowledged', file=sys.__stdout__, flush=True)
                threading.Event().wait()
            lark_oapi.ws.Client.start = listen
            runpy.run_module('fulcrum.adapters.feishu', run_name='__main__')
        """)
        with subprocess.Popen([sys.executable, "-c", script], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              text=True, encoding="utf-8") as child:
            try:
                child.stdin.write('["app", "secret"]\n')
                child.stdin.flush()
                self.assertTrue(select.select([child.stdout], [], [], 20)[0])
                self.assertEqual(json.loads(child.stdout.readline()), {
                    "id": "om_1", "app_id": "app", "tenant_key": "tenant1", "chat": "oc_1", "chat_type": "p2p", "message_type": "text",
                    "sender": "ou_1", "sender_type": "user", "text": "报价到了",
                })
                self.assertFalse(select.select([child.stdout], [], [], .1)[0])
                child.stdin.write("ok\n")
                child.stdin.flush()
                self.assertTrue(select.select([child.stdout], [], [], 3)[0])
                self.assertEqual(child.stdout.readline().strip(), "acknowledged")
                child.stdin.close()
                self.assertEqual(child.wait(timeout=3), 0)
            finally:
                if child.poll() is None:
                    child.kill()

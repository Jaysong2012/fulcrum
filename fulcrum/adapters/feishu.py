"""Feishu self-built bot, using the official SDK for its outbound WebSocket."""

import hmac
import json
import os
import queue
import secrets
import subprocess
import sys
import threading
import time

from fulcrum.adapters.mobile import ChannelError, MobileChannel, request_json, require_module

API = "https://open.feishu.cn/open-apis"


def feishu_api(path, body, token=None):
    response = request_json(API + path, body, headers={"Authorization": "Bearer " + token} if token else {})
    if response.get("code") != 0:
        raise ChannelError(f"飞书拒绝了请求（错误码 {response.get('code')}），请检查应用凭据、权限及发布状态。")
    return response


class FeishuAdapter(MobileChannel):
    name = "feishu"

    def __init__(self, kernel, settings=None):
        super().__init__(kernel, settings)
        self.proc = None
        self.access = None

    def prepare(self, body):
        require_module("lark_oapi", "feishu")
        app_id, secret = body.get("app_id"), body.get("app_secret")
        if not all(isinstance(v, str) and v.strip() for v in (app_id, secret)):
            raise ValueError("请填写飞书应用的 App ID 和 App Secret。")
        account = {"app_id": app_id.strip(), "app_secret": secret.strip()}
        self._token(account)
        account["pair_code"] = secrets.token_hex(12)
        account["expires"] = time.monotonic() + 600
        return account, {"pair_command": "/bind " + account["pair_code"]}

    def _token(self, account):
        with self.changed:
            if self.access and self.access[:2] == (account["app_id"], account["app_secret"]):
                if self.access[2] > time.monotonic():
                    return self.access[3]
            data = feishu_api("/auth/v3/tenant_access_token/internal", {
                "app_id": account["app_id"], "app_secret": account["app_secret"],
            })
            token = data["tenant_access_token"]
            self.access = (account["app_id"], account["app_secret"], time.monotonic() + data["expire"] - 60, token)
            return token

    def interrupt(self):
        with self.changed:
            self.access = None
            if self.proc and self.proc.poll() is None:
                self.proc.terminate()

    def receive(self, account):
        with self.changed:
            if self.closed or self.account is not account:
                return
            proc = self.proc = subprocess.Popen(
                [sys.executable, "-m", "fulcrum.adapters.feishu"], stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, encoding="utf-8",
            )
        try:
            # The child owns the SDK's event loop. Its first frame is private and never appears in argv.
            proc.stdin.write(json.dumps([account["app_id"], account["app_secret"]]) + "\n")
            proc.stdin.flush()
            for line in proc.stdout:
                event = json.loads(line)
                with self.changed:
                    if self.closed or self.account is not account:
                        return
                    self._accept(account, event)
                    # Binding swaps temporary credentials for the confirmed account on this same connection.
                    if self.account is None:
                        return
                    account = self.account
                proc.stdin.write("ok\n")
                proc.stdin.flush()
            raise ChannelError("飞书长连接已断开，正在重连。请检查长连接模式及消息事件订阅。")
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            proc.stdin.close()
            proc.stdout.close()
            with self.changed:
                if self.proc is proc:
                    self.proc = None

    def _accept(self, account, event):
        if (event.get("chat_type") != "p2p" or event.get("sender_type") != "user"
                or event.get("message_type") != "text" or not all(event.get(k) for k in
                    ("sender", "chat", "id", "text"))):
            return
        if not account.get("owner"):
            expected = "/bind " + account["pair_code"]
            if hmac.compare_digest(event["text"].strip().encode(), expected.encode()):
                self.bind(account, {"app_id": account["app_id"], "app_secret": account["app_secret"],
                                    "owner": event["sender"], "chat": event["chat"]})
            return
        if (event["sender"] == account["owner"] and event["chat"] == account["chat"]
                and not event["text"].strip().startswith("/bind ")):
            self.notice = ""
            self.deliver_inbound(account, event["id"], event["text"])

    def send_text(self, account, text, part_id):
        token = self._token(account)
        try:
            feishu_api("/im/v1/messages?receive_id_type=chat_id", {
                "receive_id": account["chat"], "msg_type": "text",
                "content": json.dumps({"text": text}, ensure_ascii=False), "uuid": part_id,
            }, token)
        except ValueError:
            with self.changed:
                self.access = None
            raise


def _listen_child():
    frames = sys.stdout
    sys.stdout = sys.stderr
    import lark_oapi as lark

    app_id, secret = json.loads(sys.stdin.readline())
    acks = queue.SimpleQueue()

    def read_acks():
        for line in sys.stdin:
            acks.put(line)
        # The kernel's pipe also owns the lifetime of the SDK subscription.
        os._exit(0)

    threading.Thread(target=read_acks, daemon=True).start()

    def received(data):
        msg, sender = data.event.message, data.event.sender
        if msg.chat_type != "p2p" or msg.message_type != "text" or sender.sender_type != "user":
            return
        event = {"id": msg.message_id, "chat": msg.chat_id, "chat_type": msg.chat_type,
                 "message_type": msg.message_type, "sender": sender.sender_id.open_id,
                 "sender_type": sender.sender_type, "text": json.loads(msg.content).get("text")}
        print(json.dumps(event), file=frames, flush=True)
        if acks.get() != "ok\n":
            raise RuntimeError("Kernel did not accept the event")

    handler = lark.EventDispatcherHandler.builder("", "").register_p2_im_message_receive_v1(received).build()
    lark.ws.Client(app_id, secret, event_handler=handler, log_level=lark.LogLevel.ERROR).start()


if __name__ == "__main__":
    _listen_child()

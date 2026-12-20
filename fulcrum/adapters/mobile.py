"""Private text channels. A binding identifies one owner and one destination."""

import base64
import hashlib
import importlib.util
import io
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.request
import uuid

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.config import write_json_secure
from fulcrum.core.gateway import NoRedirect
from fulcrum.core.types import InboundMessage


def require_module(name, extra):
    if importlib.util.find_spec(name) is None:
        raise ValueError(f"请在运行 Fulcrum 的 Python 环境安装渠道依赖：python3 -m pip install '.[{extra}]'")


def qr_image(content):
    import qrcode
    from qrcode.image.svg import SvgPathImage

    buf = io.BytesIO()
    qrcode.make(content, image_factory=SvgPathImage).save(buf)
    return "data:image/svg+xml;base64," + base64.b64encode(buf.getvalue()).decode()


def request_json(url, body=None, *, headers=None, timeout=15):
    data = None if body is None else json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=timeout) as res:
            return json.load(res)
    except urllib.error.HTTPError as exc:
        raise ValueError(f"渠道接口返回 HTTP {exc.code}") from None
    except (ValueError, OSError):
        raise ValueError("渠道接口连接失败，请检查网络后重试。") from None


class MobileChannel(ChannelAdapter):
    def __init__(self, kernel, settings=None):
        super().__init__(kernel, settings)
        self.path = os.path.join(kernel.config.data_dir, "channels", self.name + ".json")
        self.changed = threading.Condition()
        self.account = None
        self.pending = {}
        self.notice = ""
        self.closed = False
        self.thread = None
        self.pairing_timer = None

    def start(self, on_message):
        with self.changed:
            self.on_message = on_message
            try:
                with open(self.path, encoding="utf-8") as f:
                    self.account = json.load(f)
            except FileNotFoundError:
                pass
            except (OSError, ValueError):
                self.notice = "本地绑定记录无法读取，请重新绑定。"
            self.thread = threading.Thread(target=self._listen, daemon=True, name="fulcrum-" + self.name)
            self.thread.start()

    def stop(self):
        with self.changed:
            self.closed = True
            self._cancel_timer()
            self.changed.notify_all()
        self.interrupt()
        if self.thread:
            self.thread.join(timeout=2)

    def interrupt(self):
        """Wake a transport that is blocked waiting for an event."""

    def unlink(self):
        with self.changed:
            try:
                os.unlink(self.path)
            except FileNotFoundError:
                pass
            self._cancel_timer()
            self.account = None
            self.pending = {}
            self.notice = ""
            self.interrupt()
            self.changed.notify_all()
            return self.status()

    def status(self):
        with self.changed:
            return {"bound": bool(self.account and self.account.get("owner")),
                    "notice": self.notice, **self.pending}

    def begin(self, body):
        with self.changed:
            if self.thread is None:
                raise ValueError("渠道正在启动，请稍后重试。")
            if self.account or self.closed:
                raise ValueError("已有绑定或绑定正在进行，请先取消原绑定。")
            account, public = self.prepare(body)
            account["route"] = self.name + ":" + uuid.uuid4().hex
            self._set_pairing(account, public)
            return self.status()

    def _set_pairing(self, account, public):
        self._cancel_timer()
        self.account, self.pending, self.notice = account, public, ""
        self.pairing_timer = threading.Timer(account["expires"] - time.monotonic(), self._expire_pairing, (account,))
        self.pairing_timer.daemon = True
        self.pairing_timer.start()
        self.changed.notify_all()

    def _cancel_timer(self):
        if self.pairing_timer:
            self.pairing_timer.cancel()
            self.pairing_timer = None

    def _expire_pairing(self, account, notice="绑定已过期，请重新绑定。"):
        with self.changed:
            if self.account is account:
                self._cancel_timer()
                self.account, self.pending, self.notice = None, {}, notice
                self.interrupt()
                self.changed.notify_all()

    def _listen(self):
        while True:
            with self.changed:
                self.changed.wait_for(lambda: self.account is not None or self.closed)
                if self.closed:
                    return
                account = self.account
            try:
                self.receive(account)
            except Exception as exc:
                with self.changed:
                    if account is self.account and not self.closed:
                        self.notice = str(exc) if isinstance(exc, ChannelError) else "连接中断，正在重试。"
                        logging.warning("%s receive failed (%s)", self.name, type(exc).__name__)
                        self.changed.wait_for(lambda: self.closed or self.account is not account, timeout=5)

    def bind(self, account, credentials):
        # Called under changed after platform identity verification.
        state = dict(credentials, route=account["route"])
        if account["expires"] <= time.monotonic():
            self._expire_pairing(account)
            return
        write_json_secure(self.path, state)
        self._cancel_timer()
        self.account = state
        self.pending = {}
        self.notice = ""
        self.changed.notify_all()

    def deliver_inbound(self, account, message_id, text):
        if not message_id or not isinstance(text, str) or not text.strip():
            return
        key = json.dumps([self.name, account["app_id"], account["owner"], str(message_id)])
        result = self.on_message(InboundMessage(
            source=self.name, channel_id=account["route"], sender_id=account["owner"],
            sender_name="负责人", is_owner=True, target_seat=self.kernel.config.chief.id,
            message_id=self.name + "-" + hashlib.sha256(key.encode()).hexdigest(), text=text,
        ))
        if result.get("error") in ("kernel_stopping", "reloading_configuration") or self.kernel.reload_requested.is_set():
            raise RuntimeError("kernel restarting")

    def send_message(self, msg):
        with self.changed:
            account = self.account
            if self.closed or self.thread is None:
                raise RuntimeError("channel not running")
            if not account or not account.get("owner") or msg.channel_id != account["route"]:
                # Unlinking revokes this route, including its pending deliveries.
                return
        for i in range(0, len(msg.text), 1800):
            with self.changed:
                if self.account is not account:
                    return
            part_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{msg.message_id}/{i}"))
            self.send_text(account, msg.text[i:i + 1800], part_id)


class ChannelError(ValueError):
    """A status message safe to show to the local owner."""

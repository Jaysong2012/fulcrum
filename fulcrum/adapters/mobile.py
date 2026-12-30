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


class ChannelError(ValueError):
    """A status message safe to show to the local owner."""


class ChannelHTTPError(ChannelError):
    def __init__(self, status):
        super().__init__(f"渠道接口返回 HTTP {status}")
        self.status = status


def require_module(name, extra):
    if importlib.util.find_spec(name) is None:
        raise ValueError(f"请在运行 Fulcrum 的 Python 环境安装渠道依赖：python3 -m pip install '.[{extra}]'")


def qr_image(content):
    import qrcode
    from qrcode.image.svg import SvgPathImage

    buf = io.BytesIO()
    qrcode.make(content, image_factory=SvgPathImage).save(buf)
    return "data:image/svg+xml;base64," + base64.b64encode(buf.getvalue()).decode()


def request_json(url, body=None, *, headers=None, timeout=15, method=None):
    data = None if body is None else json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json", **(headers or {})},
        method=method,
    )
    try:
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=timeout) as res:
            return json.load(res)
    except urllib.error.HTTPError as exc:
        exc.close()
        raise ChannelHTTPError(exc.code) from None
    except (ValueError, OSError):
        raise ValueError("渠道接口连接失败，请检查网络后重试。") from None


class MobileChannel(ChannelAdapter):
    def __init__(self, kernel, settings=None):
        super().__init__(kernel, settings)
        self.path = os.path.join(kernel.config.data_dir, "channels", self.name + ".json")
        self.changed = threading.Condition()
        self.account = None
        self.binding_unreadable = False
        self.pending = {}
        self.notice = ""
        self.closed = False
        self.thread = None
        self.pairing_timer = None

    def start(self, on_message):
        with self.changed:
            self.on_message = on_message
            self._load_binding()
            self.thread = threading.Thread(target=self._listen, daemon=True, name="fulcrum-" + self.name)
            self.thread.start()

    def _load_binding(self):
        try:
            with open(self.path, encoding="utf-8") as f:
                binding = json.load(f)
            if not isinstance(binding, dict) or not all(binding.get(k) for k in ("owner", "app_id", "route")):
                raise ValueError("Incomplete binding")
        except FileNotFoundError:
            return
        except (OSError, ValueError):
            self.binding_unreadable = True
            self.notice = "本地绑定记录无法读取，待发消息已保留。请恢复文件或重新绑定。"
        else:
            self.account, self.binding_unreadable, self.notice = binding, False, ""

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
            self.binding_unreadable = False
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
                while self.account is None and not self.closed:
                    self.changed.wait(timeout=5 if self.binding_unreadable else None)
                    if self.binding_unreadable and self.account is None and not self.closed:
                        self._load_binding()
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
        self.binding_unreadable = False
        self.pending = {}
        self.notice = ""
        self.changed.notify_all()

    def _route_matches(self, account, channel_id):
        return bool(account and channel_id == account.get("route"))

    def _on_inbound_registered(self, local_message_id, remote_message_id):
        """Optional hook called immediately before routing an inbound message to the kernel."""

    def deliver_inbound(
        self,
        account,
        message_id,
        text,
        *,
        reply_to="",
        channel_id="",
        sender_id="",
        sender_name="负责人",
        is_owner=True,
        session_scope="owner",
        metadata=None,
    ):
        if not message_id or not isinstance(text, str) or not text.strip():
            return ""
        eff_sender = str(sender_id or account["owner"])
        eff_channel = str(channel_id or account["route"])
        key = json.dumps([self.name, account["app_id"], eff_sender, str(message_id)])
        local_mid = self.name + "-" + hashlib.sha256(key.encode()).hexdigest()
        self._on_inbound_registered(local_mid, str(message_id))
        result = self.on_message(InboundMessage(
            source=self.name,
            channel_id=eff_channel,
            sender_id=eff_sender,
            sender_name=str(sender_name or ("负责人" if is_owner else eff_sender)),
            is_owner=bool(is_owner),
            session_scope=str(session_scope or ("owner" if is_owner else "external_readonly")),
            target_seat=self.kernel.config.chief.id,
            message_id=local_mid,
            text=text,
            reply_to=str(reply_to or ""),
            metadata=dict(metadata) if isinstance(metadata, dict) else {},
        ))
        if result.get("error") in ("kernel_stopping", "reloading_configuration") or self.kernel.reload_requested.is_set():
            raise RuntimeError("kernel restarting")
        return local_mid

    def _on_message_sent(self, local_message_id, remote_message_id):
        """Optional hook called when the first chunk of an outbound message gets a platform receipt ID."""

    def _send_chunk(self, account, msg, chunk, part_id):
        return self.send_text(account, chunk, part_id)

    def send_message(self, msg):
        with self.changed:
            account = self.account
            if self.closed or self.thread is None:
                raise RuntimeError("channel not running")
            if self.binding_unreadable:
                raise ChannelError("等待恢复本地绑定记录。")
            if not account or not account.get("owner") or not self._route_matches(account, msg.channel_id):
                # Unlinking revokes this route (and any derived team sub-routes), including pending deliveries.
                return
        for i in range(0, len(msg.text), 1800):
            with self.changed:
                if self.account is not account:
                    return
            part_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{msg.message_id}/{i}"))
            remote_id = self._send_chunk(account, msg, msg.text[i:i + 1800], part_id)
            if i == 0 and remote_id:
                self._on_message_sent(msg.message_id, str(remote_id))

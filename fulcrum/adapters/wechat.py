"""Personal WeChat via iLink QR binding and outbound HTTPS long polling."""

import base64
import io
import os
import time
from urllib.parse import urlencode, urlsplit

from fulcrum.adapters.mobile import ChannelError, MobileChannel, request_json, require_module
from fulcrum.config import write_json_secure

BASE = "https://ilinkai.weixin.qq.com"


def platform_base(url):
    p = urlsplit(url)
    host = p.hostname or ""
    if (p.scheme != "https" or p.netloc != host or not host.endswith((".weixin.qq.com", ".wechat.com"))
            or p.path not in ("", "/") or p.query or p.fragment):
        raise ChannelError("微信返回了无法识别的服务地址。")
    return "https://" + host


def api(base, endpoint, body=None, token=None, timeout=15):
    headers = {"iLink-App-Id": "bot", "iLink-App-ClientVersion": str(0x02040A)}
    if body is not None:
        headers["AuthorizationType"] = "ilink_bot_token"
        uin = str(int.from_bytes(os.urandom(4), "big")).encode()
        headers["X-WECHAT-UIN"] = base64.b64encode(uin).decode()
    if token:
        headers["Authorization"] = "Bearer " + token
        body = dict(body, base_info={"channel_version": "2.4.10", "bot_agent": "Fulcrum"})
    result = request_json(platform_base(base) + "/ilink/bot/" + endpoint, body, headers=headers, timeout=timeout)
    code = result.get("ret") or result.get("errcode")
    if code:
        if code == -14:
            raise ChannelError("微信登录已过期，请解除绑定后重新扫码。")
        raise ChannelError(f"微信接口返回错误码 {int(code)}。")
    return result


class WeChatAdapter(MobileChannel):
    name = "wechat"

    def prepare(self, body):
        require_module("qrcode", "wechat")
        import qrcode
        from qrcode.image.svg import SvgPathImage

        qr = api(BASE, "get_bot_qrcode?bot_type=3", {"local_token_list": []})
        if not qr.get("qrcode") or not qr.get("qrcode_img_content"):
            raise ChannelError("微信没有返回登录二维码。")
        image = qrcode.make(qr["qrcode_img_content"], image_factory=SvgPathImage)
        buf = io.BytesIO()
        image.save(buf)
        return ({"qr": qr["qrcode"], "base": BASE, "expires": time.monotonic() + 300},
                {"qr_image": "data:image/svg+xml;base64," + base64.b64encode(buf.getvalue()).decode()})

    def verify(self, code):
        with self.changed:
            if not self.pending.get("needs_code") or not isinstance(code, str) or not code.strip():
                raise ValueError("当前没有等待确认的微信配对码。")
            self.account["verify_code"] = code.strip()
            self.pending.pop("needs_code")
            self.changed.notify_all()
            return self.status()

    def receive(self, account):
        if "qr" in account:
            self._poll_qr(account)
            return
        data = api(account["base"], "getupdates", {"get_updates_buf": account.get("cursor", "")},
                   account["token"], timeout=40)
        with self.changed:
            if self.closed or self.account is not account:
                return
            for msg in data.get("msgs") or []:
                items = msg.get("item_list") or []
                mid = msg.get("message_id") or next((i["msg_id"] for i in items if i.get("msg_id")), None)
                if (msg.get("from_user_id") != account["owner"] or msg.get("group_id")
                        or msg.get("message_type") != 1 or not mid):
                    continue
                if msg.get("context_token") and msg["context_token"] != account.get("context"):
                    write_json_secure(self.path, dict(account, context=msg["context_token"]))
                    account["context"] = msg["context_token"]
                text = "\n".join(item["text_item"]["text"] for item in items
                                 if item.get("type") == 1 and (item.get("text_item") or {}).get("text"))
                self.deliver_inbound(account, mid, text)
            if data.get("get_updates_buf") and data["get_updates_buf"] != account.get("cursor"):
                write_json_secure(self.path, dict(account, cursor=data["get_updates_buf"]))
                account["cursor"] = data["get_updates_buf"]
            self.notice = ""
            if not data.get("msgs"):
                self.changed.wait(timeout=0.5)

    def _poll_qr(self, account):
        with self.changed:
            if self.closed or self.account is not account:
                return
            if self.pending.get("needs_code"):
                self.changed.wait()
                return
            params = {"qrcode": account["qr"]}
            if account.get("verify_code"):
                params["verify_code"] = account["verify_code"]
        res = api(account["base"], "get_qrcode_status?" + urlencode(params), timeout=38)
        with self.changed:
            if self.closed or self.account is not account:
                return
            status = res.get("status")
            if status == "confirmed":
                if not all(res.get(k) for k in ("ilink_user_id", "ilink_bot_id", "bot_token")):
                    raise ChannelError("微信没有确认扫码者身份，请重新绑定。")
                self.bind(account, {"app_id": res["ilink_bot_id"], "owner": res["ilink_user_id"],
                                    "token": res["bot_token"], "base": platform_base(res.get("baseurl") or BASE)})
            elif status == "scaned_but_redirect":
                account["base"] = platform_base("https://" + res["redirect_host"])
            elif status == "need_verifycode":
                self.pending["needs_code"] = True
                if account.pop("verify_code", None):
                    self.notice = "请重新输入微信显示的配对码。"
            elif status in ("expired", "verify_code_blocked", "binded_redirect"):
                self._cancel_timer()
                self.account, self.pending, self.notice = None, {}, "微信未签发新凭据，请重新绑定。"
            else:
                if status == "scaned":
                    account.pop("verify_code", None)
                self.notice = "已扫码，请在微信确认。" if status == "scaned" else "等待微信扫码。"
                self.changed.wait(timeout=1)

    def send_text(self, account, text, part_id):
        if not account.get("context"):
            raise ChannelError("请先在绑定的微信对话中发送一条文字。")
        api(account["base"], "sendmessage", {"msg": {
            "from_user_id": "", "to_user_id": account["owner"], "client_id": part_id,
            "message_type": 2, "message_state": 2, "context_token": account["context"],
            "item_list": [{"type": 1, "text_item": {"text": text}}],
        }}, account["token"])

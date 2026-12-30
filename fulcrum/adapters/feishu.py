"""Feishu assistant supporting single-owner private chat, same-tenant team multi-member tiered Leader authorization, group @mentions & recall emergency stop."""

import hashlib
import hmac
import json
import logging
import os
import queue
import re
import secrets
import subprocess
import sys
import threading
import time

from fulcrum.adapters import feishu_auth as auth
from fulcrum.adapters.mobile import ChannelError, MobileChannel, qr_image, request_json, require_module
from fulcrum.config import normalize_feishu_adapter_config
from fulcrum.core.guardrails import collect_runtime_secrets

_FEISHU_REMOTE_ID_RE = re.compile(r"^om_[A-Za-z0-9_-]{1,128}$")
_SAFE_CHAT_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_MENTION_PLACEHOLDER_RE = re.compile(r"@_user_\d+\s*")
_FEISHU_EMOJI_MAP = {
    "👍": "THUMBSUP",
    "👎": "ThumbsDown",
    "⚡": "DONE",
    "✅": "DONE",
    "🎉": "PARTY",
    "❤️": "HEART",
    "❤": "HEART",
    "🔥": "Fire",
    "👀": "OnIt",
    "🙏": "THANKS",
    "👌": "OK",
}


def feishu_api(path, body, token=None, *, method=None):
    response = request_json(
        auth.API + path,
        body,
        headers={"Authorization": "Bearer " + token} if token else {},
        method=method,
    )
    if response.get("code") != 0:
        raise ChannelError(f"飞书拒绝了请求（错误码 {response.get('code')}），请检查应用凭据、权限及发布状态。")
    return response


def _peer_topic_slug(open_id):
    raw = re.sub(r"[^A-Za-z0-9._-]+", "-", str(open_id or "").strip()).strip("-._")
    digest = hashlib.sha256(str(open_id or "").encode("utf-8")).hexdigest()[:8]
    prefix = (raw[-16:] if raw else "member").strip("-._") or "member"
    return f"feishu-{prefix}-{digest}"


class FeishuAdapter(MobileChannel):
    name = "feishu"

    def __init__(self, kernel, settings=None):
        super().__init__(kernel, settings)
        self.proc = None
        self.access = None
        self._bot_open_id = ""
        self._bot_info_checked = False
        self._remote_message_ids = {}
        self._inbound_remote_index = {}  # remote_msg_id -> (channel_id, local_mid, session_scope, peer_id)

    def _team_policy(self):
        cfg_fs = getattr(getattr(self.kernel, "config", None), "feishu_adapter", None)
        merged = dict(self.settings or {})
        if isinstance(cfg_fs, dict):
            merged.update(cfg_fs)
        return normalize_feishu_adapter_config(merged)

    def status(self):
        policy = self._team_policy()
        with self.changed:
            base = super().status()
            tenant_bound = bool(self.account and self.account.get("tenant_key"))
        return dict(
            base,
            organization_available=all(auth.organization()),
            team_mode=policy["team_mode"],
            owner_open_ids_count=len(policy["owner_open_ids"]),
            readonly_open_ids_count=len(policy["readonly_open_ids"]),
            allow_group_mention=policy["allow_group_mention"],
            tenant_bound=tenant_bound,
        )

    def _route_matches(self, account, channel_id):
        if not account or not channel_id:
            return False
        base = str(account.get("route") or "")
        if not base:
            return False
        if channel_id == base:
            return True
        return channel_id.startswith(base + ":p2p:") or channel_id.startswith(base + ":group:")

    def _extract_subroute_chat_id(self, account, channel_id):
        base = str(account.get("route") or "")
        if not base or not channel_id or channel_id == base:
            return ""
        for marker in (":p2p:", ":group:"):
            prefix = base + marker
            if channel_id.startswith(prefix):
                candidate = channel_id[len(prefix):]
                if _SAFE_CHAT_ID_RE.fullmatch(candidate):
                    return candidate
        return ""

    def _authorization_view(self, state):
        public = {"authorizing": True}
        if "verification_url" in state:
            url = state["verification_url"]
            public.update(verification_url=url, qr_image=qr_image(url),
                          confirm_identity=bool(state.get("expected_owner")))
        return public

    def prepare(self, body):
        require_module("lark_oapi", "feishu")
        # Older local API clients can still explicitly pair a preconfigured bot.
        if "app_id" in body or "app_secret" in body:
            return self._pair_by_code(body)
        require_module("qrcode", "feishu")
        mode = body.get("mode", "personal")
        if mode == "personal":
            state = auth.begin_personal()
        elif mode == "organization":
            app_id, secret = auth.organization()
            if not app_id or not secret:
                raise ValueError("此工作站尚未配置组织应用。")
            state = auth.begin_device(dict(app_id=app_id, app_secret=secret, organization=True))
        else:
            raise ValueError("未知的飞书授权方式。")
        return state, self._authorization_view(state)

    def _pair_by_code(self, body):
        app_id, secret = body.get("app_id"), body.get("app_secret")
        if not all(isinstance(v, str) and v.strip() for v in (app_id, secret)):
            raise ValueError("请填写飞书应用的 App ID 和 App Secret。")
        account = {"app_id": app_id.strip(), "app_secret": secret.strip()}
        self._token(account)
        account["pair_code"] = secrets.token_hex(12)
        account["expires"] = time.monotonic() + 600
        return account, {"pair_command": "/bind " + account["pair_code"]}

    def _secret(self, account):
        if account.get("organization"):
            app_id, secret = auth.organization()
            if account["app_id"] != app_id or not secret:
                raise ChannelError("请恢复此绑定使用的组织应用配置，或重新绑定。")
            return secret
        return account["app_secret"]

    def _token(self, account):
        with self.changed:
            secret = self._secret(account)
            if self.access and self.access[:2] == (account["app_id"], secret):
                if self.access[2] > time.monotonic():
                    return self.access[3]
            data = feishu_api("/auth/v3/tenant_access_token/internal", {
                "app_id": account["app_id"], "app_secret": secret,
            })
            token = data["tenant_access_token"]
            self.access = (account["app_id"], secret, time.monotonic() + data["expire"] - 60, token)
            return token

    def interrupt(self):
        with self.changed:
            self.access = None
            self._bot_open_id = ""
            self._bot_info_checked = False
            self._inbound_remote_index.clear()
            if self.proc and self.proc.poll() is None:
                self.proc.terminate()

    def receive(self, account):
        if "phase" not in account:
            self._subscribe(account)
            return
        with self.changed:
            if self.changed.wait_for(lambda: self.closed or self.account is not account, timeout=account.get("interval", 0)):
                return
        try:
            next_state = auth.advance(account)
        except auth.AuthorizationEnded as exc:
            self._expire_pairing(account, str(exc))
            return
        with self.changed:
            if self.closed or self.account is not account:
                return
            if account["expires"] <= time.monotonic():
                self._expire_pairing(account)
            elif "owner" in next_state:
                if next_state.get("organization"):
                    next_state.pop("app_secret")
                self.bind(account, next_state)
            elif "phase" in next_state:
                next_state["route"] = account["route"]
                next_state.setdefault("expires", account["expires"])
                self._set_pairing(next_state, self._authorization_view(next_state))
            else:
                account["interval"] = next_state["interval"]
                self.notice = ""

    def _get_bot_open_id(self, account):
        if self._bot_info_checked:
            return self._bot_open_id
        self._bot_info_checked = True
        try:
            token = self._token(account)
            res = feishu_api("/bot/v3/info", None, token, method="GET")
            bot = res.get("bot") if isinstance(res, dict) else None
            if isinstance(bot, dict) and bot.get("open_id"):
                self._bot_open_id = str(bot["open_id"]).strip()
        except Exception:
            pass
        return self._bot_open_id

    def _is_bot_mentioned(self, account, event):
        mention_ids = event.get("mention_ids")
        if isinstance(mention_ids, list) and mention_ids:
            bot_oid = self._get_bot_open_id(account)
            if bot_oid:
                return bot_oid in mention_ids
            return True
        return bool(event.get("mentioned"))

    def _subscribe(self, account):
        with self.changed:
            if self.closed or self.account is not account:
                return
            secret = self._secret(account)
            proc = self.proc = subprocess.Popen(
                [sys.executable, "-m", "fulcrum.adapters.feishu"], stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, encoding="utf-8",
            )
        try:
            # The child owns the SDK's event loop. Its first frame is private and never appears in argv.
            proc.stdin.write(json.dumps([account["app_id"], secret]) + "\n")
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

    def _handle_recall_event(self, account, event):
        if event.get("app_id") != account["app_id"]:
            return
        remote_id = str(event.get("id") or "").strip()
        if not remote_id:
            return
        entry = self._inbound_remote_index.get(remote_id)
        if not entry:
            return
        ch_id, local_mid, scope, peer_id = entry
        if not self._route_matches(account, ch_id):
            return
        self.on_message_recalled(ch_id, local_mid, session_scope=scope, peer_id=peer_id)

    def _resolve_member_auth(self, account, event, policy):
        """
        Determines authorization & Leader routing for a Feishu message event (strictly fail-closed).
        Returns None if unauthorized, or dict with (channel_id, sender_id, sender_name, is_owner, session_scope, metadata).
        """
        chat_type = str(event.get("chat_type") or "")
        if chat_type not in ("p2p", "group"):
            return None
        is_group = chat_type == "group"
        sender = str(event.get("sender") or "").strip()
        chat_id = str(event.get("chat") or "").strip()
        if not sender or not _SAFE_CHAT_ID_RE.fullmatch(chat_id):
            return None

        bound_owner = str(account.get("owner") or "").strip()
        bound_tenant = str(account.get("tenant_key") or "").strip()
        event_tenant = str(event.get("tenant_key") or "").strip()

        # 1) Primary bound owner
        if sender == bound_owner:
            if bound_tenant and event_tenant != bound_tenant:
                return None
            if not is_group:
                if account.get("chat") and chat_id != account["chat"]:
                    return None
                return {
                    "channel_id": account["route"],
                    "sender_id": sender,
                    "sender_name": "负责人",
                    "is_owner": True,
                    "session_scope": "owner",
                    "metadata": {},
                }
            if not policy["allow_group_mention"] or not bound_tenant or event_tenant != bound_tenant:
                return None
            return {
                "channel_id": f"{account['route']}:group:{chat_id}",
                "sender_id": sender,
                "sender_name": "负责人",
                "is_owner": True,
                "session_scope": "owner",
                "metadata": {"is_group": True, "is_public": True},
            }

        # 2) Non-primary team member: MUST have verified same tenant_key (strictly fail-closed!)
        team_mode = policy["team_mode"]
        owner_ids = set(policy["owner_open_ids"])
        readonly_ids = set(policy["readonly_open_ids"])
        if team_mode == "owner_only" and not owner_ids and not readonly_ids:
            return None
        if not bound_tenant or event_tenant != bound_tenant:
            return None
        if is_group and not policy["allow_group_mention"]:
            return None

        # 2a) Secondary trusted owner in owner_open_ids -> own isolated owner Leader shard
        if sender in owner_ids:
            if is_group:
                return {
                    "channel_id": f"{account['route']}:group:{chat_id}",
                    "sender_id": sender,
                    "sender_name": f"团队负责人({sender[-8:]})",
                    "is_owner": True,
                    "session_scope": "owner",
                    "metadata": {"is_group": True, "is_public": True, "peer_id": sender},
                }
            return {
                "channel_id": f"{account['route']}:p2p:{chat_id}",
                "sender_id": sender,
                "sender_name": f"团队负责人({sender[-8:]})",
                "is_owner": True,
                "session_scope": "owner",
                "metadata": {"topic_slug": _peer_topic_slug(sender), "peer_id": sender},
            }

        # 2b) Team readonly member (tenant_readonly OR explicit readonly_open_ids) -> external_readonly shard
        allow_readonly = (team_mode == "tenant_readonly") or (sender in readonly_ids)
        if not allow_readonly:
            return None
        if not self.kernel.is_multi_identity_enabled():
            return None

        sub = "group" if is_group else "p2p"
        return {
            "channel_id": f"{account['route']}:{sub}:{chat_id}",
            "sender_id": sender,
            "sender_name": f"团队成员({sender[-8:]})",
            "is_owner": False,
            "session_scope": "external_readonly",
            "metadata": {"peer_id": sender, "is_group": is_group, "is_public": is_group},
        }

    def _accept(self, account, event):
        if event.get("event_type") == "recall":
            self._handle_recall_event(account, event)
            return

        if (event.get("app_id") != account["app_id"]
                or event.get("sender_type") != "user"
                or event.get("message_type") != "text"
                or not all(event.get(k) for k in ("sender", "chat", "id", "text"))):
            return

        chat_type = str(event.get("chat_type") or "")
        # Unbound pairing flow only accepts private p2p `/bind <code>`
        if not account.get("owner"):
            if chat_type != "p2p":
                return
            expected = "/bind " + account["pair_code"]
            if hmac.compare_digest(event["text"].strip().encode(), expected.encode()):
                creds = {
                    "app_id": account["app_id"],
                    "app_secret": account["app_secret"],
                    "owner": event["sender"],
                    "chat": event["chat"],
                }
                if event.get("tenant_key"):
                    creds["tenant_key"] = str(event["tenant_key"])
                self.bind(account, creds)
            return

        raw_text = str(event["text"] or "")
        if raw_text.strip().startswith("/bind "):
            return

        policy = self._team_policy()
        # Group non-mention messages passively feed the redacted GroupContextWindow (0 tokens, no reply)
        if chat_type == "group":
            if not policy["allow_group_mention"]:
                return
            bound_tenant = str(account.get("tenant_key") or "").strip()
            event_tenant = str(event.get("tenant_key") or "").strip()
            chat_id = str(event.get("chat") or "").strip()
            if not bound_tenant or event_tenant != bound_tenant or not _SAFE_CHAT_ID_RE.fullmatch(chat_id):
                return
            clean_text = _MENTION_PLACEHOLDER_RE.sub("", raw_text).strip()
            if not self._is_bot_mentioned(account, event):
                if clean_text:
                    self.kernel.group_context.record_message(
                        self.name,
                        f"{account['route']}:group:{chat_id}",
                        f"成员({str(event['sender'])[-8:]})",
                        clean_text,
                        is_public=True,
                        extra_secrets=collect_runtime_secrets(self.kernel.config),
                    )
                return
            if not clean_text:
                return
            deliver_text = clean_text
        else:
            if chat_type != "p2p":
                return
            deliver_text = raw_text

        authz = self._resolve_member_auth(account, event, policy)
        if authz is None:
            return

        self.notice = ""
        parent = str(event.get("parent_id") or "")
        mapped_reply = self._reverse_message_id(parent) if parent else ""
        local_mid = self.deliver_inbound(
            account,
            event["id"],
            deliver_text,
            reply_to=mapped_reply or parent,
            channel_id=authz["channel_id"],
            sender_id=authz["sender_id"],
            sender_name=authz["sender_name"],
            is_owner=authz["is_owner"],
            session_scope=authz["session_scope"],
            metadata=authz["metadata"],
        )
        if local_mid:
            self._inbound_remote_index[str(event["id"])] = (
                authz["channel_id"],
                local_mid,
                authz["session_scope"],
                authz["sender_id"],
            )
            if len(self._inbound_remote_index) > 512:
                self._inbound_remote_index.pop(next(iter(self._inbound_remote_index)), None)

    def _on_inbound_registered(self, local_message_id, remote_message_id):
        if local_message_id and remote_message_id:
            self._on_message_sent(local_message_id, str(remote_message_id))

    def _on_message_sent(self, local_message_id, remote_message_id):
        with self.changed:
            self._remote_message_ids[local_message_id] = remote_message_id
            if len(self._remote_message_ids) > 512:
                oldest = next(iter(self._remote_message_ids))
                self._remote_message_ids.pop(oldest, None)

    def _reverse_message_id(self, remote_message_id):
        with self.changed:
            for local_id, remote_id in self._remote_message_ids.items():
                if remote_id == remote_message_id:
                    return local_id
        return ""

    def _resolve_remote_message_id(self, message_id):
        with self.changed:
            mapped = self._remote_message_ids.get(message_id)
        candidate = mapped if mapped else message_id
        if isinstance(candidate, str) and _FEISHU_REMOTE_ID_RE.fullmatch(candidate):
            return candidate
        return ""

    @staticmethod
    def _normalize_feishu_emoji(emoji):
        raw = str(emoji or "").strip()
        if not raw:
            return ""
        if raw in _FEISHU_EMOJI_MAP:
            return _FEISHU_EMOJI_MAP[raw]
        if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,39}", raw):
            return raw
        return "DONE"

    def _send_chunk(self, account, msg, chunk, part_id):
        return self.send_text(account, chunk, part_id, channel_id=msg.channel_id)

    def send_text(self, account, text, part_id, *, channel_id=""):
        token = self._token(account)
        sub_chat = self._extract_subroute_chat_id(account, channel_id) if channel_id else ""
        if sub_chat:
            recipient_type, receive_id = "chat_id", sub_chat
        elif account.get("chat"):
            recipient_type, receive_id = "chat_id", account["chat"]
        else:
            recipient_type, receive_id = "open_id", account["owner"]
        try:
            receipt = feishu_api("/im/v1/messages?receive_id_type=" + recipient_type, {
                "receive_id": receive_id,
                "msg_type": "text",
                "content": json.dumps({"text": text}, ensure_ascii=False),
                "uuid": part_id,
            }, token)
            remote_id = (receipt.get("data") or {}).get("message_id")
            if not remote_id:
                raise ChannelError("飞书未返回消息回执，将重试投递。")
            return remote_id
        except ValueError:
            with self.changed:
                self.access = None
            raise

    def edit_message(self, channel_id, message_id, text):
        """In-place text message update via Feishu `PUT /im/v1/messages/{message_id}`; degrades cleanly to False."""
        with self.changed:
            account = self.account
            if self.closed or not account or not account.get("owner") or not self._route_matches(account, channel_id):
                return False
        remote_id = self._resolve_remote_message_id(message_id)
        if not remote_id:
            return False
        try:
            token = self._token(account)
            feishu_api(
                f"/im/v1/messages/{remote_id}",
                {
                    "msg_type": "text",
                    "content": json.dumps({"text": str(text)[:1800]}, ensure_ascii=False),
                },
                token,
                method="PUT",
            )
            return True
        except Exception:
            return False

    def react_message(self, channel_id, message_id, emoji):
        """Adds an emoji reaction via Feishu message reactions API (mapping Unicode emojis to Feishu enum names)."""
        with self.changed:
            account = self.account
            if self.closed or not account or not account.get("owner") or not self._route_matches(account, channel_id):
                return False
        remote_id = self._resolve_remote_message_id(message_id)
        emoji_type = self._normalize_feishu_emoji(emoji)
        if not remote_id or not emoji_type:
            return False
        try:
            token = self._token(account)
            feishu_api(
                f"/im/v1/messages/{remote_id}/reactions",
                {"reaction_type": {"emoji_type": emoji_type}},
                token,
            )
            return True
        except Exception as exc:
            logging.warning("Feishu react_message failed (%s: %s)", emoji_type, exc)
            return False


def _listen_child():
    frames = sys.stdout
    sys.stdout = sys.stderr
    import lark_oapi as lark

    init_frame = json.loads(sys.stdin.readline())
    app_id, secret = init_frame[0], init_frame[1]
    acks = queue.SimpleQueue()

    def read_acks():
        for line in sys.stdin:
            acks.put(line)
        # The kernel's pipe also owns the lifetime of the SDK subscription.
        os._exit(0)

    threading.Thread(target=read_acks, daemon=True).start()

    def _emit_frame(payload):
        print(json.dumps(payload, ensure_ascii=False), file=frames, flush=True)
        if acks.get() != "ok\n":
            raise RuntimeError("Kernel did not accept the event")

    def received(data):
        msg, sender = data.event.message, data.event.sender
        if msg.message_type != "text" or sender.sender_type != "user":
            return
        if msg.chat_type not in ("p2p", "group"):
            return
        mentions = getattr(msg, "mentions", None) or []
        mention_ids = []
        for m in mentions:
            mid_obj = getattr(m, "id", None)
            oid = getattr(mid_obj, "open_id", "") if mid_obj is not None else ""
            if oid:
                mention_ids.append(str(oid))
        event = {
            "id": msg.message_id,
            "chat": msg.chat_id,
            "chat_type": msg.chat_type,
            "parent_id": getattr(msg, "parent_id", "") or "",
            "app_id": data.header.app_id,
            "tenant_key": sender.tenant_key or data.header.tenant_key,
            "message_type": msg.message_type,
            "sender": sender.sender_id.open_id,
            "sender_type": sender.sender_type,
            "mentioned": bool(mentions),
            "mention_ids": mention_ids,
            "text": json.loads(msg.content).get("text"),
        }
        _emit_frame(event)

    def recalled(data):
        ev = getattr(data, "event", None)
        mid = getattr(ev, "message_id", "") if ev else ""
        if not mid:
            return
        _emit_frame({
            "event_type": "recall",
            "id": mid,
            "chat": getattr(ev, "chat_id", "") or "",
            "chat_type": getattr(ev, "chat_type", "") or "",
            "app_id": data.header.app_id,
        })

    builder = lark.EventDispatcherHandler.builder("", "").register_p2_im_message_receive_v1(received)
    if hasattr(builder, "register_p2_im_message_recalled_v1"):
        builder = builder.register_p2_im_message_recalled_v1(recalled)
    handler = builder.build()
    lark.ws.Client(app_id, secret, event_handler=handler, log_level=lark.LogLevel.ERROR).start()


if __name__ == "__main__":
    _listen_child()

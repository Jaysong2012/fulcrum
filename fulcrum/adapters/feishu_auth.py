"""Feishu device authorization for a personal bot or an operator-provided app."""

import base64
import json
import os
import re
import time
import urllib.error
import urllib.request
from urllib.parse import urlencode, urlsplit

from fulcrum.adapters.mobile import ChannelError, ChannelHTTPError, request_json
from fulcrum.core.gateway import NoRedirect

REGISTRATION = "https://accounts.feishu.cn/oauth/v1/app/registration"
DEVICE = "https://accounts.feishu.cn/oauth/v1/device_authorization"
API = "https://open.feishu.cn/open-apis"
TOKEN = API + "/authen/v2/oauth/token"


class AuthorizationEnded(ChannelError):
    """This authorization needs a fresh user action."""


def organization():
    return os.getenv("FULCRUM_FEISHU_APP_ID", "").strip(), os.getenv("FULCRUM_FEISHU_APP_SECRET", "").strip()


def form(url, fields, headers=None):
    req = urllib.request.Request(url, data=urlencode(fields).encode(),
                                 headers={"Content-Type": "application/x-www-form-urlencoded", **(headers or {})})
    try:
        try:
            res = urllib.request.build_opener(NoRedirect()).open(req, timeout=12)
        except urllib.error.HTTPError as exc:
            if exc.code not in (400, 401, 403):
                exc.close()
                raise ChannelError(f"飞书授权接口返回 HTTP {exc.code}。") from None
            res = exc  # OAuth pending and denied responses also carry a JSON body.
        with res:
            data = json.load(res)
            if not isinstance(data, dict) or (res.status >= 400 and not data.get("error")):
                raise AuthorizationEnded("飞书未接受此次授权请求，请重新连接。")
            return data
    except (OSError, json.JSONDecodeError):
        raise ChannelError("飞书授权接口连接失败，请检查网络。") from None


def field(data, key):
    value = data.get(key) if isinstance(data, dict) else None
    if not isinstance(value, str) or not value.strip():
        raise AuthorizationEnded("飞书未返回完整的授权信息，请重新连接。")
    return value


def challenge(phase, result, **credentials):
    url = field(result, "verification_uri_complete")
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or not re.fullmatch(r"(?:[a-z0-9-]+\.)*feishu\.cn(?::443)?", parsed.netloc, re.I | re.ASCII)
            or "\\" in url or any(ord(c) <= 32 for c in url)):
        raise AuthorizationEnded("飞书返回的授权链接无效，请重新连接。")
    try:
        ttl = int(result.get("expires_in", 600))
        interval = int(result.get("interval", 5))
    except (TypeError, ValueError):
        raise AuthorizationEnded("飞书返回的授权期限无效。") from None
    if ttl <= 0:
        raise AuthorizationEnded("飞书授权已过期，请重新连接。")
    return dict(phase=phase, verification_url=url, device_code=field(result, "device_code"),
                interval=max(1, interval), expires=time.monotonic() + ttl, **credentials)


def begin_personal():
    methods = form(REGISTRATION, {"action": "init"}).get("supported_auth_methods", [])
    if "client_secret" not in methods:
        raise AuthorizationEnded("飞书当前未开放个人机器人注册。")
    result = form(REGISTRATION, {"action": "begin", "archetype": "PersonalAgent",
                                 "auth_method": "client_secret", "request_user_info": "open_id"})
    return challenge("registration", result)


def begin_device(credentials):
    auth = base64.b64encode((credentials["app_id"] + ":" + credentials["app_secret"]).encode()).decode()
    result = form(DEVICE, {"client_id": credentials["app_id"]}, {"Authorization": "Basic " + auth})
    return challenge("device", result, **credentials)


def advance(state):
    """One network step. Keep exchanged credentials in memory across transient failures."""
    phase = state["phase"]
    if phase == "begin_identity":
        return begin_device(state["credentials"])
    if phase == "identity":
        try:
            result = request_json(API + "/authen/v1/user_info", headers={"Authorization": "Bearer " + state["access_token"]})
        except ChannelHTTPError as exc:
            if exc.status in (400, 401, 403):
                raise AuthorizationEnded("飞书未确认用户身份，请重新授权。") from None
            raise
        if result.get("code") != 0:
            raise AuthorizationEnded("飞书未确认用户身份，请重新授权。")
        person = result.get("data")
        owner = field(person, "open_id")
        if state.get("expected_owner", owner) != owner:
            raise AuthorizationEnded("两次确认的飞书账号不同，请用同一账号重新授权。")
        return dict(app_id=state["app_id"], app_secret=state["app_secret"], owner=owner,
                    tenant_key=field(person, "tenant_key"), organization=state.get("organization", False))

    if phase == "registration":
        result = form(REGISTRATION, {"action": "poll", "device_code": state["device_code"]})
    else:
        result = form(TOKEN, {"grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                              "client_id": state["app_id"], "client_secret": state["app_secret"],
                              "device_code": state["device_code"]})
    error = result.get("error")
    if error in ("authorization_pending", "slow_down"):
        interval = state["interval"]
        return {"interval": min(60, interval + 5) if error == "slow_down" else interval}
    if error:
        notice = "你已取消飞书授权。" if error == "access_denied" else "飞书授权已结束，请重新连接。"
        raise AuthorizationEnded(notice)
    if phase == "device":
        return dict(phase="identity", access_token=field(result, "access_token"), app_id=state["app_id"],
                    app_secret=state["app_secret"], **{k: state[k] for k in ("organization", "expected_owner") if k in state})

    app = dict(app_id=field(result, "client_id"), app_secret=field(result, "client_secret"))
    person = result.get("user_info")
    owner = field(person, "open_id")
    if person.get("tenant_key"):
        return dict(app, owner=owner, tenant_key=field(person, "tenant_key"))
    return dict(phase="begin_identity", credentials=dict(app, expected_owner=owner))

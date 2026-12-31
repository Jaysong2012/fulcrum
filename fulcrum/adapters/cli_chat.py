"""Interactive terminal REPL & single-shot CLI chat client/adapter for Fulcrum."""

from __future__ import annotations

import http.client
import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, TextIO, Tuple

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.config import FulcrumConfig, init_config_file, local_web_host, resolve_config_path
from fulcrum.core.gateway import NoRedirect
from fulcrum.core.leader_routing import resolve_leader_route
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.types import AuditLogEntry, DecisionItem, InboundMessage, OutboundMessage, StreamEvent, new_id


_ANSI_RESET = "\033[0m"
_ANSI_BOLD = "\033[1m"
_ANSI_DIM = "\033[2m"
_ANSI_CYAN = "\033[36m"
_ANSI_GREEN = "\033[32m"
_ANSI_YELLOW = "\033[33m"
_ANSI_RED = "\033[31m"
_ANSI_MAGENTA = "\033[35m"

_REPL_HELP_TEXT = """可用本地终端指令：
  /help               显示本帮助
  /project [id|main]  切换专属项目工作空间（owner:project:<id>）或回到全局 owner:main
  /topic [slug|main]  切换 Layer 2 话题分片（owner:topic:<slug>）或回到 owner:main
  /channel [id]       查看或切换当前对话频道（如 /channel web:chief 与 Web 控制台同步）
  /history [N]        查看当前频道最近 N 条历史消息（默认 10）
  /stream [on|off]    开关实时工具调用 / thinking 流式输出
  /quit · /exit       退出终端对话（或按 Ctrl+D）
  多行输入            单独输入 \"\"\" 开始/结束多行块，或行尾加 \\ 续行
  中断当前轮次        执行中按 Ctrl+C 请求停止当前轮次并返回提示符

可用内核 0-Token 指令（直接发送即可，不消耗模型 Token）：
  /board · /team · /done · /projects · /watch · /steer · /status · /workers · /agents · /topics · /items
  /goals · /goal <目标> [| 范围] · /todo · #N <选项|拒绝> · /approve <id> · /reject <id>
  /inject <instance_id> <指令> · /gateway [auto|<id>] · /stop · /new"""


def _should_use_color(stream: TextIO, no_color: bool = False) -> bool:
    if no_color or os.environ.get("NO_COLOR"):
        return False
    term = str(os.environ.get("TERM") or "").lower()
    if term == "dumb":
        return False
    try:
        return bool(stream.isatty())
    except Exception:
        return False


class CliChatAdapter(ChannelAdapter):
    """Lightweight ChannelAdapter used when `fulcrum chat` runs an embedded standalone kernel."""

    name = "cli"

    def __init__(self, kernel: Any, settings: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(kernel, settings or {})
        self._on_message: Optional[Callable[[InboundMessage], Dict[str, Any]]] = None

    def start(self, on_message: Callable[[InboundMessage], Dict[str, Any]]) -> None:
        self._on_message = on_message

    def stop(self) -> None:
        self._on_message = None

    def emit_inbound(self, msg: InboundMessage) -> Dict[str, Any]:
        if not self._on_message:
            return {"ok": False, "error": "adapter_not_started"}
        return self._on_message(msg)

    def send_message(self, msg: OutboundMessage) -> None:
        # StandaloneChatTransport consumes outbound events uniformly via EventBus (`message.outbound`).
        return

    def edit_message(self, channel_id: str, message_id: str, text: str) -> bool:
        """Updates a live progress card in SQLite and publishes `message.updated` on EventBus."""
        updated = self.kernel.store.update_message_text(message_id, text)
        self.kernel.event_bus.publish(
            "message.updated",
            {
                "message_id": message_id,
                "channel_id": channel_id,
                "text": text,
                "updated_at": time.time(),
            },
        )
        return bool(updated) or True

    def react_message(self, channel_id: str, message_id: str, emoji: str) -> bool:
        """Publishes a lightweight emoji receipt on EventBus (`message.reaction`)."""
        self.kernel.event_bus.publish(
            "message.reaction",
            {
                "message_id": message_id,
                "channel_id": channel_id,
                "emoji": str(emoji or ""),
                "created_at": time.time(),
            },
        )
        return True

    def on_stream_event(self, event: StreamEvent) -> None:
        return

    def on_decision_event(self, kind: str, item: DecisionItem) -> None:
        return

    def on_audit_event(self, entry: AuditLogEntry) -> None:
        return


class ChatRenderer:
    """Thread-safe terminal output formatter for streaming telemetry, replies, and async workbench alerts."""

    def __init__(
        self,
        *,
        out: Optional[TextIO] = None,
        err: Optional[TextIO] = None,
        color: Optional[bool] = None,
        no_color: bool = False,
        stream_enabled: bool = True,
        json_mode: bool = False,
        interactive: bool = True,
    ) -> None:
        self.out = out if out is not None else sys.stdout
        self.err = err if err is not None else sys.stderr
        self.color = _should_use_color(self.out, no_color=no_color) if color is None else bool(color)
        self.stream_enabled = bool(stream_enabled)
        self.json_mode = bool(json_mode)
        self.interactive = bool(interactive)
        self._lock = threading.Lock()
        self._last_thinking_ts = 0.0
        self._seen_progress_text: Dict[str, str] = {}

    def _c(self, text: str, *codes: str) -> str:
        if not self.color or not codes:
            return text
        return "".join(codes) + text + _ANSI_RESET

    def _write(self, stream: TextIO, text: str) -> None:
        with self._lock:
            stream.write(text)
            stream.flush()

    def write_line(self, text: str = "", *, to_err: bool = False) -> None:
        self._write(self.err if to_err else self.out, text + "\n")

    def render_banner(
        self,
        *,
        mode_label: str,
        node_name: str,
        seat_id: str,
        leader_key: str,
        channel_id: str,
    ) -> None:
        if self.json_mode:
            return
        header = self._c(f"⚡ Fulcrum Chat", _ANSI_BOLD, _ANSI_CYAN)
        meta = self._c(
            f"  node={node_name} · mode={mode_label} · seat={seat_id} · leader={leader_key} · channel={channel_id}",
            _ANSI_DIM,
        )
        hint = self._c("  输入消息开始对话；/help 查看本地与 0-Token 指令，/quit 或 Ctrl+D 退出。", _ANSI_DIM)
        self.write_line(f"{header}\n{meta}\n{hint}\n")

    def render_stream_event(self, ev: Dict[str, Any]) -> None:
        if self.json_mode or not self.stream_enabled:
            return
        kind = str(ev.get("kind") or "")
        summary = " ".join(str(ev.get("summary") or "").split())
        detail = ev.get("detail") if isinstance(ev.get("detail"), dict) else {}
        target = self.out if self.interactive else self.err

        if kind == "thinking":
            now = time.monotonic()
            if now - self._last_thinking_ts < 2.0:
                return
            self._last_thinking_ts = now
            snippet = f": {summary[:100]}" if summary else ""
            self._write(target, self._c(f"  · thinking{snippet}\n", _ANSI_DIM))
        elif kind == "tool_use":
            self._write(target, self._c(f"  ⚙ {summary[:140]}\n", _ANSI_DIM, _ANSI_CYAN))
        elif kind == "tool_result":
            if detail.get("is_error") or detail.get("success") is False:
                self._write(target, self._c(f"  ⚠ tool_result error: {summary[:140]}\n", _ANSI_YELLOW))
        elif kind in ("l3_blocked", "l3_match"):
            self._write(target, self._c(f"  🛡 {summary[:160]}\n", _ANSI_RED, _ANSI_BOLD))
        elif kind == "system":
            if summary and summary not in ("init", "system", "control_request", "control_cancel_request"):
                self._write(target, self._c(f"  ℹ {summary[:140]}\n", _ANSI_DIM))

    def render_status_notice(self, text: str) -> None:
        if self.json_mode:
            return
        target = self.out if self.interactive else self.err
        clean = str(text or "").strip()
        if clean:
            self._write(target, self._c(f"  ⏳ {clean}\n", _ANSI_YELLOW))

    def render_reply(
        self,
        text: str,
        *,
        seat_name: str = "Fulcrum",
        leader_key: str = "",
        kind: str = "reply",
        is_error: bool = False,
    ) -> None:
        if self.json_mode:
            return
        clean = str(text or "").rstrip()
        if not self.interactive:
            stream = self.err if is_error else self.out
            self._write(stream, clean + "\n")
            return
        tag = f"{seat_name} · {leader_key}" if leader_key else seat_name
        if is_error or kind == "error":
            hdr = self._c(f"\n[{tag} · error]", _ANSI_BOLD, _ANSI_RED)
        elif kind == "status":
            hdr = self._c(f"\n[{tag}]", _ANSI_BOLD, _ANSI_CYAN)
        else:
            hdr = self._c(f"\n[{tag}]", _ANSI_BOLD, _ANSI_GREEN)
        self._write(self.out, f"{hdr}\n{clean}\n\n")

    def render_async_outbound(self, data: Dict[str, Any]) -> None:
        if self.json_mode or not self.interactive:
            return
        seat_name = str(data.get("seat_name") or data.get("seat_id") or "Fulcrum")
        kind = str(data.get("kind") or "status")
        text = str(data.get("text") or "").strip()
        if not text:
            return
        hdr = self._c(f"\n[异步通知 · {seat_name} ({kind})]", _ANSI_BOLD, _ANSI_MAGENTA)
        self._write(self.out, f"{hdr}\n{text}\n")

    def render_progress_update(self, data: Dict[str, Any]) -> None:
        if self.json_mode or not self.stream_enabled or not self.interactive:
            return
        mid = str(data.get("message_id") or "")
        text = str(data.get("text") or "").strip()
        if not text or (mid and self._seen_progress_text.get(mid) == text):
            return
        if mid:
            if len(self._seen_progress_text) >= 200 and mid not in self._seen_progress_text:
                self._seen_progress_text.pop(next(iter(self._seen_progress_text)))
            self._seen_progress_text[mid] = text
        first_lines = " | ".join(line.strip() for line in text.splitlines()[:3] if line.strip())
        self._write(self.out, self._c(f"  📡 {first_lines[:180]}\n", _ANSI_DIM, _ANSI_MAGENTA))

    def render_decision_alert(self, data: Dict[str, Any]) -> None:
        if self.json_mode or not self.interactive:
            return
        short_no = int(data.get("short_no") or 0)
        did = str(data.get("decision_id") or "")
        title = str(data.get("title") or "待决事项")
        question = str(data.get("question") or "").strip()
        recommend = str(data.get("recommend") or "").strip()
        badge = f"#{short_no}" if short_no > 0 else did
        lines = [self._c(f"\n🔔 [L2 待拍板 {badge}] {title}", _ANSI_BOLD, _ANSI_YELLOW)]
        if question:
            lines.append(f"  问题：{question}")
        if recommend:
            lines.append(f"  建议：{recommend}")
        if short_no > 0:
            lines.append(self._c(f"  快捷回复：输入 `#{short_no} 1` 采纳建议，或 `#{short_no} 拒绝 [原因]`。", _ANSI_DIM))
        elif did:
            lines.append(self._c(f"  快捷回复：输入 `/approve {did}` 或 `/reject {did} [原因]`。", _ANSI_DIM))
        self._write(self.out, "\n".join(lines) + "\n")

    def render_history(self, messages: List[Dict[str, Any]]) -> None:
        if self.json_mode:
            return
        if not messages:
            self.write_line(self._c("（当前频道暂无历史消息）", _ANSI_DIM))
            return
        self.write_line(self._c(f"── 最近 {len(messages)} 条消息 ──", _ANSI_DIM))
        for m in messages:
            direction = m.get("direction")
            who = m.get("sender_name") or ("Owner" if direction == "in" else "Fulcrum")
            body = str(m.get("text") or "").strip()
            if len(body) > 300:
                body = body[:300] + "…"
            prefix = self._c(f"{who}>", _ANSI_BOLD, _ANSI_CYAN if direction == "in" else _ANSI_GREEN)
            self.write_line(f"{prefix} {body}")
        self.write_line(self._c("────────────────────", _ANSI_DIM))


@dataclass
class _ActiveTurn:
    message_id: str
    channel_id: str
    seat_id: str
    send_bound: bool = False
    send_ok: bool = True
    mode: str = ""
    task_id: str = ""
    leader_key: str = ""
    error: str = ""
    done: bool = False
    aborted: bool = False
    final_outbound: Optional[Dict[str, Any]] = None
    outbound_messages: List[Dict[str, Any]] = field(default_factory=list)
    events: List[Dict[str, Any]] = field(default_factory=list)
    early_stream_events: List[Dict[str, Any]] = field(default_factory=list)
    status_shown_ids: set = field(default_factory=set)
    external_stop_at: float = 0.0


class TurnCoordinator:
    """Thread-safe zero-race correlator matching SSE/EventBus telemetry & replies to the active CLI turn."""

    def __init__(self, renderer: ChatRenderer, channel_getter: Callable[[], str]) -> None:
        self.renderer = renderer
        self._channel_getter = channel_getter
        self._cond = threading.Condition()
        self._active: Optional[_ActiveTurn] = None

    def begin_turn(self, message_id: str, *, channel_id: str, seat_id: str) -> None:
        with self._cond:
            self._active = _ActiveTurn(message_id=message_id, channel_id=channel_id, seat_id=seat_id)

    def end_turn(self) -> None:
        with self._cond:
            self._active = None
            self._cond.notify_all()

    def abort_turn(self, reason: str = "aborted") -> None:
        with self._cond:
            if self._active is not None and not self._active.done:
                self._active.aborted = True
                self._active.done = True
                self._active.error = reason
                self._cond.notify_all()

    def _try_complete_locked(self, turn: _ActiveTurn) -> Tuple[List[str], bool]:
        """Evaluates buffered outbound messages against `send_result`; returns (status_notices_to_show, completed)."""
        notices: List[str] = []
        if not turn.send_bound or turn.done:
            return notices, turn.done

        if turn.mode == "duplicate":
            turn.done = True
            return notices, True

        is_instant_status_mode = turn.mode in ("command", "live_inject") or not turn.send_ok
        for ob in turn.outbound_messages:
            kind = str(ob.get("kind") or "reply")
            mid = str(ob.get("message_id") or "")
            if is_instant_status_mode:
                turn.final_outbound = ob
                turn.done = True
                return notices, True
            if kind in ("reply", "error"):
                turn.final_outbound = ob
                turn.done = True
                return notices, True
            if kind == "status" and mid not in turn.status_shown_ids:
                turn.status_shown_ids.add(mid)
                notices.append(str(ob.get("text") or ""))

        # Immediate rejection from handle_inbound that does not emit an OutboundMessage
        expects_outbound_on_error = (
            turn.mode in ("command", "live_inject")
            or turn.error == "preflight_not_ready"
        )
        if not turn.send_ok and not expects_outbound_on_error and not turn.outbound_messages:
            turn.done = True
            return notices, True

        return notices, False

    def bind_send_result(self, res: Dict[str, Any]) -> None:
        early_to_render: List[Dict[str, Any]] = []
        notices: List[str] = []
        with self._cond:
            turn = self._active
            if turn is None:
                return
            turn.send_bound = True
            turn.send_ok = bool(res.get("ok"))
            turn.mode = str(res.get("mode") or "")
            turn.task_id = str(res.get("task_id") or "")
            turn.leader_key = str(res.get("leader_key") or "")
            if not turn.send_ok:
                turn.error = str(res.get("error") or "chat_failed")

            if turn.task_id and turn.early_stream_events:
                for ev in turn.early_stream_events:
                    if str(ev.get("task_id") or "") == turn.task_id:
                        if len(turn.events) < 500:
                            turn.events.append(ev)
                        early_to_render.append(ev)
            turn.early_stream_events.clear()

            notices, completed = self._try_complete_locked(turn)
            if completed:
                self._cond.notify_all()

        for ev in early_to_render:
            self.renderer.render_stream_event(ev)
        for text in notices:
            self.renderer.render_status_notice(text)

    def on_event(self, envelope: Dict[str, Any]) -> None:
        topic = str(envelope.get("topic") or "")
        data = envelope.get("data")
        if not isinstance(data, dict):
            return

        if topic == "stream.event":
            render_ev: Optional[Dict[str, Any]] = None
            with self._cond:
                turn = self._active
                if turn is not None and not turn.done:
                    ev_tid = str(data.get("task_id") or "")
                    ev_seat = str(data.get("seat_id") or "")
                    if turn.task_id:
                        if ev_tid == turn.task_id:
                            if len(turn.events) < 500:
                                turn.events.append(data)
                            render_ev = data
                    elif not turn.send_bound and ev_seat == turn.seat_id and len(turn.early_stream_events) < 200:
                        turn.early_stream_events.append(data)
            if render_ev is not None:
                self.renderer.render_stream_event(render_ev)
            return

        if topic == "message.outbound":
            notices: List[str] = []
            is_unsolicited = False
            with self._cond:
                turn = self._active
                reply_to = str(data.get("reply_to") or "")
                if turn is not None and not turn.done and reply_to == turn.message_id:
                    turn.outbound_messages.append(data)
                    notices, completed = self._try_complete_locked(turn)
                    if completed:
                        self._cond.notify_all()
                else:
                    if str(data.get("channel_id") or "") == self._channel_getter():
                        is_unsolicited = True
            for text in notices:
                self.renderer.render_status_notice(text)
            if is_unsolicited:
                self.renderer.render_async_outbound(data)
            return

        if topic == "message.updated":
            if str(data.get("channel_id") or "") == self._channel_getter():
                self.renderer.render_progress_update(data)
            return

        if topic == "decision.created":
            self.renderer.render_decision_alert(data)
            return

        if topic == "seat.updated":
            with self._cond:
                turn = self._active
                if turn is not None and not turn.done and turn.task_id:
                    lt = data.get("latest_task")
                    if (
                        isinstance(lt, dict)
                        and str(lt.get("task_id") or "") == turn.task_id
                        and str(lt.get("status") or "") in ("stopped", "interrupted")
                    ):
                        if turn.external_stop_at == 0.0:
                            turn.external_stop_at = time.monotonic()
                        self._cond.notify_all()

    def wait_turn(self, timeout: float = 600.0) -> Dict[str, Any]:
        deadline = time.monotonic() + max(0.1, float(timeout))
        with self._cond:
            while True:
                turn = self._active
                if turn is None:
                    return {
                        "ok": False,
                        "mode": "",
                        "message_id": "",
                        "channel_id": self._channel_getter(),
                        "seat_id": "",
                        "leader_key": "",
                        "task_id": "",
                        "kind": "error",
                        "reply": "",
                        "error": "no_active_turn",
                        "events": [],
                    }
                if turn.done:
                    break
                now = time.monotonic()
                if turn.external_stop_at > 0.0 and (now - turn.external_stop_at) >= 0.25:
                    turn.aborted = True
                    turn.done = True
                    turn.error = "stopped"
                    break
                remaining = deadline - now
                if remaining <= 0.0:
                    turn.done = True
                    turn.error = "timeout"
                    break
                self._cond.wait(timeout=min(0.2, remaining))

            ob = turn.final_outbound or {}
            reply_text = str(ob.get("text") or "")
            kind = str(ob.get("kind") or ("aborted" if turn.aborted else ("timeout" if turn.error == "timeout" else "error")))
            if turn.aborted:
                ok = False
                kind = "aborted"
            elif turn.error == "timeout":
                ok = False
                kind = "timeout"
            elif kind == "error" or not turn.send_ok:
                ok = False
                if not turn.error:
                    turn.error = "turn_error"
            else:
                ok = True

            result = {
                "ok": ok,
                "mode": turn.mode,
                "message_id": turn.message_id,
                "channel_id": turn.channel_id,
                "seat_id": turn.seat_id,
                "seat_name": str(ob.get("seat_name") or turn.seat_id),
                "leader_key": turn.leader_key,
                "task_id": turn.task_id or str(ob.get("task_id") or ""),
                "kind": kind,
                "reply": reply_text,
                "error": turn.error,
                "events": list(turn.events),
            }
            self._active = None
            return result


class DaemonChatTransport:
    """Connects `fulcrum chat` to a running local `fulcrum serve` daemon over HTTP + SSE."""

    def __init__(self, cfg: FulcrumConfig, on_event: Callable[[Dict[str, Any]], None]) -> None:
        self.cfg = cfg
        self.on_event = on_event
        web = cfg.web_adapter
        self.host = local_web_host(web.get("host") or "127.0.0.1")
        self.url_host = f"[{self.host}]" if ":" in self.host else self.host
        self.port = int(web.get("port") or 7788)
        self.auth_token = str(web.get("auth_token") or "").strip()
        self.base_url = f"http://{self.url_host}:{self.port}"
        self.node_name = cfg.node_name
        self._stop = threading.Event()
        self._connected = threading.Event()
        self._auth_error: Optional[str] = None
        self._conn_lock = threading.Lock()
        self._sse_conn: Optional[http.client.HTTPConnection] = None
        self._sse_thread: Optional[threading.Thread] = None

    @property
    def mode_label(self) -> str:
        return f"attached ({self.base_url})"

    @staticmethod
    def probe_health(cfg: FulcrumConfig, timeout: float = 2.0) -> Optional[Dict[str, Any]]:
        web = cfg.web_adapter
        if not web.get("enabled", True):
            return None
        try:
            host = local_web_host(web.get("host") or "127.0.0.1")
        except ValueError:
            return None
        url_host = f"[{host}]" if ":" in host else host
        port = int(web.get("port") or 7788)
        url = f"http://{url_host}:{port}/api/health"
        req = urllib.request.Request(url, method="GET")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        try:
            with opener.open(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                return data if isinstance(data, dict) and data.get("ok") else None
        except Exception:
            return None

    def _http_json(
        self,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        *,
        timeout: float = 15.0,
    ) -> Dict[str, Any]:
        url = f"{self.base_url}{path}"
        headers: Dict[str, str] = {"Content-Type": "application/json"}
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=raw, headers=headers, method=method)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        try:
            with opener.open(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as he:
            err_body = he.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(err_body)
                if isinstance(parsed, dict) and parsed.get("error"):
                    raise RuntimeError(f"HTTP {he.code}: {parsed['error']}") from he
            except json.JSONDecodeError:
                pass
            raise RuntimeError(f"HTTP {he.code}: {err_body}") from he

    def start(self, *, connect_timeout: float = 5.0) -> None:
        self._stop.clear()
        self._connected.clear()
        self._auth_error = None
        self._sse_thread = threading.Thread(target=self._sse_loop, daemon=True, name="fulcrum-cli-sse")
        self._sse_thread.start()
        deadline = time.monotonic() + max(0.5, connect_timeout)
        while not self._connected.is_set() and time.monotonic() < deadline:
            if self._auth_error:
                self.close()
                raise RuntimeError(self._auth_error)
            if self._stop.is_set():
                break
            self._connected.wait(timeout=0.1)
        if self._auth_error:
            self.close()
            raise RuntimeError(self._auth_error)
        if not self._connected.is_set():
            self.close()
            raise RuntimeError(f"无法订阅本地 Fulcrum SSE 事件流（{self.base_url}/api/events）。")

    def _sse_loop(self) -> None:
        backoff = 0.5
        while not self._stop.is_set():
            conn: Optional[http.client.HTTPConnection] = None
            try:
                conn = http.client.HTTPConnection(self.host, self.port, timeout=25.0)
                with self._conn_lock:
                    self._sse_conn = conn
                headers = {
                    "Accept": "text/event-stream",
                    "Host": f"{self.url_host}:{self.port}",
                    "Connection": "keep-alive",
                }
                if self.auth_token:
                    headers["Authorization"] = f"Bearer {self.auth_token}"
                conn.request("GET", "/api/events", headers=headers)
                resp = conn.getresponse()
                if resp.status in (401, 403):
                    self._auth_error = (
                        f"本地 Fulcrum 服务鉴权失败（HTTP {resp.status}）。请检查配置中的 adapters.web.auth_token。"
                    )
                    self._stop.set()
                    return
                if resp.status != 200:
                    raise RuntimeError(f"SSE HTTP {resp.status}")
                backoff = 0.5
                while not self._stop.is_set():
                    raw_line = resp.readline()
                    if not raw_line:
                        break
                    line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                    if not line or line.startswith(":"):
                        continue
                    if line.startswith("data:"):
                        payload_str = line[5:].strip()
                        if not payload_str:
                            continue
                        try:
                            envelope = json.loads(payload_str)
                        except json.JSONDecodeError:
                            continue
                        if isinstance(envelope, dict):
                            if envelope.get("topic") == "connected":
                                data = envelope.get("data")
                                if isinstance(data, dict) and data.get("node_name"):
                                    self.node_name = str(data["node_name"])
                                self._connected.set()
                            else:
                                self.on_event(envelope)
            except Exception:
                if self._stop.is_set():
                    return
                self._stop.wait(timeout=backoff)
                backoff = min(5.0, backoff * 2)
            finally:
                with self._conn_lock:
                    if self._sse_conn is conn:
                        self._sse_conn = None
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

    def send_chat(
        self,
        *,
        seat_id: str,
        channel_id: str,
        text: str,
        topic_slug: str,
        project_id: str = "",
        message_id: str,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "seat_id": seat_id,
            "channel_id": channel_id,
            "text": text,
            "message_id": message_id,
            "sender_name": "Owner",
        }
        if topic_slug:
            payload["topic_slug"] = topic_slug
        if project_id:
            payload["project_id"] = project_id
        return self._http_json("POST", "/api/chat", payload, timeout=30.0)

    def stop_turn(self, *, seat_id: str, leader_key: str) -> Dict[str, Any]:
        if leader_key.startswith(("owner:topic:", "owner:project:", "owner:ch:")):
            return self._http_json("POST", "/api/leaders/stop", {"leader_key": leader_key}, timeout=10.0)
        return self._http_json("POST", f"/api/seats/{urllib.parse.quote(seat_id, safe='')}/stop", {}, timeout=10.0)

    def fetch_history(self, *, seat_id: str, channel_id: str, limit: int = 10) -> List[Dict[str, Any]]:
        qs = urllib.parse.urlencode({"seat_id": seat_id, "channel_id": channel_id, "limit": max(1, min(100, limit))})
        res = self._http_json("GET", f"/api/messages?{qs}", timeout=10.0)
        msgs = res.get("messages")
        return list(msgs) if isinstance(msgs, list) else []

    def close(self) -> None:
        self._stop.set()
        with self._conn_lock:
            conn = self._sse_conn
            self._sse_conn = None
        if conn is not None:
            try:
                if conn.sock is not None:
                    conn.sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass
        t = self._sse_thread
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(timeout=2.0)


class StandaloneChatTransport:
    """Runs an embedded in-process FulcrumKernel + CliChatAdapter when no daemon is active."""

    def __init__(
        self,
        cfg: FulcrumConfig,
        on_event: Callable[[Dict[str, Any]], None],
        *,
        kernel_factory: Optional[Callable[[FulcrumConfig], FulcrumKernel]] = None,
    ) -> None:
        self.cfg = cfg
        self.on_event = on_event
        self._kernel_factory = kernel_factory or FulcrumKernel
        self.kernel: Optional[FulcrumKernel] = None
        self.adapter: Optional[CliChatAdapter] = None
        self._unsub: Optional[Callable[[], None]] = None
        self.node_name = cfg.node_name

    @property
    def mode_label(self) -> str:
        return "standalone (in-process kernel)"

    def start(self) -> None:
        kernel = self._kernel_factory(self.cfg)
        adapter = CliChatAdapter(kernel, {})
        kernel.register_adapter(adapter)
        unsub = kernel.event_bus.subscribe_callback("*", self.on_event)
        try:
            kernel.start()
        except Exception:
            unsub()
            try:
                kernel.store.close()
            except Exception:
                pass
            raise
        self.kernel = kernel
        self.adapter = adapter
        self._unsub = unsub
        self.node_name = kernel.config.node_name

    def send_chat(
        self,
        *,
        seat_id: str,
        channel_id: str,
        text: str,
        topic_slug: str,
        project_id: str = "",
        message_id: str,
    ) -> Dict[str, Any]:
        if not self.adapter:
            return {"ok": False, "error": "kernel_not_started"}
        meta: Dict[str, Any] = {}
        if topic_slug:
            meta["topic_slug"] = topic_slug
        if project_id:
            meta["project_id"] = project_id
        msg = InboundMessage(
            source=self.adapter.name,
            channel_id=channel_id,
            target_seat=seat_id,
            text=text,
            sender_id="owner",
            sender_name="Owner",
            is_owner=True,
            session_scope="owner",
            message_id=message_id,
            metadata=meta,
        )
        res = self.adapter.emit_inbound(msg)
        if isinstance(res, dict):
            res.setdefault("message_id", msg.message_id)
            res.setdefault("channel_id", msg.channel_id)
        return res

    def stop_turn(self, *, seat_id: str, leader_key: str) -> Dict[str, Any]:
        if not self.kernel:
            return {"ok": False, "error": "kernel_not_started"}
        if leader_key.startswith(("owner:topic:", "owner:project:", "owner:ch:")):
            return self.kernel.stop_leader(leader_key)
        stopped = self.kernel.stop_seat(seat_id)
        return {"ok": True, "seat_id": seat_id, "stopped": stopped}

    def fetch_history(self, *, seat_id: str, channel_id: str, limit: int = 10) -> List[Dict[str, Any]]:
        if not self.kernel:
            return []
        return self.kernel.store.list_messages(
            seat_id=seat_id,
            channel_id=channel_id,
            limit=max(1, min(100, limit)),
            include_internal=False,
        )

    def close(self) -> None:
        if self._unsub is not None:
            try:
                self._unsub()
            except Exception:
                pass
            self._unsub = None
        if self.kernel is not None:
            try:
                self.kernel.stop()
            finally:
                self.kernel = None
                self.adapter = None


class ChatSession:
    """High-level controller for both single-shot and interactive REPL `fulcrum chat` sessions."""

    def __init__(
        self,
        cfg: FulcrumConfig,
        *,
        seat_id: str = "",
        topic_slug: str = "",
        project_id: str = "",
        channel_id: str = "",
        attach: bool = False,
        standalone: bool = False,
        stream_enabled: bool = True,
        json_mode: bool = False,
        no_color: bool = False,
        timeout: float = 600.0,
        interactive: bool = True,
        out: Optional[TextIO] = None,
        err: Optional[TextIO] = None,
        inp: Optional[TextIO] = None,
        kernel_factory: Optional[Callable[[FulcrumConfig], FulcrumKernel]] = None,
    ) -> None:
        if attach and standalone:
            raise ValueError("--attach 与 --standalone 不能同时使用。")
        self.cfg = cfg
        self.seat_id = str(seat_id or cfg.chief.id).strip() or cfg.chief.id
        self.topic_slug = str(topic_slug or "").strip()
        raw_proj = str(project_id or "").strip()
        if raw_proj:
            from fulcrum.core.projects import normalize_project_id

            norm_pid = normalize_project_id(raw_proj)
            proj_obj = (getattr(cfg, "projects", {}) or {}).get(norm_pid)
            if proj_obj is None or not proj_obj.enabled:
                raise ValueError(f"未找到已启用的项目 `{norm_pid}`。请先通过 `fulcrum project list` 查看或 `fulcrum project add` 注册。")
            self.project_id = norm_pid
        else:
            self.project_id = ""
        self._explicit_channel = bool(str(channel_id or "").strip())
        self.channel_id = str(channel_id or "").strip() or self._default_channel_id()
        self.attach = bool(attach)
        self.standalone = bool(standalone)
        self.timeout = max(1.0, float(timeout))
        self.interactive = bool(interactive)
        self.inp = inp if inp is not None else sys.stdin
        self.renderer = ChatRenderer(
            out=out,
            err=err,
            no_color=no_color,
            stream_enabled=stream_enabled,
            json_mode=json_mode,
            interactive=interactive,
        )
        self.coordinator = TurnCoordinator(self.renderer, lambda: self.channel_id)
        self._kernel_factory = kernel_factory
        self.transport: Optional[Any] = None

    def _default_channel_id(self) -> str:
        if self.project_id:
            return f"web:{self.seat_id}:project:{self.project_id}"
        if self.topic_slug:
            return f"cli:{self.seat_id}:{self.topic_slug}"
        return f"cli:{self.seat_id}"

    @property
    def current_leader_key(self) -> str:
        if self.seat_id != self.cfg.chief.id:
            return self.seat_id
        adapter_name = "cli" if isinstance(self.transport, StandaloneChatTransport) else "web"
        route = resolve_leader_route(
            adapter_name,
            self.channel_id,
            session_scope="owner",
            topic_slug=self.topic_slug,
            project_id=self.project_id,
            leader_per_channel=bool(getattr(self.cfg.execution, "leader_per_channel", False)),
        )
        return route.leader_key

    def open(self) -> None:
        if self.standalone:
            tr = StandaloneChatTransport(self.cfg, self.coordinator.on_event, kernel_factory=self._kernel_factory)
            tr.start()
            self.transport = tr
            return

        health = DaemonChatTransport.probe_health(self.cfg)
        if health is not None:
            tr_daemon = DaemonChatTransport(self.cfg, self.coordinator.on_event)
            tr_daemon.start()
            self.transport = tr_daemon
            return

        if self.attach:
            web = self.cfg.web_adapter
            host = web.get("host") or "127.0.0.1"
            port = int(web.get("port") or 7788)
            raise RuntimeError(
                f"未检测到运行中的 Fulcrum 服务（http://{host}:{port}）。请先运行 `python3 -m fulcrum serve`，或去掉 --attach 使用单机模式。"
            )

        tr_local = StandaloneChatTransport(self.cfg, self.coordinator.on_event, kernel_factory=self._kernel_factory)
        tr_local.start()
        self.transport = tr_local

    def close(self) -> None:
        if self.transport is not None:
            try:
                self.transport.close()
            finally:
                self.transport = None

    def send_and_wait(self, text: str) -> Dict[str, Any]:
        assert self.transport is not None
        mid = new_id("cli_in")
        self.coordinator.begin_turn(mid, channel_id=self.channel_id, seat_id=self.seat_id)
        try:
            send_res = self.transport.send_chat(
                seat_id=self.seat_id,
                channel_id=self.channel_id,
                text=text,
                topic_slug=self.topic_slug,
                project_id=self.project_id,
                message_id=mid,
            )
        except Exception as exc:
            self.coordinator.end_turn()
            return {
                "ok": False,
                "mode": "",
                "message_id": mid,
                "channel_id": self.channel_id,
                "seat_id": self.seat_id,
                "seat_name": self.seat_id,
                "leader_key": self.current_leader_key,
                "task_id": "",
                "kind": "error",
                "reply": "",
                "error": str(exc),
                "events": [],
            }

        self.coordinator.bind_send_result(send_res)
        try:
            result = self.coordinator.wait_turn(timeout=self.timeout)
        except KeyboardInterrupt:
            lk = str(send_res.get("leader_key") or self.current_leader_key)
            try:
                self.transport.stop_turn(seat_id=self.seat_id, leader_key=lk)
            except Exception:
                pass
            self.coordinator.abort_turn("interrupted")
            self.coordinator.end_turn()
            result = {
                "ok": False,
                "mode": str(send_res.get("mode") or ""),
                "message_id": mid,
                "channel_id": self.channel_id,
                "seat_id": self.seat_id,
                "seat_name": self.seat_id,
                "leader_key": lk,
                "task_id": str(send_res.get("task_id") or ""),
                "kind": "aborted",
                "reply": "",
                "error": "interrupted",
                "events": [],
            }
        if not result.get("leader_key"):
            result["leader_key"] = self.current_leader_key
        return result

    def run_once(self, prompt: str) -> int:
        text = str(prompt or "").strip()
        if not text:
            self.renderer.write_line("消息内容不能为空。", to_err=True)
            return 1
        result = self.send_and_wait(text)
        if self.renderer.json_mode:
            self.renderer.write_line(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result.get("ok") else (130 if result.get("error") == "interrupted" else 1)

        if result.get("kind") == "aborted":
            self.renderer.write_line("⏹️ 已中止当前轮次。", to_err=True)
            return 130
        if result.get("kind") == "timeout":
            self.renderer.write_line(f"⏱️ 等待回复超时（{int(self.timeout)}s）。", to_err=True)
            return 1
        if result.get("reply"):
            self.renderer.render_reply(
                result["reply"],
                seat_name=str(result.get("seat_name") or self.seat_id),
                leader_key=str(result.get("leader_key") or ""),
                kind=str(result.get("kind") or "reply"),
                is_error=not bool(result.get("ok")),
            )
        elif not result.get("ok"):
            self.renderer.write_line(f"请求失败：{result.get('error') or 'unknown_error'}", to_err=True)
        return 0 if result.get("ok") else 1

    def _handle_local_command(self, line: str) -> Tuple[bool, bool]:
        """Handles REPL-only local commands. Returns (handled, should_exit)."""
        stripped = line.strip()
        parts = stripped.split(None, 1)
        cmd = parts[0].lower() if parts else ""
        arg = parts[1].strip() if len(parts) > 1 else ""

        if cmd in ("/quit", "/exit", ":q", ":quit", ":exit"):
            return True, True
        if cmd in ("/help", ":help"):
            self.renderer.write_line(_REPL_HELP_TEXT)
            return True, False
        if cmd == "/project":
            if not arg:
                self.renderer.write_line(
                    f"当前项目分片：`{self.project_id or '(global)'}` · leader=`{self.current_leader_key}` · channel=`{self.channel_id}`"
                )
            elif arg.lower() in ("main", "off", "none", "-", "clear", "global"):
                self.project_id = ""
                if not self._explicit_channel:
                    self.channel_id = self._default_channel_id()
                self.renderer.write_line(
                    f"已切回全局主控：`{self.current_leader_key}`（channel=`{self.channel_id}`）"
                )
            else:
                from fulcrum.core.projects import normalize_project_id

                try:
                    norm_pid = normalize_project_id(arg)
                except ValueError as exc:
                    self.renderer.write_line(f"无效项目 ID：{exc}", to_err=True)
                    return True, False
                proj_obj = (getattr(self.cfg, "projects", {}) or {}).get(norm_pid)
                if proj_obj is None or not proj_obj.enabled:
                    self.renderer.write_line(f"未找到已启用的项目 `{norm_pid}`（可发 `/projects` 查看）。", to_err=True)
                    return True, False
                self.project_id = norm_pid
                self.topic_slug = ""
                if not self._explicit_channel:
                    self.channel_id = self._default_channel_id()
                self.renderer.write_line(
                    f"已切换项目工作空间：`📁 {norm_pid}` · leader=`{self.current_leader_key}`（channel=`{self.channel_id}`）"
                )
            return True, False
        if cmd == "/topic":
            if not arg:
                self.renderer.write_line(
                    f"当前话题分片：`{self.topic_slug or '(main)'}` · leader=`{self.current_leader_key}` · channel=`{self.channel_id}`"
                )
            elif arg.lower() in ("main", "off", "none", "-", "clear"):
                self.topic_slug = ""
                if not self._explicit_channel:
                    self.channel_id = self._default_channel_id()
                self.renderer.write_line(
                    f"已切回主 Leader：`{self.current_leader_key}`（channel=`{self.channel_id}`）"
                )
            else:
                self.topic_slug = arg
                self.project_id = ""
                if not self._explicit_channel:
                    self.channel_id = self._default_channel_id()
                self.renderer.write_line(
                    f"已切换话题分片：`{self.topic_slug}` · leader=`{self.current_leader_key}`（channel=`{self.channel_id}`）"
                )
            return True, False
        if cmd == "/channel":
            if not arg:
                self.renderer.write_line(f"当前频道：`{self.channel_id}` · leader=`{self.current_leader_key}`")
            else:
                self.channel_id = arg
                self._explicit_channel = True
                self.renderer.write_line(f"已切换频道：`{self.channel_id}` · leader=`{self.current_leader_key}`")
            return True, False
        if cmd == "/stream":
            if not arg:
                self.renderer.write_line(f"流式进度输出当前为：{'开启 (on)' if self.renderer.stream_enabled else '关闭 (off)'}")
            elif arg.lower() in ("on", "1", "true", "yes"):
                self.renderer.stream_enabled = True
                self.renderer.write_line("已开启实时流式进度输出。")
            elif arg.lower() in ("off", "0", "false", "no"):
                self.renderer.stream_enabled = False
                self.renderer.write_line("已关闭实时流式进度输出。")
            else:
                self.renderer.write_line("用法：/stream [on|off]")
            return True, False
        if cmd == "/history":
            limit = 10
            if arg:
                try:
                    limit = max(1, min(100, int(arg)))
                except ValueError:
                    self.renderer.write_line("用法：/history [条数]")
                    return True, False
            assert self.transport is not None
            try:
                msgs = self.transport.fetch_history(seat_id=self.seat_id, channel_id=self.channel_id, limit=limit)
            except Exception as exc:
                self.renderer.write_line(f"读取历史消息失败：{exc}", to_err=True)
            else:
                self.renderer.render_history(msgs)
            return True, False
        return False, False

    def _read_prompt_line(self, prompt_str: str) -> Optional[str]:
        if self.inp is sys.stdin:
            try:
                return input(prompt_str)
            except EOFError:
                return None
        self.renderer._write(self.renderer.out, prompt_str)
        line = self.inp.readline()
        if not line:
            return None
        return line.rstrip("\r\n")

    def _read_user_input(self) -> Optional[str]:
        prompt_str = f"fulcrum [{self.current_leader_key}] > "
        first = self._read_prompt_line(prompt_str)
        if first is None:
            return None
        if first.strip() == '"""':
            buf: List[str] = []
            while True:
                nxt = self._read_prompt_line("... ")
                if nxt is None or nxt.strip() == '"""':
                    break
                buf.append(nxt)
            return "\n".join(buf)
        if first.endswith("\\"):
            buf = [first[:-1]]
            while True:
                nxt = self._read_prompt_line("... ")
                if nxt is None:
                    break
                if nxt.endswith("\\"):
                    buf.append(nxt[:-1])
                else:
                    buf.append(nxt)
                    break
            return "\n".join(buf)
        return first

    def _setup_readline(self) -> Tuple[Any, str]:
        if self.inp is not sys.stdin:
            return None, ""
        try:
            if not sys.stdin.isatty():
                return None, ""
        except Exception:
            return None, ""
        try:
            import readline
        except ImportError:
            return None, ""
        hist_path = os.path.join(self.cfg.data_dir, "cli_chat_history")
        try:
            os.makedirs(self.cfg.data_dir, mode=0o700, exist_ok=True)
            if os.path.isfile(hist_path):
                readline.read_history_file(hist_path)
            readline.set_history_length(500)
        except OSError:
            pass
        return readline, hist_path

    def _save_readline(self, rl: Any, hist_path: str) -> None:
        if rl is None or not hist_path:
            return
        try:
            rl.write_history_file(hist_path)
            os.chmod(hist_path, 0o600)
        except OSError:
            pass

    def run_repl(self, *, history_limit: int = 0) -> int:
        assert self.transport is not None
        rl, hist_path = self._setup_readline()
        self.renderer.render_banner(
            mode_label=self.transport.mode_label,
            node_name=self.transport.node_name,
            seat_id=self.seat_id,
            leader_key=self.current_leader_key,
            channel_id=self.channel_id,
        )
        if history_limit > 0:
            try:
                msgs = self.transport.fetch_history(
                    seat_id=self.seat_id,
                    channel_id=self.channel_id,
                    limit=history_limit,
                )
                self.renderer.render_history(msgs)
            except Exception:
                pass

        try:
            while True:
                try:
                    raw = self._read_user_input()
                except KeyboardInterrupt:
                    self.renderer.write_line("")
                    continue
                if raw is None:
                    self.renderer.write_line("")
                    return 0
                text = raw.strip()
                if not text:
                    continue
                handled, should_exit = self._handle_local_command(text)
                if handled:
                    if should_exit:
                        return 0
                    continue

                result = self.send_and_wait(text)
                if result.get("kind") == "aborted":
                    self.renderer.write_line("⏹️ 已请求中止当前轮次。")
                    continue
                if result.get("kind") == "timeout":
                    self.renderer.write_line(f"⏱️ 等待回复超时（{int(self.timeout)}s）。", to_err=True)
                    continue
                if result.get("reply"):
                    self.renderer.render_reply(
                        result["reply"],
                        seat_name=str(result.get("seat_name") or self.seat_id),
                        leader_key=str(result.get("leader_key") or ""),
                        kind=str(result.get("kind") or "reply"),
                        is_error=not bool(result.get("ok")),
                    )
                elif not result.get("ok"):
                    self.renderer.write_line(f"⚠️ 请求失败：{result.get('error') or 'unknown_error'}", to_err=True)
        finally:
            self._save_readline(rl, hist_path)


def ensure_standalone_config(config_path: Optional[str]) -> str:
    """Initializes starter config if missing (mirroring `fulcrum serve`) when entering standalone chat."""
    target = resolve_config_path(config_path)
    if not os.path.exists(target):
        init_config_file(target, force=False, with_token=False)
    return target

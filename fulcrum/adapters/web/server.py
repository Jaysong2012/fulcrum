"""Zero-dependency HTTP + SSE Web Cockpit ChannelAdapter for Fulcrum."""

from __future__ import annotations

import hmac
import ipaddress
import json
import mimetypes
import os
import queue
import re
import socket
import threading
import time
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.adapters.mobile import MobileChannel
from fulcrum.config import gateway_base_url, local_web_host
from fulcrum.core.gateway import gateway_credentials, probe_endpoint
from fulcrum.core.guardrails import normalize_session_scope
from fulcrum.core.items import ItemVersionConflictError
from fulcrum.core.types import AuditLogEntry, DecisionItem, InboundMessage, OutboundMessage, StreamEvent

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")


def _resource_route(path):
    match = re.fullmatch(r"/api/([^/]+)/([^/]+)(?:/([^/]+))?", path)
    if match:
        collection, raw_id, action = match.groups()
        try:
            item_id = urllib.parse.unquote(raw_id, errors="strict")
        except UnicodeError:
            item_id = ""
        if (item_id and item_id not in (".", "..") and "/" not in item_id and "\x00" not in item_id
                and not re.search(r"%(?![0-9a-fA-F]{2})", raw_id)):
            return collection, item_id, action
    return None, None, None


class _FulcrumHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, handler_cls, adapter: "WebCockpitAdapter") -> None:
        self.adapter = adapter
        if ":" in adapter.host:
            self.address_family = socket.AF_INET6
        super().__init__(server_address, handler_cls)

    def server_activate(self) -> None:
        local_web_host(self.server_address[0])
        super().server_activate()

    def verify_request(self, request, client_address) -> bool:
        return ipaddress.ip_address(client_address[0]).is_loopback


class _WebRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    @property
    def adapter(self) -> "WebCockpitAdapter":
        return self.server.adapter  # type: ignore[attr-defined]

    def _check_auth(self, parsed: urllib.parse.ParseResult) -> bool:
        expected = self.adapter.auth_token
        if not expected:
            return True
        auth_hdr = self.headers.get("Authorization", "")
        if auth_hdr.startswith("Bearer "):
            candidate = auth_hdr[7:].strip()
            if hmac.compare_digest(candidate.encode(), expected.encode()):
                return True
        qs = urllib.parse.parse_qs(parsed.query)
        qtok = (qs.get("token") or [""])[0]
        if qtok and hmac.compare_digest(qtok.encode(), expected.encode()):
            return True
        return False

    def end_headers(self) -> None:
        self.send_header("Content-Security-Policy", "frame-ancestors 'none'")
        self.send_header("Referrer-Policy", "no-referrer")
        super().end_headers()

    def _send_json(self, obj: Any, status: int = HTTPStatus.OK) -> None:
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        if status >= 400:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or "0")
        if length <= 0:
            return {}
        if length > 2 * 1024 * 1024:
            raise ValueError("Request body exceeds 2 MiB limit")
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return data

    def _check_host_and_origin(self, *, require_json_ct: bool = False) -> Optional[str]:
        """Protects localhost Web Cockpit against DNS Rebinding & cross-site CSRF even when auth_token is empty."""
        hosts = self.headers.get_all("Host") or []
        if len(hosts) != 1:
            return "invalid Host"
        host_hdr = hosts[0].strip().lower()
        authority = re.fullmatch(r"(localhost|[0-9.]+|\[[0-9a-f:]+\])(?::([0-9]{1,5}))?", host_hdr)
        if not authority or authority[1] not in {"localhost", "127.0.0.1", "[::1]", self.adapter.url_host}:
            return "forbidden Host"
        # SSH local forwarding can use a different browser port from the bound port.
        origins = self.headers.get_all("Origin") or []
        if origins and (len(origins) != 1 or origins[0].lower() != "http://" + host_hdr):
            return "cross-origin request rejected"
        if any(name in self.headers for name in ("Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Real-IP")):
            return "Web requests must connect directly to the local listener"

        if require_json_ct:
            ct = (self.headers.get("Content-Type") or "").lower()
            if ct.split(";", 1)[0].strip() != "application/json":
                return "Content-Type must be application/json"
        return None

    def _request_session_scope(
        self,
        parsed: urllib.parse.ParseResult,
        body: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Resolves effective SessionScope from query, JSON body, or header (fail-closed to external_readonly)."""
        qs = urllib.parse.parse_qs(parsed.query)
        candidates = [
            (qs.get("session_scope") or [""])[0],
            self.headers.get("X-Fulcrum-Session-Scope") or "",
        ]
        if isinstance(body, dict) and "session_scope" in body:
            candidates.append(str(body.get("session_scope") or ""))
        for raw in candidates:
            if str(raw or "").strip():
                if normalize_session_scope(raw) == "external_readonly":
                    return "external_readonly"
        return "owner"

    def _serve_static(self, rel_path: str) -> None:
        clean = rel_path.lstrip("/") or "index.html"
        if ".." in clean or clean.startswith("/"):
            self._send_json({"error": "invalid_path"}, HTTPStatus.BAD_REQUEST)
            return
        full = os.path.abspath(os.path.join(STATIC_DIR, clean))
        try:
            in_static = os.path.commonpath([full, STATIC_DIR]) == STATIC_DIR
        except ValueError:
            in_static = False
        if not in_static or not os.path.isfile(full):
            self._send_json({"error": "not_found"}, HTTPStatus.NOT_FOUND)
            return
        mime, _ = mimetypes.guess_type(full)
        with open(full, "rb") as fh:
            content = fh.read()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(content)

    def _handle_sse(self) -> None:
        q, unsub = self.adapter.kernel.event_bus.subscribe_queue("*")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        try:
            hello = json.dumps({"topic": "connected", "data": self.adapter.kernel.fleet_snapshot()}, ensure_ascii=False)
            self.wfile.write(f"data: {hello}\n\n".encode("utf-8"))
            self.wfile.flush()
            while not self.adapter.stop_event.is_set():
                try:
                    item = q.get(timeout=15.0)
                    payload = json.dumps(item, ensure_ascii=False)
                    self.wfile.write(f"data: {payload}\n\n".encode("utf-8"))
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            self.close_connection = True
            unsub()

    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        resource, item_id, action = _resource_route(path)
        qs = urllib.parse.parse_qs(parsed.query)
        sec_err = self._check_host_and_origin()
        if sec_err:
            self._send_json({"error": sec_err}, HTTPStatus.FORBIDDEN)
            return

        if path == "/api/health":
            self._send_json({"ok": True, "node": self.adapter.kernel.config.node_name, "auth_required": bool(self.adapter.auth_token)})
            return

        if not path.startswith("/api/"):
            self._serve_static("index.html" if path in ("", "/") else path)
            return

        if not self._check_auth(parsed):
            self._send_json({"error": "unauthorized"}, HTTPStatus.UNAUTHORIZED)
            return

        req_scope = self._request_session_scope(parsed)
        if req_scope == "external_readonly" and path not in ("/api/agents", "/api/topics", "/api/prompts"):
            self._send_json({"error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
            return

        k = self.adapter.kernel
        if path == "/api/channels":
            self._send_json({name: channel.status() for name, channel in k._adapters.items()
                             if isinstance(channel, MobileChannel)})
            return
        if path == "/api/events":
            self._handle_sse()
            return
        if path == "/api/preflight":
            self._send_json(k.preflight())
            return
        if path in ("/api/goals", "/api/messages", "/api/audits", "/api/stream"):
            try:
                default, maximum = (30, 100) if path == "/api/goals" else (80, 200)
                limit = min(maximum, max(1, int(qs.get("limit", [default])[0])))
                if path == "/api/goals":
                    offset = min(2**63 - 1, max(0, int(qs.get("offset", ["0"])[0])))
            except ValueError:
                self._send_json({"error": "Invalid pagination"}, HTTPStatus.BAD_REQUEST)
                return
        if path == "/api/goals":
            goals = k.store.list_goals(limit=limit + 1, offset=offset)
            active = sum(k.store.goal_counts(active_only=True).values())
            self._send_json({"goals": goals[:limit], "has_more": len(goals) > limit, "active": active})
            return
        if resource == "goals" and action is None:
            gid = item_id
            try:
                if "report" in qs:
                    self._send_json({"report": k.goals.report(gid, qs["report"][0])})
                else:
                    self._send_json({"goal": k.store.get_goal(gid)})
            except (OSError, UnicodeError):
                self._send_json({"error": "Archived report unavailable"}, HTTPStatus.NOT_FOUND)
            except KeyError:
                self._send_json({"error": f"Goal not found: {gid}"}, HTTPStatus.NOT_FOUND)
            return
        if path == "/api/overview":
            goals = k.store.list_goals(limit=31)
            pf = k.preflight()
            self._send_json(
                {
                    "preflight": pf,
                    "fleet": k.fleet_snapshot(pf),
                    "decisions": [d.to_dict() for d in k.decisions.list_decisions()],
                    "audits": [a.to_dict() for a in k.decisions.list_audits(limit=60)],
                    "goals": goals[:30], "has_more": len(goals) > 30,
                    "stream": k.store.list_stream_events(limit=80),
                }
            )
            return
        if path == "/api/messages":
            seat_id = (qs.get("seat_id") or [""])[0] or None
            messages = k.store.list_messages(seat_id=seat_id, channel_id=qs.get("channel_id", [""])[0],
                source=qs.get("source", [""])[0], before=qs.get("before", [""])[0], limit=limit + 1, include_internal=False)
            page = messages[-limit:]
            for message in page:
                decision_id = message["metadata"].get("decision_id")
                if decision_id and message["direction"] == "out":
                    decision = k.store.get_decision(decision_id)
                    if decision:
                        message["decision"] = decision.to_dict()
            self._send_json({"messages": page, "has_more": len(messages) > limit})
            return
        if path == "/api/decisions":
            st = (qs.get("status") or [""])[0] or None
            self._send_json({"decisions": [d.to_dict() for d in k.decisions.list_decisions(status=st)]})
            return
        if path == "/api/audits":
            self._send_json({"audits": [a.to_dict() for a in k.decisions.list_audits(limit=limit)]})
            return
        if path == "/api/stream":
            seat_id = (qs.get("seat_id") or [""])[0] or None
            self._send_json({"events": k.store.list_stream_events(seat_id=seat_id, limit=limit)})
            return
        if path == "/api/gateway":
            probe = (qs.get("probe") or ["0"])[0] in ("1", "true", "yes")
            self._send_json(k.gateway.status_dict(do_live_probe=probe))
            return
        if path == "/api/agents":
            probe = (qs.get("probe") or ["0"])[0].lower() in ("1", "true", "yes")
            agent_id = (qs.get("agent") or [""])[0].strip()
            try:
                timeout = min(120.0, max(1.0, float((qs.get("timeout") or ["15"])[0])))
            except ValueError:
                self._send_json({"error": "Invalid timeout"}, HTTPStatus.BAD_REQUEST)
                return
            try:
                agents = k.list_agents(probe=probe, agent_id=agent_id, timeout=timeout)
            except KeyError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"agents": agents, "default_agent": k.config.execution.default_agent})
            return
        if path == "/api/leaders":
            if self._request_session_scope(parsed) == "external_readonly":
                self._send_json({"error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
                return
            include_stopped = (qs.get("include_stopped") or ["0"])[0].lower() in ("1", "true", "yes")
            self._send_json(k.list_leaders(include_stopped=include_stopped))
            return
        if path in ("/api/workbench/board", "/api/workbench/team", "/api/workbench/done"):
            if self._request_session_scope(parsed) == "external_readonly":
                self._send_json({"error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
                return
            if path == "/api/workbench/board":
                self._send_json(k.workbench_board())
            elif path == "/api/workbench/team":
                self._send_json(k.workbench_team())
            else:
                self._send_json(k.workbench_done())
            return
        if path == "/api/fs/browse":
            if req_scope == "external_readonly":
                self._send_json({"error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
                return
            from fulcrum.core.guardrails import collect_protected_paths
            from fulcrum.core.projects import browse_local_directories

            raw_p = (qs.get("path") or [""])[0].strip()
            try:
                listing = browse_local_directories(
                    raw_p,
                    fallback_root=k.config.workspace_root,
                    data_dir=k.config.data_dir,
                    protected_paths=collect_protected_paths(k.config),
                )
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            self._send_json(listing)
            return
        if path == "/api/projects":
            if req_scope == "external_readonly":
                self._send_json({"error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
                return
            inspect_git = (qs.get("inspect_git") or ["1"])[0].lower() not in ("0", "false", "no")
            self._send_json({"projects": k.list_projects(inspect_git=inspect_git, session_scope=req_scope)})
            return
        if path == "/api/instances":
            include_released = (qs.get("include_released") or ["1"])[0].lower() in ("1", "true", "yes")
            agent_id = (qs.get("agent") or [""])[0].strip()
            status = (qs.get("status") or [""])[0].strip()
            project_id = (qs.get("project") or qs.get("project_id") or [""])[0].strip()
            try:
                limit = min(200, max(1, int((qs.get("limit") or ["50"])[0])))
            except ValueError:
                self._send_json({"error": "Invalid limit"}, HTTPStatus.BAD_REQUEST)
                return
            try:
                insts = k.list_instances(
                    include_released=include_released,
                    agent_id=agent_id,
                    status=status,
                    project_id=project_id,
                    limit=limit,
                )
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            with k._dispatch_lock:
                queued_n = len(k._pending_dispatches)
            self._send_json(
                {
                    "instances": insts,
                    "active_worker_count": k.active_worker_count(),
                    "max_concurrent_workers": k.max_concurrent_workers(),
                    "active_write_worker_count": k.active_write_worker_count(),
                    "max_write_workers": k.max_write_workers(),
                    "active_read_worker_count": k.active_read_worker_count(),
                    "queued_dispatches_count": queued_n,
                }
            )
            return
        if resource == "instances" and action is None:
            try:
                since = max(0, int((qs.get("since") or ["0"])[0]))
            except ValueError:
                self._send_json({"error": "Invalid since offset"}, HTTPStatus.BAD_REQUEST)
                return
            inc_stderr = (qs.get("include_stderr") or ["1"])[0].lower() not in ("0", "false", "no")
            try:
                self._send_json(k.read_instance(item_id, since=since, include_stderr=inc_stderr))
            except KeyError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
            return
        if path == "/api/worktrees":
            self._send_json({"worktrees": k.list_worktrees()})
            return
        if path == "/api/automations":
            self._send_json({"automations": k.automations.list_automations()})
            return
        if resource == "automations" and action == "runs":
            try:
                limit = min(200, max(1, int((qs.get("limit") or ["50"])[0])))
            except ValueError:
                self._send_json({"error": "Invalid limit"}, HTTPStatus.BAD_REQUEST)
                return
            try:
                self._send_json({"runs": k.automations.list_runs(item_id, limit=limit)})
            except KeyError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
            return
        if path == "/api/items":
            st = (qs.get("status") or [""])[0].strip() or None
            try:
                limit = min(200, max(1, int((qs.get("limit") or ["100"])[0])))
                items = k.items.list_items(status=st, limit=limit)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            self._send_json({"items": items})
            return
        if path == "/api/topics":
            include_expired = (qs.get("include_expired") or ["0"])[0].lower() in ("1", "true", "yes")
            if req_scope == "external_readonly" and not k.is_multi_identity_enabled():
                self._send_json({"error": "multi_identity_disabled"}, HTTPStatus.FORBIDDEN)
                return
            try:
                limit = min(200, max(1, int((qs.get("limit") or ["50"])[0])))
            except ValueError:
                self._send_json({"error": "Invalid limit"}, HTTPStatus.BAD_REQUEST)
                return
            self._send_json(
                {
                    "topics": k.topics.list_topics(include_expired=include_expired, limit=limit, session_scope=req_scope),
                    "blackboard": k.topics.format_public_blackboard(limit=8, session_scope=req_scope),
                }
            )
            return
        if path == "/api/prompts":
            req_scope = normalize_session_scope((qs.get("session_scope") or ["owner"])[0])
            if req_scope == "external_readonly" and not k.is_multi_identity_enabled():
                self._send_json({"error": "multi_identity_disabled"}, HTTPStatus.FORBIDDEN)
                return
            self._send_json(k.describe_prompts(session_scope=req_scope))
            return
        if path == "/api/waves":
            include_done = (qs.get("include_done") or ["0"])[0].lower() in ("1", "true", "yes")
            project_id = (qs.get("project_id") or [""])[0].strip() or None
            status = (qs.get("status") or [""])[0].strip() or None
            try:
                limit = min(200, max(1, int((qs.get("limit") or ["50"])[0])))
            except ValueError:
                self._send_json({"error": "Invalid limit"}, HTTPStatus.BAD_REQUEST)
                return
            self._send_json({"waves": k.store.list_project_waves(project_id=project_id, status=status, include_done=include_done, limit=limit)})
            return
        if path == "/api/events/timeline":
            try:
                limit = min(200, max(1, int((qs.get("limit") or ["30"])[0])))
            except ValueError:
                self._send_json({"error": "Invalid limit"}, HTTPStatus.BAD_REQUEST)
                return
            self._send_json({"events": k.store.list_team_events(limit=limit)})
            return
        if path == "/api/activity":
            self._send_json(k.pool_activity_summary())
            return

        self._send_json({"error": "not_found"}, HTTPStatus.NOT_FOUND)

    def _read_raw_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or "0")
        if length <= 0:
            return b""
        if length > 2 * 1024 * 1024:
            raise ValueError("Request body exceeds 2 MiB limit")
        return self.rfile.read(length)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        resource, item_id, action = _resource_route(path)
        k = self.adapter.kernel

        # Inbound signed Webhook endpoint: validates Host + X-Fulcrum-Token / X-Fulcrum-Signature (HMAC-SHA256)
        if resource == "webhooks" and action is None:
            sec_err = self._check_host_and_origin(require_json_ct=False)
            if sec_err:
                self._send_json({"error": sec_err}, HTTPStatus.FORBIDDEN)
                return
            try:
                raw_body = self._read_raw_body()
            except Exception as exc:
                self._send_json({"error": f"bad_request: {exc}"}, HTTPStatus.BAD_REQUEST)
                return
            status_code, payload = k.automations.handle_webhook(
                item_id,
                headers=dict(self.headers.items()),
                raw_body=raw_body,
            )
            self._send_json(payload, status_code)
            return

        sec_err = self._check_host_and_origin(require_json_ct=True)
        if sec_err:
            try:
                clen = int(self.headers.get("Content-Length") or "0")
                if 0 < clen <= 65536:
                    self.rfile.read(clen)
            except Exception:
                pass
            self._send_json({"error": sec_err}, HTTPStatus.FORBIDDEN)
            return
        if not self._check_auth(parsed):
            self._send_json({"error": "unauthorized"}, HTTPStatus.UNAUTHORIZED)
            return

        try:
            body = self._read_json_body()
        except Exception as exc:
            self._send_json({"error": f"bad_request: {exc}"}, HTTPStatus.BAD_REQUEST)
            return

        post_scope = self._request_session_scope(parsed, body)
        is_scope_aware_post = (
            path in ("/api/chat", "/api/dispatch", "/api/recall", "/api/settings", "/api/prompts/preview")
            or (resource == "decisions" and action == "resolve")
        )
        if post_scope == "external_readonly" and not is_scope_aware_post:
            self._send_json({"error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
            return

        try:
            if resource == "channels":
                channel = k._adapters.get(item_id)
                if not isinstance(channel, MobileChannel):
                    self._send_json({"error": "channel_not_found"}, HTTPStatus.NOT_FOUND)
                elif action == "bind":
                    self._send_json(channel.begin(body))
                elif action == "unlink":
                    self._send_json(channel.unlink())
                elif action == "verify" and item_id == "wechat":
                    self._send_json(channel.verify(body.get("code")))
                else:
                    self._send_json({"error": "unknown_channel_action"}, HTTPStatus.NOT_FOUND)
                return
            if path == "/api/goals":
                goal = k.goals.create(body.get("brief"), str(body.get("boundary") or ""),
                                      request_id=str(body.get("request_id") or ""), required_checks=body.get("required_checks"))
                self._send_json({"goal": goal}, HTTPStatus.CREATED)
                return
            if resource == "goals" and action == "notes":
                goal = k.goals.add_note(item_id, body.get("text"), str(body.get("request_id") or ""))
                self._send_json({"goal": goal})
                return
            if resource == "goals" and action in ("resume", "pause"):
                gid = item_id
                goal = k.goals.resume(gid) if action == "resume" else k.goals.pause(gid)
                self._send_json({"goal": goal})
                return
            if path == "/api/chat":
                seat_id = str(body.get("seat_id") or k.config.chief.id)
                text = str(body.get("text") or "").strip()
                if not text:
                    self._send_json({"error": "text is required"}, HTTPStatus.BAD_REQUEST)
                    return
                req_scope = post_scope
                if req_scope == "external_readonly" and not k.is_multi_identity_enabled():
                    self._send_json({"error": "multi_identity_disabled"}, HTTPStatus.FORBIDDEN)
                    return
                raw_mid = str(body.get("message_id") or "").strip()
                msg_kwargs: Dict[str, Any] = {}
                if raw_mid and len(raw_mid) <= 128 and re.fullmatch(r"[A-Za-z0-9_.:-]+", raw_mid):
                    msg_kwargs["message_id"] = raw_mid
                msg_meta: Dict[str, Any] = {}
                raw_topic = str(body.get("topic_slug") or "").strip()
                if raw_topic and req_scope == "owner":
                    msg_meta["topic_slug"] = raw_topic
                raw_proj = str(body.get("project_id") or body.get("project") or "").strip()
                norm_proj = ""
                if raw_proj and req_scope == "owner":
                    from fulcrum.core.projects import normalize_project_id

                    try:
                        norm_proj = normalize_project_id(raw_proj)
                    except ValueError as exc:
                        self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                        return
                    proj_obj = (getattr(k.config, "projects", {}) or {}).get(norm_proj)
                    if proj_obj is None or not proj_obj.enabled:
                        self._send_json({"error": f"Unknown or disabled project: {norm_proj}"}, HTTPStatus.NOT_FOUND)
                        return
                    msg_meta["project_id"] = norm_proj
                default_ch = f"web:{seat_id}:project:{norm_proj}" if (norm_proj and req_scope == "owner") else f"web:{seat_id}"
                msg = InboundMessage(
                    source=self.adapter.name,
                    channel_id=str(body.get("channel_id") or default_ch),
                    target_seat=seat_id,
                    text=text,
                    sender_id="owner" if req_scope == "owner" else str(body.get("sender_id") or "external"),
                    sender_name=str(body.get("sender_name") or ("Owner" if req_scope == "owner" else "External")),
                    is_owner=(req_scope == "owner"),
                    session_scope=req_scope,
                    reply_to=str(body.get("reply_to") or ""),
                    metadata=msg_meta,
                    **msg_kwargs,
                )
                res = self.adapter.emit_inbound(msg)
                if isinstance(res, dict):
                    res.setdefault("message_id", msg.message_id)
                    res.setdefault("channel_id", msg.channel_id)
                self._send_json(res)
                return

            if resource == "worktrees" and action is None:
                try:
                    attached = k.attach_worktree(item_id, str(body.get("repo") or ""), str(body.get("branch") or ""))
                except FileNotFoundError as exc:
                    self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
                    return
                self._send_json({"ok": True, **attached})
                return

            if path == "/api/leaders/stop" or (resource == "leaders" and action == "stop"):
                if self._request_session_scope(parsed, body) == "external_readonly":
                    self._send_json({"error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
                    return
                target_lk = str(body.get("leader_key") or "").strip() if path == "/api/leaders/stop" else str(item_id or "").strip()
                if not target_lk:
                    self._send_json({"error": "leader_key is required"}, HTTPStatus.BAD_REQUEST)
                    return
                res = k.stop_leader(target_lk)
                self._send_json(res)
                return

            if path == "/api/recall":
                req_scope = self._request_session_scope(parsed, body)
                if req_scope == "external_readonly" and not k.is_multi_identity_enabled():
                    self._send_json({"error": "multi_identity_disabled"}, HTTPStatus.FORBIDDEN)
                    return
                message_id = str(body.get("message_id") or "").strip()
                if not message_id:
                    self._send_json({"error": "message_id is required"}, HTTPStatus.BAD_REQUEST)
                    return
                res = k.handle_recall(
                    adapter=str(body.get("adapter") or self.adapter.name).strip(),
                    channel_id=str(body.get("channel_id") or "").strip(),
                    message_id=message_id,
                    session_scope=req_scope,
                    peer_id=str(body.get("peer_id") or "").strip(),
                )
                if res.get("error") == "forbidden":
                    self._send_json(res, HTTPStatus.FORBIDDEN)
                    return
                if res.get("error") == "empty_message_id":
                    self._send_json(res, HTTPStatus.BAD_REQUEST)
                    return
                self._send_json(res)
                return

            if path == "/api/dispatch":
                title = str(body.get("title") or "").strip()
                prompt = str(body.get("prompt") or "").strip()
                if not title or not prompt:
                    self._send_json({"error": "title and prompt are required"}, HTTPStatus.BAD_REQUEST)
                    return
                req_scope = self._request_session_scope(parsed, body)
                if req_scope == "external_readonly" and not k.is_multi_identity_enabled():
                    self._send_json({"error": "multi_identity_disabled"}, HTTPStatus.FORBIDDEN)
                    return

                def _opt_str(key: str) -> str:
                    val = body.get(key)
                    if val is None:
                        return ""
                    if not isinstance(val, str):
                        raise ValueError(f"{key} must be a string")
                    return val.strip()

                raw_exec_mode = _opt_str("exec_mode").lower()
                if raw_exec_mode and raw_exec_mode not in ("auto", "read", "write"):
                    self._send_json({"error": "exec_mode must be 'auto', 'read', or 'write'"}, HTTPStatus.BAD_REQUEST)
                    return

                raw_checks = body.get("required_checks")
                if raw_checks is None:
                    checks_list: List[str] = []
                elif isinstance(raw_checks, list) and all(isinstance(c, str) for c in raw_checks):
                    checks_list = [c.strip() for c in raw_checks if c.strip()]
                else:
                    self._send_json({"error": "required_checks must be a list of strings"}, HTTPStatus.BAD_REQUEST)
                    return

                channel_id = str(body.get("channel_id") or f"web:{k.config.chief.id}")
                raw_caller_lk = str(body.get("caller_leader_key") or "").strip()
                raw_peer_id = str(body.get("peer_id") or "").strip()
                topic_mode = _opt_str("topic_mode").lower()
                exclusive_write = bool(body.get("exclusive_write", False))
                perm_mode = str(body.get("permission_mode") or "")

                if req_scope == "external_readonly":
                    if raw_exec_mode == "write" or topic_mode == "write" or exclusive_write:
                        self._send_json({"error": "readonly_scope_cannot_write"}, HTTPStatus.FORBIDDEN)
                        return
                    derived_lk = k._resolve_leader_route(
                        self.adapter.name,
                        channel_id,
                        session_scope="external_readonly",
                        peer_id=raw_peer_id,
                    ).leader_key
                    if raw_caller_lk and (not raw_caller_lk.startswith("ext:") or raw_caller_lk != derived_lk):
                        self._send_json({"error": "forged_caller_leader_key"}, HTTPStatus.FORBIDDEN)
                        return
                    topic_mode = "read"
                    perm_mode = "read_only"
                    checks_list = []
                    raw_caller_lk = derived_lk

                raw_worker = str(body.get("worker") or "auto").strip()
                raw_profile = str(body.get("profile") or "").strip()
                if not raw_profile and raw_worker and raw_worker.lower() != "auto":
                    if raw_worker in (k.config.profiles or {}):
                        raw_profile = raw_worker

                raw_role = _opt_str("worker_role") if body.get("worker_role") is not None else _opt_str("role")
                raw_domains = body.get("domains") if body.get("domains") is not None else body.get("focus")
                if isinstance(raw_domains, str):
                    req_domains = [p.strip() for p in raw_domains.split(",") if p.strip()]
                elif isinstance(raw_domains, list):
                    if not all(isinstance(d, str) for d in raw_domains):
                        raise ValueError("domains must contain only strings")
                    req_domains = [d.strip() for d in raw_domains if d.strip()]
                elif raw_domains is None:
                    req_domains = []
                else:
                    raise ValueError("domains must be a list of strings or a comma-separated string")
                raw_cr_round = 1 if body.get("cr_round") is None else body.get("cr_round")
                raw_proj_id = _opt_str("project_id") or _opt_str("project")
                raw_linked = body.get("linked_projects")
                if raw_linked is None:
                    linked_projs: List[str] = []
                elif isinstance(raw_linked, str):
                    linked_projs = [p.strip() for p in raw_linked.split(",") if p.strip()]
                elif isinstance(raw_linked, list) and all(isinstance(p, str) for p in raw_linked):
                    linked_projs = [p.strip() for p in raw_linked if p.strip()]
                else:
                    raise ValueError("linked_projects must be a list of strings or a comma-separated string")
                res = k.dispatch_worker_task(
                    worker=raw_worker or "auto",
                    title=title,
                    prompt=prompt,
                    task_id=str(body.get("task_id") or ""),
                    repo=str(body.get("repo") or ""),
                    branch=str(body.get("branch") or ""),
                    source_adapter=self.adapter.name,
                    channel_id=channel_id,
                    callback_chief=bool(body.get("callback_chief", True)),
                    agent=str(body.get("agent") or ""),
                    model=str(body.get("model") or ""),
                    effort=str(body.get("effort") or ""),
                    profile=raw_profile,
                    worktree=str(body.get("worktree") or ""),
                    workspace=str(body.get("workspace") or ""),
                    keep_open=bool(body.get("keep_open", False)),
                    permission_mode=perm_mode,
                    system_prompt=str(body.get("system_prompt") or ""),
                    session_scope=req_scope,
                    topic_key=str(body.get("topic_key") or ""),
                    topic_mode=topic_mode,
                    exclusive_write=exclusive_write,
                    caller_key=str(body.get("caller_key") or ""),
                    caller_leader_key=raw_caller_lk,
                    peer_id=raw_peer_id,
                    trigger_message_id=str(body.get("trigger_message_id") or ""),
                    worker_role=raw_role,
                    exec_mode=raw_exec_mode,
                    tier=_opt_str("tier"),
                    cr_round=raw_cr_round,
                    max_cr_rounds=body.get("max_cr_rounds"),
                    cr_scope=_opt_str("cr_scope"),
                    domains=req_domains,
                    base_ref=_opt_str("base_ref"),
                    prior_review_summary=_opt_str("prior_review_summary"),
                    verification_evidence=_opt_str("verification_evidence"),
                    required_checks=checks_list if "required_checks" in body else None,
                    project_id=raw_proj_id,
                    linked_projects=linked_projs,
                    allow_zero_static_workers=not bool(getattr(k.config, "solo_mode", False)),
                )
                if not res.get("ok") and res.get("error") in (
                    "readonly_scope_cannot_write",
                    "readonly_scope_forbidden",
                    "forged_caller_leader_key",
                    "multi_identity_disabled",
                ):
                    self._send_json(res, HTTPStatus.FORBIDDEN)
                    return
                if not res.get("ok") and res.get("error") == "project_readonly":
                    self._send_json(res, HTTPStatus.CONFLICT)
                    return
                self._send_json(res)
                return

            if path == "/api/prompts/preview":
                req_scope = post_scope
                if req_scope == "external_readonly" and not k.is_multi_identity_enabled():
                    self._send_json({"error": "multi_identity_disabled"}, HTTPStatus.FORBIDDEN)
                    return

                def _opt_pstr(key: str) -> str:
                    val = body.get(key)
                    if val is None:
                        return ""
                    if not isinstance(val, str):
                        raise ValueError(f"{key} must be a string")
                    return val.strip()

                raw_role = _opt_pstr("worker_role") if body.get("worker_role") is not None else _opt_pstr("role")
                raw_domains = body.get("domains") if body.get("domains") is not None else body.get("focus")
                if isinstance(raw_domains, str):
                    req_domains = [p.strip() for p in raw_domains.split(",") if p.strip()]
                elif isinstance(raw_domains, list) and all(isinstance(d, str) for d in raw_domains):
                    req_domains = [d.strip() for d in raw_domains if d.strip()]
                elif raw_domains is None:
                    req_domains = []
                else:
                    raise ValueError("domains must be a list of strings or a comma-separated string")
                raw_checks = body.get("required_checks")
                if raw_checks is None:
                    req_checks = []
                elif isinstance(raw_checks, list) and all(isinstance(c, str) for c in raw_checks):
                    req_checks = [c.strip() for c in raw_checks if c.strip()]
                else:
                    raise ValueError("required_checks must be a list of strings")
                raw_cr_round = 1 if body.get("cr_round") is None else body.get("cr_round")
                if "has_repo" in body and body.get("has_repo") is not None:
                    if not isinstance(body.get("has_repo"), bool):
                        raise ValueError("has_repo must be a boolean")
                    has_repo_flag = bool(body.get("has_repo"))
                else:
                    has_repo_flag = bool(_opt_pstr("repo"))
                res = k.preview_prompt(
                    worker=_opt_pstr("worker") or "auto",
                    agent=_opt_pstr("agent"),
                    model=_opt_pstr("model"),
                    effort=_opt_pstr("effort"),
                    profile=_opt_pstr("profile"),
                    workspace=_opt_pstr("workspace"),
                    permission_mode=_opt_pstr("permission_mode"),
                    system_prompt=_opt_pstr("system_prompt"),
                    session_scope=req_scope,
                    worker_role=raw_role,
                    exec_mode=_opt_pstr("exec_mode"),
                    tier=_opt_pstr("tier"),
                    cr_round=raw_cr_round,
                    max_cr_rounds=body.get("max_cr_rounds"),
                    cr_scope=_opt_pstr("cr_scope"),
                    domains=req_domains,
                    base_ref=_opt_pstr("base_ref"),
                    prior_review_summary=_opt_pstr("prior_review_summary"),
                    verification_evidence=_opt_pstr("verification_evidence"),
                    required_checks=req_checks,
                    has_repo=has_repo_flag,
                )
                self._send_json(res, HTTPStatus.FORBIDDEN if res.get("blocked") else HTTPStatus.OK)
                return

            if resource == "instances" and action == "inject":
                req_scope = self._request_session_scope(parsed, body)
                if req_scope == "external_readonly":
                    self._send_json({"ok": False, "error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
                    return
                raw_inst = body.get("instruction")
                if raw_inst is None:
                    inst_text = ""
                elif isinstance(raw_inst, str):
                    inst_text = raw_inst
                else:
                    raise ValueError("instruction must be a string")
                raw_tier = body.get("tier")
                if raw_tier is None:
                    req_tier = ""
                elif isinstance(raw_tier, str):
                    req_tier = raw_tier.strip()
                else:
                    raise ValueError("tier must be a string")
                raw_domains = body.get("domains") if body.get("domains") is not None else body.get("focus")
                if isinstance(raw_domains, str):
                    req_domains = [p.strip() for p in raw_domains.split(",") if p.strip()]
                elif isinstance(raw_domains, list) and all(isinstance(d, str) for d in raw_domains):
                    req_domains = [d.strip() for d in raw_domains if d.strip()]
                elif raw_domains is None:
                    req_domains = []
                else:
                    raise ValueError("domains must be a list of strings or a comma-separated string")
                raw_checks = body.get("required_checks")
                if raw_checks is None:
                    req_checks = []
                elif isinstance(raw_checks, list) and all(isinstance(c, str) for c in raw_checks):
                    req_checks = [c.strip() for c in raw_checks if c.strip()]
                else:
                    raise ValueError("required_checks must be a list of strings")
                res = k.inject_worker_live(
                    item_id,
                    inst_text,
                    sender=str(body.get("sender") or "web"),
                    session_scope=req_scope,
                    tier=req_tier,
                    domains=req_domains,
                    required_checks=req_checks,
                )
                status_code = (
                    HTTPStatus.OK
                    if res.get("ok")
                    else (HTTPStatus.CONFLICT if res.get("error") == "live_inject_not_supported" else HTTPStatus.BAD_REQUEST)
                )
                self._send_json(res, status_code)
                return

            if resource == "instances" and action == "guide":
                req_scope = self._request_session_scope(parsed, body)
                if req_scope == "external_readonly":
                    self._send_json({"ok": False, "error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
                    return
                raw_inst = body.get("instruction")
                if raw_inst is None:
                    inst_text = ""
                elif isinstance(raw_inst, str):
                    inst_text = raw_inst
                else:
                    raise ValueError("instruction must be a string")
                raw_mode = body.get("mode", "auto")
                if not isinstance(raw_mode, str):
                    raise ValueError("mode must be a string")
                raw_tier = body.get("tier")
                req_tier = raw_tier.strip() if isinstance(raw_tier, str) else ""
                if raw_tier is not None and not isinstance(raw_tier, str):
                    raise ValueError("tier must be a string")
                raw_domains = body.get("domains") if body.get("domains") is not None else body.get("focus")
                if isinstance(raw_domains, str):
                    req_domains = [p.strip() for p in raw_domains.split(",") if p.strip()]
                elif isinstance(raw_domains, list) and all(isinstance(d, str) for d in raw_domains):
                    req_domains = [d.strip() for d in raw_domains if d.strip()]
                elif raw_domains is None:
                    req_domains = []
                else:
                    raise ValueError("domains must be a list of strings or a comma-separated string")
                raw_checks = body.get("required_checks")
                if raw_checks is None:
                    req_checks = []
                elif isinstance(raw_checks, list) and all(isinstance(c, str) for c in raw_checks):
                    req_checks = [c.strip() for c in raw_checks if c.strip()]
                else:
                    raise ValueError("required_checks must be a list of strings")
                res = k.guide_worker(
                    item_id,
                    inst_text,
                    mode=raw_mode,
                    sender=str(body.get("sender") or "web"),
                    session_scope=req_scope,
                    tier=req_tier,
                    domains=req_domains,
                    required_checks=req_checks,
                )
                err = str(res.get("error") or "")
                if res.get("ok"):
                    code = HTTPStatus.OK
                elif err == "readonly_scope_forbidden":
                    code = HTTPStatus.FORBIDDEN
                elif err == "instance_not_found":
                    code = HTTPStatus.NOT_FOUND
                elif err in (
                    "live_inject_not_supported",
                    "instance_is_running",
                    "instance_already_running",
                    "worker_capacity_full",
                    "goal_managed_worker",
                    "instance_waiting_gate",
                    "cannot_guide_chief_session",
                ):
                    code = HTTPStatus.CONFLICT
                else:
                    code = HTTPStatus.BAD_REQUEST
                self._send_json(res, code)
                return

            if resource == "instances" and action == "stop":
                inst = k.stop_instance(item_id)
                self._send_json({"ok": True, "instance": inst})
                return

            if resource == "instances" and action == "release":
                inst = k.release_instance(item_id)
                self._send_json({"ok": True, "instance": inst})
                return

            if resource == "instances" and action == "keep-open":
                raw_enabled = body.get("enabled", body.get("keep_open", True))
                if not isinstance(raw_enabled, bool):
                    raise ValueError("enabled must be a boolean")
                inst = k.set_instance_keep_open(item_id, enabled=raw_enabled)
                self._send_json({"ok": True, "instance": inst})
                return

            if resource == "seats" and action == "stop":
                seat_id = item_id
                stopped = k.stop_seat(seat_id)
                self._send_json({"ok": True, "seat_id": seat_id, "stopped": stopped})
                return

            if resource == "seats" and action == "reset":
                seat_id = item_id
                k.reset_seat_session(seat_id)
                self._send_json({"ok": True, "seat_id": seat_id})
                return

            if path == "/api/decisions":
                if any(link.get("kind") in ("config_change", "tool_permission") for link in body.get("links", []) if isinstance(link, dict)):
                    raise ValueError("此类授权必须由内核创建。")
                item = k.decisions.ask_l2(
                    decision_id=str(body.get("decision_id") or ""),
                    title=str(body.get("title") or "Untitled Decision"),
                    question=str(body.get("question") or ""),
                    recommend=str(body.get("recommend") or ""),
                    alternatives=str(body.get("alternatives") or ""),
                    context=str(body.get("context") or ""),
                    source_seat=str(body.get("source_seat") or k.config.chief.id),
                    source_task_id=str(body.get("source_task_id") or ""),
                    links=body.get("links") or [],
                    initiator=str(body.get("initiator") or ""),
                    source_channel=str(body.get("source_channel") or ""),
                    origin_quote=str(body.get("origin_quote") or ""),
                    impact_summary=str(body.get("impact_summary") or ""),
                )
                self._send_json({"ok": True, "decision": item.to_dict()}, HTTPStatus.CREATED)
                return

            if resource == "decisions" and action == "resolve":
                did = item_id
                resolution = str(body.get("resolution") or "").strip()
                if not resolution:
                    self._send_json({"error": "resolution is required"}, HTTPStatus.BAD_REQUEST)
                    return
                private = body.get("private")
                if private is not None and not isinstance(private, dict):
                    raise ValueError("Private inputs must be keyed by configuration field")
                item = k.resolve_decision(
                    did,
                    private=private,
                    resolution=resolution,
                    status=str(body.get("status") or "resolved"),
                    actor="owner@web",
                    notify_chief=body.get("notify_chief", True),
                    session_scope=post_scope,
                )
                k.goals.wake.set()
                self._send_json({"ok": True, "decision": item.to_dict()})
                return

            if path == "/api/audits":
                entry = k.decisions.log_l1(
                    title=str(body.get("title") or ""),
                    action=str(body.get("action") or ""),
                    reason=str(body.get("reason") or ""),
                    seat_id=str(body.get("seat_id") or k.config.chief.id),
                    decision_id=str(body.get("decision_id") or ""),
                    links=body.get("links") or [],
                )
                self._send_json({"ok": True, "audit": entry.to_dict()}, HTTPStatus.CREATED)
                return

            if path in ("/api/setup", "/api/gateways") and "protocols" in body and body["protocols"] is None:
                raise ValueError("请选择网关支持的协议。")

            if path == "/api/setup/detect":
                pf = k.config_service.detect_native()
                self._send_json({"preflight": pf})
                return

            if path == "/api/setup":
                pf = k.quick_setup(str(body.get("base_url") or ""), str(body.get("api_key") or ""),
                                   str(body.get("model") or ""), body.get("protocols"))
                self._send_json({"preflight": pf, "fleet": k.fleet_snapshot(pf)})
                return

            if path == "/api/settings":
                pf = k.update_settings(
                    node_name=body.get("node_name"),
                    workspace_root=body.get("workspace_root"),
                    runtime_provider=body.get("runtime_provider"),
                    permission_mode=body.get("permission_mode"),
                    l3_guardrails=body.get("l3_guardrails"),
                    claude_bin=body.get("claude_bin"),
                    codex_bin=body.get("codex_bin"),
                    idle_warm_sec=body.get("idle_warm_sec"),
                    worker_count=body.get("worker_count"),
                    workers=body.get("workers"),
                    agents=body.get("agents"),
                    profiles=body.get("profiles"),
                    execution=body.get("execution"),
                    feishu=body.get("feishu"),
                    chief=body.get("chief"),
                    chief_name=body.get("chief_name"),
                    create_workspace_dir=bool(body.get("create_workspace_dir", False)),
                    session_scope=post_scope,
                )
                self._send_json({"ok": True, "preflight": pf, "fleet": k.fleet_snapshot(pf)})
                return

            if path == "/api/gateways":
                prof = k.save_gateway(
                    protocols=body.get("protocols"),
                    gateway_id=str(body.get("id") or ""),
                    provider=str(body.get("provider") or ""),
                    label=str(body.get("label") or ""),
                    base_url=str(body.get("base_url") or ""),
                    api_key=str(body.get("api_key") or ""),
                    model=str(body.get("model") or "claude-sonnet-4-5"),
                    proxy=str(body.get("proxy") or "") if "proxy" in body else None,
                    enabled=bool(body.get("enabled", True)),
                )
                self._send_json(
                    {
                        "ok": True,
                        "gateway_id": prof.id,
                        "gateway": k.gateway.status_dict(do_live_probe=False),
                        "preflight": k.preflight(),
                    }
                )
                return

            if path == "/api/gateways/reorder":
                order = body.get("order") or []
                if not isinstance(order, list):
                    self._send_json({"error": "order must be a list of gateway ids"}, HTTPStatus.BAD_REQUEST)
                    return
                k.gateway.reorder_gateways([str(x) for x in order])
                self._send_json({"ok": True, "gateway": k.gateway.status_dict(do_live_probe=False)})
                return

            if path == "/api/gateways/test":
                existing = k.config.gateways.get(str(body.get("id") or "").strip().lower())
                base_url = gateway_base_url(str(body.get("base_url", existing.base_url if existing else "") or ""))
                proxy = str(body.get("proxy", existing.proxy if existing else "") or "").strip()
                api_key, extra_env = gateway_credentials(existing, base_url, proxy, str(body.get("api_key") or ""))
                ok, detail, ms = probe_endpoint(base_url, api_key, proxy=proxy, extra_env=extra_env, timeout=5.0)
                self._send_json({"ok": ok, "detail": detail, "latency_ms": ms})
                return

            if resource == "gateways" and action == "probe":
                gid = item_id
                ok, detail, ms = k.gateway.probe_health(gid, timeout=5.0)
                self._send_json({"ok": ok, "id": gid, "detail": detail, "latency_ms": ms})
                return

            if path in ("/api/gateway/mode", "/api/gateways/mode"):
                mode = str(body.get("mode") or "auto")
                st = k.gateway.set_mode(mode)
                self._send_json({"ok": True, "gateway": st})
                return

            if path == "/api/automations":
                created = k.automations.create_automation(
                    automation_id=str(body.get("automation_id") or ""),
                    name=str(body.get("name") or ""),
                    trigger_type=str(body.get("trigger_type") or ""),
                    schedule_expr=str(body.get("schedule_expr") or ""),
                    webhook_secret_env=str(body.get("webhook_secret_env") or ""),
                    precheck_cmd=str(body.get("precheck_cmd") or ""),
                    precheck_timeout_sec=int(body.get("precheck_timeout_sec") or 60),
                    prompt=str(body.get("prompt") or ""),
                    agent_id=str(body.get("agent_id") or ""),
                    profile_id=str(body.get("profile_id") or ""),
                    item_id=str(body.get("item_id") or ""),
                    enabled=bool(body.get("enabled", True)),
                )
                self._send_json({"ok": True, "automation": created}, HTTPStatus.CREATED)
                return

            if resource == "automations" and action == "run":
                bypass = bool(body.get("bypass_precheck", True))
                payload = body.get("payload") if isinstance(body.get("payload"), dict) else None
                run = k.automations.run_now(
                    item_id,
                    bypass_precheck=bypass,
                    payload=payload,
                    trigger_source="manual",
                )
                self._send_json({"ok": True, "run": run})
                return

            if path == "/api/items":
                created = k.items.create_item(
                    item_id=str(body.get("item_id") or ""),
                    title=str(body.get("title") or ""),
                    done_means=str(body.get("done_means") or ""),
                    status=str(body.get("status") or "in_progress"),
                    waiting_note=str(body.get("waiting_note") or ""),
                    automation_id=str(body.get("automation_id") or ""),
                    decision_id=str(body.get("decision_id") or ""),
                    links=body.get("links") if "links" in body else None,
                    note=str(body.get("note") or ""),
                )
                self._send_json({"ok": True, "item": created}, HTTPStatus.CREATED)
                return

            if resource == "items" and action is None:
                exp_ver = body.get("expected_version")
                if exp_ver is not None and (isinstance(exp_ver, bool) or not isinstance(exp_ver, int)):
                    raise ValueError("expected_version must be an integer")
                updated = k.items.update_item(
                    item_id,
                    expected_version=exp_ver,
                    title=body["title"] if "title" in body else None,
                    done_means=body["done_means"] if "done_means" in body else None,
                    status=body["status"] if "status" in body else None,
                    waiting_note=body["waiting_note"] if "waiting_note" in body else None,
                    automation_id=body["automation_id"] if "automation_id" in body else None,
                    decision_id=body["decision_id"] if "decision_id" in body else None,
                    links=body["links"] if "links" in body else None,
                    note=body["note"] if "note" in body else None,
                )
                self._send_json({"ok": True, "item": updated})
                return

            if path == "/api/waves":
                wave = k.store.upsert_project_wave(
                    project_id=str(body.get("project_id") or ""),
                    wave_id=str(body.get("wave_id") or ""),
                    repo=str(body.get("repo") or ""),
                    title=str(body.get("title") or ""),
                    status=str(body.get("status") or "in_progress"),
                    branch=str(body.get("branch") or ""),
                    pr_url=str(body.get("pr_url") or ""),
                    note=str(body.get("note") or ""),
                )
                self._send_json({"ok": True, "wave": wave}, HTTPStatus.CREATED)
                return

            if path == "/api/waves/done":
                updated = k.store.mark_project_wave_done(
                    str(body.get("project_id") or ""),
                    str(body.get("wave_id") or ""),
                    repo=(str(body.get("repo") or "") if body.get("repo") else None),
                    note=str(body.get("note") or ""),
                )
                self._send_json({"ok": True, "updated": updated})
                return

            if path == "/api/fs/pick-directory":
                from fulcrum.core.projects import pick_native_directory

                prompt_txt = str(body.get("prompt") or "选择项目目录").strip()[:80]
                init_dir = str(body.get("initial_dir") or "").strip()
                res = pick_native_directory(prompt=prompt_txt, initial_dir=init_dir)
                self._send_json(res)
                return

            if path == "/api/projects":
                pid = str(body.get("id") or body.get("project_id") or "").strip()
                raw_p = str(body.get("path") or "").strip()
                if not pid and raw_p:
                    proj = k.config_service.register_project_from_path(
                        raw_p,
                        session_scope=post_scope,
                        access=str(body.get("access") or "read_write"),
                    )
                    self._send_json({"ok": True, "project": proj}, HTTPStatus.CREATED)
                    return
                if not pid:
                    pid = str(body.get("name") or "").strip()
                if not pid:
                    self._send_json({"error": "Project path or id is required"}, HTTPStatus.BAD_REQUEST)
                    return
                proj = k.config_service.upsert_project(
                    pid,
                    body,
                    session_scope=post_scope,
                    require_dirs_exist=bool(body.get("require_dirs_exist", True)),
                )
                self._send_json({"ok": True, "project": proj}, HTTPStatus.CREATED)
                return

            if resource == "projects" and action is None:
                proj = k.config_service.upsert_project(
                    item_id,
                    body,
                    session_scope=post_scope,
                    require_dirs_exist=bool(body.get("require_dirs_exist", True)),
                )
                self._send_json({"ok": True, "project": proj})
                return

            if resource == "projects" and action == "workspaces":
                proj = k.config_service.add_project_workspace(
                    item_id,
                    body,
                    session_scope=post_scope,
                    require_exists=bool(body.get("require_exists", True)),
                )
                self._send_json({"ok": True, "project": proj})
                return

            if resource == "projects" and action == "toggle-workspace":
                proj = k.config_service.toggle_project_workspace_access(
                    item_id,
                    str(body.get("target") or body.get("path") or ""),
                    session_scope=post_scope,
                )
                self._send_json({"ok": True, "project": proj})
                return

            if path == "/api/gc":
                res = k.run_gc(
                    worktrees=bool(body.get("worktrees", True)),
                    artifacts=bool(body.get("artifacts", True)),
                    dry_run=bool(body.get("dry_run", False)),
                )
                self._send_json(res)
                return

            self._send_json({"error": "not_found"}, HTTPStatus.NOT_FOUND)
        except ItemVersionConflictError as exc:
            self._send_json(
                {
                    "error": "version_conflict",
                    "item_id": exc.item_id,
                    "expected_version": exc.expected_version,
                    "actual_version": exc.actual_version,
                    "detail": str(exc),
                },
                HTTPStatus.CONFLICT,
            )
        except PermissionError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.FORBIDDEN)
        except KeyError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
        except ValueError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
        except Exception as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)

    def do_DELETE(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        resource, item_id, action = _resource_route(path)
        qs = urllib.parse.parse_qs(parsed.query)
        sec_err = self._check_host_and_origin()
        if sec_err:
            self._send_json({"error": sec_err}, HTTPStatus.FORBIDDEN)
            return
        if not self._check_auth(parsed):
            self._send_json({"error": "unauthorized"}, HTTPStatus.UNAUTHORIZED)
            return
        if self._request_session_scope(parsed) == "external_readonly":
            self._send_json({"error": "readonly_scope_forbidden"}, HTTPStatus.FORBIDDEN)
            return
        k = self.adapter.kernel
        try:
            if resource == "projects" and action is None:
                res = k.config_service.delete_project(item_id, session_scope="owner")
                self._send_json(res)
                return
            if resource == "projects" and action == "workspaces":
                target = (qs.get("target") or qs.get("path") or qs.get("label") or [""])[0].strip()
                proj = k.config_service.remove_project_workspace(item_id, target, session_scope="owner")
                self._send_json({"ok": True, "project": proj})
                return
            if resource == "gateways" and action is None:
                gid = item_id
                k.delete_gateway(gid)
                self._send_json(
                    {
                        "ok": True,
                        "gateway": k.gateway.status_dict(do_live_probe=False),
                        "preflight": k.preflight(),
                    }
                )
                return
            if resource == "worktrees" and action is None:
                tid = item_id
                force = (qs.get("force") or ["0"])[0] in ("1", "true", "yes")
                try:
                    k.cleanup_worktree(tid, force=force)
                except RuntimeError as exc:
                    self._send_json({"error": str(exc)}, HTTPStatus.CONFLICT)
                    return
                except ValueError as exc:
                    self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                    return
                self._send_json({"ok": True, "task_id": tid, "worktrees": k.list_worktrees()})
                return
            if resource == "automations" and action is None:
                k.automations.delete_automation(item_id)
                self._send_json({"ok": True, "automation_id": item_id})
                return
            self._send_json({"error": "not_found"}, HTTPStatus.NOT_FOUND)
        except PermissionError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.FORBIDDEN)
        except KeyError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)


class WebCockpitAdapter(ChannelAdapter):
    """Serves the open-source single-page Web Cockpit & REST/SSE control plane."""

    name = "web"

    def __init__(self, kernel: Any, settings: Dict[str, Any]) -> None:
        super().__init__(kernel, settings)
        self.host = local_web_host(self.settings.get("host") or "127.0.0.1")
        self.port = int(self.settings.get("port", 7788))
        self.auth_token = str(self.settings.get("auth_token") or "").strip()
        self.stop_event = threading.Event()
        self._on_message: Optional[Callable[[InboundMessage], Dict[str, Any]]] = None
        self._httpd: Optional[_FulcrumHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    @property
    def url_host(self) -> str:
        return f"[{self.host}]" if ":" in self.host else self.host

    @property
    def bound_port(self) -> int:
        return int(self._httpd.server_address[1]) if self._httpd else self.port

    def emit_inbound(self, msg: InboundMessage) -> Dict[str, Any]:
        if not self._on_message:
            return {"ok": False, "error": "adapter_not_started"}
        return self._on_message(msg)

    def start(self, on_message: Callable[[InboundMessage], Dict[str, Any]]) -> None:
        self._on_message = on_message
        self.stop_event.clear()
        self._httpd = _FulcrumHTTPServer((self.host, self.port), _WebRequestHandler, self)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True, name="fulcrum-web")
        self._thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self._httpd:
            self._httpd.shutdown()
            self._httpd.server_close()
            self._httpd = None

    def send_message(self, msg: OutboundMessage) -> None:
        # Web UI receives outbound messages in real time via EventBus SSE (`message.outbound`).
        return

    def edit_message(self, channel_id: str, message_id: str, text: str) -> bool:
        """Updates a live progress card in SQLite and pushes `message.updated` over SSE."""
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
        """Publishes a lightweight emoji receipt over SSE (`message.reaction`)."""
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

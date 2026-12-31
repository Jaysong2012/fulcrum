"""Claude Code CLI adapter (`claude -p --input-format stream-json --output-format stream-json`)."""

from __future__ import annotations

import json
import os
import shlex
import sys
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence

from fulcrum.config import write_json_secure
from fulcrum.core.cli_adapters.base import (
    PROBE_PROMPT,
    PROBE_REPLY,
    AgentCapabilities,
    AgentCliAdapter,
    LaunchPlan,
    LaunchSpec,
    ProbeResult,
    TurnOutcome,
    run_probe_subprocess,
)
from fulcrum.core.guardrails import (
    collect_protected_paths,
    normalize_permission_mode,
    normalize_session_scope,
    write_claude_pretool_hook,
)
from fulcrum.core.types import StreamEvent
from fulcrum.core.waterline import extract_usage_from_event, extract_usage_from_events

if TYPE_CHECKING:
    from fulcrum.config import FulcrumConfig, GatewayProfile

_CLAUDE_MANAGED_CLEAR_KEYS = (
    "CLAUDE_CODE_OAUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_CUSTOM_HEADERS",
    "ANTHROPIC_MODEL",
    "ANTHROPIC_MODEL_IMAGE",
    "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
    "OPENAI_BASE_URL",
    "OPENAI_API_KEY",
    "CODEX_API_KEY",
    "OPENAI_ORG_ID",
    "OPENAI_PROJECT",
    "CLAUDE_CODE_SUBAGENT_MODEL",
    "CLAUDE_CODE_THINKING_TYPE",
    "CLAUDE_CODE_THINKING_EFFORT",
    "CLAUDE_CODE_EXTRA_BODY",
    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC",
    "CLAUDE_CODE_AUTO_COMPACT_WINDOW",
)

_SAFE_BASH_ALLOWLIST = (
    "python3 --version",
    "python3 -m fulcrum --help",
    "git --version",
    "git status",
    "git status --short",
    "git diff --stat",
    "pytest",
    "pytest -q",
    "python3 -m pytest",
    "python3 -m pytest -q",
    "python3 -m unittest discover -s tests",
    "python3 -m unittest discover -s tests -v",
    "npm test",
)


class ClaudeCodeAdapter(AgentCliAdapter):
    """Adapter for Anthropic Claude Code CLI with stream-json, warm-standby, and L3 PreToolUse hook."""

    display_name = "Claude Code"

    id = "claude"
    aliases = ("claude-code",)
    default_bin = "claude"
    gateway_protocols = ("messages",)
    excluded_env_keys = ("OPENAI_API_KEY", "CODEX_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY")
    capabilities = AgentCapabilities(
        supports_stream_stdin=True,
        supports_resume=True,
        supports_pretool_hook=True,
        supports_model_override=True,
        supports_effort=True,
        supports_os_sandbox=False,
        supports_permission_prompt_stdio=True,
    )

    def permission_flags(self, permission_mode: str) -> List[str]:
        mode = normalize_permission_mode(permission_mode)
        if mode == "managed":
            return []
        if mode == "read_only":
            return ["--permission-mode", "plan", "--disallowedTools", "Bash,Edit,Write,NotebookEdit"]
        if mode == "full_auto":
            return ["--dangerously-skip-permissions"]
        return ["--permission-mode", "acceptEdits"]

    def format_stdin_message(self, content: str) -> str:
        return json.dumps({"type": "user", "message": {"role": "user", "content": content}}, ensure_ascii=False) + "\n"

    def build_gateway_env(
        self,
        gw: "GatewayProfile",
        extra_env: Optional[Dict[str, str]] = None,
    ) -> Dict[str, str]:
        proc_env = {k: v for k, v in os.environ.items() if k not in _CLAUDE_MANAGED_CLEAR_KEYS}
        proc_env.update(extra_env or {})
        payload = {
            "ANTHROPIC_BASE_URL": gw.api_base_for("claude-code"),
            "ANTHROPIC_MODEL": gw.model,
            "ANTHROPIC_AUTH_TOKEN": gw.api_key,
            "ANTHROPIC_API_KEY": gw.api_key,
            **gw.extra_env,
        }
        proc_env.update(payload)
        for key in (*self.excluded_env_keys, "FULCRUM_FEISHU_APP_SECRET"):
            proc_env.pop(key, None)
        if gw.proxy:
            proc_env.update(http_proxy=gw.proxy, https_proxy=gw.proxy)
        else:
            for key in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
                proc_env.pop(key, None)
        return proc_env

    def materialize_settings(
        self,
        run_dir: str,
        *,
        gw: Optional["GatewayProfile"] = None,
        config: Optional["FulcrumConfig"] = None,
        permission_mode: str = "full_auto",
        l3_guardrails: bool = True,
        readable_reports: str = "",
        session_scope: str = "owner",
    ) -> str:
        """Writes `.claude/runtime_gateway_settings.json` with optional gateway env, safe allowlist, and L3/readonly hook."""
        cdir = os.path.join(run_dir, ".claude")
        os.makedirs(cdir, mode=0o700, exist_ok=True)
        settings_path = os.path.join(cdir, "runtime_gateway_settings.json")
        norm_scope = normalize_session_scope(session_scope)
        is_ext_ro = norm_scope == "external_readonly"
        eff_perm = "read_only" if is_ext_ro else normalize_permission_mode(permission_mode)
        settings_payload: Dict[str, Any] = {}
        if gw:
            gw_env = {
                "ANTHROPIC_BASE_URL": gw.api_base_for("claude-code"),
                "ANTHROPIC_MODEL": gw.model,
                "ANTHROPIC_AUTH_TOKEN": gw.api_key,
                "ANTHROPIC_API_KEY": gw.api_key,
                **gw.extra_env,
            }
            for key in (*self.excluded_env_keys, "FULCRUM_FEISHU_APP_SECRET"):
                gw_env.pop(key, None)
            settings_payload.update(env=gw_env, model=gw.model, autoCompactWindow=500000)
        if eff_perm == "safe":
            settings_payload["permissions"] = {"allow": [f"Bash({cmd})" for cmd in _SAFE_BASH_ALLOWLIST]}
        if l3_guardrails or is_ext_ro:
            protected = collect_protected_paths(config) if config is not None else []
            hook_path = write_claude_pretool_hook(
                cdir,
                protected,
                readable_reports="" if is_ext_ro else readable_reports,
                session_scope=norm_scope,
                read_only=is_ext_ro,
            )
            hook_cmd = f"{shlex.quote(sys.executable)} {shlex.quote(hook_path)}"
            settings_payload["hooks"] = {
                "PreToolUse": [{"hooks": [{"type": "command", "command": hook_cmd}]}]
            }
        write_json_secure(settings_path, settings_payload)
        return settings_path

    def probe(
        self,
        binary: str = "",
        env: Optional[Dict[str, str]] = None,
        *,
        timeout: float = 30.0,
    ) -> ProbeResult:
        resolved = self.resolve_binary(binary)
        if not resolved:
            return ProbeResult(agent_id=self.id, ok=False, detail="claude executable not found")
        args = ["-p", "--output-format", "json", "--tools", "", "--no-session-persistence", PROBE_PROMPT]
        rc, raw_out, elapsed_ms, err = run_probe_subprocess(
            [resolved, *args],
            env=self.build_native_env(env),
            timeout=timeout,
        )
        if err:
            return ProbeResult(agent_id=self.id, ok=False, binary=resolved, detail=err, latency_ms=elapsed_ms)
        if rc != 0:
            return ProbeResult(
                agent_id=self.id,
                ok=False,
                binary=resolved,
                detail=f"probe exited with code {rc}",
                latency_ms=elapsed_ms,
            )
        try:
            event = json.loads(raw_out.decode("utf-8", errors="replace"))
        except ValueError:
            return ProbeResult(
                agent_id=self.id,
                ok=False,
                binary=resolved,
                detail="probe returned invalid JSON",
                latency_ms=elapsed_ms,
            )
        ok = (
            isinstance(event, dict)
            and event.get("type") == "result"
            and not event.get("is_error")
            and PROBE_REPLY in str(event.get("result") or "")
        )
        detail = "ok" if ok else str((event or {}).get("result") or "unexpected probe response")[:120]
        return ProbeResult(agent_id=self.id, ok=ok, binary=resolved, detail=detail, latency_ms=elapsed_ms)

    def build_launch(
        self,
        spec: LaunchSpec,
        gw: Optional["GatewayProfile"] = None,
    ) -> LaunchPlan:
        norm_scope = normalize_session_scope(spec.session_scope)
        perm_mode = "read_only" if norm_scope == "external_readonly" else normalize_permission_mode(spec.permission_mode)
        configured = spec.binary or self.default_bin
        binary = self.resolve_binary(configured) or configured

        gw_slot = spec.gateway_slot or (gw.id if gw else "")
        gw_model = spec.gateway_model or (gw.model if gw else "")
        effective_model = spec.model or (gw_model if gw_slot else "")

        if spec.gateway_env:
            proc_env = dict(spec.gateway_env)
        elif gw is not None:
            proc_env = self.build_gateway_env(gw, spec.extra_env)
        else:
            proc_env = self.build_native_env(spec.extra_env)

        if spec.task_id:
            proc_env["FULCRUM_TASK_ID"] = spec.task_id
        if spec.config_path:
            proc_env["FULCRUM_CONFIG"] = spec.config_path

        cmd: List[str] = [
            binary,
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
        ]
        if spec.settings_path:
            cmd.extend(["--settings", spec.settings_path])
        if effective_model:
            cmd.extend(["--model", effective_model])
        if spec.effort:
            cmd.extend(["--effort", spec.effort])
        if spec.system_prompt is not None:
            cmd.extend(["--append-system-prompt", spec.system_prompt])
        cmd.extend(["--add-dir", spec.work_dir])
        seen_dirs = {os.path.realpath(spec.work_dir)}
        for extra_dir in [*(spec.extra_dirs or []), *(spec.writable_extra_dirs or [])]:
            if extra_dir:
                rp = os.path.realpath(extra_dir)
                if rp not in seen_dirs:
                    seen_dirs.add(rp)
                    cmd.extend(["--add-dir", extra_dir])
        cmd.extend(self.permission_flags(perm_mode))
        if spec.enable_permission_prompt_stdio and perm_mode in ("safe", "managed"):
            cmd.extend(["--permission-prompt-tool", "stdio"])
        if spec.extra_args:
            cmd.extend(spec.extra_args)
        if spec.use_resume and spec.session_id:
            cmd.extend(["--resume", spec.session_id])
        elif spec.session_id:
            cmd.extend(["--session-id", spec.session_id])

        cwd = spec.cwd or spec.work_dir
        stdin_payload = self.format_stdin_message(spec.prompt) if spec.prompt else None
        return LaunchPlan(
            cmd=cmd,
            env=proc_env,
            cwd=cwd,
            stdin_payload=stdin_payload,
            stdin_mode="pipe",
            settings_path=spec.settings_path,
            gateway_slot=gw_slot,
            model=effective_model,
        )

    def parse_stream_line(
        self,
        line: str,
        *,
        seat_id: str = "",
        seat_name: str = "",
        task_id: str = "",
    ) -> List[StreamEvent]:
        stripped = (line or "").strip()
        if not stripped.startswith("{"):
            return []
        try:
            ev = json.loads(stripped)
        except ValueError:
            return []
        if not isinstance(ev, dict):
            return []

        etype = ev.get("type")
        events: List[StreamEvent] = []

        if etype == "system":
            sid = str(ev.get("session_id") or "")
            subtype = str(ev.get("subtype") or "system")
            detail: Dict[str, Any] = {"session_id": sid, "raw_event": ev}
            summary_txt = subtype[:180]
            if subtype == "init":
                model_lbl = str(ev.get("model") or "default")
                detail["model"] = model_lbl
                summary_txt = f"CLI 就绪 · 模型 {model_lbl}"
            elif subtype == "compact_boundary":
                from fulcrum.core.session_guard import extract_compact_boundary_post_tokens

                post_tok = extract_compact_boundary_post_tokens(ev)
                if post_tok is not None:
                    detail["compact_boundary"] = True
                    detail["post_tokens"] = post_tok
                    detail["usage"] = {"ctx_tokens": post_tok, "input_tokens": post_tok, "estimated": False}
            events.append(
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="system",
                    summary=summary_txt,
                    detail=detail,
                )
            )
            return events

        if etype == "control_request":
            events.append(
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="system",
                    summary="control_request",
                    detail={"control_type": "control_request", "raw_event": ev},
                )
            )
            return events

        if etype == "control_cancel_request":
            events.append(
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="system",
                    summary="control_cancel_request",
                    detail={"control_type": "control_cancel_request", "request_id": ev.get("request_id"), "raw_event": ev},
                )
            )
            return events

        if etype == "assistant":
            msg_obj = ev.get("message") or {}
            msg_id = str(msg_obj.get("id") or "")
            msg_usage = extract_usage_from_event(ev)
            for blk in msg_obj.get("content") or []:
                if not isinstance(blk, dict):
                    continue
                btype = blk.get("type")
                if btype == "tool_use":
                    tname = str(blk.get("name") or "tool")
                    inp = blk.get("input") if isinstance(blk.get("input"), dict) else {}
                    cmd_str = str(inp.get("command") or "")
                    desc = inp.get("description") or cmd_str or inp.get("file_path") or inp.get("path") or ""
                    summary = f"{tname}: {' '.join(str(desc).split())[:80]}" if desc else f"Calling {tname}"
                    events.append(
                        StreamEvent(
                            seat_id=seat_id,
                            seat_name=seat_name,
                            task_id=task_id,
                            kind="tool_use",
                            summary=summary,
                            detail={
                                "tool": tname,
                                "tool_use_id": blk.get("id") or "",
                                "input": inp,
                                "command": cmd_str,
                                "message_id": msg_id,
                                **({"usage": msg_usage.to_dict()} if msg_usage else {}),
                            },
                        )
                    )
                elif btype == "text" and blk.get("text"):
                    txt = str(blk["text"]).strip()
                    if txt:
                        events.append(
                            StreamEvent(
                                seat_id=seat_id,
                                seat_name=seat_name,
                                task_id=task_id,
                                kind="text",
                                summary=txt[:180],
                                detail={
                                    "text": txt,
                                    "message_id": msg_id,
                                    **({"usage": msg_usage.to_dict()} if msg_usage else {}),
                                },
                            )
                        )
                elif btype == "thinking" and blk.get("thinking"):
                    thinking = str(blk["thinking"]).strip()
                    if thinking:
                        events.append(
                            StreamEvent(
                                seat_id=seat_id,
                                seat_name=seat_name,
                                task_id=task_id,
                                kind="thinking",
                                summary=thinking[:180],
                                detail={"message_id": msg_id},
                            )
                        )
            return events

        if etype == "user":
            for blk in (ev.get("message") or {}).get("content") or []:
                if not isinstance(blk, dict) or blk.get("type") != "tool_result":
                    continue
                is_err = bool(blk.get("is_error"))
                events.append(
                    StreamEvent(
                        seat_id=seat_id,
                        seat_name=seat_name,
                        task_id=task_id,
                        kind="tool_result",
                        summary=str(blk.get("tool_use_id") or "tool_result")[:180],
                        detail={
                            "tool_use_id": blk.get("tool_use_id") or "",
                            "success": not is_err,
                            "is_error": is_err,
                        },
                    )
                )
            return events

        if etype == "result":
            r_txt = str(ev.get("result") or "").strip()
            is_err = bool(ev.get("is_error"))
            res_usage = extract_usage_from_event(ev)
            events.append(
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="error" if is_err else "done",
                    summary=r_txt[:180],
                    detail={
                        "result": r_txt,
                        "is_error": is_err,
                        "session_id": str(ev.get("session_id") or ""),
                        "num_turns": ev.get("num_turns"),
                        "queued_turn_count": ev.get("queued_turn_count"),
                        **({"usage": res_usage.to_dict()} if res_usage else {}),
                        "raw_event": ev,
                    },
                )
            )
            return events

        return events

    def extract_result(self, events: Sequence[StreamEvent]) -> TurnOutcome:
        results: List[str] = []
        texts: List[str] = []
        is_error = False
        used_tool = False
        turn_completed = False
        session_id = ""
        assistant_msg_id = ""
        raw_result_event: Optional[Dict[str, Any]] = None
        queued_turn_count: Optional[int] = None

        for ev in events:
            detail = ev.detail or {}
            if detail.get("message_id"):
                assistant_msg_id = str(detail["message_id"])
            if detail.get("session_id"):
                session_id = str(detail["session_id"])
            if ev.kind == "tool_use":
                used_tool = True
            elif ev.kind == "text":
                txt = str(detail.get("text") or ev.summary or "").strip()
                if txt:
                    texts.append(txt)
            elif ev.kind in ("done", "error") and "raw_event" in detail:
                turn_completed = True
                raw_result_event = detail.get("raw_event")
                is_error = bool(detail.get("is_error") or ev.kind == "error")
                if detail.get("queued_turn_count") is not None:
                    queued_turn_count = int(detail["queued_turn_count"])
                r_txt = str(detail.get("result") or "").strip()
                if r_txt:
                    results.append(r_txt)

        final_text = "\n\n".join(results) if results else (texts[-1] if texts else "")
        usage = extract_usage_from_events(events, fallback_text=final_text)
        return TurnOutcome(
            text=final_text,
            is_error=is_error or not turn_completed,
            session_id=session_id,
            error_detail=final_text if is_error else ("" if turn_completed else "Claude stream ended without result"),
            used_tool=used_tool,
            turn_completed=turn_completed,
            assistant_msg_id=assistant_msg_id,
            raw_result_event=raw_result_event,
            queued_turn_count=queued_turn_count,
            usage=usage.to_dict(),
        )

"""OpenAI Codex CLI adapter (`codex exec --json` / `codex exec resume --json`)."""

from __future__ import annotations

import json
import os
import shlex
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence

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
from fulcrum.core.guardrails import normalize_permission_mode, normalize_session_scope
from fulcrum.core.types import StreamEvent
from fulcrum.core.waterline import extract_usage_from_event, extract_usage_from_events

if TYPE_CHECKING:
    from fulcrum.config import GatewayProfile

_CODEX_MANAGED_CLEAR_KEYS = (
    "CLAUDE_CODE_OAUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_CUSTOM_HEADERS",
    "ANTHROPIC_MODEL",
    "OPENAI_BASE_URL",
    "OPENAI_API_KEY",
    "CODEX_API_KEY",
    "OPENAI_ORG_ID",
    "OPENAI_PROJECT",
)


class CodexAdapter(AgentCliAdapter):
    """Adapter for OpenAI Codex CLI with OS sandbox, thread resume, and JSONL telemetry."""

    id = "codex"
    display_name = "OpenAI Codex"
    aliases = ("openai-codex",)
    default_bin = "codex"
    gateway_protocols = ("responses",)
    excluded_env_keys = (
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_CUSTOM_HEADERS",
        "CLAUDE_CODE_OAUTH_TOKEN",
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
    )
    capabilities = AgentCapabilities(
        supports_stream_stdin=False,
        supports_resume=True,
        supports_pretool_hook=False,
        supports_model_override=True,
        supports_effort=True,
        supports_os_sandbox=True,
        supports_permission_prompt_stdio=False,
    )

    def permission_flags(self, permission_mode: str) -> List[str]:
        mode = normalize_permission_mode(permission_mode)
        if mode == "managed":
            return []
        if mode == "read_only":
            return ["--sandbox", "read-only"]
        if mode == "full_auto":
            return ["--dangerously-bypass-approvals-and-sandbox"]
        return ["--sandbox", "workspace-write"]

    def build_gateway_env(
        self,
        gw: "GatewayProfile",
        extra_env: Optional[Dict[str, str]] = None,
    ) -> Dict[str, str]:
        proc_env = {k: v for k, v in os.environ.items() if k not in _CODEX_MANAGED_CLEAR_KEYS}
        proc_env.update(extra_env or {})
        payload = {
            "OPENAI_BASE_URL": gw.api_base_for("codex"),
            "OPENAI_API_KEY": gw.api_key,
            **gw.extra_env,
        }
        payload.setdefault("CODEX_API_KEY", payload["OPENAI_API_KEY"])
        proc_env.update(payload)
        for key in (*self.excluded_env_keys, "FULCRUM_FEISHU_APP_SECRET"):
            proc_env.pop(key, None)
        if gw.proxy:
            proc_env.update(http_proxy=gw.proxy, https_proxy=gw.proxy)
        else:
            for key in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
                proc_env.pop(key, None)
        return proc_env

    def probe(
        self,
        binary: str = "",
        env: Optional[Dict[str, str]] = None,
        *,
        timeout: float = 30.0,
    ) -> ProbeResult:
        resolved = self.resolve_binary(binary)
        if not resolved:
            return ProbeResult(agent_id=self.id, ok=False, detail="codex executable not found")
        args = ["exec", "--json", "--ephemeral", "--sandbox", "read-only", "--skip-git-repo-check", PROBE_PROMPT]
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
        replied = False
        completed = False
        for raw_line in raw_out.splitlines():
            if not raw_line.lstrip().startswith(b"{"):
                continue
            try:
                event = json.loads(raw_line.decode("utf-8", errors="replace"))
            except ValueError:
                return ProbeResult(
                    agent_id=self.id,
                    ok=False,
                    binary=resolved,
                    detail="probe returned malformed JSONL",
                    latency_ms=elapsed_ms,
                )
            kind = event.get("type")
            if kind in ("turn.failed", "error"):
                err_obj = event.get("error")
                err_msg = err_obj.get("message") if isinstance(err_obj, dict) else err_obj
                detail = str(event.get("message") or err_msg or kind)[:120]
                return ProbeResult(agent_id=self.id, ok=False, binary=resolved, detail=detail, latency_ms=elapsed_ms)
            if kind == "item.completed":
                item = event.get("item") or {}
                if item.get("type") == "agent_message" and PROBE_REPLY in str(item.get("text") or ""):
                    replied = True
            if kind == "turn.completed":
                completed = True
        ok = replied and completed
        return ProbeResult(
            agent_id=self.id,
            ok=ok,
            binary=resolved,
            detail="ok" if ok else "probe did not produce expected reply",
            latency_ms=elapsed_ms,
        )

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

        cmd: List[str] = [binary, "exec", *self.permission_flags(perm_mode)]
        if gw_slot:
            base_url = proc_env.get("OPENAI_BASE_URL") or (gw.api_base_for("codex") if gw else "")
            cmd.extend(
                [
                    "-c",
                    'model_provider="fulcrum"',
                    "-c",
                    'model_providers.fulcrum.name="Fulcrum"',
                    "-c",
                    f"model_providers.fulcrum.base_url={json.dumps(base_url, ensure_ascii=False)}",
                    "-c",
                    'model_providers.fulcrum.wire_api="responses"',
                    "-c",
                    'model_providers.fulcrum.env_key="CODEX_API_KEY"',
                ]
            )
        if spec.effort:
            codex_effort = "high" if str(spec.effort).strip().lower() == "max" else str(spec.effort).strip().lower()
            cmd.extend(["-c", f"model_reasoning_effort={json.dumps(codex_effort, ensure_ascii=False)}"])

        if spec.use_resume and spec.session_id:
            cmd.extend(["resume", spec.session_id])
        else:
            cmd.extend(["-C", spec.work_dir])
            # Codex `--add-dir` grants WRITE access; ONLY pass explicitly writable dirs on non-readonly turns!
            if perm_mode != "read_only" and norm_scope != "external_readonly" and spec.writable_extra_dirs:
                seen_dirs = {os.path.realpath(spec.work_dir)}
                for wdir in spec.writable_extra_dirs:
                    if wdir:
                        rp = os.path.realpath(wdir)
                        if rp not in seen_dirs:
                            seen_dirs.add(rp)
                            cmd.extend(["--add-dir", wdir])

        cmd.extend(["--json", "--skip-git-repo-check"])
        if effective_model:
            cmd.extend(["-m", effective_model])
        if spec.extra_args:
            cmd.extend(spec.extra_args)
        cmd.append("-")

        full_prompt = spec.prompt
        if spec.include_charter and spec.system_prompt:
            full_prompt = f"[System Charter]\n{spec.system_prompt}\n\n[User Instruction]\n{spec.prompt}"

        return LaunchPlan(
            cmd=cmd,
            env=proc_env,
            cwd=spec.cwd or spec.work_dir,
            stdin_payload=full_prompt,
            stdin_mode="temp_file",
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

        etype = str(ev.get("type") or "")
        events: List[StreamEvent] = []

        if etype == "thread.started" and ev.get("thread_id"):
            tid = str(ev["thread_id"])
            events.append(
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="system",
                    summary=f"thread.started: {tid}",
                    detail={"thread_id": tid, "session_id": tid},
                )
            )
            return events

        if etype == "turn.completed":
            turn_usage = extract_usage_from_event(ev)
            events.append(
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="done",
                    summary="turn.completed",
                    detail={
                        "turn_completed": True,
                        **({"usage": turn_usage.to_dict()} if turn_usage else {}),
                        "raw_event": ev,
                    },
                )
            )
            return events

        if etype in ("error", "turn.failed"):
            err_obj = ev.get("error")
            err_msg = err_obj.get("message") if isinstance(err_obj, dict) else err_obj
            msg = str(ev.get("message") or err_msg or ev)[:400]
            events.append(
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="error",
                    summary=msg[:180],
                    detail={"error": msg, "raw_event": ev},
                )
            )
            return events

        if etype in ("item.completed", "item.started"):
            item = ev.get("item") or {}
            if not isinstance(item, dict):
                return []
            itype = str(item.get("type") or "")
            if itype == "agent_message" and item.get("text"):
                txt = str(item["text"]).strip()
                if txt:
                    events.append(
                        StreamEvent(
                            seat_id=seat_id,
                            seat_name=seat_name,
                            task_id=task_id,
                            kind="text",
                            summary=txt[:180],
                            detail={"text": txt},
                        )
                    )
            elif itype in ("command_execution", "mcp_tool_call", "file_change"):
                cmd_str = str(item.get("command") or item.get("tool") or item.get("path") or itype)
                if etype == "item.completed" and itype == "command_execution":
                    code = item.get("exit_code")
                    try:
                        words = shlex.split(cmd_str)
                    except ValueError:
                        words = []
                    command = (
                        words[2]
                        if len(words) == 3
                        and os.path.basename(words[0]) in ("sh", "zsh", "bash")
                        and words[1] in ("-c", "-lc")
                        else cmd_str
                    )
                    events.append(
                        StreamEvent(
                            seat_id=seat_id,
                            seat_name=seat_name,
                            task_id=task_id,
                            kind="tool_result",
                            summary=cmd_str[:180],
                            detail={
                                "command": command,
                                "exit_code": code,
                                "success": type(code) is int and code == 0,
                                "item": item,
                            },
                        )
                    )
                events.append(
                    StreamEvent(
                        seat_id=seat_id,
                        seat_name=seat_name,
                        task_id=task_id,
                        kind="tool_use",
                        summary=f"{itype}: {' '.join(cmd_str.split())[:80]}",
                        detail={"tool": itype, "command": cmd_str, "item": item},
                    )
                )
        return events

    def extract_result(self, events: Sequence[StreamEvent]) -> TurnOutcome:
        messages: List[str] = []
        failures: List[str] = []
        session_id = ""
        turn_completed = False
        used_tool = False

        for ev in events:
            detail = ev.detail or {}
            if detail.get("session_id"):
                session_id = str(detail["session_id"])
            if ev.kind == "tool_use":
                used_tool = True
            elif ev.kind == "text":
                txt = str(detail.get("text") or ev.summary or "").strip()
                if txt:
                    messages.append(txt)
            elif ev.kind == "done" and detail.get("turn_completed"):
                turn_completed = True
            elif ev.kind == "error":
                msg = str(detail.get("error") or ev.summary or "Codex error").strip()
                if msg:
                    failures.append(msg)

        is_error = bool(failures) or not turn_completed
        if not turn_completed and not failures:
            failures.append("Codex stream ended before turn.completed")
        err_detail = "\n".join(failures)
        final_text = "\n\n".join(messages) if messages else ("(completed with no text output)" if not is_error else err_detail)
        usage = extract_usage_from_events(events, fallback_text=final_text)
        return TurnOutcome(
            text=final_text,
            is_error=is_error,
            session_id=session_id,
            error_detail=err_detail if is_error else "",
            used_tool=used_tool,
            turn_completed=turn_completed,
            usage=usage.to_dict(),
        )

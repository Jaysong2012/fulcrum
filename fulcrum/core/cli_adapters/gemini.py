"""Google Gemini CLI adapter (`gemini -p ... --output-format stream-json`)."""

from __future__ import annotations

import json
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


class GeminiCliAdapter(AgentCliAdapter):
    """Third-party standard CLI adapter demonstrating pluggable non-Claude/Codex support."""

    id = "gemini"
    display_name = "Gemini CLI"
    aliases = ("gemini-cli",)
    default_bin = "gemini"
    gateway_protocols = ()
    excluded_env_keys = (
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_CUSTOM_HEADERS",
        "CLAUDE_CODE_OAUTH_TOKEN",
        "OPENAI_API_KEY",
        "CODEX_API_KEY",
    )
    capabilities = AgentCapabilities(
        supports_stream_stdin=False,
        supports_resume=True,
        supports_pretool_hook=False,
        supports_model_override=True,
        supports_effort=False,
        supports_os_sandbox=True,
        supports_permission_prompt_stdio=False,
    )

    def permission_flags(self, permission_mode: str) -> List[str]:
        mode = normalize_permission_mode(permission_mode)
        if mode == "managed":
            return []
        if mode == "read_only":
            return ["--sandbox", "--approval-mode", "plan"]
        if mode == "full_auto":
            return ["--yolo"]
        return ["--sandbox", "--approval-mode", "auto_edit"]

    def probe(
        self,
        binary: str = "",
        env: Optional[Dict[str, str]] = None,
        *,
        timeout: float = 30.0,
    ) -> ProbeResult:
        resolved = self.resolve_binary(binary)
        if not resolved:
            return ProbeResult(agent_id=self.id, ok=False, detail="gemini executable not found")
        args = ["-p", PROBE_PROMPT, "--output-format", "json"]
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

        text_out = raw_out.decode("utf-8", errors="replace").strip()
        if not text_out:
            return ProbeResult(
                agent_id=self.id,
                ok=False,
                binary=resolved,
                detail="probe returned empty output",
                latency_ms=elapsed_ms,
            )

        # Support single JSON object, JSONL stream, or plain-text fallback
        try:
            obj = json.loads(text_out)
            if isinstance(obj, dict):
                if obj.get("error") or obj.get("is_error"):
                    err_obj = obj.get("error")
                    err_msg = err_obj.get("message") if isinstance(err_obj, dict) else err_obj
                    return ProbeResult(
                        agent_id=self.id,
                        ok=False,
                        binary=resolved,
                        detail=str(err_msg or obj.get("result") or "probe error")[:120],
                        latency_ms=elapsed_ms,
                    )
                reply = str(obj.get("response") or obj.get("result") or obj.get("text") or "")
                ok = PROBE_REPLY in reply
                return ProbeResult(
                    agent_id=self.id,
                    ok=ok,
                    binary=resolved,
                    detail="ok" if ok else "unexpected probe JSON response",
                    latency_ms=elapsed_ms,
                )
        except ValueError:
            pass

        events: List[StreamEvent] = []
        for line in text_out.splitlines():
            events.extend(self.parse_stream_line(line))
        outcome = self.extract_result(events)
        ok = (not outcome.is_error) and (PROBE_REPLY in outcome.text)
        return ProbeResult(
            agent_id=self.id,
            ok=ok,
            binary=resolved,
            detail="ok" if ok else (outcome.error_detail or "probe did not return expected reply")[:120],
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

        proc_env = dict(spec.gateway_env) if spec.gateway_env else self.build_native_env(spec.extra_env)
        if spec.task_id:
            proc_env["FULCRUM_TASK_ID"] = spec.task_id
        if spec.config_path:
            proc_env["FULCRUM_CONFIG"] = spec.config_path

        full_prompt = spec.prompt
        if spec.include_charter and spec.system_prompt:
            full_prompt = f"[System Charter]\n{spec.system_prompt}\n\n[User Instruction]\n{spec.prompt}"

        cmd: List[str] = [binary, "-p", full_prompt, "--output-format", "stream-json"]
        if spec.model:
            cmd.extend(["-m", spec.model])
        if spec.use_resume and spec.session_id:
            cmd.extend(["--resume", spec.session_id])
        cmd.extend(self.permission_flags(perm_mode))
        if spec.extra_args:
            cmd.extend(spec.extra_args)

        return LaunchPlan(
            cmd=cmd,
            env=proc_env,
            cwd=spec.cwd or spec.work_dir,
            stdin_payload=None,
            stdin_mode="devnull",
            gateway_slot="",
            model=spec.model,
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
        if not stripped:
            return []

        if stripped.startswith("{"):
            try:
                ev = json.loads(stripped)
            except ValueError:
                ev = None
            if isinstance(ev, dict):
                return self._parse_json_event(ev, seat_id=seat_id, seat_name=seat_name, task_id=task_id)

        # Plain text fallback when CLI emits raw text instead of JSONL
        return [
            StreamEvent(
                seat_id=seat_id,
                seat_name=seat_name,
                task_id=task_id,
                kind="text",
                summary=stripped[:180],
                detail={"text": stripped, "plain_text": True},
            )
        ]

    def _parse_json_event(
        self,
        ev: Dict[str, Any],
        *,
        seat_id: str,
        seat_name: str,
        task_id: str,
    ) -> List[StreamEvent]:
        etype = str(ev.get("type") or "").strip().lower()
        events: List[StreamEvent] = []

        # Single-object non-streaming JSON response (`{"response": "...", "session_id": "..."}`)
        if not etype and ("response" in ev or "result" in ev):
            sid = str(ev.get("session_id") or "")
            if ev.get("error") or ev.get("is_error"):
                err_obj = ev.get("error")
                err_msg = err_obj.get("message") if isinstance(err_obj, dict) else err_obj
                msg = str(err_msg or ev.get("result") or "Gemini error")
                return [
                    StreamEvent(
                        seat_id=seat_id,
                        seat_name=seat_name,
                        task_id=task_id,
                        kind="error",
                        summary=msg[:180],
                        detail={"error": msg, "session_id": sid, "raw_event": ev},
                    )
                ]
            txt = str(ev.get("response") or ev.get("result") or "").strip()
            if txt:
                events.append(
                    StreamEvent(
                        seat_id=seat_id,
                        seat_name=seat_name,
                        task_id=task_id,
                        kind="text",
                        summary=txt[:180],
                        detail={"text": txt, "session_id": sid},
                    )
                )
            events.append(
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="done",
                    summary=txt[:180],
                    detail={"result": txt, "session_id": sid, "raw_event": ev},
                )
            )
            return events

        if etype == "init":
            sid = str(ev.get("session_id") or "")
            return [
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="system",
                    summary=f"gemini.init: {sid}" if sid else "gemini.init",
                    detail={"session_id": sid, "model": str(ev.get("model") or ""), "raw_event": ev},
                )
            ]

        if etype == "message":
            role = str(ev.get("role") or "assistant").lower()
            is_delta = bool(ev.get("delta", False))
            raw_content = str(ev.get("content") or ev.get("text") or "")
            content = raw_content if is_delta else raw_content.strip()
            if role == "assistant" and content:
                return [
                    StreamEvent(
                        seat_id=seat_id,
                        seat_name=seat_name,
                        task_id=task_id,
                        kind="text",
                        summary=content.strip()[:180],
                        detail={"text": content, "delta": is_delta},
                    )
                ]
            return []

        if etype == "tool_use":
            tname = str(ev.get("tool_name") or ev.get("name") or "tool")
            params = ev.get("parameters") if isinstance(ev.get("parameters"), dict) else ev.get("input") or {}
            if not isinstance(params, dict):
                params = {}
            cmd_str = str(params.get("command") or params.get("path") or params.get("file_path") or "")
            summary = f"{tname}: {' '.join(cmd_str.split())[:80]}" if cmd_str else f"Calling {tname}"
            return [
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="tool_use",
                    summary=summary,
                    detail={"tool": tname, "tool_use_id": str(ev.get("tool_id") or ""), "input": params, "command": cmd_str},
                )
            ]

        if etype == "tool_result":
            status = str(ev.get("status") or "success").lower()
            is_err = status not in ("success", "ok", "") or bool(ev.get("is_error"))
            return [
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="tool_result",
                    summary=str(ev.get("tool_id") or "tool_result")[:180],
                    detail={
                        "tool_use_id": str(ev.get("tool_id") or ""),
                        "success": not is_err,
                        "is_error": is_err,
                    },
                )
            ]

        if etype == "result":
            status = str(ev.get("status") or "success").lower()
            is_err = status not in ("success", "ok", "") or bool(ev.get("is_error")) or bool(ev.get("error"))
            err_obj = ev.get("error")
            err_msg = err_obj.get("message") if isinstance(err_obj, dict) else err_obj
            txt = str(ev.get("response") or ev.get("result") or err_msg or "").strip()
            res_usage = extract_usage_from_event(ev)
            return [
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="error" if is_err else "done",
                    summary=txt[:180],
                    detail={
                        "result": txt,
                        "is_error": is_err,
                        "session_id": str(ev.get("session_id") or ""),
                        **({"usage": res_usage.to_dict()} if res_usage else {}),
                        "raw_event": ev,
                    },
                )
            ]

        if etype == "error":
            err_obj = ev.get("error")
            err_msg = err_obj.get("message") if isinstance(err_obj, dict) else err_obj
            msg = str(ev.get("message") or err_msg or ev)[:400]
            return [
                StreamEvent(
                    seat_id=seat_id,
                    seat_name=seat_name,
                    task_id=task_id,
                    kind="error",
                    summary=msg[:180],
                    detail={"error": msg, "raw_event": ev},
                )
            ]

        return []

    def extract_result(self, events: Sequence[StreamEvent]) -> TurnOutcome:
        delta_chunks: List[str] = []
        full_texts: List[str] = []
        result_texts: List[str] = []
        failures: List[str] = []
        session_id = ""
        used_tool = False
        has_done = False
        plain_text_only = True

        for ev in events:
            detail = ev.detail or {}
            if detail.get("session_id"):
                session_id = str(detail["session_id"])
            if not detail.get("plain_text"):
                plain_text_only = False
            if ev.kind == "tool_use":
                used_tool = True
            elif ev.kind == "text":
                txt = str(detail.get("text") or ev.summary or "")
                if detail.get("delta"):
                    delta_chunks.append(txt)
                elif txt.strip():
                    full_texts.append(txt.strip())
            elif ev.kind == "done":
                has_done = True
                r_txt = str(detail.get("result") or "").strip()
                if r_txt:
                    result_texts.append(r_txt)
            elif ev.kind == "error":
                msg = str(detail.get("error") or detail.get("result") or ev.summary or "Gemini error").strip()
                if msg:
                    failures.append(msg)

        assembled = ""
        if result_texts:
            assembled = "\n\n".join(result_texts)
        elif delta_chunks:
            assembled = "".join(delta_chunks).strip()
        elif full_texts:
            assembled = "\n".join(full_texts) if plain_text_only else "\n\n".join(full_texts)

        turn_completed = has_done or (plain_text_only and bool(assembled))
        if not plain_text_only and not turn_completed and not failures:
            failures.append("Gemini stream ended before result event")
        is_error = bool(failures) or (not plain_text_only and not turn_completed)
        err_detail = "\n".join(failures) if is_error else ""
        final_text = assembled if not is_error else (assembled or err_detail)
        usage = extract_usage_from_events(events, fallback_text=final_text)
        return TurnOutcome(
            text=final_text,
            is_error=is_error,
            session_id=session_id,
            error_detail=err_detail,
            used_tool=used_tool,
            turn_completed=turn_completed,
            usage=usage.to_dict(),
        )

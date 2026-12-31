"""Worker Observer telemetry, stuck-detection health engine, and 0-Token /watch formatter."""

from __future__ import annotations

import os
import time
from typing import Any, Dict, List, Optional, Sequence

from fulcrum.core.guardrails import redact_secrets

QUIET_THRESHOLD_SEC = 45.0
STUCK_THRESHOLD_SEC = 180.0

RUNNING_STATUSES = frozenset({"starting", "running"})
ACTIVE_STATUSES = frozenset({"starting", "running", "warm_standby", "idle", "queued", "waiting_gate"})
RESUMABLE_IDLE_STATUSES = frozenset({"warm_standby", "idle", "done", "failed", "stopped", "interrupted", "timeout"})

HEALTH_ICONS: Dict[str, str] = {
    "active": "🟢",
    "quiet": "🟡",
    "waiting_permission": "🟠",
    "verifying": "🔵",
    "suspected_stuck": "🔴",
    "queued": "⏳",
    "idle": "⚪",
    "completed": "✅",
    "failed": "❌",
    "stopped": "⏹️",
    "released": "🗑️",
}


def format_duration(seconds: Optional[float]) -> str:
    """Formats elapsed/silent duration compactly for UI, CLI, and IM."""
    if seconds is None:
        return "-"
    sec = max(0, int(round(float(seconds))))
    if sec < 60:
        return f"{sec}s"
    mins, rem = divmod(sec, 60)
    if mins < 60:
        return f"{mins}m {rem:02d}s"
    hours, rem_m = divmod(mins, 60)
    return f"{hours}h {rem_m:02d}m"


def read_safe_stderr_tail(
    run_dir: str,
    *,
    secrets: Optional[Sequence[str]] = None,
    redact: bool = True,
    limit: int = 4000,
    filename: str = "stderr.log",
) -> str:
    """Safely reads the tail of a worker's `stderr.log`, scrubbing built-in and runtime secrets."""
    if not run_dir or not os.path.isdir(run_dir):
        return ""
    base = os.path.realpath(run_dir)
    path = os.path.join(base, filename)
    if os.path.islink(path) or not os.path.isfile(path):
        return ""
    real_path = os.path.realpath(path)
    try:
        if os.path.commonpath([base, real_path]) != base:
            return ""
    except ValueError:
        return ""
    try:
        with open(real_path, "rb") as fh:
            size = fh.seek(0, os.SEEK_END)
            fh.seek(max(0, size - max(256, int(limit))))
            text = fh.read(max(256, int(limit))).decode("utf-8", errors="replace").strip()
    except OSError:
        return ""
    if redact:
        text = redact_secrets(text, list(secrets or ()))
    return text


def compute_worker_health(
    *,
    status: str,
    started_at: float = 0.0,
    last_output_at: float = 0.0,
    now: Optional[float] = None,
    waiting_permission: bool = False,
    pending_permissions: int = 0,
    verifying: bool = False,
    child_pid: Optional[int] = None,
    child_alive: Optional[bool] = None,
    agent_id: str = "",
    supports_live_inject: bool = False,
    can_interrupt_resume: bool = False,
    can_followup: bool = False,
    is_planner: bool = False,
    current_tool: str = "",
    quiet_threshold_sec: float = QUIET_THRESHOLD_SEC,
    stuck_threshold_sec: float = STUCK_THRESHOLD_SEC,
) -> Dict[str, Any]:
    """Computes observer health state, liveness timings, and steering hints for a Worker instance."""
    now_ts = time.time() if now is None else float(now)
    st = str(status or "idle").strip().lower()
    is_running = st in RUNNING_STATUSES

    eff_start = float(started_at or 0.0)
    eff_last_out = float(last_output_at or eff_start or 0.0)
    elapsed_sec: Optional[float] = (
        round(max(0.0, now_ts - eff_start), 1) if (is_running and eff_start > 0) else None
    )
    silent_sec: Optional[float] = (
        round(max(0.0, now_ts - eff_last_out), 1) if (is_running and eff_last_out > 0) else None
    )

    is_waiting_perm = bool(waiting_permission) or int(pending_permissions or 0) > 0 or st == "waiting_gate"
    is_stuck = False

    if st == "released":
        health_state = "released"
        health_label = "已释放"
        health_reason = "实例已释放，仅保留历史记录。"
    elif st == "done":
        health_state = "completed"
        health_label = "已完成"
        health_reason = "当前轮次已完成，可直接追单指导续跑。"
    elif st in ("failed", "timeout"):
        health_state = "failed"
        health_label = "超时失败" if st == "timeout" else "执行失败"
        health_reason = "请查看 stderr 或事件流定位错误，可直接补充指导续跑。"
    elif st in ("stopped", "interrupted"):
        health_state = "stopped"
        health_label = "已中止"
        health_reason = "已停止当前轮次，保留上下文可随时指导续跑。"
    elif st == "queued":
        health_state = "queued"
        health_label = "排队等待"
        health_reason = "等待总并发或写配额空闲槽位。"
    elif st in ("idle", "warm_standby"):
        health_state = "idle"
        health_label = "热待命" if st == "warm_standby" else "空闲"
        health_reason = "会话已就绪，可直接输入新指导续跑。"
    elif is_waiting_perm:
        health_state = "waiting_permission"
        health_label = "等待授权"
        health_reason = "正在等待负责人审批工具权限或 L2 决策卡，计时器已暂停。"
    elif verifying:
        health_state = "verifying"
        health_label = "机器验收中"
        health_reason = "正在洁净环境执行 required_checks 验收命令。"
    elif child_pid and child_alive is False:
        health_state = "suspected_stuck"
        health_label = "子进程失联"
        health_reason = f"子进程 PID {child_pid} 已不在运行但任务未收口，建议打断改向或停止。"
        is_stuck = True
    elif silent_sec is not None and silent_sec >= float(stuck_threshold_sec):
        health_state = "suspected_stuck"
        health_label = "疑似卡住"
        tool_note = f"（最后动作：{current_tool[:60]}）" if current_tool else ""
        health_reason = (
            f"已连续 {format_duration(silent_sec)} 无新输出{tool_note}，请检查 stderr 或介入指导。"
        )
        is_stuck = True
    elif silent_sec is not None and silent_sec >= float(quiet_threshold_sec):
        health_state = "quiet"
        health_label = "长耗时 / 思考中"
        tool_note = f"（当前：{current_tool[:60]}）" if current_tool else ""
        health_reason = f"距上次输出 {format_duration(silent_sec)}{tool_note}，进程仍存活。"
    else:
        health_state = "active"
        health_label = "规划 / 汇总中" if is_planner else "活跃推进"
        health_reason = (
            f"正在执行：{current_tool[:80]}"
            if current_tool
            else ("Goal 编排器正在规划拆单或汇总交付结果。" if is_planner else "持续输出事件中。")
        )

    # Actionable steering hint tailored to agent capabilities and current state
    norm_agent = str(agent_id or "").strip().lower()
    if is_planner:
        steering_hint = "Goal 编排器正在拆解任务或汇总交付结果，完成后会自动回复至「助理对话」（可在「执行记录 → 补充要求」追加指令）。"
    elif st == "released":
        steering_hint = "实例已释放，无法继续指导；如需重启请重新派发任务。"
    elif is_running:
        if supports_live_inject:
            steering_hint = "支持 0-Token 实时热注入（不中断当前上下文）；若已跑偏或卡住，可点「打断并改向续跑」。"
        elif can_interrupt_resume:
            label = "Codex" if norm_agent == "codex" else (norm_agent or "当前引擎")
            steering_hint = (
                f"{label} 运行中不支持中途热注入，点击「打断并改向续跑」将优雅中止当前轮次并保留工作树与上下文继续。"
            )
        else:
            steering_hint = "当前引擎运行中暂不支持热注入，可停止后重新派发。"
    elif st == "queued":
        steering_hint = "任务尚在排队中，可等待启动后再实时指导或直接取消。"
    elif can_followup:
        steering_hint = "当前处于非运行态，直接输入指导将沿用同一会话与工作树继续下一轮。"
    else:
        steering_hint = "可直接查看历史执行流与结果。"

    return {
        "elapsed_sec": elapsed_sec,
        "silent_sec": silent_sec,
        "health_state": health_state,
        "health_icon": HEALTH_ICONS.get(health_state, "⚪"),
        "health_label": health_label,
        "health_reason": health_reason,
        "is_stuck": is_stuck,
        "steering_hint": steering_hint,
    }


def format_watch_markdown(kernel: Any, instance_id: str = "", *, event_limit: int = 12) -> str:
    """Formats a 0-Token observer snapshot for `/watch [instance_id]` in chat / IM / CLI."""
    target = str(instance_id or "").strip()
    if not target:
        items = kernel.list_instances(include_released=False, limit=30)
        active = [x for x in items if x.get("status") in ACTIVE_STATUSES]
        recent_done = [x for x in items if x.get("status") not in ACTIVE_STATUSES][:5]
        lines = [
            f"### 👁️ Worker 实时观测总览（活跃 {len(active)} / 历史近期 {len(recent_done)}）",
        ]
        if not active:
            lines.append("- 当前无运行中 Worker。")
        else:
            for inst in active:
                iid = inst.get("instance_id", "")
                icon = inst.get("health_icon") or HEALTH_ICONS.get(inst.get("health_state", ""), "⚪")
                hlabel = inst.get("health_label") or inst.get("status", "")
                mode_tag = "读" if inst.get("exec_mode") == "read" else "写"
                role_tag = f" · {inst['worker_role']}" if inst.get("worker_role") else ""
                timing: List[str] = []
                if inst.get("elapsed_sec") is not None:
                    timing.append(f"已跑 {format_duration(inst['elapsed_sec'])}")
                if inst.get("silent_sec") is not None:
                    timing.append(f"静默 {format_duration(inst['silent_sec'])}")
                if inst.get("tool_calls_count"):
                    timing.append(f"工具 {inst['tool_calls_count']} 步")
                t_str = f"（{' · '.join(timing)}）" if timing else ""
                step = inst.get("current_tool") or inst.get("last_step") or ""
                step_str = f"\n  └─ 当前：{step[:120]}" if step else ""
                stuck_note = (
                    f"\n  └─ ⚠️ {inst.get('health_reason')}"
                    if inst.get("health_state") in ("suspected_stuck", "waiting_permission")
                    else ""
                )
                lines.append(
                    f"- {icon} **`{iid}`** [{mode_tag} · {inst.get('agent_id', '?')}{role_tag}] "
                    f"**{inst.get('title') or inst.get('seat_name') or iid}** — {hlabel}{t_str}{step_str}{stuck_note}"
                )
        if recent_done:
            lines.append("\n**最近结束（可直接追单续跑）**")
            for inst in recent_done:
                iid = inst.get("instance_id", "")
                icon = inst.get("health_icon") or HEALTH_ICONS.get(inst.get("health_state", ""), "⚪")
                lines.append(
                    f"- {icon} `{iid}` [{inst.get('agent_id', '?')}] "
                    f"{inst.get('title') or iid} — {inst.get('health_label') or inst.get('status')}"
                )
        lines.append("\n💡 详情：`/watch <instance_id>` · 直接指导：`/steer <instance_id> <指令>` · 打断改向：`/steer <instance_id> --interrupt <指令>`")
        return "\n".join(lines)

    try:
        data = kernel.read_instance(target, since=0, include_stderr=True)
    except KeyError:
        return f"⚠️ 未找到 Worker 实例 `{target}`。发送 `/watch` 查看当前可用实例列表。"

    inst = data.get("instance") or {}
    iid = inst.get("instance_id") or target
    icon = inst.get("health_icon") or HEALTH_ICONS.get(inst.get("health_state", ""), "⚪")
    hlabel = inst.get("health_label") or data.get("status", "")
    lines = [
        f"### 👁️ Worker 观测 · `{iid}`",
        f"- **任务**：{inst.get('title') or inst.get('seat_name') or iid}",
        f"- **引擎与角色**：`{inst.get('agent_id', '?')}`"
        + (f" / `{inst['model']}`" if inst.get("model") else "")
        + (f" · 角色 `{inst['worker_role']}`" if inst.get("worker_role") else "")
        + f" · 模式 `{'read' if inst.get('exec_mode') == 'read' else 'write'}`",
        f"- **健康状态**：{icon} **{hlabel}** — {inst.get('health_reason') or ''}",
    ]
    timing: List[str] = []
    if inst.get("elapsed_sec") is not None:
        timing.append(f"已运行 {format_duration(inst['elapsed_sec'])}")
    if inst.get("silent_sec") is not None:
        timing.append(f"距上次输出 {format_duration(inst['silent_sec'])}")
    timing.append(f"工具调用 {int(inst.get('tool_calls_count') or 0)} 次")
    timing.append(f"轮次 {int(data.get('turn_count') or 0)}")
    if inst.get("child_pid"):
        alive_txt = "存活" if inst.get("child_alive") is not False else "已退出"
        timing.append(f"PID {inst['child_pid']} ({alive_txt})")
    lines.append(f"- **生命体征**：{' · '.join(timing)}")
    if inst.get("current_tool"):
        lines.append(f"- **当前工具**：`{inst['current_tool'][:160]}`")
    if inst.get("workspace"):
        lines.append(f"- **工作目录**：`{inst['workspace']}`")

    events = list(data.get("events") or [])
    tail_events = events[-max(1, int(event_limit)) :]
    if tail_events:
        lines.append(f"\n**最近执行轨迹（最后 {len(tail_events)} / 共 {len(events)} 条）**")
        kind_icons = {
            "tool_use": "🔧",
            "tool_result": "📤",
            "thinking": "💭",
            "text": "💬",
            "owner_guidance": "🎯",
            "error": "❌",
            "l3_blocked": "🛑",
            "done": "✅",
        }
        for ev in tail_events:
            k = str(ev.get("kind") or "info")
            ki = kind_icons.get(k, "•")
            ts = ev.get("timestamp")
            ts_str = time.strftime("%H:%M:%S", time.localtime(float(ts))) if ts else "--:--:--"
            summ = str(ev.get("summary") or "").replace("\n", " ")[:150]
            lines.append(f"- `{ts_str}` {ki} `[{k}]` {summ}")
    else:
        lines.append("\n- 尚无流式事件。")

    err_tail = str(data.get("stderr_tail") or "").strip()
    if err_tail:
        snippet = "\n".join(err_tail.splitlines()[-6:])[:500]
        lines.append(f"\n**stderr 尾部**\n```text\n{snippet}\n```")

    hint = inst.get("steering_hint") or ""
    if hint:
        lines.append(f"\n💡 {hint}")
    lines.append(f"🎯 指导命令：`/steer {iid} <你的指导>` 或 `/steer {iid} --interrupt <改向指导>`")
    return "\n".join(lines)

"""0-token slash command router and status markdown formatters for FulcrumKernel."""

from __future__ import annotations

from typing import Any, Dict, Optional

from fulcrum.config import AgentSeatConfig
from fulcrum.core.types import InboundMessage, OutboundMessage


def format_goals_markdown(kernel: Any, limit: int = 10) -> str:
    goals = kernel.store.list_goals(limit=limit)
    lines = ["**委托进度**"]
    if not goals:
        lines.append("\n还没有委托。直接告诉助理你想完成什么即可。")
        return "\n".join(lines)
    for g in goals:
        tasks = g.get("tasks") or []
        done_n = sum(1 for t in tasks if t.get("status") == "done")
        pending_req = next((d for d in g.get("decisions", []) if d.get("status") == "pending"), None)
        extra = f" · 已完成工单 `{done_n}/{len(tasks)}`" if tasks else ""
        if pending_req:
            extra += f" · 待答复 `{pending_req['id']}`"
        lines.append(f"- **`{g['id']}`** [`{g['status']}`]{extra}: {g['brief'][:100]}")
    return "\n".join(lines)


_INSTANCE_STATUS_LABELS = {
    "starting": "启动中",
    "running": "执行中",
    "warm_standby": "会话待命",
    "idle": "待命",
    "queued": "排队中",
    "done": "已完成",
    "failed": "失败",
    "stopped": "已停止",
    "interrupted": "已中断",
    "released": "已释放",
}


def format_agents_markdown(kernel: Any, *, probe: bool = False) -> str:
    agents = kernel.list_agents(probe=probe)
    lines = ["**已注册 Agent CLI**"]
    if not agents:
        lines.append("- （无已注册适配器）")
        return "\n".join(lines)
    for ag in agents:
        p = ag.get("probe")
        if not ag.get("enabled", True):
            st = "已禁用"
        elif p is not None:
            st = f"探活正常 ({p.get('latency_ms', 0)}ms)" if p.get("ok") else f"探活失败: {p.get('detail', '')}"
        elif ag.get("installed"):
            st = "已安装"
        else:
            st = "未检测到二进制"
        tags = []
        if ag.get("is_default"):
            tags.append("默认")
        if ag.get("default_model"):
            tags.append(f"model={ag['default_model']}")
        if ag.get("gateway_protocols"):
            tags.append("proto=" + ",".join(ag["gateway_protocols"]))
        extra = f" · {' / '.join(tags)}" if tags else ""
        lines.append(f"- **`{ag['id']}`** ({ag.get('display_name') or ag['id']}): {st}{extra}")
    return "\n".join(lines)


def format_fleet_markdown(kernel: Any) -> str:
    snap = kernel.fleet_snapshot()
    active_n = snap.get("active_worker_count", 0)
    max_n = snap.get("max_concurrent_workers", 1)
    queued_n = snap.get("queued_dispatches_count", 0)
    budget = f"`{active_n}/{max_n}`" + (f" · 排队 `{queued_n}`" if queued_n else "")
    lines = [
        f"**动态实例与 Agent CLI** (`{snap['node_name']}`)",
        f"- **并发预算**　{budget}",
        "",
        format_agents_markdown(kernel),
        "",
        "**当前活跃动态实例**",
    ]
    instances = snap.get("instances") or []
    active_instances = [
        inst for inst in instances
        if inst.get("status") in ("starting", "running", "warm_standby", "idle", "queued") or inst.get("keep_open")
    ]
    if not active_instances:
        lines.append("- 当前无活跃动态实例。")
    else:
        for inst in active_instances[:12]:
            st = inst.get("status", "idle")
            badge = _INSTANCE_STATUS_LABELS.get(st, st)
            model_part = f" · `{inst['model']}`" if inst.get("model") else ""
            ko_part = " · `keep_open`" if inst.get("keep_open") else ""
            step_part = f" — {inst['last_step']}" if inst.get("last_step") else ""
            lines.append(
                f"- **`{inst['instance_id']}`** [`{inst.get('agent_id', '')}`{model_part}] "
                f"`{st}` ({badge}){ko_part}{step_part}"
            )
    return "\n".join(lines)


def format_status_markdown(kernel: Any) -> str:
    snap = kernel.fleet_snapshot()
    gw = snap["gateway"]
    active_n = snap.get("active_worker_count", 0)
    max_n = snap.get("max_concurrent_workers", 1)
    queued_n = snap.get("queued_dispatches_count", 0)
    budget = f"`{active_n}/{max_n}`" + (f"（排队 {queued_n}）" if queued_n else "")
    lines = [
        f"⚡ **Fulcrum Multi-Agent OS** · 节点 `{snap['node_name']}`",
        f"- **渠道**　 `{', '.join(snap['adapters']) or 'none'}`",
        "- **网关**：" + " · ".join(f"{e} → {r['slot']} ({r['mode']})" for e, r in gw["routes"].items()),
        f"- **并发预算**　 {budget}",
        f"- **委托**　进行中 {snap['active_goals_count']} · 待答复 {snap['waiting_goals_count']}",
        f"- **待决事项**　 `{snap['pending_decisions_count']}`",
        "",
        format_fleet_markdown(kernel),
        "",
        "可用指令　`/goals` · `/goal <brief>` · `/todo` · `/approve <id>` · `/reject <id>` · `/status` · `/workers` · `/agents` · `/gateway` · `/stop` · `/new`",
    ]
    return "\n".join(lines)


def try_handle_slash_command(
    kernel: Any, msg: InboundMessage, seat: AgentSeatConfig, text: str
) -> Optional[Dict[str, Any]]:
    parts = text.split()
    cmd = parts[0].lower()
    rest = text[len(parts[0]):].strip()

    if cmd == "/status":
        reply = format_status_markdown(kernel)
    elif cmd in ("/workers", "/fleet", "/eng"):
        reply = format_fleet_markdown(kernel)
    elif cmd == "/agents":
        reply = format_agents_markdown(kernel, probe=(rest.lower() == "probe"))
    elif cmd == "/goals":
        reply = format_goals_markdown(kernel)
    elif cmd in ("/goal", "/delegate"):
        if not rest:
            reply = format_goals_markdown(kernel)
        else:
            brief, _, boundary = rest.partition("|")
            try:
                goal = kernel.goals.create(
                    brief.strip(),
                    boundary.strip(),
                    source=msg.source,
                    channel_id=msg.channel_id,
                )
            except Exception as exc:
                reply = f"⚠️ 创建委托失败 · {exc}"
            else:
                reply = (
                    f"**已接手委托** (`{goal['id']}`)\n"
                    f"- **目标**　 {goal['brief']}\n"
                    + (f"- **范围**　 {goal['boundary']}\n" if goal["boundary"] else "")
                    + "完成后我会在这里回复你。"
                )
    elif cmd in ("/todo", "/decisions"):
        reply = kernel.decisions.format_todo_markdown()
    elif cmd in ("/approve", "/resolve", "/reject"):
        sub_parts = rest.split(None, 1)
        if not sub_parts:
            reply = "⚠️ 用法　`/approve <待决编号> [说明]` 或 `/reject <待决编号> [原因]`"
        else:
            did = sub_parts[0].strip()
            note = sub_parts[1].strip() if len(sub_parts) > 1 else ""
            item = kernel.store.get_decision(did)
            if not item:
                reply = f"⚠️ 找不到待决事项 `{did}`"
            else:
                is_reject = cmd == "/reject"
                resolution = note or ("负责人已拒绝。" if is_reject else item.recommend)
                try:
                    resolved = kernel.resolve_decision(
                        did,
                        resolution=resolution,
                        status="rejected" if is_reject else "resolved",
                        actor=f"owner@{msg.source}",
                    )
                except Exception as exc:
                    reply = f"⚠️ 签批失败 `{did}`: {exc}"
                else:
                    kernel.goals.wake.set()
                    reply = (
                        f"{'已拒绝' if is_reject else '已批准'} **`{resolved.decision_id}`**: "
                        f"{resolved.resolution}"
                    )
    elif cmd == "/gateway":
        if len(parts) >= 2:
            try:
                kernel.gateway.set_mode(parts[1])
            except Exception as exc:
                reply = f"⚠️ 网关切换失败 · {exc}"
            else:
                reply = kernel.gateway.format_markdown(do_live_probe=True)
        else:
            reply = kernel.gateway.format_markdown(do_live_probe=True)
    elif cmd == "/stop":
        stopped = kernel.stop_seat(seat.id)
        reply = f"⏹️ 已停止 **{seat.name}** 当前的任务。" if stopped else f"🟢 **{seat.name}** 当前空闲。"
    elif cmd in ("/new", "/clear", "/reset"):
        kernel.reset_seat_session(seat.id, channel_id=msg.channel_id or f"seat:{seat.id}", source=msg.source)
        reply = f"🧹 **{seat.name}** 的下一条消息将开启新会话。"
    else:
        return None

    kernel._emit_outbound(
        OutboundMessage(
            target_adapter=msg.source,
            channel_id=msg.channel_id,
            seat_id=seat.id,
            seat_name=seat.name,
            text=reply,
            reply_to=msg.message_id,
            kind="status",
        )
    )
    return {"ok": True, "mode": "command", "command": cmd, "seat_id": seat.id}

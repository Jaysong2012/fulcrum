"""0-token slash command router and status markdown formatters for FulcrumKernel."""

from __future__ import annotations

import datetime
import re
from typing import Any, Dict, List, Optional

from fulcrum.config import AgentSeatConfig
from fulcrum.core.decision import parse_decision_options
from fulcrum.core.guardrails import normalize_session_scope
from fulcrum.core.observer import format_watch_markdown
from fulcrum.core.projects import format_projects_markdown
from fulcrum.core.types import InboundMessage, OutboundMessage

_SHORTHAND_DECISION_RE = re.compile(r"^\s*#(\d+)\s+(.+?)\s*$", re.DOTALL)
_REJECT_ACTION_RE = re.compile(r"^(?:拒绝|驳回|否决|reject|deny|no)(?:\s+(.*))?$", re.IGNORECASE | re.DOTALL)
_APPROVE_ACTION_RE = re.compile(r"^(?:批准|同意|通过|采纳|采用建议|approve|ok|yes)(?:\s+(.*))?$", re.IGNORECASE | re.DOTALL)
_READONLY_ALLOWED_COMMANDS = frozenset({
    "/agents",
    "/topics",
})
_OWNER_ONLY_QUERY_COMMANDS = frozenset({
    "/status",
    "/board",
    "/team",
    "/done",
    "/waves",
    "/events",
    "/workers",
    "/watch",
    "/projects",
    "/fleet",
    "/eng",
    "/goals",
    "/todo",
    "/decisions",
    "/items",
})
_MUTATING_SLASH_COMMANDS = frozenset({
    "/goal",
    "/delegate",
    "/inject",
    "/steer",
    "/approve",
    "/resolve",
    "/reject",
    "/gateway",
    "/stop",
    "/new",
    "/clear",
    "/reset",
})


def format_waves_markdown(kernel: Any, *, include_done: bool = False, limit: int = 20) -> str:
    waves = kernel.store.list_project_waves(include_done=include_done, limit=limit)
    lines = ["**多仓项目波次台账 (`/waves`)**"]
    if not waves:
        lines.append("\n（当前无活跃项目波次；可用 `fulcrum waves upsert` 记录跨仓推进波次）")
        return "\n".join(lines)
    for w in waves:
        repo_part = f" · `{w['repo']}`" if w.get("repo") else ""
        br_part = f" · `{w['branch']}`" if w.get("branch") else ""
        pr_part = f" · {w['pr_url']}" if w.get("pr_url") else ""
        lines.append(
            f"- **`{w['project_id']}/{w['wave_id']}`** [`{w['status']}`]{repo_part}{br_part} — {w.get('title') or '-'}{pr_part}"
        )
    return "\n".join(lines)


def format_events_markdown(kernel: Any, *, limit: int = 20) -> str:
    events = kernel.store.list_team_events(limit=limit)
    lines = ["**近期团队事件时间线 (`/events` · 7 天保留)**"]
    if not events:
        lines.append("\n（暂无团队事件记录）")
        return "\n".join(lines)
    for ev in events:
        ts_s = datetime.datetime.fromtimestamp(float(ev.get("ts") or 0)).strftime("%m-%d %H:%M")
        slot_part = f" [`{ev['slot']}`]" if ev.get("slot") else ""
        lines.append(f"- `{ts_s}`{slot_part} {ev.get('summary') or ''}")
    return "\n".join(lines)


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
            role_tags = []
            wrole = str(inst.get("worker_role") or "").strip().lower()
            wtier = str(inst.get("tier") or "").strip().upper()
            if wrole in ("review", "cr"):
                cr_r = int(inst.get("cr_round") or 1)
                cr_m = int(inst.get("max_cr_rounds") or 0)
                cr_sc = str(inst.get("cr_scope") or "").strip().lower()
                cr_str = f"CR {cr_r}/{cr_m}" if cr_m else f"CR {cr_r}"
                if cr_sc == "incremental":
                    cr_str += " inc"
                role_tags.append(f"{wtier} {cr_str}".strip())
                if inst.get("cr_verdict"):
                    role_tags.append(f"verdict={inst['cr_verdict']}")
            elif wrole == "architect":
                role_tags.append(f"architect/{wtier}" if wtier else "architect")
                if inst.get("architect_status"):
                    role_tags.append(f"status={inst['architect_status']}")
            elif wrole:
                role_tags.append(f"{wrole}/{wtier}" if wtier else wrole)
            elif wtier:
                role_tags.append(wtier)
            role_part = f" · `{' · '.join(role_tags)}`" if role_tags else ""
            ko_part = " · `keep_open`" if inst.get("keep_open") else ""
            step_part = f" — {inst['last_step']}" if inst.get("last_step") else ""
            lines.append(
                f"- **`{inst['instance_id']}`** [`{inst.get('agent_id', '')}`{model_part}] "
                f"`{st}` ({badge}){role_part}{ko_part}{step_part}"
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
        "可用指令　`/board` · `/team` · `/done` · `/projects` · `/watch [instance_id]` · `/steer <instance_id> [--interrupt] <指导>` · `/goals` · `/goal <brief>` · `/items` · `/topics` · `/todo` · `/approve <id>` · `/reject <id>` · `/inject <instance_id> <指令>` · `/status` · `/workers` · `/agents` · `/gateway` · `/stop` · `/new`",
    ]
    return "\n".join(lines)


def format_board_markdown(kernel: Any) -> str:
    """Layer 1 0-token single-screen real-time workbench态势板 (/board)."""
    snap = kernel.fleet_snapshot()
    adapters = snap.get("adapters") or []
    with kernel._dispatch_lock:
        queued_chats = sum(len(q) for q in kernel._pending_by_queue.values())
        active_chat_queues = len(kernel._active_by_queue)
    leaders = kernel.leader_pool.list_leaders(include_stopped=False)
    active_leaders = [l for l in leaders if l.active_turns > 0 or l.status == "running"]
    max_leaders = kernel.leader_pool.max_active_leaders

    active_total = snap.get("active_worker_count", 0)
    max_total = snap.get("max_concurrent_workers", 1)
    active_write = snap.get("active_write_worker_count", 0)
    max_write = snap.get("max_write_workers", max_total)
    active_read = snap.get("active_read_worker_count", 0)
    queued_dispatches = snap.get("queued_dispatches_count", 0)

    instances = snap.get("instances") or []
    running_workers = [
        inst for inst in instances
        if inst.get("status") in ("starting", "running", "queued", "waiting_gate")
    ]
    pending_decisions = kernel.store.list_decisions(status="pending", limit=8)
    pending_total = kernel.store.pending_decision_count()
    topics = kernel.store.list_topics(limit=10)
    active_topics = [t for t in topics if t.get("mode") != "settled"] or topics[:5]

    lines = [
        f"🧭 **Fulcrum 超级工作台态势板 (`/board`)** · `{snap['node_name']}`",
        "",
        "### Layer 1 · 通道与快速队列",
        f"- **已挂载通道** ({len(adapters)})：`{', '.join(adapters) or 'none'}`",
        f"- **会话排队**：活跃通道 `{active_chat_queues}` · 待处理入站 `{queued_chats}`",
        "",
        "### Layer 2 · Leader 编排池",
        f"- **并发占用**：`{len(active_leaders)}/{max_leaders}` 运行中 · 池内总计 `{len(leaders)}` 个分片",
    ]
    if not leaders:
        lines.append("- （当前无活跃或温待命 Leader 分片）")
    else:
        for ldr in leaders[:8]:
            res_tag = " · `常驻`" if ldr.is_resident else ""
            lines.append(
                f"  - **`{ldr.leader_key}`** [`{ldr.scope}`] `{ldr.status}`"
                f" · turns={ldr.active_turns} · ctx={ldr.ctx_tokens}{res_tag}"
            )

    lines.extend([
        "",
        "### Layer 3 · Worker 读写分级配额",
        f"- **总并发**：`{active_total}/{max_total}` · **写配额**：`{active_write}/{max_write}` · "
        f"**只读运行**：`{active_read}` · **排队中**：`{queued_dispatches}`",
    ])
    if not running_workers:
        lines.append("- （当前无在途或排队 Worker）")
    else:
        for inst in running_workers[:10]:
            mode_tag = "读" if inst.get("exec_mode") == "read" else "写"
            owner_lk = inst.get("caller_leader_key") or inst.get("leader_key") or "owner:main"
            lines.append(
                f"  - **`{inst['instance_id']}`** [`{mode_tag}`/`{inst.get('agent_id', '')}`] "
                f"`{inst.get('status', '')}` ← `{owner_lk}` · {inst.get('title') or inst.get('last_step', '')}"
            )

    lines.extend(["", f"### 待拍板 L2 队列 (`{pending_total}`)"])
    if not pending_decisions:
        lines.append("- Inbox Zero：当前无待拍板事项。")
    else:
        for item in pending_decisions:
            tag = f"#{item.short_no}" if item.short_no > 0 else item.decision_id
            lines.append(
                f"- **`{tag}`** [`{item.scope}`] {item.title[:80]} (`{item.decision_id}`)"
            )

    lines.extend(["", f"### 活跃 Topic ({len(active_topics)})"])
    if not active_topics:
        lines.append("- （当前无活跃议题）")
    else:
        for t in active_topics[:8]:
            holder = f" · holder=`{t['holder_instance_id']}`" if t.get("holder_instance_id") else ""
            lines.append(f"- **`{t['topic_key']}`** [`{t['mode']}`]{holder}")

    return "\n".join(lines)


def format_team_markdown(kernel: Any) -> str:
    """Layer 1 0-token unified Leader -> Worker ownership hierarchy tree (/team)."""
    leaders = kernel.leader_pool.list_leaders(include_stopped=False)
    leader_map: Dict[str, Any] = {l.leader_key: l for l in leaders}
    instances = kernel.list_instances(include_released=False, limit=60)
    visible_workers = [
        inst for inst in instances
        if inst.get("status") in ("starting", "running", "warm_standby", "idle", "queued", "waiting_gate")
        or inst.get("keep_open")
    ]

    workers_by_leader: Dict[str, List[Dict[str, Any]]] = {lk: [] for lk in leader_map}
    for inst in visible_workers:
        lk = str(inst.get("caller_leader_key") or inst.get("leader_key") or "owner:main").strip() or "owner:main"
        workers_by_leader.setdefault(lk, []).append(inst)

    if not workers_by_leader:
        workers_by_leader["owner:main"] = []

    ordered_keys = sorted(
        workers_by_leader.keys(),
        key=lambda k: (k != "owner:main", k not in leader_map, k),
    )

    lines = [
        f"🌳 **Leader → Worker 编排层级树 (`/team`)** · Leader `{len(leader_map)}/{kernel.leader_pool.max_active_leaders}` · Worker `{len(visible_workers)}`",
    ]
    for lk in ordered_keys:
        ldr = leader_map.get(lk)
        if ldr is not None:
            res_tag = " · 常驻" if ldr.is_resident else ""
            hdr = f"- **`{lk}`** ({ldr.label}) · `{ldr.status}` · `{ldr.scope}`{res_tag}"
        else:
            hdr = f"- **`{lk}`** · `standby`"
        lines.append(hdr)
        wlist = workers_by_leader.get(lk) or []
        if not wlist:
            lines.append("  └─ *(无在途 Worker)*")
            continue
        for idx, inst in enumerate(wlist):
            branch = "└─" if idx == len(wlist) - 1 else "├─"
            mode_tag = "读" if inst.get("exec_mode") == "read" else "写"
            st = inst.get("status", "idle")
            st_cn = _INSTANCE_STATUS_LABELS.get(st, st)
            title = inst.get("title") or inst.get("last_step") or inst.get("task_id", "")
            lines.append(
                f"  {branch} **`{inst['instance_id']}`** [`{mode_tag}` · `{inst.get('agent_id', '')}`] "
                f"`{st}` ({st_cn}) — {str(title)[:80]}"
            )
    return "\n".join(lines)


def format_done_markdown(kernel: Any) -> str:
    """Layer 1 0-token today's autonomous closure ledger (/done)."""
    now_dt = datetime.datetime.now()
    day_start = now_dt.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    summary = kernel.store.today_done_summary(day_start, limit=15)
    date_str = now_dt.strftime("%Y-%m-%d")

    lines = [
        f"🏆 **今日自主闭环战果台账 (`/done`)** · `{date_str}`",
        f"- **已完成委托 (Goal)**：`{summary['goals_total']}` · "
        f"**已完成 Worker**：`{summary['sessions_total']}` · "
        f"**L1 自治闭环**：`{summary['l1_total']}` · "
        f"**L2 已决项**：`{summary['l2_total']}`",
    ]

    if summary["goals"]:
        lines.append("\n**已完成委托**")
        for g in summary["goals"][:8]:
            lines.append(f"- `{g['id']}`：{str(g.get('brief') or '')[:90]}")

    if summary["sessions"]:
        lines.append("\n**已完成 Worker 任务**")
        for s in summary["sessions"][:8]:
            mode_tag = "读" if s.exec_mode == "read" else "写"
            owner_lk = s.caller_leader_key or s.leader_key or "owner:main"
            lines.append(f"- `{s.instance_id or s.task_id}` [`{mode_tag}` ← `{owner_lk}`]：{s.title[:80]}")

    if summary["l1_audits"]:
        lines.append("\n**L1 自治记录**")
        for a in summary["l1_audits"][:8]:
            lines.append(f"- `{a.audit_id}`：{a.title[:70]} — {a.action[:70]}")

    if summary["l2_decisions"]:
        lines.append("\n**L2 已决项**")
        for d in summary["l2_decisions"][:8]:
            tag = f"#{d.short_no}" if d.short_no > 0 else d.decision_id
            lines.append(f"- `{tag}` [`{d.status}`] {d.title[:70]} → {d.resolution[:70]}")

    if (
        summary["goals_total"] == 0
        and summary["sessions_total"] == 0
        and summary["l1_total"] == 0
        and summary["l2_total"] == 0
    ):
        lines.append("\n今日尚无已闭环战果记录。")

    return "\n".join(lines)


def _try_react(kernel: Any, msg: InboundMessage, emoji: str) -> None:
    adapter = kernel._adapters.get(msg.source)
    if adapter is None:
        return
    try:
        adapter.react_message(msg.channel_id, msg.message_id, emoji)
    except Exception:
        pass


def try_handle_shorthand_decision(
    kernel: Any, msg: InboundMessage, seat: AgentSeatConfig, text: str
) -> Optional[Dict[str, Any]]:
    """0-token `#N <choice_or_action>` fast-path sign-off for pending L2 decisions."""
    m = _SHORTHAND_DECISION_RE.match(text or "")
    if not m:
        return None
    eff_scope = (
        "external_readonly"
        if (not msg.is_owner or normalize_session_scope(getattr(msg, "session_scope", "owner")) == "external_readonly")
        else "owner"
    )
    if eff_scope == "external_readonly":
        reply = "⛔ 当前为 `external_readonly` 只读会话，无权直接签批 L2 决策，请交由负责人（owner）拍板。"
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
        return {"ok": False, "mode": "command", "command": "#decision", "error": "readonly_scope_forbidden"}
    short_no = int(m.group(1))
    action_str = m.group(2).strip()
    item = kernel.store.get_decision_by_short_no(short_no)
    if not item:
        reply = f"⚠️ 找不到编号 `#{short_no}` 的待决事项。"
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
        return {"ok": False, "mode": "command", "command": "#decision", "error": "decision_not_found", "short_no": short_no}

    if item.status != "pending":
        reply = f"ℹ️ 决策 `#{short_no}` (`{item.decision_id}`) 已处理（当前状态：`{item.status}`）。"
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
        return {"ok": False, "mode": "command", "command": "#decision", "error": "already_answered", "short_no": short_no}

    is_reject = False
    resolution = ""
    rm = _REJECT_ACTION_RE.match(action_str)
    if rm:
        is_reject = True
        resolution = (rm.group(1) or "").strip() or "负责人已拒绝。"
    elif action_str.isdigit():
        idx = int(action_str)
        options = parse_decision_options(item)
        if 1 <= idx <= len(options):
            resolution = options[idx - 1]
        else:
            reply = f"⚠️ 决策 `#{short_no}` 仅提供 {len(options)} 个选项（请输入 `#{short_no} 1`..`{len(options)}` 或直接写明决议）。"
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
            return {"ok": False, "mode": "command", "command": "#decision", "error": "invalid_choice", "short_no": short_no}
    else:
        am = _APPROVE_ACTION_RE.match(action_str)
        if am:
            resolution = (am.group(1) or "").strip() or item.recommend or "负责人已批准。"
        else:
            resolution = action_str

    try:
        resolved = kernel.resolve_decision(
            item.decision_id,
            resolution=resolution,
            status="rejected" if is_reject else "resolved",
            actor=f"owner@{msg.source}",
        )
    except Exception as exc:
        reply = f"⚠️ 签批 `#{short_no}` (`{item.decision_id}`) 失败：{exc}"
        ok = False
    else:
        kernel.goals.wake.set()
        _try_react(kernel, msg, "👎" if is_reject else "👍")
        reply = (
            f"{'已拒绝' if is_reject else '已批准'} **`#{short_no}`** (`{resolved.decision_id}`): "
            f"{resolved.resolution}"
        )
        ok = True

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
    return {
        "ok": ok,
        "mode": "command",
        "command": "#decision",
        "short_no": short_no,
        "decision_id": item.decision_id,
        "status": "rejected" if is_reject else "resolved",
    }


def try_handle_slash_command(
    kernel: Any, msg: InboundMessage, seat: AgentSeatConfig, text: str
) -> Optional[Dict[str, Any]]:
    parts = text.split()
    cmd = parts[0].lower()
    rest = text[len(parts[0]):].strip()
    eff_scope = (
        "external_readonly"
        if (not msg.is_owner or normalize_session_scope(getattr(msg, "session_scope", "owner")) == "external_readonly")
        else "owner"
    )
    if eff_scope == "external_readonly":
        if cmd in _MUTATING_SLASH_COMMANDS or cmd in _OWNER_ONLY_QUERY_COMMANDS:
            if cmd in _OWNER_ONLY_QUERY_COMMANDS:
                reply = f"⛔ 当前为 `external_readonly` 只读会话，无权访问负责人私有状态命令 `{cmd}`。"
            else:
                reply = f"⛔ 当前为 `external_readonly` 只读会话，无权执行 `{cmd}`（仅负责人可审批决策、变更配置或控制执行）。"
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
            return {"ok": False, "mode": "command", "command": cmd, "seat_id": seat.id, "error": "readonly_scope_forbidden"}
        if cmd not in _READONLY_ALLOWED_COMMANDS:
            return None

    if cmd == "/status":
        reply = format_status_markdown(kernel)
    elif cmd == "/board":
        reply = format_board_markdown(kernel)
    elif cmd == "/team":
        reply = format_team_markdown(kernel)
    elif cmd == "/done":
        reply = format_done_markdown(kernel)
    elif cmd == "/waves":
        reply = format_waves_markdown(kernel, include_done=(rest.lower() in ("all", "--all")))
    elif cmd == "/events":
        reply = format_events_markdown(kernel)
    elif cmd in ("/workers", "/fleet", "/eng"):
        reply = format_fleet_markdown(kernel)
    elif cmd == "/watch":
        reply = format_watch_markdown(kernel, rest)
    elif cmd == "/projects":
        reply = format_projects_markdown(getattr(kernel.config, "projects", {}) or {})
    elif cmd == "/agents":
        allow_probe = (rest.lower() == "probe") and (eff_scope == "owner")
        reply = format_agents_markdown(kernel, probe=allow_probe)
    elif cmd == "/topics":
        reply = kernel.topics.format_topics_markdown(session_scope=eff_scope)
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
    elif cmd == "/items":
        try:
            reply = kernel.items.format_markdown(status=rest or None)
        except Exception as exc:
            reply = f"⚠️ 查询事项失败：{exc}"
    elif cmd == "/inject":
        sub_parts = rest.split(None, 1)
        if len(sub_parts) < 2 or not sub_parts[1].strip():
            reply = "⚠️ 用法　`/inject <instance_id> <指令>`"
        else:
            target_iid, instruction = sub_parts[0].strip(), sub_parts[1].strip()
            inj = kernel.inject_worker_live(
                target_iid,
                instruction,
                sender=f"owner@{msg.source}",
                session_scope=eff_scope,
            )
            if inj.get("ok"):
                _try_react(kernel, msg, "⚡")
                reply = f"⚡ 已 0-Token 热注入到在途 Worker **`{inj['instance_id']}`**（方式：`{inj['method']}`）。"
            elif inj.get("error") == "live_inject_not_supported":
                reply = (
                    f"⚠️ `{target_iid}` 当前引擎运行中不支持中途热注入。"
                    f"可发送 `/steer {target_iid} --interrupt {instruction}` 优雅打断并保留工作树续跑。"
                )
            else:
                reply = f"⚠️ 热注入失败 `{target_iid}`：{inj.get('error', 'unknown')}"
    elif cmd == "/steer":
        sub_parts = rest.split(None, 1)
        if len(sub_parts) < 2 or not sub_parts[1].strip():
            reply = "⚠️ 用法　`/steer <instance_id> [--interrupt] <指导内容>`"
        else:
            target_iid = sub_parts[0].strip()
            body_text = sub_parts[1].strip()
            guide_mode = "auto"
            first_tok_parts = body_text.split(None, 1)
            if first_tok_parts and first_tok_parts[0] in ("--interrupt", "-i"):
                guide_mode = "interrupt_resume"
                body_text = first_tok_parts[1].strip() if len(first_tok_parts) > 1 else ""
            if not body_text:
                reply = "⚠️ 用法　`/steer <instance_id> [--interrupt] <指导内容>`"
            else:
                try:
                    res = kernel.guide_worker(
                        target_iid,
                        body_text,
                        mode=guide_mode,
                        sender=f"owner@{msg.source}",
                        session_scope=eff_scope,
                    )
                except (ValueError, PermissionError, KeyError) as exc:
                    res = {"ok": False, "error": str(exc)}
                if res.get("ok"):
                    _try_react(kernel, msg, "🎯")
                    m_txt = {
                        "live_inject": "0-Token 实时热注入",
                        "interrupt_resume": "已打断并带指导续跑",
                        "followup": "已原会话追单续跑",
                    }.get(str(res.get("mode") or ""), str(res.get("mode") or ""))
                    reply = f"🎯 已直接指导 Worker **`{res['instance_id']}`**（{m_txt}）。可用 `/watch {res['instance_id']}` 持续观测。"
                elif res.get("error") == "live_inject_not_supported":
                    reply = (
                        f"⚠️ `{target_iid}` 运行中不支持中途热注入（如 Codex）。"
                        f"如需立刻改向，请发送：`/steer {target_iid} --interrupt {body_text}`（保留工作树与上下文续跑）。"
                    )
                else:
                    reply = f"⚠️ 指导失败 `{target_iid}`：{res.get('message') or res.get('error', 'unknown')}"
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

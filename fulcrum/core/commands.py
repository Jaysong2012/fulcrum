"""0-token slash command router and status markdown formatters for FulcrumKernel."""

from __future__ import annotations

from typing import Any, Dict, Optional

from fulcrum.config import AgentSeatConfig
from fulcrum.core.types import InboundMessage, OutboundMessage


def format_goals_markdown(kernel: Any, limit: int = 10) -> str:
    goals = kernel.store.list_goals(limit=limit)
    lines = ["🎯 **Delegated Goals**"]
    if not goals:
        lines.append("\nNo goals delegated yet. Use `/goal <objective> | <scope>` or tell your assistant in chat.")
        return "\n".join(lines)
    for g in goals:
        tasks = g.get("tasks") or []
        done_n = sum(1 for t in tasks if t.get("status") == "done")
        pending_req = next((d for d in g.get("decisions", []) if d.get("status") == "pending"), None)
        extra = f" · tasks `{done_n}/{len(tasks)}`" if tasks else ""
        if pending_req:
            extra += f" · awaiting `{pending_req['id']}`"
        lines.append(f"- **`{g['id']}`** [`{g['status']}`]{extra}: {g['brief'][:100]}")
    return "\n".join(lines)


def format_fleet_markdown(kernel: Any) -> str:
    snap = kernel.fleet_snapshot()
    lines = [f"👷 **Fulcrum Fleet Status** (`{snap['node_name']}`)"]
    for s in snap["seats"]:
        st = s["state"]
        badge = "⏳ Running" if st == "running" else ("🔥 Warm Standby" if st == "warm_standby" else "🟢 Idle")
        lt = s.get("latest_task")
        extra = f" — `{lt['task_id']}` ({lt['turn_count']} turns): {lt['last_step']}" if lt else ""
        lines.append(f"- **{s['name']}** (`{s['id']}`): {badge}{extra}")
    return "\n".join(lines)


def format_status_markdown(kernel: Any) -> str:
    snap = kernel.fleet_snapshot()
    gw = snap["gateway"]
    lines = [
        f"⚡ **Fulcrum Multi-Agent OS** — Node `{snap['node_name']}`",
        f"- **Adapters**: `{', '.join(snap['adapters']) or 'none'}`",
        f"- **Active Gateway**: `{gw['active_slot']}` (mode=`{gw['mode']}`, switches=`{gw['switch_count']}`)",
        f"- **Delegated Goals**: `{snap['active_goals_count']}` active · `{snap['waiting_goals_count']}` waiting",
        f"- **Pending Decisions (L2)**: `{snap['pending_decisions_count']}`",
        "",
        format_fleet_markdown(kernel),
        "",
        "Commands: `/goals` · `/goal <brief>` · `/todo` · `/approve <id>` · `/reject <id>` · `/status` · `/workers` · `/gateway` · `/stop` · `/new`",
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
                reply = f"⚠️ Could not create goal: {exc}"
            else:
                reply = (
                    f"🎯 **Goal Delegated** (`{goal['id']}`)\n"
                    f"- **Objective**: {goal['brief']}\n"
                    + (f"- **Scope**: {goal['boundary']}\n" if goal["boundary"] else "")
                    + "The personal assistant will coordinate execution quietly and contact you only for decisions or authorization."
                )
    elif cmd in ("/todo", "/decisions"):
        reply = kernel.decisions.format_todo_markdown()
    elif cmd in ("/approve", "/resolve", "/reject"):
        sub_parts = rest.split(None, 1)
        if not sub_parts:
            reply = "⚠️ Usage: `/approve <decision_id> [resolution]` or `/reject <decision_id> [reason]`"
        else:
            did = sub_parts[0].strip()
            note = sub_parts[1].strip() if len(sub_parts) > 1 else ""
            item = kernel.store.get_decision(did)
            if not item:
                reply = f"⚠️ Decision not found: `{did}`"
            else:
                is_reject = cmd == "/reject"
                resolution = note or ("Rejected by owner." if is_reject else item.recommend)
                try:
                    resolved = kernel.resolve_decision(
                        did,
                        resolution=resolution,
                        status="rejected" if is_reject else "resolved",
                        actor=f"owner@{msg.source}",
                    )
                except Exception as exc:
                    reply = f"⚠️ Could not resolve `{did}`: {exc}"
                else:
                    kernel.goals.wake.set()
                    reply = (
                        f"{'🛑 Rejected' if is_reject else '✅ Signed off'} **`{resolved.decision_id}`**: "
                        f"{resolved.resolution}"
                    )
    elif cmd == "/gateway":
        if len(parts) >= 2:
            try:
                kernel.gateway.set_mode(parts[1])
            except Exception as exc:
                reply = f"⚠️ Gateway switch failed: {exc}"
            else:
                reply = kernel.gateway.format_markdown(do_live_probe=True)
        else:
            reply = kernel.gateway.format_markdown(do_live_probe=True)
    elif cmd == "/stop":
        stopped = kernel.stop_seat(seat.id)
        reply = f"⏹️ Stopped active task on **{seat.name}**." if stopped else f"🟢 **{seat.name}** is already idle."
    elif cmd in ("/new", "/clear", "/reset"):
        kernel.reset_seat_session(seat.id, channel_id=msg.channel_id)
        reply = f"🧹 Started a clean fresh session for **{seat.name}**."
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

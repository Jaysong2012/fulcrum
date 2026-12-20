"""Unified command-line interface for Fulcrum Multi-Agent OS."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import json
import os
import shutil
import signal
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

from fulcrum import __version__
from fulcrum.service_account import enter_service_account
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.adapters.feishu import FeishuAdapter
from fulcrum.adapters.wechat import WeChatAdapter
from fulcrum.config import FulcrumConfig, init_config_file, load_config, local_web_host, resolve_config_path, run_preflight_checks, write_json_secure
from fulcrum.core.decision import DecisionCenter
from fulcrum.core.event_bus import EventBus
from fulcrum.core.gateway import GatewayManager, NoRedirect
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.plugin_loader import instantiate_plugins
from fulcrum.core.store import StateStore
from fulcrum.core.types import OutboundMessage


def _api_request(cfg: FulcrumConfig, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    """Attempts to call a running local Fulcrum daemon over HTTP; returns None if server is offline."""
    web = cfg.web_adapter
    if not web.get("enabled", True):
        return None
    host = local_web_host(web.get("host") or "127.0.0.1")
    if ":" in host:
        host = f"[{host}]"
    port = int(web.get("port") or 7788)
    url = f"http://{host}:{port}{path}"
    headers = {"Content-Type": "application/json"}
    tok = str(web.get("auth_token") or "").strip()
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    raw = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=raw, headers=headers, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    try:
        with opener.open(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as he:
        err_body = he.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Fulcrum API {method} {path} returned HTTP {he.code}: {err_body}") from he
    except Exception:
        return None


def cmd_init(args: argparse.Namespace) -> int:
    path = init_config_file(args.config, force=args.force, with_token=args.with_token)
    print(f"Fulcrum config initialized at: {path} (mode 0600)")
    cfg = load_config(path)
    if cfg.native_providers:
        print("已验证本机 CLI：" + "、".join(cfg.native_providers) + "。运行 `python3 -m fulcrum serve` 即可对话。")
    else:
        print("运行 `python3 -m fulcrum serve`，在 Web 中查看模型连接。")
    return 0


def cmd_serve(args: argparse.Namespace) -> int:
    target_cfg = resolve_config_path(args.config)
    if args.host is not None:
        try:
            args.host = local_web_host(args.host)
        except ValueError as exc:
            print(exc, file=sys.stderr)
            return 1
    if not os.path.exists(target_cfg):
        print("正在检测本机已安装的 Claude Code 和 Codex，验证默认模型连接…", flush=True)
        init_config_file(target_cfg, force=False, with_token=False)
        print(f"Initialized local config at {target_cfg} (mode 0600)")

    stop_ev = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop_ev.set())
    signal.signal(signal.SIGTERM, lambda *_: stop_ev.set())
    previous = None
    overrides = {k: v for k, v in {"host": args.host, "port": args.port}.items() if v}
    previous_overrides = overrides
    notice = ""
    origin = None
    while not stop_ev.is_set():
        kernel = None
        web_adapter = None
        try:
            cfg = load_config(target_cfg)
            cfg.web_adapter.update(overrides)
            kernel = FulcrumKernel(cfg)
            if cfg.web_adapter.get("enabled", True):
                web_adapter = WebCockpitAdapter(kernel, cfg.web_adapter)
                kernel.register_adapter(web_adapter)
            for plugin in instantiate_plugins(kernel, cfg.plugins):
                kernel.register_adapter(plugin)
            for channel in (WeChatAdapter, FeishuAdapter):
                if channel.name not in kernel._adapters:
                    kernel.register_adapter(channel(kernel))
            kernel.start()
        except Exception as exc:
            if kernel:
                kernel.stop()
            if previous is None:
                print(f"Cannot start Fulcrum: {exc}", file=sys.stderr)
                return 1
            write_json_secure(target_cfg, previous)
            previous = None
            overrides = previous_overrides
            notice = f"新设置启动失败，已恢复上一次配置（{type(exc).__name__}）。"
            continue
        try:
            if notice:
                kernel.decisions.log_l1(title="内核配置加载结果", action=notice, reason="服务启动检查")
                if origin:
                    kernel._emit_outbound(OutboundMessage(target_adapter=origin.source_adapter,
                        channel_id=origin.channel_id, seat_id=origin.seat_id, seat_name=origin.seat_name, text=notice))
            _print_startup(kernel, web_adapter)
            while not stop_ev.wait(0.5):
                with kernel._dispatch_lock:
                    if kernel.reload_requested.is_set():
                        previous, origin = kernel.reload_previous, kernel.reload_origin
                        previous_overrides = overrides
                        overrides = {k: v for k, v in overrides.items() if f"adapters.web.{k}" not in kernel.reload_fields}
                        notice = "内核已使用新配置重新启动。"
                        break
        finally:
            kernel.stop()
    return 0


def _print_startup(kernel, web_adapter):
    cfg = kernel.config
    pf = kernel.preflight()
    print(f"⚡ Fulcrum v{__version__} started (node={cfg.node_name})")
    print(f"   Config    : {cfg.config_path} (mode 0600)")
    print(f"   Workspace : {cfg.workspace_root}")
    print(f"   Fleet     : Chief={cfg.chief.name} + {len(cfg.workers)} worker(s) ({', '.join(w.id for w in cfg.workers) or 'Solo Mode'})")
    print(f"   Runtime   : {cfg.runtime.get('provider', 'claude-code')}")
    print(f"   Readiness : {'🟢 READY' if pf['ready'] else '🟠 SETUP REQUIRED -> open Web UI to finish configuration'}")
    if web_adapter:
        url = f"http://{web_adapter.url_host}:{web_adapter.bound_port}"
        print(f"   Web UI    : {url}")
        if web_adapter.auth_token:
            print(f"   Auth Token: configured in {cfg.config_path}")
    print("Press Ctrl+C to stop.")



def cmd_status(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    live = _api_request(cfg, "GET", "/api/overview")
    if live:
        if args.json:
            print(json.dumps(live["fleet"], ensure_ascii=False, indent=2))
            return 0
        fleet = live["fleet"]
        gw = fleet["gateway"]
        print(f"⚡ Fulcrum Node `{fleet['node_name']}` (LIVE)")
        for engine, route in gw.get("routes", {}).items():
            print(f"   {engine}: {route['slot']} ({route['mode']})")
        print(
            f"   Goals    : {fleet.get('active_goals_count', 0)} active, "
            f"{fleet.get('waiting_goals_count', 0)} waiting"
        )
        print(f"   Pending  : {fleet['pending_decisions_count']} L2 decision(s)")
        for s in fleet["seats"]:
            lt = s.get("latest_task")
            tail = f" — {lt['task_id']} ({lt['last_step']})" if lt else ""
            print(f"   [{s['id']}] {s['name']}: {s['state']}{tail}")
        return 0

    store = StateStore(cfg.db_path)
    gw = GatewayManager(cfg).status_dict(do_live_probe=False)
    pending = store.pending_decision_count()
    counts = store.goal_counts()
    active_g = sum(counts.get(status, 0) for status in ("queued", "running", "working"))
    waiting_g = counts.get("waiting", 0)
    print(f"Fulcrum Node `{cfg.node_name}` (daemon offline)")
    print(f"   DB       : {cfg.db_path}")
    for engine, route in gw.get("routes", {}).items():
        print(f"   {engine}: {route['slot']} ({route['mode']})")
    print(f"   Goals    : {active_g} active, {waiting_g} waiting ({sum(counts.values())} total)")
    print(f"   Pending  : {pending} L2 decision(s)")
    store.close()
    return 0


def cmd_todo(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    store = StateStore(cfg.db_path)
    dc = DecisionCenter(store, EventBus())
    print(dc.format_todo_markdown())
    store.close()
    return 0


def cmd_dispatch(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    prompt = args.prompt
    if args.prompt_file:
        with open(args.prompt_file, "r", encoding="utf-8") as fh:
            prompt = fh.read()
    if not prompt:
        print("Either --prompt or --prompt-file is required.", file=sys.stderr)
        return 1
    payload = {
        "worker": args.worker,
        "title": args.title,
        "prompt": prompt,
        "task_id": args.task_id,
        "repo": args.repo,
        "branch": args.branch,
        "callback_chief": not args.no_callback,
    }
    res = _api_request(cfg, "POST", "/api/dispatch", payload)
    if res is None:
        print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
        return 1
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if res.get("ok") else 1


@contextmanager
def _offline_worktree_kernel(cfg):
    with open(os.path.join(cfg.data_dir, "kernel.lock"), "a") as owner:
        try:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("内核正在运行，但 Web API 不可用。请恢复连接后重试。") from None
        kernel = FulcrumKernel(cfg)
        try:
            yield kernel
        finally:
            kernel.store.close()


def cmd_worktree(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    tid = urllib.parse.quote(args.task_id, safe="")
    try:
        result = _api_request(cfg, "POST", f"/api/worktrees/{tid}", {"repo": args.repo, "branch": args.branch})
        if result is None:
            with _offline_worktree_kernel(cfg) as kernel:
                result = {"ok": True, **kernel.attach_worktree(args.task_id, args.repo, args.branch)}
    except (OSError, RuntimeError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False))
    return 0


def cmd_worktree_clean(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    tid = urllib.parse.quote(args.task_id, safe="")
    q = "?force=1" if args.force else ""
    try:
        if _api_request(cfg, "DELETE", f"/api/worktrees/{tid}{q}") is None:
            with _offline_worktree_kernel(cfg) as kernel:
                kernel.cleanup_worktree(args.task_id, force=args.force)
    except (OSError, RuntimeError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1
    print(json.dumps({"ok": True, "cleaned_task_id": args.task_id}, ensure_ascii=False))
    return 0


def cmd_decision(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    if args.dec_cmd == "log-l1":
        payload = {
            "title": args.title,
            "action": args.action,
            "reason": args.reason,
            "seat_id": args.seat_id,
            "decision_id": args.decision_id,
        }
        res = _api_request(cfg, "POST", "/api/audits", payload)
        if res is None:
            store = StateStore(cfg.db_path)
            entry = DecisionCenter(store, EventBus()).log_l1(**payload)
            store.close()
            res = {"ok": True, "audit": entry.to_dict()}
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    if args.dec_cmd == "ask-l2":
        payload = {
            "decision_id": args.decision_id,
            "title": args.title,
            "question": args.question,
            "recommend": args.recommend,
            "alternatives": args.alternatives,
            "context": args.context,
            "source_seat": args.seat_id,
            "source_task_id": os.getenv("FULCRUM_TASK_ID", ""),
        }
        res = _api_request(cfg, "POST", "/api/decisions", payload)
        if res is None:
            store = StateStore(cfg.db_path)
            item = DecisionCenter(store, EventBus()).ask_l2(**payload)
            store.close()
            res = {"ok": True, "decision": item.to_dict()}
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    if args.dec_cmd == "resolve-l2":
        if os.getenv("FULCRUM_TASK_ID"):
            print("需要用户通过待决卡片签批。", file=sys.stderr)
            return 1
        payload = {"resolution": args.resolution, "status": args.status}
        res = _api_request(cfg, "POST", f"/api/decisions/{args.decision_id}/resolve", payload)
        if res is None:
            store = StateStore(cfg.db_path)
            item = DecisionCenter(store, EventBus()).resolve_l2(
                args.decision_id, resolution=args.resolution, status=args.status
            )
            store.close()
            res = {"ok": True, "decision": item.to_dict()}
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    return 1


def cmd_goal(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    if args.goal_cmd == "list":
        live = _api_request(cfg, "GET", "/api/goals")
        if live is not None:
            goals = live.get("goals") or []
            while live.get("has_more"):
                live = _api_request(cfg, "GET", f"/api/goals?offset={len(goals)}")
                if live is None:
                    raise RuntimeError("Kernel disconnected while listing goals")
                goals.extend(live["goals"])
        else:
            store = StateStore(cfg.db_path)
            goals = store.list_goals()
            store.close()
        if args.json:
            print(json.dumps({"goals": goals}, ensure_ascii=False, indent=2))
            return 0
        if not goals:
            print("No delegated goals found.")
            return 0
        for g in goals:
            tasks = g.get("tasks") or []
            done_n = sum(1 for t in tasks if t.get("status") == "done")
            print(f"[{g['id']}] ({g['status']}) tasks={done_n}/{len(tasks)} — {g['brief'][:100]}")
        return 0

    if args.goal_cmd == "show":
        live = _api_request(cfg, "GET", f"/api/goals/{args.goal_id}")
        if live is not None:
            goal = live["goal"]
        else:
            store = StateStore(cfg.db_path)
            try:
                goal = store.get_goal(args.goal_id)
            finally:
                store.close()
        print(json.dumps(goal, ensure_ascii=False, indent=2))
        return 0

    if args.goal_cmd == "create":
        res = _api_request(
            cfg,
            "POST",
            "/api/goals",
            {"brief": args.brief, "boundary": args.boundary, "request_id": args.request_id, "required_checks": args.require_check},
        )
        if res is None:
            print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
            return 1
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    if args.goal_cmd == "note":
        res = _api_request(
            cfg,
            "POST",
            f"/api/goals/{args.goal_id}/notes",
            {"text": args.text, "request_id": args.request_id},
        )
        if res is None:
            print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
            return 1
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    if args.goal_cmd in ("pause", "resume"):
        res = _api_request(cfg, "POST", f"/api/goals/{args.goal_id}/{args.goal_cmd}", {})
        if res is None:
            print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
            return 1
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    return 1


def cmd_gateway(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    gw = GatewayManager(cfg)
    if args.mode:
        live = _api_request(cfg, "POST", "/api/gateway/mode", {"mode": args.mode})
        if live is None:
            gw.set_mode(args.mode)
    print(gw.format_markdown(do_live_probe=not args.no_probe))
    return 0


def cmd_setup(args: argparse.Namespace) -> int:
    """Runs the interactive bootstrapper script to install Claude Code / Codex CLI and write ~/.fulcrum/config.json."""
    import subprocess

    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bootstrap.sh")
    if not os.path.isfile(script):
        print(f"Bootstrap script not found at {script}", file=sys.stderr)
        return 1
    cmd = ["bash", script]
    if args.config:
        cmd.extend(["--config", args.config])
    if args.runtime:
        cmd.extend(["--runtime", args.runtime])
    if args.workers is not None:
        cmd.extend(["--workers", str(args.workers)])
    if args.workspace:
        cmd.extend(["--workspace", args.workspace])
    if args.skip_install:
        cmd.append("--skip-install")
    if args.non_interactive:
        cmd.append("--non-interactive")
    return subprocess.call(cmd, env={**os.environ, "FULCRUM_BOOTSTRAP_PYTHON": sys.executable})


def cmd_doctor(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    pf = run_preflight_checks(cfg)
    print(f"Fulcrum Doctor (v{__version__}) — {'READY' if pf['ready'] else 'SETUP REQUIRED'}")
    print(f"  Config    : {cfg.config_path} ({'exists' if os.path.exists(cfg.config_path) else 'not yet saved'})")
    for chk in pf["checks"]:
        icon = "🟢" if chk["ok"] else ("🔴" if chk["required"] else "🟡")
        print(f"  {icon} {chk['title']}: {chk['detail']}")
        if not chk["ok"]:
            print(f"     -> {chk['fix_hint']}")
    return 0 if pf["ready"] else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="fulcrum", description="Fulcrum — Pluggable Multi-Agent OS Kernel & Web Cockpit")
    p.add_argument("--config", default=None, help="Path to config.json (default: ./config.json or ~/.fulcrum/config.json)")
    p.add_argument("--version", action="version", version=f"fulcrum {__version__}")

    sub = p.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init", help="Generate a secure 0600 starter config.json")
    p_init.add_argument("--force", action="store_true", help="Overwrite existing config file")
    p_init.add_argument("--with-token", action="store_true", help="Pre-generate a random Web Cockpit Bearer auth_token")
    p_init.set_defaults(func=cmd_init)

    p_srv = sub.add_parser("serve", help="Start Fulcrum Kernel, Web Cockpit, and configured ChannelAdapters")
    p_srv.add_argument("--host", default=None, help="Local Web listener (localhost or a loopback IP only)")
    p_srv.add_argument("--port", type=int, default=None)
    p_srv.set_defaults(func=cmd_serve)

    p_st = sub.add_parser("status", help="Show live fleet, gateway, and pending decision status")
    p_st.add_argument("--json", action="store_true")
    p_st.set_defaults(func=cmd_status)

    p_td = sub.add_parser("todo", help="List all pending L2 decisions (Inbox Zero)")
    p_td.set_defaults(func=cmd_todo)

    p_goal = sub.add_parser("goal", help="Create, inspect, update, pause, or resume delegated goals")
    gsub = p_goal.add_subparsers(dest="goal_cmd", required=True)

    p_glist = gsub.add_parser("list", help="List delegated goals")
    p_glist.add_argument("--json", action="store_true")
    p_glist.set_defaults(func=cmd_goal)

    p_gshow = gsub.add_parser("show", help="Show full detail for a goal")
    p_gshow.add_argument("goal_id")
    p_gshow.set_defaults(func=cmd_goal)

    p_gcreate = gsub.add_parser("create", help="Delegate a new goal to the personal assistant")
    p_gcreate.add_argument("--brief", required=True)
    p_gcreate.add_argument("--boundary", default="")
    p_gcreate.add_argument("--require-check", action="append", help="Require a successful observed command (repeatable)")
    p_gcreate.add_argument("--request-id", default="")
    p_gcreate.set_defaults(func=cmd_goal)

    p_gnote = gsub.add_parser("note", help="Append owner instructions to a goal")
    p_gnote.add_argument("goal_id")
    p_gnote.add_argument("--text", required=True)
    p_gnote.add_argument("--request-id", default="")
    p_gnote.set_defaults(func=cmd_goal)

    p_gpause = gsub.add_parser("pause", help="Pause an executing goal")
    p_gpause.add_argument("goal_id")
    p_gpause.set_defaults(func=cmd_goal)

    p_gresume = gsub.add_parser("resume", help="Resume an interrupted or failed goal")
    p_gresume.add_argument("goal_id")
    p_gresume.set_defaults(func=cmd_goal)

    p_dp = sub.add_parser("dispatch", help="Dispatch a work order to an idle worker")
    p_dp.add_argument("--worker", default="auto", help="auto | A | B | C")
    p_dp.add_argument("--task-id", default="")
    p_dp.add_argument("--title", required=True)
    p_dp.add_argument("--repo", default="")
    p_dp.add_argument("--branch", default="")
    p_dp.add_argument("--prompt", default="")
    p_dp.add_argument("--prompt-file", default="")
    p_dp.add_argument("--no-callback", action="store_true")
    p_dp.set_defaults(func=cmd_dispatch)

    p_wt = sub.add_parser("worktree", help="Attach an isolated git worktree to an existing task session")
    p_wt.add_argument("--task-id", required=True)
    p_wt.add_argument("--repo", required=True)
    p_wt.add_argument("--branch", default="")
    p_wt.set_defaults(func=cmd_worktree)

    p_wtc = sub.add_parser("worktree-clean", help="Clean up isolated git worktrees for a completed task")
    p_wtc.add_argument("--task-id", required=True)
    p_wtc.add_argument("--force", action="store_true")
    p_wtc.set_defaults(func=cmd_worktree_clean)

    p_dec = sub.add_parser("decision", help="L1/L2 decision governance operations")
    dsub = p_dec.add_subparsers(dest="dec_cmd", required=True)

    p_l1 = dsub.add_parser("log-l1", help="Log an autonomous L1 decision trace")
    p_l1.add_argument("--title", required=True)
    p_l1.add_argument("--action", required=True)
    p_l1.add_argument("--reason", required=True)
    p_l1.add_argument("--seat-id", default="chief")
    p_l1.add_argument("--decision-id", default="")
    p_l1.set_defaults(func=cmd_decision)

    p_l2 = dsub.add_parser("ask-l2", help="Escalate an L2 decision card for owner sign-off")
    p_l2.add_argument("--decision-id", default="")
    p_l2.add_argument("--title", required=True)
    p_l2.add_argument("--question", required=True)
    p_l2.add_argument("--recommend", required=True)
    p_l2.add_argument("--alternatives", default="")
    p_l2.add_argument("--context", default="")
    p_l2.add_argument("--seat-id", default="chief")
    p_l2.set_defaults(func=cmd_decision)

    p_res = dsub.add_parser("resolve-l2", help="Resolve an L2 decision card")
    p_res.add_argument("--decision-id", required=True)
    p_res.add_argument("--resolution", required=True)
    p_res.add_argument("--status", default="resolved", choices=["resolved", "rejected"])
    p_res.set_defaults(func=cmd_decision)

    p_gw = sub.add_parser("gateway", help="Inspect or switch ordered LLM gateway pool")
    p_gw.add_argument("mode", nargs="?", default=None, help="auto | <gateway_id>")
    p_gw.add_argument("--no-probe", action="store_true")
    p_gw.set_defaults(func=cmd_gateway)

    p_doc = sub.add_parser("doctor", help="Check local environment readiness")
    p_doc.set_defaults(func=cmd_doctor)

    p_setup = sub.add_parser("setup", help="Interactive bootstrap wizard (install Claude Code/Codex, workers 0-8, gateways)")
    p_setup.add_argument("--runtime", choices=["claude", "codex", "both", "skip"], default=None)
    p_setup.add_argument("--workers", type=int, default=None, help="0 (Solo Chief) to 8 workers")
    p_setup.add_argument("--workspace", default=None)
    p_setup.add_argument("--skip-install", action="store_true")
    p_setup.add_argument("--non-interactive", action="store_true")
    p_setup.set_defaults(func=cmd_setup)

    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        enter_service_account(args.config, initialize=args.func in (cmd_init, cmd_setup, cmd_serve))
        return int(args.func(args))
    except (OSError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1

"""Unified command-line interface for Fulcrum Multi-Agent OS."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import sys
import threading
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional

from fulcrum import __version__
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import FulcrumConfig, init_config_file, load_config
from fulcrum.core.decision import DecisionCenter
from fulcrum.core.event_bus import EventBus
from fulcrum.core.gateway import GatewayManager
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.plugin_loader import instantiate_plugins
from fulcrum.core.store import StateStore
from fulcrum.core.worktree import WorktreeManager


def _api_request(cfg: FulcrumConfig, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    """Attempts to call a running local Fulcrum daemon over HTTP; returns None if server is offline."""
    web = cfg.web_adapter
    if not web.get("enabled", True):
        return None
    host = str(web.get("host") or "127.0.0.1")
    port = int(web.get("port") or 7788)
    url = f"http://{host}:{port}{path}"
    headers = {"Content-Type": "application/json"}
    tok = str(web.get("auth_token") or "").strip()
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    raw = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=raw, headers=headers, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as he:
        err_body = he.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Fulcrum API {method} {path} returned HTTP {he.code}: {err_body}") from he
    except Exception:
        return None


def cmd_init(args: argparse.Namespace) -> int:
    path = init_config_file(args.config, force=args.force)
    print(f"Fulcrum config initialized at: {path} (mode 0600)")
    print("Next steps:")
    print(f"  1. Edit {path} to set your workspace_root and gateways.primary.api_key")
    print("  2. Run: python3 -m fulcrum serve")
    return 0


def cmd_serve(args: argparse.Namespace) -> int:
    if not os.path.exists(args.config) if args.config else False:
        print(f"Config not found: {args.config}. Run `fulcrum init` first.", file=sys.stderr)
        return 1

    cfg = load_config(args.config)
    if args.host:
        cfg.web_adapter["host"] = args.host
    if args.port:
        cfg.web_adapter["port"] = args.port

    kernel = FulcrumKernel(cfg)

    web_adapter: Optional[WebCockpitAdapter] = None
    if cfg.web_adapter.get("enabled", True):
        web_adapter = WebCockpitAdapter(kernel, cfg.web_adapter)
        kernel.register_adapter(web_adapter)

    for plugin in instantiate_plugins(kernel, cfg.plugins):
        kernel.register_adapter(plugin)

    stop_ev = threading.Event()

    def _on_sig(_sig: int, _frame: Any) -> None:
        stop_ev.set()

    signal.signal(signal.SIGINT, _on_sig)
    signal.signal(signal.SIGTERM, _on_sig)

    kernel.start()
    print(f"⚡ Fulcrum v{__version__} started (node={cfg.node_name})")
    print(f"   Workspace : {cfg.workspace_root}")
    print(f"   Data Dir  : {cfg.data_dir}")
    print(f"   Fleet     : Chief={cfg.chief.name} + {len(cfg.workers)} workers ({', '.join(w.id for w in cfg.workers)})")
    if web_adapter:
        url = f"http://{web_adapter.host}:{web_adapter.bound_port}"
        print(f"   Web UI    : {url}")
        if web_adapter.auth_token:
            print(f"   Auth Token: configured in {cfg.config_path}")
    print("Press Ctrl+C to stop.")

    try:
        while not stop_ev.wait(0.5):
            pass
    finally:
        print("\nShutting down Fulcrum gracefully...")
        kernel.stop()
    return 0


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
        print(f"   Gateway  : {gw['active_slot']} (mode={gw['mode']}, switches={gw['switch_count']})")
        print(f"   Pending  : {fleet['pending_decisions_count']} L2 decision(s)")
        for s in fleet["seats"]:
            lt = s.get("latest_task")
            tail = f" — {lt['task_id']} ({lt['last_step']})" if lt else ""
            print(f"   [{s['id']}] {s['name']}: {s['state']}{tail}")
        return 0

    store = StateStore(cfg.db_path)
    gw = GatewayManager(cfg).status_dict(do_live_probe=False)
    pending = len(store.list_decisions(status="pending"))
    print(f"Fulcrum Node `{cfg.node_name}` (daemon offline)")
    print(f"   DB       : {cfg.db_path}")
    print(f"   Gateway  : {gw['active_slot']} (mode={gw['mode']})")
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


def cmd_worktree(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    wt = WorktreeManager(cfg.workspace_root, cfg.worktrees_root)
    rpath, wt_path, br = wt.prepare(args.task_id, args.repo, args.branch)
    store = StateStore(cfg.db_path)
    rec = store.get_session(args.task_id)
    if rec:
        rname = os.path.basename(rpath)
        rec.worktrees[rname] = {"repo_path": rpath, "worktree_path": wt_path, "branch": br}
        store.upsert_session(rec)
    store.close()
    print(json.dumps({"ok": True, "repo": os.path.basename(rpath), "worktree_path": wt_path, "branch": br}, ensure_ascii=False))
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
        payload = {"resolution": args.resolution, "status": args.status, "notify_chief": False}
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


def cmd_gateway(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    gw = GatewayManager(cfg)
    if args.mode:
        live = _api_request(cfg, "POST", "/api/gateway/mode", {"mode": args.mode})
        if live is None:
            gw.set_mode(args.mode)
    print(gw.format_markdown(do_live_probe=not args.no_probe))
    return 0


def cmd_doctor(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    claude_bin = str(cfg.runtime.get("claude_bin") or "claude")
    claude_found = shutil.which(claude_bin) or (claude_bin if os.path.exists(claude_bin) else None)
    git_found = shutil.which("git")
    print(f"Fulcrum Doctor (v{__version__})")
    print(f"  Python    : {sys.version.split()[0]} (OK)")
    print(f"  Config    : {cfg.config_path} ({'exists' if os.path.exists(cfg.config_path) else 'using defaults'})")
    print(f"  Workspace : {cfg.workspace_root} ({'OK' if os.path.isdir(cfg.workspace_root) else 'MISSING'})")
    print(f"  Git CLI   : {git_found or 'NOT FOUND'}")
    print(f"  Claude CLI: {claude_found or 'NOT FOUND'}")
    for slot, prof in cfg.gateways.items():
        print(f"  Gateway[{slot}]: {'configured' if prof.configured else 'not configured'} ({prof.base_url or '-'})")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="fulcrum", description="Fulcrum — Pluggable Multi-Agent OS Kernel & Web Cockpit")
    p.add_argument("--config", default=None, help="Path to config.json (default: ./config.json or ~/.fulcrum/config.json)")
    p.add_argument("--version", action="version", version=f"fulcrum {__version__}")

    sub = p.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init", help="Generate a secure 0600 starter config.json")
    p_init.add_argument("--force", action="store_true", help="Overwrite existing config file")
    p_init.set_defaults(func=cmd_init)

    p_srv = sub.add_parser("serve", help="Start Fulcrum Kernel, Web Cockpit, and configured ChannelAdapters")
    p_srv.add_argument("--host", default=None)
    p_srv.add_argument("--port", type=int, default=None)
    p_srv.set_defaults(func=cmd_serve)

    p_st = sub.add_parser("status", help="Show live fleet, gateway, and pending decision status")
    p_st.add_argument("--json", action="store_true")
    p_st.set_defaults(func=cmd_status)

    p_td = sub.add_parser("todo", help="List all pending L2 decisions (Inbox Zero)")
    p_td.set_defaults(func=cmd_todo)

    p_dp = sub.add_parser("dispatch", help="Dispatch an isolated work order to an idle engineer")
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

    p_gw = sub.add_parser("gateway", help="Inspect or switch primary/backup LLM gateways")
    p_gw.add_argument("mode", nargs="?", choices=["auto", "primary", "backup"], default=None)
    p_gw.add_argument("--no-probe", action="store_true")
    p_gw.set_defaults(func=cmd_gateway)

    p_doc = sub.add_parser("doctor", help="Check local environment readiness")
    p_doc.set_defaults(func=cmd_doctor)

    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))

"""Unified command-line interface for Fulcrum Multi-Agent OS."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
import os
import shutil
import signal
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

if sys.platform == "win32":
    raise SystemExit(
        "Fulcrum 暂不支持原生 Windows（缺少 POSIX fcntl 与进程组信号支持）。\n"
        "请在 macOS、Linux 或 Windows WSL2 (Ubuntu/Debian) 中安装运行。"
    )

import fcntl

from fulcrum import __version__
from fulcrum.service_account import enter_service_account
from fulcrum.service_manager import (
    control_service,
    install_service,
    read_service_logs,
    service_status,
)
from fulcrum.adapters.cli_chat import ChatSession, DaemonChatTransport, ensure_standalone_config
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.adapters.feishu import FeishuAdapter
from fulcrum.adapters.wechat import WeChatAdapter
from fulcrum.config import FulcrumConfig, init_config_file, load_config, local_web_host, resolve_config_path, run_preflight_checks, write_json_secure
from fulcrum.core.cli_adapters.registry import create_default_registry
from fulcrum.core.decision import DecisionCenter
from fulcrum.core.event_bus import EventBus
from fulcrum.core.gateway import GatewayManager, NoRedirect
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.plugin_loader import instantiate_plugins
from fulcrum.core.store import StateStore
from fulcrum.core.types import OutboundMessage


def _api_request(
    cfg: FulcrumConfig,
    method: str,
    path: str,
    body: Optional[Dict[str, Any]] = None,
    *,
    timeout: float = 10.0,
) -> Optional[Dict[str, Any]]:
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
        with opener.open(req, timeout=timeout) as resp:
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
    enabled_agents = [a["id"] for a in kernel.list_agents(probe=False) if a.get("enabled")]
    print(f"⚡ Fulcrum v{__version__} started (node={cfg.node_name})")
    print(f"   Config    : {cfg.config_path} (mode 0600)")
    print(f"   Workspace : {cfg.workspace_root}")
    print(
        f"   Pool      : Chief={cfg.chief.name} · max_concurrent={cfg.execution.max_concurrent_workers} "
        f"· default_agent={cfg.execution.default_agent} · agents=[{', '.join(enabled_agents)}]"
    )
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
            f"   Pool     : {fleet.get('active_worker_count', 0)}/{fleet.get('max_concurrent_workers', 1)} active"
            + (f", {fleet.get('queued_dispatches_count', 0)} queued" if fleet.get("queued_dispatches_count") else "")
        )
        print(
            f"   Goals    : {fleet.get('active_goals_count', 0)} active, "
            f"{fleet.get('waiting_goals_count', 0)} waiting"
        )
        print(f"   Pending  : {fleet['pending_decisions_count']} L2 decision(s)")
        for ag in fleet.get("agents") or []:
            st = "disabled" if not ag.get("enabled") else ("ready" if ag.get("installed") else "missing")
            p = ag.get("probe")
            if p is not None:
                st = f"probe:{'ok' if p.get('ok') else 'fail'}({p.get('latency_ms', 0)}ms)"
            print(f"   agent[{ag['id']}] {ag.get('display_name', ag['id'])}: {st}")
        for inst in fleet.get("instances") or []:
            if inst.get("status") in ("starting", "running", "warm_standby", "idle", "queued") or inst.get("keep_open"):
                ko = " keep_open" if inst.get("keep_open") else ""
                m = f" model={inst['model']}" if inst.get("model") else ""
                print(f"   instance[{inst['instance_id']}] {inst.get('agent_id')}{m}: {inst.get('status')}{ko} — {inst.get('last_step', '')}")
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
    print(
        f"   Pool     : max_concurrent={cfg.execution.max_concurrent_workers}, "
        f"default_agent={cfg.execution.default_agent}"
    )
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


def _local_agents_list(cfg: FulcrumConfig, *, probe: bool = False, agent_id: str = "", timeout: float = 15.0) -> List[Dict[str, Any]]:
    registry = create_default_registry()
    adapters = [registry.require(agent_id)] if agent_id else registry.list_adapters()
    probed = (
        registry.probe_all(agent_ids=[a.id for a in adapters], config=cfg, timeout=timeout, enabled_only=False)
        if probe and adapters
        else {}
    )
    out: List[Dict[str, Any]] = []
    for adapter in adapters:
        ac = cfg.agents.get(adapter.id)
        configured_bin = registry.configured_binary(adapter.id, config=cfg)
        resolved_bin = adapter.resolve_binary(configured_bin) or ""
        res = probed.get(adapter.id)
        out.append(
            {
                "id": adapter.id,
                "display_name": getattr(adapter, "display_name", "") or adapter.id,
                "aliases": list(adapter.aliases),
                "enabled": registry.is_enabled(adapter.id, cfg),
                "configured_bin": configured_bin,
                "resolved_bin": resolved_bin,
                "installed": bool(resolved_bin),
                "default_model": ac.default_model if ac else "",
                "gateway_protocols": registry.protocols_for_agent(adapter.id, config=cfg),
                "extra_args": list(ac.extra_args) if ac else [],
                "capabilities": adapter.capabilities.to_dict(),
                "is_default": adapter.id == cfg.execution.default_agent,
                "probe": res.to_dict() if res is not None else None,
            }
        )
    return out


def cmd_agents(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    if args.agents_cmd == "list":
        live = _api_request(cfg, "GET", "/api/agents")
        agents = live["agents"] if live is not None else _local_agents_list(cfg, probe=False)
        if args.json:
            print(json.dumps({"agents": agents, "default_agent": cfg.execution.default_agent}, ensure_ascii=False, indent=2))
            return 0
        for ag in agents:
            default_mark = " (default)" if ag.get("is_default") else ""
            enabled_mark = "enabled" if ag.get("enabled") else "disabled"
            bin_mark = ag.get("resolved_bin") or f"missing ({ag.get('configured_bin')})"
            protos = ",".join(ag.get("gateway_protocols") or []) or "native"
            model = f" model={ag['default_model']}" if ag.get("default_model") else ""
            print(f"[{ag['id']}]{default_mark} {ag.get('display_name', ag['id'])} — {enabled_mark} · bin={bin_mark} · protocols={protos}{model}")
        return 0

    if args.agents_cmd == "probe":
        qs = ["probe=1", f"timeout={args.timeout}"]
        if args.agent:
            qs.append("agent=" + urllib.parse.quote(args.agent, safe=""))
        live = _api_request(cfg, "GET", "/api/agents?" + "&".join(qs), timeout=max(10.0, float(args.timeout) + 5.0))
        if live is not None:
            agents = live["agents"]
        else:
            try:
                agents = _local_agents_list(cfg, probe=True, agent_id=args.agent or "", timeout=float(args.timeout))
            except KeyError as exc:
                print(exc, file=sys.stderr)
                return 1
        if args.json:
            print(json.dumps({"agents": agents}, ensure_ascii=False, indent=2))
        else:
            for ag in agents:
                p = ag.get("probe") or {}
                icon = "🟢" if p.get("ok") else "🔴"
                ver = f" v={p['version']}" if p.get("version") else ""
                print(
                    f"{icon} [{ag['id']}] {ag.get('display_name', ag['id'])}: "
                    f"{p.get('detail') or ('ok' if p.get('ok') else 'failed')} "
                    f"({p.get('latency_ms', 0)}ms){ver}"
                )
        if args.agent:
            return 0 if agents and (agents[0].get("probe") or {}).get("ok") else 1
        return 0 if any((ag.get("probe") or {}).get("ok") for ag in agents) else 1

    return 1


def _collect_cli_domains(args: argparse.Namespace) -> List[str]:
    domains: List[str] = []
    for raw_dom in getattr(args, "domain", None) or []:
        for part in str(raw_dom or "").split(","):
            clean = part.strip()
            if clean and clean not in domains:
                domains.append(clean)
    return domains


def _add_role_prompt_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--role",
        default="",
        help="Worker role policy: normal | research | architect | coding | review (cr) | audit | custom",
    )
    parser.add_argument("--exec-mode", default="", help="Execution mode: auto | read | write")
    parser.add_argument("--tier", default="", help="Change governance tier: t0 | t1 | t2")
    parser.add_argument("--cr-round", type=int, default=1, help="Code Review round index (>= 1)")
    parser.add_argument("--max-cr-rounds", type=int, default=None, help="Override max CR rounds ceiling (defaults by tier)")
    parser.add_argument("--cr-scope", default="", help="Code Review scope: full | incremental")
    parser.add_argument(
        "--domain",
        action="append",
        default=[],
        help="Domain micro-checklist (repeatable or comma-separated: python, java, go, frontend, database, security, distributed)",
    )
    parser.add_argument("--base-ref", default="", help="Base git ref for review diff (default: merge-base)")
    parser.add_argument("--prior-review-summary", default="", help="Blocking summary from prior CR round for convergence")
    parser.add_argument(
        "--verification-evidence",
        default="",
        help="Coordinator verification evidence (HEAD SHA / clean tree / test logs) for read-only reviewers",
    )
    parser.add_argument(
        "--require-check",
        action="append",
        default=[],
        help="Required acceptance verification command to inject upfront (repeatable)",
    )


def cmd_prompts(args: argparse.Namespace) -> int:
    from fulcrum.config import normalize_agent_id
    from fulcrum.core.guardrails import check_protected_file_path, collect_protected_paths
    from fulcrum.core.role_prompts import describe_role_prompts_catalog, preview_role_prompt

    cfg = load_config(args.config)
    if args.prompts_cmd == "list":
        live = _api_request(cfg, "GET", "/api/prompts")
        if live is not None:
            catalog = live
        else:
            catalog = describe_role_prompts_catalog(cfg.prompts)
            catalog["profiles"] = {pid: pc.to_dict() for pid, pc in (cfg.profiles or {}).items()}
            catalog["default_agent"] = cfg.execution.default_agent
        if args.json:
            print(json.dumps(catalog, ensure_ascii=False, indent=2))
            return 0
        print("Built-in Worker Roles:")
        for rk, meta in catalog.get("builtin_roles", {}).items():
            ro = "read-only" if meta.get("read_only") else "read/write"
            aliases = f" (aliases: {', '.join(meta['aliases'])})" if meta.get("aliases") else ""
            print(f"  - {rk}{aliases} [{ro}]: {meta.get('description', '')}")
        if catalog.get("custom_roles"):
            print("\nConfigured Custom / Override Roles (prompts.roles):")
            for rk, meta in catalog["custom_roles"].items():
                kind = "override" if meta.get("overrides_builtin") else "custom"
                src = f"file={meta['file']}" if meta.get("file") else "inline"
                rw = " requires_write=true" if meta.get("requires_write") else ""
                print(f"  - {rk} ({kind}, mode={meta.get('mode')}, {src}{rw})")
        print("\nBuilt-in Domains:", ", ".join(catalog.get("builtin_domains") or []))
        if catalog.get("custom_domains"):
            print("Custom Domains  :", ", ".join(catalog["custom_domains"]))
        aliases_map = catalog.get("domain_aliases") or {}
        if aliases_map:
            print("Domain Aliases  :", ", ".join(f"{k}->{v}" for k, v in sorted(aliases_map.items())))
        print("CR Scopes       :", ", ".join(catalog.get("cr_scopes") or []))
        print("\nTier Governance Defaults:")
        for tk, pol in (catalog.get("tiers") or {}).items():
            print(f"  - {tk}: max_cr_rounds={pol.get('max_cr_rounds')}, nit_cap={pol.get('nit_cap')}")
        if catalog.get("profiles"):
            print("\nConfigured Profiles:")
            for pid, pinfo in catalog["profiles"].items():
                parts = []
                if pinfo.get("agent"):
                    parts.append(f"agent={pinfo['agent']}")
                if pinfo.get("worker_role"):
                    parts.append(f"role={pinfo['worker_role']}")
                if pinfo.get("tier"):
                    parts.append(f"tier={pinfo['tier']}")
                if pinfo.get("permission_mode"):
                    parts.append(f"perm={pinfo['permission_mode']}")
                if pinfo.get("domains"):
                    parts.append(f"domains={','.join(pinfo['domains'])}")
                print(f"  - {pid}: {' · '.join(parts) or '(defaults)'}")
        return 0

    if args.prompts_cmd == "preview":
        domains = _collect_cli_domains(args)
        checks = [str(c).strip() for c in (getattr(args, "require_check", None) or []) if str(c).strip()]
        payload: Dict[str, Any] = {
            "profile": args.profile,
            "agent": args.agent,
            "permission_mode": args.permission_mode,
            "session_scope": args.session_scope,
            "worker_role": args.role,
            "exec_mode": args.exec_mode,
            "tier": args.tier,
            "cr_round": args.cr_round,
            "max_cr_rounds": args.max_cr_rounds,
            "cr_scope": args.cr_scope,
            "domains": domains,
            "base_ref": args.base_ref,
            "prior_review_summary": args.prior_review_summary,
            "verification_evidence": args.verification_evidence,
            "required_checks": checks,
            "has_repo": bool(args.has_repo),
        }
        try:
            res = _api_request(cfg, "POST", "/api/prompts/preview", payload)
            if res is None:
                # Pure local dry-run without touching SQLite or spawning any daemon/subprocess.
                prof = (cfg.profiles or {}).get(args.profile) if args.profile else None
                if args.profile and prof is None:
                    raise ValueError(f"Unknown worker profile: {args.profile}")
                eff_agent = (
                    normalize_agent_id(args.agent or (prof.agent if prof else "") or cfg.execution.default_agent or "claude")
                    or "claude"
                )
                eff_perm = (
                    args.permission_mode
                    or (prof.permission_mode if prof else "")
                    or str(cfg.runtime.get("permission_mode") or "full_auto")
                ).strip().lower()
                eff_role = args.role or (prof.worker_role if prof else "")
                eff_mode = args.exec_mode or (prof.exec_mode if prof else "")
                eff_tier = args.tier or (prof.tier if prof else "")
                eff_domains = domains or (list(prof.domains) if prof and prof.domains else [])
                protected = collect_protected_paths(cfg) if cfg.runtime.get("l3_guardrails", True) else []

                def _safe_load(fp: str) -> str:
                    if not fp:
                        return ""
                    if protected and check_protected_file_path(fp, protected):
                        raise ValueError(f"Protected file cannot be loaded as prompt: {fp}")
                    expanded = os.path.abspath(os.path.expanduser(fp))
                    if not os.path.isfile(expanded):
                        return ""
                    with open(expanded, "r", encoding="utf-8") as fh:
                        return fh.read().strip()

                base_prompt = (
                    f"[Preview Base Prompt — agent={eff_agent}, profile={args.profile or '-'}, "
                    f"session_scope={args.session_scope}, workspace={cfg.workspace_root}]"
                )
                if prof and (prof.system_prompt or prof.system_prompt_file):
                    custom_p = prof.system_prompt or _safe_load(prof.system_prompt_file)
                    if custom_p:
                        base_prompt = f"{custom_p}\n\n{base_prompt}"
                res = preview_role_prompt(
                    base_prompt=base_prompt,
                    worker_role=eff_role,
                    exec_mode=eff_mode,
                    tier=eff_tier,
                    cr_round=args.cr_round,
                    max_cr_rounds=args.max_cr_rounds,
                    cr_scope=args.cr_scope,
                    domains=eff_domains,
                    base_ref=args.base_ref,
                    prior_review_summary=args.prior_review_summary,
                    verification_evidence=args.verification_evidence,
                    required_checks=checks,
                    has_repo=bool(args.has_repo),
                    session_scope=args.session_scope,
                    permission_mode=eff_perm,
                    agent_id=eff_agent,
                    prompts_config=cfg.prompts,
                    file_loader=_safe_load,
                )
        except (ValueError, PermissionError, RuntimeError) as exc:
            print(f"Prompt preview error: {exc}", file=sys.stderr)
            return 1

        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0 if res.get("ok") else 1

        r = res.get("resolved") or {}
        st = res.get("stats") or {}
        if res.get("blocked"):
            print(f"⛔ BLOCKED: {res.get('error')} (session_scope={r.get('session_scope')})")
            return 1
        print("Resolved Role Prompt Plan:")
        print(
            f"  strategy={r.get('strategy')} · role={r.get('worker_role') or '(none)'} · "
            f"exec_mode={r.get('exec_mode') or '(none)'} · tier={r.get('tier') or '(none)'} · "
            f"perm={r.get('effective_permission_mode')} · can_run_commands={r.get('can_run_commands')}"
        )
        if r.get("worker_role") in ("review", "cr"):
            print(
                f"  review: round={r.get('cr_round')}/{r.get('max_cr_rounds')} · "
                f"cr_scope={r.get('cr_scope')} · nit_cap={r.get('nit_cap')} · "
                f"limit_exceeded={res.get('cr_limit_exceeded')}"
            )
        if r.get("domains"):
            print(f"  domains: {', '.join(r['domains'])}")
        print(
            f"  stats: role_section={st.get('role_section_chars', 0)} chars · "
            f"full_system_prompt={st.get('full_system_prompt_chars', 0)} chars (~{st.get('approx_tokens', 0)} tokens)"
        )
        body = res.get("full_system_prompt") if args.full else res.get("role_prompt_section")
        if body:
            print("\n--- Rendered Prompt ---\n")
            print(body)
        else:
            print("\n(empty role section — base prompt only)")
        blocks = res.get("task_data_blocks") or {}
        if blocks.get("required_checks_block"):
            print("\n--- Required Checks Block ---\n")
            print(blocks["required_checks_block"])
        if blocks.get("review_task_data"):
            print("\n--- Review Task Data Block ---\n")
            print(blocks["review_task_data"])
        return 0

    return 1


def cmd_worker(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    if args.worker_cmd == "spawn":
        prompt = args.prompt
        if args.prompt_file:
            with open(args.prompt_file, "r", encoding="utf-8") as fh:
                prompt = fh.read()
        if not prompt or not prompt.strip():
            print("Either --prompt or --prompt-file is required.", file=sys.stderr)
            return 1
        title = (args.title or "").strip() or " ".join((prompt.splitlines() or [prompt])[0].split())[:60] or "Worker task"
        payload: Dict[str, Any] = {
            "title": title,
            "prompt": prompt,
            "agent": args.agent,
            "model": args.model,
            "effort": args.effort,
            "profile": args.profile,
            "worktree": args.worktree,
            "repo": args.repo,
            "branch": args.branch,
            "workspace": args.workspace,
            "keep_open": bool(args.keep_open),
            "task_id": args.task_id,
            "permission_mode": args.permission_mode,
            "callback_chief": not args.no_callback,
            "topic_key": getattr(args, "topic", "") or "",
            "caller_leader_key": getattr(args, "leader", "") or "",
            "worker_role": getattr(args, "role", "") or "",
            "exec_mode": getattr(args, "exec_mode", "") or getattr(args, "mode", "") or "",
            "tier": getattr(args, "tier", "") or "",
            "cr_round": getattr(args, "cr_round", 1),
            "max_cr_rounds": getattr(args, "max_cr_rounds", None),
            "cr_scope": getattr(args, "cr_scope", "") or "",
            "domains": _collect_cli_domains(args),
            "base_ref": getattr(args, "base_ref", "") or "",
            "prior_review_summary": getattr(args, "prior_review_summary", "") or "",
            "verification_evidence": getattr(args, "verification_evidence", "") or "",
            "project_id": getattr(args, "project", "") or "",
            "linked_projects": [str(p).strip() for p in (getattr(args, "link_project", None) or []) if str(p).strip()],
        }
        cli_checks = [str(c).strip() for c in (getattr(args, "require_check", None) or []) if str(c).strip()]
        if cli_checks:
            payload["required_checks"] = cli_checks
        res = _api_request(cfg, "POST", "/api/dispatch", payload)
        if res is None:
            print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        elif res.get("ok"):
            print(
                f"Spawned worker instance `{res.get('instance_id')}` "
                f"(agent={res.get('agent_id')}, mode={res.get('mode')}, task_id={res.get('task_id')})"
            )
        else:
            print(f"Failed to spawn worker: {res.get('error')}", file=sys.stderr)
        return 0 if res.get("ok") else 1

    if args.worker_cmd == "list":
        qs = [f"include_released={'1' if args.all else '0'}", f"limit={args.limit}"]
        if args.agent:
            qs.append("agent=" + urllib.parse.quote(args.agent, safe=""))
        if args.status:
            qs.append("status=" + urllib.parse.quote(args.status, safe=""))
        if getattr(args, "project", ""):
            qs.append("project=" + urllib.parse.quote(args.project, safe=""))
        live = _api_request(cfg, "GET", "/api/instances?" + "&".join(qs))
        if live is not None:
            items = live.get("instances") or []
            active_n = live.get("active_worker_count", 0)
            max_n = live.get("max_concurrent_workers", cfg.execution.max_concurrent_workers)
        else:
            from fulcrum.core.projects import normalize_project_id

            norm_proj = ""
            if getattr(args, "project", ""):
                try:
                    norm_proj = normalize_project_id(args.project)
                except ValueError as exc:
                    print(f"Invalid --project value: {exc}", file=sys.stderr)
                    return 1
            store = StateStore(cfg.db_path)
            try:
                recs = store.list_sessions(limit=args.limit, include_planners=False, project_id=norm_proj or None)
            finally:
                store.close()
            items = []
            for r in recs:
                if r.conversational and r.seat_id == cfg.chief.id:
                    continue
                if not args.all and r.status == "released":
                    continue
                if args.agent and r.agent_id != args.agent:
                    continue
                if args.status and r.status != args.status:
                    continue
                items.append(
                    {
                        "instance_id": r.instance_id or r.task_id,
                        "task_id": r.task_id,
                        "agent_id": r.agent_id,
                        "model": r.model,
                        "effort": r.effort,
                        "profile_id": r.profile_id,
                        "project_id": r.project_id,
                        "linked_projects": list(r.linked_projects or []),
                        "status": r.status,
                        "keep_open": r.keep_open,
                        "title": r.title,
                        "last_step": r.last_step,
                    }
                )
            active_n = sum(1 for x in items if x["status"] in ("starting", "running", "warm_standby", "idle"))
            max_n = cfg.execution.max_concurrent_workers
        if args.json:
            print(
                json.dumps(
                    {"instances": items, "active_worker_count": active_n, "max_concurrent_workers": max_n},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0
        print(f"Worker Instances ({active_n}/{max_n} active)")
        if not items:
            print("  (none)")
            return 0
        for inst in items:
            icon = inst.get("health_icon") or ""
            hlabel = inst.get("health_label") or inst.get("status")
            model = f" model={inst['model']}" if inst.get("model") else ""
            proj_s = f" [📁 {inst['project_id']}]" if inst.get("project_id") else ""
            ko = " [keep_open]" if inst.get("keep_open") else ""
            timing = []
            if inst.get("elapsed_sec") is not None:
                timing.append(f"elapsed={int(inst['elapsed_sec'])}s")
            if inst.get("silent_sec") is not None:
                timing.append(f"silent={int(inst['silent_sec'])}s")
            t_str = f" ({', '.join(timing)})" if timing else ""
            step_txt = inst.get("current_tool") or inst.get("last_step") or ""
            step = f" — {step_txt}" if step_txt else ""
            prefix = f"{icon} " if icon else ""
            print(f"  {prefix}[{inst['instance_id']}] agent={inst.get('agent_id')}{model}{proj_s} status={inst.get('status')} [{hlabel}]{t_str}{ko}{step}")
        return 0

    if args.worker_cmd == "read":
        iid = urllib.parse.quote(args.instance_id, safe="")
        live = _api_request(cfg, "GET", f"/api/instances/{iid}?since={args.since}")
        if live is not None:
            data = live
        else:
            store = StateStore(cfg.db_path)
            try:
                rec = store.get_session_by_instance(args.instance_id) or store.get_session(args.instance_id)
                if rec is None:
                    print(f"Unknown worker instance: {args.instance_id}", file=sys.stderr)
                    return 1
                evs = store.list_stream_events(task_id=rec.task_id, limit=200)
            finally:
                store.close()
            start = max(0, int(args.since))
            data = {
                "instance": {
                    "instance_id": rec.instance_id or rec.task_id,
                    "task_id": rec.task_id,
                    "agent_id": rec.agent_id,
                    "model": rec.model,
                    "status": rec.status,
                    "keep_open": rec.keep_open,
                    "turn_count": rec.turn_count,
                },
                "status": rec.status,
                "turn_count": rec.turn_count,
                "last_result": rec.last_result_preview,
                "last_error": rec.last_result_preview if rec.status == "failed" else "",
                "events": evs[start:],
                "next_offset": len(evs),
            }
        if args.json:
            print(json.dumps(data, ensure_ascii=False, indent=2))
            return 0
        inst = data.get("instance") or {}
        print(
            f"Instance `{inst.get('instance_id', args.instance_id)}` "
            f"[{inst.get('agent_id', '')}] status={data.get('status')} turns={data.get('turn_count', 0)}"
        )
        if data.get("last_result"):
            print("\n--- Last Result ---")
            print(data["last_result"])
        if data.get("last_error"):
            print("\n--- Last Error ---")
            print(data["last_error"])
        if data.get("events"):
            print(f"\n--- Events ({len(data['events'])}) ---")
            for ev in data["events"]:
                print(f"  [{ev.get('kind')}] {ev.get('summary')}")
        return 0

    if args.worker_cmd == "watch":
        from fulcrum.core.observer import format_duration

        iid = urllib.parse.quote(args.instance_id, safe="")
        offset = 0
        interval = max(0.3, float(getattr(args, "interval", 1.5) or 1.5))
        once = bool(getattr(args, "once", False))
        last_header = ""
        try:
            while True:
                try:
                    data = _api_request(cfg, "GET", f"/api/instances/{iid}?since={offset}&include_stderr=1")
                except RuntimeError as exc:
                    print(f"Watch failed: {exc}", file=sys.stderr)
                    return 1
                if data is None:
                    print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
                    return 1
                if args.json:
                    print(json.dumps(data, ensure_ascii=False, indent=2))
                    return 0
                inst = data.get("instance") or {}
                icon = inst.get("health_icon") or "⚪"
                hlabel = inst.get("health_label") or data.get("status")
                header = (
                    f"{icon} [{inst.get('instance_id', args.instance_id)}] "
                    f"agent={inst.get('agent_id', '?')} status={data.get('status')} [{hlabel}] "
                    f"elapsed={format_duration(inst.get('elapsed_sec'))} "
                    f"silent={format_duration(inst.get('silent_sec'))} "
                    f"tools={int(inst.get('tool_calls_count') or 0)}"
                )
                if header != last_header:
                    print(header, flush=True)
                    if inst.get("health_state") in ("suspected_stuck", "waiting_permission") and inst.get("health_reason"):
                        print(f"   ⚠️ {inst['health_reason']}", flush=True)
                    last_header = header
                events = data.get("events") or []
                for ev in events:
                    ts = ev.get("timestamp")
                    ts_str = time.strftime("%H:%M:%S", time.localtime(float(ts))) if ts else "--:--:--"
                    kind = str(ev.get("kind") or "info")
                    summ = str(ev.get("summary") or "")
                    print(f"  [{ts_str}] ({kind}) {summ}", flush=True)
                next_off = data.get("next_offset")
                offset = int(next_off) if next_off is not None else (offset + len(events))
                st = str(data.get("status") or "")
                is_standby_done = st in ("warm_standby", "idle") and (
                    int(data.get("turn_count") or 0) > 0 or bool(data.get("last_result"))
                )
                if once or is_standby_done or st in ("done", "failed", "stopped", "interrupted", "timeout", "released"):
                    if data.get("stderr_tail"):
                        print("\n--- stderr tail ---", flush=True)
                        print(data["stderr_tail"][-800:], flush=True)
                    if data.get("last_result"):
                        print("\n--- Last Result ---", flush=True)
                        print(data["last_result"], flush=True)
                    return 0
                time.sleep(interval)
        except KeyboardInterrupt:
            return 0

    if args.worker_cmd == "guide":
        iid = urllib.parse.quote(args.instance_id, safe="")
        eff_mode = "interrupt_resume" if getattr(args, "interrupt", False) else str(getattr(args, "mode", "auto") or "auto")
        body: Dict[str, Any] = {
            "instruction": args.instruction,
            "mode": eff_mode,
            "sender": "cli",
        }
        try:
            res = _api_request(cfg, "POST", f"/api/instances/{iid}/guide", body)
        except RuntimeError as exc:
            err_txt = str(exc)
            parsed_err = None
            brace = err_txt.find("{")
            if brace >= 0:
                try:
                    parsed_err = json.loads(err_txt[brace:])
                except ValueError:
                    parsed_err = None
            res = parsed_err if isinstance(parsed_err, dict) else {"ok": False, "error": err_txt}
        if res is None:
            print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        elif res.get("ok"):
            print(f"Guided `{res.get('instance_id', args.instance_id)}` -> mode={res.get('mode')} method={res.get('method', '')}")
        else:
            msg = res.get("message") or res.get("error") or "guide failed"
            print(f"Guide failed: {msg}", file=sys.stderr)
            if res.get("suggested_mode") == "interrupt_resume":
                print("Tip: re-run with `--interrupt` to interrupt & resume with guidance.", file=sys.stderr)
        return 0 if res.get("ok") else 1

    if args.worker_cmd in ("stop", "release", "keep-open"):
        iid = urllib.parse.quote(args.instance_id, safe="")
        body: Dict[str, Any] = {}
        if args.worker_cmd == "keep-open":
            body["enabled"] = not args.off
        res = _api_request(cfg, "POST", f"/api/instances/{iid}/{args.worker_cmd}", body)
        if res is None:
            print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            inst = res.get("instance") or {}
            print(f"Instance `{inst.get('instance_id', args.instance_id)}` -> status={inst.get('status')} keep_open={inst.get('keep_open')}")
        return 0 if res.get("ok") else 1

    return 1


def cmd_project(args: argparse.Namespace) -> int:
    from fulcrum.config import persist_config
    from fulcrum.core.guardrails import collect_protected_paths
    from fulcrum.core.projects import (
        ProjectConfig,
        ProjectWorkspaceConfig,
        normalize_project_id,
        normalize_workspace_access,
        validate_project_path,
    )

    cfg = load_config(args.config)
    sub_cmd = args.project_cmd

    if sub_cmd == "list":
        live = _api_request(cfg, "GET", "/api/projects?inspect_git=1")
        if live is not None:
            items = live.get("projects") or []
        else:
            items = [p.to_api_dict(inspect_git=True) for p in (cfg.projects or {}).values()]
        if args.json:
            print(json.dumps({"projects": items}, ensure_ascii=False, indent=2))
            return 0
        print(f"Registered Projects ({len(items)})")
        if not items:
            print("  (none) — run `fulcrum project add <id> <path>` to register one.")
            return 0
        for p in items:
            desc = f" — {p['description']}" if p.get("description") else ""
            act = f" [active_workers={p['active_workers']}]" if p.get("active_workers") else ""
            print(f"  [{p['id']}] {p.get('name', p['id'])}{act}{desc}")
            for ws in p.get("workspaces") or []:
                star = "*" if ws.get("primary") else " "
                git_s = f"git:{ws.get('branch') or 'HEAD'}" if ws.get("is_git") else ("dir" if ws.get("exists", True) else "missing")
                acc = "ro" if ws.get("access") == "read_only" else "rw"
                print(f"    {star} {ws.get('display_label') or ws.get('label') or ''} -> {ws.get('resolved_path') or ws.get('path')} [{git_s} · {acc}]")
        return 0

    if sub_cmd == "show":
        try:
            pid = normalize_project_id(args.project_id)
        except ValueError as exc:
            print(f"Invalid project id: {exc}", file=sys.stderr)
            return 1
        live = _api_request(cfg, "GET", "/api/projects?inspect_git=1")
        items = (live.get("projects") or []) if live is not None else [p.to_api_dict(inspect_git=True) for p in (cfg.projects or {}).values()]
        found = next((p for p in items if p.get("id") == pid), None)
        if not found:
            print(f"Project not found: {pid}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(found, ensure_ascii=False, indent=2))
            return 0
        print(f"Project `{found['id']}` — {found.get('name')}")
        if found.get("description"):
            print(f"  Description   : {found['description']}")
        if found.get("default_agent"):
            print(f"  Default Agent : {found['default_agent']}")
        if found.get("domains"):
            print(f"  Domains       : {', '.join(found['domains'])}")
        if found.get("default_checks"):
            print(f"  Default Checks: {'; '.join(found['default_checks'])}")
        if found.get("notes"):
            print(f"  Notes         : {found['notes']}")
        print("  Workspaces:")
        for ws in found.get("workspaces") or []:
            star = "*" if ws.get("primary") else " "
            acc = "ro" if ws.get("access") == "read_only" else "rw"
            git_s = f"git:{ws.get('branch') or 'HEAD'}" if ws.get("is_git") else ("dir" if ws.get("exists", True) else "missing")
            print(f"    {star} {ws.get('display_label')} ({ws.get('resolved_path') or ws.get('path')}) [{git_s} · {acc}]")
        return 0

    if sub_cmd == "add":
        try:
            pid = normalize_project_id(args.project_id)
        except ValueError as exc:
            print(f"Invalid project id: {exc}", file=sys.stderr)
            return 1
        from fulcrum.core.cli_adapters.registry import normalize_agent_id

        clean_agent = normalize_agent_id(args.agent) if str(args.agent or "").strip() else ""
        access = "read_only" if getattr(args, "readonly", False) else "read_write"
        payload: Dict[str, Any] = {
            "id": pid,
            "name": args.name or pid,
            "description": args.desc or "",
            "notes": args.notes or "",
            "default_agent": clean_agent,
            "default_checks": [str(c).strip() for c in (args.check or []) if str(c).strip()],
            "domains": [d.strip() for item in (args.domain or []) for d in str(item).split(",") if d.strip()],
            "workspaces": [
                {
                    "path": args.path,
                    "label": args.label or "",
                    "primary": True,
                    "access": access,
                    "default_branch": args.branch or "",
                }
            ],
            "enabled": True,
        }
        try:
            res = _api_request(cfg, "POST", "/api/projects", payload)
        except RuntimeError as exc:
            print(f"Failed to save project: {exc}", file=sys.stderr)
            return 1
        if res is None:
            try:
                validate_project_path(
                    args.path,
                    data_dir=cfg.data_dir,
                    protected_paths=collect_protected_paths(cfg),
                    require_exists=True,
                )
            except ValueError as exc:
                print(f"Failed to save project: {exc}", file=sys.stderr)
                return 1
            proj = ProjectConfig(
                id=pid,
                name=payload["name"],
                description=payload["description"],
                notes=payload["notes"],
                default_agent=payload["default_agent"],
                default_checks=payload["default_checks"],
                domains=payload["domains"],
                workspaces=[
                    ProjectWorkspaceConfig(
                        path=args.path,
                        label=args.label or "",
                        primary=True,
                        access=normalize_workspace_access(access),
                        default_branch=args.branch or "",
                    )
                ],
                enabled=True,
            )
            cfg.projects[pid] = proj
            persist_config(cfg)
            res = {"ok": True, "project": proj.to_api_dict(inspect_git=True)}
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            p = res.get("project") or {}
            print(f"Saved project `{p.get('id', pid)}` ({p.get('primary_path', args.path)})")
        return 0

    if sub_cmd == "add-dir":
        try:
            pid = normalize_project_id(args.project_id)
        except ValueError as exc:
            print(f"Invalid project id: {exc}", file=sys.stderr)
            return 1
        access = "read_only" if getattr(args, "readonly", False) else "read_write"
        ws_payload: Dict[str, Any] = {
            "path": args.path,
            "label": args.label or "",
            "primary": bool(getattr(args, "primary", False)),
            "access": access,
            "default_branch": args.branch or "",
        }
        try:
            res = _api_request(cfg, "POST", f"/api/projects/{urllib.parse.quote(pid, safe='')}/workspaces", ws_payload)
        except RuntimeError as exc:
            print(f"Failed to add workspace: {exc}", file=sys.stderr)
            return 1
        if res is None:
            proj = cfg.projects.get(pid)
            if proj is None:
                print(f"Project not found: {pid}", file=sys.stderr)
                return 1
            try:
                resolved = validate_project_path(
                    args.path,
                    data_dir=cfg.data_dir,
                    protected_paths=collect_protected_paths(cfg),
                    require_exists=True,
                )
            except ValueError as exc:
                print(f"Failed to add workspace: {exc}", file=sys.stderr)
                return 1
            real_new = os.path.realpath(resolved)
            new_ws = ProjectWorkspaceConfig(
                path=args.path,
                label=args.label or "",
                primary=bool(getattr(args, "primary", False)),
                access=normalize_workspace_access(access),
                default_branch=args.branch or "",
            )
            proj.workspaces = [w for w in proj.workspaces if os.path.realpath(w.resolved_path) != real_new]
            proj.workspaces.append(new_ws)
            if new_ws.primary:
                for w in proj.workspaces:
                    w.primary = os.path.realpath(w.resolved_path) == real_new
            elif proj.workspaces and not any(w.primary for w in proj.workspaces):
                proj.workspaces[0].primary = True
            persist_config(cfg)
            res = {"ok": True, "project": proj.to_api_dict(inspect_git=True)}
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            print(f"Added workspace `{args.path}` to project `{pid}`")
        return 0

    if sub_cmd == "rm-dir":
        try:
            pid = normalize_project_id(args.project_id)
        except ValueError as exc:
            print(f"Invalid project id: {exc}", file=sys.stderr)
            return 1
        q = urllib.parse.urlencode({"target": args.target})
        try:
            res = _api_request(cfg, "DELETE", f"/api/projects/{urllib.parse.quote(pid, safe='')}/workspaces?{q}")
        except RuntimeError as exc:
            print(f"Failed to remove workspace: {exc}", file=sys.stderr)
            return 1
        if res is None:
            proj = cfg.projects.get(pid)
            if proj is None:
                print(f"Project not found: {pid}", file=sys.stderr)
                return 1
            needle = args.target.strip()
            needle_real = os.path.realpath(os.path.abspath(os.path.expanduser(needle)))
            kept = [
                w for w in proj.workspaces
                if os.path.realpath(w.resolved_path) != needle_real
                and w.path != needle
                and w.display_label.lower() != needle.lower()
            ]
            if len(kept) == len(proj.workspaces):
                print(f"Workspace not found in project `{pid}`: {needle}", file=sys.stderr)
                return 1
            if not kept:
                print("Project must keep at least one workspace; use `fulcrum project rm` instead.", file=sys.stderr)
                return 1
            if not any(w.primary for w in kept):
                kept[0].primary = True
            proj.workspaces = kept
            persist_config(cfg)
            res = {"ok": True, "project": proj.to_api_dict(inspect_git=True)}
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            print(f"Removed workspace `{args.target}` from project `{pid}`")
        return 0

    if sub_cmd == "rm":
        try:
            pid = normalize_project_id(args.project_id)
        except ValueError as exc:
            print(f"Invalid project id: {exc}", file=sys.stderr)
            return 1
        try:
            res = _api_request(cfg, "DELETE", f"/api/projects/{urllib.parse.quote(pid, safe='')}")
        except RuntimeError as exc:
            print(f"Failed to delete project: {exc}", file=sys.stderr)
            return 1
        if res is None:
            if pid not in cfg.projects:
                print(f"Project not found: {pid}", file=sys.stderr)
                return 1
            cfg.projects.pop(pid, None)
            persist_config(cfg)
            res = {"ok": True, "deleted": pid}
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            print(f"Removed project `{pid}` (local files untouched)")
        return 0

    return 1


def cmd_leaders(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    if args.leaders_cmd == "list":
        inc = "1" if getattr(args, "all", False) else "0"
        live = _api_request(cfg, "GET", f"/api/leaders?include_stopped={inc}")
        if live is not None:
            data = live
        else:
            store = StateStore(cfg.db_path)
            try:
                rows = store.list_leaders(limit=100)
            finally:
                store.close()
            if not getattr(args, "all", False):
                rows = [r for r in rows if r.get("status") != "stopped"]
            for r in rows:
                r.setdefault("active_turns", 0)
            active_n = sum(1 for r in rows if r.get("status") == "running" or int(r.get("active_turns") or 0) > 0)
            data = {
                "leaders": rows,
                "active_count": active_n,
                "total_count": len(rows),
                "max_active_leaders": cfg.execution.max_active_leaders,
            }
        if args.json:
            print(json.dumps(data, ensure_ascii=False, indent=2))
            return 0
        leaders = data.get("leaders") or []
        print(
            f"Layer 2 Leaders ({data.get('active_count', 0)}/{data.get('max_active_leaders', cfg.execution.max_active_leaders)} active, "
            f"{len(leaders)} shard(s))"
        )
        if not leaders:
            print("  (none)")
            return 0
        for ldr in leaders:
            res_tag = " [resident]" if ldr.get("is_resident") else ""
            print(
                f"  [{ldr['leader_key']}] scope={ldr.get('scope', 'owner')} status={ldr.get('status', 'idle')} "
                f"turns={ldr.get('active_turns', 0)} ctx={ldr.get('ctx_tokens', 0)}{res_tag}"
            )
        return 0

    if args.leaders_cmd == "stop":
        res = _api_request(cfg, "POST", "/api/leaders/stop", {"leader_key": args.leader_key})
        if res is None:
            print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            if res.get("is_resident"):
                print(
                    f"Aborted active turns on resident leader `{res.get('leader_key')}` "
                    f"(aborted_turns={res.get('aborted_turns', 0)}, cancelled_queued={res.get('cancelled_queued', 0)})"
                )
            else:
                print(
                    f"Stopped leader shard `{res.get('leader_key')}` "
                    f"(status={(res.get('leader') or {}).get('status', 'stopped')})"
                )
        return 0 if res.get("ok") else 1

    return 1


def _offline_workbench_board(cfg: FulcrumConfig) -> Dict[str, Any]:
    store = StateStore(cfg.db_path)
    try:
        leaders = [r for r in store.list_leaders(limit=50) if r.get("status") != "stopped"]
        recs = [
            r for r in store.list_sessions(limit=80, include_planners=False)
            if not (r.conversational and r.seat_id == cfg.chief.id)
        ]
        pending_decisions = [d.to_dict() for d in store.list_decisions(status="pending", limit=20)]
        pending_total = store.pending_decision_count()
        topics = store.list_topics(limit=20)
    finally:
        store.close()
    active_statuses = ("starting", "running", "warm_standby", "idle", "queued", "waiting_gate")
    running_workers = [
        {
            "instance_id": r.instance_id or r.task_id,
            "task_id": r.task_id,
            "agent_id": r.agent_id,
            "status": r.status,
            "exec_mode": r.exec_mode or "write",
            "caller_leader_key": r.caller_leader_key or r.leader_key or "owner:main",
            "title": r.title,
            "last_step": r.last_step,
        }
        for r in recs
        if r.status in active_statuses
    ]
    active_total = len(running_workers)
    active_write = sum(1 for w in running_workers if w["exec_mode"] != "read")
    active_read = sum(1 for w in running_workers if w["exec_mode"] == "read")
    active_leaders = sum(1 for l in leaders if l.get("status") == "running")
    lines = [
        f"🧭 Fulcrum 超级工作台态势板 (`/board`) · `{cfg.node_name}` (daemon offline)",
        f"- Layer 2 Leader: `{active_leaders}/{cfg.execution.max_active_leaders}` active · `{len(leaders)}` shard(s)",
        f"- Layer 3 Worker: `{active_total}/{cfg.execution.max_concurrent_workers}` total · write `{active_write}/{cfg.execution.max_write_workers}` · read `{active_read}`",
        f"- Pending L2 Decisions: `{pending_total}` · Active Topics: `{len(topics)}`",
    ]
    return {
        "node_name": cfg.node_name,
        "offline": True,
        "layer1": {"adapters": [], "active_chat_queues": 0, "queued_chats": 0},
        "layer2": {
            "leaders": leaders,
            "active_count": active_leaders,
            "total_count": len(leaders),
            "max_active_leaders": cfg.execution.max_active_leaders,
        },
        "layer3": {
            "active_worker_count": active_total,
            "max_concurrent_workers": cfg.execution.max_concurrent_workers,
            "active_write_worker_count": active_write,
            "max_write_workers": cfg.execution.max_write_workers,
            "active_read_worker_count": active_read,
            "queued_dispatches_count": sum(1 for w in running_workers if w["status"] == "queued"),
            "running_workers": running_workers,
        },
        "pending_decisions_count": pending_total,
        "pending_decisions": pending_decisions,
        "active_topics": topics,
        "summary": "\n".join(lines),
    }


def _offline_workbench_team(cfg: FulcrumConfig) -> Dict[str, Any]:
    store = StateStore(cfg.db_path)
    try:
        leaders = [r for r in store.list_leaders(limit=50) if r.get("status") != "stopped"]
        recs = [
            r for r in store.list_sessions(limit=80, include_planners=False)
            if not (r.conversational and r.seat_id == cfg.chief.id)
            and (r.status in ("starting", "running", "warm_standby", "idle", "queued", "waiting_gate") or r.keep_open)
        ]
    finally:
        store.close()
    leader_map = {r["leader_key"]: r for r in leaders}
    workers_by_leader: Dict[str, List[Dict[str, Any]]] = {lk: [] for lk in leader_map}
    for r in recs:
        lk = r.caller_leader_key or r.leader_key or "owner:main"
        workers_by_leader.setdefault(lk, []).append(
            {
                "instance_id": r.instance_id or r.task_id,
                "task_id": r.task_id,
                "agent_id": r.agent_id,
                "status": r.status,
                "exec_mode": r.exec_mode or "write",
                "caller_leader_key": lk,
                "title": r.title,
            }
        )
    if not workers_by_leader:
        workers_by_leader["owner:main"] = []
    tree = []
    lines = [
        f"🌳 Leader → Worker 编排层级树 (`/team`) · Leader `{len(leader_map)}/{cfg.execution.max_active_leaders}` · Worker `{len(recs)}` (daemon offline)"
    ]
    for lk in sorted(workers_by_leader.keys(), key=lambda k: (k != "owner:main", k not in leader_map, k)):
        row = leader_map.get(lk)
        wlist = workers_by_leader[lk]
        tree.append(
            {
                "leader_key": lk,
                "label": row.get("label", lk) if row else lk,
                "scope": row.get("scope", "owner") if row else ("external_readonly" if lk.startswith("ext:") else "owner"),
                "status": row.get("status", "standby") if row else "standby",
                "ctx_tokens": int(row.get("ctx_tokens", 0)) if row else 0,
                "active_turns": 0,
                "is_resident": bool(row.get("is_resident", False)) if row else (lk == "owner:main"),
                "last_active_at": float(row.get("last_active_at", 0.0)) if row else 0.0,
                "workers": wlist,
            }
        )
        lines.append(f"- `{lk}` ({tree[-1]['status']})")
        if not wlist:
            lines.append("  └─ *(无在途 Worker)*")
        else:
            for idx, w in enumerate(wlist):
                br = "└─" if idx == len(wlist) - 1 else "├─"
                lines.append(f"  {br} `{w['instance_id']}` [`{w['exec_mode']}` · `{w['agent_id']}`] `{w['status']}` — {w['title'][:80]}")
    return {
        "offline": True,
        "active_leaders_count": sum(1 for r in leaders if r.get("status") == "running"),
        "leaders_count": len(leader_map),
        "max_active_leaders": cfg.execution.max_active_leaders,
        "workers_count": len(recs),
        "tree": tree,
        "summary": "\n".join(lines),
    }


def _offline_workbench_done(cfg: FulcrumConfig) -> Dict[str, Any]:
    import datetime as _dt

    now_dt = _dt.datetime.now()
    day_start = now_dt.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    store = StateStore(cfg.db_path)
    try:
        summary = store.today_done_summary(day_start, limit=20)
    finally:
        store.close()
    date_str = now_dt.strftime("%Y-%m-%d")
    lines = [
        f"🏆 今日自主闭环战果台账 (`/done`) · `{date_str}` (daemon offline)",
        f"- 已完成委托 (Goal): `{summary['goals_total']}` · 已完成 Worker: `{summary['sessions_total']}` · "
        f"L1 自治闭环: `{summary['l1_total']}` · L2 已决项: `{summary['l2_total']}`",
    ]
    return {
        "offline": True,
        "date": date_str,
        "totals": {
            "goals": int(summary["goals_total"]),
            "sessions": int(summary["sessions_total"]),
            "l1_audits": int(summary["l1_total"]),
            "l2_decisions": int(summary["l2_total"]),
        },
        "goals": [
            {"id": g.get("id", ""), "status": g.get("status", ""), "brief": g.get("brief", ""), "updated_at": g.get("updated_at", 0.0)}
            for g in summary["goals"]
        ],
        "sessions": [
            {
                "instance_id": s.instance_id or s.task_id,
                "task_id": s.task_id,
                "title": s.title,
                "agent_id": s.agent_id,
                "exec_mode": s.exec_mode or "write",
                "caller_leader_key": s.caller_leader_key or s.leader_key or "owner:main",
                "status": s.status,
                "updated_at": s.updated_at,
            }
            for s in summary["sessions"]
        ],
        "l1_audits": [a.to_dict() for a in summary["l1_audits"]],
        "l2_decisions": [d.to_dict() for d in summary["l2_decisions"]],
        "summary": "\n".join(lines),
    }


def cmd_board(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    data = _api_request(cfg, "GET", "/api/workbench/board") or _offline_workbench_board(cfg)
    if args.json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
    else:
        print(data.get("summary") or json.dumps(data, ensure_ascii=False, indent=2))
    return 0


def cmd_team(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    data = _api_request(cfg, "GET", "/api/workbench/team") or _offline_workbench_team(cfg)
    if args.json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
    else:
        print(data.get("summary") or json.dumps(data, ensure_ascii=False, indent=2))
    return 0


def cmd_done(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    data = _api_request(cfg, "GET", "/api/workbench/done") or _offline_workbench_done(cfg)
    if args.json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
    else:
        print(data.get("summary") or json.dumps(data, ensure_ascii=False, indent=2))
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
    domains = _collect_cli_domains(args)
    payload = {
        "worker": args.worker,
        "agent": args.agent,
        "model": args.model,
        "effort": args.effort,
        "profile": args.profile,
        "worktree": args.worktree,
        "keep_open": bool(args.keep_open),
        "title": args.title,
        "prompt": prompt,
        "task_id": args.task_id,
        "repo": args.repo,
        "branch": args.branch,
        "callback_chief": not args.no_callback,
        "worker_role": getattr(args, "role", "") or "",
        "exec_mode": getattr(args, "exec_mode", "") or "",
        "tier": getattr(args, "tier", "") or "",
        "cr_round": getattr(args, "cr_round", 1),
        "max_cr_rounds": getattr(args, "max_cr_rounds", None),
        "cr_scope": getattr(args, "cr_scope", "") or "",
        "domains": domains,
        "base_ref": getattr(args, "base_ref", "") or "",
        "prior_review_summary": getattr(args, "prior_review_summary", "") or "",
        "verification_evidence": getattr(args, "verification_evidence", "") or "",
        "project_id": getattr(args, "project", "") or "",
        "linked_projects": [str(p).strip() for p in (getattr(args, "link_project", None) or []) if str(p).strip()],
    }
    cli_checks = [str(c).strip() for c in (getattr(args, "require_check", None) or []) if str(c).strip()]
    if cli_checks:
        payload["required_checks"] = cli_checks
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


def _parse_cli_trigger(raw_trigger: str, schedule: str, secret_env: str) -> tuple[str, str, str]:
    trig = str(raw_trigger or "").strip()
    sched = str(schedule or "").strip()
    sec = str(secret_env or "").strip()
    if ":" in trig:
        kind, val = trig.split(":", 1)
        kind = kind.strip().lower()
        val = val.strip()
        if kind in ("cron", "interval"):
            return kind, sched or val, sec
        if kind == "webhook":
            return kind, sched, sec or val
    return trig.lower(), sched, sec


def cmd_automation(args: argparse.Namespace) -> int:
    from fulcrum.core.automations import compute_next_run, normalize_secret_env_spec
    from fulcrum.core.types import new_id
    import time as _time

    cfg = load_config(args.config)
    subcmd = args.auto_cmd

    if subcmd == "list":
        live = _api_request(cfg, "GET", "/api/automations")
        if live is not None:
            items = live.get("automations") or []
        else:
            store = StateStore(cfg.db_path)
            try:
                items = store.list_automations()
            finally:
                store.close()
        if args.json:
            print(json.dumps({"automations": items}, ensure_ascii=False, indent=2))
            return 0
        if not items:
            print("No automations configured.")
            return 0
        for a in items:
            flag = "enabled" if a.get("enabled") else "disabled"
            spec = a.get("schedule_expr") or a.get("webhook_secret_env") or "-"
            pre = f" precheck={a['precheck_cmd'][:32]}" if a.get("precheck_cmd") else ""
            print(f"[{a['automation_id']}] {a['name']} ({a['trigger_type']}:{spec}, {flag}){pre}")
        return 0

    if subcmd == "add":
        ttype, sched, sec_env = _parse_cli_trigger(args.trigger, args.schedule, args.secret_env)
        name = (args.name or "").strip() or f"{ttype}-automation"
        payload = {
            "name": name,
            "trigger_type": ttype,
            "schedule_expr": sched,
            "webhook_secret_env": sec_env,
            "precheck_cmd": args.precheck or "",
            "precheck_timeout_sec": int(args.precheck_timeout or 60),
            "prompt": args.prompt,
            "agent_id": args.agent or "",
            "profile_id": args.profile or "",
            "item_id": args.item or "",
            "enabled": not bool(args.disabled),
        }
        live = _api_request(cfg, "POST", "/api/automations", payload)
        if live is not None:
            created = live.get("automation", live)
        else:
            if ttype not in ("cron", "interval", "webhook"):
                raise ValueError(f"Invalid trigger_type: {ttype}")
            if ttype in ("cron", "interval") and not sched:
                raise ValueError(f"--schedule (or --trigger {ttype}:<expr>) is required")
            norm_sec = normalize_secret_env_spec(sec_env)
            if ttype == "webhook" and not norm_sec:
                raise ValueError("--secret-env (or --trigger webhook:<ENV_VAR>) is required for webhook trigger")
            now_ts = _time.time()
            next_run = compute_next_run(ttype, sched, now_ts) if payload["enabled"] and ttype in ("cron", "interval") else 0.0
            store = StateStore(cfg.db_path)
            try:
                created = store.upsert_automation(
                    {
                        **payload,
                        "automation_id": new_id("auto"),
                        "webhook_secret_env": norm_sec,
                        "last_run_at": 0.0,
                        "next_run_at": next_run,
                        "created_at": now_ts,
                    }
                )
            finally:
                store.close()
        if args.json:
            print(json.dumps({"ok": True, "automation": created}, ensure_ascii=False, indent=2))
        else:
            print(f"Created automation {created['automation_id']} ({created['name']})")
        return 0

    if subcmd == "run":
        bypass = not bool(args.respect_precheck)
        live = _api_request(
            cfg,
            "POST",
            f"/api/automations/{urllib.parse.quote(args.automation_id, safe='')}/run",
            {"bypass_precheck": bypass},
        )
        if live is None:
            print("Fulcrum server is not running. Start it with `python3 -m fulcrum serve`.", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(live, ensure_ascii=False, indent=2))
        else:
            run = live.get("run") or {}
            print(f"Run {run.get('run_id', '')}: {run.get('status', '')} (exit={run.get('exit_code', 0)}) — {run.get('summary', '')}")
        return 0

    if subcmd == "runs":
        live = _api_request(
            cfg,
            "GET",
            f"/api/automations/{urllib.parse.quote(args.automation_id, safe='')}/runs?limit={int(args.limit)}",
        )
        if live is not None:
            runs = live.get("runs") or []
        else:
            store = StateStore(cfg.db_path)
            try:
                if not store.get_automation(args.automation_id):
                    raise ValueError(f"Automation not found: {args.automation_id}")
                runs = store.list_automation_runs(args.automation_id, limit=int(args.limit))
            finally:
                store.close()
        if args.json:
            print(json.dumps({"runs": runs}, ensure_ascii=False, indent=2))
            return 0
        if not runs:
            print(f"No runs recorded for {args.automation_id}.")
            return 0
        for r in runs:
            print(f"[{r['run_id']}] {r['status']} (exit={r['exit_code']}) — {r['summary']}")
        return 0

    if subcmd == "rm":
        live = _api_request(
            cfg,
            "DELETE",
            f"/api/automations/{urllib.parse.quote(args.automation_id, safe='')}",
        )
        if live is None:
            store = StateStore(cfg.db_path)
            try:
                if not store.delete_automation(args.automation_id):
                    raise ValueError(f"Automation not found: {args.automation_id}")
                live = {"ok": True, "automation_id": args.automation_id}
            finally:
                store.close()
        if args.json:
            print(json.dumps(live, ensure_ascii=False, indent=2))
        else:
            print(f"Removed automation {args.automation_id}")
        return 0

    return 1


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
    if getattr(args, "install_service", False):
        cmd.append("--install-service")
    return subprocess.call(cmd, env={**os.environ, "FULCRUM_BOOTSTRAP_PYTHON": sys.executable})


def cmd_service(args: argparse.Namespace) -> int:
    import subprocess

    action = args.service_cmd
    name = getattr(args, "name", "") or ""
    try:
        if action == "install":
            if args.host is not None:
                args.host = local_web_host(args.host)
            target_cfg = resolve_config_path(args.config)
            if not os.path.exists(target_cfg):
                init_config_file(target_cfg, force=False, with_token=False)
                print(f"Initialized local config at {target_cfg} (mode 0600)")
            cfg = load_config(target_cfg)
            res = install_service(
                cfg,
                host=args.host,
                port=args.port,
                start_now=not bool(args.no_start),
                name=name,
            )
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                print(f"✅ 已安装 Fulcrum 后台服务（{res['manager']}: `{res['label']}`）")
                print(f"   Unit   : {res['unit_path']}")
                print(f"   Config : {res['config_path']}")
                print(f"   Logs   : {res['stdout_log']}")
                if res["started"]:
                    host = local_web_host(args.host or cfg.web_adapter.get("host") or "127.0.0.1")
                    uhost = f"[{host}]" if ":" in host else host
                    port = int(args.port or cfg.web_adapter.get("port") or 7788)
                    print(f"   Web UI : http://{uhost}:{port}")
                else:
                    print("   Status : 已安装（未启动，可运行 `fulcrum service start`）")
            return 0

        if action in ("start", "stop", "restart", "uninstall"):
            res = control_service(action, name=name)
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                verb = {"start": "已启动", "stop": "已停止", "restart": "已重启", "uninstall": "已卸载"}[action]
                print(f"✅ {verb} Fulcrum 后台服务（{res['manager']}: `{res['label']}`）。")
            return 0

        if action == "status":
            cfg = load_config(args.config)
            res = service_status(cfg, name=name)
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                icon = "🟢" if res["running"] else ("🟡" if res["installed"] else "⚪")
                pid_part = f" · PID={res['pid']}" if res["pid"] else ""
                print(f"{icon} Fulcrum Service (`{res['label']}` via {res['manager']}): {res['state']}{pid_part}")
                print(f"   Unit   : {res['unit_path']} ({'installed' if res['installed'] else 'not installed'})")
                print(f"   Stdout : {res['stdout_log']}")
                print(f"   Stderr : {res['stderr_log']}")
            return 0 if res["running"] or not res["installed"] else 1

        if action == "logs":
            cfg = load_config(args.config)
            if args.follow:
                info = read_service_logs(cfg, name=name, lines=args.lines, stderr=bool(args.stderr))
                path = info["path"]
                if not info["exists"]:
                    print(f"日志文件尚未生成：{path}", file=sys.stderr)
                    return 1
                return subprocess.call(["tail", "-n", str(max(1, int(args.lines))), "-f", path])
            res = read_service_logs(cfg, name=name, lines=args.lines, stderr=bool(args.stderr))
            if not res["exists"]:
                print(f"日志文件尚未生成：{res['path']}", file=sys.stderr)
                return 1
            sys.stdout.write(res["content"])
            sys.stdout.flush()
            return 0
    except (OSError, RuntimeError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1
    return 1


def _resolve_chat_prompt(args: argparse.Namespace) -> Optional[str]:
    """Resolves single-shot chat prompt from --prompt-file, -m/--message, positional args, or piped stdin; returns None for REPL."""
    sources = sum(
        bool(x)
        for x in (
            getattr(args, "prompt_file", ""),
            getattr(args, "message_opt", None) is not None,
            bool(getattr(args, "message", None)),
        )
    )
    if sources > 1:
        raise ValueError("请仅使用一种消息输入方式：位置参数、-m/--message 或 --prompt-file。")
    if getattr(args, "prompt_file", ""):
        with open(args.prompt_file, "r", encoding="utf-8") as fh:
            return fh.read()
    if getattr(args, "message_opt", None) is not None:
        return str(args.message_opt)
    pos = list(getattr(args, "message", None) or [])
    if pos:
        if pos == ["-"]:
            return sys.stdin.read()
        return " ".join(pos)
    try:
        is_tty = sys.stdin.isatty()
    except Exception:
        is_tty = True
    if not is_tty:
        return sys.stdin.read()
    return None


def cmd_chat(args: argparse.Namespace) -> int:
    if args.attach and args.standalone:
        print("--attach 与 --standalone 不能同时使用。", file=sys.stderr)
        return 1
    try:
        prompt = _resolve_chat_prompt(args)
    except (OSError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1

    interactive = prompt is None
    if not interactive and not str(prompt).strip():
        # Piped empty stdin exits cleanly; explicit empty -m / file returns error.
        if getattr(args, "message_opt", None) is not None or getattr(args, "prompt_file", "") or getattr(args, "message", None):
            print("消息内容不能为空。", file=sys.stderr)
            return 1
        return 0
    if interactive and args.json:
        print("--json 仅支持单次提问模式（请通过 -m、位置参数、--prompt-file 或管道传入消息）。", file=sys.stderr)
        return 1

    cfg = load_config(args.config)
    target_cfg = resolve_config_path(args.config)
    if not args.attach and not os.path.exists(target_cfg):
        if args.standalone or DaemonChatTransport.probe_health(cfg) is None:
            ensure_standalone_config(target_cfg)
            cfg = load_config(target_cfg)

    session = ChatSession(
        cfg,
        seat_id=args.seat,
        topic_slug=args.topic,
        project_id=getattr(args, "project", "") or "",
        channel_id=args.channel,
        attach=bool(args.attach),
        standalone=bool(args.standalone),
        stream_enabled=not bool(args.no_stream),
        json_mode=bool(args.json),
        no_color=bool(args.no_color),
        timeout=float(args.timeout),
        interactive=interactive,
    )
    try:
        session.open()
    except (OSError, RuntimeError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1
    try:
        if interactive:
            return session.run_repl(history_limit=max(0, int(args.history)))
        return session.run_once(str(prompt))
    finally:
        session.close()


def cmd_gc(args: argparse.Namespace) -> int:
    from fulcrum.core.artifact_gc import gc_stale_artifacts, gc_stale_worktrees

    cfg = load_config(args.config)
    do_wt = bool(args.worktrees) or (not args.worktrees and not args.artifacts)
    do_art = bool(args.artifacts) or (not args.worktrees and not args.artifacts)
    payload = {"worktrees": do_wt, "artifacts": do_art, "dry_run": bool(args.dry_run)}
    res = _api_request(cfg, "POST", "/api/gc", payload)
    if res is None:
        store = StateStore(cfg.db_path)
        try:
            res = {"ok": True, "dry_run": bool(args.dry_run)}
            if do_wt:
                res["worktrees"] = gc_stale_worktrees(
                    cfg.worktrees_root,
                    store=store,
                    max_age_hours=float(args.worktree_max_age_hours or cfg.execution.gc_worktree_max_age_hours),
                    dry_run=bool(args.dry_run),
                )
            if do_art:
                res["artifacts"] = gc_stale_artifacts(
                    cfg.data_dir,
                    store=store,
                    stream_max_age_days=float(args.stream_max_age_days or cfg.execution.gc_stream_max_age_days),
                    dry_run=bool(args.dry_run),
                )
        finally:
            store.close()
    if args.json:
        print(json.dumps(res, ensure_ascii=False, indent=2))
    else:
        tag = "[DRY-RUN] " if res.get("dry_run") else ""
        wt = res.get("worktrees")
        art = res.get("artifacts")
        if wt is not None:
            print(f"{tag}Worktrees GC: scanned={wt['scanned']} · removed={len(wt['removed'])} · skipped={len(wt['skipped'])}")
        if art is not None:
            print(f"{tag}Artifacts GC: removed={art['removed_count']} · freed={art['freed_bytes']} bytes")
    return 0


def cmd_waves(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    if args.waves_cmd == "list":
        qs = urllib.parse.urlencode(
            {
                "include_done": "1" if args.all else "0",
                **({"project_id": args.project} if args.project else {}),
            }
        )
        live = _api_request(cfg, "GET", f"/api/waves?{qs}")
        if live is not None:
            waves = live.get("waves") or []
        else:
            store = StateStore(cfg.db_path)
            try:
                waves = store.list_project_waves(project_id=args.project or None, include_done=bool(args.all))
            finally:
                store.close()
        if args.json:
            print(json.dumps({"waves": waves}, ensure_ascii=False, indent=2))
            return 0
        if not waves:
            print("No project waves found.")
            return 0
        for w in waves:
            print(f"[{w['project_id']}/{w['wave_id']}] ({w['status']}) repo={w['repo'] or '-'} — {w['title']}")
        return 0

    if args.waves_cmd == "upsert":
        body = {
            "project_id": args.project,
            "wave_id": args.wave,
            "repo": args.repo,
            "title": args.title,
            "status": args.status,
            "branch": args.branch,
            "pr_url": args.pr_url,
            "note": args.note,
        }
        live = _api_request(cfg, "POST", "/api/waves", body)
        if live is None:
            store = StateStore(cfg.db_path)
            try:
                wave = store.upsert_project_wave(**body)
            finally:
                store.close()
            live = {"ok": True, "wave": wave}
        print(json.dumps(live, ensure_ascii=False, indent=2))
        return 0

    if args.waves_cmd == "done":
        body = {"project_id": args.project, "wave_id": args.wave, "repo": args.repo, "note": args.note}
        live = _api_request(cfg, "POST", "/api/waves/done", body)
        if live is None:
            store = StateStore(cfg.db_path)
            try:
                updated = store.mark_project_wave_done(args.project, args.wave, repo=(args.repo or None), note=args.note)
            finally:
                store.close()
            live = {"ok": True, "updated": updated}
        print(json.dumps(live, ensure_ascii=False))
        return 0

    return 1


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

    p_chat = sub.add_parser("chat", help="Interactive terminal REPL or single-shot CLI chat with Fulcrum Leaders")
    p_chat.add_argument("message", nargs="*", help="Optional single-shot prompt (use '-' to read from stdin; omit for REPL)")
    p_chat.add_argument("-m", "--message", dest="message_opt", metavar="TEXT", default=None, help="Single-shot message to send")
    p_chat.add_argument("--prompt-file", default="", help="Read single-shot prompt from a UTF-8 file")
    p_chat.add_argument("--seat", default="", help="Target seat ID (default: chief)")
    p_chat.add_argument("--topic", default="", help="Route to Layer 2 topic Leader shard (owner:topic:<slug>)")
    p_chat.add_argument("--project", default="", help="Route to a registered Project workspace shard (owner:project:<id>)")
    p_chat.add_argument("--channel", default="", help="Custom channel ID (default: cli:<seat>; use web:chief to sync with Web UI)")
    p_chat.add_argument("--attach", action="store_true", help="Require a running `fulcrum serve` daemon (fail if offline)")
    p_chat.add_argument("--standalone", action="store_true", help="Run an embedded in-process kernel without connecting to `fulcrum serve`")
    p_chat.add_argument("--no-stream", action="store_true", help="Hide real-time thinking/tool_use progress lines")
    p_chat.add_argument("--history", type=int, default=0, help="Show last N messages from current channel when entering REPL")
    p_chat.add_argument("--timeout", type=float, default=600.0, help="Per-turn reply timeout in seconds (default: 600)")
    p_chat.add_argument("--json", action="store_true", help="Emit structured JSON output in single-shot mode")
    p_chat.add_argument("--no-color", action="store_true", help="Disable ANSI color formatting")
    p_chat.set_defaults(func=cmd_chat)

    p_st = sub.add_parser("status", help="Show live fleet, gateway, and pending decision status")
    p_st.add_argument("--json", action="store_true")
    p_st.set_defaults(func=cmd_status)

    p_board = sub.add_parser("board", help="Show 3-layer real-time workbench board (/board)")
    p_board.add_argument("--json", action="store_true")
    p_board.set_defaults(func=cmd_board)

    p_team = sub.add_parser("team", help="Show Leader -> Worker ownership hierarchy tree (/team)")
    p_team.add_argument("--json", action="store_true")
    p_team.set_defaults(func=cmd_team)

    p_done = sub.add_parser("done", help="Show today's autonomous closure ledger (/done)")
    p_done.add_argument("--json", action="store_true")
    p_done.set_defaults(func=cmd_done)

    p_leaders = sub.add_parser("leaders", help="Inspect and control Layer 2 multi-instance Leader shards")
    lsub = p_leaders.add_subparsers(dest="leaders_cmd", required=True)

    p_llist = lsub.add_parser("list", help="List Layer 2 Leader shards and pool capacity")
    p_llist.add_argument("--all", action="store_true", help="Include stopped shards persisted in SQLite")
    p_llist.add_argument("--json", action="store_true")
    p_llist.set_defaults(func=cmd_leaders)

    p_lstop = lsub.add_parser("stop", help="Stop a non-resident Leader shard or abort active turns on resident shard")
    p_lstop.add_argument("leader_key", help="Target leader key (e.g. owner:topic:alpha or owner:main)")
    p_lstop.add_argument("--json", action="store_true")
    p_lstop.set_defaults(func=cmd_leaders)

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

    p_agents = sub.add_parser("agents", help="List and probe registered Agent CLI adapters")
    asub = p_agents.add_subparsers(dest="agents_cmd", required=True)

    p_alist = asub.add_parser("list", help="List registered Agent CLI adapters and their configuration")
    p_alist.add_argument("--json", action="store_true")
    p_alist.set_defaults(func=cmd_agents)

    p_aprobe = asub.add_parser("probe", help="Probe registered Agent CLI adapters for live readiness")
    p_aprobe.add_argument("--agent", default="", help="Probe a specific agent ID (default: all registered)")
    p_aprobe.add_argument("--timeout", type=float, default=15.0, help="Per-CLI probe timeout in seconds")
    p_aprobe.add_argument("--json", action="store_true")
    p_aprobe.set_defaults(func=cmd_agents)

    p_project = sub.add_parser("project", help="Manage registered Projects & multi-workspace directories")
    projsub = p_project.add_subparsers(dest="project_cmd", required=True)

    p_plist = projsub.add_parser("list", help="List registered projects and their bound workspaces")
    p_plist.add_argument("--json", action="store_true")
    p_plist.set_defaults(func=cmd_project)

    p_pshow = projsub.add_parser("show", help="Show details of a registered project")
    p_pshow.add_argument("project_id")
    p_pshow.add_argument("--json", action="store_true")
    p_pshow.set_defaults(func=cmd_project)

    p_padd = projsub.add_parser("add", help="Register or update a project with its primary workspace path")
    p_padd.add_argument("project_id", help="Short project slug (e.g. fulcrum, doppel)")
    p_padd.add_argument("path", help="Local directory or Git repository path")
    p_padd.add_argument("--name", default="", help="Human-friendly display name")
    p_padd.add_argument("--label", default="", help="Label for the primary workspace")
    p_padd.add_argument("--desc", default="", help="Short description of the project")
    p_padd.add_argument("--notes", default="", help="Project-specific engineering guidelines or caveats")
    p_padd.add_argument("--readonly", action="store_true", help="Mark primary workspace read-only")
    p_padd.add_argument("--branch", default="", help="Default Git base branch (e.g. master or main)")
    p_padd.add_argument("--agent", default="", help="Default Agent CLI for this project (claude / codex)")
    p_padd.add_argument("--domain", action="append", default=[], help="Default domain checklist (repeatable)")
    p_padd.add_argument("--check", action="append", default=[], help="Default required_checks command (repeatable)")
    p_padd.add_argument("--json", action="store_true")
    p_padd.set_defaults(func=cmd_project)

    p_padd_dir = projsub.add_parser("add-dir", help="Bind an additional directory or Git repository to a project")
    p_padd_dir.add_argument("project_id")
    p_padd_dir.add_argument("path")
    p_padd_dir.add_argument("--label", default="")
    p_padd_dir.add_argument("--readonly", action="store_true", help="Bind directory as read-only reference")
    p_padd_dir.add_argument("--primary", action="store_true", help="Promote this directory as primary workspace")
    p_padd_dir.add_argument("--branch", default="", help="Default Git base branch")
    p_padd_dir.add_argument("--json", action="store_true")
    p_padd_dir.set_defaults(func=cmd_project)

    p_prm_dir = projsub.add_parser("rm-dir", help="Unbind a workspace directory from a project")
    p_prm_dir.add_argument("project_id")
    p_prm_dir.add_argument("target", help="Workspace path or label")
    p_prm_dir.add_argument("--json", action="store_true")
    p_prm_dir.set_defaults(func=cmd_project)

    p_prm = projsub.add_parser("rm", help="Remove a project from Fulcrum config (never deletes files on disk)")
    p_prm.add_argument("project_id")
    p_prm.add_argument("--json", action="store_true")
    p_prm.set_defaults(func=cmd_project)

    p_worker = sub.add_parser("worker", help="Spawn, inspect, and manage dynamic worker CLI instances")
    wsub = p_worker.add_subparsers(dest="worker_cmd", required=True)

    p_wspawn = wsub.add_parser("spawn", help="Spawn a dynamic worker instance for a task")
    p_wspawn.add_argument("--agent", default="", help="Target agent CLI (e.g. claude, codex, gemini)")
    p_wspawn.add_argument("--model", default="", help="Model override")
    p_wspawn.add_argument("--effort", default="", help="Reasoning effort override (e.g. low, medium, high)")
    p_wspawn.add_argument("--profile", default="", help="Reusable worker profile preset ID")
    p_wspawn.add_argument("--mode", choices=["read", "write"], default="", help="Alias for --exec-mode: read (bypasses write quota) or write")
    p_wspawn.add_argument("--topic", default="", help="TopicCoordinator key for read dedup or write lock")
    p_wspawn.add_argument("--leader", default="", help="Owning Layer 2 Leader key (e.g. owner:main or owner:topic:alpha)")
    p_wspawn.add_argument("--keep-open", action="store_true", help="Protect instance from idle reclamation")
    p_wspawn.add_argument("--worktree", default="", help="Worktree strategy: none | inherit_goal | new_child | existing_path")
    p_wspawn.add_argument("--repo", default="", help="Git repository name or absolute path")
    p_wspawn.add_argument("--branch", default="", help="Target git branch")
    p_wspawn.add_argument("--workspace", default="", help="Working directory override")
    p_wspawn.add_argument("--project", default="", help="Target registered project ID")
    p_wspawn.add_argument("--link-project", action="append", default=[], help="Additional linked project ID (repeatable; multi-repo worktree isolation)")
    p_wspawn.add_argument("--permission-mode", default="", help="Permission mode override")
    _add_role_prompt_arguments(p_wspawn)
    p_wspawn.add_argument("--task-id", default="")
    p_wspawn.add_argument("--title", default="")
    p_wspawn.add_argument("--prompt", default="")
    p_wspawn.add_argument("--prompt-file", default="")
    p_wspawn.add_argument("--no-callback", action="store_true")
    p_wspawn.add_argument("--json", action="store_true")
    p_wspawn.set_defaults(func=cmd_worker)

    p_wlist = wsub.add_parser("list", help="List dynamic worker instances")
    p_wlist.add_argument("--all", action="store_true", help="Include released instances")
    p_wlist.add_argument("--agent", default="", help="Filter by agent ID")
    p_wlist.add_argument("--status", default="", help="Filter by instance status")
    p_wlist.add_argument("--project", default="", help="Filter by project ID")
    p_wlist.add_argument("--limit", type=int, default=50)
    p_wlist.add_argument("--json", action="store_true")
    p_wlist.set_defaults(func=cmd_worker)

    p_wread = wsub.add_parser("read", help="Read status, last output, and stream events of a worker instance")
    p_wread.add_argument("instance_id")
    p_wread.add_argument("--since", type=int, default=0, help="Event offset to read from")
    p_wread.add_argument("--json", action="store_true")
    p_wread.set_defaults(func=cmd_worker)

    p_wwatch = wsub.add_parser("watch", help="Live-tail a worker's progress, health signals, and stream events")
    p_wwatch.add_argument("instance_id")
    p_wwatch.add_argument("--interval", type=float, default=1.5, help="Poll interval in seconds (default: 1.5)")
    p_wwatch.add_argument("--once", action="store_true", help="Print current snapshot once and exit")
    p_wwatch.add_argument("--json", action="store_true")
    p_wwatch.set_defaults(func=cmd_worker)

    p_wguide = wsub.add_parser("guide", help="Send direct guidance to a running or paused worker instance")
    p_wguide.add_argument("instance_id")
    p_wguide.add_argument("instruction", help="Guidance text to inject or steer with")
    p_wguide.add_argument(
        "--mode",
        choices=["auto", "live_inject", "interrupt_resume", "followup"],
        default="auto",
        help="Steering mode (default: auto)",
    )
    p_wguide.add_argument("-i", "--interrupt", action="store_true", help="Shorthand for --mode interrupt_resume")
    p_wguide.add_argument("--json", action="store_true")
    p_wguide.set_defaults(func=cmd_worker)

    p_wstop = wsub.add_parser("stop", help="Stop a running worker instance")
    p_wstop.add_argument("instance_id")
    p_wstop.add_argument("--json", action="store_true")
    p_wstop.set_defaults(func=cmd_worker)

    p_wrel = wsub.add_parser("release", help="Stop and release a worker instance")
    p_wrel.add_argument("instance_id")
    p_wrel.add_argument("--json", action="store_true")
    p_wrel.set_defaults(func=cmd_worker)

    p_wko = wsub.add_parser("keep-open", help="Toggle keep-open protection on a worker instance")
    p_wko.add_argument("instance_id")
    p_wko.add_argument("--off", action="store_true", help="Disable keep-open so idle reclamation can run")
    p_wko.add_argument("--json", action="store_true")
    p_wko.set_defaults(func=cmd_worker)

    p_dp = sub.add_parser("dispatch", help="Dispatch a work order to a dynamic worker instance")
    p_dp.add_argument("--worker", default="auto", help="Legacy worker/profile selector (default: auto)")
    p_dp.add_argument("--agent", default="", help="Target agent CLI (e.g. claude, codex, gemini)")
    p_dp.add_argument("--model", default="", help="Model override")
    p_dp.add_argument("--effort", default="", help="Effort override")
    p_dp.add_argument("--profile", default="", help="Worker profile preset ID")
    p_dp.add_argument("--worktree", default="", help="Worktree strategy: none | inherit_goal | new_child | existing_path")
    p_dp.add_argument("--keep-open", action="store_true")
    p_dp.add_argument("--task-id", default="")
    p_dp.add_argument("--title", required=True)
    p_dp.add_argument("--repo", default="")
    p_dp.add_argument("--branch", default="")
    p_dp.add_argument("--project", default="", help="Target registered project ID")
    p_dp.add_argument("--link-project", action="append", default=[], help="Additional linked project ID (repeatable)")
    _add_role_prompt_arguments(p_dp)
    p_dp.add_argument("--prompt", default="")
    p_dp.add_argument("--prompt-file", default="")
    p_dp.add_argument("--no-callback", action="store_true")
    p_dp.set_defaults(func=cmd_dispatch)

    p_pr = sub.add_parser("prompts", help="Inspect role-based prompt catalog and dry-run rendered worker prompts")
    psub = p_pr.add_subparsers(dest="prompts_cmd", required=True)

    p_pr_list = psub.add_parser("list", help="List built-in/custom roles, domain checklists, tier policies, and profiles")
    p_pr_list.add_argument("--json", action="store_true")
    p_pr_list.set_defaults(func=cmd_prompts)

    p_pr_prev = psub.add_parser("preview", help="Dry-run resolve and render the exact layered worker prompt without spawning")
    p_pr_prev.add_argument("--profile", default="", help="Worker profile preset ID")
    p_pr_prev.add_argument("--agent", default="", help="Target agent CLI (e.g. claude, codex, gemini)")
    p_pr_prev.add_argument("--permission-mode", default="", help="Base permission mode override")
    p_pr_prev.add_argument("--session-scope", default="owner", help="Session scope: owner | external_readonly")
    p_pr_prev.add_argument("--has-repo", action="store_true", help="Simulate repository context (affects exec_mode=auto)")
    p_pr_prev.add_argument("--full", action="store_true", help="Show full system prompt including base prompt")
    _add_role_prompt_arguments(p_pr_prev)
    p_pr_prev.add_argument("--json", action="store_true")
    p_pr_prev.set_defaults(func=cmd_prompts)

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

    p_auto = sub.add_parser("automation", help="Manage declarative cron, interval, and webhook automations")
    autosub = p_auto.add_subparsers(dest="auto_cmd", required=True)

    p_alist_auto = autosub.add_parser("list", help="List configured automations")
    p_alist_auto.add_argument("--json", action="store_true")
    p_alist_auto.set_defaults(func=cmd_automation)

    p_aadd = autosub.add_parser("add", help="Create a cron, interval, or webhook automation")
    p_aadd.add_argument("--name", default="", help="Human-friendly automation name")
    p_aadd.add_argument(
        "--trigger",
        required=True,
        help="Trigger type or shorthand: cron|interval|webhook or cron:<expr>|interval:<expr>|webhook:<ENV>",
    )
    p_aadd.add_argument("--schedule", default="", help="5-field cron expression or interval (e.g. 5m, 60s)")
    p_aadd.add_argument("--secret-env", default="", help="Env var name or ${ENV_VAR} for webhook signing secret")
    p_aadd.add_argument("--precheck", default="", help="Shell precheck command (non-zero skips with 0 LLM tokens)")
    p_aadd.add_argument("--precheck-timeout", type=int, default=60, help="Precheck timeout in seconds (default: 60)")
    p_aadd.add_argument("--prompt", required=True, help="Prompt dispatched when automation fires")
    p_aadd.add_argument("--agent", default="", help="Optional target agent CLI ID")
    p_aadd.add_argument("--profile", default="", help="Optional worker profile ID")
    p_aadd.add_argument("--item", default="", help="Optional linked triage Item ID")
    p_aadd.add_argument("--disabled", action="store_true", help="Create in disabled state")
    p_aadd.add_argument("--json", action="store_true")
    p_aadd.set_defaults(func=cmd_automation)

    p_arun = autosub.add_parser("run", help="Trigger an automation immediately")
    p_arun.add_argument("automation_id")
    p_arun.add_argument("--respect-precheck", action="store_true", help="Run precheck instead of bypassing it")
    p_arun.add_argument("--json", action="store_true")
    p_arun.set_defaults(func=cmd_automation)

    p_aruns = autosub.add_parser("runs", help="List recent runs for an automation")
    p_aruns.add_argument("automation_id")
    p_aruns.add_argument("--limit", type=int, default=20)
    p_aruns.add_argument("--json", action="store_true")
    p_aruns.set_defaults(func=cmd_automation)

    p_arm = autosub.add_parser("rm", help="Delete an automation and its run history")
    p_arm.add_argument("automation_id")
    p_arm.add_argument("--json", action="store_true")
    p_arm.set_defaults(func=cmd_automation)

    p_doc = sub.add_parser("doctor", help="Check local environment readiness")
    p_doc.set_defaults(func=cmd_doctor)

    p_gc = sub.add_parser("gc", help="Run 5-gate stale worktree GC and tiered run-artifact GC")
    p_gc.add_argument("--dry-run", action="store_true", help="Report candidates without deleting files")
    p_gc.add_argument("--worktrees", action="store_true", help="Only run stale Git worktree GC")
    p_gc.add_argument("--artifacts", action="store_true", help="Only run tiered run-artifact GC")
    p_gc.add_argument("--worktree-max-age-hours", type=float, default=None)
    p_gc.add_argument("--stream-max-age-days", type=float, default=None)
    p_gc.add_argument("--json", action="store_true")
    p_gc.set_defaults(func=cmd_gc)

    p_waves = sub.add_parser("waves", help="Manage multi-repo project wave ledgers (/waves)")
    wvsub = p_waves.add_subparsers(dest="waves_cmd", required=True)
    p_wv_list = wvsub.add_parser("list", help="List project waves")
    p_wv_list.add_argument("--project", default="")
    p_wv_list.add_argument("--all", action="store_true", help="Include completed/cancelled waves")
    p_wv_list.add_argument("--json", action="store_true")
    p_wv_list.set_defaults(func=cmd_waves)

    p_wv_up = wvsub.add_parser("upsert", help="Create or update a project wave entry")
    p_wv_up.add_argument("--project", required=True)
    p_wv_up.add_argument("--wave", required=True)
    p_wv_up.add_argument("--repo", default="")
    p_wv_up.add_argument("--title", default="")
    p_wv_up.add_argument("--status", default="in_progress", choices=["planned", "in_progress", "blocked", "done", "cancelled"])
    p_wv_up.add_argument("--branch", default="")
    p_wv_up.add_argument("--pr-url", default="")
    p_wv_up.add_argument("--note", default="")
    p_wv_up.set_defaults(func=cmd_waves)

    p_wv_done = wvsub.add_parser("done", help="Mark a project wave as done")
    p_wv_done.add_argument("--project", required=True)
    p_wv_done.add_argument("--wave", required=True)
    p_wv_done.add_argument("--repo", default="")
    p_wv_done.add_argument("--note", default="")
    p_wv_done.set_defaults(func=cmd_waves)

    p_svc = sub.add_parser("service", help="Manage OS-native background daemon (macOS launchd / Linux systemd --user)")
    ssub = p_svc.add_subparsers(dest="service_cmd", required=True)

    p_sinst = ssub.add_parser("install", help="Install and start Fulcrum as a login background service")
    p_sinst.add_argument("--host", default=None, help="Local Web listener override (loopback only)")
    p_sinst.add_argument("--port", type=int, default=None, help="Local Web port override")
    p_sinst.add_argument("--no-start", action="store_true", help="Write service definition without starting immediately")
    p_sinst.add_argument("--name", default="", help="Optional instance suffix for multiple isolated services")
    p_sinst.add_argument("--json", action="store_true")
    p_sinst.set_defaults(func=cmd_service)

    for s_action, s_help in (
        ("start", "Start the installed Fulcrum background service"),
        ("stop", "Stop the running Fulcrum background service"),
        ("restart", "Restart the Fulcrum background service"),
        ("uninstall", "Stop and remove the Fulcrum background service definition"),
        ("status", "Show status, PID, unit path, and log files of the background service"),
    ):
        p_sa = ssub.add_parser(s_action, help=s_help)
        p_sa.add_argument("--name", default="", help="Optional instance suffix")
        p_sa.add_argument("--json", action="store_true")
        p_sa.set_defaults(func=cmd_service)

    p_slogs = ssub.add_parser("logs", help="View stdout/stderr logs of the background service")
    p_slogs.add_argument("--lines", "-n", type=int, default=80, help="Number of trailing lines to show (default: 80)")
    p_slogs.add_argument("--stderr", action="store_true", help="Show stderr log instead of stdout log")
    p_slogs.add_argument("--follow", "-f", action="store_true", help="Follow log output continuously")
    p_slogs.add_argument("--name", default="", help="Optional instance suffix")
    p_slogs.set_defaults(func=cmd_service)

    p_setup = sub.add_parser("setup", help="Interactive bootstrap wizard (install Claude Code/Codex/Gemini, pool, gateways, service)")
    p_setup.add_argument("--runtime", choices=["claude", "codex", "gemini", "both", "all", "skip"], default=None)
    p_setup.add_argument("--workers", type=int, default=None, help="0 (Solo Chief) to 8 max concurrent workers")
    p_setup.add_argument("--workspace", default=None)
    p_setup.add_argument("--skip-install", action="store_true")
    p_setup.add_argument("--non-interactive", action="store_true")
    p_setup.add_argument("--install-service", action="store_true", help="Install OS background service after bootstrap")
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

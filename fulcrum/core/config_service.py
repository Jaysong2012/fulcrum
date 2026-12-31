"""Unified configuration, gateway mutation, and L2 config-approval service for FulcrumKernel."""

from __future__ import annotations

import copy
import json
import os
import re
from typing import Any, Dict, Iterable, List, Optional, Set

from fulcrum.config import (
    DEFAULT_WORKER_ROLE,
    AgentCliConfig,
    AgentSeatConfig,
    ExecutionConfig,
    FulcrumConfig,
    WorkerProfileConfig,
    build_workers_by_count,
    config_from_dict,
    legacy_provider_name,
    normalize_agent_id,
    persist_config,
    run_preflight_checks,
    write_json_secure,
)
from fulcrum.core.config_changes import (
    BUILTIN_AGENTS,
    config_document,
    prepare_changes,
    public_value,
    revision,
    validate_ready,
)
from fulcrum.core.guardrails import (
    VALID_PERMISSION_MODES,
    check_protected_file_path,
    collect_protected_paths,
    normalize_permission_mode,
    normalize_session_scope,
)
from fulcrum.core.projects import (
    ProjectConfig,
    ProjectWorkspaceConfig,
    collect_project_repo_lookup,
    derive_unique_project_id,
    inspect_workspace_git,
    normalize_project_id,
    normalize_workspace_access,
    parse_projects_dict,
    validate_project_path,
)
from fulcrum.core.role_prompts import validate_profile_role_fields
from fulcrum.core.native_cli import apply_native_clis, discover_native_clis
from fulcrum.core.runtime import effective_permission_mode, effective_runtime_provider
from fulcrum.core.setup import configure_quick_start, prepare_gateway_runtimes, quick_gateway
from fulcrum.core.types import OutboundMessage, new_id
from fulcrum.core.worktree import WorktreeManager


class ConfigService:
    """
    Single owner of all runtime configuration mutations (Quick Setup, Web Settings form,
    Gateway pool CRUD, and conversational L2-approved config changes).
    Always acquires locks in the canonical order: _setup_lock -> _dispatch_lock -> gateway._lock.
    """

    def __init__(self, kernel: Any) -> None:
        self.kernel = kernel

    def _require_owner_scope(self, session_scope: str = "owner", *, source_task_id: str = "") -> None:
        if normalize_session_scope(session_scope) == "external_readonly":
            raise PermissionError("external_readonly session is not permitted to modify configuration.")
        if source_task_id:
            origin = self.kernel.store.get_session(source_task_id)
            if origin is not None and normalize_session_scope(getattr(origin, "session_scope", "owner")) == "external_readonly":
                raise PermissionError("external_readonly session is not permitted to modify configuration.")

    def _validate_worker_removals(self, removed: Set[str]) -> None:
        if not removed:
            return
        if any(not self.kernel.seat_available(wid) for wid in removed):
            raise ValueError("将移除的工作席位仍有任务，请等任务完成后再调整。")
        if any(
            j.get("worker") in removed and j["status"] == "queued"
            for g in self.kernel.store.list_goals(("working",))
            for j in g["tasks"]
        ):
            raise ValueError("将移除的工作席位还有待执行工单。")

    def _close_seat_sessions(self, seat_ids: Iterable[str]) -> None:
        affected = set(seat_ids)
        for active in self.kernel.active_sessions():
            if active.seat_id in affected:
                active.sticky_closed = True
        for sid in affected:
            self.kernel.store.mark_seat_sessions_closed(sid)

    def _publish_config_events(self) -> Dict[str, Any]:
        pf = self.preflight()
        self.kernel.event_bus.publish("preflight.updated", pf)
        self.kernel.event_bus.publish("fleet.updated", self.kernel.fleet_snapshot(pf))
        return pf

    def preflight(self, seat: Optional[AgentSeatConfig] = None) -> Dict[str, Any]:
        cfg = self.kernel.config
        result = run_preflight_checks(cfg, seat)
        gateway = quick_gateway(cfg)
        result["settings"]["quick_gateway"] = {
            "base_url": gateway.base_url if gateway else "",
            "configured": bool(gateway and gateway.configured),
            "model": gateway.model if gateway else "",
            "protocols": gateway.protocols if gateway else [],
        }
        return result

    def detect_native(self):
        k = self.kernel
        with k._setup_lock:
            with k._dispatch_lock:
                if not k.config.can_detect_native or k.reload_requested.is_set():
                    raise ValueError("请使用已配置的网关，或等待配置重载完成。")
                doc = config_document(k.config)
                before = revision(doc)
                runtime = dict(k.config.runtime)
            verified = discover_native_clis(runtime)
            with k._dispatch_lock, k.gateway._lock:
                if k.reload_requested.is_set() or before != revision(config_document(k.config)):
                    raise ValueError("检测期间配置已变化，请重试。")
                apply_native_clis(doc["runtime"], verified)
                if verified:
                    for gateway in doc["gateways"]["pool"]:
                        gateway["api_key"] = ""
                cfg = config_from_dict(k.config.config_path, doc)
                if verified:
                    os.makedirs(cfg.workspace_root, mode=0o700, exist_ok=True)
                if revision(doc) == before:
                    return self.preflight()
                write_json_secure(cfg.config_path, doc)
                k.config.gateway_pool = cfg.gateway_pool
                k.config.runtime = cfg.runtime
                k.config.stored_raw = cfg.stored_raw
                k.config.raw = cfg.raw
                self._close_seat_sessions(s.id for s in cfg.all_seats())
                return self._publish_config_events()

    def quick_setup(self, base_url: str, api_key: str, model: str, protocols=None, *, session_scope: str = "owner") -> Dict[str, Any]:
        self._require_owner_scope(session_scope)
        return configure_quick_start(self.kernel, base_url, api_key, model, protocols)

    def save_gateway(self, *, protocols=None, expected=None, session_scope: str = "owner", **fields):
        self._require_owner_scope(session_scope)
        k = self.kernel
        with k._setup_lock:
            with k._dispatch_lock, k.gateway._lock:
                if k.reload_requested.is_set():
                    raise ValueError("正在切换配置，请稍后重试。")
                before = revision(config_document(k.config))
                if expected is not None and before != expected:
                    raise ValueError("配置已变化，请刷新后重试。")
            paths = prepare_gateway_runtimes(k.config, protocols) if protocols is not None else {}
            with k._dispatch_lock, k.gateway._lock:
                if revision(config_document(k.config)) != before:
                    raise ValueError("准备 CLI 期间配置已变化，请刷新后重试。")
                previous = k.config.gateways.get(fields.get("gateway_id", "").lower())
                was_native = k.config.native_providers
                engines = {s.id: effective_runtime_provider(k.config, s) for s in k.config.all_seats()}
                profile = k.gateway.upsert_gateway(protocols=protocols, runtime_paths=paths, **fields)
                stale_seats = []
                for seat in k.config.all_seats():
                    engine = effective_runtime_provider(k.config, seat)
                    changed_gateway = (
                        previous and previous != profile and previous.supports(engine)
                        and seat.gateway_id in ("", profile.id)
                    )
                    if engine != engines[seat.id] or changed_gateway or (engine in was_native and not k.config.native_providers):
                        stale_seats.append(seat.id)
                self._close_seat_sessions(stale_seats)
                self._publish_config_events()
                return profile

    def delete_gateway(self, gateway_id: str, *, session_scope: str = "owner") -> None:
        self._require_owner_scope(session_scope)
        k = self.kernel
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            previous = k.config.gateways.get(gateway_id)
            k.gateway.delete_gateway(gateway_id)
            stale_seats = []
            for seat in k.config.all_seats():
                engine = effective_runtime_provider(k.config, seat)
                if seat.gateway_id in ("", gateway_id) and (not previous or previous.supports(engine)):
                    stale_seats.append(seat.id)
            self._close_seat_sessions(stale_seats)
            self._publish_config_events()

    def apply_config_changes(
        self,
        changes,
        *,
        source_task_id: str = "",
        goal=None,
        approval=None,
        private=None,
        runtime_paths=None,
        reply_metadata=None,
        session_scope: str = "owner",
    ) -> str:
        self._require_owner_scope(session_scope, source_task_id=source_task_id)
        k = self.kernel
        # Serialize against both the Web settings form and the gateway pool editor.
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            before = config_document(k.config)
            doc, cfg, sensitive, inputs, restart = prepare_changes(k.config, changes, private)
            summary = "\n".join(
                f"{key} = {json.dumps(public_value(key, v), ensure_ascii=False)}" for key, v in changes.items()
            )
            for gateway in cfg.gateway_pool:
                old = k.config.gateways.get(gateway.id)
                if old and not old.matches_destination(gateway.base_url, gateway.proxy) and old.extra_env:
                    summary += f"\n网关 {gateway.id} 的新地址或代理仅使用本次指定的网关环境变量。"
            if sensitive and approval is None:
                description = summary
                if restart:
                    description += "\n会重启服务以加载新设置。更改数据目录会切换到该目录的运行记录。"
                link = {
                    "kind": "config_change",
                    "revision": revision(before),
                    "changes": changes,
                    "private_fields": inputs,
                }
                if goal is not None:
                    goal["decisions"].append(
                        dict(
                            id=new_id("request"),
                            kind="authorization",
                            status="pending",
                            question=description,
                            recommend="应用上列配置",
                            config_change=link,
                        )
                    )
                    goal["status"] = "waiting"
                    return "等待负责人授权。"
                decision = k.decisions.ask_l2(
                    title="授权修改内核配置",
                    question=description,
                    source_task_id=source_task_id,
                    recommend="应用上列配置",
                    links=[link],
                )
                if reply_metadata is not None:
                    reply_metadata["decision_id"] = decision.decision_id
                    return "这项配置需要你授权。\n" + description
                return f"请在「决策与授权」审阅变更（{decision.decision_id}）。\n" + summary
            if approval is not None and revision(before) != approval:
                raise ValueError("配置自提案后已变化，请让助理根据当前设置重新提出修改。")
            if inputs and private is None:
                raise ValueError("请在 Web 授权卡中填写私密值。")
            removed = {w.id for w in k.config.workers} - {w.id for w in cfg.workers}
            self._validate_worker_removals(removed)
            if restart and (
                k.has_active_work()
                or k.store.list_goals(("queued", "working", "running"))
            ):
                raise ValueError("配置需要重启服务，请在活动任务结束后签批。")
            if runtime_paths:
                doc["runtime"].update(runtime_paths)
                cfg.runtime.update(runtime_paths)
                cfg.stored_raw["runtime"].update(runtime_paths)
            validate_ready(k.config, cfg)
            write_json_secure(cfg.config_path, doc)
            if restart:
                k.reload_previous = before
                k.reload_fields = tuple(changes)
                k.reload_requested.set()
            else:
                # Warm processes keep their startup prompt, environment and gateway; refresh them on the next turn.
                self._close_seat_sessions(s.id for s in k.config.all_seats())
                cfg.web_adapter = k.config.web_adapter
                k.config.__dict__.update(cfg.__dict__)
                k._config_version = getattr(k, "_config_version", 0) + 1
                self._sync_worker_pool(cfg)
                k.worktrees = WorktreeManager(
                    cfg.workspace_root,
                    cfg.worktrees_root,
                    project_roots=collect_project_repo_lookup(cfg.projects),
                )
                if "gateway_mode" in changes:
                    k.gateway.set_mode(changes["gateway_mode"])
                elif before["gateways"]["pool"] != doc["gateways"]["pool"]:
                    pinned = k.gateway.status_dict()["mode"]
                    k.gateway.set_mode(
                        pinned
                        if pinned.startswith("pin:")
                        and any(pinned == "pin:" + g.id and g.configured for g in cfg.gateway_pool)
                        else "auto"
                    )
                self._close_seat_sessions(removed)
                k._drain_pending_dispatches()
                k.goals.wake.set()
                self._publish_config_events()
            k.decisions.log_l1(title="更新内核配置", action=summary, reason="负责人在助理对话中提出修改")
            result_msg = ("配置已保存，正在重新加载服务：" if restart else "配置已保存，新任务将使用以下设置：") + "\n" + summary
        if not restart and removed:
            for rid in removed:
                k.runtime.stop_seat(rid)
        return result_msg

    def resolve_config_decision(self, item, change, *, private=None, **answer):
        k = self.kernel
        paths = {}
        decision_id = item.decision_id
        if item.status == "pending" and answer.get("status", "resolved") == "resolved":
            selected = [
                p
                for key, values in change["changes"].items()
                if re.fullmatch(r"gateways\.pool\.[^.]+\.protocols", key)
                for p in values
            ]
            if selected:
                with k._setup_lock:
                    with k._dispatch_lock, k.gateway._lock:
                        if revision(config_document(k.config)) != change["revision"]:
                            raise ValueError("配置自提案后已变化，请让助理根据当前设置重新提出修改。")
                        _, candidate, _, inputs, _ = prepare_changes(k.config, change["changes"], private)
                        if inputs and private is None:
                            raise ValueError("请在 Web 授权卡中填写私密值。")
                    paths = prepare_gateway_runtimes(candidate, selected)
        with k._dispatch_lock:
            item = k.store.get_decision(decision_id)
            if item.status != "pending":
                raise ValueError("此配置变更已经签批。")
            origin_id = next((v["source_task_id"] for v in item.links if v.get("source_task_id")), "")
            origin = k.store.get_session(origin_id) if origin_id else None
            if answer.get("status", "resolved") == "resolved":
                answer["resolution"] = self.apply_config_changes(
                    change["changes"],
                    approval=change["revision"],
                    private=private,
                    runtime_paths=paths,
                )
                if k.reload_requested.is_set():
                    k.reload_origin = origin
            answer["notify_chief"] = False
            result = k.decisions.resolve_l2(decision_id, config_handled=True, **answer)
            if origin:
                k._emit_outbound(
                    OutboundMessage(
                        target_adapter=origin.source_adapter,
                        channel_id=origin.channel_id,
                        seat_id=origin.seat_id,
                        seat_name=origin.seat_name,
                        task_id=origin.task_id,
                        text=result.resolution if result.status == "resolved" else "已放弃本次配置变更。",
                    )
                )
            return result

    def _sync_worker_pool(self, cfg: FulcrumConfig) -> None:
        pool = getattr(self.kernel, "worker_pool", None)
        if pool is not None and cfg.execution is not None:
            pool.idle_warm_sec = max(0, int(cfg.execution.idle_warm_sec))
            pool.auto_release = bool(cfg.execution.auto_release)
            pool.detached_workers = bool(cfg.execution.detached_workers)
            pool.worker_idle_timeout_sec = max(1.0, float(cfg.execution.worker_idle_timeout_sec))
            pool.worker_max_wall_sec = max(1.0, float(cfg.execution.worker_max_wall_sec))
        lpool = getattr(self.kernel, "leader_pool", None)
        if lpool is not None and cfg.execution is not None:
            lpool.update_limits(
                max_active_leaders=cfg.execution.max_active_leaders,
                leader_idle_sec=cfg.execution.leader_idle_sec,
            )

    def update_settings(
        self,
        *,
        node_name: Optional[str] = None,
        workspace_root: Optional[str] = None,
        runtime_provider: Optional[str] = None,
        permission_mode: Optional[str] = None,
        l3_guardrails: Optional[bool] = None,
        claude_bin: Optional[str] = None,
        codex_bin: Optional[str] = None,
        idle_warm_sec: Optional[int] = None,
        worker_count: Optional[int] = None,
        workers: Optional[List[Dict[str, Any]]] = None,
        agents: Optional[Dict[str, Any]] = None,
        profiles: Optional[Dict[str, Any]] = None,
        execution: Optional[Dict[str, Any]] = None,
        feishu: Optional[Dict[str, Any]] = None,
        chief: Optional[Dict[str, Any]] = None,
        chief_name: Optional[str] = None,
        create_workspace_dir: bool = False,
        session_scope: str = "owner",
    ) -> Dict[str, Any]:
        self._require_owner_scope(session_scope)
        k = self.kernel
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            cfg: FulcrumConfig = copy.copy(k.config)
            cfg.chief = copy.copy(cfg.chief)
            cfg.runtime = dict(cfg.runtime)
            cfg.agents = {aid: copy.copy(ac) for aid, ac in (cfg.agents or {}).items()}
            cfg.profiles = {pid: copy.copy(pc) for pid, pc in (cfg.profiles or {}).items()}
            cfg.execution = copy.copy(cfg.execution) if cfg.execution else ExecutionConfig()
            if node_name is not None and node_name.strip():
                cfg.node_name = node_name.strip()[:64]
            if isinstance(chief, dict):
                for key in ("workspace", "system_prompt", "system_prompt_file"):
                    if key in chief:
                        setattr(cfg.chief, key, str(chief[key] or "").strip())
                if chief.get("name"):
                    cfg.chief.name = str(chief["name"]).strip()[:64]
                if "role" in chief and chief.get("role") is not None:
                    cfg.chief.role = str(chief["role"]).strip()[:120]
                if "runtime_provider" in chief:
                    rp = str(chief.get("runtime_provider") or "").strip().lower()
                    if rp not in ("", "claude-code", "codex"):
                        raise ValueError("Invalid chief runtime_provider")
                    cfg.chief.runtime_provider = rp
                if "gateway_id" in chief:
                    cfg.chief.gateway_id = str(chief.get("gateway_id") or "").strip().lower()
                if "permission_mode" in chief:
                    pm = str(chief.get("permission_mode") or "").strip().lower()
                    if pm and pm not in VALID_PERMISSION_MODES:
                        raise ValueError("Invalid chief permission_mode")
                    cfg.chief.permission_mode = pm
            if chief_name is not None and chief_name.strip():
                cfg.chief.name = chief_name.strip()[:64]
            if workspace_root is not None and workspace_root.strip():
                ws = os.path.abspath(os.path.expanduser(workspace_root.strip()))
                if create_workspace_dir and not os.path.exists(ws):
                    os.makedirs(ws, exist_ok=True)
                cfg.workspace_root = ws

            if runtime_provider is not None and runtime_provider.strip():
                rp = runtime_provider.strip().lower()
                if rp not in ("claude-code", "codex"):
                    raise ValueError("runtime_provider must be 'claude-code' or 'codex'")
                cfg.runtime["provider"] = rp
            if permission_mode is not None and permission_mode.strip():
                cfg.runtime["permission_mode"] = normalize_permission_mode(permission_mode)
            if l3_guardrails is not None:
                cfg.runtime["l3_guardrails"] = bool(l3_guardrails)
            if claude_bin is not None and claude_bin.strip():
                cfg.runtime["claude_bin"] = claude_bin.strip()
                if "claude" in cfg.agents:
                    cfg.agents["claude"].bin = claude_bin.strip()
            if codex_bin is not None and codex_bin.strip():
                cfg.runtime["codex_bin"] = codex_bin.strip()
                if "codex" in cfg.agents:
                    cfg.agents["codex"].bin = codex_bin.strip()
            if idle_warm_sec is not None:
                cfg.runtime["idle_warm_sec"] = max(0, int(idle_warm_sec))
                cfg.execution.idle_warm_sec = max(0, int(idle_warm_sec))

            # Legacy worker fleet compatibility
            old_worker_ids = {w.id for w in cfg.workers}
            if isinstance(workers, list):
                new_workers: List[AgentSeatConfig] = []
                seen = {cfg.chief.id.lower()}
                for item in workers[:8]:
                    if not isinstance(item, dict):
                        continue
                    wid = str(item.get("id") or "").strip()
                    if not wid or wid.lower() in seen:
                        continue
                    seen.add(wid.lower())
                    rp = str(item.get("runtime_provider") or "").strip().lower()
                    if rp not in ("", "claude-code", "codex"):
                        raise ValueError(f"Invalid runtime_provider for worker {wid}")
                    pm = str(item.get("permission_mode") or "").strip().lower()
                    if pm and pm not in VALID_PERMISSION_MODES:
                        raise ValueError(f"Invalid permission_mode for worker {wid}")
                    previous = cfg.get_seat(wid) or AgentSeatConfig(wid, f"Worker {wid}", DEFAULT_WORKER_ROLE)
                    new_workers.append(
                        AgentSeatConfig(
                            id=wid,
                            name=str(item.get("name") or previous.name).strip(),
                            role=str(item.get("role") or previous.role).strip(),
                            is_chief=False,
                            system_prompt_file=str(item.get("system_prompt_file", previous.system_prompt_file) or ""),
                            system_prompt=str(item.get("system_prompt", previous.system_prompt) or ""),
                            workspace=str(item.get("workspace", previous.workspace) or "").strip(),
                            runtime_provider=rp,
                            gateway_id=str(item.get("gateway_id") or "").strip().lower(),
                            permission_mode=pm,
                        )
                    )
                cfg.workers = new_workers
            elif worker_count is not None:
                cfg.workers = build_workers_by_count(int(worker_count), cfg.workers)

            new_worker_ids = {w.id for w in cfg.workers}
            removed = old_worker_ids - new_worker_ids
            self._validate_worker_removals(removed)

            if (isinstance(workers, list) or worker_count is not None) and profiles is None:
                for rid in removed:
                    cfg.profiles.pop(rid, None)
                if execution is None:
                    new_cap = max(1, len(cfg.workers))
                    cfg.execution.max_concurrent_workers = new_cap
                    cfg.execution.max_write_workers = new_cap
            if worker_count is not None and int(worker_count) == 0 and execution is None and agents is None and profiles is None:
                cfg.solo_mode = True
            elif (
                (worker_count is not None and int(worker_count) > 0)
                or (isinstance(workers, list) and len(cfg.workers) > 0)
                or isinstance(execution, dict)
                or isinstance(agents, dict)
                or (isinstance(profiles, dict) and len(profiles) > 0)
            ):
                cfg.solo_mode = False
            if runtime_provider is not None and runtime_provider.strip() and (
                not isinstance(execution, dict) or "default_agent" not in execution
            ):
                cfg.execution.default_agent = normalize_agent_id(runtime_provider)

            # Native Phase 3 agents configuration
            if isinstance(agents, dict):
                for raw_id, item in agents.items():
                    aid = normalize_agent_id(str(raw_id))
                    if not aid or not re.fullmatch(r"[a-z0-9_-]+", aid):
                        raise ValueError(f"Invalid agent id: {raw_id}")
                    if item is None:
                        if aid in BUILTIN_AGENTS:
                            raise ValueError(f"内置 Agent CLI `{aid}` 不能删除，请将其禁用。")
                        cfg.agents.pop(aid, None)
                        continue
                    if not isinstance(item, dict):
                        raise ValueError(f"Invalid agent configuration for {aid}")
                    base = cfg.agents.get(aid) or AgentCliConfig(id=aid, bin=aid)
                    bin_val = str(item.get("bin") if "bin" in item else base.bin).strip()
                    if not bin_val:
                        raise ValueError(f"Agent {aid} binary path cannot be empty")
                    protos = base.gateway_protocols
                    if "gateway_protocols" in item:
                        raw_p = item["gateway_protocols"]
                        if not isinstance(raw_p, list) or not all(
                            isinstance(p, str) and re.fullmatch(r"[a-z0-9_-]+", p.strip().lower()) for p in raw_p
                        ):
                            raise ValueError(f"Invalid gateway_protocols for agent {aid}")
                        protos = list(dict.fromkeys(p.strip().lower() for p in raw_p))
                    extra_args = base.extra_args
                    if "extra_args" in item:
                        raw_args = item["extra_args"]
                        if not isinstance(raw_args, list) or not all(isinstance(a, str) for a in raw_args):
                            raise ValueError(f"Invalid extra_args for agent {aid}")
                        extra_args = list(raw_args)
                    cfg.agents[aid] = AgentCliConfig(
                        id=aid,
                        bin=bin_val,
                        enabled=bool(item.get("enabled", base.enabled)),
                        default_model=str(item.get("default_model") if "default_model" in item else base.default_model).strip(),
                        gateway_protocols=protos,
                        extra_args=extra_args,
                    )
                    if aid == "claude":
                        cfg.runtime["claude_bin"] = bin_val
                    elif aid == "codex":
                        cfg.runtime["codex_bin"] = bin_val

            # Native Phase 3 dynamic worker profiles configuration
            if isinstance(profiles, dict):
                new_profiles: Dict[str, WorkerProfileConfig] = {}
                for raw_pid, item in profiles.items():
                    pid = str(raw_pid or "").strip()
                    if not pid or not re.fullmatch(r"[\w-]+", pid):
                        raise ValueError(f"Invalid profile id: {raw_pid}")
                    if item is None:
                        continue
                    if not isinstance(item, dict):
                        raise ValueError(f"Invalid profile configuration for {pid}")
                    prev = cfg.profiles.get(pid)
                    pm = str(item.get("permission_mode", prev.permission_mode if prev else "") or "").strip().lower()
                    if pm and pm not in VALID_PERMISSION_MODES:
                        raise ValueError(f"Invalid permission_mode for profile {pid}")
                    eff = str(item.get("effort", prev.effort if prev else "") or "").strip().lower()
                    if eff and not re.fullmatch(r"[a-z0-9_-]{1,32}", eff):
                        raise ValueError(f"Invalid effort for profile {pid}")
                    ag = normalize_agent_id(str(item.get("agent", prev.agent if prev else "") or ""))
                    if ag:
                        if ag not in cfg.agents:
                            raise ValueError(f"Profile {pid} references unknown agent: {ag}")
                        if not cfg.agents[ag].enabled:
                            raise ValueError(f"Profile {pid} references disabled agent: {ag}")
                    raw_doms = item.get("domains") if "domains" in item else (prev.domains if prev else [])
                    if raw_doms is None:
                        dom_list: List[str] = []
                    elif isinstance(raw_doms, str):
                        dom_list = [p.strip().lower() for p in raw_doms.split(",") if p.strip()]
                    elif isinstance(raw_doms, list) and all(isinstance(d, str) for d in raw_doms):
                        dom_list = [d.strip().lower() for d in raw_doms if d.strip()]
                    else:
                        raise ValueError(f"Invalid domains for profile {pid}: must be a list of strings")
                    raw_wr = item.get("worker_role", prev.worker_role if prev else "")
                    raw_em = item.get("exec_mode", prev.exec_mode if prev else "")
                    raw_tr = item.get("tier", prev.tier if prev else "")
                    if raw_wr is not None and not isinstance(raw_wr, str):
                        raise ValueError(f"Invalid worker_role for profile {pid}")
                    if raw_em is not None and not isinstance(raw_em, str):
                        raise ValueError(f"Invalid exec_mode for profile {pid}")
                    if raw_tr is not None and not isinstance(raw_tr, str):
                        raise ValueError(f"Invalid tier for profile {pid}")
                    validated_role = validate_profile_role_fields(
                        worker_role=str(raw_wr or "").strip(),
                        exec_mode=str(raw_em or "").strip(),
                        tier=str(raw_tr or "").strip(),
                        domains=dom_list,
                        permission_mode=pm,
                        prompts_config=cfg.prompts,
                    )
                    new_profiles[pid] = WorkerProfileConfig(
                        id=pid,
                        agent=ag,
                        model=str(item.get("model", prev.model if prev else "") or "").strip(),
                        effort=eff,
                        permission_mode=pm,
                        system_prompt=str(item.get("system_prompt", prev.system_prompt if prev else "") or ""),
                        name=str(item.get("name", prev.name if prev else "") or "").strip(),
                        role=str(item.get("role", prev.role if prev else "") or "").strip(),
                        workspace=str(item.get("workspace", prev.workspace if prev else "") or "").strip(),
                        system_prompt_file=str(item.get("system_prompt_file", prev.system_prompt_file if prev else "") or "").strip(),
                        gateway_id=str(item.get("gateway_id", prev.gateway_id if prev else "") or "").strip().lower(),
                        worker_role=validated_role["worker_role"],
                        exec_mode=validated_role["exec_mode"],
                        tier=validated_role["tier"],
                        domains=validated_role["domains"],
                    )
                cfg.profiles = new_profiles

            # Native Phase 3 dynamic execution budget configuration
            if isinstance(execution, dict):
                if "max_concurrent_workers" in execution and execution["max_concurrent_workers"] is not None:
                    val = execution["max_concurrent_workers"]
                    if type(val) is bool or not isinstance(val, int) or not (1 <= val <= 32):
                        raise ValueError("execution.max_concurrent_workers must be an integer between 1 and 32")
                    cfg.execution.max_concurrent_workers = val
                    if "max_write_workers" not in execution and cfg.execution.max_write_workers > val:
                        cfg.execution.max_write_workers = val
                if "max_write_workers" in execution and execution["max_write_workers"] is not None:
                    val = execution["max_write_workers"]
                    if type(val) is bool or not isinstance(val, int) or not (1 <= val <= cfg.execution.max_concurrent_workers):
                        raise ValueError(
                            "execution.max_write_workers must be an integer between 1 and execution.max_concurrent_workers"
                        )
                    cfg.execution.max_write_workers = val
                if "default_agent" in execution and execution["default_agent"] is not None:
                    da = normalize_agent_id(str(execution["default_agent"]))
                    if not da or da not in cfg.agents:
                        raise ValueError(f"Unknown execution.default_agent: {execution['default_agent']}")
                    if not cfg.agents[da].enabled:
                        raise ValueError(f"Disabled execution.default_agent: {da}")
                    cfg.execution.default_agent = da
                    if da in ("claude", "codex") and not (runtime_provider and runtime_provider.strip()):
                        cfg.runtime["provider"] = legacy_provider_name(da)
                if "idle_warm_sec" in execution and execution["idle_warm_sec"] is not None:
                    val = execution["idle_warm_sec"]
                    if type(val) is bool or not isinstance(val, int) or val < 0:
                        raise ValueError("execution.idle_warm_sec must be a non-negative integer")
                    cfg.execution.idle_warm_sec = val
                    cfg.runtime["idle_warm_sec"] = val
                if "auto_release" in execution and execution["auto_release"] is not None:
                    if not isinstance(execution["auto_release"], bool):
                        raise ValueError("execution.auto_release must be a boolean")
                    cfg.execution.auto_release = execution["auto_release"]
                if "detached_workers" in execution and execution["detached_workers"] is not None:
                    if not isinstance(execution["detached_workers"], bool):
                        raise ValueError("execution.detached_workers must be a boolean")
                    cfg.execution.detached_workers = execution["detached_workers"]
                if "worker_idle_timeout_sec" in execution and execution["worker_idle_timeout_sec"] is not None:
                    val = execution["worker_idle_timeout_sec"]
                    if type(val) is bool or not isinstance(val, int) or val < 1:
                        raise ValueError("execution.worker_idle_timeout_sec must be a positive integer")
                    cfg.execution.worker_idle_timeout_sec = val
                if "worker_max_wall_sec" in execution and execution["worker_max_wall_sec"] is not None:
                    val = execution["worker_max_wall_sec"]
                    if type(val) is bool or not isinstance(val, int) or val < 1:
                        raise ValueError("execution.worker_max_wall_sec must be a positive integer")
                    cfg.execution.worker_max_wall_sec = val
                if "multi_identity_enabled" in execution and execution["multi_identity_enabled"] is not None:
                    if not isinstance(execution["multi_identity_enabled"], bool):
                        raise ValueError("execution.multi_identity_enabled must be a boolean")
                    cfg.execution.multi_identity_enabled = execution["multi_identity_enabled"]
                if "max_active_leaders" in execution and execution["max_active_leaders"] is not None:
                    val = execution["max_active_leaders"]
                    if type(val) is bool or not isinstance(val, int) or not (1 <= val <= 32):
                        raise ValueError("execution.max_active_leaders must be an integer between 1 and 32")
                    cfg.execution.max_active_leaders = val
                if "leader_idle_sec" in execution and execution["leader_idle_sec"] is not None:
                    val = execution["leader_idle_sec"]
                    if type(val) is bool or not isinstance(val, int) or val < 0:
                        raise ValueError("execution.leader_idle_sec must be a non-negative integer")
                    cfg.execution.leader_idle_sec = val
                if "leader_per_channel" in execution and execution["leader_per_channel"] is not None:
                    if not isinstance(execution["leader_per_channel"], bool):
                        raise ValueError("execution.leader_per_channel must be a boolean")
                    cfg.execution.leader_per_channel = execution["leader_per_channel"]
                if "chief_effort" in execution and execution["chief_effort"] is not None:
                    if not isinstance(execution["chief_effort"], str):
                        raise ValueError("execution.chief_effort must be a string")
                    ce = execution["chief_effort"].strip().lower()
                    if ce not in ("", "default", "low", "medium", "high", "max"):
                        raise ValueError("execution.chief_effort must be '', 'default', 'low', 'medium', 'high', or 'max'")
                    cfg.execution.chief_effort = "" if ce == "default" else ce
                if "waterline" in execution and execution["waterline"] is not None:
                    wl_in = execution["waterline"]
                    if not isinstance(wl_in, dict):
                        raise ValueError("execution.waterline must be an object")
                    int_fields = (
                        "hot_compact_tokens",
                        "hot_compact_turns",
                        "max_hot_compacts",
                        "hot_rollover_tokens",
                        "hot_rollover_turns",
                        "cache_hot_window_sec",
                        "cold_idle_sec",
                        "cold_idle_tokens",
                        "overnight_idle_sec",
                    )
                    for fname in int_fields:
                        if fname in wl_in and wl_in[fname] is not None:
                            v = wl_in[fname]
                            if type(v) is bool or not isinstance(v, int) or v < 0:
                                raise ValueError(f"execution.waterline.{fname} must be a non-negative integer")
                            setattr(cfg.execution.waterline, fname, v)
                    if "hot_rollover_size_mb" in wl_in and wl_in["hot_rollover_size_mb"] is not None:
                        v = wl_in["hot_rollover_size_mb"]
                        if type(v) is bool or not isinstance(v, (int, float)) or float(v) <= 0:
                            raise ValueError("execution.waterline.hot_rollover_size_mb must be a positive number")
                        cfg.execution.waterline.hot_rollover_size_mb = float(v)

            if feishu is not None:
                from fulcrum.config import normalize_feishu_adapter_config

                if not isinstance(feishu, dict):
                    raise ValueError("feishu settings must be an object")
                merged_fs = {**normalize_feishu_adapter_config(getattr(cfg, "feishu_adapter", None)), **feishu}
                cfg.feishu_adapter = normalize_feishu_adapter_config(merged_fs)

            if cfg.execution.default_agent in cfg.agents and not cfg.agents[cfg.execution.default_agent].enabled:
                raise ValueError(f"Default agent '{cfg.execution.default_agent}' cannot be disabled")

            protected = collect_protected_paths(cfg) if cfg.runtime.get("l3_guardrails", True) else []
            for seat in cfg.all_seats():
                if seat.system_prompt_file and protected and check_protected_file_path(seat.system_prompt_file, protected):
                    raise ValueError("受保护的文件不能用作席位提示词。")
                if seat.gateway_id and seat.gateway_id not in cfg.gateways:
                    raise ValueError(f"席位 {seat.id} 的首选网关不存在：{seat.gateway_id}")
                if seat.workspace and not os.path.isdir(cfg.workspace_for(seat)):
                    if not create_workspace_dir:
                        raise ValueError(f"Workspace does not exist: {seat.workspace}")
                    os.makedirs(cfg.workspace_for(seat), exist_ok=True)
            for pid, prof in cfg.profiles.items():
                if prof.system_prompt_file and protected and check_protected_file_path(prof.system_prompt_file, protected):
                    raise ValueError("受保护的文件不能用作角色预设提示词。")
                if prof.gateway_id and prof.gateway_id not in cfg.gateways:
                    raise ValueError(f"角色预设 {pid} 的首选网关不存在：{prof.gateway_id}")
                if prof.workspace:
                    pws = os.path.abspath(os.path.expanduser(prof.workspace))
                    if not os.path.isdir(pws):
                        if not create_workspace_dir:
                            raise ValueError(f"Workspace does not exist: {prof.workspace}")
                        os.makedirs(pws, exist_ok=True)

            persist_config(cfg)
            stale_seats = []
            for seat in cfg.all_seats():
                old = k.config.get_seat(seat.id)
                if old and (
                    old != seat
                    or cfg.workspace_for(seat) != k.config.workspace_for(old)
                    or effective_runtime_provider(cfg, seat) != effective_runtime_provider(k.config, old)
                    or effective_permission_mode(cfg, seat) != effective_permission_mode(k.config, old)
                ):
                    stale_seats.append(seat.id)
            self._close_seat_sessions(stale_seats)
            k.config.__dict__.update(cfg.__dict__)
            k._config_version = getattr(k, "_config_version", 0) + 1
            if hasattr(k, "projector"):
                k.projector.configure(getattr(cfg.execution, "projection_dir", "") or "")
            self._sync_worker_pool(cfg)
            k.worktrees = WorktreeManager(
                cfg.workspace_root,
                cfg.worktrees_root,
                project_roots=collect_project_repo_lookup(cfg.projects),
            )
            self._close_seat_sessions(removed)
            k.decisions.log_l1(
                title="更新内核配置",
                action=(
                    f"default_agent={cfg.execution.default_agent}, max_concurrent={cfg.execution.max_concurrent_workers}, "
                    f"permission={cfg.runtime.get('permission_mode')}, profiles={len(cfg.profiles)}"
                ),
                reason="负责人在设置页面保存配置",
            )
            pf = self._publish_config_events()
        if removed:
            for rid in removed:
                k.runtime.stop_seat(rid)
        k._drain_pending_dispatches()
        k.goals.wake.set()
        return pf

    # ── First-Class Project & Multi-Workspace CRUD (persisted in config.json) ──

    def _sync_projects_runtime_locked(self, cfg: FulcrumConfig) -> None:
        k = self.kernel
        k.config.projects = cfg.projects
        k.config.stored_raw = cfg.stored_raw
        k._config_version = getattr(k, "_config_version", 0) + 1
        k.worktrees.set_project_roots(collect_project_repo_lookup(cfg.projects))

    def register_project_from_path(
        self,
        raw_path: str,
        *,
        session_scope: str = "owner",
        access: str = "read_write",
    ) -> Dict[str, Any]:
        """One-click project registration from a selected local directory (zero manual form fields)."""
        if normalize_session_scope(session_scope) == "external_readonly":
            raise PermissionError("external_readonly session cannot register projects")
        k = self.kernel
        # Probe Git metadata outside all kernel locks to avoid blocking control-plane threads on subprocess I/O.
        resolved_probe = os.path.abspath(os.path.expanduser(str(raw_path or "").strip()))
        git_info = inspect_workspace_git(resolved_probe) if resolved_probe and os.path.isdir(resolved_probe) else {}
        detected_branch = str(git_info.get("branch") or "")
        if detected_branch == "HEAD":
            detected_branch = ""

        proj_snapshot: Optional[ProjectConfig] = None
        is_new = False
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            cfg = copy.deepcopy(k.config)
            protected = collect_protected_paths(cfg)
            resolved = validate_project_path(
                raw_path,
                data_dir=cfg.data_dir,
                protected_paths=protected,
                require_exists=True,
            )
            real_target = os.path.realpath(resolved)
            for existing in cfg.projects.values():
                if existing.primary_workspace and os.path.realpath(existing.primary_workspace.resolved_path) == real_target:
                    proj_snapshot = copy.deepcopy(existing)
                    break
            if proj_snapshot is None:
                pid = derive_unique_project_id(resolved, cfg.projects.keys())
                display = os.path.basename(os.path.normpath(resolved)) or pid
                proj = ProjectConfig(
                    id=pid,
                    name=display,
                    workspaces=[
                        ProjectWorkspaceConfig(
                            path=resolved,
                            label=display,
                            primary=True,
                            access=normalize_workspace_access(access),
                            default_branch=detected_branch,
                        )
                    ],
                    enabled=True,
                )
                cfg.projects[pid] = proj
                persist_config(cfg)
                self._sync_projects_runtime_locked(cfg)
                proj_snapshot = copy.deepcopy(proj)
                is_new = True

        api_obj = proj_snapshot.to_api_dict(inspect_git=True)
        if is_new:
            k.decisions.log_l1(
                title=f"添加项目 · {proj_snapshot.display_name}",
                action=f"project={proj_snapshot.id}, path={proj_snapshot.primary_workspace.resolved_path if proj_snapshot.primary_workspace else raw_path}",
                reason="负责人选择本地目录快速添加项目",
            )
            k.event_bus.publish("projects.updated", {"action": "upsert", "project": api_obj})
            k.event_bus.publish("fleet.updated", k.fleet_snapshot())
        return api_obj

    def toggle_project_workspace_access(
        self,
        project_id: str,
        target: str,
        *,
        session_scope: str = "owner",
    ) -> Dict[str, Any]:
        """Toggles a workspace directory between `read_write` and `read_only` in one click."""
        if normalize_session_scope(session_scope) == "external_readonly":
            raise PermissionError("external_readonly session cannot modify project workspaces")
        pid = normalize_project_id(project_id)
        needle = str(target or "").strip()
        if not needle:
            raise ValueError("Workspace path or label is required")
        needle_real = os.path.realpath(os.path.abspath(os.path.expanduser(needle)))
        k = self.kernel
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            cfg = copy.deepcopy(k.config)
            proj = cfg.projects.get(pid)
            if proj is None:
                raise KeyError(f"Project not found: {pid}")
            path_hits = [ws for ws in proj.workspaces if os.path.realpath(ws.resolved_path) == needle_real or ws.path == needle]
            if path_hits:
                matched = path_hits[0]
            else:
                lbl_hits = [ws for ws in proj.workspaces if ws.display_label.lower() == needle.lower()]
                if len(lbl_hits) > 1:
                    raise ValueError(f"多个工作区共享标签 `{needle}`，请传入完整目录路径。")
                matched = lbl_hits[0] if lbl_hits else None
            if matched is None:
                raise KeyError(f"Workspace not found in project `{pid}`: {needle}")
            matched.access = "read_only" if matched.access == "read_write" else "read_write"
            persist_config(cfg)
            self._sync_projects_runtime_locked(cfg)
            proj_snapshot = copy.deepcopy(proj)
        api_obj = proj_snapshot.to_api_dict(inspect_git=True)
        k.event_bus.publish("projects.updated", {"action": "toggle_workspace", "project": api_obj})
        k.event_bus.publish("fleet.updated", k.fleet_snapshot())
        return api_obj

    def upsert_project(
        self,
        project_id: str,
        payload: Dict[str, Any],
        *,
        session_scope: str = "owner",
        require_dirs_exist: bool = True,
    ) -> Dict[str, Any]:
        """Creates or updates a registered Project in `config.json` (0600) and refreshes WorktreeManager."""
        if normalize_session_scope(session_scope) == "external_readonly":
            raise PermissionError("external_readonly session cannot modify projects")
        if not isinstance(payload, dict):
            raise ValueError("Project payload must be a JSON object")

        pid = normalize_project_id(project_id)
        k = self.kernel
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            cfg = copy.deepcopy(k.config)
            protected = collect_protected_paths(cfg)
            raw_map = {pid: copy.deepcopy(payload)}
            parsed = parse_projects_dict(raw_map, data_dir=cfg.data_dir, protected_paths=protected, strict_paths=True)
            proj = parsed.get(pid)
            if proj is None:
                raise ValueError(f"Invalid project configuration: {pid}")
            if not proj.workspaces:
                raise ValueError("Project must include at least one workspace directory")
            for ws in proj.workspaces:
                validate_project_path(
                    ws.path,
                    data_dir=cfg.data_dir,
                    protected_paths=protected,
                    require_exists=require_dirs_exist,
                )
            if proj.default_agent:
                proj.default_agent = normalize_agent_id(proj.default_agent)
                known_agents = set(cfg.agents.keys()) | set(k.worker_pool.registry.ids())
                if known_agents and proj.default_agent not in known_agents:
                    raise ValueError(f"Unknown default_agent `{proj.default_agent}` for project `{pid}`")
            cfg.projects[pid] = proj
            persist_config(cfg)
            self._sync_projects_runtime_locked(cfg)
            proj_snapshot = copy.deepcopy(proj)
        api_obj = proj_snapshot.to_api_dict(inspect_git=True)
        k.decisions.log_l1(
            title=f"保存项目工作区 · {proj_snapshot.display_name}",
            action=f"project={pid}, workspaces={len(proj_snapshot.workspaces)}",
            reason="负责人在控制面维护项目工作区",
        )
        k.event_bus.publish("projects.updated", {"action": "upsert", "project": api_obj})
        k.event_bus.publish("fleet.updated", k.fleet_snapshot())
        return api_obj

    def delete_project(self, project_id: str, *, session_scope: str = "owner") -> Dict[str, Any]:
        """Removes a registered Project from `config.json` (never deletes local directories on disk)."""
        if normalize_session_scope(session_scope) == "external_readonly":
            raise PermissionError("external_readonly session cannot delete projects")
        pid = normalize_project_id(project_id)
        k = self.kernel
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            cfg = copy.deepcopy(k.config)
            if pid not in cfg.projects:
                raise KeyError(f"Project not found: {pid}")
            removed = cfg.projects.pop(pid)
            persist_config(cfg)
            self._sync_projects_runtime_locked(cfg)
        try:
            k.stop_leader(f"owner:project:{pid}")
        except Exception:
            pass
        k.decisions.log_l1(
            title=f"移除项目注册 · {removed.display_name}",
            action=f"project={pid} (local files untouched)",
            reason="负责人移除项目工作区绑定",
        )
        k.event_bus.publish("projects.updated", {"action": "delete", "project_id": pid})
        k.event_bus.publish("fleet.updated", k.fleet_snapshot())
        return {"ok": True, "deleted": pid}

    def add_project_workspace(
        self,
        project_id: str,
        workspace: Dict[str, Any],
        *,
        session_scope: str = "owner",
        require_exists: bool = True,
    ) -> Dict[str, Any]:
        """Appends a new workspace directory / Git repository to an existing Project."""
        if normalize_session_scope(session_scope) == "external_readonly":
            raise PermissionError("external_readonly session cannot modify project workspaces")
        pid = normalize_project_id(project_id)
        if not isinstance(workspace, dict):
            raise ValueError("Workspace payload must be an object")
        raw_path = str(workspace.get("path") or "").strip()
        k = self.kernel
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            cfg = copy.deepcopy(k.config)
            proj = cfg.projects.get(pid)
            if proj is None:
                raise KeyError(f"Project not found: {pid}")
            protected = collect_protected_paths(cfg)
            resolved = validate_project_path(
                raw_path,
                data_dir=cfg.data_dir,
                protected_paths=protected,
                require_exists=require_exists,
            )
            real_new = os.path.realpath(resolved)
            new_ws = ProjectWorkspaceConfig(
                path=raw_path,
                label=str(workspace.get("label") or "").strip(),
                primary=bool(workspace.get("primary", False)),
                access=normalize_workspace_access(str(workspace.get("access") or "read_write")),
                default_branch=str(workspace.get("default_branch") or "").strip(),
            )
            replaced = False
            for idx, existing in enumerate(proj.workspaces):
                if os.path.realpath(existing.resolved_path) == real_new:
                    proj.workspaces[idx] = new_ws
                    replaced = True
                    break
            if not replaced:
                proj.workspaces.append(new_ws)
            if new_ws.primary:
                for ws in proj.workspaces:
                    ws.primary = os.path.realpath(ws.resolved_path) == real_new
            elif not any(ws.primary for ws in proj.workspaces):
                proj.workspaces[0].primary = True
            persist_config(cfg)
            self._sync_projects_runtime_locked(cfg)
            proj_snapshot = copy.deepcopy(proj)
        api_obj = proj_snapshot.to_api_dict(inspect_git=True)
        k.event_bus.publish("projects.updated", {"action": "add_workspace", "project": api_obj})
        k.event_bus.publish("fleet.updated", k.fleet_snapshot())
        return api_obj

    def remove_project_workspace(
        self,
        project_id: str,
        target: str,
        *,
        session_scope: str = "owner",
    ) -> Dict[str, Any]:
        """Unbinds a workspace directory (matched by exact path first, then unambiguous label) from a Project."""
        if normalize_session_scope(session_scope) == "external_readonly":
            raise PermissionError("external_readonly session cannot modify project workspaces")
        pid = normalize_project_id(project_id)
        needle = str(target or "").strip()
        if not needle:
            raise ValueError("Workspace path or label is required")
        needle_real = os.path.realpath(os.path.abspath(os.path.expanduser(needle)))
        k = self.kernel
        with k._setup_lock, k._dispatch_lock, k.gateway._lock:
            if k.reload_requested.is_set():
                raise ValueError("正在切换配置，请稍后重试。")
            cfg = copy.deepcopy(k.config)
            proj = cfg.projects.get(pid)
            if proj is None:
                raise KeyError(f"Project not found: {pid}")
            path_matches = [
                ws for ws in proj.workspaces
                if os.path.realpath(ws.resolved_path) == needle_real or ws.path == needle
            ]
            if path_matches:
                to_drop = {id(path_matches[0])}
            else:
                lbl_matches = [ws for ws in proj.workspaces if ws.display_label.lower() == needle.lower()]
                if not lbl_matches:
                    raise KeyError(f"Workspace not found in project `{pid}`: {needle}")
                if len(lbl_matches) > 1:
                    raise ValueError(f"多个工作区共享标签 `{needle}`，请传入完整目录路径以防误删。")
                to_drop = {id(lbl_matches[0])}
            kept = [ws for ws in proj.workspaces if id(ws) not in to_drop]
            if not kept:
                raise ValueError("Project must keep at least one workspace; delete the project instead")
            if not any(ws.primary for ws in kept):
                kept[0].primary = True
            proj.workspaces = kept
            persist_config(cfg)
            self._sync_projects_runtime_locked(cfg)
            proj_snapshot = copy.deepcopy(proj)
        api_obj = proj_snapshot.to_api_dict(inspect_git=True)
        k.event_bus.publish("projects.updated", {"action": "remove_workspace", "project": api_obj})
        k.event_bus.publish("fleet.updated", k.fleet_snapshot())
        return api_obj


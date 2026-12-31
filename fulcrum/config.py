"""Configuration schema, environment expansion, preflight self-checks, and hot persistence."""

from __future__ import annotations

import copy
import ipaddress
import json
import os
import pwd
import re
import secrets
import shutil
import sys
import tempfile
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit

from fulcrum.core.projects import ProjectConfig, ProjectWorkspaceConfig, parse_projects_dict
from fulcrum.core.waterline import TokenWaterlineConfig

DEFAULT_PERMISSION_MODE = "full_auto"
DEFAULT_WORKER_ROLE = "Complete the assigned task using the tools available on this computer"
_ENV_REF_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def expand_env_vars(value: Any) -> Any:
    """Recursively expands `${ENV_VAR}` placeholders in strings."""
    if isinstance(value, str):
        return _ENV_REF_RE.sub(lambda m: os.environ.get(m.group(1), ""), value)
    if isinstance(value, list):
        return [expand_env_vars(item) for item in value]
    if isinstance(value, dict):
        return {k: expand_env_vars(v) for k, v in value.items()}
    return value


def mask_secret(val: str) -> str:
    s = str(val or "")
    if not s:
        return "(unset)"
    if len(s) <= 10:
        return "***"
    return f"{s[:6]}***{s[-4:]}"


def write_json_secure(path: str, payload: Any, *, overwrite: bool = True) -> None:
    """Atomically writes JSON with 0600 permissions so secrets never leak to other local users."""
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, mode=0o700, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".fulcrum.", suffix=".tmp", dir=parent)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        if overwrite:
            os.replace(tmp, path)
        else:
            os.link(tmp, path)
            os.unlink(tmp)
    except Exception:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass
        raise


def detect_cli_binary(name: str, configured: str = "") -> Optional[str]:
    """Resolves a local CLI binary across PATH and common macOS/Linux install locations."""
    candidates = [configured] if configured else []
    candidates.extend(
        [
            os.path.expanduser(f"~/.local/bin/{name}"),
            os.path.expanduser(f"~/.npm-global/bin/{name}"),
            f"/opt/homebrew/bin/{name}",
            f"/usr/local/bin/{name}",
            name,
        ]
    )
    for cand in candidates:
        if not cand:
            continue
        expanded = os.path.expanduser(cand)
        if os.path.sep in expanded:
            if os.path.isfile(expanded) and os.access(expanded, os.X_OK):
                return os.path.abspath(expanded)
        else:
            found = shutil.which(expanded)
            if found:
                return found
    return None


def detect_claude_binary(configured: str = "claude") -> Optional[str]:
    return detect_cli_binary("claude", configured)


def detect_codex_binary(configured: str = "codex") -> Optional[str]:
    return detect_cli_binary("codex", configured)


def detect_gemini_binary(configured: str = "gemini") -> Optional[str]:
    return detect_cli_binary("gemini", configured)


_AGENT_ID_ALIASES = {
    "claude-code": "claude",
    "claude": "claude",
    "codex": "codex",
    "openai-codex": "codex",
    "gemini": "gemini",
    "gemini-cli": "gemini",
}

_LEGACY_PROVIDER_NAMES = {
    "claude": "claude-code",
    "claude-code": "claude-code",
    "codex": "codex",
    "openai-codex": "codex",
}


def normalize_agent_id(value: str) -> str:
    raw = (value or "").strip().lower()
    if not raw:
        return ""
    return _AGENT_ID_ALIASES.get(raw, raw)


def legacy_provider_name(agent_id: str) -> str:
    raw = (agent_id or "").strip().lower()
    if not raw:
        return ""
    return _LEGACY_PROVIDER_NAMES.get(raw, raw)


def build_workers_by_count(
    count: int, existing: Optional[List["AgentSeatConfig"]] = None
) -> List["AgentSeatConfig"]:
    """Builds 0..8 homogeneous worker seats while preserving customized names/roles of existing seats."""
    n = max(0, min(8, int(count)))
    if n == 0:
        return []
    prev = list(existing or [])
    labels = ["A", "B", "C", "D", "E", "F", "G", "H"]
    out: List[AgentSeatConfig] = []
    for idx in range(n):
        if idx < len(prev):
            out.append(prev[idx])
        else:
            used = {s.id.lower() for s in out}
            wid = next(label for label in labels if label.lower() not in used)
            out.append(
                AgentSeatConfig(
                    id=wid,
                    name=f"Worker {wid}",
                    role=DEFAULT_WORKER_ROLE,
                    is_chief=False,
                )
            )
    return out


def default_config_dict() -> Dict[str, Any]:
    return {
        "node_name": "local-workstation",
        "data_dir": "~/.fulcrum",
        "workspace_root": "~/workspace",
        "worktrees_root": "~/.fulcrum/worktrees",
        "runtime": {
            "provider": "claude-code",
            "permission_mode": DEFAULT_PERMISSION_MODE,
            "l3_guardrails": True,
            "claude_bin": detect_claude_binary() or "claude",
            "codex_bin": detect_codex_binary() or "codex",
            "timeout_sec": 1800,
            "sticky_window_sec": 5400,
            "idle_warm_sec": 300,
            "max_session_mb": 4.0,
            "max_turns": 35,
            "max_planning_turns": 15,
            "extra_env": {
                "CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS": "0",
            },
        },
        "fleet": {
            "chief": {
                "id": "chief",
                "name": "Personal Assistant",
                "role": "Manages delegated goals and requests owner decisions when needed",
                "system_prompt_file": "",
            },
            "workers": [
                {"id": wid, "name": f"Worker {wid}", "role": DEFAULT_WORKER_ROLE} for wid in ("A", "B", "C")
            ],
        },
        "gateways": {
            "primary_cooldown_sec": 600,
            "extend_cooldown_sec": 300,
            "backup_cooldown_sec": 180,
            "pool": [
                {
                    "id": "primary",
                    "label": "Primary Gateway",
                    "model": "claude-sonnet-4-5",
                    "base_url": "https://api.anthropic.com",
                    "api_key": "${ANTHROPIC_API_KEY}",
                    "proxy": "",
                    "enabled": True,
                    "extra_env": {},
                }
            ],
        },
        "adapters": {
            "web": {
                "enabled": True,
                "host": "127.0.0.1",
                "port": 7788,
                "auth_token": "",
            },
            "plugins": [],
        },
    }


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    out = copy.deepcopy(base)
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


@dataclass
class AgentSeatConfig:
    id: str
    name: str
    role: str
    is_chief: bool = False
    system_prompt_file: str = ""
    runtime_provider: str = ""  # "" = inherit global | "claude-code" | "codex"
    gateway_id: str = ""        # "" = global failover pool | specific preferred gateway id
    permission_mode: str = ""   # "" = inherit global | "managed" | "safe" | "read_only" | "full_auto"

    workspace: str = ""
    system_prompt: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "role": self.role,
            "system_prompt_file": self.system_prompt_file,
            "system_prompt": self.system_prompt,
            "workspace": self.workspace,
            "runtime_provider": self.runtime_provider,
            "gateway_id": self.gateway_id,
            "permission_mode": self.permission_mode,
        }


@dataclass
class AgentCliConfig:
    """Per-CLI agent engine configuration (binary, defaults, gateway protocols, extra args)."""

    id: str
    bin: str = ""
    enabled: bool = True
    default_model: str = ""
    gateway_protocols: List[str] = field(default_factory=list)
    extra_args: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "bin": self.bin,
            "enabled": self.enabled,
            "default_model": self.default_model,
            "gateway_protocols": list(self.gateway_protocols),
            "extra_args": list(self.extra_args),
        }


@dataclass
class ExecutionConfig:
    """Dynamic worker pool & multi-leader execution budget, model routing, verification, GC, projection & waterline config."""

    max_concurrent_workers: int = 3
    max_write_workers: int = 3
    default_agent: str = "claude"
    idle_warm_sec: int = 300
    auto_release: bool = True
    detached_workers: bool = True
    worker_idle_timeout_sec: int = 900
    worker_max_wall_sec: int = 3600
    multi_identity_enabled: bool = False
    max_active_leaders: int = 6
    leader_idle_sec: int = 300
    leader_per_channel: bool = False
    chief_effort: str = ""  # "" / "default" = inherit CLI default | "low" | "medium" | "high" | "max" (opt-in fast routing)
    model_routing: Dict[str, Dict[str, str]] = field(default_factory=dict)
    auto_check_presets: bool = False
    check_fail_auto_l2: bool = True
    triad_advisory: bool = True
    projection_dir: str = ""
    gc_worktree_max_age_hours: float = 72.0
    gc_stream_max_age_days: float = 3.0
    waterline: TokenWaterlineConfig = field(default_factory=TokenWaterlineConfig)

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "max_concurrent_workers": self.max_concurrent_workers,
            "max_write_workers": self.max_write_workers,
            "default_agent": self.default_agent,
            "idle_warm_sec": self.idle_warm_sec,
            "auto_release": self.auto_release,
            "detached_workers": self.detached_workers,
            "worker_idle_timeout_sec": self.worker_idle_timeout_sec,
            "worker_max_wall_sec": self.worker_max_wall_sec,
            "multi_identity_enabled": self.multi_identity_enabled,
            "max_active_leaders": self.max_active_leaders,
            "leader_idle_sec": self.leader_idle_sec,
            "leader_per_channel": self.leader_per_channel,
            "chief_effort": self.chief_effort,
            "waterline": self.waterline.to_dict(),
        }
        if self.model_routing:
            out["model_routing"] = copy.deepcopy(self.model_routing)
        if self.auto_check_presets:
            out["auto_check_presets"] = True
        if not self.check_fail_auto_l2:
            out["check_fail_auto_l2"] = False
        if not self.triad_advisory:
            out["triad_advisory"] = False
        if self.projection_dir:
            out["projection_dir"] = self.projection_dir
        if self.gc_worktree_max_age_hours != 72.0:
            out["gc_worktree_max_age_hours"] = self.gc_worktree_max_age_hours
        if self.gc_stream_max_age_days != 3.0:
            out["gc_stream_max_age_days"] = self.gc_stream_max_age_days
        return out


def resolve_model_routing(
    routing_map: Optional[Dict[str, Dict[str, str]]],
    *,
    worker_role: str = "",
    tier: str = "",
) -> Dict[str, str]:
    """Resolves `(agent, model, effort)` overrides for `(worker_role, tier)` with specificity fallback."""
    if not isinstance(routing_map, dict) or not routing_map:
        return {}
    role = str(worker_role or "").strip().lower()
    t = str(tier or "").strip().lower()
    candidates: List[str] = []
    if role and t:
        candidates.append(f"{role}:{t}")
    if role:
        candidates.append(role)
    if t:
        candidates.append(f"*:{t}")
    candidates.append("*")
    for key in candidates:
        entry = routing_map.get(key)
        if isinstance(entry, dict):
            return {
                k: str(entry.get(k) or "").strip()
                for k in ("agent", "model", "effort")
                if str(entry.get(k) or "").strip()
            }
    return {}


@dataclass
class PromptsConfig:
    """Optional configuration overrides/extensions for role-based prompts, domain checklists & tier caps."""

    roles: Dict[str, Any] = field(default_factory=dict)
    domains: Dict[str, str] = field(default_factory=dict)
    tiers: Dict[str, Dict[str, int]] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: Any) -> "PromptsConfig":
        if not isinstance(raw, dict):
            return cls()
        roles: Dict[str, Any] = {}
        raw_roles = raw.get("roles")
        if isinstance(raw_roles, dict):
            for k, v in raw_roles.items():
                rk = str(k).strip().lower()
                if not rk:
                    continue
                if isinstance(v, str):
                    roles[rk] = v
                elif isinstance(v, dict):
                    entry: Dict[str, Any] = {}
                    if "mode" in v and v["mode"] is not None:
                        entry["mode"] = str(v["mode"]).strip().lower()
                    if "content" in v and v["content"] is not None:
                        entry["content"] = str(v["content"])
                    if "file" in v and v["file"] is not None:
                        entry["file"] = str(v["file"]).strip()
                    if "requires_write" in v:
                        entry["requires_write"] = bool(v["requires_write"])
                    roles[rk] = entry

        domains: Dict[str, str] = {}
        raw_domains = raw.get("domains")
        if isinstance(raw_domains, dict):
            for k, v in raw_domains.items():
                dk = str(k).strip().lower()
                dv = str(v or "").strip()
                if dk and dv:
                    domains[dk] = dv

        tiers: Dict[str, Dict[str, int]] = {}
        raw_tiers = raw.get("tiers")
        if isinstance(raw_tiers, dict):
            from fulcrum.core.role_prompts import (
                MAX_CR_ROUNDS_LIMIT,
                MAX_NIT_CAP_LIMIT,
                validate_bounded_positive_int,
            )

            for k, v in raw_tiers.items():
                tk = str(k).strip().lower()
                if tk not in ("t0", "t1", "t2"):
                    raise ValueError(f"Invalid prompts.tiers key `{k}`; expected one of t0, t1, t2")
                if not isinstance(v, dict):
                    raise ValueError(f"prompts.tiers.{tk} must be an object")
                t_entry: Dict[str, int] = {}
                for num_key, max_lim in (("max_cr_rounds", MAX_CR_ROUNDS_LIMIT), ("nit_cap", MAX_NIT_CAP_LIMIT)):
                    if num_key in v and v[num_key] is not None:
                        parsed = validate_bounded_positive_int(
                            v[num_key], f"prompts.tiers.{tk}.{num_key}", min_value=1, max_value=max_lim
                        )
                        if parsed is not None:
                            t_entry[num_key] = parsed
                if t_entry:
                    tiers[tk] = t_entry

        return cls(roles=roles, domains=domains, tiers=tiers)

    def is_empty(self) -> bool:
        return not (self.roles or self.domains or self.tiers)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "roles": copy.deepcopy(self.roles),
            "domains": dict(self.domains),
            "tiers": copy.deepcopy(self.tiers),
        }


@dataclass
class WorkerProfileConfig:
    """Reusable role/model/prompt preset for dynamically spawned workers."""

    id: str
    agent: str = ""
    model: str = ""
    effort: str = ""
    permission_mode: str = ""
    system_prompt: str = ""
    name: str = ""
    role: str = ""
    workspace: str = ""
    system_prompt_file: str = ""
    gateway_id: str = ""
    worker_role: str = ""
    exec_mode: str = ""
    tier: str = ""
    domains: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "agent": self.agent,
            "model": self.model,
            "effort": self.effort,
            "permission_mode": self.permission_mode,
            "system_prompt": self.system_prompt,
        }
        if self.name:
            out["name"] = self.name
        if self.role:
            out["role"] = self.role
        if self.workspace:
            out["workspace"] = self.workspace
        if self.system_prompt_file:
            out["system_prompt_file"] = self.system_prompt_file
        if self.gateway_id:
            out["gateway_id"] = self.gateway_id
        if self.worker_role:
            out["worker_role"] = self.worker_role
        if self.exec_mode:
            out["exec_mode"] = self.exec_mode
        if self.tier:
            out["tier"] = self.tier
        if self.domains:
            out["domains"] = list(self.domains)
        return out


PROTOCOL_RUNTIMES = {"messages": "claude-code", "responses": "codex"}


def gateway_base_url(value: str) -> str:
    base = value.strip().rstrip("/")
    url = urlsplit(base)
    if url.scheme not in ("http", "https") or not url.hostname or url.username is not None or url.query or url.fragment:
        raise ValueError("请输入完整的 HTTP(S) Base URL，密钥请填在 API Key 栏。")
    return base


def provider_for_protocols(protocols: List[str]) -> str:
    if not isinstance(protocols, list) or not protocols or any(
        not isinstance(p, str) or p not in PROTOCOL_RUNTIMES for p in protocols
    ):
        raise ValueError("请至少选择一种网关支持的协议：Messages 或 Responses。")
    return "both" if len(set(protocols)) == 2 else PROTOCOL_RUNTIMES[protocols[0]]


@dataclass
class GatewayProfile:
    id: str
    label: str
    model: str
    base_url: str
    api_key: str
    proxy: str = ""
    enabled: bool = True
    extra_env: Dict[str, str] = field(default_factory=dict)
    raw_api_key: str = ""  # Preserves unexpanded ${ENV_VAR} syntax across persist_config()

    provider: str = "claude-code"

    def supports(self, engine: str) -> bool:
        norm = legacy_provider_name(engine)
        return self.provider in (norm, "both")

    def matches_destination(self, base_url: str, proxy: str) -> bool:
        return self.base_url.rstrip("/") == base_url.strip().rstrip("/") and self.proxy == proxy.strip()

    @property
    def protocols(self) -> List[str]:
        return [p for p, engine in PROTOCOL_RUNTIMES.items() if self.supports(engine)]

    def api_base_for(self, engine: str) -> str:
        # Messages appends /v1/messages; Codex appends /responses to its API prefix.
        root = self.base_url.rstrip("/").removesuffix("/v1")
        if legacy_provider_name(engine) == "claude-code":
            return root
        if self.provider == "both":
            return root + "/v1"
        return self.base_url

    @property
    def slot(self) -> str:
        return self.id

    @property
    def configured(self) -> bool:
        return bool(self.enabled and self.base_url.strip() and self.api_key.strip())

    def to_raw_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "label": self.label,
            "model": self.model,
            "base_url": self.base_url,
            "protocols": self.protocols,
            "api_key": self.raw_api_key if self.raw_api_key else self.api_key,
            "proxy": self.proxy,
            "enabled": self.enabled,
            "extra_env": dict(self.extra_env),
        }


@dataclass
class FulcrumConfig:
    config_path: str
    raw: Dict[str, Any]
    stored_raw: Dict[str, Any]
    node_name: str
    data_dir: str
    workspace_root: str
    worktrees_root: str
    db_path: str
    tasks_dir: str
    runtime: Dict[str, Any]
    chief: AgentSeatConfig
    workers: List[AgentSeatConfig]
    gateway_pool: List[GatewayProfile]
    gateway_timings: Dict[str, int]
    web_adapter: Dict[str, Any]
    plugins: List[Dict[str, Any]]
    feishu_adapter: Dict[str, Any] = field(default_factory=dict)
    agents: Dict[str, AgentCliConfig] = field(default_factory=dict)
    execution: ExecutionConfig = field(default_factory=ExecutionConfig)
    profiles: Dict[str, WorkerProfileConfig] = field(default_factory=dict)
    prompts: PromptsConfig = field(default_factory=PromptsConfig)
    projects: Dict[str, ProjectConfig] = field(default_factory=dict)
    solo_mode: bool = False

    @property
    def can_detect_native(self) -> bool:
        # A configured gateway, including a disabled one, retains its credential boundary.
        if not any(g.raw_api_key or g.api_key for g in self.gateway_pool):
            return True
        # Older starter configs referenced an unset ANTHROPIC_API_KEY on the stock primary.
        primary = self.gateway_pool[0]
        return (len(self.gateway_pool) == 1 and primary.id == "primary" and primary.enabled
                and primary.base_url == "https://api.anthropic.com" and not primary.api_key
                and primary.raw_api_key == "${ANTHROPIC_API_KEY}")

    @property
    def native_providers(self) -> List[str]:
        return self.runtime.get("native_cli", []) if self.can_detect_native else []

    @property
    def reports_dir(self) -> str:
        return os.path.join(self.data_dir, "reports")

    @property
    def runs_dir(self) -> str:
        return os.path.join(self.data_dir, "runs")

    @property
    def handoff_dir(self) -> str:
        return os.path.join(self.data_dir, "handoff")

    @property
    def leaders_dir(self) -> str:
        return os.path.join(self.data_dir, "leaders")

    @property
    def gateways(self) -> Dict[str, GatewayProfile]:
        """Dict view keyed by gateway id for backward compatibility and O(1) lookup."""
        return {g.id: g for g in self.gateway_pool}

    def all_seats(self) -> List[AgentSeatConfig]:
        return [self.chief, *self.workers]

    def workspace_for(self, seat: AgentSeatConfig) -> str:
        return os.path.abspath(os.path.expanduser(seat.workspace or self.workspace_root))

    def get_seat(self, seat_id: str) -> Optional[AgentSeatConfig]:
        key = (seat_id or "").strip().lower()
        for seat in self.all_seats():
            if seat.id.lower() == key:
                return seat
        return None


VALID_FEISHU_TEAM_MODES = ("owner_only", "tenant_readonly", "allowlist")


def normalize_feishu_adapter_config(raw: Any) -> Dict[str, Any]:
    """Validates and normalizes `adapters.feishu` team authorization policy (defaults fail-closed to owner_only)."""
    data = raw if isinstance(raw, dict) else {}
    mode = str(data.get("team_mode") or "owner_only").strip().lower()
    if mode not in VALID_FEISHU_TEAM_MODES:
        raise ValueError(
            f"Invalid adapters.feishu.team_mode: {mode!r} (expected one of {', '.join(VALID_FEISHU_TEAM_MODES)})"
        )

    def _clean_ids(val: Any, field_name: str) -> List[str]:
        if val is None or val == "":
            return []
        if isinstance(val, str):
            items = [p.strip() for p in re.split(r"[\s,;]+", val) if p.strip()]
        elif isinstance(val, list) and all(isinstance(x, str) for x in val):
            items = [x.strip() for x in val if x.strip()]
        else:
            raise ValueError(f"adapters.feishu.{field_name} must be a list of open_id strings")
        out: List[str] = []
        seen = set()
        for item in items:
            if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", item):
                raise ValueError(f"Invalid open_id in adapters.feishu.{field_name}: {item!r}")
            if item not in seen:
                seen.add(item)
                out.append(item)
        return out

    return {
        "team_mode": mode,
        "owner_open_ids": _clean_ids(data.get("owner_open_ids"), "owner_open_ids"),
        "readonly_open_ids": _clean_ids(data.get("readonly_open_ids"), "readonly_open_ids"),
        "allow_group_mention": bool(data.get("allow_group_mention", False)),
    }


def local_web_host(value: str) -> str:
    """Resolve the built-in Web listener to a numeric loopback address without DNS."""
    host = str(value).strip().lower()
    if host == "localhost":
        return "127.0.0.1"
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        addr = None
    if addr and addr.is_loopback and "%" not in host:
        return str(addr)
    raise ValueError("adapters.web.host 仅允许 localhost 或回环 IP，例如 127.0.0.1、::1。")


def resolve_config_path(explicit_path: Optional[str] = None) -> str:
    if explicit_path:
        return os.path.abspath(os.path.expanduser(explicit_path))
    env_p = os.environ.get("FULCRUM_CONFIG", "").strip()
    if env_p:
        return os.path.abspath(os.path.expanduser(env_p))
    local_p = os.path.abspath("./config.json")
    if os.path.exists(local_p):
        return local_p
    return os.path.expanduser("~/.fulcrum/config.json")


def init_config_file(path: Optional[str] = None, force: bool = False, with_token: bool = True, *,
                     discover_native: bool = True) -> str:
    target = resolve_config_path(path)
    if os.path.exists(target) and not force:
        return target
    cfg = default_config_dict()
    cfg["gateways"]["pool"][0]["api_key"] = ""
    cfg["runtime"]["native_cli"] = []
    if discover_native:
        from fulcrum.core.native_cli import apply_native_clis, discover_native_clis

        verified = discover_native_clis(cfg["runtime"])
        apply_native_clis(cfg["runtime"], verified)
        if verified:
            try:
                os.makedirs(os.path.expanduser(cfg["workspace_root"]), mode=0o700, exist_ok=True)
            except OSError:
                pass  # Web preflight shows the workspace check and lets the owner choose another path.
    if not with_token and sys.platform.startswith("linux"):
        try:
            with_token = 0 < os.geteuid() == pwd.getpwnam("fulcrum").pw_uid
        except KeyError:
            pass
    if with_token:
        cfg["adapters"]["web"]["auth_token"] = secrets.token_urlsafe(24)
    try:
        write_json_secure(target, cfg, overwrite=force)
    except FileExistsError:
        if force:
            raise
        # Another initializer saved the configuration while the CLI probes were running.
    return target


def _parse_gateway_pool(
    gw_raw: Dict[str, Any], unexpanded_gw_raw: Dict[str, Any], *,
    seats: List[AgentSeatConfig], default_engine: str,
) -> List[GatewayProfile]:
    """Parses ordered `gateways.pool` list; transparently migrates legacy `primary`/`backup` keys."""
    unexp = unexpanded_gw_raw or {}
    unexp_by_id: Dict[str, str] = {}
    if isinstance(unexp.get("pool"), list):
        for idx, ug in enumerate(unexp["pool"]):
            if isinstance(ug, dict):
                ugid = re.sub(r"[^a-zA-Z0-9_-]+", "-", str(ug.get("id") or f"gw-{idx + 1}")).strip("-").lower()
                if ugid and isinstance(ug.get("api_key"), str):
                    unexp_by_id[ugid] = ug["api_key"].strip()
    else:
        for legacy_key in ("primary", "backup"):
            ug = unexp.get(legacy_key)
            if isinstance(ug, dict) and isinstance(ug.get("api_key"), str):
                ugid = re.sub(r"[^a-zA-Z0-9_-]+", "-", str(ug.get("id") or legacy_key)).strip("-").lower()
                unexp_by_id[ugid] = ug["api_key"].strip()

    pool_raw = gw_raw.get("pool")
    items: List[Dict[str, Any]] = []
    if isinstance(pool_raw, list) and len(pool_raw) > 0:
        for idx, g in enumerate(pool_raw):
            if not isinstance(g, dict):
                continue
            gid = str(g.get("id") or f"gw-{idx + 1}").strip()
            items.append(dict(g, id=gid))
    else:
        for legacy_key in ("primary", "backup"):
            g = gw_raw.get(legacy_key)
            if isinstance(g, dict):
                items.append(dict(g, id=str(g.get("id") or legacy_key)))

    result: List[GatewayProfile] = []
    seen = set()
    for g in items:
        gid = re.sub(r"[^a-zA-Z0-9_-]+", "-", str(g.get("id") or "gw")).strip("-").lower() or "primary"
        if gid in seen:
            continue
        seen.add(gid)
        expanded_key = str(g.get("api_key") or "").strip()
        raw_key = unexp_by_id.get(gid, expanded_key)
        provider = str(g.get("provider") or "").strip().lower()
        if "protocols" in g:
            provider = provider_for_protocols(g["protocols"])
        if not provider:
            pins = {seat.runtime_provider or default_engine for seat in seats if seat.gateway_id == gid}
            model = str(g.get("model") or "").lower()
            if pins:
                provider = next(iter(pins)) if len(pins) == 1 else "both"
            elif model.startswith(("gpt-", "codex-", "o1", "o3", "o4")):
                provider = "codex"
            elif model.startswith("claude-"):
                provider = "claude-code"
            else:
                provider = default_engine
        if provider not in ("claude-code", "codex", "both"):
            raise ValueError(f"Unknown gateway provider for {gid}: {provider}")
        result.append(
            GatewayProfile(
                id=gid,
                label=str(g.get("label") or gid.title()),
                model=str(g.get("model") or "claude-sonnet-4-5"),
                base_url=str(g.get("base_url") or "").rstrip("/"),
                api_key=expanded_key,
                proxy=str(g.get("proxy") or "").strip(),
                enabled=bool(g.get("enabled", True)),
                extra_env={str(k): str(v) for k, v in (g.get("extra_env") or {}).items()},
                raw_api_key=raw_key,
                provider=provider,
            )
        )
    if not result:
        result.append(
            GatewayProfile(
                id="primary",
                label="Primary Gateway",
                model="claude-sonnet-4-5",
                base_url="https://api.anthropic.com",
                api_key="",
                enabled=True,
                raw_api_key="${ANTHROPIC_API_KEY}",
            )
        )
    return result


def _parse_agents(
    agents_raw: Any,
    runtime_expanded: Dict[str, Any],
    user_raw: Dict[str, Any],
) -> Dict[str, AgentCliConfig]:
    """Parses `agents` section and derives defaults from legacy `runtime.claude_bin` / `codex_bin`."""
    user_runtime = user_raw.get("runtime") if isinstance(user_raw.get("runtime"), dict) else {}
    user_agents = user_raw.get("agents") if isinstance(user_raw.get("agents"), dict) else {}
    agents: Dict[str, AgentCliConfig] = {
        "claude": AgentCliConfig(
            id="claude",
            bin=str(runtime_expanded.get("claude_bin") or "claude"),
            enabled=True,
            default_model="",
            gateway_protocols=["messages"],
            extra_args=[],
        ),
        "codex": AgentCliConfig(
            id="codex",
            bin=str(runtime_expanded.get("codex_bin") or "codex"),
            enabled=True,
            default_model="",
            gateway_protocols=["responses"],
            extra_args=[],
        ),
        "gemini": AgentCliConfig(
            id="gemini",
            bin=str(runtime_expanded.get("gemini_bin") or detect_gemini_binary() or "gemini"),
            enabled=True,
            default_model="",
            gateway_protocols=[],
            extra_args=[],
        ),
    }

    if isinstance(agents_raw, dict):
        for raw_key, item in agents_raw.items():
            if not isinstance(item, dict):
                continue
            aid = normalize_agent_id(str(raw_key))
            if not aid:
                continue
            base = agents.get(aid) or AgentCliConfig(id=aid, bin=aid)
            bin_val = str(item.get("bin") or base.bin or aid).strip()
            protocols = (
                [str(p).strip().lower() for p in item["gateway_protocols"] if str(p).strip()]
                if isinstance(item.get("gateway_protocols"), list)
                else list(base.gateway_protocols)
            )
            extra_args = (
                [str(a) for a in item["extra_args"]]
                if isinstance(item.get("extra_args"), list)
                else list(base.extra_args)
            )
            agents[aid] = AgentCliConfig(
                id=aid,
                bin=bin_val,
                enabled=bool(item.get("enabled", base.enabled)),
                default_model=str(item.get("default_model") if "default_model" in item else base.default_model).strip(),
                gateway_protocols=protocols,
                extra_args=extra_args,
            )

    # Sync back explicit agents.<id>.bin when legacy runtime.*_bin was not explicitly set
    if user_agents:
        if "claude_bin" not in user_runtime and "claude" in agents:
            runtime_expanded["claude_bin"] = agents["claude"].bin
        if "codex_bin" not in user_runtime and "codex" in agents:
            runtime_expanded["codex_bin"] = agents["codex"].bin

    return agents


def _parse_execution(
    exec_raw: Any,
    runtime_expanded: Dict[str, Any],
    workers: List[AgentSeatConfig],
    user_raw: Dict[str, Any],
) -> ExecutionConfig:
    """Parses `execution` section and migrates legacy `fleet.workers` count & `runtime` settings."""
    data = exec_raw if isinstance(exec_raw, dict) else {}
    user_runtime = user_raw.get("runtime") if isinstance(user_raw.get("runtime"), dict) else {}

    if "max_concurrent_workers" in data and data["max_concurrent_workers"] is not None:
        max_workers = max(1, int(data["max_concurrent_workers"]))
    else:
        max_workers = max(1, len(workers))

    if "max_write_workers" in data and data["max_write_workers"] is not None:
        max_write_workers = int(data["max_write_workers"])
        if not (1 <= max_write_workers <= max_workers):
            raise ValueError(
                f"execution.max_write_workers must satisfy 1 <= max_write_workers <= max_concurrent_workers "
                f"(got max_write_workers={max_write_workers}, max_concurrent_workers={max_workers})"
            )
    else:
        max_write_workers = max(1, min(3, max_workers))

    raw_default_agent = data.get("default_agent")
    if isinstance(raw_default_agent, str) and raw_default_agent.strip():
        default_agent = normalize_agent_id(raw_default_agent)
    else:
        default_agent = normalize_agent_id(str(runtime_expanded.get("provider") or "claude-code")) or "claude"

    if "idle_warm_sec" in data and data["idle_warm_sec"] is not None:
        idle_warm_sec = max(0, int(data["idle_warm_sec"]))
        if "idle_warm_sec" not in user_runtime:
            runtime_expanded["idle_warm_sec"] = idle_warm_sec
    else:
        idle_warm_sec = max(0, int(runtime_expanded.get("idle_warm_sec", 300)))

    auto_release = bool(data.get("auto_release", True))
    detached_workers = bool(data.get("detached_workers", True))
    raw_idle_to = data.get("worker_idle_timeout_sec")
    worker_idle_timeout_sec = max(1, int(raw_idle_to)) if raw_idle_to is not None else 900
    raw_wall_to = data.get("worker_max_wall_sec")
    worker_max_wall_sec = max(1, int(raw_wall_to)) if raw_wall_to is not None else 3600
    multi_identity_enabled = bool(data.get("multi_identity_enabled", False))
    raw_max_leaders = data.get("max_active_leaders")
    max_active_leaders = max(1, int(raw_max_leaders)) if raw_max_leaders is not None else 6
    raw_leader_idle = data.get("leader_idle_sec")
    leader_idle_sec = max(0, int(raw_leader_idle)) if raw_leader_idle is not None else 300
    leader_per_channel = bool(data.get("leader_per_channel", False))
    raw_mr = data.get("model_routing")
    model_routing: Dict[str, Dict[str, str]] = {}
    if isinstance(raw_mr, dict):
        for rk, rv in raw_mr.items():
            key = str(rk or "").strip().lower()
            if not key or not isinstance(rv, dict):
                continue
            cleaned: Dict[str, str] = {}
            for fld in ("agent", "model", "effort"):
                val = str(rv.get(fld) or "").strip()
                if val:
                    cleaned[fld] = normalize_agent_id(val) if fld == "agent" else (val.lower() if fld == "effort" else val)
            if cleaned:
                model_routing[key] = cleaned
    auto_check_presets = bool(data.get("auto_check_presets", False))
    check_fail_auto_l2 = bool(data.get("check_fail_auto_l2", True))
    triad_advisory = bool(data.get("triad_advisory", True))
    projection_dir = str(data.get("projection_dir") or "").strip()
    raw_gc_wt = data.get("gc_worktree_max_age_hours")
    gc_worktree_max_age_hours = max(1.0, float(raw_gc_wt)) if raw_gc_wt is not None else 72.0
    raw_gc_st = data.get("gc_stream_max_age_days")
    gc_stream_max_age_days = max(0.1, float(raw_gc_st)) if raw_gc_st is not None else 3.0
    raw_chief_effort = str(data.get("chief_effort") or "").strip().lower()
    if raw_chief_effort not in ("", "default", "low", "medium", "high", "max"):
        raise ValueError(f"Invalid execution.chief_effort: {raw_chief_effort!r}")
    waterline = TokenWaterlineConfig.from_dict(data.get("waterline"))
    return ExecutionConfig(
        max_concurrent_workers=max_workers,
        max_write_workers=max_write_workers,
        default_agent=default_agent,
        idle_warm_sec=idle_warm_sec,
        auto_release=auto_release,
        detached_workers=detached_workers,
        worker_idle_timeout_sec=worker_idle_timeout_sec,
        worker_max_wall_sec=worker_max_wall_sec,
        multi_identity_enabled=multi_identity_enabled,
        max_active_leaders=max_active_leaders,
        leader_idle_sec=leader_idle_sec,
        leader_per_channel=leader_per_channel,
        chief_effort=raw_chief_effort,
        model_routing=model_routing,
        auto_check_presets=auto_check_presets,
        check_fail_auto_l2=check_fail_auto_l2,
        triad_advisory=triad_advisory,
        projection_dir=projection_dir,
        gc_worktree_max_age_hours=gc_worktree_max_age_hours,
        gc_stream_max_age_days=gc_stream_max_age_days,
        waterline=waterline,
    )


def _parse_profiles(
    profiles_raw: Any,
    unexpanded_profiles_raw: Any,
    workers: List[AgentSeatConfig],
    *,
    explicit_profiles: bool = False,
) -> Dict[str, WorkerProfileConfig]:
    """Derives worker profiles from legacy `fleet.workers` when `profiles` is absent, or parses explicit `profiles`."""
    profiles: Dict[str, WorkerProfileConfig] = {}
    if not explicit_profiles:
        for w in workers:
            profiles[w.id] = WorkerProfileConfig(
                id=w.id,
                agent=normalize_agent_id(w.runtime_provider),
                model="",
                effort="",
                permission_mode=w.permission_mode,
                system_prompt=w.system_prompt,
                name=w.name,
                role=w.role,
                workspace=w.workspace,
                system_prompt_file=w.system_prompt_file,
                gateway_id=w.gateway_id,
            )

    raw_map = unexpanded_profiles_raw if isinstance(unexpanded_profiles_raw, dict) else {}
    if isinstance(profiles_raw, dict):
        for raw_id, item in profiles_raw.items():
            if not isinstance(item, dict):
                continue
            pid = str(raw_id).strip()
            if not pid:
                continue
            raw_item = raw_map.get(raw_id) if isinstance(raw_map.get(raw_id), dict) else {}
            sys_prompt = raw_item.get("system_prompt") if "system_prompt" in raw_item else item.get("system_prompt")
            existing = profiles.get(pid)
            profiles[pid] = WorkerProfileConfig(
                id=pid,
                agent=normalize_agent_id(str(item.get("agent") if "agent" in item else (existing.agent if existing else ""))),
                model=str(item.get("model") if "model" in item else (existing.model if existing else "")).strip(),
                effort=str(item.get("effort") if "effort" in item else (existing.effort if existing else "")).strip().lower(),
                permission_mode=str(
                    item.get("permission_mode") if "permission_mode" in item else (existing.permission_mode if existing else "")
                ).strip().lower(),
                system_prompt=str(sys_prompt if sys_prompt is not None else (existing.system_prompt if existing else "")),
                name=str(item.get("name") if "name" in item else (existing.name if existing else "")),
                role=str(item.get("role") if "role" in item else (existing.role if existing else "")),
                workspace=str(item.get("workspace") if "workspace" in item else (existing.workspace if existing else "")),
                system_prompt_file=str(
                    item.get("system_prompt_file")
                    if "system_prompt_file" in item
                    else (existing.system_prompt_file if existing else "")
                ),
                gateway_id=str(
                    item.get("gateway_id") if "gateway_id" in item else (existing.gateway_id if existing else "")
                ).strip().lower(),
                worker_role=str(
                    item.get("worker_role") if "worker_role" in item else (existing.worker_role if existing else "")
                ).strip().lower(),
                exec_mode=str(
                    item.get("exec_mode") if "exec_mode" in item else (existing.exec_mode if existing else "")
                ).strip().lower(),
                tier=str(
                    item.get("tier") if "tier" in item else (existing.tier if existing else "")
                ).strip().lower(),
                domains=[
                    str(d).strip().lower()
                    for d in (
                        item.get("domains")
                        if isinstance(item.get("domains"), list)
                        else (
                            [p.strip() for p in str(item.get("domains") or "").split(",") if p.strip()]
                            if "domains" in item
                            else (existing.domains if existing else [])
                        )
                    )
                    if str(d).strip()
                ],
            )

    return profiles


def clear_gateway_bindings(fleet: dict, removed_ids: set, profiles: Optional[dict] = None) -> None:
    for seat in [fleet.get("chief"), *(fleet.get("workers") or [])]:
        if isinstance(seat, dict) and str(expand_env_vars(seat.get("gateway_id") or "")).strip().lower() in removed_ids:
            seat["gateway_id"] = ""
    if isinstance(profiles, dict):
        for prof in profiles.values():
            if isinstance(prof, dict) and str(expand_env_vars(prof.get("gateway_id") or "")).strip().lower() in removed_ids:
                prof["gateway_id"] = ""


def load_config(explicit_path: Optional[str] = None) -> FulcrumConfig:
    path = resolve_config_path(explicit_path)
    user_raw: Dict[str, Any] = {}
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as fh:
            loaded = json.load(fh)
            if isinstance(loaded, dict):
                user_raw = loaded

    cfg = config_from_dict(path, user_raw, prepare_dirs=True)
    # Older versions could leave deleted gateway IDs on seats or profiles. Repair on the next normal save.
    missing = (
        {s.gateway_id for s in cfg.all_seats() if s.gateway_id}
        | {p.gateway_id for p in cfg.profiles.values() if p.gateway_id}
    ) - cfg.gateways.keys()
    if missing:
        clear_gateway_bindings(cfg.stored_raw["fleet"], missing, cfg.stored_raw.get("profiles"))
        cfg = config_from_dict(path, cfg.stored_raw)
    return cfg


def config_from_dict(path: str, user_raw: Dict[str, Any], *, prepare_dirs: bool = False) -> FulcrumConfig:
    merged = _deep_merge(default_config_dict(), user_raw)
    # If user provided legacy primary/backup without pool, prefer user's legacy keys over default pool
    user_gw = user_raw.get("gateways") if isinstance(user_raw.get("gateways"), dict) else {}
    if user_gw and "pool" not in user_gw and ("primary" in user_gw or "backup" in user_gw):
        merged["gateways"].pop("pool", None)

    expanded = expand_env_vars(merged)

    for raw, parsed in zip(merged["fleet"].get("workers") or [], expanded["fleet"].get("workers") or []):
        if isinstance(raw, dict) and "system_prompt" in raw:
            parsed["system_prompt"] = raw["system_prompt"]
    if "system_prompt" in merged["fleet"]["chief"]:
        expanded["fleet"]["chief"]["system_prompt"] = merged["fleet"]["chief"]["system_prompt"]

    data_dir = os.path.abspath(os.path.expanduser(expanded.get("data_dir") or "~/.fulcrum"))
    workspace_root = os.path.abspath(os.path.expanduser(expanded.get("workspace_root") or "~/workspace"))
    worktrees_root = os.path.abspath(
        os.path.expanduser(expanded.get("worktrees_root") or os.path.join(data_dir, "worktrees"))
    )
    if prepare_dirs:
        os.makedirs(data_dir, mode=0o700, exist_ok=True)
        os.makedirs(os.path.join(data_dir, "tasks"), mode=0o700, exist_ok=True)

    fleet_raw = expanded.get("fleet") or {}
    chief_raw = fleet_raw.get("chief") or {}
    chief = AgentSeatConfig(
        id=str(chief_raw.get("id") or "chief"),
        name=str(chief_raw.get("name") or "Personal Assistant"),
        role=str(chief_raw.get("role") or "Manages delegated goals and requests owner decisions when needed"),
        is_chief=True,
        system_prompt_file=str(chief_raw.get("system_prompt_file") or ""),
        system_prompt=str(chief_raw.get("system_prompt") or ""),
        workspace=str(chief_raw.get("workspace") or ""),
        runtime_provider=str(chief_raw.get("runtime_provider") or "").strip().lower(),
        gateway_id=str(chief_raw.get("gateway_id") or "").strip().lower(),
        permission_mode=str(chief_raw.get("permission_mode") or "").strip().lower(),
    )

    workers: List[AgentSeatConfig] = []
    for item in fleet_raw.get("workers") or []:
        if not isinstance(item, dict) or not item.get("id"):
            continue
        workers.append(
            AgentSeatConfig(
                id=str(item["id"]).strip(),
                name=str(item.get("name") or f"Worker {item['id']}"),
                role=str(item.get("role") or DEFAULT_WORKER_ROLE),
                is_chief=False,
                system_prompt_file=str(item.get("system_prompt_file") or ""),
                system_prompt=str(item.get("system_prompt") or ""),
                workspace=str(item.get("workspace") or ""),
                runtime_provider=str(item.get("runtime_provider") or "").strip().lower(),
                gateway_id=str(item.get("gateway_id") or "").strip().lower(),
                permission_mode=str(item.get("permission_mode") or "").strip().lower(),
            )
        )

    gw_raw = expanded.get("gateways") or {}
    gateway_pool = _parse_gateway_pool(
        gw_raw, merged.get("gateways") or {}, seats=[chief, *workers],
        default_engine=str(expanded["runtime"].get("provider") or "claude-code"),
    )
    gateway_timings = {
        "primary_cooldown_sec": int(gw_raw.get("primary_cooldown_sec") or 600),
        "extend_cooldown_sec": int(gw_raw.get("extend_cooldown_sec") or 300),
        "backup_cooldown_sec": int(gw_raw.get("backup_cooldown_sec") or 180),
    }

    adapters_raw = expanded.get("adapters") or {}
    web_adapter = dict(adapters_raw.get("web") or {})
    feishu_adapter = normalize_feishu_adapter_config(adapters_raw.get("feishu"))
    plugins = [p for p in (adapters_raw.get("plugins") or []) if isinstance(p, dict)]

    runtime_dict = dict(expanded.get("runtime") or {})
    agents = _parse_agents(expanded.get("agents"), runtime_dict, user_raw)
    execution = _parse_execution(expanded.get("execution"), runtime_dict, workers, user_raw)
    explicit_profiles = isinstance(user_raw.get("profiles"), dict)
    profiles = _parse_profiles(
        expanded.get("profiles"),
        merged.get("profiles"),
        workers,
        explicit_profiles=explicit_profiles,
    )
    prompts_cfg = PromptsConfig.from_dict(merged.get("prompts"))
    from fulcrum.core.role_prompts import validate_profile_role_fields

    for pid, prof in profiles.items():
        if prof.worker_role or prof.exec_mode or prof.tier or prof.domains:
            try:
                validated = validate_profile_role_fields(
                    worker_role=prof.worker_role,
                    exec_mode=prof.exec_mode,
                    tier=prof.tier,
                    domains=prof.domains,
                    permission_mode=prof.permission_mode,
                    prompts_config=prompts_cfg,
                )
            except ValueError as exc:
                raise ValueError(f"Invalid profile `{pid}` role configuration: {exc}") from exc
            prof.worker_role = validated["worker_role"]
            prof.exec_mode = validated["exec_mode"]
            prof.tier = validated["tier"]
            prof.domains = validated["domains"]

    projects_cfg = parse_projects_dict(
        expanded.get("projects"),
        data_dir=data_dir,
        strict_paths=False,
    )

    return FulcrumConfig(
        config_path=path,
        raw=expanded,
        stored_raw=merged,
        node_name=str(expanded.get("node_name") or "local-workstation"),
        data_dir=data_dir,
        workspace_root=workspace_root,
        worktrees_root=worktrees_root,
        db_path=os.path.join(data_dir, "fulcrum.db"),
        tasks_dir=os.path.join(data_dir, "tasks"),
        runtime=runtime_dict,
        chief=chief,
        workers=workers,
        gateway_pool=gateway_pool,
        gateway_timings=gateway_timings,
        web_adapter=web_adapter,
        feishu_adapter=feishu_adapter,
        plugins=plugins,
        agents=agents,
        execution=execution,
        profiles=profiles,
        prompts=prompts_cfg,
        projects=projects_cfg,
    )


def persist_config(config: FulcrumConfig) -> None:
    """Persists current in-memory FulcrumConfig changes safely to `config.config_path` (0600)."""
    payload = copy.deepcopy(config.stored_raw)
    payload["node_name"] = config.node_name
    payload["workspace_root"] = config.workspace_root
    payload["worktrees_root"] = config.worktrees_root
    payload.setdefault("runtime", {})
    if "native_cli" in config.runtime:
        payload["runtime"]["native_cli"] = list(config.native_providers)
    payload["runtime"]["provider"] = str(config.runtime.get("provider") or "claude-code")
    payload["runtime"]["permission_mode"] = str(config.runtime.get("permission_mode") or DEFAULT_PERMISSION_MODE)
    payload["runtime"]["l3_guardrails"] = bool(config.runtime.get("l3_guardrails", True))
    payload["runtime"]["claude_bin"] = config.runtime.get("claude_bin", "claude")
    payload["runtime"]["codex_bin"] = config.runtime.get("codex_bin", "codex")
    payload["runtime"]["idle_warm_sec"] = int(config.runtime.get("idle_warm_sec", 300))
    payload["runtime"]["sticky_window_sec"] = int(config.runtime.get("sticky_window_sec", 5400))

    fleet_section = payload.setdefault("fleet", {})
    fleet_section["chief"] = config.chief.to_dict()
    fleet_section["workers"] = [w.to_dict() for w in config.workers]

    payload["agents"] = {aid: ac.to_dict() for aid, ac in (config.agents or {}).items()}
    if config.execution:
        payload["execution"] = config.execution.to_dict()
    payload["profiles"] = {pid: pc.to_dict() for pid, pc in (config.profiles or {}).items()}
    if config.projects:
        payload["projects"] = {pid: pc.to_dict() for pid, pc in config.projects.items()}
    else:
        payload.pop("projects", None)
    if config.prompts and not config.prompts.is_empty():
        payload["prompts"] = config.prompts.to_dict()

    gw_section = payload.setdefault("gateways", {})
    gw_section.pop("primary", None)
    gw_section.pop("backup", None)
    gw_section["pool"] = [g.to_raw_dict() for g in config.gateway_pool]
    gw_section.update(config.gateway_timings)

    adapters_section = payload.setdefault("adapters", {})
    fs_cfg = normalize_feishu_adapter_config(getattr(config, "feishu_adapter", None))
    if (
        fs_cfg["team_mode"] != "owner_only"
        or fs_cfg["owner_open_ids"]
        or fs_cfg["readonly_open_ids"]
        or fs_cfg["allow_group_mention"]
    ):
        adapters_section["feishu"] = fs_cfg
    elif "feishu" in adapters_section:
        adapters_section["feishu"] = fs_cfg

    config.stored_raw = payload
    write_json_secure(config.config_path, payload)


def run_preflight_checks(config: FulcrumConfig, seat: Optional[AgentSeatConfig] = None) -> Dict[str, Any]:
    """
    Checks all prerequisites required for closed-loop execution:
    1. Active Agent Runtime CLI binary (Claude Code or OpenAI Codex CLI) available;
    2. Workspace directory exists and is accessible;
    3. A verified native connection or a compatible managed gateway for each seat;
    4. Git CLI available for isolated multi-repo worktrees.
    """
    checks: List[Dict[str, Any]] = []

    if seat is None and config.web_adapter.get("enabled", True):
        try:
            local_web_host(config.web_adapter.get("host") or "127.0.0.1")
        except ValueError as exc:
            checks.append({"id": "web_host", "title": "Local Web listener", "ok": False, "required": True,
                           "detail": str(exc), "fix_hint": "Set adapters.web.host to 127.0.0.1 or ::1."})

    provider = str(config.runtime.get("provider") or "claude-code").strip().lower()
    if provider not in ("claude-code", "codex"):
        provider = "claude-code"

    configured_claude = str(config.runtime.get("claude_bin") or "claude")
    resolved_claude = detect_claude_binary(configured_claude)
    configured_codex = str(config.runtime.get("codex_bin") or "codex")
    resolved_codex = detect_codex_binary(configured_codex)

    checked_seats = [seat] if seat else config.all_seats()
    binaries = {"claude-code": resolved_claude, "codex": resolved_codex}
    for engine in sorted({seat.runtime_provider or provider for seat in checked_seats}):
        binary = binaries.get(engine)
        seats = ", ".join(seat.id for seat in checked_seats if (seat.runtime_provider or provider) == engine)
        checks.append({
            "id": "runtime_cli" if engine == provider else f"runtime_cli_{engine}",
            "title": f"{engine} CLI ({seats})", "ok": bool(binary), "required": True,
            "detail": binary or f"{engine} executable not found",
            "fix_hint": f"Install {engine} or set the path to its executable.",
        })

    if os.geteuid() == 0 and any(
        (s.runtime_provider or provider) == "claude-code" and
        (s.permission_mode or config.runtime.get("permission_mode") or DEFAULT_PERMISSION_MODE) == "full_auto"
        for s in checked_seats
    ):
        checks.append({"id": "claude_root", "title": "Claude Code 全自动模式和 root 用户",
                       "ok": False, "required": False,
                       "detail": "当前服务以 root 运行。Claude Code 可能拒绝启动全自动模式。",
                       "fix_hint": "用普通系统用户启动服务，或在高级设置中将 Claude 席位设为 safe。"})
    for workspace in sorted({config.workspace_for(seat) for seat in checked_seats}):
        seats = ", ".join(seat.id for seat in checked_seats if config.workspace_for(seat) == workspace)
        checks.append({
            "id": "workspace" if workspace == config.workspace_root else f"workspace_{seats}",
            "title": f"Workspace ({seats})", "ok": os.path.isdir(workspace), "required": True,
            "detail": workspace, "fix_hint": "Choose an existing directory or enable directory creation in setup.",
        })
    for seat in checked_seats:
        if seat.system_prompt_file and not seat.system_prompt:
            prompt_path = os.path.expanduser(seat.system_prompt_file)
            checks.append({
                "id": f"prompt_{seat.id}", "title": f"Prompt file ({seat.name})",
                "ok": os.path.isfile(prompt_path) and os.access(prompt_path, os.R_OK),
                "required": True, "detail": prompt_path, "fix_hint": "Choose a readable prompt file or enter a system prompt.",
            })

    ready_gws = [g for g in config.gateway_pool if g.configured]
    native = config.native_providers
    missing_engines = set()
    for current in checked_seats:
        engine = current.runtime_provider or provider
        if not current.gateway_id and engine in native:
            continue
        if not any(g.supports(engine) for g in ready_gws):
            missing_engines.add(engine)
    if missing_engines:
        connection = "缺少可用连接：" + ", ".join(sorted(missing_engines))
    elif native:
        connection = "沿用本机 CLI 的登录和默认模型：" + ", ".join(native)
    else:
        connection = f"{len(ready_gws)} 个网关已配置"
    checks.append({
        "id": "llm_gateway", "title": "模型连接", "ok": not missing_engines, "required": True, "detail": connection,
        "fix_hint": "在服务账号下完成 CLI 登录后重新检测，或在设置中填写自定义网关。",
    })

    # 4. Git CLI
    git_bin = shutil.which("git")
    checks.append(
        {
            "id": "git_cli",
            "title": "Git CLI (Multi-Repo Worktrees)",
            "ok": bool(git_bin),
            "required": False,
            "detail": git_bin or "git not found in PATH",
            "fix_hint": "Install Git to enable isolated per-task multi-repo worktrees.",
        }
    )

    missing = [c["id"] for c in checks if c["required"] and not c["ok"]]
    return {
        "ready": len(missing) == 0,
        "missing": missing,
        "checks": checks,
        "settings": {
            "config_path": config.config_path,
            "node_name": config.node_name,
            "workspace_root": config.workspace_root,
            "runtime_provider": provider,
            "native_cli": native,
            "can_detect_native": config.can_detect_native,
            "permission_mode": str(config.runtime.get("permission_mode") or DEFAULT_PERMISSION_MODE),
            "l3_guardrails": bool(config.runtime.get("l3_guardrails", True)),
            "claude_bin": resolved_claude or configured_claude,
            "codex_bin": resolved_codex or configured_codex,
            "detected_runtimes": {
                "claude-code": bool(resolved_claude),
                "codex": bool(resolved_codex),
            },
            "idle_warm_sec": int(config.runtime.get("idle_warm_sec", 300)),
            "sticky_window_sec": int(config.runtime.get("sticky_window_sec", 5400)),
            "worker_count": len(config.workers),
            "chief": config.chief.to_dict(),
            "workers": [w.to_dict() for w in config.workers],
            "agents": {aid: ac.to_dict() for aid, ac in config.agents.items()},
            "execution": config.execution.to_dict(),
            "profiles": {pid: pc.to_dict() for pid, pc in config.profiles.items()},
            "feishu": normalize_feishu_adapter_config(getattr(config, "feishu_adapter", None)),
        },
    }

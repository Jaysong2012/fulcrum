"""Configuration schema, environment expansion, preflight self-checks, and hot persistence."""

from __future__ import annotations

import copy
import json
import os
import re
import secrets
import shutil
import subprocess
import tempfile
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

DEFAULT_DATA_DIR = os.path.expanduser("~/.fulcrum")
DEFAULT_CONFIG_PATH = os.path.join(DEFAULT_DATA_DIR, "config.json")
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


def write_json_secure(path: str, payload: Any) -> None:
    """Atomically writes JSON with 0600 permissions so secrets never leak to other local users."""
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, mode=0o700, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".fulcrum.", suffix=".tmp", dir=parent)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
        os.chmod(path, 0o600)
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
            wid = labels[idx] if idx < len(labels) else f"W{idx + 1}"
            out.append(
                AgentSeatConfig(
                    id=wid,
                    name=f"Engineer {wid}",
                    role="Full-stack autonomous software engineer",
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
            "permission_mode": "safe",
            "l3_guardrails": True,
            "claude_bin": detect_claude_binary() or "claude",
            "codex_bin": detect_codex_binary() or "codex",
            "timeout_sec": 1800,
            "sticky_window_sec": 5400,
            "idle_warm_sec": 300,
            "max_session_mb": 4.0,
            "max_turns": 35,
            "auto_compact_turns": 25,
            "auto_compact_mb": 2.0,
            "extra_env": {
                "CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS": "0",
            },
        },
        "fleet": {
            "chief": {
                "id": "chief",
                "name": "Chief of Staff",
                "role": "Coordinator & exception-driven decision proxy",
                "system_prompt_file": "",
            },
            "workers": [
                {"id": "A", "name": "Engineer A", "role": "Full-stack autonomous software engineer"},
                {"id": "B", "name": "Engineer B", "role": "Full-stack autonomous software engineer"},
                {"id": "C", "name": "Engineer C", "role": "Full-stack autonomous software engineer"},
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
    permission_mode: str = ""   # "" = inherit global | "safe" | "read_only" | "full_auto"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "role": self.role,
            "system_prompt_file": self.system_prompt_file,
            "runtime_provider": self.runtime_provider,
            "gateway_id": self.gateway_id,
            "permission_mode": self.permission_mode,
        }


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

    @property
    def gateways(self) -> Dict[str, GatewayProfile]:
        """Dict view keyed by gateway id for backward compatibility and O(1) lookup."""
        return {g.id: g for g in self.gateway_pool}

    def all_seats(self) -> List[AgentSeatConfig]:
        return [self.chief, *self.workers]

    def get_seat(self, seat_id: str) -> Optional[AgentSeatConfig]:
        key = (seat_id or "").strip().lower()
        for seat in self.all_seats():
            if seat.id.lower() == key:
                return seat
        return None


def resolve_config_path(explicit_path: Optional[str] = None) -> str:
    if explicit_path:
        return os.path.abspath(os.path.expanduser(explicit_path))
    env_p = os.environ.get("FULCRUM_CONFIG", "").strip()
    if env_p:
        return os.path.abspath(os.path.expanduser(env_p))
    local_p = os.path.abspath("./config.json")
    if os.path.exists(local_p):
        return local_p
    return DEFAULT_CONFIG_PATH


def init_config_file(path: Optional[str] = None, force: bool = False, with_token: bool = True) -> str:
    target = resolve_config_path(path)
    if os.path.exists(target) and not force:
        return target
    cfg = default_config_dict()
    if with_token:
        cfg["adapters"]["web"]["auth_token"] = secrets.token_urlsafe(24)
    write_json_secure(target, cfg)
    return target


def _parse_gateway_pool(
    gw_raw: Dict[str, Any], unexpanded_gw_raw: Optional[Dict[str, Any]] = None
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


def load_config(explicit_path: Optional[str] = None) -> FulcrumConfig:
    path = resolve_config_path(explicit_path)
    user_raw: Dict[str, Any] = {}
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as fh:
            loaded = json.load(fh)
            if isinstance(loaded, dict):
                user_raw = loaded

    merged = _deep_merge(default_config_dict(), user_raw)
    # If user provided legacy primary/backup without pool, prefer user's legacy keys over default pool
    user_gw = user_raw.get("gateways") if isinstance(user_raw.get("gateways"), dict) else {}
    if user_gw and "pool" not in user_gw and ("primary" in user_gw or "backup" in user_gw):
        merged["gateways"].pop("pool", None)

    expanded = expand_env_vars(merged)

    data_dir = os.path.abspath(os.path.expanduser(expanded.get("data_dir") or "~/.fulcrum"))
    workspace_root = os.path.abspath(os.path.expanduser(expanded.get("workspace_root") or "~/workspace"))
    worktrees_root = os.path.abspath(
        os.path.expanduser(expanded.get("worktrees_root") or os.path.join(data_dir, "worktrees"))
    )
    os.makedirs(data_dir, mode=0o700, exist_ok=True)
    os.makedirs(os.path.join(data_dir, "tasks"), mode=0o700, exist_ok=True)

    fleet_raw = expanded.get("fleet") or {}
    chief_raw = fleet_raw.get("chief") or {}
    chief = AgentSeatConfig(
        id=str(chief_raw.get("id") or "chief"),
        name=str(chief_raw.get("name") or "Chief of Staff"),
        role=str(chief_raw.get("role") or "Coordinator & exception-driven decision proxy"),
        is_chief=True,
        system_prompt_file=str(chief_raw.get("system_prompt_file") or ""),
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
                name=str(item.get("name") or f"Engineer {item['id']}"),
                role=str(item.get("role") or "Full-stack autonomous software engineer"),
                is_chief=False,
                system_prompt_file=str(item.get("system_prompt_file") or ""),
                runtime_provider=str(item.get("runtime_provider") or "").strip().lower(),
                gateway_id=str(item.get("gateway_id") or "").strip().lower(),
                permission_mode=str(item.get("permission_mode") or "").strip().lower(),
            )
        )

    gw_raw = expanded.get("gateways") or {}
    gateway_pool = _parse_gateway_pool(gw_raw, unexpanded_gw_raw=merged.get("gateways") or {})
    gateway_timings = {
        "primary_cooldown_sec": int(gw_raw.get("primary_cooldown_sec") or 600),
        "extend_cooldown_sec": int(gw_raw.get("extend_cooldown_sec") or 300),
        "backup_cooldown_sec": int(gw_raw.get("backup_cooldown_sec") or 180),
    }

    adapters_raw = expanded.get("adapters") or {}
    web_adapter = dict(adapters_raw.get("web") or {})
    plugins = [p for p in (adapters_raw.get("plugins") or []) if isinstance(p, dict)]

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
        runtime=dict(expanded.get("runtime") or {}),
        chief=chief,
        workers=workers,
        gateway_pool=gateway_pool,
        gateway_timings=gateway_timings,
        web_adapter=web_adapter,
        plugins=plugins,
    )


def persist_config(config: FulcrumConfig) -> None:
    """Persists current in-memory FulcrumConfig changes safely to `config.config_path` (0600)."""
    payload = copy.deepcopy(config.stored_raw)
    payload["node_name"] = config.node_name
    payload["workspace_root"] = config.workspace_root
    payload["worktrees_root"] = config.worktrees_root
    payload.setdefault("runtime", {})
    payload["runtime"]["provider"] = str(config.runtime.get("provider") or "claude-code")
    payload["runtime"]["permission_mode"] = str(config.runtime.get("permission_mode") or "safe")
    payload["runtime"]["l3_guardrails"] = bool(config.runtime.get("l3_guardrails", True))
    payload["runtime"]["claude_bin"] = config.runtime.get("claude_bin", "claude")
    payload["runtime"]["codex_bin"] = config.runtime.get("codex_bin", "codex")
    payload["runtime"]["idle_warm_sec"] = int(config.runtime.get("idle_warm_sec", 300))
    payload["runtime"]["sticky_window_sec"] = int(config.runtime.get("sticky_window_sec", 5400))

    fleet_section = payload.setdefault("fleet", {})
    fleet_section["chief"] = config.chief.to_dict()
    fleet_section["workers"] = [w.to_dict() for w in config.workers]

    gw_section = payload.setdefault("gateways", {})
    gw_section.pop("primary", None)
    gw_section.pop("backup", None)
    gw_section["pool"] = [g.to_raw_dict() for g in config.gateway_pool]
    gw_section.update(config.gateway_timings)

    config.stored_raw = payload
    write_json_secure(config.config_path, payload)


def run_preflight_checks(config: FulcrumConfig) -> Dict[str, Any]:
    """
    Checks all prerequisites required for closed-loop execution:
    1. Active Agent Runtime CLI binary (Claude Code or OpenAI Codex CLI) available;
    2. Workspace directory exists and is accessible;
    3. At least 1 configured & enabled LLM Gateway (base_url + api_key + model);
    4. Git CLI available for isolated multi-repo worktrees.
    """
    checks: List[Dict[str, Any]] = []

    provider = str(config.runtime.get("provider") or "claude-code").strip().lower()
    if provider not in ("claude-code", "codex"):
        provider = "claude-code"

    configured_claude = str(config.runtime.get("claude_bin") or "claude")
    resolved_claude = detect_claude_binary(configured_claude)
    configured_codex = str(config.runtime.get("codex_bin") or "codex")
    resolved_codex = detect_codex_binary(configured_codex)

    # 1. Active Runtime CLI
    active_bin = resolved_codex if provider == "codex" else resolved_claude
    active_cfg = configured_codex if provider == "codex" else configured_claude
    active_title = "OpenAI Codex CLI" if provider == "codex" else "Claude Code CLI"
    active_hint = (
        "Run `bash scripts/bootstrap.sh` or `npm install -g @openai/codex`, or set codex_bin below."
        if provider == "codex"
        else "Run `bash scripts/bootstrap.sh` or `npm install -g @anthropic-ai/claude-code`, or set claude_bin below."
    )
    cli_ver = ""
    if active_bin:
        try:
            p = subprocess.run([active_bin, "--version"], capture_output=True, text=True, timeout=4)
            if p.returncode == 0:
                lines = (p.stdout or p.stderr or "").strip().splitlines()
                if lines:
                    cli_ver = lines[0][:60]
        except Exception:
            pass
    checks.append(
        {
            "id": "runtime_cli",
            "title": active_title,
            "ok": bool(active_bin),
            "required": True,
            "detail": f"{active_bin} ({cli_ver})" if active_bin else f"Not found (`{active_cfg}`)",
            "fix_hint": active_hint,
        }
    )

    # 2. Workspace root
    ws_exists = os.path.isdir(config.workspace_root)
    repo_count = 0
    if ws_exists:
        try:
            if os.path.exists(os.path.join(config.workspace_root, ".git")):
                repo_count = 1
            for name in os.listdir(config.workspace_root):
                if os.path.exists(os.path.join(config.workspace_root, name, ".git")):
                    repo_count += 1
        except OSError:
            pass
    checks.append(
        {
            "id": "workspace",
            "title": "Workspace Directory",
            "ok": ws_exists,
            "required": True,
            "detail": (
                f"{config.workspace_root} ({repo_count} git repo(s) detected)"
                if ws_exists
                else f"Directory does not exist: {config.workspace_root}"
            ),
            "fix_hint": "Point workspace_root to your local code directory (or check 'Create directory' and save).",
        }
    )

    # 3. LLM Gateways (at least one ready)
    ready_gws = [g for g in config.gateway_pool if g.configured]
    checks.append(
        {
            "id": "llm_gateway",
            "title": "LLM Gateway Pool",
            "ok": len(ready_gws) > 0,
            "required": True,
            "detail": (
                f"{len(ready_gws)}/{len(config.gateway_pool)} gateway(s) configured (active priority #1: {ready_gws[0].label})"
                if ready_gws
                else "No gateway has both Base URL and API Key configured"
            ),
            "fix_hint": "Add at least one LLM Gateway (Base URL, API Key, Model) and click Test Connection.",
        }
    )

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
            "permission_mode": str(config.runtime.get("permission_mode") or "safe"),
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
        },
    }

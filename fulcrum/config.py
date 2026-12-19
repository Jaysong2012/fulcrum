"""Configuration schema, environment expansion, and secure persistence."""

from __future__ import annotations

import copy
import json
import os
import re
import secrets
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


def default_config_dict() -> Dict[str, Any]:
    return {
        "node_name": "local-workstation",
        "data_dir": "~/.fulcrum",
        "workspace_root": "~/workspace",
        "worktrees_root": "~/.fulcrum/worktrees",
        "runtime": {
            "provider": "claude-code",
            "claude_bin": "claude",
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
            "primary": {
                "label": "Primary Gateway",
                "model": "claude-sonnet-4-5",
                "base_url": "https://api.anthropic.com",
                "api_key": "${ANTHROPIC_API_KEY}",
                "proxy": "",
                "extra_env": {},
            },
            "backup": {
                "label": "Backup Failover Gateway",
                "model": "claude-sonnet-4-5",
                "base_url": "",
                "api_key": "",
                "proxy": "",
                "extra_env": {},
            },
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


@dataclass
class GatewayProfile:
    slot: str
    label: str
    model: str
    base_url: str
    api_key: str
    proxy: str = ""
    extra_env: Dict[str, str] = field(default_factory=dict)

    @property
    def configured(self) -> bool:
        return bool(self.base_url.strip() and self.api_key.strip())


@dataclass
class FulcrumConfig:
    config_path: str
    raw: Dict[str, Any]
    node_name: str
    data_dir: str
    workspace_root: str
    worktrees_root: str
    db_path: str
    tasks_dir: str
    runtime: Dict[str, Any]
    chief: AgentSeatConfig
    workers: List[AgentSeatConfig]
    gateways: Dict[str, GatewayProfile]
    gateway_timings: Dict[str, int]
    web_adapter: Dict[str, Any]
    plugins: List[Dict[str, Any]]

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


def init_config_file(path: Optional[str] = None, force: bool = False) -> str:
    target = resolve_config_path(path)
    if os.path.exists(target) and not force:
        return target
    cfg = default_config_dict()
    cfg["adapters"]["web"]["auth_token"] = secrets.token_urlsafe(24)
    write_json_secure(target, cfg)
    return target


def load_config(explicit_path: Optional[str] = None) -> FulcrumConfig:
    path = resolve_config_path(explicit_path)
    user_raw: Dict[str, Any] = {}
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as fh:
            loaded = json.load(fh)
            if isinstance(loaded, dict):
                user_raw = loaded

    merged = _deep_merge(default_config_dict(), user_raw)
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
            )
        )

    gw_raw = expanded.get("gateways") or {}
    gateways: Dict[str, GatewayProfile] = {}
    for slot in ("primary", "backup"):
        p_raw = gw_raw.get(slot)
        if not isinstance(p_raw, dict):
            continue
        gateways[slot] = GatewayProfile(
            slot=slot,
            label=str(p_raw.get("label") or slot.title()),
            model=str(p_raw.get("model") or "claude-sonnet-4-5"),
            base_url=str(p_raw.get("base_url") or "").rstrip("/"),
            api_key=str(p_raw.get("api_key") or "").strip(),
            proxy=str(p_raw.get("proxy") or "").strip(),
            extra_env={str(k): str(v) for k, v in (p_raw.get("extra_env") or {}).items()},
        )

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
        node_name=str(expanded.get("node_name") or "local-workstation"),
        data_dir=data_dir,
        workspace_root=workspace_root,
        worktrees_root=worktrees_root,
        db_path=os.path.join(data_dir, "fulcrum.db"),
        tasks_dir=os.path.join(data_dir, "tasks"),
        runtime=dict(expanded.get("runtime") or {}),
        chief=chief,
        workers=workers,
        gateways=gateways,
        gateway_timings=gateway_timings,
        web_adapter=web_adapter,
        plugins=plugins,
    )

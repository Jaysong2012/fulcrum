"""Check a user's existing CLI connections via AgentCliRegistry without importing credentials."""

from __future__ import annotations

import os
from typing import Any, Dict, Optional, Sequence

from fulcrum.config import detect_cli_binary
from fulcrum.core.cli_adapters.base import PROBE_PROMPT, PROBE_REPLY, ProbeResult
from fulcrum.core.cli_adapters.registry import AgentCliRegistry, create_default_registry


def native_environment(
    provider: str,
    extra_env: Optional[Dict[str, str]] = None,
    *,
    registry: Optional[AgentCliRegistry] = None,
) -> Dict[str, str]:
    """Builds a credential-isolated environment for a CLI engine via its registered adapter."""
    reg = registry or create_default_registry()
    adapter = reg.get(provider)
    if adapter is not None:
        return adapter.build_native_env(extra_env)
    env = {**os.environ, **(extra_env or {})}
    env.pop("FULCRUM_FEISHU_APP_SECRET", None)
    return env


def discover_agent_clis(
    runtime_or_config: Any,
    *,
    agent_ids: Optional[Sequence[str]] = None,
    registry: Optional[AgentCliRegistry] = None,
    timeout: float = 30.0,
    enabled_only: bool = True,
) -> Dict[str, ProbeResult]:
    """Probes registered agent CLI adapters concurrently via `AgentCliRegistry`."""
    reg = registry or create_default_registry()
    is_dict = isinstance(runtime_or_config, dict)
    return reg.probe_all(
        agent_ids=agent_ids,
        config=None if is_dict else runtime_or_config,
        runtime=runtime_or_config if is_dict else None,
        timeout=timeout,
        enabled_only=enabled_only,
        binary_resolver=detect_cli_binary,
    )


def discover_native_clis(
    runtime: Dict[str, Any],
    providers: Sequence[str] = ("claude-code", "codex"),
    *,
    registry: Optional[AgentCliRegistry] = None,
) -> Dict[str, str]:
    """Return verified provider/binary pairs in preference order. Do not run this on Web reads."""
    reg = registry or create_default_registry()
    provider_list = list(providers)
    canonical_to_requested: Dict[str, str] = {}
    targets = []
    for p in provider_list:
        adapter = reg.get(p)
        if adapter is None:
            continue
        if adapter.id not in canonical_to_requested:
            canonical_to_requested[adapter.id] = p
            targets.append(adapter.id)
    results = reg.probe_all(
        agent_ids=targets,
        runtime=runtime,
        binary_resolver=detect_cli_binary,
    )
    verified: Dict[str, str] = {}
    for cid in targets:
        res = results.get(cid)
        if res and res.ok and res.binary:
            verified[canonical_to_requested[cid]] = res.binary
    return verified


def apply_native_clis(
    runtime: Dict[str, Any],
    verified: Dict[str, str],
    *,
    registry: Optional[AgentCliRegistry] = None,
) -> None:
    """Applies verified CLI paths into legacy `runtime` dict without hardcoding binary keys."""
    reg = registry or create_default_registry()
    runtime["native_cli"] = list(verified)
    if verified and runtime.get("provider") not in verified:
        runtime["provider"] = next(iter(verified))
    for engine, path in verified.items():
        adapter = reg.get(engine)
        bin_name = (adapter.default_bin or adapter.id) if adapter else ("claude" if engine == "claude-code" else engine)
        runtime[f"{bin_name}_bin"] = path

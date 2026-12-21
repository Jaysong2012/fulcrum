"""AgentCliRegistry: declarative registration, unified probing, and gateway protocol resolution."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import threading
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Sequence

from fulcrum.core.cli_adapters.base import AgentCliAdapter, ProbeResult
from fulcrum.core.cli_adapters.claude import ClaudeCodeAdapter
from fulcrum.core.cli_adapters.codex import CodexAdapter
from fulcrum.core.cli_adapters.gemini import GeminiCliAdapter

if TYPE_CHECKING:
    from fulcrum.config import FulcrumConfig, GatewayProfile
    from fulcrum.core.gateway import GatewayManager


class AgentCliRegistry:
    """Thread-safe registry for pluggable `AgentCliAdapter` implementations."""

    def __init__(self, adapters: Sequence[AgentCliAdapter] = ()) -> None:
        self._lock = threading.RLock()
        self._adapters: Dict[str, AgentCliAdapter] = {}
        self._aliases: Dict[str, str] = {}
        for adapter in adapters:
            self.register(adapter)

    def register(self, adapter: AgentCliAdapter, *, replace: bool = True) -> None:
        cid = (adapter.id or "").strip().lower()
        if not cid:
            raise ValueError("AgentCliAdapter.id must be a non-empty string")
        with self._lock:
            if not replace and cid in self._adapters:
                raise ValueError(f"Agent adapter already registered: {cid}")
            # Remove stale aliases if replacing an existing adapter
            if cid in self._adapters:
                for alias in list(self._aliases):
                    if self._aliases[alias] == cid:
                        self._aliases.pop(alias, None)
            self._adapters[cid] = adapter
            for alias in adapter.aliases:
                norm = (alias or "").strip().lower()
                if norm and norm != cid:
                    self._aliases[norm] = cid

    def unregister(self, agent_id: str) -> bool:
        with self._lock:
            cid = self.canonical_id(agent_id)
            if cid not in self._adapters:
                return False
            self._adapters.pop(cid, None)
            for alias in list(self._aliases):
                if self._aliases[alias] == cid:
                    self._aliases.pop(alias, None)
            return True

    def canonical_id(self, agent_id: str) -> str:
        key = (agent_id or "").strip().lower()
        if not key:
            return ""
        with self._lock:
            if key in self._adapters:
                return key
            return self._aliases.get(key, key)

    def get(self, agent_id: str) -> Optional[AgentCliAdapter]:
        with self._lock:
            cid = self.canonical_id(agent_id)
            return self._adapters.get(cid)

    def require(self, agent_id: str) -> AgentCliAdapter:
        adapter = self.get(agent_id)
        if adapter is None:
            raise KeyError(f"Unknown agent CLI adapter: {agent_id}")
        return adapter

    def is_enabled(self, agent_id: str, config: Optional["FulcrumConfig"] = None) -> bool:
        cid = self.canonical_id(agent_id)
        if config is None:
            return cid in self._adapters
        agents_cfg = getattr(config, "agents", None) or {}
        if cid in agents_cfg:
            return bool(agents_cfg[cid].enabled)
        return True

    def list_adapters(
        self,
        *,
        enabled_only: bool = False,
        config: Optional["FulcrumConfig"] = None,
    ) -> List[AgentCliAdapter]:
        with self._lock:
            adapters = list(self._adapters.values())
        if not enabled_only or config is None:
            return adapters
        return [a for a in adapters if self.is_enabled(a.id, config)]

    def list_enabled(self, config: Optional["FulcrumConfig"] = None) -> List[AgentCliAdapter]:
        return self.list_adapters(enabled_only=True, config=config)

    def configured_binary(
        self,
        agent_id: str,
        *,
        config: Optional["FulcrumConfig"] = None,
        runtime: Optional[Dict[str, Any]] = None,
        binary: str = "",
    ) -> str:
        if binary:
            return binary
        adapter = self.require(agent_id)
        cid = adapter.id
        if config is not None:
            agents_cfg = getattr(config, "agents", None) or {}
            if cid in agents_cfg and agents_cfg[cid].bin:
                return agents_cfg[cid].bin
            rt = getattr(config, "runtime", None) or {}
            bin_key = f"{adapter.default_bin or cid}_bin"
            if rt.get(bin_key):
                return str(rt[bin_key])
        if runtime is not None:
            bin_key = f"{adapter.default_bin or cid}_bin"
            if runtime.get(bin_key):
                return str(runtime[bin_key])
        return adapter.default_bin or cid

    def protocols_for_agent(
        self,
        agent_id: str,
        config: Optional["FulcrumConfig"] = None,
    ) -> List[str]:
        adapter = self.require(agent_id)
        if config is not None:
            agents_cfg = getattr(config, "agents", None) or {}
            if adapter.id in agents_cfg:
                return [p.strip().lower() for p in agents_cfg[adapter.id].gateway_protocols if p.strip()]
        return list(adapter.gateway_protocols)

    def adapter_for_protocol(self, protocol: str) -> Optional[AgentCliAdapter]:
        proto = (protocol or "").strip().lower()
        if not proto:
            return None
        with self._lock:
            for adapter in self._adapters.values():
                if adapter.supports_protocol(proto):
                    return adapter
        return None

    def resolve_gateway_for_agent(
        self,
        agent_id: str,
        gateway_manager: "GatewayManager",
        *,
        slot: Optional[str] = None,
        preferred_slot: str = "",
        config: Optional["FulcrumConfig"] = None,
        allow_probe: bool = False,
    ) -> Optional["GatewayProfile"]:
        """Resolves a compatible managed GatewayProfile for `agent_id` based on its declared protocols."""
        protocols = self.protocols_for_agent(agent_id, config=config)
        if not protocols:
            return None

        pool = gateway_manager.configured_pool_for_protocols(protocols)
        if slot:
            cand = gateway_manager.config.gateways.get(slot)
            if not cand or not cand.configured or not any(p in cand.protocols for p in protocols):
                raise ValueError(f"Gateway {slot} is unavailable for agent {agent_id}")
            return cand

        if preferred_slot:
            cand = gateway_manager.config.gateways.get(preferred_slot)
            if cand and cand.configured and any(p in cand.protocols for p in protocols):
                if not gateway_manager.is_cooling_down(cand.id):
                    return cand

        if not pool:
            return None

        # Delegate priority/cooldown selection to GatewayManager using matching provider alias
        provider_key = "claude-code" if "messages" in protocols and "responses" not in protocols else (
            "codex" if "responses" in protocols and "messages" not in protocols else ""
        )
        if provider_key:
            _, prof, _ = gateway_manager.select_active(allow_probe=allow_probe, provider=provider_key)
            return prof
        return pool[0]

    def probe(
        self,
        agent_id: str,
        *,
        config: Optional["FulcrumConfig"] = None,
        runtime: Optional[Dict[str, Any]] = None,
        binary: str = "",
        extra_env: Optional[Dict[str, str]] = None,
        timeout: float = 30.0,
        binary_resolver: Optional[Callable[[str, str], Optional[str]]] = None,
    ) -> ProbeResult:
        adapter = self.require(agent_id)
        configured = self.configured_binary(adapter.id, config=config, runtime=runtime, binary=binary)
        resolved = (
            binary_resolver(adapter.default_bin or adapter.id, configured)
            if binary_resolver is not None
            else adapter.resolve_binary(configured)
        )
        if not resolved:
            return ProbeResult(agent_id=adapter.id, ok=False, detail=f"{adapter.default_bin or adapter.id} executable not found")
        merged_env: Dict[str, str] = {}
        if config is not None:
            merged_env.update((getattr(config, "runtime", None) or {}).get("extra_env") or {})
        if runtime is not None:
            merged_env.update(runtime.get("extra_env") or {})
        if extra_env:
            merged_env.update(extra_env)
        return adapter.probe(binary=resolved, env=merged_env, timeout=timeout)

    def probe_all(
        self,
        *,
        agent_ids: Optional[Sequence[str]] = None,
        config: Optional["FulcrumConfig"] = None,
        runtime: Optional[Dict[str, Any]] = None,
        extra_env: Optional[Dict[str, str]] = None,
        timeout: float = 30.0,
        enabled_only: bool = True,
        binary_resolver: Optional[Callable[[str, str], Optional[str]]] = None,
    ) -> Dict[str, ProbeResult]:
        """Concurrently probes all target (or enabled) adapters and preserves caller order."""
        if agent_ids is not None:
            targets = [self.require(aid) for aid in agent_ids]
        else:
            targets = self.list_adapters(enabled_only=enabled_only, config=config)
        if not targets:
            return {}

        max_workers = max(1, min(len(targets), 6))
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [
                (
                    adapter.id,
                    executor.submit(
                        self.probe,
                        adapter.id,
                        config=config,
                        runtime=runtime,
                        extra_env=extra_env,
                        timeout=timeout,
                        binary_resolver=binary_resolver,
                    ),
                )
                for adapter in targets
            ]
            return {aid: fut.result() for aid, fut in futures}


def create_default_registry() -> AgentCliRegistry:
    """Builds the default Fulcrum registry pre-populated with Claude, Codex, and Gemini adapters."""
    return AgentCliRegistry([ClaudeCodeAdapter(), CodexAdapter(), GeminiCliAdapter()])

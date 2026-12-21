"""Pluggable CLI adapter SPI and registry for Fulcrum."""

from fulcrum.core.cli_adapters.base import (
    PROBE_PROMPT,
    PROBE_REPLY,
    AgentCapabilities,
    AgentCliAdapter,
    LaunchPlan,
    LaunchSpec,
    ProbeResult,
    TurnOutcome,
    run_probe_subprocess,
)
from fulcrum.core.cli_adapters.claude import ClaudeCodeAdapter
from fulcrum.core.cli_adapters.codex import CodexAdapter
from fulcrum.core.cli_adapters.gemini import GeminiCliAdapter
from fulcrum.core.cli_adapters.registry import AgentCliRegistry, create_default_registry

__all__ = [
    "PROBE_PROMPT",
    "PROBE_REPLY",
    "AgentCapabilities",
    "AgentCliAdapter",
    "AgentCliRegistry",
    "ClaudeCodeAdapter",
    "CodexAdapter",
    "GeminiCliAdapter",
    "LaunchPlan",
    "LaunchSpec",
    "ProbeResult",
    "TurnOutcome",
    "create_default_registry",
    "run_probe_subprocess",
]

"""Pluggable AgentCliAdapter SPI for heterogeneous coding CLI engines."""

from __future__ import annotations

import abc
import os
import signal
import subprocess
import tempfile
import time
from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

from fulcrum.config import DEFAULT_PERMISSION_MODE, detect_cli_binary
from fulcrum.core.types import StreamEvent

if TYPE_CHECKING:
    from fulcrum.config import FulcrumConfig, GatewayProfile

PROBE_REPLY = "FULCRUM_OK"
PROBE_PROMPT = "Reply with exactly FULCRUM_OK. Do not use tools or inspect files."


@dataclass(frozen=True)
class AgentCapabilities:
    """Declarative capability matrix describing what a CLI adapter supports natively."""

    supports_stream_stdin: bool = False
    supports_resume: bool = False
    supports_pretool_hook: bool = False
    supports_model_override: bool = True
    supports_effort: bool = False
    supports_os_sandbox: bool = False
    supports_permission_prompt_stdio: bool = False

    def to_dict(self) -> Dict[str, bool]:
        return asdict(self)


@dataclass
class ProbeResult:
    """Structured health/login probe result for a local agent CLI binary."""

    agent_id: str
    ok: bool
    binary: str = ""
    detail: str = ""
    latency_ms: int = 0
    version: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class LaunchSpec:
    """Normalized launch parameters passed to `AgentCliAdapter.build_launch()`."""

    prompt: str
    work_dir: str
    run_dir: str
    session_id: str = ""
    system_prompt: str = ""
    model: str = ""
    effort: str = ""
    permission_mode: str = DEFAULT_PERMISSION_MODE
    use_resume: bool = False
    binary: str = ""
    extra_args: List[str] = field(default_factory=list)
    extra_env: Dict[str, str] = field(default_factory=dict)
    settings_path: str = ""
    cwd: str = ""
    extra_dirs: List[str] = field(default_factory=list)
    writable_extra_dirs: List[str] = field(default_factory=list)
    enable_permission_prompt_stdio: bool = False
    include_charter: bool = True
    gateway_env: Dict[str, str] = field(default_factory=dict)
    gateway_slot: str = ""
    gateway_model: str = ""
    task_id: str = ""
    seat_id: str = ""
    seat_name: str = ""
    config_path: str = ""
    l3_guardrails: bool = True
    readable_reports: str = ""
    session_scope: str = "owner"  # owner | external_readonly


@dataclass
class LaunchPlan:
    """Concrete subprocess execution plan constructed by an `AgentCliAdapter`."""

    cmd: List[str]
    env: Dict[str, str]
    cwd: str
    stdin_payload: Optional[str] = None
    stdin_mode: str = "pipe"  # pipe | temp_file | devnull
    settings_path: str = ""
    gateway_slot: str = ""
    model: str = ""


@dataclass
class TurnOutcome:
    """Normalized terminal result of a single agent turn extracted from `StreamEvent`s."""

    text: str
    is_error: bool = False
    session_id: str = ""
    error_detail: str = ""
    used_tool: bool = False
    turn_completed: bool = True
    assistant_msg_id: str = ""
    raw_result_event: Optional[Dict[str, Any]] = None
    queued_turn_count: Optional[int] = None
    usage: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def run_probe_subprocess(
    cmd: Sequence[str],
    *,
    env: Dict[str, str],
    timeout: float = 30.0,
    max_output_bytes: int = 1024 * 1024,
) -> Tuple[Optional[int], bytes, int, str]:
    """Runs a CLI probe command in an isolated temporary directory with process-group timeout cleanup."""
    t0 = time.monotonic()
    try:
        with tempfile.TemporaryDirectory() as cwd, tempfile.TemporaryFile() as output:
            with subprocess.Popen(
                list(cmd),
                cwd=cwd,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            ) as proc:
                try:
                    rc = proc.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    elapsed = int((time.monotonic() - t0) * 1000)
                    return None, b"", elapsed, f"probe timed out after {timeout:.0f}s"
            elapsed = int((time.monotonic() - t0) * 1000)
            if output.tell() > max_output_bytes:
                return rc, b"", elapsed, "probe output exceeded size limit"
            output.seek(0)
            return rc, output.read(), elapsed, ""
    except OSError as exc:
        elapsed = int((time.monotonic() - t0) * 1000)
        return None, b"", elapsed, str(exc)


class AgentCliAdapter(abc.ABC):
    """Abstract SPI for pluggable local/remote coding CLI runtimes."""

    id: str = ""
    display_name: str = ""
    aliases: Tuple[str, ...] = ()
    default_bin: str = ""
    gateway_protocols: Tuple[str, ...] = ()
    capabilities: AgentCapabilities = AgentCapabilities()
    excluded_env_keys: Tuple[str, ...] = ()

    def resolve_binary(self, configured: str = "") -> Optional[str]:
        return detect_cli_binary(self.default_bin or self.id, configured or self.default_bin or self.id)

    def supports_protocol(self, protocol: str) -> bool:
        return (protocol or "").strip().lower() in self.gateway_protocols

    def build_native_env(self, extra_env: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        """Builds an isolated process environment keeping only credentials intended for this CLI."""
        env = {**os.environ, **(extra_env or {})}
        for key in (*self.excluded_env_keys, "FULCRUM_FEISHU_APP_SECRET"):
            env.pop(key, None)
        return env

    def build_gateway_env(
        self,
        gw: "GatewayProfile",
        extra_env: Optional[Dict[str, str]] = None,
    ) -> Dict[str, str]:
        """Builds an environment injecting managed gateway settings when supported."""
        env = self.build_native_env(extra_env)
        if gw.proxy:
            env.update(http_proxy=gw.proxy, https_proxy=gw.proxy)
        else:
            for key in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
                env.pop(key, None)
        return env

    def format_stdin_message(self, content: str) -> str:
        """Formats a follow-up user message for writing into a persistent process stdin."""
        return content + "\n"

    def permission_flags(self, permission_mode: str) -> List[str]:
        """Maps Fulcrum permission modes (`safe` | `read_only` | `full_auto` | `managed`) to CLI flags."""
        return []

    @abc.abstractmethod
    def probe(
        self,
        binary: str = "",
        env: Optional[Dict[str, str]] = None,
        *,
        timeout: float = 30.0,
    ) -> ProbeResult:
        """Verifies that the CLI binary is runnable and authenticated."""

    @abc.abstractmethod
    def build_launch(
        self,
        spec: LaunchSpec,
        gw: Optional["GatewayProfile"] = None,
    ) -> LaunchPlan:
        """Builds the concrete CLI command, environment, cwd, and stdin payload for a turn."""

    @abc.abstractmethod
    def parse_stream_line(
        self,
        line: str,
        *,
        seat_id: str = "",
        seat_name: str = "",
        task_id: str = "",
    ) -> List[StreamEvent]:
        """Parses a single stdout line into zero or more normalized `StreamEvent`s."""

    @abc.abstractmethod
    def extract_result(self, events: Sequence[StreamEvent]) -> TurnOutcome:
        """Aggregates normalized `StreamEvent`s from a turn into a terminal `TurnOutcome`."""

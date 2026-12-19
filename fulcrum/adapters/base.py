"""Abstract ChannelAdapter protocol for plugging any IM, Web UI, or Mesh transport into Fulcrum."""

from __future__ import annotations

import abc
from typing import Any, Callable, Dict

from fulcrum.core.types import AuditLogEntry, DecisionItem, InboundMessage, OutboundMessage, StreamEvent


class ChannelAdapter(abc.ABC):
    """
    Every channel (built-in Web Cockpit, Telegram, Slack, Lark, or a private company IM plugin)
    implements this minimal 4-hook contract to attach seamlessly to the Fulcrum Kernel.
    """

    name: str = "adapter"

    def __init__(self, kernel: Any, settings: Dict[str, Any]) -> None:
        self.kernel = kernel
        self.settings = settings or {}

    @abc.abstractmethod
    def start(self, on_message: Callable[[InboundMessage], Dict[str, Any]]) -> None:
        """Starts listening for inbound messages/events (must be non-blocking or spawn its own thread)."""

    @abc.abstractmethod
    def stop(self) -> None:
        """Gracefully stops background threads / servers."""

    @abc.abstractmethod
    def send_message(self, msg: OutboundMessage) -> None:
        """Delivers a reply/notification back to the originating channel."""

    def on_stream_event(self, event: StreamEvent) -> None:
        """Optional hook: receives live tool-use / thinking telemetry for real-time UI indicators."""

    def on_decision_event(self, kind: str, item: DecisionItem) -> None:
        """Optional hook: projects L2 pending/resolved decisions onto channel-native UI boards."""

    def on_audit_event(self, entry: AuditLogEntry) -> None:
        """Optional hook: forwards L1 autonomous closure traces to a muted audit channel."""

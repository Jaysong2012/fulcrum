"""Abstract ChannelAdapter protocol for plugging any IM, Web UI, or Mesh transport into Fulcrum."""

from __future__ import annotations

import abc
import logging
import queue
import threading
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

    def edit_message(self, channel_id: str, message_id: str, text: str) -> bool:
        """Optional hook: updates an existing message in place (live progress card). Returns True if updated."""
        return False

    def react_message(self, channel_id: str, message_id: str, emoji: str) -> bool:
        """Optional hook: adds an emoji receipt on a message. Returns True if applied."""
        return False

    def on_message_recalled(
        self,
        channel_id: str,
        message_id: str,
        *,
        session_scope: str = "owner",
        peer_id: str = "",
    ) -> Dict[str, Any]:
        """Optional hook: routes a recalled inbound message to the kernel for 0-token emergency stop."""
        handler = getattr(self.kernel, "handle_recall", None)
        if callable(handler):
            return handler(
                self.name,
                channel_id,
                message_id,
                session_scope=session_scope,
                peer_id=peer_id,
            )
        return {"ok": False, "error": "recall_not_supported"}

    def on_stream_event(self, event: StreamEvent) -> None:
        """Optional hook: receives live tool-use / thinking telemetry for real-time UI indicators."""

    def on_decision_event(self, kind: str, item: DecisionItem) -> None:
        """Optional hook: projects L2 pending/resolved decisions onto channel-native UI boards."""

    def on_audit_event(self, entry: AuditLogEntry) -> None:
        """Optional hook: forwards L1 autonomous closure traces to a muted audit channel."""


class ChannelDelivery:
    """Serialize outgoing adapter calls without holding up the kernel or another channel."""
    def __init__(self, name, store, send):
        self.name = name
        self.store = store
        self.send = send
        self.draining = False
        self.retry = None
        self.retry_delay = 1
        self.queue = queue.Queue()
        self.closed = False
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self._run, daemon=True, name=f"fulcrum-channel-{name}")
        self.thread.start()

    def submit(self, fn, *args, telemetry=False):
        with self.lock:
            if self.closed or (telemetry and self.queue.qsize() >= 256):
                return
            self.queue.put((fn, args))

    def wake_outbox(self):
        with self.lock:
            if self.closed or self.draining:
                return
            self.draining = True
            self.queue.put((self._drain_outbox, ()))

    def _drain_outbox(self):
        while True:
            try:
                with self.lock:
                    if self.closed:
                        return
                    msg = self.store.next_delivery(self.name)
                    if not msg:
                        self.draining = False
                        return
                self.send(msg)
                with self.lock:
                    if self.closed:
                        return
                    self.store.acknowledge_delivery(msg.message_id)
                    self.retry_delay = 1
            except Exception as exc:
                logging.warning("Delivery to %s failed (%s), retrying", self.name, type(exc).__name__)
                with self.lock:
                    if not self.closed:
                        self.retry = threading.Timer(self.retry_delay, self._retry_delivery)
                        self.retry.daemon = True
                        self.retry.start()
                        self.retry_delay = min(60, self.retry_delay * 2)
                return

    def _retry_delivery(self):
        with self.lock:
            if not self.closed:
                self.queue.put((self._drain_outbox, ()))

    def close(self):
        with self.lock:
            self.closed = True
            if self.retry:
                self.retry.cancel()
            self.queue.put(None)
        if threading.current_thread() is not self.thread:
            self.thread.join(timeout=2)

    def _run(self):
        while True:
            item = self.queue.get()
            try:
                if item is None:
                    return
                fn, args = item
                fn(*args)
            except Exception as exc:
                logging.warning("Channel delivery failed (%s)", type(exc).__name__)
            finally:
                self.queue.task_done()

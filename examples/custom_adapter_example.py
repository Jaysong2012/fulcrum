"""Minimal 50-line example showing how to plug ANY custom or private IM platform into Fulcrum."""

from __future__ import annotations

import threading
from typing import Any, Callable, Dict

from fulcrum.adapters.base import ChannelAdapter
from fulcrum.core.types import AuditLogEntry, DecisionItem, InboundMessage, OutboundMessage, StreamEvent


class ExampleCustomIMAdapter(ChannelAdapter):
    """
    Drop this file into `~/.fulcrum/plugins/my_im.py` and enable it in `config.json`:

      "adapters": {
        "plugins": [{
          "name": "my-im",
          "enabled": true,
          "entrypoint": "~/.fulcrum/plugins/my_im.py:ExampleCustomIMAdapter",
          "settings": { "poll_interval_sec": 15 }
        }]
      }
    """

    name = "example-im"

    def __init__(self, kernel: Any, settings: Dict[str, Any]) -> None:
        super().__init__(kernel, settings)
        self._stop = threading.Event()
        self._on_message: Callable[[InboundMessage], Dict[str, Any]] | None = None

    def start(self, on_message: Callable[[InboundMessage], Dict[str, Any]]) -> None:
        self._on_message = on_message
        threading.Thread(target=self._poll_loop, daemon=True, name="example-im-poller").start()

    def stop(self) -> None:
        self._stop.set()

    def _poll_loop(self) -> None:
        interval = float(self.settings.get("poll_interval_sec", 15))
        while not self._stop.wait(interval):
            # Poll your IM platform here and call self._on_message(InboundMessage(...))
            pass

    def send_message(self, msg: OutboundMessage) -> None:
        # Deliver `msg.text` to `msg.channel_id` via your IM platform's API
        print(f"[{self.name}] -> {msg.channel_id} ({msg.seat_name}): {msg.text[:120]}")

    def on_stream_event(self, event: StreamEvent) -> None:
        # Optional: update your IM's typing/activity indicator
        pass

    def on_decision_event(self, kind: str, item: DecisionItem) -> None:
        # Optional: sync L2 decisions to your IM's native task/project board
        pass

    def on_audit_event(self, entry: AuditLogEntry) -> None:
        # Optional: post L1 autonomous traces to a muted audit group
        pass

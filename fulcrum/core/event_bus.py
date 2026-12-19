"""Thread-safe in-process pub/sub EventBus decoupling Kernel from ChannelAdapters & SSE clients."""

from __future__ import annotations

import queue
import threading
import time
from typing import Any, Callable, Dict, List, Tuple


class EventBus:
    """Broadcasts structured kernel events to callbacks and bounded subscriber queues."""

    def __init__(self, max_queue_size: int = 256) -> None:
        self._lock = threading.RLock()
        self._callbacks: List[Tuple[str, Callable[[Dict[str, Any]], None]]] = []
        self._queues: List[Tuple[str, queue.Queue]] = []
        self._max_queue_size = max_queue_size

    def subscribe_callback(self, topic: str, fn: Callable[[Dict[str, Any]], None]) -> Callable[[], None]:
        entry = (topic, fn)
        with self._lock:
            self._callbacks.append(entry)

        def _unsubscribe() -> None:
            with self._lock:
                try:
                    self._callbacks.remove(entry)
                except ValueError:
                    pass

        return _unsubscribe

    def subscribe_queue(self, topic: str = "*") -> Tuple[queue.Queue, Callable[[], None]]:
        q: queue.Queue = queue.Queue(maxsize=self._max_queue_size)
        entry = (topic, q)
        with self._lock:
            self._queues.append(entry)

        def _unsubscribe() -> None:
            with self._lock:
                try:
                    self._queues.remove(entry)
                except ValueError:
                    pass

        return q, _unsubscribe

    def publish(self, topic: str, payload: Dict[str, Any]) -> None:
        envelope = {
            "topic": topic,
            "ts": time.time(),
            "data": payload,
        }
        with self._lock:
            callbacks = [fn for t, fn in self._callbacks if t in ("*", topic)]
            queues = [q for t, q in self._queues if t in ("*", topic)]

        for fn in callbacks:
            try:
                fn(envelope)
            except Exception:
                pass

        for q in queues:
            try:
                q.put_nowait(envelope)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(envelope)
                except Exception:
                    pass

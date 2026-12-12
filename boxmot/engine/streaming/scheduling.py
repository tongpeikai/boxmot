"""Bounded, fair scheduler for independent camera work."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from threading import Condition
from typing import Generic, TypeVar

T = TypeVar("T")

@dataclass(frozen=True, slots=True)
class QueueStats:
    queued: int
    accepted: int
    dropped: int
    closed: bool

class FairStreamScheduler(Generic[T]):
    """Thread-safe per-stream bounded queues with round-robin polling."""
    def __init__(self, *, max_items_per_stream: int = 4, max_streams: int = 64) -> None:
        if max_items_per_stream < 1 or max_streams < 1:
            raise ValueError("queue and stream limits must be positive")
        self._limit, self._max_streams = max_items_per_stream, max_streams
        self._queues: dict[str, deque[T]] = {}
        self._accepted: dict[str, int] = {}
        self._dropped: dict[str, int] = {}
        self._order: deque[str] = deque()
        self._closed = False
        self._condition = Condition()

    def submit(self, stream_id: str, item: T) -> bool:
        key = str(stream_id).strip()
        if not key:
            raise ValueError("stream_id must not be empty")
        with self._condition:
            if self._closed:
                return False
            if key not in self._queues:
                if len(self._queues) >= self._max_streams:
                    raise RuntimeError("maximum stream count reached")
                self._queues[key] = deque()
                self._accepted[key] = self._dropped[key] = 0
                self._order.append(key)
            queue = self._queues[key]
            if len(queue) >= self._limit:
                queue.popleft(); self._dropped[key] += 1
            queue.append(item); self._accepted[key] += 1
            self._condition.notify()
            return True

    def get(self, timeout: float | None = None) -> tuple[str, T] | None:
        with self._condition:
            if not self._condition.wait_for(lambda: self._closed or any(self._queues.values()), timeout):
                return None
            for _ in range(len(self._order)):
                key = self._order.popleft(); self._order.append(key)
                if self._queues[key]:
                    return key, self._queues[key].popleft()
            return None

    def stats(self, stream_id: str | None = None) -> QueueStats | dict[str, QueueStats]:
        with self._condition:
            def one(key: str) -> QueueStats:
                return QueueStats(len(self._queues[key]), self._accepted[key], self._dropped[key], self._closed)
            return one(stream_id) if stream_id is not None else {key: one(key) for key in self._queues}

    def remove_stream(self, stream_id: str) -> int:
        """Remove a stream and return the number of discarded queued items."""
        key = str(stream_id).strip()
        with self._condition:
            queue = self._queues.pop(key, None)
            if queue is None:
                return 0
            self._accepted.pop(key, None)
            self._dropped.pop(key, None)
            self._order = deque(item for item in self._order if item != key)
            return len(queue)

    def close(self) -> None:
        with self._condition:
            self._closed = True; self._condition.notify_all()

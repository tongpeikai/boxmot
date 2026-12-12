"""Bounded, dependency-free runtime diagnostics for streaming workloads."""
from __future__ import annotations
import json
import math
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any

def percentile(values: list[float], fraction: float) -> float:
    if not values: return 0.0
    if not 0 <= fraction <= 1: raise ValueError("fraction must be between 0 and 1")
    ordered = sorted(values)
    # Nearest-rank percentile: p95 of four samples is the largest sample,
    # which is the conservative choice for operational tail latency.
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[min(len(ordered) - 1, rank - 1)]

class StreamDiagnostics:
    """Thread-safe rolling metrics and optional JSONL report emission."""
    def __init__(self, stream_id: str, *, window: int = 300, report: Path | None = None) -> None:
        if window < 1: raise ValueError("window must be positive")
        self.stream_id, self._report = stream_id, report
        self._latencies: deque[float] = deque(maxlen=window); self._times: deque[float] = deque(maxlen=window)
        self._lock = threading.RLock(); self.frames = self.dropped = self.errors = self.reconnects = 0

    def record(self, *, captured_at: float, finished_at: float | None = None, dropped: int = 0, error: bool = False) -> None:
        finished = time.monotonic() if finished_at is None else finished_at
        with self._lock:
            self.frames += 1; self.dropped += max(0, dropped); self.errors += int(error)
            self._latencies.append(max(0.0, finished - captured_at) * 1000.0); self._times.append(finished)
            self._write_locked()

    def reconnect(self) -> None:
        with self._lock: self.reconnects += 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            now = time.monotonic(); recent = [t for t in self._times if now - t <= 1.0]; values = list(self._latencies)
            return {"stream_id": self.stream_id, "frames": self.frames, "dropped": self.dropped, "errors": self.errors,
                    "reconnects": self.reconnects, "fps": len(recent),
                    "latency_ms": {"p50": percentile(values, .5), "p95": percentile(values, .95), "p99": percentile(values, .99)}}

    def _write_locked(self) -> None:
        if self._report is None: return
        self._report.parent.mkdir(parents=True, exist_ok=True)
        with self._report.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"ts": time.time(), **self.snapshot()}, separators=(",", ":")) + "\n")

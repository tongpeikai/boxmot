import threading

from boxmot.engine.streaming.diagnostics import StreamDiagnostics
from boxmot.engine.streaming.scheduling import FairStreamScheduler

def test_scheduler_drops_oldest_and_fairly_interleaves() -> None:
    scheduler = FairStreamScheduler[int](max_items_per_stream=2)
    for item in (1, 2, 3): scheduler.submit("a", item)
    for item in (10, 11): scheduler.submit("b", item)
    assert [scheduler.get()[0] for _ in range(4)] == ["a", "b", "a", "b"]
    assert scheduler.stats("a").dropped == 1

def test_scheduler_concurrent_submit_is_bounded() -> None:
    scheduler = FairStreamScheduler[int](max_items_per_stream=3)
    threads = [threading.Thread(target=lambda: [scheduler.submit("camera", i) for i in range(100)]) for _ in range(4)]
    for thread in threads: thread.start()
    for thread in threads: thread.join()
    assert scheduler.stats("camera").queued <= 3

def test_scheduler_remove_stream_discards_pending_items() -> None:
    scheduler = FairStreamScheduler[int]()
    scheduler.submit("camera", 1); scheduler.submit("camera", 2)
    assert scheduler.remove_stream("camera") == 2
    assert scheduler.get(timeout=0.01) is None
    assert scheduler.submit("camera", 3)

def test_diagnostics_percentiles_and_jsonl(tmp_path) -> None:
    report = tmp_path / "diagnostics.jsonl"; metrics = StreamDiagnostics("cam-1", report=report, window=4)
    for index in range(4): metrics.record(captured_at=10.0, finished_at=10.001 * (index + 1))
    assert metrics.snapshot()["latency_ms"]["p50"] > 0
    assert metrics.snapshot()["latency_ms"]["p95"] == metrics.snapshot()["latency_ms"]["p99"]
    assert len(report.read_text(encoding="utf-8").splitlines()) == 4

# Streaming reliability additions

The upstream project already provides capture-process isolation, reconnect
lifecycle, health probes, Prometheus metrics, and Helm deployment. This fork
adds two engine-level primitives without changing tracker APIs:

```mermaid
flowchart LR
  A[Multiple cameras] --> Q[Bounded per-stream queues]
  Q --> S[Round-robin scheduler]
  S --> P[Existing tracking pipeline]
  P --> D[Rolling diagnostics]
  D --> J[Optional JSONL report]
```

`FairStreamScheduler` bounds memory and prevents one bursty camera from
starving others. `StreamDiagnostics` keeps a bounded latency window and emits
structured records with FPS, P50/P95/P99 latency, drops, errors, and reconnects.
Tests use deterministic synthetic timestamps; they are not model or camera
benchmarks.

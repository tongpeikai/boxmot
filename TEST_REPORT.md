# Release Acceptance Test Report

## Real checks

- `python -m compileall -q boxmot tests`: passed.
- `pytest -q tests/unit/engine/streaming/test_scheduling_diagnostics.py`: **4 passed**.
- Focused streaming regression (`test_scheduling_diagnostics.py`,
  `test_capture.py`, `test_outputs.py`): **12 passed** after the Windows
  directory-sync portability fix.
- Synthetic scheduler throughput: 100,000 submissions in 0.0597 s (about
  1.67 million submissions/s) on the local Windows host. This measures only
  the dependency-free scheduler, not model inference or camera throughput.
- No obvious private-key, API-key, or local model-binary patterns were found.

## Blocked checks

- `pytest -q tests/unit/engine/streaming`: still blocked during collection
  because the isolated environment does not contain the existing project's
  `torch`, `opencv-python`, `click`, `platformdirs`, and `typing_extensions`
  packages. The tests that do not require those imports were run separately.
- `test_health_config.py` remained blocked after installing its small CLI/path
  dependencies because collection reaches `torch` through `RuntimeProfiler`.
- Full dependency synchronization was not attempted: the repository requires
  `uv==0.12.4`, while the host has `uv 0.13.9`; installing the full CPU AI
  profile could exceed the 5 GB download limit.
- Real model inference, camera streaming, Helm, and GPU validation were not
  performed. No weights or datasets were downloaded.

## Test classification

The passing new tests are deterministic synthetic unit tests. They validate
queue bounds, fairness, concurrent submission, stream removal, percentile
calculation, and JSONL emission; they do not claim camera or model coverage.

## CI gate

`.github/workflows/ci.yml` contains a dedicated `streaming_reliability` CPU job
using the locked `cpu` extra and test dependency group. It runs the focused
streaming tests, `compileall`, and `git diff --check`; it does not enable model
extras, CUDA, weights, datasets, or training.

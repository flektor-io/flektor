# Measurement: PERF-21 WP5 allocation slope guard (`decision_stages`, 40 to 320 nodes)

- Commit: `f058c920` (dirty: false), the revision that moved the gate to 320 nodes.
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release.
- Machine: Apple M5 Pro, macOS, native run.
- Features: `decision-workflow,stage-metrics,alloc-count`.
- Command: `python3 apps/benchmarks/scripts/check_allocation_gate.py record --rounds 2`
- Phase: baseline (replaces the 40, 80 and 160 node baselines of the
  [PERF-14 record](2026-12-15-perf-14-allocation-gate-baseline.md), which stays as history).

The PERF-14 gate already compares per-count baselines and the growth exponent between its first and
last size. WP5 moves the last size from 160 to 320 nodes so the exponent is the one the
[WP1 curve](2026-12-15-perf-21-wp1-workflow-size-curve.md) fits from 40 to 320, and keeps 80 and 160
as cells. Sample count, warm-up, latency and response size are unchanged (50 measured and 5 warm-up
executions, 1 ms, 10 240 bytes).

| Nodes | Blocks per execution | Bytes per execution | Round spread (blocks, bytes) |
| ---: | ---: | ---: | ---: |
| 40 | 886 555 | 155 782 820 | 0.27%, 0.15% |
| 80 | 2 506 662 | 410 402 666 | 0.12%, 0.15% |
| 160 | 7 623 308 | 1 194 061 697 | 0.50%, 0.20% |
| 320 | 23 978 600 | 3 689 393 011 | 0.31%, 0.15% |

Scaling slope k (40 to 320 nodes): blocks 1.586, bytes 1.522. The WP1 fit over the same range gave
1.58 and 1.52, which agrees. The gate fails when an exponent exceeds the recorded one by more than
0.10 (limit 1.686 for blocks and 1.622 for bytes), or when a count exceeds its baseline by more than
10%.

Verdict: threshold set at the measured exponent plus 0.10, as the RFC asks. The slope tolerance
catches a change of 0.1 or more in the exponent. A change of 0.03, like the one the PERF-12 WP12
comparison measured, is caught only by the per-count tolerance at 320 nodes (a 10% rise there).

Notes: counts are process-wide and macOS-specific, and the round spread rests on two rounds. The
guard counts allocations, not time, so it is stable across machines of one platform. It remains a
local suite and does not run in CI.

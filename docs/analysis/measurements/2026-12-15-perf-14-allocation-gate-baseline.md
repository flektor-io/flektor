# Measurement: PERF-14 allocation gate baseline (`decision_stages`)

- Commit: `62a7890f5` (dirty: false), the revision that added `check_allocation_gate.py`.
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release.
- Machine: Apple M5 Pro, macOS, native run (no container).
- Features: `decision-workflow,stage-metrics,alloc-count`.
- Command: `python3 apps/benchmarks/scripts/check_allocation_gate.py record --rounds 2`
- Phase: baseline (no before/after claim).

The runner starts the B39 `decision_stages` lane once per size and round: sequential executions,
10 240-byte responses, 1 ms external latency, 5 warm-up and 50 measured executions, seed 39. Counts
are the means per execution over the measured executions, and include the in-process fault server.
The baselines are the means of two rounds, written to `scripts/config/perf-gates.json` with the
workload digests.

| Nodes | Blocks per execution | Bytes per execution | Round spread (blocks, bytes) | Workload digest |
| ---: | ---: | ---: | ---: | --- |
| 40 | 887 261 | 155 840 094 | 0.08%, 0.05% | `sha256:74ccac3ba8e676a24d7d2e85e52dff9c91de18ac71b10ccf5829c68e30814316` |
| 80 | 2 504 881 | 410 200 580 | 0.72%, 0.49% | `sha256:82da4caa165ca9fd2303f43c13a34ba597595b488fdf3e73bca767a0784ea5a2` |
| 160 | 7 589 082 | 1 190 014 324 | 1.51%, 0.91% | `sha256:3ac3d96e626b73a877da2027a8c00d12a61fb3ebb4c75cd0089af5a611103fff` |

Scaling slope k: blocks 1.548, bytes 1.466 (sizes 40 and 160 nodes). Both are super-linear, in line
with the 1.53 and 1.47 recorded between 40 and 120 nodes in the
[noise record](2026-12-07-perf-14-allocation-count-noise.md).

Gate: tolerance 10% per count and 0.10 on the exponent. A `check` run on the same tree passed
(`allocation gate: passed`).

Verdict: baseline recorded. The largest round spread, 1.51% at 160 nodes, is far below the 10%
tolerance. The slope tolerance of 0.10 cannot detect an exponent change as small as the 0.03 seen in
the PERF-12 WP12 comparison; the per-count tolerance remains the sensitive check.

Notes: the lane supports 40, 50, 80, 120 and 160 nodes, so the gate uses 40, 80 and 160 instead of
the 10, 40 and 160 of the RFC. The counts are process-wide; they were taken on macOS with the system
allocator and are not comparable with Linux or jemalloc counts. Only two rounds back the spread.

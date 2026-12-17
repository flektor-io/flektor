# Measurement: PERF-21 WP2 join-width curve (`fan_out_execution`)

- Commit: `9475c4c76` (dirty: false), the revision that added the readiness counters to the report.
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release.
- Machine: Apple M5 Pro, macOS, native run.
- Features: `campaign-metrics` (which enables the SDK `testing` feature).
- Command: `FLEKTOR_BENCH_LANE=fan_out_execution FLEKTOR_BENCH_SIZE=<k> FLEKTOR_BENCH_WARMUP=2 FLEKTOR_BENCH_ITERATIONS=5 FLEKTOR_BENCH_FEATURES=campaign-metrics activation_cost_benchmark --output <file>`
- Phase: baseline curve (no before/after claim). Two rounds, interleaved over the widths.

The lane builds one start node, k pure `mapping` branch nodes fed by it, and one end node whose
join waits for all k branches. It is the fan-out and `All` join the RFC asks for, so no new
generator was needed. The report gained `counters.readinessCandidates`, `readinessEdges` and
`readinessIndexBuilds` (campaign counters averaged per execution).

| k | Round | p50 ms | Persist ms per activation | Readiness candidates | Readiness edges | Index builds |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 1 | 3.9 | 1.42 | 21 | 20 | 0 |
| 10 | 2 | 3.4 | 1.15 | 21 | 20 | 0 |
| 100 | 1 | 103.5 | 46.2 | 201 | 200 | 0 |
| 100 | 2 | 105.6 | 48.2 | 201 | 200 | 0 |
| 1000 | 1 | 8 773.5 | 605.2 | 2 001 | 2 000 | 0 |
| 1000 | 2 | 8 712.4 | 597.2 | 2 001 | 2 000 | 0 |

Scaling slope k: end-to-end p50 1.69 over 10 to 1000 (1.46 from 10 to 100, 1.92 from 100 to 1000);
persist time per activation 1.1 from 100 to 1000, so total persist time grows with an exponent near
2.1 in that range.

Verdict: the readiness work counted by `Metrics::readiness_observed` is linear in the join width
(2k+1 candidates and 2k edges per execution, no index rebuilds), so the O(k²) per-join term the RFC
suspects is not visible in those counters at k up to 1000. The superlinear time comes from the
persist phase, the same stage that grows with an exponent near 2 in the
[WP1 curve](2026-12-15-perf-21-wp1-workflow-size-curve.md).

Notes and limits:

- The share of samples in `trigger_satisfied` and `triggered` was not measured: it needs a sampling
  profile of the 1000-wide case, which this record does not include.
- The counters count candidates and edges examined, not the cost of each examination, so a
  quadratic cost per examination would not show in them.
- `campaign-metrics` enables the SDK `testing` feature, in which the volatile store records every
  transition with full before and after views. That recording grows with the execution state and
  inflates the persist phase of this lane. The WP1 curve was taken without `testing` and shows the
  same super-linear persist term, so the term is not an artifact of this lane alone, but its size
  here is not comparable with a production build.
- Five measured iterations per cell and two rounds: the rounds differ by at most 15% at k = 10 and
  by 1.7% at k = 100 and 0.7% at k = 1000.

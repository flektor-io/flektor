# Measurement: PERF-24 WP1 fixed cost per activation at 120 nodes (`decision_stages`)

- Commit: `6e0499b5a` (dirty: false).
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release.
- Machine: Apple M5 Pro, 18 logical cores, macOS, native run.
- Features: `decision-workflow,stage-metrics`. The profile build adds `CARGO_PROFILE_RELEASE_STRIP=none`
  and `CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`.
- Commands: the PERF-12 WP1 `decision_stages` command at 120 nodes, 10-KiB responses, 1 ms HTTP
  latency, 50 samples and 5 warmups for the counters; 400 samples for the profile, with
  `sample <pid> 30 1` attached eight seconds after start.
- Phase: gate measurement (no before/after claim).

## Pure share of the 120-node graph

`PURE_OPERATIONS` is `MAPPING`, `MATCH`, `SET`, `ASSERT`, and `END` (`kernel/profile.rs`). The B39
generator weights are HTTP 15, mapping 55, match 10, validation 10, decision 5, decimal mapping 5
(`core.mapping`). At 120 nodes that is 84 pure activations (65 mappings including decimal, 12
matches, one `END`, and the entry mappings counted with them) out of 120, 70%. HTTP, validation,
and decision-table nodes are connector operations and stay outside any inlined chain.

## Counters (per execution, mean of 50)

| Round | CPU ms per execution | End-to-end p50 ms | Claims | Store commits | Queue enqueues |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 214.3 | 224.5 | 120 | 120 | 120 |
| 2 | 192.0 | 223.1 | 120 | 120 | 120 |

Every node is one claim, one commit, and one queue round trip. CPU per execution is down from 374.7 ms
in the PERF-12 WP1 record (the PERF-12, PERF-13, PERF-20, and PERF-22 changes since then).

## On-CPU profile (23 859 samples, inclusive, outermost frame)

| Stage | Samples | Share of on-CPU |
| --- | ---: | ---: |
| `handle_run_from` (whole node activation) | 17 933 | 75.2% |
| of which commit: `persist_run_outcome` and below | 9 346 | 39.2% |
| of which claim: `claim_from` | 3 801 | 15.9% |
| of which tenant admission and release | 2 471 | 10.4% |
| of which `GraphExecution::execute` operator run | 1 031 | 4.3% |
| delivery load (`load_for_delivery`) | 1 184 | 5.0% |
| execution pin classification | 682 | 2.9% |
| lock waiting (`_pthread_mutex_firstfit_lock_*`, counted as on-CPU by the sampler) | 3 290 | 13.8% |

The operator itself is 4.3% of the on-CPU samples; claim, admission, delivery load, and the commit
path are about 70%, and 13.8% of the samples are threads waiting on a shared lock, which a single
claim and commit per chain also removes. Part of the commit is per-node work that inlining keeps
(state deltas and timeline entries for each node), so the fixed share of the commit is not separated
here.

## Estimate against the gate

An inlined chain saves, for each pure successor after the first, its claim, admission, delivery load,
pin classification, queue round trip, and the fixed part of its commit. Taking only claim, admission,
delivery load, and pin classification (34% of on-CPU) as saved for the 70% pure activations, the
upper bound is 24% of CPU per execution at 120 nodes before the lock-wait share and the fixed commit
cost, and 38% with the lock-wait share. The first activation of every chain and the wave structure of
the graph (a layer becomes ready together, so one chain per layer boundary) lower the realised
fraction, which only a prototype can measure.

Verdict: the estimate is above the 20% gate at 120 nodes, but it is an upper bound built from one
profile. It does not establish the realised saving, and the implementation (WP2 to WP4) changes how
activations group, so it needs the differential suite before any gain is claimed.

Notes and limits:

- Sequential lane, one execution at a time; under load the queue wait and lock contention terms are
  larger, so the sequential estimate is conservative for them.
- The sampler counts lock waits as on-CPU frames; that share is reported separately and excluded from
  the 24% figure.
- Single profile run; the two counter rounds differ by 11% in CPU per execution.

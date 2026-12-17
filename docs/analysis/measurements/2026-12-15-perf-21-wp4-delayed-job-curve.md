# Measurement: PERF-21 WP4 delayed-job curve (`queue_delayed_benchmark`)

- Commit: `667321174` (dirty: false), the revision that added the lane.
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release.
- Machine: Apple M5 Pro, macOS, native run, single-threaded runtime.
- Features: none (the lane uses the public `VolatileJobQueue`).
- Command: `FLEKTOR_BENCH_OUTPUT=<file> queue_delayed_benchmark` (default delayed counts 0, 10 000,
  100 000; two rounds)
- Phase: baseline curve (no before/after claim).

Each cell seeds D delayed jobs (due 3 600 to 4 199 s ahead) in a fresh `VolatileJobQueue`, then
measures three receive paths on that queue: one ready job received while the D delayed jobs are
queued (2 000 cycles), a receive that finds only delayed jobs (200 cycles), and an idle
`receive_batch_wait` of 1 ms that ends at its deadline (100 cycles).

| D | Round | Seed µs per job | Ready receive p50 / p99 µs | Only-delayed receive p50 / p99 µs | Idle wait p50 / p99 µs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 0.04 | 0.7 / 1.0 | 0.1 / 0.1 | 2 525 / 3 363 |
| 0 | 2 | 0.00 | 0.4 / 0.5 | 0.1 / 0.1 | 2 510 / 2 529 |
| 10 000 | 1 | 1.50 | 774 / 944 | 785 / 911 | 2 926 / 4 264 |
| 10 000 | 2 | 1.38 | 778 / 819 | 778 / 802 | 4 084 / 4 129 |
| 100 000 | 1 | 0.98 | 8 829 / 10 638 | 8 775 / 11 408 | 8 849 / 8 976 |
| 100 000 | 2 | 0.94 | 8 827 / 10 218 | 8 802 / 9 277 | 8 780 / 9 585 |

Scaling slope k: receive latency grows linearly in D, about 78 to 88 ns per delayed job per call
(k = 1.0 from 10 000 to 100 000). The cost is the same whether the call delivers a ready job or
finds nothing, so it is the walk over the delayed entries, not the delivery.

Verdict: the walk over delayed jobs is a measurable cost. With 100 000 timers queued, every receive
takes about 8.8 ms of CPU, so one consumer can issue about 110 receives per second, and a 40-node
execution that receives per activation pays it on each one. At 10 000 timers the cost is 0.78 ms
per receive. This is the evidence that the RFC-PERF-23 due-time index waits for.

Notes and limits:

- The idle wait includes the 1 ms sleep and timer granularity of the host (2.5 ms at D = 0); the
  difference between D = 0 and D = 100 000 is the walk in `earliest_due_at` plus the receive scan
  that precedes it, and they cannot be separated by this lane.
- The RFC asks for the 40-node cell to run with the delayed jobs queued. The Host does not expose
  its queue to the benchmark, so this record measures the queue directly and does not measure the
  end-to-end effect on the 40-node cell. The per-call cost above is what that cell would add per
  receive.
- Single thread, 2 000 ready cycles per cell; two rounds differ by under 1% at 10 000 and 100 000
  jobs for the ready path.

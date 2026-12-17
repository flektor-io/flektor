# Measurement: PERF-23 WP5 due-time index in the volatile job queue

- Baseline commit: `46ad92043` (dirty: false). Candidate commit: `9d26b32cd` (the WP5 change on top of it).
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release.
- Machine: Apple M5 Pro, macOS, native runs; the stress comparison used the Docker VM (4 vCPU cell).
- Phase: before and after, runs interleaved (baseline, candidate, baseline, candidate).

## Delayed-job curve (`queue_delayed_benchmark`)

Command: `FLEKTOR_BENCH_OUTPUT=<file> queue_delayed_benchmark` (default delayed counts 0, 10 000,
100 000; two interleaved rounds, one binary per commit).

| D | Variant | Seed µs per job | Ready receive p50 / p99 µs | Only-delayed receive p50 / p99 µs | Idle wait p50 µs |
| ---: | --- | ---: | ---: | ---: | ---: |
| 0 | baseline | 0.04 / 0.00 | 0.71 / 0.88, 0.33 / 0.42 | 0.13 / 0.33, 0.08 / 0.08 | 2 514 / 2 522 |
| 0 | candidate | 0.00 / 0.04 | 0.71 / 0.88, 0.42 / 0.46 | 0.13 / 0.13, 0.08 / 0.13 | 2 514 / 2 524 |
| 10 000 | baseline | 2.03 / 2.08 | 768 / 1 046, 769 / 1 054 | 768 / 792, 769 / 794 | 3 199 / 3 184 |
| 10 000 | candidate | 2.34 / 2.14 | 0.63 / 0.75, 0.63 / 0.75 | 0.13 / 0.17, 0.13 / 0.13 | 2 514 / 2 520 |
| 100 000 | baseline | 0.94 / 0.93 | 8 525 / 8 750, 8 507 / 8 692 | 8 523 / 8 949, 8 499 / 8 594 | 8 522 / 8 507 |
| 100 000 | candidate | 1.15 / 1.19 | 0.33 / 0.38, 0.33 / 0.38 | 0.08 / 0.08, 0.08 / 0.08 | 2 524 / 2 522 |

(each cell lists round 1, round 2.)

Receive latency no longer depends on D: at 100 000 timers a receive costs 0.33 µs against 8.5 ms,
and the idle wait returns to the 1 ms sleep plus host timer granularity (2.5 ms) of the empty queue.
Enqueueing a delayed job costs more: 2.0 to 2.3 µs at 10 000 (+0 to 15%, inside the round spread of
the baseline) and 0.93 to 1.19 µs at 100 000 (+26%), because every push now maintains the per-
execution and queue-level indexes. One consumer that received at most 110 times per second with
100 000 timers is no longer limited by the timer set.

## Equivalence

`differential_tests` compares the indexed queue with a frozen copy of the previous algorithm
(`legacy_reference.rs`) on 600 random schedules of 240 steps each (pushes of immediate, delayed, and
publish-event jobs over six executions, receives with four max-wait values and limits 1 to 6,
execution removal, a monotonic clock): the delivered job order, queue length, earliest due time,
scheduled count, and iteration order are identical after every step. The reference model replaces
the removed `selection_tests` of the old prefix-selection helper.

## Hot path (no delayed jobs)

The queue is on every execution's path, so the change was compared on workloads that never use a
timer.

- `fan_out_execution`, k = 100, `campaign-metrics`, 10 and 40 iterations, six interleaved runs per
  cell. Release binaries: baseline median 91.2 ms and 88.7 ms, candidate 93.6 ms and 92.8 ms (+2.6%
  and +4.6%). Release binaries with line tables and no strip: baseline 93.9 ms, candidate 89.0 ms
  (−5.2%). The sign depends on the build while the source delta is the same, so this lane cannot
  resolve a queue effect of that size. A `sample` profile of both builds put every
  `job_queue` frame at 22 samples (candidate) and 7 samples (baseline) out of about 70 000 on-CPU
  samples, under 0.05%.
- A microbenchmark that pushes 100 ready jobs and drains them eight at a time took 30.7 µs with the
  previous algorithm and 43.5 µs with the index (+0.13 µs per job), about 13 µs per 100-job
  execution against a 90 ms execution.

## Stress comparison (PERF-21 suite, ramp at 40 nodes)

Local run, one round, 120 s steps after a 30 s warmup, 4 vCPU container, 10-KiB responses,
`alloc-jemalloc`, volatile store, one image per commit (`46ad92043` and `9d26b32cd`). The ramp
compared with `run_stress.py compare` reports the candidate one step lower (75/s against 100/s) and
a CPU per success at 75/s of 0.0341 against 0.0294, with a spread of zero because there is one
round. Because both effects sit at the saturation edge of the container, the 75/s and 100/s steps
were repeated, interleaved (base, candidate, candidate, base), after the ramp.

| Offered/s | Steps | Base CPU-s per success | Candidate CPU-s per success |
| ---: | --- | --- | --- |
| 5 to 50 | ramp, 1 run each | 0.0573, 0.0406, 0.0349, 0.0327, 0.0308, 0.0286, 0.0286 | 0.0501, 0.0371, 0.0347, 0.0324, 0.0308, 0.0288, 0.0289 |
| 75 | ramp, then 2 repeats | 0.0294, 0.0334, 0.0332 | 0.0341, 0.0310, 0.0314 |
| 100 | ramp, then 6 repeats | passes: 4 of 7 runs, 0.0296 to 0.0313 | passes: 2 of 7 runs, 0.0312 to 0.0315 |

- Up to 50/s the two images are within 2% in every step.
- At 75/s the five runs overlap (base 0.0294 to 0.0334, candidate 0.0310 to 0.0341); the single
  ramp step that flagged the candidate is the highest of them and the next two candidate runs are
  the lowest, so the flag is run-to-run noise of about 13%, not a stable difference.
- At 100/s both images fail about half of the runs on this machine (p99 above 1.6 s, the generator
  not offering the target rate, CPU throttled for more than 5% of periods): base 3 of 7, candidate 5
  of 7. In the last four repeats, which ran back to back and hottest, the two images failed the same
  number of times (3 of 4 each). The counts do not separate the images.

The comparison has one round per variant in the ramp, so it cannot show a difference smaller than the
saturation noise. It shows no change below 75/s and no stable change at the edge.


## Limits

- The Host does not expose its queue to the benchmark lanes, so the end-to-end effect on a 40-node
  execution with timers queued is not measured. The per-call receive cost above is what that cell
  paid on every receive.
- Seed cost grows by up to 26% at 100 000 timers; the trade is one index update per enqueue against
  one walk of every timer per receive.
- `loom` has no model of this queue today, so no Loom run covers it. The change removes the second
  lock (`due_at`) and the `jobs` then `due_at` acquisition order, so the queue is guarded by one
  mutex.

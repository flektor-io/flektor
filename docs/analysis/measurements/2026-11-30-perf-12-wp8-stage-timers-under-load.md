# Measurement: PERF-12 WP8 B39 stage timers under load and sequentially

- Commit: `d2801e13286ac21c6b31e94d8685286474951686` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit; Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow,stage-metrics,alloc-jemalloc` (loaded) and
  `decision-workflow,stage-metrics` (sequential; `alloc-jemalloc` is a build of the same image, but
  the `decision_stages` report does not record the allocator)
- Phase: diagnosis; single runs

Both runs used the committed PERF-10 container runner (4 vCPU / 8 GiB), 120 nodes, 10-KiB
responses, and the default 80/200/300-ms external latency. The loaded run is the B39
`decision_load` lane at 25 offers/s with 25 clients, a 30-second warmup, and a 180-second window;
its report now carries the runtime's campaign counters accumulated over the window and divided by
completed executions. The sequential run is the `decision_stages` lane with 50 executions after 5
warmup executions. Workload digest:
`sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

## SDK `testing` feature in earlier stage runs

The harness's `campaign-metrics` feature enabled `flektor-sdk/testing`. With `testing`, the volatile
store's `commit_delta` records every transition as an event holding full before and after views.
That adds view clones to every commit and lets memory grow without bound: a loaded container run
built that way was killed by the 8-GiB limit (exit 137). `d2801e13` adds a `stage-metrics` feature
with the campaign counters only and uses it for B39; `campaign-metrics` keeps `testing` for
`activation_cost_benchmark`.

Every earlier `decision_stages` run (the [WP1](2026-11-30-perf-12-wp1-stage-attribution.md) and
[WP7](2026-11-30-perf-12-wp7-redaction-plan-cache.md) records) and the
[host load profile](2026-11-30-perf-12-b39-120n-load-profile.md) were built with `testing`. WP7's
before and after comparison used the same features on both sides, but their absolute CPU and the
view-clone and commit shares can be inflated. The standard container cells (`decision-workflow`
only) were not affected.

## Commands

```sh
FLEKTOR_BENCH_FEATURES=decision-workflow,stage-metrics,alloc-jemalloc FLEKTOR_BENCH_ARCH=aarch64 \
  FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
  FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 FLEKTOR_BENCH_WARMUP=30 FLEKTOR_BENCH_SECONDS=180 \
  FLEKTOR_BENCH_OUTPUT=target/profiling/perf12-wp8-stages-load-120n.json \
  ./apps/benchmarks/scripts/run-perf10-container.sh

# Same variables with FLEKTOR_BENCH_LANE=decision_stages and
# FLEKTOR_BENCH_OUTPUT=target/profiling/perf12-wp8-stages-sequential-120n.json.
```

## Results

| Run | Success/s | End-to-end p50 / p95 / p99 ms | CPU s per execution | Cores used | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Loaded, 25 in flight | 3.794 | 6,132 / 6,626 / 6,837 | 0.281 | 1.09 | 1,381 |
| Sequential | — | 398 / 513 / 538 (max) | 0.199 (process) | — | — |

The loaded run completed 715 executions with 15 `ADAPTER_FAILED` errors.

Stage timers per execution (milliseconds; timers sum overlapping intervals of concurrent
activations, so they exceed end-to-end time):

| Stage | Loaded | Sequential | Ratio |
| --- | ---: | ---: | ---: |
| `jobHandlingNanos` | 4,009.6 | 3,712.7 | 1.08 |
| `nodeExecutionNanos` | 3,597.7 | 3,338.3 | 1.08 |
| `finishNanos` | 387.3 | 354.1 | 1.09 |
| `persistNanos` | 376.6 | 347.8 | 1.08 |
| `laneWaitNanos` | 251.7 | 228.1 | 1.10 |
| `storeCommitNanos` | 30.1 | 26.4 | 1.14 |
| `storeLoadNanos` | 25.3 | 19.2 | 1.32 |
| `pinsValidationNanos` | 18.4 | 4.9 | 3.76 |

Counts per execution are equal within 4%: 117 claims, lane acquisitions, and store commits under
load against 120 sequentially; no admission saturations, CAS retries, or commit conflicts. The
volatile job queue does not record `queueWaitNanos`, `queueEnqueues`, or `queueDequeues`.

## Interpretation

- Under load each execution spends about the same time inside job handling as when it runs alone
  (4.0 s against 3.7 s of summed activation time), yet its end-to-end latency rises from 0.40 s to
  6.1 s. The extra time is spent outside `handle_job`: waiting before an activation is picked up
  (queue delivery and worker dispatch), before the first job, or after the terminal commit until
  the client receives the result. The engine's stage timers do not cover those waits.
- Even alone, node execution sums 3.3 s per execution while the process uses 0.2 s of CPU: an
  average activation spends about 28 ms in node execution against about 2 ms of CPU. With 1-ms
  external latency (the [WP1 record](2026-11-30-perf-12-wp1-stage-attribution.md)) node execution
  still summed 1.7 s per execution, about 15 ms per activation, so non-HTTP nodes also wait inside
  their execution.
- The loaded cell processes about 444 activations per second (3.794 × 117), one every 2.25 ms,
  close to the CPU cost of one activation (0.281 s / 117 = 2.4 ms), while the process uses about one
  core. This is consistent with activations doing their CPU work one at a time; the section that
  serializes them has not been identified.
- Next measurements: time from enqueue to dequeue and from dequeue to `handle_job` in the volatile
  queue and worker loop, and a breakdown of node execution by node kind (operator dispatch, input
  resolution, output validation), under load and alone.

Raw files: `target/profiling/perf12-wp8-stages-load-120n.json` and
`target/profiling/perf12-wp8-stages-sequential-120n.json`.

Verdict: engine stage work per execution is unchanged under load; the latency added by concurrency
lies outside the instrumented stages.

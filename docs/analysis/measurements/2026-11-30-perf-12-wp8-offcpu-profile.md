# Measurement: PERF-12 WP8 B39 120-node off-CPU profile under load

- Commit: `d54fc4aa` source tree (dirty: false); runtime code matches `1ed9294b`
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
  with the symbol table kept
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit; Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow`, with jemalloc 5.3.0 preloaded (`LD_PRELOAD`)
- Phase: diagnosis; single runs

The runs use the profiling image from the
[container profile record](2026-11-30-perf-12-b39-120n-container-profile.md) (with `libmimalloc2.0`
added), `--cpus 4 --memory 8g`, the B39 `decision_load` environment (120 nodes, 10-KiB responses, 25
offers/s, 25 clients, seed 39), a 30-second warmup, and a 90- or 120-second window. Workload digest:
`sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

## Commands

```sh
# Off-CPU: scheduler switches of the benchmark process with DWARF call stacks, 10 s from the 75th second.
perf record -e sched:sched_switch --call-graph dwarf,8192 -p "$pid" -o /results/perf12-offcpu.data -- sleep 10

# Same load with the external latency set to 1 ms.
FLEKTOR_BENCH_HTTP_P50_MS=1 FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 \
  decision_workflow_benchmark --output /results/perf12-load-1ms-120n.json
```

## Results

### Off-CPU time

The recording holds 19,990 switch-out events from four Tokio worker threads and the main thread.
`perf record -p` sees a thread leave the CPU but not return, so each switch-out is charged the time
until the same thread's next switch-out. That time includes the thread's next on-CPU slice, which
is small because the workers are about 28% busy.

| Reason at switch-out (Tokio worker threads) | Time | Share |
| --- | ---: | ---: |
| Worker parked with no ready task (`Context::park`, epoll or timer wait) | 36.28 s | 90.7% |
| `std::sync::Mutex` contended | 3.58 s | 9.0% |
| Other | 0.15 s | 0.4% |

The contended mutexes are mostly `ShardedExecutionViews::get` from `ExecutionJournalStore::load`
(1.43 s), the execution store during `Engine::claim` (0.52 s), and `VolatileStateStore` for tenant
activation admission, release, and operator authorization (about 1.0 s together).

### External latency does not change the bound

| External latency | Admitted | Success / error | Success/s | End-to-end p50 / p95 / p99 ms | CPU s per execution | Cores used |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default 80/200/300 ms (profiled run, 90 s) | 379 | 375 / 4 | 3.983 | 5,860 / 6,372 / 7,251 | 0.284 | 1.14 |
| 1 ms (120 s) | 505 | 500 / 5 | 4.020 | 5,901 / 6,718 / 7,526 | 0.288 | 1.17 |

A single 120-node execution with 1-ms latency takes 0.21 s end to end on the macOS host
([WP7 record](2026-11-30-perf-12-wp7-redaction-plan-cache.md)); with 25 in flight each takes
5.9 s, about 25 × 0.24 s.

## Interpretation

- The Tokio workers spend 91% of their time with nothing to run; synchronous lock contention is 9%.
  Executions are therefore waiting on asynchronous events (async locks or lanes, channels,
  semaphores, timers, or queue delivery), which an off-CPU profile does not attribute.
- External latency is not part of the bound: throughput and end-to-end latency are the same at
  1 ms and at the default 80/200/300 ms.
- With 25 executions in flight, throughput (about 4 per second) matches the rate at which one
  execution at a time would complete (0.21–0.25 s each), and latency grows with the number in
  flight. Together with the idle CPU, idle workers, and unchanged results across worker counts,
  this points to an asynchronous section that lets about one execution make progress at a time.
  It is not yet identified.
- The next step is to record the runtime's campaign stage timers (including `laneWaitNanos`) and
  queue wait under this load, and compare them with the sequential run, to find the stage whose
  wait grows with the number of executions in flight.

Raw files: `target/profiling/perf12-offcpu.data`, `target/profiling/perf12-offcpu-script.txt`,
`target/profiling/perf12-offcpu-run-120n.json`, and `target/profiling/perf12-load-1ms-120n.json`.

Verdict: the remaining bound is an asynchronous wait inside the engine or Host, not CPU, OS locks,
worker slots, or external latency.

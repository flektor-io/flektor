# Measurement: PERF-12 WP8 queue wait and worker slots without HTTP destination spacing

- Commits: reference `9a658eb2b9182025687caa24293a767b9f8bf981`, runs
  `da9893ce6cd4a00e1192a376c31ba3eaa8df092d` (dirty: false for all runs; built from a clean
  worktree)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro; Docker Desktop LinuxKit Debian 12 container, kernel `6.12.76-linuxkit`,
  4 vCPU / 8 GiB cgroup v2
- Features: `decision-workflow,stage-metrics,alloc-jemalloc`
- Phase: diagnosis; single runs

The runs use 120 nodes, 10-KiB responses, the default 80/200/300-ms external latency, 25 offers/s,
25 clients, a 30-second warmup, and a 180-second window, as in the
[queue wait record](2026-11-30-perf-12-wp8-http-destination-spacing.md). The reference run keeps
the HTTP provider defaults. The two new runs set `flektor-http` destination limits to 64 concurrent
and `requestsPerSecond: 0`, and differ only in `FLEKTOR_BENCH_WORKER_CONCURRENCY` (16, the
default, or 64). Workload digest:
`sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

## Command

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
FLEKTOR_BENCH_WARMUP=30 FLEKTOR_BENCH_SECONDS=180 \
FLEKTOR_BENCH_FEATURES=decision-workflow,stage-metrics,alloc-jemalloc \
FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64 FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 \
FLEKTOR_BENCH_WORKER_CONCURRENCY=64 \
FLEKTOR_BENCH_OUTPUT=target/profiling/perf12-wp8-queue-rps0-w64-120n.json \
apps/benchmarks/scripts/run-perf10-container.sh
```

## Results

| Run | Success/s | p50 s | p99 s | p99 overhead s | Cores used | CPU s per admitted execution | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Defaults, 16 workers | 3.944 | 5.99 | 7.53 | 7.23 | 1.26 | 0.306 | 1,398 |
| No spacing, 16 workers | 6.591 | 3.48 | 4.50 | 4.31 | 1.80 | 0.260 | 1,586 |
| No spacing, 64 workers | 13.537 | 1.69 | 2.26 | 2.02 | 3.64 | 0.260 | 2,108 |

Cores used is the cgroup CPU over the window, including the in-container fault server and load
generator. `ADAPTER_FAILED` errors were 12, 45, and 71.

Per activation, from `stagesPerExecution` divided by claims (115–118 per execution):

| Timer | Defaults, 16 workers | No spacing, 16 workers | No spacing, 64 workers |
| --- | ---: | ---: | ---: |
| Queue wait (enqueue to dequeue) | 1,028.8 ms | 468.1 ms | 83.5 ms |
| Job handling (worker slot held) | 32.9 ms | 19.4 ms | 32.1 ms |
| Operator run (`node.run`) | 28.9 ms | 14.9 ms | 18.4 ms |
| Persist | 3.5 ms | 4.0 ms | 12.8 ms |
| Lane wait | 2.3 ms | 2.7 ms | 11.4 ms |
| Store commit | 0.27 ms | 0.27 ms | 0.29 ms |
| Worker dispatch | 0.03 ms | 0.03 ms | 0.04 ms |

## Interpretation

- Without the spacing, the 16 worker slots are the bound. Each execution holds a slot for
  2.23 s of job handling, mostly the HTTP operator waiting on the external latency, and the run
  admitted 6.92 executions per second: 15.5 of 16 slots busy on average. Activations wait 468 ms in
  the queue for a slot.
- With 64 workers, success throughput doubles again (13.537/s, 3.5 times the default cell), queue
  wait falls to 83 ms per activation, and p99 end-to-end latency falls to 2.26 s. About 52 of 64
  slots are busy on average.
- The 64-worker cell uses 3.64 of 4 cores, so CPU is the next bound; persist and lane wait per
  activation rise three- to four-fold, consistent with CPU and lock contention rather than more
  work, since CPU per admitted execution stays at 0.260 s. It is also close to the 25-client closed
  loop: 25 clients over 1.69 s allow about 14.8 executions per second, and the run admitted 14.0.
- The earlier worker sweep (16–64 workers, 3.78–4.04/s) and the PERF-10 WP8 Host tuning sweep were
  bound by the HTTP spacing and by glibc malloc respectively, so they did not show the worker-slot
  bound.
- A worker slot is held for the whole delivery, including asynchronous I/O in the operator. With
  the default of 16 workers, a Host running I/O-bound nodes completes at most 16 divided by the
  per-activation I/O time activations per second, whatever its CPU.
- `queueEnqueues` counts about 63 per execution against 115–118 dequeues: start jobs committed
  through `VolatileStartQueueReservation::commit_with_budget` are not counted. Queue wait is
  measured at dequeue from `enqueued_at`, so it covers every activation.

Raw files: `target/profiling/perf12-wp8-parts-load-120n.json` and
`target/profiling/perf12-wp8-queue-rps0-w{16,64}-120n.json`.

Verdict: cause identified (worker slots held during operator I/O); 64 workers improve the cell
3.5-fold with the spacing removed.

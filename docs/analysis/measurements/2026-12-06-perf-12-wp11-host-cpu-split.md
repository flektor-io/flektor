# Measurement: PERF-12 WP11 Host CPU per evaluation, split by process and thread group

**Status:** Diagnostic, 180-second windows, one run per cell. At the 120-node cell and the compact
50-node cell, the fault fixture and the client call layer together account for 1.4% and 3.7% of the
CPU per successful execution. The remainder, 98.6% and 96.3%, runs in the Host's runtime threads,
which also carry the in-process loopback Worker and its transport. The result does not separate the
Host from that loopback transport, so it is an upper bound on Host-only CPU. These cells make no
capacity claim.

## Source and environment

- Source commit: `577228d140d7fdab1e62b991cceff435bf164bc0` (`dirty: true`: the benchmark harness
  change below and unrelated hosting changes; the hosting changes do not touch the measured paths
  except through shared map handles)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, `aarch64-unknown-linux-gnu`;
  features `decision-workflow,alloc-jemalloc`
- Host: Apple M5 Pro running Docker Desktop LinuxKit; Debian container, cgroup v2, limit 4 vCPU and
  8 GiB (`cpu.max` `400000 100000`)
- Workload: seed 39, 10,240-byte HTTP responses, HTTP destination concurrency 64 with spacing
  disabled, 30-second warmup and 180-second admission window, one HTTP fault server in a separate
  child process with the default latency profile
- Harness change: `FLEKTOR_BENCH_CLIENT_THREADS` runs the load clients' `execute_one` tasks on a
  dedicated Tokio runtime whose threads are named `bench-client`, and the report adds
  `process.threadCpuMillisByName`, read from `/proc/self/task/*/stat` at 100 ticks per second. When
  the variable is unset the clients stay on the main runtime, as before.

## Commands

```sh
FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
FLEKTOR_BENCH_RATE=10 FLEKTOR_BENCH_CLIENTS=20 FLEKTOR_BENCH_WARMUP=30 FLEKTOR_BENCH_SECONDS=180 \
FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64 FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 \
FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc \
  ./apps/benchmarks/scripts/run-perf10-container.sh
```

The second 120-node cell adds `FLEKTOR_BENCH_CLIENT_THREADS=2`. The compact cell adds
`FLEKTOR_BENCH_LANE=decision_load_compact FLEKTOR_BENCH_NODES=50 FLEKTOR_BENCH_RATE=25
FLEKTOR_BENCH_CLIENTS=50 FLEKTOR_BENCH_CLIENT_THREADS=2`.

## Results

| Cell | Successes | Offered / successful per second | Errors | Parent process CPU-s per execution | Fixture CPU-s per execution | `bench-client` CPU-s per execution | Engine overhead p50 / p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 120 nodes, clients on main runtime | 1,800 | 10.00 / 9.99 | 0 | 0.1989 | 0.0014 | not separated | 35.9 / 61.7 ms |
| 120 nodes, 2 client threads | 1,800 | 10.00 / 9.99 | 0 | 0.1970 | 0.0016 | 0.0012 | 35.3 / 56.8 ms |
| Compact, 23 generated nodes, 25/s, 2 client threads | 4,500 | 25.00 / 24.98 | 0 | 0.0250 | 0.0006 | 0.0003 | 16.5 / 25.2 ms |

No cell rejected a request, the generator rate limit did not trip, and no trace or external delay
was missing. The compact cell's cgroup delta was 115.2 CPU-s for 4,500 executions (0.0256 per
execution), which matches the parent plus fixture figures.

## Reading

- **Fixture and generator are small here.** The fault server is 0.7% of the 120-node CPU per
  execution and 2.5% of the compact cell. The `bench-client` threads add 0.6% and 1.2%.
- **Host-side CPU is the cost.** About 0.196 CPU-s per execution at 120 nodes and 0.0246 in the
  compact cell run in the main runtime's workers. That figure includes the Host engine, its in-process
  Worker, and the loopback transport, because the SDK builder starts them on the main runtime. It is
  therefore an upper bound on Host-only CPU, not a Host-only figure.
- **Run-to-run variation.** The two 120-node cells differ by 1% in CPU per execution, which is
  within what one pair of runs can show; do not read the difference as an effect of the client
  runtime.
- **Sizing.** At 120 nodes, 4 vCPU divided by 0.197 CPU-s is a ceiling near 20 evaluations per second
  per pod at 100% CPU, before headroom, using the 10/s cell as the only operating point. The compact
  cell's equivalent ceiling is near 160 per second. These ceilings are arithmetic, not measured
  capacity: the 120-node cell was not driven above 10/s.

## Limits

- One run per cell; no repeat to estimate variance.
- Thread CPU granularity is 10 ms ticks, and the thread groups are named by Tokio runtime, not by
  crate, so Host engine, Worker, and loopback transport are not separated. A Host-only figure needs
  on-CPU stack sampling by crate or a harness that runs the client in another process.
- Docker Desktop runs in a LinuxKit VM, so absolute CPU-seconds do not transfer to bare-metal Linux.
- WP12's trigger (the share of Host-only CPU under `Arc::make_mut` in `Timeline::push` and
  `extend`) is not measured here, so WP12 stays a candidate.

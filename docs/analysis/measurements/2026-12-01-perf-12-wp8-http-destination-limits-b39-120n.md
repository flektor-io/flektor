# Measurement: PERF-12 WP8 B39 120-node cell without HTTP destination spacing

- Commits: baseline `9d558e6b02d858fa1fee3ad60650a3a46cff8a90`, runs
  `84f9351ebbd79edca79c3f68e28021a9433fc230` (dirty: false for all runs; built from a clean
  worktree)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro; Docker Desktop LinuxKit Debian 12 container, kernel `6.12.76-linuxkit`,
  4 vCPU / 8 GiB cgroup v2
- Features: `decision-workflow,alloc-jemalloc`
- Phase: before and after; single runs

`3474af43` lets a connector profile set the HTTP provider's per-origin limits through
`providerSettings["flektor-http"].destination`, and `313f1f23` makes the B39 harness write those
settings from `FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY` and `FLEKTOR_BENCH_HTTP_DESTINATION_RPS`.
The report records the applied values under `host.httpDestination`. All three runs use 120 nodes,
10-KiB responses, the default 80/200/300-ms external latency, 25 offers/s, 25 clients, a 60-second
warmup, and a 600-second window. Workload digest:
`sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

## Command

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
FLEKTOR_BENCH_WARMUP=60 FLEKTOR_BENCH_SECONDS=600 \
FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc \
FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=16 FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 \
FLEKTOR_BENCH_OUTPUT=target/profiling/perf12-wp8-http-rps0-c16-b39-120n-10k-25s.json \
apps/benchmarks/scripts/run-perf10-container.sh
```

Run B sets `FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64`. The baseline is the WP9 jemalloc run
with the provider defaults (16 concurrent, 10-ms spacing).

## Results

| Run | Success/s | Successes | `ADAPTER_FAILED` | Rejected offers | p50 s | p95 s | p99 s | p99 overhead s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Defaults (16, 10-ms spacing) | 3.866 | 2,327 | 107 | 12,463 | 6.08 | 6.75 | 7.62 | 7.36 |
| A: 16 concurrent, no spacing | 6.372 | 3,834 | 225 | 10,704 | 3.61 | 4.17 | 4.45 | 4.20 |
| B: 64 concurrent, no spacing | 6.437 | 3,880 | 212 | 10,665 | 3.54 | 4.08 | 4.39 | 4.12 |

| Run | Window CPU s | Cores used | CPU s per admitted execution | Peak RSS MiB | Throttled periods |
| --- | ---: | ---: | ---: | ---: | ---: |
| Defaults | 752.9 | 1.25 | 0.309 | 1,942 | 41 |
| A | 1,098.0 | 1.83 | 0.271 | 2,481 | 70 |
| B | 1,063.1 | 1.77 | 0.260 | 2,549 | 145 |

Window CPU is the cgroup `usage_usec` difference between the start and stop of the measurement
window, so it includes the in-container fault server and load generator. The adapter failure share
is 4.4%, 5.5%, and 5.2% of admitted executions.

## Interpretation

- Removing the 10-ms per-origin spacing alone (run A, same concurrency) raises success throughput
  by 65% (3.866/s to 6.372/s) and cuts p99 end-to-end latency by 42% (7.62 s to 4.45 s). The
  spacing was the main bound on this cell after the jemalloc change.
- Raising the per-origin concurrency from 16 to 64 on top of that adds 1% throughput, within the
  noise of single runs, so the concurrency limit does not bind.
- The cell is now bound by the closed-loop client pool: 25 clients over a 3.6-s mean latency
  allow about 6.9 executions per second, and the run admitted 6.8/s. The process uses under two of
  four cores, and end-to-end latency (3.6 s) is still about nine times a sequential execution
  (0.39 s), so activations still wait in the queue; that wait is the next bound to attribute.
- RSS rises with the number of executions in flight per second (peak 1.94 GiB to 2.48–2.55 GiB).
- The spacing was not verified from the fault server's observed send times in these runs; the
  effective settings are the ones recorded in `host.httpDestination`, and the earlier host probe
  showed a zero interval and zero acquire wait with the same settings.

Raw files: `target/profiling/perf12-wp9-jemalloc-b39-120n-10k-25s.json` and
`target/profiling/perf12-wp8-http-rps0-c{16,64}-b39-120n-10k-25s.json`.

Verdict: improved (configuration); the default per-origin spacing bounds single-origin workloads.

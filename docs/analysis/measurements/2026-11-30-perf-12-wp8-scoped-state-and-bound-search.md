# Measurement: PERF-12 WP8 scoped volatile state and the search for the remaining bound

- Commit: `1ed9294b9767ba6f6b761885d40e36b46a59268c` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), targets `aarch64-unknown-linux-gnu` (container)
  and `aarch64-apple-darwin` (host), profile release
- Machine: Apple M5 Pro; Docker Desktop LinuxKit Debian 12 container, kernel `6.12.76-linuxkit`,
  for container runs
- Features: `decision-workflow,alloc-jemalloc` for container runs; `decision-workflow,campaign-metrics`
  for the host sequential runs
- Phase: after (WP8 first candidate) and diagnosis; single runs

`1ed9294b` groups `VolatileStateStore` entries by scope, so `apply_mutation`, `load_state`, and
`list_keys` no longer iterate every scope under the store's mutex. All container runs below use the
jemalloc global allocator (WP9), 120 nodes, 10-KiB responses, the default 80/200/300-ms external
latency, 25 target offers/s, 25 clients, and 4 vCPU / 8 GiB. Workload digest:
`sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

## Scoped state: standard 600-second cell

```sh
FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc FLEKTOR_BENCH_ARCH=aarch64 \
  FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
  FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 FLEKTOR_BENCH_WARMUP=60 FLEKTOR_BENCH_SECONDS=600 \
  FLEKTOR_BENCH_OUTPUT=target/profiling/perf12-wp8-scoped-state-b39-120n-10k-25s.json \
  ./apps/benchmarks/scripts/run-perf10-container.sh
```

| Run | Commit | Image digest | Admitted | Success / error | Success/s | Engine overhead p50 / p95 / p99 ms | CPU s per execution | Cores used | Throttled periods | Peak RSS MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Before (WP9 jemalloc) | `9d558e6b` | `sha256:957d1bf2a181…` | 2,434 | 2,327 / 107 | 3.866 | 5,844.8 / 6,509.8 / 7,358.1 | 0.309 | 1.25 | 41 | 1,942 |
| Scoped state | `1ed9294b` | `sha256:ce48d2ad6b98…` | 2,357 | 2,250 / 107 | 3.742 | 6,013.4 / 6,627.2 / 7,505.1 | 0.292 | 1.14 | 91 | 1,927 |

All errors are `ADAPTER_FAILED`. The change lowers CPU per execution by 5% but does not change
throughput or latency beyond run-to-run variation: whole-store iteration under the state mutex was
not the bound.

## Worker concurrency with jemalloc (180-second windows)

The same runner with `FLEKTOR_BENCH_WORKER_CONCURRENCY` set, a 30-second warmup, and a 180-second
window.

| Workers | Admitted | Success / error | Success/s | Engine overhead p50 / p95 / p99 ms | CPU s per execution | Cores used | Peak RSS MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 708 | 700 / 8 | 3.783 | 5,955 / 6,396 / 6,638 | 0.281 | 1.08 | 1,372 |
| 32 | 744 | 728 / 16 | 3.999 | 5,707 / 6,229 / 7,664 | 0.285 | 1.16 | 1,409 |
| 64 | 744 | 733 / 11 | 4.037 | 5,723 / 6,129 / 6,408 | 0.301 | 1.23 | 1,426 |

Four times the worker slots raise throughput by 7%, so held worker slots are not the bound either.

## Other checks

- Per-thread CPU over 20 seconds of a loaded run (profiling image with jemalloc preloaded): the
  process has four Tokio worker threads, each 28–29% busy. No thread is saturated.
- HTTP destination limit: the HTTP provider allows 16 concurrent requests per origin by default, and
  every B39 call targets the fault server. A 120-node execution makes about 18 HTTP calls (15% of
  its logic nodes); at 4 executions/s and about 0.1 s per call, about 7 calls are in flight on
  average, below the limit.
- Sequential latency on the host with the default external latency (`decision_stages`, 20
  executions): 233 ms p50 at 40 nodes and 391 ms p50 at 120 nodes, with 247 ms of CPU per 120-node
  execution. Raw files: `target/profiling/perf12-sequential-default-latency-{40,120}n.json`.

## Interpretation

- With 25 executions in flight, each 120-node execution takes about 6 s against 0.39 s alone, and
  throughput follows from Little's law: 25 / 6.2 s ≈ 4 per second. The process uses about one core
  of four, no thread is saturated, worker slots and the HTTP destination limit are not exhausted,
  and whole-store scans under the state mutex are gone.
- The remaining latency is waiting that none of these counters attribute. Each execution's view is
  guarded by its own `std::sync::Mutex` (`ShardedExecutionViews`, 64 shards), and activations hold
  synchronous locks for view clones and retained-payload serialization inside async tasks on only
  four runtime threads; whether that, the per-tenant quota record, or another shared section causes
  the wait needs an off-CPU profile (scheduler switch events with stacks) of the loaded cell.
- The scoped-state change is kept: it removes work proportional to the whole store from every state
  mutation with no regression, but it is not the fix for the measured bound.

Raw files: `target/profiling/perf12-wp8-scoped-state-b39-120n-10k-25s.json`,
`target/profiling/perf12-wp8-jemalloc-c{16,32,64}-120n.json`, and
`target/profiling/perf12-threads-120n.txt`.

Verdict: no change for the scoped state store; the bound under load is not yet attributed.

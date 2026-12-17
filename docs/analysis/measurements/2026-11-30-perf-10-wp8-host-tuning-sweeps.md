# Measurement: PERF-10 WP8 B39 Host tuning sweeps

- Commit: `1104ca61bda55dedd3ffc0217500a692cc9aa602` (dirty: false for all runs)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit; Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow`
- Phase: PERF-10 WP8 diagnostic sweeps, one run per point

Every run used 120 nodes, 25 target offers/s, 25 clients, and 4 vCPU / 8 GiB under cgroup v2, with
the standard 60-second warmup and 600-second steady-state window. The owner asked for one run per
point instead of the three repetitions WP8 specifies, so each row is a single run; the default
points (concurrency 16 and a 256-MiB budget) can be compared with the earlier three-run sessions of
the same cells. Each report records the configured values under `host.configured` and the values
reported by Host status under `host.effective`; they matched in every run.

- 10-KiB cells: workload digest `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`,
  graph digest `sha256:bf04e37cd429fe40906dc9c50198667b75a9b8ffc7dddfe4342c432cb7b65b63`
- 100-KiB cells: workload digest `sha256:cf5ba4de23ec361413922b91cee8778c82f2c5dc183e7d7ea8882fef0ee317f7`,
  graph digest `sha256:332dac01e36b06ba0f6bf646933380bbd348d4bd9ddb1609306e7620382746c5`

Both workload digests match the earlier 120-node 10-KiB and 100-KiB repeated sessions.

## Commands

The worker-concurrency cells set `FLEKTOR_BENCH_WORKER_CONCURRENCY` to 16, 32, 64, or 128 with
`FLEKTOR_BENCH_RESPONSE_BYTES=10240`. The harness also sets `queue.capacity` to
`max(concurrency × 1,024 + 1, 16,384)`, the smallest value the Host accepts. The retained-payload
cells set `FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES` to 268435456, 1073741824, or 2147483648 with
`FLEKTOR_BENCH_RESPONSE_BYTES=102400` and the default worker concurrency.

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 \
  FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
  FLEKTOR_BENCH_WARMUP=60 FLEKTOR_BENCH_SECONDS=600 \
  FLEKTOR_BENCH_WORKER_CONCURRENCY=32 \
  FLEKTOR_BENCH_OUTPUT=target/profiling/perf10-wp8-c32-10k-repeat-1.json \
  ./apps/benchmarks/scripts/run-perf10-container.sh

FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 \
  FLEKTOR_BENCH_RESPONSE_BYTES=102400 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
  FLEKTOR_BENCH_WARMUP=60 FLEKTOR_BENCH_SECONDS=600 \
  FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES=1073741824 \
  FLEKTOR_BENCH_OUTPUT=target/profiling/perf10-wp8-r1073741824-100k-repeat-1.json \
  ./apps/benchmarks/scripts/run-perf10-container.sh
```

## Results

Cores used divides the cgroup `usage_usec` delta by the elapsed `nr_periods` delta (100-ms periods)
between the harness's start and stop snapshots, which bracket the steady-state window.

### Worker concurrency (10-KiB responses)

| Concurrency | Image digest | Actual offers/s | Offered | Admitted | Rejected | Success / error | Errors by code | Success/s | Engine overhead p50 / p95 / p99 ms | cgroup CPU s | Cores used | Throttled periods / μs | Peak RSS MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 (default) | `sha256:c983690c2a78505bed9db842bc1ca8cf876d02ddb88a992c402425897d6ed978` | 21.10 | 12,663 | 1,519 | 11,144 | 1,499 / 20 | `ADAPTER_FAILED` 19; `INTERNAL` 1 | 2.480 | 9,062.1 / 12,050.7 / 13,871.6 | 1,836.7 | 3.04 | 0 / 0 | 1,720.8 |
| 32 | `sha256:71a40e308e8fe60770309c1bc4bcd624f20f52756a7899323ba11cb0b7a22124` | 19.92 | 11,955 | 1,490 | 10,465 | 1,450 / 40 | `ADAPTER_FAILED` 35; `INTERNAL` 5 | 2.411 | 9,646.0 / 11,732.8 / 14,648.6 | 1,869.8 | 3.11 | 3 / 2,065 | 1,733.4 |
| 64 | `sha256:104c76c62c9fd7f2dc3b07b5af535f94bb3c9fe5cee63be8182ab8dbbafdd63b` | 18.94 | 11,365 | 1,300 | 10,065 | 1,275 / 25 | `ADAPTER_FAILED` 21; `INTERNAL` 4 | 2.107 | 10,856.8 / 15,810.9 / 19,860.5 | 1,928.3 | 3.19 | 6 / 4,674 | 1,698.6 |
| 128 | `sha256:1de875a101560dfec475816f3e1d0c0947129fbc8794223eb700ddc2671d2d19` | 24.79 | 14,877 | 1,133 | 13,744 | 549 / 584 | `DEPENDENCY_SATURATED` 578; `ADAPTER_FAILED` 6 | 0.900 | 7,450.7 / 22,839.2 / 24,604.9 | 1,906.5 | 3.13 | 0 / 0 | 1,550.5 |

Raising worker concurrency did not raise throughput. Success throughput fell from 2.480/s at the
default of 16 to 2.411/s, 2.107/s, and 0.900/s, and p99 overhead rose from 13.9 s to 14.6 s, 19.9 s,
and 24.6 s. Cores used stayed between 3.04 and 3.19 of 4 at every point, so additional admitted
activations competed for the same CPU instead of using idle capacity. At 128, 578 executions failed
with `DEPENDENCY_SATURATED`: concurrent HTTP calls exceeded the HTTP capability's dependency limit
(CONC-01 WP2), whose provider ceiling is 64. Their fast failures pull the 128 row's p50 below the
others.

### Retained-payload budget (100-KiB responses)

| `limits.retainedPayloadBytes` | Image digest | Actual offers/s | Offered | Admitted | Rejected | Success / error | Errors by code | Success/s | Engine overhead p50 / p95 / p99 ms | cgroup CPU s | Cores used | Throttled periods / μs | Peak RSS MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 MiB (default) | `sha256:71a0fba236979e2e349f84aae6394210c2d0a2b4adc0bfc7c4f230462ef5fee1` | 24.40 | 14,640 | 12,864 | 1,776 | 287 / 12,577 | `HOST_MEMORY_PRESSURE` 12,570; `ADAPTER_FAILED` 7 | 0.473 | 10.4 / 12.9 / 8,554.7 | 442.6 | 0.73 | 0 / 0 | 1,136.4 |
| 1 GiB | `sha256:ba718bba6ed554b9f7b06f93fde0a66390281b6b66f9f68331a2f1089698e8a1` | 20.27 | 12,165 | 1,507 | 10,658 | 1,476 / 31 | `ADAPTER_FAILED` 30; `INTERNAL` 1 | 2.446 | 9,494.5 / 11,081.6 / 13,854.5 | 1,831.3 | 3.03 | 5 / 2,177 | 2,182.4 |
| 2 GiB | `sha256:e841d7c5c014ac2355113da36860b19ac6ab3b0ee500c7bb33f0c04d92dae1e3` | 20.15 | 12,090 | 1,435 | 10,655 | 1,400 / 35 | `ADAPTER_FAILED` 33; `INTERNAL` 2 | 2.301 | 9,804.8 / 14,951.2 / 17,658.6 | 1,867.9 | 3.07 | 1 / 19 | 2,158.9 |

At the default 256-MiB budget, the Host rejected 12,570 starts with `HOST_MEMORY_PRESSURE`; those
fast rejections dominate the p50 and p95 and leave the container at 0.73 cores. At 1 GiB and 2 GiB,
no start reported `HOST_MEMORY_PRESSURE`, success throughput (2.446/s and 2.301/s) matched the
10-KiB default cell (2.480/s), and peak process RSS stayed near 2.1 GiB of the 8-GiB cgroup limit.
The 256-MiB row reproduces the earlier three-run session (median 12,548 rejections, 0.482/s).

## Interpretation

- The worker-concurrency hypothesis in [PERF-15](../../RFC/RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md)
  is not supported: at 120 nodes the Host uses about 3 of 4 cores, and more worker slots lower
  throughput. The PERF-15 WP2 gate is not met.
- The retained-payload failures at 100 KiB come from the 256-MiB default, not from memory
  exhaustion: a 1-GiB budget removes them while RSS stays at about a quarter of the container limit.
  The PERF-15 WP5 gate is met.
- Response size has little effect once the budget allows admission: the 10-KiB and 100-KiB cells at
  120 nodes reach about 2.4–2.5 successes/s. Per-activation cost that grows with node count
  ([PERF-12](../../RFC/RFC-PERF-12-large-workflow-commit-costs.md),
  [PERF-13](../../RFC/RFC-PERF-13-completion-reducer-sharing-and-node-index.md)) remains the main
  bound.

Raw JSON files: `target/profiling/perf10-wp8-c{16,32,64,128}-10k-repeat-1.json` and
`target/profiling/perf10-wp8-r{268435456,1073741824,2147483648}-100k-repeat-1.json`.

Verdict: rejected for worker concurrency as a primary bound; confirmed that the default
retained-payload budget, not available memory, causes the 100-KiB `HOST_MEMORY_PRESSURE` failures.
All cells remain overloaded and miss the 200-ms p99 goal. These are single runs at one node count
and CPU limit.

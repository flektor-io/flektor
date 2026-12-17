# Measurement: PERF-12 WP7 B39 120-node container cell after the redaction plan cache

- Commit: `5d9746bba42da8f5f9db125a9f0287b3f9c096ee` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit; Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow`
- Phase: after (PERF-12 WP7); single run

The run used the standard PERF-10 B39 cell: 120 nodes, 10-KiB responses, 25 target offers/s, 25
clients, 4 vCPU / 8 GiB under cgroup v2, 60-second warmup, and 600-second steady-state window, with
the default Host tuning (worker concurrency 16, 256-MiB retained-payload budget, both confirmed
under `host.effective`).

- Workload digest: `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`
- Graph digest: `sha256:bf04e37cd429fe40906dc9c50198667b75a9b8ffc7dddfe4342c432cb7b65b63`
- Image digest: `sha256:3b60ea5cf0e4a4092058283b0d4cc2020022e5d2a2bd67a6638b7b7bcf5a8923`

Both digests match the earlier 120-node 10-KiB cells.

## Command

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 \
  FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
  FLEKTOR_BENCH_WARMUP=60 FLEKTOR_BENCH_SECONDS=600 \
  FLEKTOR_BENCH_OUTPUT=target/profiling/perf12-wp7-b39-120n-10k-25s-container.json \
  ./apps/benchmarks/scripts/run-perf10-container.sh
```

## Results

Cores used divides the cgroup `usage_usec` delta by the `nr_periods` delta (100-ms periods) between
the harness's start and stop snapshots. CPU per execution divides the same CPU delta by admitted
executions.

| Run | Commit | Actual offers/s | Offered | Admitted | Rejected | Success / error | Errors by code | Success/s | Engine overhead p50 / p95 / p99 ms | cgroup CPU s | Cores used | CPU s per execution | Throttled periods | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| WP8 default (before) | `1104ca61` | 21.10 | 12,663 | 1,519 | 11,144 | 1,499 / 20 | `ADAPTER_FAILED` 19; `INTERNAL` 1 | 2.480 | 9,062.1 / 12,050.7 / 13,871.6 | 1,836.7 | 3.04 | 1.209 | 0 | 1,720.8 |
| WP7 (after) | `5d9746bb` | 21.99 | 13,193 | 1,688 | 11,505 | 1,651 / 37 | `ADAPTER_FAILED` 37 | 2.734 | 8,279.8 / 11,007.0 / 13,217.0 | 1,655.9 | 2.74 | 0.981 | 0 | 1,754.8 |

The three-run session of the same cell before WP7
([record](2026-11-30-perf-10-b39-120n-10k-25s-repeats.md)) had a median of 2.590 successes/s and a
median p99 overhead of 12.47 s (range 12.16–13.50 s).

## Interpretation

- Success throughput rose 10% over the WP8 default run (2.480/s to 2.734/s) and 6% over the
  three-run median (2.590/s). Engine overhead p50 fell from 9.06 s to 8.28 s; p99 (13.2 s) is
  within the earlier run-to-run range.
- CPU per admitted execution fell 19%, from 1.209 s to 0.981 s, and the container used 2.74 of 4
  cores instead of 3.04, with no CPU throttling.
- The container gain is much smaller than the 43% sequential CPU reduction on the host
  ([WP7 host record](2026-11-30-perf-12-wp7-redaction-plan-cache.md)). Under 16 concurrent
  executions an execution costs about 0.98 s of CPU, against 0.22 s when run alone on the host, and
  the cell does not use all four cores. The bound under load is therefore not only the
  per-activation CPU removed by WP7; work or waiting that grows with concurrent executions, such as
  the per-execution lane wait and shared locks, is a likely contributor but has not been measured
  under load. A CPU and lock profile of this cell is needed before choosing the next change.
- The cell remains overloaded: 11,505 offers were rejected and p99 overhead is far above the
  200-ms goal.

Raw file: `target/profiling/perf12-wp7-b39-120n-10k-25s-container.json`.

Verdict: improved, modestly; a single run.

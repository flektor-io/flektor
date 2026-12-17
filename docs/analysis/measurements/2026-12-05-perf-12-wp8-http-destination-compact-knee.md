# Measurement: PERF-12 WP8 HTTP destination limits on the compact reference cell

**Status:** Diagnostic, 10-minute windows. With HTTP destination spacing disabled and 64 concurrent
requests per destination, the compact cell completed every request at 25/s and at 50/s with
successful engine-overhead p99 of 26 ms and 23 ms. At a 100/s target the cell is CPU-bound and
overloaded. These cells do not establish a 30-minute RSS plateau and make no capacity claim.

## Source and environment

- Source commit: `cfd55b27f482b1e7b6abb35f74f9e84bca723326` (`dirty: false`)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, `aarch64-unknown-linux-gnu`;
  features `decision-workflow,alloc-jemalloc` (the report's `allocator` is `jemalloc`)
- Host: Apple M5 Pro running Docker Desktop LinuxKit; Debian 12 container, kernel
  `6.12.76-linuxkit`, Linux aarch64, cgroup v2
- Container limit: 4 vCPU and 8 GiB (`cpu.max` `400000 100000`, `memory.max` `8589934592`)
- Host configuration: effective worker concurrency 16; retained-payload limit 2 GiB (the managed
  default for an 8-GiB cgroup)
- Workload: compact B39, 50 requested nodes (23 generated nodes), 10,240-byte HTTP responses, seed
  39, digest `sha256:30a0c23f85e6b7dd600b6eacc79cb0ae31ec87a3b6f1c46cb1015a182b37557e`. Every HTTP
  call goes to the single in-process fault server origin with the default seeded latency profile
  (p50/p95/p99 80/200/300 ms).
- Each cell uses a 60-second warmup and a 600-second steady-state offer window; clients are twice
  the target rate.

## Command

Each cell ran from a clean worktree with the container runner. The 25/s cell with 16 concurrent
requests omits `FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY`; the other cells set it to 64.

```sh
FLEKTOR_BENCH_LANE=decision_load_compact FLEKTOR_BENCH_NODES=50 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=<25|50|100> \
FLEKTOR_BENCH_CLIENTS=<2 x rate> FLEKTOR_BENCH_WARMUP=60 FLEKTOR_BENCH_SECONDS=600 \
FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc \
FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64 \
FLEKTOR_BENCH_OUTPUT=<report> ./apps/benchmarks/scripts/run-perf10-container.sh
```

## Results

CPU per success is cgroup CPU over the cell divided by successes, and includes the load generator
and the fault server (whose own CPU is listed separately). Overhead percentiles are over successful
executions only.

| HTTP destination | Target / actual offers/s | Admitted / rejected | Successes / errors | Successes/s | Overhead p50 / p95 / p99 ms | Cores | CPU s/success | Fixture CPU s | RSS start / peak / stop MiB |
| --- | --- | --- | --- | ---: | --- | ---: | ---: | ---: | --- |
| 16 concurrent, no spacing | 25 / 25.000 | 14,910 / 90 | 8,678 / 6,232 | 14.432 | 1,601.2 / 2,073.5 / 2,208.9 | 1.32 | 0.0916 | 10.4 | 403.7 / 451.5 / 433.2 |
| 64 concurrent, no spacing | 25 / 25.000 | 15,000 / 0 | 15,000 / 0 | 24.990 | 17.1 / 23.5 / 26.1 | 0.76 | 0.0302 | 11.9 | 330.0 / 365.7 / 356.7 |
| 64 concurrent, no spacing | 50 / 50.000 | 30,000 / 0 | 30,000 / 0 | 49.984 | 15.3 / 21.3 / 23.2 | 1.36 | 0.0271 | 25.7 | 356.7 / 385.6 / 371.5 |
| 64 concurrent, no spacing | 100 / 88.328 | 50,305 / 2,692 | 50,298 / 7 | 83.517 | 2,108.4 / 2,273.4 / 2,578.0 | 3.80 | 0.0455 | 54.4 | 482.1 / 527.9 / 502.4 |

- All 6,232 errors in the 16-concurrent cell are `DEPENDENCY_SATURATED`. The 7 errors in the
  100/s cell are `EXECUTION_CONFLICT`; their cause was not investigated.
- The 100/s cell reports `generatorRateLimited: true` and 158 CPU-throttled periods; the other
  cells report no throttling and no generator shortfall.
- Successes per measurement third were stable at 25/s and 50/s (4,996/5,000/5,000 and
  9,991/9,998/9,999).

Raw JSON SHA-256 (kept under the ignored `target/profiling/knee/` directory):

- 16 concurrent, 25/s: `b6283691ce4a09d60edacb2123e22c56dbae25b4f4a6353eec1855c60f50b7d0`
- 64 concurrent, 25/s: `ea31b921c9c7ad9827d79a1227a763acf35be08da4a46c7da171c98b23b76646`
- 64 concurrent, 50/s: `045cf1bc3563461e9e321cfdfd18536bf0f040f09011e37671af8451d181ca97`
- 64 concurrent, 100/s: `3afc28b6226b00a47271b376c7f102a987a19735ec6bc260802a351c23f58117`

## Interpretation

Two admission limits sit in series in front of the single benchmark origin. The HTTP provider
limits each destination to 16 concurrent requests and, by default, about 100 request starts/s
([provider](../../../connectors/http/provider/src/provider/mod.rs)). The Host's capability gate
admits at most 64 in-flight `FLEKTOR.HTTP:REQUEST` invocations, the HTTP provider's
`max_in_flight`, and fails a waiter with `DEPENDENCY_SATURATED` after the default 1,000 ms acquire
timeout ([capability registry](../../../sdk/rust/src/runtime/builder/capability_registry.rs),
[runtime defaults](../../../engine/runtime/src/config.rs)). With spacing disabled but 16
concurrent requests per destination, requests queue at the destination while holding capability
permits, and later invocations time out at the gate. With 64 concurrent requests per destination,
neither limit binds at 25/s or 50/s.

The earlier WP10 record measured the same compact workload at 25/s with the default destination
limits and found 1.816 successes/s with jemalloc
([WP10 record](2026-12-02-perf-10-wp10-reference-cell.md)). That record used source commit
`cc962caf` and a 256-MiB retained-payload limit, so it is context, not a same-commit baseline; the
16-concurrent and 64-concurrent rows above are the same-commit comparison. The p99 of 105–111 ms
that WP10 recorded at 10/s is likely also dominated by destination queueing, because the 25/s and
50/s rows here show 23–26 ms; this was not re-measured at 10/s.

Without the destination limits, the compact cell becomes CPU-bound between 50/s and the 83.5
successes/s reached at the 100/s target. The highest rate measured inside the p99 gate is 50/s;
rates between 50/s and 100/s were not measured. At 0.0271 CPU-s per success including the fixture,
the release sizing rule gives `ceil(167 × 0.0271 / (4 × 0.7)) = 2` pods of 4 vCPU for the 167/s
adoption total, before the 30-minute plateau gate and the 120-node and TypeScript checks.

## Limits of this record

- Ten-minute windows; the 30-minute RSS plateau gate was not run.
- One repetition per cell, one allocator, one synthetic origin.
- The 120-node B39 cell and the B41 TypeScript cell were not re-measured with these destination
  limits.
- Disabling spacing and raising destination concurrency are benchmark settings. Production values
  come from each upstream's permitted rate and concurrency.

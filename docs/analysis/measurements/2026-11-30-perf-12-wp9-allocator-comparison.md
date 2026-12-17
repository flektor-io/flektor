# Measurement: PERF-12 WP9 B39 allocator comparison in the container

- Commit: `5ad4029c` source tree (dirty: false); runtime code matches `8254ea63` (PERF-12 WP7)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit; Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow`
- Phase: WP9 allocator comparison; single runs

The runs compare glibc malloc, jemalloc 5.3.0 (`libjemalloc2` 5.3.0-1), and mimalloc 2.0.9
(`libmimalloc2.0` 2.0.9+ds-2) with the same binary, loading the alternative allocator with
`LD_PRELOAD`. The image is the profiling image described in the
[container profile record](2026-11-30-perf-12-b39-120n-container-profile.md) with `libmimalloc2.0`
added (image ID `sha256:017781464365708c2188268b3f35300142dcb3e9f8decfb31e8382eac98fd0a1`).
Each run used the harness limits (`--cpus 4 --memory 8g`), the B39 `decision_load` environment
(10-KiB responses, default 80/200/300-ms external latency, 25 offers/s, 25 clients, seed 39), a
30-second warmup, and a 120-second steady-state window. Runs alternated allocators at each size.

A Rust `#[global_allocator]` build (`tikv-jemallocator` or the `mimalloc` crate) bundles its own
allocator version and configuration and was not measured.

## Command

```sh
docker run --rm --platform linux/arm64 --cpus 4 --memory 8g \
  --mount "type=bind,src=$PWD/target/profiling,dst=/results" \
  --env FLEKTOR_BENCH_LANE=decision_load --env FLEKTOR_BENCH_NODES=120 \
  --env FLEKTOR_BENCH_RESPONSE_BYTES=10240 --env FLEKTOR_BENCH_RATE=25 \
  --env FLEKTOR_BENCH_CLIENTS=25 --env FLEKTOR_BENCH_WARMUP=30 --env FLEKTOR_BENCH_SECONDS=120 \
  --env FLEKTOR_BENCH_SEED=39 --env FLEKTOR_BENCH_VCPUS=4 \
  --env LD_PRELOAD=/usr/lib/aarch64-linux-gnu/libjemalloc.so.2 \
  flektor-perf12-profile:aarch64 /usr/local/bin/decision_workflow_benchmark \
  --output /results/perf12-allocator-jemalloc-120n.json
```

The glibc runs omit `LD_PRELOAD`; the mimalloc runs preload
`/usr/lib/aarch64-linux-gnu/libmimalloc.so.2`.

## Results

CPU per execution divides the cgroup `usage_usec` delta by admitted executions; cores used divides
it by the `nr_periods` delta (100-ms periods).

| Nodes | Allocator | Admitted | Success / error | Success/s | Engine overhead p50 / p95 / p99 ms | CPU s per execution | Cores used | Throttled periods | Peak RSS MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | glibc | 1,517 | 1,459 / 58 | 12.066 | 1,677 / 1,952 / 2,023 | 0.151 | 1.89 | 0 | 628 |
| 40 | jemalloc | 1,717 | 1,665 / 52 | 13.787 | 1,467 / 1,674 / 1,731 | 0.064 | 0.91 | 0 | 621 |
| 40 | mimalloc | 1,718 | 1,658 / 60 | 13.732 | 1,472 / 1,682 / 1,736 | 0.074 | 1.06 | 0 | 647 |
| 120 | glibc | 378 | 375 / 3 | 3.116 | 7,252 / 9,054 / 10,659 | 0.736 | 2.31 | 0 | 1,289 |
| 120 | jemalloc | 484 | 478 / 6 | 3.960 | 5,776 / 6,395 / 7,350 | 0.296 | 1.19 | 14 | 1,302 |
| 120 | mimalloc | 459 | 456 / 3 | 3.756 | 6,150 / 6,970 / 7,728 | 0.401 | 1.52 | 9 | 1,246 |
| 160 | glibc | 251 | 250 / 1 | 1.965 | 11,255 / 15,632 / 16,282 | 1.352 | 2.67 | 0 | 1,531 |
| 160 | jemalloc | 355 | 350 / 5 | 2.851 | 8,182 / 8,806 / 10,049 | 0.468 | 1.35 | 15 | 1,630 |
| 160 | mimalloc | 326 | 325 / 1 | 2.640 | 8,724 / 10,297 / 14,349 | 0.645 | 1.71 | 15 | 1,538 |

All errors are `ADAPTER_FAILED`. Scaling slope k of CPU per execution (40 → 160 nodes): glibc 1.58,
jemalloc 1.44, mimalloc 1.56.

## Interpretation

- Both alternatives cut CPU per execution by 46–65% at every size. jemalloc is lowest at
  every size: 58% below glibc at 40 nodes, 60% at 120, and 65% at 160. mimalloc is 51%, 46%, and 52%
  below glibc.
- jemalloc gives the highest success throughput and the lowest p99 at 120 and 160 nodes (3.960/s and
  7.4 s at 120; 2.851/s and 10.0 s at 160). At 40 nodes jemalloc and mimalloc are within run noise.
- Peak RSS stays within 8% of glibc for both. The alternatives record 9–15 throttled periods at
  120–160 nodes although average use is 1.2–1.7 cores, consistent with short CPU bursts.
- With either alternative allocator the cell uses well under 4 cores, so throughput stays bound by
  waits on shared state (WP8), not by CPU.
- Windows are 120 seconds and each cell is a single run; at 120–160 nodes they contain 250–480
  executions.

Raw files: `target/profiling/perf12-allocator-{glibc,jemalloc,mimalloc}-{40,120,160}n.json`.

Verdict: jemalloc is the better candidate for native Linux Host builds on this workload; the
decision still needs a `#[global_allocator]` build, a longer RSS run, and the dependency review.

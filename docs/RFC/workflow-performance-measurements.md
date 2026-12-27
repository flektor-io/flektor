# Workflow performance measurements

[Roadmap](README.md#workflow-performance-roadmap) · Evidence for PERF-29 through PERF-36

## Scope and limits

The exploratory B39 study completed 50 cells on clean commit
[12b2a4f](https://github.com/flektor-io/flektor/commit/12b2a4fb3d356792e3c426388b6a52017ee2219b).
Its engine, hosting, HTTP provider, benchmark and allocation gate files matched the roadmap
base `d852ff9`. There were 307 timed executions, 51 allocation executions and 100 additional
warmups. Twenty cells used PostgreSQL. All measured calls completed successfully.
Success status does not establish output equivalence, fault tolerance or sustainable rate.
The tables preserve the cell summaries needed for the proposals. No production traffic,
raw requests or credentials are included.

One Windows 11 Pro x64 machine, Ryzen 7 7700X, 16 logical CPUs, Rust 1.100.1.
No CPU isolation. The HTTP fixture ran in the benchmark process. Its seeded p50/p95/p99
were all 1 ms. Process CPU includes this fixture and excludes PostgreSQL. Each Host
registered once, warmed up twice, then ran one workflow at a time with internal concurrency.
The timer surrounds run. Rate and clients were both 25 but this lane does not schedule
25 arrivals per second. Expect noise in short CPU samples and OS timer delays.
Do not infer p99, service capacity, TypeScript or multi-Host performance from this series.

## Reproduction

Use the [benchmark instructions](../../apps/benchmarks/README.md) and
[driver](../../apps/benchmarks/benches/decision_workflow_benchmark.rs). On a clean checkout,
with locked dependencies available locally, build from the root. The exploratory build
overrides LTO and code generation units. Keep those settings identical for comparisons.

```sh
export CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
cargo build --offline --release --locked -j 8 -p flektor-app-benchmarks \
  --features decision-workflow,stage-metrics,postgres-state --bin decision_workflow_benchmark
export FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_STORE=volatile
export FLEKTOR_BENCH_SEED=39 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25
export FLEKTOR_BENCH_HTTP_P50_MS=1 FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1
export FLEKTOR_BENCH_STAGE_WARMUP=2 FLEKTOR_BENCH_STAGE_SAMPLES=9
export FLEKTOR_BENCH_NODES=40 FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_INLINE_CHAIN=0
target/release/decision_workflow_benchmark --output target/a-ram-40-0-10-9.json
```

Start each cell with a fresh environment. Use the platform executable suffix when required.
Each cell name encodes round, backend, nodes, chain limit, response KiB and measured count.
Convert KiB to bytes. Use a distinct output file. The reported featureSet omits postgres-state.
The workload digest excludes backend, quota and chain settings. Record them separately.

- a, b and c are ordinary rounds. ram uses the volatile Host. kernel selects
  `decision_inline_stages`, a separate internal execution path. Never rank it as a Host.
- fast sets `FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0` solely for the synthetic loopback origin.
  Otherwise keep the default spacing. Leave destination concurrency at its default.
  w4 and w16 set `FLEKTOR_BENCH_WORKER_CONCURRENCY` to 4 or 16. All other cells leave it
  unset. The harness may change queue capacity too. The stage report omits effective limits.
- pg selects `FLEKTOR_BENCH_STORE=postgres`. Supply `FLEKTOR_BENCH_POSTGRES_URL` privately
  for a new empty disposable database per cell. Use local PostgreSQL 16.16 in Docker,
  fsync and synchronous_commit on, pg_stat_statements preloaded and enabled in each database.
  The harness migrates the schema. Never point these experiments at a shared database.
- mem prefixes require a separate build adding `alloc-count` to the feature list.
  Keep the other features unchanged. Do not mix its timings with the timing series.
  Compare 10 KiB digests with [the gate](../../scripts/config/perf-gates.json). The gate
  uses different sample counts and is neither rerun nor recalibrated here.

### Timing cells

Each row reports p50 wall time, mean process CPU, accumulated execution lane and queue
wait per execution in ms, and claims. Waits overlap across siblings. Missing instrumentation
can produce zeros, especially for chains. Dashes indicate the separate kernel path.

| Cell | p50 | CPU | Lane | Queue | Claims |
| --- | ---: | ---: | ---: | ---: | ---: |
| a-kernel-160-0-10-9 | 819.9 | 585.1 | — | — | — |
| a-kernel-40-0-10-9 | 126.2 | 15.6 | — | — | — |
| a-pg-40-0-10-5 | 654.5 | 312.6 | 1805.7 | 0 | 40 |
| a-pg-40-0-100-5 | 1257.6 | 484.4 | 3767.8 | 0 | 40 |
| a-pg-40-33-10-5 | 500.1 | 243.8 | 0 | 0 | 19 |
| a-pg-80-0-10-5 | 1809.7 | 947 | 9306.2 | 0 | 80 |
| a-pg-80-33-10-5 | 1433.5 | 828 | 0 | 0 | 40 |
| a-ram-160-0-10-11 | 391.4 | 359.4 | 1745.6 | 140.1 | 160 |
| a-ram-320-0-10-9 | 771.5 | 951.4 | 9226.7 | 3593.6 | 320 |
| a-ram-40-0-10-9 | 108.4 | 52 | 86.2 | 16 | 40 |
| a-ram-80-0-10-11 | 201.3 | 106.5 | 324 | 42.9 | 80 |
| a-ram-80-0-100-9 | 194.8 | 145.9 | 381 | 47.7 | 80 |
| b-pg-40-0-10-5 | 733.8 | 406.2 | 2254.4 | 0 | 40 |
| b-pg-40-33-10-5 | 521.6 | 268.8 | 0 | 0 | 19 |
| b-pg-80-0-10-5 | 1859.4 | 946.8 | 9401.1 | 0 | 80 |
| b-pg-80-33-10-5 | 1381.2 | 759.4 | 0 | 0 | 40 |
| c-ram-160-0-10-11 | 388.1 | 316.7 | 1698.5 | 133.9 | 160 |
| c-ram-320-0-10-9 | 769.8 | 899.3 | 8594.6 | 3480.9 | 320 |
| c-ram-40-0-10-11 | 107.5 | 98 | 81.5 | 14.9 | 40 |
| c-ram-80-0-10-11 | 201.8 | 83.8 | 316.4 | 42.7 | 80 |
| fast1-pg-40-0-10-5 | 699.9 | 368.8 | 1882.7 | 0 | 40 |
| fast1-ram-160-0-10-11 | 175.8 | 285.5 | 2586.8 | 129.8 | 160 |
| fast1-ram-320-0-10-9 | 492.3 | 762.1 | 10504.9 | 5554.6 | 320 |
| fast1-ram-40-0-10-11 | 31.4 | 36.9 | 107 | 14.7 | 40 |
| fast1-ram-80-0-10-11 | 71.1 | 152 | 495.1 | 38.5 | 80 |
| fast1-ram-80-0-100-9 | 69.6 | 140.7 | 467.1 | 39.6 | 80 |
| fast2-ram-160-0-10-11 | 174.7 | 282.6 | 2449.8 | 135.9 | 160 |
| fast2-ram-320-0-10-9 | 574.7 | 828.1 | 12003.4 | 6255.6 | 320 |
| fast2-ram-40-0-10-11 | 32.3 | 79.5 | 109.7 | 15.3 | 40 |
| fast2-ram-80-0-10-11 | 73.3 | 150.5 | 506.2 | 42.9 | 80 |
| fastw16-ram-320-0-10-9 | 426.8 | 677.1 | 2564 | 9659 | 320 |
| fastw16-ram-80-0-10-11 | 66.6 | 113.6 | 323.4 | 214.5 | 80 |
| fastw4-ram-320-0-10-9 | 412.7 | 573 | 667.9 | 10751 | 320 |
| fastw4-ram-80-0-10-11 | 60.7 | 112.3 | 76.4 | 409.3 | 80 |
| w4-pg-40-0-10-5 | 681 | 337.6 | 394.5 | 0 | 40 |
| w4-pg-40-33-10-5 | 472.2 | 250 | 0 | 0 | 19 |
| w4-pg-80-33-10-5 | 1299.2 | 765.6 | 0 | 0 | 40 |

### Allocation cells

Decimal MB requested per execution includes freed allocations. Blocks are millions per
execution. Peak live MB is the process allocator high-water mark during the measured
series. It does not measure RSS, database memory or incremental cost per concurrent client.

| Cell | Allocated MB | Million blocks | Peak live MB |
| --- | ---: | ---: | ---: |
| mem-pg-40-0-10-3 | 242.915 | 0.962 | 19.527 |
| mem-pg-40-33-10-3 | 205.428 | 0.967 | 29.717 |
| mem-pg-80-0-10-3 | 729.491 | 2.774 | 36.19 |
| mem-pg-80-33-10-3 | 596.419 | 2.673 | 59.172 |
| mem-ram-160-0-10-5 | 600.569 | 2.992 | 70.592 |
| mem-ram-320-0-10-5 | 1593.785 | 7.682 | 137.139 |
| mem-ram-40-0-10-5 | 106.825 | 0.52 | 23.72 |
| mem-ram-80-0-10-5 | 242.749 | 1.195 | 38.732 |
| mem-ram-80-0-100-5 | 271.235 | 1.195 | 45.12 |
| mem2-pg-40-0-10-3 | 243.686 | 0.961 | 19.515 |
| mem2-pg-40-33-10-3 | 209.385 | 0.998 | 29.812 |
| memw4-pg-80-33-10-3 | 639.227 | 2.73 | 50.338 |
| memw4-ram-320-0-10-5 | 1620.209 | 7.064 | 102.805 |

### PostgreSQL statements

Read pg_stat_statements after Host close and before discarding each database. Filter
by database ID and statements with at least two calls. Normalize whitespace. Sum calls
for both statements beginning with SELECT view_json. For the statement beginning with
WITH updated AS ( UPDATE flektor_executions, record calls and wal_bytes. Divide totals
by measured count plus two warmups. These estimates include registration and background
work. The WAL column is limited to that one statement. Schema or SQL text changes require
remapping the statements before comparing revisions.

| Cell | Full reads | View updates | Statement WAL MB |
| --- | ---: | ---: | ---: |
| a-pg-40-0-10-5 | 141.9 | 40 | 0.715 |
| a-pg-40-0-100-5 | 141.7 | 40 | 0.935 |
| a-pg-40-33-10-5 | 93.3 | 40 | 0.675 |
| a-pg-80-0-10-5 | 281.6 | 80 | 1.904 |
| a-pg-80-33-10-5 | 194.9 | 80 | 1.867 |
| b-pg-40-0-10-5 | 142.9 | 40 | 0.72 |
| b-pg-40-33-10-5 | 93.4 | 40 | 0.679 |
| b-pg-80-0-10-5 | 281.7 | 80 | 1.9 |
| b-pg-80-33-10-5 | 195.6 | 80 | 1.845 |
| fast1-pg-40-0-10-5 | 142.4 | 40 | 0.717 |
| mem-pg-40-0-10-3 | 142 | 40 | 0.719 |
| mem-pg-40-33-10-3 | 94.4 | 40 | 0.695 |
| mem-pg-80-0-10-3 | 283 | 80 | 1.883 |
| mem-pg-80-33-10-3 | 197.8 | 81.6 | 1.877 |
| mem2-pg-40-0-10-3 | 141.6 | 40 | 0.717 |
| mem2-pg-40-33-10-3 | 93.8 | 40 | 0.69 |
| memw4-pg-80-33-10-3 | 195.6 | 80 | 1.868 |
| w4-pg-40-0-10-5 | 140 | 40 | 0.711 |
| w4-pg-40-33-10-5 | 94 | 40 | 0.677 |
| w4-pg-80-33-10-5 | 197.6 | 80 | 1.851 |

### Workload identity

| Nodes | KiB | SHA-256 |
| ---: | ---: | --- |
| 160 | 10 | `3ac3d96e626b73a877da2027a8c00d12a61fb3ebb4c75cd0089af5a611103fff` |
| 40 | 10 | `74ccac3ba8e676a24d7d2e85e52dff9c91de18ac71b10ccf5829c68e30814316` |
| 40 | 100 | `033913eef2cfdefe0d2e63ec15f02511eca3ea8bf8057831aad849860a962951` |
| 80 | 10 | `82da4caa165ca9fd2303f43c13a34ba597595b488fdf3e73bca767a0784ea5a2` |
| 320 | 10 | `1b1046f3722ca3cdd758fe8f68dc74adbec6104b6ff4c589ad2986127be8b48f` |
| 80 | 100 | `8cba4a45547763da97e2a837b81f24a84810a97d18ac25f76caa132d87b23d20` |

## Acceptance protocol for new work

1. Reproduce the target cells on the same machine and build for both versions.
   Use [the paired protocol](RFC-PERF-second-round.md) with at least five alternating
   pairs and report individual samples, medians, spread, exact commit and workload digest.
   Measure probe overhead. Keep timing, allocation and service measurements separate.
2. Preselect one target and a small control. Use a pure line, wide fan-out with join,
   diamonds, B39 and realistic external latency where relevant. Hold shape constant while
   varying size and entropy. For durable work include one and two Hosts and injected RTT.
3. The proposed investment threshold is at least 25% less caller latency or 30% less CPU,
   peak live memory or WAL per success at equivalent throughput. Confirm improvement
   beyond run spread. Specify allowed control regressions and resource budgets before
   testing. Reject worse correctness, unsafe tail behavior and unbounded queues.
   These are study targets, not new CI gates or promised gains.
4. For sustained load, schedule arrivals independently of completions. Report offered,
   admitted, rejected, retried and successful work, p50/p95/p99 from scheduled arrival,
   queue growth, post-drain RSS, per-process CPU, WAL, recovery and tenant fairness.
   Require sufficient observations for tail claims. Do not add nested stage counters.
5. Compare outputs, stable errors, revisions, ordering, canonical state, replay and effects.
   Include retries, duplicate delivery, cancellation, compensation, expired claims, crash
   recovery and retained readers where applicable. Use [feature 24](../features/24-versioning-compatibility-and-contracts.md)
   before changing a contract. Document a negative result and retain the oracle.
   [PERF-28](RFC-PERF-28-maximum-throughput-baseline.md) remains the final capacity campaign.

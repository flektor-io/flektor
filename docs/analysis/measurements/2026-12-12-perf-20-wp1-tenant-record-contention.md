# Measurement: PERF-20 WP1 tenant flow-control record contention

**Status:** Baseline for [RFC PERF-20](../../RFC/RFC-PERF-20-tenant-flow-control-record-layout.md)
WP1, measured on the volatile state store. It confirms both premises of WP2:

- Concurrent updates of one organization conflict on the shared record.
- The cost of one update grows linearly with the number of in-flight executions.

At 1,000 executions in flight, one worker completes about 1,070 updates per second, against about
280,000 with an empty record. At 10,000 in flight it completes about 76. Every concurrent cell
exhausted the 16 compare-and-set attempts of some updates. The PostgreSQL state store was not
measured.

## Source and environment

- Source: `d2e644233` plus `apps/benchmarks/benches/tenant_flow_control_benchmark.rs`, which was
  uncommitted when measured and lands in the same commit as this record. The store code under test
  is unchanged from `dev` at `88a75ea9e`.
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, `aarch64-apple-darwin`,
  system allocator.
- Host: Apple M5 Pro, 18 logical cores, macOS, native (no container).
- Runtime: Tokio multi-thread runtime with 4 worker threads.
- Workload revision `perf20-tenant-record-v1`.

## Method

The benchmark drives `StateBackedFlowControlStore` over `VolatileStateStore` for one organization,
with default (empty) quota limits:

- Each worker loops: it admits a new execution with `admit_tenant_execution`, then releases it
  with `release_tenant_execution` as succeeded. A release that exhausts its retries is retried
  until it succeeds, so the in-flight count stays at the seeded size plus at most one execution
  per worker.
- Seeding admits one execution through the store, then writes the tenant record once with K
  in-flight entries copied from that execution's entry.
- All calls use one fixed timestamp, so the record keeps one usage bucket and one starts window.
  Record size therefore depends only on the in-flight count.
- A decorator over the state store counts `apply` calls and the conflicts they return. An update is
  one successful admission or release.
- Each cell runs for 10 seconds on a fresh store. The matrix ran twice, one round after the other.

Reported per cell:

- Updates per second.
- Attempts per update, that is, `apply` calls per successful update.
- Conflicts per update.
- Exhausted retries: calls that returned `EXECUTION_CONFLICT` after 16 attempts.
- Size of the encoded tenant record, in JSON bytes.

The whole record is re-encoded on every attempt, so the record size is also the number of bytes
encoded per attempt.

## Command

```sh
CARGO_TARGET_DIR=target/bench-build cargo build --release --locked \
  -p flektor-app-benchmarks --bin tenant_flow_control_benchmark
FLEKTOR_BENCH_SECONDS=10 FLEKTOR_BENCH_THREADS=4 FLEKTOR_BENCH_OUTPUT=<report> \
  target/bench-build/release/tenant_flow_control_benchmark
```

`FLEKTOR_BENCH_WORKERS` and `FLEKTOR_BENCH_IN_FLIGHT` override the default matrix of 1, 4, 16, and
64 workers and 0, 1,000, and 10,000 in flight.

## Results

Each cell shows round 1 / round 2.

| In flight | Workers | Updates/s | Attempts per update | Conflicts per update | Exhausted retries | Record bytes |
| ---: | ---: | --- | --- | --- | --- | ---: |
| 0 | 1 | 282,832 / 278,328 | 1.00 / 1.00 | 0 / 0 | 0 / 0 | 252 |
| 0 | 4 | 92,864 / 94,883 | 1.83 / 1.78 | 0.83 / 0.78 | 45 / 42 | 249 |
| 0 | 16 | 38,699 / 44,324 | 2.40 / 2.40 | 1.40 / 1.40 | 485 / 511 | 249 |
| 0 | 64 | 9,874 / 10,589 | 3.13 / 3.12 | 2.13 / 2.12 | 430 / 478 | 246 |
| 1,000 | 1 | 1,062 / 1,081 | 1.00 / 1.00 | 0 / 0 | 0 / 0 | 120,022 |
| 1,000 | 4 | 630 / 642 | 2.61 / 2.55 | 1.61 / 1.55 | 77 / 87 | 120,022 |
| 1,000 | 16 | 519 / 524 | 3.76 / 3.78 | 2.76 / 2.78 | 203 / 243 | 120,022 |
| 1,000 | 64 | 480 / 471 | 3.75 / 3.83 | 2.75 / 2.83 | 181 / 377 | 120,022 |
| 10,000 | 1 | 77 / 76 | 1.00 / 1.00 | 0 / 0 | 0 / 0 | 1,218,019 |
| 10,000 | 4 | 47 / 47 | 3.01 / 3.22 | 2.01 / 2.22 | 59 / 43 | 1,218,019 |
| 10,000 | 16 | 41 / 32 | 3.90 / 3.73 | 2.90 / 2.73 | 61 / 21 | 1,218,019 |
| 10,000 | 64 | 41 / 33 | 3.83 / 3.95 | 2.83 / 2.95 | 33 / 36 | 1,218,019 |

Raw JSON SHA-256:

- Round 1: `506567efa8d2986c81327c0a7d9434e20bb04570a83b6f43e385ea033543e621`
- Round 2: `ea460a22b4b350d6e1ae016ae2a94eb238e5c279076779924c054f5b04ac6587`

## Findings

- **Cost per update grows linearly with in-flight executions.** Each in-flight execution adds
  about 120 bytes to the record. A single uncontended update takes about 3.6 µs with an empty
  record, 0.94 ms at 1,000 in flight, and 13 ms at 10,000. Above 1,000 in flight, the time per
  update tracks the encoded size, which grows tenfold, while the time grows about fourteenfold.
- **Concurrency lowers throughput instead of raising it.** For every record size, adding workers
  reduces updates per second. Attempts per update rise to about 3.1 with an empty record and to
  3.7–3.9 at 1,000 and 10,000 in flight.
- **Retries are exhausted even at 4 workers.** Every concurrent cell had admissions or releases
  that reached the 16-attempt limit: 42–87 calls at 4 workers and up to 511 at 16. With the Host,
  an exhausted admission reaches the client as `EXECUTION_CONFLICT` (HTTP 400). An exhausted
  release goes through flow-control release recovery.
- The backoff added on 2026-12-05 sleeps between later attempts. It spreads retries out, so updates
  per second here include that waiting. It does not reduce the encoded bytes per attempt.

## Limits

- Volatile store only. The PostgreSQL state store adds a round trip and statement cost per attempt
  ([PERF-18](../../RFC/RFC-PERF-18-postgresql-durable-commit-shape.md)), which this record does not
  measure.
- A real Host interleaves these updates with workflow work. The microbenchmark isolates the record,
  so its update rates are upper bounds, not Host capacity.
- No quota was configured, so the cells measure the case that WP2 targets: organizations without a
  shared-count quota.
- Native macOS with the system allocator. The figures compare cells with each other; they do not
  transfer to the 4-vCPU container.

# Measurement: PERF-20 WP2 split tenant flow-control layout

**Status:** WP2–WP4 candidate for [RFC PERF-20](../../RFC/RFC-PERF-20-tenant-flow-control-record-layout.md),
measured against the single-entry layout on the volatile and PostgreSQL state stores, with baseline
and candidate runs interleaved. This also records the WP1 baseline on PostgreSQL.

Results:

- **Retries are no longer exhausted on the volatile store.** The candidate exhausted no retries in
  any cell. The baseline exhausted 38–720 calls in every concurrent cell.
- **Cost no longer grows with in-flight executions.** About 240–256 encoded bytes per update in
  every cell, against 120 KB per attempt at 1,000 in flight and 1.2 MB at 10,000.
- **Uncontended updates on an empty organization are slower.** About 99,000 updates per second
  on the volatile store against 290,000, and 248 against 395 on PostgreSQL.
- **On PostgreSQL the candidate still conflicts at 16 and 64 workers**, with 16–24 exhausted calls
  per 64-worker cell against 105–446 for the baseline.

## Source and environment

- Baseline: `408001dee` with `engine/runtime/src/adapters/flow_control.rs` as it was before WP2
  (single-entry layout). Candidate: `727848436` (split layout). Both binaries were built from the
  same benchmark source, `apps/benchmarks/benches/tenant_flow_control_benchmark.rs` at `727848436`.
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, `aarch64-apple-darwin`,
  system allocator.
- Host: Apple M5 Pro, 18 logical cores, macOS, native.
- PostgreSQL 16.15 (`postgres:16-alpine`) in a local Docker container limited to 4 CPUs, reached
  over loopback without TLS.
- Tokio multi-thread runtime with 4 worker threads. Workload revision `perf20-tenant-record-v2`.

## Method

The workload is the WP1 loop: each worker admits a new execution, then releases it as succeeded,
for one organization with default (empty) quota limits and one fixed timestamp. Changes since the
[WP1 record](2026-12-12-perf-20-wp1-tenant-record-contention.md):

- Each cell seeds the K in-flight executions as a single-entry tenant record, then admits and
  releases one execution before the timed window. The candidate migrates the record into the split
  layout during that warm-up, so both layouts start each cell from the same state.
- The decorator samples the JSON-encoded size of the values in one of every 32 mutations. Bytes per
  update is that mean multiplied by attempts per update.
- An OS thread ends each cell. On the volatile store the candidate's uncontended updates never wait,
  so the worker tasks never yield and a Tokio sleep would never fire.
- With `FLEKTOR_BENCH_STATE=postgres`, the matrix runs against `PostgresStateStore`, one
  organization per cell, after the migrator runs.

Each cell runs for 10 seconds. Rounds ran in this order, each with the full matrix: volatile
baseline, PostgreSQL baseline, volatile candidate, PostgreSQL candidate, then the same again.

## Command

```sh
cargo build --release -p flektor-app-benchmarks --features postgres-state \
  --bin tenant_flow_control_benchmark
FLEKTOR_BENCH_SECONDS=10 FLEKTOR_BENCH_OUTPUT=<report> <binary>
FLEKTOR_BENCH_STATE=postgres FLEKTOR_BENCH_POSTGRES_URL=<dsn> FLEKTOR_BENCH_SECONDS=10 \
  FLEKTOR_BENCH_OUTPUT=<report> <binary>
```

## Results: volatile state store

Each cell shows round 1 / round 2.

| In flight | Workers | Updates/s, baseline | Updates/s, candidate | Attempts per update, baseline → candidate | Exhausted, baseline → candidate | Bytes per update, baseline → candidate |
| ---: | ---: | --- | --- | --- | --- | --- |
| 0 | 1 | 291,680 / 287,461 | 98,068 / 99,388 | 1.00 → 1.00 | 0 / 0 → 0 / 0 | 383 → 254 |
| 0 | 4 | 123,368 / 119,504 | 57,309 / 59,731 | 1.65–1.68 → 1.09 | 38 / 46 → 0 / 0 | 700–706 → 256 |
| 0 | 16 | 52,777 / 41,617 | 59,757 / 59,966 | 2.07–2.28 → 1.09 | 720 / 669 → 0 / 0 | 2,244–2,523 → 256 |
| 0 | 64 | 16,912 / 15,266 | 59,906 / 60,123 | 2.75–2.93 → 1.09 | 313 / 263 → 0 / 0 | 11,997–13,062 → 256 |
| 1,000 | 1 | 1,104 / 1,010 | 10,866 / 11,008 | 1.00 → 1.00 | 0 / 0 → 0 / 0 | 120,021 → 252 |
| 1,000 | 4 | 682 / 694 | 8,123 / 8,014 | 2.55–2.63 → 1.03–1.04 | 125 / 134 → 0 / 0 | ~311,000 → 242 |
| 1,000 | 16 | 522 / 517 | 8,224 / 7,979 | 3.84–3.85 → 1.03–1.04 | 403 / 385 → 0 / 0 | ~465,000 → 241 |
| 1,000 | 64 | 479 / 470 | 8,192 / 7,849 | 3.84 → 1.03–1.04 | 317 / 308 → 0 / 0 | ~475,000 → 242 |
| 10,000 | 1 | 81 / 78 | 1,079 / 1,075 | 1.00 → 1.00 | 0 / 0 → 0 / 0 | 1,218,018 → 250 |
| 10,000 | 4 | 50 / 51 | 493 / 497 | 3.01–3.11 → 1.05–1.06 | 52 / 60 → 0 / 0 | ~3.7 MB → 242 |
| 10,000 | 16 | 41 / 41 | 489 / 494 | 3.96–3.97 → 1.05 | 68 / 70 → 0 / 0 | ~4.8 MB → 240 |
| 10,000 | 64 | 40 / 39 | 489 / 495 | 3.93–3.96 → 1.05 | 46 / 56 → 0 / 0 | ~4.8 MB → 240 |

## Results: PostgreSQL state store

| In flight | Workers | Updates/s, baseline | Updates/s, candidate | Attempts per update, baseline → candidate | Exhausted, baseline → candidate | Bytes per update, baseline → candidate |
| ---: | ---: | --- | --- | --- | --- | --- |
| 0 | 1 | 389 / 400 | 255 / 240 | 1.00 → 1.00 | 0 / 0 → 0 / 0 | 369 → 246 |
| 0 | 4 | 220 / 226 | 293 / 286 | 3.45–3.47 → 1.16–1.17 | 145 / 142 → 0 / 0 | ~1,700 → 266 |
| 0 | 16 | 96 / 100 | 246 / 243 | 9.43–9.77 → 1.79–1.81 | 290 / 274 → 5 / 3 | ~11,500 → 420 |
| 0 | 64 | 39 / 38 | 170 / 166 | 24.85–25.12 → 3.64–3.65 | 446 / 444 → 16 / 22 | ~97,000 → 839 |
| 1,000 | 1 | 77 / 75 | 177 / 175 | 1.00 → 1.00 | 0 / 0 → 0 / 0 | 120,018 → 246 |
| 1,000 | 4 | 85 / 85 | 200 / 207 | 3.98–3.99 → 1.14–1.15 | 148 / 147 → 0 / 0 | ~478,000 → 263 |
| 1,000 | 16 | 43 / 38 | 179 / 180 | 11.40–11.74 → 1.76–1.82 | 204 / 171 → 2 / 2 | ~1.4 MB → 423 |
| 1,000 | 64 | 20 / 10 | 132 / 135 | 23.51–29.87 → 3.69–3.77 | 318 / 147 → 21 / 22 | ~3.3 MB → 852 |
| 10,000 | 1 | 15 / 12 | 53 / 52 | 1.00 → 1.00 | 0 / 0 → 0 / 0 | 1,218,016 → 246 |
| 10,000 | 4 | 12 / 11 | 64 / 61 | 3.91–3.95 → 1.15–1.17 | 20 / 20 → 0 / 0 | ~4.8 MB → 263 |
| 10,000 | 16 | 7 / 7 | 54 / 60 | 12.32–12.77 → 1.66–1.74 | 41 / 43 → 0 / 0 | ~15 MB → 385 |
| 10,000 | 64 | 3 / 3 | 54 / 53 | 29.50–30.15 → 3.97–3.99 | 105 / 105 → 24 / 19 | ~36 MB → 914 |

Raw JSON SHA-256:

| Report | SHA-256 |
| --- | --- |
| Volatile baseline, round 1 | `0032054c936dcfa352b77d3630664f672989337b2ac96e1c04334b38923866fa` |
| Volatile baseline, round 2 | `d61de4050d81130426eae1914792d60deba1b9c8e7243f1e8651c9a5e0db7f6e` |
| Volatile candidate, round 1 | `379291767f70c370264847bab82482699c1c3f509d69a1a75e6ff4c3929b555c` |
| Volatile candidate, round 2 | `4c86193c22bb6df83f81e4c29aac62a554c2d44dcc01456f1215fea95dfb7d49` |
| PostgreSQL baseline, round 1 | `afff3b2f2cde1383e611bff50ca4b32d2c21ecbced378555ff0e714f79b8c980` |
| PostgreSQL baseline, round 2 | `fc931fcb00f67352d2601e5ffbbc60850cd2282bcbb03c80e2554bd60dfdbf10` |
| PostgreSQL candidate, round 1 | `364d0f36f9699c94947e3da422c63316ee68305fe9138402a8e647bec26752ae` |
| PostgreSQL candidate, round 2 | `169f24bfc472a5cfb9e62149b5e3701f62eb7ece5dd27e5070a06910300ef71e` |

## Findings

- **PostgreSQL WP1 baseline.** The single-entry layout behaves on PostgreSQL as on the volatile
  store, with a higher conflict rate because each attempt is slower: 25 attempts per update at
  64 workers without in-flight executions and about 30 at 1,000 and 10,000. Throughput falls from
  about 395 updates per second with one worker to 3 at 10,000 in flight and 64 workers, and every
  concurrent cell exhausts retries.
- **The candidate removes the per-update dependence on in-flight executions.** Bytes per update
  stay at 240–256 on the volatile store at any in-flight count. On the volatile store,
  10,000-in-flight cells run about 12 times faster than the baseline with 64 workers, and 1,000
  in-flight cells about 17 times faster.
- **Throughput on PostgreSQL still falls with in-flight executions**, from about 248 updates per
  second empty to 53 at 10,000, although each update writes the same bytes. The candidate encodes
  no in-flight set, so the remaining cost comes from the PostgreSQL state store with 10,000 marker
  keys in one scope. That cost is not yet isolated; it belongs with
  [PERF-18](../../RFC/RFC-PERF-18-postgresql-durable-commit-shape.md).
- **Remaining PostgreSQL conflicts are shard collisions.** With 16 shards, 16 and 64 workers often
  update one shard at once. Attempts per update rise to about 1.8 and 3.7, and a few calls per
  64-worker cell still exhaust their retries. On the volatile store, each attempt is short enough
  that collisions stay at 1.03–1.09 attempts.
- **An empty organization's single uncontended update is slower.** Each update now reads the config,
  admission, shard, and marker keys and writes the marker and its shard. On the volatile store that
  costs about 10 µs against 3.4 µs; on PostgreSQL, about 4.1 ms against 2.5 ms. The cost is below
  the baseline as soon as two workers contend or a few hundred executions are in flight.

## Limits

- No quota was configured. Organizations with a concurrent-execution, starts-per-minute, or
  concurrent-activation quota serialize admissions on the admission key and were not measured.
- PostgreSQL ran in a local container over loopback, so a round trip costs less than to a remote
  database. Conflict rates on a remote database would be higher for both layouts.
- Each cell's first update migrates the seeded record; the migration of 10,000 executions is
  outside the timed window and was not measured on its own.
- The microbenchmark isolates the store. Its rates are upper bounds, not Host capacity.

# Measurement: PERF-22 `apply_touched` on the volatile and PostgreSQL state stores

- Baseline binary: built from `5416375d` (PERF-22 WP1 record), clean worktree.
- Volatile candidate: built from the tree committed as `7608996f` (WP2 and WP3).
- PostgreSQL candidate: built from `ac171334` (WP2 to WP4), clean tree.
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release,
  features `postgres-state`, system allocator.
- Host: Apple M5 Pro, macOS, native benchmark process; PostgreSQL 16 (`postgres:16`) in a local
  Docker container limited to 4 CPUs over loopback without TLS.
- Workload revision `perf20-tenant-record-v2`, Tokio multi-thread runtime with 4 worker threads.
- Phase: after (compared with the [WP1 baseline](2026-12-15-perf-22-wp1-state-mutation-baseline.md)
  protocol).
- Command: `FLEKTOR_BENCH_SECONDS=5 FLEKTOR_BENCH_OUTPUT=<file> <binary>`, with
  `FLEKTOR_BENCH_STATE=postgres FLEKTOR_BENCH_POSTGRES_URL=<dsn>` for PostgreSQL.

Baseline and candidate ran interleaved, two rounds each (baseline 1, candidate 1, baseline 2,
candidate 2) for each store, with 5-second cells (a shorter campaign than the PERF-20 records).
The tenant flow-control callers use `apply_touched` in the candidate; the baseline calls `apply`.

## Results: updates per second (mean of two rounds)

Volatile store:

| In flight | Workers | Baseline | Candidate | Ratio | Round spread (baseline / candidate) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 80 120 | 156 606 | 2.0× | 25% / 18% |
| 0 | 4 | 48 906 | 81 150 | 1.7× | 7% / 11% |
| 0 | 16 | 48 385 | 79 060 | 1.6× | 11% / 1% |
| 0 | 64 | 49 860 | 84 401 | 1.7× | 28% / 9% |
| 1 000 | 1 | 7 657 | 121 349 | 15.8× | 31% / 2% |
| 1 000 | 4 | 5 708 | 73 960 | 13.0× | 38% / 8% |
| 1 000 | 16 | 5 641 | 70 226 | 12.4× | 41% / 8% |
| 1 000 | 64 | 6 171 | 73 328 | 11.9× | 9% / 6% |
| 10 000 | 1 | 366 | 121 149 | 330.8× | 39% / 7% |
| 10 000 | 4 | 355 | 71 481 | 201.5× | 31% / 3% |
| 10 000 | 16 | 352 | 68 852 | 195.7× | 26% / 3% |
| 10 000 | 64 | 377 | 73 177 | 194.2× | 4% / 2% |

PostgreSQL:

| In flight | Workers | Baseline | Candidate | Ratio | Round spread (baseline / candidate) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 411 | 375 | 0.9× | 17% / 32% |
| 0 | 4 | 466 | 483 | 1.0× | 18% / 28% |
| 0 | 16 | 400 | 407 | 1.0× | 23% / 27% |
| 0 | 64 | 308 | 300 | 1.0× | 16% / 25% |
| 1 000 | 1 | 257 | 338 | 1.3× | 2% / 39% |
| 1 000 | 4 | 323 | 424 | 1.3× | 9% / 44% |
| 1 000 | 16 | 270 | 369 | 1.4× | 16% / 42% |
| 1 000 | 64 | 257 | 269 | 1.0× | 6% / 37% |
| 10 000 | 1 | 67 | 231 | 3.5× | 18% / 64% |
| 10 000 | 4 | 66 | 344 | 5.2× | 14% / 45% |
| 10 000 | 16 | 62 | 354 | 5.7× | 21% / 14% |
| 10 000 | 64 | 56 | 289 | 5.1× | 29% / 24% |

Encoded bytes per update are unchanged (about 250), conflicts per update and exhausted retries stay
at the baseline levels at each worker count (PostgreSQL at 64 workers: about 2.4 conflicts per
update and 12 to 38 exhausted retries per two rounds in both builds).

## Acceptance (RFC-PERF-22 validation)

- **Volatile within 2× of the 0-in-flight rate at 10 000 in flight: met.** The candidate runs
  121 149 updates per second at 10 000 in flight against 156 606 at 0 with one worker (1.3×), and
  71 481 against 81 150 with four workers (1.1×). The baseline fell 219 times (80 120 to 366).
- **PostgreSQL slope reduced by at least half: met.** From 0 to 10 000 in flight the baseline loses
  84% of its rate with one worker (411 to 67), 86% with four, 85% with sixteen and 82% with 64. The
  candidate loses 38%, 29%, 13% and 4%.

## Reading

- **The cost of an update no longer follows the in-flight count on the volatile store.** The scope
  clone and the maximum-revision scan are gone from `apply_touched`; a per-scope count of entries by
  revision gives the scope revision in logarithmic time, and the cleared and written sets come from
  the mutation's own batch.
- **PostgreSQL still loses some rate with the in-flight set (375 to 231 with one worker).** What is
  left is not the full-scope `SELECT`, which the candidate no longer issues; the larger tables make
  the point reads and index updates slower, and the 10 000-row seeding leaves dead tuples behind. This
  record does not separate those causes.
- **At 64 workers the PostgreSQL rate is flat in the in-flight count (about 300) and conflicts stay at
  2.4 per update.** The limit there is the shard collisions recorded by PERF-20 and the single scope
  row lock, not the scope size. The RFC asks to propose per-key locking as a separate package if the
  lock remains the limit; this record does not measure the lock apart from the collisions, so no
  such package is proposed here.
- **The PostgreSQL candidate rounds differ by up to 64%** (10 000 in flight, one worker: 122 and 341
  updates per second), more than the baseline rounds. The direction is the same in both rounds in
  every 10 000 cell, and the candidate exceeds the baseline's best round there (73) by 1.7× at the
  lowest, but a finer claim needs longer cells.

## Test evidence

- `volatile_touched_mutations_agree_with_the_full_commit`: 1 000 generated mutation sequences compare
  `apply` and `apply_touched` on two volatile stores, including the revision against a full
  recomputation of the maximum entry revision.
- `volatile_touched_revision_matches_the_entries_under_concurrent_writers`: eight threads write one
  scope and the final revision equals the maximum entry revision.
- The shared state conformance suite gained an `apply_touched` section (same history on two scopes,
  one through `apply` and one through `apply_touched`, plus an atomic failure). It passes for the
  generic conformance store and for PostgreSQL 16 through testcontainers
  (`postgres_state_store_passes_shared_state_conformance`, run with `FLEKTOR_TEST_SERVICES=1`).
- Not added: the RFC's Loom model of the volatile revision bookkeeping. `VolatileStateStore` guards
  the entries and their revision counts with one `std::sync::Mutex` that does not use the Loom
  synchronization shim, and the concurrent test above covers the bookkeeping instead.

## Limits

- Native macOS with Docker for PostgreSQL; the PERF-20 records used 10-second cells.
- Both stores use the tenant flow-control marker workload only; entity, ETL, and CDC callers still
  use `apply` and are unchanged.
- The remote adapter was not changed (see the RFC, WP5).

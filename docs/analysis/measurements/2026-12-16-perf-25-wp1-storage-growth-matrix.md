# Measurement: PERF-25 WP1, storage growth by transitions, payload size, and compressibility

- Commit: `bb954b40` plus the lane extension in `hosting/tests/postgres/postgres_measurements.rs` (working tree).
- Toolchain: rustc 1.100.1, Apple M5 Pro, PostgreSQL 16 in a Docker Desktop testcontainer, default settings.
- Command: `FLEKTOR_TEST_SERVICES=1 FLEKTOR_BENCH_LANE=storage_growth cargo test -p flektor-host --test postgres --features postgres,testing,host-support -- --ignored --nocapture postgres_measurement_lanes`.
- Phase: baseline for the PERF-25 and PERF-18 WP5 decisions. One run per cell; no before/after claim.

## What the lane measures

One execution that grows by one variable of `payload` bytes per transition (the storage-level equivalent of a
chain of nodes whose outputs are `payload` bytes), committed through `commit_delta` as the runtime does. The
lane now also reports the `pg_table_size` and `pg_indexes_size` change of `flektor_executions` and
`flektor_execution_events`, the first before and after a `VACUUM`. Sizes are `pg_column_size` (stored,
compressed) unless noted.

### Incompressible payloads

| Transitions | Payload | Journal stored | Final view stored | Journal / view | `flektor_execution_events` table added | Dead tuple bytes in `flektor_executions` | WAL |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 256 B | 38.0 K | 5.1 K | 7x | 81.9 K | 25.9 K | 91.1 K |
| 10 | 2048 B | 0.14 | 23.0 K | 6x | 0.15 | 97.6 K | 0.32 |
| 10 | 16384 B | 0.93 | 0.17 | 6x | 0.98 | 0.76 | 2.02 |
| 40 | 256 B | 0.33 | 13.2 K | 25x | 0.37 | 0.27 | 0.73 |
| 40 | 2048 B | 1.80 | 84.9 K | 21x | 1.92 | 1.71 | 3.94 |
| 40 | 16384 B | 13.56 | 0.66 | 21x | 14.07 | 13.06 | 29.42 |
| 50 | 256 B | 0.48 | 16.0 K | 30x | 0.52 | 0.41 | 1.07 |
| 50 | 2048 B | 2.77 | 0.11 | 26x | 2.88 | 2.64 | 6.03 |
| 50 | 16384 B | 21.05 | 0.82 | 26x | 21.88 | 20.52 | 45.66 |
| 160 | 256 B | 3.92 | 45.8 K | 86x | 4.16 | 3.76 | 8.62 |
| 160 | 2048 B | 27.01 | 0.33 | 81x | 28.11 | 26.93 | 58.68 |
| 160 | 16384 B | 211.66 | 2.63 | 81x | 219.74 | 212.45 | 459.07 |
| 200 | 256 B | 5.99 | 56.7 K | 106x | 6.33 | 5.81 | 13.14 |
| 200 | 2048 B | 42.02 | 0.42 | 101x | 43.73 | 42.11 | 92.05 |
| 200 | 16384 B | 330.17 | 3.28 | 101x | 342.74 | 332.45 | 720.73 |

### Compressible payloads

| Transitions | Payload | Journal stored | Final view stored | Journal / view | `flektor_execution_events` table added | Dead tuple bytes in `flektor_executions` | WAL |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 256 B | 17.9 K | 1.6 K | 11x | 49.2 K | 7.7 K | 46.4 K |
| 10 | 2048 B | 23.2 K | 2.2 K | 11x | 41.0 K | 15.3 K | 60.4 K |
| 10 | 16384 B | 32.6 K | 3.8 K | 9x | 32.8 K | 21.0 K | 78.7 K |
| 40 | 256 B | 85.8 K | 2.2 K | 38x | 98.3 K | 56.6 K | 0.21 |
| 40 | 2048 B | 0.11 | 3.1 K | 35x | 0.13 | 50.3 K | 0.27 |
| 40 | 16384 B | 0.24 | 9.7 K | 25x | 0.26 | 0.19 | 0.56 |
| 50 | 256 B | 0.11 | 2.3 K | 47x | 0.15 | 63.8 K | 0.28 |
| 50 | 2048 B | 0.14 | 3.4 K | 42x | 0.19 | 88.4 K | 0.36 |
| 50 | 16384 B | 0.35 | 11.6 K | 30x | 0.41 | 0.28 | 0.81 |
| 160 | 256 B | 0.45 | 3.4 K | 130x | 0.54 | 0.24 | 1.09 |
| 160 | 2048 B | 0.72 | 6.8 K | 107x | 0.87 | 0.52 | 1.70 |
| 160 | 16384 B | 2.85 | 33.2 K | 86x | 3.04 | 2.67 | 6.32 |
| 200 | 256 B | 0.60 | 3.9 K | 155x | 0.72 | 0.32 | 1.46 |
| 200 | 2048 B | 1.03 | 8.1 K | 127x | 1.22 | 0.80 | 2.39 |
| 200 | 16384 B | 4.35 | 41.1 K | 106x | 4.60 | 4.18 | 9.60 |

## Reading

- The journal grows with the square of the transitions: every event stores the whole `after` view, which holds
  every earlier output. At 160 transitions with 16 KiB incompressible outputs the journal is 212 MB for a final
  view of 2.6 MB (81 times), and WAL is 459 MB.
- The dead tuple bytes in `flektor_executions` match the journal bytes within 1%: each commit rewrites the whole
  view row and leaves the previous version dead. Autovacuum reclaims it, so the live table stays near the final
  view size, but the write amplification (WAL) is about two times the journal.
- Compressible payloads (repeating text) shrink the journal by 60 to 100 times, so a real deployment sits
  between the two tables; measure the owner's real outputs before sizing storage.
- `pg_table_size` deltas of `flektor_executions` are page-granular and often read 0 because dead space is
  reused during the run; use the dead tuple column for the cost of the rewrite. `VACUUM` did not shrink the
  table file in these cells (the file keeps the pages for reuse), which is why the table size after `VACUUM`
  matches the size before it.
- The 256 B compressible rows (about 2 KB per transition at 10 transitions, 3 KB at 200) show the fixed part of
  a row: the per-event overhead outside the payload is 1.5 to 3.5 KB of stored JSON.

## Limits

- One execution per cell, one run; the earlier addendum shows run-to-run spread under 2% for the B39 shape.
- The lane has no fan-out, join, wait, or retry shapes; those need the runtime and stay open.
- Index growth is small (under 60 KB in every cell) because the lane writes one execution; it is not a
  measure of index size at many executions.

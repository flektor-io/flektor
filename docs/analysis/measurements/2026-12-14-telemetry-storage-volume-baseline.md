# Measurement: telemetry and storage volume baseline (`outbox_purge`, `storage_growth`)

**Status:** Standalone evidence for the [telemetry and storage volume review](../telemetry-and-storage-volume.md),
[DUR-04](../../RFC/RFC-DUR-04-execution-outbox-lifecycle.md), and
[PERF-25](../../RFC/RFC-PERF-25-durable-storage-footprint.md). One run per lane on a dirty tree; not a
before/after comparison. A rerun on a clean commit is pending.

- Commit: `7d37d12baf0d69ba43765d47139f5bb377af3466` (dirty: true — the two lanes below were uncommitted,
  and other uncommitted work was in progress in the same checkout; the `outbox_purge` result shows the
  execution outbox writer was still the baseline one)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, target `aarch64-apple-darwin`, profile release
- Machine: Apple M5 Pro, 18 cores, 48 GiB RAM, macOS 27.0.1, Docker Desktop 29.3.1
- Database: the harness's default `testcontainers-modules` 0.15 PostgreSQL image (recorded as
  PostgreSQL 11.22 by the [PERF-18 WP1 record](2026-12-06-perf-18-wp1-commit-shape.md); not rechecked
  here), started with `pg_stat_statements`; the `storage_growth` lane also creates `pgstattuple`
- Features: `postgres`
- Harness: `outbox_purge` and `storage_growth` lanes in
  [`hosting/tests/postgres/postgres_measurements.rs`](../../../hosting/tests/postgres/postgres_measurements.rs)

## Commands

```sh
cd hosting
FLEKTOR_TEST_SERVICES=1 FLEKTOR_BENCH_LANE=outbox_purge \
  cargo test --release --features postgres --test postgres \
  postgres_measurement_lanes_emit_baseline_json -- --ignored --nocapture
FLEKTOR_TEST_SERVICES=1 FLEKTOR_BENCH_LANE=storage_growth \
  cargo test --release --features postgres --test postgres \
  postgres_measurement_lanes_emit_baseline_json -- --ignored --nocapture
```

Each lane prints one JSON record per case with the git, toolchain, and platform fields of the other
lanes, and an `observed` object.

## `outbox_purge`

The lane starts an execution with `size` jobs, commits one transition with one more job, leases every
job through `PostgresJobOutbox::lease_pending` and acknowledges it with `acknowledge_leased` (the
relay's own path, which deletes the internal row), commits a terminal transition, and calls
`purge_execution(PurgeScope::Everything)`.

| Start jobs | Jobs leased and acknowledged | Internal job outbox rows after acknowledgement | Execution outbox rows written | Purge `retained` | Journal events removed | Execution rows after purge | Undelivered execution outbox rows after purge |
| ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| 1 | 2 | 0 | 2 | `publish_event_jobs` | 0 | 1 | 2 |
| 4 | 5 | 0 | 5 | `publish_event_jobs` | 0 | 1 | 5 |

Every job was delivered and acknowledged, yet purge kept the execution because of the execution outbox
copies. Archive was not exercised; its `check_obligations` reads the same rows (source reading only).

## `storage_growth`

The lane starts an execution and commits `size` transitions; each adds one variable holding
`payloadBytes` of either a repeated text unit (`compressible`) or chained SHA-256 hexadecimal
(`incompressible`). It runs `VACUUM flektor_executions` first and reads `pgstattuple` for the table and
its TOAST table before and after; WAL is the `pg_wal_lsn_diff` across the commits. The view is
synthetic: no nodes, timeline entries, or definition growth.

| Transitions | Payload | Kind | Final view text | Final view stored | Journal text | Journal stored | Journal / view (stored) | Dead tuple bytes added to `flektor_executions` | WAL |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 50 | 256 B | compressible | 15,752 | 2,334 | 471,075 | 110,520 | 47.4 | 95,561 | 273,232 |
| 50 | 256 B | incompressible | 15,756 | 15,954 | 471,383 | 477,241 | 29.9 | 376,401 | 1,063,768 |
| 50 | 2 KiB | compressible | 105,354 | 3,394 | 2,756,029 | 143,022 | 42.1 | 75,781 | 360,336 |
| 50 | 2 KiB | incompressible | 105,358 | 105,558 | 2,756,337 | 2,767,988 | 26.2 | 2,659,387 | 6,032,632 |
| 200 | 256 B | compressible | 56,505 | 3,877 | 5,948,159 | 600,077 | 154.8 | 364,271 | 1,449,560 |
| 200 | 256 B | incompressible | 56,509 | 56,710 | 5,949,367 | 5,992,795 | 105.7 | 5,673,770 | 13,137,056 |
| 200 | 2 KiB | compressible | 414,907 | 8,066 | 41,967,963 | 1,028,118 | 127.5 | 750,219 | 2,384,264 |
| 200 | 2 KiB | incompressible | 414,911 | 415,110 | 41,969,171 | 42,017,603 | 101.2 | 42,061,056 | 91,248,280 |

All sizes are bytes. "Text" is `octet_length(json::TEXT)`; "stored" is `pg_column_size`, after TOAST
compression.

## Reading

- The journal-to-view ratio grows with the transition count in every case: about 26–47 at 50
  transitions and 101–155 at 200. For incompressible content it follows `(T + 1)/2`; compressible
  content compresses the final view more than the early, smaller views, so the ratio is higher.
- Compression changes absolute bytes by up to 40 times: 200 transitions of 2 KiB stored 1.0 MB of
  journal when compressible and 42.0 MB when not. Production payloads lie between; their
  compressibility must be measured, not assumed.
- Rewriting `view_json` on every transition left dead tuple bytes in `flektor_executions` about equal
  to the stored journal for incompressible content (42.06 MB against 42.02 MB at 200 × 2 KiB). Vacuum
  makes that space reusable; the write and its WAL still happen. WAL for that case was 91.2 MB, about
  2.2 times the stored journal.

## Limits

- One run per case, dirty tree, local Docker on macOS, an old default PostgreSQL image.
- Autovacuum may run during a lane and lower the dead-tuple figure; the incompressible cases do not
  show it.
- Synthetic views via `PostgresStorage` directly; no Host, no workflow, no visibility, no workers.
  Bytes per real workflow are PERF-25 WP1.

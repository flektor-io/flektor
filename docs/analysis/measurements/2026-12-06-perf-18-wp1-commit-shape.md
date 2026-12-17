# Measurement: PERF-18 WP1 statements and bytes per durable PostgreSQL transition

**Status:** Baseline for the commit part of WP1. A plain durable commit issues 10 statements,
including `BEGIN` and `COMMIT`; engine fencing adds 1 and one visibility attribute adds 6. The
statement counts are exact and stable between 32 and 128 commits. The claim-renewal count per
activation from a durable Host run of a 40-node workflow, which WP1 also asks for, is not measured
here. The wall times below include the container network path and make no throughput claim.

## Source and environment

- Source commit: `577228d140d7fdab1e62b991cceff435bf164bc0` (`dirty: true`: the harness lane below
  and unrelated changes under PERF-12 and PERF-19; none touches the PostgreSQL storage code)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, native `aarch64-apple-darwin`
- Database: PostgreSQL 11.22 from the harness's default `testcontainers-modules` image, started in
  Docker Desktop with `shared_preload_libraries=pg_stat_statements` and `pg_stat_statements.track=all`;
  the test process reaches it through a forwarded loopback port
- Harness: new `commit_shape` lane in `infrastructure/storage/postgres/tests/postgres_measurements.rs`,
  which commits 32 and 128 transitions with a fixed delta (one revision bump and one timeline entry)
  to one execution per variant, each variant in its own product scope so that enabling visibility in
  one scope does not change another

## Command

```sh
cd infrastructure/storage/postgres
FLEKTOR_TEST_SERVICES=1 FLEKTOR_BENCH_LANE=commit_shape \
  cargo test --release --locked --test postgres_measurements -- --ignored --nocapture
```

Per variant, the lane resets `pg_stat_statements`, records `pg_current_wal_lsn`, commits, and then
reads calls and time per query text, the WAL byte difference, `pg_column_size(view_json)`, and the
stored event bytes. The `fenced` variants take a node claim first (the execution carries a pending
invocation so that the claim is eligible) and pass its fencing token and owner to each delta.

## Results

| Variant | Commits | Statements per transition | WAL bytes per transition | Stored view bytes at the end | Event bytes per transition | Wall ms per commit |
|---|---:|---:|---:|---:|---:|---:|
| plain | 32 | 10 | 6,006 | 2,288 | 2,073 | 2.47 |
| fenced | 32 | 11 | 6,169 | 2,325 | 2,122 | 2.57 |
| visibility attribute | 32 | 16 | 7,523 | 2,343 | 2,133 | 3.04 |
| fenced and visibility | 32 | 17 | 8,218 | 2,379 | 2,167 | 3.16 |
| plain | 128 | 10 | 7,569 | 3,182 | 2,651 | 2.74 |
| fenced | 128 | 11 | 7,630 | 3,214 | 2,685 | 2.85 |
| visibility attribute | 128 | 16 | 9,358 | 3,239 | 2,706 | 4.42 |
| fenced and visibility | 128 | 17 | 9,619 | 3,291 | 2,758 | 3.99 |

Statements of a plain commit, per transition: `SELECT event_json ... transition_id` twice (the
duplicate check before and after the row lock), `BEGIN`, `COMMIT`, the event `INSERT`, the foreign-key
check on the execution row, the next-sequence `SELECT`, the `SELECT view_json, definition_json ... FOR
UPDATE`, the execution `UPDATE`, and an `UPDATE flektor_visibility_scopes` (zero rows when the scope
does not enable visibility). Engine fencing adds a `SELECT` on `flektor_node_claims`. Enabling
visibility with one attribute adds the index-update `INSERT`, three foreign-key checks, the attribute
schema `SELECT`, the previous-attributes `SELECT`, and the index `WITH current_values ...` statement
(0.43 ms of database time in the first run, the largest single query).

Database time per transition is small against wall time: the heaviest plain statements are the
`SELECT ... FOR UPDATE` (0.11 ms), the event `INSERT` (0.11 ms) and the execution `UPDATE` (0.11 ms),
about 0.35 ms in all against 2.5 to 2.7 ms of wall time per commit, so most of the time is
round trips and client work, which 10 statements each pay.

The 32- and 128-commit runs of each variant agree on statement counts exactly (10, 11, 16, 17). The size of the
stored view and the WAL per transition grow with the timeline, as expected: the view JSON includes
all timeline entries and was 2,288 bytes after 32 commits and 3,182 after 128.

## Reading

- The statement shape is fixed: 10 for the plain path, regardless of history length, so WP2's single
  removable statement is 1 of 10 (10%) on the plain path and 1 of 17 on the fenced path with visibility.
- Database time is about 14% of the wall time per commit here, so a removed statement saves a round
  trip (a fraction of the 2.5 ms), not database work. The gain depends on network latency to the
  database and is larger over a real network than over this loopback path.
- Event bytes (about 2.1 KB per transition for a one-entry delta) and WAL bytes (about 6.0 KB per
  transition) are dominated by fixed per-row overhead and the full-view update; WP3 and WP5 would
  need larger or deeper histories to show a change, and no such workload was measured.

## Limits

- PostgreSQL 11.22 is old and is the harness default; newer versions differ in WAL and
  `pg_stat_statements` details. The statement counts come from the application's SQL and do not
  depend on the server version.
- The Docker loopback path is not a deployment network. One run per variant and size.
- The durable Host run of a 40-node workflow (claim renewals per activation) is not done.
- `pg_stat_statements.track=all` also counts statements issued by foreign-key triggers; they are
  reported separately above and are part of the 10, 11, 16, and 17.

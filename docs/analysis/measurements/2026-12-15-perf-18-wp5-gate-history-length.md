# Measurement: PERF-18 WP5 gate, commit cost against history length

- Commit: `8603ef94b` (dirty: false), which extends the `commit_shape` lane to 512 and 2 048 commits.
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release.
- Database: PostgreSQL 11.22 from the harness's default `testcontainers-modules` image (local image,
  no download) with `pg_stat_statements`, in Docker Desktop, reached over a forwarded loopback port.
- Harness: `commit_shape` lane of `hosting/tests/postgres/postgres_measurements.rs`, two rounds,
  four variants per size (plain, fenced, visibility, fenced and visibility); the earlier
  [WP1 record](2026-12-06-perf-18-wp1-commit-shape.md) measured 32 and 128 commits.
- Phase: gate check for WP5 (no code under test changed).

```sh
FLEKTOR_TEST_SERVICES=1 FLEKTOR_BENCH_LANE=commit_shape \
  cargo test --release --locked -p flektor-host --features postgres --test postgres \
  postgres_measurement_lanes_emit_baseline_json -- --ignored --nocapture
```

## Results (plain variant, mean of two rounds)

| History (commits) | Statements | Event bytes per transition | WAL bytes per transition | Stored view bytes | Wall ms per commit | Database ms per commit |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 10 | 2 079 | 6 018 | 2 299 | 3.19 | 0.35 |
| 128 | 10 | 2 655 | 7 576 | 3 196 | 3.38 | 0.48 |
| 512 | 10 | 4 524 | 11 600 | 6 919 | 5.67 | 1.06 |
| 2 048 | 10 | 12 302 | 28 475 | 22 684 | 14.38 | 3.02 |

The statement count does not change with history, and the fenced and visibility variants follow the
same shape (event bytes 12 297 to 12 564 and wall 14.8 to 17.0 ms at 2 048 commits). Round spread of
wall time is up to 40% at 32 and 128 commits and under 10% at 512 and 2 048.

Database time by statement at 2 048 commits (plain, ms per commit): the `SELECT view_json,
definition_json ... FOR UPDATE` costs 1.11, the execution `UPDATE` 0.87, the event `INSERT` 0.83, the
next-sequence `SELECT` 0.18. At 32 commits they cost 0.08, 0.13, 0.12 and 0.01.

## Reading against the gate

- **Cost grows with history.** Event bytes per transition grow 5.9 times, WAL 4.7 times, the stored
  view 9.9 times, and wall time per commit 4.5 times between 32 and 2 048 commits. The growth is close
  to linear in history (about 5 event bytes and 11 WAL bytes more per earlier transition).
- **The event is not what dominates.** The event `INSERT`, the only statement WP5 would shrink, costs
  0.83 ms of 14.38 ms (5.8%) at 2 048 commits and 0.12 of 3.19 (3.8%) at 32. Removing it entirely
  would speed a commit up by less than 6%. The two statements that read and update the execution view
  cost 1.98 ms (14%), and the share of wall time outside the database grows from 2.84 ms to 11.36 ms,
  which is client work on the growing view.
- **The gate is not met.** WP5 requires event bytes or WAL to dominate commit time at the history
  lengths of a supported workload, and an owner decision under feature 24. At 40 to 160 nodes a
  history is about 100 to 400 transitions, where event bytes are 2.7 to 4 KB and a commit costs 3.4
  to 5.7 ms. A 1 000-node workflow reaches about 2 000 transitions, where commits cost 14 ms, but
  the event schema is not the cause.

## Observation outside WP5

The growing cost sits in the execution view (22 684 bytes stored at 2 048 commits) and in the client
work around it, not in the event stream. A bound on the stored timeline or an incremental view update
would address it; neither is in PERF-18's scope, so this record only names the evidence.

## Limits

- PostgreSQL 11.22 and a loopback path; a real network adds round-trip time per statement but does
  not change the byte growth.
- One execution per variant with a fixed one-entry delta per transition; real transitions carry
  larger payloads.

# Measurement: PERF-22 WP1 state-store mutation baseline (`tenant_flow_control_benchmark`)

- Commit: `f3eb3030ac605159b98d1d7b700c3e7e07acce18` (dirty: false), the binary was built from this
  clean tree.
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), target `aarch64-apple-darwin`, profile release,
  features `postgres-state`, system allocator.
- Host: Apple M5 Pro, macOS, native benchmark process; PostgreSQL 16 (`postgres:16`) in a local
  Docker container limited to 4 CPUs (`--cpus 4`), reached over loopback without TLS, default
  durability (`fsync=on`).
- Workload revision `perf20-tenant-record-v2`, Tokio multi-thread runtime with 4 worker threads.
- Phase: baseline for PERF-22 (before any change).
- Command: `FLEKTOR_BENCH_SECONDS=5 FLEKTOR_BENCH_OUTPUT=<file> tenant_flow_control_benchmark`, and
  the same with `FLEKTOR_BENCH_STATE=postgres FLEKTOR_BENCH_POSTGRES_URL=<dsn>`. Rounds ran in the
  order volatile 1, PostgreSQL 1, volatile 2, PostgreSQL 2.

Each cell is 5 s (the PERF-20 records use 10 s; this campaign is shorter on purpose, so the spread
below is the figure to read before comparing against it). The workload is the PERF-20 loop: each
worker admits an execution and releases it for one organization, with K executions already in
flight.

## Results: updates per second (mean of two rounds)

| In flight | Workers | Volatile | PostgreSQL |
| ---: | ---: | ---: | ---: |
| 0 | 1 | 94 216 | 475 |
| 0 | 4 | 57 051 | 599 |
| 0 | 16 | 60 300 | 506 |
| 0 | 64 | 60 612 | 374 |
| 1 000 | 1 | 10 503 | 298 |
| 1 000 | 4 | 6 955 | 383 |
| 1 000 | 16 | 6 981 | 309 |
| 1 000 | 64 | 6 722 | 245 |
| 10 000 | 1 | 827 | 65 |
| 10 000 | 4 | 476 | 68 |
| 10 000 | 16 | 466 | 60 |
| 10 000 | 64 | 487 | 68 |

Round spread: volatile cells differ by at most 10% between rounds (the 10 000 cells by up to 20% at
one worker, where a single update takes 1.2 ms); PostgreSQL cells differ by up to 40% (10 000 in flight, 4
workers; most others under 20%). Exhausted retries occur only on PostgreSQL at 16 and 64 workers (up to 24 per cell), the
shard collisions already recorded by PERF-20.

## Reading

- **The cost per update follows the in-flight count on both stores.** With one worker the volatile
  store falls from 94 216 to 10 503 and then to 827 updates per second as the in-flight set goes
  from 0 to 1 000 to 10 000, which is 114 times slower at 10 000. PostgreSQL falls from 475 to 298
  to 65. Each update writes about 250 bytes, so the work lost is the full-scope read that builds the
  returned `StateCommit`, not the write.
- **Adding workers does not recover it.** At 10 000 in flight, 4, 16 and 64 workers all stay at
  about 470 to 490 updates per second on the volatile store, below the one-worker rate, because the
  scope clone runs under the store-wide mutex.
- **The acceptance figures for PERF-22** are therefore: volatile at 10 000 in flight within 2× of
  the 0-in-flight rate of the same worker count (today 94 216 against 827 at one worker, 57 051
  against 476 at four), and a PostgreSQL slope between 0 and 10 000 in flight at least halved (today
  475 to 65, a drop of 86%).

## Consumer inventory (source, same commit)

`StateStorePort::apply` implementations:

| Implementation | Where | How it builds the returned scope |
| --- | --- | --- |
| Volatile | `engine/runtime/src/local/volatile/state.rs` `apply_mutation` | clones the scope map and takes the maximum entry revision |
| PostgreSQL | `hosting/src/storage_postgres_implementation/state.rs` `apply` | `entries_on` selects and decodes every row of the scope; the revision is the scope counter |
| Remote adapter | `engine/runtime/src/adapters/remote/state.rs` | applies, then reloads the scope with eager hydration |
| Test and fixture stores | `adapters/test_support.rs`, `flow_control.rs` test store, SDK `testing_adapters.rs`, the external adapter consumer, conformance, Host data-plane backends (ETL, CDC), the PERF-20 counting decorator | construct a `StateCommit` from their own maps |

Callers of `apply` in production code, none of which reads the result:

| Caller | Use of the result |
| --- | --- |
| `adapters/flow_control.rs` (four sites), `adapters/flow_control/tenant.rs` (three sites) | `Ok(_)`, only conflict handling |
| `adapters/tenant_operator_authorization.rs`, `adapters/tenant_egress_policy.rs` | `Ok(_)`, then refresh a cache from the written candidate |
| `local/node_execution.rs` (STATE node writes) | keeps only the error |
| `adapters/remote.rs` | discards it |

Readers of `StateCommit::entries`: the conformance suite and the playground scenario
`level_03_control_flow` assert on the returned scope, and the PERF-20 decorator forwards it. They
stay on `apply`.

Revision semantics differ by store and must not change: the volatile `revision` is the maximum entry
revision of the scope and can fall after a `Clear`, while the PostgreSQL `revision` is the scope
counter, which only grows.

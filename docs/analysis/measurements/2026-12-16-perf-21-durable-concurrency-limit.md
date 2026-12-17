# Measurement: why the durable B39 lane does not scale with concurrency

- Commit: `a1e4e600` plus the uncommitted `FLEKTOR_BENCH_FLOW_STATE` control switch (`dirty: true`).
- Toolchain: rustc 1.100.1, release profile, native run on an Apple M5 Pro (18 cores); PostgreSQL 16 in a
  Docker Desktop container on `127.0.0.1`, default settings, schema recreated before every run.
- Features: `decision-workflow,campaign-metrics,postgres-state`.
- Workload: B39 `decision_load`, 40 nodes, N clients each at 1 start/s offered, 3 s warm-up, 20 s window.
- Question: the first durable ramp ([record](2026-12-16-perf-21-durable-b39.md)) found no sustainable
  rate at 5/s, although one execution completes in about 1 s.

## Result

Two independent costs set the ceiling. Neither is the worker concurrency, the connection pool, PostgreSQL
CPU, or the host CPU.

| Flow-control state | Response size | Clients | Executions/s | p50 ms | Host CPU s |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 50 KiB | 1 / 2 / 4 / 8 / 16 | 0.49 / 0.71 / 0.58 / 0.75 / 0.71 | 1,363 / 2,309 / 5,424 / 9,629 / 20,500 | - |
| in memory | 50 KiB | 1 / 4 / 8 / 16 | 0.35 / 1.63 / 1.42 / 1.09 | 1,094 / 2,252 / 5,403 / 14,428 | - |
| PostgreSQL | 10 KiB | 1 / 4 / 16 | 0.70 / 1.22 / 1.08 | 982 / 3,098 / 12,489 | 6.1 / 11.3 / 15.4 |
| in memory | 10 KiB | 1 / 4 / 16 | 1.00 / 3.11 / 2.29 | 648 / 1,010 / 6,813 | 5.9 / 15.3 / 22.0 |

The default response size of the lane is 50 KiB, so every native run of the previous record's family used
the 50 KiB row. "In memory" means `FLEKTOR_BENCH_FLOW_STATE=memory`: only the tenant flow-control state
moves to a volatile state store; execution, queue, timer, scheduler, and membership stay on PostgreSQL.
Worker concurrency 16 and 64 against the default changed nothing (0.68 to 0.80 executions/s with
PostgreSQL flow state, 1.46 to 1.70 in memory), so the worker is not the limit.

## Cause 1: every node takes the one tenant-state row lock twice

With statement logging on (8 clients, 15 s, 50 KiB), the tenant quota scope
`{"scope":"namespace","environment":"__tenant_quotas","name":"flektor.flow_control"}` has one row in
`flektor_state_scopes`, and `PostgresStateStore::apply_operations` runs
`SELECT revision FROM flektor_state_scopes WHERE scope_key = $1 FOR UPDATE` for every mutation:

| Statement | Calls | Mean ms | Total ms |
| --- | ---: | ---: | ---: |
| `SELECT revision FROM flektor_state_scopes … FOR UPDATE` | 7,637 | 65.7 | 501,630 |
| `INSERT INTO flektor_state_scopes … ON CONFLICT DO NOTHING` | 7,637 | 0.50 | 3,817 |
| `ROLLBACK` | 6,393 | 0.04 | 234 |
| `COMMIT` | 3,837 | 0.33 | 1,277 |

The scope reached revision 1,276 in 15 s, so 7,637 lock attempts produced 1,276 committed mutations: the
rest lost the compare-and-set and were retried (PERF-20's retry loop), each retry paying a full
transaction. The scope serializes every admit and release of every execution of the organization, at
about 85 committed mutations per second regardless of how many executions are in flight. Moving the
state to memory raises the ceiling 2.5 times at 10 KiB and 4 clients (1.22 to 3.11 executions/s).

PERF-20 split the tenant record into shards so the conflict probability falls, and PERF-22 made a
mutation cost independent of scope size. Neither removes the per-scope row lock of the PostgreSQL state
store, which is taken before the per-key checks. The limits are unset in this lane, and the tenant state
is still written for every activation (activation record and usage bucket), so the lock is paid with no
quota to enforce.

## Cause 2: the whole execution view is loaded about 12 times and rewritten once per node

After the flow-control state is out of the way (memory, 8 clients, 15 s, 50 KiB, 960 commits):

| Statement | Calls | Per commit |
| --- | ---: | ---: |
| `SELECT view_json, definition_json … ` without `FOR UPDATE` | 9,657 | 10.1 |
| the same with `FOR UPDATE` (claim and commit transactions) | 1,944 | 2.0 |
| `UPDATE flektor_executions` (rewrites `view_json`) | 960 | 1.0 |

A finished 40-node execution stores a 406,011-byte `view_json` at 50 KiB responses (the node outputs are
inside it). Each load transfers and parses up to that size, and each commit writes it back. The `FOR UPDATE`
loads took 30.6 s in total over 15 s (15.7 ms mean, mostly waiting for the row), the plain ones 5.9 s.
Cutting the response size from 50 KiB to 10 KiB raises throughput 1.9 times at 16 clients (1.21 to
2.29 executions/s) with the flow-control state held constant. The per-commit cost grows with the bytes of
the view, which makes it grow with the node count.

## Change made: activations spread over shards, one statement to take the scope lock

The 83% rollback share has a cause in the tenant layout: every activation of an execution hashed to the
execution's shard, and the nodes of one execution run in parallel, so they conflicted on one shard key.
Activations now hash on their own key (`TenantKeys::activation_shard_index`), execution release and abort read
every shard to clear the activations of the execution, and an activation written under the old placement is
found in the execution's shard. `PostgresStateStore::apply_operations` also takes the scope lock and reads the
revision in one `INSERT … ON CONFLICT DO UPDATE … RETURNING` instead of an insert and a `SELECT … FOR UPDATE`.

| Resp. | Clients | Before (exec/s) | After (exec/s) |
| --- | ---: | ---: | ---: |
| 10 KiB | 1 | 0.70 | 0.80 |
| 10 KiB | 4 | 1.22 | 1.64 |
| 10 KiB | 16 | 1.08 | 1.47 |
| 50 KiB | 8 | 0.75 | 0.95 |

With activation shards alone (before the statement merge) the cells were 0.90, 1.73, 1.34, and 0.88, so
the statement merge is within noise. The scope lock attempts per committed mutation fell from 6.0 (7,637 for
1,276) to 2.5 (3,311 for 1,336) at 8 clients and 50 KiB, but the lock still convoys (mean wait 145 ms) and
60% of attempts still lose a compare-and-set, now on shard collisions across executions (16 shards) and on
the marker and admission keys. The gain is 27% to 36%, against 2.5 times when the tenant state is held in
memory, so most of cause 1 remains.

Checks: 26 `adapters::flow_control` tests (2 new: parallel activations write their own shards, and releasing
an execution clears activations held in other shards), and the PostgreSQL state conformance suite with
`FLEKTOR_TEST_SERVICES=1` (1 test; without that variable it skips and reports ok).

## What was ruled out

- Worker concurrency (default, 16, 64): no change.
- Connection pool (32): a 20-sample `pg_stat_activity` mean during the run shows 24.1 idle pooled
  connections, 4.5 idle in transaction, and about 3 active, of which 1.7 wait on `Lock/transactionid` or
  `Lock/tuple`. The pool is not exhausted and PostgreSQL is mostly idle.
- Host CPU: 6 to 22 CPU seconds over a 20 s window on 18 cores, below 1.2 cores, rising while throughput
  falls from 4 to 16 clients (retries and repeated loads, not useful work).
- Queue polling: the idle receive wait is 10 ms and the outbox sweep does not appear in the slow
  statements.
- Docker network: the runs above are native on loopback; the container ramp (5/s, 40 nodes, 10 KiB) failed
  the same way.

## Consequence for the RFCs

- The `faults-durable` profile and the durable ramp need rates below the ceiling: about 1 execution per
  second at 40 nodes and 10 KiB with the current PostgreSQL flow-control state, about 3 with it out of the
  way.
- PERF-20 and PERF-22 reduced conflicts and bytes but left the per-scope `FOR UPDATE`; the next owner step
  is a PostgreSQL state-store mutation that locks per key, or a flow-control path that records no tenant
  state while no quota is configured. Either is a new work package, not part of this record.
- PERF-18 and PERF-25 own the view size: a commit that rewrites the whole `view_json` and a delivery that
  loads it ten times scale with nodes times payload.

## Limits

- One machine, one PostgreSQL configuration, one 20 s window per cell; completed counts are 7 to 70 per
  cell, so differences of 10% or less are noise.
- The in-memory flow-control state is a diagnostic switch of the lane, not a supported composition.
- The per-statement counts come from `log_min_duration_statement=0`, which slows PostgreSQL; use them as
  shares and counts, not as absolute times.

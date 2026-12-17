# Measurement: PERF-21 WP3 in-flight curve end to end (volatile-durable Host)

- Commit: `5859d787` plus the uncommitted `inflight_curve_benchmark` (`dirty: true`).
- Toolchain: rustc 1.100.1, `aarch64-apple-darwin`, release profile, system allocator.
- Machine: Apple M5 Pro, 18 logical cores, macOS, native run.
- Features: `campaign-metrics` (it enables the Host `testing` feature, which provides
  `HostBuilder::in_memory`).
- Command: `FLEKTOR_BENCH_INFLIGHT=0,1000,10000,30000 FLEKTOR_BENCH_PROBES=300
  inflight_curve_benchmark --output <path>`, three process runs.
- Workload revision: `perf21-wp3-inflight-v1`.
- Phase: baseline (no before/after claim).

## What the lane does

Each cell builds a fresh volatile-durable Host with per-organization tenant quotas set
(`TenantQuotaLimits`), starts K executions of a workflow that suspends on `wait_event` (one
organization, K in flight), waits until the last one has an open wait, then times 300 sequential
admissions and completions of a one-node probe workflow. Starts and completions go through
`FlektorRuntime::start_durable` and the worker, so the path covers admission, the tenant
flow-control record, the volatile execution store and the queue.

Quota enforcement was checked: with `FLEKTOR_BENCH_MAX_CONCURRENT=500` and 1,000 held executions the
seeding failed with `TenantQuotaExceeded` (`maxConcurrentExecutions`, limit 500), so the held
executions count against the organization and the flow-control path is on.

## Results (three runs; p50 / p99 in µs)

| In flight | Admission p50 | Admission p99 | Probe end to end p50 | Probe end to end p99 | Probes per second | Seeding, 1,000 starts |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 91–93 / 93 | 122–131 | 313–319 | 374–389 | 3,074–3,157 | n/a |
| 1,000 | 90–91 | 99–114 | 298–312 | 320–348 | 3,192–3,350 | 0.18–0.20 s |
| 10,000 | 81–83 | 94–102 | 246–257 | 283–292 | 3,864–4,030 | 0.14–0.18 s for the first block, 0.14–0.15 s for the last |
| 30,000 | 80–83 | 91–100 | 249–253 | 278–294 | 3,940–3,993 | 0.13–0.15 s for every block |

Admission and completion cost does not grow with the number of executions held in flight for one
organization, up to 30,000, on the volatile store. The time to admit each block of 1,000 held
executions is flat from the first block to the 30th (0.13–0.15 s), and the probe admission is
slightly cheaper with more held executions (about 10%, repeatable across the three runs; the cause,
probably CPU frequency or allocator warm-up after the long seeding phase, was not isolated, so it is
not claimed as a benefit). This is the end-to-end confirmation of the PERF-20 split tenant record:
the per-start cost stays constant instead of growing with K.

## PostgreSQL leg

`FLEKTOR_BENCH_STORE=postgres` (feature `postgres-state`, `FLEKTOR_BENCH_POSTGRES_URL`) composes a durable
Host from `PostgresStorage` (execution store), `PostgresJobQueue`, `PostgresMembership`, a
`StateBackedFlowControlStore` over `PostgresStateStore`, `PostgresTimer` and `PostgresScheduler`, without
Kafka or Redis. A `wait_event` hold fails on this composition (it has no event broker or promise store;
the node error is redacted), so the PostgreSQL lane holds executions with a one-hour `delay` node,
the path the cluster fixture exercises, and accepts a hold when a node is `waiting`.

Local `postgres:16` container (default settings, loopback, removed afterwards), one process and a fresh
schema per level, 100 sequential probe starts per level, Apple M5 Pro:

| Held executions | Admission p50 (µs) | Admission p99 (µs) | End to end p50 (µs) | Probes per second |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 15,456 | 24,786 | 40,553 | 24 |
| 1,000 | 16,396 | 25,636 | 41,885 | 23 |
| 5,000 | 15,680 | 25,588 | 42,011 | 23 |
| 20,000 | 17,022 | 26,622 | 43,058 | 23 |

The curve is flat: admission p50 moves 10% from 0 to 20,000 held executions, inside the run to run
noise of a sequential loop against PostgreSQL, and a block of 1,000 starts takes a constant 32–36 s
(about 33 ms per held start, two to three round trips of commit, claim and queue write). A cost of
about 15 ms per admission and 40 ms end to end is the durable floor per execution on this composition;
what the curve shows is that it does not grow with the number of executions in flight. Observations:

- Reusing one database across levels is not valid: a new Host recovers the held executions of the
  previous run and a start then fails with `ExecutionConflict`, so each level starts from an empty schema.
- The first `0` level also pays connection and migration warm-up, so the 0-level figure is from a second run.
- No `apply` profile was taken; there is no growing term to attribute.

## B39 lane on PostgreSQL

`decision_workflow_benchmark` accepts `FLEKTOR_BENCH_STORE=postgres` with the `postgres-state` feature and
builds `HostComposition::durable` from storage, `PostgresJobQueue`, the state store, flow control, timer,
scheduler and `PostgresMembership` (registered as the `engine_membership` port).

The first composition omitted the membership port. Every delivery then failed, was retried up to the
attempt limit and quarantined (`attempt_limit` on all 19 entry jobs after about 45 s), which looked like a
stall of about 15 s per job with an idle CPU; it was a failure loop, not slowness. With the port the lane
completes: 40 nodes, one start per second, one client, 5 requests, end-to-end p50 1.16 s and p99 1.35 s
(engine overhead p50 0.98 s), on a local `postgres:16` with a fresh schema. The volatile lane runs the same
cell in tens of milliseconds, so the durable cost is dominated by about 40 sequential commit, claim and
queue round trips per execution (roughly 25 ms each); that is the PERF-18 and PERF-22 territory, and this is
the first durable end-to-end figure for B39. It is a smoke run, not a ramp: no breaking point was searched.

What the durable stress profiles still lack: a restart hook in the lane (`FLEKTOR_BENCH_RESTART_AT_SECONDS`
is set by the driver but not read), and driver support to start PostgreSQL and hand its address to the lane
container.

## Limits

- The volatile curve above uses `wait_event` as the hold. The PostgreSQL leg is below.
- No profile of `apply` on the state store was taken. The curve is flat, so there is no term to
  attribute.
- Sequential probes (one in flight at a time) against a quiet background; concurrent admission under
  contention is the PERF-20 benchmark and the stress ramp.
- The `testing` feature of the Host is on. It adds queue diagnostics, whose cost was not separated.
- 10,000 and 30,000 held executions share one process; RSS and memory per held execution were not
  recorded.

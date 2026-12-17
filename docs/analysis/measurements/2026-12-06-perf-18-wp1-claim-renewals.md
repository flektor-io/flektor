# Measurement: PERF-18 WP1 claim renewals per durable activation

**Status:** Measured for one execution of a 40-node chain. Every activation issued exactly one
claim renewal (a `SELECT ... FOR UPDATE` and an `UPDATE flektor_node_claims`), so the immediate renewal that
WP4 would remove is 2 of the roughly 10 statements per activation that this run issued outside
`BEGIN` and `COMMIT`. A five-execution run did not finish in the same harness, so the result covers
one execution only and makes no concurrency claim.

## Source and environment

- Source commit: `577228d140d7fdab1e62b991cceff435bf164bc0` (`dirty: true`, unrelated changes under
  PERF-12 and PERF-19; none touches claims)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, native `aarch64-apple-darwin`
- Database: PostgreSQL 11.22 (default `testcontainers-modules` image) with `pg_stat_statements`
- Harness: `apps/playground/tests/postgres_claim_renewals.rs` (ignored; needs `FLEKTOR_TEST_SERVICES=1`),
  a Postgres-backed `FlektorRuntime` with `PostgresJobQueue` as queue and consumer and
  `PostgresMembership`; a chain of 40 `mapping` nodes started with `start_durable_with_options`
- Command: `FLEKTOR_TEST_SERVICES=1 cargo test --release --locked -p flektor-app-playground --test postgres_claim_renewals -- --ignored --nocapture`

## Result (1 execution, 40 nodes, 483 ms end to end)

| Statement | Calls per execution |
|---|---:|
| `SELECT event_json FROM flektor_execution_events ...` | 80 |
| `INSERT INTO flektor_execution_events ...` | 41 |
| `INSERT ... flektor_node_claims ... ON CONFLICT ... DO UPDATE` (claim) | 40 |
| `UPDATE flektor_executions ... WHERE revision = ...` | 40 |
| `SELECT ... flektor_node_claims ... FOR SHARE` (fencing check) | 40 |
| `DELETE FROM flektor_node_claims ...` (release) | 40 |
| `SELECT COALESCE(MAX(sequence) ...)` | 40 |
| `SELECT expires_at ... FOR UPDATE` (renewal) | 40 |
| `UPDATE flektor_node_claims SET expires_at ... RETURNING node, generation` (renewal) | 40 |

The final revision was 41. Nodes finish in about 12 ms, far below the renewal interval, so each
activation's only renewal is the one issued when the heartbeat starts. WP4 would remove those two
statements per activation (2 of 10 non-transaction statements, 20% of the statement count in this
shape); nothing was measured about time saved, and the claim INSERT, FOR SHARE and DELETE remain.

## Not finished: concurrent executions

The same test with two, three and five executions stalled; one execution completes. With five
executions, the chain advanced for about 100 ms and then stopped (revision 8 on the first execution).
Twelve seconds later the job outbox held four rows, each leased once (`attempts` 1), not
acknowledged, with 48 seconds of lease left. The first burst after the stall came at 60.08 s, which
equals `MAX_POSTGRES_JOB_OUTBOX_LEASE`: the stalled jobs became leasable again only when their lease
expired. The connection pool (32 by default) is not the limit at these counts.

Cause, from reading the worker loop; the dropped-receive behavior is confirmed by the run below: the receive loop in
`engine/runtime/src/worker/loop.rs` (around line 640) awaits `consumer.receive_batch_wait(...)`
inside a `biased` `tokio::select!` whose first branch is `joins.join_next()`. When a delivery task
finishes while a receive is in flight, `select!` drops the receive future. `PostgresJobQueue::receive_batch`
leases rows in a transaction (`lease_pending`) before it returns them, so a receive dropped after
the lease commits leaves leased rows that no delivery owns until the 60 s lease expires. That matches
the outbox state above (leased once, unacknowledged) and the need for at least two executions in
flight, since one execution never has a completion racing a receive. The `postgres_job_queue_receive_dropped_in_flight_can_orphan_leases` measurement
(`infrastructure/storage/postgres/tests/postgres_job_outbox.rs`, ignored, needs
`FLEKTOR_TEST_SERVICES=1`) enqueues 300 jobs and receives one at a time under timeouts of 100 µs to
4 ms, acknowledging what it receives. Two runs, each with 8 receives dropped by their timeout and 292 jobs
delivered and acknowledged: the first left 4 jobs leased with no owner (4 unleased), the second, which
no longer waits before counting, left 5 (3 unleased). So 4 to 5 of 8 dropped receives orphaned a lease. A fix would make the receive cancel safe
or move it out of the `select!`. The fix is in the runtime owner's worker loop and was not made
here. The same shape may affect any consumer that leases before returning, so it may matter for
production queues and not only for this harness. That the worker loop's `select!` is what drops the
receive in the five-execution run is inferred from the code and the outbox state, not observed.

## Follow-up, 2026-12-13: the worker no longer drops an in-flight receive

The worker loop now keeps the receive future alive while it reaps finished deliveries instead of
dropping it. The first version also ended the idle wait by cancelling a child token of the receive
context; the cluster harness showed that this broke Kafka, whose consumer fails a cancelled receive
and can lose a message read before its offset is registered, so the worker marked itself failed and
stopped consuming. Since the second correction the receive is cancelled only on shutdown, when the
worker waits up to the shutdown grace for it and returns any received jobs to the queue. A
completion now waits for the in-flight receive, at most the idle wait (10 ms by default) for consumers
that use the default wait. Runtime tests cover a completion during a waiting receive (no receive is
dropped) and a consumer that rejects cancellation (the worker keeps receiving after a completion);
each fails without the change. Rerun after the second correction, the five-execution harness below
finishes in 4.55 s.

The harness above was rerun with `EXECUTIONS = 5` (a local edit, not committed) in the debug profile
on the same machine, PostgreSQL 11.22 from `testcontainers-modules`, `rustc 1.100.1`:

| Worker loop | Result | Test time |
|---|---|---:|
| Before (`HEAD` `cfbb42404`, fix reverted locally) | 90 s timeout; progress paused until 61.1 s, then the executions stood at revisions 25–28 | 91.32 s |
| After | all five executions reach revision 41 | 5.41 s |

The statement counts per execution in the fixed five-execution run match the one-execution table
above (for example 40 claim renewals, 80 duplicate-check `SELECT`s). The debug profile makes the
5.41 s a correctness result, not a throughput figure.

The `postgres_job_queue_receive_dropped_in_flight_can_orphan_leases` measurement still drops
receives on purpose and still orphans leases: `PostgresJobQueue::receive_batch` is not cancel safe by
itself, and any other caller that drops it has the same exposure.

## Limits

- One execution, one run; the statement counts are exact, the 483 ms is not a throughput figure.
- Native macOS with PostgreSQL in Docker over a forwarded port; PostgreSQL 11.
- Node duration is short by construction, which is the case WP4 targets; long activations renew on
  the interval and are not covered.

# RFC PERF-21 · Batch transition jobs in the PostgreSQL outbox

**Proposed · Host PostgreSQL · Fan-out · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[append_outbox](../../hosting/src/storage_postgres_implementation/execution.rs) counts all
effect classes against the [4,096 limit](../../hosting/src/storage_postgres_implementation/storage.rs).
[append_transition_jobs_on](../../hosting/src/storage_postgres_implementation/job_outbox.rs)
loads scope once, then awaits one insert per job and converted message. The item index
continues across both lists. Identity includes the run, transition and index. Inserts
ignore duplicate job IDs.

With J job rows and batch size L, insert calls can fall from J to ceil(J/L) when byte
limits permit. At 1,000 jobs and L = 128 that is eight inserts. Row and index work remains
linear. Scope lookup and other effects are outside this count.

## Proposed work

1. Keep the empty and single-row paths. Extract a shared row preparation routine retaining
   the existing identity encoding and error classification. Preserve global item indexes
   across chunks, including the boundary between jobs and converted messages.
2. Bind values in bounded multi-row inserts using existing SQL support. Limit rows,
   parameters and encoded bytes. Avoid collecting the entire fan-out twice. Preserve
   timestamps, scoped keys, conflict handling and the enclosing commit transaction.
3. Benchmark 16, 64 and 128 rows per chunk. Coordinate with PERF-20 for scope reuse and
   PERF-27 for payload ownership. Do not split one transition into independent commits.

## Acceptance and rollback

Test 0, 1, L−1, L, L+1 and the configured maximum including mixed effects. Compare row
contents and delivery order to the single-row path. Inject conversion failure and database
failure after a successful chunk, then retry the same transition. Require no partial
publication or new job IDs. Record insert calls, temporary bytes, lock time and throughput
under fan-out and single-job controls. Restore individual inserts if batch memory or
single-job latency outweighs the gain.

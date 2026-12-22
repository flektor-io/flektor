# RFC PERF-18 · Load only the facts required for PostgreSQL delivery

**Implemented · Host PostgreSQL and Runtime · Durable · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

The [worker](../../engine/runtime/src/worker/loop.rs) requests delivery facts before
handling a job and on the normal post-handling path. The [default store method](../../engine/host-api/src/ports/execution/store.rs)
loads a complete execution, validates incidents and returns status, definition and
deployment. [PostgresStorage](../../hosting/src/storage_postgres_implementation/execution.rs)
uses that default through [load_view](../../hosting/src/storage_postgres_implementation/storage.rs).
The [volatile adapter](../../engine/runtime/src/local/volatile/execution/journal.rs) already
specializes the operation.

For 100 deliveries reaching both reads with a 1 MiB average view, the view component
alone transfers 200 MiB. A 2 KiB projection would transfer 400 KiB. Account separately
for definition bytes until PERF-25 proves a safe reuse path.

## Proposed work

1. Inventory every field required by `ExecutionDeliveryView::from_view` and
   `validate_incidents`, including legacy defaults and malformed data behavior. Establish
   whether the relational status column always matches the authoritative view.
2. Implement a PostgreSQL-specific read using one consistent row version for status,
   deployment, definition identity and incident facts. Reuse the owning validation logic.
   Fall back to the complete read for unrecognized layouts. Keep authorization, scope,
   placement checks and missing-execution handling unchanged.
3. Measure SQL extraction on large JSONB rows. A narrow result can still require server
   decompression. Consider separately maintained columns only if extraction dominates,
   with an explicit migration and consistency design. Coordinate PERF-19 status reads.

## Acceptance and rollback

Run the default and projected readers against the same frozen rows. Compare all fields
and error classes for missing, malformed, migrated, cancelled and deployment-pinned runs.
Race a post-delivery read against a revision change. Measure actual delivery read count,
returned bytes, database CPU, client allocations and pool wait. Require lower transfer
and decode work for growing views without weakening validation. Keep full loads as the
fallback if equivalence or server cost is unacceptable.

## Implementation record

At the baseline a durable step read the complete execution about nine times: before and after
delivery, in the result monitor, in `handle_job`, in the claim, after the claim, before the commit,
and inside the commit transaction. Three of those reads now transfer only what they use.

- `PostgresStorage::load_delivery_view` returns status, definition hash, deployment, and incidents
  from one `jsonb_to_record` call. Separate `->` operators would decompress the stored view once per
  field. `ExecutionDeliveryView::from_facts` applies the same incident validation as a complete
  read. A row without a status or a definition hash takes the complete read.
- `claim` locks the row and reads one node and the pending invocations. The facts come from a
  subquery in the select list. A joined function would keep the row version seen before a lock wait,
  and a completed node could be claimed again. A test holds the lock during a completion and fails
  with the joined form.
- `view_revision_matches` compares the revision column. PostgreSQL used the default, which always
  answers "changed", so every claim was followed by another complete read.

A malformed part of the view outside these fields no longer fails the delivery read or the claim.
The complete read in `handle_job` still rejects it before any work runs.

| Field | Record |
| --- | --- |
| Decision | Adopted |
| Reproduction | macOS 27, Apple M5 Pro, PostgreSQL 11 in Docker on the same host, commit `a948968e2` as baseline; B39 lane `decision_stages` with `FLEKTOR_BENCH_STORE=postgres`, 10 KiB responses, 10 samples and 2 warm-ups, a new database per run, order reversed every other round |
| Correctness | The projection equals the complete read for 11 stored rows: valid, terminal, pinned, with incidents, malformed, legacy, and missing. Two more tests cover claim eligibility and a claim that waits for a commit |
| Performance | See the table. Server time and client CPU both fall |
| Deployment | No migration, stored format, or wire change. Mixed versions can share a database. Revert the commit to roll back |

160 nodes, mean of three rounds, per execution:

| Metric | Baseline | Delivery only | With claim and revision |
| --- | ---: | ---: | ---: |
| p50 | 4,891 ms | 4,323 ms (−12 %) | 3,893 ms (−20 %) |
| Process CPU | 2,271 ms | 1,549 ms (−32 %) | 1,266 ms (−44 %) |
| Allocated | 5,662 MB | 3,729 MB (−34 %) | 2,929 MB (−48 %) |
| Sent by PostgreSQL | 557 MB | 344 MB (−38 %) | 244 MB (−56 %) |
| Statement time in PostgreSQL | 8,594 ms | 7,402 ms (−14 %) | 7,055 ms (−18 %) |

With 40 nodes, five rounds of the delivery projection alone gave −6 % p50, −18 % CPU, and −33 %
bytes sent. The gain grows with the size of the view.

Not covered: network latency was not injected, only one worker process ran, and the pool wait was
not recorded. One of about 45 benchmark runs, with the delivery projection only, ended with
`host shutdown failed`. It did not repeat in 14 short and 8 full runs of that version, and its cause
is unknown.

The remaining complete reads are in `handle_job`, before the commit, and inside the commit
transaction. The two largest statements are now the claim and the update of
`flektor_state_scopes`; their time includes lock waits.

# RFC PERF-18 · Load only the facts required for PostgreSQL delivery

**Proposed · Host PostgreSQL and Runtime · Durable · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

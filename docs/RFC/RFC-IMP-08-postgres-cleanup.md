# RFC IMP-08 · Account for partial sweeps and size PostgreSQL cleanup

**Implemented · P1 · S · PostgreSQL storage and operations**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [DATA-A01](../analysis/persistence-and-data-lifecycle.md), [DATA-A02](../analysis/persistence-and-data-lifecycle.md), [CI-A02](../analysis/ci-and-documentation-accuracy.md)

## Problem and evidence

The [sweeper](../../hosting/src/storage_postgres_implementation/processed_rows.rs) can commit a release deletion before module discovery or a later table operation fails. Totals are credited only after the full report. At one batch per minute a single instance removes at most 1,000 eligible rows per table per minute. The [data guide](../operations/data-handling.md) also assumes a complete stored view for every transition.

## Starting point

**First task** — Reproduce one successful release deletion followed by a controlled module discovery failure. Compare table deltas, per-table counters and failed sweeps before and after retry.

**Dependencies** — Use [IMP-02](RFC-IMP-02-postgres-service-evidence.md) for positive database evidence.

## Proposal

1. P1. Count each acknowledged successful table operation exactly once in the periodic resource. Preserve the existing public sweep result and count failed attempts separately. Avoid one long cross-table transaction solely for metrics. Treat lost commit acknowledgments as uncertain.
2. P2. Document age eligibility, skipped locks, missed ticks and optional resource registration. For arrivals r rows/s, batch b and period t seconds, compare r with b/t per table. Include oldest eligible age in the diagnostic query.
3. P2. Correct physical sizing using [PERF-17](RFC-PERF-17-durable-journal.md). Measure full and patched events, current rows, indexes, WAL and backup retention separately. Distinguish terminal purge from processed rows and archive restore from database recovery.

## Acceptance and evidence

Test success, first failure, later failure, retry, disabled optional modules and a locked eligible row. A retry must not double credit. At 25 eligible rows/s and a 60 s period, predict at least 30,000 rows of growth per hour at full batches without other deletion. Compare a short controlled run above and below capacity with that model. Verify journal examples against both encodings.

## Compatibility and rollback

Keep retention defaults, batch limits, legal holds and purge guards intact. Document counter semantics at rollout. Revert accounting independently of deletion behavior. Reconcile uncertain outcomes against stored rows.

## Implementation record

| Field | Record |
| --- | --- |
| Reproduction | With `flektor_schema_migrations` hidden, a sweep deleted two releases and then failed module discovery; the totals stayed at zero before the change. `failed_module_discovery_keeps_the_credit_for_the_deleted_releases` keeps the case |
| Decision | The periodic resource credits each table when PostgreSQL acknowledges its delete. No cross-table transaction. `PostgresProcessedRowSweeper::sweep` keeps its result and error. A delete whose acknowledgment is lost is not counted |
| Correctness | Service tests cover success, a failure at each of the three tables, retry, disabled optional modules, and a locked row |
| Capacity | With full batches of 1,000 and one sweep per simulated period, 60 periods of 900 arrivals leave no backlog and 60 periods of 1,500 arrivals leave 30,000 rows. The periods are simulated: the test does not wait 60 s between sweeps |
| Operations | [Data handling](../operations/data-handling.md#processed-row-sweep) records eligibility, capacity, the diagnostic query, the counters, and measured sizes of a patched and a complete event |
| Limits | The sizes come from one execution on PostgreSQL 11. Backup retention depends on the deployment and was not measured. No alert rule was added |

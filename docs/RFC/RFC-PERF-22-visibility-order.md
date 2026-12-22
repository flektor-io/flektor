# RFC PERF-22 · Shorten the visibility sequence critical section

**Proposed · Host PostgreSQL · Enabled visibility scopes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[Visibility publication](../../hosting/src/storage_postgres_implementation/visibility.rs)
updates `next_sequence` on the enabled organization, project and environment row before
loading the attribute schema, computing attributes, validating cardinality and inserting
the update. [Execution commit](../../hosting/src/storage_postgres_implementation/execution.rs)
owns the transaction. A second writer to the same row can wait until transaction end.
Disabled scopes still execute the conditional statement but take a different branch.

For average exclusive hold time t and one such acquisition per transaction, the serialized
stage can serve at most roughly 1/t transactions per second per hot scope. A hypothetical
2 ms hold gives 500/s. Multiple updates in one transaction change this model. Measure
actual lock waits and time from acquisition through commit separately.

## Proposed work

1. Compare visibility disabled, enabled without custom attributes and enabled with
   changing attributes. Vary writers and scopes independently. Distinguish sequence
   contention from pool saturation and cardinality work in PERF-23.
2. Prepare view-only projection fields before acquiring the row. Keep authoritative
   configuration and schema validation coordinated with publication. If precomputing
   against a version, recheck it under the existing lock and retry safely on mismatch.
3. Shorten work after sequence assignment before considering a new ordering scheme.
   Preserve committed ordering, rollback behavior, index progress and reader cursors.
   A sequence allocated outside the transaction needs a separate proof for gaps and
   out-of-order commits. Keep the existing disabled-scope behavior.

## Acceptance and rollback

Race multiple publishers, a schema change, scope disable and a rolling-back transaction.
Run the indexer concurrently and compare ordered update rows, progress and visible
queries at matching committed points. Benchmark one hot scope versus evenly distributed
scopes at equal offered work. Require lower same-scope lock waits and unchanged isolation,
including the disabled control. Restore the prior preparation order if stale projections
or retry amplification appear.

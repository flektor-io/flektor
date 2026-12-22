# RFC PERF-23 · Bound visibility cardinality validation work

**Proposed · Host PostgreSQL · Changed indexed attributes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[append_update_on](../../hosting/src/storage_postgres_implementation/visibility.rs)
skips absent and equal values. For each remaining schema attribute it queries indexed
rows excluding pending replacements, unions the latest pending values, excludes the
current run and computes distinct count and membership. This occurs under the scope
coordination described in PERF-22.

With A changed attributes and R relevant records, plans scanning the population per
attribute can inspect A × R candidates before distinct processing. Five changes against
100,000 records could examine 500,000 candidates per publication. Verify actual rows,
sorts and temporary storage. Repeated unchanged attributes are a separate control.

## Proposed work

1. Capture plans and buffer counts on disposable scoped data. First evaluate one
   statement sharing the effective current population across changed attributes. Keep
   schema order for error precedence. Bound intermediate rows and avoid expanding all
   values when only one attribute changes.
2. Only if scans dominate, prototype transactional value frequencies and distinct counts.
   Compare the effective population excluding the current run. Removing the sole holder
   of an old value can free a slot. Adding an existing value consumes no new slot.
   Preserve PostgreSQL equality, null semantics, sensitive-attribute exclusion and scope.
3. Specify initialization, schema changes, pending-to-indexed handoff, deletion, purge,
   rollback, reconciliation and rebuild before a schema change. Count one logical run
   once even while pending. Avoid storing additional sensitive values. Keep the existing
   query authoritative during shadow comparison.

## Acceptance and rollback

Generate sequences of repeated values, last-holder replacements, absent attributes,
multiple pending updates, concurrent writers at the cap and indexer races. Compare every
accept or reject decision and stable error to the original query. Record rows visited,
database CPU, lock time, extra writes and index size. Reject persistent counters on any
drift or new hot row. Fall back to the current query during rebuild.

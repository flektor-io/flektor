# RFC PERF-23 · Bound visibility cardinality validation work

**Implemented · Host PostgreSQL · Changed indexed attributes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

## Implementation record

Each new attribute value ran its own query, and each query read every record of the scope. One
statement now checks all new values of a publication:

1. It looks for each value in the current records, through the existing attribute index, and in the
   latest pending update of each execution. A value that another execution already has adds nothing
   to the count, so it needs no more work.
2. Only if some value is new to the scope, one scan of the records counts the distinct values of
   those attributes together.

The transactional counters of proposed work item 2 were not built. Scans do not dominate when the
value is already in use, and counters would add a row that every publication changes.

| Field | Record |
| --- | --- |
| Decision | Adopted without persistent counters |
| Correctness | A test makes 400 random publications in two scopes, with three attribute types, absent attributes, and an indexer that applies part of the pending updates. Every accept or reject decision equals the original query, which the test keeps as reference. It also passed on the previous code |
| Reproduction | `FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-host --all-features --test postgres -- --ignored --nocapture measure_cardinality_checks` |
| Deployment | No migration, index, or format change. Mixed versions can share a database |

Median commit time of 60 transitions by one writer, one run for each version, development build,
PostgreSQL 17 in Docker on the same Mac. Each attribute has 500 distinct values:

| Records | Changed attributes | Value already in use | Value new to the scope |
| ---: | ---: | ---: | ---: |
| 100 | 1 | 2.5 → 2.0 ms | 4.1 → 2.0 ms |
| 100 | 5 | 8.5 → 1.9 ms | 15.0 → 2.2 ms |
| 10,000 | 1 | 9.9 → 2.9 ms | 9.4 → 7.2 ms |
| 10,000 | 5 | 36.0 → 4.8 ms | 35.1 → 20.3 ms |
| 100,000 | 1 | 47.1 → 3.9 ms | 44.9 → 34.6 ms |
| 100,000 | 5 | 212.2 → 7.7 ms | 211.9 → 155.8 ms |

The tests use PostgreSQL 11, which planned the previous query badly for 10,000 records: five changed
attributes took 304 to 632 ms there, and take 4 to 17 ms now. The PostgreSQL tests also pass on
version 17.

The check runs while the publication holds the scope row, so these times also limit the other
writers of the scope. With few records the check is not the limit: 16 writers that change one
attribute went from 924 to 952 commits per second on PostgreSQL 11 (nine alternated rounds each),
which is within the noise of the measurement.

A value new to a scope with many records still needs a scan, and its cost grows with the records.
Not covered: many scopes that share the attribute index, a large backlog of pending updates in the
real store, and buffer counts.

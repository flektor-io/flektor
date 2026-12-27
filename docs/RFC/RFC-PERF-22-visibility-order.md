# RFC PERF-22 · Shorten the visibility sequence critical section

**Implemented · Host PostgreSQL · Enabled visibility scopes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

## Implementation record

A publication took the scope row first and then read the schema, read the last attributes of the
execution, prepared the record, and inserted it. The row stayed locked for all of that. Now:

- One read without a lock returns the settings, the schema, and the last attributes. The attributes
  and the record are prepared from it.
- When no attribute has a new value, one statement takes the next sequence and stores the update. It
  runs only if the scope is still enabled and has the same limits and `schema_revision`. After it,
  only the rest of the transaction holds the row.
- When an attribute has a new value, or the settings changed, the publication locks the row, prepares
  again if the settings are different, checks cardinality, and stores the update. The checks stay
  under the lock, because two publications could otherwise pass the limit together.

The sequence is still assigned under the row lock and in the same transaction, so sequence order is
commit order and a rollback leaves no gap. A disabled scope costs one read instead of one update that
matches no row.

A value that the schema rejects is now compared with the schema that was committed when the
publication read it. A schema change that commits a moment later does not rescue that publication.

| Field | Record |
| --- | --- |
| Decision | Adopted |
| Correctness | Four PostgreSQL tests: a schema registered or changed while a publication waits is used, a scope disabled meanwhile gets no update, twelve concurrent publishers share one sequence and one cardinality limit, and publications that roll back at commit leave no gap for the indexer. The first three also passed on the previous code |
| Reproduction | `FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-host --all-features --test postgres -- --ignored --nocapture measure_concurrent_publications` |
| Deployment | No migration or format change. Mixed versions can share a database |

Sixteen writers that commit 30 transitions each, development build, PostgreSQL 11 in Docker on the
same Mac, mean of three rounds for each version:

| Case | Commits per second | p50 | p99 |
| --- | ---: | ---: | ---: |
| Visibility disabled (control) | 3,062 → 3,045 (−1 %) | 4.9 → 5.0 ms | 9.6 → 10.3 ms |
| No schema, one scope | 1,393 → 2,045 (+47 %) | 7.1 → 5.9 ms | 51.8 → 25.3 ms |
| No schema, 16 scopes | 2,601 → 2,687 (+3 %) | 6.0 → 5.8 ms | 8.6 → 8.0 ms |
| Unchanged attribute, one scope | 1,166 → 2,050 (+76 %) | 9.1 → 5.9 ms | 49.8 → 23.6 ms |
| Changed attribute, one scope | 818 → 977 (+19 %) | 11.1 → 15.8 ms | 88.7 → 39.2 ms |

With a changed attribute the median rose while throughput and p99 improved. The cause was not
examined. The cardinality query is still under the lock, and RFC PERF-23 covers it.

Not covered: the indexer did not run during the measurement, lock waits were not recorded separately,
and no network latency was added.

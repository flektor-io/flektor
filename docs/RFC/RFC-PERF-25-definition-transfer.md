# RFC PERF-25 · Avoid repeated transfer of immutable definitions

**Proposed · Host PostgreSQL · Repeated execution reads · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[Storage reads](../../hosting/src/storage_postgres_implementation/storage.rs) select
`definition_json` with `view_json`. Restoration extracts raw JSONB text before invoking
[the definition cache](../../hosting/src/storage_postgres_implementation/definition_cache.rs).
The cache saves decoding on eligible hits. The bytes have already crossed the connection.
Its tests explicitly cover different bytes under one hash and empty legacy hashes.

For D bytes and L reads the definition component is LD. With 200 reads of a 256 KiB
definition that is 50 MiB of logical data. First measure remaining reads after PERF-18
and PERF-19. Exclude view and event bytes from this metric.

## Proposed work

1. Count definition bytes, cache hits, misses, decode time and versions per execution.
   Compare large definitions with small views and the reverse.
2. Establish an authoritative immutable identity tied to the stored definition version.
   A content hash alone cannot replace the current differing-bytes check. Inventory every
   writer, including migration, restore and repair. If immutability cannot be proved,
   retain byte validation and stop after measurement.
3. For proven identities, evaluate a narrow read plus a bounded cache. On a miss, fetch
   the exact version from the same snapshot or recheck the revision and retry. Preserve
   scope isolation, invalidation, corruption errors, legacy bypass and cache capacity.
   Avoid adding a second query to every cold read without measuring the tradeoff.

## Acceptance and rollback

Retain existing cache fixture tests. Race migration against a cold miss and eviction.
Use equal hashes with differing bytes, legacy entries, concurrent readers and invalid
documents. Compare complete restored definitions and errors. Require lower transfer on
warm reads, bounded memory, acceptable cold p99 and no stale combination of definition
and view. Restore the combined read on unknown identities or failed validation.

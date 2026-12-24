# RFC PERF-25 · Avoid repeated transfer of immutable definitions

**Implemented · Host PostgreSQL · Repeated execution reads · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

## Implementation record

At the baseline the definition was a quarter of all data that PostgreSQL sent for a durable B39
execution:

| Nodes | Reads per execution | Definition | Sent per execution |
| ---: | ---: | ---: | ---: |
| 40 | 224 | 16 KB | 3.6 of 15.2 MB |
| 160 | 887 | 64 KB | 57 of 224 MB |

The stored definition hash is not an identity, because it leaves out trigger ids. The reads therefore
compare the content. Three reads send the SHA-256 digests of the definitions in the cache: the
complete view, the view that a commit locks, and the delivery facts. PostgreSQL computes the digest
of the stored definition. If it is in the list, the row holds its position, and otherwise the
definition itself.

- The answer belongs to the same row version as the view, so no second query or retry is needed. This
  also holds for a commit that waited for the row lock.
- No writer has to maintain an identity. A migration, a restore, or a manual repair changes the
  content, and so the digest.
- A read keeps the documents that it announced, so an eviction in the meantime cannot lose them.
- A stored definition that is not a valid document is still an error.
- An older execution without a hash can now share a cached definition with the same content. Its own
  definition is still not cached.

A digest that is stored with the row would also save PostgreSQL the work of reading and converting
the definition. It needs a migration and a trigger that covers older writers, and was not built.

| Field | Record |
| --- | --- |
| Decision | Adopted for the three frequent reads |
| Correctness | Five PostgreSQL tests: a known definition is not sent again, a replaced definition with the same hash is read, invalid definitions are errors, 40 definitions rotate through the cache of 32, and a commit that waited uses the definition that was committed meanwhile. All but the first also passed on the previous code |
| Deployment | No migration, stored format, or wire change. Mixed versions can share a database |

PostgreSQL 17 in Docker on the same Mac, 10 KiB responses, order reversed every other round. The
baseline is commit `8051235ae`, before RFC PERF-22 and PERF-23, and visibility was not enabled:

| Metric | 40 nodes, six rounds | 160 nodes, two rounds | 40 nodes, 2 ms round trip, two rounds |
| --- | ---: | ---: | ---: |
| p50 | 384 → 378 ms (−2 %) | 2,858 → 2,723 ms (−5 %) | 2,176 → 2,174 ms (0 %) |
| Process CPU | 129 → 127 ms (−2 %) | 904 → 860 ms (−5 %) | 243 → 241 ms (−1 %) |
| Allocated | 210 → 201 MB (−4 %) | 2,032 → 1,881 MB (−7 %) | 210 → 204 MB (−3 %) |
| Sent by PostgreSQL | 15.2 → 11.5 MB (−24 %) | 223 → 166 MB (−26 %) | 15.6 → 12.1 MB (−23 %) |
| Statement time in PostgreSQL | 298 → 281 ms (−6 %) | 3,229 → 2,902 ms (−10 %) | 947 → 927 ms (−2 %) |

The delay relay adds latency but does not limit bandwidth, so it does not show what fewer bytes save
on a slow link.

In a separate query test, a 64 KB definition took 0.24 ms to read before, 0.27 ms when it is known,
and 0.50 ms when it is not. The last case happens once for each definition and store, and again after
an eviction. A store that uses more than 32 definitions in rotation pays it more often.

Not covered: that rotation under load, and cold p99. Lists, event ingress, and the parent read of a
workflow call still receive the complete definition.

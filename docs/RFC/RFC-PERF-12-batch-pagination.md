# RFC PERF-12 · Seek into ordered PostgreSQL recovery pages

**Decision: retain numeric OFFSET pages · PostgreSQL Host adapter · Administrative recovery only**

## Evidence

[Batch recovery storage](../../hosting/src/storage_postgres_implementation/batch_recovery.rs)
uses ordered LIMIT and OFFSET in `load_preview_page` and `load_batch_page`. The batch path
validates scope, prunes expired receipts, bounds the page to 1–200, reads a receipt and
fetches one extra item to derive the next numeric offset. The
[ledger migration](../../hosting/src/migrations/0037_batch_recovery_ledger.sql) has a scoped
primary key ending in batch ID and ordinal. It enforces nonnegative ordinal and uniqueness,
which alone do not prove density.

For p full pages of L rows, requested skips total Lp(p−1)/2. A plan walking the ordered
prefix on each page can therefore visit quadratically many rows in p. Confirm with actual
query plans and buffers. This calculation excludes receipt lookup and pruning. No part
of this query belongs to normal stateless execution.

## Proposed sequence

1. Audit `append_preview_items` around line 332 and the preview-to-batch copy around line
   989. Prove all writers, migrations and retention operations preserve zero-based, gap-free,
   immutable ordinals for each readable collection. Check preview indexes independently.
2. Only where density is guaranteed, use a scoped ordinal lower bound equal to the requested
   offset, with the same ordering and limit plus one. Preserve conversion overflow,
   arbitrary page jumps, expiry, authorization and the returned numeric next offset.
   Target an index seek plus page-sized scan. Verify planner selection on representative
   cardinalities before considering any schema change.
3. Where density cannot be guaranteed, keep OFFSET for existing callers. An internal
   sequential reader carrying the previous ordinal can use a strict greater-than seek
   if it owns the cursor and snapshot semantics. Never reinterpret public offsets as
   cursors. Defer protocol changes to separate compatibility review.

## Decision tests

Compare every page to the existing query for empty, first, middle, last, beyond-end and
maximum offsets, limits 1 and 200, duplicate IDs across scopes, expired receipts and
concurrent outcome updates. Inject a gap to prove the fallback or demonstrate that the
write invariant forbids it. Verify identical item order, outcomes, errors and next offsets.

Capture EXPLAIN ANALYZE with buffers on disposable fixtures for both queries and separate
receipt and pruning time. Require rows visited per deep page to remain close to page size
under the new plan, with no extra writes or first-page regression. Retain the old query
when density, plan quality or measured administrative demand is insufficient.

## Implementation decision

No query or schema change is adopted. `append_preview_items` assigns ordinals from the locked
preview row's item count and appends the new items in one transaction. `begin_batch` copies those
ordinals into the batch ledger, and item outcome updates do not change them. Retention deletes the
parent preview or terminal batch and cascades its items; it does not remove individual rows. Those
application paths produce dense, immutable ordinals.

The database schema only enforces nonnegative, unique ordinals. It does not prevent a privileged
writer from creating a gap, while these APIs accept arbitrary numeric offsets and derive the next
offset by row count. A direct `ordinal >= offset` replacement would change page contents after a
gap, and detecting a gap in the prefix would require work proportional to that prefix. Keep
`OFFSET` for both public page methods. A future internal sequential reader can use a last-seen
ordinal cursor if it owns the cursor and snapshot semantics. The requested deep-page query-plan
comparison is deferred because the semantic gate rejects the public-page optimization before a
candidate query is eligible.

# RFC PERF-17 · Reduce PostgreSQL journal write amplification

**Proposed · Host PostgreSQL · Storage design review · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[commit_delta_on and append_event](../../hosting/src/storage_postgres_implementation/execution.rs)
materialize the next view, update `view_json` and serialize an [ExecutionEvent](../../engine/host-api/src/ports/execution/models.rs)
whose `after` contains the view. [ExecutionView](../../engine/host-api/src/domain/state/snapshot/durable.rs)
skips the definition when serialized. The event history retains versions until compaction.
A small Runtime delta does not imply a small PostgreSQL write.

If each of n commits retains another b bytes inline, these two representations contain
2b × Σi = bn(n+1) output bytes cumulatively. With 100 commits of 64 KiB, that is
631.25 MiB for 6.25 MiB of final outputs. Exclude metadata, compression, external blobs,
indexes and WAL from this estimate. Count real commits separately from nodes.

## Proposed work

1. Measure view, event, outbox and WAL bytes per committed mutation. Separate current-row
   rewrite cost from retained history. Test PERF-27 first to isolate conversion CPU.
2. Prototype a private versioned event encoding on disposable data. Keep the current
   view for point reads. Reconstruct each historical event from a verified base and
   ordered patches. This still writes full current views. Prove random page access,
   duplicate receipts and recovery costs before changing any persisted format.
3. Evaluate checkpointed current state separately. At interval 25 the example needs
   6.25 MiB of patches plus 15.625 MiB of checkpoints if full current rewrites disappear.
   Fixed intervals still produce quadratic cumulative checkpoint bytes. Bound recovery
   by both bytes and patch count. Compaction must retain a reconstructible base.
4. Before production adoption follow [architecture](../../ARCHITECTURE.md) and
   [compatibility rules](../features/24-versioning-compatibility-and-contracts.md).
   Specify mixed-version readers, backfill, crash recovery and the last reversible write.
   Do not enable a new writer while an active reader cannot decode its records.

## Acceptance and rollback

Compare every historical event and current view across legacy and candidate stores.
Cover duplicate commits, gaps, safe points, migration boundaries, archive, concurrent
reads and process restart between transactions. Measure recovery p99, random page latency,
write amplification and retained storage after compaction. Stop at measurement if a
downgrade cannot read committed history or if fencing, replay or atomicity diverges.

# RFC PERF-30 · Persist a durable chain with one working view

**Proposed · P0 · L · Host PostgreSQL · Durable**

[Workflow performance roadmap](README.md#workflow-performance-roadmap) · [Measurements and experiment protocol](workflow-performance-measurements.md)

## Problem and evidence

In the two B39 PostgreSQL rounds at 80 nodes, enabling a chain limit of 33 reduced p50
from 1,810/1,859 ms to 1,433/1,381 ms and claims from 80 to 40. Full view reads fell
from about 282 to 195 per execution. Both configurations still issued 80 current-view
updates. The update and event statement generated about 1.90 versus 1.85–1.87 MB of WAL.
These gains already exist. Compare new work against the enabled chain as well as limit zero.

The [PostgreSQL adapter](../../hosting/src/storage_postgres_implementation/execution.rs)
opens one transaction in commit_delta_chain but invokes commit_delta_on for each step.
Each invocation locks the row, looks up the journal position, checks duplicates and restores
the view. [Journal persistence](../../hosting/src/storage_postgres_implementation/journal.rs)
updates the current document while inserting the event. A group of k steps saves transaction
boundaries yet can still decode and rewrite k versions.

## Ownership and dependencies

[PERF-16](RFC-PERF-16-inline-ownership.md) handles frontier ownership.
[PERF-20](RFC-PERF-20-commit-round-trips.md) and [PERF-21](RFC-PERF-21-outbox-batches.md)
already address individual SQL exchanges and job inserts. Preserve the patch format of
[PERF-17](RFC-PERF-17-durable-journal.md). This proposal changes the physical work inside
one existing atomic chain. It can start independently of [PERF-29](RFC-PERF-29-incremental-deltas.md) and needs no schema change.

## Experiment sequence

1. **First task** — Trace chain length, head revision, row locks, duplicate probes, reads,
   updates, effect statements, bytes, transaction duration and exclusive wait. The
   [ordinary commit counter](../../engine/runtime/src/engine/commit.rs) misses
   [the chain call](../../engine/runtime/src/engine/completion/policy.rs). Reconcile
   against database counts. Audit triggers and every effect that reads an intermediate row.
2. Start with contiguous graph steps for one execution. Lock once. Read journal position
   in a subsequent statement so a writer waited on is visible. Restore once and advance
   a transaction-local view. Keep per-step writes initially. Check each revision, claim,
   epoch, expiry, lock fence and duplicate at its required logical point.
3. Only for proven compatible groups, insert all ordered events and write the final
   current view once. Preserve each [port result](../../engine/host-api/src/ports/execution/store.rs),
   receipt, patch budget, visibility change, outbox record and release. On an unsupported
   case roll back before taking the ordinary path. Never repeat external operators.
   Handle an ambiguous COMMIT through existing idempotency checks.

## Acceptance and rollback

For T transitions in G eligible groups target G current-view writes and T logical records.
A fixed chain bound still leaves quadratic bytes when each revision grows. Defer that issue
to [PERF-36](RFC-PERF-36-partial-checkpoints.md). Test limits 0, 2, 5, 9, 17 and 33. At 80 nodes, peak live heap rose from 36.2 to
59.2 MB with chaining despite fewer allocated bytes. Record memory and lock duration by
group size. Reject a faster result that exceeds the agreed memory or control-latency budget.

Test two Hosts, lost response, duplicate prefix, final-step fence expiry, forced rollback,
restart at each boundary and equal replay. Require the shared threshold over the best safe
existing configuration. Restore the per-step loop without changing persisted data.

## Campaign result

**BLOCKED for production.** At 80 nodes, the existing chain reduced claims to
40 but still rewrote the current document 80 times. A logged replay model saved
37.4% WAL at observed group boundaries. It did not exercise duplicate prefixes,
late expiry or the real transactional effects. Require native replay parity first.

See the [campaign measurements and limitations](../analysis/workflow-performance-campaign.md#perf-30).

### Host experiment

**Blocked for production.** At 80 nodes the grouped writer halved head updates and saved
31.2% WAL. CPU rose 9.0% in the automatic worker comparison. The rollback and retry
probes passed. Verify live expiry, mixed duplicates and competing writers before
rollout.

See the [measurements and limits](../analysis/workflow-performance-integrated.md#perf-30).

# RFC REF-01 · Reduce snapshot copying on graph completion

**Closed, negative result · P1 · L · Runtime and Contracts · No product change**

[Refactoring roadmap](README.md#refactoring-roadmap) · Source review `f61b5da`

## Problem and current behavior

A completion has two readers with different needs. Existing readers may still hold the previous
execution view. The writer needs to record a new revision, often changing only one node and
appending a few timeline entries. [Runtime reduction](../../engine/runtime/src/transition.rs)
calls into_snapshot in the [completion path](../../engine/runtime/src/engine/transition.rs).
Cloning the view initially shares its containers. Inserting a node can detach the entire ordered
map. Appending to the [timeline](../../engine/host-api/src/domain/state/snapshot/durable.rs)
can detach its vector. Output maps already share their contents.

For a chain adding one entry per step, copying each earlier prefix visits n(n−1)/2 entries.
The [sequential gate](../../scripts/config/perf-gates.json) records about 156 MB at 40 nodes
and 3.69 GB at 320 with 10 KiB responses. These are cumulative allocations, not peak heap or
an attribution to either container. A reader requesting the entire view may still dominate.

## Decision and boundaries

[IMP-10](RFC-IMP-10-snapshot-attribution.md) owns measurement and the go/no-go decision.
Start a prototype only if its paired evidence isolates a material source of copying.
Reuse [CQ-1](RFC-CQ-1-runtime-memory-ownership.md) and
[PERF-02](RFC-PERF-02-transition-state.md) results. Keep the planner cache decision closed.
[PERF-17](RFC-PERF-17-durable-journal.md) owns storage patches. Keep its current-view writes,
patch recovery and compaction unchanged.

The public Timeline dereferences to a contiguous slice, supports retain and updates, and
serializes as a sequence. A segmented replacement that flattens on every read may cost more
than today's append. Do not replace this type or the public node map in this experiment.

## Implementation sequence

1. **First task** — Trace one successful completion and one compensation from the reducer
   through [TransitionDelta::from_transition](../../engine/host-api/src/ports/execution/effects.rs).
   List the first consumer that needs a complete after-view in each mode. Record which callers
   retain the old revision and which already own a unique mutable value.
2. Keep the current reducer as a test oracle. Prototype only the measured hot container.
   For the map, collect touched keys from the existing status and output updates. For history,
   reuse the existing appended entries. Try applying changes once at the last safe point.
   A history edit, held output or compensation must take the general path if append-only
   assumptions fail. Avoid building a second full representation alongside the first.
3. Preserve the existing transition validation, execution identity, expected revision, fences,
   receipts and publication ordering. Do not assume that the delta alone reconstructs all
   snapshot fields. If the existing validation needs both full views at every step and
   nothing is saved, document the constraint and stop.
4. Compare a private candidate against the oracle before removing any redundant traversal.
   Keep benchmark probes out of production. Send the results to
   [PERF-28](RFC-PERF-28-maximum-throughput-baseline.md) before its final campaign.

## Acceptance and evidence

Extend [snapshot synchronization tests](../../engine/runtime/src/transition/snapshot_sync_tests.rs).
Hold a reader on revision k while completing k+1. Check the old value remains unchanged,
canonical bytes and deltas agree with the oracle, and a failed commit cannot leak the new state.
Include a join, retry, skip, cancellation, compensation and replay after a patched journal cut.

Use the same machine, compiler, workload digests and alternating pairs as IMP-10. Report each
40/80/160/320 cell, a small graph control, peak heap, allocated bytes, CPU, read latency and
post-drain memory. Include a full-view reader at each step. Adopt only a repeatable improvement
outside run spread without material regression in the controls. A negative result closes this RFC.

## Compatibility and rollback

Keep serialized snapshots, canonical hashes and SDK baselines identical. A different public
representation requires separate [contract review](../features/24-versioning-compatibility-and-contracts.md).
Revert only the private optimization and retain the oracle cases. No migration or gate reset.

## Implementation record

Recorded on 2026-12-27 at `ee477fa`.

### Decision

No private optimization is prototyped or adopted. [IMP-10](RFC-IMP-10-snapshot-attribution.md) owns
the go/no-go decision and closed with no layout change. At 320 nodes the node map and the timeline
together account for 19.7 % of allocated bytes (7.8 % and 11.9 %), and at 40 nodes for 4.5 %. An
IMP-10 prototype allocated 21.8 % fewer bytes at 320 nodes while CPU and p50 stayed within
run-to-run variation. Copying is not dominant, and no candidate that only removes these copies has
a larger share to remove.

### Where a completion copies

A temporary probe printed the caller of each first write to shared timeline entries while a test
committed one successful completion. It was removed afterwards.

1. `collect_in_chain` or the CAS loop in
   [commit.rs](../../engine/runtime/src/engine/commit.rs) keeps revision k as `transition_base`.
2. [reduce_completion](../../engine/runtime/src/transition.rs) borrows revision k and builds the
   after-view in `into_snapshot`. This is the first copy. The view is dropped once the delta exists.
3. [persist_complete_plain](../../engine/runtime/src/engine/completion/policy.rs) applies the delta
   to its own handle of revision k with `materialize_owned`. That handle still shares its
   containers with `transition_base`, so this is the second copy.
4. The commit builds the durable delta from `transition_base` and the final view, then drops
   `transition_base`.

The volatile store copies once more only when another handle still holds revision k. In test builds
its event capture is such a holder.

The first consumer of a complete after-view is the completion policy, which settles the status and
the terminal state before the commit. The local runner materializes the delta for its workflow
metrics. A compensation job is not a `JobKind::Run`, so it takes `persist_complete_plain` and the
same steps. This part of the trace comes from the source, not from the probe.

### Why one application is not a local change

The reducer's after-view is not interchangeable with the materialized view. A delta carries appended
timeline entries only, and `apply_timeline_tail` can edit an entry through `update_last`. Reusing the
reducer's view would have to prove that both agree on every path, or change what stores persist.
The measured share does not justify that work.

### Oracle cases

[snapshot_sync_tests.rs](../../engine/runtime/src/transition/snapshot_sync_tests.rs) keeps the current
reducer as the oracle. A reader holds revision k while k+1 is committed. The borrowed, owned and
moving materializations give the same bytes, two reductions give the same delta, a rejected commit
leaves revision k stored, and the reader keeps its value. The cases cover a join, a retried
completion, a skip, compensation with and without a cancelled lifecycle status, and replay of
serialized deltas from a serialized view at every cut of a graph with a join. The patched PostgreSQL
journal keeps its own [PERF-17](RFC-PERF-17-durable-journal.md) tests and is not changed.

### Not measured

No paired campaign, full-view reader latency or post-drain memory was run, because there is no
candidate to compare. The cells above are the IMP-10 measurements at `4459660`.

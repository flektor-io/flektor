# RFC PERF-02 · Bound repeated work in graph completion

**Proposed · Runtime and Core · First priority for long stateless graphs**

## What one completion reads

[Completion policy](../../engine/runtime/src/engine/completion/policy.rs) uses
`reduce_with_pure`. The [reducer](../../engine/runtime/src/transition.rs) runs
`apply_pure_transition` and then `persist_snapshot_and_timeline`.
The [transition implementation](../../engine/runtime/src/engine/transition.rs) at lines 96–130
builds a planner, restores errors and timeouts from history, restores nodes and scans skip
reasons. Its restore timer starts after the timeline restoration and stops before skip reasons.
A low restore metric alone cannot exclude these costs.

[ExecutionView::node_outputs](../../engine/host-api/src/domain/state/snapshot/durable.rs)
at line 918 builds a map and clones each output object. [Planner accessors](../../engine/core/src/application/plan/plan_state.rs)
materialize owned output objects and graph-wide statuses. On persistence,
`sync_node_statuses` and `sync_node_outputs` iterate the supplied maps, excluding the
completing node, and compare existing outputs before replacing differences.
[Ownership work in CQ-1](RFC-CQ-1-runtime-memory-ownership.md) already covers snapshot sharing.
Sharing the snapshot leaves these explicit traversals in place.

There are two distinct status exports. [Core transition construction](../../engine/core/src/application/plan/transition.rs)
calls `self.planner.snapshot()` at line 172. Runtime then calls `advance_saga` with a
mutable kernel. Persistence calls `kernel.planner().statuses()` again at line 269 and
rebuilds the JSON object under `STATE_STATUSES`. Measure the frequency of changes between
these points. Reuse the first map only when the planner has not changed. Comparing two
fully built maps on every step would retain both construction costs. Even with reuse,
rewriting the entire JSON object can keep [journal accounting](RFC-PERF-03-volatile-accounting.md)
proportional to graph size. Test incremental status writes against the complete serialized
state, including a compensation that changes the planner between exports.

For completion i let Nᵢ be stored nodes and Bᵢ the JSON data cloned by `node_outputs`.
The extraction alone visits ΣNᵢ entries and copies ΣBᵢ data. A chain retaining one additional
constant-size output per step gives n(n−1)/2 prior outputs over n completions. An early large
output can be copied on every later step. Graph-wide status iteration adds work even when
the frontier is one node. This argument counts visits, independent of hash and tree lookup
costs. It does not predict a quadratic wall-clock curve for every workflow.

## Proposed sequence

1. Count extraction, timeline restoration, status export, equality checks and changed entries
   separately. Count attempted and committed transitions separately under revision conflict.
   Compare the plain and chained completion paths at equal committed work.
2. First remove redundant output materialization. Let the internal restore path read existing
   outputs from the current view until an update requires ownership. Scope borrows to reduction.
   Preserve the owned public planner methods. Measure whether a later conversion simply moves
   the copy into expression evaluation.
3. Track touched node IDs inside a reduction. Include indirect status changes, held outputs,
   skips, compensation and nodes first created by synchronization. Iterate those IDs for
   persistence. Keep full status information for terminal and history decisions until each
   consumer has an equivalent query. A missing change set requires full synchronization.
4. Only if restoration still dominates, evaluate a bounded per-execution planner projection.
   Rebuild on any mismatch in execution, run, generation, revision, definition or planning
   options. Publish after commit only. Discard on conflict, cancellation, migration or purge.
   A cache miss must always work from the authoritative view. Reject this stage if retained
   memory or contention offsets the benefit.

## Proof and exit criteria

Run both reducers from the same input in tests. Compare complete views, journal deltas,
ordered jobs, trigger records, history warnings, effects, errors and replay at every revision.
Include retries, reruns, fan-in, failed preconditions, lifecycle hooks and competing writers.
Inject a revision conflict after reduction and ensure speculative changes never escape.

Use 16, 64, 256 and 1024 nodes within limits, varying the first output independently of the
tail. Require zero copies of unchanged JSON during the optimized restore and synchronization
visits proportional to touched entries on eligible steps. Report residual full scans explicitly.
Keep each stage independently reversible. A faster chain with different replay or growing
resident state fails acceptance.

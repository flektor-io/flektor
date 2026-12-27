# RFC PERF-29 · Build one authoritative delta per graph completion

**Proposed · P0 · L · Runtime and Contracts · Both**

[Workflow performance roadmap](README.md#workflow-performance-roadmap) · [Measurements and experiment protocol](workflow-performance-measurements.md)

## Problem and evidence

In the first B39 memory round, growing from 40 to 320 nodes increased transition time
from 14.0 to 328.4 ms per execution. Name lookups rose from 3,626 to 160,997 and timeline
entries scanned from 1,076 to 43,099. Restoration alone took 10.68 ms at 320 nodes.
These are accumulated stage counters. They establish a scaling problem but do not isolate
the cost of copying. The 320-node allocation run requested 1,594 MB per execution and
peaked at 137 MB live in the process. The two quantities answer different questions.

Follow the normal successful graph path before investigating retries.

1. [The reducer](../../engine/runtime/src/transition.rs) constructs an after-view through
   [into_snapshot](../../engine/runtime/src/engine/transition.rs) and derives a delta.
2. [Completion policy](../../engine/runtime/src/engine/completion/policy.rs) materializes
   that delta, applies extension patches and settles the status, including compensation.
3. [Commit](../../engine/runtime/src/engine/commit.rs) builds the definitive delta against
   the original base. Its deltaBuildNanos starts too late to measure the first difference.

[TransitionDelta](../../engine/host-api/src/ports/execution/effects.rs) compares statuses
and outputs separately. [Projection](../../engine/host-api/src/ports/execution/transition.rs)
also calls [node_map_delta](../../engine/host-api/src/ports/execution/models.rs), which
visits both maps. For a simplified graph adding one node per completion, two differences
visit roughly 2 × sum(3i + i − 1) entries over steps i = 1..N. At 320 that is 410,240
visits before tree lookups or value comparison. This is a model, not a measured count.

## Ownership and dependencies

[IMP-10](RFC-IMP-10-snapshot-attribution.md) owns detachment attribution.
[REF-01 in PR 36](https://github.com/flektor-io/flektor/blob/12b2a4fb3d356792e3c426388b6a52017ee2219b/docs/RFC/RFC-REF-01-incremental-snapshots.md)
owns the container experiment. Share its oracle and counters. This RFC owns the number
of differences and the keys they visit. Keep the existing sharing from
[CQ-1](RFC-CQ-1-runtime-memory-ownership.md) and [PERF-14](RFC-PERF-14-planner-inputs.md).
Do not reopen the planner cache from [PERF-02](RFC-PERF-02-transition-state.md).

## Experiment sequence

1. **First task** — Count both differences, keys inspected, actual changes, materializations,
   timeline suffix lengths and exclusive time under the execution lane. Compare probe cost
   with the unmodified binary. Test one successful completion and one late status change.
2. Keep the public reducer unchanged. Return the candidate view through a private completion
   path. Preserve the first validation point for identity, policy snapshots, timeline prefix,
   timestamp and boundary. Apply late policy and incident changes before deriving one final
   delta. Keep the existing path for unsupported mutations and fresh CAS retries.
3. Measure this alone. If global comparison still dominates, record touched keys including
   deletions, newly ready nodes, skipped nodes, held outputs and late policy writes. Sort
   deterministically. Target work proportional to changed keys times lookup cost plus
   changed bytes. Require full comparison when tracking is incomplete.

## Acceptance and rollback

Use the [snapshot synchronization tests](../../engine/runtime/src/transition/snapshot_sync_tests.rs).
Compare canonical views, typed errors, effects, receipts and replay at every revision.
Include a retained old reader, failed commit, retry, compensation and cancellation. Run both
stores with chains disabled before testing [PERF-30](RFC-PERF-30-chain-persistence.md) or [PERF-32](RFC-PERF-32-volatile-segments.md). Require the shared performance
threshold on a large graph and unchanged small-graph behavior. Reject a faster first pass
that moves the cost to materialization. Revert each private step separately. No API,
serialization or migration change.

## Campaign result

**REJECTED for materialization reuse alone.** Five alternating pairs on 924ffd4
reduced 320-node unpaced B39 p50 by 11.1%. With ordinary destination spacing
the median changed by +0.2%. Retain the original path. A future combined design
must preserve early validation and reduce full scans as well as copying.

See the [campaign measurements and limitations](../analysis/workflow-performance-campaign.md#perf-29).

### Host experiment

**Below target for direct handoff.** Skipping both the intermediate delta and its
materialization saved 19.8% p50 and 24.8% allocated bytes at 320 unpaced nodes. The 520
successful completion comparisons matched. Final diffing still scans the view.

See the [measurements and limits](../analysis/workflow-performance-integrated.md#perf-29).

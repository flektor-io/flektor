# RFC PERF-02 · Bound repeated work in graph completion

**Implemented · Runtime and Core · Output copies, status export, and touched-node sync done; planner cache not adopted**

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

## Measurements

### Output materialization

`TransitionKernel::with_changed_outputs_only` reports only the outputs written since the previous
transition, and `Planner::restore_sharing_outputs` shares the snapshot's outputs and copies one only
when an expression reads it. Callers that discarded the outputs of `Planner::snapshot` now export
statuses alone. A property test drives the complete and changed-only kernels over the same generated
graphs and compares outputs, statuses, terminal status, and timeline entries after every step.

B39 `decision_stages`, 10,240 response bytes, 25 samples, 5 warmup executions, on the owner's M5
MacBook. Values average alternating runs (three baseline, two candidate); workload digests match.

| Nodes | Bytes per execution | Blocks per execution | Process CPU | p50 end to end |
| ---: | ---: | ---: | ---: | ---: |
| 40 | 120.3 MB → 117.6 MB (−2.3 %) | 613,845 → 603,310 (−1.7 %) | 81.7 ms → 82.5 ms | 78.9 ms → 79.2 ms |
| 80 | 288.9 MB → 278.2 MB (−3.7 %) | 1,554,704 → 1,517,052 (−2.4 %) | 178.6 ms → 178.2 ms | 151.7 ms → 154.6 ms |
| 160 | 770.3 MB → 722.9 MB (−6.2 %) | 4,402,607 → 4,212,188 (−4.3 %) | 387.3 ms → 384.3 ms | 319.4 ms → 324.4 ms |
| 320 | 2,291.4 MB → 2,080.6 MB (−9.2 %) | 13,450,979 → 12,805,250 (−4.8 %) | 909.1 ms → 888.7 ms (−2.2 %) | 614.5 ms → 617.0 ms |

Allocated bytes fall with graph length as expected. End-to-end latency does not improve, so output
copies were not its limiting cost.

### Blob reference collection

A CPU profile showed a cost that this RFC had not listed. Before every reduction,
`materialize_owned_view_outputs` serialized each node definition to find which outputs it references,
so that referenced blobs could be hydrated. That work is proportional to the whole definition on
every commit, and it ran even when no output was a blob. The Runtime now looks for the blob marker in
the stored outputs first and collects references only when one is present. An output without the
marker can never be a blob reference, so the result is unchanged.

Sequential B39 lane, against the previous stage (two alternating runs each):

| Nodes | Bytes per execution | Blocks per execution | Process CPU | p50 end to end |
| ---: | ---: | ---: | ---: | ---: |
| 40 | 117.5 MB → 111.2 MB (−5.4 %) | −10.2 % | 82.2 ms → 82.2 ms | 79.7 ms → 81.6 ms (+2.4 %) |
| 80 | 277.6 MB → 253.1 MB (−8.8 %) | −15.7 % | 178.3 ms → 176.3 ms (−1.1 %) | 155.1 ms → 157.9 ms (+1.8 %) |
| 160 | 725.3 MB → 627.6 MB (−13.5 %) | −22.6 % | 386.9 ms → 364.1 ms (−5.9 %) | 323.8 ms → 324.7 ms (+0.3 %) |
| 320 | 2,079.3 MB → 1,706.7 MB (−17.9 %) | −28.5 % | 887.0 ms → 806.0 ms (−9.1 %) | 618.6 ms → 636.1 ms (+2.8 %) |

The sequential p50 rises slightly although the transition stage falls from 290 ms to 189 ms at 320
nodes. Stages whose code did not change also became slower in those runs. The cause was not isolated;
a lightly loaded laptop that lowers its clock is one possible explanation.

The concurrent `decision_load` lane compares both stages of this RFC with the starting point: 160
nodes, 64 clients, 60 offers per second, 1 ms HTTP latency, 30 seconds, three alternating runs each,
with allocation counting enabled in both binaries.

| Metric | Before | After |
| --- | ---: | ---: |
| Throughput | 4.31–4.34 per second | 6.13–6.15 per second (+42 %) |
| p50 end to end | 14.5–14.7 s | 10.3–10.4 s (−30 %) |
| p99 end to end | 21.0–21.1 s | 14.2–14.8 s (−31 %) |

### Status export and touched-node synchronization

The planner records the ID of each node whose status changes after a restore. Persistence visits only
those nodes, the held output, and the written outputs. `TransitionKernel::without_statuses` skips the
first status map, and terminal decisions read the planner directly. The second map is gone as well:
the stored status object is compared in place and only the entries that differ are written.

Two full scans remain on each step:

- Restoration visits every stored node to load its status.
- The stored status object is compared with every planner status. The comparison allocates nothing,
  and it corrects an object that another writer left out of date.

A property test drives random graphs with failures, skips, pauses, and compensation, and compares the
persisted nodes and status object with the complete planner state after each step. A second test starts
from an out-of-date status object. A third checks that a chain step reports two changed nodes at 16,
64, 256, and 1,024 nodes.

B39 `decision_stages`, 10,240 response bytes, 20 samples, five alternating pairs against commit
`25ffa00`, on a Ryzen 7 7700X with Windows 11. Values are medians and workload digests match.

| Nodes | Bytes per execution | Blocks per execution | Transition stage | Restore stage | p50 end to end |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 111.2 MB → 110.8 MB (−0.4 %) | 541,213 → 531,265 (−1.8 %) | 13.7 ms → 12.9 ms | 0.36 ms → 0.17 ms | 108.5 ms → 108.3 ms |
| 160 | 628.0 MB → 617.3 MB (−1.7 %) | 3,284,989 → 3,104,116 (−5.5 %) | 107.2 ms → 99.8 ms | 4.86 ms → 2.12 ms | 391.9 ms → 391.0 ms |
| 320 | 1,684.7 MB → 1,659.1 MB (−1.5 %) | 8,899,446 → 8,344,549 (−6.2 %) | 351.5 ms → 289.4 ms | 18.8 ms → 7.7 ms | 767.9 ms → 774.5 ms |

In the first pair at 320 nodes, lookups by node name fell from 626,786 to 162,264. The ranges
of block counts and restore time do not overlap between the two versions at any size. The transition
ranges do overlap: at 320 nodes they are 316–364 ms before and 272–320 ms after. End-to-end latency
does not improve, so this work was not its limiting cost.

### Decision on the planner projection

Stage 4 is not adopted. Restoration takes about 3 % of the transition stage at 320 nodes (7.7 ms of
289 ms) and about 1 % at 40 nodes, so it does not dominate. A cache would add retained memory and
invalidation rules to save that share. Reopen it if a workload shows restoration as the main part of
the transition stage.

### Validation of the status export change

Linux container, all features, service tests enabled, base `3f7ecf7`. The library suites of Core and
Runtime passed. The integration suites ran 685 tests in 96 binaries: 634 passed, 32 failed, and 19
were ignored. One failure was a fixture port that LocalStack did not publish, and that test passed
alone. Every other failing binary also fails at the base revision without this change. Their causes
are missing Landlock support in the local kernel, a Docker endpoint that the container provider does
not accept, and service fixtures that no longer match the current contracts.

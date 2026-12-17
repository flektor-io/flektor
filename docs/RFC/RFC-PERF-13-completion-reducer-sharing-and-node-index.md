# RFC PERF-13: Shared inputs in the completion reducer and an indexed node lookup

**Status:** Proposed 2026-11-29. The owner deferred implementation to the final P4 queue on
2026-12-04. WP1 can start when that queue opens. WP2 and WP3 were waiting for the PERF-10
lanes, which were recorded on 2026-11-30 at 40–160 nodes (CPU per execution slope `k = 1.75`); they
can start once DUR-02 WP2 lands. WP4 was added on 2026-11-30 from a source review of planner setup
on the node run path. WP3 step 1 (shared output handles from `node_outputs()`) was separated on
2026-11-30 so it can be measured before the restore API change. WP5 was added on 2026-12-05 from the
source recheck in the [release performance analysis](../analysis/release-performance-bottlenecks.md).
On 2026-12-12 a `sample` profile of the B39 120-node `decision_load` cell at `96e8d252f` put this
RFC's targets (transition, planner setup, `node_outputs`, `rebuild_index`, and output reference
collection) under 0.5% of on-CPU samples, against 37% for full view clones and their shard lock on
load. The deferral stands; [PERF-12 WP13](RFC-PERF-12-large-workflow-commit-costs.md) addresses the
load clones first.

**Scaling note (2026-12-14):** the [scaling analysis](../analysis/workflow-and-concurrency-scaling.md)
confirms that WP2–WP5 remove terms that are O(N) per activation and O(N²) per execution, and that
allocation already grows faster than node count (6.5× the bytes for 3× the nodes between 40 and 120
nodes in the PERF-16 in-process lane). The 0.5% share above was measured at 120 nodes only.
[PERF-21](RFC-PERF-21-scaling-curves.md) WP1 measures 320 and 1,000 nodes; if these terms exceed 5%
of on-CPU samples there, this RFC leaves the final queue.

**WP1 status (2026-12-07):** implemented. `Job::node_spec_ref` returns a borrowed `NodeDefinition`
for hooks and known nodes and an owned one only for compensation jobs and nodes absent from the
definition; the completion policy uses it for the `node_finished` label. `node_spec` is now
`node_spec_ref(..).into_owned()`, so its callers and results are unchanged. No timing was measured:
the removed clone is one node definition per completion, and a measured effect belongs to WP2, which
removes the remaining lookups.

**Gate check (2026-12-15):** the profile at 320 and 1,000 nodes
([record](../analysis/measurements/2026-12-15-perf-13-gate-320-1000-nodes.md)) puts this RFC's
terms at 4.18% and 7.42% of on-CPU samples. The 5% gate is met at 1,000 nodes only, and the most
the work could remove there is 7.4% of CPU.

**WP5 status (2026-12-15):** implemented in part, the two terms that need no new compiled state
([record](../analysis/measurements/2026-12-15-perf-13-wp5-reference-walk-and-index.md)). The node's
output references are collected from the borrowed input object (`collect_node_output_refs_in_map`,
doc-hidden) instead of a clone, and a new planner starts with an index built in O(1) for all-pending
nodes instead of one `rebuild_index`; the restore paths keep their single rebuild, which also repairs
the one status write that bypasses the index (node-test upstream fixtures). Planner construction falls
88% at 320 nodes and 94% at 1,000, `prepare` 18% at 1,000 nodes, and CPU per execution 5% at 1,000
nodes. Storing the referenced set per compiled node is not done: it needs a field on the persisted
workflow definition or a new cache. WP2–WP4 are not started; after WP5 the remaining terms are about
4.5% of on-CPU samples at 1,000 nodes (`node_outputs` 2.5% and the restore walk), below the 5% gate.

**Priority:** **P4 (lowest)** for the comprehensive review and credit decision adoption series. The
owner deferred this RFC on 2026-12-04 until all other RFC work is complete.

**Owners:** `engine/runtime/src/engine/transition.rs`, `engine/runtime/src/engine/core.rs`,
`engine/runtime/src/engine/completion/policy.rs`, `engine/application/src/plan/plan_state.rs`,
`engine/domain/src/state/snapshot/durable.rs`, `engine/domain/src/workflow/document/model.rs`,
`engine/runtime/src/engine/wiring.rs`, `engine/application/src/plan/planner.rs`. The runtime owner
reviews it.

**Source analysis:** [Performance and algorithms](../analysis/comprehensive-review/performance-and-algorithms.md)
(PA-01, PA-02, PA-R1 to PA-R3).

**Code baseline:** `2834d8f4` (2026-11-29).

**Dependencies:** [PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) lanes B39–B41 for before
and after; [PERF-12](RFC-PERF-12-large-workflow-commit-costs.md) WP1 attribution names these stages;
[DUR-02](RFC-DUR-02-typed-node-status-source.md) WP2 first, because both edit the reducer.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), PERF-08, PERF-09, and PERF-12. Planner decisions, traces, and
results must be identical; every change has a differential test.

## Summary

Three per-activation terms grow with workflow size and are not yet named in PERF-12:

- `apply_pure_transition` deep-copies `variables` twice, `config`, `event`, and `context`, and calls
  `ExecutionView::node_outputs()`, which clones every `Arc<JsonMap>` output into a
  `HashMap<String, JsonMap>`. `reduce_with_pure` runs it on every completion from the completion
  policy and the local runner. With 100 nodes and 50 KB outputs this moves about 5 MB per late
  activation (an estimate from the code path).
- `node_spec_for_job` scans `definition.nodes` linearly and clones the full `NodeDefinition`; it runs
  in `handle_run`, `hook_run`, `wake`, and twice in the completion policy, one of which only computes
  the metrics label passed to `Metrics::node_finished`.

A third term sits on the node run path. Before running each node, `Engine::new_planner_for_view`
([`engine/runtime/src/engine/wiring.rs`](../../engine/runtime/src/engine/wiring.rs)) builds a new
planner from the execution view. It deep-copies `variables`, `extensions_state`, `config`, `event`,
and `context`, and scans the whole timeline four times (`weighted_choices_from_timeline`,
`failure_route_choices_from_timeline`, `restore_timeline_errors`, and `restore_timed_out_nodes`)
plus every node for skip reasons. The timeline grows by at least one entry per activation, so each
scan is O(N) per activation. Node outputs on this path are already restricted to the referenced
nodes (`referenced_nodes` in
[`engine/runtime/src/engine/execution/node/run.rs`](../../engine/runtime/src/engine/execution/node/run.rs)),
but they are still deep-copied from their shared handles. A planner is therefore rebuilt twice per
activation, once to run the node and once in `apply_pure_transition` to reduce its completion.

## Goals and non-goals

Goals:

- O(1) node lookup and no full node clone on the activation path.
- No deep copy of event, context, config, variables, or outputs per completion.
- No timeline or all-node scan in planner setup per activation.
- Contribute to PERF-12's goal: a p50 slope below 1.2 between 40 and 160 nodes.

Non-goals:

- Changing persisted formats or trace content.

## Decided design

### WP1. Metric label without a clone (quick win)

Compute the `node_finished` label from the job's node reference or an index lookup that borrows the
definition. No measurement gate; covered by existing metrics tests.

### WP2. Indexed, shared node definitions

Build a `HashMap<NodeName, usize>` once per validated document (or reuse the compiled `by_name`
index) and store nodes as `Arc<NodeDefinition>`. Represent compensation input overrides as an overlay
consulted during input resolution instead of mutating a cloned definition.
`WorkflowDocument::node` uses the same index.

### WP3. Borrowing planner restore

Step 1, added 2026-11-30 from the [release performance analysis](../analysis/release-performance-bottlenecks.md):
`NodeState.output` is already an `Arc<JsonMap>`, but `ExecutionView::node_outputs()` returns
`HashMap<String, JsonMap>` through `node.output.as_ref().clone()`, a deep copy of every output on
each completion (`transition.rs`, the completion policy) and on start-control and rerun paths.
Returning shared handles and passing them to the planner removes the output term, which grows with
the total output bytes of the execution, without changing the planner's state model or the other
copies listed in WP4. Measure it alone, with the WP3 differential test, before the rest of WP3.

Step 2. Change the planner restore API to accept `Arc<JsonMap>` for event, context, and config, outputs as
`Arc<JsonMap>` handles (or an iterator over the view), and variables once. Remove `node_outputs()`
from the activation path.

### WP4. Planner setup without timeline scans or environment copies

Share the planner setup inputs between `new_planner_for_view` and `apply_pure_transition`, and make
them O(changed) per activation:

- Pass event, context, config, variables, and extension state as shared handles, copying on write
  only where the planner mutates them.
- Keep weighted choices, failure-route choices, timeline errors, timed-out nodes, and skip reasons
  as indexes maintained when the timeline is appended, instead of deriving them by scanning the
  timeline and all nodes on every activation. The index lives in the in-memory execution view and is
  rebuilt from the timeline when a view is loaded from durable storage, so persisted formats do not
  change.
- Pass referenced outputs as `Arc<JsonMap>` handles rather than copies, using the WP3 restore API.

The differential test for WP3 also covers WP4: both setups must produce identical planner state on
every fixture workflow and on the PERF-10 generator for 1,000 seeds, including workflows with
weighted routing, failure routes, timeouts, and skipped nodes.

### WP5. Precomputed output references and a single index rebuild

Two further per-activation terms, verified in source on 2026-12-05:

- `NodeRun::prepare` ([`engine/runtime/src/engine/execution/node/run.rs`](../../engine/runtime/src/engine/execution/node/run.rs))
  calls `ReferenceSet::collect_node_output_refs(&Value::Object(node.input.clone()))` on every
  activation. It clones the node's input object and walks it to find the referenced node outputs,
  although the node input is fixed by the validated definition. Compute the referenced node set once
  per node when the workflow is compiled and store it with the compiled node in `CompiledWorkflow`
  ([`engine/application/src/plan/types.rs`](../../engine/core/src/application/plan/types.rs)), so the
  run path borrows it. Compensation input overrides (WP2) must produce their own reference set,
  computed when the overlay is built.
- `Planner::from_compiled` ([`engine/application/src/plan/planner.rs`](../../engine/core/src/application/plan/planner.rs))
  fills the status vector and calls `rebuild_index()`; the restore that follows on both planner paths
  (`restore` and `restore_from_nodes` in
  [`engine/application/src/plan/plan_state.rs`](../../engine/core/src/application/plan/plan_state.rs))
  sets statuses and calls `rebuild_index()` again. Skip the first rebuild when a restore follows, or
  construct the planner directly from restored statuses. Each rebuild is O(N), so this halves an
  O(N²)-per-execution term without changing planner state.

The differential test compares the referenced node sets from the walk and from the compiled set on
every fixture workflow, including expressions in nested objects, arrays, and compensation overrides,
and the PERF-10 generator at 1,000 seeds. The WP3 differential test covers the index change.

## Validation

- Differential test: old and new reducers on every fixture workflow and the PERF-10 generator for
  1,000 seeds produce identical planner decisions, timelines, and results.
- PERF-10 B39/B40 at 40, 80, 120, 160 nodes before and after; DHAT allocations per activation.
- `./scripts/check.sh affected flektor-runtime flektor-application flektor-host-api`, `loom`, full check.

## Compatibility and performance impact

Internal APIs only. Expected reduction in bytes copied per activation from O(N + bytes) to O(changed).

## Risks and mitigations

- **Shared handles mutated later.** Planner state that must be owned is copied on write only where it
  changes; the differential test detects divergence.

## Rollback

Revert per WP.

## References

- [`engine/runtime/src/engine/transition.rs`](../../engine/runtime/src/engine/transition.rs)
- [`engine/runtime/src/engine/core.rs`](../../engine/runtime/src/engine/core.rs)

# RFC PERF-23: Readiness, input-plan, and queue algorithms at scale

**Status:** Closed 2026-12-16 (proposed 2026-12-14). WP5 done: the PERF-21 WP4 curve put 8.5 ms in every
receive at 100,000 delayed jobs, and the due-time index made receive latency flat in the number of
delayed jobs ([measurement](../analysis/measurements/2026-12-16-perf-23-wp5-due-time-index.md)).
WP1 did not meet its gate: the PERF-21 WP2 join curve counts readiness work linear in the join
width (2k+1 candidates and 2k edges at k up to 1,000). A sample profile of the 320 and 1,000 node
cells then put the WP1, WP2, WP3, WP4, and WP6 terms at 0.00% to 0.28% of on-CPU samples
([measurement](../analysis/measurements/2026-12-16-perf-23-gate-wp1-wp4-wp6.md)), so those five
work packages are rejected by measurement and the RFC closes with WP5 as its only product change.

**Priority:** **P2, gated.** None of these terms is in the top samples of the 120-node release cell;
each matters at larger workflows, wider joins, or more delayed jobs.

**Owners:** `engine/core/src/application/plan` (readiness, planner, preconditions),
`engine/runtime/src/local/volatile/job_queue.rs`, `connectors/data-validation`. The Core and Runtime
owners review.

**Source analysis:** [How execution cost scales with workflow size and concurrent executions](../analysis/workflow-and-concurrency-scaling.md),
findings S7–S9, wide joins, and C2–C4.

**Code baseline:** `35ba18dd8` (2026-12-14). Recheck symbols before implementation.

**Dependencies:** [PERF-21](RFC-PERF-21-scaling-curves.md) WP1, WP2, and WP4;
[PERF-13](RFC-PERF-13-completion-reducer-sharing-and-node-index.md), which owns planner restore and
node lookup; [PERF-19](RFC-PERF-19-per-invocation-setup-costs.md) for the schema fingerprint.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md) and the readiness, planner, and queue modules. Scheduling order,
matched-trigger records, skip reasons, journal entries, and replay must be identical. Each WP lands
with a differential test against the current algorithm.

## Summary

The readiness algorithm is incremental, but a join re-evaluates its whole formula on every
predecessor completion (O(k²) per join), the cached input plan is chosen by deep equality of the
node input, preconditions are compiled on each evaluation, the volatile queue scans all delayed jobs
on each wait, and the schema cache is searched linearly with deep schema comparison.

## Decided design

### WP1. Pending-predecessor counters for joins

At compile time, mark each readiness formula whose leaves are all status conditions without a
`match` predicate, and record its predecessor count. During an execution, keep a per-join counter
in planner state, decremented when a predecessor reaches the required status, and evaluate the full
formula only when the counter reaches zero. Formulas with predicates, `Any`, or nested mixes keep
the current path. The counter is derived state: it is rebuilt from node statuses on restore, so no
persisted format changes. Acceptance: PERF-21 WP2 readiness evaluations per join linear in k.

**Gate not met (2026-12-16).** The [PERF-21 WP2 curve](../analysis/measurements/2026-12-15-perf-21-wp2-join-width-curve.md)
shows 2k+1 candidates, 2k edges, and no index rebuild per execution at k = 10, 100, and 1,000, so
the evaluations already grow linearly with the join width; the super-linear time of that lane is in
the persist phase. The counters count examinations, not their cost, and no profile of the
1,000-wide case isolates `trigger_satisfied`, so the WP stays unstarted until such a profile shows
the term.

### WP2. Input-plan identity

Replace `node.spec.input == spec.input` in `resolve_values_with_function_resolution` and
`dependency_names` with a pointer comparison of the `Arc<NodeDefinition>` held by the compiled
workflow, falling back to equality only for overlays such as compensation inputs. Stop cloning
`spec.input` into `raw_input_map` when the cached plan is used.

### WP3. Compiled preconditions

Compile each precondition once with the node's input plan and evaluate the compiled form in
`failed_precondition`, instead of cloning the condition object into a `Value` and evaluating it from
source each time.

### WP4. Values-only input resolution

On the flow-control admission path, `NodeRun` calls `resolve_input`, which also builds a full
execution snapshot it does not use. Add a values-only resolution for that path.

### WP5. Due-time index in the volatile queue

**Done 2026-12-16.** `QueueState` keeps each execution's jobs in an arrival-ordered map split into
immediate jobs and a due-time index, plus queue-level sets of the executions that hold an immediate
job and of each execution's earliest timer. `earliest_due_at` is the first element of that set, the
aged lookup is keyed by the job's arrival sequence, the age key uses the typed `TransitionId`, and
the separate `due_at` map and its lock are gone. A frozen copy of the previous algorithm
(`legacy_reference.rs`) checks order, delivery, and due times on random schedules.

Keep delayed jobs in an ordered index by due time next to the existing map, so `earliest_due_at` is
O(log D) instead of a minimum over all values, and replace the linear `position` in
`oldest_aged_ready` with a keyed lookup. Use the typed transition id as the key instead of
`transition_id.to_string()`. Acceptance: PERF-21 WP4 receive latency flat in D.

### WP6. Indexed schema cache

Key `CompiledSchemaCache` by fingerprint in a map, comparing the full schema only on fingerprint
collision, instead of a linear search over a `VecDeque` with deep comparison. Keep the LRU bound.

## Validation

- Differential tests: old and new readiness, input resolution, and precondition results on every
  fixture workflow and the PERF-10 generator at 1,000 seeds, plus generated joins with k up to
  1,000 mixing status-only and predicate leaves; queue order and due times against the current
  implementation on random schedules.
- PERF-21 curves before and after for the WP's axis.
- `./scripts/check.sh affected flektor-core flektor-runtime`, `loom` for queue changes, full check.

## Compatibility and performance impact

Internal only: no persisted format, contract, or error code changes. Matched-trigger records stay
byte-identical.

## Risks and mitigations

- **Counter drift on retry, rerun, or compensation.** Counters are derived from statuses and rebuilt
  on every restore; the differential test covers reruns and compensation.
- **Pointer identity after definition reload.** Fall back to equality when pointers differ.

## Rollback

Each WP is independent and reverts on its own.

## References

- [Scaling analysis](../analysis/workflow-and-concurrency-scaling.md)
- [Release performance analysis](../analysis/release-performance-bottlenecks.md)

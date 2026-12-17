# RFC PERF-04: Worker, per-attempt, graph and metrics paths

**Status:** implemented 2026-11-16 in code commit `2526384` (WPs 1, 2, 4, and 5). WP3 was
rejected before implementation because B19's `CountingRecorder` baseline does not exercise the
OTLP registry path. B18 met its timing and allocation targets. B17's aggregate process allocation
target was not met and does not isolate attempt allocations; no allocation reduction is claimed.
Focused tests passed (130 tests across six commands). Validation remains pending on CI:
`./scripts/check.sh docs` (Windows has no Python), `./scripts/check.sh api` (Windows has no
`cargo-public-api 0.52.0`), and `./scripts/check.sh` (Windows disk guard has no Python).

**Owners:** `transport` (worker broker), `engine/runtime` (executor, local runner),
`engine/application` (planner), `engine/domain` (workflow graph, `desugar`),
`infrastructure/telemetry` (OTLP recorder).

**Source analysis:** [Algorithmic performance review](../analysis/algorithmic-performance.md), sections 1
(readiness graph), 3 ("Execution snapshots and input materialization", "Readiness scheduling"),
5 ("Worker broker"), and 6 ("Telemetry registration").

**Code baseline:** commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`, clean tree.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) lanes B12, B17, B18, B19 need
"before" measurements first. Independent of PERF-01/02/03.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md) (imports at module top, AAA tests, typed errors, no
unjustified clones/locks), [ARCHITECTURE.md](../../ARCHITECTURE.md), and for any public item
[feature 24](../features/24-versioning-compatibility-and-contracts.md). Run `git status --short`
first. One commit per work package (WP).

## Summary

- WP1: parse the activation task once per activation instead of once per candidate worker, and
  take the pending-activation lock once.
- WP2: remove the deep clones of the node and its input that every execution attempt performs.
- WP3: cache metric handles in the OTLP recorder, keeping the workflow-label cardinality guard
  correct.
- WP4: hoist per-target recomputation in `desugar` for weighted edges.
- WP5: stop deep-cloning every node in `detect_cycle` / `reachable_from_entry`; make cycle
  detection iterative and deterministic.

## Evidence (verified in source)

### E1: the broker parses the same task once per candidate worker

[`transport/src/engine_service/engine_worker/broker.rs`](../../hosting/src/transport_impl/engine_service/engine_worker/broker.rs),
`activate_once_with_intent`: under `self.sessions.lock().await` it runs
`sessions.iter_mut().filter(|(worker_id, session)| ... worker_matches_activation(session, request,
intent.deployment_pin.as_ref())).min_by(load, then worker_id)`. The free function
`worker_matches_activation` begins with cheap checks and then executes
`let task = serde_json::from_slice::<serde_json::Value>(&request.task).ok();` for every session
that survives the cheap checks, and reads `operatorKind` / `operator_kind` / `operation`, or
`workflowId` / `workflow_id`, from it. For `Ws` candidates and a task of `Bt` bytes the parsing is
`O(Ws * Bt)` inside the sessions lock (no `.await` is held; the block is synchronous). The pending
registration then locks `self.pending` twice: `contains_key(&intent.activation_id)` and, after
other awaits, `insert(..)` (two separate acquisitions).

### E2: each execution attempt deep-clones the node and its input several times

[`engine/runtime/src/execute/executor.rs`](../../engine/runtime/src/execute/executor.rs):

```rust
pub async fn resolve_input_for_attempt_with(planner, node: &NodeDefinition, delivery,
        snapshot, cache_control, context) -> Result<ResolvedInput, CoreError> {
    let raw = Value::Object(node.input.clone());                       // copy 1
    let references = ReferenceSet::collect_secret_refs(&raw);
    let scope = Arc::new(delivery.open(references, context).await?);
    let mut materialized = node.clone();                               // copy 2 (whole node)
    materialized.input = materialize_secret_map(&node.input, &scope);  // copies 3-4
    ...
    let input = planner.resolve_input_with_generation(&materialized, snapshot, generation)?;
    let mut input = prepare_input(input, Arc::new(node.clone()));      // copy 5 (whole node)
```

`materialize_secret_map` does `Value::Object(input.clone())` and then rebuilds the value through
`materialize_secret_value` (another full copy). All five happen even when the node has no secret
reference. Callers already hold the node as `Arc<NodeDefinition>` in most paths
(`ScheduledNode.spec: Arc<NodeDefinition>`, `local/runner.rs`, `engine/execution/node/run.rs`),
and `Planner` nodes store `spec: Arc<NodeDefinition>`. `execution_snapshot_for` is called once per
attempt by `resolve_input_for_attempt` and copies `event`, `context`, `config`, `variables`,
`extensions_state` and a `String`-keyed status map for all `V` nodes; `ExecutionSnapshot` fields are
owned public maps (`engine/domain/src/node/input.rs`), a public shape consumed by operators.

`Planner::resolve_values_with_generation` additionally deep-compares `node.spec.input == spec.input`
(twice, in `resolve_values_with_generation` and `dependency_names`), clones `spec.input`
(`raw_input_map`), and clones every referenced upstream output into a `HashMap<String, Value>` for
`Env.outputs` (`Env` borrows `&HashMap<String, Value>`).

### E3: `ready_scheduled_for` "clones" an `Arc`

`readiness_formula.rs` does `self.graph.node(id).map(|node| node.spec.clone())`; `Node.spec` is
`Arc<NodeDefinition>` (`plan/types.rs`), so this is a reference-count increment, not a deep copy.
The analysis document's wording ("clones candidate node specifications") overstates it. The
`ReadyNodeSet::new(V)` allocation is `ceil(V/64)` words per call (128 words at `V = 8,192`).
Neither is a finding. **Excluded.**

### E4: metrics handles are registered on every emission

`metrics::counter!(name, "resource" => resource.to_string()).increment(1)` (for example
`Metrics::engine_fencing_rejection` in `engine/ports/src/telemetry/metrics.rs`) evaluates
`Recorder::register_counter` at each call. The OTLP recorder
([`infrastructure/telemetry/src/metrics.rs`](../../infrastructure/telemetry/src/metrics.rs))
implements it as `self.register(key, MetricKind::Counter).map(|series|
Counter::from_arc(Arc::new(CounterHandle(series))))`, and `MetricRegistry::register` runs
`SeriesKey::try_from(key)` (allocates `name` and every label, sorts labels, applies
`WorkflowLabelGuard::global().label(..)` which takes its own mutex), `MetricCatalog::get`, locks
the global `Mutex<HashMap<SeriesKey, Arc<MetricSeries>>>`, and allocates an `Arc` handle. The
recording path itself (atomics, `partition_point` for histograms) is already lock-free. The
workflow label guard (`engine/ports/src/telemetry/label_guard.rs`) is stable for admitted ids
(`label` returns the id itself forever once admitted) but returns `"other"` for ids that arrive
after capacity is reached, and `set_capacity` can later admit them: a mapping to `"other"` is not
permanent.

### E5: `desugar` recomputes arms and digest per target for weighted edges

[`engine/domain/src/workflow/document/edges.rs`](../../engine/host-api/src/domain/workflow/document/edges.rs),
`desugar`: inside `for target in targets`, the `if let Some(arms) = weighted_arms(&edge.to) && ...`
condition recomputes `weighted_arms` (allocates `Vec<(String, u64)>`) for every target, and
`attach_weighted_marker(.., &edge.digest())` recomputes `Edge::digest` (serialize, canonicalize,
SHA-256 of the whole edge) for every target. For a weighted `any` group with `m` arms there are
`m` targets, so `O(m^2)` time and allocation, plus `O(m^2)` marker content (each marker embeds
all `m` arms; that output shape is existing behavior).

### E6: graph traversal wrappers clone every node; cycle detection is recursive and order-random

[`engine/domain/src/workflow/graph/readiness.rs`](../../engine/host-api/src/domain/workflow/graph/readiness.rs):

- `reachable_from_entry` and `detect_cycle` take `&[&NodeDefinition]`, then
  `nodes.iter().map(|node| (*node).clone()).collect::<Vec<_>>()` solely to call
  `adjacency(&[NodeDefinition], ..)`. Production caller of `detect_cycle`:
  `engine/domain/src/workflow/graph/diff/compare.rs` (`DefinitionDiff` validation).
- `reachable_from_adjacency` does `visited.insert(current.to_owned())` before checking membership,
  allocating a `String` for every dequeued entry including duplicates.
- `detect_cycle_in_adjacency` iterates `graph.keys()` of a `HashMap` (random iteration order) and
  `visit` is recursive (depth up to the longest dependency chain; `MAX_NODES = 8,192`), allocating
  two `String`s per node. Which node is reported when several cycles exist therefore varies between
  runs. `DeepValidator::collect` (`engine/application/src/validate/deep.rs`) reports that node in
  the `cycle_detected` issue path.

## Goals and non-goals

Goals: remove the copies named above; keep observable results identical except where this RFC
states otherwise (WP5 determinism).

Non-goals: changing `ExecutionSnapshot`'s public shape or contents; changing `Env`; changing how
workflow statuses are evaluated; changing the `$flektorWeighted` marker content or the
`weighted` edge semantics.

## Decided exclusions

1. `execution_snapshot_for` cost and `ExecutionSnapshot` ownership (E2, last paragraph). It is a
   public type whose owned maps are read by operators; wrapping fields in `Arc` or restricting
   `node_statuses` changes a public contract and requires a consumer inventory of
   `ResolvedInput.snapshot` across connectors and the TypeScript bridge. Not changed here; B17
   records the remaining per-attempt cost so a later RFC can decide.
2. `referenced_values` clones (`Env.outputs` is `&HashMap<String, Value>`). Changing `Env` is a
   public expression-API change. Not changed.
3. Readiness `Arc` clone and bitset allocation (E3). Not findings.
4. Per-delivery double `load_for_delivery` in `worker/loop.rs`. Needs the durable store contract
   (RFC PERF-02 territory); not changed.
5. `TransitionDelta::from_transition` deep node comparison. Needs an authoritative changed-node
   set; not changed.

## Decided design

### WP1. Broker: parse once; lock once

In `activate_once_with_intent`, before taking `self.sessions`, compute

```rust
let task = serde_json::from_slice::<serde_json::Value>(&request.task).ok();
```

once, and change the helper signature to
`fn worker_matches_activation(session: &BrokerSession, request: &ActivateWorkloadRequest,
task: Option<&serde_json::Value>, deployment_pin: Option<&RolloutDecision>) -> bool`, replacing
the internal `from_slice` with the parameter. Behavior is identical for every input (including a
task that does not parse: `None`). Other callers of `worker_matches_activation` (tests) pass their
own parsed value; keep a thin test helper if many tests call the old signature.

For the pending map, replace the two acquisitions with one:

```rust
let mut pending = self.pending.lock().await;
if pending.contains_key(&intent.activation_id) { drop(pending); /* release + return already_exists */ }
pending.insert(intent.activation_id.clone(), PendingActivation { .. });
drop(pending);
```

Keep the release-on-error awaits outside the lock. Add a test that two concurrent activations with
the same id never both register a waiter (the existing broker tests in the same file show how to
build sessions; the module `#[cfg(test)]` block starts near line 2100).

### WP2. Executor: no avoidable copies per attempt

Changes in `executor.rs` (and the call sites):

1. Change `resolve_input_for_attempt_with` and `resolve_input_for_attempt` to take
   `node: &Arc<NodeDefinition>`. Call sites (verify each; wrap with `Arc::new` only where a caller
   truly holds a bare definition, which keeps today's cost there):
   `local/runner.rs` (three call sites; two already hold `Arc<NodeDefinition>` as `spec` /
   `item.spec`; the hook site at the end of the file passes `hook`, check its type),
   `engine/execution/node/run.rs`, `engine/execution/node/hook_run.rs`.
2. Replace `Arc::new(node.clone())` in `prepare_input(input, ..)` with `Arc::clone(node)`.
3. Secret references without a clone: add
   `ReferenceSet::collect_secret_refs_in_map(input: &JsonMap) -> Vec<String>` in
   `engine/expressions/src/reference.rs` with exactly the semantics of `collect_secret_refs` over
   `Value::Object(input)` (iterate values; reuse the inner `walk`). Use it instead of building
   `Value::Object(node.input.clone())`.
4. Materialize only when needed. If `references` is empty, call
   `planner.resolve_input_with_generation(node, snapshot, generation)` with the original
   `&NodeDefinition` (the planner's cache check `node.spec.input == spec.input` stays true). If it is
   non-empty, build the materialized definition as today (`node.as_ref().clone()` plus
   `input = materialize_secret_object(&node.input, &scope)`), where
   `materialize_secret_object(&JsonMap, &SecretScope) -> JsonMap` maps each value through
   `materialize_secret_value` without the intermediate `Value::Object(input.clone())`.
5. Leave `Planner` logic unchanged.

Behavior must be identical: the same `ResolvedInput.values`, `node`, `snapshot`,
`circuit_breaker_key`, `secret_scope`. Tests: an attempt with and without `@secret.` references
produces equal `ResolvedInput` before and after (keep a reference implementation in the test module
or compare against recorded values); a node whose input contains nested secrets; a
`WorkflowCall` / `WaitEvent` node (the planner has special cases for their `input`).

### WP3. OTLP recorder: handle cache

In `MetricRegistry` add a read-mostly cache in front of `register`:

```rust
handles: RwLock<HashMap<Key, Handle>>,     // Key = metrics::Key (hash precomputed)
enum Handle { Counter(Counter), Gauge(Gauge), Histogram(Histogram) }
```

Fast path in `register_counter/gauge/histogram`: `handles.read()` and `get(key)` of the matching
kind; on hit return `clone()` of the stored handle (a cheap `Arc` clone). On a miss, run the
existing slow path (`SeriesKey::try_from`, catalog and kind checks, series creation,
`MAX_SERIES` bound), then insert **only if** the key is cacheable:

- a key with no `workflow_id` label is cacheable;
- a key with a `workflow_id` label is cacheable only when
  `WorkflowLabelGuard::global().label(value)` returned the id itself (the admitted case), which is
  permanent; a mapping to `"other"` is never cached (it can change after `set_capacity`);
- invalid keys (rejected by `SeriesKey::try_from`, catalog mismatch, `MAX_SERIES` exceeded) are not
  cached and keep returning `Counter::noop()` etc.

Bound the cache by `MAX_SERIES` (it can never exceed the number of series). `Key` clone for the
insert allocates once per new series. Existing tests in `metrics.rs`
(`recorder_exports_counter_gauge_and_histogram_cumulatively`, `recorder_ignores_metrics_outside_the_stable_catalog`,
`metric_keys_reject_unknown_and_duplicate_labels`) must pass unchanged; add tests for: repeated
registration returns handles feeding the same series; a workflow id registered after capacity is
exhausted is not cached as `"other"` and becomes distinct after `set_capacity` increases; a
rejected key does not poison the cache.

No call-site change in `engine/ports/src/telemetry/metrics.rs`.

### WP4. `desugar`: hoist per-edge values

In the `for (edge_index, edge) in edges.iter().enumerate()` loop, compute once per edge, before the
`for target in targets` loop:

```rust
let weighted = weighted_arms(&edge.to);           // Option<Vec<(String, u64)>>
let digest = weighted.as_ref().map(|_| edge.digest());   // computed only when needed
```

and inside the target loop use `weighted.as_deref()` and `digest.as_deref()`. The condition
`weighted_arms(&edge.to).is_some() && target.4.is_some()` becomes
`weighted.is_some() && target.4.is_some()`. The produced `ReadinessFormula` values must be
identical, which the existing `desugar` tests and the compile fingerprint tests verify; add a test
with a weighted `any` group of 64 arms asserting equality against a recorded expected structure
(generate it from the unmodified code before changing it and embed it as a golden JSON constant).
The `O(m^2)` marker size is unchanged (output shape is out of scope).

### WP5. Graph traversal

1. Add `ReadinessGraph::adjacency_of_refs(nodes: &[&NodeDefinition], readiness: &ReadinessIndex)
   -> HashMap<String, Vec<String>>` with the same body as `adjacency`, and make `adjacency` call a
   shared generic helper over `impl IntoIterator<Item = &NodeDefinition>`. Make
   `reachable_from_entry` and `detect_cycle` use the refs form, removing the `.clone()` collection.
2. `reachable_from_adjacency`: use `HashSet<&str>` for `visited`, test membership before inserting
   (`if !visited.insert(current) { continue; }` with `current: &str`) and return the existing
   `HashSet<String>` by converting once at the end only if the public return type must stay
   `HashSet<String>` (keep the public signature; convert after the traversal: one allocation per
   reachable node instead of one per dequeue).
3. `detect_cycle_in_adjacency`: collect `graph.keys()` into a `Vec<&String>`, sort, and iterate in
   that order, so the reported node is deterministic (the lexicographically first start node that
   reaches a cycle, then the DFS order over `graph[node]`, whose child order is already
   deterministic because `adjacency` appends in node order). Replace the recursion with an explicit
   stack of `(node: &str, next_child: usize)` and a `HashMap<&str, u8>` colour map, returning the
   same node a recursive DFS would (the node on which a gray node is re-entered). Keep the public
   signature (`-> Option<String>`).
4. Behavior note (decided): which node is reported for graphs with several cycles becomes
   deterministic. This is a strict improvement; the only prior behavior was random. Existing tests
   (`detect_cycle_reports_a_node_that_takes_part_in_a_loop`, self-loop, acyclic, settled nodes) must
   pass unchanged. Add a differential test against the old recursive implementation on random graphs
   (deterministic LCG), comparing `is_some()` always and node equality when the graph has exactly
   one cycle.

## Implementation plan (ordered)

1. Confirm PERF-00 "before" files for B12, B17, B18, B19.
2. WP1 (smallest, isolated crate) with tests. Commit.
3. WP4 with the golden test. Commit.
4. WP5 with differential tests. Commit.
5. WP2 (touches runtime call sites; run `./scripts/check.sh fast flektor-runtime` after each call
   site). Commit.
6. WP3 with recorder tests. Commit.
7. Run B12, B17, B18, B19; record "after" sessions (PERF-00 D4).

## Test plan and commands

- `./scripts/check.sh fast flektor-transport`, `fast flektor-runtime`, `fast flektor-application`,
  `fast flektor-host-api`, `fast flektor-infrastructure-telemetry` (confirm the package names with
  `cargo metadata --no-deps --format-version 1`).
- Focused: `cargo test -p flektor-transport broker`, `cargo test -p flektor-runtime executor`,
  `cargo test -p flektor-host-api --lib --locked readiness`, `cargo test -p flektor-host-api --lib
  --locked edges`,
  `cargo test -p flektor-infrastructure-telemetry`.
- Before finishing: `./scripts/check.sh affected flektor-transport flektor-runtime
  flektor-application flektor-host-api flektor-domain flektor-expressions flektor-infrastructure-telemetry`,
  `./scripts/check.sh api` (if any `pub` signature changed, regenerate and review snapshots),
  then `./scripts/check.sh`.

## Validation notes (DEV series)

Sources under `engine/domain/src` and `engine/ports/src` are compiled into `flektor-host-api`
(`#[path]`), so their unit tests run with `cargo test -p flektor-host-api --lib --locked <filter>`;
`cargo test -p flektor-domain --lib` and `-p flektor-ports --lib` run **zero** tests and are not
coverage. Until [DEV-01](RFC-DEV-01-selector-source-sharing.md) is merged, pass `flektor-host-api`
explicitly to `./scripts/check.sh affected`, because the selector does not add it for those edits. WP4 and WP5 (`edges.rs`, `readiness.rs`) and the label guard read by WP3 live in those sources.

Confirm that every test command reports a non-zero test count and record it in the final report
([DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)). Run benchmarks and dhat profiles in a
dedicated, named `CARGO_TARGET_DIR` and note its size afterwards
([DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)); do not run `cargo clean` as an
end-of-task step.

## Acceptance criteria

| Lane | Before | After |
| --- | --- | --- |
| B18 `broker_select` (256 workers, 64 KiB task) | time grows linearly in workers x task bytes | `p50` at least 10x lower at 256 workers; growth in workers `k < 1.2` with the task parse constant |
| B17 `attempt_materialization` | allocation bytes per attempt include 5 node/input copies | allocation bytes at least 50% lower for a node with no secret reference; unchanged results |
| B19 `metrics_emit` | one registration (mutex + allocations) per emission | allocation blocks per emission near 0 on hits; `p50` per emission at least 3x lower at 1 thread, and scaling with 16 threads no worse than before |
| `desugar` weighted (new lane or unit timing) | `O(m^2)` time | `O(m)` computation plus unchanged output size |
| cycle detection (`DefinitionDiff` validation, V = 8,192 chain) | allocates per node, recursive | no stack growth with depth; allocation blocks lower |

A finding whose "before" does not show the claimed behavior is rejected and noted here.

## Compatibility and contract impact

- Public API: `resolve_input_for_attempt*` are `pub` in `flektor-runtime::execute` (re-exported in
  `engine/runtime/src/mod.rs`); changing `&NodeDefinition` to `&Arc<NodeDefinition>` is a signature
  change. Check `./scripts/check.sh api`. If the item is inside the hidden `internal` namespace the
  snapshot is unaffected; otherwise regenerate and review. If review prefers no change, make the
  functions generic over `impl AsRef<Arc<NodeDefinition>>` or add `_arc` variants and keep the old
  ones as wrappers.
- `ReferenceSet::collect_secret_refs_in_map` and `ReadinessGraph::adjacency_of_refs` are additive.
- No persisted, wire or fingerprint change. WP4 output must be bit-identical (digest strings in
  markers). WP5 changes only the nondeterministic choice of reported cycle node.
- WP3 must not change exported metric names, labels or values.

## Risks and mitigations

- WP2 semantic drift in secret materialization: tests with and without secrets, and nested
  structures; keep `materialize_secret_value` untouched.
- WP3 cache staleness: the cacheability rule is derived from the guard's documented behavior
  (admitted ids are permanent). Add a comment-free test that fails if `label()` semantics change.
- WP5 iterative DFS must return the same node as the recursive one on single-cycle graphs; the
  differential test enforces it.
- WP1 relies on the sessions block staying synchronous; do not add `.await` inside it.

## Rollback

Independent commits; revert any. The only signature risk is WP2; the fallback in "Compatibility"
avoids public changes.

## References

- [`transport/src/engine_service/engine_worker/broker.rs`](../../hosting/src/transport_impl/engine_service/engine_worker/broker.rs)
- [`engine/runtime/src/execute/executor.rs`](../../engine/runtime/src/execute/executor.rs)
- [`engine/application/src/plan/planner.rs`](../../engine/core/src/application/plan/planner.rs)
- [`engine/application/src/plan/readiness_formula.rs`](../../engine/core/src/application/plan/readiness_formula.rs)
- [`engine/domain/src/workflow/document/edges.rs`](../../engine/host-api/src/domain/workflow/document/edges.rs)
- [`engine/domain/src/workflow/graph/readiness.rs`](../../engine/host-api/src/domain/workflow/graph/readiness.rs)
- [`infrastructure/telemetry/src/metrics.rs`](../../infrastructure/telemetry/src/metrics.rs)
- [`engine/ports/src/telemetry/label_guard.rs`](../../engine/host-api/src/telemetry/label_guard.rs)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)

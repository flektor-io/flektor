# Performance and algorithmic efficiency

Part of the [comprehensive project review](README.md). Reviewed on 2026-11-29 against commit
`2834d8f4` plus the working-tree changes present that day. Evidence labels: **[M]** measured here,
**[V]** verified by reading source, **[D]** documented in the repository, **[J]** judgment.

## Summary

Flektor treats performance with unusual rigor for a project of its age: a measurement convention,
twelve PERF RFCs, recorded before-and-after sessions, DHAT allocation profiles, and an explicit
statement that 1.0 makes no throughput or latency promise. Several large costs were already removed
(whole-view clones under global locks, quadratic history appends, polling, owned payload copies).

The remaining algorithmic risk is concentrated in one place: **work proportional to the size of the
whole execution is repeated on every node activation**. A stateless execution of a workflow with N
nodes performs about N activations, so any O(N) or O(total payload bytes) term per activation makes
the execution quadratic. This review verified three such terms that are not yet named in
[PERF-12](../../RFC/RFC-PERF-12-large-workflow-commit-costs.md):

1. The completion reducer deep-copies the event, context, configuration, variables (twice), and the
   output of every node on each completion (PA-01).
2. The node definition for a job is found by a linear scan and cloned in full, at least twice per
   activation; one of the clones exists only to label a metric (PA-02).
3. Node statuses are stored a second time as JSON strings inside `state["statuses"]` and parsed back
   into a hash map on every completion (PA-03).

These matter most for the adoption target recorded in the
[credit decision review](../credit-decision-engine-adoption.md): more than 100 nodes, 10–100 KB
outputs, more than 50 evaluations per second, and a 200 ms budget. No lane above 40 nodes has been
measured yet [D].

## Existing evidence

| Source | What it establishes |
| --- | --- |
| [PERF-00](../../RFC/RFC-PERF-00-measurement-baseline.md) and [measurement records](../measurements/README.md) | A reproducible session format; Windows and macOS sessions with timing and allocation data [D] |
| PERF-01 to PERF-07 | Expression hot paths, durable history and commit, replay, worker paths, streams and outboxes, plugin payloads, distribution footprint [D] |
| [PERF-08](../../RFC/RFC-PERF-08-stateless-execution-path.md), [PERF-09](../../RFC/RFC-PERF-09-persisted-payload-ownership.md) | Stateless path rework; shared immutable node outputs (`Arc<JsonMap>`) [D] |
| [PERF-10](../../RFC/RFC-PERF-10-large-workflow-stateless-benchmark.md) to PERF-12 | Proposed large-workflow lanes and per-activation O(N) costs; gated on measurement [D] |
| [Algorithmic performance review](../algorithmic-performance.md) | Earlier code-reading findings: canonical JSON, `$distinct` and `$sort`, broker parsing, cleanup scans [D] |
| This review | Consumer compile cost; the three per-activation terms below [M] [V] |

Selected recorded results: PERF-05 batched outbox leasing improved p50 by 6.80x and 4.42x for
batches of 64 and 1,000 but was 15.5% slower for a batch of one; PERF-03 replay `append_from` is
linear (`k=0.987`) while `append` stays quadratic-like (`k=1.884`); timeline growth is near linear
(`k=0.971`) up to 49,999 entries [D].

## Cost model of one activation

For a stateless execution, each activation roughly performs: receive the job, load and claim the
view, resolve the node definition, resolve inputs (expressions), run the operator, redact, reduce the
completion (planner restore and readiness), commit, accumulate trace, emit events, and build the
result. The table lists terms whose cost grows with workflow size.

| Step | Term | Complexity per activation | Source and status |
| --- | --- | --- | --- |
| Node definition lookup | Linear scan of `definition.nodes` and full `NodeDefinition` clone | O(N) + O(size of node input) | `node_spec_for_job` in `engine/runtime/src/engine/core.rs` [V]; new |
| Completion reduce: planner inputs | Deep clone of event, context, config, variables (twice) | O(bytes of those maps) | `apply_pure_transition` in `engine/runtime/src/engine/transition.rs` [V]; new |
| Completion reduce: node outputs | `ExecutionView::node_outputs()` clones every `Arc<JsonMap>` output into a `HashMap<String, JsonMap>` | O(N + total output bytes) | `engine/domain/src/state/snapshot/durable.rs` [V]; new |
| Completion reduce: statuses | `StateKeys::status_map` parses `state["statuses"]` into `HashMap<String, String>` then `NodeStatus` | O(N) allocations | `engine/domain/src/state/keys.rs` [V]; new |
| Completion reduce: skip reasons | Iterates all nodes | O(N) | `transition.rs` [V] |
| Readiness | Scans all nodes for readiness | O(N) | PERF-12 WP3 [D] |
| Commit | Returns an owned `ExecutionView` while the store keeps its own copy | O(N) entries per commit | PERF-12 WP2 [D] |
| Trace accounting | Iterates every node and attempt when a failed input is captured | O(N × attempts) | PERF-12 WP4 [D] |

With 100 nodes and 50 KB outputs, the node-output copy alone moves about 5 MB per late activation
and about 250 MB of copies over one execution, before allocator overhead. That is an estimate from
the code path, not a measurement [J].

## Findings

### PA-01: The completion reducer copies the whole execution context [V]

`apply_pure_transition` builds a planner for every completion:

- `planner_options.variables = current.variables.clone()` and later
  `restore_with_variables(..., current.variables.clone())` copy the variables map twice.
- `current.config.as_ref().clone()`, `current.event.as_ref().clone()`, and
  `current.context.as_ref().clone()` deep-copy maps that the view already holds behind `Arc`.
- `current.node_outputs()` executes `node.output.as_ref().clone()` for every node, which defeats the
  PERF-09 sharing of outputs on this path.

`reduce_with_pure` is called from the engine completion policy
(`engine/runtime/src/engine/completion/policy.rs`) and the local runner
(`engine/runtime/src/local/runner.rs`), so this runs on every activation in both durable and
stateless modes.

**Recommendation.** Let the planner borrow or share: accept `Arc<JsonMap>` for event, context, and
config; accept outputs as `HashMap<&str, Arc<JsonMap>>` or an iterator over the view; restore
variables once. Keep a differential test that compares planner decisions before and after for every
fixture workflow, as PERF-12 already requires for WP3.

### PA-02: Node lookup is a linear scan followed by a deep clone [V]

`node_spec_for_job` runs `snapshot.definition.nodes.iter().find(|node| node.id == job.node.id)`,
then `.cloned()`, and for compensation jobs inserts the job's input overrides into the clone. It is
called from `handle_run`, `hook_run`, `wake`, and twice in the completion policy; one of those calls
(`engine/runtime/src/engine/completion/policy.rs`, near line 1118) clones the whole node definition
only to compute the metrics label passed to `Metrics::node_finished`. A normal run activation
therefore scans and clones at least twice. The compiled
workflow already keeps `by_name: BTreeMap<String, NodeId>` (`engine/application/src/semantic/compiler.rs`),
and the view holds the document behind `Arc`.

**Recommendation.** Build a `HashMap<NodeName, usize>` (or reuse the compiled index) once per
definition, store nodes as `Arc<NodeDefinition>`, and represent compensation overrides as an overlay
read at input-resolution time instead of mutating a clone. `WorkflowDocument::node` has the same
linear scan but is used on cold paths (diff, migration), so it can share the index without urgency.

### PA-03: Node statuses have two sources of truth [V]

`ExecutionView.nodes` holds a typed `NodeState` with a `status`, and `ExecutionView.state` holds a
JSON object whose `statuses` key stores the same statuses as strings
(`StateKeys::state_map_preserving`). The completion path reads the JSON copy:
`StateKeys::status_map(current.state.get("statuses"))` parses it into a `HashMap<String, String>`
and then into `NodeStatus` with `status.parse().unwrap_or_default()`.

Two problems follow:

- **Cost:** O(N) string allocations and parses on every completion.
- **Correctness risk:** an unknown or corrupted status silently becomes `NodeStatus::Pending`, the
  enum default. During resume or replay a node that should be terminal could look runnable. Whether
  upstream snapshot validation always prevents this was not established in this review [J].

The same `state` object also carries claims, saga steps, subscriptions, promises, and extension
state as untyped JSON, while `state_map_preserving` ignores its `outputs` parameter
(`let _ = outputs;`).

**Recommendation.** Make the typed `nodes` map the only source of statuses, derive the persisted
JSON from it at the serialization boundary if the format requires it, and decode unknown statuses
as an error with a stable code instead of a default. This touches persisted state, so it goes
through the compatibility gates in
[feature 24](../../features/24-versioning-compatibility-and-contracts.md).

### PA-04: The data model is JSON-centric on the hot path [V] [J]

Production code references `serde_json::Value` or `Value::Object` 1,096 times. State, variables,
outputs, event, context, and internal control metadata are `BTreeMap<String, Value>` maps. This is
the right representation for user data at the boundary and for canonical hashing, but inside the
engine it implies string-keyed lookups, deep clones, and allocation-heavy comparisons. BTreeMap
(641 uses) is preferred over HashMap (141), which is correct for canonical and persisted data and
costs extra on pure in-memory indexes.

**Recommendation.** Keep JSON at the edges. Inside the planner and runtime, refer to nodes by
compiled index (`NodeId`), keep outputs as shared handles, and compile expression references to
slots once per definition. This is a larger change and should follow the measurements of PERF-10.

### PA-05: Future size and async boxing [V]

The SDK test session needs 8 MiB stacks and Host threads use 64 MiB stacks (see
[code quality CQ-06](code-quality-and-rust-patterns.md)). Very large futures are moved and copied as
they are polled and spawned, which costs memory bandwidth as well as stack. There are 494
`#[async_trait]` uses, each allocating a boxed future per call; at the scale of JSON processing per
activation this is minor, but it adds up across many port calls per activation.

### PA-06: Expressions and dependencies [D] [V]

Expressions are compiled into cached plans with step, output-size, and depth budgets, which is the
right design. The earlier review found repeated canonical comparisons in `$distinct` and canonical
key rebuilding in `$sort`; this review did not re-verify whether later expression RFCs changed them.
Mathematical formulas are evaluated with `fasteval` 0.2, a non-optional dependency of the published
SDK; its maintenance status should be reviewed before 1.0 because the formula language becomes a
compatibility surface [J].

### PA-07: Benchmarks have no regression gate [D]

Benchmarks are manual diagnostics without release thresholds (ARCHITECTURE.md). The project
correctly avoids absolute thresholds on shared CI hardware. A relative gate is still possible:
compare the growth slope between 40 and 160 nodes, or allocation counts per activation, which are
hardware-independent, and fail when they exceed the recorded baseline by a tolerance.

### PA-08: Consumer-side costs [M] [D]

The cost a library user pays before running anything is also performance:

| Cost | Value | Source |
| --- | --- | --- |
| `cargo check` of the published SDK, default features, cold | 57.2 s wall; `flektor-sdk` unit 47.6 s; 4.9 GB peak RSS | Measured here, 18-core arm64 macOS |
| `cargo build` (debug) of the published SDK, default features | 84.0 s wall; `flektor-sdk` unit 75.4 s; 8.0 GB peak RSS | Measured here |
| Native bridge library (Windows MSVC, release) | 58,753,024 bytes raw | [Distribution footprint](../distribution-footprint.md) |
| `flektorctl` executable (Windows MSVC, release) | 61,967,360 bytes raw | [Distribution footprint](../distribution-footprint.md) |
| Dependency packages, `graph` versus `authoring` profile | 199 versus 123 | [Distribution footprint](../distribution-footprint.md) |

## Complexity targets

| Operation | Today | Target |
| --- | --- | --- |
| Find a node definition for a job | O(N) scan + deep clone | O(1) index + `Arc` clone |
| Planner restore per completion | O(N + bytes of outputs, event, context, config, variables) | O(changed nodes) with shared handles |
| Status lookup per completion | O(N) parse of JSON strings | O(1) typed access |
| Commit per activation | O(N) entries copied (PERF-12 WP2) | O(changed entries) or a revision token |
| Readiness per completion | O(N) scan (PERF-12 WP3) | O(successors of changed nodes) |
| One stateless execution with N nodes | Super-linear in N (PERF-08 final slope, 10 to 40 nodes) | Slope below 1.2 between 40 and 160 nodes (PERF-12 goal) |

## Recommendations

| ID | Recommendation | Effort | Dependency |
| --- | --- | --- | --- |
| PA-R1 | Add PA-01, PA-02, and PA-03 to PERF-12 as named candidates for WP1 attribution, with differential tests. | S | PERF-10 lanes |
| PA-R2 | Share instead of copy in `apply_pure_transition`; restore variables once. | S–M | PA-R1 measurement |
| PA-R3 | Index node definitions and store them as `Arc<NodeDefinition>`; model compensation overrides as an overlay. | M | None |
| PA-R4 | Remove the duplicated status representation; reject unknown statuses with a stable error. | M | Feature 24 review |
| PA-R5 | Add hardware-independent regression gates: allocation count per activation (DHAT or a counting allocator in a test) and the 40-to-160-node slope. | M | PERF-10 |
| PA-R6 | Measure and cap future sizes (see CQ-R2). | M | None |
| PA-R7 | Review `fasteval` maintenance and decide whether the formula evaluator should be owned or replaced before the language is frozen. | S | None |

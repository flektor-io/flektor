# Memory usage review

Reviewed against `50f3cc86` on 2026-11-16, with a clean working tree. This is a source review of
how the engine's main algorithms use memory, and of which copies and retained structures could be
removed without changing behavior. Priorities are reviewer estimates.

## Scope and method

The review follows the data of one execution (input, variables, node outputs, timeline) through
the paths that run on every node activation: loading and committing the execution view, restoring
the planner, resolving inputs, running control nodes, hashing the workflow, building the result,
and crossing the SDK loopback transport. It asks, for each, how many copies exist at once, how many
are made per activation, and which ones are avoidable.

- **Read:** `ExecutionView`, `Timeline`, `NodeState`, and `Job` in
  [`engine/domain/src/state/snapshot/durable.rs`](../../engine/host-api/src/domain/state/snapshot/durable.rs);
  the commit path ([`engine/runtime/src/engine/commit.rs`](../../engine/runtime/src/engine/commit.rs))
  and the volatile and PostgreSQL stores; `TransitionDelta` materialization; the node run path
  ([`engine/runtime/src/engine/execution/node/run.rs`](../../engine/runtime/src/engine/execution/node/run.rs));
  planner construction and restore; expression `Env`; `for_each` execution; `DocumentHash`;
  redaction; the terminal response; and the Rust SDK client encoding.
- **Executed:** nothing. No allocation profile was taken for this review. The figures quoted come
  from the existing [measurement records](measurements/README.md).
- **Web research:** none.

Related reviews: the [algorithmic performance review](algorithmic-performance.md) lists allocation
concerns per path and its corrections section; the
[stateless runtime review](stateless-runtime-performance-and-memory.md) covers locks, polling, and
retention on the stateless Host (SP-01, SP-02); the
[resource limits review](resource-limits-and-exhaustion.md) covers bounds. Findings here are not
repeated from those unless this review adds a mechanism or a correction.

## Short answer

Yes. Most memory use in the hot path is copying, not storage that the operation needs. The data of
an execution (input, variables, every node output) is deep-copied many times per node activation,
and each copy contains everything produced so far. Memory churn per execution therefore grows with
the square of the number of nodes, and the size of node outputs multiplies it. Almost all of these
copies can be replaced by moves, borrows, or shared immutable values without changing results,
serialized bytes, or digests.

What is necessary and should stay: one authoritative view per execution, the output of each
completed node while later nodes can reference it, the timeline entries, and the cached validated
and compiled workflow.

## What a view clone copies

`ExecutionView` derives `Clone`. Cloning it deep-copies `event` (the input), `context`, `config`,
`variables`, `state`, `kv_state`, every `NodeState` in `nodes` (including each node's `output`,
`held_output`, and `attempt_history`), `incidents`, `hook_results`, `pins`, `metadata`, and the
feature decision snapshot. It does **not** copy `definition` (an `Arc<WorkflowDocument>`) or the
timeline entries (`Timeline` holds `Arc<Vec<TimelineEntry>>`).

Two consequences:

- A view clone costs memory proportional to the input plus all outputs so far, not to the workflow
  definition.
- The timeline is shared until it is mutated. `Timeline::push` and `extend` call `Arc::make_mut`,
  so the first append after any clone copies the whole entry vector. Since every commit both clones
  the view and appends to the timeline, the vector is copied on every commit while an older view is
  still alive.

This refines the wording of SP-01 and SP-02 in the stateless runtime review: the retained
`before` and `after` views share timeline storage with each other only until the next append.

## Copies per node activation

For a Graph node on the stateless Host, counting deep copies of the execution's payload data
(input, variables, outputs):

| Step | Copies | Where |
| --- | --- | --- |
| Load for delivery | 1 view | `Engine::load_for_delivery` → store `load` returns a clone |
| Claim | 1 view | `Engine::claim` returns the claimed view |
| Output materialization | 1 view, even when no output is a blob reference | `materialize_view_outputs_for_references` |
| Planner construction | variables, config, event, context, metadata | `Engine::new_planner_for_view` |
| State projection | every node output | `ExecutionView::node_outputs` |
| Planner restore | variables again | `Planner::restore_with_variables(.., claimed.variables.clone())` |
| Input resolution | each referenced node's whole output | `Planner::referenced_values` |
| Each commit: load | 1 view | `commit_with_lane` |
| Each commit: transition base | 1 view | `transition_base = current.clone()` |
| Each commit: store, volatile | `before`, materialized view, inserted view, event `before`, event `after` | `commit_delta` in the volatile journal |
| Result monitor | 1 view per 10 ms poll | `TerminalResultMonitor::run` |

An ordinary node performs one commit (`persist_run_outcome`); suspending, retrying, and control
nodes perform more. An activation therefore makes on the order of ten to twelve deep copies of all
payload data, each proportional to what the execution has accumulated. Summed over n nodes with
similar output sizes, total bytes copied grow as n². The recorded profile agrees in order of
magnitude: 89,089,590,551 cumulative bytes over eight runs of a 256-node chain is about 43 MB per
activation ([PERF-04 record](measurements/2026-11-16-perf-04-windows.md)). That record measures
cumulative allocation, not resident memory, and its benchmark adds a polling loop that clones the
view.

## Prioritized findings

| ID | Priority | Finding | Avoidable without behavior change? |
| --- | --- | --- | --- |
| MEM-01 | P0 | The commit path clones the view where it could move or borrow it | Yes |
| MEM-02 | P0 | Planner restore copies every node output, the variables twice, the input, and the context on each delivery | Yes |
| MEM-03 | P1 | Payload data has no shared representation, so every clone is a deep copy | Yes, with care for canonical bytes |
| MEM-04 | P1 | Each timeline append copies the entry vector while another view shares it | Yes |
| MEM-05 | P1 | Input resolution clones whole referenced outputs to read single fields | Yes |
| MEM-06 | P1 | Hashing the workflow builds three full representations of the document, repeatedly | Yes |
| MEM-07 | P2 | `for_each` holds two to three copies of its result set | Yes |
| MEM-08 | P2 | Input and result cross the loopback transport through six or more transient copies, and the trace is parsed twice | Mostly |
| MEM-09 | P2 | Redaction always returns a new value | Yes, for the unchanged case |
| MEM-10 | P3 | Selected per-key helpers clone all outputs for one lookup | Yes |
| MEM-11 | P1 | A Code execution keeps its whole journal as a JSON value inside the view and re-decodes, clones, and re-encodes it on every activation; opaque state bytes are stored as a JSON array of numbers | Yes |
| MEM-12 | P1 | Three view copies are made before a node runs, one of them unconditionally to return an unchanged view | Yes |

### MEM-01 — Clones in the commit path

**Evidence:** `commit_with_lane` loads a view and immediately makes `transition_base =
current.clone()`, kept only to compute the delta. In the volatile store, `commit_delta` clones the
stored view as `before`, calls `delta.materialize(&before)`, which is `materialize_owned(before.clone())`,
then inserts `view.clone()` and pushes an event with `before.clone()` and `view.clone()`.
`materialize_owned` already exists and the PostgreSQL store was changed by PERF-02 to avoid
persisting `before`; the volatile store was explicitly left as is.

**Confidence:** verified.

**Impact:** Every execution on the stateless Host; the same shape, with fewer clones, on the
durable path. Peak memory per commit is several views at once; churn is several views per commit.

**What grows it:** commits per execution × (input + accumulated outputs + variables).

**Proposal:** In the volatile store, take the stored view out of the map, apply the delta with
`materialize_owned`, and put it back, so a commit performs no view clone. Compute the delta from a
before/after comparison that borrows the stored view instead of holding `transition_base`. Stop
retaining per-transition views in the stateless profile (SP-02). Effort M. Internal; no serialized
format changes. Conformance tests that read `event.before` from the in-memory store need a
decision.

### MEM-02 — Planner restore copies the execution's data

**Evidence:** On each delivery `handle_run` calls `claimed.node_outputs()`, which clones every
node's output into a new `HashMap`, then `new_planner_for_view`, which clones `view.variables`,
`view.extensions_state`, `view.config`, `view.metadata`, `view.event`, and `view.context` into the
planner, then `restore_with_variables(&statuses, outputs, claimed.variables.clone())`, a second
clone of the variables. `PlanState` owns its own `outputs`, `event`, `context`, `variables`, and
`config`. `weighted_choices_from_timeline` also scans the whole timeline per delivery.

**Confidence:** verified.

**Impact:** One extra full copy of all outputs and two of the variables per activation, alive for
the duration of the node run, including while the operator waits on a database or API. This is the
largest contributor to resident memory per in-flight node after the view itself.

**What grows it:** in-flight activations × (accumulated outputs + variables + input).

**Proposal:** Let the planner borrow from the claimed view for the duration of the activation, or
hand it the owned view and take it back, instead of projecting copies. The planner needs statuses
for every node but outputs only for nodes the current node references, which the compiled input
plan already lists. Effort M–L. Internal to `engine/application` and `engine/runtime`; planner
decisions and replay must be byte-identical, so this needs differential tests.

### MEM-03 — No shared representation for payload values

**Evidence:** `ExecutionView.event`, `variables`, and `NodeState.output` are `JsonMap`
(`serde_json::Map<String, Value>`). A completed node's output is immutable for the rest of the
execution, and the input is immutable from the start, yet every view clone deep-copies them. Only
`definition` and the timeline entries are behind `Arc`.

**Confidence:** verified.

**Impact:** This is why MEM-01 and MEM-02 are expensive. With shared immutable payloads, the
remaining clones would cost a reference count instead of a deep copy.

**Proposal:** Hold the input and each completed node output behind `Arc` inside the view, with
serialization unchanged. Effort L. `ExecutionView` is a persisted, serialized type and its field
types are visible to adapters: the JSON shape and canonical bytes must not change, and the review
required by feature 24 applies. The algorithmic performance review warns against replacing
`serde_json::Map` broadly; this proposal changes ownership, not the map type or key order. Do
MEM-01 and MEM-02 first; they remove most copies without touching the type.

### MEM-04 — Timeline copy on append

**Evidence:** `Timeline { entries: Arc<Vec<TimelineEntry>> }`; `push`, `extend`, `update_last`,
and `retain` call `Arc::make_mut`. `TimelineEntry` carries strings, a `matched_trigger` map, and
optional failure and error records. PERF-02 rejected structural sharing because `Timeline` is a
public `Deref<Target = [..]>` type.

**Confidence:** verified for the mechanism; the algorithmic performance review already notes that
"timeline copy-on-write can copy a growing vector".

**Impact:** One copy of the whole timeline per commit whenever another view is alive, which is
always the case in the commit path today. Quadratic in timeline length per execution.

**Proposal:** Removing the redundant view clones (MEM-01) makes the `Arc` unique at append time, so
`make_mut` stops copying; no change to `Timeline` is needed. Verify with an allocation count after
MEM-01. Effort: none beyond MEM-01. With the 50,000-entry cap decided in
[CAP-00](../RFC/RFC-CAP-00-resource-limits-and-backlog-policy.md), an un-shared timeline is bounded.

### MEM-05 — Whole outputs cloned to read one field

**Evidence:** `Planner::referenced_values` builds a new `HashMap<String, Value>` by cloning the
complete output of every node that the current node's input references, because `Env.outputs` is
`&HashMap<String, Value>`. An input such as `"@node.score.output.value"` clones all of `score`'s
output.

**Confidence:** verified.

**Impact:** Workflows where a node returns a large document (a bureau response, a query result)
and later nodes read one field each. The large output is copied once per consumer, on top of the
copies in MEM-01 and MEM-02.

**Proposal:** Make the expression environment look outputs up by reference (a lookup trait, as
`statuses` already is) instead of taking a pre-built map. Effort M. Internal to
`engine/expressions` and the planner; evaluation results must be identical.

### MEM-06 — Workflow hashing allocates the document three times

**Evidence:** `DocumentHash::canonical_document_value` serializes the document to a `Value`,
rebuilds it in canonical order, and `canonical_definition_bytes` serializes that to a `Vec<u8>`.
`validate_execution_pins` does this on every delivery and `ValidatedDocumentCache::get_or_validate`
does it again to build its key; `ExecutionPinPlanner::descriptor_digest` does the equivalent for
each node's operator descriptor. Nothing is memoized (SP-05 in the stateless runtime review covers
the CPU cost).

**Confidence:** verified.

**Impact:** Transient allocations of about three times the document size, plus descriptor sizes
times node count, per activation, for a workflow that has not changed.

**Proposal:** Compute the definition digest and the expected pin set once per registration and
registry fingerprint, and reuse them. Effort M. Digests must stay byte-identical; coordinate with
[EVO-00](../RFC/RFC-EVO-00-execution-pins-and-engine-upgrades.md).

### MEM-07 — `for_each` result copies

**Evidence:** In `execute_for_each`
([`engine/runtime/src/execute/control/commands.rs`](../../engine/runtime/src/execute/control/commands.rs))
each pending item is cloned (`items[index].clone()`), replayed results are cloned into `results`,
`failed` is cloned into the output, and when an aggregate is configured the whole `results` array
is cloned (`.cloned()`) to compute it. The output then contains `results`, `failed`, and
`aggregate`; with `concat` the aggregate is a second flattened copy of every result.

**Confidence:** verified.

**Impact:** Fan-out over large items: peak memory of two to three times the result set inside the
control node, and an output that stores results twice and is then subject to every view copy.

**Proposal:** Compute the aggregate by borrowing `results`, move `failed` into the output, and
consider letting an author omit `results` when only the aggregate is consumed. Effort S for the
borrows (no behavior change); the omission is an authoring-schema addition.

### MEM-08 — Transport copies

**Evidence:** `start_execution_payload` serializes the input with `serde_json::to_vec`, base64
encodes it (1.33× the size), embeds that string in a JSON body, and reqwest serializes the body.
The Host parses the body, decodes the base64, and parses the input. The result returns the same
way: `terminal_response` serializes the output and the trace to JSON, the trace as a string inside
the response; the client reads the body, parses it to a `Value`, and `call_result` parses the trace
once to validate it and discards it, then `ExecutionHandle::result` parses it again.

**Confidence:** verified for the Rust SDK; the TypeScript path was not read.

**Impact:** Six or more transient copies of the input and of the result per execution. Small for
kilobyte payloads; relevant with `include_node_outputs` (up to 256 KiB of outputs in the trace) or
megabyte inputs.

**Proposal:** Keep the parsed trace from the first parse instead of re-parsing it. The base64
envelope is the Connect JSON mapping of protobuf `bytes` and is a wire contract; an in-process
session that bypasses loopback for a local Host would remove the copies but is a design decision
beyond this review. Effort S for the double parse.

### MEM-09 — Redaction always copies

**Evidence:** `RedactionPlan::redact(&Value) -> Value` and `redact_for_api` /
`redact_for_persistence` return a new value. They run on event attributes, on captured outputs in
the trace, and in API projections. `emit_event` without a known definition also loads the whole
view to find the definition (43 of 52 call sites).

`redact_value` rebuilds every object and array and clones every scalar; it has no early return when
the plan is empty or nothing matches, and it allocates a lowercased copy of each key
(`key.to_ascii_lowercase()`) to test it.

**Confidence:** verified.

**Impact:** A full copy of each redacted value even when the workflow declares no sensitive
fields, which is the common case.

**Proposal:** Return a borrowed value when the plan has no rules or nothing matched
(`Cow`-style), compare keys case-insensitively without allocating, and pass the definition to `emit_event` from callers that already hold the view.
Effort S–M. No behavior change.

### MEM-10 — Single-lookup helpers that copy everything

**Evidence:** `resolve_circuit_breaker_key` in
[`engine/runtime/src/execute/executor.rs`](../../engine/runtime/src/execute/executor.rs) clones all
node outputs, the event, and the context to evaluate one key expression.
`VolatileJobQueue::receive_batch` clones each job. `PlanState::variables()` and `skip_reasons()`
return clones.

**Confidence:** verified.

**Impact:** Small and conditional (the first only when a circuit-breaker key is configured).

**Proposal:** Borrow. Effort S each. Do after measuring.

### MEM-11 — Code journal inside the view

**Evidence:** For an extension-owned execution, `handle_workflow_extension_run` in
[`engine/runtime/src/engine/execution/node/run.rs`](../../engine/runtime/src/engine/execution/node/run.rs)
clones `claimed.extensions_state[owner]`, then `decode_extension_value` clones the
`__flektor_commands` value again and deserializes the whole journal into `Vec<CommandMessage>`.
The request sent to the worker carries `replay_commands.clone()`. After the batch, the journal is
extended and written back with `json!(journal)`, which re-serializes every entry into a new
`Value`. `__flektor_opaque_state` is a `Vec<u8>` written with `json!(opaque_state)`, so each byte
becomes one JSON number. The journal may hold up to `DEFAULT_MAX_JOURNAL_ENTRIES` (100,000)
entries, with inline payloads up to 4 MiB each and 8 MiB per batch
(`extensions/code/src/code_contracts/code_worker.rs`). Because the journal lives in
`ExecutionView.extensions_state`, every view clone in MEM-01 and MEM-12 copies it too.

**Confidence:** verified for the code path; the resulting sizes are inferred. A `serde_json::Value`
is several times larger than one byte, so opaque state stored as numbers is inflated by a large
constant factor in memory and by about four characters per byte when serialized.

**Impact:** Code workflows. Memory and CPU per activation are proportional to the whole journal,
so a long Code execution is quadratic in its number of commands, on top of the view copies.
Re-sending the journal to the worker is inherent to replay; decoding, cloning, and re-encoding the
stored form on the Host is not.

**Proposal:** Keep the journal and opaque state as typed owner state rather than a JSON value:
store opaque bytes as bytes (base64 when serialized), append new commands instead of re-encoding
the journal, and decode once per activation by reference. Effort M–L. This is persisted execution
state for Code executions, so the stored shape changes under feature 24; with no published release
it can change in place.

### MEM-12 — View copies before the node runs

**Evidence:** `Engine::handle_job` calls `load_for_delivery`, which returns a cloned view used for
cancellation and pin checks. `handle_run` then calls `claim`, which returns another view, and
`materialize_view_outputs_for_node`. `materialize_view_outputs_for_references` starts with
`if !view_has_blob_refs(view, referenced_nodes)? { let materialized = view.clone(); ... return
Ok(materialized); }`: when nothing needs hydration, which is the normal case without blob offload,
it clones the view only to return an owned value. It emits `Metrics::view_cloned` at that point.

**Confidence:** verified.

**Impact:** Every activation. Two of the three copies are alive at the same time as the planner's
projections (MEM-02) while the operator runs.

**Proposal:** Return the input view by value or by `Cow` when no hydration is needed, and pass the
view loaded for delivery into the claim instead of loading again when the revision matches. Effort
S for the first, M for the second (claim fencing must be preserved). No behavior change.

## Memory that is retained by design

These hold memory on purpose; the question for each is whether its bound is right, not whether to
remove it.

| Structure | Holds | Bound | Assessment |
| --- | --- | --- | --- |
| `ValidatedDocumentCache`, `WorkflowCompiler` | Validated document and compiled plan per workflow | 64 entries each, dynamic | Appropriate; counted in entries, not bytes |
| `RedactionPlanCacheRegistry` | Redaction plans | 256 entries, dynamic | Appropriate |
| Execution view | Input, variables, all node outputs, timeline | Limits registry; 50,000 timeline entries per execution by default under CAP-00 | Necessary; outputs of nodes that no later node references are kept until the end |
| Volatile `events` | Two views per transition | None | Not necessary on a stateless Host (SP-02) |
| Runtime event outbox | Undelivered events | None | Needs a bound (SP-07) |
| SQL pool, Redis in-flight | Connections and permits | Per binding | Appropriate |

One retained-by-design item is worth a decision: a node output stays in the view until the
execution ends even when no later node, the response, or a compensation references it. The
compiled plan knows the reference set, so such outputs could be dropped after their last consumer
when output capture is off. That changes what `execution get` and the trace show for a running
execution, so it is a product choice, not a pure optimization.

## Follow-up on previously open items

A second pass on 2026-11-17 resolved several items that the first pass left open. It was again a
source reading; nothing was executed.

| Item | Result |
| --- | --- |
| Commits per activation | One for an ordinary node, through `persist_run_outcome`. Suspension, retry, wake, and control steps add commits; `for_each`, `try`, and stream bodies commit per step. |
| Size of a view | Still unmeasured. The smallest serialized view in the contract fixtures (`contracts/1.0.0/fixtures/durable-schema-v1.json`) is under 1 KiB for an execution with no nodes run; in memory the fixed part is dominated by `metadata`, `pins` (one entry per operator kind, with digests), and the feature decision snapshot, and the variable part by input, variables, and outputs. |
| Redaction short-circuit | There is none (MEM-09, now verified). |
| Code extension | MEM-11. |
| Sidecar and Wasm plugins, connector payload buffers | Already covered by the algorithmic performance review (plugin verification buffers, Wasm envelope encoding, GraphQL size checks, Connect JSON conversion) and owned by [PERF-06](../RFC/RFC-PERF-06-plugins-connectors-and-payload-buffers.md), which is not implemented. No new mechanism was found; they were not re-read line by line. |
| DataFrame | By its feature guide it runs Polars' streaming engine on a blocking worker with a bounded batch sink, checks estimated output and materialization sizes before collecting, and enforces `maxRows`, `maxBytes`, `maxInputBytes`, `maxMemoryBytes`, and `maxThreads` under the Host's memory grant. That is a bounded design. The provider code was not audited against the guide. |
| TypeScript SDK | Results follow the same envelope as Rust: bytes or base64 text are decoded to a string and then parsed, so the encoded bytes, the decoded string, and the parsed value coexist briefly. The trace is parsed once there, unlike the Rust client. Adapters implemented in TypeScript exchange JSON over the port bridge on every port call. Not profiled. |

## What not to change

- The `Arc` on `definition`; it is the reason the workflow itself is never copied.
- `serde_json::Map` key ordering and canonical JSON; digests depend on them.
- Single-flight validation and compilation.
- The per-execution lane, which is what makes a move-based commit safe.
- Bounded caches measured in entries: switching to byte accounting adds cost on every insert and
  is not justified by this review.

## Not established

- Any measured allocation or resident-memory figure for these paths at the current commit. All
  counts above are from reading code.
- The size of a realistic `ExecutionView`, and therefore the absolute cost of one clone.
- The exact number of commits for each suspending and control node kind.
- Whether the sidecar, Wasm, and connector buffer findings of the algorithmic performance review
  still hold line by line at this commit.
- Whether the DataFrame provider enforces every limit its guide states.
- Memory of TypeScript-implemented adapters under load, and of the native bridge.
- Allocator behavior: resident memory after a burst depends on the allocator returning pages,
  which was not examined.

## How to verify

Take the measurements in the [stateless runtime review](stateless-runtime-performance-and-memory.md)
measurement plan, and add for this review:

1. An allocation profile of one execution of a 20-node workflow with 1 KiB and 64 KiB outputs per
   node, recording cumulative bytes, block count, and peak live bytes separately, with completion
   signaled by notification rather than a polling loop.
2. The same after each of MEM-01, MEM-02, and MEM-05, expecting cumulative bytes to move from
   quadratic to linear in node count.
3. A count of `Arc::make_mut` copies of the timeline before and after MEM-01.
4. Differential tests proving identical results, journals, canonical bytes, and digests.

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Behavior change |
| --- | --- | --- | --- | --- | --- |
| P0 | Move-based commit in the stateless store; no retained per-transition views | MEM-01, MEM-04 | M | None | In-memory `event.before` no longer available |
| P0 | Planner borrows the view instead of projecting copies | MEM-02 | M–L | None | None |
| P1 | Output lookup by reference in expressions | MEM-05 | M | None | None |
| P1 | Memoized definition digest and pin set | MEM-06 | M | None if digests are unchanged | None |
| P1 | Shared immutable input and node outputs | MEM-03 | L | Persisted type ownership; bytes unchanged | None |
| P1 | No view clone when nothing is hydrated; reuse the delivery load in the claim | MEM-12 | S–M | None | None |
| P1 | Typed Code journal and byte-encoded opaque state | MEM-11 | M–L | Persisted Code execution state | None observable |
| P2 | Borrowed `for_each` aggregation | MEM-07 | S | None | None |
| P2 | Single trace parse in the SDK | MEM-08 | S | None | None |
| P2 | Borrowing redaction for the unchanged case | MEM-09 | S–M | None | None |
| P3 | Borrowing helpers | MEM-10 | S | None | None |
| Decision | Drop node outputs after their last consumer | retained-by-design | M | Running-execution views | Yes, visible |

MEM-12 and the first four belong in the same PERF RFC as the stateless store work proposed by the stateless
runtime review; MEM-03 and MEM-11 each deserve their own because they touch persisted state.

# RFC OPS-04: Workflow-defined metrics under Host budgets

**Status:** Functional implementation complete, 2026-12-15. WP1–WP6 and WP8 are implemented.
WP7 measurement and replay evidence remain pending in the separate performance work.

**Priority:** **P2.** No release gate depends on it. It lets workflow authors define their own
metrics, including dimensions taken from workflow data such as a node's input or output, and ship
them by publishing a new workflow version, without changing or redeploying the Host.

**Owners:** `engine/host-api` (policy types, budget resolution, document model),
`engine/core` (expression validation for metric sources), `engine/runtime` (resolved policy cache,
evaluation and emission at completion), `infrastructure/telemetry` (descriptors registered at
admission), `hosting` (admission diagnostics), `sdk/rust` and `sdk/typescript` (authoring builders,
Host options), `contracts/1.0.0` (authoring schema and fixtures), `docs/features/21` and `22`. The
observability owner reviews it; the contracts owner decides D2 and D3; the security owner decides
D6 and reviews the source rules in WP2.

**Source analysis:** [Configurable metrics review](../analysis/configurable-metrics.md), parts B,
D, E, F, and H.

**Code baseline:** `e1c3bf7a3c4379b8cfbc06db283520213434b42d` (2026-12-14) plus the uncommitted
OPS-02 telemetry work present on 2026-12-15. Recheck symbols before editing.

**Dependencies:** [OPS-03](RFC-OPS-03-metric-pipeline-and-host-views.md) (WP2 installed recorder,
WP3 timing extractor and labels, WP5 shared completion function, WP7 views and counted series cap,
WP1 and WP8 measurement and emission cost),
[OPS-02](RFC-OPS-02-telemetry-record-volume.md) WP3 (`ready_at` and `attempt_history` facts),
[feature 22](../features/22-observability-and-debugging.md) (label policy),
[feature 24](../features/24-versioning-compatibility-and-contracts.md) (document, schema, and hash
changes), [feature 21](../features/21-configuration-and-deployment.md) (runtime config registry and
hot reload), [feature 3](../features/03-values-types-and-serialization.md) (expression references
and cost bounds).

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), features 3, 21, 22, and 24, the review's parts D, E, and H, and
OPS-03. The owner's decision, refined on 2026-12-15, is fixed: **the workflow defines what is
measured** (metrics, dimensions, value sets, buckets) in the workflow document, at workflow or node
level, and a new metric ships with a new workflow version. **The Host defines only generic budgets
and safety rules**, never a list of metrics, dimensions, or values, so adding a metric never needs a
Host change; the budgets have defaults and can be changed at runtime through the existing runtime
config reload. Implement one work package per commit, in order, after OPS-03 WP2, WP3, WP5, and WP7.
A document, schema, or hash change follows the feature 24 checklist and regenerates outputs with
`./scripts/sync_generated.sh`.

## Summary

The workflow document already carries an inert `workflow.metricsPolicy`, and the SDKs already build
`observations` with value and label expressions, but nothing reads them. This RFC types that field,
adds `nodes[].metrics`, and lets a document declare two kinds of metrics: built-in node families
(latency, queue wait, attempt duration, attempts, retries) that only need to be switched on, and
custom metrics with a name, a kind, an optional observed value, and dimensions whose values come
from expressions over the data a node already sees. Every dimension declares how its values are
bounded: a fixed list, numeric ranges, or "open" with a maximum number of distinct values. At
admission the Host computes each workflow's worst-case series count from those declarations and
compares it with its budgets; at run time the expressions are evaluated on the committed execution
view after the node's transition commits, values outside the declared bounds become `other`, and
the global series cap counts any overflow. Documents without metrics keep their behavior and their
definition hashes.

## Evidence (verified in source, 2026-12-15)

1. `Workflow.metrics_policy: Option<Map<String, Value>>` with `#[serde(default)]` and no
   `skip_serializing_if` ([`header.rs`](../../engine/host-api/src/domain/workflow/document/header.rs));
   an absent policy serializes as `"metricsPolicy": null`
   ([`authoring-structural.json`](../../contracts/1.0.0/fixtures/authoring-structural.json)). The
   1.0.0 authoring schema declares it as `{}`.
2. Nothing at runtime reads `metrics_policy`; the kernel profile rejects it
   ([`profile.rs`](../../engine/core/src/kernel/profile.rs)). The Rust `WorkflowBuilder::metrics_policy`
   and `observations(...)` ([`workflow.rs`](../../sdk/rust/src/authoring/workflow.rs),
   [`observability.rs`](../../sdk/rust/src/authoring/observability.rs)) and the TypeScript
   `metricsPolicy(...)` build it; `Observation` has a name, a type, a value expression, and label
   expressions.
3. Expressions are deterministic and cost-bounded; references use the roots `@event`, `@context`,
   `@node.<id>.output`, `@execution`, `@item`, and `@secret` (feature 3, feature 7,
   `engine/core/src`). A node has no `@input` root: its input is itself built from those references.
4. `Workflow.sensitive_data: Vec<String>` declares sensitive paths
   ([`header.rs`](../../engine/host-api/src/domain/workflow/document/header.rs)).
5. `NodeDefinition` and `Workflow` deny unknown fields; `NodeDefinition.trace: Option<NodeTracePolicy>`
   is the precedent for a typed per-node telemetry policy
   ([`trace_policy.rs`](../../engine/host-api/src/domain/workflow/trace_policy.rs)).
6. `DocumentHash::definition_hash` covers the canonical document; `semantic_fingerprint` removes
   `workflow.name` and `workflow.store_policy`
   ([`hash.rs`](../../engine/host-api/src/domain/workflow/document/hash.rs)).
7. Durable node metrics run after `if !result.committed { return }` in
   [`completion/policy.rs`](../../engine/runtime/src/engine/completion/policy.rs); workflow logs are
   suppressed while `InvocationPhase::Replaying`
   ([`resources.rs`](../../engine/host-api/src/ports/runtime/port_set/runtime_ports/resources.rs),
   [`code_runtime/context.rs`](../../hosting/src/code/code_runtime/context.rs)).
8. `OtlpMetricsRecorder` accepts only names and label keys present in the static `MetricCatalog`
   ([`metrics.rs`](../../infrastructure/telemetry/src/metrics.rs)); `check_observability.py` checks
   static emissions in source and forbids `execution_id`, `run_id`, `request_id`, `node_id`,
   `tenant`, `owner_id`, and `idempotency_key` as label keys.
9. `RuntimeConfigManager` applies keys registered as `Mutability::Dynamic` without a restart through
   Host Admin `ApplyConfig`, keeps eight revisions for rollback, and the registry requires a verified
   application test per dynamic key; `SamplingState` consumes a dynamic telemetry setting through
   atomics and a configuration generation
   ([`runtime_config.rs`](../../engine/runtime/src/runtime_config.rs),
   [`runtime_config_registry.rs`](../../engine/runtime/src/runtime_config_registry.rs),
   [`sampling.rs`](../../engine/runtime/src/telemetry/sampling.rs)).
10. `WorkflowLabelGuard` admits the first N distinct values per process and maps the rest to
    `other` ([`label_guard.rs`](../../engine/host-api/src/telemetry/label_guard.rs)).
11. The workflow compiler caches compiled definitions by definition hash, engine semantics version,
    and operator catalog fingerprint
    ([`compiler/cache.rs`](../../engine/core/src/application/plan/compiler/cache.rs)); Host admission
    returns `HostDiagnostic`s (`HostState::check`, [`host_state.rs`](../../hosting/src/host/host_state.rs)).

## Goals and non-goals

Goals: authors add, change, and remove metrics, including dimensions from workflow data, by
publishing a workflow version; the Host bounds cost and exposure with generic budgets that have safe
defaults and can be changed without a restart; cardinality is bounded by declarations checked at
admission, not by trust; zero cost when a workflow declares nothing; emission exactly once per
committed transition and never during replay.

Non-goals: correlation identifiers in labels; free-form values without a declared bound; changing
the aggregate Host metrics of OPS-03, which a workflow cannot disable; the kernel profile; metrics
from code workflows' own code (a later RFC can expose the same declarations to the Code VM).

## Decided exclusions

1. **No Host list of metrics, dimensions, or values.** The Host never enumerates what a workflow may
   measure. It only sets budgets and safety rules (WP3). This replaces the earlier draft in which the
   Host defined families, label values, and bucket profiles.
2. **No unbounded dimension.** Every dimension declares `values`, `buckets`, or `open` with a
   maximum; a value outside the bound becomes `other`.
3. **No secret or sensitive source.** A metric expression may not reference `@secret`, may not call
   asynchronous Host functions (`$call`), and may not read a path declared in
   `workflow.sensitiveData`. Admission rejects such a document.
4. **No node id, and no hash of it, as a label.** Per-node series use an author-declared alias under
   the key `node` (review E2).
5. **Metric values never reach spans, logs, or events through this feature.** They exist only as
   label values and observations of the declared metrics.

## Decided design

### WP1. Policy types in the contracts

Add `engine/host-api/src/telemetry/policy.rs` with types that own their validation:

- `MetricsPolicy` (the typed `workflow.metricsPolicy`) and `NodeMetricsPolicy` (`nodes[].metrics`):
  `enabled: Option<bool>`, `label: Option<NodeMetricLabel>` (node level), `builtIn:
  BTreeMap<BuiltInFamily, bool>`, and `metrics: BTreeMap<CustomMetricName, CustomMetric>`.
  Workflow-level custom metrics apply to every node that opts in with `metrics.use: [name, ...]`;
  node-level custom metrics apply to that node only.
- `BuiltInFamily`: `node.duration`, `node.queueWait`, `node.attemptDuration`, `node.attempts`,
  `node.retries`, mapped to `flektor_workflow_node_*` descriptors in the static catalog (WP6).
- `CustomMetric`: `kind` (`counter` or `histogram`), `unit` (`1`, `s`, `ms`, `By`, or a short
  author-defined unit), `value: Option<MetricSource>` (required for histograms; counters add 1 or
  the value), `buckets: Option<Vec<f64>>` (histograms), `dimensions: BTreeMap<DimensionKey,
  Dimension>`, `description`.
- `Dimension`: `from: MetricSource` and exactly one bound: `values: Vec<String>`, `buckets:
  Vec<f64>` (numeric ranges rendered as `lt_100`, `100_1000`, `ge_10000`), or `open: { max }`.
- `MetricSource`: an expression from feature 3, restricted by WP2.
- Name and key rules: `CustomMetricName` and `DimensionKey` match `^[a-z][a-z0-9_]{0,63}$`; keys may
  not be a forbidden label key (evidence 8) or `workflow_id`, `node`, `outcome`, which the runtime
  adds.

### WP2. Document model, expression rules, schema, hash, and SDKs

- Replace `Map<String, Value>` with `MetricsPolicy` (`deny_unknown_fields`), keeping
  `#[serde(default)]` and the `null` serialization when absent, so existing canonical bytes and
  definition hashes do not change (D2). Add `NodeDefinition.metrics: Option<NodeMetricsPolicy>` with
  `skip_serializing_if = "Option::is_none"`.
- Validate every `MetricSource` in `engine/core` authoring validation with the existing expression
  compiler: allowed roots `@event`, `@context`, `@node.<id>.output` (including the node's own id),
  `@execution` (non-identifier fields only), and `@item`; reject `@secret`, `$call`, and any path
  covered by `workflow.sensitiveData`; enforce the existing static cost bound plus a metric-specific
  output limit (a scalar; strings longer than 64 bytes become `other` at run time).
- Update `authoring.schema.json`, the structural fixtures (the current `{"sample": true}` and
  `{"mode": "summary"}` examples are replaced by typed ones), and the generated outputs.
- Hash: both fields stay in `definition_hash`, so a metrics change is a new definition version. Per
  D3, remove them from `semantic_fingerprint`, as `store_policy` is removed.
- SDKs: typed Rust `WorkflowBuilder::metrics(...)` and `NodeBuilder::metrics(...)` and TypeScript
  equivalents; the untyped `metrics_policy(Value)` and `observations(...)` builders are replaced
  before publication, following feature 24's rule against pre-release aliases. The kernel profile
  keeps rejecting both fields.

### WP3. Host budgets and safety rules

Add `observability.metrics.workflow` to Host options and runtime config, registered once in
`RuntimeConfigRegistry`. Each key has a default, so a Host that sets nothing still accepts workflow
metrics within the defaults:

| Key | Default | Mutability | Meaning |
| --- | --- | --- | --- |
| `enabled` | `true` | dynamic | Master switch for workflow-defined metrics |
| `maxMetricsPerWorkflow` | 32 | dynamic | Built-in families plus custom metrics declared by one definition |
| `maxDimensionsPerMetric` | 4 | dynamic | Dimension keys per custom metric |
| `maxValuesPerDimension` | 50 | dynamic | Size of a `values` list, a `buckets` list plus one, or an `open.max` |
| `maxNodeLabelsPerWorkflow` | 32 | dynamic | Distinct `node` aliases per definition |
| `maxBucketBoundaries` | 32 | dynamic | Boundaries per histogram or numeric dimension |
| `maxSeriesPerWorkflow` | 5,000 | dynamic | Worst-case series of one definition, computed at admission |
| `openValues` | `allowed` | dynamic | `allowed` or `denied` for `open` dimensions |
| `onExceed` | `reject` | dynamic | `reject` fails admission; `disable` admits the definition without the offending metrics |
| `customPrefix` | `flektor_wf_` | startup only | Prefix of every custom metric name |

The process-wide series cap remains OPS-03 WP7's `maxSeries`. Dynamic keys follow the registry rule
(a verified application test each) and the `SamplingState` pattern: applying a new revision bumps a
budget generation that is part of the resolved-policy cache key (WP5). A lower budget never fails
running executions: definitions that no longer fit lose the offending metrics, and the Host logs one
value-free warning per definition and metric with the `METRICS_BUDGET_EXCEEDED` code.

### WP4. Admission: budget check and diagnostics

During Host admission (`HostState::check` and registration), compute per definition the worst-case
series count: for each enabled metric, the product of its dimension bounds (each plus one for
`other`), times the number of node aliases using it (plus one), times the outcome or result values
the runtime adds. Compare every count and limit with WP3's budgets. Diagnostics carry a stable code,
the document path, the computed number, and the budget, never data values:
`METRICS_BUDGET_EXCEEDED`, `METRICS_OPEN_VALUES_DENIED`, `METRICS_SOURCE_FORBIDDEN`,
`METRICS_NODE_LABEL_INVALID`, and `METRICS_DESCRIPTOR_CONFLICT` (WP6). With `onExceed: reject` an
excess fails admission; with `disable` the definition is admitted and the diagnostic is a warning.
Offline validation (`flektorctl` without a Host) checks the schema, names, source rules, and the
worst-case count against the default budgets, so authors see the result before deploying.

### WP5. Resolution, evaluation, and emission

- Resolve once per `(compiled workflow key, budget generation)` and cache the
  `EffectiveMetricPolicy` beside the compiled workflow: per node, the enabled built-in families, the
  compiled sources of its custom metrics, pre-built static labels (`workflow_id` after
  `WorkflowLabelGuard`, the alias as `Arc<str>`), and per metric its bounds.
- Evaluate sources at the shared post-commit completion site of OPS-03 WP5, **on the committed
  execution view**, after `result.committed`. Everything a source may reference (`@event`,
  `@context`, upstream and own `@node.<id>.output`) is already in that view, so no new value is
  persisted and the evaluation is deterministic. A reference to an output that the view does not
  retain (payload limits or store policy) yields `other`.
- Bound each value: `values` keeps listed strings; `buckets` maps a number to its range; `open` admits
  the first `max` distinct values per `(workflow version, metric, dimension)` with a
  `WorkflowLabelGuard`-style guard and maps the rest to `other`; non-scalar values, strings longer
  than 64 bytes, or characters outside printable ASCII become `other`.
- Emit through the `metrics` facade with the custom metric's full name (`customPrefix` plus name).
  Custom metrics carry `outcome` from the fixed set `succeeded`, `failed`, `cancelled`, `other`, so
  the admission count uses four outcome values for them.
  Built-in families record from the OPS-03 WP3 timing extractor. A `NodeMetricsObserver` port with
  one method, `node_completed(&NodeMetricFacts)`, receives the same facts so embedders can add
  observers without editing the completion site.
- Replay and duplicates: emission happens only for a newly committed transition; a lost CAS race, a
  redelivered job, or recovery of an already committed transition emits nothing; Code workflow
  replay (`InvocationPhase::Replaying`) emits nothing. Delivery stays at most once, as documented in
  feature 22.
- With no metric declared for a node, the completion site performs one branch and no allocation.

### WP6. Descriptors registered at admission

Custom metrics are not in the static `MetricCatalog`, which remains the contract for Flektor-owned
metrics. Admission registers each custom metric's descriptor (full name, kind, unit, label keys
`workflow_id`, `node`, `outcome`, and its dimension keys, bucket boundaries) in a
`DynamicMetricDescriptors` registry that the recorder consults after the static catalog. A
descriptor is identified by its full name; a second definition that declares the same name with a
different kind, unit, label keys, or buckets fails admission with `METRICS_DESCRIPTOR_CONFLICT`, so
one name always means one shape for the backend. Descriptors are released when no admitted
definition references them. The static catalog gains the five `flektor_workflow_node_*` built-in
descriptors and the attribute key `node` (`LowCardinality`, `metric_labels: true`, `spans: false`,
`events: false`, "author-declared alias; never a node id"); feature 22 documents that custom metric
names and dimension keys are the author's contract, not Flektor's. OPS-03 WP7 views can still disable
or drop labels of any custom metric by exact name.

### WP7. Measurement

Using OPS-03 WP1's lanes, run B12 `chain_execution`, the decision workflow reference case, and
`allocation_count` in five configurations: no recorder; recorder and no workflow metrics; two
built-in families on every node; one custom histogram with two dimensions (one `values`, one
`buckets`) on every node; and the previous plus one `open` dimension. Report p50, p95, and
allocations per activation and the change from the second configuration. Run `replay_benchmark` and
a Code workflow replay with a counting recorder and require zero workflow-metric emissions. Record
results under `docs/analysis/measurements/`.

### WP8. Documentation and examples

Update feature 22 (custom metrics, label policy, replay and at-most-once rules, the author's naming
contract), feature 21 (budget keys, defaults, dynamic reload), `docs/features/README.md`, and the
authoring guide with the review's examples: default budgets, a workflow with built-in families and a
custom metric whose dimensions come from the event and the node's output, the resulting series, and
the admission diagnostic for a definition over budget.

## Tests

- WP1: name and key validation; forbidden and reserved keys rejected; each `Dimension` requires
  exactly one bound; histogram without `value` rejected.
- WP2: every existing fixture keeps its definition hash and node fingerprints; typed policies
  round-trip through JSON and YAML; unknown keys rejected; sources using `@secret`, `$call`, or a
  `sensitiveData` path rejected with a path; Rust and TypeScript builders produce identical canonical
  JSON; a metrics-only change alters `definition_hash` but not `semantic_fingerprint` (if D3 is
  accepted); the kernel profile rejects both fields.
- WP3: option validation tables; registry and schema parity; each dynamic key has its application
  test; lowering `maxSeriesPerWorkflow` through `ApplyConfig` disables the offending metric of an
  admitted definition, logs one warning, and fails no running execution.
- WP4: worst-case counts for `values`, `buckets`, `open`, and aliases match hand-computed tables;
  `reject` and `disable` behave as specified; offline validation reports the same count.
- WP5: an HTTP node with a custom histogram `amount` (from `@event.payload.amount`) and dimensions
  `tier` (`values`) and `status` (from `@node.charge.output.statusCode`, `buckets`) records the
  expected series; an unlisted tier and a 70-byte string become `other`; `open.max = 3` maps the
  fourth distinct value to `other`; a forced CAS conflict and a redelivered job record once; a Code
  workflow replay records nothing; with no declaration the site allocates nothing.
- WP6: two definitions sharing a name and shape share the descriptor; a conflicting shape fails
  admission; releasing the last definition releases the descriptor; a static-catalog name cannot be
  reused as a custom name; `check_observability.py` and the snapshot pass.
- WP7: lanes recorded.

## Validation

`./scripts/check.sh affected flektor-contracts flektor-core flektor-runtime flektor-host
flektor-infrastructure-telemetry flektor-sdk`, the `contracts`, `generated`, and `api` suites
(document model, schema, public SDK builders), the TypeScript SDK tests for the builders,
`./scripts/check.sh docs`, and the WP7 lanes.

## Compatibility and performance impact

- Documents without metrics keep their bytes, definition hashes, node fingerprints, and behavior.
- Typing `metricsPolicy` rejects arbitrary content that the schema accepts today. The project is
  pre-1.0, so feature 24 allows the change with updated schemas, fixtures, SDKs, and a changelog
  entry; after publication it would need a major version.
- `nodes[].metrics` is additive in the schema; a Host without this RFC rejects documents that use it
  (unknown field), which is the intended fail-closed behavior.
- Custom metric names are outside the 1.0.0 metric contract; built-in descriptors and the `node` key
  are additive to it.
- Cost: one branch when nothing is declared; otherwise one bounded expression evaluation per
  dimension and one facade emission per metric per node completion, measured in WP7. OPS-03 WP8
  determines the cost of each emission.

## Risks and mitigations

- **An author points an `open` dimension at personal data (for example an email).** Sources may not
  read `sensitiveData` paths or secrets; `open` is capped at `maxValuesPerDimension`; values are
  truncated to 64 printable ASCII bytes; the Host can set `openValues: denied` at runtime; feature 22
  states that dimension values reach the metrics backend and must not identify people.
- **Backend cost grows with every new workflow version.** Each definition is bounded by
  `maxSeriesPerWorkflow` at admission, the process by OPS-03's counted `maxSeries`, and the Host can
  lower budgets or disable a metric by name without a restart.
- **Two workflows disagree on a metric's shape.** Descriptor conflicts fail admission (WP6).
- **Evaluation cost on the completion path.** Sources are compiled once per definition, statically
  cost-bounded, and limited to scalars; WP7 measures them.
- **A dynamic budget change silently removes metrics.** Each removal logs a coded warning per
  definition and metric; the effective policy is visible through admission diagnostics.

## Owner decisions

- **D1.** Node label: author-declared alias under a new `node` key (recommended), node id (requires
  changing feature 22's policy), or a hash of the node id.
- **D2.** Type the existing `workflow.metricsPolicy` before publication (recommended) or add a new
  typed workflow field and leave `metricsPolicy` inert.
- **D3.** Remove the metrics declarations from `semantic_fingerprint` like `store_policy`
  (recommended) or keep them semantic.
- **D4.** Default `onExceed`: `reject` (recommended: the author sees the problem when deploying the
  version) or `disable`.
- **D5.** Default budgets in WP3, and whether `customPrefix` should also be dynamic.
- **D6.** Default for `openValues`: `allowed` with the source rules and caps (recommended, so authors
  need no Host change) or `denied`.
- **D7.** Evaluation point: the committed view at completion (recommended: deterministic, nothing new
  persisted) or the worker during the attempt (would allow sources over the evaluated node input but
  requires carrying values with the attempt result).
- **D8.** Acceptable degradation, using WP7's numbers (suggested targets after OPS-03 WP8: no more
  than 3% p50 on B12 with two built-in families on every node, and no more than 5% with one custom
  histogram with three dimensions on every node).

## Rollback

Each work package reverts on its own. At runtime, `enabled: false` through `ApplyConfig` turns off
every workflow-defined metric without a restart, and OPS-03 views can disable a single custom metric
by name. Reverting WP2 restores the untyped field; documents that used `nodes[].metrics` must drop it
first, which admission reports.

## References

- [Configurable metrics review](../analysis/configurable-metrics.md)
- [RFC OPS-03](RFC-OPS-03-metric-pipeline-and-host-views.md), [RFC OPS-02](RFC-OPS-02-telemetry-record-volume.md)
- [Feature 3](../features/03-values-types-and-serialization.md), [feature 21](../features/21-configuration-and-deployment.md), [feature 22](../features/22-observability-and-debugging.md), [feature 24](../features/24-versioning-compatibility-and-contracts.md)

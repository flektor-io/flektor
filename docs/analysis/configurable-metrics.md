# Configurable metrics review

**Date:** 2026-12-15. **Code baseline:** `e1c3bf7a3c4379b8cfbc06db283520213434b42d` plus the
uncommitted telemetry work in the working tree at the time of writing (OPS-02 export profiles,
`observability.minimumLogLevel`, `observability.summaryEventsEnabled`, and the event attributes
`started_at`, `finished_at`, `retries`, and `summary` in the attribute catalog). Statements that
depend on that uncommitted work say so. Recheck symbols before acting on this review.

**Question.** Which metrics does Flektor emit today, which could it emit, and how can each
workflow, or each node, define its own metrics from the workflow document within limits that the
Host sets?

**Decision taken by the owner.** Configuration is layered with a Host ceiling. The first decision
had the Host define what is permitted (activation, labels, cardinality caps, buckets, and defaults)
and workflows enable or tune within it. On 2026-12-15 the owner refined it: a Host-side list of
metrics or values would require a Host change, and often a redeploy, for every metric a workflow
could declare itself. So **the workflow defines what is measured** (metrics, dimensions taken from
workflow data, value bounds, buckets) at workflow or node level and ships it with a new workflow
version, and **the Host sets only generic budgets and safety rules**, with defaults, changeable at
runtime through the runtime config reload.

**Relation to other work.** This is independent of
[OPS-02](../RFC/RFC-OPS-02-telemetry-record-volume.md), which exports fewer event records with the
same facts, and complements it: per-node metrics reuse the timing facts that OPS-02 WP3 reads from
`NodeState` (`ready_at`) and `attempt_history` (attempt start and duration). The RFCs derived from
this review are [OPS-03](../RFC/RFC-OPS-03-metric-pipeline-and-host-views.md) and
[OPS-04](../RFC/RFC-OPS-04-workflow-and-node-metrics.md).

## Method and evidence levels

Every statement below was checked against the source. Each finding carries one evidence level:

- **Confirmed by reading:** the source shows the behavior on every path that was traced; no test or
  run was made for this review.
- **Measured:** a recorded benchmark or a run backs it, with its source cited.
- **Not verified:** a plausible consequence that needs a test or a measurement first.

No code was changed and nothing was run except read-only searches and a script that counts call
sites of the metric helper functions (see A4).

## Summary

1. **The instrumentation already exists, but the shipped binary exports none of it.** The
   `metrics` crate facade (0.24) is the instrumentation API; `MetricCatalog::ALL` defines 206
   metrics with kind, unit, and allowed label keys; an OTLP recorder exports only catalogued names
   and labels. But no production code installs that recorder as the global recorder, so the
   engine-host binary with the OTLP `metrics` signal exports only the `MetricsSink` port, which the
   runtime never feeds (A1, A2). Confirmed by reading.
2. **The node metrics are mislabeled and measure more than execution.** `flektor_node_duration_seconds`
   and `flektor_node_attempts_total` label `operation` from `execution_kind()` (`MAPPING`,
   `FLEKTOR.HTTP:REQUEST`), while the bounding vocabulary expects `core.mapping`; every node falls
   into `operation="other"`. The duration is `finished_at - started_at` of `NodeState`, and
   `started_at` is the time the node became ready, so it includes queue wait and retry backoff
   (A3). Confirmed by reading.
3. **53 of 154 metric helper functions have no production caller**, among them the storage metrics
   the question asks for (`flektor_executions_purged_total`, `flektor_journal_events_compacted_total`,
   `flektor_store_outbox_pending`) and the compiler, validation-cache, and virtual-queue families
   (A4). Confirmed by a call-site count.
4. **Configuration offers almost no metric control today.** `observability.maxWorkflowLabels`
   (startup only) bounds `workflow_id` values. Buckets, the 10,000-series cap, enablement, and label
   keys are hard-coded; the series cap drops new series silently (C1). Hot reload exists for
   runtime keys marked `Dynamic` and is the model to follow later (C2).
5. **The workflow document already has an inert slot.** `workflow.metricsPolicy` is accepted as any
   JSON value by the 1.0.0 authoring schema and built by the Rust and TypeScript SDKs, but nothing
   at runtime reads it, and the kernel profile rejects it. `nodes[].trace` is the precedent for a
   per-node telemetry policy. Both enter the definition hash; only `name` and `store_policy` are
   removed from the semantic fingerprint (D1–D3).
6. **Feature 22 forbids `node_id` as a metric label**, and the observability check rejects it. A
   per-node label therefore needs a new, declared low-cardinality key; this review recommends an
   author-declared alias whose count per workflow the Host caps, not the node id or a hash (E2).
7. **Replay safety already has a pattern:** durable node and workflow metrics are emitted only after
   the transition committed (`result.committed`), and workflow logs are suppressed while the Code VM
   replays. New metrics must use the same two gates (E3).
8. **The cost of an emission is a registry lookup, not an atomic add.** Each `counter!` or
   `histogram!` call runs `Recorder::register_*`: a linear search of the 206-entry catalog per label,
   two mutexes, and several `String` allocations. PERF-04 described this and rejected its fix only
   because the B19 lane measured a counting recorder, not the OTLP one (G1). The degradation with
   metrics active has never been measured end to end.

**Recommendation.** Fix and complete the existing pipeline first (OPS-03), then let workflows declare
their own metrics (OPS-04): built-in node families switched on per workflow or node, and custom
metrics whose dimensions come from expressions over the data a node already sees, each with a
declared bound (a value list, numeric ranges, or a capped open set). The Host checks each
definition's worst-case series against generic budgets at admission, the runtime evaluates the
sources on the committed view after commit, and Host views plus a counted series cap protect the
process. Keep the `metrics` facade as the neutral instrumentation API and the OTLP data model as the
export standard; express the Host's own controls as views, in the sense of the OpenTelemetry metrics
SDK (per-instrument enablement, attribute-key filtering, and explicit bucket boundaries), enforced
by a recorder decorator that works with any `metrics` backend.

## Part A. Metrics that exist today

### A1. Two pipelines, one of them unused

| Pipeline | Producer | Consumer | Status |
| --- | --- | --- | --- |
| `metrics` facade | `Metrics::*` helpers in [`telemetry/metrics.rs`](../../engine/host-api/src/telemetry/metrics.rs) (feature `metrics`) and direct `metrics::counter!`/`histogram!` calls in the HTTP, SQL, messaging, and data-plane providers | Whatever global recorder the process installed; Flektor ships [`OtlpMetricsRecorder`](../../infrastructure/telemetry/src/metrics.rs) | Compiled into the Host (`hosting` enables `flektor-contracts/metrics`), but nothing in production calls `OtlpMetricsRecorder::install_global` or `metrics::set_global_recorder`; feature 22 says the application must install it. Without it every emission goes to the facade's no-op recorder. |
| `MetricsSink` port | `HostState::emit_metric` (public, for embedders) and one `MetricRecord::default()` probe in [`adapters/remote.rs`](../../engine/runtime/src/adapters/remote.rs) | `OtlpMetricsSink` (one gauge data point per record) and `StdoutJsonSinks` | No runtime code emits through it. `MetricRecord` carries `execution_id`, `node_id`, and `invocation_id`, but both encoders drop them and keep `workflow_id` after the label guard. |

[`apps/loopback/src/otlp.rs`](../../apps/loopback/src/otlp.rs) wires only the `MetricsSink` when the
`metrics` signal is enabled. The OTLP exporter does create a recorder and snapshots it every
`metrics_interval` (15 s by default), but that recorder receives nothing unless it is installed
globally. The stdout exporter has no recorder at all, so catalogued metrics are never written to
stdout. **Confirmed by reading.**

### A2. The catalog and its guards

[`MetricCatalog::ALL`](../../engine/host-api/src/telemetry/catalog.rs) holds 206 descriptors
(name, kind, unit, allowed label keys, alert candidacy, description); feature 22 makes names, kinds,
and label keys part of the 1.0.0 surface, protected by
[`observability-snapshot.json`](../../contracts/1.0.0/fixtures/observability-snapshot.json). The guards
are:

- `OtlpMetricsRecorder` registers a series only if the name is catalogued, the kind matches, every
  label key is allowed for that metric, and no key repeats; otherwise it returns a no-op handle.
- `MetricVocabulary::bounded` maps label values to fixed lists with a fallback (`other`).
- `WorkflowLabelGuard` admits at most `observability.maxWorkflowLabels` distinct `workflow_id`
  values per process (default 256, maximum 4,096); later ones become `other`.
- `TelemetryAttributeCatalog` allows `metric_labels` only for `workflow_id`; `execution_id`,
  `run_id`, and `node_id` are correlation identifiers allowed on spans only.
- [`check_observability.py`](../../scripts/internal/check_observability.py) checks that production
  emissions use catalogued names and rejects the label keys `execution_id`, `run_id`, `request_id`,
  `node_id`, `tenant`, `owner_id`, and `idempotency_key`.

The reference workflow in the snapshot records label **keys** only, not values, so it cannot detect
the wrong `operation` value described in A3.

Families by area (from the catalog; counts are descriptors):

| Area | Examples (labels) | Emitted today |
| --- | --- | --- |
| Execution | `flektor_workflow_duration_seconds`, `flektor_workflow_total` (`workflow_id`, `terminal_state`) | Durable path only (A3) |
| Node and attempt | `flektor_node_duration_seconds`, `flektor_node_attempts_total` (`operation`, `outcome`), `flektor_node_failures_by_behavior_total` (`behavior`), `flektor_node_panics_total` | Yes, with the defects in A3 |
| Worker and queues | `flektor_worker_queue_depth`, `flektor_worker_queue_oldest_age_seconds`, `flektor_worker_admission_wait_seconds`, `flektor_worker_inflight`, `flektor_vqueue_*` | Worker yes; `flektor_vqueue_*` no (A4) |
| Dependencies and connectors | `flektor_dependency_*` (`dependency`, `class`), `flektor_http_requests_total` (`binding`, `status_class`), `flektor_http_request_duration_seconds` (`binding`), `flektor_sql_*` (`binding`, `operation`), `flektor_external_reservations_active` (`connector`) | Yes |
| Flow control | `flektor_flow_control_release_pending`, `_age_seconds`, `_lag_seconds`, `_total` | Yes |
| Storage | `flektor_store_commit_duration_seconds`, `flektor_durable_outbox_pending`, `flektor_executions_purged_total` (`scope`), `flektor_journal_events_compacted_total`, `flektor_archive_*` | Partly (A4) |
| Waits | `flektor_promise_wait_seconds`, `flektor_human_task_wait_seconds`, `flektor_worker_resume_wait_seconds` | Only the worker one (A4) |

`flektor_external_reservations_active{connector}` is a gauge incremented and decremented by
[`external_execution.rs`](../../hosting/src/support/external_execution.rs) around Python, shell,
Docker, Kubernetes, and SSH calls; unknown connectors use `unknown`.

### A3. Defects in the node, HTTP, and stateless metrics

1. **Every node is `operation="other"`.** [`completion/policy.rs`](../../engine/runtime/src/engine/completion/policy.rs)
   passes `RuntimePortSet::effective_kind(...)`, which returns `Operation::execution_kind()`:
   uppercase control kinds (`MAPPING`, `DELAY`, `WAIT_EVENT`) or the uppercased custom kind
   (`FLEKTOR.HTTP:REQUEST`). `MetricVocabulary::NODE_OPERATIONS` lists `core.delay`,
   `core.mapping`, and four other lowercase `core.*` names, so the exact match never succeeds. The
   unit test that calls `node_finished("FLEKTOR.HTTP:REQUEST", ...)` only checks that emission is a
   no-op without a recorder. **Confirmed by reading.**
2. **Node duration includes queue wait and backoff.** The same site computes
   `finished_at - started_at` from `NodeState`. OPS-02 evidence 12 shows that `started_at` is set
   when the transition that makes the node ready runs, so the value is ready-to-finish latency, not
   execution time. The node operator span (`emit_activity_attempt_span` in
   [`telemetry/spans.rs`](../../engine/runtime/src/telemetry/spans.rs)) also measures
   `duration_ms` from that time to the attempt record. The real attempt start and duration are in
   `AttemptRecord.started_at` and `execution_duration_ms`. **Confirmed by reading.**
3. **`outcome` loses statuses.** `NODE_OUTCOMES` is `succeeded`, `failed`, `retrying`, `suspended`,
   `cancelled`; `NodeStatus` also produces `skipped`, `compensating`, and `compensated`, which become
   `other`. **Confirmed by reading.**
4. **HTTP duration covers successes only and timeouts are not counted.** In the HTTP provider
   ([`provider/mod.rs`](../../connectors/http/provider/src/provider/mod.rs)),
   `flektor_http_requests_total{binding,status_class}` is incremented after a response arrives; a
   transport error or timeout returns earlier through `provider_failed`
   ([`transport.rs`](../../connectors/http/provider/src/provider/transport.rs)), which classifies
   `Timeout` or `Transient` but records no metric. `flektor_http_request_duration_seconds{binding}`
   is recorded only after the body was read successfully and has no `status_class`. Calls that go
   through the capability registry do report `flektor_dependency_errors_total{class}` with
   `timeout` among the classes ([`capability_registry.rs`](../../sdk/rust/src/runtime/builder/capability_registry.rs)).
   **Confirmed by reading.**
5. **Stateless executions emit no node or workflow metrics.** `Metrics::node_finished` and
   `Metrics::workflow_finished` are called only from `completion/policy.rs`. The local runner
   ([`local/runner.rs`](../../engine/runtime/src/local/runner.rs)) emits `NodeFinished` events itself
   and calls neither. **Confirmed by reading.**

### A4. Catalogued metrics that are never emitted

A script listed the 154 functions of `impl Metrics` whose body calls a `metrics` macro and searched
the production sources (excluding tests, test support, and `telemetry/metrics.rs`) for
`Metrics::<function>(`. 101 have callers; 53 have none, and their metric name constants are not used
elsewhere either (spot-checked for eight names). They include:

- storage: `executions_purged`, `journal_events_compacted`, `store_outbox_pending_observed`,
  `store_commit_failure_observed`, `store_not_ready_observed`, `restore_divergence_observed`;
- waits: `promise_wait_seconds`, `promise_finished`, `human_task_wait_seconds`, `human_task_finished`;
- the virtual queue: `vqueue_depth`, `vqueue_wait`, `vqueue_run`, `vqueue_blocked`,
  `vqueue_throughput`, `vqueue_oldest_age`;
- caches: `workflow_compiler_hit/miss/eviction/entries`, `validation_cache_hit/miss/eviction/entries`;
- entities, state, identity, invocation, combinator, scheduler, and backlog families.

Their descriptors stay in the 1.0.0 contract and in `docs/reference/metrics.md`, so a reader expects
series that will never appear. **Confirmed by a call-site count;** a helper could still be called
through a path the search does not see (for example a macro), which a per-function test would
settle.

## Part B. Inventory of possible metrics

Costs: **C0** an atomic or branch on a value already in scope; **C1** one facade emission (a
registry lookup today, see G1); **C2** a new computation or a value not in scope; **C3** a new store
query. "Where" names the owner that already holds the value.

| Metric (proposed name) | Kind | Labels | Where the data is | Cost | Status |
| --- | --- | --- | --- | --- | --- |
| Execution duration and count | histogram, counter | `workflow_id`, `terminal_state` | `ExecutionView.started_at/finished_at` at the terminal transition | C1 | Exists, durable only |
| Execution suspensions, wakes, timeouts | counter | `workflow_id`, `reason` | `ExecutionSuspended`, `WaitWoken`, `WaitTimedOut` emission sites in `suspension/decision.rs` and `wake_finalize.rs` | C1 | New |
| Node latency (ready to finish) | histogram | `operation`, `outcome` | `NodeState.started_at/finished_at` | C1 | Exists as `flektor_node_duration_seconds` (A3) |
| Node queue wait (`flektor_node_queue_wait_seconds`) | histogram | `operation` | `NodeState.started_at` (ready) and the first `AttemptRecord.started_at` | C1 | New; same facts as OPS-02 WP3 |
| Attempt execution time (`flektor_node_attempt_duration_seconds`) | histogram | `operation`, `result` | `AttemptRecord.execution_duration_ms` | C1 per attempt | New |
| Attempts and retries | counter | `operation`, `outcome` | `attempt_history` length and `retrying` entries | C0–C1 | Exists for attempts; retries new |
| Retry backoff wait | histogram | `operation` | gap between one attempt's `at` and the next one's `started_at` | C2 | New |
| Node failures by error class | counter | `operation`, `error_code` | `AttemptRecord.failure` (`NodeFailure` with a typed `ErrorCode`) | C1 | New; `error_code` is low cardinality but not yet a metric label |
| Per-workflow, per-node variants of the four node metrics | as above | `workflow_id`, `node` (declared alias) | same | C1 | New, opt-in (Part E) |
| Custom workflow metrics (for example an amount by customer tier and response status) | counter, histogram | `workflow_id`, `node`, `outcome`, author-declared dimensions | expressions over `@event`, `@context`, and `@node.<id>.output` in the committed execution view | C2 per dimension | New, declared in the document (OPS-04) |
| HTTP requests by status class | counter | `binding`, `status_class` | HTTP provider | C1 | Exists; add `error`/`timeout` classes for transport failures |
| HTTP duration | histogram | `binding`, `status_class` | HTTP provider `started.elapsed()` | C1 | Exists for successes only |
| HTTP timeouts | counter | `binding` | `provider_failed` (`is_timeout()`) | C1 | New |
| Dependency in-flight, waits, errors | gauge, histogram, counter | `dependency`, `class` | capability registry | C1 | Exists |
| Worker queue depth, oldest age, admission wait | gauge, histogram | none or `queue_class` | housekeeping and worker loop | C1 | Exists |
| Job claim latency (enqueue to claim) | histogram | `queue_class` | queue timestamps in the job queue (`queue_wait_observed` is campaign-only today) | C1 | New as an exported metric |
| Flow-control release pending, age, lag | gauge, histogram | none | `commit.rs`, housekeeping | C1 | Exists |
| Commit duration and conflicts | histogram, counter | none | store commit | C1 | Exists |
| Journal bytes per commit | histogram | none | encoded event size at commit (PERF-18 measured it) | C2 | New |
| Outbox pending and oldest age | gauge | `outbox` | `durable_backlog_stats` | C3, periodic | Exists in housekeeping; the store-level helper is unused (A4) |
| Executions purged, journal events compacted | counter | `scope` | retention and purge paths | C1 | Catalogued, never emitted (A4) |
| Workflow log records suppressed by level | counter | `level` | OPS-02 WP5 filter | C0 | New |

Metrics never proposed here: anything labeled with `execution_id`, `run_id`, `invocation_id`,
tenant, request values, or free-form error text.

## Part C. Current configuration

### C1. What a Host can set

| Setting | Where | Mutability | Effect |
| --- | --- | --- | --- |
| `observability.maxWorkflowLabels` | [`runtime-config.schema.json`](../../scripts/schemas/runtime-config.schema.json), `EngineRuntimeConfig` | startup only | `WorkflowLabelGuard` capacity |
| `observability.sinkTimeoutMs` | same | startup only | Sink call timeout |
| `observability.minimumLogLevel`, `observability.summaryEventsEnabled` | same (uncommitted OPS-02 work) | startup only | Log filter, summary attribute |
| `telemetry.spans.enabled`, `telemetry.spans.sampleRateBasisPoints` | same; Host path `observability.spans.*` | **dynamic** | Span sampling |
| `observability.otlp.signals`, `exportProfile`, `maxEventRecordBytes`, `gzip`, `exportTimeoutMs` | [`host-options.schema.json`](../../scripts/schemas/host-options.schema.json), [`sdk/rust/src/host/config.rs`](../../sdk/rust/src/host/config.rs) | Host start | Exporter selection and shape |
| `OtlpExporterOptions::metrics_interval` | [`otlp.rs`](../../infrastructure/telemetry/src/otlp.rs) | code only (15 s) | Snapshot period |

Hard-coded in the recorder: `MAX_SERIES = 10_000`, and three bucket sets chosen by unit (seconds,
milliseconds, bytes). When the registry is full, `register` returns `None` and the caller gets a
no-op handle; nothing counts the lost series (`TelemetryDrops` is not called). No setting enables
or disables a metric or a family, or drops a label.

### C2. Hot reload

[`RuntimeConfigManager`](../../engine/runtime/src/runtime_config.rs) validates a whole snapshot,
applies keys registered as `Mutability::Dynamic` immediately, keeps startup-only changes as
`pending_restart`, retains eight revisions for rollback, and records
`flektor_runtime_config_reloads_total{outcome}`. Each key is declared once in
[`runtime_config_registry.rs`](../../engine/runtime/src/runtime_config_registry.rs) with a change
class, mutability, kind, default, and Host options path; the registry rejects a dynamic key without
a verified application test. `apply_runtime_config` in
[`kernel/engine.rs`](../../engine/runtime/src/kernel/engine.rs) pushes values into the ports and
process-wide singletons. [`SamplingState`](../../engine/runtime/src/telemetry/sampling.rs) shows how
a dynamic telemetry setting is consumed safely: atomics plus a configuration generation that is part
of every cache key. Feature 21 documents the precedence
`Default < HostOptions < provider < runtime profile < node policy`.

Consequence for this design: the Host budgets for workflow metrics can be registered as dynamic
keys from the start, so an operator changes a limit through Host Admin `ApplyConfig` without a
restart, reusing the generation pattern so that a per-definition resolved policy is recomputed after
a reload.

## Part D. The workflow document

### D1. Existing slots

- `workflow.metricsPolicy`
  ([`header.rs`](../../engine/host-api/src/domain/workflow/document/header.rs)) is
  `Option<Map<String, Value>>`. The 1.0.0 authoring schema declares it as `{}` (any value). The Rust
  `WorkflowBuilder::metrics_policy` and `observations(...)` and the TypeScript `metricsPolicy(...)`
  build it; `Observation` carries a name, a type, a value expression, and label **expressions**.
  Fixtures contain `{"sample": true}` and `{"mode": "summary"}`. No runtime code reads it; the
  kernel profile ([`profile.rs`](../../engine/core/src/kernel/profile.rs)) rejects it as "Host
  metrics policy is outside kernel.v1".
- `nodes[].trace` (`NodeTracePolicy`) and `workflow.trace` (`WorkflowTracePolicy`) in
  [`trace_policy.rs`](../../engine/host-api/src/domain/workflow/trace_policy.rs) are typed,
  `deny_unknown_fields`, bounded (64 capture paths, depth 16), and govern span names, attributes, and
  capture. They are the precedent for a typed per-node telemetry policy.
- `NodeDefinition` and `Workflow` deny unknown fields, so a new node field is rejected by older
  Hosts instead of being ignored.

### D2. Hash and canonicalization

[`DocumentHash`](../../engine/host-api/src/domain/workflow/document/hash.rs) hashes the canonical
document: `definition_hash` covers every field; `semantic_fingerprint` removes `workflow.name` and
`workflow.store_policy`. So any metrics declaration changes the definition hash, a new definition
version, and the version pins of new executions. Removing it from the semantic fingerprint, as
`store_policy` is, would let semantic diff and compatibility checks treat a metrics-only change as
non-semantic; that is an owner decision (OPS-04).

### D3. Versioning (feature 24)

The project is pre-1.0 (workspace version 0.1.0, REL-00 open). Feature 24 says not to preserve a
removed pre-release API through aliases, and that a format change after publication needs a major
version. Typing `metricsPolicy` narrows a field that accepts anything today; before publication it
is a contract change with a schema, fixture, and SDK update, not a compatibility break for
published users. A new `nodes[].metrics` field is additive in the schema, and older Hosts reject
documents that use it.

## Part E. Policy

### E1. Cardinality

The series count of one metric is the product of its label value counts. For an opt-in per-node
histogram with `workflow_id` (256 by default), a node alias (say 32 per workflow), and five
outcomes, there are 40,960 series, each with 15 bucket counters: four times the recorder's
10,000-series cap, which then drops new series silently (C1). Cardinality must therefore be bounded
in three places: per label (allowlists, guards), per workflow version (aliases per definition), and
globally (series cap with a counted overflow, and an `other` bucket). When workflows declare their
own dimensions, the per-version bound comes from the declarations: every dimension states its bound,
so the Host can compute the worst case at admission and compare it with a budget instead of
enumerating allowed values.

### E2. The node label

| Option | Cardinality | Readable | Policy fit | Assessment |
| --- | --- | --- | --- | --- |
| Node id as label | up to `MAX_NODES` (8,192) per workflow version; ids change between versions | yes | Breaks feature 22 and the observability check (`node_id` is a correlation identifier) | Rejected unless the owner changes the policy |
| Hash of the node id | same as the id | no; needs a lookup table | Avoids the key name, not the cardinality | Rejected: no benefit over the id |
| Author-declared alias (`nodes[].metrics.label`) under a new key `node` | chosen by the author, capped by the Host per workflow (`maxNodeLabelsPerWorkflow`) and validated against a pattern | yes | A new low-cardinality key reviewed in the catalog; several nodes may share one alias | **Recommended** |
| No node label, only `operation` | bounded by registered operator kinds | partly | Fits today | Default when a workflow requests nothing |

### E3. Replay and duplicates

- Durable path: `Metrics::node_finished` and `workflow_finished` run after `if !result.committed`
  returns early, so a lost CAS race, a redelivered job, or a recovery that finds the transition
  already committed emits nothing. New per-node metrics must be emitted at the same point.
- Code workflows: `RuntimePorts::emit_log` drops records while `request.replaying && !on_replay`,
  where `replaying` comes from `InvocationPhase::Replaying` in
  [`code_runtime/context.rs`](../../hosting/src/code/code_runtime/context.rs). Any metric emitted from
  a code path must use the same gate.
- `flektorctl workflow check-replay` and the testing replay do not install a recorder; they must
  stay emission-free by construction, which a test should assert.
- Delivery is at most once: a crash between commit and emission loses that observation. This
  matches the current design and should be documented, not fixed.

## Part F. Existing mechanisms to reuse

- **Bounded vocabularies:** `MetricVocabulary::bounded`, `dependency_binding` (pattern plus length),
  `external_connector_label`; `input_capture_status` (`projected`, `omitted_policy`,
  `omitted_budget`) is another fixed status vocabulary. They bound values; they do not redact.
- **Redaction:** `RedactedJson`, `SecretScope::redact_value`, and redaction plans handle values.
  Redaction cannot make a label value safe after the fact, so OPS-04 prevents instead: metric
  sources may not read `@secret` or paths declared in `workflow.sensitiveData`, every dimension has a
  declared bound, and values are truncated and limited to printable ASCII.
- **Spans:** the node operator span carries only `workflow_id`, `node_id`, `result`, and
  `duration_ms` (filtered by `retain`); HTTP calls receive the W3C trace context in outgoing headers.
  No `http.*` attribute exists in the attribute catalog, so per-request status codes are visible only
  in the HTTP metrics.
- **Admission diagnostics:** Host admission (`HostState::check`) returns `HostDiagnostic`s for a
  document; a definition whose declared metrics exceed the Host budgets fits there.
- **Precompiled per-definition state:** the workflow compiler caches compiled definitions keyed by
  definition hash, engine semantics version, and operator catalog fingerprint; a resolved metrics policy belongs beside it so the hot path reads, not computes.

## Part G. Performance

### G1. Cost per emission today

`metrics::counter!(name, labels...)` calls `Recorder::register_counter` on every call. In
`OtlpMetricsRecorder`, that runs `SeriesKey::try_from`, which calls `MetricCatalog::get` (a linear
search of 206 descriptors) once plus `allows_label` (another search) per label, takes the
`WorkflowLabelGuard` mutex for `workflow_id`, allocates the name and every label as `String`, then
takes the registry mutex and clones an `Arc`. `Metrics::node_finished` does this twice per node
completion and also allocates the two label strings before the macros. PERF-04 E4 described the same
path; its WP3 (a handle cache) was rejected before implementation because B19 `metrics_emit` uses a
`CountingRecorder` and does not exercise this registry
([measurement](measurements/2026-11-16-perf-04-windows.md)). **Confirmed by reading; not measured.**

### G2. Sensitive paths and affected benchmarks

The node completion site in `completion/policy.rs` runs once per node after commit; worker metrics
run per job; HTTP metrics run per request. Benchmarks that cover these paths:
`runtime_benchmark` (B12 `chain_execution`, B19 `metrics_emit`), `decision_workflow_benchmark`,
`host_public_benchmark`, `activation_cost_benchmark`, `allocation_count`, `http_benchmark`, and
`replay_benchmark` (to prove zero emissions). None runs with the OTLP recorder installed, so the
degradation with metrics enabled is unknown. OPS-03 WP1 adds the lanes; the expected order is a
few microseconds per node completion with the current registry path, which matters for short
in-memory nodes and is noise for HTTP nodes, but that is a hypothesis to measure.

### G3. Disabled must cost nothing

With metrics disabled for a workflow, the completion site should execute one branch on a value
resolved at definition load, with no allocation. With the facade's no-op recorder, the current
helpers still allocate label strings before calling the macro (`node_type.to_string()`), so even
"no recorder" is not free today. **Confirmed by reading.**

## Part H. Design

### H1. Principles applied

- **Neutral standard.** Instrumentation uses the `metrics` facade, already a workspace dependency and
  backend-agnostic; export uses the OTLP metrics data model already implemented. No OpenTelemetry
  SDK dependency is needed. The Host's own controls adopt the OpenTelemetry "view" concept: per
  instrument, enable or drop, keep only listed attribute keys, and set explicit bucket boundaries.
- **Single responsibility and dependency direction.** Policy types and their validation live in
  `engine/host-api` (contracts); resolution is a pure function there. The runtime only asks a
  resolved policy whether and how to record. Enforcement of views lives in the recorder adapter in
  `infrastructure/telemetry`. Connectors keep emitting through the facade and never see policy.
- **Open for extension.** A `ViewRecorder<R: Recorder>` decorator applies Host views to any
  `metrics` recorder, so an embedder who installs a Prometheus or StatsD recorder gets the same
  controls. New metric families are catalog entries plus one observer at their owner; no switch in a
  central function grows.
- **DRY.** One extractor of node timing facts from `NodeState` and `attempt_history` feeds both the
  OPS-02 WP3 event attributes and the node metrics. Dimension sources reuse the existing expression
  compiler and its cost bounds. Label bounding uses the existing vocabulary and guard types.
- **No hard-coding.** Buckets, the series cap, the metric interval, and enablement move from
  constants to Host options with the current values as defaults.

### H2. Layered resolution

```text
Host budgets and safety rules (code defaults + HostOptions/runtime config, dynamic keys)
   │  limits only: metrics per workflow, dimensions per metric, values per dimension,
   │  node aliases, bucket boundaries, worst-case series per workflow, open values on/off
   ▼
Workflow declarations (workflow.metricsPolicy) ──┐  what is measured: built-in families,
   ▼                                            ├─ custom metrics, dimensions and their bounds
Node declarations (nodes[].metrics)            ──┘
   ▼
Admission: worst-case series per definition vs budgets → admit, reject, or disable with diagnostics
   ▼
resolve() once per (definition version, budget generation) → EffectiveMetricPolicy (cached)
   ▼
Post-commit completion site: evaluate bounded sources on the committed view, bound values,
facade call
   ▼
ViewRecorder (Host views: disable or drop labels by metric name, counted series cap) → OTLP
```

The workflow decides what to measure and how each dimension is bounded; the Host only limits how
much. A new metric therefore ships with a new workflow version, and the Host changes only when an
operator wants different limits, which the runtime config reload applies without a restart.

### H3. Alternatives considered

| Alternative | Why not chosen |
| --- | --- |
| Host defines the allowed families, label values, and bucket profiles (earlier draft) | Every new metric or dimension value would need a Host configuration change, and a restart for startup-only keys; the owner rejected it on 2026-12-15 |
| Free label expressions without declared bounds (as `Observation.labels` allows today) | Unbounded cardinality and value leakage; the chosen design keeps expressions but requires a declared bound per dimension and checks the worst case at admission |
| Adopt the OpenTelemetry Rust SDK and its views | New dependency tree and footprint (PERF-07), a second instrumentation API beside the facade already used by connectors; the view concept is reused without the dependency |
| Enforce workflow policy only in the recorder | The recorder sees labels, not the workflow document; aliases, sources, and bounds must be applied at the emission site |
| Evaluate dimensions in the worker during the attempt | Would allow sources over the evaluated node input, but values would have to travel with the attempt result and be persisted or lost on redelivery; the committed view already holds every allowed reference (OPS-04 D7) |
| Emit workflow metrics from the event sink | The sink receives only `RuntimeEvent`, is skipped by export profiles, and would tie metrics to log export |
| Log-based metrics in the backend | Works today from code workflows, but pays log ingestion per execution and has no Flektor-side bound |

## Examples

### Host budgets (HostOptions JSON)

A Host that sets nothing uses these defaults. This one only adds an exporter and two views:

```json
{
  "observability": {
    "otlp": { "endpoint": "https://otel-collector:4318", "signals": ["metrics", "traces"] },
    "metrics": {
      "maxSeries": 50000,
      "views": [
        { "metric": "flektor_workflow_total", "keepLabels": ["terminal_state"] },
        { "metric": "flektor_worker_batch_size", "enabled": false }
      ],
      "workflow": {
        "enabled": true,
        "maxMetricsPerWorkflow": 32,
        "maxDimensionsPerMetric": 4,
        "maxValuesPerDimension": 50,
        "maxNodeLabelsPerWorkflow": 32,
        "maxSeriesPerWorkflow": 5000,
        "openValues": "allowed",
        "onExceed": "reject"
      }
    }
  }
}
```

### Workflow and node declarations

```json
{
  "apiVersion": "1.0.0",
  "workflow": {
    "id": "payments",
    "entry": ["charge"],
    "metricsPolicy": {
      "builtIn": { "node.queueWait": true, "node.attemptDuration": true }
    }
  },
  "nodes": [
    {
      "id": "charge",
      "operation": "FLEKTOR.HTTP:REQUEST",
      "metrics": {
        "label": "psp_charge",
        "metrics": {
          "charge_amount": {
            "kind": "histogram",
            "unit": "1",
            "value": "@event.payload.amount",
            "buckets": [10, 100, 1000, 10000],
            "dimensions": {
              "tier": { "from": "@event.payload.customer.tier", "values": ["gold", "silver", "bronze"] },
              "status": { "from": "@node.charge.output.statusCode", "buckets": [300, 400, 500] },
              "country": { "from": "@event.payload.country", "open": { "max": 30 } }
            }
          }
        }
      }
    },
    {
      "id": "notify",
      "operation": "FLEKTOR.HTTP:REQUEST",
      "metrics": { "enabled": false }
    }
  ]
}
```

Worst case for `charge_amount`: (3 + 1) tiers × (3 + 1) status ranges × (30 + 1) countries × 2 node
labels (`psp_charge` and `other`) × 4 outcome values (`succeeded`, `failed`, `cancelled`, `other`) =
3,968 series, below the default `maxSeriesPerWorkflow` of 5,000, so admission accepts it. Each
histogram series also carries one counter per bucket in the backend.

### Resulting series (OTLP rendered as text)

```text
flektor_wf_charge_amount_bucket{workflow_id="payments",node="psp_charge",outcome="succeeded",tier="gold",status="lt_300",country="AR",le="1000"}  87
flektor_wf_charge_amount_count{workflow_id="payments",node="psp_charge",outcome="failed",tier="other",status="ge_500",country="other"}  4
flektor_workflow_node_queue_wait_seconds_bucket{workflow_id="payments",node="psp_charge",le="0.05"}  412
flektor_workflow_node_attempt_duration_seconds_bucket{workflow_id="payments",node="psp_charge",result="succeeded",le="1"}  398
flektor_node_duration_seconds_count{operation="flektor.http:request",outcome="succeeded"}  1250
flektor_http_requests_total{binding="psp",status_class="timeout"}  3
flektor_telemetry_dropped_total{sink="metrics",reason="series_limit"}  0
```

`notify` produces no workflow series; it still counts in the aggregate Host metrics, which the
workflow cannot disable.

### A definition over budget

If `country` declared `"open": { "max": 500 }`, admission would fail with
`METRICS_BUDGET_EXCEEDED` at `nodes[0].metrics.metrics.charge_amount.dimensions.country`
(500 exceeds `maxValuesPerDimension` 50), and a worst case above 5,000 would fail at the metric path
with the computed count. With `"onExceed": "disable"` the definition is admitted without that metric
and the same diagnostic is a warning. A source such as `"@secret.psp.key"` or a path listed in
`workflow.sensitiveData` fails with `METRICS_SOURCE_FORBIDDEN`. An operator can raise or lower any
budget with Host Admin `ApplyConfig` without restarting.

### Questions an operator can answer

- p95 charged amount for gold customers:
  `histogram_quantile(0.95, sum by (le) (rate(flektor_wf_charge_amount_bucket{tier="gold"}[5m])))`
- p95 queue wait of `psp_charge`:
  `histogram_quantile(0.95, sum by (le) (rate(flektor_workflow_node_queue_wait_seconds_bucket{node="psp_charge"}[5m])))`
- share of PSP timeouts:
  `sum(rate(flektor_http_requests_total{binding="psp",status_class="timeout"}[5m])) / sum(rate(flektor_http_requests_total{binding="psp"}[5m]))`

In Datadog, the OTLP intake maps these to metrics with the same names and the labels as tags.

## Assessment and limits

| Finding | Evidence | RFC |
| --- | --- | --- |
| Catalog recorder never installed by the engine-host binary | Confirmed by reading | OPS-03 WP2 |
| Node `operation` always `other`; duration includes queue wait | Confirmed by reading | OPS-03 WP3 |
| HTTP duration only on success, timeouts uncounted | Confirmed by reading | OPS-03 WP4 |
| Stateless runner emits no node or workflow metrics | Confirmed by reading | OPS-03 WP5 |
| 53 helpers never called | Call-site count | OPS-03 WP6 |
| Series cap drops silently; buckets and caps hard-coded | Confirmed by reading | OPS-03 WP7 |
| Emission cost and end-to-end degradation | Not measured | OPS-03 WP1, OPS-04 WP7 |
| Workflow-defined metrics under Host budgets | Design | OPS-04 |

Limits of this review: nothing was run against a live collector; the claim that the engine-host
binary exports no catalogued metric rests on the absence of any production call to
`install_global` or `set_global_recorder`, and OPS-03 WP2 starts with a test that proves it before
changing anything. The cost estimates in G1 and G2 are hypotheses until OPS-03 WP1 measures them.
The proposed configuration keys and DSL shapes are illustrations for the RFCs, not decided names.

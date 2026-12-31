<a id="observabilidad-y-debugging"></a>
# Observability and debugging

<a id="resumen"></a>
## Summary

The runtime integrates sinks, metrics, facts, and spans; decisions must not depend on a sink
working. Identity, timeline, typed errors, snapshots/replay, and the private CLI help with
diagnostics.

<a id="capacidades"></a>
## Capabilities

### Workflow message diagnostics

`ExecutionTrace` aggregates wall-clock execution duration, active duration per attempt, pauses,
retries, waits, satisfied edges (`from`, `to`, `on`, declaration index), typed attempt failures,
skip reasons, compensation links, and readiness causes. The host includes it as `trace` in the
terminal result, and `Worker.execution_trace(execution)` queries it while the execution remains
retained. The stateless managed Host retains terminal executions in memory for five minutes and at
most 256 terminal executions by default; a process restart still loses all execution state. By
default, the trace omits node outputs and payloads.
`Worker.start_with_options` and its equivalents accept
`include_node_outputs`; when enabled, the trace adds only committed final outputs after API
redaction. The typed workflow `trace.capture` policy selects `none`, `declared`, or `all` inputs and
outputs. Each node can declare `trace.input` and `trace.output` policies with dotted `fields`, extra
`mask` paths or field names, and `enabled: false` to opt out of workflow-level `all` capture. Workflow
redaction runs before node masks and projection, so selecting a sensitive field never restores its
value. Projection retains only selected fields; absent paths are ignored. The `nodeOutputsStatus`,
`inputCaptureStatus`, `outputs`, and `outputCaptureStatus` fields distinguish complete capture,
projection, policy omission, unavailability, and budget omission.

Resolved inputs for failed attempts are captured by default after workflow redaction; Host
observability options can disable that capture. Inputs and outputs share a 256 KiB compact UTF-8 JSON
trace budget. Node-specific policies receive priority over workflow-level `all` captures. When the
budget is exceeded, complete values are omitted in stable order without truncating them or changing
the terminal result. A trace that reports budget omissions is not a complete decision record. The
`include_node_outputs` start option keeps its existing behavior and combines with the node policy;
the policy's masks and projection apply when both request an output.
The output-capture opt-in is retained for the execution, and terminal traces remain queryable during
the stateless retention window. When span export is enabled with a configured span sink, the trace
and terminal result include the W3C `traceId`; `flektorctl execution list --trace-id` finds matching
executions through the control API. Metrics remain free of execution identifiers. The Rust runtime
computes the trace; SDKs convert the protocol JSON. The owner is `engine/host-api/src/domain/state/trace.rs`;
`hosting/src/embedded_host.rs` redacts it using the workflow definition and exposes the same trace
through `TakeExecutionResult` and `GetExecutionTrace`. The
`sdk/rust/tests/protocol/embedded_host.rs` suite verifies stateless success/failure, a local durable
PortBridge, querying while the snapshot is retained, and invariance of result, state, and journal
when the budget is exceeded. Rust and TypeScript tests check the option and terminal round-trip.
Durations are in milliseconds: `totalDurationMs` and `elapsedDurationMs` are
wall-clock time, `executionDurationMs` sums active operation time, and the separate fields expose
pauses/retries/waits.

### Stateless execution audit

Hosts can install an `ExecutionAuditPort` through `AdapterBundle::execution_audit`; the Rust SDK
exports in-memory and JSON-lines standard-output adapters under `flektor_sdk::execution_audit` for
tests and local development. The port is optional. Without one, execution behavior is unchanged and
`GetHostStatus.auditMode` is `none`. With a port, the default `audit.begin=true` requires the Host
to accept a begin record before the execution record is committed or a job is enqueued. A begin
failure rejects the start with `AUDIT_UNAVAILABLE` (or `AUDIT_CONFLICT` when the same execution
identity has different content), and no node runs. Setting `audit.begin=false` reports
`completion_only`; the Host still requires an accepted completion before releasing a terminal result.

The begin record includes the workflow identity and definition digest, caller identity, request and
idempotency identifiers, Host build identity, and a SHA-256 digest of the input. It never stores the
raw input. The completion record includes terminal status, stable error code, the normally redacted
trace under its existing capture budget, and an output digest. Trace inputs or outputs appear only
when the regular trace policy captured them. `audit.timeoutMs`, `audit.maxAttempts`, and
`audit.maxInFlight` bound the time, retries, and concurrent calls to the Host adapter.

If the completion adapter does not accept the record after those retries, the caller receives the
real workflow status with `AUDIT_RECORD_FAILED`, execution identifiers, and `effectsMayExist=true`;
the result output is withheld. An accepted completion exists for every result released by the
stateless Control result path. This does not cover executions still running when the Host process
dies, so operators reconcile begin records without a matching completion. An accepted begin can
also remain without completion if the process stops before the start is committed. Durable Host
adapters should make each `(scope, execution, run, phase)` write idempotent and compare the
canonical record content; for a repeated begin, `startedAt` is retained from the first accepted
record while every other field must match. A PostgreSQL adapter should commit the audit record and
any Host decision row in the same transaction. The bundled in-memory adapter is volatile, and the
stdout adapter is for development only; neither is durable storage.

The Rust SDK keeps the existing `HostStatus` DTO constructible and exposes the mode through
`Diagnostics::host_status_with_execution_audit`; the TypeScript `HostStatus.auditMode` property is
optional for older Hosts.

This lifecycle record is separate from [append-only business audit](32-append-only-business-audit.md),
which records explicit business facts and provides tenant-scoped reads.

`TelemetrySpanSink`, `Metrics`, `TraceContext`, and the `telemetry/{facts,spans}` modules are
contracts or internal implementations. Activity metrics use bounded attributes and must not
include `execution_id`; W3C tracing context is validated, bounded, and propagated through
`Invocation`, the host, WIT, and HTTP headers when policy allows. Policy redaction provides variants for logs, APIs, and persistence. SQL introspection is not part
of the 1.0 product surface. `flektorctl` adds protected contexts, offline validation with
`flektor-sdk`, operation aliases, and commands for `ControlService` RPCs; watch events in JSON mode
are emitted as NDJSON. Local diagnostics do not open or inspect an execution database.

TypeScript code writes to the configured `LogSink` in two ways. Each record carries the execution,
invocation, node, and attempt as `attributes`:

- A Code workflow calls `context.log`, and the record adds `workflowId`. A resumed workflow skips the
  messages before its last recorded command; a message between that command and the wait can arrive
  again.
- A host operator calls `context.logger`, and the record adds the operator kind as `origin`.

A record of a host operator passes the minimum log level of the Host, and its `fields` take the
redaction of the workflow. A record of a Code workflow does not pass through the Host, so neither
applies to it. A Rust application writes through `RuntimePorts::emit_log`. Connectors write no log
records.

The engine writes a record when a built-in node commits, so a replay adds none:

| Operation | Record at `debug` |
| --- | --- |
| `core.match` | Selected case |
| `core.for_each`, `core.while` | Item or iteration counts |
| `core.set`, `core.state` | Names written, never the values |
| `core.wait_event`, `core.delay`, `core.wait_callback` | That the node waits and why it woke |
| `core.publish_event` | Event type and destination |
| `core.workflow_call` | Child execution |
| any built-in that fails | Error code |

`core.log` writes a record from the workflow definition, with a `level` (`info` by default), a
`message`, and `fields` that accept expressions. It has no effect on the workflow result.

`node_finished` adds `input` and `output` to the event attributes when the `trace` policy of the
node or of the workflow captures them. Redaction and node masks run before the value leaves the
engine. A value over the trace budget is omitted, never truncated, and `inputCaptureStatus` or
`outputCaptureStatus` says why. Without a capturing policy the event does not change. Redaction
covers only what the workflow declares as sensitive: **an undeclared secret or personal value
reaches the event sink in clear text**, and the durable outbox stores it. The stateless managed Host and
`flektorctl dev` default to a structured standard-error sink; production composition still requires
an explicit sink. Sink errors are best-effort and do not fail execution. For
`RuntimeEvent`, the runtime prefers the durable outbox when available; if enqueue fails or is
unavailable and the sink also fails or is not configured, it increments
`flektor_runtime_event_delivery_failure_total` once. It also counts a fail-closed discard once when
the definition needed to redact attributes is missing; in that case it does not call the sink or
expose unredacted attributes. This aggregate counter contains no IDs, payloads, user attributes, or
free-form error text; an observability failure never changes the workflow outcome. The metric is
defined in `engine/host-api/src/telemetry/metrics.rs` and emitted from
`engine/runtime/src/engine/events.rs`. The opt-in `metrics` feature enables SDK `metrics`
instrumentation. The managed Host installs the OTLP recorder when the metrics signal is enabled.
An embedding application can opt in through `HostComposition::telemetry`. Builds without the
feature do not emit these counters. A configuration reload emits
`flektor_runtime_config_reloads_total` with the label `outcome=applied|rejected|unchanged` and sets
the `flektor_runtime_config_pending_restart_keys` gauge to the number of pending restart keys,
without a path label. Metric names are defined in a stable catalog for the 1.0.0 surface. The
manager retains `runtime_config.reloaded`, `runtime_config.rejected`, or
`runtime_config.apply_failed` observations with the revision, fingerprint, number of changed keys,
pending paths, and safe rejection code and key paths; it never includes configuration values or
free-form provider errors. A failed reapplication increments `apply_failed_reloads` separately and
does not advance the applied revision. `apply` continues to work when the `metrics` feature is
disabled. `LogSink` does not transport these events because it requires an execution.

### Schedule audit

Schedule changes, triggers, and backfills use required audit. A Host with the PostgreSQL `schedules`
module records them in `flektor_workflow_schedule_audit`, with the product scope, command ID, actor,
permission, and expected and applied revision. An audit port that the Host installs takes precedence.
If the audit cannot record a request, the change is not applied.

### Host administrative audit

`SetAcceptedTokens`, `RevokeSession`, and `ApplyEgressPolicy` use required audit. Each operation
records the actor, permission, command ID, expected and applied revision, and result. Audit records,
receipts, status, logs, and returned errors omit token values, session credentials, and egress policy
values. If the required audit adapter is missing or fails to record the request, the mutation does
not run. `hosting/src/admin.rs` owns this ordering; `hosting/src/transport_impl/engine_service/admin.rs` maps the
typed result to the external protocol. Focused audit failure and redaction cases live beside those
owners.

The worker emits `flektor_worker_queue_depth` and
`flektor_worker_queue_oldest_age_seconds` from durable queue observations,
`flektor_worker_admission_wait_seconds` and `flektor_worker_inflight` for worker admission, and
`flektor_worker_admission_limit` for the effective limit. Activations that released their executor
permit while a capability declaring `awaitsExternal` is in progress are counted by the
`flektor_worker_suspended_activations` gauge, and the time each one waits to reacquire a permit is
recorded by the `flektor_worker_resume_wait_seconds` histogram. Capability calls report per-binding
`flektor_dependency_inflight`, `flektor_dependency_acquire_wait_seconds`,
`flektor_dependency_saturated_total`, `flektor_dependency_request_duration_seconds`, and
`flektor_dependency_errors_total{class}`. Result reservation occupancy is reported by
`flektor_result_reservations`; the Host samples process resident memory as
`flektor_process_resident_bytes`. Metric labels use bounded dependency binding names or fixed error
classes, never execution or tenant identifiers. Worker admission remains statically configured and
reloads `worker.concurrency` directly; there is no observe-only adaptive concurrency gauge.

The Host registry reports `flektor_host_registered_workflow_versions` and
`flektor_host_registered_definition_bytes` gauges, plus `flektor_host_workflow_loads_total{result}`
and `flektor_host_workflow_evictions_total` counters. They expose process-local registry size,
loader outcomes, and dynamic-version eviction without workflow, tenant, or definition labels.

## Stable metric contract and sink policy

`engine/host-api/src/telemetry/catalog.rs` defines `MetricCatalog::ALL` with the name, kind, unit,
allowed label keys, alert candidacy, and description for every entry in `names::ALL`. Metric names,
types, and label keys are part of the 1.0.0 compatibility surface; additions are backward-compatible,
while removals or renames require a reviewed snapshot and migration note. Workflow and saga metrics
admit at most `observability.maxWorkflowLabels` workflow identifiers per process; later identifiers
use the fixed `other` value. The placement worker label keeps its key and uses the fixed `worker`
value to avoid unbounded cardinality.

`TelemetryAttributeCatalog::ALL` records each approved span or structured-event key, its class, and
the surfaces where it is allowed. `low_cardinality` describes reviewed operational fields;
`metricLabels` is a separate permission, and every metric label still passes the metric catalog and
runtime guards. `execution_id`, `run_id`, and `node_id` are correlation identifiers allowed on spans
only. Correlation IDs, request and payload values, credentials, tenant/owner identifiers, and
idempotency keys are forbidden. The catalog snapshot lists these decisions alongside metric and
span-kind metadata.

`finished_at` of an execution, the time of its terminal timeline entry, and the workflow duration
metric use the same time. When a node or a lifecycle hook ends the execution, it is the time at which
the Runtime writes that last transition. It can be later than the end of the operator, because
completions of sibling nodes wait for each other, and it is never earlier. When a control command
ends the execution, such as a cancellation, it is the time at which the Runtime starts to apply the
command. `finished_at` of a node is still the end of its operator. The retention windows count from
the `finished_at` of the execution. Executions that ended before this rule keep their stored time,
which can be earlier than their last commit.

The checked-in `observability-snapshot.json` protects metric and trace-attribute metadata and the
span-kind vocabulary; it is compared against the 173 metric descriptors of `MetricCatalog::ALL`. Its `referenceWorkflow` entry records metrics, spans, and logs
captured from three executions of the same reference workflow. They exercise success, terminal
failure, an event wait, a node that succeeds on its second attempt, and successful and failed
compensation. The test asserts those outcomes before comparing the snapshot. It places a secret
sentinel in input, event payloads, and classified node failures, then scans captured metrics, spans,
runtime events, and logs for that value. It also checks emitted metric names, kinds, and label keys
against the catalog. The workload fixture is in
`engine/runtime/src/engine/execution/node/tests/observability_reference.rs`, and its capture test is
`engine/runtime/src/engine/execution/node/tests.rs::reference_workflow_signals_match_the_observability_snapshot_and_reject_secret_sentinels`.
A separate real mapping workflow with a pending span sink verifies that completion stays within
`observability.sinkTimeoutMs` in
`engine/runtime/src/engine/execution/node/tests.rs::a_timed_out_span_sink_bounds_mapping_completion_after_commit`.
`scripts/internal/check_observability.py` scans every production Rust metric macro and tracing
event/span macro across the workspace, including feature-gated providers. It currently covers 199
metric emission sites and all 173 metric catalog names. It rejects unknown names, incorrect metric
kinds, missing, duplicate, or unexpected label keys, forbidden identifier labels, dynamic metric
names or label lists, unlisted trace attributes, event correlation identifiers, and macro aliases
that would bypass discovery. It also checks `TelemetrySpan::with_attribute`, default span
attributes, and literal attribute inserts. This source check runs in the stable suite; its mutation
tests are in `scripts/tests/test_observability.py`. The snapshot comparison separately verifies
that the source catalogs and fixture agree. Together these checks cover emission sites outside the
reference graph.

`flektor_placement_workers{state}` reports the placement snapshot counts for `active`, `draining`,
and `stale` workers when Host status is read. `placement_worker_draining` remains the stable drain
counter. Worker lifecycle tracing uses the bounded event names `placement_worker_registered`,
`placement_worker_draining`, and `placement_worker_lease_expired`; negotiation digest rejection is
reported as `placement_worker_negotiation_rejected`. These records carry no worker IDs, token
values, or contract digest values. The metric descriptor and label are maintained in
`engine/host-api/src/telemetry/catalog.rs`; the lifecycle call sites are in
`hosting/src/transport_impl/engine_service/engine_worker.rs`, `hosting/src/transport_impl/engine_service.rs`, and
`hosting/src/transport_impl/engine_service/engine_worker/broker.rs`.

The runtime applies `observability.sinkTimeoutMs` to in-line log, span, event, and host metric
emissions. A sink error or timeout drops the current record, increments
`flektor_telemetry_dropped_total{sink,reason}`, and does not fail workflow execution. The runtime
does not add an internal telemetry queue; adapters that need buffering own a bounded queue and its
drop policy. The implementation is in `engine/host-api/src/telemetry/{catalog,label_guard,sink}.rs`
and the runtime call sites under `engine/runtime/src/telemetry`, `engine`, `local`,
`engine/host-api/src/ports/runtime`, and `hosting/src/host`.

The Host also records `flektor_host_lifecycle_state` as a numeric gauge (`built=0`, `started=1`,
`draining=2`, `shutdown=3`) and `flektor_host_admission_state` (`closed=0`, `open=1`). Both have
no labels and are listed in the stable catalog. The admission catalog also includes
`flektor_host_admission_paused_seconds` (oldest active pause age),
`flektor_host_admission_rejections_total`, `flektor_host_drain_total{phase}`, and
`flektor_host_drain_duration_seconds`. The drain phase is one of `started`, `draining`, `stopped`,
or `forced`; these metrics contain no tenant, workflow, reason, or other user-provided labels.
The typed `GetHostStatus` projection provides bounded readiness reason codes including
`admission_paused` and `maintenance`, plus safe configuration error identifiers; it excludes values,
tokens, and raw validation text.
`flektorctl host status` prints this read-only snapshot, and `flektorctl info` includes it beside
the existing ControlService and Engine summaries. The CLI delegates to the same RPC and applies no
local interpretation.
The published SDK facade exposes `diagnostics.hostStatus` with a typed DTO. The CLI implementation
is in `apps/cli/src/client.rs` and `apps/cli/src/operations/mod.rs`; its RPC projection is covered by
`apps/cli/tests/operations.rs::host_status_command_projects_the_read_only_host_snapshot` and
`info_includes_the_host_status_projection`.
Sources and tests: `hosting/src/transport_impl/probes.rs`, `sdk/rust/src/host/internal.rs`, and
`engine/host-api/src/telemetry/catalog.rs` (`alert_rules_and_runbooks_only_cite_cataloged_metrics`).

`GetHostStatus` and `GetEffectiveConfig` include `generatedAt` and observation metadata on each
section (and each effective-config entry). `observedAt` records when that section was read;
`source` is `live` for a backing-store or provider read and `process_local` for Host memory or
composition state. `maxAgeMs` is present only when a source has an enforced cache age. Lifecycle,
admission, configuration-manager state, worker counters, membership lease, package composition,
process-scoped keys, and profile identity are process-local observations. Workflow tags are held in
the process-local registry cache; their observation time is the time that cache was last updated,
and it has no age bound. Registry usage, worker placement and credit stalls, readiness probes,
schedules, and plugin status are observed separately; their source is process-local when no backing
provider is configured. Cluster membership is marked live only when the aggregate query succeeds.
`generatedAt` is when the complete response was assembled. These bounded status snapshots describe
observations and do not prove dependency health.

`GetHostStatus.lastDrain` reports the last Host drain persisted by the configured
`HostAdminStorePort`. It contains the requested deadline, completed or forced outcome, aggregate
pending and aborted counts, and finish time; it contains no execution identifiers. It is absent when
the store has no outcome or the adapter does not support durable drain records.

Operational CLI output uses a versioned JSON envelope for command results and NDJSON for streams.
Host errors are projected through the stable error catalog; credentials and raw transport messages
are not printed. Exit codes distinguish usage, authorization, not found, conflict, uncertain
mutation, retryable unavailability, and internal failure. Execution visibility output carries the
index watermark and lag warning. Mutation JSON displays the scope, verified principal, command ID,
expected revision, receipt, and observed applied revision when present. Legacy receipts without
identity metadata remain explicitly unavailable. Schedule receipts include the authenticated
principal and expected revision, and an exact receipt kind is required when querying by command ID.
Migration Apply receipts include the execution scope, principal, and reviewed revision; uncertain
Apply errors provide the query that recovers the receipt. Deployment listings carry a scope-bound
cursor and return one bounded page at a time. `--no-color`, `NO_COLOR`, and non-terminal stdout disable terminal
decoration; text output remains plain for terminal wrapping and assistive technology. See the generated [CLI reference](../reference/cli.md),
[operating guide](../operations/cli.md), and owner tests in `apps/cli/src/host_error.rs` and
`apps/cli/src/output.rs`.

## Optional telemetry exporters

The private workspace package `flektor-infrastructure-telemetry` has two opt-in exporter features:
`telemetry-stdout` writes one newline-delimited JSON object per span, metric, log, or runtime event;
`telemetry-otlp` exports traces, metrics, logs, and runtime events through OTLP/HTTP JSON. Neither
feature is enabled by default, and the published Rust SDK includes neither. The managed Host's
`service` build composes `telemetry-otlp` from the `observability.otlp` options. OTLP uses the
workspace-pinned `flate2`, `reqwest`, and `metrics` dependencies.

`TelemetryProfile::stdout_json` and `TelemetryProfile::otlp(OtlpOptions)` return
`TelemetrySinks`. Both exporters default to the `Full` event profile. `Lifecycle` drops
`NodeStarted`, `NodeRetrying`, and `NodeWaiting`; `NodeFinished` carries the node status, attempt
count, ready and finish times, and each attempt's status, time, start, duration, and redacted error.
Optional attempt timing fields are omitted when unavailable. `Summary` also drops `NodeFinished` and
`NodeSkipped`; all other event kinds remain visible. Its terminal event carries the same node facts
and skip reason categories. Entries have a `node_index` in the order of the sorted workflow node IDs;
the IDs and skip reason details are not exported. Selecting Summary in the managed Host enables
`observability.summaryEventsEnabled`; this runtime option defaults to false. Profiles apply only to
runtime events; workflow logs keep their own level filter.
Summary also retains completion records for lifecycle hooks and continuations into a new execution,
because their outcomes are not represented by ordinary nodes in the terminal view.
When a wake completes the execution, `WaitWoken` carries the terminal summary. Lifecycle exports
retain that event's node facts; Summary exports retain only its terminal summary and other event fields.

An encoded event record defaults to a 64 KiB limit and can be configured from 512 bytes to 1 MiB.
Oversized attempt history, summary, or other attribute payloads use zero-based numbered JSON-fragment parts;
concatenate `attempt_history_json_part`, `summary_json_part`, or `attributes_json_part` in part order and
parse the resulting JSON. `record_part_count` gives the expected number of parts and
`record_part_encoding` is `json-fragment`. No attribute data is truncated. OTLP gzip is opt-in and
sets `Content-Encoding: gzip` on requests; it changes wire bytes, not record counts.

`observability.minimumLogLevel` optionally suppresses workflow log records below `TRACE`, `DEBUG`,
`INFO`, `WARN`, or `ERROR` before a `LogRecord` is built. The default is no minimum. Replay
suppression remains in effect before this filter.

The managed Host installs the recorder when the `metrics` signal is enabled (the default when
signals are omitted). An existing process recorder is retained and the conflict is counted.
Rust embedders can pass their own sinks to `RuntimeBuilder::with_observability` and register an
exporter with `RuntimeBuilder::with_resource` to drain it on shutdown. The recorder accepts catalogued names and label keys, plus descriptors registered for admitted
workflow metrics, and exports cumulative sums and histograms. `MetricsSink` remains a separate embedder
port; its workflow labels pass through `WorkflowLabelGuard`.

Startup option `observability.metrics` controls `intervalMs` (15,000 by default), `maxSeries`
(10,000 by default and maximum), named `bucketProfiles`, and per-metric `views`. A view can disable
a metric, retain a subset of its labels with `keepLabels`, or select a histogram profile with
`buckets`. The built-in profiles are `seconds`, `milliseconds`, and `bytes`. Profiles must contain
at most 32 finite, strictly increasing boundaries. Invalid names, labels, profiles, and limits are
rejected at startup. Removing labels aggregates series; disabling an alert candidate or removing
its labels produces a warning. Rejected series are counted with
`flektor_telemetry_dropped_total{sink="metrics",reason="series_limit"}`.

Node operation labels now identify core or registered custom operators; unregistered operators use
`other`. Node duration remains ready to finish latency. Queue wait and individual attempt duration
are separate histograms. HTTP request duration now includes `status_class`, including `timeout`
and `error` for failures without a response. Dashboards filtering node operations by `other` should
use the actual operation names. Removed descriptors had no production callers; the current
[metric reference](../reference/metrics.md) lists the supported surface.

### Workflow-defined metrics

A workflow can enable built-in node families through `workflow.metricsPolicy.builtIn`.
Nodes select workflow metrics with `nodes[].metrics.use` or declare their own metrics.
Custom names receive the Host's startup prefix, `flektor_wf_` by default. The author owns
the metric name, unit, and dimension meanings. A name must retain the same descriptor across
admitted definitions. Conflicting descriptors fail admission.

Each series carries `workflow_id`, the author-declared `node` alias, and an `outcome` from
`succeeded`, `failed`, `cancelled`, or `other`. Node identifiers are never used as aliases.
Dimensions use bounded expressions over the event, context, node outputs, execution fields, or
item. Secrets, function calls, and sensitive paths are forbidden. Missing or invalid values and
overflow map to `other`. Open dimensions retain at most their declared number of distinct values
per definition, metric, and dimension. Authors must avoid identifying or sensitive values.

Metrics are emitted after a newly committed node transition. Lost races, redelivery of an
already committed transition, and Code replay emit nothing. Delivery is at most once and may be
lost if the process stops after commit. Embedders can receive the same completion facts through
`NodeMetricsObserver`. Host views can disable a custom metric by its full exported name.

See [workflow examples](../guides/write-and-test-a-workflow.md#workflow-metrics) and
[Host budgets](21-configuration-and-deployment.md#workflow-metric-budgets).

OTLP spans use lowercase hexadecimal IDs and string encoded nanosecond timestamps. Since
`TelemetrySpan` does not carry start and end times, the exporter derives them from `duration_ms` and
the receipt time; absent duration produces a zero-duration span. HTTP queues are bounded per signal
(2,048 records by default), drop the newest record when full, and count `queue_full`. Workers send
batches of at most 512 records or flush after five seconds, retry failed HTTP requests three times
with bounded exponential backoff, and drop/count records after the final failure. Shutdown applies
the Host's deadline. Collector endpoints must use `http` or `https` and cannot embed credentials;
the Host provider egress policy does not govern this application-owned exporter destination.
Authorization headers use `SecretString`, whose formatter is always redacted. Log and event
attributes use the same sensitive-key redaction policy as stdout output.

Owners and evidence: `infrastructure/telemetry/src/{lib,event_export,stdout,otlp,metrics}.rs`,
and the Host composition in `apps/loopback/src/otlp.rs`; unit tests live beside each implementation.
The Docker integration is `infrastructure/telemetry/tests/otlp_collector.rs`; it is ignored by default and
requires the pinned collector image. Run it with
`cargo test -p flektor-infrastructure-telemetry --features telemetry-otlp --test otlp_collector --locked -- --ignored`.
The `Telemetry nightly` workflow runs it on manual dispatch.

The embedded Host terminal-result monitor retries failed reads and purges up to five consecutive
times with bounded backoff. If read retries are exhausted, it closes the subscription without
inventing an outcome. If purge retries are exhausted, it preserves the already-delivered outcome.
In either case, it marks readiness unhealthy, blocks new stateless starts, and stops the monitor.
A failed purge attempt blocks starts the same way while it retries. A purge that is merely in
progress blocks only a start that reuses an execution id being purged, in any run; a start whose
idempotency key matches the key that created a purging execution, in any scope; and a keyless start
(no execution id and no idempotency key), whose id is derived after workflow resolution. Other starts,
including those that carry a fresh idempotency key, and readiness are unaffected.
The aggregate counter `flektor_stateless_terminal_cleanup_failure_total` uses only the fixed label
`phase=load|purge`; it exposes no IDs, payloads, or free-form errors. `shutdown` cancels and waits
for monitors and the schedule and batch recovery dispatchers against one absolute deadline, which
also covers acquiring the Host locks. A task that outlives the deadline stays supervised, so a later
call reports its outcome, and a failed join stays failed. Once cancellation is requested, the
dispatchers claim no batch, mark no batch item, and start no scheduled execution. The PostgreSQL
processed-row sweep reports a failed task and a timeout as separate store errors. On exhaustion, the Host also emits a structured log with scope,
catalog code and category, phase, and execution correlation, without recording the provider's
free-form cause. The implementation lives in `hosting/src/embedded_host.rs` and
`embedded_host/control.rs`; read, purge, metric, and shutdown scenarios are tested in
`sdk/rust/tests/protocol/embedded_host.rs`.

Deterministic sampling uses a private runtime cache: an LRU of 4,096 decisions across 32 shards,
keyed by `(execution, traceId, rate, configGeneration)`. Configuration reload increments the
generation without persisting the cache. `telemetry_span_benchmark` separates decision-making,
construction, serialization, and sinks, and includes an eight-node durable workload with
fan-out/join, real commits, and deterministic CAS retries at 0%, 1%, 50%, and 100%. The bounded
async queue's benchmark scenario uses 1,024 events, a 1 MiB bound, drop-newest, and a five-second
maximum drain. This scenario describes the workload only; it does not report a production
throughput or latency result and has no release threshold.

The `apps/benchmarks/benches/host_public_benchmark.rs` binary provides two separate lanes: `host_startup`
times `Flektor::create` with a local handshake, and `public_execution` times the public
`Worker.start` call through its terminal result over HTTP/JSON Connect, excluding registration and
startup. It includes no providers and does not test capacity under an open-loop rate.

Heartbeat checkpoint redaction compiles an immutable `RedactionPlan` alongside the registered
definition and reuses the plan by execution identity. The first heartbeat without an identity in
the request may load the durable snapshot once; later heartbeats resolve the plan in memory.
Replacing a definition invalidates affected execution associations. Redaction runs before
serialization and before publishing a blob, without holding locks across `await`.

<a id="limitaciones-y-fuentes"></a>
## Limitations and sources

No OTEL/metrics backend configured by default or dashboard/UI is claimed. CLI modules are private;
generated help lives in `docs/reference/cli.md`. Sources:
`engine/runtime/src/{telemetry/mod,policy/redaction}.rs`,
`engine/host-api/src/telemetry/`, `apps/cli/`.
Implementation and tests are in `engine/runtime/src/telemetry/sampling.rs`,
`telemetry/spans.rs`, `worker/loop.rs`, and `bin/telemetry_span_benchmark.rs`.
Core campaign binaries are `apps/benchmarks/benches/authoring_benchmark.rs`,
`apps/benchmarks/benches/runtime_benchmark.rs`,
`apps/benchmarks/benches/replay_benchmark.rs` y
`apps/benchmarks/benches/idempotency_benchmark.rs`; the local public boundary is in
`apps/benchmarks/benches/host_public_benchmark.rs`.
The direct runtime campaign is in `apps/loopback/src/bin/direct_runtime_campaign.rs`, with fixture
`apps/loopback/fixtures/direct-runtime-workload.json`.
Heartbeat optimization is in `engine/runtime/src/durable/router.rs` and `policy/redaction.rs`, with
equivalence, warm-path, invalidation, and offload tests.

The `campaign-metrics` feature enables relaxed atomic counters for the four activation phases
`state_projection`, `planner_restore`, `node_spec`, and `persist`. It is opt-in and disabled by
default; builds without it use no-op counters. The `activation_cost_benchmark` binary exercises
chain, fan-out, deterministic retry, and event-wake workloads through an in-process volatile
runtime. Its `activation_breakdown` lane reports phase totals and per-activation values. The
`state_growth` lane reports serialized replay journal bytes, a deterministic growing state
snapshot, and full replay validation time.

The campaign counter implementation and its integration coverage live in
`engine/host-api/src/telemetry/metrics.rs` and `tests/campaign_metrics.rs`. Node and activation
fixtures live in `apps/benchmarks/benches/activation_cost_benchmark.rs`; the growing replay fixture
remains in `apps/benchmarks/benches/replay_benchmark.rs`.

### Reproducible performance measurements

The benchmark catalog assigns stable lane IDs B01 through B28 across the domain, replay, activation,
runtime, stream, PostgreSQL, TypeScript envelope, and release-artifact measurements. Rust lanes emit
schema version 3 JSON with a fixed workload digest and an independently checked expected result.
PostgreSQL service lanes are ignored integration tests; the TypeScript envelope lane is run with
`bun scripts/bench-envelope.ts` from `sdk/typescript`. See [benchmark lanes and measurement format](../../apps/benchmarks/README.md). Keep raw JSON under
`target/profiling/`. These measurements describe workloads and do not create CI latency gates.

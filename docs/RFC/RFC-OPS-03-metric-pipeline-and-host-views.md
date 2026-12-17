# RFC OPS-03: A working metric pipeline with Host views

**Status:** Functional implementation complete, 2026-12-15. WP2–WP7 are implemented.
WP1 measurement lanes and evidence, and the conditional WP8 optimization decision, remain pending
with the separate performance work. OPS-04 depends on these results.

**Priority:** **P2.** No release gate depends on it, but the catalogued metrics that feature 22
describes as the 1.0.0 surface are not exported by the shipped Host binary today, and the node
metrics they do produce are mislabeled.

**Owners:** `infrastructure/telemetry` (recorder, views, exporters), `engine/host-api`
(`telemetry/{catalog,metrics}.rs`, view and option types), `engine/runtime` (completion and local
runner emission sites), `connectors/http/provider` (HTTP metrics), `apps/loopback` and
`sdk/rust/src/host` (composition and options), `docs/features/22`. The observability owner reviews
it; the runtime owner reviews WP3 and WP5; the performance owner reviews WP1 and WP8.

**Source analysis:** [Configurable metrics review](../analysis/configurable-metrics.md), parts A,
C, and G.

**Code baseline:** `e1c3bf7a3c4379b8cfbc06db283520213434b42d` (2026-12-14) plus the uncommitted
OPS-02 telemetry work present on 2026-12-15. Recheck symbols before editing.

**Dependencies:** [OPS-01](RFC-OPS-01-operational-signals.md) (catalog and attribute rules),
[OPS-02](RFC-OPS-02-telemetry-record-volume.md) (WP3 timing facts, reused by WP3 here),
[PERF-04](RFC-PERF-04-worker-and-per-attempt-paths.md) (E4 and the rejected WP3 handle cache),
[feature 22](../features/22-observability-and-debugging.md),
[feature 24](../features/24-versioning-compatibility-and-contracts.md) (metric names, kinds, and
label keys are contract). [OPS-04](RFC-OPS-04-workflow-and-node-metrics.md) depends on this RFC.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), feature 22, and the review's parts A, C, and G. Implement one work
package per commit, in order. WP1 is measurement only and every later work package that touches an
emission path reports its delta against WP1. A change to a metric's name, kind, or label keys
updates `MetricCatalog::ALL`, `observability-snapshot.json`, and `docs/reference/metrics.md` through
`./scripts/sync_generated.sh --write --only references`; never hand-edit generated files.

## Summary

Flektor instruments its runtime with the `metrics` facade and ships an OTLP recorder that accepts
only catalogued names and labels, but no production code installs that recorder, so the engine-host
binary exports none of the 206 catalogued metrics. Node metrics label every node
`operation="other"` and measure ready-to-finish latency instead of execution time; HTTP duration
omits failures and timeouts are not counted; stateless executions emit no node or workflow metrics;
53 catalogued helpers are never called; and the recorder's series cap drops new series silently
while buckets and caps are constants. This RFC measures the cost, makes the pipeline export what the
catalog promises, fixes the labels and semantics, and moves the fixed choices into a Host-owned set
of views (enable, keep labels, buckets, series cap) applied by a recorder decorator that works with
any `metrics` backend. It adds no per-workflow configuration; OPS-04 does.

## Evidence (verified in source, 2026-12-15)

1. `OtlpMetricsRecorder::install_global` and `metrics::set_global_recorder` have no production
   caller ([`infrastructure/telemetry/src/metrics.rs`](../../infrastructure/telemetry/src/metrics.rs)).
   [`apps/loopback/src/otlp.rs`](../../apps/loopback/src/otlp.rs) wires `telemetry.metrics()` (the
   `MetricsSink`) when the `metrics` signal is enabled. Feature 22 states that applications must
   install the recorder themselves.
2. The runtime never emits through `MetricsSink`; only `HostState::emit_metric` (public) and a
   default-record probe in `adapters/remote.rs` do.
3. `Metrics::node_finished` receives `RuntimePortSet::effective_kind(...)`, which returns
   `Operation::execution_kind()` (`MAPPING`, `DELAY`, `FLEKTOR.HTTP:REQUEST`), and bounds it against
   `NODE_OPERATIONS` (`core.delay`, `core.mapping`, ...); no value matches
   ([`completion/policy.rs`](../../engine/runtime/src/engine/completion/policy.rs),
   [`telemetry/metrics.rs`](../../engine/host-api/src/telemetry/metrics.rs),
   [`operation.rs`](../../engine/host-api/src/domain/node/operation.rs)).
4. The node duration is `NodeState.finished_at - NodeState.started_at`; `started_at` is the ready
   time (OPS-02 evidence 12). `AttemptRecord.started_at` and `execution_duration_ms` hold the attempt
   execution time. `NODE_OUTCOMES` omits `skipped`, `compensating`, and `compensated`.
5. The HTTP provider increments `flektor_http_requests_total{binding,status_class}` only after a
   response and records `flektor_http_request_duration_seconds{binding}` only after a successful body
   read; `provider_failed` classifies timeouts but records nothing
   ([`provider/mod.rs`](../../connectors/http/provider/src/provider/mod.rs),
   [`transport.rs`](../../connectors/http/provider/src/provider/transport.rs)).
6. `Metrics::node_finished` and `Metrics::workflow_finished` are called only in
   `completion/policy.rs`; [`local/runner.rs`](../../engine/runtime/src/local/runner.rs) emits
   `NodeFinished` events without them.
7. 53 of the 154 `impl Metrics` functions that call a `metrics` macro have no production caller
   (review A4), including `executions_purged`, `journal_events_compacted`,
   `store_outbox_pending_observed`, the `vqueue_*` family, and the workflow compiler and validation
   cache families.
8. `MetricRegistry::register` returns `None` once `MAX_SERIES` (10,000) series exist; the caller
   gets a no-op handle and `TelemetryDrops` is not called. Buckets are three constants chosen by
   unit; `metrics_interval` is a code option (15 s).
9. Every facade call re-registers its series: `SeriesKey::try_from` runs `MetricCatalog::get` (a
   linear search of 206 entries) and `allows_label` per label, allocates `String`s, and takes the
   label guard and registry mutexes. PERF-04 rejected the handle cache because B19 measured a
   `CountingRecorder` ([PERF-04 measurement](../analysis/measurements/2026-11-16-perf-04-windows.md)).
10. `observability-snapshot.json` records label keys, not values, for the reference workflow, so the
    wrong `operation` value passes the snapshot test.

## Goals and non-goals

Goals: the engine-host binary exports every catalogued metric that its code emits; node and HTTP
metrics are correctly labeled and mean what their description says; the cost of emission is
measured and bounded; the Host can enable, disable, relabel down, and re-bucket any catalogued
metric without code changes; lost series are counted.

Non-goals: per-workflow or per-node configuration (OPS-04); new label keys beyond those already in
the catalog, except the `status_class` values in WP4; exposing correlation identifiers; adopting the
OpenTelemetry SDK; changing span or event export.

## Decided exclusions

1. **No OpenTelemetry SDK dependency.** The facade plus the existing OTLP encoder already implement
   the data model. Views are a small Flektor type with OpenTelemetry semantics, not the SDK.
2. **Views can only narrow.** A view may disable a metric, keep a subset of its catalogued label
   keys, choose buckets, or lower the series cap; it can never add a label key or a metric that is
   not in the catalog. The catalog remains the contract.
3. **The `MetricsSink` port is not removed here.** It is public API used by embedders; its fate is
   an owner decision (D4).

## Decided design

### WP1. Measurement lanes

Add to `runtime_benchmark`:

- `metrics_emit_otlp`: the B19 workload with `OtlpMetricsRecorder` installed through
  `metrics::with_local_recorder`, emitting `Metrics::node_finished` (one histogram and one counter
  with two labels) and one counter without labels, at 1, 4, and 16 threads; report ns per emission
  and allocations (`allocation_count`).
- `metrics_off_on`: B12 `chain_execution` and the `decision_workflow_benchmark` reference case run
  three ways: no recorder, OTLP recorder installed, OTLP recorder plus views (after WP7). Report p50,
  p95, allocations per activation, and the percentage change against no recorder.

Record results in `docs/analysis/measurements/` with commit, machine, and digests, as PERF-00
requires. This work package changes no production code.

### WP2. Install the catalog recorder when the metrics signal is enabled

When `observability.otlp.signals` contains `metrics` (or is unset), the engine-host composition
installs the profile's `OtlpMetricsRecorder` as the global recorder before the Host starts, and the
SDK `HostComposition::telemetry` exposes an explicit opt-in to do the same for embedders. If a
recorder is already installed, the Host logs one value-free warning, increments
`flektor_telemetry_dropped_total{sink="metrics",reason="recorder_installed"}`, and keeps the
existing one. Start with a test that proves today's behavior (an engine-host run with the `metrics`
signal exports zero catalogued series), then make it export them.

Decide D4 here: either keep `MetricsSink` as an embedder port, now documented as separate from the
catalog, or route it through the recorder as a catalogued gauge family.

### WP3. Correct node labels and semantics

- Normalize the `operation` label: control kinds map to their `core.*` names; custom kinds map to
  the lowercase operator kind when it is in the Host's registered operator catalog, otherwise
  `other`. The value set is bounded by the registered operators (D2).
- Extend `NODE_OUTCOMES` with `skipped`, `compensating`, and `compensated`.
- Keep `flektor_node_duration_seconds` with its name and labels, change its description to "ready to
  finish latency", and add two catalogued histograms that reuse the OPS-02 WP3 extractor:
  `flektor_node_queue_wait_seconds{operation}` (ready time to the first attempt's `started_at`) and
  `flektor_node_attempt_duration_seconds{operation,result}` (`execution_duration_ms` per attempt).
  Attempts without `started_at` (synthesized deadline records) are not observed.
- The node operator span measures `duration_ms` from the attempt's own `started_at` when present.
- Add a reference-workflow assertion on label **values** to the observability snapshot test.

### WP4. HTTP metrics that include failures

Record `flektor_http_request_duration_seconds` on every outcome and add `status_class` to it
(additive label key). Failures without a response use `status_class="timeout"` when
`reqwest::Error::is_timeout()` and `status_class="error"` otherwise, for both the counter and the
histogram. Move the four HTTP emissions into one `HttpRequestMetrics` value in the provider so the
labels are computed once per request.

### WP5. Stateless node and workflow metrics

Call the same node and workflow metric code from the local runner at node and execution completion,
through one shared function that both the durable completion site and the runner use, so the two
paths cannot diverge. The runner has no replay, so no gate is needed beyond the Code VM rule in
OPS-04 WP5.

### WP6. Catalogued metrics without callers

For each of the 53 helpers, either wire it at its owner with a focused test that observes the series
through a test recorder, or remove its descriptor and helper with a reviewed snapshot change (pre-1.0,
feature 24). The default is to wire the storage (`executions_purged`, `journal_events_compacted`,
`store_outbox_pending`), wait (`promise_*`, `human_task_*`), and cache families, and to remove the
`vqueue_*`, entity, and identity families unless their owners name a caller (D3). A test fails when
a catalogued helper has no production caller and is not on an explicit allowlist.

### WP7. Host views and options

Add an `observability.metrics` section to Host options and runtime config (startup only):

- `intervalMs` (default 15,000), `maxSeries` (default 10,000, maximum fixed by the registry);
- `bucketProfiles`: named, strictly increasing boundary lists (at most 32 boundaries each); the
  three current sets become the built-in profiles `seconds`, `milliseconds`, and `bytes`;
- `views`: per catalogued metric, `enabled` (bool), `keepLabels` (a subset of the catalogued keys;
  dropped keys are aggregated away), and `buckets` (a profile name, histograms only).

`MetricViews` (types, validation, and lookup by name) lives in `engine/host-api/src/telemetry`.
`ViewRecorder<R: Recorder>` in `infrastructure/telemetry` decorates any recorder: it drops disabled
metrics, removes non-kept labels before delegating, and passes the bucket profile through
`Metadata` or a lookup the inner recorder understands. `OtlpMetricsRecorder` reads the view's buckets
and series cap. When the cap is reached, the registry returns the no-op handle **and** increments
`flektor_telemetry_dropped_total{sink="metrics",reason="series_limit"}` once per rejected series
key. `DropReason` gains `SeriesLimit` and `RecorderInstalled`.

Validation rejects unknown metric names, label keys that are not catalogued for that metric,
unknown bucket profiles, buckets on non-histograms, and non-increasing boundaries, with stable codes
and key paths only.

### WP8. Emission cost

Using WP1's lanes, implement the PERF-04 WP3 handle cache: a read-mostly map from `(name, sorted
labels)` to the registered series, an index from metric name to descriptor (replacing the linear
search), and label helpers that borrow `&'static str` for vocabulary values instead of allocating.
Keep the `WorkflowLabelGuard` semantics. Accept the change only if WP1's `metrics_emit_otlp` p50 and
allocations improve and B12 does not regress beyond noise; record the result either way.

## Tests

- WP2: an engine-host composition test with the `metrics` signal exports catalogued series to a
  captured OTLP endpoint; a second installation attempt keeps the first recorder and counts one
  drop.
- WP3: a workflow with a `core.mapping`, an HTTP node, and a custom operator yields `operation`
  values `core.mapping`, `flektor.http:request`, and the custom kind (or `other` when unregistered);
  a node with one queued delay and two attempts yields one queue-wait observation and two attempt
  observations whose sum is below the latency observation; a skipped node yields `outcome="skipped"`.
- WP4: a mock server that times out, refuses, and returns 503 yields `timeout`, `error`, and `5xx`
  counts and three duration observations.
- WP5: a stateless execution yields the same node and workflow series as the durable reference
  workflow.
- WP6: the caller-coverage test; one focused test per wired helper.
- WP7: view validation table tests; a disabled metric records nothing; `keepLabels` aggregates two
  label values into one series; a custom bucket profile appears in the OTLP histogram; reaching the
  series cap counts drops; `ViewRecorder` over a counting recorder applies the same rules.
- WP8: the WP1 lanes before and after.
- All: `check_observability.py` and the observability snapshot test pass with the reviewed snapshot.

## Validation

`./scripts/check.sh affected flektor-contracts flektor-runtime flektor-host
flektor-infrastructure-telemetry flektor-connector-http-provider flektor-sdk`, the `contracts` and `generated`
suites for catalog and schema changes, `./scripts/check.sh docs`, and the WP1 lanes recorded under
`docs/analysis/measurements/`.

## Compatibility and performance impact

- Metric names and kinds stay. `flektor_http_request_duration_seconds` gains the `status_class`
  label key (additive); new metrics and new `status_class` and `outcome` values are additive. The
  `operation` label keeps its key and starts carrying real values; dashboards that filtered on
  `other` change meaning, which the changelog states.
- `flektor_node_duration_seconds` keeps its value; only its description changes.
- Removing unused descriptors (WP6) is a reviewed contract change, allowed before publication.
- New Host options are additive with defaults equal to today's constants.
- Installing the recorder makes every existing emission real work in the engine-host binary; WP1
  measures that cost and WP8 reduces it. The no-recorder path keeps its behavior; the vocabulary
  helpers stop allocating, which also lowers its cost.

## Risks and mitigations

- **Installing a global recorder conflicts with an embedder's own.** WP2 never replaces an installed
  recorder and counts the conflict; embedders opt in explicitly.
- **Cardinality grows once real `operation` values appear.** Bounded by the registered operator
  catalog; views can drop `operation`; the series cap now counts drops.
- **Views hide a metric an alert depends on.** Validation warns (stable code) when a view disables
  or drops a label of a metric marked `alert_candidate`.
- **The handle cache retains series forever.** The registry already does; the cache adds no new
  retention beyond the registry's cap.

## Owner decisions

- **D1.** Whether WP2 installs the recorder by default in the engine-host binary when the `metrics`
  signal is on (recommended), or behind a separate option.
- **D2.** The `operation` value set: registered operator kinds (recommended) or a fixed list.
- **D3.** Which of the 53 unused helpers are wired and which are removed.
- **D4.** The future of the `MetricsSink` port.
- **D5.** Acceptable degradation with metrics enabled, using WP1's numbers (suggested target: no
  more than 2% p50 on B12 with the recorder installed after WP8).

## Rollback

Each work package reverts on its own. WP2 can be disabled by removing `metrics` from
`observability.otlp.signals`. WP7's defaults reproduce today's behavior, so removing a Host's
`observability.metrics` section restores it. WP6 removals revert with the snapshot.

## References

- [Configurable metrics review](../analysis/configurable-metrics.md)
- [RFC OPS-04](RFC-OPS-04-workflow-and-node-metrics.md)
- [RFC OPS-02](RFC-OPS-02-telemetry-record-volume.md), [RFC PERF-04](RFC-PERF-04-worker-and-per-attempt-paths.md)
- [Feature 22](../features/22-observability-and-debugging.md), [feature 24](../features/24-versioning-compatibility-and-contracts.md)
- [Metrics reference](../reference/metrics.md)

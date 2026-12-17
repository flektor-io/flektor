# Telemetry and storage volume review

**Date:** 2026-12-14. **Code baseline:** `7d37d12baf0d69ba43765d47139f5bb377af3466`.

## Question

The owner asked for an analysis of Flektor, under constant and extended execution of different
workflows, that answers two questions:

1. How can Flektor export fewer log records without losing information? Grouping records into fewer
   requests is not enough: each record has a cost at the observability provider, so the goal is fewer
   records that carry the same information.
2. How can Flektor store less data in PostgreSQL and store it better?

For both, the analysis must say where the records and rows are produced and how many there are.

## Method and sources

This review combines four inputs:

- **Report A**, an external LLM analysis that inventoried emission sites and tables and proposed
  reductions with estimated volumes.
- **Report B**, a second external LLM review of report A that checked a subset of its claims against
  the source and rejected its numbers as unmeasured.
- **This review's own work**: reading the source at the baseline commit, the existing RFCs and
  measurement records that already cover parts of the question
  ([PERF-02](../RFC/RFC-PERF-02-durable-history-and-commit.md),
  [PERF-18](../RFC/RFC-PERF-18-postgresql-durable-commit-shape.md) and its
  [WP1 measurement](measurements/2026-12-06-perf-18-wp1-commit-shape.md)), and two measurement lanes
  added to the PostgreSQL measurement harness, recorded in the
  [telemetry and storage volume baseline](measurements/2026-12-14-telemetry-storage-volume-baseline.md).
- **Report C**, a third external LLM review of the first version of this document and its RFCs.
  [Review of this analysis](#review-of-this-analysis) records which of its points were accepted after
  checking the source and which were not.

A claim is **confirmed** when the source shows it, **reproduced** when a recorded measurement lane
shows it, **qualified** when it holds only under stated conditions, and **rejected** when the source
contradicts it. Counts derived from emission sites are
models, not measurements; the RFCs measure them before acting.

## Summary

- **The most important finding is a defect, not a cost.** Every transition that emits a job also
  writes a copy to `flektor_execution_outbox`, which no code ever marks delivered. Purge with any scope
  other than `JournalOnly` and archive refuse to run while such rows exist. A measurement lane that
  leases and acknowledges every job through the relay's own path reproduces the purge case; archive
  is confirmed by reading only. `start` writes the initial jobs there too, so a durable execution started or advanced
  with at least one job cannot be purged or archived through the normal paths, and retention cannot
  bound storage today. [DUR-04](../RFC/RFC-DUR-04-execution-outbox-lifecycle.md)
  fixes it and comes before any other storage work.
- **Exported telemetry records are numerous and sparse.** With the OTLP log signal or the stdout
  exporter, every runtime event becomes one record, about `2 + 2N` per execution of `N` nodes before
  retries and waits. By policy, records carry no execution, node, or invocation identifier; they
  correlate through the trace identifier (per execution unless adopted from a caller) and the span
  identifier (per invocation). Fewer records with the same facts are achievable by adding the facts
  the engine already holds to fewer events and projecting at export time
  ([OPS-02](../RFC/RFC-OPS-02-telemetry-record-volume.md)).
- **The journal grows with the square of the history** when the view grows, because every event
  stores the full view, and rewriting the view leaves about as many dead bytes in
  `flektor_executions`. Payload compressibility changes absolute bytes by up to 40 times in the
  recorded lane. PERF-02 and PERF-18 already own the journal format behind an owner decision; what is
  missing is sizing evidence for real workflows, which
  [PERF-25](../RFC/RFC-PERF-25-durable-storage-footprint.md) supplies together with sweeps for
  processed rows.
- **Workflow telemetry volumes have been measured.** The [OPS-02 measurement](measurements/2026-12-15-ops-02-telemetry-volume.md)
  records counts and bytes for linear, fan-out, waiting, retrying, and failing workflows in both
  compositions. Storage sizing for a deployment's workflow mix remains part of PERF-25.
- **Report A's volumes (logs per day, GB per day, TB per month, percent savings) are not usable.**
  They come from assumed sizes, not from Flektor. Report B was right to reject them, but it treated
  the outbox defect as a hypothesis to investigate, and one of its caveats does not hold for
  PostgreSQL.

## Part A: exported telemetry records

### A1. Where records come from

| Source | Produced by | Reaches a provider when | Records per execution |
| --- | --- | --- | --- |
| Runtime events | `Engine::emit_event*` ([`events.rs`](../../engine/runtime/src/engine/events.rs)) at lifecycle transitions | The application installs `telemetry-otlp` with the logs signal, or `telemetry-stdout`, and ships the output | One per event (A2) |
| Workflow logs | `RuntimePorts::emit_log` for operator and Code logs | A `LogSink` is configured; the stateless managed Host and `flektorctl dev` default to standard error | One per log call; no minimum level |
| `tracing` macros | 7 `info!` and 6 `warn!` in `engine/runtime/src`, 15 `info!` and 17 `warn!` in `hosting/src` | Only when the embedding application installs a `tracing` subscriber; no crate in the workspace depends on `tracing-subscriber` | 2 per external call with a flow-control reservation; otherwise lifecycle and recovery events, not per node |
| Spans | `emit_activity_attempt_span` | Span sampling enabled (default off) and a span sink installed | One per attempt when sampled; OTLP traces, not logs |
| Metrics | `MetricsSink`, `Metrics::*` | Metrics feature and recorder installed | Aggregated series, not per-execution records |

With PostgreSQL, runtime events go straight to the sink: `supports_event_delivery` defaults to `false`
and the PostgreSQL store does not override it. Only the in-memory store can route events through
durable event delivery first.

### A2. Runtime events per execution

From the emission sites ([`wiring.rs`](../../engine/runtime/src/engine/wiring.rs) start,
[`completion/policy.rs`](../../engine/runtime/src/engine/completion/policy.rs) completion,
[`suspension/decision.rs`](../../engine/runtime/src/engine/suspension/decision.rs) suspension,
[`wake_finalize.rs`](../../engine/runtime/src/engine/execution/node/wake_finalize.rs) wake):

- start: `WorkflowStarted`, plus one `NodeStarted` per ready root and one `NodeSkipped` per node
  skipped at start;
- each node completion: one `NodeStarted` per successor it made ready, one `NodeRetrying` per
  retrying attempt in the node's attempt history, one `NodeFinished`;
- each suspension: `NodeWaiting` and `ExecutionSuspended`;
- each wake: `WaitWoken`, `WaitTimedOut` on expiry, and `NodeStarted` for nodes it made ready;
- end: one of `WorkflowFinished`, `ExecutionTerminated`, or `ExecutionCancelled`; a wake that
  finishes the execution can instead leave `WaitWoken` as the final event.

For `N` executed nodes, `K` skipped nodes, `R` retrying attempts, `S` suspensions, and `T` timeouts,
the model is about `2 + 2N + K + R + 3S + T` records. Wake transitions can omit a separate terminal
or node completion record. Hooks, compensation, human tasks, deferral, pins, and pending gates add
their own kinds. This agrees with report A's `2 + 2N + 3S + R`, which leaves out
`K` and `T`. Two properties matter for consolidation: `NodeRetrying` events are emitted together with
`NodeFinished` at completion, not when each retry happened; and `NodeStarted` is emitted when a node
becomes ready, not when it starts running.

### A3. What each record carries

The following describes the baseline before OPS-02. The implemented profiles and measurements are
documented in [feature 22](../features/22-observability-and-debugging.md) and the
[OPS-02 measurement](measurements/2026-12-15-ops-02-telemetry-volume.md).

`OtlpEncoder::event` ([`otlp.rs`](../../infrastructure/telemetry/src/otlp.rs)) writes time, severity
`INFO`, `body = event_type`, the event's attributes, and the trace and span identifiers when valid.
`StdoutJsonEncoder::event` writes the same plus the schema version. The attributes are sparse:
`NodeStarted` has none, `NodeFinished` has `status`, `NodeRetrying` has `attempt` and `error`, and
terminal events have `status`. Neither encoder writes the `execution`, `event_id`, `node_id`, or
`invocation_id` that `RuntimeEvent` holds (it has no revision field; the revision only enters the
event identifier's hash). `OtlpEncoder::log_record` likewise drops a log's execution, node,
invocation, and attempt.

This is deliberate. [Feature 22](../features/22-observability-and-debugging.md) states that
`TelemetryAttributeCatalog` allows `execution_id`, `run_id`, and `node_id` on spans only and forbids
correlation identifiers elsewhere, and the stdout test
`stdout_writes_each_signal_and_omits_execution_identifiers` enforces it. Correlation still exists:
the trace identifier is derived from the execution identifier unless the execution adopted an
incoming `traceparent`, in which case several executions can share it; the span identifier is a child
derived from the invocation, so it separates node invocations without exposing their identifiers.

So a `NodeStarted` record in OTLP is a timestamp, the string `node_started`, and two hexadecimal
identifiers. Consolidation can produce fewer records that each carry more facts (status, attempts,
times, retry errors). Exposing identifiers would be a separate policy change.

### A4. Delivery properties that affect cost

At the baseline, requests were uncompressed. OPS-02 adds optional gzip encoding and a workflow log
minimum level; the defaults preserve the previous delivery behavior.

The OTLP exporter keeps a bounded queue per signal (2,048 by default), shared by logs and events,
drops the newest record when full, batches up to 512 records or five seconds, retries three times, and
posts uncompressed JSON (`.json(body)`). Batching reduces requests, not records.

### A5. Options for fewer records

| Option | Records saved | Information kept | Assessment |
| --- | --- | --- | --- |
| Expose execution and node identifiers on records | none | identifiers in clear | A policy change against feature 22; an owner decision, not a precondition |
| Carry start, finish, attempts, and every retry error on `NodeFinished`, then drop `NodeStarted`, `NodeRetrying`, and `NodeWaiting` from export | about `N + R + S` | all node outcomes, attempts, retry errors, ready and finish times; the ready time is `NodeState.started_at` and each attempt's start and duration are in `attempt_history` (OPS-02 evidence 12) | Recommended as an opt-in profile; needs no buffering because the facts are in the view at completion |
| One terminal summary attached by the engine to the terminal event, plus suspension and wake records | about `2N + R + K` | node outcomes in the summary; long executions stay visible through suspension records | Recommended as a second profile; the sink receives only `RuntimeEvent`, so the engine must put the summary in the event, split into size-bounded records by the exporter |
| Buffer events in the sink until the execution ends | almost all | lost on crash; nothing visible for long or stuck executions | Rejected |
| Minimum level for workflow logs | depends on log use | records below the level | Recommended, opt-in |
| Lower the per-call reservation logs to `debug` | none in Flektor binaries | per-call timing for embedders with a subscriber | Not a volume measure (no subscriber is installed); a separate log-level decision |
| gzip request bodies | none | all | Reduces bytes on the wire only |

Expected counts per execution without failures: today about `2 + 2N + K + R + 3S + T`; node-attempt
profile about `2 + N + K + 2S + T` (it keeps skips and timeouts); summary profile about `2 + 2S + T`
plus summary parts (skips move into the summary). For a 40-node chain with two
waits, that is about 88, 46, and 6 records. The [OPS-02 measurement](measurements/2026-12-15-ops-02-telemetry-volume.md)
reports actual counts, including wake and terminal behavior, for the tested workflows.

## Part B: PostgreSQL rows and bytes

### B1. Writes per durable transition

PERF-18 recorded the statement shape of one plain commit: 10 statements, 11 with fencing, 16 with one
visibility attribute. In row terms, each transition:

| Table | Write | Later removal |
| --- | --- | --- |
| `flektor_executions` | `UPDATE` of the full `view_json`; `definition_json` only when it changes (PERF-02 WP3) | Purge or archive |
| `flektor_execution_events` | `INSERT` with the full view as `after` | Purge (any scope) or archive |
| `flektor_internal_job_outbox` | `INSERT` per job and outbox message | `DELETE` on acknowledgement |
| `flektor_execution_outbox` | `INSERT` per job, outbox message, event effect, and flow-control release | Never marked delivered; cascades only when the execution row is deleted, which the pending rows prevent (B3) |
| `flektor_flow_control_releases` | `INSERT` per release | Never deleted; no foreign key, so it survives purge |
| `flektor_visibility_index_updates` | `INSERT` per transition in visibility-enabled scopes | Marked `indexed_at`; cascades with the execution |
| `flektor_execution_index` | upsert when visibility is enabled | Cascades with the execution |
| `flektor_durable_activations` | one row per worker activation (remote workers) | `purge_terminal` exists but is never called outside tests; no foreign key |

Timers, promises, human tasks, node claims, and idempotency rows cascade with the execution row.
`flektor_promise_wake_outbox` and `flektor_promise_audit` have no foreign key and no `DELETE`.

### B2. Measured sizes

PERF-18 WP1 (one-entry delta, no node outputs, PostgreSQL 11): about 2.1 KB of stored event bytes and
6.0 KB of WAL per transition; the stored view grew from 2,288 to 3,182 bytes between 32 and 128
transitions. Fixed per-row overhead dominates that workload.

The [baseline record](measurements/2026-12-14-telemetry-storage-volume-baseline.md) adds the
`storage_growth` lane: synthetic views through `PostgresStorage`, one variable of 256 B or 2 KiB per
transition, compressible and incompressible, 50 and 200 transitions, one run on a dirty tree.

| Transitions × payload | Kind | Final view stored | Journal stored | Journal / view | Dead bytes in `flektor_executions` | WAL |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 50 × 2 KiB | compressible | 3.4 KB | 143 KB | 42.1 | 76 KB | 0.36 MB |
| 50 × 2 KiB | incompressible | 106 KB | 2.77 MB | 26.2 | 2.66 MB | 6.0 MB |
| 200 × 2 KiB | compressible | 8.1 KB | 1.03 MB | 127.5 | 0.75 MB | 2.4 MB |
| 200 × 2 KiB | incompressible | 415 KB | 42.0 MB | 101.2 | 42.1 MB | 91.2 MB |

These are indications of growth shape and of compression's weight, not bytes per real workflow.

### Superseded temporary reproduction

The first version of this review used a temporary test that simulated job acknowledgement with a
direct `DELETE` and measured only incompressible payloads. The recorded lanes replace it: `outbox_purge`
uses `lease_pending` and `acknowledge_leased`, and `storage_growth` adds compressible payloads,
`pgstattuple` dead-tuple bytes, and WAL. The earlier numbers agree with the recorded ones and are not
used further.

### B3. Findings

**S1. The execution outbox is write-only and blocks purge and archive.**
`append_outbox` ([`execution.rs`](../../hosting/src/storage_postgres_implementation/execution.rs))
writes every job, outbox message, event effect, and flow-control release into
`flektor_execution_outbox`. Each of those already has its own durable owner: jobs and outbox messages
go to `flektor_internal_job_outbox` through `append_transition_jobs_on`, and releases to
`flektor_flow_control_releases`. No code reads the payload, no code sets `delivered_at`, and the git
history contains no such statement. `sweep_outbox` is `Ok(0)` in both the PostgreSQL and the in-memory
store, although the worker loop calls it periodically. Three readers treat pending rows as live
obligations: `purge_execution` returns `PublishEventJobs` as retained and deletes nothing for scopes
other than `JournalOnly`; archive's `check_obligations` returns `Blocked(PendingOutbox)`; and
`durable_backlog_stats` reports them as an ever-growing pending backlog. The stateless terminal monitor
logs retained obligations at `debug` as ones that "drain on their own", which these never do. The
PostgreSQL tests that purge use transitions without jobs; the archive and measurement tests that
touch this table insert artificial rows to exercise the block or the backlog signal and then clean up
their fixtures, so no existing test runs a real job through purge.

Evidence levels:

- *Confirmed by reading:* the writers, the absent relay, and the three readers above.
- *Reproduced:* the `outbox_purge` lane, with real lease and acknowledgement of every job, shows purge
  retaining `publish_event_jobs`, removing nothing, and leaving every execution outbox row undelivered.
- *Not yet tested:* archive end to end, the stateless terminal monitor path, and crash points between
  commit, delivery, acknowledgement, and purge. DUR-04 WP1 adds them.

**S2. Journal bytes grow with the square of the history (confirmed; size depends on the workload).**
Each event stores the full view, including the start input (`event`), `context`, `config`, variables,
state, timeline, and node outputs. For a view that grows by `d` bytes per transition, the journal holds
about `T·v₀ + d·T²/2` bytes after `T` transitions. The coefficient depends on output sizes and on TOAST
compression; PERF-18's workload with no outputs showed mostly fixed overhead. The definition is not
copied into events (`serde(skip)`). The format change (delta events with checkpoints) is owned by
PERF-18 WP5 and gated by PERF-02 exclusion 1, which lists four readers of the full `after` view.

**S2b. Rewriting the full view on every transition writes about as much as the journal (reproduced
once, synthetic).** In the `storage_growth` lane, dead tuple bytes added to `flektor_executions` were
within 1% of the stored journal for incompressible payloads (42.1 MB against 42.0 MB at 200 × 2 KiB),
and WAL was about 2.2 times the stored journal. The cost is write volume, WAL, and vacuum work rather
than retained space; it is the other half of PERF-02's `Theta(H × T)` term and is not removed by a
delta journal alone.

**S3. The view carries duplicated fields (confirmed).** `ExecutionView::serialize` inserts
`state.statuses`, which `nodes` already holds; `TimelineEntry` always writes five fields even when
default. Both are written to `view_json` on every transition and to every journal row. Removing them
is a persisted-format change, and not a one-step one: those five `TimelineEntry` fields have no
`serde(default)`, so a reader from before the change cannot read rows written without them.

**S4. Processed rows stay (confirmed).** Acknowledged flow-control releases and terminal durable
activations have no foreign key and no production deletion; indexed visibility updates stay until the
execution is purged. These grow with executions, not with history.

**S5. Retention is opt-in and command-driven (confirmed).** `RetentionPolicy::default()` sets no window;
purge runs from archive and offboarding commands and the stateless terminal monitor. There is no
periodic retention sweep for durable executions. This is documented behavior, not a defect, but with
S1 even an explicit purge cannot remove most executions.

**S5b. One definition copy per execution (confirmed; share unknown).** `flektor_executions` stores
`definition_json` per execution; PERF-02 WP3 stopped rewriting it on every commit. Its share of bytes
per execution is unmeasured.

## Assessment of the two reports

| Claim | Report | Verdict | Evidence |
| --- | --- | --- | --- |
| Every runtime event becomes one OTLP log record when the logs signal is on | A, B | Confirmed | `apps/loopback/src/otlp.rs`, `OtlpEventSink::emit` |
| Events go to a durable outbox before the sink | B (caveat) | Rejected for PostgreSQL | `supports_event_delivery` default `false`, not overridden by the PostgreSQL store |
| Exported events lack execution, node, and invocation identifiers | B | Confirmed, and deliberate: feature 22 allows them on spans only | A3 |
| `2 + 2N + 3S + R` events per execution | A | Qualified: a model that omits skips and timeouts | A2 |
| The two reservation `info!` logs add 25–30% of records | A | Rejected: no subscriber is installed in the workspace | A1 |
| The reservation metric duplicates those logs | A | Rejected: it is an active-reservation gauge | `metrics.rs`, B agrees |
| Logs per day, GB per day, TB per month, percent savings | A | Rejected as evidence: assumed sizes | B agrees |
| The 50-transition example is 50 times the final view | A | Rejected: about 26 times under A's own numbers | B |
| Journal stores the full view per transition, growing quadratically | A, B | Confirmed; already owned by PERF-02/PERF-18 | S2 |
| `definition_json` is copied per execution | A | Confirmed; rewrite per commit already removed by PERF-02 | S5b |
| Jobs are written twice; `flektor_execution_outbox` is never delivered | A | Confirmed and reproduced for purge; more serious than A said | S1 |
| Pending outbox rows can block purge and archive | B | Purge reproduced, archive confirmed by reading; B left it as "to investigate" | S1 |
| Visibility updates and releases are kept after processing | A | Confirmed | S4 |
| Replace the release `UPDATE` with `DELETE` | A | Rejected: breaks tested duplicate acknowledgement | B; PERF-25 exclusion 1 |
| Turn on blob offload at 4–8 KB and default retention windows | A | Rejected as defaults: moves cost and removes data | B; PERF-25 exclusions 4–5 |
| Durable activations are never purged automatically | A | Confirmed; `purge_terminal` is called only in tests | S4 |
| A single summary log per execution "without losing information" | A | Qualified: only if built from the durable view, not buffered | A5 |

Neither report noticed that existing RFCs (PERF-02, PERF-18) already decided parts of the journal
question, nor that `sweep_outbox` is a stub in every store.

## Review of this analysis

Report C reviewed the first version of this document and the three RFCs. Each point was checked
against the source before changing anything.

| Point | Decision | Reason |
| --- | --- | --- |
| The temporary reproduction is not repeatable and simulated acknowledgement with `DELETE` | Accepted | Replaced by recorded `outbox_purge` and `storage_growth` lanes with commands; acknowledgement now uses the relay's path |
| Archive, real acknowledgement, and crash points were not reproduced | Accepted in part | Real acknowledgement is now reproduced; archive and crash points are listed as not yet tested and are DUR-04 WP1 |
| The archive and measurement tests do not "delete rows by hand" to dodge the defect | Accepted | They clean up artificial fixtures; S1 corrected |
| DUR-04's bulk delete of existing rows needs per-kind proof, a plan for rows that cannot be reconciled, and mixed-version reasoning | Accepted | DUR-04 WP4 now reconciles per kind, keeps rows it cannot prove delivered, and states mixed-version behavior |
| Crash tests between commit, delivery, acknowledgement, migration, and purge | Accepted in part | Added to DUR-04 WP1; removing an insert from the commit transaction does not add a crash point of its own |
| `RuntimeEvent` has no revision field | Accepted | Removed from OPS-02 |
| Feature 22 forbids correlation identifiers outside spans; a stdout test enforces it | Accepted | OPS-02 no longer adds them; exposing them is an optional owner decision, and the review now explains the existing trace and span correlation |
| The summary cannot be built in the sink, which receives only `RuntimeEvent` | Accepted | OPS-02 now has the engine attach the summary to the terminal event |
| Truncating retry errors to eight loses information | Accepted | OPS-02 carries every retry error and splits large records instead |
| Each profile needs a table of what it keeps, loses, and when it emits | Accepted | Added to OPS-02 |
| Treating a missing release row as acknowledged is unsafe; a durable mark or explicit idempotency window is needed | Accepted that the first version was unsafe; rejected the durable mark | `acknowledged_at` is already the durable mark, and `ack_flow_control_release` stays unchanged. Only a caller holding the release before the first acknowledgement can acknowledge again: the inline path (error counted as a metric) or a recovery that claimed it (error propagates with `?`). Recovery never claims an acknowledged row. PERF-25 now sweeps only rows acknowledged longer ago than the recovery lease plus the longest release call, rejects shorter ages, and keeps `InvalidFencing` for unknown rows; the release itself is idempotent and already applied |
| Dropping default `TimelineEntry` fields is not readable by older versions | Accepted | PERF-25 WP3 now requires a read-side release before the write-side change, with tests in both directions |
| The new numbers are synthetic, one run | Accepted | Stated wherever they are used |
| The original question (volumes per diverse, extended workflow) is not answered yet | Accepted | Stated in the summary; it is the WP1 of OPS-02 and PERF-25 |

## Recommendations

In order:

1. **Fix the execution outbox lifecycle** ([DUR-04](../RFC/RFC-DUR-04-execution-outbox-lifecycle.md)).
   It is a correctness defect that disables purge and archive and inflates a backlog signal.
2. **Measure, then reduce exported records**
   ([OPS-02](../RFC/RFC-OPS-02-telemetry-record-volume.md)): count records per scenario, add the facts
   the engine already holds to fewer events, then offer node-attempt and summary export profiles.
3. **Measure bytes per execution by table, feed the PERF-18 WP5 decision, and sweep processed rows**
   ([PERF-25](../RFC/RFC-PERF-25-durable-storage-footprint.md)).
4. Decide retention windows per deployment with PERF-25's measured guidance; do not turn them on by
   default.

## Limits

- The record counts in part A are derived from emission sites, not measured.
- The measurement lanes ran once each, on a dirty tree, on the harness's default PostgreSQL image in
  Docker on macOS, with synthetic views; they are evidence of behavior and of growth shape, not of
  bytes per real workflow.
- No provider's billing unit was assumed; conversion to cost is deployment-specific.

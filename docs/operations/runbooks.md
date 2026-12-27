# Reference operations guide

For worker replacement, mixed-version rollout, endpoint/token movement, and the multi-instance
boundary, follow the [worker rollout procedure](worker-rollout.md).

## Read-only diagnostics

Use `ControlService.GetHostStatus` for a bounded lifecycle, readiness, configuration-fingerprint,
worker, membership, and composed-package summary; use `GetEffectiveConfig` for the per-key view.
Both require the same authentication and scope authorization as `GetInfo`, use a bounded deadline,
and omit configuration values and raw error text. At startup, the Host performs PortBridge
capability and health preflight before accepting work. Provider `Describe` and `Health` calls are
bounded diagnostics. `flektorctl doctor` reads an existing store and does not create or migrate it.
Use `flektorctl host status` to print the snapshot or `flektorctl info` to include it with the
existing engine summary.
`execution node-test` is different: it dispatches actual connector logic and may perform external
effects, so it is not a read-only diagnostic.

For a workflow failure or wait, use the [stuck-workflow diagnosis guide](../guides/debug-a-stuck-workflow.md).
It starts with `flektorctl execution explain` and `trace`, then uses the SDK methods for the same
read-only views. Stateless terminal history is available only during its bounded in-memory window.

### Interpreting health snapshots

| Surface | What it proves | What it does not prove |
| --- | --- | --- |
| `GET /livez` or `EngineService.Health` | Whether the Host should remain alive under its liveness contract. | Dependency readiness or successful workflow storage. |
| `GET /readyz` | Lifecycle, admission, and configured resource-health conditions when the probe runs. | That every database query, provider operation, object upload, or plugin call will succeed. |
| Authenticated `ControlService.GetHostStatus` | A bounded snapshot of Host lifecycle, admission, configuration fingerprint, worker/membership state, schedules, recent diagnostics, and the last persisted drain outcome when available. | Continuous freshness after the response or hidden service internals. |
| Authenticated `ControlService.GetEffectiveConfig` | Exposed effective settings, revisions, pending-restart paths, reload counts, and bounded rejection code/key paths. | Secret values, raw configuration, or successful execution of every configured provider. |

Treat each response as a point-in-time observation. Record the observation time in the restricted
incident record and query dependency-owned health or metrics for live database, broker, S3, and
plugin state. A successful snapshot does not replace those checks.

## Uncertain workflow migration result

Use this read-first path after a lost response or a provider error during `execution migrate apply`.
Keep the original command ID and execution/scope context in the access-controlled incident record;
never copy migration inputs, credentials, or secret values into it.

1. Query the authenticated migration receipt with the execution and command identities from the
   original request:

   ```sh
   flektorctl execution migrate receipt \
     --execution-id <execution-id> --command-id <command-id>
   ```

2. A successful receipt query proves the migration committed. Compare its migration ID, target,
   plan digest, applied revision, and execution with `flektorctl execution get <execution-id>` and
   the caller's expected revision. Do not apply the migration with a new command ID.
3. Keep a receipt lookup error distinct from a confirmed missing receipt. Authentication, deadline,
   store, or transport errors do not prove that no receipt exists. Restore the read path, then query
   again.
4. If the store confirms no receipt, read the current execution and workflow version. Retry only if
   the execution is still at the expected revision, the original plan remains valid, and the
   migration owner confirms its retry conditions. Reuse the original command ID and request
   identity. If the execution changed or the result remains ambiguous, stop and escalate to the
   PostgreSQL/storage owner; do not edit migration or receipt rows.
5. Retain the command ID, scope, receipt identity or confirmed missing result, and observed/applied
   revisions. Do not retain or share the migration payload.

This recovery action writes state and is separate from the read-only diagnosis above. For batch
commands, follow the analogous [status-before-retry procedure](batch-recovery.md) in the batch
operations guide.

## Host admission and instance replacement

For a rolling replacement, start instance B with the same required durable authorities and workflow
definitions as A. Confirm B is ready and its membership is active before moving traffic. If B does
not reach readiness, keep traffic on A and repair or replace B. After traffic has moved, drain A and
wait for its Host lifecycle to reach `Shutdown` and its membership to reach `Terminated`. The drain
is irreversible. With a durable authority, B recovers outstanding executions through claims and
fences; with stateless storage, active work is lost when the process exits. A process-local admission
pause is not persisted and reopens after restart in either mode.

For `flektor-engine-host`, send `SIGTERM` or `SIGINT` through the process supervisor. The binary
uses `worker.shutdownGraceMs`; a forced drain cleans up the worker before exiting and returns a
non-zero status. Check readiness and membership on the replacement before allowing traffic.

Changes to listeners, TLS, storage, providers, PortBridge endpoints, and topology require an
instance replacement or restart according to their configuration change class. PostgreSQL schema migrations
are forward-only; backup, restore, and journal compaction must follow the database operator's tested procedure. Validate a new
instance and its dependencies before routing traffic, then drain the old instance after the switch.

## Forced drain outcome

**Symptoms.** `flektor_host_drain_total{phase="forced"}` increases or the process supervisor reports
that the graceful shutdown deadline expired.

**Diagnosis.** Read `GetHostStatus.lastDrain` on the replacement Host with the same identity. It
records whether the previous drain completed or was forced, its requested deadline, and aggregate
pending and aborted counts. Compare those counts with durable queue and claim state; the outcome does
not identify individual executions.

**Action.** Keep traffic on the ready replacement and let the durable claim and recovery procedures
resolve outstanding work. Do not replay or rewrite execution state to make the drain appear graceful.

The rules in [`alerts.yml`](alerts.yml) are examples to adapt to each deployment's retention,
load, and policy. The SLOs and thresholds below are suggestions, not measured guarantees or product
defaults. The SDK does not install an exporter or dashboard; the Host must configure a recorder and
metrics backend.

## Suggested SLOs and panels

- Monthly availability of `GET /readyz` of at least 99.9%, measured by the operator's probe system.
- Queue p95 wait below five seconds, observed with `flektor_node_queue_wait_seconds`.
- Commit conflicts below one percent of commits, comparing
  `flektor_store_commit_conflicts_total` with the count of
  `flektor_store_commit_duration_seconds`.
- No sustained admission rejections over ten minutes; inspect
  `flektor_host_admission_rejections_total`, `flektor_worker_admission_saturation_total`, and
  `flektor_feature_decision_rejections_total`.

Reference panels: queue age and wait (`flektor_worker_queue_oldest_age_seconds`,
`flektor_node_queue_wait_seconds`), retry rate (`flektor_node_attempt_duration_seconds_count` with
`result="retrying"`), conflict ratio, expired claims (`flektor_node_claim_reclaims_total`),
saturated/rejected admission, Host drain duration (`flektor_host_drain_duration_seconds`), node
failures by behavior, runtime-event backlog (`flektor_runtime_event_outbox_pending`), and durable
outboxes (`flektor_durable_outbox_pending{outbox=...}`,
`flektor_durable_outbox_oldest_age_seconds{outbox=...}`). The bounded outbox names are `job`,
`entity_command`, `blob_upload`, `promise_wake`, and `flow_control_release`.

For PostgreSQL Data Plane CDC, chart p95 `flektor_data_plane_cdc_lag_seconds` and
`flektor_data_plane_cdc_lag_bytes`. These histograms have no labels; compare the seconds series with
the profile's `maxLagSeconds` and `lagPolicy`. The example alert uses a 60-second threshold and must
be adapted to the source's change rate and the configured profile.

## Stalled queue

**Symptoms.** `flektor_worker_queue_oldest_age_seconds` rises, p95 wait grows, or retries and admission
saturation increase.

**Diagnosis.** Query `ControlService.GetInfo` for readiness and capabilities and
`ControlService.ListExecutions` for execution state and age. For a specific execution, query
`ControlService.GetPendingExecutionStatus`. Correlate with node type and queue class using the
low-cardinality metrics.

**Action.** Restore the required worker or provider; review `worker.concurrency` and the effective
queue limit through `ControlService.GetEffectiveConfig`. Apply only values within the configuration
registry and the durable authority's capacity.

**Verification.** Queue age and saturation fall, new executions progress, and
`ControlService.GetInfo` reports no readiness degradation.

## Dependency saturation

**Symptoms.** `flektor_dependency_saturated_total` increases for a bounded dependency binding, or
`DEPENDENCY_SATURATED` errors recur while queue age and worker admission wait rise.

**Diagnosis.** Compare `flektor_dependency_inflight`,
`flektor_dependency_acquire_wait_seconds`, `flektor_dependency_request_duration_seconds`, and
`flektor_dependency_errors_total{class}` for the affected binding. Check the provider's pool or
request ceiling and its health. A dependency limit is a bulkhead in front of that provider and must
not exceed its declared capacity.

**Action.** Restore provider capacity or lower upstream request pressure. Change
`dependencies.<binding>.maxInFlight` only within the provider capacity; tune
`dependencies.<binding>.acquireTimeoutMs` to the workflow's deadline and retry budget. Retry policy
may handle `DEPENDENCY_SATURATED`, but retries must remain bounded.

**Verification.** Saturation and acquire wait stop rising, provider errors return to baseline, and
queued work progresses without increasing the provider's configured ceiling.

## Result reservation capacity

**Symptoms.** `flektor_result_reservations` approaches the configured
`sessions.maxResultSessions` ceiling or the starting `FlektorResultReservationsHigh` alert fires.

**Diagnosis.** Compare reservation occupancy with `sessions.maxResultSessions` from
`ControlService.GetEffectiveConfig`. Check whether active result sessions are completing and whether
clients are releasing completed sessions.

**Action.** Let completed reservations expire or be released, and reduce concurrent result-session
creation if clients are not draining them. Raise the configured ceiling only after reviewing the
Host's capacity profile and memory budget; adjust the alert threshold to 80 percent of the new value.

**Verification.** Reservation occupancy falls below the warning threshold and new result sessions
can be reserved without exceeding the configured ceiling.

**Worker connected but idle.** If `flektor_worker_stream_credit_stalled` remains above zero,
check that the connected worker is still advertising free credit and is eligible for the queued
work. Compare it with the Host status `worker.creditStalledStreams` count, then restore worker
capacity or reconnect the worker stream. Credit starvation describes backpressure and does not by
itself indicate a Host lifecycle failure.

## PostgreSQL CDC lag

**Symptoms.** The p95 commit age approaches the profile's `maxLagSeconds`, the configured `fail`
policy rejects new windows, or WAL-byte lag continues to grow.

**Diagnosis.** Inspect `flektor_data_plane_cdc_lag_seconds` and
`flektor_data_plane_cdc_lag_bytes`, then verify the configured publication, replication slot, and
source profile. Compare the latest committed LSN with the slot's confirmed flush position and check
whether retained WAL is growing on the source.

**Action.** Restore source connectivity or the publication/slot configuration, then let the finite
window retry from its durable checkpoint. Adjust `maxLagSeconds` only to match the pipeline's
recovery budget and source WAL capacity.

**Verification.** CDC windows resume, both lag histograms fall within the configured policy, and the
slot advances only after the destination receipt is confirmed.

## Capacity starting values

An optional `hostConfig.capacity` profile runs deterministic startup checks against the effective
Host options. It checks retry ordering, claim-lease renewal, request and transport limits, worker
and cache ceilings, and the minimum result-session count. A declared profile also checks estimated
sessions, blocking worker concurrency, reservation delay, memory budget, and the Linux open-file
limit when available. Inspect the `capacity.findings` entry from
`ControlService.GetEffectiveConfig` after startup. Structural failures reject startup; the default
`warn` mode logs each declared-load warning and its affected keys while allowing the Host to start;
`fail` rejects those declared-load warnings. See [Host configuration](../features/21-configuration-and-deployment.md)
for formulas and rule details. These findings are analytical checks, not measured capacity
evidence, and they do not require a k6 campaign.

## Lost lease or claim

**Symptoms.** `flektor_node_claim_reclaims_total`,
`flektor_engine_fencing_rejections_total`, or the commit conflict ratio increases.

**Diagnosis.** Query `ControlService.GetInfo` and `ControlService.ListExecutions`; inspect pending
state with `ControlService.GetPendingExecutionStatus`. Compare fencing and conflict events with
membership health and the Host's configured clock/lease.

**Action.** Restore the durable membership/claim authority, remove a worker holding an expired
lease, and let runtime fencing reject stale writes. Do not delete or rewrite the journal to clear a
conflict.

**Verification.** No new expirations or stale rejections occur and executions resume from durable
state.

<a id="outbox-acumulado"></a>
## Growing outbox

**Symptoms.** `flektor_runtime_event_outbox_pending` remains above zero,
`flektor_runtime_event_delivery_failure_total` grows, or a durable backlog gauge rises:
`flektor_durable_outbox_pending{outbox="..."}` and
`flektor_durable_outbox_oldest_age_seconds{outbox="..."}`. `/readyz` or Host status reports a
backlog warning or admission pause.

**Diagnosis.** Query `ControlService.GetInfo` and recent states with
`ControlService.ListExecutions`. Review the consuming sink's health and capacity and distinguish the
five observed durable outboxes: internal job, entity command, blob upload, promise wake, and
flow-control release. The legacy `execution` label is retained by the Rust API for compatibility,
but PostgreSQL no longer emits it because the table behind it is gone. The Host warning threshold is
five minutes of oldest pending age; new starts pause at 30 minutes and resume when all oldest
pending items are younger than five minutes. The reference rules are described in [Durable backlog alerts](#durable-backlog-alerts).
Tune deployment-specific alerts to the delivery objective and PostgreSQL recovery capacity;
provider-specific unpublished-job metrics do not replace the Host admission thresholds. Check
database storage capacity with its operator.

**Action.** Restore the consumer or sink responsible for the affected outbox and allow it to drain
the durable obligations. Admission pressure pauses only new starts; running executions continue and
accepted jobs, receipts, and commands are never dropped. Starts rejected during the pause return the
retryable `HOST_BACKLOG_PRESSURE` error. Once all oldest pending ages fall below five minutes, the
Host resumes new starts automatically. If recovery is prolonged, pause additional upstream
producers only as needed to protect PostgreSQL capacity while keeping recovery consumers running.
Do not manually delete outbox rows, truncate history, or rewrite execution state to reduce storage.

**Verification.** The relevant pending and oldest-age gauges return to zero or below their warning
thresholds, Host readiness clears the backlog note, and new starts resume automatically. Confirm
PostgreSQL free capacity with the database operator's storage monitoring; workflow outcomes remain
unchanged.

## Durable backlog alerts

These rules need an installed `QueueObservationPort`. The PostgreSQL-only profile, including
`flektor-engine-host`, installs none: it exports no backlog series, `/readyz` reports no backlog,
and new starts are never paused for backlog age. An embedding Host can inject one with
`HostBuilder::queue_observation`; the Kafka queue bundle provides one. Disable these rules where no
observer is installed. Observations run in the worker maintenance sweep
(`worker.outboxSweepIntervalMs`), so a Host that runs no worker exports none.

| Alert | Signal to check | Host status reason | Meaning |
| --- | --- | --- | --- |
| `FlektorDurableBacklogWarning` | `flektor_durable_outbox_oldest_age_seconds{outbox=...}` against `flektor_host_backlog_warn_threshold_seconds` | `backlog_warning`, or `admission_paused` past the pause age | An outbox is older than the warning age. |
| `FlektorDelayedJobBacklogWarning` | `flektor_queue_delayed_oldest_age_seconds` while every `flektor_durable_outbox_pending` is zero | `backlog_warning` or `admission_paused` | Admission is using the delayed-job fallback. |
| `FlektorBacklogAdmissionPaused` | `flektor_host_backlog_pressure` is `1` | `admission_paused` or `backlog_warning` | New starts fail with `HOST_BACKLOG_PRESSURE`. |

Admission and readiness differ while a backlog drains. Admission pauses at
`limits.backlogPauseAdmissionAfterMs` (30 minutes) and resumes only below
`limits.backlogWarnAfterMs` (5 minutes). Readiness reports the current age only, so between the two
it is ready with `backlog_warning` while starts are still rejected. Use
`flektor_host_backlog_pressure` to decide whether admission is paused.

A pause also holds while the observer reports pending work whose oldest age is unknown: an outbox
with pending items and no age, or, for a pause that the delayed-job fallback started, a delayed job
without an age. Readiness may report no backlog reason during that time. Restore the age signal or drain the pending work to
resume new starts. Unknown ages never start a pause.

The warning rules read the deployment's warning age from
`flektor_host_backlog_warn_threshold_seconds`, and the pause rule reads the Host's own decision, so
custom thresholds need no rule change. The join uses the `instance` and `job` target labels.

Set custom thresholds in two places with the same values. Admission and the exported warning age
read `limits` from the engine runtime configuration, while readiness reads the Host builder limits
(`HostBuilder::limits` or `hostConfig.limits`). Setting only the Host limits on a `FlektorRuntime`
leaves admission at the defaults.

**Action.** Follow [Growing outbox](#outbox-acumulado) for the affected outbox. For the delayed-job
fallback, restore the worker or queue consumer as in [Stalled queue](#stalled-queue).

**Recovery confirmation.** `flektor_host_backlog_pressure` is `0`, the oldest-age series is below
the warning threshold, the Host status reasons no longer include `backlog_warning` or
`admission_paused`, and a new start is admitted.

## Backlog monitoring unavailable

Neither alert here shows that a backlog exists.

- `FlektorBacklogObservationFailing`: `flektor_durable_backlog_observation_failures_total` is
  rising. The backlog gauges and the admission state keep their last values, so do not read them as
  current. Restore the observer and its PostgreSQL connectivity.
- `FlektorBacklogUnobserved`: no target exports `flektor_host_backlog_warn_threshold_seconds`.
  Either no observer is installed, no worker is running, or metrics are not being collected. The
  absence is different from a healthy empty queue, which exports zeros.

**Verification.** The failure counter stops rising and the outbox series are exported again.

## Durable provider failure

**Symptoms.** `GET /readyz` returns `resource_unhealthy`,
`durable provider readiness` rises, or node failures occur by behavior.

**Diagnosis.** Query `GET /livez`, `GET /readyz`, the authenticated `EngineService.Health` RPC, and
`ControlService.GetInfo`. `ControlService.GetEffectiveConfig` can verify effective options without
exposing secrets.

**Action.** Restore connectivity and health of the durable provider from the Host that manages it.
Keep readiness closed until `ResourceLifecycle::health` confirms recovery; do not fall back to
volatile stores.

**Verification.** The resource becomes healthy, `/readyz` returns 200, and new admissions resume.

## Telemetry drops

**Symptoms.** `flektor_telemetry_dropped_total{reason="queue_full"}` continues to increase.

**Diagnosis.** Check the configured exporter and its bounded queue, sink latency, and the rate at
which records are produced. A drop affects observability delivery; it does not change workflow
execution results.

**Action.** Restore the telemetry sink or adjust its deployment-owned queue and drain capacity.
Keep the queue bounded and verify that drops stop before relying on exported telemetry for incident
analysis.

## S3 blob upload obligations

**Symptoms.** `flektor_s3_upload_obligations_pending` remains above zero, or a blob reference stays
unavailable after an S3 or PostgreSQL error.

**Diagnosis.** Compare the gauge with `flektor_blob_upload_outbox` and the matching
`flektor_blob_refs` row using read-only database access. Check the S3 service and the digest-addressed
object through the configured endpoint. Compare `flektor_s3_object_operations_total` by its closed
`operation` and `outcome` labels, PostgreSQL health, and the secret manager's audit for the configured
credential handle; never print the credential value or provider response body. Check whether the
same obligation is still pending across at least one 60-second upload-lease interval, accounting for
the application's relay cadence. The pending gauge has no labels or per-object identity.

**Action.** Restore S3 and PostgreSQL connectivity, then let the deployment's application-owned
`BlobUploadRelay` reclaim the obligation after its lease expires. The application owns the relay and
its scheduling; there is no generic `flektorctl` reconcile command. Use only the deployment's
supported relay restart or resume procedure. If no relay caller is configured, escalate to the
application and storage owners to restore one. Do not delete an obligation, delete an object to reset
the gauge, or mark a reference available manually; the relay verifies object size and digest before
completing the PostgreSQL record.

**Verification.** The reference is `available`, its upload-outbox row is gone, a read through the
configured `BlobStorePort` returns the expected bytes, and the pending-obligation gauge falls.

## Readiness stays not ready

**Symptoms.** `/livez` returns 200 while `/readyz` continues to report `lifecycle_built`,
`lifecycle_draining`, `resource_unhealthy`, `admission_incomplete`, `admission_paused`, or
`maintenance`.

**Diagnosis.** Query the authenticated `EngineService.Health` RPC and `ControlService.GetInfo`.
Compare the bounded probe code with Host diagnostics/capabilities; use
`ControlService.ListExecutions` and `ControlService.GetPendingExecutionStatus` to confirm pending
work.

**Action.** Correct the lifecycle, admission, or resource-health condition and restart the Host only
through its process supervisor. On non-loopback listeners, probes require explicit configuration
and expose only fixed reason codes.

**Verification.** `/readyz` returns `{"status":"ok"}` after lifecycle reaches `Started` and no
error diagnostics remain. `/livez` returns 503 only after `Shutdown`.

## Isolated Host or lost membership

**Symptoms.** `/livez` still succeeds while `/readyz` fails, and the authenticated
`ControlService.GetHostStatus` snapshot reports this Host's membership as `stale` or `starting`.
Readiness reports `authority_unreachable` after a membership authority request fails and
`membership_lost` when the local lease is no longer current for another reason. Other Hosts may
remain ready and continue serving the shared cluster.

**Diagnosis.** Check this Host's process and dependency connectivity separately. Compare its
readiness and membership snapshot with at least one peer. A failed probe means the Host is not
eligible for traffic; it does not establish that the process is dead or that its lease can be
removed safely. Check PostgreSQL authority health and the Host-to-PostgreSQL path before treating a
membership transition as a recovery action.

**Action.** Keep traffic on ready peers. Restore the membership authority or network path and let
the Host renew or register with a new epoch. Do not edit membership rows, clear claims, or restart a
peer solely because its status endpoint is temporarily unreachable. If the authority is unavailable
to every Host, treat the cluster as unavailable and follow the PostgreSQL recovery procedure.

**Verification.** The recovered Host reports active membership and readiness before it receives
traffic. Confirm that work resumes through normal fenced claims; do not replay or mutate executions
to clear stale ownership.

**A Host that lost only PostgreSQL.** It becomes not ready. When PostgreSQL returns, the next heartbeat
registers the Host with a new epoch, and it becomes ready without a restart. Its worker then receives jobs
from PostgreSQL again. A job that the Host held when PostgreSQL stopped waits until its lease expires, at
most 60 seconds. A Host whose worker ended with another error reports `unhealthy_resource` for `worker` and
needs a restart. Until PostgreSQL returns, its Kafka
connection stays open, so it remains in the consumer group and keeps its partitions. Jobs in those
partitions wait, even when another Host is healthy. Readiness does not stop a process. If PostgreSQL does not return soon, stop the isolated
Host. The others receive its partitions after a clean close, or after the Kafka session timeout (45
seconds by default) if the process died.

## Repeated fencing rejections or claim recovery

**Symptoms.** `flektor_engine_fencing_rejections_total` or
`flektor_store_commit_conflicts_total` continues to increase while several Hosts are active, or
work repeatedly returns to the queue after a Host or worker interruption. A rising
`flektor_engine_lease_recoveries_total` counts expired engine membership records recovered by that
Host. `flektor_node_claim_reclaims_total` separately counts workflow node claims successfully
reacquired after lease expiry. `GetHostStatus.cluster.staleClaimsRecent` reports successful claim
reclaims observed by the queried Host process over five minutes in five-second buckets. It is
unavailable when that Host's membership status cannot be read and resets when the process restarts;
inspect each Host or aggregate through the metrics backend. The generic
`flektor_durable_outbox_oldest_age_seconds{outbox="job"}` reports the oldest pending job; the
Kafka-specific `flektor_kafka_outbox_oldest_age_seconds{provider="kafka"}` remains scoped to
unpublished Kafka jobs.

**Diagnosis.** Compare each Host's readiness and membership epoch with the authority's lease
behavior, then inspect the affected execution through the supported read APIs. Distinguish stale
worker placement from an expired engine membership lease; `flektor_placement_stale_total` counts
worker placement and is not an engine-claim counter. Compare the oldest unpublished outbox age with
Kafka broker health and pending depth when relay work accumulates. Rising rejection, reclaim, and age
signals are investigation prompts, not proof of duplicate commits or universal alert thresholds.

**Action.** Restore authority connectivity and let the current lease/fencing rules reject stale
owners. Keep the older Host or worker out of service until it has rejoined with current membership.
Do not delete claims or change journal revisions by hand.

**Verification.** Fencing rejections stop increasing, the current owner completes the work, and
the journal has one committed transition for the revision. If the count does not settle, retain the
evidence and investigate the authority, lease timing, and network path before routing more work.

## Multi-Host guarantee boundary

The verified scope is one logical cluster in one region with shared PostgreSQL authority, Kafka
queue, and Redis flow control. Valid fences prevent stale semantic commits; redelivery is at least
once, and an external effect is deduplicated only when its destination honors the stable idempotency
key. Flektor does not guarantee exactly-once external effects, a numeric availability target, or
availability during every dependency partition. PostgreSQL, Kafka, and Redis retain their own
failure and recovery limits.

## Durable dependency restore and failover

After restoring PostgreSQL from a backup, keep Hosts out of service until the storage adapter's
restore barrier is reconciled with the external relays. Record the restore as pending before
starting Hosts, reconcile the relay obligations, then mark the restore reconciled; PostgreSQL
readiness remains closed while the barrier is pending. The execution journal and authority are in
PostgreSQL, while queue publication is a separate relay obligation.

When Kafka is unavailable, committed jobs remain in PostgreSQL's outbox. Restore Kafka and allow
the relay and consumers to resume; publication is at least once, so consumers must preserve their
idempotency behavior. When Redis is unavailable, distributed flow-control admission fails closed
and does not widen quotas. Redis does not become the authority for execution state or fencing.
Verify readiness and queue/outbox recovery before routing new traffic to a Host. These procedures
describe the tested single-region behavior; they do not cover replicated PostgreSQL, Kafka, or
Redis across regions.

## Incident diagnosis matrix

Use deployment-specific alert thresholds; this matrix maps existing signals to read-only checks and
safe actions without creating new metrics. Keep evidence in an access-controlled incident record.
Do not include secrets, raw provider responses, or request/execution/tenant identifiers in metric
labels or broadly shared incident channels.

| Incident and owner | Existing signal | Read-only diagnostic | Safe action and escalation | Retain | Signal limitation |
| --- | --- | --- | --- | --- | --- |
| Linux sidecar startup or isolation failure — plugin/sandbox owner | Host lifecycle/readiness, composed-package summary, provider `Describe`/`Health`, sanitized startup error. | `GetHostStatus`, provider health, supervisor logs, and the Linux runner's kernel/cgroup configuration. | Keep the Host out of service; restore the required kernel/cgroup capability or provider setup, then restart through the supervisor. Escalate to the plugin/sandbox owner. | Host/build version, fixed error code, kernel/cgroup facts, and timestamps. | The Host snapshot does not provide a complete kernel capability report for each failed sandbox operation. |
| Stalled queue — runtime/worker owner | `flektor_worker_queue_oldest_age_seconds`, `flektor_node_queue_wait_seconds`, retry/saturation counters, execution state. | `GetInfo`, `ListExecutions`, `GetPendingExecutionStatus`, and the consuming worker/provider health. | Restore the affected worker or provider; change concurrency only within the configured registry and authority capacity. Escalate to the runtime/queue owner if age does not fall. | Queue class, bounded metric series, sampled times, and stable error codes. | Queue metrics identify backlog, not the specific downstream call that is stuck. |
| Uncertain migration result — PostgreSQL/storage owner | Apply response failure and the durable migration receipt by the original command ID. | Use [Uncertain workflow migration result](#uncertain-workflow-migration-result), then compare the current execution revision and workflow version. | Retry only with the same command ID after the receipt query confirms absence and owner conditions hold. Escalate any changed or inconsistent state; never edit receipt rows. | Restricted command ID/scope, receipt identity or missing result, and revisions. | An unavailable receipt query is not evidence that the receipt is absent. |
| File-backed secret rotation — secret/deployment owner | Redacted secret-resolution or provider error and the attempt time. | Check the secret manager's rotation/audit record and the file-provider rotation state without reading the value into a ticket. | Correct the handle/permissions through the secret owner; retry on a new attempt after verifying the rotated value out of band. Do not change an in-flight attempt. | Secret handle or access-controlled secret reference, attempt time, and stable error code. | Flektor does not expose the secret value or generation used by an attempt. |
| Slow or unavailable PostgreSQL — database/storage owner | `/readyz`, `EngineService.Health`, `durable provider readiness`, commit latency/conflicts, and durable outbox age. | `GetHostStatus`/`GetInfo`, database-side connections/locks/WAL/latency, and the Host-to-PostgreSQL network path. | Restore database capacity/connectivity and keep readiness closed until resource health recovers. Do not fall back to volatile storage. Escalate to the database operator. | Time-bounded database metrics, Host readiness codes, and outbox depth/age. | Host readiness reports resource health, not query-level latency attribution. |
| Kafka or Redis relay loss — queue/platform owner | PostgreSQL durable job outbox age/depth, Kafka unpublished-job metrics, or Redis flow-control admission errors. | Check PostgreSQL outbox state and the Kafka/Redis service health and Host connectivity separately. | Restore the dependency and let the existing relay/consumer resume. Preserve at-least-once idempotency; Redis admission remains fail-closed. Escalate to the owning platform operator. | Bounded outbox/provider metrics, service health, and recovery times. | These signals do not prove cross-region availability or exactly-once external effects. |
| S3 upload obligation stuck — S3/application owner | `flektor_s3_upload_obligations_pending` and `flektor_s3_object_operations_total{operation,outcome}`. | Use the S3 runbook section above, read-only PostgreSQL rows, endpoint health, and credential-handle audit. | Restore S3/PostgreSQL and resume the configured application-owned `BlobUploadRelay`; escalate if the deployment has no relay caller. Do not delete rows or objects. | Pending count trend, operation/outcome series, and restricted reference identity. | The aggregate gauge has no per-object label; no generic operator reconcile command exists. |
| Worker stream has no available credit — worker/transport owner | `flektor_worker_stream_credit_stalled`, worker status/placement, stream diagnostics, transport logs, and reconnect/lease state. | `GetHostStatus.worker.creditStalledStreams` and worker-side stream diagnostics; compare active leases with the reconnect manifest. | Restore the worker connection and preserve leases; use the [worker rollout procedure](worker-rollout.md) before replacing a worker. Escalate to worker/transport owners. | Stream lifecycle, bounded worker/build identity, lease state, and timestamps. | The gauge is grouped by queue class and does not identify a worker or execution. |
| Graceful drain exceeds its deadline — Host/deployment owner | Host lifecycle `draining`, `flektor_host_drain_duration_seconds`, supervisor exit status, and pending work. | `GetHostStatus.lastDrain` on the replacement Host with the same identity, pending execution/outbox state, and supervisor shutdown logs. | Keep traffic on a ready replacement and use the configured supervisor shutdown path. Force termination only under the deployment's recovery procedure; escalate to the Host owner. | Drain duration/outcome, exit status, remaining claims/outbox age, and replacement readiness. | `lastDrain` is aggregate; it does not identify individual executions and may be absent when the Host Admin store has no persisted outcome. |
| Effective configuration reload rejected — configuration/Host owner | Desired/effective revisions, `reloads_rejected`, `last_rejection` code/key paths, and pending-restart paths. | Authenticated `GetEffectiveConfig` and `GetHostStatus`; map the code and keys to the configuration registry. | Correct the named setting or perform the documented restart for a pending-restart key. Escalate unknown stable codes to the configuration owner; do not infer a secret value. | Revisions, rejection code/key paths, and timestamps. | Responses intentionally omit raw error text and configuration secrets. |

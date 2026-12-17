# Operability and diagnosability review

Reviewed on 2026-11-15 and reconciled with OPS-00 on 2026-12-11. This review follows what an
operator can observe and query for selected failure scenarios. It does not run an incident
simulation or inspect a deployment’s metrics backend, log pipeline, dashboards, or alert thresholds.

## Scope and operator model

Reviewed the metrics catalog and emission guard, workflow-label cardinality guard, error-message
hygiene audit, Host status/effective configuration/readiness surfaces, migration and batch receipts,
secret rotation behavior, graceful drain, S3 upload obligations, and existing operations runbooks.
The deployment operator is trusted and has access to authenticated Host control and the configured
metrics/logging systems. The product’s single-tenant trust model does not provide tenant isolation
between mutually untrusted principals on one Host.

## Prioritized findings

| ID | Priority estimate | Finding | Prerequisites and scope | Evidence status |
| --- | --- | --- | --- | --- |
| OP-01 | P2, resolved by OPS-00 | Batch recovery and migration receipts were queryable, but the general runbooks lacked an “uncertain migration result” procedure. | Operator loses an apply-migration response or sees a provider failure during a migration. | `docs/operations/runbooks.md` now gives the authenticated receipt lookup, same-command retry, missing-versus-unavailable distinction, and escalation path. The independent operator walkthrough remains pending in OPS-00. |
| OP-02 | P2, procedure resolved by OPS-00 | S3 blob upload obligations exposed a pending gauge, but the runbooks lacked a diagnosis and relay recovery procedure. | S3 object service or PostgreSQL reference registry is unavailable and pending uploads remain. | The S3 runbook now documents the gauge, reference/outbox checks, credential-handle audit, 60-second lease, relay ownership, and safe recovery. Failed PUT, lost PUT response, and PostgreSQL completion recovery all pass against local services; an independent operator walkthrough remains pending. |
| OP-03 | P3, resolved by OPS-00 | Control status and effective configuration are bounded snapshots, not proof of live health for every dependency. | Operator uses a status snapshot as a substitute for dependency-specific probes. | `docs/operations/runbooks.md` now documents freshness/scope limits and directs operators to dependency-owned health and metrics. |

**OPS-00 disposition (2026-12-11).** WP1–WP4 are implemented in the operations guide, including a
ten-scenario incident matrix. Failed S3 PUT, lost PUT response, and failed PostgreSQL completion
cases all pass against local services. The full S3 artifact suite has one unrelated archive-export
fixture failure caused by a missing `pinned_workflow_version`. Documentation validation passes. An
independent operator walkthrough with a staging-like fixture remains pending. See the RFC for the
required evidence.

### OP-01 — Migration receipt diagnosis procedure

**Evidence.** **EmbeddedControlHost::apply_migration_after_audit** first looks up a migration
receipt by command ID, then claims the scoped control receipt and applies the migration through the
execution store. **EmbeddedControlHost::handle_get_migration_receipt** supports lookup by migration
ID or command ID and returns the stored receipt after authorization. The original review found no
migration-specific runbook section; OPS-00 added one under “Uncertain workflow migration result.”

**Condition and impact.** If the migration commit succeeds but the response is lost, the operator
needs the exact command ID to retrieve the receipt and applied revision before retrying. Without a
written procedure, an operator may be unsure whether to retry, re-plan, or apply a new migration
command.

**Remediation (implemented by OPS-00).** The operations guide queries the receipt by the original
execution and command IDs, compares migration identity/revision/digest with current state, retries
only with the same identity after confirmed absence and owner checks, and distinguishes lookup
failure from a missing receipt.

**Acceptance checks.** Source and unit tests cover duplicate receipt and conflicting-fingerprint
behavior, and the guide preserves command identity and revision checks. An unfamiliar operator must
still walk the procedure with a staging-like fixture before this RFC can close.

Sources: [hosting/src/embedded_host/control/migration.rs, apply_migration_after_audit and handle_get_migration_receipt](../../hosting/src/embedded_host/control/migration.rs), [hosting/src/embedded_host/control/queries.rs, dispatch_host_status and dispatch_effective_config](../../hosting/src/embedded_host/control/queries.rs), and [docs/operations/runbooks.md](../operations/runbooks.md).

### OP-02 — S3 upload obligation runbook gap

**Evidence.** **S3BlobStore::record_pending_upload_metric** emits
flektor_s3_upload_obligations_pending, while **S3BlobStore::reconcile_uploads** leases pending work
from PostgreSQL and uploads each object before completing its reference. OPS-00 added a dedicated
S3 upload-obligation section beside the growing-outbox procedure, with relay ownership and bounded
metric labels.

**Condition and impact.** An operator can see that S3 obligations are pending if the metric is
exported, but the repository’s general outbox instructions do not tell them which relay owns that
gauge, which credential/configuration to check, or how to distinguish S3 failure from a PostgreSQL
reference-store failure.

**Remediation (implemented by OPS-00).** The S3 section correlates the pending gauge with the
read-only outbox/reference rows, S3 and PostgreSQL health, and credential-handle audit; it explains
the 60-second lease, application-owned relay, and prohibition on manual row/object deletion.

**Acceptance checks.** The bounded fixture scenarios cover failed PUT, lost PUT response, and failed
PostgreSQL completion followed by relay recovery; all three pass against local services. An
independent operator walkthrough with a staging-like fixture remains pending.

Sources: [infrastructure/objects/s3/src/blob.rs, S3BlobStore::record_pending_upload_metric and reconcile_uploads](../../hosting/src/objects_s3/blob.rs), [engine/ports/src/telemetry/catalog.rs, S3 pending metric descriptor](../../engine/host-api/src/telemetry/catalog.rs), and [docs/operations/runbooks.md, existing Growing outbox section](../operations/runbooks.md).

### OP-03 — Snapshot versus live dependency health

**Evidence.** **EmbeddedControlHost::dispatch_host_status** returns a bounded Host status snapshot
with lifecycle, readiness, configuration fingerprint, worker/membership state, schedules, and
cluster summary. **EmbeddedControlHost::dispatch_effective_config** returns effective settings,
origins, mutability, pending-restart paths, reload counts, rejection code/keys, and capacity
findings while omitting secret values. **HostProbes::ready** projects lifecycle/readiness reasons;
the health probe does not itself enumerate every remote provider’s latency or error response.
Runbooks direct operators to query dependency-specific health and metrics as well.

**Condition and impact.** A status snapshot can say that admission is open or the Host is ready at
the time of the check while a dependency becomes slow immediately afterward. It is a bounded
diagnostic view, not a replacement for PostgreSQL/Redis/Kafka/S3 probes or queue-age metrics.

**Remediation.** Preserve the current bounded/no-secret summary. Where diagnosis requires a missing
provider distinction, expose a stable health reason and low-cardinality metric rather than raw
provider response text. Document snapshot freshness and per-provider health ownership.

**Acceptance checks.** Inject provider unavailable, timeout, and restored states and confirm the
status/readiness reason changes within its documented deadline while logs and control responses do
not include credentials or response bodies.

Sources: [hosting/src/embedded_host/control/queries.rs, dispatch_host_status and dispatch_effective_config](../../hosting/src/embedded_host/control/queries.rs), [hosting/src/embedded_host/control/mod.rs, effective_config_response and host_status_response](../../hosting/src/embedded_host/control/mod.rs), and [transport/src/probes.rs, HostProbes::ready](../../hosting/src/transport_impl/probes.rs).

## Incident scenario matrix

| Scenario | Signal available | Where the operator sees it | What remains missing or limited |
| --- | --- | --- | --- |
| 1. Linux plugin sidecar fails to start or cannot enforce its requested isolation | Startup/provider failure; Host lifecycle/readiness and composed package summary; provider Describe/Health preflight. | Authenticated GetHostStatus/GetInfo and provider/Host logs; plugins feature guide. | The snapshot does not provide a full kernel capability report for each failed sandbox operation. Three cgroups/Landlock tests are ignored in normal CI; correlate with the Linux runner’s kernel/cgroup setup. |
| 2. Queue is stalled or jobs are not consumed | Oldest queue age, wait latency, retries/saturation; execution status and pending-job view. | flektor_vqueue_oldest_age_seconds, GetInfo/ListExecutions/GetPendingExecutionStatus, and Stalled queue runbook. | Metrics identify backlog and queue class but do not prove which downstream worker/provider call is stuck; inspect worker/provider health. |
| 3. Migration result is uncertain after a lost response | Durable receipt by migration ID or command ID, applied revision, command conflict. | Authenticated GetMigrationReceipt, the migration receipt store, and the migration-specific procedure in docs/operations/runbooks.md. | Independent operator walkthrough remains pending. A receipt lookup failure can mean the store is unavailable, not that the migration did not commit. |
| 4. File-backed secret was rotated | Rotation discovers the sibling .next file; the next attempt sees the new value; in-flight attempt keeps its existing value. | FileSecretProvider errors are redacted; the rotation test verifies next-attempt behavior. | No secret value/version is exposed in effective config, by design. The operator lacks a direct safe “which secret generation was used” signal; use attempt timing and secret-manager audit outside Flektor. |
| 5. PostgreSQL is slow or unavailable | Resource health/readiness failure, persistence-not-ready metric, control status deadline/unavailable code, and outbox age. | /readyz, EngineService.Health, GetHostStatus/GetInfo, PostgreSQL provider metrics, Durable provider failure and Readiness runbooks. | Readiness reports resource health, not query-level latency attribution; database-side metrics and connection/statement telemetry must be supplied by deployment. |
| 6. Host loses membership or node claim expires | Membership stale/starting, authority_unreachable or membership_lost reason; fencing rejects and claim-reclaim counters. | GetHostStatus membership summary, readiness probe, flektor_engine_fencing_rejections_total, flektor_node_claim_reclaims_total, Isolated Host and Repeated fencing runbooks. | Per-process stale-claim summary resets on restart and is not a cluster-wide event history; aggregate metrics across Hosts. |
| 7. Worker stream reconnects with no available credit | Worker session/placement status, flektor_worker_stream_credit_stalled, and flow-control credit frame; reconnect manifest is reconciled against durable active leases. | Worker status/GetHostStatus and worker stream diagnostics; the worker-credit runbook and reconnect integration test evidence. | The gauge is grouped by queue class and does not identify a worker or execution. |
| 8. Graceful drain exceeds shutdown deadline | Host lifecycle becomes Draining; drain outcome reports pending/aborted work; forced drain exits nonzero. | GetHostStatus while available, process supervisor exit status, configured worker.shutdownGraceMs. | After process exit, in-memory drain detail is gone; correlate with durable claims, outbox age, and supervisor logs. The runbook specifies checking the replacement before routing traffic. |
| 9. Runtime configuration reload is rejected | Desired/effective revision and fingerprint, reloads_applied/rejected, last rejection code/keys, pending-restart paths. | Authenticated GetEffectiveConfig and config status in GetHostStatus. | The response intentionally omits raw error strings and secret values; a code/key may need to be mapped to the configuration registry or owner docs. |
| 10. Telemetry exporter queue is full or S3 upload relay is stuck | flektor_telemetry_dropped_total{reason="queue_full"}; flektor_s3_upload_obligations_pending. | OTLP recorder snapshot and metrics backend; the S3 runbook's read-only outbox/reference checks and relay procedure. | No deployment alert threshold is prescribed. The S3 gauge is aggregate and has no per-object label; the independent recovery walkthrough remains pending. |

## Metrics, labels, traces, and errors

The production observability checker scans metric emissions against the versioned snapshot,
requires explicit label keys, rejects identifier labels such as execution_id, run_id, request_id,
node_id, tenant, owner_id, and idempotency_key, and requires catalog-compatible names and labels.
Workflow identifiers are the notable higher-cardinality label: **WorkflowLabelGuard::label** admits
at most 256 new values by default, clamps configured capacity to 4,096, then maps further values to
the fixed label other. A concurrency test checks overflow bucketing. One metric helper emits
worker-id with the fixed value worker rather than a dynamic worker identifier. No unguarded
execution/request/node identifier label was found in the inspected production emissions.

The error-message audit reports zero forbidden, review-required, or exception interpolations in its
current inventory and records sentinel tests for plugin and provider diagnostics. The scanner is
lexical: it does not prove every custom formatter, arbitrary tracing event, serialized error field,
or indirect logging helper is safe. This is a documented limitation, not evidence of a current
secret leak. Raw provider response text and credentials are not intended to appear in control errors.

Traces and structured spans were not exhaustively reviewed. The diagnostic surfaces intentionally
prefer stable codes and bounded context. A future tracing audit should check new attributes against
the same no-secret/no-request-identifier policy and keep labels low-cardinality.

## Correct behavior verified in source

- GetHostStatus and GetEffectiveConfig require the authenticated control path, use bounded
  diagnostics, and omit raw configuration values/secrets. The host test
  effective_config_never_contains_the_token_egress_origins_or_credentials protects sensitive
  fields.
- Readiness and liveness are separate: liveness reports whether the process should remain alive;
  readiness reflects lifecycle, admission, and resource health and returns fixed reason codes.
- Migration and batch-recovery receipts support querying an uncertain command by stable command
  identity. Batch recovery documentation explicitly says to check status before retrying.
- Secret rotation is intended to apply to the next attempt, not to an in-flight attempt; a focused
  file provider test checks the behavior.
- Worker drain uses a deadline; SIGTERM/SIGINT routes through Host drain. Operations guidance
  describes replacing and validating a ready Host before draining the old one.
- The telemetry catalog uses closed metric names/labels and the exporter queue-full path increments
  a bounded dropped counter.

## Existing operations coverage

The runbooks already cover read-only diagnostics, Host admission and replacement, stalled queues,
PostgreSQL CDC lag, capacity starting values, lost lease/claim, growing outbox, durable provider
failure, readiness, isolated Host/lost membership, fencing and claim recovery, multi-Host boundaries,
and durable dependency failover. Separate guides cover batch recovery, telemetry export, worker
rollout, data handling, and archive retention. OPS-00 adds the migration and S3 procedures plus a
ten-scenario diagnosis matrix; only independent operator validation remains open.

## Existing RFC overlap

**RFC SEC-04** is the existing embedded-control authorization inventory and should own any future
authentication gap found in a control method. **RFC SEC-00** covers the security verification
harness. **RFC PERF-05** concerns stream flow-control and outbox performance; OP-02 is an operator
procedure question, not a performance change. **RFC DEV-03** covers validation tiers/reporting.
No new security finding is asserted by this operability review.

## Open owner decisions and follow-ups

- Which metrics backend alert thresholds should operators set for queue age, S3 pending uploads,
  telemetry queue-full drops, and forced drain outcomes?
- The status snapshot freshness limits, worker credit-stall signal, and approved tracing attributes
  are documented in OPS-00/OPS-01; no additional API or metric is implied by this review.

## Evidence and limitations

Symbols read include **EmbeddedControlHost::dispatch_host_status**,
**EmbeddedControlHost::dispatch_effective_config**,
**EmbeddedControlHost::handle_get_migration_receipt**, **S3BlobStore::record_pending_upload_metric**,
**S3BlobStore::reconcile_uploads**, **HostProbes::ready**, and **WorkflowLabelGuard::label**. Reviewed
docs include docs/operations/runbooks.md, docs/operations/batch-recovery.md,
docs/operations/telemetry-export.md, docs/operations/worker-rollout.md, and
docs/security/error-message-audit.md. No live incident, deployment exporter, alert manager,
PostgreSQL/Redis/Kafka/S3 health endpoint, or production log pipeline was exercised. The absence of
a runbook heading is scoped to the current reviewed docs/operations tree. Error scanner findings
are based on the recorded inventory; the scanner was not re-run as part of this analysis.

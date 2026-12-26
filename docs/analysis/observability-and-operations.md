# Observability and incident diagnosis (15)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

An operator can distinguish several failure stages, but the reference outbox alarm does not monitor the same signal that pauses admission. Check metric availability for the deployed adapter before relying on the dashboard.

## Scope and method

Traced producers, alerts and runbooks using rg, Get-Content and git grep for observe_durable_outboxes and durable_backlog_stats. No live scrape, collector or alert exercise. Diagnostic judgments assume enabled telemetry and access to authorized status queries.

## What works well

| Incident | Observable evidence | Can the operator diagnose it? |
|---|---|---|
| An execution queue stops draining | `engine/runtime/src/engine/lifecycle/start/housekeeping.rs:23`–42 sets oldest queue age from nonempty states. `docs/operations/alerts.yml:4`–11 warns above 30 s for five minutes. | Can identify sustained age with an observation port. Check worker capacity and retry rate before assigning a cause. |
| Batch recovery cannot reauthorize | `hosting/src/embedded_host/batch_recovery_dispatch.rs:81`–97 separates configuration and authority errors. PermissionDenied continues silently there. | Generic warnings narrow the stage. For an individual batch inspect scoped receipts and audit rows (`docs/operations/batch-recovery.md:84`–89). No per-batch metric label should be added. |
| PostgreSQL cleanup repeatedly fails | `hosting/src/storage_postgres_implementation/processed_rows.rs:236`–242 increments failures. `docs/reference/metrics.md:127` names the counter. | Detect repeated failures with a rate query. Liveness alone cannot identify the affected table. See [DATA-A01](persistence-and-data-lifecycle.md). |
| A delivery sink stalls | housekeeping.rs 94–129 uses a timeout and records success, retry or dead letter before settlement. | Can distinguish sink outcomes. Confirm storage settlement separately before treating a sink success as a drained row. |

`engine/runtime/src/engine/events.rs:131`–139 carries trace and child span identity. `docs/operations/telemetry-export.md:23`–27 describes bounded queues, counted drops and reconstructed timestamps. Correlate traces with durable receipts when export is degraded.

## Findings

### OPS-A01 The reference event alarm can miss an admission backlog

P1 · Confirmed signal mismatch · S · Additive monitoring only.

`docs/operations/alerts.yml:52`–59 checks runtime event count for ten minutes. `engine/host-api/src/telemetry/metrics.rs:1992`–1996 and 2016–2030 increment and decrement that signal for runtime event delivery. Separately, housekeeping.rs 42–74 observes durable outboxes, falls back to delayed jobs and uses oldest age for admission. A blocked flow-control release with no pending telemetry events cannot satisfy the reference event expression. The [runbook](../operations/runbooks.md) lines 235–250 correctly distinguishes both.

The PostgreSQL query filters by installed modules (`hosting/src/storage_postgres_implementation/job_outbox.rs:681`–704). The observation trait defaults to an empty set (`engine/host-api/src/ports/queue_observation.rs:176`–181). The concrete override found calls that query through Kafka (`infrastructure/queue/kafka/src/adapter.rs:1135`–1140). The readiness regression test uses an injected observer (`engine/host-api/src/host/readiness.rs:730`–746). Do not assume the PostgreSQL-only profile exports all series.

Keep the event alarm. Add a separate age rule aligned with configured warning and pause thresholds and a deployment check for absent observation. Test with runtime events at zero, a growing release backlog, recovery and a missing observer. Compare alerts with Host status.

## Already decided or rejected

The runbook already calls its rule a starting point. The legacy execution label is retained for compatibility. Avoid reintroducing that table or exposing execution IDs as metric dimensions.

## Open questions

Which supported deployments install a queue observer and can supply an OTLP capture for these four drills?

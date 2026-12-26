# RFC IMP-07 · Alert on the backlog used for admission decisions

**Proposed · P1 · S · Runtime telemetry and operations**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [OPS-A01](../analysis/observability-and-operations.md)

## Problem and evidence

The [event alarm](../operations/alerts.yml) watches pending runtime events. [Admission](../../engine/runtime/src/engine/lifecycle/start/housekeeping.rs) considers the oldest observed durable backlog and a delayed-job fallback. The [observation port](../../engine/host-api/src/ports/queue_observation.rs) can return an empty set. A missing series must remain distinguishable from a healthy zero.

## Starting point

**First task** — Inventory observed series, labels and observation support on the PostgreSQL-only profile and an injected observer. Use the Kafka adapter only as an optional comparison.

**Dependencies** — None.

## Proposal

1. Trace installed modules from the [backlog query](../../hosting/src/storage_postgres_implementation/job_outbox.rs) through observation, readiness and export. Record absent, disabled and empty separately. If a supported profile lacks an observer, document that gap and scope a separate adapter decision.
2. Keep the runtime delivery alarm. Add reference rules for supported durable age signals using the deployment warning and pause settings. Cover the delayed-job fallback and distinguish unavailable monitoring from an incident.
3. Update the [runbook](../operations/runbooks.md) with the exact signal to check, Host status and recovery confirmation. Avoid IDs or tenant data in labels.

## Acceptance and evidence

Hold a release obligation while runtime events remain at zero. Cross the default 300 s and 1,800 s thresholds, then drain below warning. Compare observations, readiness and alert transitions, allowing for rule evaluation intervals. Repeat with custom thresholds, a missing observer and a healthy empty queue. Preserve evidence for each profile.

## Compatibility and rollback

Additive monitoring only. Do not alter admission defaults. Disable the new rules independently if a deployment lacks their input series. Keep the existing event alarm.

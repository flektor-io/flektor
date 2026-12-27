# RFC REF-04 · Share backlog selection while preserving admission policy

**Proposed · P2 · M · Contracts, Runtime and observability**

[Refactoring roadmap](README.md#refactoring-roadmap) · Source review `f61b5da`

## Problem and current behavior

[Host readiness](../../engine/host-api/src/host/readiness.rs) and
[Runtime housekeeping](../../engine/runtime/src/engine/lifecycle/start/housekeeping.rs)
both select the oldest pending durable outbox with a known age, then fall back to a delayed
job when no usable durable age exists. Both convert seconds to milliseconds with saturation.

The surrounding behavior differs. Readiness converts an outbox lookup error to an absent
sample before fallback. Runtime propagates the retrieval error. The
[admission gate](../../engine/runtime/src/policy/admission_gate.rs) remembers a previous pause.
At default thresholds a 600-second sample can mean warning on first observation or continued
pause after a 1,800-second backlog. A common function returning one health status could
silently change these rules.

## Decision and boundaries

[IMP-07](RFC-IMP-07-backlog-alerts.md) owns observer availability, alarms and runbooks.
Consume its profile matrix for integration checks. Keep this change limited to interpreting
already collected data. Do not add observers, extra polling, alerts, new public enum variants
or a second source of thresholds. Keep event-delivery and durable outbox signals distinct.

## Implementation sequence

1. **First task** — Drive both existing paths with one controlled
   [queue observation](../../engine/host-api/src/ports/queue_observation.rs) fixture.
   Capture selected kind, age, readiness reason, admission state and emitted gauges.
   Test absent observer, empty results, unsupported age and provider failure separately.
2. Extract only the pure selection over borrowed observations. Return the existing kind and
   optional age with an explicit unit. Preserve pending-count filtering, tie order, the first
   eligible delayed state and saturating conversion. An unknown age must not become evidence
   that an item is fresh. Preserve any existing export convention separately.
3. Locate the selector on an existing neutral owner reachable by both callers. Check cross-crate
   visibility and the SDK facade before adding a method. If a shared selector would expand
   a published API, prefer shared fixture cases until a boundary change is reviewed.
4. Keep error handling, metrics emission, readiness reasons and stateful resume decisions
   in their callers. Document any disagreement found and obtain a separate policy decision
   before changing behavior.

## Acceptance and evidence

Test a pending release older than a delayed job and the inverse. A usable durable sample
wins in both cases. Include tied ages, zero pending with an old age, missing age, empty data,
failed observation and an age large enough to saturate milliseconds. Replay ages 299, 300,
1,800, 600 and 299 seconds through the gate. Verify pause persists at 600 and clears at 299.
Repeat with custom thresholds and compare against durable_backlog_readiness_warns_pauses_and_recovers.

Preserve current sampling frequency, metric names, label cardinality, threshold inclusivity
and failure handling. Record which integration cases used an injected observer and which
used an installed provider. Report a missing series as unavailable evidence.

## Compatibility and rollback

No new persistence, transport or metrics contract. Revert the selector at both call sites
together if the result differs. Keep the common fixtures and the independent IMP-07 alerts.

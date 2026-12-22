# RFC PERF-26 · Avoid redundant runtime event ownership and enrichment

**Proposed · Runtime telemetry · Both modes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[emit_event_with_definition](../../engine/runtime/src/engine/events.rs) enriches and
redacts attributes from a known view or may load the store when the view is absent.
It clones the event into a pending delivery when the store supports delivery. The
original remains available for a direct sink if enqueue fails. Summary construction
is gated by configuration and event kind. [The volatile store](../../engine/runtime/src/local/volatile/execution/event_ingress.rs)
has its own delivery path.

With 200 enqueued events containing 4 KiB of owned attributes, one extra deep copy per
event represents roughly 800 KiB of operands. Determine the actual event mix and bytes.
Absence of a direct sink does not imply absence of an outbox obligation.

## Proposed work

1. Count known-view hits, extra loads, payload bytes, delivery support and fallback
   attempts without logging attributes. Reuse a caller view only when its revision and
   redaction policy match the required event.
2. Move the event into delivery when no fallback sink can consume it. Keep the failure
   metric and delivery ID. Preserve the original copy where a sink requires ownership.
3. Only if profiling justifies it, consider a private recoverable enqueue path. Distinguish
   definite rejection from unknown delivery outcome. Avoid changing public ports or
   adding shared allocation per event without end-to-end evidence. Never bypass redaction,
   contractual events or audit. Keep timeout and backpressure behavior unchanged.

## Acceptance and rollback

Extend the existing redaction and outbox-fallback tests for sink present/absent, store
support on/off, enqueue rejection, missing view, terminal summary and timeout. Compare
ordered event IDs, attributes, attempts and metrics exactly. Measure allocations, store
reads, CPU and queue depth. Require zero fallback-only copies in the no-sink branch.
Revert ownership changes if delivery classification, retries or visibility differ.

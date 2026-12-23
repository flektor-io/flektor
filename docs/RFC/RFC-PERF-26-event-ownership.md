# RFC PERF-26 · Avoid redundant runtime event ownership and enrichment

**Implemented · Runtime telemetry · Both modes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

## Implementation record

An event had up to three copies of its attributes: two for redaction, even when nothing was
redacted, and one for a sink that might not exist. The PostgreSQL store has no event delivery, so
without a sink the runtime built each complete event and then dropped it.

- Redaction returns the original attributes when no rule matches them, and moves the redacted ones.
- The event moves into the delivery. It is copied only when a sink could still need it after the
  store rejects it.
- An event that neither the store nor a sink can receive is counted as one delivery failure, as
  before, but is not built. The execution is not loaded for it either.

| Field | Record |
| --- | --- |
| Decision | Adopted. It removes copies, but no change in time was measured |
| Correctness | One test compares the events for stores that queue, reject, or do not support deliveries, with and without a sink. Another test checks that an event without a receiver counts as one failure. Both also passed on the previous code |
| Deployment | No change to events, their ids, metrics, stored formats, or public API |

Same Mac, 10 KiB responses, no sink, order reversed every other round. The baseline is commit
`1d70b8da4`:

| Metric | In memory, 40 nodes | In memory, 160 nodes | PostgreSQL 17, 40 nodes | PostgreSQL 17, 160 nodes |
| --- | ---: | ---: | ---: | ---: |
| Rounds | 4 | 4 | 4 | 2 |
| p50 | 73.4 → 73.7 ms | 320.0 → 320.7 ms | 377 → 378 ms | 2,746 → 2,718 ms |
| Process CPU | 77.6 → 78.0 ms | 358 → 357 ms | 126 → 127 ms | 882 → 880 ms |
| Allocated | −0.2 % | −0.1 % | −0.2 % | −0.7 % |
| Allocated blocks | −0.6 % | −0.4 % | not recorded | not recorded |

All time differences are within the variation between rounds. The events of this workload are small,
and the saving grows with the size of the attributes. A recoverable enqueue path was not built,
because the profile does not justify it.

Not covered: a workload with large attributes, and a store with deliveries together with a sink,
which still needs one copy.

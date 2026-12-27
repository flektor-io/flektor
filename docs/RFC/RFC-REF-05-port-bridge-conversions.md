# RFC REF-05 · Test PortBridge equivalence before sharing conversions

**Proposed · P2 · M · Host transport**

[Refactoring roadmap](README.md#refactoring-roadmap) · Source review `f61b5da`

## Problem and current behavior

[CQ-3](RFC-CQ-3-duplication-and-dead-code.md) deliberately retained repetition between
PortBridge implementations. The risk is that the same blob is accepted differently after
a change to one client. Matching lines alone cannot tell us which checks have the same meaning.

Start with the two download loops in [Connect](../../hosting/src/transport_impl/engine_service/port_bridge/connect.rs)
and [JSON](../../hosting/src/transport_impl/engine_service/port_bridge/json.rs). Connect verifies
response transfer ID, sequence, offset and remaining capacity. JSON requests a sequence
and receives binary payload and digest. Both check final length and content hash. A malformed
chunk can therefore fail at different stages. Moving a check earlier can change the number
of remote calls, the reported error and the work done before cancellation.

## Decision and boundaries

Evaluate only invariants over already decoded data. The existing
[conversion module](../../hosting/src/transport_impl/engine_service/port_bridge/conversion.rs)
already shares transfer IDs and uploaded reference validation. Use those as controls.
Keep protocol decoding, timeout budgets, I/O and error mapping with the current client.
[ARCH-04](RFC-ARCH-04-internal-boundaries.md) governs ownership.
[IMP-04](RFC-IMP-04-worker-rollout.md) owns rollout evidence and
[SDK-15](RFC-SDK-15-remote-clients-workers.md) owns remote SDK behavior. Neither requires a new codec.

## Implementation sequence

1. **First task** — Record request fields, available reply fields, checks in order, error
   classification and completion calls for each client against its existing fixtures.
   Distinguish a missing wire field from a field with a default value.
2. Replay equivalent payloads through both client paths. Compare each to its own baseline.
   Capture a Connect-only offset mismatch separately. Never invent an offset for JSON.
3. Try one private predicate for final integrity over borrowed bytes and the expected
   reference. Preserve length-first short circuiting and one digest calculation at most.
   Keep the existing Protocol and Store errors at the two call sites.
4. Retain the extraction only if a future invariant change has a single owner and the
   callers remain simpler. If it merely renames a comparison, keep the tests and record
   why CQ-3 still applies. File newly observed behavior differences separately.

## Acceptance and evidence

Run the Host PortBridge tests for both transports. Include empty and multi-chunk objects,
wrong final size, valid chunk hashes with a wrong final hash, rejected session and timeout.
Assert unchanged call order, no completion after integrity failure, stable codes and redacted
diagnostics. Compare bytes copied and digest calls for a large transfer before adoption.

## Compatibility and rollback

No wire, public SDK, storage or negotiation changes. Revert the predicate independently
of the fixtures. A change to accepted messages requires [contract review](../features/24-versioning-compatibility-and-contracts.md).

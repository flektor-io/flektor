# RFC REF-05 · Test PortBridge equivalence before sharing conversions

**Implemented · P2 · M · Host transport**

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

## Implementation record

**Outcome:** the equivalence tests stay and the predicate is not adopted. The
[CQ-3](RFC-CQ-3-duplication-and-dead-code.md) exception still applies.

### Download baseline

Both clients run `BeginBlobTransfer`, then `DownloadBlobChunk` until they hold the object, then
`CompleteBlobTransfer`.

| Step | Connect | JSON |
| --- | --- | --- |
| Before any call | Configuration, transfer limit, resume prefix length | Configuration, transfer limit |
| Begin request | Protobuf call context and transfer fields, `after_sequence` set by the caller | The same fields, `afterSequence` always 0 |
| Session checks | `accepted`, then `received_bytes` and `next_sequence` against the resume point | `accepted` and `transferId`, then `receivedBytes` must be 0 |
| Chunk request | Transfer ID, sequence, `max_bytes`; call context as headers and deadline | Transfer ID, sequence, `maxBytes`; deadline as the request timeout |
| Chunk reply | Transfer ID, sequence, offset, payload, digest | Binary payload and digest header; the other three fields do not exist |
| Chunk checks, in order | Transfer ID, sequence, offset, non-empty, remaining capacity, digest | Size at most the configured chunk, non-empty, digest |
| Final check | Length, then digest | Length, then digest |
| Completion reply | `accepted` and transfer ID are checked | `accepted` is checked |
| Deadline | Request timeout from the context deadline | The same |
| Failure through `PortBridgeTransport` | `StoreFailed`, message redacted | `StoreFailed`; remote session and completion messages are dropped |

### Predicate trial

A private `matches_reference(&[u8], &BlobRef)` in the conversion module replaced the final check at
both call sites, and the PortBridge tests passed with it. It was reverted: it names one comparison
of a length and a digest without removing any decision from the callers. The digest itself already
has one owner, `BlobRef::content_hash`, so a change to it does not need the predicate. Error types,
messages and completion calls differ and stay with each client. The predicate borrowed the bytes
and computed one digest, the same as the inline check, so no copy or digest measurement could tell
them apart.

### Differences found and resolved

The first version of these tests found four places where the JSON client was weaker than Connect.
The table above shows the behavior after they were fixed:

1. It returned the object when the remote rejected the download completion.
2. It applied no timeout from the context deadline, so a stalled remote could hold a transfer
   indefinitely. The fix also covers `Invoke`, uploads and `OpenStream`. Stream polls and commands
   stay unbounded by the opening deadline.
3. It placed remote session and completion messages in the store error reason, which reached the
   error envelope.
4. It did not check that a new download session started at byte 0.

The wire format does not change. A remote that relied on any of these now gets an error.

### Evidence

`equivalence_tests.rs` beside the clients replays each case over a local HTTP listener. It covers
empty and multi-chunk objects, short and oversized objects, a wrong final digest, a wrong chunk
digest, a rejected session, a rejected completion, an unrequested resume point, a deadline, and the
Connect-only transfer ID, sequence and offset mismatches. Removing the digest comparison from the
trial predicate made the wrong-final-digest case fail.

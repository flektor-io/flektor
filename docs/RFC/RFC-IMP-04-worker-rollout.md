# RFC IMP-04 · Align worker rollout with the deployed compatibility bundle

**Implemented · P1 · S · Host transport and documentation**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [API-A01](../analysis/api-contracts-and-evolution.md)

## Problem and evidence

The [upgrade](../operations/engine-upgrades.md) and [worker rollout](../operations/worker-rollout.md) guides claim an empty compatible list. The [contract](../../contracts/1.0.0/contract.json) retains a draft digest. The [Host](../../hosting/src/transport_impl/engine_service.rs) supplies the list only for its built-in digest. Product and error catalog checks still apply.

## Starting point

**First task** — Compare the deployed bundle with the compiled list and the negotiation fixture. Identify whether the Host advertises a custom digest.

**Dependencies** — None.

## Proposal

1. Remove fixed counts from both guides. Point to [feature 24](../features/24-versioning-compatibility-and-contracts.md) for the draft exception. Explain how to identify eligible peers before draining a cohort.
2. Document rollback of new-start placement separately from active build pins, workflow migration and persisted-state compatibility. Require an operator to know which reader can reopen a new write.
3. Hand a synthetic 0.1.0 database and build manifest to [DEPLOY-05](RFC-DEPLOY-05-recovery-upgrades.md) when the first release exists. Include a timer, pending delivery, pinned execution and terminal result. Keep real two-version testing pending until a successor exists.

## Acceptance and evidence

Exercise own, listed and unrelated digests with valid product and catalog versions. Repeat on a custom Host where only exact equality applies. Confirm CONTRACT_DIGEST_MISMATCH for unrelated peers and separate failures for mismatched product or catalog. Check both guides against an empty and a nonempty list. Close the documentation change independently of the future upgrade rehearsal.

## Compatibility and rollback

No negotiation, digest or storage changes. Revert prose if assumptions change and regenerate examples from the reviewed bundle. Do not add draft digests to extend an unsupported rollout.

## Implementation record

Recorded on 2026-12-26. Negotiation, digests, and storage did not change.

### Deployed bundle

The built-in digest is `sha256:df5c9d970c66e25a73766edf38bca89ac590ee1d71aec16cf245395240088262`.
The compiled list and `contract.json` hold one draft digest, `sha256:4920ce31…0d0b`. The negotiation
tests in the compatibility matrix use their own pre-release and divergent digests, which are not in
the list. The loopback engine-host, the local CLI Host, and the SDK Host advertise the built-in
digest. No shipped composition advertises a custom one.

### Findings beyond the proposal

- The worker activation stream applies exact equality. A listed digest completes `Negotiate` and is
  rejected when a durable activation worker opens the stream. Both guides state this. A change to the
  stream check would be a separate decision.
- `flektorctl worker list` reports a digest only for deployment builds, and `flektorctl host status`
  reports none. The upgrade guide told the operator to read both there.

### Checks

`hosting/src/transport_impl/engine_service/tests.rs` covers own, listed, and unrelated digests on the
built-in Host, exact equality on a custom Host, the product and error catalog reasons for accepted
digests, and the stream rejection of a listed digest. With the list removed from the handshake, the
two tests that need it failed. Both guides were read against an empty list and the current nonempty
list.

### Pending

No released 0.1.0 build exists, so there is no synthetic 0.1.0 database or build manifest to hand to
[DEPLOY-05](RFC-DEPLOY-05-recovery-upgrades.md). When the release exists, the handoff needs a timer,
a pending delivery, a pinned execution, and a terminal result. A test between two real versions stays
pending until a successor exists.

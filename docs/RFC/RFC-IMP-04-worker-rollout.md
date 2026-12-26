# RFC IMP-04 · Align worker rollout with the deployed compatibility bundle

**Proposed · P1 · S · Host transport and documentation**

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

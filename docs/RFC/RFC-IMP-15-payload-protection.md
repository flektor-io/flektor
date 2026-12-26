# RFC IMP-15 · Decide whether customer-managed payload protection fits the Host trust model

**Proposed · P2 · L · Contracts, storage and SDKs**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [SEC-A01](../analysis/security-and-data-protection.md)

## Problem and evidence

The [redaction policy](../../engine/runtime/src/policy/redaction.rs) masks selected fields. The [journal encoder](../../hosting/src/storage_postgres_implementation/journal.rs) compares structured views. Whole-view envelopes would prevent ordinary patch comparison. Encrypting the journal alone would omit other stored copies.

## Starting point

**First task** — Ask the owner to identify the reader who must be excluded, required searchable fields, recovery horizon and key custody. Stop this design if the Host operator must also be excluded from plaintext during evaluation.

**Dependencies** — Owner decision on the trust boundary and [feature 24](../features/24-versioning-compatibility-and-contracts.md) before any contract work.

## Proposal

1. Compare deployment-managed storage protection with an optional field-level envelope backed by an established key-management service. Retain the existing default unless a customer requirement justifies the additional operating cost.
2. Inventory current views, patches, results, worker messages, search projections, logs, backups and archives. Keep only approved metadata searchable. Specify how inaccessible fields affect filtering and how failures are surfaced without disclosing values.
3. If the owner selects a prototype, use synthetic fixtures only. Preserve logical canonicalization, idempotency and deterministic replay inside the trusted boundary. Specify versioned envelopes, key references, rotation, restore and Rust/TypeScript interoperability before any public schema proposal.

## Acceptance and evidence

Deliver a decision table for storage-reader protection, trusted Host access, indexing, outage behavior and recovery cost. For a prototype, check cross-SDK fixtures, rotation with an old backup, unavailable keys before effects, replay equivalence, masked diagnostics and patch fallback rate. Reject adoption if required readers cannot restore or if protected fields enter unauthorized projections.

## Compatibility and rollback

Decision only. No key provisioning, new cryptographic construction or stored-format change. A later implementation requires reader-first rollout and proof old data remains readable. Disabling new writes cannot retire keys while retained copies depend on them.

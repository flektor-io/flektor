# RFC IMP-15 · Decide whether customer-managed payload protection fits the Host trust model

**Decision accepted · P2 · L · Contracts, storage and SDKs · No product change**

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

## Decision

Decided by the owner on 2026-12-27: there is no reader who administers the database or storage and
must be excluded from payloads. That reader is trusted. Flektor keeps deployment-managed storage
protection and does not add a customer-managed field envelope.

The proposal asks for a comparison of these two options:

| Concern | Deployment-managed storage protection (kept) | Optional field-level envelope (rejected) |
| --- | --- | --- |
| Storage readers | Database, backup and object-store administrators can read stored payloads. Access controls and at-rest encryption belong to the deployment. | Protected fields would be unreadable without the customer key, in every stored copy that carries the envelope. |
| Trusted Host access | The Host reads plaintext to evaluate and replay. | The Host would still read plaintext to evaluate and replay. |
| Indexing | No new restriction. | Filters over protected fields would be rejected; only approved metadata would stay searchable. |
| Outage behavior | No key service dependency in the Flektor payload path. | An unavailable key would have to fail before any side effect, and would block evaluation and replay of affected executions. |
| Recovery cost | The deployment's database, backup and storage-key procedures. | Also key custody, rotation, retention of old key versions through backup expiry, rewrapping and unavailable-key rehearsals. |

No requirement justifies the added operating and compatibility cost, so no prototype, key
provisioning, contract or stored-format change follows. This closes the open question of
[SEC-A01](../analysis/security-and-data-protection.md) for this roadmap.

[Redaction](../operations/data-handling.md#redaction) is not encryption at rest, and its limits do
not change. Reopen this decision if a concrete requirement names a reader who must be excluded. If
that reader is the Host operator, this design is not enough, because evaluation happens inside the
Host.

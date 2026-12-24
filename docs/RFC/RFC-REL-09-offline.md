# RFC REL-09 · Prepare project bundles for disconnected networks

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

A corporate VPN can block GitHub even when npm works. An isolated installation can lack both. The [component commands](../../apps/cli/src/commands/components.rs) export locked artifacts and trust ledgers. The [SDK](../../sdk/typescript/README.md) separately requires its native payload. A plugin bundle alone cannot install an application.

## Starting point

- **First task** — Move one project across a network boundary.
- **Required inputs** — [REL-04](RFC-REL-04-public-distribution.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. On a connected machine prepare the reviewed project for the exact deployment target. For example, run `flektorctl components prepare --project-file flektor.json --target x86_64-unknown-linux-gnu --bundle ./bundle`. Review grants explicitly. With an existing lock, the requested target set must match. An intentional update requires a separate online operation.
2. Transfer the project, matching lock, bundle with verified indexes and ledgers, CLI, application lockfile, SDK, correct native runtime and all transitive dependencies. Prepare a Bun dependency store and lock first. Test a separate npm store and lock for Node.js. Never assume their caches are interchangeable. Use an existing local package cache, removable media or an approved internal store. Verify a clean offline install under the same package manager and target before shipment.
3. Verify signed inventory and digests at the destination. Retain the project lock beside its manifest. Use the transported cache as input to locked offline preparation into a distinct destination. Obtain destination-specific consent through the supported grants flow. Never ship personal consent, credentials or automatic blanket authorization.
4. Start with explicit project and component cache paths and `offline: true`. Ensure the Host sees the correct consent store. Separate permission to contact business services from permission to download software. Record the last connected verification date and a local deadline for refreshing revocation information.
5. Document both a small personal archive and an enterprise transfer checklist. Support existing free tools and file transfer without requiring a commercial mirror, npm private packages or Docker Desktop.

## Acceptance and evidence

Move an HTTP project to a clean machine with public DNS and egress blocked. Measure bytes transferred and count attempted external downloads. Expect zero. Test missing transitive packages, wrong libc, absent consent, tampered bytes, known revocation and legitimate offline reuse past index expiry. Reject an offline update request.

## Failure and recovery

Keep previous verified bundles and locks as matching sets. Restore only a still-approved set without discarding known revocations. If revocation freshness exceeds organizational policy, require a new authenticated transfer. Offline clients cannot discover newly issued revocations by themselves.

## Implementation record (December 2026)

The commands exist, and [Plugins](../features/17-plugins.md) describes them. This review collected the
evidence for each criterion.

| Criterion | Evidence |
| --- | --- |
| Offline update refused | The CLI rejects `--update` with `--offline` |
| Reuse after the index expires | `offline_index_reuse_keeps_the_accepted_sequence_after_metadata_expires` |
| Known revocation | `known_revocations_from_another_cache_ledger_block_offline_index_reuse` |
| Absent consent | `lock_requires_consent_from_the_trusted_local_store` |
| Consent is not transferred | `prepare_records_only_the_explicit_destination_local_grants_hash` |
| Changed bytes | `cache_rejects_corrupt_content_before_returning_it` |
| Consumers without a network | [OSS-04](RFC-OSS-04-bun-node.md) for TypeScript and [OSS-19](RFC-OSS-19-cargo.md) for Rust |

### Not covered

The complete scenario needs a signed index with real archives. Nothing is published, and the official index
needs the production key. No transfer size and no download count exist for a project with a provider. The Bun
and npm stores were not moved between computers.

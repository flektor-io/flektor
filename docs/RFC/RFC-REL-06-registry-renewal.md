# RFC REL-06 · Renew the registry without rebuilding plugins

**Proposed · P0 · [Release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [publisher](../../scripts/internal/publish_plugin_packages.py) sets index expiry to generation time plus 30 days. [Verification](../../hosting/src/plugin_manager/verification.rs) distinguishes a new online acceptance from a cached offline reuse. New users can lose access while every package remains unchanged. Use the independent public metadata channel and isolated signer.

## Starting point

- **First task** — Advance a test generation across expiry.
- **Required inputs** — [REL-04](RFC-REL-04-public-distribution.md), [REL-05](RFC-REL-05-signing.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Schedule a local reminder every 14 days and warn again at seven and two days remaining. Show expiry in operator status. This means about 26 small renewals per year, with no hosted scheduler, automatic access to keys or new product tag.
2. Read the published pair through the [fetcher](../../scripts/internal/fetch_plugin_registry.py). Validate signature, official identity, key status and sequence against the protected local floor and last digest. A network failure, denied access, partial pair or missing history cannot authorize sequence one. Require independent confirmation of a never-published registry for initial bootstrap.
3. Under a single-writer lock, copy verified entries, immutable URLs, digests, next roots and revocations. Advance the sequence, refresh timestamps and sign exact bytes. Recheck the predecessor immediately before promotion. Reject unexpected changes or concurrent publication.
4. Stage the pair together in a draft generation release, verify it, then publish and check anonymous reads. Resolve one generation for both files where possible. Retry a racing latest pointer as a complete pair with a bounded limit. Never accept a mixed pair.
5. Persist the new floor and receipt. Existing offline locks retain their verified acceptance time and known revocations. For connected locks pinned to an older digest, document deliberate re-resolution and review of the new lock before expiry. Never silently rewrite a project during startup.

## Acceptance and evidence

Use a controllable clock at days 0, 14, 29 and 31. Verify fresh installs after renewal, rejection of expired fresh metadata, valid previously prepared offline reuse, revoked keys, conflicting same-sequence bytes and rollback. Require zero compiler invocations and identical package digests.

## Failure and recovery

On missed expiry freeze new promotion, recover authenticated history using the [operator procedure](../security/plugin-registry-operations.md) and issue a higher authorized generation. Never reset the ledger or disable expiry. Keep diagnostics available without exposing key material.

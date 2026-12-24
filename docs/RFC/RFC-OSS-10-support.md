# RFC OSS-10 · Separate release status from contract versions

**Implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [versioning policy](../reference/versioning-policy.md) distinguishes the product from the contract bundle. The [production guide](../guides/production.md) describes 1.0 while the [changelog](../../CHANGELOG.md) describes an untagged 0.1.0 candidate. Users need to know which claims apply today.

## Starting point

- **First task** — List conflicting version and availability claims.
- **Required inputs** — [OSS-17](RFC-OSS-17-scope.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Publish a short consumer roadmap linked to [RELEASE-01](RFC-RELEASE-01-version-availability.md). Give each product a version, channel, verified installation route, target support, maturity, evidence date and known limitations. Link released rows to immutable evidence.
2. Keep contract version 1.0.0 independent of product 0.1.0, individual connector versions and runtime ABI. Use explicit candidate and development labels. Separate Bun and Node.js results and distinguish Rust source access from crates.io availability.
3. Explain current compatibility and deprecation rules, supported security versions and migration expectations. Cover offline metadata renewal, plugin compatibility and durable state upgrades. State that scopes are selectors within a trusted Host and do not establish tenant isolation.
4. Describe near-term outcomes without invented dates or throughput promises. Derive public status from the approved inventory and generated evidence. Keep long internal RFCs behind links for interested contributors.

## Acceptance and evidence

Compare README, documentation, changelog, SDK package metadata and public release evidence for an untagged candidate, a partial release and a stable release. A missing artifact must never be marked available. Verify that a reader can identify supported versions without reading the RFC backlog.

## Failure and recovery

Revert unsupported claims to pending and retain historical evidence. Correct the current support page without retroactively changing published release bytes or compatibility commitments.

## Implementation record

Recorded on 2026-12-23.

### Conflicting claims

- 23 guides and package READMEs said "Flektor 1.0" or "the 1.0 release". They now say 0.1.0, or do not
  name a version. Contract version 1.0.0 did not change, because it is independent of the product.
- `RELEASE.md` sent readers to a registry guide that says it must not be used for 0.1.0. The link was
  removed.

### Requirements

| Requirement | Where |
| --- | --- |
| Version, channel, target, and state of each product | [Release availability](../reference/release-availability.md), generated from inventories and receipts |
| Product, contract, connector, and ABI versions are separate | [Versioning policy](../reference/versioning-policy.md) |
| Compatibility, deprecation, and upgrades | Versioning policy and [engine upgrades](../operations/engine-upgrades.md) |
| Supported security versions | [Security policy](../../SECURITY.md) |
| Bun and Node.js are separate results | README runtime table |
| Scopes are not tenant isolation | Security policy, "Scope" |

A missing artifact cannot appear as available: `published` needs a receipt. The tests of
[RELEASE-01](RFC-RELEASE-01-version-availability.md) cover an untagged candidate, a partial release, and
contradictory receipts.

`test_current_guides_do_not_name_an_unreleased_product_version` checks the current guides. It does not
check RFCs, analysis, release drafts, or `contracts/1.0.0/ga-evidence-matrix.json`. That contract file
still says "Flektor 1.0" in one reason, and a change to it would change the contract digest.

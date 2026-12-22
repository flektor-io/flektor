# RFC OSS-17 · Use one product and target inventory for 0.1.0

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [checklist](../releasing/README.md) defers crates.io. [release.yml](../../.github/workflows/release.yml) downloads six public crates, filters runtime targets by release status and initially selects all eight CLI targets. The [native inventory](../../sdk/metadata/inventory/native-host-support.json) excludes Intel macOS and Windows ARM64 from the initial runtime release.

## Starting point

- **First task** — Compare release docs, inventories and workflow matrices.
- **Required inputs** — None.
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Assign one reviewed product scope to the candidate. Consume existing inventories and the [publication catalog](../../plugins/manager/publication-catalog.json). Include product, version source, target, profile, delivery channel, required evidence, availability and an explicit reason for each exclusion. Do not introduce independent hardcoded matrices.
2. Default to the current first-release scope until revised by the owner. Count one TypeScript SDK, six target packages, six CLI archives, six Host archives and 87 providers with 87 SBOMs. Those 193 items span channels and exclude signatures. Resolve the CLI discrepancy explicitly before building. Remote connection is distinct from local target support.
3. Require Bun as the primary TypeScript consumer and Node.js as an independent consumer of the same package set. A second JavaScript runtime does not double the package count. Qualify Cargo in parallel. Only include its six public packages if the entire chain is ready and approved before plan freeze.
4. Derive workflow matrices, validation, staging, size limits, signing, public read-back, documentation and consumer expectations from this same scope. For deferred Cargo keep source compatibility checks and omit remote crate downloads. Reject missing or unexpected files.
5. Tie changelog and version evidence to the final integration history. Run `python3 scripts/internal/changelog.py --check --tag v0.1.0` and regenerate through the documented owner if stale. Keep contract bundle 1.0.0 separate from product 0.1.0.

## Acceptance and evidence

Test six versus eight targets, a missing provider, a stale changelog, deferred Cargo with outbound crates.io reads denied and enabled Cargo with one missing crate. Compare manual and hosted dry-run inventories byte for byte after normalizing non-semantic fields. No unclaimed target may appear as supported.

## Failure and recovery

Discard inconsistent plans and revalidate after an approved scope change. Preserve published identities. Do not silently shrink the matrix when compilation fails.

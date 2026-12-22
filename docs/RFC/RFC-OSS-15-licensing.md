# RFC OSS-15 · Document redistribution for personal and commercial use

**Proposed · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The repository [MIT license](../../LICENSE) covers the project's own work. Consumers redistribute combinations of Rust libraries, TypeScript dependencies, native bridges and separate provider binaries. The [notice file](../../THIRD-PARTY-NOTICES.txt), [license policy](../../license-policy.toml) and [dependency policy](../../deny.toml) must correspond to the shipped selection.

## Starting point

- **First task** — Trace notices from dependencies to shipped archives.
- **Required inputs** — [OSS-17](RFC-OSS-17-scope.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Map each approved deliverable to included code, resolved dependencies, feature flags, bundled binaries, vendored sources and generated code. Include six native targets, platform-specific exceptions and optional offline kits. Distinguish build tools from distributed components.
2. Produce a reviewable inventory of license identifiers, required notices, attribution and any outstanding source or redistribution obligations. Use existing generators and record tool versions. An SBOM identifies components but cannot replace all required notices.
3. Inspect packed npm and Cargo contents, CLI and Host archives, providers and image layers from a clean consumer perspective. Include notices in disconnected transfers. Ensure Bun and Node.js users can locate the same terms without access to the repository.
4. Document personal, commercial and enterprise installation choices under current terms. Check tool licensing independently, including whether a particular company may use its selected container tooling without charge. Allow file-based installation without a commercial subscription.

## Acceptance and evidence

Check a missing notice, unexpected bundled dependency, platform-specific library and complete offline bundle. Produce an artifact-to-notice map for release review. The broader automation can follow launch, but unresolved rights for a shipped item block that item immediately.

## Failure and recovery

Hold the affected deliverable for qualified review. Restore a previously approved dependency set only after rebuilding and revalidating it. Any change of project license, purchase or new contractual obligation needs a separate owner decision.

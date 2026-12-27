# RFC OSS-15 · Document redistribution for personal and commercial use

**Partially implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

## Implementation record

Recorded on 2026-12-23. This is an engineering inventory, not legal advice.

### Defects corrected

1. **Stale notices.** The two notice files were older than `Cargo.lock`. They listed 144 crate versions that
   are not locked, and missed 93 crate versions that the Linux x64 products contain. Both files are generated
   again.
2. **CLI archive.** It shipped the notice of the native Host. That notice missed 13 crates of the CLI, and 15
   on Windows, such as `clap`. Each CLI target now has its own notice.
3. **Native archive.** It contains the process launcher, but its notice missed `libloading`. The notice now
   covers both binaries.
4. **Exception for `xxhash-rust`.** `deny.toml` already accepted version 0.8.21 under BSL-1.0, but the mirror in
   `license-policy.toml` named 0.8.19, so the generator failed. Both now agree, and a test compares them.

The release workflow would have stopped at the stale notices, but only during a release. The license step of
`check.sh` now reports a notice for a version that is not locked, without `cargo-about`.

### Artifact map

| Artifact | License and notices | Verified |
| --- | --- | --- |
| npm SDK | `LICENSE`, notice of the native union and npm dependencies | Contents of a packed file |
| Six npm runtime packages | `LICENSE`, notice of the target | Contents of the Linux x64 GNU file |
| Native archives | `LICENSE`, notice of the target | The packager rejects an archive without both |
| CLI archives | `LICENSE`, notice of the CLI target | The packager rejects an archive without both |
| Connector packages | `LICENSE`, notice of the whole workspace | All 15 providers, no missing crate on Linux x64 |
| Server image | `LICENSE`, notice of the workspace | The base image has its own terms |
| Cargo packages | `LICENSE` | Deferred from the first release |

Both runtimes install the same npm files, so Bun and Node.js users get the same terms without a network.

### Use

All Flektor code has the MIT license, also for commercial and company use. The file-based installation needs
no subscription. Container tools have their own terms; a company must check them before it selects one.

### Open before publication

- Licenses inside native C libraries that a crate vendors come from the metadata of that crate. Nobody
  compared them with the C sources.
- The base image of the server example is not redistributed by this project today. Publishing the image needs
  an inventory of its layers.
- The generated files contain contact data that crate authors published in their manifests.
- The macOS and Windows archives were not opened, because this machine did not build them.

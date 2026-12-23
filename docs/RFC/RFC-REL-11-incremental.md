# RFC REL-11 · Release only affected connector variants

**Partially implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [publication catalog](../../plugins/manager/publication-catalog.json) describes 15 providers across 87 combinations. The initial build must cover them all. After launch, apply [PLUGIN-02](RFC-PLUGIN-02-independent-releases.md) to reduce repeated work while retaining a complete signed registry and evidence for every supported variant.

## Starting point

- **First task** — Compare a single provider update with a clean build.
- **Required inputs** — [REL-02](RFC-REL-02-release-state.md), [REL-06](RFC-REL-06-registry-renewal.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Treat changes to Bun and Node.js consumer fixtures as independent of provider builds unless the resolved provider inputs also change. Keep both consumer suites active. First record a clean baseline per target. Enumerate each provider's transitive sources, build scripts, generated inputs, resolved dependencies, feature set, target and libc, compiler, linker, flags, image digest and plugin contract versions. Treat missing or nondeterministic inputs as a cache miss.
2. Derive a stable per-variant build identity from those inputs. Compare against a verified record from the previous publication. An SDK-only change may leave provider inputs unchanged. A shared ABI or toolchain change invalidates every affected combination.
3. Retain a prior immutable version only if its compatibility range, security review, signatures, hashes, notices, SBOM and provenance remain acceptable. Preserve the original source revision. Changing bytes requires a new provider version. Never relabel old bytes as built from a new source.
4. Merge selected updates into the complete prior catalog using the generation and revocation rules. Revalidate the entire index, cross-version locks and clean installation. Protect old packages referenced by existing applications.
5. Measure grouped builds and local cache reuse independently. Limit cache growth on existing disks. Untrusted caches may accelerate compilation only after independent output verification.

## Acceptance and evidence

Use a documentation-only change, one provider, a shared SDK change, a changed build script and a revoked provider. Compare selection against a clean build. With six affected variants, avoided variants equal (87 − 6) / 87 or 93.1%. Report actual elapsed time separately. Confirm an unchanged enterprise lock can still resolve its original bytes.

## Failure and recovery

Default to a full clean build on unknown impact. A previous generation with invalid trust requires recovery before reuse. Keep independent version promotion disabled until the compatibility and complete-catalog tests pass.

## Implementation record (December 2026)

[PLUGIN-02](RFC-PLUGIN-02-independent-releases.md) added `--update-package` and a promotion check. The operator
names the changed providers. A version that is already published cannot change, and a changed provider that was
not named stops the command.

### Decision

The tool does not infer which providers changed. A wrong cache hit would publish old bytes for new source, and
no clean baseline exists for any target. Until the first release gives that baseline, a named selection is the
safe rule.

### Not covered

- A build identity from sources, features, compiler, and image for each variant.
- The five selection scenarios and their measured time. The 93.1% in this proposal is an estimate.

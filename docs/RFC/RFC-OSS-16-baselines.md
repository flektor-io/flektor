# RFC OSS-16 · Restore verifiable compatibility references

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [compatibility manifest](../../api/compatibility-baseline.json) names historical Rust and protocol commits. The [resolver](../../scripts/internal/compatibility_baseline.py) tries baseline tags when commits are unavailable. The initial review could not resolve the Rust commit and the remote advertised neither fallback tag. Check both surfaces independently.

## Starting point

- **First task** — Resolve both historical references from a fresh clone.
- **Required inputs** — None.
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. In a clean clone record the candidate SHA and inspect the manifest, [SemVer reference](../../api/semver-baseline.txt), hardcoded initial references and [contract guide](../features/24-versioning-compatibility-and-contracts.md). Check clone depth and the availability of both commits and their fallback refs. Keep an unavailable baseline distinct from an incompatible change.
2. Recover authentic objects from authorized archives or known clones if possible. Verify identity, expected contents and ancestry rules before proposing restoration. Never attach an old reference name to arbitrary new bytes or publish unrelated private history.
3. If recovery is impossible, request an explicit pre-publication baseline decision. Record the loss of historical comparability, selected reviewed revision and API and protobuf evidence. Change the owning policy, reference files, scripts and tests together. Regenerate derived outputs through their owners.
4. Exercise `python3 scripts/internal/compatibility_baseline.py --for-release-tag v0.1.0` in fresh full and CI-style clones. Validate the API, SemVer, contracts and protobuf checks required by policy. Model post-publication comparison against the immutable initial tag without creating it in production.

## Acceptance and evidence

Require a pass with known-good independent references and a useful failure for a missing object, incorrect tag, unsupported baseline transition and incompatible fixture. Confirm a shallow checkout cannot silently skip a required comparison. Archive resolution evidence for each surface.

## Failure and recovery

Keep promotion blocked if authenticity or policy approval is missing. Restore previously verified references only as a consistent set. Never suppress a required compatibility test to obtain a green build.

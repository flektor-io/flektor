# RFC OSS-18 · Resolve Cargo versions and support Windows line endings

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [version schema reader](../../scripts/internal/release_version_schema.py) preserves newline bytes. Review checks failed with CRLF and passed on LF copies. The [release workflow](../../.github/workflows/release.yml) reads package.version directly with tomllib. Five of the six Rust owners inherit the workspace version, so that value can be a table instead of a string.

## Starting point

- **First task** — Test the same manifest bytes under LF and CRLF.
- **Required inputs** — None.
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Build equivalent small fixtures with LF, CRLF, a final line without a newline and an inherited version. Run `python3 scripts/internal/release_version.py --check --tag v0.1.0 --first-release` against clean Windows and Linux checkouts. Distinguish shell startup errors from manifest parsing failures.
2. Make selector reads newline-independent and preserve original file formatting during authorized updates. Reject missing, ambiguous or invalid values. Extend [release version checks](../../scripts/internal/release_versions.py) without normalizing the entire repository.
3. Read resolved package names and versions from locked Cargo metadata or a single equivalent owner. Match the exact manifest path and package identity. Respect independent Plugin SDK versions. Use the resolved string for staging and verification of crate filenames.
4. Audit other packaging paths including [SDK CI](../../.github/workflows/sdk-quality.yml), documentation examples and local builds. Test shell entry points on Windows with documented interpreter selection. Keep generated output changes separate from parsing fixes.

## Acceptance and evidence

Verify correct filenames for all six crates with direct and inherited versions. Assert indistinguishable validation outcomes on both line endings, byte-preserving no-op writes, deliberate rejection of a tag mismatch and no false success when a selector is absent. Compare resolved results on Windows, macOS and Linux.

## Failure and recovery

Keep a verified clean LF checkout as a documented temporary build option. Hold the affected release path until cross-platform checks pass. Do not rewrite user files or bypass version checks during recovery.

# RFC OSS-18 · Resolve Cargo versions and support Windows line endings

**Implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

## Implementation record

Recorded on 2026-12-23. The current sources already contain both corrections. This record verifies them
and changes no code.

- **Line endings.** The manifests in this Windows checkout use CRLF and the ones in the Linux checkout
  use LF. `release_version.py --check --tag v0.1.0 --first-release` passed on both.
- **Resolved versions.** `check_first_release_scope.py --stage-cargo` prints the name, manifest, and
  resolved version of the six packages. Five inherit the workspace version and one declares its own. The
  output has the same digest on both systems, and the release workflow builds the crate file names from it.
- **Wrong tag.** `--tag v9.9.9` exits with status 1 and names both versions.
- **Unchanged bytes.** `test_crlf_reads_and_writes_preserve_line_endings_and_no_final_newline` covers CRLF
  and a last line without a newline. `test_registry_rejects_a_selector_that_the_checker_does_not_implement`
  and `test_check_finds_a_published_manifest_that_is_not_registered` cover absent selectors.

`test_release_version` passed on Windows and Linux as part of an 85-test run.

**macOS.** On macOS 27 arm64, the correct tag passes, `--tag v9.9.9` exits with status 1, and
`--stage-cargo` prints the same six packages at 0.1.0. `test_release_version` (19 tests) and
`test_first_release_scope` (18 tests) passed.

**CI on macOS and Windows.** On 2026-12-27 the `Verify release version resolution` step of
`platforms-pr.yml` passed on both runners at commit `ae03ad5`
([run 52081217061](https://github.com/flektor-io/flektor/actions/runs/52081217061)). Each runner ran 37
tests from `test_release_version` and `test_first_release_scope`, accepted `v0.1.0`, rejected `v9.9.9`
and printed the same six packages. The macOS checkout used LF, the Windows checkout used CRLF, and both
produced the digest `3f52314304fc2a8393d24b12fa7731621896f9389eeb2b5876c21f2abaf725aa`, which Linux
also produces.

That run failed in the next step on a README link test that was broken on `main`. The version step
runs before it and passed.

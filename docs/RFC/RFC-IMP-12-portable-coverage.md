# RFC IMP-12 · Make external coverage path assertions portable

**Proposed · P2 · S · Repository tooling**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [TEST-A02](../analysis/testing-strategy.md)

## Problem and evidence

The [coverage test](../../scripts/tests/test_check_coverage_threshold.py) compares a resolved absolute path to /elsewhere/x.rs. On native Windows [relative_filename](../../scripts/internal/check_coverage_threshold.py) correctly retained the drive. The baseline run reported one failure out of 62 Python cases.

## Starting point

**First task** — Run the coverage threshold unittest module on native Windows and a POSIX runner. Capture the resolved path and test root for each.

**Dependencies** — None.

## Proposal

Create two sibling temporary directories, use one as the repository root and give the other an external file. Construct the expected absolute name from the fixture path with normalized separators. Add an in-root file to prove that ordinary paths remain relative. Keep the assertion independent of the helper under test.

## Acceptance and evidence

Require a preserved Windows drive when present, POSIX absolute paths on Linux and a relative internal path on both. A helper returning only the basename or stripping the drive must fail. Repeat the five-module group recorded in the analysis and publish counts.

## Compatibility and rollback

Test fixture only. Keep production path normalization and coverage thresholds unchanged. WSL2 remains the documented Windows contributor environment. Revert the fixture independently if temporary path semantics differ on a supported runner.

## Implementation record

2026-12-26, change `2645243`: the outside-root case builds two sibling temporary directories on the
current platform, expects the absolute fixture path with forward slashes (including its drive where
one exists) and checks that an in-root file stays relative. The production helper and coverage
thresholds are unchanged. The reduced macOS and Windows job (`platforms-pr.yml`) now runs the five
modules of the baseline group with a pinned Python and PyYAML, a small addition to the fixture-only
scope so that the native evidence can be repeated.

Linux: the group ran 62 tests and passed. A temporary mutant that returns only the basename failed
the new assertion. On the first Windows run of `2645243` the changed case passed, while the group
stopped on a missing PyYAML in the runner. Stripping a drive is a no-op on POSIX; on Windows the
assertion compares the full `drive/path` string, so that mutant cannot satisfy it, but it was not
executed there. The native results for the exact head are recorded in the pull request.

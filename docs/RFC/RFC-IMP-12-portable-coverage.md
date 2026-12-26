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

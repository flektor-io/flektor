# RFC OSS-08 · Provide a short first contribution path

**Proposed · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [contribution guide](../../CONTRIBUTING.md) requires extensive checks. The [script reference](../../scripts/README.md) already offers focused loops. A first-time contributor needs a short local path and an explicit list of remaining integration gates.

## Starting point

- **First task** — Rehearse a documentation-only fork PR.
- **Required inputs** — [OSS-07](RFC-OSS-07-history.md), [REL-12](RFC-REL-12-ci.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Extend the [contributor path](../development/contributor-path.md) with a fork, a small branch, one change, a signed-off commit and a PR targeting the documented integration branch. Explain DCO and examples of valid subjects. Avoid asking contributors to obtain maintainer credentials.
2. Route documentation to `check.sh docs`, a package edit to `fast` plus a focused test and multi-package work to `affected`. Explain that a compile-only check runs zero tests. Keep the full suite, security and conditional contract gates visible under the existing policy.
3. Separate SDK development prerequisites from user prerequisites. Bun is primary for TypeScript development and usage. Include Node-only consumer testing where package behavior changes. Document Windows line-ending and shell prerequisites. Keep offline test fixtures self-contained.
4. Align the [PR template](../../.github/PULL_REQUEST_TEMPLATE.md) with [DX-01](RFC-DX-01-validation-loops.md). Ask for changed owners, observable behavior, exact checks, skipped checks, limitations and reproduction steps. Provide small issues with clear acceptance criteria.

## Acceptance and evidence

Rehearse documentation, Rust and TypeScript changes from clean forks with no secrets. Count steps and time to first useful result. Confirm required integration checks remain visible for each path and a missing sign-off receives actionable guidance.

## Failure and recovery

Retain the full documented path until shorter loops are verified. If selection misses a required suite, return that change class to full validation and correct the ownership mapping.

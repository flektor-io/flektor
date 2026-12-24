# RFC OSS-08 · Provide a short first contribution path

**Partially implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

## Implementation record

Recorded on 2026-12-23.

### Changes

- The [contributor path](../development/contributor-path.md) starts with one change from a fork. It explains
  the DCO, how to repair a missing sign-off, valid subjects, and the first check for each type of change.
- It says that `fast` runs zero tests, and it separates the tools of a contributor from those of a user.
- The pull request template asks for owners, commands with test counts, checks not run, limits, and steps to
  reproduce.

### Rehearsal

The clone was anonymous, in a new directory, with a fictional identity, no token, and a new build directory.
It used Windows 11 and Git Bash with Cargo packages already in the local cache.

| Step | Result | Time |
| --- | --- | --- |
| Clone | Complete history | 6 s |
| Documentation change, `check.sh docs-prose` | Passed | 13 s |
| Commit without a sign-off, `check_dco.py` | Rejected, with the repair command | Under 1 s |
| After `git commit --amend -s`, both history checks | Passed | Under 1 s |
| Rust change, `check.sh fast flektor-plugin-sdk` | Passed, zero tests | 8 s |
| Focused test of the same package | 83 passed | 8 s |

The full `docs` command takes about 130 s, because it compiles the Rust examples.

### Not covered

- A TypeScript change from a clean fork. The commands passed earlier in a Linux clone that was already
  prepared, so there is no time for a first installation.
- No pull request was opened, so the checks in GitHub were not observed.
- Starter issues need an owner who answers them. [OSS-09](RFC-OSS-09-community.md) has that decision.

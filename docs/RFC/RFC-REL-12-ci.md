# RFC REL-12 · Validate on standard GitHub runners with local fallback

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The public [release workflow](../../.github/workflows/release.yml) splits validation and publication. Historical billing failures before public availability do not prove current build failures. Establish fresh evidence on standard hosted runners, with a complete local contingency for an outage.

## Starting point

- **First task** — Trace duplicated checks and denied runner minutes.
- **Required inputs** — [REL-01](RFC-REL-01-local-orchestrator.md), [OSS-14](RFC-OSS-14-actions.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Inventory triggers, matrix expansions, required branch checks, external dependencies, retries, duration, artifact retention and caches. Identify duplicates by command, inputs and evidence. Read the [billing rules](https://docs.github.com/en/billing/concepts/product-billing/github-actions) and actual account settings before enabling any hosted task. Do not activate overage billing.
2. Map developer loops to [existing validation commands](../../scripts/README.md). Use the planner for diagnostics, focused checks for iteration and complete required checks at release. Keep security, compatibility, generated files, platform tests and package consumers visible in the gate table.
3. Make standard hosted jobs the default. Run a fresh validation on the exact candidate. Distinguish scheduling, dependency and executed-test failures. Reuse local commands in hosted jobs. Include Bun-only and Node.js-only consumer fixtures. Keep GitHub validation proof and local evidence as separately labeled routes. Never invent a run ID or report a skipped job as passed. Required branch policies must be satisfied or explicitly resolved by the owner.
4. Keep expensive optional work on demand or on already available local machines. Avoid unattended self-hosted runners on personal desktops. Never run unreviewed pull request code with signing credentials. Avoid paid caches and hosted artifact retention as prerequisites.
5. Report total job minutes as the sum of expanded job durations, plus separate billing estimates by runner and storage. Compare against measured local elapsed time, operator time, disk and power use. The acceptance target is zero new charges and zero required hosted minutes for local recovery.

## Acceptance and evidence

Simulate exhausted Actions quota, missing workflow artifacts, a failed security check and an absent local toolchain. A complete local rehearsal must work without contacting Actions. Missing mandatory checks must block promotion. Verify that a real remote approval requirement remains visible.

## Failure and recovery

Keep existing workflow protections until parity is demonstrated per gate. Revert scheduling changes if required evidence disappears. If a free path cannot satisfy policy, leave the release pending and document the blocker.

## Implementation record (December 2026)

[OSS-14](RFC-OSS-14-actions.md) holds the inventory of workflows, events, and permissions, and a test compares
it with the files.

### Current state

- Pull requests to `main` now run on standard hosted runners in the public repository. An earlier version of
  this record reported no workflow run.
- Standard hosted runners are free for a public repository. No workflow needs a larger runner. No billing
  setting was read or changed.
- `./scripts/check.sh` runs the same suites locally and prints the duration of each step. The local release
  path in the manual runbook does not need Actions.

### Owner decision, 2026-12-27

The owner removed these items from the scope of this proposal. They were not implemented or demonstrated.

| Removed item | State when removed |
| --- | --- |
| A complete local rehearsal of the release without Actions | Not run. It depends on [REL-03](RFC-REL-03-builders.md), which is blocked |
| Blocking promotion when a mandatory check is missing on the local route | `release_state.py record validate` accepts any non-empty evidence text |
| A simulation of an exhausted Actions quota | No test found for it |

The owner's decision replaces the matching sentences of the acceptance section above.

### Pending

- A `VALIDATE` run of the [release workflow](../../.github/workflows/release.yml) on hosted runners. It has no
  run, and there is no release tag.
- Parity on `main`. The branch rules block deletion and non-fast-forward pushes, and require no status check.
  The rules of the release environments were not read.

### Not covered

- Job minutes, storage, and retries were not measured.

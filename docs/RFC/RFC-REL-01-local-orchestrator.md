# RFC REL-01 · One release procedure for Actions and local builds

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [manual procedure](../releasing/0.1.0-manual-runbook.md) spans eleven phases. The [release workflow](../../.github/workflows/release.yml) separates VALIDATE and PUBLISH. Use standard public GitHub Actions runners as the primary orchestrator and keep an equivalent local route for outages. Implement [RELEASE-02](RFC-RELEASE-02-release-orchestration.md) once across both paths.

## Starting point

- **First task** — Map each manual gate to an existing script.
- **Required inputs** — [OSS-17](RFC-OSS-17-scope.md), [OSS-18](RFC-OSS-18-versions.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Inventory the manual procedure and [connector procedure](../releasing/manual-plugin-publication.md) in a gate table. For each gate record inputs, responsible script, required tool versions, outputs and failure conditions. Include license notices, SBOMs, size budgets, consumer tests and audit evidence.
2. Wrap existing scripts in a small repository-local Python entry point. The proposed interface has `prepare 0.1.0`, `build --local`, `verify`, `status`, `resume` and an explicitly authorized `publish`. Keep it independent of a previously installed Flektor CLI.
3. Make preparation read-only outside a local staging directory. Check toolchains, target coverage, disk space, credentials needed later by role and source cleanliness. Print missing tools and the next safe command without echoing secrets. A local validation must work without a GitHub run ID.
4. Expose the same entry points in CI and local builds. Generate hosted jobs from the frozen product scope. On fallback let the Mac coordinate and the PC run the same build entry point. Print counts by target, missing files, elapsed time, pending approvals and a machine-readable summary. Keep a manual import option for removable media.
5. Delegate signing and public writes to distinct steps. An unknown cost, a paid dependency, absent evidence or an unavailable free account blocks the affected operation. Never provision services or enroll in a trial.

## Acceptance and evidence

Compare matching hosted and local plan digests, including Bun and Node.js test requirements. A beginner should be able to follow one short quickstart on each OS. Count operator invocations separately from automated subprocesses and approvals. Aim for three to five routine coordinator commands. Exercise missing Docker, expired credentials, a failed check and zero Actions quota with fixture adapters. Assert that prepare, verify and resume before approval cannot publish.

## Failure and recovery

Keep the manual path until every gate maps to equivalent evidence. On failure export a sanitized checklist of completed work for manual recovery. Do not add a second implementation of package validation.

# RFC OSS-12 · Review what became public with the repository

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

Changing visibility makes older commits, archived branches and public outputs relevant to a disclosure review. The [security policy](../../SECURITY.md) defines reporting scope. [Release packaging](../../.github/workflows/release.yml) and the [manual process](../releasing/0.1.0-manual-runbook.md) also produce logs, archives and metadata.

## Starting point

- **First task** — Inventory public surfaces and assign a private reviewer.
- **Required inputs** — [OSS-11](RFC-OSS-11-reporting.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Assign an authorized reviewer and record the reviewed refs and timestamp privately. Cover reachable history, non-default branches, public issues, attached logs, generated documentation, source maps, old distributions and public CI artifacts. Mark inaccessible or expired evidence as unknown.
2. Use available [secret scanning](https://docs.github.com/en/code-security/secret-scanning/introduction/about-secret-scanning) and approved local defensive checks. Review security alert settings and coverage before claiming completeness. Keep proprietary inputs local. Do not transmit contents to a third-party scanning service or test credentials against live accounts.
3. Classify synthetic fixtures, public verification keys, personal contact data and potentially sensitive material separately. Record only redacted identifiers, location, owner and disposition in restricted evidence. Avoid publishing sensitive values in a PR, command output or documentation.
4. Escalate credible exposure through the private policy. Have authorized owners revoke or rotate affected credentials and assess impacted releases before resuming. Any cleanup or history rewrite requires separate coordination. Removing a file from the default branch cannot invalidate existing copies.

## Acceptance and evidence

Validate the process using inert synthetic fixtures and known public test keys. Produce a sanitized coverage summary, outstanding decisions and confirmation of authorized remediation. A pending material exposure blocks release. A clean scan alone cannot establish absence across unreviewed surfaces.

## Failure and recovery

Suspend promotion and preserve restricted evidence when scope is uncertain. Resume only after incident ownership and safe credentials are confirmed. Never restore exposed credentials or erase incident evidence as part of rollback.

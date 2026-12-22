# RFC OSS-09 · Define community conduct and maintainer responsibilities

**Proposed · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

[CONTRIBUTING.md](../../CONTRIBUTING.md), [CODEOWNERS](../../.github/CODEOWNERS) and issue forms exist. Review ownership, conduct complaints, product support and confidential vulnerability reports require different response channels in a public project maintained by a small team.

## Starting point

- **First task** — Assign private reporting and escalation responsibilities.
- **Required inputs** — [OSS-11](RFC-OSS-11-reporting.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Select a conduct policy with clear scope, attribution and reuse terms. Define expected behavior, unacceptable conduct, moderation steps, confidentiality, appeals and an alternate contact for conflicts involving the primary maintainer. Obtain agreement before naming responders.
2. Publish a maintainer responsibility table for triage, review, security, releases and vacation coverage. Verify that the referenced team can actually review. State any single-maintainer limitation without promising round-the-clock response.
3. Route reproducible bugs and feature requests to the existing templates. Keep sensitive reports private through the security policy. Distinguish product questions from security or conduct cases. Enable discussions only if a moderator can maintain them.
4. Define labels for first contributions, help wanted, blocked items and support questions. Include scope, expected behavior and a validation command on beginner issues. Keep private data and real customer workflows out of samples.

## Acceptance and evidence

Walk through a new contributor issue, a moderation dispute, a report involving the maintainer and a private vulnerability report with fictional data. Verify that each has a reachable destination and only necessary reviewers receive private details.

## Failure and recovery

Pause optional discussion channels if staffing lapses. Preserve existing reporting routes and transfer open cases privately to an authorized responder. Do not advertise an unstaffed channel or imply paid support.

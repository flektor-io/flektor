# RFC OSS-09 · Define community conduct and maintainer responsibilities

**Implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

## Implementation record

Recorded on 2026-12-23. No policy was written, because the RFC requires agreement before it names
responders. A policy that nobody has accepted to enforce would be a false promise.

| Fictional case | Destination today | State |
| --- | --- | --- |
| New contributor with a question | [First change path](../../CONTRIBUTING.md) and the issue forms | Reachable |
| Reproducible bug or feature request | Issue forms | Reachable |
| Private vulnerability | Private form, then email | Reachable, see [OSS-11](RFC-OSS-11-reporting.md) |
| Moderation dispute | None | Missing |
| Report about the maintainer | None: every private route reaches the same person | Missing |

The labels `good first issue`, `help wanted`, and `question` exist. A label for blocked items does not.
`CODEOWNERS` names one team; its members are not public, so its review capacity is unknown.

### Decisions for the owner

1. **Policy.** Contributor Covenant 2.1 is the recommended base: it has a clear scope and enforcement
   steps, and its license (CC BY 4.0) permits reuse with attribution.
2. **Alternate contact.** Name a person who is not the primary maintainer and who agrees to receive reports
   about them. Without one, the policy must say that no independent route exists.
3. **Responsibilities.** Name people for triage, review, security, releases, and absences, or state that
   the project has one maintainer.
4. **Discussions.** Keep them off until a moderator accepts the work.

### Owner decisions, 2026-12-23

The owner adopted [Contributor Covenant 2.1](../../CODE_OF_CONDUCT.md) and declared one maintainer with no
alternate contact. [CONTRIBUTING.md](../../CONTRIBUTING.md#conduct-and-maintainer-responsibilities) states the
responsibilities and that Discussions stay off. A report about the maintainer still has no independent route
inside the project, and the policy says so. **Pending:** a label for blocked items.

### Closed, 2026-12-27

The owner approved the label for blocked items, and `blocked` now exists. A report about the maintainer
still has no independent route, as the adopted policy states.

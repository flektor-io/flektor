# RFC OSS-11 · Provide a private security reporting path

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

[SECURITY.md](../../SECURITY.md) says the repository is private. The [issue configuration](../../.github/ISSUE_TEMPLATE/config.yml) points to GitHub's advisory form and the [SDK manifest](../../sdk/typescript/packages/sdk/package.json) includes a personal contact. A configured string cannot demonstrate confidential delivery.

## Starting point

- **First task** — Reconcile the security policy and issue forms.
- **Required inputs** — None.
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Identify a monitored contact approved for public use, an alternate responder and realistic acknowledgment and triage expectations. Check consent before exposing personal addresses in metadata, guides or release archives. Avoid requiring a paid mailbox.
2. Request authorized verification of [private vulnerability reporting](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability) from a non-maintainer account. A redirect to login is inconclusive. Preserve a monitored fallback until the form and notification path work.
3. Align the security policy, issue links, version policy, package contact and release placeholder check. Describe pre-release report handling before the first stable version exists. Explain supported patch lines and separate best-effort candidate triage from stable commitments.
4. Request only version, platform, affected surface, impact and a sanitized reproduction through the private channel. Exclude tokens, user payloads and production credentials. Keep existing trust boundaries and incident handling intact.

## Acceptance and evidence

Use a locally simulated report and an owner-approved benign delivery check if needed. Verify access restrictions, notification, acknowledgment ownership and fallback. Confirm that reporters are never instructed to post sensitive details in a public issue.

## Failure and recovery

If notifications cannot be verified, retain the known working private channel and mark the form pending. Restrict incident details to authorized responders. Never publish reports or change repository settings during drafting.

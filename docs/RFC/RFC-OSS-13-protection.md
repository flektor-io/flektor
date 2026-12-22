# RFC OSS-13 · Protect integration branches, release tags and environments

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

Public branch metadata originally reported main and dev as unprotected. The environments npm, plugin-registry, release-publication and release-signing showed custom branch policies. These observations cannot establish effective reviewer or bypass settings. [Release jobs](../../.github/workflows/release.yml) rely on those controls.

## Starting point

- **First task** — Capture effective settings and recovery options.
- **Required inputs** — [OSS-06](RFC-OSS-06-branches.md), [OSS-12](RFC-OSS-12-exposure.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Capture effective branch, tag, environment, bypass and administrator rules in a restricted change record. Check [branch protections](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/about-protected-branches) and [environment controls](https://docs.github.com/en/actions/reference/workflows-and-actions/deployments-and-environments) against current free-plan eligibility.
2. Protect main against deletion and force updates. Require successful integration checks only after verifying their exact names, path filters, DCO reconciliation and merge behavior. Protect dev against accidental destructive updates while parallel work continues. Verify [CODEOWNERS](../../.github/CODEOWNERS) membership.
3. Restrict version tags to authorized maintainers and approved source revisions. Bind publication environments to eligible refs and separate identity, signing and publishing permissions. Validate the selected release tag independently of the workflow dispatch ref. Review Pages deployment separately.
4. Rehearse with policy fixtures before enabling real controls. Document a solo-maintainer recovery path. Never claim independent review for self-approval. Where two distinct people are mandatory and unavailable, hold that operation. Require specific owner authorization for settings changes.

## Acceptance and evidence

Check a normal PR, a documentation-only PR, an untrusted fork, an unapproved tag, a covered release, a missing check and recovery from an unavailable reviewer. Verify that protections allow legitimate maintenance with no paid upgrade. Preserve before and after records without credentials.

## Failure and recovery

Restore the previous reviewed rules through an authorized administrator if a change prevents legitimate work. Keep publication paused while controls are uncertain. Do not use a permanent broad bypass.

# RFC OSS-13 · Protect integration branches, release tags and environments

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

## Implementation record

Recorded on 2026-12-23 from the public API, without a token. No setting was changed.

### Current state

| Control | State |
| --- | --- |
| `main` | Not protected |
| `dev` | Not protected |
| Repository rulesets | None |
| Version tags | None exist, and no rule restricts their creation |
| Environments | `release-signing`, `release-publication`, `npm`, and `plugin-registry`, each with a branch policy |
| `github-pages` environment | Does not exist. The release workflow names it for the Pages deployment |

The API does not show the reviewers, bypass list, administrator rules, or allowed refs of an environment
without a token. The members of `@flektor-io/maintainers` are not visible either.

### Proposed rules

1. `main`: prevent deletion and force pushes now. This needs no other work. Require a pull request and the
   checks `DCO` and commit messages after [OSS-07](RFC-OSS-07-history.md).
2. `dev`: prevent deletion and force pushes now. Direct pushes stay possible for parallel work.
3. Tags `v*`: only maintainers can create them, and nobody can move or delete them.
4. Environments: allow `v*` tags and `main` only. Add a reviewer. With one maintainer, the approval is a
   deliberate second step, not an independent review.
5. Do not require a check that has a path filter or that runs only by hand. A pull request without that
   check would wait forever.

These controls are free for a public repository.

**Blocker.** Only an administrator can change these settings. Rules 1 to 3 without the required checks have
no dependency and can be enabled at any time.

### Rules enabled, 2026-12-23

The owner authorized rules 1 to 3. Three active repository rulesets now apply:

| Ruleset | Refs | Rules | Bypass |
| --- | --- | --- | --- |
| Protect integration branches | `main`, `dev` | No deletion, no force push | None |
| Immutable version tags | `v*` | No deletion, update, or force push | None |
| Maintainers create version tags | `v*` | Creation restricted | Maintain and admin roles |

The API reports the deletion and force push rules on both branches. No push or tag was attempted against them.
**Pending:** required checks after [OSS-07](RFC-OSS-07-history.md), and the environment rules of item 4.

### Required checks, 2026-12-27

The owner added `DCO sign-off` and `Conventional Commit messages` as required status checks to the ruleset
"Protect integration branches", which now targets `main`. The public API reports the ruleset as active.
The branch does not need to be up to date with `main`.

**Pending:** the environment rules of item 4, which were not read, and the decision on whether `main` also
requires a pull request.

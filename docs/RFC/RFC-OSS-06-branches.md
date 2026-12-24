# RFC OSS-06 · Integrate dev into a releasable main

**Blocked · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

Visitors see main while parallel sessions work on dev. The original comparison from `9986c0e` to `a948968` contained 40 commits and 664 changed files. [Rust quality](../../.github/workflows/rust-quality.yml) selects main for integration checks. Moving either branch can invalidate earlier evidence.

## Starting point

- **First task** — Inventory the branch delta and parallel work.
- **Required inputs** — None.
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Fetch references into an isolated clean worktree. Record full base and head, merge base, divergent commit counts, changed owners, open PRs and active sessions. Use `git rev-list --left-right --count origin/main...origin/dev` and a three-dot diff. Never clean another session's checkout.
2. Keep dev as the temporary integration branch while outstanding work lands. Review the merge as a sequence of coherent changes with owners for contracts, runtime, SDK, distribution and documentation. Coordinate a short candidate freeze. Recompute evidence after any movement.
3. Require the contribution checks, affected suites and full integration evidence for the candidate. Confirm the proposed merge tree includes every approved change and no unrelated working files. Resolve missing attestations with the authors before relying on a required check.
4. After the first release, trial short-lived branches targeting main. Record whether a permanent dev branch still helps parallel work. Keep maintenance branches only for independently supported versions. Coordinate worktrees using [DX-03](RFC-DX-03-concurrent-worktrees.md).

## Acceptance and evidence

Simulate an unrelated commit arriving during review, a stale base and parallel changes to a shared file. Show that the candidate becomes pending and local edits survive. Record effective branch policy, final tree digest and the PR or documented owner decision before integration.

## Failure and recovery

Keep main at the last approved revision on failure. Prepare a forward correction for a merged defect. Do not force-push, delete shared branches, switch the default branch or integrate code as part of the analysis.

## Implementation record

Recorded on 2026-12-23. No branch was merged, moved, or deleted.

| Item | Value |
| --- | --- |
| Base, `main` | `9986c0e620de6d4097f93bc5b175d41b7fe45f23`, which is also the merge base |
| Head, `dev` | `4f74bc98e5f904ed3c870c001472c1681be9e38d` |
| Commits only in `main` | 0 |
| Commits only in `dev` | 132, of which 4 are merges |
| Tree of the simulated merge | `59010f13477d0298f95ddee7024d537065753b2b`, equal to the tree of `dev` |
| Files by owner | 248 engine, 168 docs, 165 hosting, 160 SDK, 73 scripts, 70 apps, 51 connectors |
| Open pull request | One dependency update, number 14, for the console and `main` |
| Other branches | `codex/docs-before-cleanup`, with 2 commits that `main` does not have |

The numbers change with each push. The [integration guide](../development/integration.md) has the commands.

`plan_change.py --integration` stops with "divergent or stale range" when the recorded base or head moved.
That covers a commit that arrives during the review. `test_plan_change` covers a stale base and a rename.

**Blocker.** The owner decides the integration. Before it, the checks of
[OSS-07](RFC-OSS-07-history.md) must pass, and the branch needs a freeze. The trial of short-lived branches
starts after the first release.

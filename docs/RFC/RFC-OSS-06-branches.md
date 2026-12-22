# RFC OSS-06 · Integrate dev into a releasable main

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

# Integrating a branch into main

`main` is the only long-lived branch. Keep it releasable. Work on a short-lived branch from `main`
and open one pull request per change. A maintainer owns the integration decision.

Most changes need only the [contribution steps](../../CONTRIBUTING.md). Use this checklist for a
change across several owners, for work that combines parallel sessions, and before a release tag.

The development history of the first release is in the tag `baseline/changelog-v0.1.0`. The
changelog generator reads it. Do not move or delete that tag.

## Freeze the review range

1. Coordinate a short freeze with active contributors. Record open PRs, claimed paths,
   unpushed work and worktree owners privately. Never switch or clean a colleague's checkout.
2. Fetch `main` and the branch in a clean clone. Run the read-only command below. Save its JSON
   outside the repository. It records committed changes only, including both paths of renames.

```sh
git fetch origin main "$BRANCH"
python3 scripts/internal/plan_change.py --integration --base origin/main --head "origin/$BRANCH"
```

3. Set BASE and HEAD_SHA to the full reviewed values. Use an isolated worktree at HEAD_SHA.
   Split the path review among contracts, runtime, SDK, distribution and documentation owners.
   Record completed reviews, pending work and the expected tree. The planner is advisory.

```sh
./scripts/check.sh plan --base "$BASE" --head "$HEAD_SHA"
python3 scripts/internal/check_dco.py --base "$BASE" --head "$HEAD_SHA"
python3 scripts/internal/check_commit_messages.py --base "$BASE" --head "$HEAD_SHA"
./scripts/check.sh
```

4. Run affected checks and every applicable contract, security and release gate. Record
   exact commands, test counts and failures. Confirm required PR checks and branch rules
   in GitHub. Missing contributor declarations must be resolved by their authors.
5. Fetch again immediately before approval and repeat the comparison against the saved pair.

```sh
git fetch origin main "$BRANCH"
python3 scripts/internal/plan_change.py --integration --base origin/main --head "origin/$BRANCH" \
  --expect-base "$BASE" --expect-head "$HEAD_SHA"
```

A divergent or moved ref leaves the integration pending. Update the branch with the current
base and repeat the checks. Compare the proposed merge tree to headTree and check it again
after integration. A matching tree alone does not prove PR approval. Keep an immutable record
of owners, PR, checks and decision. No command here merges branches or rewrites history.

If a merged change fails, prepare a reviewed forward correction. Reserve maintenance branches
for supported lines.

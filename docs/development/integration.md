# Integrating dev into main

The default branch is the consumer entry point. Keep main releasable. Use dev temporarily
for coordinated work across parallel sessions. A maintainer owns the integration decision.
The review from 9986c0e to a948968 covered 40 commits and 664 files. Always refresh it.

The first handoff is pending. The initial comparison had 36 DCO violations and five
message failures, with possible overlap. The observed open dependency PR #14 targets
main independently. Include it in the integration review only if its changes land.
A parallel runtime session owns local execution changes. Keep those changes separate
from the public release tooling. Do not infer current approval or protection from this snapshot.

## Freeze the review range

1. Coordinate a short freeze with active contributors. Record open PRs, claimed paths,
   unpushed work and worktree owners privately. Never switch or clean a colleague's checkout.
2. Fetch both branches in a clean clone. Run the read-only command below. Save its JSON
   outside the repository. It records committed changes only, including both paths of renames.

```sh
git fetch origin main dev
python3 scripts/internal/plan_change.py --integration --base origin/main --head origin/dev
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
git fetch origin main dev
python3 scripts/internal/plan_change.py --integration --base origin/main --head origin/dev \
  --expect-base "$BASE" --expect-head "$HEAD_SHA"
```

A divergent or moved ref leaves the integration pending. Prepare a reviewed integration
branch containing the current base and intended work and repeat the checks. Compare the
proposed merge tree to headTree and check it again after integration. A matching tree
alone does not prove PR approval. Keep an immutable record of owners, PR, checks and
decision. No command here merges branches or rewrites history.

If a merged change fails, prepare a reviewed forward correction. After launch, trial
short-lived branches targeting main and review conflict rate and time to integrate.
Retire dev only after explicit coordination. Reserve maintenance branches for supported lines.

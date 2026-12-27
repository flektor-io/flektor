# RFC OSS-07 · Reconcile historical DCO and commit message checks

**Implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [DCO workflow](../../.github/workflows/dco.yml) and [message workflow](../../.github/workflows/commit-lint.yml) inspect individual commits. The original 40-commit range had 36 DCO violations and five message failures. These counts can overlap and change as dev advances. [CONTRIBUTING.md](../../CONTRIBUTING.md) defines contributor sign-off.

## Starting point

- **First task** — Run both PR checks against the proposed range.
- **Required inputs** — [OSS-06](RFC-OSS-06-branches.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Pin the proposed base and head. Run both commands below and record categories per short SHA. Keep contributor contact details out of public reports. Check platform merge handling in the existing scripts.
2. Distinguish missing or mismatched sign-off from a subject formatting problem. DCO is a contributor declaration, independent of a cryptographically verified commit. Obtain a valid declaration from each responsible contributor. Do not generate declarations on behalf of others.
3. For unpublished work let its author correct the relevant commits. For shared history preserve the original refs. Assess an explicitly authorized integration branch with corrected, attributable contributions and a recorded source-to-result mapping. A squash alone does not fix checks on the original PR range.
4. Recompute the candidate tree against the approved changes. Validate new contributions under the same rules. Do not silently add a historical exemption, bypass check or broad bot exception.

```sh
python3 scripts/internal/check_dco.py --base origin/main --head origin/dev
python3 scripts/internal/check_commit_messages.py --base origin/main --head origin/dev
```

## Acceptance and evidence

Exercise a valid sign-off, mismatched identity, absent trailer, platform merge, overlong subject and normal contribution. Both checks must pass on the actual proposed PR range. Confirm identical intended file contents and preserved attribution.

## Failure and recovery

If consent or attribution remains unresolved, hold the affected integration and retain the original branches. Keep a private record of pending authors. Never rewrite public history automatically.

## Implementation record

Recorded on 2026-12-23 for the range `9986c0e..4f74bc9`. No history was changed and no declaration was added.

| Check | Violations | Cause |
| --- | --- | --- |
| DCO | 126 | The commit has no valid `Signed-off-by` trailer |
| Commit messages | 20 | 10 subjects over 72 characters, 5 types that are not allowed, 5 without the `type: summary` form |

Four of the 20 are merges of `dev` into itself that Git created locally. The check ignores only merges that
the platform creates for a pull request.

Eight of the 20 come from the work on this RFC set. Its commits have a co-author trailer and no sign-off,
because an agent cannot accept the DCO for a person. Later commits of that work have a valid subject.

`test_check_dco` and `test_commit_lint` cover a valid sign-off, another identity, no trailer, a platform
merge, a long subject, and a normal contribution.

### Options for the owner

1. **Integration branch.** Create a new branch from `main` with the same tree, corrected subjects, and the
   declaration of the owner on each commit. Keep `dev` and a table from old to new commits. The final tree
   must be `59010f1` for this range. This satisfies both checks without a change to shared history.
2. **Recorded exception.** Add the range to an explicit baseline. The proposal advises against this, because
   the DCO of the first public history would stay incomplete.

Option 1 is the recommendation. Only the contributor can run the sign-off.

### Owner decision, 2026-12-23

The owner chose option 1. `dev` stays unchanged, and the owner runs the sign-off on the integration branch.

### Integration postponed, 2026-12-23

The owner postponed the sign-off and the integration of [OSS-06](RFC-OSS-06-branches.md) until the last RFC that
adds changes is finished, because `dev` still receives commits. The owner has not named that RFC.

The local branch `integration/0.1.0` is unsigned and already out of date. When the work resumes: build it again
from `dev`, correct new commit subjects, run the DCO and commit message checks, and let the owner sign off. New
commits should use `type(scope): summary` with at most 72 characters.

### Closed, 2026-12-27

The history of `main` was consolidated in `9986c0e`, and `dev` no longer exists, so the integration branch
is not needed. At `1fd489f`, for `9986c0e..1fd489f` (136 commits):

| Check | Result |
| --- | --- |
| `check_dco.py` | Every commit has a matching sign-off |
| `check_commit_messages.py` | Four subjects are longer than 72 characters: `dd6ca04`, `38c6284`, `ae6e0cc`, `904c87e` |

The owner accepted these four subjects. History is not rewritten.

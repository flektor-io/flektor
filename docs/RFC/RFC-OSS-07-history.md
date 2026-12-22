# RFC OSS-07 · Reconcile historical DCO and commit message checks

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

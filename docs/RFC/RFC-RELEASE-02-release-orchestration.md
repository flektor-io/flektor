# RFC RELEASE-02 · Unify release preparation, verification and recovery

**Implemented for local and fixture evidence · P1 · Release engineering**

## Context and problem

The [release checklist](../releasing/README.md) selects the [manual procedure](../releasing/0.1.0-manual-runbook.md)
for the initial release. [RELEASE.md](../../RELEASE.md) describes a later two-stage
workflow. [release.yml](../../.github/workflows/release.yml) is an automation owner.
A contributor needs one applicable procedure for a candidate, including which artifacts
may remain pending and what can be safely resumed after a partial publication.

## Starting point and prerequisites

**First task** — Map the manual and automated release stages.

- Use the target-specific release and availability matrix from [RELEASE-01](RFC-RELEASE-01-version-availability.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Define an explicit release mode and frozen candidate identity. Document the allowed
   product list, builders, targets, source SHA, toolchain, validation run and expiry.
   Route the root release guide to the correct procedure for the selected version.
2. Extract common checks into reusable tooling before changing orchestration. Both
   modes must validate manifests, package contents, signatures, notices, size budgets,
   software bills of materials and clean consumer startup from the exact artifacts.
3. Model prepare, validate, approve, publish, verify and announce as resumable stages.
   Promotion must consume the validated artifacts. Reject a mismatched tag, expired
   evidence or an existing registry version with different contents. Never rebuild
   silently during promotion.
4. Rehearse recovery on a disposable registry using non-production keys. Keep human
   authorization, protected environments and separation of signing credentials.
   Document the continuity risk and an authorized backup procedure without copying keys.

## Acceptance criteria

Exercise a missing target, stale inventory, expired validation, interrupted registry
publish and a retry where one target already exists. Require the same digest and
release identity after retry, a visible pending state until all required products
verify, and no live writes from validation. Record manual steps remaining.

## Scope and rollback

Preserve the selected manual route until automation reproduces its evidence. On
failure freeze promotion, retain the draft and reconcile immutable versions individually.
This RFC does not authorize public releases, registry writes or credential changes.

## Verification and handoff

Use isolated dry runs and repository script tests. Run contract and generated checks
when inventories change. Validate packaged consumers on claimed targets. No external
publication, live signing, tag creation or registry mutation is part of this proposal.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.


## Implementation record

Recorded on 2026-12-23.

### Decisions

- Version 0.1.0 uses the manual mode. Later versions use the workflow. The root
  [release guide](../../RELEASE.md) now says so first, and
  [release modes and stages](../releasing/release-stages.md) maps the six stages in both modes.
- `scripts/internal/release_state.py` holds the shared state logic. It never writes to a registry. Human
  approval, signing, and upload stay where they were.
- The workflow's npm job had its own shell comparison based on SHA-1. It now calls the same tool, which
  compares SHA-512. A registry error is never read as "not published".
- Publication is not a recorded stage. It follows from the registry read-back, so nobody can mark it as
  done by hand.

### Acceptance scenarios

All run in `scripts/tests/test_release_state.py` against a disposable registry on the loopback address,
with test packages and no keys.

| Scenario | Result |
| --- | --- |
| Missing target | The inventory check refuses the candidate |
| Changed byte or edited plan | Refused |
| Stale inventory: the tag moved to another commit | The state directory is refused; a new one is needed |
| Expired validation | Approval and pending publications are refused |
| Interrupted publish, one target already present | Only the missing packages are listed; the plan digest does not change |
| Published version with other contents | The release stops |
| Registry answers 503 | Nothing is recorded |
| Two coordinators | The second one stops |

### Evidence

- `test_release_state` 9 passed and `test_release_workflow` passed on Windows. The first is
  registered in `./scripts/check.sh scripts`.
- `./scripts/check.sh docs-prose` passed.

### Not covered

- The workflow change was checked by its structure tests only; no GitHub run was made.
- GitHub assets are compared by `release_candidate_digests.py`, as before. The new tool tracks npm only.
- Signature, notice, bill of materials, and clean consumer checks already have their own scripts. The
  `validate` stage records a reference to their results; it does not run them.
- No package was published, and no key, tag, or registry entry was created.

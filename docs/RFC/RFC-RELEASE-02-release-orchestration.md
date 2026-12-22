# RFC RELEASE-02 · Unify release preparation, verification and recovery

**Proposed · P1 · Release engineering**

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

# RFC RELEASE-01 · Distinguish product versions, compatibility and availability

**Proposed · P0 · Release inventory and SDK owners**

## Context and problem

The workspace and [TypeScript SDK](../../sdk/typescript/packages/sdk/package.json)
declare 0.1.0. The [native inventory](../../sdk/metadata/inventory/native-host-support.json)
also identifies contract 1.0.0 and bridge ABI 2.4. [The connector catalog](../../plugins/manager/publication-catalog.json)
has its own compatibility ranges. [Version policy](../reference/versioning-policy.md)
defines support rings and independent contracts. The [first release runbook](../releasing/0.1.0-manual-runbook.md)
defers Cargo publication, while [the Rust starter](../getting-started/rust.md)
assumes a registry package. Source version alone cannot resolve availability.

## Starting point and prerequisites

**First task** — Reconcile the initial release claims.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Inventory the six Cargo owners, CLI, Host archives, npm SDK and target runtimes,
   Plugin SDK, provider index, protocols, persisted formats and ABI. Record the
   authoritative field, consumer, compatibility rule and actual evidence for each.
   Trace which version the plugin resolver uses before interpreting its engine range.
2. Define one consumer release label with independent component identities. Classify
   each artifact per target as planned, built, validated, published, deferred or
   withdrawn. Record immutable digest and evidence reference for verified states.
   Keep compatibility separate from publication and support maturity.
3. Derive a human-readable matrix and machine-readable inventory from existing inputs
   plus verified publication receipts. Avoid a second hand-maintained version list.
   Link release notes, quickstarts and support pages to the resulting view.
4. Preserve independent protocol and persisted-data gates. Document when a component
   may ship separately and how consumers select a compatible tuple.

## Acceptance criteria

Test a deferred Cargo release, partial npm publication, unsupported native target,
independent plugin update and conflicting manifest versions. Fail contradictory
claims and verify a clean consumer for each advertised path. Keep unknown external
status pending. Check generated output is deterministic from frozen inputs.

## Scope and rollback

Start with a reconciliation report. No package bumps, tag creation, compatibility
range widening or publication. Withdraw unsupported instructions rather than
manufacturing evidence. Leave historical release records immutable.

## Verification and handoff

Use isolated dry runs and repository script tests. Run contract and generated checks
when inventories change. Validate packaged consumers on claimed targets. No external
publication, live signing, tag creation or registry mutation is part of this proposal.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

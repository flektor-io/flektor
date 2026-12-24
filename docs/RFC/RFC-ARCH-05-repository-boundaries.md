# RFC ARCH-05 · Define when a component merits a separate repository

**Decision accepted · P2 · Workspace governance and release owners**

## Context and problem

Flektor keeps the engine, Host, SDKs, connectors, contracts and validation tooling in
one repository. [The workspace](../../Cargo.toml) supports atomic changes across Rust
owners. [The release policy](../../RELEASE.md) covers several distributable products.
Independent packaging, deployment, release timing and repository ownership are separate
decisions. Splitting repositories adds cross-version testing and release coordination.

## Starting point and prerequisites

**First task** — Assess one connector as a paper exercise.

- Use the verified package ownership and dependency map from [ARCH-01](RFC-ARCH-01-ownership-map.md).
- Use the decision on engine versus management responsibilities from [PLATFORM-01](RFC-PLATFORM-01-engine-platform-boundary.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Retain the engine, contracts, Host, Rust and TypeScript SDKs, Plugin SDK and shared
   conformance fixtures together by default. Record separate build and release boundaries
   for connector providers, future clients, charts and optional platform services.
2. Assess one provider against five criteria: a stable documented consumption contract,
   a clean build outside the checkout, independent tests and publication, named maintenance
   and incident ownership, and evidence that release coupling costs more than coordination.
   Include shared fixes and security update propagation in the comparison.
3. Use [component loops](../development/component-loops.md) and affected checks to test
   whether targeted validation solves the pain first. Simulate a downstream consumer
   from a packaged dependency and versioned fixtures without relative source imports.
4. Record retain, independently release in place, or propose extraction in an ADR.
   An extraction proposal must specify issue history, provenance, compatibility windows,
   release sequencing, rollback and who maintains cross-repository CI.

## Acceptance criteria

Trace a provider-only fix and a coordinated contract change through both designs.
Record required repositories, artifacts, test jobs, release ordering and failure recovery.
Reject extraction if it requires private source imports, duplicated canonical schemas
or an unowned compatibility matrix. Publish the decision criteria internally.

## Scope and rollback

This RFC authorizes a decision record only. No remote repository creation, transfer,
history rewrite or publishing. Reconsider the decision when ownership or observed release
cadence materially changes.

## Verification and handoff

Run `bash ./scripts/check.sh docs` for permanent Markdown. Verify every live source
reference and any command or availability claim against the selected revision.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

[ADR 0003](../architecture/adr-0003-keep-one-repository.md) contains the assessment. The Docker provider
meets none of the five criteria, and the repository history has no provider-only change to measure. The
decision is to keep one repository. The record traces a provider-only fix and a shared contract change
through both designs and lists the conditions that reopen the decision.

The assessment was done on paper. No repository was created and no code was moved.

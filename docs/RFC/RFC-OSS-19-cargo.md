# RFC OSS-19 · Qualify six Rust packages for crates.io

**Proposed · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

[The owner check](../../scripts/internal/check_published_packages.py) permits flektor-plugin-sdk, flektor-contracts, flektor-core, flektor-runtime, flektor-host and flektor-sdk. Passing that check proves package selection only. The [Rust quickstart](../getting-started/rust.md) requires a resolvable SDK and its dependencies.

## Starting point

- **First task** — Build a dependency graph from Cargo metadata.
- **Required inputs** — [OSS-16](RFC-OSS-16-baselines.md), [OSS-17](RFC-OSS-17-scope.md), [OSS-18](RFC-OSS-18-versions.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Resolve the actual dependency graph including normal, build and target-specific dependencies from locked Cargo metadata. Derive publication order topologically. Identify unavailable registry dependencies, implicit path-only edges, feature combinations and generated source requirements.
2. Verify name availability and authorized publisher identity separately from package validity. Inspect packaged manifests, licenses, size, generated protobuf code and excluded files. Keep private workspace paths out. Use a disposable local registry to simulate the first dependency chain without actual publication.
3. Install the SDK from a clean external project with the documented runtime and testing features, run the order example and compile an external Plugin SDK example. Check the declared minimum Rust toolchain and pinned development version. Keep internal implementation packages out of introductory installation instructions.
4. Report readiness to the scope owner before freezing the plan. If included, publish only in a separately authorized stage, wait for registry visibility at each edge and compare downloaded bytes with validated packages before dependents. If deferred, keep the reviewed source route explicit and avoid claiming an available crate.

## Acceptance and evidence

Exercise first package failure, delayed index propagation, existing identical version, conflicting bytes and missing generated source. Record six exact package identities and consumer outcomes. A staged local build alone cannot establish public availability.

## Failure and recovery

Stop at the first inconsistent package and reconcile existing public versions individually. Keep backward-compatible versions available. Require owner review for a yank or corrected version. Deferred Rust must never prevent an otherwise approved TypeScript-only verification path.

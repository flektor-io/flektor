# RFC OSS-19 · Qualify six Rust packages for crates.io

**Partially implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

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

## Implementation record (December 2026)

[OSS-17](RFC-OSS-17-scope.md) defers the Cargo channel for 0.1.0. This record qualifies the packages, so the
owner can decide later.

### Packages

The order is linear: each package depends on the ones above it. `cargo package --locked --offline` built and
verified all six on Linux x64 in 2 min 49 s, with its own local registry.

| Order | Package | Files | Compressed |
| --- | --- | --- | --- |
| 1 | `flektor-plugin-sdk` | 44 | 114.5 KiB |
| 2 | `flektor-contracts` | 275 | 721.4 KiB |
| 3 | `flektor-core` | 168 | 551.1 KiB |
| 4 | `flektor-runtime` | 280 | 913.6 KiB |
| 5 | `flektor-host` | 401 | 1.3 MiB |
| 6 | `flektor-sdk` | 129 | 469.8 KiB |

Each archive contains the license and no path of this computer. `flektor-hosting-testkit` is a development
dependency of the Host without a version, so Cargo removes it from the published manifest.

### Clean consumers

Two projects outside the workspace used only the unpacked archives, in a container without a network:

| Consumer | Result |
| --- | --- |
| Order example with `runtime` | `{"orderId":42,"status":"processed"}` |
| Its tests with `testing` | 3 passed |
| Connector example with the Plugin SDK types | Compiled and ran |

### Not covered

- The consumers used Rust 1.100.1. `protoc` was installed in the image, so this run does not prove that a
  consumer can build without it.
- Nothing was published. All six names answered 404 on 2026-12-23. That is not a reservation.

### Owner decision, 2026-12-24

The owner opens the Cargo channel in 0.1.0. `release_state.py reconcile-cargo` now covers a delayed index,
an identical version, different bytes, and a yanked version (`test_release_state`, 17 passed against a local
index). Nothing was published. The same day the six crates joined the first-release scope, which now has 199
public items. The [manual runbook](../releasing/0.1.0-manual-runbook.md#publish-the-cargo-packages) has the
upload steps. `release.yml` keeps no crate publisher: a first publication needs an owner token. A run with
Rust 1.95 is pending.

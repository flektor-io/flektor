# RFC ARCH-04 · Retire unnecessary internal bridges and dependencies

**Proposed · P1 · Rust API and dependency owners**

## Context and problem

The Rust facade exposes a curated API over multiple packages. Rust visibility needed
between packages can exceed the surface intended for consumers. The generated
[hidden bridge inventory](../architecture/hidden-bridges.md) tracks internal modules,
hidden exports and retirement conditions. [Package ownership](../architecture/adr-0001-real-cargo-package-owners.md)
preserves one Rust identity per contract. A hidden item may still be essential to a
different crate, feature, benchmark or generated binding.

## Starting point and prerequisites

**First task** — Classify one hidden bridge and its consumers.

- Use the verified package ownership and dependency map from [ARCH-01](RFC-ARCH-01-ownership-map.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Pick one inventory row. Check direct users, renamed imports, test-only features,
   macros, FFI, generated code and external consumer fixtures. Record why the boundary
   exists, which package owns the behavior and whether an approved replacement exists.
2. Classify it as necessary cross-package contract, public facade, test support,
   transitional shim or unused candidate. Inspect feature-specific dependency trees
   before claiming that removing a re-export removes a dependency.
3. Migrate internal callers to the owning module where dependency direction permits.
   Preserve necessary neutral contracts and avoid facade chains. Remove a bridge only
   after checking published API baselines and complying with deprecation policy.
4. Regenerate the inventory through [its source tool](../../scripts/internal/hidden_bridges.py).
   Measure clean consumer build cost and package surface when changing feature edges.

## Acceptance criteria

Test minimal and maximal relevant profiles, downstream compilation and the specific
benchmark or binding that motivated the bridge. Compare public APIs, type identity,
dependency direction and enabled features. Record why retained rows remain necessary.
A source search with zero matches is insufficient removal evidence.

## Scope and rollback

Restore the original path if a supported consumer loses access. Keep proven seams even
if they increase inventory counts. Exclude speculative trait removal, blanket changes
to dynamic dispatch and dependency additions made only to shorten imports.

## Verification and handoff

For Rust edits run `bash ./scripts/check.sh fast <package>` and focused owner tests
with a positive test count. Select packages from manifests. Check affected consumers
and run API, contract and generated checks when those boundaries change.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

# ADR 0001: Real Cargo package owners

> **Outcome update (2026-12-06):** Implemented by ARCH-01. The six publishable owner packages now
> compile their source directly; the temporary `flektor-domain` and `flektor-ports` facade packages,
> path-based source sharing, and SDK assembler were removed. The comparable consumer-build
> measurement remains deferred as documented in [ARCH-01](../RFC/RFC-ARCH-01-cargo-package-model.md).

**Status:** Accepted 2026-12-06.

## Context

The workspace already has 74 Cargo packages, but most implementation packages are private and the
published Rust SDK is still assembled from their source. `flektor-host-api` is the current compiler
owner for the domain and port sources: its crate root imports `engine/domain/src/mod.rs` and
`engine/ports/src/mod.rs` with `#[path]`, while `flektor-domain` and `flektor-ports` re-export those
types. The SDK assembler plans the source graph, rewrites crate references, and emits the publishable
SDK packages. The reviewed baseline of 4.9 GB peak memory and 57.2 seconds per cold consumer check
was measured on an 18-core machine; it is historical evidence, not a current-host result.

The migration must preserve one Rust type identity for each contract, the curated SDK paths selected
by API-00, serialized and canonical bytes, and the feature profiles selected by SDK-07. The owner
decision remains to publish six packages and retire the source assembler.

## Decision

The published package graph is, in dependency order:

1. `flektor-plugin-sdk`: the existing transport-neutral plugin contract.
2. `flektor-contracts`: canonical domain types, canonicalization, errors, and neutral ports. The
   current domain and registry contracts use types from the plugin SDK, so this order follows the
   actual Cargo dependency edge.
3. `flektor-core`: expressions, application validation and planning, and the extension seam.
4. `flektor-runtime`: deterministic execution, runtime adapters, and durable coordination.
5. `flektor-host`: managed Host, transport, and optional PostgreSQL composition.
6. `flektor-sdk`: the curated consumer facade and feature profiles.

Connectors and optional extensions retain their own packages and are not folded into Core. Their
providers continue to depend on neutral contracts and declared Host capabilities.

### Type identity and compatibility

- There is exactly one definition of each domain and port type. Compatibility crates may re-export
  that type while workspace callers migrate; they must not define wrappers or copies.
- The current canonical domain/port sources move into the contracts owner. Re-export facades remain
  until all workspace and SDK assembly consumers use the canonical owner directly.
- Host-specific egress and TLS helpers stay optional and feature-gated during the transition. They
  must be owned by `flektor-host` before the contracts package is released if they cannot be kept
  transport-neutral without adding a default dependency.
- Public paths kept by API-00 remain available from `flektor-sdk`; moving an implementation package
  does not by itself change an SDK path or a serialized contract.
- Generated SDK outputs and API baselines are regenerated from their declared sources. No generated
  output is edited by hand.

### Migration order and exit conditions

1. Record this ADR and refresh the current source-owner and bridge inventories.
2. Establish the real contracts package and move its canonical sources; keep temporary re-export
   facades where callers have not migrated.
3. Replace source-inclusion crate roots with ordinary module declarations without changing module
   paths or behavior.
4. Merge implementation modules into Core, Runtime, and Host in dependency order. After each merge,
   remove only bridges with no remaining production consumers and update Cargo layer rules.
5. Build each published package independently, preserve the SDK-07 feature matrix, and generate a
   public API baseline for every published crate. Retire the assembler only after the package graph
   and external consumer projects work without it.
6. Keep publication itself under REL-00. This ADR does not authorize a registry upload.
7. Repeat the cold consumer `cargo check` and debug `cargo build` measurements on the same machine,
   toolchain, and profiles as the recorded baseline when that runner is available. Record raw results;
   do not claim a speedup from unlike hosts or incomplete lanes.

## Consequences

- Workspace and SDK callers can migrate incrementally while all contract types converge on one
  owner.
- Temporary facades and assembler compatibility routes remain explicit migration debt and cannot be
  treated as final package boundaries.
- Publication and performance claims remain release gates; local implementation does not imply a
  registry release or a measured improvement.

## References

- [ARCH-01](../RFC/RFC-ARCH-01-cargo-package-model.md)
- [API-00](../RFC/RFC-API-00-evolvable-public-surface.md)
- [SDK-07](../RFC/RFC-SDK-07-feature-profiles-and-authoring-default.md)
- [Hidden bridge inventory](hidden-bridges.md)

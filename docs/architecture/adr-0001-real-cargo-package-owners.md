# ADR 0001: Real Cargo package owners

**Status:** Accepted and implemented in December 2026.

The published SDK now builds from six ordinary Cargo packages. The assembler and the temporary
domain and port facades were removed. Each contract type has one owning package and one Rust type
identity.

In dependency order, the published packages are `flektor-plugin-sdk`, `flektor-contracts`,
`flektor-core`, `flektor-runtime`, `flektor-host`, and `flektor-sdk`. Providers and optional
extensions remain separate packages. See [package ownership](../../ARCHITECTURE.md#cargo-packages-source-modules-and-entry-points)
and the [current compatibility policy](../reference/versioning-policy.md).

The transition preserved contract type ownership, canonical bytes, and the public facade boundary.
Use the current package manifests and public API baselines to verify the present feature profiles.
A comparable before-and-after clean consumer build measurement remains deferred.

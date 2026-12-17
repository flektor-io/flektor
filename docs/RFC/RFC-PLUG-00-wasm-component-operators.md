# RFC PLUG-00: Wasm components as the portable operator sandbox

**Status:** Proposed 2026-11-29. Incubating ring; starts after the first registry release.

**Priority:** **P4** for the comprehensive review series.

**Owners:** `plugins/host` (`wasm` feature), `plugins/api` (WIT contract), `plugins/manager`,
`contracts/1.0.0` (WIT listing), [feature 17](../features/17-plugins.md),
[feature 23](../features/23-security.md). The plugin and security owners review it.

**Source analysis:** [Simplification and extension](../analysis/comprehensive-review/simplification-and-extension.md)
(EX-05), [security review](../analysis/security-review.md).

**Code baseline:** `2834d8f4` (2026-11-29).

**Dependencies:** [ARCH-02](RFC-ARCH-02-support-rings.md); [SEC-00](RFC-SEC-00-security-verification-harness.md)
verification harness; [DUR-01](RFC-DUR-01-connector-effect-safety.md) effect classes; feature 24 for the
WIT contract.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), features 17 and 23, and the WIT status in feature 28. Native sidecar
sandboxing on Linux is unchanged.

## Summary

Production sandboxing is Linux-only (cgroups v2 and Landlock); macOS and Windows make no sandbox claim.
The Wasm component runner and WIT are unsupported in 1.0, although Wasmtime is already an optional
dependency of the plugin host (`wasm` feature) and of the Python provider. Wasm components would give
the same isolation on every platform and let operators be written in any language that targets the
component model.

## Goals and non-goals

Goals:

- A versioned WIT world for operators: invoke, capability calls (egress, secrets by handle, artifacts),
  and telemetry, mapped to the neutral plugin API.
- Resource limits: fuel or epoch interruption, memory caps, and no ambient capabilities.
- Signed component packages through the existing manager and trust roots.

Non-goals:

- Replacing native sidecars or in-process operators.
- Running workflows (not operators) inside Wasm.

## Decided design

### WP1. WIT world and mapping

Define `flektor:operator@0.1.0` and its mapping to `Invocation`, `OperatorOutput`, and capability
callbacks; add it to `contracts/` as incubating.

### WP2. Host runtime

Run components with Wasmtime's component model, per-invocation stores, epoch interruption, memory
limits, and capability imports that route through the Host's egress and secret policies.

### WP3. Packaging and verification

Reuse the plugin package format and signing; verify component digests before instantiation; cache
compiled modules keyed by digest and engine version.

### WP4. Evidence

Escape and limit tests (infinite loop, memory growth, forbidden imports) on Linux, macOS, and Windows
through SEC-00's harness; startup and invocation measurements per PERF-00.

## Validation

- Plugin protocol fixtures, SEC-00 lanes, PERF-00 lanes for Wasm startup.

## Compatibility and performance impact

Opt-in, incubating. Startup cost measured before any claim.

## Risks and mitigations

- **Wasmtime CVEs.** Track advisories in `deny.toml`; pin compatible ranges.

## Rollback

Disable the feature.

## References

- [Plugins](../features/17-plugins.md)
- [Security](../features/23-security.md)

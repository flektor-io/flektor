# Plugin system

This directory separates the public, transport-neutral connector contract from private invocation,
hosting, and package-management concerns. Concrete connector behavior belongs in
[`connectors`](../connectors/), not here.

## Owns

The neutral plugin API, Host-owned plugin runtime, plugin host and package manager modules, and
Linux sandbox.

## Depends on

The engine's extension boundary and neutral connector contracts, with provider behavior supplied
by connector packages.

## Does not own

Workflow semantics, connector-specific provider clients, or application-level workflow policy.

## Modules and dependency direction

| Owner | Responsibility |
| --- | --- |
| [`flektor-plugin-sdk`](api/README.md) | Public package manifests, operator descriptors and handlers, invocation services, execution modes, JSON aliases/digests, and neutral sidecar identity/protocol types. The Rust SDK reexports it as `flektor_sdk::plugins::api`. |
| `flektor-host` (`hosting/src/plugin_runtime/`) | Private selection and dispatch across in-process, sidecar, and Wasm runners, including operator lookup and payload limits. |
| [`flektor-host`](host/) (`hosting/src/plugin_host/`) | Private gRPC sidecar lifecycle, loopback transport, secret/capability mediation, and Wasmtime component hosting. |
| [`flektor-host`](manager/) (`hosting/src/plugin_manager/`) | Private index validation, trust and signatures, permission consent, target selection, installation, recovery, and version pins. |

Linux sidecar enforcement is implemented in
[`plugins/api/src/sandbox_linux.rs`](api/src/sandbox_linux.rs) and described in the
[Linux plugin sandbox guide](../docs/features/35-linux-plugin-sandbox.md). The SDK includes its source
behind a private path module. `flektor-host` consumes its safe `PreparedEnforcement` and
`Generation` API, keeping Linux syscalls and `unsafe` outside the host.

```text
types <- plugin API <- Host plugin runtime <- Host plugin host
                              \- Host plugin manager
plugin API <- connectors
```

The plugin SDK must not depend on Core, Host API, runtime, application, hosting, Wasmtime, or SQLx.
Its default feature set is empty; async, client, provider, server, transport, and JSON Schema helpers
are explicit features. The runtime and host remain generic over connector packages, and none of
these crates may depend on an official connector.

## Invocation flow

A connector supplies a validated package manifest and operator definitions through the API. The
runtime normalizes an operation kind, enforces its configured serialized input limit, and delegates
to a selected runner. The host implements sidecar or Wasm execution and mediates host capabilities.
Package discovery and installation are a separate manager concern and do not execute operators.

Preserve cancellation, deadlines, resource limits, capability and secret scoping, backend/manifest
agreement, and structured operator errors across those hand-offs.

## Compatibility-sensitive contracts

Treat `flektor.plugin.v1`, WIT package `flektor:node@1.0.0`, package/index schemas, permission
fingerprints, artifact digests, and execution-mode declarations as contracts. A change that merely
compiles can still break a sidecar, component, installed package, or SDK feature.

## Extending the system

- Add provider-specific operators to a connector package, not to the generic host or runtime.
- Add neutral capabilities to the plugin API only when multiple implementations can use the
  contract without importing engine types.
- Add a runner or transport by implementing the existing runtime/host boundary before changing
  package descriptors.
- Keep archive verification, consent, and atomic installation in the manager.

Test API compatibility in `api/tests/`, host interoperability in `hosting/tests/`, and focused
runtime or manager invariants beside their implementation. Run the owning package tests during iteration
and, from the repository root, `./scripts/check.sh` before finishing.

## Related documentation

- [Plugin API](api/README.md)
- [Plugin host](host/README.md)
- [Plugin manager](manager/README.md)
- [Linux plugin sandbox](../docs/features/35-linux-plugin-sandbox.md)
- [Plugin trust model](../docs/security/plugin-trust-model.md)
- [Official connectors](../connectors/README.md)
- [Repository architecture](../ARCHITECTURE.md)
- [Compatibility](../docs/features/24-versioning-compatibility-and-contracts.md)

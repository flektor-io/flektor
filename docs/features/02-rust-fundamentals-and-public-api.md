<a id="fundamentos-de-rust-y-api-pública"></a>
# Rust fundamentals and public API

<a id="resumen"></a>
## Summary

The Rust product has six publishable Cargo packages: `flektor-contracts`, `flektor-plugin-sdk`,
`flektor-core`, `flektor-runtime`, `flektor-host`, and `flektor-sdk`. Each is built and packaged
directly from its owner manifest. The SDK is the curated application facade; `flektor-core` owns the
host-free kernel interpreter, exposed through the SDK's optional `kernel` feature. The canonical
domain and Host-port sources are owned by `flektor-contracts` under `engine/host-api`.

The SDK's default feature is `authoring`, which provides Graph authoring and validation. `runtime`
adds the local managed Host and `Flektor::create`; `client` adds authenticated remote connection via
`Flektor::connect`; `server` adds HTTP ingress. Other opt-in features provide PostgreSQL, Code,
plugins, test sessions, protocol, egress, and metrics. The `kernel` feature exposes host-free
interpretation without starting a Host or performing external I/O. Low-level feature switches remain
available for workspace compositions, but the supported downstream API is the documented SDK
surface and the six published owner crates.

The TypeScript SDK uses a schema-versioned Core runtime manifest; local `create` resolves the
declared runtime profile and verifies its target-specific release asset before loading it. Rust
builds its own target directly. See [the native bridge distribution](33-native-core-bridge.md#distribución-y-matriz-de-targets).
The TypeScript SDK carries only a schema-3 Core runtime manifest; local `create` resolves the single
`runtime` profile declared by the component project and verifies its target-specific release asset
before loading it. Rust compiles Core for its own target and does not download the Core bridge. See
[the native bridge distribution](33-native-core-bridge.md#distribución-y-matriz-de-targets).

<a id="capas-de-producto"></a>
## Product layers

Flektor has three product layers. Rust is the authoritative engine: it owns workflow semantics,
deterministic transitions, persistence, journals, scheduling, retries, replay, fencing, durable
activation, and contract negotiation. The published SDKs are Rust and TypeScript. Hosts and packages
provide storage, durable authorities, providers, secrets, egress, plugins, and deployment policy.

The TypeScript SDK can author JSON and YAML documents, use the authenticated engine protocol, and
run workers or plugin hosts; it does not implement an independent durable runtime.
`SimulationRuntime` and equivalents are non-normative test tools. The private Core native
library (bridge, [33](33-native-core-bridge.md)) is an engine artifact loaded by the TypeScript
SDK. `flektor-sdk` exposes the Rust `Flektor` session: `create().await` starts a
managed stateless session and `connect(connection).await` connects to an existing Host. Both return
the same type; the builder configures managed Host options and composition. PostgreSQL is the only durable Host backend; it is not mounted unless the Host selects the `postgres` feature.

<a id="api-de-rust"></a>
## Rust API

| Package | Owner | Responsibility |
| --- | --- | --- |
| `flektor-contracts` | `engine/host-api/` | Canonical workflow model, serialization, errors, and Host ports. |
| `flektor-plugin-sdk` | `plugins/api/` | Neutral plugin and connector contracts, schemas, and digests. |
| `flektor-core` | `engine/core/` | Expressions, authoring validation, planning, operators, and host-free kernel. |
| `flektor-runtime` | `engine/runtime/` | Deterministic execution, adapters, scheduling, replay, and durable coordination. |
| `flektor-host` | `hosting/` | Host composition, transport, plugin hosting, and PostgreSQL integration. |
| `flektor-sdk` | `sdk/rust/` | Curated Rust authoring, session, runtime, and optional integration API. |

Host-derived authoring profile options and `FlektorBuilder` require `runtime`. `Flektor::connect`
requires `client` or the lower-level `protocol` feature. `Flektor::create` is absent unless
`runtime` is enabled. The authoring default retains manually assembled profiles and offline
validation.

The release workflow checks all six Rust packages and packages each manifest directly. It validates
the documented SDK feature profiles and maintains a public API snapshot for every published Rust
package; package counts from the retired assembled manifest are no longer current evidence.

Rust 2024 and Cargo resolver 3 are required. The declared MSRV is Rust 1.95.0, and the usual/CI
toolchain is 1.100.1 with `rustfmt`, Clippy, and the `wasm32-unknown-unknown` target. Tokio is the
internal async runtime. `OperatorHandler::invoke` is async through `async-trait`; handlers must be
`Send + Sync` and receive an `Invocation` by value, sharing its services through `Arc`.

Errors follow two conventions: `serde_json::Result` for type helpers, and
`OperatorError { code, message, retryable, details }` for connectors. The private Core retains
`CoreError` until the boundary, where it converts it to `FlektorError` or wire format.

<a id="ejemplo-mínimo-compilable-valores-publicados"></a>
## Minimal compilable example: published values

```rust
use flektor_sdk::plugins::api::{JsonMap, sha256_hex, sha256_json};
use serde_json::json;

fn main() -> Result<(), serde_json::Error> {
    let value = json!({"order": 42, "approved": true});
    let _: JsonMap = value.as_object().cloned().unwrap_or_default();
    assert_eq!(sha256_hex(b"abc").len(), 64);
    println!("{}", sha256_json(&value)?);
    Ok(())
}
```

<a id="ejemplo-mínimo-compilable-handler-de-plugin"></a>
## Minimal compilable example: plugin handler

```rust
use async_trait::async_trait;
use flektor_sdk::plugins::api::{Invocation, OperatorError, OperatorHandler, OperatorOutput};

struct Echo;

#[async_trait]
impl OperatorHandler for Echo {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        Ok(OperatorOutput { output: invocation.input, ..Default::default() })
    }
}
```

This is the same contract exercised by `EchoHandler` in the crate tests. Registering that handler
in a Host requires the SDK's documented infrastructure and composition; the example does not
configure a runtime by itself.

<a id="compatibilidad-y-limitaciones"></a>
## Compatibility and limitations

`flektor_sdk::code::host::CodeWorkflowDefinition::builder` is available only with
`--features code` and defines an implementation owned by the Code extension. It does not create a
`WorkflowDocument`, add `core.code` to the Graph model, or compile a Rust AST into a static graph.
Graph uses `Workflow::from_yaml` and the document helpers; both modules share `WorkflowRef` and
registration through the `Flektor` session.

Traits, defaults, enum variants, serialized names, and limits in the plugin SDK and SDK are SemVer
surfaces with baselines in `api/public-api/flektor-plugin-sdk` and `api/public-api/flektor-sdk`.
SDK baselines expand dependency-owned reexports into their item shapes, so changes to public fields,
variants, methods, and implementations are visible. Host contract types incorporated into the SDK
are covered by the SDK baseline. The Core bridge ABI remains recorded in the versioned contract
baseline. Public dependency types that remain in SDK signatures, including `futures_core` streams
and `chrono` timestamps, are part of these snapshots and evolve with the Flektor API policy.
Transport errors use an opaque SDK wrapper; their `Display`/`Debug` output is redacted, while callers
can explicitly inspect `Error::source`.

Published Rust structs and enums are non-exhaustive so downstream code can tolerate additive
variants and fields. `DynOperator` and `FlektorRuntimeOperators` are sealed because the SDK owns
their implementations; `Operator`, `OperatorHandler`, `ConnectorPackage`, and documented store
ports remain extension points. `HostOptions` uses a validating builder over listener, limits,
storage, security, plugins, audit, and cache groups while retaining the flat serialized option
shape. The documented SDK paths are the supported application API. Doc-hidden implementation
re-exports are not stable downstream routes.

<a id="código-fuente-y-tests-relacionados"></a>
## Related source code and tests

- `plugins/api/src/api/types.rs`, `plugins/api/src/api/neutral/`, and
  `plugins/api/src/api/plugin_protocol.rs`: canonical plugin contract, aliases, and digest helpers.
- `engine/host-api/src/lib.rs`: published `flektor-contracts` owner for canonical domain and Host-port sources.
- `sdk/rust/tests/plugin_api_surface.rs`: consumption through the SDK's public path.
- `sdk/rust/src/README.md`, `sdk/README.md`, and the TypeScript SDK README: published product
  boundary. `sdk/typescript/scripts/check-architecture.ts` and
  `scripts/tests/test_remote_sdk_readmes.py` check TypeScript production-embedding claims.
- `contracts/1.0.0/sdk-capability-matrix.json`: normative `required` / `Rust-only` /
  `optional` / `not-applicable` / `planned` rows for the Rust and TypeScript 1.0 SDKs.
  `contracts/1.0.0/fixtures/worker-protocol.json` covers lease, cancel, reconnect, stale-stream,
  and BlobRef. The generic TypeScript worker is `ProtocolWorker` in `@flektor-io/sdk`; NestJS
  remains an optional integration.
- `Cargo.toml`, `rust-toolchain.toml`, [`README.md`](../../README.md) y
  [`scripts/README.md`](../../scripts/README.md): toolchain and validation.

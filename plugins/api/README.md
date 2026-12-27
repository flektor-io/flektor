# Plugin SDK

`flektor-plugin-sdk` is the public, transport-neutral contract used by connector authors and
Flektor's plugin infrastructure. `plugins/api` is its canonical Cargo package owner. `flektor-sdk`
depends on this package and reexports it at `flektor_sdk::plugins::api`; it does not absorb a second
copy of the contract. A plugin can depend only on this crate without importing Host or engine
implementation types. Follow the [release checklist](../../docs/releasing/README.md) for registry publication.

## Public surface

The crate exposes:

- package identity, namespace, version, permissions, services, capabilities, and resource limits;
- operator descriptors, registrations, configuration validation, handlers, invocations, outputs,
  and structured `OperatorError` values;
- `TypedOperator` and `TypedHandler` for typed Rust authoring with path-aware input diagnostics;
- in-process, gRPC, Wasm, and external backend descriptors;
- host-provided secret, resource, artifact, telemetry, capability, cancellation, and deadline
  services;
- shared data-provider identity, retry, error, redaction, secret-handle, cancellation, budget, and
  bounded-result contracts;
- neutral `flektor.plugin.v1` identity and sidecar manifest types.

The `api/neutral` module owns these Rust contracts. `api/plugin_protocol` owns the
transport-neutral sidecar identity types. The crate also exposes public JSON aliases and digest helpers
(`JsonObject`, `JsonMap`, `sha256_hex`, `sha256_json`).

Every `OperatorDescriptor` must declare an effect class. Configuration-selected classes use
`effectFrom` and an exhaustive `effectVariants` mapping for the configuration field's enum values.
The engine includes this declaration in the operator execution identity and supplies
`Invocation.idempotency_key` on every activation. The key is stable across retries and redelivery of
that activation; the package contract does not claim exactly-once external effects.

The default feature set is empty. `json-schema` validates the bounded profile, and
`json-schema-derive` adds optional Schemars-derived schemas for typed operators. The
`plugin-manager`, `plugin-host`, and `protocol` features are internal integration points used by
the published SDK and do not install those runtimes. The `json-schema` feature uses the bounded
`regex-lite` engine; patterns are limited to 512 bytes by default and invalid expressions retain the stable
`invalid_schema` diagnostic. Its regular-expression syntax is intentionally smaller than the full
Unicode-aware Rust `regex` syntax. In particular, Unicode property escapes such as `\p{Letter}` are
not supported.

Transport clients, Wasmtime, process supervision, package installation, and concrete connectors
are non-responsibilities. They belong to sibling plugin crates or `connectors`.

## Invariants

Use the existing constructors and `validate` methods. Package versions must be semantic versions;
namespaces are lowercase ASCII and `flektor.core` is reserved; operator kinds are uppercase and
namespaced; operators are unique; declared execution modes must agree with their backends and
handlers; services, capabilities, and permissions cannot contain empty identifiers; and digests
use canonical lowercase `sha256:` form.

Keep invocation failures structured. Connector code should check the supplied cancellation and
deadline context and use host services rather than acquiring secrets or resources out of band.
CancellationContext clones share one monotonic cancellation state. Serialized names, defaults,
limits, trait requirements, and enum variants are part of the public compatibility surface.

Data connectors use the neutral `WriteIdentity`, per-operation `RetryPolicy`, `DataErrorClass`,
`DataProviderLimits`, and `BoundedResult` contracts. Host adapters own execution ceilings and
secret resolution; connector documents carry `@secret.NAME` handles rather than credentials.

## Extending and testing

Add a contract here only when it is provider- and transport-neutral. Prefer additive methods with
defaults over new required trait methods, and avoid exposing an engine-private type from a public
signature. A new capability must define its identifier, permission/limit behavior, failure shape,
and host mediation before implementations adopt it.

Unit tests live beside `api/neutral` and `api/plugin_protocol`; public contract tests live in
`plugins/api/tests/`.

```sh
./scripts/check.sh fast flektor-plugin-sdk --features json-schema
cargo test -p flektor-plugin-sdk --all-features --locked
python3 scripts/internal/check_single_rust_package.py
```

## Related documentation

- [Plugin system](../README.md)
- [Plugin host](../../plugins/host/README.md)
- [Official connectors](../../connectors/README.md)
- [Compatibility](../../docs/features/24-versioning-compatibility-and-contracts.md)
- [Repository architecture](../../ARCHITECTURE.md)

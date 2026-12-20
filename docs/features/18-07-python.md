<a id="conector-pythonwasm"></a>
# Python/Wasm connector

<a id="resumen"></a>
## Summary

`flektor-python` declares `FLEKTOR.PYTHON:RUN` and `PythonConfig`. Its default provider forwards the
capability to the Host. An opt-in Rust Host profile can instead register digest-pinned Wasm modules
that implement the `flektor.python.abi/v1` JSON interface. This runs compiled Wasm functions; it
does not run arbitrary CPython or install Python packages. The configured Wasm provider is
operational; capability forwarding remains available when the profile selects that mode.

The Rust SDK's opt-in `python` feature implies `host` so profile-selected Wasm providers use the
durable external-execution reservation bridge during Host composition.

<a id="ejemplo-de-uso"></a>
## Usage example

Workflows reference a registered function by `functionId`; they cannot select a module path or
digest:

```json
{
  "id": "addOne",
  "operation": "FLEKTOR.PYTHON:RUN",
  "input": {
    "functionId": "add-one",
    "input": { "value": 2 }
  }
}
```

The registration is Host-owned under the `flektor-python` package's `providerSettings`. It binds a
`scopeKey` and `functionId` to an allowlisted relative module path, SHA-256 digest, ABI export, and
resource limits. The Host reads the module at startup, checks the digest, and rejects duplicate
registrations. The outer connector profile must use version `1.1.0` to carry provider settings;
the nested Python settings have their own `contractVersion`.

Rust callers set `ConnectorProfile.provider_settings` directly and use contract version `1.1.0`.
The public field is an intentional source change before Flektor 1.0 is published; the package
version remains `1.0.0`. `HostConfigNormalizer::normalize` and `FlektorBuilder` preserve the same
package-scoped `providerSettings` JSON shape through Host startup. The Rust SDK Host does not build
the Python provider from them: the provider that the caller registers with
`HostComposition::register_connector_provider` reads them through
`ConnectorProviderContext::provider_settings("flektor-python")`, and settings that no registered
provider reads fail the build with `INVALID_HOST_COMPOSITION`.

The v1 ABI accepts and returns JSON. It has no Host imports, WASI, network, filesystem access, wall
clock, or randomness. An import is rejected before execution. Per-function memory, fuel, table,
input, output, timeout, module-size, and stack limits may lower the Wasm defaults, never raise them.
Cancellation interrupts execution, and each invocation receives a fresh Wasm instance.

<a id="evidencia"></a>
## Evidence and status

The provider tests execute checked-in Wasm fixtures for valid calls, registration conflicts, digest
and export failures, rejected imports, resource limits, cancellation, restart isolation, output
validation, and redaction. The startup campaign is recorded in; its reservation fixture is a no-op,
so those numbers measure Wasm registration and first-call cost, not durable Host reservation.

`connector-status.json` marks the configured Wasm profile `operational` after the external
execution, provider-fault, redaction, and coverage checks pass. The capability-forwarding path
remains an explicit fallback for profiles without Wasm settings. Promotion tests live in
`connectors/python/provider/tests/promotion.rs`.

<a id="fuentes"></a>
## Sources

- `connectors/python/provider/src/{provider,registry,wasm}.rs`: profile parsing, registration,
  digest verification, Wasm ABI, limits, and execution.
- `engine/host-api/src/ports/external_execution_reservation.rs` and
  `hosting/src/external_execution.rs`: Host reservation seam.
- `sdk/rust/src/runtime/builder.rs`: opt-in profile composition.
- `connectors/python/provider/src/registry.rs` and `connectors/python/provider/tests/promotion.rs`:
  fixture and provider execution tests; `sdk/rust/src/runtime/builder/tests.rs` checks profile
  selection.
- `infrastructure/storage/postgres/tests/external_execution_journal.rs`: PostgreSQL external
  invocation journal persistence and recovery coverage.

## First-party release package

The private Cargo package `flektor-connector-python-provider` builds `flektor-python-sidecar` for the targets declared for this package in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The release build uses `default features`. Its `--flektor-package-metadata` mode supplies the provider-owned manifest for packaging and does not change normal sidecar execution. The package matrix and release evidence are tracked in.

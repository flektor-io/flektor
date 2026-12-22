# Telemetry exporters

This private workspace package implements optional stdout JSON and OTLP/HTTP JSON sinks against
the ports owned by `flektor-contracts`. Its `telemetry-stdout` and `telemetry-otlp` features are
disabled by default. The package is a separate Cargo dependency; it is not assembled into the
Rust SDK. The loopback application composes OTLP export in
[`apps/loopback/src/otlp.rs`](../../apps/loopback/src/otlp.rs).

Implementation and unit tests live under [`src/`](src/). The OTLP fixture is
[`tests/fixtures/otlp-traces-v1.json`](tests/fixtures/otlp-traces-v1.json). For package validation,
run from the repository root:

```sh
./scripts/check.sh fast flektor-infrastructure-telemetry
cargo test -p flektor-infrastructure-telemetry --all-features --locked
```

See the [operations guide](../../docs/operations/telemetry-export.md) for exporter behavior. Its
SDK composition and test commands require reconciliation with the current package ownership.

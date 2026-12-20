# Telemetry exporters

This private infrastructure crate supplies optional Rust SDK sinks for stdout JSON and OTLP/HTTP
JSON. The package is embedded into the published `flektor-sdk` by the SDK assembler.

The `telemetry-stdout` and `telemetry-otlp` Cargo features are disabled by default. Stdout uses
only existing dependencies. OTLP reuses the optional `reqwest` dependency and the existing
`metrics` feature. Queues are bounded, exporter tasks are registered as Host lifecycle resources,
and sensitive fields are redacted before output.

The implementation and its unit tests are in `src/{lib,stdout,otlp,metrics}.rs`. The crate depends
on `flektor-domain` and `flektor-ports`; SDK composition remains in the SDK package. The public
surface is `flektor_sdk::telemetry_export` and `HostComposition::telemetry`. The stdout
example is `examples/telemetry_stdout.rs`; the Docker collector integration and its configuration
are `tests/otlp_collector.rs` and `tests/fixtures/otlp-collector.yaml`. The integration test is
ignored by default and still requires a successful Docker daemon run.

Focused validation:

```sh
./scripts/check.sh fast flektor-sdk --no-default-features --features telemetry-stdout
./scripts/check.sh fast flektor-sdk --features telemetry-otlp,protocol,http
cargo test -p flektor-infrastructure-telemetry --all-features --locked
./scripts/check.sh api
./scripts/check.sh dependencies
./scripts/check.sh generated
./scripts/check.sh
```

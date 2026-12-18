# Telemetry exporter operations

The Rust SDK exposes optional stdout JSON and OTLP/HTTP JSON profiles through
`flektor_sdk::telemetry_export`. Both Cargo features are disabled by default. Applications select a
profile, attach its `TelemetrySinks` to `HostComposition`, and let Host shutdown drain the bounded
export queues.

## OTLP collector configuration

`OtlpOptions` accepts an `http` or `https` collector base URL, secret-wrapped headers, resource
attributes, request timeout, queue capacity, batch size, and metrics interval. The default service
identity is `flektor`; user resource attributes are additive. The SDK exporter is application-owned
egress and does not use the Host connector egress policy. Do not place credentials in the endpoint.
`SecretString` and the options formatter redact endpoint and resource details, and request failures
do not include response bodies or headers.

The exporter sends OTLP/HTTP JSON to `/v1/traces`, `/v1/metrics`, and `/v1/logs`. Queues are bounded
per signal; when one fills, the newest record is dropped and counted. HTTP failures are retried up
to three times with bounded exponential backoff. Metrics use cumulative temporality and fixed
histogram buckets. Span start and end times are derived from receipt time and the optional
`duration_ms` attribute because the current span contract has no timestamps.

## Local verification

The ignored Docker integration test is `tests/otlp_collector.rs`; its pinned collector configuration
is `tests/fixtures/otlp-collector.yaml`. Run it with:

```sh
cargo test -p flektor-sdk --features telemetry-otlp,protocol,http --test otlp_collector --locked -- --ignored
```

For stdout-only setup, see `examples/telemetry_stdout.rs`. The feature and compatibility contract is
documented in `docs/features/22-observability-and-debugging.md` and
`docs/features/24-versioning-compatibility-and-contracts.md`.

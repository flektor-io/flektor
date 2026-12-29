# Telemetry exporter operations

Flektor has two exporter profiles: stdout JSON and OTLP/HTTP JSON. The private workspace package
`flektor-infrastructure-telemetry` implements both. The published Rust SDK does not include it.

- **Managed Host.** The `service` build composes the OTLP profile. Set `observability.otlp` in the
  Host options; [configuration](../features/21-configuration-and-deployment.md) lists the keys. The
  Host drains the bounded export queues when it shuts down. The `runtime` build rejects these options.
- **Rust embedder.** Implement the `LogSink`, `RuntimeEventSink`, `TelemetrySpanSink`, and
  `MetricsSink` ports, and pass them to `RuntimeBuilder::with_observability`.
- **Stdout JSON.** No shipped application composes this profile. It is available to workspace code
  through the `telemetry-stdout` feature.

## OTLP collector configuration

`OtlpOptions` accepts an `http` or `https` collector base URL, secret-wrapped headers, resource
attributes, request timeout, queue capacity, batch size, and metrics interval. The default service
identity is `flektor`; user resource attributes are additive. The exporter is application-owned
egress and does not use the Host connector egress policy. Do not place credentials in the endpoint.
`SecretString` and the options formatter redact endpoint and resource details, and request failures
do not include response bodies or headers.

The exporter sends OTLP/HTTP JSON to `/v1/traces`, `/v1/metrics`, and `/v1/logs`. Queues are bounded
per signal; when one fills, the newest record is dropped and counted. HTTP failures are retried up
to three times with bounded exponential backoff. Metrics use cumulative temporality and fixed
histogram buckets. Span start and end times are derived from receipt time and the optional
`duration_ms` attribute because the current span contract has no timestamps.

## Local verification

The ignored Docker integration test is `infrastructure/telemetry/tests/otlp_collector.rs`. It sends
one span, metric, and log to the collector image pinned in the test, and reads them back from the
collector output. The manual `Telemetry nightly` workflow runs it. To run it locally:

```sh
cargo test -p flektor-infrastructure-telemetry --features telemetry-otlp --test otlp_collector --locked -- --ignored
```

[Observability](../features/22-observability-and-debugging.md) documents the record formats, limits,
and event profiles.

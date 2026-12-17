# OPS-02: Fewer exported telemetry records with the same facts

**Outcome:** Implemented.

**Context:** When the OTLP exporter's log signal is enabled, the Host composition installs the event sink beside the log sink, and every RuntimeEvent becomes one OTLP log record. A durable execution of N executed nodes produces about 2 + 2N lifecycle records plus retries and waits. Each record carries little: the body is the event type and a few attributes. By policy the encoders write no execution, node, or invocation identifier; records correlate through the trace identifier (derived from the execution…

**Decision:** Retain the identifier policy. Add attempt and timing facts to node completion events and an opt-in terminal summary. Offer Full, Lifecycle and Summary export profiles, a minimum workflow log level and optional OTLP gzip encoding. See the [measurement](../../analysis/measurements/2026-12-15-ops-02-telemetry-volume.md) and [observability guide](../../features/22-observability-and-debugging.md).

**Evidence:** A local OTLP collector measured eight workflows on both memory and PostgreSQL Hosts. Reconstruction, record splitting, log filtering and gzip have focused tests. The repository suite, contract suite and package checks passed.

**Consequences:** Full remains the default. Compact profiles trade individual records for larger completion or summary records; summary events must be enabled to retain node facts. Gzip reduces wire bytes, not record count.

**Source:** [`docs/RFC/RFC-OPS-02-telemetry-record-volume.md`](../../RFC/RFC-OPS-02-telemetry-record-volume.md). **Related commit:** ["154c4aceb70a"](https://github.com/flektor-io/flektor/commit/154c4aceb70a2eddbd5bcd543cc6b1a43d07a826).

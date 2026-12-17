# DBG-00: Execution diagnosis

**Outcome:** Implemented.

**Context:** Explaining one retried failure takes four reads over three record shapes: the result error, the timeline, the trace, and the snapshot. The trace has timings per attempt but not the error, skip reason, or compensation link, which live in the snapshot. No surface records what a node received: outputs are captured only when include_node_outputs was set at start, and resolved input is never stored. On the default stateless Host a finished execution is purged, so only the returned result remains.…

**Decision:** **Implemented (2026-11-17):** WP1–WP8 are in code commit `1c41178`. The trace carries attempt errors, retry decisions, skip and compensation links, suspension data, and budgeted redacted failed-attempt input. Readiness, capture control, CLI diagnosis, Rust and TypeScript SDK methods, bounded stateless terminal retention, development stderr logs, and conditional W3C trace correlation are implemented. The additive `trace_id` protobuf field is field 6. Prior focused tests passed 25 tests across 13 Rust and TypeScript commands. Current diagnosis and readiness protocol tests pass 2/2; a PostgreSQL test passes six failed-input payload measurements. Exact-SHA API, protobuf, full-suite, and TypeScript-Wasm CI evidence remains pending.

**Evidence:** On macOS ARM64, the diagnosis baseline and readiness RPC tests pass (2/2). The PostgreSQL failed-attempt-input lane passed one test and emitted six measurements across 1,024, 65,536, and 262,000 byte repeated-`x` inputs with capture disabled/enabled. Captured input increased stored view/event JSON by 22/27 bytes, 1,031/1,079 bytes, and 3,287/3,305 bytes respectively. These single-run, compressible-fixture byte counts make no latency claim. The fixture confirms that failed-attempt input is persisted with its capture status; exact-SHA API, protobuf, full-suite, and TypeScript-Wasm CI evidence remains pending.

**Consequences:** Adds fields to trace JSON and persisted attempt records, two RPCs, CLI commands, limits keys, and a default sink in development composition. The recorded payload measurement is limited to a local compressible fixture and makes no general latency or production capacity claim. The readiness query evaluates one compiled plan per call and must not hold runtime locks across awaits.

**Source:** [`docs/RFC/RFC-DBG-00-execution-diagnosis.md`](../../RFC/RFC-DBG-00-execution-diagnosis.md). **Related commit:** ["1c41178bfb51"](https://github.com/flektor-io/flektor/commit/1c41178bfb519c93bae6269f0c4053e4f08846eb).

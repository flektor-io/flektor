# TYPE-00: Typed identifiers, control payloads, and execution state keys

**Outcome:** Implemented.

**Context:** Identifiers were plain String values (execution_id, run_id, invocation_id, node ids, definition_hash, and transition_id). ExecutionRef validated in new() but derived Default, so an invalid value was representable. Engine-owned control metadata traveled in JSON maps read by string key, and ExecutionView.state stored claims, saga steps, subscriptions, promises, extension state, and lifecycle markers as untyped JSON beside typed fields.

**Decision:** **WP1 — complete (2026-12-05).** Added the six identifier newtypes backed by Arc<str>, migrated execution references, jobs, node references, execution views, ports, adapters, runtime, hosting, PostgreSQL storage, and transport. ExecutionRef no longer implements Default; the SDK uses an explicit unassigned() placeholder that fails validation until assigned. The Rust API change is recorded in the pre-release API baselines; the public SDK re-exports the identifiers used by ExecutionRef fields. **WP2 — complete (2026-12-05).** Added typed StreamDelivery metadata to wake jobs. Custom serde preserves the existing nested event object and field names. Incomplete or invalid legacy triples stay in the raw event map so historical payloads remain readable. **WP3…

**Evidence:** Focused identifier, state-field, placeholder, state-map, stream-delivery, runtime wake, and adapter tests passed (21 tests across the focused commands; see the closing commit report for command results). Runtime, PostgreSQL storage, SDK, direct runtime campaign, and loopback testing-feature library checks passed. Adapter tests compiled the migrated fixtures and passed their focused snapshot and wake cases. Rust API baselines and the generated SDK session inventory were regenerated from the SDK sources. ./scripts/check.sh api reaches the public API guard, which fails because cargo-public-api modifies Cargo.lock; the guard restores the lockfile and refuses the result. Contract bundle generation, ownership and digest checks, 32 Python contract…

**Consequences:** Wire and persisted formats unchanged; Rust signatures change. Identifier clones become reference-count increments; string-key lookups on the hot path disappear.

**Source:** [`docs/RFC/RFC-TYPE-00-typed-identifiers-and-engine-payloads.md`](../../RFC/RFC-TYPE-00-typed-identifiers-and-engine-payloads.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).

# ERR-00: Layered, structured error types

**Outcome:** Implemented.

**Context:** At the review baseline, CoreError had 138 variants covering domain validation, schedules, deployment builds, migrations, queues, storage, adapters, and authorization; 17 carried an untyped String (PolicyRejected, InvalidCommand, Store, Queue, Message, ...). The baseline also contained about 200 non-test functions returning Result<_, String>, mostly in transport, hosting, apps/loopback, sdk/rust, and engine/domain. Operator error-code spelling was inconsistent ("operator_backend_unavailable" next to "FLEKTOR.SECRET.UNAVAILABLE").

**Decision:** **WP1:** The non-exhaustive Rust SDK FlektorError exposes catalog-backed code(), category(), retryable(), terminal(), and pausable() accessors alongside its existing description and recommended action. Retirement of the SDK-root CoreError re-export belongs to API-00 WP1, which curates the complete public facade and its baseline. **WP2:** The 17 tuple String payloads in CoreError now use named fields; virtual queue failures use a subsystem enum. Repeat and circuit-breaker validation, patches, readiness formulas, workflow and source-binding records, tool pins, owner keys, template expansion, and JSON Patch now expose typed errors. Their established redacted display messages and wire classifications are retained. **WP3:** The checker inventories production function signatures returning Result<_, String>, masks…

**Evidence:** ./scripts/check.sh docs and ./scripts/check.sh api passed on the final edits. The API snapshots were regenerated through sync_generated.sh --write --only api and matched the API suite. A workspace cargo check --locked --quiet passed earlier in implementation; final touched Rust crates compiled through the focused test runs below. The error-message checker unit suite passed 15 tests; targeted operator-code and string-boundary policy checks passed with all 178 retained signatures matching the allowlist. Focused application and connector tests passed 31 tests, and the loopback contract-documentation test passed 11 tests. The broader Host API library run passed 1,543 of 1,555 tests; 12 failures were in…

**Consequences:** Rust type changes are breaking for unpublished internals only; serialized errors are unchanged.

**Source:** [`docs/RFC/RFC-ERR-00-layered-error-model.md`](../../RFC/RFC-ERR-00-layered-error-model.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).

# DUR-01: Connector effect safety contract

**Outcome:** Implemented.

**Context:** After an external effect succeeds and before its result transition commits, a process or claim loss makes the engine invoke the activity again. Whether that repeats the effect depends on the provider. Today each connector answers differently and in its own vocabulary: HTTP has retrySafety (safe, idempotent_key, never) and idempotencyKey as authoring validations, SQL has writeIdempotency (unsafe, ledger), the data plane uses a durable load ledger, and Shell states that commands "are not idempotent by default". Nothing tells a workflow…

**Decision:** implemented 2026-11-22. Effect declarations, engine-owned retry-stable effect keys, registration and SDK preflight diagnostics, first-party connector adoption, redelivery coverage, and the generated connector table are complete. API, generated, and docs checks passed. The full check still stops at existing architecture findings; contracts reaches a pre-existing TypeScript file-size violation in expressions.generated.ts.

**Evidence:** This RFC gives every operation one declared effect class, defines the stable key passed to providers, rejects at registration a retry policy on an operation that cannot tolerate it unless the author acknowledges it, and generates the per-connector table.

**Consequences:** Adds a required descriptor field, a node field, a diagnostic code, and a stable key definition; removes two connector-specific fields; changes operator identity digests and therefore execution pins. All are acceptable before publication. Validation adds one descriptor lookup per node at registration. The effect key is computed once per activation from values already present.

**Source:** [`docs/RFC/RFC-DUR-01-connector-effect-safety.md`](../../RFC/RFC-DUR-01-connector-effect-safety.md). **Related commit:** ["360d36c10eb3"](https://github.com/flektor-io/flektor/commit/360d36c10eb3df15427591b40e4fd030a86a81e6).

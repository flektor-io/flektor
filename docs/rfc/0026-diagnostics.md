# RFC 0026 — Error contracts, scope and observability

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0013](0013-host-composition.md), [RFC 0015](0015-control-recovery.md), [RFC 0018](0018-remote-adapters.md)

## Evidence and ownership

Duplicate names escape as TypeError and an incomplete queue can throw Error. A misspelled auxiliary
previously surfaced as an opaque store startup error. Rust has host-string and missing-response
cases. The integrated release adds built-in debug records and changes RuntimeEvent fields. A useful
diagnostic needs a stable classification without exposing workflow inputs.

- [sdk/typescript/packages/core/src/errors.ts](../../sdk/typescript/packages/core/src/errors.ts)
- [sdk/typescript/packages/sdk/src/adapter-bundle.ts](../../sdk/typescript/packages/sdk/src/adapter-bundle.ts)
- [sdk/typescript/packages/runtime/src/adapter-composition.ts](../../sdk/typescript/packages/runtime/src/adapter-composition.ts)
- [sdk/rust/src/client/mod.rs](../../sdk/rust/src/client/mod.rs)
- [engine/runtime/src/engine/node_records.rs](../../engine/runtime/src/engine/node_records.rs)
- [hosting/src/identity](../../hosting/src/identity)
- [infrastructure/telemetry](../../infrastructure/telemetry)

The scoped engine code FLEKTOR.WORKFLOW.CIRCUIT_OPEN returned rejected, false, true in the TS source probe. The declared category omits rejected. Preserve the legacy type and runtime value. Use the new exact registry projection for all new code. Include this case and an exhaustive legacy consumer in 26A.

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Project stable codes and delivery state independently. HTTP status alone cannot identify a committed operation. Keep error details bounded and sanitized before fanout.

[error model](0.2.0/contracts/error-model.md) · [error registry](0.2.0/contracts/error-registry.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

[Registry coordination](0030-connectors-from-package-registries.md) — Use stable codes for registry failures and safe phase details. Never expose raw locations, secrets or signature payloads.

## Required behavior

Normalize at public call boundaries. Reuse existing structured codes for invalid input, capability
unavailable, conflict, cancellation, timeout and ambiguous delivery. Preserve typed causes
internally and legacy low-level behavior. Include safe path, phase, correlation ID, optional
execution and command IDs and retry guidance. Keep workflow failure in the terminal result distinct
from transport failure. Preserve unknown remote codes. Never echo secret references, headers, raw
payloads or provider exception text.

Exercise two scopes with identical logical IDs. Deny cross-scope search, artifact, receipt, event,
credential and admin reads. Check auth refresh and token rotation during streams. Use unique
synthetic markers to verify redaction in errors, logs, traces, core.log and captured node input and
output. Honor explicit capture policy and maximum bytes. Bound telemetry buffers and dashboard
dimensions. Verify a stalled OTLP collector cannot prevent close.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```json
{"code":"INVALID_INPUT","category":"validation","retryable":false,"details":{"path":"adapters.queue.jobConsumer"}}
```

## Implementation changes

### PR 26A

[Implementation and regression case](0.2.0/pull-requests/26A.md)

After 13C,15C,18C. Branch suggestion — `feat/020-diagnostics-a`.

Create shared invalid-input and unknown-code fixtures. Map public errors in both SDKs and preserve
supported inspection methods and stack causes without leaking details.

### PR 26B

[Implementation and regression case](0.2.0/pull-requests/26B.md)

After 26A. Branch suggestion — `feat/020-diagnostics-b`.

Test scope grants, denied side effects, explicit capture, debug level, truncation and redaction
across transports and a disposable collector. Document counters for discarded records and shutdown
time.

## Acceptance and rollback

Assert the same stable code and safe path in both SDKs. An unauthorized command must leave no state
change. Correlate a failed workflow with a trace and an audit receipt without user data in metric
labels. Disable optional capture independently on rollback.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cd sdk/typescript && bun test packages/core/src packages/sdk/src/__tests__/adapter-bundle.test.ts
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

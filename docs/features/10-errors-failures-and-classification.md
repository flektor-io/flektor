<a id="errores-fallos-y-clasificación"></a>
# Errors, failures, and classification

<a id="resumen"></a>
## Summary

Core retains typed `CoreError` and exposes `FlektorError` with scoped identity, category,
classification, version, phase, node, details, and a safe namespaced provider cause. The versioned
registry distinguishes errors by `(scope, code)` and owns their classifications; flags in a known
envelope cannot contradict it. Connectors do not use the engine enum: they return `OperatorError`
with a text code and `retryable` flag, which the boundary adapts to the engine contract.

<a id="familias-de-error-verificadas"></a>
## Verified error families

| Family | Examples | Handling |
| --- | --- | --- |
| Validation/authoring | `InvalidWorkflow`, `UnsupportedOperator`, `InvalidInput` | No retry; fix the document/configuration. |
| Missing extension | `OperatorUnavailable`, `CapabilityUnavailable` (`OPERATOR_UNAVAILABLE`, `CAPABILITY_UNAVAILABLE`) | Terminal; the operator is missing from the verified catalog or the Host lacks the capability. Distinct from `AdapterNotConfigured`, which covers Host ports. At the engine boundary, `CAPABILITY_UNAVAILABLE` → `CapabilityUnavailable`, `CAPABILITY_UNAUTHORIZED` → `AuthorizationDenied`, `CAPABILITY_SCHEMA_INCOMPATIBLE` → `CapabilityIncompatible`, `CAPABILITY_PROVIDER_FAILED` → `AdapterFailed`, `FLEKTOR.EGRESS.DENIED` → `PolicyRejected`, and `FLEKTOR.EGRESS.UNAVAILABLE` → `AuthorizationUnavailable`. |
| Execution | `NodeFailed`, `NodeTimeout`, `NodePanic`, `OutputSchemaViolation` | Depends on the node class/policy. |
| Workflow circuit breaker | `FLEKTOR.WORKFLOW.CIRCUIT_OPEN`, `FLEKTOR.WORKFLOW.CIRCUIT_STORE` | An open workflow version rejects admission before nodes run; an optional `onOpen.output` completes as `short_circuited`. Store failures follow the workflow policy (`allow` by default or `reject`). A synchronous child call preserves `CIRCUIT_OPEN` as its node failure code so existing failure edges can route it. |
| Execution history | `EXECUTION_HISTORY_LIMIT` | Terminal and non-retryable. A completion that would exceed the configured timeline cap fails the execution; its failure terminal entries remain recordable. |
| Stateless history | `HISTORY_NOT_RETAINED` | Unavailable and non-retryable. Timeline, replay export, reset-to-point, and restart from a history boundary require a durable Host. |
| Persistence/queue | `ExecutionConflict`, `StoreFailed`, `QueueFailed`, `FencingTokenStale`, `PERSISTED_STATE_CORRUPTED` | Conflicts are often retryable; a stale fence is not overridden. `PERSISTED_STATE_CORRUPTED` is terminal when persisted workflow state fails its integrity check. |
| Host admission pressure | `HOST_BACKLOG_PRESSURE` | Retryable and unavailable. The Host pauses new starts while the oldest durable outbox obligation exceeds the configured pause threshold; running executions continue. |
| Secret file size | `SECRET_RESOLUTION_LIMIT_EXCEEDED` | Terminal and non-retryable. Correct the local file size or configured provider ceiling; diagnostics contain byte counts but never the secret contents. |
| Retry | `RetryExpired`, `RetryNonRetryable` | Terminal. |
| Pausable | Profile/secret unavailable, revoked, or denied | Terminal and `pausable`; requires intervention/configuration. |
| Plugin pinning | `PINNED_DEPENDENCY_UNAVAILABLE`, `PINNED_DEPENDENCY_MISMATCH` | Pausable and non-terminal; the worker pauses and acknowledges the delivery without substituting another package version. A semantic operator mismatch includes the operator kind and pinned/live versions in `details`. |
| Security | `AuthorizationDenied`, `ArtifactScopeDenied`, `PolicyRejected` | Never converted to success. |
| Plugin/protocol | `PluginProtocolError`, `AdapterFailed`, `DeadlineExpired`, `Cancelled` | Mapped at the boundary. |
| Messaging claim-check | `CLAIM_CHECK_UPLOAD`, `CLAIM_CHECK_PUBLISH_AFTER_UPLOAD`, `CLAIM_CHECK_UNRESOLVED`, `CLAIM_CHECK_DIGEST`, `CLAIM_CHECK_TOO_LARGE` | The catalog marks upload and resolution outages retryable; an uncertain publish after upload requires effect-key reconciliation; digest and configured-size violations are terminal. See the [Messaging connector](18-18-messaging.md) for provider behavior. |
| HTTP token exchange | `FLEKTOR.HTTP.TOKEN_EXCHANGE_STATUS`, `FLEKTOR.HTTP.TOKEN_EXCHANGE_RESPONSE`, `FLEKTOR.HTTP.OAUTH_RESPONSE_TOO_LARGE` | Token endpoint failures, invalid JSON or missing token pointer, and oversized token bodies return fixed provider errors. HTTP 429/503 retain the connector's retry-after classification. |
| Semantic decisions | `FEATURE_DECISION_INVALID`, `FEATURE_DECISION_INCOMPATIBLE`, `FEATURE_DECISION_CONFLICT` | Terminal; does not expose values, context, or targeting metadata. |
| Workflow registry | `WORKFLOW_REGISTRATION_CONFLICT`, `WORKFLOW_VERSION_DISABLED`, `WORKFLOW_VERSION_TAG_IN_USE`, `FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL`, `FLEKTOR.HOST.WORKFLOW_IN_USE`, `FLEKTOR.HOST.WORKFLOW_LOAD_FAILED`, `FLEKTOR.HOST.WORKFLOW_DIGEST_MISMATCH`, `ADMIN_REVISION_CONFLICT` | Reusing a registration identity with different artifact metadata returns `WORKFLOW_REGISTRATION_CONFLICT`; a full bounded registry rejects additions, and a dynamic version with running executions cannot be removed; a disabled version rejects new starts. Loader failures include their `retryable`, `terminal`, or `pausable` classification in structured details, and a digest mismatch is terminal. A stale Host Admin revision is a compare-and-set conflict. Recovery continues from the version already pinned to the execution. |
| Source ingress lifecycle | `SOURCE_BINDING_DISABLED` | Terminal conflict; disabled or retired source bindings reject new deliveries, while events already admitted remain recorded. |

<a id="manejo-en-rust"></a>
## Rust handling

```rust
use flektor_sdk::plugins::api::OperatorError;

fn unavailable() -> Result<(), OperatorError> {
    let mut error = OperatorError::new("provider_unavailable", "provider did not respond");
    error.retryable = true;
    Err(error)
}
```

Handlers must preserve the code and avoid including secrets in `message` or `details`. The runtime
chooses retry/pause/failure using Core codes and policies; it must not interpret free text as a
durable contract.

The Rust SDK `FlektorError` provides catalog-backed `code()`, `category()`, `retryable()`,
`terminal()`, and `pausable()` accessors. `description()` and `recommended_action()` remain
catalog-backed explanatory text. Internal `CoreError` string tuple payloads have named fields or a
subsystem error, and validators that branch on their result use typed error enums. Remaining
`Result<_, String>` function boundaries are inventoried by `check_error_messages.py`; each retained
transport, WIT/serde, CLI, Host startup, node-failure display, benchmark, or test-harness boundary
has a path-and-function rationale in the error-message allowlist.
Operator code literals in connectors, plugins, and the Rust SDK use catalog-style uppercase
segments; the source check excludes deliberately invalid literals confined to test modules.

Diagnostic interpolation is checked by `scripts/internal/check_error_messages.py`. Error attributes,
error-context formatting, `Display` writers, and `error!`/`warn!`/`info!` messages may interpolate
bounded identifiers, enum states, and numeric measurements; payloads, secrets, third-party messages,
and unclassified values are rejected or replaced with fixed redaction text. The policy runs in
`./scripts/check.sh scripts` and the Rust quality workflow. The neutral plugin API keeps
`OperatorError` and `ConnectorError` messages out of `Display` and `Debug`; private
`Redacted<T>`, `Truncated<T, N>`, and `IdentifierOnly` wrappers protect debug context. The current
inventory and heuristic limits are recorded in the [error-message audit](../security/error-message-audit.md).

The shared JSON Schema module emits `SchemaIssue { pointer, code, message }` without a Core
dependency. Workflow validation converts these to `ValidationIssue` at the domain boundary; schema
rejections retain stable codes such as `unsupported_schema_keyword` and `invalid_schema`.
The data-validation connector maps unsupported or malformed schemas to terminal
`FLEKTOR.VALIDATION.SCHEMA_INVALID`, invalid instances to `FLEKTOR.VALIDATION.FAILED`, and
configured schema/instance/step bounds to `FLEKTOR.VALIDATION.LIMIT_EXCEEDED`. Its fixed messages
omit the rejected value and payload; cancellation and deadlines retain the invocation's
`FLEKTOR.OPERATOR.CANCELLED` and `FLEKTOR.OPERATOR.TIMEOUT` codes.

In TypeScript, `FlektorError` consults the generated catalog to classify known codes. The
constructor does not allow callers to replace catalog categories or flags. Unknown codes retain
their identity, are classified as `unknown`, and are not retryable by default; classification is
not inferred from text, arbitrary flags, or HTTP/gRPC status. RPC retry also requires that the
method and request identity allow the call to be repeated. `ConnectRpcTransport` labels local
failures before sending as `not_sent` and generic transport failures as `outcome_unknown`, using
generic local messages so URLs or sensitive data are not exposed. An uncertain mutation without an
idempotent identity is not retried.

<a id="proyección-en-los-sdks-y-bindings"></a>
## SDK and binding projections

The Rust and TypeScript SDKs expose a structured error with `scope/code` identity,
catalog-derived classification, contract version, and optional context. Local causes remain
available through `Error::source`, `cause`, `Unwrap`, or `__cause__`; they are not serialized in the
envelope. The Rust and TypeScript suites consume `contracts/1.0.0/fixtures/error-envelopes.json` and
check known/unknown engine errors, context, transport status, redaction, and invalid
version/classification cases. HTTP/Connect status remains in a separate transport property. These
suites project every entry in `errors.json` and compare its semantic values with the versioned
catalog; Wasm checks the corpus's positive envelopes. An unknown pair remains
`unknown` and does not inherit retryability. Rust rejects an incompatible envelope when
deserializing it as canonical wire format, while the SDK facade preserves the pair if the error
body contains a parseable semantic version.

When a local transport fails after preparing a request, SDKs attach
`details.deliveryState` and supported recovery identifiers (`requestId`, `idempotencyKey`,
`commandId`, `eventId`) without copying other request fields. A local construction failure is marked
`not_sent`; a lost or truncated response is marked `outcome_unknown`. Each transport's retry catalog
does not repeat uncertain mutations without the required idempotent identity.

`ExecutionHandle.result` and equivalents return durable failures as `ExecutionResult` with
`scope=engine`; the operation's `Result`/exception is reserved for call or decoding failures.
`result` accepts terminal states only; if `TakeExecutionResult` returns a state such as `paused`,
the SDK returns `sdk/ENGINE_INVALID_RESPONSE`. A pause is queried through a snapshot, status, or
events and does not by itself satisfy the result wait. Wasm preserves structured semantic fields in
`WasmVmError.error` and keeps the JavaScript cause outside the serialized object.

Control unary errors preserve transport status alongside the engine envelope: gRPC uses binary
metadata `flektor-error-bin`; REST returns the semantic fields and adds `transportCode` and
`transportStatus`. Serialized envelopes redact credentials and business payloads from `message`
and `details`. If the runtime exhausts the retry budget as `RETRY_EXPIRED`, it includes
`details.originalError` with the previous engine scope and code so the cause is retained.

<a id="observabilidad-y-compatibilidad"></a>
## Observability and compatibility

Stable codes, phases, and classifications are part of the contract; changing names or classes
requires compatibility handling. `ERROR_CONTRACT_VERSION` is `1.0.0` and must match exactly during
negotiation. `FlektorError::from_core` performs the boundary conversion. Protocols preserve codes
when the wire represents them, and adapters translate without replacing the typed cause. Plugin
handlers report a missing capability as `CAPABILITY_UNAVAILABLE`, not as a protocol alias.
Formatted error output and debug logs redact provider messages and details while preserving stable
codes and typed classifications. The rule is heuristic and lexical: it covers the message forms
listed above, not every custom formatter or serialized diagnostic field.

The error envelope keeps `scope`, `code`, `category`, `retryable`, `terminal`, `pausable`, `since`,
and documented structured `details` keys stable. The `message`, catalog `description`, and
`recommendedAction` fields are explanatory text and may change without changing error identity or
classification. SDK behavior branches on `scope`, `code`, and `category`, never on that text. The
catalog and SDK error text are English; localization is not planned, and any future localization
would keep message keys separate from text and outside the wire contract.
The Rust Host configuration parser separately preserves its public `HostConfigError::UnknownField`
variant from Serde's parser diagnostic; this does not classify catalogued engine errors.

<a id="diagnósticos-de-validación"></a>
## Validation diagnostics

Core Graph authoring validation is owned by `engine/core/src/application/semantic/authoring.rs` and its
`validation/` modules. `AuthoringDiagnostic` carries a stable code and authoring path, with optional
subject, expected value, actual value, and reference. The current type has no separate severity,
message, or suggestion field; validator diagnostics are errors, and remediation guidance uses the
existing `expected` field. The shared
[`validation-diagnostics.json`](../../contracts/1.0.0/fixtures/validation-diagnostics.json) fixture
contains 25 executable Graph cases covering all 69 codes from authoring validation, delegated
event/expression checks, and conversion. The Rust runner checks exact paths and the rules in
[`validation-diagnostics-rules.json`](../../contracts/1.0.0/fixtures/validation-diagnostics-rules.json).
The source inventory check is `scripts/internal/list_diagnostic_codes.py`; the runner is
`sdk/rust/tests/validation_diagnostics.rs`.

The Code registrar under `extensions/code/src/` returns typed `CodeWorkerError` values. Invalid
registrations project to `CODE_WORKER_INVALID`, but the registrar does not expose a diagnostic path
or remediation field; the audit records location as `none`. SDK preflight coverage and gaps are
declared per case in the shared fixture. The Code registration test is in
`hosting/src/code/code_host.rs`. BPMN parsing is outside the published product scope.

The shared Rust and TypeScript facade corpus checks the generated error catalog through each public
error API and executes `errorProjection`. The
[diagnostic audit](../../contracts/1.0.0/fixtures/validation-diagnostics.json) records each code's location rule and
before/after remediation evidence.

<a id="código-fuente-y-tests-relacionados"></a>
## Related source code and tests

- `engine/host-api/src/domain/error/{core,envelope,code,validation}.rs`.
- `engine/runtime/src/execute/retry/{execution,tests}.rs`.
- `hosting/src/transport_impl/{engine_service/control.rs,engine_service/control/rest.rs,engine_service/conversion.rs}` y
  `hosting/src/transport_impl/engine_service/tests.rs`.
- `sdk/typescript/packages/client/src/{connect.ts,connect-errors.ts,retry.ts,transport.ts}` y
  `sdk/typescript/packages/client/src/__tests__/retry.test.ts`.
- `plugins/api/src/api/neutral.rs`: `OperatorError`.
- `plugins/api/src/api/neutral/error_message.rs`: private wrappers and formatting tests; `plugins/api/src/api/neutral/invocation.rs`: redacted `OperatorError` debug output.
- `scripts/internal/check_error_messages.py`, `scripts/internal/error_message_scanner.py`, and `scripts/tests/test_check_error_messages.py`: interpolation policy and fixtures.
- `docs/security/error-message-audit.md`: baseline, current counts, and scanner limitations.
- `sdk/rust/src/client/mod.rs`, `sdk/rust/src/lib.rs` y `hosting/src/{transport_impl/connect_json/control_handlers.rs,embedded_host.rs}`.
- `engine/core/src/kernel/wasm_binding.rs`.
- `contracts/1.0.0/fixtures/error-envelopes.json` y `schemas/error-envelopes.schema.json`.
- `sdk/typescript/packages/core/src/errors.ts` y
  `sdk/typescript/packages/core/src/__tests__/errors.test.ts`.
- `engine/core/src/application/semantic/authoring.rs`,
  `engine/core/src/application/semantic/authoring/diagnostics.rs`, and
  `sdk/rust/tests/validation_diagnostics.rs`: Graph diagnostic remediation and corpus checks.
- `hosting/src/code/code_host.rs`: Code registrar error projection and redaction test.
- `contracts/1.0.0/fixtures/validation-diagnostics{,-rules}.json`: diagnostic audit corpus and
  location policy.
- `sdk/metadata/conformance/facade-conformance.json` and the six `facade-corpus` runners: per-lane error projection.
- `contracts/1.0.0/contract.json`, `errors.json` y `schemas/errors.schema.json`.
- `scripts/internal/check_error_catalog_text.py` and `scripts/tests/test_error_catalog_text.py`:
  wording, action reuse, baseline stability, and SDK message-branch checks.

# Error-message hygiene audit

## Policy

Error and log messages preserve stable codes and diagnostic context without rendering user values,
secrets, payloads, third-party response text, or unclassified strings. Bounded identifiers, enum
states, and numeric measurements may remain visible. The lint is lexical and fails on both known
forbidden fields and interpolations that need review. Its versioned field lists and exception ratchet
live in `scripts/internal/error-message-allowlist.json`; the current exception limit is zero.

`OperatorError` and `ConnectorError` keep their typed code and classification while redacting
messages and details in `Display` and `Debug`. The private `Redacted<T>`, `Truncated<T, N>`, and
`IdentifierOnly` wrappers live beside the neutral plugin contract in
`plugins/api/src/api/neutral/error_message.rs`. This location preserves dependency direction: connector
providers depend on the neutral contract without depending on Core; the wrappers sanitize the shared
error debug boundary without becoming public API.

## Inventory

The previous committed Rust sources were scanned with the current rules and source-path exclusions:
975 production Rust files contained 1,781 interpolations, classified as 928 allowed, 802 forbidden,
and 51 requiring review. After remediation, the inventory reported 1,439 allowed, zero
forbidden, zero requiring review, and zero exceptions.

On 2026-11-04 later work had added 19 forbidden and 44 review interpolations. They were remediated
without exceptions: wrapped errors and serializer failures keep their `#[source]` chain instead of
rendering it, untrusted timezone identifiers and adapter discovery errors are no longer rendered,
log fields named `reason` carry only their stable code, and Host RPC failures render through the
catalog-sanitized `HostRpcFailure::safe_message`. Bounded identifiers, versions, counters, and enum
states joined the allowed fields. The scanner now resolves `#[error("…", args)]` arguments to their
expressions and treats numeric casts and the `kind`, `revision`, `in_flight`, and `safe_message`
accessors as measurements or sanitized renderers. The current inventory reports 1,589 allowed,
zero forbidden, zero requiring review, and zero exceptions. Redacted fixed-value bindings count as
allowed because the rendered value is the literal `<redacted>`; the scan does not count those as
user-controlled output.

The source set includes tracked and untracked Rust files during local checks, excluding test paths
and inline `#[cfg(test)] mod tests` blocks. The scanner covers `#[error]`, selected error-context
`format!` calls, `write!` inside `Display`, and `error!`/`warn!`/`info!` macros. It does not parse Rust
types or prove safety for every custom formatter, arbitrary tracing event, serialized error field,
or indirect logging helper. Sentinel tests cover the shared plugin error boundary, Docker secret
failures, and HTTP/S3 provider diagnostics; the static gate covers the broader source inventory.

## Evidence

- `scripts/internal/error_message_scanner.py` and `scripts/internal/check_error_messages.py` define
  the scan and classification.
- `scripts/tests/test_check_error_messages.py` covers allow/deny/review classification, raw and
  ordinary strings, comments, test modules, exception reasons, ratcheting, and CI wiring.
- `plugins/api/src/api/neutral/error_message.rs` tests redaction, safe truncation, and bounded ASCII
  identifiers.
- `plugins/api/src/api/neutral/invocation_tests.rs` and `plugins/api/src/api/neutral/tests.rs` verify that
  third-party sentinel text is absent from operator and connector error display/debug output.
- `connectors/http/provider/tests/promotion.rs`, `connectors/s3/provider/tests/promotion.rs`,
  `connectors/sql/provider/src/provider.rs`, `connectors/ssh/provider/src/lib.rs`,
  `connectors/data-plane/provider/src/lib.rs` and `connectors/docker/provider/src/lib.rs` exercise
  provider-level sentinel failures.

# RFC 0025 — Connector and extension conformance

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0019](0019-durable-adapters.md), [RFC 0024](0024-provider-profiles.md)

## Evidence and ownership

There are 15 connector directories. HTTP, cache, data-validation and decision-table are the named
managed path. Other integrations can be supplied through installed providers or extensions. Several
standalone promotion targets select zero tests under their embedded cfg. Unit success alone leaves
packaging, real calls and cancellation unverified.

- [connectors](../../connectors)
- [apps/loopback/src/connector_profile.rs](../../apps/loopback/src/connector_profile.rs)
- [plugins/api](../../plugins/api)
- [hosting/src/plugin_host](../../hosting/src/plugin_host)
- [sdk/typescript/packages/sdk/src/runtime-api.ts](../../sdk/typescript/packages/sdk/src/runtime-api.ts)
- [engine/core/resources/operation-catalog.json](../../engine/core/resources/operation-catalog.json)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Reuse neutral descriptors and connector-owned schemas. Duplicating providers in the SDK would move I/O into the wrong owner. Enforce limits before buffering responses.

[connectors](0.2.0/inventories/connectors.md) · [operations](0.2.0/inventories/operations.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

[Registry coordination](0030-connectors-from-package-registries.md) — Preserve the four bundled names. Run the same fixtures through linked Rust providers and npm sidecars for every supported target in 30H.

## Required behavior

Generate an operation ledger from the catalog and installed descriptors. Record contract version,
input and output schema, effect class, provider, feature, public import, timeout, cancellation,
secret requirements and supported execution paths. Use one workflow fixture per operation with
valid, invalid, deadline and duplicate cases. Assert destination effects and cleanup. Require a
service run for a service claim and a typed missing-provider response for absent profiles.

Document named registration for the four bundled connectors, explicit Rust composition for
additional providers and remote TS access to configured Hosts. Add typed settings factories based on
connector-owned schemas while retaining JSON escape hatches. Supply an external custom connector in
both SDKs using the neutral plugin API. Keep outbound I/O outside Core. Test version pins, stale
worker credits, close and Linux sandbox startup with the repository guest fixture.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```json
{"operation":"FLEKTOR.HTTP:REQUEST","provider":"http","profile":"service","cases":["success","invalid","timeout","cancel","duplicate"]}
```

## Implementation changes

### PR 25A

[Implementation and regression case](0.2.0/pull-requests/25A.md)

After 19C,24C. Branch suggestion — `feat/020-connector-promotion-a`.

Compile the ledger and both public connector examples. Exercise HTTP and GraphQL cancellation, Redis
TTL, data-validation size limits, decision-table gaps and reconcile duplicate keys. Execute embedded
cases through a real harness.

### PR 25B

[Implementation and regression case](0.2.0/pull-requests/25B.md)

After 25A. Branch suggestion — `feat/020-connector-promotion-b`.

Exercise SQL query, execute and transactional batch, S3 multipart and truncation, messaging publish
and ACK, CDC cursor recovery and DataFrame nulls and memory limits.

### PR 25C

[Implementation and regression case](0.2.0/pull-requests/25C.md)

After 25B. Branch suggestion — `feat/020-connector-promotion-c`.

Exercise Python and shell process cleanup, Docker cancellation, Kubernetes job termination and SSH
and SFTP interrupted transfer in disposable fixtures. Test resource release after timeout.

### PR 25D

[Implementation and regression case](0.2.0/pull-requests/25D.md)

After 25C. Branch suggestion — `feat/020-connector-promotion-d`.

Run a packaged plugin and Code worker with mismatched pins, reconnect, BlobRef limits and credit
exhaustion. Verify a custom provider receives the expected deadline and typed redacted error.

## Acceptance and rollback

Reconcile all operations including core.log and all 15 connectors. A capability without a
deliverable provider stays explicitly unavailable and blocks any promised route. Record ignored
tests by reason. Roll back provider registration without invalidating stored pins.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked --no-fail-fast --lib -p 'flektor-connector-*'
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

## HTTP provider regression

Repeat [the activation cases](../../apps/playground/tests/connector_activation.rs)
with the signed bundle and installed registry package. Register a custom provider without
a connector profile and count one invocation. Remove it and exercise the package sidecar
against a local fixture. Deny egress and require zero requests on either path. A secret
handle requires an application provider. Reject its absence without exposing the handle.
Preserve the CapabilityProvider error variants. Test a missing S3 provider separately.
Package provenance never grants network access.

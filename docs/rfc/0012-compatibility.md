# RFC 0012 — Release compatibility and evidence

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — None

## Evidence and ownership

The previous patch exception ends with 0.1.3. The integrated Host accepts the acf8d8be contract
prefix used by 0.1.1 and 0.1.2 during negotiation. Its own digest begins a1a3457a. Durable
activation still requires an exact match. The matrix describes ten table-only modules even though
is_connected now recognizes five of those. The session inventory passes without proving a consumer
can reach every family.

- [docs/reference/versioning-policy.md](../../docs/reference/versioning-policy.md)
- [contracts/1.0.0/sdk-capability-matrix.json](../../contracts/1.0.0/sdk-capability-matrix.json)
- [sdk/metadata/inventory/session-contract.json](../../sdk/metadata/inventory/session-contract.json)
- [hosting/src/transport_impl/engine_service/conversion.rs](../../hosting/src/transport_impl/engine_service/conversion.rs)
- [.github/workflows/compatibility-gates.yml](../../.github/workflows/compatibility-gates.yml)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Keep a per-artifact ledger. A single aggregate count would hide a missing family or a skipped target. Reuse release metadata without running probes during ordinary SDK imports.

[sdk capabilities](0.2.0/inventories/sdk-capabilities.md) · [session surface](0.2.0/inventories/session-surface.md) · [investigations](0.2.0/investigations/README.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

[Registry coordination](0030-connectors-from-package-registries.md) — Add the registry target and crate inventories to the baseline. Preserve old locks and trust roots.

## Required behavior

Freeze the actual 0.1.3 release inputs by commit, package hash, target, flags, API snapshots and
full digest. Until a release exists use the integration SHA with a provisional label. Use the normal
minor-release policy and inventory every new publishable artifact in RFC 0030. Preserve
existing callers, error codes, saved bytes and defaults. Reject source breaks. Record the decision
in release notes. A changed contract must go through the compatibility suite before listing any
previous digest.

Define evidence per capability, language, profile, platform and provider. Track declared, packaged,
negotiated, configured, exercised and unavailable independently. A positive availability claim
requires an installed consumer and an assertion of the effect. Separate table creation from running
resources. Reconcile the 67 baseline rows and 35 admin entries, including worker-only operations.
Keep the old row ID traceable when splitting it. Recompute counts instead of freezing counts as
semantics.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```json
{"feature":"visibility","language":"rust","profile":"service","schemaPresent":true,"configured":false,"searchReady":false}
```

## Implementation changes

### PR 12A

[Implementation and regression case](0.2.0/pull-requests/12A.md)

After start. Branch suggestion — `feat/020-compatibility-a`.

Freeze compatibility inputs and the minor release scope. Add a fixture for each supported
previous client and worker and a negative fixture for an incompatible minor version.

### PR 12B

[Implementation and regression case](0.2.0/pull-requests/12B.md)

After 12A. Branch suggestion — `feat/020-compatibility-b`.

Derive the evidence report from manifests, session inventory and executable cases. Fail on duplicate
IDs, unreachable exports and positive claims backed only by skipped tests.

## Acceptance and rollback

Run old client against new Host and the reverse direction. Record negotiated digest, semantic errors
and supported subset. A listed old digest must still fail the durable worker handshake when
different. Test that a removed method or an ignored case turns the row red. Keep last good artifacts
until drain and rollback finish.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
python3 scripts/tests/test_contract_bundle.py
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

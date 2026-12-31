# RFC 0023 — Control surface and administrative parity

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0015](0015-control-recovery.md)

## Evidence and ownership

The Host implements tag history and rollout policy. The Rust admin client has set_rollout_policy.
The dedicated TS client lacks the corresponding convenience method and neither dedicated client
exposes tag history. TS repin lives on the lower-level control client. An inventory can count
operations yet miss how a normal consumer reaches them.

- [sdk/rust/src/client/admin.rs](../../sdk/rust/src/client/admin.rs)
- [sdk/typescript/packages/client/src/admin.ts](../../sdk/typescript/packages/client/src/admin.ts)
- [sdk/typescript/packages/sdk/src/families.ts](../../sdk/typescript/packages/sdk/src/families.ts)
- [hosting/src/transport_impl/engine_service/admin.rs](../../hosting/src/transport_impl/engine_service/admin.rs)
- [contracts/1.0.0/operations.json](../../contracts/1.0.0/operations.json)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Bind by operation ID. Positional joins hide permission drift after reorder. Preserve paged access and avoid eager history collection.

[admin operations](0.2.0/inventories/admin-operations.md) · [control wire](0.2.0/inventories/control-wire.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Add workflow_tag_history and workflowTagHistory with a typed page, version, actor projection and
optional cursor as allowed by the existing RPC. Match rollout validation and receipt semantics in
TS. Expose executions.repin in TS with expected revision and explicit command ID. Keep existing
low-level entry points. Do not make experimental operations stable by wrapping them. Preserve
transport-specific integer precision and field absence.

Generate route assertions for every admin catalog ID against a real exported method, scope grant,
stability, audit mode and rollback class. Account separately for schedules and migrations. Compare
Rust and TS JSON fixtures after protobuf normalization. Avoid using array position to identify
permission metadata. Prefer existing RPCs. If a wire change is required, use feature 24 before
extending either client.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const history = await admin.workflowTagHistory(query)
const receipt = await admin.setRolloutPolicy(policy, { commandId })
await app.executions.repin(execution, revision, repinCommandId)
```

## Implementation changes

### PR 23A

[Implementation and regression case](0.2.0/pull-requests/23A.md)

After 15C. Branch suggestion — `feat/020-admin-parity-a`.

Add tag history in both clients and complete TS rollout and repin. Test absent values, empty pages,
high revisions and typed denial using installed packages.

### PR 23B

[Implementation and regression case](0.2.0/pull-requests/23B.md)

After 23A. Branch suggestion — `feat/020-admin-parity-b`.

Walk every administrative row with a scoped caller and a denied caller. Test stale config rollback,
admission pause and drain, quotas, quarantine reprocessing and offboarding preview on disposable
fixtures.

## Acceptance and rollback

Compare status, request identity, receipts and audit records across both languages. Confirm rejected
calls leave state unchanged. A missing route must fail inventory CI. Roll back wrappers
independently of server-side operations.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cd sdk/typescript && bun test packages/client/src
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

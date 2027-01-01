# RFC 0015 — Execution identity and recoverable commands

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0012](0012-compatibility.md)

## Evidence and ownership

Rust control_request still embeds a String in action. The typed path emits the protobuf oneof object
and encodes bytes. Previously both pause and serialized object strings produced INVALID_INPUT. The
TS handle creates a fresh command ID internally, although executions.controlReceipt takes an ID. A
lost response can leave an application unable to identify the command. Registered starts can return
an execution ID different from the requested one.

- [sdk/rust/src/client/types.rs](../../sdk/rust/src/client/types.rs)
- [sdk/rust/src/client/worker.rs](../../sdk/rust/src/client/worker.rs)
- [sdk/rust/src/client/families.rs](../../sdk/rust/src/client/families.rs)
- [sdk/typescript/packages/sdk/src/runtime-api.ts](../../sdk/typescript/packages/sdk/src/runtime-api.ts)
- [sdk/typescript/packages/sdk/src/families.ts](../../sdk/typescript/packages/sdk/src/families.ts)
- [hosting/src/embedded_host/control/execution.rs](../../hosting/src/embedded_host/control/execution.rs)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Preserve caller intent across transport loss. A newly generated ID on every retry would authorize a second change. Persist the original receipt through the existing transaction.

[execution guarantees](0.2.0/contracts/execution-guarantees.md) · [control wire](0.2.0/inventories/control-wire.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Keep ControlRequest.action source compatible. Normalize a known fieldless name or parse a JSON
object containing exactly one supported action. Reuse typed validation, preserve the documented
custom extension path and reject ambiguous shapes, invalid bytes and trailing data before I/O. Never
double encode payloads. Route typed and raw inputs through one encoder. Do not silently substitute a
default scope. Use the authoritative execution and run from the response for subsequent reads.
Verify the pre-registered result delivery still reaches that handle.

Offer an optional commandId and expectedRevision on the TS handle plus an explicit
executions.control route equivalent to Rust. Capture identity once before sending and attach it to a
safe error on ambiguous delivery. Generated IDs remain the default. On ambiguity recover by receipt
before retrying identical bytes, scope, revision and reason. A changed command must conflict. A
rejected command keeps its receipt. New intent requires a new ID.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const commandId = "order-42-approve"
try {
  await handle.control(action, { commandId, expectedRevision: snapshot.revision })
} catch (error) {
  if (!isAmbiguousDelivery(error)) throw error
  return app.executions.controlReceipt(execution, commandId)
}
```

Rust consumer sketch with fixture values and proposed helpers

```text
let receipt = app.executions().control(
    execution.clone(), action, "approved", command_id.clone(), revision
).await;
if delivery_unknown(&receipt) {
    return app.executions().control_receipt(execution, command_id).await;
}
receipt
```

## Implementation changes

### PR 15A

[Implementation and regression case](0.2.0/pull-requests/15A.md)

After 12B. Branch suggestion — `feat/020-control-recovery-a`.

Fix the raw Rust path. Compare captured protobuf JSON for pause, wake, complete, reject, restart and
custom actions. Preserve typed errors on malformed requests.

### PR 15B

[Implementation and regression case](0.2.0/pull-requests/15B.md)

After 15A. Branch suggestion — `feat/020-control-recovery-b`.

Expose caller-owned command identity in TS and typed recovery helpers in both SDKs. Test duplicate
starts with the same key and a different request ID.

### PR 15C

[Implementation and regression case](0.2.0/pull-requests/15C.md)

After 15B. Branch suggestion — `feat/020-control-recovery-c`.

Generalize the response-loss fixture for SubmitControl in Rust and TS. Drop a confirmed success,
verify APPLIED, DUPLICATE, changed-content conflict and recovery after Host restart.

## Acceptance and rollback

Assert one transition at the original applied revision and the final output. Test a cross-scope
lookup denial and a key reused with changed input. Never infer success from a transport error. If
recovery is unavailable return an explicit unknown outcome with the original ID.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-sdk --features testing,postgres --test host_composition human_task
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

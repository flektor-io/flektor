# RFC 0014 — Session cancellation, deadlines and results

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0012](0012-compatibility.md)

## Evidence and ownership

Reproduced on this branch with a delayed loader. Two starts share a definition. Cancelling the first
returns CANCELLED to both while the second signal remains live. The map stores a promise controlled
by its creator. The subsequent waiter gets abort handling without an independent deadline. In the
previous consumer run a second result read produced ENGINE_INVALID_RESPONSE in Rust and
EXECUTION_RESULT_CONSUMED in TS.

- [sdk/typescript/packages/sdk/src/session.ts](../../sdk/typescript/packages/sdk/src/session.ts)
- [sdk/typescript/packages/sdk/src/__tests__/session.test.ts](../../sdk/typescript/packages/sdk/src/__tests__/session.test.ts)
- [sdk/rust/src/client/waits.rs](../../sdk/rust/src/client/waits.rs)
- [sdk/rust/src/client/handle.rs](../../sdk/rust/src/client/handle.rs)
- [sdk/typescript/packages/sdk/src/runtime-api.ts](../../sdk/typescript/packages/sdk/src/runtime-api.ts)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Share only loading work. A global signal lets a departing waiter terminate its peers. Keep one entry per scoped selector and drop detached listeners even on failed registration.

[execution guarantees](0.2.0/contracts/execution-guarantees.md) · [error model](0.2.0/contracts/error-model.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Replace the shared promise value with an entry owning its own controller, generation, completion and
waiter count. Key by session, effective product scope and exact target selector. Attach before
observing completion. Each waiter owns a timer and signal listener, detached exactly once on every
exit. Abort shared work only on last departure, session shutdown or an independent loader ceiling.
Compare entry identity on removal. A stale completion cannot delete a newer load. Bound
re-registration to one retry per start.

Keep workflow timeout, transport deadline, definition loading and result waiting distinct. Reject
start overrides that lengthen or introduce an undeclared workflow timeout at the existing validation
boundary. Preserve one-shot result delivery and local close semantics. Add a typed consumed-result
predicate in Rust while preserving legacy codes. Document explicit workflow cancellation separately.
Mirror clone and disposal behavior in both guides.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const a = app.start(ref, input, { signal: first.signal })
const b = app.start(ref, input, { signal: second.signal })
first.abort()
const [one, two] = await Promise.allSettled([a, b])
expect(one.status).toBe("rejected")
expect(two.status).toBe("fulfilled")
```

Rust consumer sketch with fixture values and proposed helpers

```text
let handle = app.start(registration, input).await?;
let snapshot = handle.snapshot_typed().await?;
handle.close().await?;
// The workflow remains active. Query by the returned identity.
let reference = snapshot.execution;
let current = app.executions().get(reference).await?;
```

## Implementation changes

### PR 14A

[Implementation and regression case](0.2.0/pull-requests/14A.md)

After 12B. Branch suggestion — `feat/020-session-lifecycle-a`.

Use a barrier before aborting in the regression test. Cover leader, follower, all waiters,
independent deadlines, two scopes, rejection, close and immediate reload. Implement shared ownership
in TS.

### PR 14B

[Implementation and regression case](0.2.0/pull-requests/14B.md)

After 14A. Branch suggestion — `feat/020-session-lifecycle-b`.

Align handle diagnostics, close and result consumption examples in Rust and TS. Verify deadline
propagation with deterministic clocks and inspect pending wait counts.

## Acceptance and rollback

Run repeated interleavings without sleeps. Require one loader, one successful remaining start, zero
retained listeners and no implicit workflow termination. Verify two reads across Rust clones and TS
references. If needed revert coalescing to independent loads while retaining per-call cancellation.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cd sdk/typescript && bun test packages/sdk/src/__tests__/session.test.ts
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

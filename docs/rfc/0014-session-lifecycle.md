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

Replace the shared promise value with a load-generation entry owning its controller, generation,
completion, waiter count, and a fixed 30,000 ms ceiling measured from generation creation. Key by
logical session, effective product scope, and exact target selector. Install the entry before
invoking the application loader. Attach each waiter before observing completion. Each waiter owns
an independent timer and signal listener, both removed exactly once on every exit.

Add `definitionLoadTimeoutMs?: number` to the public TypeScript `StartOptions`. `undefined` means
30,000 ms; explicit values must be finite integers from 1 through 30,000 inclusive. This deadline
starts when that waiter attaches and limits only its local wait. It does not alter the shared
generation ceiling or the workflow timeout. `timeoutMs` remains the workflow timeout override and
must be forwarded to the runtime unchanged. An invalid load timeout is `INVALID_INPUT` before any
runtime or loader call. A waiter deadline or shared generation ceiling rejects active waiters with
`FLEKTOR.HOST.WORKFLOW_LOAD_FAILED`, classified as retryable. A waiter signal abort rejects that
waiter with `CANCELLED` and never cancels a workflow.

When a waiter leaves by timeout or cancellation, decrement the count. If it was the last waiter,
retire the generation, remove only that identical entry, and abort its controller. Session close
does the same for every active generation. A loader that ignores abort may settle later; discard its
late value or error and never register it. A new generation may start while that retired loader is
still settling, and stale cleanup must not remove the newer generation. Resolve timeout, abort, and
completion races by the first settled waiter state. Bound post-registration re-registration to one
retry per start.

`withScope` creates a view of the same logical session and shares its load registry and close state.
Closing any view closes the underlying session once, aborts active generations, and waits for SDK
waiter cleanup before resolving. New starts through every view reject with `RUNTIME_CLOSED`.
Closing a session or handle does not issue workflow cancellation.

Keep workflow timeout, transport deadline, definition loading and result waiting distinct. Reject
start overrides that lengthen or introduce an undeclared workflow timeout at the existing validation
boundary. Preserve one-shot result delivery and local close semantics. Add a typed consumed-result
predicate in Rust while preserving legacy codes. Document explicit workflow cancellation separately.
Mirror clone and disposal behavior in both guides.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const shortWait = app.start(ref, input, { definitionLoadTimeoutMs: 250 })
const remainingWait = app.start(ref, input, { definitionLoadTimeoutMs: 30_000 })
// The loader remains pending beyond the first waiter's deadline.
const [one, two] = await Promise.allSettled([shortWait, remainingWait])
expect(one.status).toBe("rejected")
expect(two.status).toBe("fulfilled")
```

The first waiter timing out must leave the shared loader available to the second waiter.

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

Add the public per-waiter deadline and implement shared ownership in TypeScript. Cover leader,
follower, independent deadlines, all waiters leaving, two scopes, loader rejection and recovery,
close through a scoped view, an immediate reload, and a retired loader resolving after its
replacement. Use an observable barrier before aborting or advancing fake timers.

### PR 14B

[Implementation and regression case](0.2.0/pull-requests/14B.md)

After 14A. Branch suggestion — `feat/020-session-lifecycle-b`.

Align handle diagnostics, close and result consumption examples in Rust and TS. Verify deadline
propagation with deterministic clocks and inspect pending wait counts.

## Acceptance and rollback

Run repeated interleavings without wall-clock sleeps. Use a deferred loader, a barrier that proves
the follower attached, and fake timers. Require one loader, one successful remaining start, zero
retained listeners, ignored late results from retired generations, and no implicit workflow
termination. Verify two reads across Rust clones and TypeScript references. If needed revert
coalescing to independent loads while retaining per-call cancellation.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cd sdk/typescript && bun test packages/sdk/src/__tests__/session.test.ts
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

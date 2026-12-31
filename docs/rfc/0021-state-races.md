# RFC 0021 — Human decisions, timers and concurrent ownership

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0019](0019-durable-adapters.md), [RFC 0020](0020-replay-migrations.md)

## Evidence and ownership

The merged timer path recognizes humanTaskDeadline. The engine inspects the task before expiry and
the store locks rows during transitions. Existing tests establish acceptance and expiry separately.
The gap between observing state and writing the decision requires a controlled race. Treat a double
wake as a hypothesis until reproduced.

- [engine/runtime/src/engine/execution/node/wake.rs](../../engine/runtime/src/engine/execution/node/wake.rs)
- [engine/runtime/src/engine/lifecycle/start/human_task.rs](../../engine/runtime/src/engine/lifecycle/start/human_task.rs)
- [hosting/src/storage_postgres_implementation/human_tasks.rs](../../hosting/src/storage_postgres_implementation/human_tasks.rs)
- [hosting/tests/postgres/postgres_locks.rs](../../hosting/tests/postgres/postgres_locks.rs)
- [sdk/rust/tests/host_composition.rs](../../sdk/rust/tests/host_composition.rs)
- [apps/tests/runtime-loom-tests](../../apps/tests/runtime-loom-tests)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Order by the committed conditional transition. Process-local locking cannot serialize replicas. Reuse row-level fencing and bound recovery scans.

[execution guarantees](0.2.0/contracts/execution-guarantees.md) · [cross layer](0.2.0/test-matrices/cross-layer.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Define the committed conditional transition as the winner under the existing deadline policy. At equality an awaiting task is due. A previously committed decision takes precedence over a later timeout. Test
at deadline minus one tick, exactly at deadline and plus one tick. Use a fake clock, two independent
connections and barriers around the read, the locked write, wake publication and claim release.
Exercise approve versus expire, reject versus cancel, sweep versus node timer, and the same command
twice. Observe state, receipt, wake, released claim and final edge. Preserve post-approval cancel
restrictions.

If expiry loses, consume the existing terminal decision and retire the stale timer safely. If expiry
wins, emit the existing expired state and timedOut flag and choose the timed_out edge. Do not
replace the winning receipt. Reconcile a committed decision with a missing wake after a forced
restart. Extend the same schedule to lock fencing, duplicate callbacks, scheduler overlap, DST and
child cancellation under the original scope.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```text
A reads awaiting at revision 7
B commits approval and pauses before wake
A resumes expiry attempt
restart Host and replay pending delivery
expect one winning receipt, one terminal edge and no outstanding claim
```

## Implementation changes

### PR 21A

[Implementation and regression case](0.2.0/pull-requests/21A.md)

After 19C,20C. Branch suggestion — `feat/020-state-races-a`.

Add deterministic interleavings, a bounded model of claim ownership and two-connection service
cases. Make each failure print the seed and transition order.

### PR 21B

[Implementation and regression case](0.2.0/pull-requests/21B.md)

After 21A. Branch suggestion — `feat/020-state-races-b`.

Repair any failing conditional transitions in their owners. Exercise Rust and TS decisions, typed
empty forms, timeout routing, two tenants with the same task ID and obsolete worker ACK.

## Acceptance and rollback

Require one durable terminal state and one downstream effect in every schedule. Assert all claims
drain. Preserve the existing event format and verify replay of a task already decided by 0.1.3. Keep
regression tests even if no product fix is necessary.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-host --all-features --test postgres postgres_human_tasks
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

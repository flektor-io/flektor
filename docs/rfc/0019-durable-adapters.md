# RFC 0019 — Custom persistence, queues and external effects

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0018](0018-remote-adapters.md)

## Evidence and ownership

The TS startWithJobs fallback can start an execution and enqueue jobs separately. A process failure
in between is a risk to test. Existing cluster cases cover redelivery and show why an external
destination must deduplicate. A custom durable implementation needs evidence of the same guarantees
as the built-in provider.

- [sdk/typescript/packages/runtime/src/rust-port-adapters.ts](../../sdk/typescript/packages/runtime/src/rust-port-adapters.ts)
- [sdk/typescript/packages/sdk/src/adapter-bundle.ts](../../sdk/typescript/packages/sdk/src/adapter-bundle.ts)
- [sdk/rust/src/host/composition.rs](../../sdk/rust/src/host/composition.rs)
- [engine/host-api/port-profile-inventory.json](../../engine/host-api/port-profile-inventory.json)
- [hosting/tests/postgres/migration_apply.rs](../../hosting/tests/postgres/migration_apply.rs)
- [apps/tests/cluster-tests/tests/cluster_harness.rs](../../apps/tests/cluster-tests/tests/cluster_harness.rs)

The [queue probe](evidence-0.2.0.md#reproducing-two-adapter-failures) reproduced a partial
write without a crash. Enqueue failed once. The same start returned duplicate and skipped
enqueue. Re-enqueuing every duplicate would also duplicate successful work. In 19B first
show the failure, then prove one intent survives on retry in both the delivered and pending
cases. Reject the simulated store at durable preflight if it lacks an atomic implementation.

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Store dispatch intent with execution state. A second independent enqueue cannot be made atomic by retry alone. Batch only up to the configured relay limit.

[execution guarantees](0.2.0/contracts/execution-guarantees.md) · [ports](0.2.0/inventories/ports.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Define a shared conformance suite for command receipts, expected revision, fencing, atomic execution
plus job intent, state and journal commit, cancellation, ordered outbox recovery and bounded queue
admission. Require one atomic state and intent write plus a recoverable outbox relay before
advertising durable production. Apply the [durability contract](0.2.0/contracts/durability.md). Preserve explicitly volatile adapters. Verify declared capabilities
against the actual methods. Reject incomplete queue pairs, missing authorities or conflicting SDK
and custom authorities before startup.

Keep logical effect identity stable across redelivery. Persist intent, deliver using the destination
idempotency mechanism, then mark confirmed. If a destination cannot deduplicate, expose unknown
delivery and a reconciliation path. Do not promise exactly-once external effects. Verify stale
worker ACK and lease expiry cannot advance work after reassignment. Use the existing platform for
waits and spawning.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```text
commit(execution, state, jobIntent, receipt)
crash(after_commit_before_ack)
recover(same_store)
assert one_execution && one_committed_intent
assert repeated_delivery.effect_id == first_delivery.effect_id
```

## Implementation changes

### PR 19A

[Implementation and regression case](0.2.0/pull-requests/19A.md)

After 18C. Branch suggestion — `feat/020-durable-adapters-a`.

Publish provider-neutral fixtures and minimal Rust and TS consumer examples. Identify every lower
crate needed by the existing external adapter consumer and expose only missing neutral contracts.

### PR 19B

[Implementation and regression case](0.2.0/pull-requests/19B.md)

After 19A. Branch suggestion — `feat/020-durable-adapters-b`.

Gate durable startup, implement the atomic or outbox path, and test a cut after each write, before
enqueue, after destination success and before ACK. Demonstrate volatile opt-in separately.

### PR 19C

[Implementation and regression case](0.2.0/pull-requests/19C.md)

After 19B. Branch suggestion — `feat/020-durable-adapters-c`.

Exercise two Hosts, ownership transfer, broker rebalance and destination deduplication. Verify
bounded retries, dead letters, quarantine and manual reconciliation with a non-idempotent fake.

## Acceptance and rollback

Run the same assertions for built-in PostgreSQL, one custom provider per SDK and an intentionally
incomplete bundle. Require zero orphaned executions or silently lost intents. Preserve unresolved
outbox rows on rollback and drain with the original compatible relay.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-host --all-features --test postgres migration_apply
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

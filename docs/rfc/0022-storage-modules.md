# RFC 0022 — PostgreSQL readiness and remaining modules

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0013](0013-host-composition.md), [RFC 0019](0019-durable-adapters.md), [RFC 0020](0020-replay-migrations.md), [RFC 0023](0023-admin-parity.md) for 22I only

## Evidence and ownership

The Host lists 16 connected modules. Deployments, queues and entities are
still outside is_connected. Existing storage implementations and protocol methods are starting
points. Selecting visibility without the top-level visibility options creates tables without
starting indexing. The composer enables each selected scope. It does not by itself establish what
happens to a previously enabled scope removed from configuration.

- [sdk/rust/src/host/config.rs](../../sdk/rust/src/host/config.rs)
- [sdk/rust/src/host/durability.rs](../../sdk/rust/src/host/durability.rs)
- [sdk/rust/src/host/visibility_options.rs](../../sdk/rust/src/host/visibility_options.rs)
- [hosting/src/storage_postgres_implementation](../../hosting/src/storage_postgres_implementation)
- [hosting/tests/postgres](../../hosting/tests/postgres)
- [docs/rfc/0008-postgres-modules.md](../../docs/rfc/0008-postgres-modules.md)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Separate activation from schema creation. Existing deployments may already have empty tables. Explicitly fence each active background owner and stop intake before closing its pool.

[postgres](0.2.0/contracts/postgres.md) · [adapter composition](0.2.0/contracts/adapter-composition.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Apply the [activation and client signatures](0.2.0/contracts/postgres.md#activation-and-client-signatures). Give each module an independent readiness check for schema, dependencies, installed ports,
background resources and successful scoped query or command. Keep historical table-only selection
safe. Require explicit activation for effects such as retention and dequeue. Publish the distinction
via effective config, Rust, TS and server diagnostics. Map project to namespace at the boundary.
Never infer a deletion policy from the presence of tables.

For visibility expose watermark and bounded counts, preserve cursors on key rotation with the
previous key, reject cross-scope cursors and test writes during pagination. Distinguish a Host
ceasing to index a scope from a database-wide disable operation. One replica must not disable
another replica's scope on startup. Define explicit authorized disable and rebuild operations. All
new background owners must acquire fenced leases and drain before storage closes.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const page = await app.executions.search({ filter, pageSize: 1, order })
if (page.nextCursor) {
  const next = await app.executions.search({ filter, pageSize: 1, order, cursor: page.nextCursor })
  assertDistinct(page.executions, next.executions)
}
```

Rust consumer sketch with fixture values and proposed helpers

```text
let storage = HostDurabilityOptions::Postgres {
    connection: secret, schema: None, base: None,
    modules: vec![HostStorageModule::Visibility], promise_escrow_key: None,
};
// Configure indexing on the adapter sections separately.
let sections = HostAdapterSections::default().with_visibility(search_options);
```

## Implementation changes

### PR 22A

[Implementation and regression case](0.2.0/pull-requests/22A.md)

After 13C,19C,20C. Branch suggestion — `feat/020-storage-modules-a`.

Implement readiness reporting and visibility parity. Verify rotation, lag, rebuild after restore,
scope removal with two Hosts, empty results and exact versus capped counts.

### PR 22B

[Implementation and regression case](0.2.0/pull-requests/22B.md)

After 22A. Branch suggestion — `feat/020-storage-modules-b`.

Verify existing archive.rs and retention with explicit policy, legal holds, pins and verified S3 archive
restore before pruning. Inject archive failure and prove nothing eligible for retry is deleted.

### PR 22G

[Implementation and regression case](0.2.0/pull-requests/22G.md)

After 22B. Branch suggestion — `feat/020-storage-modules-g`.

Verify existing retention and restore in Rust and TypeScript. Run the paired service cases before advertising readiness.

### PR 22C

[Implementation and regression case](0.2.0/pull-requests/22C.md)

After 22G. Branch suggestion — `feat/020-storage-modules-c`.

Verify existing batch_recovery.rs preview and apply. Verify stale previews, partial failure, restart,
bounded pages and duplicate receipts.

### PR 22H

[Implementation and regression case](0.2.0/pull-requests/22H.md)

After 22C. Branch suggestion — `feat/020-storage-modules-h`.

Verify existing batch recovery in Rust and TypeScript. Run the paired service cases before advertising readiness.

### PR 22D

[Implementation and regression case](0.2.0/pull-requests/22D.md)

After 22H. Branch suggestion — `feat/020-storage-modules-d`.

Connect deployment_registry.rs for placement, builds, rollout and stable pins. Check old workers
cannot claim incompatible work and rollback preserves active pins.

### PR 22I

[Implementation and regression case](0.2.0/pull-requests/22I.md)

After 22D,23A. Branch suggestion — `feat/020-storage-modules-i`.

Expose and verify deployment management in Rust and TypeScript. Run the paired service cases before advertising readiness.

### PR 22E

[Implementation and regression case](0.2.0/pull-requests/22E.md)

After 22I. Branch suggestion — `feat/020-storage-modules-e`.

Connect vqueue.rs quotas, reschedule and dequeue. Assert fair progress, bounded backlog, lease
expiry and duplicate delivery handling.

### PR 22J

[Implementation and regression case](0.2.0/pull-requests/22J.md)

After 22E. Branch suggestion — `feat/020-storage-modules-j`.

Expose and verify virtual queue in Rust and TypeScript. Run the paired service cases before advertising readiness.

### PR 22F

[Implementation and regression case](0.2.0/pull-requests/22F.md)

After 22J. Branch suggestion — `feat/020-storage-modules-f`.

Connect entities.rs registration, inbox and outbox. Test serialized commands per key, parallel
independent keys and idempotent receipts after restart.

### PR 22K

[Implementation and regression case](0.2.0/pull-requests/22K.md)

After 22F. Branch suggestion — `feat/020-storage-modules-k`.

Expose and verify entity command in Rust and TypeScript. Run the paired service cases before advertising readiness.

## Acceptance and rollback

Each module pair includes Rust and TS public consumer cases, server wiring, migrations, authorization,
shutdown and an absent-module case. Reuse existing ports. Flip the capability row only with a
positive service assertion. Disable new workers before rollback, retaining all tables and pending
obligations.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-host --all-features --test postgres visibility
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

# RFC 0020 — Persisted upgrades, migration receipts and rollback

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0015](0015-control-recovery.md)

## Evidence and ownership

The migration fixture creates a Host using from_runtime_with_broker. It lacks explicit scoped
credentials for the test organization. Both consumers previously failed before Apply with
AUTHORIZATION_DENIED during planning. The Rust test needs three scope variables beyond the endpoint
and token. The client feature enables the required protocol feature. A passing SubmitControl receipt test cannot
establish ApplyMigration behavior.

- [apps/loopback/src/bin/postgres-migration-conformance-host.rs](../../apps/loopback/src/bin/postgres-migration-conformance-host.rs)
- [scripts/conformance/migrations/README.md](../../scripts/conformance/migrations/README.md)
- [scripts/conformance/migrations/drop_first_apply_response.py](../../scripts/conformance/migrations/drop_first_apply_response.py)
- [sdk/rust/tests/migration_live_host.rs](../../sdk/rust/tests/migration_live_host.rs)
- [sdk/typescript/packages/sdk/src/__tests__/migration-live-host.test.ts](../../sdk/typescript/packages/sdk/src/__tests__/migration-live-host.test.ts)
- [hosting/src/embedded_host.rs](../../hosting/src/embedded_host.rs)

### Authorization path verified on the integrated source

The broker constructor delegates to the default profile. The Host initializes an empty credential
list. The fixture then constructs the server without installing grants. A valid bearer can therefore
pass authentication without satisfying the operation's scoped authorization check. The test-only
grant_test_organization helper grants every role and is unavailable to the binary.

Install both test identities once before moving control into HostServer. Use
[ScopedControlCredential::static_token](../../hosting/src/embedded_host/scope_credentials.rs)
with separate ephemeral values of at least 64 bytes and valid nonempty grants. Select the narrowest
built-in roles that cover the fixture scope. Give the negative identity access only to a sibling
scope. Assert that a denied plan never reaches the store. Verify each permission independently.

| Control method | Required permission | Dispatch owner |
| --- | --- | --- |
| PlanMigration | execution.migrate.plan | [workflow](../../hosting/src/embedded_host/control/workflow.rs) |
| ApplyMigration | execution.migrate.apply | [migration](../../hosting/src/embedded_host/control/migration.rs) |
| GetMigrationReceipt | execution.migrate.read | [migration](../../hosting/src/embedded_host/control/migration.rs) |

Fixture sketch with grants selected from the [authorization contract](../../engine/host-api/src/ports/authorization.rs)

```text
let allowed = ScopedControlCredential::static_token(client_token, fixture_grants)?;
let sibling = ScopedControlCredential::static_token(other_token, sibling_grants)?;
control.configure_scope_credentials(vec![allowed, sibling])?;
```

This explains the pre-Apply denial path. It does not establish that the later receipt test passes.

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Use pinned old writers and restore a copy. A fresh empty schema cannot prove replay. Bound scans by page and avoid loading entire histories before checking their versions.

[investigations](0.2.0/investigations/README.md) · [execution guarantees](0.2.0/contracts/execution-guarantees.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Use an ephemeral TLS database and an isolated loopback Host. Provision only fixture scopes and
required permissions, including host.status.read and migration permissions resolved from the
catalog. Keep a denied caller. Seed v1 and v2 definitions and deterministic leased, compatible and
stale runs for each SDK and CLI. Confirm readiness and a successful authorized plan before arming
the proxy. Emit safe operation IDs and counts only. Do not weaken production defaults.

Build a fixture set using the released 0.1.3 writer. Include pending timers, locks, promises, active
human tasks, completed effects, outstanding deliveries, pinned definitions, snapshots before and
after compaction and a terminal record. Copy the database before upgrade. Run explicit migration
twice, verify readiness without relying on automatic schema changes, then resume on 0.2.0. Compare
decisions, revisions, outcomes and effect IDs after replay, reset and restart-as-new.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```text
plan(v1, v2) -> applicable
apply(plan, command_id) -> response lost after commit
receipt(command_id) -> applied at revision R
apply(same plan, same id) -> same transition
apply(changed target, same id) -> conflict
```

## Implementation changes

### PR 20A

[Implementation and regression case](0.2.0/pull-requests/20A.md)

After 15C. Branch suggestion — `feat/020-replay-migrations-a`.

Repair the scoped fixture, seed setup, live variables and executable commands. Add a smoke check
that fails if a service case returns early or the proxy never observes a successful Apply.

### PR 20B

[Implementation and regression case](0.2.0/pull-requests/20B.md)

After 20A. Branch suggestion — `feat/020-replay-migrations-b`.

Run Connect response loss in Rust and TypeScript and gRPC loss in the CLI. Check blockers, stale
plan, duplicate command, altered content and receipt access after Host replacement.

### PR 20C

[Implementation and regression case](0.2.0/pull-requests/20C.md)

After 20B. Branch suggestion — `feat/020-replay-migrations-c`.

Generate version-pinned replay fixtures and rehearse upgrade and rollback. Preserve an isolated
database backup. Reject incompatible records before modifying them and document a restore procedure.

## Acceptance and rollback

Capture old and new binary versions, schema versions, expected journal changes and receipt
identities. Test downgrade only on a copy. Where the old reader cannot consume new records, quiesce
writers, restore the pre-upgrade snapshot and reconcile later effects before reactivation.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-sdk --features client --test migration_live_host -- --ignored --nocapture
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.

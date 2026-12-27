# Upgrade the engine with live executions

Flektor pins each execution to the operator, package, asset, protocol, deployment, and definition
versions used when it starts. A new engine can refresh compatible pins automatically. An incompatible
semantic change pauses delivery until an operator re-pins or migrates the execution.

## Before deploying an engine

1. [Identify eligible peers](worker-rollout.md#identify-eligible-peers) from the contract digest of
   the target Host and of each worker. The `compatibleWith` list of the Host contract bundle can be
   empty, and it does not apply to the worker activation stream. See the draft exception in
   [feature 24](../features/24-versioning-compatibility-and-contracts.md).
2. Review the engine change for operator schema, package, required port, and required asset changes.
   Presentation-only descriptor changes do not change execution identity.
3. Deploy the new Host while the previous Host and worker cohort remain available. Attach to the
   new Host only workers that are eligible for it. Drain and retire the old cohort after the new
   cohort is serving work.
4. Before the new Host writes to the shared database, know [which build can reopen those
   writes](worker-rollout.md#roll-back).

Contract digest compatibility covers worker negotiation only. It does not migrate persisted
execution records. The record version rules are listed in
[feature 24](../features/24-versioning-compatibility-and-contracts.md), and the rolling procedure is in
the [worker rollout guide](worker-rollout.md).

## Resolve an incompatible execution pin

When delivery encounters an unavailable or semantically changed dependency, the runtime pauses the
execution and records `PINNED_DEPENDENCY_UNAVAILABLE` or `PINNED_DEPENDENCY_MISMATCH`. Inspect the
error details and timeline to identify the dependency and pinned/live versions. Re-pin only after
the operator or package change has been reviewed.

`RepinExecution` requires the `execution.repin` permission, an expected revision, and a command ID.
It recomputes pins from the live Host registry and commits the pin change and control receipt
atomically. The execution remains paused, so resume it separately after reviewing the updated pins:

```sh
flektorctl execution repin exec-123 --expected-revision 12 \
  --command-id repin-2026-11-17-001 --reason "Reviewed operator upgrade"
flektorctl execution resume exec-123 --expected-revision 13 \
  --command-id resume-2026-11-17-001
```

Reuse the same command ID when recovering a lost response. Do not edit persisted execution state to
replace a pin. The CLI and Control Service use the same audited path.

## Migrate an execution to a new workflow version

Use migration when the workflow definition changes. The exact target version must already be
registered and validated. Planning computes the target pins using the live Host registry and reports
stable blockers for unavailable operators, inconsistent verified package metadata, and missing or
invalid asset pins. Do not apply a plan while it has blockers.

```sh
flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0
```

Review the returned `classification`, `blockers`, `pinDigestBefore`, `pinDigestAfter`, `revision`,
`expiresAt`, and `planDigest`. Apply the plan before it expires, using the exact revision and digest
from that response:

```sh
flektorctl execution migrate apply --execution-id exec-123 \
  --plan-digest sha256:... --plan-expires-at 2026-11-17T12:00:00Z \
  --target-version 2.0.0 --expected-revision 12 \
  --command-id migration-2026-11-17-001
```

The Host rebuilds the plan before applying it. A changed registry, target, revision, or expiry makes
the request stale; plan again and review the new blockers and pin digests. The migration transaction
commits the new definition and pins together with its receipt. Query the receipt after an uncertain
response:

```sh
flektorctl execution migrate receipt --execution-id exec-123 \
  --command-id migration-2026-11-17-001
```

The receipt records the pin digests before and after the migration. An unavailable target dependency
must be installed or registered before planning again.

## Upgrade a verified plugin package

The Host registry receives package metadata from verified installed plugins. A new package version
with the same operator identity is compatible and refreshes its package pin during delivery. A
changed operator identity pauses delivery. Re-pin after reviewing the change, or restore the earlier
verified package before re-pinning. Package installation, verification, and retirement policies are
unchanged by execution pinning.

## Evidence and owners

The owning implementation is `engine/runtime/src/engine/wiring.rs` for pin planning and validation,
`engine/host-api/src/domain/workflow/migration.rs` for migration plan application, and
`hosting/src/embedded_host/control/` for audited re-pin and migration control. The pin behavior is
covered by `engine/runtime/src/engine/wiring/tests.rs` and
`engine/runtime/src/engine/wiring/tests/package_pins.rs`; migration receipts are covered by embedded
Host tests and `sdk/rust/tests/migration_live_host.rs`.

# RFC 0013: Pending work of the PostgreSQL modules

- **Status:** Draft
- **Target:** after 0.1.3
- **Depends on:** [RFC 0008](0008-postgres-modules.md)

## Summary

0.1.3 ships without part of [RFC 0008](0008-postgres-modules.md). This RFC records what is left, in
enough detail to start from a new session: the state of the code, the missing work of each module,
a proposed design, the files to change, how to validate, and when each delivery is done.

It replaces the statement of RFC 0008 that all modules ship in 0.1.3. A module that is not connected
keeps its current behavior: selecting it creates its tables and adds no SDK feature.

## State

| Module | State | Delivery |
| --- | --- | --- |
| `quarantine`, `locks`, `human-tasks`, `visibility`, `artifacts` | Connected on `main` | #137 |
| `human-tasks` list operation, `batch` | Connected | #138 |
| `retention` | Not connected. Planned with the S3 archive of [RFC 0005](0005-s3-object-storage.md) in its own pull request | Check `main` first |
| `deployments` | Not connected. A draft exists | This RFC |
| `queues` | Not connected | This RFC |
| `entities` | Not connected | This RFC |

Verify this table before you start: `HostStorageModule::is_connected` in
`sdk/rust/src/host/config.rs` is the authority.

## Definition of done

The definition of RFC 0008 applies to each module. In short: the Host composes its ports and
background tasks, the control or admin protocol has its operations with authorization and audit,
both SDKs expose them, `flektor-server` accepts it, `is_connected` returns true, the status
inventory changes, a module that is not selected returns a typed error that names it, and service
and end-to-end tests pass.

## Where a module is composed

| Concern | File |
| --- | --- |
| Ports and resources of a module | `sdk/rust/src/host/durability.rs` |
| Optional settings shared by both SDKs and `flektor-server` | `HostAdapterSections` in `sdk/rust/src/host/sections.rs` |
| Normalization and validation of options | `sdk/rust/src/host/config.rs` |
| Connected flag | `HostStorageModule::is_connected` in `sdk/rust/src/host/config.rs` |
| Secret references of a section | `sdk/rust/src/host/adapters.rs` |
| Host server and worker streams | `sdk/rust/src/host/internal.rs`, `apps/cli/src/server_profile.rs` |
| Control server over the runtime ports | `hosting/src/embedded_host.rs` |

Put a new setting in `HostAdapterSections`, which is `non_exhaustive`. A new field in an existing
variant of a public enum such as `HostDurabilityOptions::Postgres` breaks semantic versioning.

The `batch` delivery is the smallest complete example: two connector ports in `durability.rs`, the
connected flag, a Host test, and documentation.

## `deployments`

### Exists

- `PostgresDeploymentRegistry` implements `DeploymentRegistryPort`
  (`engine/host-api/src/ports/deployment.rs`), with service tests.
- A start pins the build that the rollout policy selects when the registry port is present
  (`select_start_deployment` in `engine/runtime/src/engine/lifecycle/start/receipt.rs`).
- The admin service has rollout policy and build state operations (`hosting/src/admin.rs`), and the
  Rust and TypeScript admin clients call them.
- The worker broker routes a pinned activation only to a compatible build.
- `PlacementWorkerAdmission::with_deployment_registry` registers a build when a worker connects
  (`hosting/src/transport_impl/engine_service/engine_worker.rs`). `apps/loopback` uses it. The
  TypeScript remote worker sends `buildId` and `deployment`.

### Missing

1. The Host does not compose the registry.
2. A served Host admits workers with `DirectWorkerAdmission`, which records no build.
3. A Host does not know the product scope under which to record a build.
4. Nothing shows that the Rust SDK has a remote worker that sends a build identity. Confirm it
   before you design that part.

### Proposed design

- Register `DeploymentRegistryConnectorKey` when the module is selected. `cluster` is installed
  with it.
- Add `HostAdapterSections::deployments` with `organization`, `namespace`, and `environment`.
  Without it, a Host serves the rollout operations and records no build.
- Wrap the direct admission: admit, then register the build with the identity of
  `FlektorRuntime::deployment_mutation_identity`. The registry rejects an identity that is not a
  live member of the cluster, so the fixed identity of the broker (`engine-local`) cannot be used.

The branch `claude/project-thread-pquyka` has a draft of this design in the commit
`feat(host): draft the deployments module connection`, on top of #138. It compiles. It has no tests,
no generated files, no documentation, and does not handle `flektor-server`.

### Acceptance

A Host with the module and the section: a worker connects with a build, the build appears in the
admin list, a rollout policy pins a new execution to it, and only that build receives it. A rollout
policy with no compatible worker must be visible to the operator.

## `queues`

### Exists

- `PostgresVQueue` implements `VQueuePort` (`engine/host-api/src/ports/vqueue.rs`): `enqueue`,
  `next` with a lease, `transition`, `stats`, `active_queues`, and `set_paused`. It has service tests
  in `hosting/tests/postgres/postgres_vqueue.rs`.

### Missing

Everything above the store: a Host port, protocol operations, authorization (the permission
`QueueControl` exists), audit, both SDK clients, a consumer API, CLI commands, and errors for a Host
without the module. No runtime operator uses a virtual queue. Audit this before you design, because
RFC 0008 does not cover operators.

### Proposed design

- Control operations for enqueue, take next, transition, statistics, list active, and pause.
- Take next returns a lease, and the consumer API of each SDK is a loop over take next and
  transition (`ItemTransition` in `engine/host-api/src/queue/item.rs`). The port has no renewal
  operation, although `Start` carries a lease expiry. Decide how a long item keeps its lease.
- Keep the queue of jobs of the engine unchanged. These are queues of the application.

### Open questions

- Is a workflow operator that enqueues part of this delivery?
- What happens to an item whose lease expires while its consumer still works?

## `entities`

### Exists

- Ports in `engine/host-api/src/ports/entity.rs` and `engine/host-api/src/entity/command.rs`:
  handler, invocation, definition registry, store, inbox, and command outbox.
- `PostgresEntityStore`, `PostgresEntityInbox`, `PostgresEntityCommandOutbox`, with service tests in
  `hosting/tests/postgres/postgres_entities.rs`.
- `EntityInvoker` and `EntityCommandRunner` in `engine/runtime/src/entity/invoke.rs`, and in-memory
  implementations beside them.
- The Rust SDK exports the handler and definition types.

### Missing

- Composition of the three stores and of `EntityInvoker` in the Host.
- Handler registration that reaches a served Host from both SDKs, including TypeScript and remote
  workers.
- A background dispatcher of the inbox and a relay of the command outbox.
- Protocol operations to invoke and inspect an entity, with authorization and audit.

### Proposed design

Deliver in two steps. First, in-process handlers of the Rust SDK with the three stores, the inbox
dispatcher and the outbox relay. Second, remote handlers: they need a way for a worker to declare
entity handlers in its hello and to receive their activations, which is a protocol change.

`entities` and `queues` are the largest modules. The owner decides which release carries them.

## Smaller pending items

Each one was checked in the code on 2026-12-31. Only the first batch item and the indexer were
exercised by a test.

- **A workflow cannot release a lock with `core.lock`.** `core.lock` returns `fencingToken` as a
  number, the input schema of the operator declares it a string
  (`engine/core/src/application/operators/schema.rs`), and the planner accepts only a number
  (`compile_lock` in `engine/core/src/application/plan/control_flow/implementation.rs`). Write a
  test that acquires and then releases by reference, and make the schema and the planner agree.
- **Human tasks are listed per execution only.** There is no list of the awaiting tasks of a scope.
- **Custom search attributes cannot be set**, so `visibility` indexes none.
- **Batch:** the Host tests cover preview, apply, and read. Pause, resume, and cancel have no test
  through a Host. A preview needs the `visibility` section.
- **The search indexer still ends on other errors.** #138 makes it survive conflicts, stale leases,
  and timeouts. A lost database connection still ends its task until a restart. Decide whether it
  should retry with a backoff.
- The capability row `postgres-table-only-modules` of
  `contracts/1.0.0/sdk-capability-matrix.json` still names connected modules. Correct it.

## How to validate

- Service tests need Docker and `FLEKTOR_TEST_SERVICES=1`. Without them the PostgreSQL tests pass
  without running.
- CI stops at the first crate that fails. Run the affected crates with
  `--all-features --all-targets --no-fail-fast`. A full workspace run needs about 26 GB of disk.
  The script tests can leave tens of GB in `/tmp/flektor-quickstarts`.
- `./scripts/check.sh guards` covers the architecture rules, the sleep allowlist
  (`scripts/config/sleep-allowlist.json`), and the configuration inventory
  (`scripts/internal/configuration-inventory.json`, which needs a row for each new constant). CI also
  checks the source concentration baseline, the tooling inventory, and the session inventory.
- Generated files: run `bash scripts/sync_generated.sh --write --only <targets>`. Without `--only`
  it takes more than 30 minutes. For contracts: `contracts,package-assets`, then `--write-baseline`,
  then `package-assets` again, then `references`. A new schema property needs `schemas` first.
- A new RPC touches both copies of the proto (`transport/proto` and `hosting/proto`), the
  `ControlHost` trait and its gRPC, embedded, REST, and Connect JSON implementations, the retry and
  operation catalogs of the contracts, `docs/security/control-authorization.md` with its test, the
  session inventory, both SDKs, and the CLI.
- The Host limits search queries per minute. A test must poll slowly.
- Proto JSON writes 64-bit integers as strings and field names in camel case. An SDK type that
  expects numbers or snake case fails or ignores the value without an error.

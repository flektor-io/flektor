# RFC STORAGE-04 · Enable optional durable capabilities from the SDKs

**Implemented · P2 · SDK and Host composition owners**

## Context and problem

[STORAGE-02](RFC-STORAGE-02-schema-modules.md) lets a user install the tables of a module. Installing
tables does not enable the capability. The [SDK composition](../../sdk/rust/src/host/durability.rs) does
not connect the PostgreSQL stores for promises, schedules, human tasks, entities, virtual queues, locks,
visibility, batches, retention, deployments, artifacts, or quarantine. Rust users can only connect them
through the lower-level Host package, and TypeScript users cannot connect them.

A module that creates tables with no usable feature would confuse the user.

## Starting point and prerequisites

**First task** — Trace one durable promise from an SDK option to its PostgreSQL row.

- Use the module selection and typed errors of [STORAGE-02](RFC-STORAGE-02-schema-modules.md).

This RFC does not block the first three. It can wait until after the first release.

## Proposed work

1. For each optional module, record the port, the PostgreSQL store, the background work, the required
   configuration, the authorization, and the public operations in Rust and TypeScript. Classify it:

| Class | Meaning |
| --- | --- |
| Ready | The store, the runtime path, and the public operations exist; only composition is missing |
| Incomplete | A runtime path, a background task, or a public operation is missing |
| Internal | No SDK user needs it directly |

2. Connect the Ready modules when they are selected. The selection is the only switch: it installs the
   tables, creates the adapter, and starts its background work. Do not add a second flag per capability.
3. Start with `promises` and `schedules`. The Host already has
   [promise composition](../../hosting/src/host/builder/promises.rs) and a
   [schedule dispatcher](../../hosting/src/embedded_host/schedules/dispatch.rs). The first task and the
   classification must confirm the order.
4. Require explicit settings where a safe default does not exist, such as the escrow key for awakeable
   tokens or an object store for `artifacts`. Report a missing setting while the Host is built.
5. Until a module is connected, the SDK and the CLI must say that selecting it creates tables but adds
   no SDK feature. Mark this in the [status page](../reference/status.md).
6. Treat each connected module as a separate change with its own documentation and tests.

## Acceptance criteria

- A clean Rust consumer and a clean TypeScript consumer select a module, migrate, start, use the
  capability, restart the process, and find the durable result.
- Without the module, the same operation returns the same typed capability error in both SDKs.
- Selecting a module does not weaken authorization or product scope checks.
- Background work stops when the Host stops and does not run for modules that are not selected.
- The documentation lists which modules each SDK can use.

## Scope and rollback

Do not add new durable capabilities or change the behavior of the existing stores. Leave Incomplete
modules for their own proposals. Disconnecting a module from the SDK leaves its tables and data in place.

## Verification and handoff

Run `bash ./scripts/check.sh fast <package>`, the focused Host and SDK tests with a positive test count,
and the `api`, `contracts`, and `generated` suites for public options. Follow the
[contract policy](../features/24-versioning-compatibility-and-contracts.md) and the
[repository instructions](../../AGENTS.md). Record the revision, commands, results, and open risks here.

## Implementation record

**First task.** A durable promise starts at the durability options, not at a separate switch. The module
selects the store, the store needs an escrow key, and the first settled promise showed a defect: a Code
workflow that waited for its own awakeable did not end. Settlement deleted the encrypted token, and the
replay that followed needs it.

**Classification.** The state is that of the revision that contains this record.

| Module | Port and PostgreSQL store | Background work | Configuration | Authorization and public operations | Class |
| --- | --- | --- | --- | --- | --- |
| `promises` | `DurablePromisePort`; `PostgresPromiseStore` | Expiry and wake dispatch of the runtime | `promiseEscrowKey`; `promises.*` limits | Scoped settlement token; settle and read in both SDKs | Ready, connected |
| `schedules` | `ScheduleStorePort`; `PostgresScheduleControlStore` | Schedule dispatcher of the Host | `schedules.*` limits | `schedule.control`, `schedule.backfill`; schedule family in both SDKs | Ready, connected |
| `artifacts` | `PostgresBlobReferenceRegistry` | Upload recovery and collection | An object store, with no option in either SDK | No SDK operation | Incomplete |
| `visibility` | `PostgresVisibilityIndexer`, `PostgresVisibilityQuery` | Indexer | Each scope must be enabled, with no option for it | `WorkflowRead`; execution queries exist, but no managed Host installs the provider | Incomplete |
| `retention` | `ArchiveStorePort`; `PostgresArchiveStore` | Archive and purge | An object store for archives | Archive RPCs exist; the store is only used with S3 | Incomplete |
| `batch` | `BatchPreviewPort`, `BatchLedgerPort`; two stores | Batch recovery when the Host starts | Needs `visibility` | `execution.bulk`; batch RPCs exist | Incomplete until `visibility` is connected |
| `deployments` | `DeploymentRegistryPort`; `PostgresDeploymentRegistry` | Rollout | None defined | Host Admin only | Internal |
| `locks` | `LockPort`; `PostgresLockPort` | Missing: a release does not wake the waiters in PostgreSQL | None | Used by the `LOCK` node | Incomplete |
| `queues` | `VQueuePort`; `PostgresVQueue` | Claim and expiry | None defined | No SDK operation | Internal |
| `entities` | `EntityStorePort`, `EntityInboxPort`; three stores | Entity command outbox | None defined | No remote operation | Incomplete |
| `human-tasks` | `HumanTaskPort`; `PostgresHumanTaskStore` | Expiry through the runtime | None | The control protocol completes tasks; neither SDK has the operation | Incomplete |
| `quarantine` | `QuarantinePort`; `PostgresQuarantineStore` | Reprocessing | None defined | No consumer of the port | Incomplete |

**Selection.** The module is the only switch. `promises` also requires `promiseEscrowKey`, and the Host
rejects the option when either one is missing. `flektorctl storage` lists the selected modules that only
create tables in `unconnected`, and the status page marks them as planned.

**Schedule audit.** Schedule changes require an audit, and no durable Host had one. The `schedules`
module has a second migration that adds `flektor_workflow_schedule_audit`, so all modules have 75 tables.
An audit port that the Host installs still takes precedence.

**Changes outside composition.** These defects made the connected features unusable:

- The PostgreSQL promise store deleted the encrypted awakeable token at settlement or expiry. It now
  keeps it until the execution is deleted, as the in-memory store does. This changes an existing store,
  which the scope of this RFC excludes; without it no Code workflow could finish after its callback. The
  token is still encrypted, and it cannot settle its promise twice.
- The Rust schedule client could not read the Protobuf JSON of a real Host, which writes a revision as a
  string and a status as a name.
- Neither SDK sent the schedule revision that the Host requires for a backfill. `backfill` now takes the
  expected revision as its last argument, which changes both public signatures.
- The TypeScript client did not encode a Protobuf one-of, so the Host received a schedule without its
  target and a settlement without its outcome.
- A TypeScript Code workflow failed when it resumed after a `boundary`, because the replay skipped the
  command of a boundary that already had a result.
- Every TypeScript Host with PostgreSQL durability and no Host operator failed to start. The SDK always
  opened a PortBridge for application functions, and a durable Host accepts one only for operators.

**Limit.** `WAIT_CALLBACK` and `PROMISE` nodes only return the digest of their token. An SDK user gets a
token from a Code awakeable.

**Evidence.** `sdk/rust/tests/host_composition.rs` and
`sdk/typescript/packages/sdk/src/__tests__/durable-modules.conformance.test.ts` select each module,
migrate, start, restart the Host, and read the durable result. They also compare the typed error of a
Host without the modules. `hosting/tests/postgres` covers the stores, the audit, and the migrations.

[Series index](RFC-product-roadmap.md) · Source review `4e4b80f`.

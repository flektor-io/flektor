# RFC STORAGE-02 · Install only the PostgreSQL modules that a Host needs

**Implemented · P1 · Host PostgreSQL storage, SDK and CLI owners**

## Context and problem

Every Flektor user creates every table. The [SDK composition](../../sdk/rust/src/host/durability.rs)
connects only storage, state, the job queue, timers, membership, and activations. Human tasks,
entities, virtual queues, batches, archives, and other capabilities cannot be enabled from the SDK, but
their tables are still created, checked, and backed up.

The [migrator](../../hosting/src/storage_postgres_implementation/migrations.rs) causes this. It has one
version sequence, requires the latest version at startup, and checks privileges on a fixed list of 31
tables that belong to many capabilities.

After [STORAGE-01](RFC-STORAGE-01-table-consolidation.md) there are 74 tables. This RFC reduces the
default installation to 29 and offers a minimum of 19.

## Starting point and prerequisites

**First task** — Run one durable workflow with only the tables of the minimal base.

- Use the 74 tables of [STORAGE-01](RFC-STORAGE-01-table-consolidation.md).

The counts and dependencies come from reading the source at the revision below. The first task must
prove them. If the minimal base needs another module, correct the table in this RFC first.

## Decision

A *module* is a group of tables that is installed, versioned, and checked together. A user selects
modules in the durability configuration. Migration and startup read the same selection.

### Modules

| Module | Tables | Contents | Requires |
| --- | ---: | --- | --- |
| `core` | 15 | Executions, journal, claims, job outbox, flow control releases, receipts, schema and backup control | None |
| `state` | 2 | Key-value state, also used by flow control and tenant policies | `core` |
| `timers` | 2 | Waits and one-time dispatch | `core` |
| `cluster` | 3 | Engine membership and worker activations | `core` |
| `events` | 3 | Source bindings, ingress events and wakes | `core` |
| `registry` | 4 | Workflow versions, tags and history | `core` |
| `promises` | 7 | Promises, compositions, callbacks and awakeable tokens | `core` |
| `artifacts` | 7 | Blob references, object catalog and S3 records | `core` |
| `batch` | 6 | Batch recovery previews and ledger | `visibility`, `retention` |
| `deployments` | 5 | Worker builds, placement and rollouts | `cluster` |
| `schedules` | 4 | Recurring workflows | `core` |
| `visibility` | 4 | Search index | `core` |
| `retention` | 4 | Policies, archives and holds | `core` |
| `locks` | 2 | Resource locks and waiters | `core` |
| `queues` | 2 | Virtual queues | `core` |
| `entities` | 2 | Entities and their command outbox | `core` |
| `human-tasks` | 1 | Human tasks | `core` |
| `quarantine` | 1 | Quarantined ingress payloads | `core` |

The `core` count includes `flektor_command_receipts`, which several modules share. After STORAGE-01,
every foreign key that crosses modules points to `core`.

### Bases

| Base | Modules | Tables |
| --- | --- | ---: |
| `standard` (default) | `core`, `state`, `timers`, `cluster`, `events`, `registry` | 29 |
| `minimal` | `core`, `state`, `timers` | 19 |

`standard` keeps everything that the SDK connects today. `minimal` is an explicit choice for one
process without remote workers, durable event ingress, or a durable workflow registry. A Host that
asks for one of those capabilities on the minimal base must fail while it is built.

### Configuration

The PostgreSQL variant of `HostDurabilityOptions` gains two optional fields:

```json
{
  "backend": "postgres",
  "connection": { "type": "secret_ref", "reference": "env:FLEKTOR_DATABASE_URL" },
  "base": "standard",
  "modules": ["promises", "schedules"]
}
```

`modules` adds to the base, and dependencies are added automatically. An unknown name is a
configuration error. The CLI offers the same choice:

```text
flektorctl storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL --module promises
flektorctl storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL --base minimal
```

The [configuration guide](../features/21-configuration-and-deployment.md) documents these fields and flags.

### Migration and startup

- Each module has one descriptor with its name, dependencies, tables, and ordered SQL files. The
  migrator, the privilege check, and the documentation read the descriptors.
- `flektor_schema_migrations` uses `(module, version)` as its key and keeps the checksum.
- Migration covers the selected modules, their dependencies, and the modules that are already
  installed. It applies dependencies first and keeps the current advisory lock.
- Removing a module from the configuration never drops a table. Uninstalling is out of scope.
- Startup requires the selected modules. It also checks version, checksum, and privileges for every
  installed module, because the Host may have to write to it. A missing module produces a typed error
  that names the module and the migration command. An installed module that the binary does not know
  stops startup.
- Migration stays an explicit step. A Host never creates tables.

### Required and installed are different

Two Hosts can share a database with different selections. If one Host has no `visibility` in its
configuration and skips the index, searches lose executions without an error. Two rules prevent that:

1. The configuration says which modules a Host *requires*.
2. Behavior that protects shared data depends on which modules the database has *installed*.

The Host reads the installed set at startup and keeps it for frequent operations, such as commits.
Infrequent operations that delete data read the installed set inside their transaction. They must not
trust the stored value: a purge could otherwise delete an execution that an archive or a hold protects.

After adding a module, restart every Host that uses the database before using the module. For
`visibility`, this means before enabling a product scope. If a Host missed updates, rebuild the index.

## Proposed work

1. Write the module descriptors and a test that assigns each table to exactly one module.
2. Remove the SQL that joins modules unconditionally:

| Operation | Current coupling | Change |
| --- | --- | --- |
| Start and commit | Reads the visibility settings on every transition | Skip it when `visibility` is not installed |
| Activation claim | Joins deployment builds and workers | Without `deployments`, claim only activations that have no build pin |
| Execution purge | Reads archives | Check the archives when `retention` is installed, inside the transaction |
| Archive and purge checks | Read activations and the search index | Check only installed modules, inside the transaction |
| Backlog metrics | Join the entity, blob and promise outboxes | Report only installed outboxes |
| Processed row cleanup | Sweeps visibility updates and activations | Sweep only installed modules |
| Organization removal | Deletes workflows, entities and source bindings | Delete from installed modules, inside the transaction |
| Privilege check | Fixed list of 31 tables | Use the tables of the installed modules |

3. Each optional store checks its module when it is built and returns a typed error if it is missing.
   A missing table must never reach a caller as a generic database error.
4. Change the SDK composition so that it creates only the adapters of the selected modules. The Host
   builder creates an event broker whenever it has a store and a queue; make that depend on `events`.
5. Report status, migration results, and backup points per module. A backup point stores the version of
   each installed module. Restore accepts it only if the binary supports all of them.
6. Add the configuration and the CLI flags. Update the generated TypeScript types from their source.

Selection starts with the files of [STORAGE-03](RFC-STORAGE-03-clean-baseline.md), because the current
chain cannot be split by module. Ship both RFCs in the same release.

## Alternatives

- **Cargo features.** The schema would depend on how a binary was compiled, and TypeScript users could
  not choose. Two binaries could disagree about one database.
- **Create tables on first use.** Production roles would need permission to change the schema, and
  migration would stop being explicit.
- **One PostgreSQL schema per module.** It organizes the names but still needs the same versioning and
  decoupling, and it complicates the existing custom schema option.
- **Minimal as the default.** It creates fewer tables, but remote workers and durable events would stop
  working without extra configuration.

## Acceptance criteria

- `standard` creates 29 tables, `minimal` creates 19, and a full selection creates 74.
- The Host service tests pass on `standard`. A workflow with state, a timer, a retry, and a process
  restart passes on `minimal`.
- For each optional module, a test installs only that module and its dependencies on `minimal` and runs
  its store tests. This finds undeclared dependencies.
- Adding a module to a database with data keeps the data and changes no other module.
- Two Hosts with different selections share one database with `visibility` installed, and the index
  contains the executions of both.
- A purge does not delete a held or archived execution when `retention` was installed after the Host
  started.
- Startup errors cover a missing module, an unknown module, a wrong checksum, and a missing privilege.
- A benchmark compares commits with and without `visibility` installed. Report the result; do not
  assume an improvement.

## Compatibility and rollback

The public types for status, migration reports, and backup points change. Review the Rust API
baselines, the generated TypeScript types, and the CLI output under the
[contract policy](../features/24-versioning-compatibility-and-contracts.md). Make this change before
the first publication. Afterwards it needs a compatibility plan.

If the minimal base is not viable, keep `standard` and the optional modules and drop only `minimal`.

## Verification and handoff

Run `bash ./scripts/check.sh fast <package>` for each owner, the PostgreSQL service tests with a
positive test count, and the `api`, `contracts`, and `generated` suites. Update
[persistence](../features/15-persistence-and-storage.md),
[configuration](../features/21-configuration-and-deployment.md), and the
[PostgreSQL guide](../../hosting/postgres.md). Follow the [repository instructions](../../AGENTS.md).
Record the revision, commands, results, and open risks here.
[Series index](RFC-product-roadmap.md) · Source review `4e4b80f`.

## Implementation record

**First task.** The minimal base runs a workflow with state, a retry, a delay, and a process restart. It
showed that a commit always checked the engine lease in `cluster`. Without that module, the Host is one
process that keeps its lease in memory, so the commit does not read the table. Signals need `events`.

**Counts.** `core` has 15 tables because this RFC had not counted one of them, so STORAGE-01 left 75.
`state` has 2: the revisions of the keys are now in the table of the values. The totals of 19, 29, and
74 stay the same.

**State of a workflow.** The first task also showed that no durable or stateless SDK Host stored the
state that a `STATE` node wrote. The transition carried it, and the store ignored it. The PostgreSQL
commit now applies it in the same transaction, and the in-memory Host connects its state store. A
PostgreSQL key revision now counts the writes of that key, as the in-memory store and the output of the
node do. A wrong `expectedRevision` fails the node with `STATE_CONFLICT`.

**Modules.** `modules.rs` has one descriptor per module, and the migrator, the privilege check, and the
status read it. A Host that has a remote worker port but no durable activations fails while it is built.

| Field | Record |
| --- | --- |
| Tests | Eight PostgreSQL tests cover table counts, each optional module on `minimal` with its data kept, two Hosts with different selections, a purge after `retention` was installed, startup errors, repeated and concurrent migration, a file that fails, and an old schema. SDK tests cover the minimal workflow, the refusal of remote workers, and the option names |
| Commit time | 1,000 commits of each kind in alternating rounds, macOS arm64 with PostgreSQL 17 in Docker: median 1,129 µs without `visibility` and 1,280 µs with it; p95 1,275 µs and 1,383 µs |
| Rollback | Revert the commit and recreate the database |
| Open risks | CI has not run on this change. One `minimal` database must not serve two Hosts, and nothing detects it |

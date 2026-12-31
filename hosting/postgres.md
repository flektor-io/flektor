# PostgreSQL storage

`flektor-host` owns the PostgreSQL SQLx adapter for PostgreSQL-backed
execution snapshots, journal, claims, scoped control receipts, outbox records, workflow registrations,
activations, scoped workflow state, fenced resource locks, timers, one-shot schedules, recurring
schedule control records, source
bindings, durable event ingress, virtual queues, engine membership, worker placement, human tasks,
entities, and durable promises. `PostgresPromiseStore` persists scoped promise state and receipts,
stores bearer digests, encrypts awakeable escrow with an injected AES-256-GCM key, expires bounded
pages, and commits wake obligations with terminal state. Its key must be shared by every Host
instance that can replay the same authority. A Host composes this store, and the store of recurring
schedules, when it selects the `promises` or `schedules` module. The adapter implements contracts owned
by `engine/ports` and domain types owned by `engine/domain`; it does not select a database for Host
composition.

`PortBridgeRouter` can route calls to an authenticated service transport that wraps PostgreSQL
adapters. This crate does not expose a PortBridge server binary or start one during Host startup.
Any service descriptor must use the reviewed per-port `POSTGRES_PORT_CAPABILITIES` catalog and
remain gated by the provider conformance tests; the router's descriptor handshake is not evidence
that PostgreSQL is a complete `durable-production` profile.

Composition waiters are indexed by their promise leaves and reevaluated in the same transaction as
terminal promise updates. Encrypted escrow of an awakeable token remains after delivery, settlement,
and expiry, because a deterministic replay of the workflow reads the token again. A settled token
cannot settle its promise a second time. Promise rows, escrow, digests, and terminal receipts have no
independent retention period in v1 and remain until their owning execution is deleted.

Database schema changes use checksummed, forward-only migrations in `src/migrations/<module>/`. A
*module* is a group of tables that is installed, versioned, and checked together. Operators run
`PostgresMigrator::migrate` explicitly. Opening a pool does not change the schema. Register a
`storage.readiness_resource()` with `HostBuilder::resource` alongside its persistence adapters; the
resource's first health check for each Host start verifies schema version and checksums, minimum
role privileges, server capabilities, and the restore-reconciliation barrier before readiness.
Subsequent health checks ping PostgreSQL. The DSN is resolved from a secret handle; it is never
accepted as a literal in `PostgresOptions`.

### Earlier binaries after a migration

Each schema file declares the oldest module version that a binary can have and still use a database
with that file. The migrator stores it in `oldest_reader_version`. A binary accepts a file or a
module that it does not have only when this value allows it. It still requires its own files, with the
same checksums. This lets an earlier binary restart, or serve as a rollback, after an additive
migration.

Set the value in `postgres_modules!` when you add a file:

| Change | Value |
| --- | --- |
| Additive: the statements of the earlier version still work and keep their meaning | The earlier value |
| Breaking: anything else | The version of the new file |
| New module that an earlier binary can ignore | `0` |

An additive file must let an earlier binary write. For example, a new column of an existing table is
nullable or has a default. A rule, a trigger, or a constraint that rejects earlier writes is breaking.
Data that only a newer binary understands makes the file breaking too.

### Schema modules

`PostgresOptions` selects a base and optional modules. Required modules are added automatically.

| Base | Modules | Tables |
| --- | --- | ---: |
| `standard` (default) | `core`, `state`, `timers`, `cluster`, `events`, `registry` | 29 |
| `minimal` | `core`, `state`, `timers` | 19 |

| Optional module | Contents | Also installs |
| --- | --- | --- |
| `promises` | Promises, compositions, callbacks, and awakeable tokens. **Connected** | None |
| `artifacts` | Blob references, object catalog, and S3 records | None |
| `visibility` | Search index. **Connected** | None |
| `retention` | Policies, archives, and holds. **Connected** | None |
| `batch` | Batch recovery previews and ledger. **Connected** | `visibility`, `retention` |
| `deployments` | Worker builds, placement, and rollouts | `cluster` |
| `schedules` | Recurring workflows and the audit of their changes. **Connected** | None |
| `locks` | Resource locks and waiters. **Connected** | None |
| `queues` | Virtual queues | None |
| `entities` | Entities and their command outbox | None |
| `human-tasks` | Human tasks. **Connected** | None |
| `quarantine` | Quarantined ingress payloads. **Connected** | None |

- A *connected* module gives the Rust and TypeScript SDKs its feature as soon as a Host selects it.
  Every other optional module only creates its tables: it adds no SDK feature yet. `flektorctl storage
  migrate` and `flektorctl storage status` list the selected ones in `unconnected`.
- `quarantine` composes the Host `quarantine` port, removes expired payloads once a minute after
  seven days of retention, and serves the `ListQuarantined` and `ReprocessQuarantined` operations of
  the admin service. Both need a tenant selector and the `ingress.reprocess` permission. Without the
  module they return an error that names the `quarantine module`. The CLI commands are
  `flektorctl host ingress list-quarantined` and `reprocess-quarantined`.
- `retention` gives the [execution
  archive](../docs/features/21-configuration-and-deployment.md#execution-archive) its retention
  policies, holds, and purge. It needs S3 artifacts and business audit; without them it only creates
  its tables.
- `visibility` composes the execution search port and its indexer when the `visibility` section of the Host options is
  set: a `cursorKey` secret of 64 hexadecimal characters and the `scopes` to index. The SDK search
  and count operations then work for those scopes. Only executions that change after a scope is
  enabled are indexed, and removing a scope from the configuration does not disable it in the
  database. Custom search attributes cannot be set yet.
- `batch` composes the preview and ledger ports and the dispatcher that applies batches. The SDK
  operations under `executions().batch()` and `flektorctl execution batch` then work. A preview
  selects executions through the search index, so it also needs the `visibility` section for the
  scope. Without the module they return `BATCH_PREVIEW_UNAVAILABLE` or the matching batch error.
- `promises` requires `promiseEscrowKey`, a secret reference to a key of 64 hexadecimal characters.
  Create one with `openssl rand -hex 32`. Every Host of the database must use the same key, and a
  new key cannot read the tokens of the waiting workflows.
- Without the module, an operation returns `PROMISE_DURABILITY_UNAVAILABLE` or
  `SCHEDULES_UNAVAILABLE`.
- The configuration says which modules a Host *requires*. Behavior that protects shared data, such as
  the search index and the archive check of a purge, depends on which modules the database has
  *installed*.
- Migration covers the selected modules and the installed ones. It never removes a module.
- After you add a module, restart every Host that uses the database. For `visibility`, do this before
  you enable a product scope.
- A store whose module is missing returns a typed error that names the module.
- The `minimal` base is for one process. It has no remote workers, signals, or durable event ingress,
  and the Host keeps its membership lease in memory. Do not run two Hosts on one `minimal` database.
- A schema that an earlier development build created is reported and left unchanged. Recreate it.

The Host observes pending counts and oldest ages for the execution, internal job, entity-command,
blob-upload, promise-wake, and flow-control-release outboxes. These measurements do not impose a
global PostgreSQL row or disk cap. The Host warns after five minutes and pauses only new starts after
30 minutes of oldest-item age; accepted obligations and running execution transitions remain
durable. See the [Growing outbox runbook](../docs/operations/runbooks.md#outbox-acumulado)
for recovery and storage guidance.

The `batch` module stores the batch recovery ledger, per-item outcomes, command receipts, audit
events, and the principal context required for Host-start recovery. The principal context contains
only the verified subject, kind, and optional `onBehalfOf`; bearer tokens and credentials are never
persisted. The startup dispatcher scans bounded pages of `running` batches without a live lease,
reauthorizes that durable principal for `execution.bulk` in the ledger scope, and then claims work
with the existing lease and fencing token. `paused` and `tripped` batches are excluded until an
explicit authorized resume. Batch receipts and principal context follow
`ScopeRetentionPolicy.receipts`: `None` means they remain indefinitely; a configured TTL prunes only
terminal `completed` or `cancelled` batches when `updated_at` is older than the TTL cutoff. The
foreign-key cascade removes those batches' items, command receipts, and audit events together.

The `core` module stores immediate execution-parent links on the durable authority row and indexes
active `WORKFLOW_CALL` children. A child start locks and checks its parent in the same transaction
that inserts the child, so a start racing with a committed parent cancellation either commits first
and is included in the cascade query, or observes the cancellation and is rejected. The engine
cancels active descendants in bounded pages. This does not persist a separate recovery obligation
for a process crash during the cascade; that failure window is not covered.

The optional live visibility projection is owned by `PostgresVisibilityIndexer` in
`src/storage_postgres_implementation/visibility.rs`. Runtime configuration defaults it off; when enabled, register the resource
returned by `PostgresVisibilityIndexer::resource_from_config` with `HostBuilder::resource`, and
enable each product scope before its commits emit index obligations. The index is derived from the
execution journal and can be rebuilt after restore. No production Host profile enables or composes
the indexer by default. Performance experiments are run with the repository's profiling tools and
their local outputs stay under `target/profiling/`.
`PostgresVisibilityQuery` is a separate typed provider. Register it with
`HostBuilder::connector_port::<ExecutionVisibilityQueryConnectorKey>` alongside the indexer;
`EmbeddedControlHost` discovers that port from the runtime. Queries also require a configured
`AuthorizationPort` that grants `WorkflowRead` for the requested scope. No production profile
composes both providers by default.

The `registry` module stores workflow registrations and scoped tag bindings. Registration is idempotent for
the same version and artifact; conflicting artifacts or tag assignments fail with a typed execution
conflict. `lookup_workflow` and `lookup_workflow_for_start` support exact version, latest, deployment,
and named tag selectors. Child workflow starts resolve through the same durable registry. Workflow-
version lifecycle operations remain unsupported by this adapter.

The `deployments` module stores idempotent `SetBuildState` receipts. The operation
checks the expected build revision and requires the current engine membership. A build in `draining`
is omitted from new placement candidates while assigned leases remain valid. Moving a build to
`retired` is rejected while scoped, unexpired leases or nonterminal execution pins still reference
it; the typed `BUILD_IN_USE` response reports counts only. The build state, audit receipt, and
deployment revision commit in PostgreSQL, so the lifecycle is shared by Hosts and survives restart.

The `core` module stores Graph migration receipts indexed by scope, execution, and command. The
`commit_state_migration` transaction updates the snapshot and definition, appends the journal event,
and persists the scoped command receipt and migration receipt together. If the backend connection is
terminated during the receipt write, PostgreSQL rolls the whole transition back; reopening after a
successful commit recovers the target snapshot and receipt. The service evidence is
`tests/postgres/migration_apply.rs::migration_commit_persists_target_snapshot_journal_and_receipt_together`.
Migration receipts are removed with the execution on `PurgeScope::Everything`; receipt retention follows the scope retention policy.

`PostgresOptions` bounds the pool to 1–256 connections (32 by default), statements to 1 ms–1 h
(30 s by default), and lock waits to 1 ms–1 min (5 s by default). TLS defaults to full certificate
and hostname verification. `synchronous_commit` defaults to `on`. `local` opts out of synchronous
standby acknowledgement while retaining local WAL flush; `remote_write` waits for synchronous
standby writes but not durable storage after an operating-system crash; `remote_apply` waits for
standby replay; and `off` may acknowledge before local WAL flush, so recent commits can be lost after
a server crash. Without a configured synchronous standby, `local`, `remote_write`, and
`remote_apply` have the same local synchronization level as `on`. These semantics follow the
[PostgreSQL WAL configuration reference](https://www.postgresql.org/docs/current/runtime-config-wal.html).

`PostgresStorage::capabilities` reports the execution authority guarantees in
`PersistenceCapabilities`. The reviewed `POSTGRES_PORT_CAPABILITIES` catalog records the narrower
guarantees and explicit exclusions for every PostgreSQL port adapter. The keyless identity migration
is currently unsupported and returns the typed `CapabilityUnavailable` error. The catalog's
conformance evidence is checked by `scripts/internal/check_port_profile_inventory.py` and rendered
into the port inventory in feature 15.

The separate `sdk/rust/tests/external-adapter-consumer` package runs the service suites for all
implemented PostgreSQL ports from outside the provider crate. Its `postgres_adapters` target also
discards a successful commit response before retrying, injects lock timeout and backend/container
availability failures, and checks cancellation and pool recovery. This provider emits no logs or
traces; SQLx failures are classified into generic redacted errors.

State mutations use scope-level serialization and compare-and-set revisions. The revision of a key
counts its writes, and it starts again at 1 when a removed key is written again. The transaction that
commits a transition also applies the state that its node wrote; a revision conflict rejects both.
Schedule identities are stable
across retries. The one-shot scheduler leases due occurrences with `FOR UPDATE SKIP LOCKED`
and a fencing token; the recurring-schedule dispatcher is described below.

`PostgresScheduleControlStore` adds the separate `ScheduleStorePort` implementation for recurring schedules.
It stores recurring definitions, status/revision, scoped command fingerprints and receipts, and
keyset-paged reads. The `schedules` module snapshots the schedule revision, workflow reference, and spec for
each claimed occurrence. The dispatch port claims due rows with `FOR UPDATE SKIP LOCKED`, expiring
leases, and monotonically increasing fencing tokens; it persists buffered and skipped outcomes and
allows recovery of expired reservations. The opt-in `EmbeddedControlHost` dispatcher applies the
supported overlap/catch-up policy and starts a deterministic execution through the PostgreSQL
execution/outbox authority. The Kafka relay publishes committed outbox jobs to Kafka at least once; PostgreSQL
and Kafka do not share a transaction. The Host factory accepts the schedule store and identity/audit
ports, but no production Host profile selects them automatically. Adapter conformance is in
`tests/postgres/postgres_schedule_control.rs`; Host recovery and lifecycle coverage is in
`src/embedded_host/schedules/dispatch.rs`. Both service suites require
`FLEKTOR_TEST_SERVICES=1` and a working Docker daemon.

Resource locks keep their per-scope fencing counter after release, so a later acquisition receives
a larger token. Acquisition retries by the same execution invocation return the active lease;
contending acquisitions create a stable durable wait identity that can be cancelled. A supplied
wait duration becomes the wait deadline. Without a wait duration, acquisition returns `Waiting`
immediately and remains cancelable. A transition commit validates each supplied resource lock key
and fencing token in the same transaction; missing or stale fences fail with `InvalidFencing`.

Virtual queues keep a monotonic sequence per scoped queue and an idempotent item identity per product
scope. Reusing an item ID with changed queue, job, priority, or schedule data returns a conflict.
`next` leases the earliest due item using `FOR UPDATE SKIP LOCKED`; expired running leases can be
claimed again. Queue pause state is stored beside the sequence counter and serialized with delivery
claims, so a committed pause prevents later claims without deleting queued items. Active queue
listings are bounded to 4,096 results per call.

Engine membership allocates monotonic epochs from PostgreSQL, renews expiring leases, serializes
drain requests by idempotency key, and recovers expired members with bounded `SKIP LOCKED` batches.
Execution commits carrying an engine identity hold a shared membership-row lock and require a
matching active or draining epoch whose lease remains current. Worker placement descriptors are
stored separately with the exact engine instance and epoch that accepted the stream. Candidate
reads retain the existing selector contract and include only descriptors whose exact membership is
active or draining with a current lease; placement never confirms execution claims. Placement
listings are bounded to 4,096 workers.

Entity state, inbox commands, and attempt counts share a scoped JSONB record protected by a row
lock. Entity revisions use compare-and-set, and command IDs receive monotonically increasing
per-entity sequence numbers. Inbox claims require the current entity lock holder and persist lease
expiry and retry attempts. Completing a command atomically updates entity state, its terminal
receipt, and a completion event. Outbox events have their own indexed table for bounded
`FOR UPDATE SKIP LOCKED` leasing; an expired lease can be redelivered with a larger token, and only
the current token can acknowledge the event. The handler remains owned by the application. Outbox
claims are capped at 256 events per call.

`PostgresHumanTaskStore` persists task specifications, assignees, deadlines, terminal decisions,
and their receipts as scoped JSONB records. Creation serializes on the owning execution row so
concurrent task creation respects the domain's 64-awaiting-task limit; decision transitions use
the domain `HumanTaskRef` rules inside a row-locked transaction. Repeating the same decision returns
its idempotent receipt. Each execution's task listing is bounded to 4,096 records.

`PostgresBlobReferenceRegistry` records a content digest, size, store URI, and upload state before a
blob reference is available to callers. Registration and its upload obligation commit together.
Upload claims are leased in batches of at most 256; an expired claim can be retried with a new
fencing token. A caller exposes the reference only after `complete_upload` accepts the current
lease. This registry does not upload object bytes; the S3 provider and relay handle that work.
The `artifacts` module also stores an optional recovery payload capped at 16 MiB and has
`flektor_object_catalog_entries` for S3-backed config, profile, schema, and asset metadata. The S3
adapter and relay live in `infrastructure/objects/s3/`. PostgreSQL and object storage do not share
an atomic transaction; providers remain outside durable-production Host composition until
artifact/snapshot storage and conformance are complete.

It also has the PostgreSQL artifact reference index and owner pins used by the S3 artifact
provider, plus the snapshot-to-artifact index and a cleanup registry for active multipart uploads.
Object payloads remain in S3; PostgreSQL stores the opaque object key, immutable reference and
manifest metadata, idempotency digest, owner pins, upload cleanup identity, and explicit retention
deadline.

Source bindings are revisioned by organization, project, environment, and binding ID. Event ingress
persists the full request and its canonical digest before returning a receipt. Reusing an event or
source identity with different content returns a conflict. Buffered events are matched to durable
wait subscriptions transactionally; wake records are leased and settled after the queue accepts
them. A crash before settlement makes the lease eligible for redelivery.

The schema uses indexes for scoped execution listing, latest successful execution lookup, indexed
event-catalog lookup and buffered-event matching, ordered
journal replay and transition deduplication, pending outbox scans, node-claim expiry, activation
claim/expiry/retention, bounded state-key listing, due timer/schedule scans, lock owner/wait cleanup,
source binding lookup, buffered event lookup, wake recovery, ordered virtual queue claims, entity
command lookup, pending entity outbox delivery, and pending blob upload claims. Each
index adds write and storage work to the table it supports:

| Index | Read path | Write cost |
| --- | --- | --- |
| Execution scope/status and scope/workflow indexes | Filtered execution listing | Updated on each start and transition. |
| Partial finished-execution index | Latest successful execution | Updated when a successful execution finishes or its indexed fields change. |
| Journal primary key and transition uniqueness | Ordered replay and idempotent transition lookup | One journal insert updates both indexes per transition. |
| Partial scoped control-receipt index | Completed-receipt retention by organization/project/environment | Updated when a receipt completes; pruning keeps at most 4,096 completed receipts per `ProductScope`. |
| Partial pending-outbox index | Pending relay scan | Inserted for each pending effect and removed from the index when delivered. |
| Node-claim expiry index | Expired node-claim cleanup | Updated on each claim renewal or replacement. |
| Activation claim, expiry, and terminal indexes | Claim selection, lease recovery, and terminal retention | Updated as activation state and lease deadlines change. |
| Partial resource-lock owner index | Bulk release for an execution owner | Updated when a resource lock is acquired or released. |
| Partial lock-wait expiry index | Lookup of expiring wait registrations | Updated when bounded wait registrations are created or cancelled. |
| Enabled source binding index | Scope and binding lookup | Updated when a binding revision changes. |
| Partial buffered event index | Buffered event wait reconciliation and expiry | Updated when events are buffered, matched, or expire. |
| Partial event-wake lease index | Wake claim and recovery | Updated when a wake is leased or settled. |
| Virtual queue claim and active-item indexes | Ordered delivery claims, queue status, and active queue listing | Updated on enqueue, lease, transition, and finish. |
| Entity inbox GIN and outbox delivery indexes | Command lookup by ID and bounded pending-event leases | Updated with entity changes, command transitions, and outbox delivery state. |
| Blob upload outbox lease index | Ordered, bounded retry claims for pending object writes | Updated when upload obligations are created, leased, recovered, or completed. |
| Visibility scope/update and execution indexes | Ordered indexer claims and query paths | Updated for each projected start or transition; attribute GIN entries change with declared attributes. |
| Event-catalog scope and GIN indexes | Event-type validation against persisted workflow catalogs | Updated when a workflow definition with an event catalog is inserted or changed. |
| Buffered-event match index | Event type/correlation lookup when registering durable waits | Updated when an event is buffered, matched, or expires. |

### Live visibility projection

The `visibility` module has a derived `flektor_execution_index`, durable `index_update` obligations, and
versioned search-attribute schemas. Starts and transition commits insert obligations in the same
transaction as their journal events. `PostgresVisibilityIndexer` claims the next pending sequence
with a bounded lease and fence, applies it only when the source revision advances, reports scoped
progress, and rebuilds pages from the latest journal event plus the stored workflow definition.
Deleted executions cascade to their projection and pending obligation; the index cursor skips the
removed sequence while preserving the order of remaining work.

The schema is opt-in per `ProductScope`, disabled by default. Only attributes declared for that
scope and workflow are read from the explicit `ExecutionContext.visibility_attributes` start map;
the domain caps each execution at 16 scalar attributes and 256 bytes per name and value, while the
schema caps each attribute at 1,000 distinct values per scope. The adapter checks declared types,
omits built-in sensitive names and workflow-declared sensitive attributes, and stores the immediate
`ExecutionContext.parent_execution` in the projection's `parent` columns. `root_execution` remains
the top ancestor. This feature remains private: it has no production Host composition or measured
storage and indexing cost campaign. Calls to `PostgresVisibilityIndexer::progress` emit bounded
histograms for lag, pending updates, and indexed rows; rebuild batches emit a counter for rows
written. The metrics have no labels. The write paths are `src/storage_postgres_implementation/execution.rs` and `src/storage_postgres_implementation/visibility.rs`;
focused evidence is in `tests/postgres/postgres_visibility.rs`. Its PostgreSQL service test requires
`FLEKTOR_TEST_SERVICES=1` and Docker.

`VisibilityOptions` defaults to a 30-second lag threshold, a rebuild rate of 100 rows per second,
16 attributes per execution, 256 bytes per attribute name and value, and 1,000 distinct values per
attribute and scope. Validation bounds the lag threshold to greater than zero and at most one hour,
the rebuild rate to 1–10,000 rows per second, the attribute count to 1–16, the name/value size to
1–256 bytes, and cardinality to 1–1,000. These options are passed directly to the private adapter;
they are not Host runtime-registry keys while production composition is absent.

The indexes above add write amplification and storage. Their definitions and supported read paths
are declared, but per-index volume cost has not yet been measured; keep visibility disabled until
a capacity campaign supplies that evidence.

The ignored `tests/postgres/postgres_measurements.rs` suite adds PERF-00 lanes for commit view and event bytes,
visibility commit cost, and outbox lease batches. Run it with
`cargo test -p flektor-host --release --features postgres --test postgres postgres_measurements -- --ignored --nocapture`;
it starts an ephemeral PostgreSQL container and requires Docker. Its local baseline is evidence for
the fixture and query shape, not a production capacity guarantee.

This package persists outbox rows but does not publish them: `sweep_outbox` reports no deliveries
until the queue relay is composed. Backup points record a WAL position and schema
version; they do not create a backup or reconcile external relays. After restoring a backup,
operators call `mark_restore_pending(backup_id)` before starting Hosts. Readiness remains closed
while any restored point is pending. After reconciling external relays, operators call
`mark_restore_reconciled(backup_id)`; readiness then verifies the schema and can become healthy.
Membership, placement, human-task, entity, and blob-reference
adapters are durable but are not yet composed into a production Host profile. The blob registry
does not claim an S3 upload; the S3 provider and relay own it.
Message-update transitions and atomic keyless-identity migration return typed unsupported errors
until their PostgreSQL storage is implemented.

Service-backed integration tests and the external SDK state and activation conformance tests use
ephemeral PostgreSQL containers when `FLEKTOR_TEST_SERVICES=1`. Without that variable the tests
report an explicit skip. When services are requested, the shared and promise fixtures fail if the
Docker daemon is unavailable.

`FLEKTOR_TEST_SERVICES=1 python3 scripts/internal/check_postgres_service_evidence.py` requires the
journal compaction race, the stale claim fence and the scoped signal receipt. It reports each case
as completed, failed or missing, with the database version of each completed case, in
`target/service-evidence/postgres.json`. The CI job that runs it is separate from coverage.
The adapter
does not claim atomicity with Kafka, Redis, or object storage, exactly-once external effects, or
high availability from a shared database alone.

`PostgresQuarantineStore` persists Kafka poison-event metadata and payload bytes in the `quarantine` module.
Payloads default to a seven-day retention, are configurable from one second through 365 days, and
can be expired in pages of at most 4,096 rows; quarantine receipt metadata remains after payload
expiry. Reusing an identity with the same digest returns its original receipt, while a changed
digest is a conflict. The store is private and is not composed into a production Host profile.
Source and service evidence are in `src/storage_postgres_implementation/quarantine.rs` and `tests/postgres/postgres_quarantine.rs`.

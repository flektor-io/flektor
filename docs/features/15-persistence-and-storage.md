<a id="persistencia-y-almacenamiento"></a>
# Persistence and storage

<a id="resumen"></a>
## Summary

PostgreSQL is Flektor's only durable execution backend. Stateless Hosts use volatile in-memory
stores; there is no file-backed durable mode. The core defines storage contracts and does not select
a database. Rust Host composition selects PostgreSQL only when the `postgres` SDK feature is enabled
and `HostOptions.durability.backend` is `postgres`.

The first-release catalog requires PostgreSQL 16 or later for `durable-production`. Redis, Kafka,
S3, Vault, and business-audit providers are separate optional integrations; they do not replace the
execution database or become enabled just because PostgreSQL durability is selected. See the
[deployment catalog](../../contracts/1.0.0/deployment-profiles.json) for the published profiles.

<a id="qué-se-persiste"></a>
## Durable authority

`ExecutionStore` owns execution snapshots, transitions, journals, claims, control receipts, workflow
registrations, event ingress, and recovery operations. PostgreSQL also supplies state, job queue,
scheduler, timer, engine membership, durable activation, and other explicitly composed port
adapters. Contracts are owned by `flektor-contracts`; the implementation is the private
`flektor-infrastructure-storage-postgres` package under `infrastructure/storage/postgres`.

Node status is stored as typed values in each execution view's `nodes` map. Serialization derives
the compatibility `state.statuses` projection from those values. A persisted unknown node status
fails snapshot restoration with the stable `EXECUTION_STATE_INVALID` error instead of defaulting to
`pending`.

Execution, run, invocation, node, definition-hash, and transition identifiers use validated domain
newtypes while retaining their existing JSON string representation. Legacy persisted identifier
strings remain readable. `ExecutionStateFields` provides typed access to engine-owned keys inside the
state object and preserves unknown or malformed legacy values; stream retry wake metadata uses
`StreamDelivery` while keeping its existing `event` keys.

Tenant activation records use NUL-free compound keys so their JSONB values remain valid in
PostgreSQL. Existing legacy activation keys remain recognized during recovery and are removed when
the activation is released.

PostgreSQL schema changes are forward-only, checksummed migrations. The schema is split into
modules: the `standard` base has 29 tables, `minimal` has 19, and [optional
modules](../../hosting/postgres.md#schema-modules) add the rest. Opening a pool does not modify the
schema. An earlier binary can use a newer schema only when each newer file [allows
it](../../hosting/postgres.md#earlier-binaries-after-a-migration). Operators run
`PostgresMigrator::migrate` as an explicit deployment step before starting a Host. The Host
readiness resource checks the version and checksum of each module, required role privileges, server
capabilities, and the restore-reconciliation barrier before marking the database ready. The
connection string is resolved from a secret handle; `PostgresOptions` does not accept a literal DSN
as configuration.

PostgreSQL options bound the pool to 1–256 connections (32 by default), statement timeouts to 1 ms–1 h
(30 s by default), and lock timeouts to 1 ms–1 min (5 s by default). TLS uses certificate and host
verification by default. `synchronous_commit` defaults to `on`; weaker modes change what a successful
commit guarantees after server or operating-system failure. Availability and recovery beyond the
single database authority depend on the operator's PostgreSQL topology, backups, and synchronous
standby configuration. Flektor does not claim that PostgreSQL alone provides exactly-once external
effects or high availability.

The Host composes the PostgreSQL job queue and scheduler with the execution store. A separate Kafka
relay can be configured for integrations that use it, but it is not required to persist the internal
Host job queue. A retry after a provider call can still have an unknown external outcome; connectors
must use provider idempotency, reconciliation, or operator intervention before repeating an
ambiguous effect.

Workflow-call parent cancellation commits a `workflow_call_cancellation` job to the durable outbox
with the parent transition. If descendant propagation stops after some children have been cancelled,
Runtime can process the persisted job after restart and reconcile the remaining descendants. The
PostgreSQL integration test `postgres_runtime_recovers_a_workflow_call_cascade_after_a_mid_cascade_failure`
injects a failure on a later child, verifies that the recovery job remains in the outbox, restarts
Runtime, and verifies that the remaining child is cancelled. The test injects a database failure,
not a hard process kill at every instruction boundary; recovery depends on the parent transition and
outbox job having committed.

A PostgreSQL commit locks the execution row before it reads anything else, and it stores the view and
its event in one statement. A repeated transition returns the stored result, after it waits for any
writer that holds the row.

`PostgresJobOutbox::lease_pending` assigns the accepted jobs in one set-based `UPDATE` within the
lease transaction. Invalid payloads and rows at the attempt limit retain their individual
quarantine updates; concurrent relays still use `FOR UPDATE SKIP LOCKED`.

Artifact transfer capabilities declare `awaitsExternal` when they wait on a remote artifact store.
The worker releases its executor slot during that provider wait while retaining the separate bound
on in-flight activations.

PostgreSQL stores a journal event complete, or as the changes against the previous event. The
`patched_bytes` column is zero for a complete event. An event is stored complete again when the
changes since the last complete one would exceed the size of the current view, so the journal grows
with the changes and not with the view. Read events through `ExecutionJournalStore`; an SQL query on
`event_json -> 'after'` finds only the complete ones.

<a id="retención-y-borrado"></a>
## Retention and deletion

`RetentionPolicy` windows default to `None`. Expiry marks affect reads or make journal compaction
eligible; they are not a general deletion scheduler. `PostgresStorage::compact_journal` removes only
the event prefix below the supplied safe point, and stores the first remaining event complete. `PostgresStorage::purge_execution` requires a
terminal execution and removes execution-owned data transactionally, subject to archive and
outstanding-obligation guards. Shared state, promises, audit records, backups, and external provider
data have their own retention or deletion boundaries.

Stateless Hosts use a separate process-local terminal-result window: five minutes and at most 256
terminal executions by default. It keeps status, result, and trace reads available briefly after
completion; it does not retain journal events or make execution durable. Timeline pages, replay
export, reset-to-point, and restart from a boundary return `HISTORY_NOT_RETAINED`. See
[observability and debugging](22-observability-and-debugging.md).

Each execution timeline is capped at 50,000 entries by default, with a single journaled warning at
80%. The completion planner checks projected entries before materializing the next view. A
completion that would exceed the cap fails with `EXECUTION_HISTORY_LIMIT`; the failure's own
terminal entries remain recordable. Histories are never silently truncated. Use `continue_as_new`
for long-lived loops or waits, carrying the state the next run needs. Retention windows still default
to `None`, and expiry marks do not schedule deletion. Archive/export remains opt-in and is not
enabled by default. The PostgreSQL operator owns database-capacity alerts, backup retention, and
storage sizing because Flektor does not publish a portable database-free-space metric or a
deployment-capacity guarantee. The integration coverage for export and purge is in
`hosting/tests/postgres/postgres_archive.rs`.

With an installed `QueueObservationPort`, the Host observes the pending count and oldest age of the
durable PostgreSQL outboxes. The PostgreSQL-only profile installs no observer, so none of what
follows applies to it; see [backlog alerts](../operations/runbooks.md#durable-backlog-alerts). It warns when
the oldest item exceeds five minutes, pauses admission of new starts after 30 minutes, and resumes
automatically when every oldest pending age falls below five minutes. Pending work of unknown age
keeps an earlier pause. Running executions keep
committing and accepted obligations are never dropped. A prolonged outage is recovered by restoring
the relevant consumer and allowing the durable backlog to drain; database storage remains the
operator's responsibility. See the [Growing outbox runbook](../operations/runbooks.md#outbox-acumulado).

Workflow redaction is applied at its call sites before persistence or external projection. It is not
encryption at rest and does not imply that every arbitrary application value is redacted. Database
access, backups, logs, encryption keys, and object-store retention remain deployment responsibilities.

<a id="adaptadores-y-evidencia"></a>
## Adapters and evidence

The PostgreSQL adapter is the only durable execution provider in 1.0. `PostgresStorage` implements
the execution and state contracts; the package also provides `PostgresJobQueue`,
`PostgresScheduler`, `PostgresTimer`, `PostgresMembership`, and `PostgresDurableActivationStore`.
Other providers such as Redis, Kafka, and S3 remain separately configured integrations.

`PostgresScheduler` only stores the wakes of delays, retries with a backoff, and timeouts.
`PostgresScheduleDispatcher` resumes them: one transaction marks a due wake as fired and stores its
job. A due wake stays stored while the step that asked for it is still being suspended. The SDK
PostgreSQL durability option installs both. A Host that composes its own adapters must
install the dispatcher as a resource, with a clone of the scheduler that it installs as the
`scheduler` port. Any Host with a dispatcher can resume the executions of a stopped one.

A Host that waits for execution results opens one PostgreSQL connection outside its pool and listens
on the channel `flektor_execution_terminal`. The notifications carry only a digest and are hints: the
Host reads the execution before it returns a result, and it also checks once per second. When
notifications do not arrive, for example behind a proxy that pools by transaction, the Host checks
every 10 ms.

The optional PostgreSQL-backed S3 `BlobStorePort` stores a pending upload obligation before the
object write. Its relay reads the object back and verifies its size and digest before making the
reference available. A lost PUT response or a PostgreSQL completion failure leaves the obligation
pending for retry after lease expiry; PostgreSQL and S3 do not share an atomic transaction. The
service-backed boundary tests are in
[`postgres_s3_blob_recovery.rs`](../../apps/playground/tests/postgres_s3_blob_recovery.rs).

Focused PostgreSQL coverage lives under `hosting/tests/postgres/`. The service-backed
suites require a real PostgreSQL service and set `FLEKTOR_TEST_SERVICES=1`; Docker-backed tests are
skipped when the service is unavailable. The `postgres_adapters` external-consumer suite exercises
provider ports outside their crate. A successful compile or a skipped service test is not evidence
of crash recovery against a running database.

<!-- port-profile-inventory:start -->
| Field | Trait | Operations | Owner | Profile | Conformance evidence |
| --- | --- | --- | --- | --- | --- |
| `artifact_store` | `ArtifactStorePort` | `supports_bounded_stream_reads, supports_bounded_stream_ranges, begin_write, write_part, finish_write, cancel_write, open_read, open_read_bounded, open_read_range, content_digest, verify_content_digest, describe, resolve, pin, release, promote_pin, collect_garbage` | `engine/host-api/src/ports/artifact/store.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `asset_registry` | `AssetResolverPort` | `resolve` | `engine/host-api/src/ports/asset.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `batch_buffer` | `BatchBufferPort` | `admit, close_due` | `engine/host-api/src/ports/runtime/ingress.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `blob_store` | `BlobStorePort` | `put_if_absent, get, delete, sweep_unreferenced` | `engine/host-api/src/ports/blob.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `cache` | `CacheProvider` | `get, set, delete, exists` | `engine/host-api/src/ports/runtime/cache.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `cache_control` | `CacheControlPort` | `—` | `engine/host-api/src/ports/runtime/cache.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `circuit_breaker` | `CircuitBreakerStore` | `allow, allow_for_invocation, record` | `engine/host-api/src/ports/runtime/cache.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `clock` | `Clock` | `now` | `engine/host-api/src/domain/context/node.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `config` | `ConfigProvider` | `load` | `engine/host-api/src/ports/runtime.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `connector_ports` | `ConnectorEntry` | `insert_connector, connector, insert_named_connector` | `engine/host-api/src/ports/runtime/port_set/runtime_ports/connections.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `control` | `ExecutionCommandPort` | `signal, query, update, update_result, checkpoint, drain_control_outbox, control_events, record_heartbeat, continue_as_new` | `engine/host-api/src/durable.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `decision_trace` | `DecisionTracePort` | `emit` | `engine/host-api/src/ports/runtime/ingress.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `entity_command_outbox` | `EntityCommandOutboxPort` | `lease_outbox, ack_outbox` | `engine/host-api/src/entity/command.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_entities.rs::entity_inbox_and_outbox_deliver_at_least_once_with_idempotent_receipts]` |
| `entity_inbox` | `EntityInboxPort` | `enqueue, lookup, claim, next, next_for_holder, complete, fail, cancel, stats` | `engine/host-api/src/entity/command.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_entities.rs::entity_inbox_and_outbox_deliver_at_least_once_with_idempotent_receipts]` |
| `entity_invocation` | `EntityInvocationPort` | `invoke` | `engine/host-api/src/ports/entity.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `entity_store` | `EntityStorePort` | `load, acquire, renew, release, commit, read` | `engine/host-api/src/ports/entity.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_entities.rs::entity_inbox_and_outbox_deliver_at_least_once_with_idempotent_receipts]` |
| `event_ingress` | `EventIngressPort` | `publish, publish_signal, recover` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_ingress.rs::postgres_event_ingress_deduplicates_identical_ids_and_rejects_changed_digest]` |
| `event_sink` | `RuntimeEventSink` | `emit` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `event_source` | `RuntimeEventSource` | `ingest, deliver_closed_batch` | `engine/host-api/src/ports/runtime/ingress.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `events` | `EventPort` | `wait, register_wait, cancel_wait` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_ingress.rs::postgres_event_wait_registration_wakes_from_a_buffered_event]` |
| `flow_control` | `FlowControlStorePort` | `admit, release, confirm, release_execution, release_execution_once, flush_debounce, admit_tenant_execution, release_tenant_execution, abort_tenant_execution, admit_tenant_activation, release_tenant_activation, get_tenant_usage, configure_tenant_quota, load_tenant_quota, remove_tenant_quota_and_usage` | `engine/host-api/src/ports/flow_control.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `human_tasks` | `HumanTaskPort` | `create_task, await_task, complete_task, reject_task, expire_task, cancel_task, peek_task, list_tasks` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_human_tasks.rs::human_task_decision_is_idempotent_and_scoped]` |
| `invocations` | `InvocationPort` | `—` | `engine/host-api/src/durable.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `lock` | `LockPort` | `acquire_or_wait, release, release_owner, cancel_wait` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_locks.rs::postgres_lock_fences_are_monotonic_and_stale_release_is_rejected, hosting/tests/postgres/postgres_locks.rs::postgres_release_owner_frees_every_execution_lock, hosting/tests/postgres/postgres_conformance.rs::lock_with_a_stale_fence_token_cannot_commit]` |
| `log_sink` | `LogSink` | `emit` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `metrics` | `MetricsSink` | `emit` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `node_metrics_observer` | `NodeMetricsObserver` | `node_completed` | `engine/host-api/src/telemetry/policy.rs` | `Required: —; optional: stateless, durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `promises` | `DurablePromisePort` | `create, await_promise, resolve, reject, resolve_owned, reject_owned, create_awakeable_owned, recover_awakeable_token_owned, acknowledge_awakeable_delivery, resolve_external, reject_external, resolve_external_idempotent, reject_external_idempotent, peek, cancel, await_composition, peek_composition` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_promises.rs::promise_settlement_is_scoped_idempotent_and_creates_a_wake_obligation_atomically, hosting/tests/postgres/postgres_promises.rs::awakeable_tokens_are_recovered_from_authenticated_encrypted_escrow, hosting/tests/postgres/postgres_promises.rs::lost_callback_response_replays_receipt_and_rejects_key_reuse]` |
| `publication_sink` | `PublicationSink` | `publish` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `quarantine` | `QuarantineStorePort` | `list, bind_event_source` | `engine/host-api/src/ports/runtime/ingress.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_quarantine.rs::quarantine_reprocessing_keeps_original_identity_and_does_not_repeat_completed_commands]` |
| `queue_observation` | `QueueObservationPort` | `observe_queue, deep_health, observe_durable_outboxes` | `engine/host-api/src/ports/queue_observation.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `resources` | `ResourceLifecycle` | `start, name, quiesce, health, profile_capability, profile_admission_capability, shutdown` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `runtime_profiles` | `RuntimeProfilePort` | `resolve, config, open_secrets` | `engine/host-api/src/ports/profile.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `scheduler` | `SchedulerAdapter` | `schedule, cancel` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_conformance.rs::run_postgres_conformance]` |
| `schema_registry` | `SchemaResolverPort` | `resolve` | `engine/host-api/src/ports/schema.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `secret_store` | `SecretStorePort` | `put, resolve` | `engine/host-api/src/ports/secrets.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `secrets` | `SecretProvider` | `resolve, rotation` | `engine/host-api/src/ports/secrets.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `source_bindings` | `SourceBindingRegistryPort` | `register, lookup, lookup_record, set_status, active_bindings` | `engine/host-api/src/ports/runtime/ingress.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_ingress.rs::postgres_source_bindings_replace_by_revision_and_lookup_exact_revisions]` |
| `span_sink` | `TelemetrySpanSink` | `emit` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `state` | `StateStorePort` | `load_state, fetch, get, diff, get_many, list_keys, apply, apply_touched` | `engine/host-api/src/ports/state.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [sdk/rust/tests/external-adapter-consumer/tests/postgres_state.rs::postgres_state_store_passes_shared_state_conformance]` |
| `stream_destination` | `StreamDestinationPort` | `preflight, commit_window, finish` | `engine/host-api/src/ports/stream.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `stream_source` | `StreamSourcePort` | `preflight, read_window, acknowledge, set_paused, control_partition` | `engine/host-api/src/ports/stream.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `tenant_egress_policy` | `TenantEgressPolicyPort` | `load_policy, compare_and_set_policy` | `engine/host-api/src/ports/egress.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `tenant_operator_authorization` | `TenantOperatorAuthorizationPort` | `load_allow_set, compare_and_set_allow_set, authorize_registration, authorize_execution, authorize_node` | `engine/host-api/src/ports/tenant_operator_authorization.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `timer` | `TimerPort` | `wait` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_scheduling.rs::timer_survives_a_restart_after_commit]` |
| `tool_provisioning` | `ToolProvisioningPort` | `provision` | `engine/host-api/src/ports/tool.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `workflow` | `WorkflowCallPort` | `call, fallback_poll_interval, register_completion_waiter` | `engine/host-api/src/ports/runtime.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `workflow_circuit_breaker` | `WorkflowCircuitBreakerStore` | `admit, record, snapshot, set_state, reset_counters` | `engine/host-api/src/ports/runtime/cache.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `External` | `ExecutionStore` | `—` | `engine/host-api/src/ports/execution/store.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_conformance.rs::run_postgres_conformance]` |
| `External` | `JobQueue` | `lifecycle_resource, set_capacity, set_retained_payload_limit, set_max_job_wait, enqueue, enqueue_after, control` | `engine/host-api/src/ports/execution/queue.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `External` | `JobConsumer` | `receive_batch, receive_batch_wait, receive` | `engine/host-api/src/ports/execution/queue.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `External` | `DurableActivationPort` | `capabilities, enqueue, activation_status, claim_batch, reconcile, accept, renew, complete, cancel, release, recover_expired, mark_semantic_committed, purge_terminal` | `engine/host-api/src/ports/worker_activation.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `External` | `SnapshotRepositoryPort` | `export, list, validate, import` | `engine/host-api/src/ports/snapshot.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `External` | `VQueuePort` | `enqueue, next, transition, stats, active_queues, set_paused` | `engine/host-api/src/ports/vqueue.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_vqueue.rs::postgres_vqueue_pause_keeps_items_and_resume_delivers_them, hosting/tests/postgres/postgres_vqueue.rs::postgres_vqueue_enqueue_is_idempotent_and_rejects_changed_requests]` |
| `External` | `AuthorizationPort` | `authorize` | `engine/host-api/src/ports/authorization.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts` |
| `External` | `PlacementPort` | `register, register_hello, register_hello_for_engine, observe, observe_capacity, set_draining, candidates, descriptor, admit_stream_worker, workers, scan_stale, recover_stale, notify_on_compatible` | `engine/host-api/src/ports/placement.rs` | `Required: —; optional: durable-production` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_conformance.rs::commit_requires_a_current_membership_epoch]` |
| `External` | `EngineMembershipPort` | `register, activate, heartbeat, begin_drain, terminate, list, recover_stale` | `engine/host-api/src/ports/membership.rs` | `Required: durable-production; optional: —` | `engine/host-api/src/ports/runtime/port_set/runtime_ports.rs#RuntimePorts; PostgreSQL: hosting/src/storage_postgres_implementation/capabilities.rs [hosting/tests/postgres/postgres_conformance.rs::commit_requires_a_current_membership_epoch]` |
<!-- port-profile-inventory:end -->

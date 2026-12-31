# Port requirements and provider evidence

[0.2.0 guide](../README.md) · 57 rows · source snapshot `3d247510ee7d`

[Owner](../../../../engine/host-api/port-profile-inventory.json). Required means fail preflight
when absent. Optional means a documented fallback or typed unavailable response. A blank profile
means no declared requirement. Provider evidence is matched by trait and must be verified for
the selected instance. External marks a contract outside RuntimePorts. Do not infer a TS key
by changing case. For every row test missing method, timeout and teardown. For authority ports
add revision conflict, fencing and same-intent replay under PR 19B. For streams add PR 18A.

| Field | Trait | Family | Required | Optional | Evidence key |
| --- | --- | --- | --- | --- | --- |
| control | ExecutionCommandPort | execution_authority | — | durable-production | — |
| invocations | InvocationPort | execution_authority | — | durable-production | — |
| lock | LockPort | durable_state | — | durable-production | postgresql / postgres_lock_fences_are_monotonic_and_stale_release_is_rejected |
| cache | CacheProvider | distributed_control | durable-production | — | — |
| circuit_breaker | CircuitBreakerStore | distributed_control | durable-production | — | — |
| workflow | WorkflowCallPort | durable_state | — | durable-production | — |
| workflow_circuit_breaker | WorkflowCircuitBreakerStore | distributed_control | durable-production | — | — |
| timer | TimerPort | durable_state | — | durable-production | postgresql / timer_survives_a_restart_after_commit |
| scheduler | SchedulerAdapter | durable_state | — | durable-production | postgresql / run_postgres_conformance |
| state | StateStorePort | durable_state | — | durable-production | postgresql / postgres_state_store_passes_shared_state_conformance |
| flow_control | FlowControlStorePort | distributed_control | durable-production | — | — |
| tenant_operator_authorization | TenantOperatorAuthorizationPort | identity | — | durable-production | — |
| tenant_egress_policy | TenantEgressPolicyPort | identity | — | durable-production | — |
| events | EventPort | durable_state | — | durable-production | postgresql / postgres_event_wait_registration_wakes_from_a_buffered_event |
| event_ingress | EventIngressPort | durable_state | — | durable-production | postgresql / postgres_event_ingress_deduplicates_identical_ids_and_rejects_changed_digest |
| event_source | RuntimeEventSource | internal_queue | — | durable-production | — |
| batch_buffer | BatchBufferPort | durable_state | — | durable-production | — |
| source_bindings | SourceBindingRegistryPort | durable_state | — | durable-production | postgresql / postgres_source_bindings_replace_by_revision_and_lookup_exact_revisions |
| promises | DurablePromisePort | durable_state | — | durable-production | postgresql / promise_settlement_is_scoped_idempotent_and_creates_a_wake_obligation_atomically |
| human_tasks | HumanTaskPort | entities | — | durable-production | postgresql / human_task_decision_is_idempotent_and_scoped |
| quarantine | QuarantineStorePort | entities | — | durable-production | postgresql / quarantine_reprocessing_keeps_original_identity_and_does_not_repeat_completed_commands |
| secrets | SecretProvider | secrets | — | durable-production | — |
| secret_store | SecretStorePort | secrets | — | durable-production | — |
| runtime_profiles | RuntimeProfilePort | catalogs | durable-production | — | — |
| blob_store | BlobStorePort | objects | durable-production | — | — |
| tool_provisioning | ToolProvisioningPort | objects | — | durable-production | — |
| artifact_store | ArtifactStorePort | objects | durable-production | — | — |
| stream_source | StreamSourcePort | objects | — | durable-production | — |
| stream_destination | StreamDestinationPort | objects | — | durable-production | — |
| event_sink | RuntimeEventSink | telemetry | — | durable-production | — |
| publication_sink | PublicationSink | internal_queue | — | durable-production | — |
| span_sink | TelemetrySpanSink | telemetry | — | durable-production | — |
| log_sink | LogSink | telemetry | — | durable-production | — |
| metrics | MetricsSink | telemetry | — | durable-production | — |
| node_metrics_observer | NodeMetricsObserver | telemetry | — | stateless, durable-production | — |
| queue_observation | QueueObservationPort | internal_queue | — | durable-production | — |
| clock | Clock | local_host_services | — | durable-production | — |
| decision_trace | DecisionTracePort | telemetry | — | durable-production | — |
| cache_control | CacheControlPort | distributed_control | durable-production | — | — |
| config | ConfigProvider | catalogs | durable-production | — | — |
| schema_registry | SchemaResolverPort | catalogs | durable-production | — | — |
| asset_registry | AssetResolverPort | catalogs | durable-production | — | — |
| entity_store | EntityStorePort | entities | — | durable-production | postgresql / entity_inbox_and_outbox_deliver_at_least_once_with_idempotent_receipts |
| entity_inbox | EntityInboxPort | entities | — | durable-production | postgresql / entity_inbox_and_outbox_deliver_at_least_once_with_idempotent_receipts |
| entity_invocation | EntityInvocationPort | entities | — | durable-production | — |
| entity_command_outbox | EntityCommandOutboxPort | entities | — | durable-production | postgresql / entity_inbox_and_outbox_deliver_at_least_once_with_idempotent_receipts |
| connector_ports | ConnectorEntry | connectors | — | durable-production | — |
| resources | ResourceLifecycle | host_lifecycle | — | durable-production | — |
| external | ExecutionStore | execution_authority | durable-production | — | postgresql / run_postgres_conformance |
| external | JobQueue | internal_queue | durable-production | — | — |
| external | JobConsumer | internal_queue | durable-production | — | — |
| external | DurableActivationPort | durable_state | — | durable-production | — |
| external | SnapshotRepositoryPort | objects | — | durable-production | — |
| external | VQueuePort | internal_queue | — | durable-production | postgresql / postgres_vqueue_pause_keeps_items_and_resume_delivers_them |
| external | AuthorizationPort | identity | — | durable-production | — |
| external | PlacementPort | distributed_control | — | durable-production | postgresql / commit_requires_a_current_membership_epoch |
| external | EngineMembershipPort | distributed_control | durable-production | — | postgresql / commit_requires_a_current_membership_epoch |

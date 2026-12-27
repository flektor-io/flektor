# Metrics reference

This page lists the versioned metric names, units, kinds, and allowed label keys. The observability guard checks production emissions and alert references against the same catalog.

Contract version: `1.0.0`. Metrics: **183**.

| Metric | Kind | Unit | Allowed labels |
| --- | --- | --- | --- |
| `flektor_archive_bytes_total` | counter | bytes | — |
| `flektor_archive_exports_total` | counter | exports | outcome |
| `flektor_archive_failures_total` | counter | failures | — |
| `flektor_archive_purge_blockers_total` | counter | blockers | blocker |
| `flektor_archive_purges_total` | counter | purges | outcome |
| `flektor_archive_restores_total` | counter | restores | outcome |
| `flektor_backlog_admissions_total` | counter | count | class, verdict |
| `flektor_batch_recovery_active_batches` | gauge | count | — |
| `flektor_batch_recovery_duration_seconds` | histogram | seconds | — |
| `flektor_batch_recovery_in_flight` | gauge | count | — |
| `flektor_batch_recovery_items_total` | counter | count | outcome |
| `flektor_batch_recovery_transitions_total` | counter | count | transition |
| `flektor_cache_provider_batch_size` | histogram | items | operation |
| `flektor_cache_provider_conflicts_total` | counter | conflicts | — |
| `flektor_cache_provider_corrupt_envelopes_total` | counter | envelopes | — |
| `flektor_cache_provider_operations_total` | counter | operations | operation, outcome |
| `flektor_cas_retries_total` | counter | count | — |
| `flektor_data_plane_cdc_lag_bytes` | histogram | bytes | — |
| `flektor_data_plane_cdc_lag_seconds` | histogram | seconds | — |
| `flektor_decision_budget_exhausted_total` | counter | count | policy |
| `flektor_dependency_acquire_wait_seconds` | histogram | seconds | dependency |
| `flektor_dependency_errors_total` | counter | errors | class, dependency |
| `flektor_dependency_inflight` | gauge | requests | dependency |
| `flektor_dependency_request_duration_seconds` | histogram | seconds | dependency |
| `flektor_dependency_saturated_total` | counter | requests | dependency |
| `flektor_distributed_control_operations_total` | counter | count | operation, outcome |
| `flektor_durable_backlog_observation_failures_total` | counter | failures | — |
| `flektor_durable_checkpoints_total` | counter | count | storage |
| `flektor_durable_child_runs_total` | counter | count | outcome |
| `flektor_durable_continuations_total` | counter | count | — |
| `flektor_durable_messages_total` | counter | count | kind, outcome |
| `flektor_durable_outbox_oldest_age_seconds` | gauge | seconds | outbox |
| `flektor_durable_outbox_pending` | gauge | items | outbox |
| `flektor_durable_schedules_total` | counter | count | outcome |
| `flektor_durable_updates_total` | counter | count | status |
| `flektor_egress_pinned_client_pool_misses_total` | counter | count | — |
| `flektor_egress_pinned_client_pool_reuses_total` | counter | count | — |
| `flektor_engine_claims` | gauge | count | state |
| `flektor_engine_drain_seconds` | histogram | seconds | — |
| `flektor_engine_drains_total` | counter | count | outcome |
| `flektor_engine_fencing_rejections_total` | counter | count | resource |
| `flektor_engine_heartbeats_total` | counter | count | outcome |
| `flektor_engine_lease_recoveries_total` | counter | count | — |
| `flektor_engine_membership` | gauge | count | state |
| `flektor_engine_recovery_seconds` | histogram | seconds | kind |
| `flektor_execution_history_limit_warnings_total` | counter | count | — |
| `flektor_execution_snapshot_corrupt_total` | counter | count | — |
| `flektor_executions_purged_total` | counter | count | scope |
| `flektor_external_outcomes_uncertain_total` | counter | count | connector |
| `flektor_external_reservations_active` | gauge | count | connector |
| `flektor_feature_decision_admissions_total` | counter | count | outcome |
| `flektor_feature_decision_rejections_total` | counter | count | reason |
| `flektor_feature_decision_snapshot_bytes` | histogram | bytes | — |
| `flektor_feature_decision_validation_seconds` | histogram | seconds | — |
| `flektor_flow_control_release_age_seconds` | gauge | seconds | — |
| `flektor_flow_control_release_errors_total` | counter | count | — |
| `flektor_flow_control_release_lag_seconds` | histogram | seconds | — |
| `flektor_flow_control_release_pending` | gauge | items | — |
| `flektor_flow_control_release_total` | counter | count | outcome |
| `flektor_handler_panics_total` | counter | count | — |
| `flektor_host_admission_paused_seconds` | gauge | seconds | — |
| `flektor_host_admission_rejections_total` | counter | count | — |
| `flektor_host_admission_state` | gauge | boolean | — |
| `flektor_host_backlog_pressure` | gauge | boolean | — |
| `flektor_host_backlog_warn_threshold_seconds` | gauge | seconds | — |
| `flektor_host_drain_duration_seconds` | histogram | seconds | — |
| `flektor_host_drain_total` | counter | count | phase |
| `flektor_host_lifecycle_state` | gauge | enum | — |
| `flektor_host_registered_definition_bytes` | gauge | bytes | — |
| `flektor_host_registered_workflow_versions` | gauge | versions | — |
| `flektor_host_retained_payload_bytes` | gauge | bytes | — |
| `flektor_host_retained_payload_limit_bytes` | gauge | bytes | — |
| `flektor_host_workflow_evictions_total` | counter | count | — |
| `flektor_host_workflow_loads_total` | counter | count | result |
| `flektor_http_binding_egress_pin_misses_total` | counter | misses | binding |
| `flektor_http_egress_pin_misses_total` | counter | misses | — |
| `flektor_http_ingress_deliveries_total` | counter | deliveries | outcome |
| `flektor_http_ingress_github_event_mismatch_total` | counter | rejections | — |
| `flektor_http_ingress_github_signature_rejections_total` | counter | rejections | reason |
| `flektor_http_ingress_rejections_total` | counter | rejections | code |
| `flektor_http_ingress_request_duration_seconds` | histogram | seconds | outcome |
| `flektor_http_redirects_total` | counter | redirects | binding, cross_origin |
| `flektor_http_request_bytes_total` | counter | bytes | binding |
| `flektor_http_request_duration_seconds` | histogram | seconds | binding, status_class |
| `flektor_http_requests_total` | counter | requests | binding, status_class |
| `flektor_http_response_bytes_total` | counter | bytes | binding |
| `flektor_http_retry_hints_total` | counter | hints | binding |
| `flektor_human_task_wait_seconds` | histogram | seconds | — |
| `flektor_human_tasks_total` | counter | count | outcome |
| `flektor_job_delivery_quarantined_total` | counter | count | reason |
| `flektor_journal_events_compacted_total` | counter | count | — |
| `flektor_kafka_broker_health` | gauge | boolean | provider |
| `flektor_kafka_in_flight` | gauge | deliveries | provider |
| `flektor_kafka_ingress_accepted_total` | counter | messages | provider |
| `flektor_kafka_ingress_duplicate_total` | counter | messages | provider |
| `flektor_kafka_ingress_lag` | gauge | messages | provider |
| `flektor_kafka_ingress_quarantined_total` | counter | messages | code, provider |
| `flektor_kafka_outbox_oldest_age_seconds` | gauge | seconds | provider |
| `flektor_kafka_outbox_pending` | gauge | messages | provider |
| `flektor_kafka_queue_lag` | gauge | messages | provider |
| `flektor_kafka_relay_failures_total` | counter | failures | provider |
| `flektor_kafka_relay_published_total` | counter | messages | provider |
| `flektor_listener_connections_current` | gauge | connections | listener |
| `flektor_listener_connections_rejected_total` | counter | connections | listener |
| `flektor_messaging_publish_total` | counter | messages | outcome |
| `flektor_node_attempt_duration_seconds` | histogram | seconds | operation, result |
| `flektor_node_attempts_total` | counter | count | operation, outcome |
| `flektor_node_cache_lookup_seconds` | histogram | seconds | — |
| `flektor_node_cache_total` | counter | count | result |
| `flektor_node_claim_reclaims_total` | counter | count | — |
| `flektor_node_duration_seconds` | histogram | seconds | operation, outcome |
| `flektor_node_failures_by_behavior_total` | counter | count | behavior |
| `flektor_node_panics_total` | counter | count | operation |
| `flektor_node_queue_wait_seconds` | histogram | seconds | operation |
| `flektor_placement_delivery_blocked_total` | counter | count | — |
| `flektor_placement_draining_total` | counter | count | — |
| `flektor_placement_observed_total` | counter | count | worker-id |
| `flektor_placement_stale_total` | counter | count | — |
| `flektor_placement_workers` | gauge | items | state |
| `flektor_process_resident_bytes` | gauge | bytes | — |
| `flektor_processed_row_sweep_failures_total` | counter | count | — |
| `flektor_processed_rows_swept_total` | counter | count | table |
| `flektor_promise_wait_seconds` | histogram | seconds | — |
| `flektor_promises_total` | counter | count | outcome |
| `flektor_queue_delayed_oldest_age_seconds` | gauge | seconds | — |
| `flektor_result_reservations` | gauge | reservations | — |
| `flektor_retry_denied_by_budget_total` | counter | count | — |
| `flektor_runtime_config_pending_restart_keys` | gauge | count | — |
| `flektor_runtime_config_reloads_total` | counter | count | outcome |
| `flektor_runtime_event_delivery_dlq_total` | counter | count | — |
| `flektor_runtime_event_delivery_failure_total` | counter | count | — |
| `flektor_runtime_event_delivery_retry_total` | counter | count | — |
| `flektor_runtime_event_delivery_total` | counter | count | outcome |
| `flektor_runtime_event_outbox_pending` | gauge | items | — |
| `flektor_s3_object_operations_total` | counter | count | operation, outcome |
| `flektor_s3_upload_obligations_pending` | gauge | items | — |
| `flektor_saga_compensation_duration_seconds` | histogram | seconds | outcome, workflow_id |
| `flektor_saga_steps_total` | counter | count | outcome |
| `flektor_scheduler_selections_total` | counter | count | reason |
| `flektor_sql_bytes` | histogram | bytes | binding, operation |
| `flektor_sql_pool_wait_seconds` | histogram | seconds | binding |
| `flektor_sql_rows` | histogram | rows | binding, operation |
| `flektor_sql_statement_duration_seconds` | histogram | seconds | binding, operation |
| `flektor_stateless_terminal_cleanup_failure_total` | counter | count | phase |
| `flektor_store_commit_conflicts_total` | counter | count | — |
| `flektor_store_commit_duration_seconds` | histogram | seconds | — |
| `flektor_store_memory_apply_duration_seconds` | histogram | seconds | — |
| `flektor_store_outbox_pending` | gauge | items | — |
| `flektor_telemetry_dropped_total` | counter | count | reason, sink |
| `flektor_validation_cache_entries` | gauge | items | — |
| `flektor_validation_cache_evictions_total` | counter | count | — |
| `flektor_validation_cache_hits_total` | counter | count | — |
| `flektor_validation_cache_misses_total` | counter | count | — |
| `flektor_visibility_indexed_rows` | histogram | items | — |
| `flektor_visibility_lag_ms` | histogram | milliseconds | — |
| `flektor_visibility_pending_updates` | histogram | items | — |
| `flektor_visibility_rebuilt_rows_total` | counter | items | — |
| `flektor_worker_admission_limit` | gauge | count | — |
| `flektor_worker_admission_saturation_total` | counter | count | — |
| `flektor_worker_admission_wait_seconds` | histogram | seconds | — |
| `flektor_worker_batch_size` | histogram | count | limit |
| `flektor_worker_inflight` | gauge | count | — |
| `flektor_worker_queue_depth` | gauge | items | — |
| `flektor_worker_queue_oldest_age_seconds` | gauge | seconds | — |
| `flektor_worker_resume_wait_seconds` | histogram | seconds | — |
| `flektor_worker_stream_credit_stall_seconds` | histogram | seconds | queue_class |
| `flektor_worker_stream_credit_stalled` | gauge | streams | queue_class |
| `flektor_worker_suspended_activations` | gauge | count | — |
| `flektor_workflow_call_detached_total` | counter | count | result |
| `flektor_workflow_circuit_admissions_total` | counter | count | result, state |
| `flektor_workflow_circuit_store_errors_total` | counter | count | — |
| `flektor_workflow_circuit_transitions_total` | counter | count | from, to |
| `flektor_workflow_compiler_entries` | gauge | items | — |
| `flektor_workflow_compiler_evictions_total` | counter | count | — |
| `flektor_workflow_compiler_hits_total` | counter | count | — |
| `flektor_workflow_compiler_misses_total` | counter | count | — |
| `flektor_workflow_duration_seconds` | histogram | seconds | terminal_state, workflow_id |
| `flektor_workflow_node_attempt_duration_seconds` | histogram | seconds | node, outcome, workflow_id |
| `flektor_workflow_node_attempts_total` | counter | count | node, outcome, workflow_id |
| `flektor_workflow_node_duration_seconds` | histogram | seconds | node, outcome, workflow_id |
| `flektor_workflow_node_queue_wait_seconds` | histogram | seconds | node, outcome, workflow_id |
| `flektor_workflow_node_retries_total` | counter | count | node, outcome, workflow_id |
| `flektor_workflow_total` | counter | count | terminal_state, workflow_id |

Source: [`contracts/1.0.0/fixtures/observability-snapshot.json`](../../contracts/1.0.0/fixtures/observability-snapshot.json).

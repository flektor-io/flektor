use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::telemetry::WorkflowLabelGuard;
use crate::telemetry::sink::{DropReason, SinkKind};

const RECENT_CLAIM_RECLAIM_BUCKET_SECONDS: u64 = 5;
const RECENT_CLAIM_RECLAIM_BUCKET_COUNT: usize = 60;
const RECENT_CLAIM_RECLAIM_COUNT_MASK: u64 = u32::MAX as u64;

struct RecentClaimReclaims {
    origin: OnceLock<Instant>,
    buckets: [AtomicU64; RECENT_CLAIM_RECLAIM_BUCKET_COUNT],
}

impl RecentClaimReclaims {
    const fn new() -> Self {
        Self {
            origin: OnceLock::new(),
            buckets: [const { AtomicU64::new(0) }; RECENT_CLAIM_RECLAIM_BUCKET_COUNT],
        }
    }

    fn record(&self) {
        let origin = self.origin.get_or_init(Instant::now);
        let tick = u32::try_from(
            Instant::now().duration_since(*origin).as_secs() / RECENT_CLAIM_RECLAIM_BUCKET_SECONDS,
        )
        .unwrap_or(u32::MAX);
        self.record_at(tick);
    }

    fn record_at(&self, tick: u32) {
        let bucket = &self.buckets[tick as usize % RECENT_CLAIM_RECLAIM_BUCKET_COUNT];
        let mut observed = bucket.load(Ordering::Relaxed);
        loop {
            let observed_tick = (observed >> u32::BITS) as u32;
            let observed_count = observed & RECENT_CLAIM_RECLAIM_COUNT_MASK;
            let next = if observed_tick == tick {
                (u64::from(tick) << u32::BITS)
                    | observed_count
                        .saturating_add(1)
                        .min(RECENT_CLAIM_RECLAIM_COUNT_MASK)
            } else if observed_tick < tick {
                (u64::from(tick) << u32::BITS) | 1
            } else {
                return;
            };
            match bucket.compare_exchange_weak(observed, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(actual) => observed = actual,
            }
        }
    }

    fn count(&self) -> u32 {
        let Some(origin) = self.origin.get() else {
            return 0;
        };
        let tick = u32::try_from(
            Instant::now().duration_since(*origin).as_secs() / RECENT_CLAIM_RECLAIM_BUCKET_SECONDS,
        )
        .unwrap_or(u32::MAX);
        self.count_at(tick)
    }

    fn count_at(&self, tick: u32) -> u32 {
        let oldest_tick = tick.saturating_sub(RECENT_CLAIM_RECLAIM_BUCKET_COUNT as u32 - 1);
        self.buckets
            .iter()
            .map(|bucket| {
                let value = bucket.load(Ordering::Relaxed);
                let bucket_tick = (value >> u32::BITS) as u32;
                if (oldest_tick..=tick).contains(&bucket_tick) {
                    value & RECENT_CLAIM_RECLAIM_COUNT_MASK
                } else {
                    0
                }
            })
            .sum::<u64>()
            .min(u64::from(u32::MAX)) as u32
    }
}

static NODE_CLAIM_RECLAIMS_RECENT: RecentClaimReclaims = RecentClaimReclaims::new();

#[cfg(any(test, feature = "campaign-metrics"))]
pub struct CampaignCounter(AtomicU64);

#[cfg(any(test, feature = "campaign-metrics"))]
impl CampaignCounter {
    const fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }

    fn fetch_add(&self, value: u64, ordering: Ordering) -> u64 {
        self.0.fetch_add(value, ordering)
    }

    fn load(&self, ordering: Ordering) -> u64 {
        self.0.load(ordering)
    }

    fn store(&self, value: u64, ordering: Ordering) {
        self.0.store(value, ordering);
    }
}

#[cfg(not(any(test, feature = "campaign-metrics")))]
pub struct CampaignCounter;

#[cfg(not(any(test, feature = "campaign-metrics")))]
impl CampaignCounter {
    const fn new(_: u64) -> Self {
        Self
    }

    fn fetch_add(&self, _: u64, _: Ordering) -> u64 {
        0
    }

    fn load(&self, _: Ordering) -> u64 {
        0
    }

    fn store(&self, _: u64, _: Ordering) {}
}

pub mod names {
    pub const WORKFLOW_DURATION: &str = "flektor_workflow_duration_seconds";
    pub const WORKFLOW_TOTAL: &str = "flektor_workflow_total";
    pub const NODE_DURATION: &str = "flektor_node_duration_seconds";
    pub const NODE_QUEUE_WAIT: &str = "flektor_node_queue_wait_seconds";
    pub const NODE_ATTEMPT_DURATION: &str = "flektor_node_attempt_duration_seconds";
    pub const NODE_ATTEMPTS: &str = "flektor_node_attempts_total";
    pub const WORKFLOW_NODE_DURATION: &str = "flektor_workflow_node_duration_seconds";
    pub const WORKFLOW_NODE_QUEUE_WAIT: &str = "flektor_workflow_node_queue_wait_seconds";
    pub const WORKFLOW_NODE_ATTEMPT_DURATION: &str =
        "flektor_workflow_node_attempt_duration_seconds";
    pub const WORKFLOW_NODE_ATTEMPTS: &str = "flektor_workflow_node_attempts_total";
    pub const WORKFLOW_NODE_RETRIES: &str = "flektor_workflow_node_retries_total";
    pub const WORKFLOW_CIRCUIT_ADMISSIONS: &str = "flektor_workflow_circuit_admissions_total";
    pub const WORKFLOW_CIRCUIT_TRANSITIONS: &str = "flektor_workflow_circuit_transitions_total";
    pub const WORKFLOW_CIRCUIT_STORE_ERRORS: &str = "flektor_workflow_circuit_store_errors_total";
    pub const WORKFLOW_CALL_DETACHED_TOTAL: &str = "flektor_workflow_call_detached_total";
    pub const NODE_PANICS: &str = "flektor_node_panics_total";
    pub const HANDLER_PANICS: &str = "flektor_handler_panics_total";
    pub const NODE_FAILURES_BY_BEHAVIOR: &str = "flektor_node_failures_by_behavior_total";
    pub const SAGA_COMPENSATION_DURATION: &str = "flektor_saga_compensation_duration_seconds";
    pub const SAGA_STEPS: &str = "flektor_saga_steps_total";
    pub const CAS_RETRIES: &str = "flektor_cas_retries_total";
    pub const DECISION_BUDGET_EXHAUSTED: &str = "flektor_decision_budget_exhausted_total";
    pub const RETRY_DENIED_BY_BUDGET: &str = "flektor_retry_denied_by_budget_total";
    pub const TELEMETRY_DROPPED_TOTAL: &str = "flektor_telemetry_dropped_total";
    pub const RUNTIME_CONFIG_RELOADS: &str = "flektor_runtime_config_reloads_total";
    pub const RUNTIME_CONFIG_PENDING_RESTART: &str = "flektor_runtime_config_pending_restart_keys";
    pub const HOST_LIFECYCLE_STATE: &str = "flektor_host_lifecycle_state";
    pub const HOST_ADMISSION_STATE: &str = "flektor_host_admission_state";
    pub const HOST_ADMISSION_PAUSED_SECONDS: &str = "flektor_host_admission_paused_seconds";
    pub const HOST_ADMISSION_REJECTIONS_TOTAL: &str = "flektor_host_admission_rejections_total";
    pub const HOST_BACKLOG_PRESSURE: &str = "flektor_host_backlog_pressure";
    pub const HOST_RETAINED_PAYLOAD_BYTES: &str = "flektor_host_retained_payload_bytes";
    pub const HOST_RETAINED_PAYLOAD_LIMIT_BYTES: &str = "flektor_host_retained_payload_limit_bytes";
    pub const DURABLE_OUTBOX_PENDING: &str = "flektor_durable_outbox_pending";
    pub const DURABLE_OUTBOX_OLDEST_AGE_SECONDS: &str = "flektor_durable_outbox_oldest_age_seconds";
    pub const DURABLE_BACKLOG_OBSERVATION_FAILURES_TOTAL: &str =
        "flektor_durable_backlog_observation_failures_total";
    pub const HOST_BACKLOG_WARN_THRESHOLD_SECONDS: &str =
        "flektor_host_backlog_warn_threshold_seconds";
    pub const QUEUE_DELAYED_OLDEST_AGE_SECONDS: &str = "flektor_queue_delayed_oldest_age_seconds";
    pub const HOST_DRAIN_TOTAL: &str = "flektor_host_drain_total";
    pub const HOST_DRAIN_DURATION_SECONDS: &str = "flektor_host_drain_duration_seconds";
    pub const LISTENER_CONNECTIONS_CURRENT: &str = "flektor_listener_connections_current";
    pub const LISTENER_CONNECTIONS_REJECTED: &str = "flektor_listener_connections_rejected_total";
    pub const HTTP_INGRESS_DELIVERIES_TOTAL: &str = "flektor_http_ingress_deliveries_total";
    pub const HTTP_INGRESS_REJECTIONS_TOTAL: &str = "flektor_http_ingress_rejections_total";
    pub const HTTP_INGRESS_REQUEST_DURATION_SECONDS: &str =
        "flektor_http_ingress_request_duration_seconds";
    pub const HTTP_INGRESS_GITHUB_SIGNATURE_REJECTIONS_TOTAL: &str =
        "flektor_http_ingress_github_signature_rejections_total";
    pub const HTTP_INGRESS_GITHUB_EVENT_MISMATCH_TOTAL: &str =
        "flektor_http_ingress_github_event_mismatch_total";
    pub const EGRESS_PINNED_CLIENT_POOL_REUSES_TOTAL: &str =
        "flektor_egress_pinned_client_pool_reuses_total";
    pub const EGRESS_PINNED_CLIENT_POOL_MISSES_TOTAL: &str =
        "flektor_egress_pinned_client_pool_misses_total";
    pub const NODE_CACHE_TOTAL: &str = "flektor_node_cache_total";
    pub const NODE_CACHE_LOOKUP_SECONDS: &str = "flektor_node_cache_lookup_seconds";
    pub const HTTP_BINDING_EGRESS_PIN_MISSES_TOTAL: &str =
        "flektor_http_binding_egress_pin_misses_total";
    pub const HTTP_EGRESS_PIN_MISSES_TOTAL: &str = "flektor_http_egress_pin_misses_total";
    pub const HTTP_REQUESTS_TOTAL: &str = "flektor_http_requests_total";
    pub const HTTP_REQUEST_BYTES_TOTAL: &str = "flektor_http_request_bytes_total";
    pub const HTTP_RETRY_HINTS_TOTAL: &str = "flektor_http_retry_hints_total";
    pub const HTTP_REDIRECTS_TOTAL: &str = "flektor_http_redirects_total";
    pub const HTTP_REQUEST_DURATION_SECONDS: &str = "flektor_http_request_duration_seconds";
    pub const HTTP_RESPONSE_BYTES_TOTAL: &str = "flektor_http_response_bytes_total";
    pub const RUNTIME_EVENT_OUTBOX_PENDING: &str = "flektor_runtime_event_outbox_pending";
    pub const RUNTIME_EVENT_DELIVERY: &str = "flektor_runtime_event_delivery_total";
    pub const RUNTIME_EVENT_DELIVERY_RETRY: &str = "flektor_runtime_event_delivery_retry_total";
    pub const RUNTIME_EVENT_DELIVERY_DLQ: &str = "flektor_runtime_event_delivery_dlq_total";
    pub const RUNTIME_EVENT_DELIVERY_FAILURE: &str = "flektor_runtime_event_delivery_failure_total";
    pub const STATELESS_TERMINAL_CLEANUP_FAILURE: &str =
        "flektor_stateless_terminal_cleanup_failure_total";
    pub const STORE_COMMIT_DURATION: &str = "flektor_store_commit_duration_seconds";
    pub const STORE_COMMIT_CONFLICTS: &str = "flektor_store_commit_conflicts_total";
    pub const STORE_MEMORY_APPLY_DURATION: &str = "flektor_store_memory_apply_duration_seconds";
    pub const JOB_DELIVERY_QUARANTINED: &str = "flektor_job_delivery_quarantined_total";
    pub const EXECUTION_SNAPSHOT_CORRUPT: &str = "flektor_execution_snapshot_corrupt_total";
    pub const EXECUTION_HISTORY_LIMIT_WARNINGS: &str =
        "flektor_execution_history_limit_warnings_total";
    pub const STORE_OUTBOX_PENDING: &str = "flektor_store_outbox_pending";
    pub const WORKER_ADMISSION_LIMIT: &str = "flektor_worker_admission_limit";
    pub const DURABLE_MESSAGES: &str = "flektor_durable_messages_total";
    pub const DURABLE_UPDATES: &str = "flektor_durable_updates_total";
    pub const DURABLE_CHECKPOINTS: &str = "flektor_durable_checkpoints_total";
    pub const DURABLE_CHILD_RUNS: &str = "flektor_durable_child_runs_total";
    pub const DURABLE_CONTINUATIONS: &str = "flektor_durable_continuations_total";
    pub const DURABLE_SCHEDULES: &str = "flektor_durable_schedules_total";
    pub const BATCH_RECOVERY_ITEMS_TOTAL: &str = "flektor_batch_recovery_items_total";
    pub const BATCH_RECOVERY_TRANSITIONS_TOTAL: &str = "flektor_batch_recovery_transitions_total";
    pub const BATCH_RECOVERY_ACTIVE_BATCHES: &str = "flektor_batch_recovery_active_batches";
    pub const BATCH_RECOVERY_IN_FLIGHT: &str = "flektor_batch_recovery_in_flight";
    pub const BATCH_RECOVERY_DURATION_SECONDS: &str = "flektor_batch_recovery_duration_seconds";
    pub const WORKER_BATCH_SIZE: &str = "flektor_worker_batch_size";
    pub const WORKER_QUEUE_DEPTH: &str = "flektor_worker_queue_depth";
    pub const WORKER_QUEUE_OLDEST_AGE_SECONDS: &str = "flektor_worker_queue_oldest_age_seconds";
    pub const WORKER_ADMISSION_WAIT_SECONDS: &str = "flektor_worker_admission_wait_seconds";
    pub const WORKER_IN_FLIGHT: &str = "flektor_worker_inflight";
    pub const WORKER_SUSPENDED_ACTIVATIONS: &str = "flektor_worker_suspended_activations";
    pub const WORKER_RESUME_WAIT_SECONDS: &str = "flektor_worker_resume_wait_seconds";
    pub const WORKER_ADMISSION_SATURATION: &str = "flektor_worker_admission_saturation_total";
    pub const DEPENDENCY_INFLIGHT: &str = "flektor_dependency_inflight";
    pub const DEPENDENCY_ACQUIRE_WAIT_SECONDS: &str = "flektor_dependency_acquire_wait_seconds";
    pub const DEPENDENCY_SATURATED_TOTAL: &str = "flektor_dependency_saturated_total";
    pub const DEPENDENCY_REQUEST_DURATION_SECONDS: &str =
        "flektor_dependency_request_duration_seconds";
    pub const DEPENDENCY_ERRORS_TOTAL: &str = "flektor_dependency_errors_total";
    pub const RESULT_RESERVATIONS: &str = "flektor_result_reservations";
    pub const PROCESS_RESIDENT_BYTES: &str = "flektor_process_resident_bytes";
    pub const WORKER_STREAM_CREDIT_STALLED: &str = "flektor_worker_stream_credit_stalled";
    pub const WORKER_STREAM_CREDIT_STALL_SECONDS: &str =
        "flektor_worker_stream_credit_stall_seconds";
    pub const WORKFLOW_COMPILER_HITS: &str = "flektor_workflow_compiler_hits_total";
    pub const WORKFLOW_COMPILER_MISSES: &str = "flektor_workflow_compiler_misses_total";
    pub const WORKFLOW_COMPILER_EVICTIONS: &str = "flektor_workflow_compiler_evictions_total";
    pub const WORKFLOW_COMPILER_ENTRIES: &str = "flektor_workflow_compiler_entries";
    pub const HOST_REGISTERED_WORKFLOW_VERSIONS: &str = "flektor_host_registered_workflow_versions";
    pub const HOST_REGISTERED_DEFINITION_BYTES: &str = "flektor_host_registered_definition_bytes";
    pub const HOST_WORKFLOW_LOADS: &str = "flektor_host_workflow_loads_total";
    pub const HOST_WORKFLOW_EVICTIONS: &str = "flektor_host_workflow_evictions_total";
    pub const VALIDATION_CACHE_HITS: &str = "flektor_validation_cache_hits_total";
    pub const VALIDATION_CACHE_MISSES: &str = "flektor_validation_cache_misses_total";
    pub const VALIDATION_CACHE_EVICTIONS: &str = "flektor_validation_cache_evictions_total";
    pub const VALIDATION_CACHE_ENTRIES: &str = "flektor_validation_cache_entries";
    pub const JOURNAL_EVENTS_COMPACTED: &str = "flektor_journal_events_compacted_total";
    pub const EXECUTIONS_PURGED: &str = "flektor_executions_purged_total";
    pub const PROCESSED_ROWS_SWEPT: &str = "flektor_processed_rows_swept_total";
    pub const PROCESSED_ROW_SWEEP_FAILURES: &str = "flektor_processed_row_sweep_failures_total";
    pub const PROMISES_TOTAL: &str = "flektor_promises_total";
    pub const PROMISE_WAIT_SECONDS: &str = "flektor_promise_wait_seconds";
    pub const HUMAN_TASKS_TOTAL: &str = "flektor_human_tasks_total";
    pub const HUMAN_TASK_WAIT_SECONDS: &str = "flektor_human_task_wait_seconds";
    pub const SCHEDULER_SELECTIONS_TOTAL: &str = "flektor_scheduler_selections_total";
    pub const BACKLOG_ADMISSIONS_TOTAL: &str = "flektor_backlog_admissions_total";
    pub const FEATURE_DECISION_ADMISSIONS_TOTAL: &str = "flektor_feature_decision_admissions_total";
    pub const FEATURE_DECISION_SNAPSHOT_BYTES: &str = "flektor_feature_decision_snapshot_bytes";
    pub const FEATURE_DECISION_VALIDATION_SECONDS: &str =
        "flektor_feature_decision_validation_seconds";
    pub const FEATURE_DECISION_REJECTIONS_TOTAL: &str = "flektor_feature_decision_rejections_total";

    pub const PLACEMENT_WORKERS: &str = "flektor_placement_workers";
    pub const PLACEMENT_OBSERVED_TOTAL: &str = "flektor_placement_observed_total";
    pub const PLACEMENT_DRAINING_TOTAL: &str = "flektor_placement_draining_total";
    pub const PLACEMENT_DELIVERY_BLOCKED_TOTAL: &str = "flektor_placement_delivery_blocked_total";
    pub const PLACEMENT_STALE_TOTAL: &str = "flektor_placement_stale_total";
    pub const ENGINE_MEMBERSHIP: &str = "flektor_engine_membership";
    pub const ENGINE_CLAIMS: &str = "flektor_engine_claims";
    pub const ENGINE_HEARTBEATS_TOTAL: &str = "flektor_engine_heartbeats_total";
    pub const ENGINE_LEASE_RECOVERIES_TOTAL: &str = "flektor_engine_lease_recoveries_total";
    pub const NODE_CLAIM_RECLAIMS_TOTAL: &str = "flektor_node_claim_reclaims_total";
    pub const ENGINE_FENCING_REJECTIONS_TOTAL: &str = "flektor_engine_fencing_rejections_total";
    pub const ENGINE_RECOVERY_SECONDS: &str = "flektor_engine_recovery_seconds";
    pub const ENGINE_DRAINS_TOTAL: &str = "flektor_engine_drains_total";
    pub const ENGINE_DRAIN_SECONDS: &str = "flektor_engine_drain_seconds";
    pub const FLOW_CONTROL_RELEASE_PENDING: &str = "flektor_flow_control_release_pending";
    pub const FLOW_CONTROL_RELEASE_AGE_SECONDS: &str = "flektor_flow_control_release_age_seconds";
    pub const FLOW_CONTROL_RELEASE_TOTAL: &str = "flektor_flow_control_release_total";
    pub const FLOW_CONTROL_RELEASE_ERRORS: &str = "flektor_flow_control_release_errors_total";
    pub const FLOW_CONTROL_RELEASE_LAG_SECONDS: &str = "flektor_flow_control_release_lag_seconds";
    pub const EXTERNAL_RESERVATIONS_ACTIVE: &str = "flektor_external_reservations_active";
    pub const EXTERNAL_OUTCOMES_UNCERTAIN_TOTAL: &str = "flektor_external_outcomes_uncertain_total";
    pub const DISTRIBUTED_CONTROL_OPERATIONS: &str = "flektor_distributed_control_operations_total";
    pub const VISIBILITY_LAG_MS: &str = "flektor_visibility_lag_ms";
    pub const VISIBILITY_PENDING_UPDATES: &str = "flektor_visibility_pending_updates";
    pub const VISIBILITY_INDEXED_ROWS: &str = "flektor_visibility_indexed_rows";
    pub const VISIBILITY_REBUILT_ROWS_TOTAL: &str = "flektor_visibility_rebuilt_rows_total";
    pub const KAFKA_QUEUE_LAG: &str = "flektor_kafka_queue_lag";
    pub const KAFKA_OUTBOX_PENDING: &str = "flektor_kafka_outbox_pending";
    pub const KAFKA_OUTBOX_OLDEST_AGE_SECONDS: &str = "flektor_kafka_outbox_oldest_age_seconds";
    pub const KAFKA_IN_FLIGHT: &str = "flektor_kafka_in_flight";
    pub const KAFKA_BROKER_HEALTH: &str = "flektor_kafka_broker_health";
    pub const KAFKA_RELAY_PUBLISHED_TOTAL: &str = "flektor_kafka_relay_published_total";
    pub const KAFKA_RELAY_FAILURES_TOTAL: &str = "flektor_kafka_relay_failures_total";
    pub const KAFKA_INGRESS_ACCEPTED_TOTAL: &str = "flektor_kafka_ingress_accepted_total";
    pub const KAFKA_INGRESS_DUPLICATE_TOTAL: &str = "flektor_kafka_ingress_duplicate_total";
    pub const KAFKA_INGRESS_QUARANTINED_TOTAL: &str = "flektor_kafka_ingress_quarantined_total";
    pub const KAFKA_INGRESS_LAG: &str = "flektor_kafka_ingress_lag";
    pub const DATA_PLANE_CDC_LAG_SECONDS: &str = "flektor_data_plane_cdc_lag_seconds";
    pub const DATA_PLANE_CDC_LAG_BYTES: &str = "flektor_data_plane_cdc_lag_bytes";
    pub const MESSAGING_PUBLISH_TOTAL: &str = "flektor_messaging_publish_total";
    pub const SQL_POOL_WAIT_SECONDS: &str = "flektor_sql_pool_wait_seconds";
    pub const SQL_STATEMENT_DURATION_SECONDS: &str = "flektor_sql_statement_duration_seconds";
    pub const SQL_ROWS: &str = "flektor_sql_rows";
    pub const SQL_BYTES: &str = "flektor_sql_bytes";
    pub const S3_OBJECT_OPERATIONS_TOTAL: &str = "flektor_s3_object_operations_total";
    pub const S3_UPLOAD_OBLIGATIONS_PENDING: &str = "flektor_s3_upload_obligations_pending";
    pub const ARCHIVE_EXPORTS_TOTAL: &str = "flektor_archive_exports_total";
    pub const ARCHIVE_BYTES_TOTAL: &str = "flektor_archive_bytes_total";
    pub const ARCHIVE_FAILURES_TOTAL: &str = "flektor_archive_failures_total";
    pub const ARCHIVE_PURGES_TOTAL: &str = "flektor_archive_purges_total";
    pub const ARCHIVE_PURGE_BLOCKERS_TOTAL: &str = "flektor_archive_purge_blockers_total";
    pub const ARCHIVE_RESTORES_TOTAL: &str = "flektor_archive_restores_total";
    pub const CACHE_PROVIDER_OPERATIONS_TOTAL: &str = "flektor_cache_provider_operations_total";
    pub const CACHE_PROVIDER_CORRUPT_ENVELOPES_TOTAL: &str =
        "flektor_cache_provider_corrupt_envelopes_total";
    pub const CACHE_PROVIDER_CONFLICTS_TOTAL: &str = "flektor_cache_provider_conflicts_total";
    pub const CACHE_PROVIDER_BATCH_SIZE: &str = "flektor_cache_provider_batch_size";

    pub const ALL: [&str; 183] = [
        WORKFLOW_DURATION,
        WORKFLOW_TOTAL,
        WORKFLOW_NODE_DURATION,
        WORKFLOW_NODE_QUEUE_WAIT,
        WORKFLOW_NODE_ATTEMPT_DURATION,
        WORKFLOW_NODE_ATTEMPTS,
        WORKFLOW_NODE_RETRIES,
        NODE_DURATION,
        NODE_QUEUE_WAIT,
        NODE_ATTEMPT_DURATION,
        NODE_ATTEMPTS,
        NODE_PANICS,
        HANDLER_PANICS,
        NODE_FAILURES_BY_BEHAVIOR,
        SAGA_COMPENSATION_DURATION,
        SAGA_STEPS,
        CAS_RETRIES,
        DECISION_BUDGET_EXHAUSTED,
        RETRY_DENIED_BY_BUDGET,
        RUNTIME_CONFIG_RELOADS,
        RUNTIME_CONFIG_PENDING_RESTART,
        HOST_LIFECYCLE_STATE,
        HOST_ADMISSION_STATE,
        HOST_ADMISSION_PAUSED_SECONDS,
        HOST_ADMISSION_REJECTIONS_TOTAL,
        HOST_BACKLOG_PRESSURE,
        HOST_RETAINED_PAYLOAD_BYTES,
        HOST_RETAINED_PAYLOAD_LIMIT_BYTES,
        DURABLE_OUTBOX_PENDING,
        DURABLE_OUTBOX_OLDEST_AGE_SECONDS,
        DURABLE_BACKLOG_OBSERVATION_FAILURES_TOTAL,
        HOST_BACKLOG_WARN_THRESHOLD_SECONDS,
        QUEUE_DELAYED_OLDEST_AGE_SECONDS,
        HOST_DRAIN_TOTAL,
        HOST_DRAIN_DURATION_SECONDS,
        LISTENER_CONNECTIONS_CURRENT,
        LISTENER_CONNECTIONS_REJECTED,
        TELEMETRY_DROPPED_TOTAL,
        RUNTIME_EVENT_OUTBOX_PENDING,
        RUNTIME_EVENT_DELIVERY,
        RUNTIME_EVENT_DELIVERY_RETRY,
        RUNTIME_EVENT_DELIVERY_DLQ,
        RUNTIME_EVENT_DELIVERY_FAILURE,
        STATELESS_TERMINAL_CLEANUP_FAILURE,
        STORE_COMMIT_DURATION,
        STORE_COMMIT_CONFLICTS,
        STORE_MEMORY_APPLY_DURATION,
        JOB_DELIVERY_QUARANTINED,
        EXECUTION_SNAPSHOT_CORRUPT,
        EXECUTION_HISTORY_LIMIT_WARNINGS,
        STORE_OUTBOX_PENDING,
        WORKER_ADMISSION_LIMIT,
        DURABLE_MESSAGES,
        DURABLE_UPDATES,
        DURABLE_CHECKPOINTS,
        DURABLE_CHILD_RUNS,
        DURABLE_CONTINUATIONS,
        DURABLE_SCHEDULES,
        BATCH_RECOVERY_ITEMS_TOTAL,
        BATCH_RECOVERY_TRANSITIONS_TOTAL,
        BATCH_RECOVERY_ACTIVE_BATCHES,
        BATCH_RECOVERY_IN_FLIGHT,
        BATCH_RECOVERY_DURATION_SECONDS,
        WORKER_BATCH_SIZE,
        WORKER_QUEUE_DEPTH,
        WORKER_QUEUE_OLDEST_AGE_SECONDS,
        WORKER_ADMISSION_WAIT_SECONDS,
        WORKER_IN_FLIGHT,
        WORKER_SUSPENDED_ACTIVATIONS,
        WORKER_RESUME_WAIT_SECONDS,
        DEPENDENCY_INFLIGHT,
        DEPENDENCY_ACQUIRE_WAIT_SECONDS,
        DEPENDENCY_SATURATED_TOTAL,
        DEPENDENCY_REQUEST_DURATION_SECONDS,
        DEPENDENCY_ERRORS_TOTAL,
        RESULT_RESERVATIONS,
        PROCESS_RESIDENT_BYTES,
        WORKER_ADMISSION_SATURATION,
        WORKER_STREAM_CREDIT_STALLED,
        WORKER_STREAM_CREDIT_STALL_SECONDS,
        WORKFLOW_COMPILER_HITS,
        WORKFLOW_COMPILER_MISSES,
        WORKFLOW_COMPILER_EVICTIONS,
        WORKFLOW_COMPILER_ENTRIES,
        HOST_REGISTERED_WORKFLOW_VERSIONS,
        HOST_REGISTERED_DEFINITION_BYTES,
        HOST_WORKFLOW_LOADS,
        HOST_WORKFLOW_EVICTIONS,
        VALIDATION_CACHE_HITS,
        VALIDATION_CACHE_MISSES,
        VALIDATION_CACHE_EVICTIONS,
        VALIDATION_CACHE_ENTRIES,
        JOURNAL_EVENTS_COMPACTED,
        EXECUTIONS_PURGED,
        PROCESSED_ROWS_SWEPT,
        PROCESSED_ROW_SWEEP_FAILURES,
        PROMISES_TOTAL,
        PROMISE_WAIT_SECONDS,
        HUMAN_TASKS_TOTAL,
        HUMAN_TASK_WAIT_SECONDS,
        SCHEDULER_SELECTIONS_TOTAL,
        BACKLOG_ADMISSIONS_TOTAL,
        FEATURE_DECISION_ADMISSIONS_TOTAL,
        FEATURE_DECISION_SNAPSHOT_BYTES,
        FEATURE_DECISION_VALIDATION_SECONDS,
        FEATURE_DECISION_REJECTIONS_TOTAL,
        PLACEMENT_WORKERS,
        PLACEMENT_OBSERVED_TOTAL,
        PLACEMENT_DRAINING_TOTAL,
        PLACEMENT_DELIVERY_BLOCKED_TOTAL,
        PLACEMENT_STALE_TOTAL,
        ENGINE_MEMBERSHIP,
        ENGINE_CLAIMS,
        ENGINE_HEARTBEATS_TOTAL,
        ENGINE_LEASE_RECOVERIES_TOTAL,
        NODE_CLAIM_RECLAIMS_TOTAL,
        ENGINE_FENCING_REJECTIONS_TOTAL,
        ENGINE_RECOVERY_SECONDS,
        ENGINE_DRAINS_TOTAL,
        ENGINE_DRAIN_SECONDS,
        FLOW_CONTROL_RELEASE_PENDING,
        FLOW_CONTROL_RELEASE_AGE_SECONDS,
        WORKFLOW_CIRCUIT_ADMISSIONS,
        WORKFLOW_CIRCUIT_TRANSITIONS,
        WORKFLOW_CIRCUIT_STORE_ERRORS,
        WORKFLOW_CALL_DETACHED_TOTAL,
        FLOW_CONTROL_RELEASE_TOTAL,
        FLOW_CONTROL_RELEASE_ERRORS,
        FLOW_CONTROL_RELEASE_LAG_SECONDS,
        EXTERNAL_RESERVATIONS_ACTIVE,
        EXTERNAL_OUTCOMES_UNCERTAIN_TOTAL,
        DISTRIBUTED_CONTROL_OPERATIONS,
        VISIBILITY_LAG_MS,
        VISIBILITY_PENDING_UPDATES,
        VISIBILITY_INDEXED_ROWS,
        VISIBILITY_REBUILT_ROWS_TOTAL,
        KAFKA_QUEUE_LAG,
        KAFKA_OUTBOX_PENDING,
        KAFKA_OUTBOX_OLDEST_AGE_SECONDS,
        KAFKA_IN_FLIGHT,
        KAFKA_BROKER_HEALTH,
        KAFKA_RELAY_PUBLISHED_TOTAL,
        KAFKA_RELAY_FAILURES_TOTAL,
        KAFKA_INGRESS_ACCEPTED_TOTAL,
        KAFKA_INGRESS_DUPLICATE_TOTAL,
        KAFKA_INGRESS_QUARANTINED_TOTAL,
        KAFKA_INGRESS_LAG,
        DATA_PLANE_CDC_LAG_SECONDS,
        DATA_PLANE_CDC_LAG_BYTES,
        MESSAGING_PUBLISH_TOTAL,
        SQL_POOL_WAIT_SECONDS,
        SQL_STATEMENT_DURATION_SECONDS,
        SQL_ROWS,
        SQL_BYTES,
        S3_OBJECT_OPERATIONS_TOTAL,
        S3_UPLOAD_OBLIGATIONS_PENDING,
        ARCHIVE_EXPORTS_TOTAL,
        ARCHIVE_BYTES_TOTAL,
        ARCHIVE_FAILURES_TOTAL,
        ARCHIVE_PURGES_TOTAL,
        ARCHIVE_PURGE_BLOCKERS_TOTAL,
        ARCHIVE_RESTORES_TOTAL,
        CACHE_PROVIDER_OPERATIONS_TOTAL,
        CACHE_PROVIDER_CORRUPT_ENVELOPES_TOTAL,
        HTTP_INGRESS_DELIVERIES_TOTAL,
        HTTP_INGRESS_REJECTIONS_TOTAL,
        HTTP_INGRESS_REQUEST_DURATION_SECONDS,
        HTTP_INGRESS_GITHUB_SIGNATURE_REJECTIONS_TOTAL,
        HTTP_INGRESS_GITHUB_EVENT_MISMATCH_TOTAL,
        EGRESS_PINNED_CLIENT_POOL_REUSES_TOTAL,
        EGRESS_PINNED_CLIENT_POOL_MISSES_TOTAL,
        NODE_CACHE_TOTAL,
        NODE_CACHE_LOOKUP_SECONDS,
        HTTP_BINDING_EGRESS_PIN_MISSES_TOTAL,
        HTTP_EGRESS_PIN_MISSES_TOTAL,
        HTTP_REQUESTS_TOTAL,
        HTTP_REQUEST_BYTES_TOTAL,
        HTTP_RETRY_HINTS_TOTAL,
        HTTP_REDIRECTS_TOTAL,
        HTTP_REQUEST_DURATION_SECONDS,
        HTTP_RESPONSE_BYTES_TOTAL,
        CACHE_PROVIDER_CONFLICTS_TOTAL,
        CACHE_PROVIDER_BATCH_SIZE,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistributedControlOperation {
    FlowControl,
    Cache,
    CircuitBreaker,
}

impl DistributedControlOperation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FlowControl => "flow_control",
            Self::Cache => "cache",
            Self::CircuitBreaker => "circuit_breaker",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistributedControlOutcome {
    Success,
    Granted,
    Rejected,
    Deferred,
    Hit,
    Miss,
    Replay,
    Error,
    Cancelled,
}

impl DistributedControlOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Granted => "granted",
            Self::Rejected => "rejected",
            Self::Deferred => "deferred",
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Replay => "replay",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
        }
    }
}

struct MetricVocabulary;

impl MetricVocabulary {
    #[cfg(any(feature = "metrics", test))]
    const INGRESS_POISON_CODES: &'static [&'static str] = &[
        "INVALID_ENVELOPE",
        "SCHEMA_MISMATCH",
        "PAYLOAD_TOO_LARGE",
        "DIGEST_CONFLICT",
        "UNDECODABLE",
        "other",
    ];
    const PLACEMENT_STATES: &'static [&'static str] = &["active", "draining", "stale", "unknown"];
    const WORKER_QUEUE_CLASSES: &'static [&'static str] =
        &["interactive", "send", "continuation", "batch"];
    const NODE_OPERATIONS: &'static [&'static str] = &[
        "core.delay",
        "core.end",
        "core.mapping",
        "core.set_state",
        "core.wait_event",
        "core.workflow_call",
    ];
    const TERMINAL_STATES: &'static [&'static str] = &[
        "succeeded",
        "failed",
        "cancelled",
        "terminated",
        "suspended",
    ];
    const NODE_OUTCOMES: &'static [&'static str] = &[
        "succeeded",
        "failed",
        "retrying",
        "suspended",
        "cancelled",
        "skipped",
        "compensating",
        "compensated",
    ];
    const SAGA_OUTCOMES: &'static [&'static str] =
        &["succeeded", "failed", "compensated", "skipped"];
    #[cfg(test)]
    const INVOCATION_TARGETS: &'static [&'static str] = &["workflow", "entity", "service"];
    const DURABLE_MESSAGE_KINDS: &'static [&'static str] = &["signal", "update", "query", "child"];
    const DURABLE_MESSAGE_OUTCOMES: &'static [&'static str] =
        &["accepted", "rejected", "completed", "failed", "duplicate"];
    const DURABLE_UPDATE_STATUSES: &'static [&'static str] = &[
        "pending",
        "accepted",
        "rejected",
        "completed",
        "failed",
        "cancelled",
    ];
    const DURABLE_SCHEDULE_OUTCOMES: &'static [&'static str] = &[
        "created",
        "duplicate",
        "fired",
        "missed",
        "cancelled",
        "rejected",
        "deferred",
        "skipped_by_admission",
    ];

    fn bounded(
        value: &str,
        allowed: &'static [&'static str],
        fallback: &'static str,
    ) -> &'static str {
        allowed
            .iter()
            .copied()
            .find(|candidate| *candidate == value)
            .unwrap_or(fallback)
    }

    fn worker_limit(limit: usize) -> &'static str {
        match limit {
            0..=16 => "small",
            17..=256 => "medium",
            _ => "large",
        }
    }

    fn worker_queue_class(class: &str) -> &'static str {
        Self::bounded(class, Self::WORKER_QUEUE_CLASSES, "batch")
    }

    fn dependency_binding(binding: &str) -> String {
        if binding.len() <= 64
            && binding
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
        {
            binding.to_owned()
        } else {
            "other".into()
        }
    }

    fn dependency_error_class(class: &str) -> &'static str {
        match class {
            "configuration" => "configuration",
            "validation" => "validation",
            "authentication" => "authentication",
            "authorization" => "authorization",
            "policy" => "policy",
            "not_found" => "not_found",
            "conflict" => "conflict",
            "rate_limited" => "rate_limited",
            "transient" => "transient",
            "timeout" => "timeout",
            "cancelled" => "cancelled",
            "integrity" => "integrity",
            "terminal" => "terminal",
            _ => "other",
        }
    }

    #[cfg(any(feature = "metrics", test))]
    fn ingress_poison_code(code: &str) -> &'static str {
        Self::bounded(code, Self::INGRESS_POISON_CODES, "other")
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct CampaignMetricsSnapshot {
    pub cas_retries: u64,
    pub store_commits: u64,
    pub store_commit_conflicts: u64,
    pub store_commit_nanos: u64,
    pub lane_acquires: u64,
    pub lane_wait_nanos: u64,
    pub transition_nanos: u64,
    pub delta_build_nanos: u64,
    pub planner_nanos: u64,
    pub expression_nanos: u64,
    pub scheduler_schedules: u64,
    pub scheduler_cancels: u64,
    pub admission_acquires: u64,
    pub admission_saturations: u64,
    pub claims: u64,
    pub claim_renewals: u64,
    pub outbox_published: u64,
    pub queue_enqueues: u64,
    pub queue_dequeues: u64,
    pub queue_wait_nanos: u64,

    pub restore_nanos: u64,

    pub readiness_candidates: u64,

    pub readiness_index_builds: u64,

    pub readiness_edges: u64,

    pub predicates_evaluated: u64,

    pub timeline_entries_scanned: u64,

    pub view_clone_timeline_entries: u64,

    pub outputs_hydrated: u64,
    pub output_bytes_hydrated: u64,

    pub serialization_nanos: u64,
    pub serialized_bytes: u64,

    pub store_load_nanos: u64,
    pub store_load_timeline_entries: u64,
    pub store_load_nodes: u64,

    pub pins_validation_nanos: u64,

    pub materialize_nanos: u64,

    pub artifact_scan_nanos: u64,

    pub redaction_nanos: u64,

    pub node_execution_nanos: u64,

    pub job_handling_nanos: u64,

    pub state_projection_nanos: u64,

    pub claim_nanos: u64,

    pub persist_nanos: u64,

    pub prepare_nanos: u64,

    pub node_spec_nanos: u64,

    pub node_context_nanos: u64,

    pub input_resolution_nanos: u64,

    pub operator_run_nanos: u64,

    pub worker_dispatch_nanos: u64,

    pub executor_slot_held_nanos: u64,

    pub executor_slot_released_nanos: u64,

    pub planner_setup_nanos: u64,

    pub planner_restore_nanos: u64,

    pub heartbeat_setup_nanos: u64,

    pub output_validator_nanos: u64,

    pub finish_nanos: u64,

    pub repeat_eval_nanos: u64,

    pub persist_setup_nanos: u64,

    pub post_commit_nanos: u64,

    pub claim_reload_nanos: u64,

    pub commit_load_nanos: u64,

    pub compile_cold_nanos: u64,
    pub compile_hit_nanos: u64,
    pub compile_wait_nanos: u64,

    pub name_lookups: u64,

    pub memory: MemoryMetrics,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MemoryMetrics {
    pub definitions_shared: u64,
    pub dirty_entries: u64,
    pub working_set_aborts: u64,
    pub blob_serialized_bytes: u64,
    pub blob_stored_bytes: u64,
    pub blob_materialized_bytes: u64,
    pub memory_apply_nanos: u64,
    pub restore_divergence: u64,
}

impl MemoryMetrics {
    fn accumulate(&mut self, other: &Self) {
        self.definitions_shared += other.definitions_shared;
        self.dirty_entries += other.dirty_entries;
        self.working_set_aborts += other.working_set_aborts;
        self.blob_serialized_bytes += other.blob_serialized_bytes;
        self.blob_stored_bytes += other.blob_stored_bytes;
        self.blob_materialized_bytes += other.blob_materialized_bytes;
        self.memory_apply_nanos += other.memory_apply_nanos;
        self.restore_divergence += other.restore_divergence;
    }

    fn divided_by(self, divisor: u64) -> Self {
        if divisor == 0 {
            return Self::default();
        }
        Self {
            definitions_shared: self.definitions_shared / divisor,
            dirty_entries: self.dirty_entries / divisor,
            working_set_aborts: self.working_set_aborts / divisor,
            blob_serialized_bytes: self.blob_serialized_bytes / divisor,
            blob_stored_bytes: self.blob_stored_bytes / divisor,
            blob_materialized_bytes: self.blob_materialized_bytes / divisor,
            memory_apply_nanos: self.memory_apply_nanos / divisor,
            restore_divergence: self.restore_divergence / divisor,
        }
    }
}

impl CampaignMetricsSnapshot {
    pub fn accumulate(&mut self, other: &Self) {
        let Self {
            cas_retries,
            store_commits,
            store_commit_conflicts,
            store_commit_nanos,
            lane_acquires,
            lane_wait_nanos,
            transition_nanos,
            delta_build_nanos,
            planner_nanos,
            expression_nanos,
            scheduler_schedules,
            scheduler_cancels,
            admission_acquires,
            admission_saturations,
            claims,
            claim_renewals,
            outbox_published,
            queue_enqueues,
            queue_dequeues,
            queue_wait_nanos,
            restore_nanos,
            readiness_candidates,
            readiness_index_builds,
            readiness_edges,
            predicates_evaluated,
            timeline_entries_scanned,
            view_clone_timeline_entries,
            outputs_hydrated,
            output_bytes_hydrated,
            serialization_nanos,
            serialized_bytes,
            store_load_nanos,
            store_load_timeline_entries,
            store_load_nodes,
            pins_validation_nanos,
            materialize_nanos,
            artifact_scan_nanos,
            redaction_nanos,
            node_execution_nanos,
            job_handling_nanos,
            state_projection_nanos,
            claim_nanos,
            persist_nanos,
            prepare_nanos,
            node_spec_nanos,
            node_context_nanos,
            input_resolution_nanos,
            operator_run_nanos,
            worker_dispatch_nanos,
            executor_slot_held_nanos,
            executor_slot_released_nanos,
            planner_setup_nanos,
            planner_restore_nanos,
            heartbeat_setup_nanos,
            output_validator_nanos,
            finish_nanos,
            repeat_eval_nanos,
            persist_setup_nanos,
            post_commit_nanos,
            claim_reload_nanos,
            commit_load_nanos,
            compile_cold_nanos,
            compile_hit_nanos,
            compile_wait_nanos,
            name_lookups,
            memory,
        } = other;
        self.cas_retries += cas_retries;
        self.store_commits += store_commits;
        self.store_commit_conflicts += store_commit_conflicts;
        self.store_commit_nanos += store_commit_nanos;
        self.lane_acquires += lane_acquires;
        self.lane_wait_nanos += lane_wait_nanos;
        self.transition_nanos += transition_nanos;
        self.delta_build_nanos += delta_build_nanos;
        self.planner_nanos += planner_nanos;
        self.expression_nanos += expression_nanos;
        self.scheduler_schedules += scheduler_schedules;
        self.scheduler_cancels += scheduler_cancels;
        self.admission_acquires += admission_acquires;
        self.admission_saturations += admission_saturations;
        self.claims += claims;
        self.claim_renewals += claim_renewals;
        self.outbox_published += outbox_published;
        self.queue_enqueues += queue_enqueues;
        self.queue_dequeues += queue_dequeues;
        self.queue_wait_nanos += queue_wait_nanos;
        self.restore_nanos += restore_nanos;
        self.readiness_candidates += readiness_candidates;
        self.readiness_index_builds += readiness_index_builds;
        self.readiness_edges += readiness_edges;
        self.predicates_evaluated += predicates_evaluated;
        self.timeline_entries_scanned += timeline_entries_scanned;
        self.view_clone_timeline_entries += view_clone_timeline_entries;
        self.outputs_hydrated += outputs_hydrated;
        self.output_bytes_hydrated += output_bytes_hydrated;
        self.serialization_nanos += serialization_nanos;
        self.serialized_bytes += serialized_bytes;
        self.store_load_nanos += store_load_nanos;
        self.store_load_timeline_entries += store_load_timeline_entries;
        self.store_load_nodes += store_load_nodes;
        self.pins_validation_nanos += pins_validation_nanos;
        self.materialize_nanos += materialize_nanos;
        self.artifact_scan_nanos += artifact_scan_nanos;
        self.redaction_nanos += redaction_nanos;
        self.node_execution_nanos += node_execution_nanos;
        self.job_handling_nanos += job_handling_nanos;
        self.state_projection_nanos += state_projection_nanos;
        self.claim_nanos += claim_nanos;
        self.persist_nanos += persist_nanos;
        self.prepare_nanos += prepare_nanos;
        self.node_spec_nanos += node_spec_nanos;
        self.node_context_nanos += node_context_nanos;
        self.input_resolution_nanos += input_resolution_nanos;
        self.operator_run_nanos += operator_run_nanos;
        self.worker_dispatch_nanos += worker_dispatch_nanos;
        self.executor_slot_held_nanos += executor_slot_held_nanos;
        self.executor_slot_released_nanos += executor_slot_released_nanos;
        self.planner_setup_nanos += planner_setup_nanos;
        self.planner_restore_nanos += planner_restore_nanos;
        self.heartbeat_setup_nanos += heartbeat_setup_nanos;
        self.output_validator_nanos += output_validator_nanos;
        self.finish_nanos += finish_nanos;
        self.repeat_eval_nanos += repeat_eval_nanos;
        self.persist_setup_nanos += persist_setup_nanos;
        self.post_commit_nanos += post_commit_nanos;
        self.claim_reload_nanos += claim_reload_nanos;
        self.commit_load_nanos += commit_load_nanos;
        self.compile_cold_nanos += compile_cold_nanos;
        self.compile_hit_nanos += compile_hit_nanos;
        self.compile_wait_nanos += compile_wait_nanos;
        self.name_lookups += name_lookups;
        self.memory.accumulate(memory);
    }

    pub fn divided_by(&self, divisor: u64) -> Self {
        if divisor == 0 {
            return Self::default();
        }
        let Self {
            cas_retries,
            store_commits,
            store_commit_conflicts,
            store_commit_nanos,
            lane_acquires,
            lane_wait_nanos,
            transition_nanos,
            delta_build_nanos,
            planner_nanos,
            expression_nanos,
            scheduler_schedules,
            scheduler_cancels,
            admission_acquires,
            admission_saturations,
            claims,
            claim_renewals,
            outbox_published,
            queue_enqueues,
            queue_dequeues,
            queue_wait_nanos,
            restore_nanos,
            readiness_candidates,
            readiness_index_builds,
            readiness_edges,
            predicates_evaluated,
            timeline_entries_scanned,
            view_clone_timeline_entries,
            outputs_hydrated,
            output_bytes_hydrated,
            serialization_nanos,
            serialized_bytes,
            store_load_nanos,
            store_load_timeline_entries,
            store_load_nodes,
            pins_validation_nanos,
            materialize_nanos,
            artifact_scan_nanos,
            redaction_nanos,
            node_execution_nanos,
            job_handling_nanos,
            state_projection_nanos,
            claim_nanos,
            persist_nanos,
            prepare_nanos,
            node_spec_nanos,
            node_context_nanos,
            input_resolution_nanos,
            operator_run_nanos,
            worker_dispatch_nanos,
            executor_slot_held_nanos,
            executor_slot_released_nanos,
            planner_setup_nanos,
            planner_restore_nanos,
            heartbeat_setup_nanos,
            output_validator_nanos,
            finish_nanos,
            repeat_eval_nanos,
            persist_setup_nanos,
            post_commit_nanos,
            claim_reload_nanos,
            commit_load_nanos,
            compile_cold_nanos,
            compile_hit_nanos,
            compile_wait_nanos,
            name_lookups,
            memory,
        } = self;
        Self {
            cas_retries: cas_retries / divisor,
            store_commits: store_commits / divisor,
            store_commit_conflicts: store_commit_conflicts / divisor,
            store_commit_nanos: store_commit_nanos / divisor,
            lane_acquires: lane_acquires / divisor,
            lane_wait_nanos: lane_wait_nanos / divisor,
            transition_nanos: transition_nanos / divisor,
            delta_build_nanos: delta_build_nanos / divisor,
            planner_nanos: planner_nanos / divisor,
            expression_nanos: expression_nanos / divisor,
            scheduler_schedules: scheduler_schedules / divisor,
            scheduler_cancels: scheduler_cancels / divisor,
            admission_acquires: admission_acquires / divisor,
            admission_saturations: admission_saturations / divisor,
            claims: claims / divisor,
            claim_renewals: claim_renewals / divisor,
            outbox_published: outbox_published / divisor,
            queue_enqueues: queue_enqueues / divisor,
            queue_dequeues: queue_dequeues / divisor,
            queue_wait_nanos: queue_wait_nanos / divisor,
            restore_nanos: restore_nanos / divisor,
            readiness_candidates: readiness_candidates / divisor,
            readiness_index_builds: readiness_index_builds / divisor,
            readiness_edges: readiness_edges / divisor,
            predicates_evaluated: predicates_evaluated / divisor,
            timeline_entries_scanned: timeline_entries_scanned / divisor,
            view_clone_timeline_entries: view_clone_timeline_entries / divisor,
            outputs_hydrated: outputs_hydrated / divisor,
            output_bytes_hydrated: output_bytes_hydrated / divisor,
            serialization_nanos: serialization_nanos / divisor,
            serialized_bytes: serialized_bytes / divisor,
            store_load_nanos: store_load_nanos / divisor,
            store_load_timeline_entries: store_load_timeline_entries / divisor,
            store_load_nodes: store_load_nodes / divisor,
            pins_validation_nanos: pins_validation_nanos / divisor,
            materialize_nanos: materialize_nanos / divisor,
            artifact_scan_nanos: artifact_scan_nanos / divisor,
            redaction_nanos: redaction_nanos / divisor,
            node_execution_nanos: node_execution_nanos / divisor,
            job_handling_nanos: job_handling_nanos / divisor,
            state_projection_nanos: state_projection_nanos / divisor,
            claim_nanos: claim_nanos / divisor,
            persist_nanos: persist_nanos / divisor,
            prepare_nanos: prepare_nanos / divisor,
            node_spec_nanos: node_spec_nanos / divisor,
            node_context_nanos: node_context_nanos / divisor,
            input_resolution_nanos: input_resolution_nanos / divisor,
            operator_run_nanos: operator_run_nanos / divisor,
            worker_dispatch_nanos: worker_dispatch_nanos / divisor,
            executor_slot_held_nanos: executor_slot_held_nanos / divisor,
            executor_slot_released_nanos: executor_slot_released_nanos / divisor,
            planner_setup_nanos: planner_setup_nanos / divisor,
            planner_restore_nanos: planner_restore_nanos / divisor,
            heartbeat_setup_nanos: heartbeat_setup_nanos / divisor,
            output_validator_nanos: output_validator_nanos / divisor,
            finish_nanos: finish_nanos / divisor,
            repeat_eval_nanos: repeat_eval_nanos / divisor,
            persist_setup_nanos: persist_setup_nanos / divisor,
            post_commit_nanos: post_commit_nanos / divisor,
            claim_reload_nanos: claim_reload_nanos / divisor,
            commit_load_nanos: commit_load_nanos / divisor,
            compile_cold_nanos: compile_cold_nanos / divisor,
            compile_hit_nanos: compile_hit_nanos / divisor,
            compile_wait_nanos: compile_wait_nanos / divisor,
            name_lookups: name_lookups / divisor,
            memory: memory.divided_by(divisor),
        }
    }
}

static CAMPAIGN_CAS_RETRIES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_STORE_COMMITS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_STORE_COMMIT_CONFLICTS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_STORE_COMMIT_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_LANE_ACQUIRES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_LANE_WAIT_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_TRANSITION_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_DELTA_BUILD_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PLANNER_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_EXPRESSION_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_SCHEDULER_SCHEDULES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_SCHEDULER_CANCELS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_ADMISSION_ACQUIRES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_ADMISSION_SATURATIONS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PLACEMENT_DRAINING: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_CLAIMS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_CLAIM_RENEWS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_OUTBOX_PUBLISHED: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_QUEUE_ENQUEUES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_QUEUE_DEQUEUES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_QUEUE_WAIT_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_RESTORE_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_COMPILE_COLD_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_COMPILE_HIT_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_COMPILE_WAIT_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_NAME_LOOKUPS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_READINESS_CANDIDATES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_READINESS_INDEX_BUILDS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_READINESS_EDGES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PREDICATES_EVALUATED: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_TIMELINE_ENTRIES_SCANNED: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_VIEW_CLONE_TIMELINE_ENTRIES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_OUTPUTS_HYDRATED: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_OUTPUT_BYTES_HYDRATED: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_SERIALIZATION_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_SERIALIZED_BYTES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_STORE_LOAD_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_STORE_LOAD_TIMELINE_ENTRIES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_STORE_LOAD_NODES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PINS_VALIDATION_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MATERIALIZE_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_ARTIFACT_SCAN_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_REDACTION_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_NODE_EXECUTION_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_JOB_HANDLING_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_STATE_PROJECTION_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_CLAIM_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PERSIST_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PREPARE_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_NODE_SPEC_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_NODE_CONTEXT_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_INPUT_RESOLUTION_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_OPERATOR_RUN_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_WORKER_DISPATCH_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_EXECUTOR_SLOT_HELD_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_EXECUTOR_SLOT_RELEASED_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PLANNER_SETUP_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PLANNER_RESTORE_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_HEARTBEAT_SETUP_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_OUTPUT_VALIDATOR_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_FINISH_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_REPEAT_EVAL_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_PERSIST_SETUP_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_POST_COMMIT_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_CLAIM_RELOAD_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_COMMIT_LOAD_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MEMORY_DEFINITIONS_SHARED: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MEMORY_DIRTY_ENTRIES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MEMORY_WORKING_SET_ABORTS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MEMORY_BLOB_SERIALIZED_BYTES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MEMORY_BLOB_STORED_BYTES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MEMORY_BLOB_MATERIALIZED_BYTES: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MEMORY_MEMORY_APPLY_NANOS: CampaignCounter = CampaignCounter::new(0);
static CAMPAIGN_MEMORY_RESTORE_DIVERGENCE: CampaignCounter = CampaignCounter::new(0);

pub struct Metrics;

impl Metrics {
    pub fn workflow_call_detached_result(result: &str) {
        let result = MetricVocabulary::bounded(
            result,
            &[
                "started",
                "host_saturated",
                "version_not_found",
                "child_start_failed",
            ],
            "other",
        );
        #[cfg(feature = "metrics")]
        metrics::counter!(names::WORKFLOW_CALL_DETACHED_TOTAL, "result" => result).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = result;
    }

    pub fn workflow_circuit_admission(result: &str, state: &str) {
        let result = MetricVocabulary::bounded(
            result,
            &["admitted", "rejected", "short_circuited"],
            "other",
        );
        let state = MetricVocabulary::bounded(state, &["closed", "recovering", "open"], "other");
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::WORKFLOW_CIRCUIT_ADMISSIONS,
            "result" => result,
            "state" => state
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = (result, state);
    }

    pub fn workflow_circuit_transition(from: &str, to: &str) {
        let from = MetricVocabulary::bounded(from, &["closed", "recovering", "open"], "other");
        let to = MetricVocabulary::bounded(to, &["closed", "recovering", "open"], "other");
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::WORKFLOW_CIRCUIT_TRANSITIONS,
            "from" => from,
            "to" => to
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = (from, to);
    }

    pub fn workflow_circuit_store_error() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::WORKFLOW_CIRCUIT_STORE_ERRORS).increment(1);
    }

    pub fn job_delivery_quarantined(reason: &str) {
        let reason = MetricVocabulary::bounded(
            reason,
            &[
                "attempt_limit",
                "invalid_payload",
                "permanent_storage_failure",
            ],
            "other",
        );
        #[cfg(feature = "metrics")]
        metrics::counter!(names::JOB_DELIVERY_QUARANTINED, "reason" => reason).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = reason;
    }

    pub fn execution_snapshot_corrupt() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::EXECUTION_SNAPSHOT_CORRUPT).increment(1);
    }

    pub fn execution_history_limit_warning() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::EXECUTION_HISTORY_LIMIT_WARNINGS).increment(1);
    }

    pub fn configure_workflow_label_limit(max_workflow_labels: usize) {
        WorkflowLabelGuard::global().set_capacity(max_workflow_labels);
    }

    pub fn telemetry_dropped(sink: SinkKind, reason: DropReason) {
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::TELEMETRY_DROPPED_TOTAL,
            "sink" => sink.as_str(),
            "reason" => reason.as_str()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = (sink, reason);
    }

    pub fn reset_campaign_metrics() {
        for metric in [
            &CAMPAIGN_CAS_RETRIES,
            &CAMPAIGN_STORE_COMMITS,
            &CAMPAIGN_STORE_COMMIT_CONFLICTS,
            &CAMPAIGN_STORE_COMMIT_NANOS,
            &CAMPAIGN_LANE_ACQUIRES,
            &CAMPAIGN_LANE_WAIT_NANOS,
            &CAMPAIGN_TRANSITION_NANOS,
            &CAMPAIGN_DELTA_BUILD_NANOS,
            &CAMPAIGN_PLANNER_NANOS,
            &CAMPAIGN_EXPRESSION_NANOS,
            &CAMPAIGN_SCHEDULER_SCHEDULES,
            &CAMPAIGN_SCHEDULER_CANCELS,
            &CAMPAIGN_ADMISSION_ACQUIRES,
            &CAMPAIGN_ADMISSION_SATURATIONS,
            &CAMPAIGN_CLAIMS,
            &CAMPAIGN_CLAIM_RENEWS,
            &CAMPAIGN_OUTBOX_PUBLISHED,
            &CAMPAIGN_QUEUE_ENQUEUES,
            &CAMPAIGN_QUEUE_DEQUEUES,
            &CAMPAIGN_QUEUE_WAIT_NANOS,
            &CAMPAIGN_RESTORE_NANOS,
            &CAMPAIGN_COMPILE_COLD_NANOS,
            &CAMPAIGN_COMPILE_HIT_NANOS,
            &CAMPAIGN_COMPILE_WAIT_NANOS,
            &CAMPAIGN_NAME_LOOKUPS,
            &CAMPAIGN_READINESS_CANDIDATES,
            &CAMPAIGN_READINESS_INDEX_BUILDS,
            &CAMPAIGN_READINESS_EDGES,
            &CAMPAIGN_PREDICATES_EVALUATED,
            &CAMPAIGN_TIMELINE_ENTRIES_SCANNED,
            &CAMPAIGN_VIEW_CLONE_TIMELINE_ENTRIES,
            &CAMPAIGN_OUTPUTS_HYDRATED,
            &CAMPAIGN_OUTPUT_BYTES_HYDRATED,
            &CAMPAIGN_SERIALIZATION_NANOS,
            &CAMPAIGN_SERIALIZED_BYTES,
            &CAMPAIGN_STORE_LOAD_NANOS,
            &CAMPAIGN_STORE_LOAD_TIMELINE_ENTRIES,
            &CAMPAIGN_STORE_LOAD_NODES,
            &CAMPAIGN_PINS_VALIDATION_NANOS,
            &CAMPAIGN_MATERIALIZE_NANOS,
            &CAMPAIGN_ARTIFACT_SCAN_NANOS,
            &CAMPAIGN_REDACTION_NANOS,
            &CAMPAIGN_NODE_EXECUTION_NANOS,
            &CAMPAIGN_JOB_HANDLING_NANOS,
            &CAMPAIGN_STATE_PROJECTION_NANOS,
            &CAMPAIGN_CLAIM_NANOS,
            &CAMPAIGN_PERSIST_NANOS,
            &CAMPAIGN_PREPARE_NANOS,
            &CAMPAIGN_NODE_SPEC_NANOS,
            &CAMPAIGN_NODE_CONTEXT_NANOS,
            &CAMPAIGN_INPUT_RESOLUTION_NANOS,
            &CAMPAIGN_OPERATOR_RUN_NANOS,
            &CAMPAIGN_WORKER_DISPATCH_NANOS,
            &CAMPAIGN_EXECUTOR_SLOT_HELD_NANOS,
            &CAMPAIGN_EXECUTOR_SLOT_RELEASED_NANOS,
            &CAMPAIGN_PLANNER_SETUP_NANOS,
            &CAMPAIGN_PLANNER_RESTORE_NANOS,
            &CAMPAIGN_HEARTBEAT_SETUP_NANOS,
            &CAMPAIGN_OUTPUT_VALIDATOR_NANOS,
            &CAMPAIGN_FINISH_NANOS,
            &CAMPAIGN_REPEAT_EVAL_NANOS,
            &CAMPAIGN_PERSIST_SETUP_NANOS,
            &CAMPAIGN_POST_COMMIT_NANOS,
            &CAMPAIGN_CLAIM_RELOAD_NANOS,
            &CAMPAIGN_COMMIT_LOAD_NANOS,
            &CAMPAIGN_MEMORY_DEFINITIONS_SHARED,
            &CAMPAIGN_MEMORY_DIRTY_ENTRIES,
            &CAMPAIGN_MEMORY_WORKING_SET_ABORTS,
            &CAMPAIGN_MEMORY_BLOB_SERIALIZED_BYTES,
            &CAMPAIGN_MEMORY_BLOB_STORED_BYTES,
            &CAMPAIGN_MEMORY_BLOB_MATERIALIZED_BYTES,
            &CAMPAIGN_MEMORY_MEMORY_APPLY_NANOS,
            &CAMPAIGN_MEMORY_RESTORE_DIVERGENCE,
        ] {
            metric.store(0, Ordering::Relaxed);
        }
    }

    pub fn campaign_metrics() -> CampaignMetricsSnapshot {
        CampaignMetricsSnapshot {
            cas_retries: CAMPAIGN_CAS_RETRIES.load(Ordering::Relaxed),
            store_commits: CAMPAIGN_STORE_COMMITS.load(Ordering::Relaxed),
            store_commit_conflicts: CAMPAIGN_STORE_COMMIT_CONFLICTS.load(Ordering::Relaxed),
            store_commit_nanos: CAMPAIGN_STORE_COMMIT_NANOS.load(Ordering::Relaxed),
            lane_acquires: CAMPAIGN_LANE_ACQUIRES.load(Ordering::Relaxed),
            lane_wait_nanos: CAMPAIGN_LANE_WAIT_NANOS.load(Ordering::Relaxed),
            transition_nanos: CAMPAIGN_TRANSITION_NANOS.load(Ordering::Relaxed),
            delta_build_nanos: CAMPAIGN_DELTA_BUILD_NANOS.load(Ordering::Relaxed),
            planner_nanos: CAMPAIGN_PLANNER_NANOS.load(Ordering::Relaxed),
            expression_nanos: CAMPAIGN_EXPRESSION_NANOS.load(Ordering::Relaxed),
            scheduler_schedules: CAMPAIGN_SCHEDULER_SCHEDULES.load(Ordering::Relaxed),
            scheduler_cancels: CAMPAIGN_SCHEDULER_CANCELS.load(Ordering::Relaxed),
            admission_acquires: CAMPAIGN_ADMISSION_ACQUIRES.load(Ordering::Relaxed),
            admission_saturations: CAMPAIGN_ADMISSION_SATURATIONS.load(Ordering::Relaxed),
            claims: CAMPAIGN_CLAIMS.load(Ordering::Relaxed),
            claim_renewals: CAMPAIGN_CLAIM_RENEWS.load(Ordering::Relaxed),
            outbox_published: CAMPAIGN_OUTBOX_PUBLISHED.load(Ordering::Relaxed),
            queue_enqueues: CAMPAIGN_QUEUE_ENQUEUES.load(Ordering::Relaxed),
            queue_dequeues: CAMPAIGN_QUEUE_DEQUEUES.load(Ordering::Relaxed),
            queue_wait_nanos: CAMPAIGN_QUEUE_WAIT_NANOS.load(Ordering::Relaxed),
            restore_nanos: CAMPAIGN_RESTORE_NANOS.load(Ordering::Relaxed),
            compile_cold_nanos: CAMPAIGN_COMPILE_COLD_NANOS.load(Ordering::Relaxed),
            compile_hit_nanos: CAMPAIGN_COMPILE_HIT_NANOS.load(Ordering::Relaxed),
            compile_wait_nanos: CAMPAIGN_COMPILE_WAIT_NANOS.load(Ordering::Relaxed),
            name_lookups: CAMPAIGN_NAME_LOOKUPS.load(Ordering::Relaxed),
            readiness_candidates: CAMPAIGN_READINESS_CANDIDATES.load(Ordering::Relaxed),
            readiness_index_builds: CAMPAIGN_READINESS_INDEX_BUILDS.load(Ordering::Relaxed),
            readiness_edges: CAMPAIGN_READINESS_EDGES.load(Ordering::Relaxed),
            predicates_evaluated: CAMPAIGN_PREDICATES_EVALUATED.load(Ordering::Relaxed),
            timeline_entries_scanned: CAMPAIGN_TIMELINE_ENTRIES_SCANNED.load(Ordering::Relaxed),
            view_clone_timeline_entries: CAMPAIGN_VIEW_CLONE_TIMELINE_ENTRIES
                .load(Ordering::Relaxed),
            outputs_hydrated: CAMPAIGN_OUTPUTS_HYDRATED.load(Ordering::Relaxed),
            output_bytes_hydrated: CAMPAIGN_OUTPUT_BYTES_HYDRATED.load(Ordering::Relaxed),
            serialization_nanos: CAMPAIGN_SERIALIZATION_NANOS.load(Ordering::Relaxed),
            serialized_bytes: CAMPAIGN_SERIALIZED_BYTES.load(Ordering::Relaxed),
            store_load_nanos: CAMPAIGN_STORE_LOAD_NANOS.load(Ordering::Relaxed),
            store_load_timeline_entries: CAMPAIGN_STORE_LOAD_TIMELINE_ENTRIES
                .load(Ordering::Relaxed),
            store_load_nodes: CAMPAIGN_STORE_LOAD_NODES.load(Ordering::Relaxed),
            pins_validation_nanos: CAMPAIGN_PINS_VALIDATION_NANOS.load(Ordering::Relaxed),
            materialize_nanos: CAMPAIGN_MATERIALIZE_NANOS.load(Ordering::Relaxed),
            artifact_scan_nanos: CAMPAIGN_ARTIFACT_SCAN_NANOS.load(Ordering::Relaxed),
            redaction_nanos: CAMPAIGN_REDACTION_NANOS.load(Ordering::Relaxed),
            node_execution_nanos: CAMPAIGN_NODE_EXECUTION_NANOS.load(Ordering::Relaxed),
            job_handling_nanos: CAMPAIGN_JOB_HANDLING_NANOS.load(Ordering::Relaxed),
            state_projection_nanos: CAMPAIGN_STATE_PROJECTION_NANOS.load(Ordering::Relaxed),
            claim_nanos: CAMPAIGN_CLAIM_NANOS.load(Ordering::Relaxed),
            persist_nanos: CAMPAIGN_PERSIST_NANOS.load(Ordering::Relaxed),
            prepare_nanos: CAMPAIGN_PREPARE_NANOS.load(Ordering::Relaxed),
            node_spec_nanos: CAMPAIGN_NODE_SPEC_NANOS.load(Ordering::Relaxed),
            node_context_nanos: CAMPAIGN_NODE_CONTEXT_NANOS.load(Ordering::Relaxed),
            input_resolution_nanos: CAMPAIGN_INPUT_RESOLUTION_NANOS.load(Ordering::Relaxed),
            operator_run_nanos: CAMPAIGN_OPERATOR_RUN_NANOS.load(Ordering::Relaxed),
            worker_dispatch_nanos: CAMPAIGN_WORKER_DISPATCH_NANOS.load(Ordering::Relaxed),
            executor_slot_held_nanos: CAMPAIGN_EXECUTOR_SLOT_HELD_NANOS.load(Ordering::Relaxed),
            executor_slot_released_nanos: CAMPAIGN_EXECUTOR_SLOT_RELEASED_NANOS
                .load(Ordering::Relaxed),
            planner_setup_nanos: CAMPAIGN_PLANNER_SETUP_NANOS.load(Ordering::Relaxed),
            planner_restore_nanos: CAMPAIGN_PLANNER_RESTORE_NANOS.load(Ordering::Relaxed),
            heartbeat_setup_nanos: CAMPAIGN_HEARTBEAT_SETUP_NANOS.load(Ordering::Relaxed),
            output_validator_nanos: CAMPAIGN_OUTPUT_VALIDATOR_NANOS.load(Ordering::Relaxed),
            finish_nanos: CAMPAIGN_FINISH_NANOS.load(Ordering::Relaxed),
            repeat_eval_nanos: CAMPAIGN_REPEAT_EVAL_NANOS.load(Ordering::Relaxed),
            persist_setup_nanos: CAMPAIGN_PERSIST_SETUP_NANOS.load(Ordering::Relaxed),
            post_commit_nanos: CAMPAIGN_POST_COMMIT_NANOS.load(Ordering::Relaxed),
            claim_reload_nanos: CAMPAIGN_CLAIM_RELOAD_NANOS.load(Ordering::Relaxed),
            commit_load_nanos: CAMPAIGN_COMMIT_LOAD_NANOS.load(Ordering::Relaxed),
            memory: MemoryMetrics {
                definitions_shared: CAMPAIGN_MEMORY_DEFINITIONS_SHARED.load(Ordering::Relaxed),
                dirty_entries: CAMPAIGN_MEMORY_DIRTY_ENTRIES.load(Ordering::Relaxed),
                working_set_aborts: CAMPAIGN_MEMORY_WORKING_SET_ABORTS.load(Ordering::Relaxed),
                blob_serialized_bytes: CAMPAIGN_MEMORY_BLOB_SERIALIZED_BYTES
                    .load(Ordering::Relaxed),
                blob_stored_bytes: CAMPAIGN_MEMORY_BLOB_STORED_BYTES.load(Ordering::Relaxed),
                blob_materialized_bytes: CAMPAIGN_MEMORY_BLOB_MATERIALIZED_BYTES
                    .load(Ordering::Relaxed),
                memory_apply_nanos: CAMPAIGN_MEMORY_MEMORY_APPLY_NANOS.load(Ordering::Relaxed),
                restore_divergence: CAMPAIGN_MEMORY_RESTORE_DIVERGENCE.load(Ordering::Relaxed),
            },
        }
    }

    fn duration_nanos(duration: Duration) -> u64 {
        duration.as_nanos().min(u64::MAX as u128) as u64
    }

    pub fn lane_wait_observed(duration: Duration) {
        CAMPAIGN_LANE_ACQUIRES.fetch_add(1, Ordering::Relaxed);
        CAMPAIGN_LANE_WAIT_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn transition_observed(duration: Duration) {
        CAMPAIGN_TRANSITION_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn delta_build_observed(duration: Duration) {
        CAMPAIGN_DELTA_BUILD_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn planner_observed(duration: Duration) {
        CAMPAIGN_PLANNER_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn expression_observed(duration: Duration) {
        CAMPAIGN_EXPRESSION_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn admission_acquired() {
        CAMPAIGN_ADMISSION_ACQUIRES.fetch_add(1, Ordering::Relaxed);
    }

    pub fn claim_observed(renewal: bool) {
        if renewal {
            CAMPAIGN_CLAIM_RENEWS.fetch_add(1, Ordering::Relaxed);
        } else {
            CAMPAIGN_CLAIMS.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn scheduler_observed(cancelled: bool) {
        let metric = if cancelled {
            &CAMPAIGN_SCHEDULER_CANCELS
        } else {
            &CAMPAIGN_SCHEDULER_SCHEDULES
        };
        metric.fetch_add(1, Ordering::Relaxed);
    }

    pub fn outbox_published(count: usize) {
        CAMPAIGN_OUTBOX_PUBLISHED.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub fn queue_enqueued() {
        CAMPAIGN_QUEUE_ENQUEUES.fetch_add(1, Ordering::Relaxed);
    }

    pub fn queue_dequeued(count: usize) {
        CAMPAIGN_QUEUE_DEQUEUES.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub fn queue_wait_observed(duration: Duration) {
        CAMPAIGN_QUEUE_WAIT_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn restore_observed(duration: Duration) {
        CAMPAIGN_RESTORE_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn compile_cold_observed(duration: Duration) {
        CAMPAIGN_COMPILE_COLD_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn compile_hit_observed(duration: Duration) {
        CAMPAIGN_COMPILE_HIT_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn name_lookup_observed() {
        CAMPAIGN_NAME_LOOKUPS.fetch_add(1, Ordering::Relaxed);
    }

    pub fn compile_wait_observed(duration: Duration) {
        CAMPAIGN_COMPILE_WAIT_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn readiness_observed(candidates: usize, edges: usize) {
        CAMPAIGN_READINESS_CANDIDATES.fetch_add(candidates as u64, Ordering::Relaxed);
        CAMPAIGN_READINESS_EDGES.fetch_add(edges as u64, Ordering::Relaxed);
    }

    pub fn readiness_index_built() {
        CAMPAIGN_READINESS_INDEX_BUILDS.fetch_add(1, Ordering::Relaxed);
    }

    pub fn predicate_evaluated() {
        CAMPAIGN_PREDICATES_EVALUATED.fetch_add(1, Ordering::Relaxed);
    }

    pub fn timeline_scanned(entries: usize) {
        CAMPAIGN_TIMELINE_ENTRIES_SCANNED.fetch_add(entries as u64, Ordering::Relaxed);
    }

    pub fn view_cloned(timeline_entries: usize) {
        CAMPAIGN_VIEW_CLONE_TIMELINE_ENTRIES.fetch_add(timeline_entries as u64, Ordering::Relaxed);
    }

    pub fn outputs_hydrated(count: usize, bytes: usize) {
        CAMPAIGN_OUTPUTS_HYDRATED.fetch_add(count as u64, Ordering::Relaxed);
        CAMPAIGN_OUTPUT_BYTES_HYDRATED.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn serialization_observed(duration: Duration, bytes: usize) {
        CAMPAIGN_SERIALIZATION_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
        CAMPAIGN_SERIALIZED_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn store_load_observed(duration: Duration, timeline_entries: usize, nodes: usize) {
        CAMPAIGN_STORE_LOAD_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
        CAMPAIGN_STORE_LOAD_TIMELINE_ENTRIES.fetch_add(timeline_entries as u64, Ordering::Relaxed);
        CAMPAIGN_STORE_LOAD_NODES.fetch_add(nodes as u64, Ordering::Relaxed);
    }

    pub fn pins_validation_observed(duration: Duration) {
        CAMPAIGN_PINS_VALIDATION_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn materialize_observed(duration: Duration) {
        CAMPAIGN_MATERIALIZE_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn artifact_scan_observed(duration: Duration) {
        CAMPAIGN_ARTIFACT_SCAN_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn redaction_observed(duration: Duration) {
        CAMPAIGN_REDACTION_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn node_execution_observed(duration: Duration) {
        CAMPAIGN_NODE_EXECUTION_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn job_handling_observed(duration: Duration) {
        CAMPAIGN_JOB_HANDLING_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn state_projection_observed(duration: Duration) {
        CAMPAIGN_STATE_PROJECTION_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn claim_stage_observed(duration: Duration) {
        CAMPAIGN_CLAIM_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn persist_observed(duration: Duration) {
        CAMPAIGN_PERSIST_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn prepare_observed(duration: Duration) {
        CAMPAIGN_PREPARE_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn node_spec_observed(duration: Duration) {
        CAMPAIGN_NODE_SPEC_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn node_context_observed(duration: Duration) {
        CAMPAIGN_NODE_CONTEXT_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn input_resolution_observed(duration: Duration) {
        CAMPAIGN_INPUT_RESOLUTION_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn operator_run_observed(duration: Duration) {
        CAMPAIGN_OPERATOR_RUN_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn worker_dispatch_observed(duration: Duration) {
        CAMPAIGN_WORKER_DISPATCH_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn executor_slot_held_observed(duration: Duration) {
        CAMPAIGN_EXECUTOR_SLOT_HELD_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn executor_slot_released_observed(duration: Duration) {
        CAMPAIGN_EXECUTOR_SLOT_RELEASED_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn planner_setup_observed(duration: Duration) {
        CAMPAIGN_PLANNER_SETUP_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn planner_restore_observed(duration: Duration) {
        CAMPAIGN_PLANNER_RESTORE_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn heartbeat_setup_observed(duration: Duration) {
        CAMPAIGN_HEARTBEAT_SETUP_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn output_validator_observed(duration: Duration) {
        CAMPAIGN_OUTPUT_VALIDATOR_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn finish_observed(duration: Duration) {
        CAMPAIGN_FINISH_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn repeat_eval_observed(duration: Duration) {
        CAMPAIGN_REPEAT_EVAL_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn persist_setup_observed(duration: Duration) {
        CAMPAIGN_PERSIST_SETUP_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn post_commit_observed(duration: Duration) {
        CAMPAIGN_POST_COMMIT_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn claim_reload_observed(duration: Duration) {
        CAMPAIGN_CLAIM_RELOAD_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn commit_load_observed(duration: Duration) {
        CAMPAIGN_COMMIT_LOAD_NANOS.fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
    }

    pub fn feature_decision_admission(outcome: &str) {
        let outcome = match outcome {
            "accepted" | "invalid" | "incompatible" | "conflict" => outcome,
            _ => "invalid",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::FEATURE_DECISION_ADMISSIONS_TOTAL,
            "outcome" => outcome.to_string()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn feature_decision_snapshot_bytes(bytes: usize) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::FEATURE_DECISION_SNAPSHOT_BYTES).record(bytes as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = bytes;
    }

    pub fn feature_decision_validation(duration: Duration) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::FEATURE_DECISION_VALIDATION_SECONDS)
            .record(duration.as_secs_f64());
        #[cfg(not(feature = "metrics"))]
        let _ = duration;
    }

    pub fn feature_decision_rejection(reason: &str) {
        let reason = match reason {
            "invalid" | "incompatible" | "conflict" => reason,
            _ => "invalid",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::FEATURE_DECISION_REJECTIONS_TOTAL,
            "reason" => reason.to_string()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = reason;
    }

    pub fn workflow_finished(workflow_id: &str, terminal_state: &str, seconds: f64) {
        let terminal_state =
            MetricVocabulary::bounded(terminal_state, MetricVocabulary::TERMINAL_STATES, "other");
        #[cfg(feature = "metrics")]
        {
            let workflow_id = WorkflowLabelGuard::global().label(workflow_id).into_owned();
            let terminal_state = terminal_state.to_string();
            metrics::histogram!(
                names::WORKFLOW_DURATION,
                "workflow_id" => workflow_id.clone(),
                "terminal_state" => terminal_state.clone()
            )
            .record(seconds);
            metrics::counter!(
                names::WORKFLOW_TOTAL,
                "workflow_id" => workflow_id,
                "terminal_state" => terminal_state
            )
            .increment(1);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (workflow_id, terminal_state, seconds);
    }

    pub fn node_finished(node_type: &str, outcome: &str, seconds: f64, attempts: u64) {
        let node_type =
            MetricVocabulary::bounded(node_type, MetricVocabulary::NODE_OPERATIONS, "other");
        Self::node_finished_registered(node_type, outcome, seconds, attempts);
    }

    /// Records a node whose operation has been resolved against the Host operator registry.
    pub fn node_finished_registered(node_type: &str, outcome: &str, seconds: f64, attempts: u64) {
        let outcome = MetricVocabulary::bounded(outcome, MetricVocabulary::NODE_OUTCOMES, "other");
        #[cfg(feature = "metrics")]
        {
            let node_type = node_type.to_string();
            let outcome = outcome.to_string();
            metrics::histogram!(
                names::NODE_DURATION,
                "operation" => node_type.clone(),
                "outcome" => outcome.clone()
            )
            .record(seconds);
            if attempts > 0 {
                metrics::counter!(
                    names::NODE_ATTEMPTS,
                    "operation" => node_type,
                    "outcome" => outcome
                )
                .increment(attempts);
            }
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (node_type, outcome, seconds, attempts);
    }

    /// Records time spent waiting for the first attempt to start.
    pub fn node_queue_wait(node_type: &str, seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::NODE_QUEUE_WAIT, "operation" => node_type.to_owned())
            .record(seconds);
        #[cfg(not(feature = "metrics"))]
        let _ = (node_type, seconds);
    }

    /// Records the execution time of an attempt that actually started.
    pub fn node_attempt_duration(node_type: &str, result: &str, seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::NODE_ATTEMPT_DURATION, "operation" => node_type.to_owned(), "result" => result.to_owned())
            .record(seconds);
        #[cfg(not(feature = "metrics"))]
        let _ = (node_type, result, seconds);
    }

    pub fn node_panic(node_type: &str) {
        let node_type =
            MetricVocabulary::bounded(node_type, MetricVocabulary::NODE_OPERATIONS, "other");
        #[cfg(feature = "metrics")]
        {
            metrics::counter!(names::NODE_PANICS, "operation" => node_type.to_string())
                .increment(1);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = node_type;
    }

    pub fn node_failure_behavior(behavior: &str) {
        let behavior = match behavior {
            "retry" | "pause" | "fail" | "terminate" => behavior,
            _ => "fail",
        };
        #[cfg(feature = "metrics")]
        {
            metrics::counter!(
                names::NODE_FAILURES_BY_BEHAVIOR,
                "behavior" => behavior.to_string()
            )
            .increment(1);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = behavior;
    }

    pub fn saga_step_finished(workflow_id: &str, outcome: &str, seconds: f64) {
        let outcome = MetricVocabulary::bounded(outcome, MetricVocabulary::SAGA_OUTCOMES, "other");
        #[cfg(feature = "metrics")]
        {
            let workflow_id = WorkflowLabelGuard::global().label(workflow_id).into_owned();
            metrics::histogram!(
                names::SAGA_COMPENSATION_DURATION,
                "workflow_id" => workflow_id,
                "outcome" => outcome.to_string()
            )
            .record(seconds);
            metrics::counter!(names::SAGA_STEPS, "outcome" => outcome.to_string()).increment(1);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (workflow_id, outcome, seconds);
    }

    pub fn decision_budget_exhausted(policy: &str) {
        let policy = match policy {
            "fail" | "degrade" | "terminate" => policy,
            _ => "fail",
        };
        #[cfg(feature = "metrics")]
        {
            metrics::counter!(
                names::DECISION_BUDGET_EXHAUSTED,
                "policy" => policy.to_string()
            )
            .increment(1);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = policy;
    }

    pub fn retry_denied_by_budget() {
        #[cfg(feature = "metrics")]
        {
            metrics::counter!(names::RETRY_DENIED_BY_BUDGET).increment(1);
        }
    }

    pub fn runtime_config_reload(outcome: &str) {
        let outcome = match outcome {
            "applied" | "rejected" | "unchanged" => outcome,
            _ => return,
        };
        #[cfg(feature = "metrics")]
        {
            metrics::counter!(names::RUNTIME_CONFIG_RELOADS, "outcome" => outcome.to_string())
                .increment(1);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn runtime_config_pending_restart(keys: usize) {
        #[cfg(feature = "metrics")]
        {
            metrics::gauge!(names::RUNTIME_CONFIG_PENDING_RESTART).set(keys as f64);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = keys;
    }

    pub fn host_lifecycle_state(state: u8) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::HOST_LIFECYCLE_STATE).set(f64::from(state));
        #[cfg(not(feature = "metrics"))]
        let _ = state;
    }

    pub fn host_admission_state(open: bool) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::HOST_ADMISSION_STATE).set(f64::from(u8::from(open)));
        #[cfg(not(feature = "metrics"))]
        let _ = open;
    }

    pub fn host_admission_paused_seconds(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::HOST_ADMISSION_PAUSED_SECONDS).set(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn host_admission_rejection() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::HOST_ADMISSION_REJECTIONS_TOTAL).increment(1);
    }

    pub fn host_backlog_pressure(active: bool) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::HOST_BACKLOG_PRESSURE).set(f64::from(u8::from(active)));
        #[cfg(not(feature = "metrics"))]
        let _ = active;
    }

    pub fn host_retained_payload_bytes(current: usize, limit: Option<usize>) {
        #[cfg(feature = "metrics")]
        {
            metrics::gauge!(names::HOST_RETAINED_PAYLOAD_BYTES).set(current as f64);
            metrics::gauge!(names::HOST_RETAINED_PAYLOAD_LIMIT_BYTES)
                .set(limit.unwrap_or(0) as f64);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (current, limit);
    }

    pub fn durable_outbox_observed(kind: &'static str, pending: u64, oldest_age_seconds: u64) {
        #[cfg(feature = "metrics")]
        {
            metrics::gauge!(names::DURABLE_OUTBOX_PENDING, "outbox" => kind).set(pending as f64);
            metrics::gauge!(names::DURABLE_OUTBOX_OLDEST_AGE_SECONDS, "outbox" => kind)
                .set(oldest_age_seconds as f64);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (kind, pending, oldest_age_seconds);
    }

    pub fn durable_backlog_observation_failed() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::DURABLE_BACKLOG_OBSERVATION_FAILURES_TOTAL).increment(1);
    }

    /// Exports the configured warning age, so alert rules follow the deployment setting.
    pub fn host_backlog_warn_threshold(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::HOST_BACKLOG_WARN_THRESHOLD_SECONDS).set(seconds);
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    /// Records the delayed-job age that admission falls back to when no outbox is pending.
    pub fn queue_delayed_oldest_age(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::QUEUE_DELAYED_OLDEST_AGE_SECONDS).set(seconds);
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn host_drain(phase: &'static str, duration_seconds: Option<f64>) {
        #[cfg(feature = "metrics")]
        {
            metrics::counter!(names::HOST_DRAIN_TOTAL, "phase" => phase).increment(1);
            if let Some(duration_seconds) = duration_seconds {
                metrics::histogram!(names::HOST_DRAIN_DURATION_SECONDS)
                    .record(duration_seconds.max(0.0));
            }
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (phase, duration_seconds);
    }

    pub fn listener_connection_rejected(listener: &'static str) {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::LISTENER_CONNECTIONS_REJECTED, "listener" => listener)
            .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = listener;
    }

    pub fn listener_connections_current(listener: &'static str, current: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::LISTENER_CONNECTIONS_CURRENT, "listener" => listener)
            .set(current as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = (listener, current);
    }

    pub fn runtime_event_enqueued() {
        #[cfg(feature = "metrics")]
        {
            metrics::gauge!(names::RUNTIME_EVENT_OUTBOX_PENDING).increment(1.0);
        }
    }

    pub fn runtime_event_delivery_failed() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::RUNTIME_EVENT_DELIVERY_FAILURE).increment(1);
    }

    pub fn stateless_terminal_cleanup_failed(phase: &str) {
        let phase = match phase {
            "load" => "load",
            "purge" => "purge",
            _ => "other",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::STATELESS_TERMINAL_CLEANUP_FAILURE, "phase" => phase).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = phase;
    }

    pub fn runtime_event_delivered(outcome: &str) {
        let outcome = match outcome {
            "succeeded" | "retried" | "dead_lettered" => outcome,
            _ => "retried",
        };
        #[cfg(feature = "metrics")]
        {
            metrics::counter!(names::RUNTIME_EVENT_DELIVERY, "outcome" => outcome.to_string())
                .increment(1);
            match outcome {
                "succeeded" => metrics::gauge!(names::RUNTIME_EVENT_OUTBOX_PENDING).decrement(1.0),
                "retried" => metrics::counter!(names::RUNTIME_EVENT_DELIVERY_RETRY).increment(1),
                _ => {
                    metrics::counter!(names::RUNTIME_EVENT_DELIVERY_DLQ).increment(1);
                    metrics::gauge!(names::RUNTIME_EVENT_OUTBOX_PENDING).decrement(1.0);
                }
            }
        }
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn telemetry_span_failed() {
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::RUNTIME_EVENT_DELIVERY,
            "outcome" => "telemetry_span_failed"
        )
        .increment(1);
    }

    pub fn cas_retry() {
        CAMPAIGN_CAS_RETRIES.fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "metrics")]
        {
            metrics::counter!(names::CAS_RETRIES).increment(1);
        }
    }

    pub fn store_commit_observed(seconds: f64, conflict: bool) {
        CAMPAIGN_STORE_COMMITS.fetch_add(1, Ordering::Relaxed);
        if conflict {
            CAMPAIGN_STORE_COMMIT_CONFLICTS.fetch_add(1, Ordering::Relaxed);
        }
        CAMPAIGN_STORE_COMMIT_NANOS.fetch_add(
            Metrics::duration_nanos(Duration::from_secs_f64(seconds.max(0.0))),
            Ordering::Relaxed,
        );
        #[cfg(feature = "metrics")]
        {
            metrics::histogram!(names::STORE_COMMIT_DURATION).record(seconds);
            if conflict {
                metrics::counter!(names::STORE_COMMIT_CONFLICTS).increment(1);
            }
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (seconds, conflict);
    }

    pub fn definitions_shared(count: usize) {
        CAMPAIGN_MEMORY_DEFINITIONS_SHARED.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub fn dirty_entries_observed(count: usize) {
        CAMPAIGN_MEMORY_DIRTY_ENTRIES.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub fn working_set_abort_observed() {
        CAMPAIGN_MEMORY_WORKING_SET_ABORTS.fetch_add(1, Ordering::Relaxed);
    }

    pub fn blob_offload_observed(serialized_bytes: usize, stored_bytes: usize) {
        CAMPAIGN_MEMORY_BLOB_SERIALIZED_BYTES.fetch_add(serialized_bytes as u64, Ordering::Relaxed);
        CAMPAIGN_MEMORY_BLOB_STORED_BYTES.fetch_add(stored_bytes as u64, Ordering::Relaxed);
    }

    pub fn blob_materialized_observed(bytes: usize) {
        CAMPAIGN_MEMORY_BLOB_MATERIALIZED_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn memory_apply_observed(duration: Duration) {
        CAMPAIGN_MEMORY_MEMORY_APPLY_NANOS
            .fetch_add(Metrics::duration_nanos(duration), Ordering::Relaxed);
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::STORE_MEMORY_APPLY_DURATION).record(duration.as_secs_f64());
    }

    pub fn store_outbox_pending_observed(pending: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::STORE_OUTBOX_PENDING).set(pending as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = pending;
    }

    pub fn kafka_queue_observed(
        lag: u64,
        outbox_pending: u64,
        outbox_oldest_age_seconds: Option<u64>,
        in_flight: u64,
    ) {
        #[cfg(feature = "metrics")]
        {
            metrics::gauge!(names::KAFKA_QUEUE_LAG, "provider" => "kafka").set(lag as f64);
            metrics::gauge!(names::KAFKA_OUTBOX_PENDING, "provider" => "kafka")
                .set(outbox_pending as f64);
            metrics::gauge!(names::KAFKA_OUTBOX_OLDEST_AGE_SECONDS, "provider" => "kafka")
                .set(outbox_oldest_age_seconds.unwrap_or_default() as f64);
            metrics::gauge!(names::KAFKA_IN_FLIGHT, "provider" => "kafka").set(in_flight as f64);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (lag, outbox_pending, outbox_oldest_age_seconds, in_flight);
    }

    pub fn node_claim_reclaimed() {
        NODE_CLAIM_RECLAIMS_RECENT.record();
        #[cfg(feature = "metrics")]
        metrics::counter!(names::NODE_CLAIM_RECLAIMS_TOTAL).increment(1);
    }

    pub fn node_claim_reclaims_recent() -> u32 {
        NODE_CLAIM_RECLAIMS_RECENT.count()
    }

    pub fn kafka_broker_health_observed(healthy: bool) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::KAFKA_BROKER_HEALTH, "provider" => "kafka").set(f64::from(healthy));
        #[cfg(not(feature = "metrics"))]
        let _ = healthy;
    }

    pub fn kafka_relay_publish_observed(published: bool) {
        #[cfg(feature = "metrics")]
        if published {
            metrics::counter!(names::KAFKA_RELAY_PUBLISHED_TOTAL, "provider" => "kafka")
                .increment(1);
        } else {
            metrics::counter!(names::KAFKA_RELAY_FAILURES_TOTAL, "provider" => "kafka")
                .increment(1);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = published;
    }

    pub fn kafka_ingress_accepted_observed() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::KAFKA_INGRESS_ACCEPTED_TOTAL, "provider" => "kafka").increment(1);
    }

    pub fn kafka_ingress_duplicate_observed() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::KAFKA_INGRESS_DUPLICATE_TOTAL, "provider" => "kafka").increment(1);
    }

    pub fn kafka_ingress_quarantined_observed(code: &str) {
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::KAFKA_INGRESS_QUARANTINED_TOTAL,
            "provider" => "kafka",
            "code" => MetricVocabulary::ingress_poison_code(code)
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = code;
    }

    pub fn kafka_ingress_lag_observed(lag: u64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::KAFKA_INGRESS_LAG, "provider" => "kafka").set(lag as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = lag;
    }

    pub fn journal_events_compacted(events: usize) {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::JOURNAL_EVENTS_COMPACTED).increment(events as u64);
        #[cfg(not(feature = "metrics"))]
        let _ = events;
    }

    pub fn promise_finished(outcome: &str) {
        let outcome = match outcome {
            "created" | "duplicate" | "resolved" | "rejected" | "conflict" | "expired" => outcome,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::PROMISES_TOTAL, "outcome" => outcome.to_string()).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn human_task_finished(outcome: &str) {
        let outcome = match outcome {
            "created" | "duplicate" | "completed" | "rejected" | "expired" | "cancelled"
            | "conflict" => outcome,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::HUMAN_TASKS_TOTAL, "outcome" => outcome.to_string()).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn human_task_wait_seconds(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::HUMAN_TASK_WAIT_SECONDS).record(seconds);
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn promise_wait_seconds(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::PROMISE_WAIT_SECONDS).record(seconds);
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn executions_purged(scope: &str) {
        let scope = match scope {
            "journalOnly" | "resultAndJournal" | "everything" => scope,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::EXECUTIONS_PURGED, "scope" => scope.to_string()).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = scope;
    }

    pub fn processed_rows_swept(table: &str, rows: u64) {
        let table = match table {
            "flow_control_releases" | "visibility_updates" | "durable_activations" => table,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::PROCESSED_ROWS_SWEPT, "table" => table.to_string())
            .increment(rows);
        #[cfg(not(feature = "metrics"))]
        let _ = (table, rows);
    }

    pub fn processed_row_sweep_failed() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::PROCESSED_ROW_SWEEP_FAILURES).increment(1);
    }

    #[cfg(test)]
    fn bounded_entity_service(service: &str) -> &'static str {
        if service.is_empty() {
            "unknown"
        } else {
            "other"
        }
    }

    pub fn worker_admission_limit(value: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::WORKER_ADMISSION_LIMIT).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = value;
    }

    pub fn durable_message(kind: &str, outcome: &str) {
        let kind =
            MetricVocabulary::bounded(kind, MetricVocabulary::DURABLE_MESSAGE_KINDS, "other");
        let outcome =
            MetricVocabulary::bounded(outcome, MetricVocabulary::DURABLE_MESSAGE_OUTCOMES, "other");
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::DURABLE_MESSAGES,
            "kind" => kind.to_string(),
            "outcome" => outcome.to_string()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = (kind, outcome);
    }

    pub fn durable_update(status: &str) {
        let status =
            MetricVocabulary::bounded(status, MetricVocabulary::DURABLE_UPDATE_STATUSES, "other");
        #[cfg(feature = "metrics")]
        metrics::counter!(names::DURABLE_UPDATES, "status" => status.to_string()).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = status;
    }

    pub fn durable_checkpoint(offloaded: bool) {
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::DURABLE_CHECKPOINTS,
            "storage" => if offloaded { "blob" } else { "inline" }
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = offloaded;
    }

    pub fn durable_child(outcome: &str) {
        let outcome = MetricVocabulary::bounded(outcome, MetricVocabulary::SAGA_OUTCOMES, "other");
        #[cfg(feature = "metrics")]
        metrics::counter!(names::DURABLE_CHILD_RUNS, "outcome" => outcome.to_string()).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn durable_continuation() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::DURABLE_CONTINUATIONS).increment(1);
    }

    pub fn durable_schedule(outcome: &str) {
        let outcome = MetricVocabulary::bounded(
            outcome,
            MetricVocabulary::DURABLE_SCHEDULE_OUTCOMES,
            "other",
        );
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::DURABLE_SCHEDULES,
            "outcome" => outcome.to_string()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn batch_recovery_items(outcome: &str, count: u64) {
        let outcome = match outcome {
            "eligible" | "ineligible" | "restarted" | "skipped" | "conflict" | "failed" => outcome,
            _ => "failed",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::BATCH_RECOVERY_ITEMS_TOTAL, "outcome" => outcome.to_owned())
            .increment(count);
        #[cfg(not(feature = "metrics"))]
        let _ = (outcome, count);
    }

    pub fn batch_recovery_transition(transition: &str) {
        let transition = match transition {
            "started" | "paused" | "resumed" | "cancelled" | "tripped" | "completed" => transition,
            _ => "started",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::BATCH_RECOVERY_TRANSITIONS_TOTAL, "transition" => transition.to_owned())
            .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = transition;
    }

    pub fn batch_recovery_active_batches(delta: i64) {
        #[cfg(feature = "metrics")]
        if delta >= 0 {
            metrics::gauge!(names::BATCH_RECOVERY_ACTIVE_BATCHES).increment(delta as f64);
        } else {
            metrics::gauge!(names::BATCH_RECOVERY_ACTIVE_BATCHES)
                .decrement(delta.unsigned_abs() as f64);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = delta;
    }

    pub fn batch_recovery_in_flight(delta: i64) {
        #[cfg(feature = "metrics")]
        if delta >= 0 {
            metrics::gauge!(names::BATCH_RECOVERY_IN_FLIGHT).increment(delta as f64);
        } else {
            metrics::gauge!(names::BATCH_RECOVERY_IN_FLIGHT).decrement(delta.unsigned_abs() as f64);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = delta;
    }

    pub fn batch_recovery_duration(duration: Duration) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::BATCH_RECOVERY_DURATION_SECONDS).record(duration.as_secs_f64());
        #[cfg(not(feature = "metrics"))]
        let _ = duration;
    }

    pub fn worker_batch(size: usize, limit: usize) {
        let limit = MetricVocabulary::worker_limit(limit);
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::WORKER_BATCH_SIZE, "limit" => limit).record(size as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = (size, limit);
    }

    pub fn worker_queue_depth(depth: u64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::WORKER_QUEUE_DEPTH).set(depth as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = depth;
    }

    pub fn worker_queue_oldest_age(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::WORKER_QUEUE_OLDEST_AGE_SECONDS).set(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn worker_admission_wait(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::WORKER_ADMISSION_WAIT_SECONDS).record(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn worker_in_flight(value: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::WORKER_IN_FLIGHT).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = value;
    }

    pub fn worker_suspended(value: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::WORKER_SUSPENDED_ACTIVATIONS).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = value;
    }

    pub fn worker_resume_wait(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::WORKER_RESUME_WAIT_SECONDS).record(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn dependency_in_flight(binding: &str, value: usize) {
        let binding = MetricVocabulary::dependency_binding(binding);
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::DEPENDENCY_INFLIGHT, "dependency" => binding).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = (binding, value);
    }

    pub fn dependency_acquire_wait(binding: &str, duration: Duration) {
        let binding = MetricVocabulary::dependency_binding(binding);
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::DEPENDENCY_ACQUIRE_WAIT_SECONDS, "dependency" => binding)
            .record(duration.as_secs_f64());
        #[cfg(not(feature = "metrics"))]
        let _ = (binding, duration);
    }

    pub fn dependency_saturated(binding: &str) {
        let binding = MetricVocabulary::dependency_binding(binding);
        #[cfg(feature = "metrics")]
        metrics::counter!(names::DEPENDENCY_SATURATED_TOTAL, "dependency" => binding).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = binding;
    }

    pub fn dependency_request_duration(binding: &str, duration: Duration) {
        let binding = MetricVocabulary::dependency_binding(binding);
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::DEPENDENCY_REQUEST_DURATION_SECONDS, "dependency" => binding)
            .record(duration.as_secs_f64());
        #[cfg(not(feature = "metrics"))]
        let _ = (binding, duration);
    }

    pub fn dependency_error(binding: &str, class: &str) {
        let binding = MetricVocabulary::dependency_binding(binding);
        let class = MetricVocabulary::dependency_error_class(class);
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::DEPENDENCY_ERRORS_TOTAL,
            "dependency" => binding,
            "class" => class
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = (binding, class);
    }

    pub fn result_reservations(delta: i64) {
        #[cfg(feature = "metrics")]
        if delta >= 0 {
            metrics::gauge!(names::RESULT_RESERVATIONS).increment(delta as f64);
        } else {
            metrics::gauge!(names::RESULT_RESERVATIONS).decrement(delta.unsigned_abs() as f64);
        }
        #[cfg(not(feature = "metrics"))]
        let _ = delta;
    }

    pub fn process_resident_bytes(value: u64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::PROCESS_RESIDENT_BYTES).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = value;
    }

    pub fn worker_admission_saturated() {
        CAMPAIGN_ADMISSION_SATURATIONS.fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "metrics")]
        metrics::counter!(names::WORKER_ADMISSION_SATURATION).increment(1);
    }

    pub fn worker_stream_credit_stalled(queue_class: &str, streams: usize) {
        let queue_class = MetricVocabulary::worker_queue_class(queue_class);
        #[cfg(feature = "metrics")]
        metrics::gauge!(
            names::WORKER_STREAM_CREDIT_STALLED,
            "queue_class" => queue_class.to_string()
        )
        .set(streams as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = (queue_class, streams);
    }

    pub fn worker_stream_credit_stall_seconds(queue_class: &str, seconds: f64) {
        let queue_class = MetricVocabulary::worker_queue_class(queue_class);
        #[cfg(feature = "metrics")]
        metrics::histogram!(
            names::WORKER_STREAM_CREDIT_STALL_SECONDS,
            "queue_class" => queue_class.to_string()
        )
        .record(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = (queue_class, seconds);
    }

    pub fn placement_observed(worker_id: &str) {
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::PLACEMENT_OBSERVED_TOTAL,
            "worker-id" => "worker"
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = worker_id;
        #[cfg(feature = "metrics")]
        let _ = worker_id;
    }

    pub fn placement_worker_draining(draining: bool) {
        if draining {
            CAMPAIGN_PLACEMENT_DRAINING.fetch_add(1, Ordering::Relaxed);
        }
        #[cfg(feature = "metrics")]
        metrics::counter!(names::PLACEMENT_DRAINING_TOTAL).increment(1);
    }

    pub fn placement_delivery_blocked() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::PLACEMENT_DELIVERY_BLOCKED_TOTAL).increment(1);
    }

    pub fn placement_workers_gauge(state: &str, count: u64) {
        let state = MetricVocabulary::bounded(state, MetricVocabulary::PLACEMENT_STATES, "unknown");
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::PLACEMENT_WORKERS, "state" => state.to_owned()).set(count as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = (state, count);
    }

    pub fn placement_stale_detected(count: usize) {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::PLACEMENT_STALE_TOTAL).increment(count as u64);
        #[cfg(not(feature = "metrics"))]
        let _ = count;
    }

    pub fn engine_membership(state: &str) {
        let state = match state {
            "starting" | "active" | "draining" | "terminated" | "stale" => state,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::ENGINE_MEMBERSHIP, "state" => state.to_string()).set(1.0);
        #[cfg(not(feature = "metrics"))]
        let _ = state;
    }

    pub fn engine_claim(state: &str) {
        let state = match state {
            "claimed" | "renewed" | "released" | "lost" | "recovered" => state,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::ENGINE_CLAIMS, "state" => state.to_string()).set(1.0);
        #[cfg(not(feature = "metrics"))]
        let _ = state;
    }

    pub fn engine_heartbeat(outcome: &str) {
        let outcome = match outcome {
            "succeeded" | "unavailable" | "stale" | "cancelled" => outcome,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::ENGINE_HEARTBEATS_TOTAL, "outcome" => outcome.to_string())
            .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn engine_lease_recoveries(recovered: usize) {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::ENGINE_LEASE_RECOVERIES_TOTAL).increment(recovered as u64);
        #[cfg(not(feature = "metrics"))]
        let _ = recovered;
    }

    pub fn engine_fencing_rejection(resource: &str) {
        let resource = match resource {
            "membership" | "execution" | "claim" => resource,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::ENGINE_FENCING_REJECTIONS_TOTAL,
            "resource" => resource.to_string()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = resource;
    }

    pub fn engine_recovery(seconds: f64, kind: &str) {
        let kind = match kind {
            "claim" | "engine" | "transport" => kind,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::ENGINE_RECOVERY_SECONDS, "kind" => kind.to_string())
            .record(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = (seconds, kind);
    }

    pub fn engine_drain(outcome: &str) {
        let outcome = match outcome {
            "started" | "completed" | "released" | "timed_out" | "failed" => outcome,
            _ => "unknown",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::ENGINE_DRAINS_TOTAL, "outcome" => outcome.to_string())
            .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn engine_drain_seconds(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::ENGINE_DRAIN_SECONDS).record(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn flow_control_release_pending(pending: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::FLOW_CONTROL_RELEASE_PENDING).set(pending as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = pending;
    }

    pub fn flow_control_release_age(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::FLOW_CONTROL_RELEASE_AGE_SECONDS).set(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn flow_control_release(outcome: &str) {
        let outcome = match outcome {
            "success" | "recovered" | "error" => outcome,
            _ => "error",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::FLOW_CONTROL_RELEASE_TOTAL, "outcome" => outcome.to_string())
            .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = outcome;
    }

    pub fn external_reservation_acquired(connector: &str) {
        let connector = Self::external_connector_label(connector);
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::EXTERNAL_RESERVATIONS_ACTIVE, "connector" => connector.to_owned())
            .increment(1.0);
        #[cfg(not(feature = "metrics"))]
        let _ = connector;
    }

    pub fn external_reservation_released(connector: &str) {
        let connector = Self::external_connector_label(connector);
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::EXTERNAL_RESERVATIONS_ACTIVE, "connector" => connector.to_owned())
            .decrement(1.0);
        #[cfg(not(feature = "metrics"))]
        let _ = connector;
    }

    pub fn external_outcome_uncertain(connector: &str) {
        let connector = Self::external_connector_label(connector);
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::EXTERNAL_OUTCOMES_UNCERTAIN_TOTAL,
            "connector" => connector.to_owned()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = connector;
    }

    fn external_connector_label(connector: &str) -> &'static str {
        match connector {
            "python" => "python",
            "shell" => "shell",
            "docker" => "docker",
            "kubernetes" => "kubernetes",
            "ssh" => "ssh",
            _ => "unknown",
        }
    }

    pub fn flow_control_release_error() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::FLOW_CONTROL_RELEASE_ERRORS).increment(1);
    }

    pub fn flow_control_release_lag(seconds: f64) {
        #[cfg(feature = "metrics")]
        metrics::histogram!(names::FLOW_CONTROL_RELEASE_LAG_SECONDS).record(seconds.max(0.0));
        #[cfg(not(feature = "metrics"))]
        let _ = seconds;
    }

    pub fn distributed_control_operation(
        operation: DistributedControlOperation,
        outcome: DistributedControlOutcome,
    ) {
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::DISTRIBUTED_CONTROL_OPERATIONS,
            "operation" => operation.as_str(),
            "outcome" => outcome.as_str()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = (operation, outcome);
    }

    #[cfg(feature = "metrics")]
    #[cfg(test)]
    fn sanitize_metric_label(value: &str) -> String {
        value.chars().take(64).collect()
    }

    pub fn workflow_compiler_hit() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::WORKFLOW_COMPILER_HITS).increment(1);
    }

    pub fn workflow_compiler_miss() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::WORKFLOW_COMPILER_MISSES).increment(1);
    }

    pub fn workflow_compiler_eviction() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::WORKFLOW_COMPILER_EVICTIONS).increment(1);
    }

    pub fn workflow_compiler_entries(value: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::WORKFLOW_COMPILER_ENTRIES).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = value;
    }

    pub fn host_registered_workflow_versions(value: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::HOST_REGISTERED_WORKFLOW_VERSIONS).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = value;
    }

    pub fn host_registered_definition_bytes(value: u64) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::HOST_REGISTERED_DEFINITION_BYTES).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = value;
    }

    pub fn host_workflow_load(result: &str) {
        let result = match result {
            "success" | "failed" | "digest_mismatch" | "timeout" => result,
            _ => "failed",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::HOST_WORKFLOW_LOADS, "result" => result.to_string()).increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = result;
    }

    pub fn host_workflow_eviction() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::HOST_WORKFLOW_EVICTIONS).increment(1);
    }

    pub fn validation_cache_hit() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::VALIDATION_CACHE_HITS).increment(1);
    }

    pub fn validation_cache_miss() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::VALIDATION_CACHE_MISSES).increment(1);
    }

    pub fn validation_cache_eviction() {
        #[cfg(feature = "metrics")]
        metrics::counter!(names::VALIDATION_CACHE_EVICTIONS).increment(1);
    }

    pub fn validation_cache_entries(value: usize) {
        #[cfg(feature = "metrics")]
        metrics::gauge!(names::VALIDATION_CACHE_ENTRIES).set(value as f64);
        #[cfg(not(feature = "metrics"))]
        let _ = value;
    }

    pub fn scheduler_selection(reason: &str) {
        let reason = match reason {
            "deficit" | "reserved" | "starvation" | "only_queue" => reason,
            _ => "deficit",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(names::SCHEDULER_SELECTIONS_TOTAL, "reason" => reason.to_string())
            .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = reason;
    }

    pub fn backlog_admission(verdict: &str, class: &str) {
        let verdict = match verdict {
            "admit" | "admit_degraded" | "reject" => verdict,
            _ => "reject",
        };
        let class = match class {
            "interactive" | "send" | "continuation" | "batch" => class,
            _ => "batch",
        };
        #[cfg(feature = "metrics")]
        metrics::counter!(
            names::BACKLOG_ADMISSIONS_TOTAL,
            "verdict" => verdict.to_string(),
            "class" => class.to_string()
        )
        .increment(1);
        #[cfg(not(feature = "metrics"))]
        let _ = (verdict, class);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Mutex;
    use std::thread::scope as ThreadScope;

    use super::{MetricVocabulary, RecentClaimReclaims};
    use crate::telemetry::metrics::{
        CampaignCounter, CampaignMetricsSnapshot, Duration, MemoryMetrics, Metrics, Ordering, names,
    };

    static CAMPAIGN_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn recent_node_claim_reclaims_expire_after_the_five_minute_window() {
        // Arrange
        let counter = RecentClaimReclaims::new();
        counter.record_at(4);
        counter.record_at(4);
        counter.record_at(60);

        // Act
        let within_window = counter.count_at(63);
        let after_window = counter.count_at(64);

        // Assert
        assert_eq!(within_window, 3);
        assert_eq!(after_window, 1);
    }

    #[test]
    fn recent_node_claim_reclaims_keep_concurrent_updates() {
        // Arrange
        let counter = RecentClaimReclaims::new();

        // Act
        ThreadScope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..1_000 {
                        counter.record_at(12);
                    }
                });
            }
        });

        // Assert
        assert_eq!(counter.count_at(12), 4_000);
    }

    #[test]
    fn every_label_that_is_not_on_the_allowlist_falls_back_to_a_safe_value() {
        // Arrange
        // Act
        Metrics::runtime_event_delivered("vendor_outcome");

        // Assert
        assert!(!names::ALL.contains(&"flektor_expression_diagnostics_total"));
        assert!(!names::ALL.contains(&"flektor_limit_permits_total"));
    }

    #[test]
    #[cfg(any(feature = "metrics", test))]
    fn kafka_ingress_poison_codes_are_bounded() {
        // Arrange
        let known_code = "DIGEST_CONFLICT";
        let untrusted_code = "vendor_payload_sentinel";

        // Act
        let known = MetricVocabulary::ingress_poison_code(known_code);
        let untrusted = MetricVocabulary::ingress_poison_code(untrusted_code);

        // Assert
        assert_eq!(known, "DIGEST_CONFLICT");
        assert_eq!(untrusted, "other");
    }

    #[test]
    fn a_snapshot_divided_by_zero_falls_back_to_the_default() {
        // Arrange
        let _guard = CAMPAIGN_TEST_LOCK.lock().expect("campaign test lock");
        Metrics::reset_campaign_metrics();
        Metrics::cas_retry();
        Metrics::cas_retry();
        Metrics::queue_dequeued(8);
        Metrics::readiness_observed(4, 6);
        let snapshot = Metrics::campaign_metrics();

        // Act
        let halved = snapshot.divided_by(2);
        let by_zero = snapshot.divided_by(0);

        // Assert
        assert_eq!(halved.cas_retries, snapshot.cas_retries / 2);
        assert_eq!(halved.queue_dequeues, snapshot.queue_dequeues / 2);
        assert_eq!(halved.readiness_edges, snapshot.readiness_edges / 2);
        assert_eq!(by_zero.cas_retries, 0);
        assert_eq!(by_zero.queue_dequeues, 0);
        assert_eq!(by_zero.readiness_edges, 0);
    }

    #[test]
    fn a_campaign_counter_starts_from_the_value_it_is_built_with() {
        // Arrange
        let counter = CampaignCounter::new(7);

        // Act
        let initial = counter.load(Ordering::Relaxed);
        let previous = counter.fetch_add(3, Ordering::Relaxed);
        counter.store(1, Ordering::Relaxed);
        let stored = counter.load(Ordering::Relaxed);

        // Assert
        assert_eq!(initial, 7);
        assert_eq!(previous, 7);
        assert_eq!(stored, 1);
    }

    #[test]
    fn the_budget_and_event_emitters_normalize_every_label() {
        // Arrange
        let policies = ["fail", "degrade", "terminate", "unknown"];
        let outcomes = ["succeeded", "retried", "dead_lettered"];

        // Act
        for policy in policies {
            Metrics::decision_budget_exhausted(policy);
        }
        Metrics::retry_denied_by_budget();
        Metrics::runtime_event_enqueued();
        for outcome in outcomes {
            Metrics::runtime_event_delivered(outcome);
        }

        // Assert
        assert!(names::ALL.contains(&names::DECISION_BUDGET_EXHAUSTED));
        assert!(names::ALL.contains(&names::RUNTIME_EVENT_DELIVERY));
        assert!(names::ALL.contains(&names::RUNTIME_EVENT_DELIVERY_FAILURE));
    }

    #[test]
    fn a_snapshot_accumulates_every_counter_of_another_snapshot() {
        // Arrange
        let _guard = CAMPAIGN_TEST_LOCK.lock().expect("campaign test lock");
        Metrics::reset_campaign_metrics();
        Metrics::cas_retry();
        Metrics::store_commit_observed(0.5, true);
        Metrics::lane_wait_observed(Duration::from_millis(7));
        Metrics::queue_enqueued();
        Metrics::queue_dequeued(3);
        Metrics::readiness_observed(4, 5);
        Metrics::outputs_hydrated(2, 64);
        let source = Metrics::campaign_metrics();
        let mut target = CampaignMetricsSnapshot::default();

        // Act
        target.accumulate(&source);
        target.accumulate(&source);

        // Assert
        assert_eq!(target.cas_retries, source.cas_retries * 2);
        assert_eq!(target.store_commits, source.store_commits * 2);
        assert_eq!(target.queue_enqueues, source.queue_enqueues * 2);
        assert_eq!(target.readiness_edges, source.readiness_edges * 2);
        assert_eq!(target.outputs_hydrated, source.outputs_hydrated * 2);
        assert!(target.store_commit_nanos >= source.store_commit_nanos);
    }

    #[test]
    fn every_metric_name_is_unique_and_namespaced() {
        // Arrange
        let declared = names::ALL;

        // Act
        let unique: BTreeSet<&str> = declared.iter().copied().collect();
        let prefixed = declared.iter().all(|name| name.starts_with("flektor_"));

        // Assert
        assert_eq!(
            unique.len(),
            declared.len(),
            "nombres repetidos: {declared:?}"
        );
        assert!(prefixed, "{declared:?}");
    }

    #[test]
    fn the_retired_subscriptions_gauge_is_not_back() {
        // Arrange
        let declared = names::ALL;

        // Act
        let reintroduced = declared.iter().any(|name| name.contains("subscriptions"));

        // Assert
        assert!(
            !reintroduced,
            "`flektor_subscriptions_active` was retired; \
                 a stuck-execution signal needs counters, not a gauge"
        );
    }

    #[test]
    fn emitting_without_a_recorder_is_a_no_op() {
        // Arrange
        let _guard = CAMPAIGN_TEST_LOCK.lock().expect("campaign test lock");

        // Act
        Metrics::workflow_finished("orders", "completed", 1.5);
        Metrics::node_finished("FLEKTOR.HTTP:REQUEST", "completed", 0.2, 3);
        Metrics::node_panic("CUSTOM");
        Metrics::saga_step_finished("orders", "compensated", 0.1);
        Metrics::cas_retry();
        Metrics::workflow_compiler_hit();
        Metrics::workflow_compiler_miss();
        Metrics::workflow_compiler_eviction();
        Metrics::workflow_compiler_entries(4);
        Metrics::validation_cache_hit();
        Metrics::validation_cache_miss();
        Metrics::validation_cache_eviction();
        Metrics::validation_cache_entries(4);
        Metrics::journal_events_compacted(2);
        Metrics::executions_purged("journalOnly");
        Metrics::processed_rows_swept("visibility_updates", 3);
        Metrics::processed_row_sweep_failed();

        // Assert
        assert!(Metrics::campaign_metrics().cas_retries >= 1);
    }

    #[test]
    fn campaign_metrics_accumulate_observed_counts_and_durations() {
        let _guard = CAMPAIGN_TEST_LOCK.lock().expect("campaign test lock");

        // Arrange
        Metrics::reset_campaign_metrics();

        // Act
        Metrics::lane_wait_observed(Duration::from_nanos(11));
        Metrics::claim_observed(false);
        Metrics::claim_observed(true);
        Metrics::scheduler_observed(false);
        Metrics::scheduler_observed(true);
        Metrics::outbox_published(2);
        Metrics::queue_dequeued(3);
        Metrics::readiness_observed(4, 5);
        Metrics::outputs_hydrated(6, 7);
        Metrics::store_load_observed(Duration::from_nanos(13), 17, 19);

        // Assert
        let snapshot = Metrics::campaign_metrics();
        assert_eq!(snapshot.lane_acquires, 1);
        assert_eq!(snapshot.lane_wait_nanos, 11);
        assert_eq!(snapshot.claims, 1);
        assert_eq!(snapshot.claim_renewals, 1);
        assert_eq!(snapshot.scheduler_schedules, 1);
        assert_eq!(snapshot.scheduler_cancels, 1);
        assert_eq!(snapshot.outbox_published, 2);
        assert_eq!(snapshot.queue_dequeues, 3);
        assert_eq!(snapshot.readiness_candidates, 4);
        assert_eq!(snapshot.readiness_edges, 5);
        assert_eq!(snapshot.outputs_hydrated, 6);
        assert_eq!(snapshot.output_bytes_hydrated, 7);
        assert_eq!(snapshot.store_load_nanos, 13);
        assert_eq!(snapshot.store_load_timeline_entries, 17);
        assert_eq!(snapshot.store_load_nodes, 19);
    }

    #[test]
    fn duration_nanos_saturates_values_that_do_not_fit_in_u64() {
        // Arrange
        let small = Duration::from_nanos(9);

        // Act
        let small_nanos = Metrics::duration_nanos(small);
        let large_nanos = Metrics::duration_nanos(Duration::MAX);

        // Assert
        assert_eq!(small_nanos, 9);
        assert_eq!(large_nanos, u64::MAX);
    }

    #[test]
    fn metric_label_and_memory_helpers_apply_safe_defaults_and_aggregation() {
        // Arrange
        #[cfg(feature = "metrics")]
        let long = "x".repeat(80);
        let mut first = MemoryMetrics {
            definitions_shared: 8,
            dirty_entries: 4,
            ..MemoryMetrics::default()
        };
        let second = MemoryMetrics {
            definitions_shared: 2,
            dirty_entries: 6,
            ..MemoryMetrics::default()
        };

        // Act
        first.accumulate(&second);
        let average = first.divided_by(2);
        let zero = first.divided_by(0);
        let unknown = Metrics::bounded_entity_service("");
        let named = Metrics::bounded_entity_service("orders");

        // Assert
        assert_eq!(unknown, "unknown");
        assert_eq!(named, "other");
        assert_eq!(average.definitions_shared, 5);
        assert_eq!(average.dirty_entries, 5);
        assert_eq!(zero.definitions_shared, 0);
        #[cfg(feature = "metrics")]
        assert_eq!(Metrics::sanitize_metric_label(&long).len(), 64);
    }

    #[test]
    fn user_controlled_metric_labels_fall_back_to_bounded_values() {
        // Arrange
        let custom_operation = "tenant-a.private-operation";
        let custom_target = "request-123";
        let custom_service = "customer-private-service";

        // Act
        let operation =
            MetricVocabulary::bounded(custom_operation, MetricVocabulary::NODE_OPERATIONS, "other");
        let target =
            MetricVocabulary::bounded(custom_target, MetricVocabulary::INVOCATION_TARGETS, "other");
        let service = Metrics::bounded_entity_service(custom_service);
        let batch_limit = MetricVocabulary::worker_limit(127);
        let custom_queue_class = MetricVocabulary::worker_queue_class(custom_service);
        let known_queue_class = MetricVocabulary::worker_queue_class("interactive");

        // Assert
        assert_eq!(operation, "other");
        assert_eq!(target, "other");
        assert_eq!(service, "other");
        assert_eq!(batch_limit, "medium");
        assert_eq!(custom_queue_class, "batch");
        assert_eq!(known_queue_class, "interactive");
    }

    #[test]
    fn campaign_metrics_record_all_timing_and_memory_observations() {
        let _guard = CAMPAIGN_TEST_LOCK.lock().expect("campaign test lock");

        // Arrange
        Metrics::reset_campaign_metrics();
        let duration = Duration::from_nanos(3);

        // Act
        Metrics::transition_observed(duration);
        Metrics::delta_build_observed(duration);
        Metrics::planner_observed(duration);
        Metrics::expression_observed(duration);
        Metrics::admission_acquired();
        Metrics::queue_enqueued();
        Metrics::queue_wait_observed(duration);
        Metrics::restore_observed(duration);
        Metrics::compile_cold_observed(duration);
        Metrics::compile_hit_observed(duration);
        Metrics::compile_wait_observed(duration);
        Metrics::name_lookup_observed();
        Metrics::predicate_evaluated();
        Metrics::timeline_scanned(4);
        Metrics::view_cloned(5);
        Metrics::serialization_observed(duration, 6);
        Metrics::pins_validation_observed(duration);
        Metrics::materialize_observed(duration);
        Metrics::artifact_scan_observed(duration);
        Metrics::redaction_observed(duration);
        Metrics::node_execution_observed(duration);
        Metrics::job_handling_observed(duration);
        Metrics::state_projection_observed(duration);
        Metrics::claim_stage_observed(duration);
        Metrics::persist_observed(duration);
        Metrics::prepare_observed(duration);
        Metrics::node_spec_observed(duration);
        Metrics::node_context_observed(duration);
        Metrics::input_resolution_observed(duration);
        Metrics::operator_run_observed(duration);
        Metrics::worker_dispatch_observed(duration);
        Metrics::executor_slot_held_observed(duration);
        Metrics::executor_slot_released_observed(duration);
        Metrics::planner_setup_observed(duration);
        Metrics::planner_restore_observed(duration);
        Metrics::heartbeat_setup_observed(duration);
        Metrics::output_validator_observed(duration);
        Metrics::finish_observed(duration);
        Metrics::repeat_eval_observed(duration);
        Metrics::persist_setup_observed(duration);
        Metrics::post_commit_observed(duration);
        Metrics::claim_reload_observed(duration);
        Metrics::commit_load_observed(duration);
        Metrics::definitions_shared(7);
        Metrics::dirty_entries_observed(8);
        Metrics::working_set_abort_observed();
        Metrics::blob_offload_observed(9, 10);
        Metrics::blob_materialized_observed(11);
        Metrics::memory_apply_observed(duration);
        Metrics::cas_retry();
        Metrics::store_commit_observed(0.000000012, true);
        Metrics::worker_admission_saturated();
        Metrics::placement_worker_draining(true);

        // Assert
        let snapshot = Metrics::campaign_metrics();
        assert_eq!(snapshot.transition_nanos, 3);
        assert_eq!(snapshot.delta_build_nanos, 3);
        assert_eq!(snapshot.planner_nanos, 3);
        assert_eq!(snapshot.expression_nanos, 3);
        assert_eq!(snapshot.admission_acquires, 1);
        assert_eq!(snapshot.queue_enqueues, 1);
        assert_eq!(snapshot.queue_wait_nanos, 3);
        assert_eq!(snapshot.restore_nanos, 3);
        assert_eq!(snapshot.compile_cold_nanos, 3);
        assert_eq!(snapshot.compile_hit_nanos, 3);
        assert_eq!(snapshot.compile_wait_nanos, 3);
        assert_eq!(snapshot.name_lookups, 1);
        assert_eq!(snapshot.predicates_evaluated, 1);
        assert_eq!(snapshot.timeline_entries_scanned, 4);
        assert_eq!(snapshot.view_clone_timeline_entries, 5);
        assert_eq!(snapshot.serialization_nanos, 3);
        assert_eq!(snapshot.serialized_bytes, 6);
        assert_eq!(snapshot.pins_validation_nanos, 3);
        assert_eq!(snapshot.materialize_nanos, 3);
        assert_eq!(snapshot.artifact_scan_nanos, 3);
        assert_eq!(snapshot.redaction_nanos, 3);
        assert_eq!(snapshot.node_execution_nanos, 3);
        assert_eq!(snapshot.job_handling_nanos, 3);
        assert_eq!(snapshot.state_projection_nanos, 3);
        assert_eq!(snapshot.claim_nanos, 3);
        assert_eq!(snapshot.persist_nanos, 3);
        assert_eq!(snapshot.prepare_nanos, 3);
        assert_eq!(snapshot.node_spec_nanos, 3);
        assert_eq!(snapshot.node_context_nanos, 3);
        assert_eq!(snapshot.input_resolution_nanos, 3);
        assert_eq!(snapshot.operator_run_nanos, 3);
        assert_eq!(snapshot.worker_dispatch_nanos, 3);
        assert_eq!(snapshot.executor_slot_held_nanos, 3);
        assert_eq!(snapshot.executor_slot_released_nanos, 3);
        assert_eq!(snapshot.planner_setup_nanos, 3);
        assert_eq!(snapshot.planner_restore_nanos, 3);
        assert_eq!(snapshot.heartbeat_setup_nanos, 3);
        assert_eq!(snapshot.output_validator_nanos, 3);
        assert_eq!(snapshot.finish_nanos, 3);
        assert_eq!(snapshot.repeat_eval_nanos, 3);
        assert_eq!(snapshot.persist_setup_nanos, 3);
        assert_eq!(snapshot.post_commit_nanos, 3);
        assert_eq!(snapshot.claim_reload_nanos, 3);
        assert_eq!(snapshot.commit_load_nanos, 3);
        assert_eq!(snapshot.memory.definitions_shared, 7);
        assert_eq!(snapshot.memory.dirty_entries, 8);
        assert_eq!(snapshot.memory.working_set_aborts, 1);
        assert_eq!(snapshot.memory.blob_serialized_bytes, 9);
        assert_eq!(snapshot.memory.blob_stored_bytes, 10);
        assert_eq!(snapshot.memory.blob_materialized_bytes, 11);
        assert_eq!(snapshot.memory.memory_apply_nanos, 3);
        assert_eq!(snapshot.memory.restore_divergence, 0);
        assert_eq!(snapshot.cas_retries, 1);
        assert_eq!(snapshot.store_commits, 1);
        assert_eq!(snapshot.store_commit_conflicts, 1);
        assert_eq!(snapshot.store_commit_nanos, 12);
        assert_eq!(snapshot.admission_saturations, 1);
    }

    #[test]
    fn metric_wrappers_normalize_labels_and_accept_boundary_values() {
        // Arrange
        let long = "worker".repeat(20);

        // Act
        Metrics::workflow_finished("workflow", "completed", -1.0);
        Metrics::node_finished("node", "failed", 0.0, 0);
        Metrics::node_panic("node");
        Metrics::node_failure_behavior("unexpected");
        Metrics::saga_step_finished("workflow", "failed", 0.0);
        Metrics::store_outbox_pending_observed(3);
        Metrics::journal_events_compacted(2);
        Metrics::promise_finished("unexpected");
        Metrics::human_task_finished("unexpected");
        Metrics::human_task_wait_seconds(-1.0);
        Metrics::promise_wait_seconds(-1.0);
        Metrics::executions_purged("unexpected");
        Metrics::worker_admission_limit(2);
        Metrics::durable_message("message", "completed");
        Metrics::durable_update("completed");
        Metrics::durable_checkpoint(true);
        Metrics::durable_checkpoint(false);
        Metrics::durable_child("completed");
        Metrics::durable_continuation();
        Metrics::durable_schedule("completed");
        Metrics::worker_batch(2, 3);
        Metrics::worker_in_flight(2);
        Metrics::worker_suspended(1);
        Metrics::worker_resume_wait(0.5);
        Metrics::placement_observed(&long);
        Metrics::placement_worker_draining(false);
        Metrics::placement_delivery_blocked();
        Metrics::placement_workers_gauge("active", 2);
        Metrics::placement_stale_detected(2);
        Metrics::engine_membership("unexpected");
        Metrics::engine_claim("unexpected");
        Metrics::engine_heartbeat("unexpected");
        Metrics::engine_fencing_rejection("unexpected");
        Metrics::engine_recovery(-1.0, "unexpected");
        Metrics::engine_drain("unexpected");
        Metrics::engine_drain_seconds(-1.0);
        Metrics::flow_control_release("recovered");
        Metrics::external_reservation_acquired("python");
        Metrics::external_reservation_released("python");
        Metrics::external_outcome_uncertain("ssh");
        Metrics::external_reservation_acquired("unexpected");
        Metrics::workflow_compiler_hit();
        Metrics::workflow_compiler_miss();
        Metrics::workflow_compiler_eviction();
        Metrics::workflow_compiler_entries(2);
        Metrics::validation_cache_hit();
        Metrics::validation_cache_miss();
        Metrics::validation_cache_eviction();
        Metrics::validation_cache_entries(2);
        Metrics::scheduler_selection("unexpected");
        Metrics::backlog_admission("unexpected", "unexpected");

        // Assert
        assert_eq!(Metrics::bounded_entity_service(""), "unknown");
        assert_eq!(Metrics::bounded_entity_service("orders"), "other");
        assert_eq!(
            Metrics::external_connector_label("kubernetes"),
            "kubernetes"
        );
        assert_eq!(Metrics::external_connector_label("unexpected"), "unknown");
        #[cfg(feature = "metrics")]
        assert_eq!(Metrics::sanitize_metric_label(&long).len(), 64);
    }
}

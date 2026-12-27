use crate::domain::context::{Scope, WorkerDescriptor, WorkerState};
use crate::domain::error::CoreError;
use std::thread::available_parallelism as ThreadAvailableParallelism;

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::configuration::DecisionBudgetConfig;
use crate::contracts::ports::{
    BlobOffloadConfig, DEFAULT_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD,
    DEFAULT_BATCH_RECOVERY_MAX_EXECUTIONS, DEFAULT_BATCH_RECOVERY_MAX_IN_FLIGHT,
    DEFAULT_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE, DEFAULT_BATCH_RECOVERY_PREVIEW_TTL_SECONDS,
    DEFAULT_BATCH_RECOVERY_RATE_PER_SECOND, LogLevel, VisibilityConfig,
};
use crate::contracts::telemetry::DEFAULT_MAX_WORKFLOW_LABELS;
use crate::contracts::telemetry::DecisionTraceConfig;
use crate::contracts::telemetry::MetricViews;
use crate::domain::context::Capability;
use crate::domain::state::RetentionPolicy;
use crate::domain::utils::{DEFAULT_JOBS_PER_TRANSITION, VersionRange};
use crate::domain::workflow::{LimitMode, LimitSet};
use crate::placement::PlacementConfig;

use crate::operational_limits_impl::{
    ConnectorCeilingMap, PromiseLimitsConfig, ScheduleLimitsConfig, ServerLimitsConfig,
    SessionLimitsConfig,
};
use crate::runtime_config_registry::{MAX_RUNTIME_IN_FLIGHT_ACTIVATIONS, RuntimeConfigRegistry};

pub const DEFAULT_WORKER_CONCURRENCY: usize = 1;
pub const DEFAULT_MANAGED_WORKER_CONCURRENCY_MIN: usize = 4;
pub const DEFAULT_MANAGED_WORKER_CONCURRENCY_MAX: usize = 256;
const DEFAULT_MANAGED_WORKER_CONCURRENCY_PER_CORE: usize = 4;
pub const DEFAULT_IN_FLIGHT_ACTIVATIONS_PER_SLOT: usize = 8;
pub const DEFAULT_WORKER_OWNER_ID: &str = "worker";
pub const HOST_DEFAULT_OWNER_ID: &str = "flektor-runtime";
pub const DEFAULT_CAPACITY_CLASS: &str = "default";
pub const DEFAULT_CLAIM_LEASE_MS: u64 = 30_000;
pub const DEFAULT_DELIVERY_RETRY_DELAY_MS: u64 = 200;
pub const DEFAULT_SHUTDOWN_GRACE_MS: u64 = 5_000;
pub const DEFAULT_IDLE_RECEIVE_WAIT_MS: u64 = 10;
pub const DEFAULT_RECEIVE_BATCH_SIZE: usize = 1;
pub const DEFAULT_MAX_JOB_WAIT_MS: u64 = 1_000;
pub const DEFAULT_EVENT_DISPATCH_LIMIT: usize = 64;
pub const DEFAULT_OUTBOX_SWEEP_INTERVAL_MS: u64 = 500;
pub const DEFAULT_WORKFLOW_CALL_POLL_INTERVAL_MS: u64 = 250;
pub const DEFAULT_WORKFLOW_COMPILER_CAPACITY: usize = 64;
pub const DEFAULT_VALIDATED_DOCUMENT_CAPACITY: usize = 64;
pub const DEFAULT_REDACTION_PLAN_CAPACITY: usize = 256;
pub const DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES: usize = 256 * 1024 * 1024;
pub const DEFAULT_QUEUE_CAPACITY: usize = 16_384;
pub const MAX_QUEUE_CAPACITY: usize = 4_194_305;
pub const DEFAULT_CAS_MAX_ATTEMPTS: usize = 8;
pub const DEFAULT_CAS_BASE_DELAY_MS: u64 = 1;
pub const DEFAULT_CAS_MAX_DELAY_MS: u64 = 250;

fn default_runtime_limits() -> LimitSet {
    LimitSet::default().with_mode(LimitMode::Enforce)
}
const fn default_workflow_call_poll_interval_ms() -> u64 {
    DEFAULT_WORKFLOW_CALL_POLL_INTERVAL_MS
}
pub const MAX_TRACE_SAMPLE_RATE_BASIS_POINTS: u16 = 10_000;
pub const DEFAULT_SINK_TIMEOUT_MS: u64 = 5_000;
pub const MIN_SINK_TIMEOUT_MS: u64 = 10;
pub const MAX_SINK_TIMEOUT_MS: u64 = 60_000;
pub const DEFAULT_AUDIT_TIMEOUT_MS: u64 = 1_000;
pub const DEFAULT_AUDIT_MAX_ATTEMPTS: usize = 3;
pub const DEFAULT_AUDIT_MAX_IN_FLIGHT: usize = 64;
pub const DEFAULT_DEPENDENCY_ACQUIRE_TIMEOUT_MS: u64 = 1_000;
pub const MAX_DEPENDENCY_ACQUIRE_TIMEOUT_MS: u64 = 60_000;
pub const MAX_DEPENDENCY_MAX_IN_FLIGHT: usize = 256;

const fn default_batch_recovery_max_executions() -> usize {
    DEFAULT_BATCH_RECOVERY_MAX_EXECUTIONS
}

const fn default_batch_recovery_preview_ttl_seconds() -> u64 {
    DEFAULT_BATCH_RECOVERY_PREVIEW_TTL_SECONDS
}

const fn default_batch_recovery_max_previews_per_scope() -> usize {
    DEFAULT_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecoveryConfig {
    #[serde(default = "default_batch_recovery_max_executions")]
    pub max_batch_executions: usize,
    #[serde(default = "default_batch_recovery_preview_ttl_seconds")]
    pub preview_ttl_seconds: u64,
    #[serde(default = "default_batch_recovery_max_previews_per_scope")]
    pub max_previews_per_scope: usize,
    #[serde(default = "default_batch_recovery_max_in_flight")]
    pub max_in_flight: usize,
    #[serde(default = "default_batch_recovery_rate_per_second")]
    pub rate_per_second: usize,
    #[serde(default = "default_batch_recovery_consecutive_failure_threshold")]
    pub consecutive_failure_threshold: usize,
}

const fn default_batch_recovery_max_in_flight() -> usize {
    DEFAULT_BATCH_RECOVERY_MAX_IN_FLIGHT
}

const fn default_batch_recovery_rate_per_second() -> usize {
    DEFAULT_BATCH_RECOVERY_RATE_PER_SECOND
}

const fn default_batch_recovery_consecutive_failure_threshold() -> usize {
    DEFAULT_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            max_batch_executions: DEFAULT_BATCH_RECOVERY_MAX_EXECUTIONS,
            preview_ttl_seconds: DEFAULT_BATCH_RECOVERY_PREVIEW_TTL_SECONDS,
            max_previews_per_scope: DEFAULT_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE,
            max_in_flight: DEFAULT_BATCH_RECOVERY_MAX_IN_FLIGHT,
            rate_per_second: DEFAULT_BATCH_RECOVERY_RATE_PER_SECOND,
            consecutive_failure_threshold: DEFAULT_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CasRetryPolicyConfig {
    #[serde(default = "default_cas_max_attempts")]
    pub max_attempts: usize,
    #[serde(default = "default_cas_base_delay_ms")]
    pub base_delay_ms: u64,
    #[serde(default = "default_cas_max_delay_ms")]
    pub max_delay_ms: u64,
}

impl Default for CasRetryPolicyConfig {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_CAS_MAX_ATTEMPTS,
            base_delay_ms: DEFAULT_CAS_BASE_DELAY_MS,
            max_delay_ms: DEFAULT_CAS_MAX_DELAY_MS,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerConfig {
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_in_flight_activations: Option<usize>,
    #[serde(default = "default_owner_id")]
    pub owner_id: String,
    #[serde(default = "default_claim_lease_ms")]
    pub claim_lease_ms: u64,
    #[serde(default = "default_delivery_retry_delay_ms")]
    pub delivery_retry_delay_ms: u64,
    #[serde(default = "default_shutdown_grace_ms")]
    pub shutdown_grace_ms: u64,
    #[serde(default = "default_idle_receive_wait_ms")]
    pub idle_receive_wait_ms: u64,
    #[serde(default = "default_receive_batch_size")]
    pub receive_batch_size: usize,
    #[serde(default = "default_max_job_wait_ms")]
    pub max_job_wait_ms: u64,
    #[serde(default = "default_event_dispatch_limit")]
    pub event_dispatch_limit: usize,
    #[serde(default = "default_outbox_sweep_interval_ms")]
    pub outbox_sweep_interval_ms: u64,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub capabilities: BTreeSet<Capability>,

    #[serde(default = "default_capacity_class")]
    pub capacity_class: String,

    #[serde(default)]
    pub protocol_range: VersionRange,

    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub scopes: BTreeSet<Scope>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionAdmissionConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_in_flight: Option<usize>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            concurrency: default_concurrency(),
            max_in_flight_activations: None,
            owner_id: default_owner_id(),
            claim_lease_ms: default_claim_lease_ms(),
            delivery_retry_delay_ms: default_delivery_retry_delay_ms(),
            shutdown_grace_ms: default_shutdown_grace_ms(),
            idle_receive_wait_ms: default_idle_receive_wait_ms(),
            receive_batch_size: default_receive_batch_size(),
            max_job_wait_ms: default_max_job_wait_ms(),
            event_dispatch_limit: default_event_dispatch_limit(),
            outbox_sweep_interval_ms: default_outbox_sweep_interval_ms(),
            labels: BTreeMap::new(),
            capabilities: BTreeSet::new(),
            capacity_class: default_capacity_class(),
            protocol_range: VersionRange::default(),
            scopes: BTreeSet::new(),
        }
    }
}

fn default_capacity_class() -> String {
    DEFAULT_CAPACITY_CLASS.into()
}

impl WorkerConfig {
    /// Validates the textual worker identity; integer bounds belong to [`RuntimeConfigRegistry`].
    pub fn validate(&self) -> Result<(), RuntimeConfigError> {
        if self.owner_id.trim().is_empty() {
            return Err(RuntimeConfigError::Invalid {
                field: "worker.ownerId",
                message: "must not be empty",
            });
        }
        if self.capacity_class.trim().is_empty() {
            return Err(RuntimeConfigError::Invalid {
                field: "worker.capacityClass",
                message: "must not be empty",
            });
        }
        for (key, value) in &self.labels {
            if key.trim().is_empty() || value.trim().is_empty() {
                return Err(RuntimeConfigError::Invalid {
                    field: "worker.labels",
                    message: "label keys and values must not be empty",
                });
            }
        }
        if self
            .max_in_flight_activations
            .is_some_and(|limit| limit < self.concurrency)
        {
            return Err(RuntimeConfigError::Invalid {
                field: "worker.maxInFlightActivations",
                message: "must not be below worker concurrency",
            });
        }
        Ok(())
    }

    /// Returns the bound on admitted activations, including those suspended on external work.
    ///
    /// An unset value is derived by [`WorkerConfig::derived_max_in_flight_activations`].
    #[must_use]
    pub fn effective_max_in_flight_activations(&self) -> usize {
        self.max_in_flight_activations
            .unwrap_or_else(|| Self::derived_max_in_flight_activations(self.concurrency))
    }

    /// Derives the in-flight bound for `concurrency` running activations when none is configured:
    /// `concurrency` times `DEFAULT_IN_FLIGHT_ACTIVATIONS_PER_SLOT`, capped at the registry maximum.
    #[must_use]
    pub fn derived_max_in_flight_activations(concurrency: usize) -> usize {
        concurrency
            .saturating_mul(DEFAULT_IN_FLIGHT_ACTIVATIONS_PER_SLOT)
            .min(MAX_RUNTIME_IN_FLIGHT_ACTIVATIONS)
    }

    pub fn claim_lease(&self) -> Duration {
        Duration::from_millis(self.claim_lease_ms)
    }

    pub fn delivery_retry_delay(&self) -> Duration {
        Duration::from_millis(self.delivery_retry_delay_ms)
    }

    pub fn shutdown_grace(&self) -> Duration {
        Duration::from_millis(self.shutdown_grace_ms)
    }

    pub fn descriptor(&self, now: chrono::DateTime<chrono::Utc>) -> WorkerDescriptor {
        WorkerDescriptor {
            worker_id: self.owner_id.clone(),
            generation: 0,
            build_id: String::new(),
            available_slots: self.concurrency as u32,
            active_leases: 0,
            labels: self.labels.clone(),
            capabilities: self.capabilities.clone(),
            ports: Default::default(),
            protocol_range: self.protocol_range,
            scopes: self.scopes.clone(),
            capacity_class: self.capacity_class.clone(),
            engine_instance_id: None,
            engine_epoch: None,
            last_observed_at: now,
            state: WorkerState::Active,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[serde(default)]
pub struct TelemetrySpansConfig {
    pub enabled: bool,
    pub sample_rate_basis_points: u16,
}

impl Default for TelemetrySpansConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sample_rate_basis_points: MAX_TRACE_SAMPLE_RATE_BASIS_POINTS,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[serde(default)]
pub struct TelemetryConfig {
    pub spans: TelemetrySpansConfig,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct ObservabilityConfig {
    pub metrics: MetricViews,
    pub max_workflow_labels: usize,
    pub sink_timeout_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minimum_log_level: Option<LogLevel>,
    pub summary_events_enabled: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct QueueConfig {
    pub capacity: usize,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_QUEUE_CAPACITY,
        }
    }
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            metrics: MetricViews::default(),
            max_workflow_labels: DEFAULT_MAX_WORKFLOW_LABELS,
            sink_timeout_ms: DEFAULT_SINK_TIMEOUT_MS,
            minimum_log_level: None,
            summary_events_enabled: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct ExecutionAuditConfig {
    pub timeout_ms: u64,
    pub max_attempts: usize,
    pub max_in_flight: usize,
    pub begin: bool,
}

impl Default for ExecutionAuditConfig {
    fn default() -> Self {
        Self {
            timeout_ms: DEFAULT_AUDIT_TIMEOUT_MS,
            max_attempts: DEFAULT_AUDIT_MAX_ATTEMPTS,
            max_in_flight: DEFAULT_AUDIT_MAX_IN_FLIGHT,
            begin: true,
        }
    }
}

/// Host-side admission settings for one bound capability.
///
/// An omitted limit uses the provider's declared capacity. An omitted timeout uses the Host's
/// bounded default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct DependencyConcurrencyConfig {
    pub max_in_flight: Option<usize>,
    pub acquire_timeout_ms: Option<u64>,
}

impl DependencyConcurrencyConfig {
    fn validate(&self) -> Result<(), RuntimeConfigError> {
        if self.max_in_flight == Some(0)
            || self
                .max_in_flight
                .is_some_and(|value| value > MAX_DEPENDENCY_MAX_IN_FLIGHT)
        {
            return Err(RuntimeConfigError::Invalid {
                field: "dependencies.maxInFlight",
                message: "must be between one and the Host dependency ceiling",
            });
        }
        if self.acquire_timeout_ms == Some(0)
            || self
                .acquire_timeout_ms
                .is_some_and(|value| value > MAX_DEPENDENCY_ACQUIRE_TIMEOUT_MS)
        {
            return Err(RuntimeConfigError::Invalid {
                field: "dependencies.acquireTimeoutMs",
                message: "must be between one millisecond and the Host timeout ceiling",
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[serde(default)]
pub struct EngineRuntimeConfig {
    /// Interval used to recheck child completion when no local completion notification is available.
    #[serde(default = "default_workflow_call_poll_interval_ms")]
    pub workflow_call_poll_interval_ms: u64,

    #[serde(default)]
    pub worker: WorkerConfig,

    #[serde(default)]
    pub executions: ExecutionAdmissionConfig,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dependencies: BTreeMap<String, DependencyConcurrencyConfig>,

    #[serde(default)]
    pub queue: QueueConfig,

    #[serde(default)]
    pub placement: PlacementConfig,
    #[serde(default)]
    pub blob_offload: BlobOffloadConfig,
    #[serde(default = "default_workflow_compiler_capacity")]
    pub workflow_compiler_capacity: usize,
    #[serde(default = "default_validated_document_capacity")]
    pub validated_document_capacity: usize,
    #[serde(default = "default_redaction_plan_capacity")]
    pub redaction_plan_capacity: usize,
    #[serde(default)]
    pub cas_retry_policy: CasRetryPolicyConfig,
    #[serde(default)]
    pub allow_node_terminate: bool,
    #[serde(default = "default_runtime_limits")]
    pub limits: LimitSet,
    #[serde(default)]
    pub retention: RetentionPolicy,
    #[serde(default)]
    pub decision_trace: DecisionTraceConfig,
    #[serde(default)]
    pub decision_budget: DecisionBudgetConfig,
    #[serde(default)]
    pub telemetry: TelemetryConfig,
    #[serde(default)]
    pub observability: ObservabilityConfig,
    #[serde(default)]
    pub audit: ExecutionAuditConfig,
    #[serde(default)]
    pub server: ServerLimitsConfig,
    #[serde(default)]
    pub sessions: SessionLimitsConfig,
    #[serde(default)]
    pub promises: PromiseLimitsConfig,
    #[serde(default)]
    pub schedules: ScheduleLimitsConfig,
    #[serde(default)]
    pub connectors: ConnectorCeilingMap,
    #[serde(default)]
    pub visibility: VisibilityConfig,
    #[serde(default)]
    pub recovery: RecoveryConfig,
}

impl Default for EngineRuntimeConfig {
    fn default() -> Self {
        Self {
            workflow_call_poll_interval_ms: DEFAULT_WORKFLOW_CALL_POLL_INTERVAL_MS,
            worker: WorkerConfig::default(),
            executions: ExecutionAdmissionConfig::default(),
            dependencies: BTreeMap::new(),
            queue: QueueConfig::default(),
            placement: PlacementConfig::default(),
            blob_offload: BlobOffloadConfig::default(),
            workflow_compiler_capacity: default_workflow_compiler_capacity(),
            validated_document_capacity: default_validated_document_capacity(),
            redaction_plan_capacity: default_redaction_plan_capacity(),
            cas_retry_policy: CasRetryPolicyConfig::default(),
            allow_node_terminate: false,

            limits: default_runtime_limits(),
            retention: RetentionPolicy::default(),
            decision_trace: DecisionTraceConfig::default(),
            decision_budget: DecisionBudgetConfig::default(),
            telemetry: TelemetryConfig::default(),
            observability: ObservabilityConfig::default(),
            audit: ExecutionAuditConfig::default(),
            server: ServerLimitsConfig::default(),
            sessions: SessionLimitsConfig::default(),
            promises: PromiseLimitsConfig::default(),
            schedules: ScheduleLimitsConfig::default(),
            connectors: ConnectorCeilingMap::default(),
            visibility: VisibilityConfig::default(),
            recovery: RecoveryConfig::default(),
        }
    }
}

impl EngineRuntimeConfig {
    /// Returns the configuration a Host uses when the caller supplies none.
    ///
    /// It derives managed Host concurrency from available parallelism, sizes the queue for that
    /// worker fan-out, and identifies the owner as `flektor-runtime`. A bare runtime keeps one
    /// worker and the standard queue capacity.
    #[must_use]
    pub fn host_default() -> Self {
        let concurrency = managed_worker_concurrency();
        let minimum_queue_capacity = concurrency
            .saturating_mul(DEFAULT_JOBS_PER_TRANSITION)
            .saturating_add(1);
        Self {
            worker: WorkerConfig {
                owner_id: HOST_DEFAULT_OWNER_ID.into(),
                concurrency,
                ..WorkerConfig::default()
            },
            queue: QueueConfig {
                capacity: DEFAULT_QUEUE_CAPACITY.max(minimum_queue_capacity),
            },
            ..Self::default()
        }
    }

    /// Derives the managed Host worker limit from the number of available CPU threads.
    #[must_use]
    pub fn managed_worker_concurrency(available_parallelism: usize) -> usize {
        available_parallelism
            .saturating_mul(DEFAULT_MANAGED_WORKER_CONCURRENCY_PER_CORE)
            .clamp(
                DEFAULT_MANAGED_WORKER_CONCURRENCY_MIN,
                DEFAULT_MANAGED_WORKER_CONCURRENCY_MAX,
            )
    }

    /// Reads the integer key registered at `path`, or `None` when `path` is not an integer key.
    ///
    /// Values that do not fit in `u64` saturate, so they still fail every registered range.
    #[must_use]
    pub fn integer_at(&self, path: &str) -> Option<u64> {
        let saturating = |value: usize| u64::try_from(value).unwrap_or(u64::MAX);
        match path {
            "workflowCallPollIntervalMs" => Some(self.workflow_call_poll_interval_ms),
            "limits.maxTimerMs" => Some(self.limits.max_timer_ms),
            "limits.retainedPayloadBytes" => self.limits.retained_payload_bytes.map(saturating),
            "queue.capacity" => Some(saturating(self.queue.capacity)),
            "worker.concurrency" => Some(saturating(self.worker.concurrency)),
            "worker.maxInFlightActivations" => {
                self.worker.max_in_flight_activations.map(saturating)
            }
            "worker.claimLeaseMs" => Some(self.worker.claim_lease_ms),
            "worker.deliveryRetryDelayMs" => Some(self.worker.delivery_retry_delay_ms),
            "worker.shutdownGraceMs" => Some(self.worker.shutdown_grace_ms),
            "worker.idleReceiveWaitMs" => Some(self.worker.idle_receive_wait_ms),
            "worker.receiveBatchSize" => Some(saturating(self.worker.receive_batch_size)),
            "worker.maxJobWaitMs" => Some(self.worker.max_job_wait_ms),
            "executions.maxInFlight" => self.executions.max_in_flight.map(saturating),
            "worker.eventDispatchLimit" => Some(saturating(self.worker.event_dispatch_limit)),
            "worker.outboxSweepIntervalMs" => Some(self.worker.outbox_sweep_interval_ms),
            "placement.staleAfterMs" => Some(self.placement.stale_after_ms),
            "placement.maxWorkerSlots" => self.placement.max_worker_slots.map(u64::from),
            "workflowCompilerCapacity" => Some(saturating(self.workflow_compiler_capacity)),
            "validatedDocumentCapacity" => Some(saturating(self.validated_document_capacity)),
            "redactionPlanCapacity" => Some(saturating(self.redaction_plan_capacity)),
            "casRetryPolicy.maxAttempts" => Some(saturating(self.cas_retry_policy.max_attempts)),
            "casRetryPolicy.baseDelayMs" => Some(self.cas_retry_policy.base_delay_ms),
            "casRetryPolicy.maxDelayMs" => Some(self.cas_retry_policy.max_delay_ms),
            "telemetry.spans.sampleRateBasisPoints" => {
                Some(u64::from(self.telemetry.spans.sample_rate_basis_points))
            }
            "observability.metrics.intervalMs" => Some(self.observability.metrics.interval_ms),
            "observability.metrics.maxSeries" => {
                Some(saturating(self.observability.metrics.max_series))
            }
            "observability.metrics.workflow.maxMetricsPerWorkflow" => Some(saturating(
                self.observability.metrics.workflow.max_metrics_per_workflow,
            )),
            "observability.metrics.workflow.maxDimensionsPerMetric" => Some(saturating(
                self.observability
                    .metrics
                    .workflow
                    .max_dimensions_per_metric,
            )),
            "observability.metrics.workflow.maxValuesPerDimension" => Some(saturating(
                self.observability.metrics.workflow.max_values_per_dimension,
            )),
            "observability.metrics.workflow.maxNodeLabelsPerWorkflow" => Some(saturating(
                self.observability
                    .metrics
                    .workflow
                    .max_node_labels_per_workflow,
            )),
            "observability.metrics.workflow.maxBucketBoundaries" => Some(saturating(
                self.observability.metrics.workflow.max_bucket_boundaries,
            )),
            "observability.metrics.workflow.maxSeriesPerWorkflow" => Some(saturating(
                self.observability.metrics.workflow.max_series_per_workflow,
            )),
            "observability.maxWorkflowLabels" => {
                Some(saturating(self.observability.max_workflow_labels))
            }
            "observability.sinkTimeoutMs" => Some(self.observability.sink_timeout_ms),
            "audit.timeoutMs" => Some(self.audit.timeout_ms),
            "audit.maxAttempts" => Some(saturating(self.audit.max_attempts)),
            "audit.maxInFlight" => Some(saturating(self.audit.max_in_flight)),
            "retention.connectorIdempotencyS" => Some(self.retention.connector_idempotency_s),
            "retention.publicationTerminalS" => Some(self.retention.publication_terminal_s),
            "retention.archive.archiveAfterS" => Some(self.retention.archive.archive_after_s),
            "retention.archive.chunkBytes" => Some(saturating(self.retention.archive.chunk_bytes)),
            "retention.archive.maxBytes" => Some(self.retention.archive.max_bytes),
            "retention.archive.maxConcurrent" => {
                Some(u64::from(self.retention.archive.max_concurrent))
            }
            "retention.archive.maxConcurrentPerScope" => {
                Some(u64::from(self.retention.archive.max_concurrent_per_scope))
            }
            "retention.archive.exportsPerScopePerMinute" => Some(u64::from(
                self.retention.archive.exports_per_scope_per_minute,
            )),
            "visibility.lagThresholdMs" => Some(self.visibility.lag_threshold_ms),
            "visibility.rebuildRatePerSecond" => {
                Some(saturating(self.visibility.rebuild_rate_per_second))
            }
            "visibility.maxAttributes" => Some(saturating(self.visibility.max_attributes)),
            "visibility.maxAttributeBytes" => Some(saturating(self.visibility.max_attribute_bytes)),
            "visibility.maxCardinality" => Some(saturating(self.visibility.max_cardinality)),
            "visibility.queryRatePerMinute" => {
                Some(saturating(self.visibility.query_rate_per_minute))
            }
            "visibility.queryMaxPageSize" => Some(saturating(self.visibility.query_max_page_size)),
            "visibility.queryMaxTerms" => Some(saturating(self.visibility.query_max_terms)),
            "recovery.maxBatchExecutions" => Some(saturating(self.recovery.max_batch_executions)),
            "recovery.previewTtlSeconds" => Some(self.recovery.preview_ttl_seconds),
            "recovery.maxPreviewsPerScope" => {
                Some(saturating(self.recovery.max_previews_per_scope))
            }
            "recovery.maxInFlight" => Some(saturating(self.recovery.max_in_flight)),
            "recovery.ratePerSecond" => Some(saturating(self.recovery.rate_per_second)),
            "recovery.consecutiveFailureThreshold" => {
                Some(saturating(self.recovery.consecutive_failure_threshold))
            }
            path => self
                .server
                .integer_at(path)
                .or_else(|| self.sessions.integer_at(path))
                .or_else(|| self.promises.integer_at(path))
                .or_else(|| self.schedules.integer_at(path))
                .or_else(|| self.connectors.integer_at(path)),
        }
    }

    /// Validates the registered bounds first and then the structural rules of each section.
    pub fn validate(&self) -> Result<(), RuntimeConfigError> {
        self.validated_limits().map(drop)
    }

    /// Validates like [`EngineRuntimeConfig::validate`] and returns the limits to install.
    ///
    /// `limits` keeps the requested values. Installers use the returned set, so that validating and
    /// installing a configuration normalize it once.
    pub(crate) fn validated_limits(&self) -> Result<LimitSet, RuntimeConfigError> {
        RuntimeConfigRegistry::validate(self)?;
        self.observability
            .metrics
            .validate()
            .map_err(|_| RuntimeConfigError::Invalid {
                field: "observability.metrics",
                message: "invalid metric views",
            })?;
        self.worker.validate()?;
        for (binding, limits) in &self.dependencies {
            if binding.is_empty()
                || binding.len() > 64
                || !binding
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
            {
                return Err(RuntimeConfigError::Invalid {
                    field: "dependencies",
                    message: "binding names must be bounded identifiers",
                });
            }
            limits.validate()?;
        }
        let minimum_queue_capacity = self
            .worker
            .concurrency
            .checked_mul(DEFAULT_JOBS_PER_TRANSITION)
            .and_then(|capacity| capacity.checked_add(1))
            .unwrap_or(usize::MAX);
        if self.queue.capacity < minimum_queue_capacity {
            return Err(RuntimeConfigError::Invalid {
                field: "queue.capacity",
                message: "must exceed worker concurrency times the maximum jobs per transition",
            });
        }
        self.placement
            .validate()
            .map_err(|error| RuntimeConfigError::Placement(error.to_string()))?;
        self.blob_offload
            .validate()
            .map_err(|error| RuntimeConfigError::Invalid {
                field: "blobOffload",
                message: blob_error_message(&error),
            })?;
        if self.cas_retry_policy.base_delay_ms > self.cas_retry_policy.max_delay_ms {
            return Err(RuntimeConfigError::Invalid {
                field: "casRetryPolicy.baseDelayMs",
                message: "must not exceed maxDelayMs",
            });
        }
        if !self.sessions.retry_budget_is_ordered() {
            return Err(RuntimeConfigError::Invalid {
                field: "sessions.terminalMonitor.retryInitialMs",
                message: "must not exceed retryMaxMs",
            });
        }
        let limits = self
            .limits
            .clone()
            .normalize()
            .map_err(|_| RuntimeConfigError::Limits("limits are contradictory".into()))?;
        self.retention
            .clone()
            .normalize()
            .map_err(|error| RuntimeConfigError::Retention(error.to_string()))?;
        Ok(limits)
    }
}

fn managed_worker_concurrency() -> usize {
    let available_parallelism = ThreadAvailableParallelism().map(usize::from).unwrap_or(1);
    EngineRuntimeConfig::managed_worker_concurrency(available_parallelism)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RuntimeConfigError {
    Invalid {
        field: &'static str,
        message: &'static str,
    },
    OutOfRange {
        field: &'static str,
        bounds: String,
    },
    Limits(String),
    Retention(String),
    Placement(String),
}

impl RuntimeConfigError {
    /// Returns the key path an out-of-range or invalid value was reported against.
    #[must_use]
    pub fn field(&self) -> Option<&'static str> {
        match self {
            Self::Invalid { field, .. } | Self::OutOfRange { field, .. } => Some(field),
            _ => None,
        }
    }
}

impl Display for RuntimeConfigError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Invalid { field, message } => {
                formatter.write_str(field)?;
                formatter.write_str(": ")?;
                formatter.write_str(message)
            }
            Self::OutOfRange { field, bounds } => {
                write!(formatter, "{field}: must be within {bounds}")
            }
            Self::Limits(_error) => formatter.write_str("limits: <redacted>"),
            Self::Retention(_error) => formatter.write_str("retention: <redacted>"),
            Self::Placement(_error) => formatter.write_str("placement: <redacted>"),
        }
    }
}

impl Error for RuntimeConfigError {}

fn blob_error_message(error: &CoreError) -> &'static str {
    match error {
        CoreError::Blob { .. } => "blob offload limits are invalid",
        _ => "blob offload configuration is invalid",
    }
}

fn default_concurrency() -> usize {
    DEFAULT_WORKER_CONCURRENCY
}

fn default_owner_id() -> String {
    DEFAULT_WORKER_OWNER_ID.into()
}

fn default_claim_lease_ms() -> u64 {
    DEFAULT_CLAIM_LEASE_MS
}

fn default_delivery_retry_delay_ms() -> u64 {
    DEFAULT_DELIVERY_RETRY_DELAY_MS
}

fn default_shutdown_grace_ms() -> u64 {
    DEFAULT_SHUTDOWN_GRACE_MS
}

fn default_idle_receive_wait_ms() -> u64 {
    DEFAULT_IDLE_RECEIVE_WAIT_MS
}

fn default_receive_batch_size() -> usize {
    DEFAULT_RECEIVE_BATCH_SIZE
}

fn default_max_job_wait_ms() -> u64 {
    DEFAULT_MAX_JOB_WAIT_MS
}

fn default_event_dispatch_limit() -> usize {
    DEFAULT_EVENT_DISPATCH_LIMIT
}

fn default_outbox_sweep_interval_ms() -> u64 {
    DEFAULT_OUTBOX_SWEEP_INTERVAL_MS
}

fn default_workflow_compiler_capacity() -> usize {
    DEFAULT_WORKFLOW_COMPILER_CAPACITY
}

fn default_validated_document_capacity() -> usize {
    DEFAULT_VALIDATED_DOCUMENT_CAPACITY
}

fn default_redaction_plan_capacity() -> usize {
    DEFAULT_REDACTION_PLAN_CAPACITY
}

fn default_cas_max_attempts() -> usize {
    DEFAULT_CAS_MAX_ATTEMPTS
}

fn default_cas_base_delay_ms() -> u64 {
    DEFAULT_CAS_BASE_DELAY_MS
}

fn default_cas_max_delay_ms() -> u64 {
    DEFAULT_CAS_MAX_DELAY_MS
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::thread::available_parallelism as ThreadAvailableParallelism;
    use std::time::Duration;

    use chrono::Utc;
    use serde_json::{from_value, json};

    use crate::config::{
        BlobOffloadConfig, CasRetryPolicyConfig, DEFAULT_CLAIM_LEASE_MS, DEFAULT_QUEUE_CAPACITY,
        DEFAULT_SHUTDOWN_GRACE_MS, DEFAULT_WORKFLOW_COMPILER_CAPACITY, DecisionBudgetConfig,
        DependencyConcurrencyConfig, EngineRuntimeConfig, HOST_DEFAULT_OWNER_ID, LimitSet,
        MAX_TRACE_SAMPLE_RATE_BASIS_POINTS, PlacementConfig, RetentionPolicy, RuntimeConfigError,
        WorkerConfig,
    };
    use crate::contracts::configuration::DEFAULT_BUDGET_RESERVE_MS;
    use crate::domain::utils::DEFAULT_JOBS_PER_TRANSITION;
    use crate::runtime_config_registry::MAX_RUNTIME_IN_FLIGHT_ACTIVATIONS;

    #[test]
    fn the_decision_budget_has_no_numeric_default() {
        // Arrange
        let expected_reserve = DEFAULT_BUDGET_RESERVE_MS;

        // Act
        let config = DecisionBudgetConfig::default();

        // Assert
        assert_eq!(config.default_budget_ms, None);
        assert_eq!(config.reserve_ms, expected_reserve);
    }

    #[test]
    fn the_engine_config_carries_a_budget_without_a_window() {
        // Arrange
        let expected = None;

        // Act
        let config = EngineRuntimeConfig::default();

        // Assert
        assert_eq!(config.decision_budget.default_budget_ms, expected);
    }

    #[test]
    fn an_engine_config_without_the_budget_field_still_parses() {
        // Arrange
        let input = "{}";

        // Act
        let config: EngineRuntimeConfig =
            serde_json::from_str(input).expect("empty engine config parses");

        // Assert
        assert_eq!(config.decision_budget, DecisionBudgetConfig::default());
    }

    #[test]
    fn deserialized_runtime_config_uses_the_declared_default_limits() {
        // Arrange
        let input = "{}";

        // Act
        let config: EngineRuntimeConfig = serde_json::from_str(input).expect("config parses");

        // Assert
        assert_eq!(config.limits, EngineRuntimeConfig::default().limits);
    }

    #[test]
    fn span_sampling_defaults_to_disabled_without_changing_existing_config() {
        // Arrange
        let input = "{}";

        // Act
        let config: EngineRuntimeConfig = serde_json::from_str(input).expect("config parses");

        // Assert
        assert!(!config.telemetry.spans.enabled);
        assert_eq!(
            config.telemetry.spans.sample_rate_basis_points,
            MAX_TRACE_SAMPLE_RATE_BASIS_POINTS
        );
    }

    #[test]
    fn span_sampling_rejects_rates_above_one_hundred_percent() {
        // Arrange
        let mut config = EngineRuntimeConfig::default();
        config.telemetry.spans.sample_rate_basis_points = MAX_TRACE_SAMPLE_RATE_BASIS_POINTS + 1;

        // Act
        let error = config.validate().expect_err("invalid sampling rate");

        // Assert
        assert!(matches!(
            error,
            RuntimeConfigError::OutOfRange {
                field: "telemetry.spans.sampleRateBasisPoints",
                ..
            }
        ));
    }

    #[test]
    fn connector_ceiling_map_preserves_fixed_shape_and_nested_defaults() {
        // Arrange
        let input = json!({
            "connectors": {
                "flektor-docker": { "maxTimeoutMs": 1_000 }
            }
        });

        // Act
        let config: EngineRuntimeConfig = from_value(input).expect("connector config parses");
        let serialized = serde_json::to_value(&config).expect("config serializes");

        // Assert
        assert_eq!(
            config.integer_at("connectors.flektor-docker.maxTimeoutMs"),
            Some(1_000)
        );
        assert_eq!(
            config.integer_at("connectors.flektor-docker.maxOutputBytes"),
            Some(64 * 1024 * 1024)
        );
        assert_eq!(
            serialized["connectors"]
                .as_object()
                .map(serde_json::Map::len),
            Some(10)
        );
        assert_eq!(
            serialized["connectors"]["flektor-docker"]["maxTimeoutMs"],
            1_000
        );
    }

    #[test]
    fn connector_ceiling_map_rejects_unregistered_ids_and_fields() {
        // Arrange
        let unknown_id = json!({ "connectors": { "flektor-unlisted": {} } });
        let unknown_field = json!({
            "connectors": {
                "flektor-docker": { "maxTimeoutms": 1_000 }
            }
        });

        // Act
        let id_result = from_value::<EngineRuntimeConfig>(unknown_id);
        let field_result = from_value::<EngineRuntimeConfig>(unknown_field);

        // Assert
        assert!(id_result.is_err());
        assert!(field_result.is_err());
    }

    #[test]
    fn defaults_are_serializable_and_camel_case() {
        // Arrange
        let config = EngineRuntimeConfig::default();

        // Act
        let value = serde_json::to_value(&config).expect("config serializes");

        // Assert
        assert_eq!(config.worker.claim_lease_ms, 30_000);
        assert_eq!(
            config.workflow_compiler_capacity,
            DEFAULT_WORKFLOW_COMPILER_CAPACITY
        );
        assert_eq!(value["worker"]["ownerId"], "worker");
        assert_eq!(value["worker"]["claimLeaseMs"], 30_000);
        assert!(value["blobOffload"]["thresholdBytes"].is_number());
        assert_eq!(value["workflowCompilerCapacity"], 64);
        assert_eq!(value["validatedDocumentCapacity"], 64);
        assert_eq!(value["casRetryPolicy"]["maxAttempts"], 8);
    }

    #[test]
    fn queue_capacity_default_and_worker_fanout_relationship_are_validated() {
        // Arrange
        let mut config = EngineRuntimeConfig::default();
        assert_eq!(config.queue.capacity, DEFAULT_QUEUE_CAPACITY);
        config.worker.concurrency = 2;
        config.queue.capacity = 2 * DEFAULT_JOBS_PER_TRANSITION;

        // Act
        let result = config.validate();

        // Assert
        assert!(matches!(
            result,
            Err(RuntimeConfigError::Invalid {
                field: "queue.capacity",
                ..
            })
        ));
    }

    #[test]
    fn managed_worker_concurrency_is_derived_and_bounded() {
        assert_eq!(EngineRuntimeConfig::managed_worker_concurrency(1), 4);
        assert_eq!(EngineRuntimeConfig::managed_worker_concurrency(2), 8);
        assert_eq!(EngineRuntimeConfig::managed_worker_concurrency(10), 40);
        assert_eq!(EngineRuntimeConfig::managed_worker_concurrency(128), 256);
    }

    #[test]
    fn host_default_derives_concurrency_and_bare_runtime_keeps_one() {
        // Arrange
        let mut expected = EngineRuntimeConfig::default();
        expected.worker.owner_id = HOST_DEFAULT_OWNER_ID.into();
        expected.worker.concurrency = EngineRuntimeConfig::managed_worker_concurrency(
            ThreadAvailableParallelism().map(usize::from).unwrap_or(1),
        );
        expected.queue.capacity = DEFAULT_QUEUE_CAPACITY.max(
            expected
                .worker
                .concurrency
                .saturating_mul(DEFAULT_JOBS_PER_TRANSITION)
                .saturating_add(1),
        );

        // Act
        let config = EngineRuntimeConfig::host_default();

        // Assert
        assert_eq!(config, expected);
        assert_eq!(config.worker.owner_id, "flektor-runtime");
        assert_eq!(EngineRuntimeConfig::default().worker.concurrency, 1);
    }

    #[test]
    fn out_of_range_values_fail_before_worker_creation() {
        // Arrange
        let mut concurrency = EngineRuntimeConfig::default();
        concurrency.worker.concurrency = 0;
        let documents = EngineRuntimeConfig {
            validated_document_capacity: 0,
            ..Default::default()
        };
        let attempts = EngineRuntimeConfig {
            cas_retry_policy: CasRetryPolicyConfig {
                max_attempts: 0,
                ..Default::default()
            },
            ..Default::default()
        };
        let compiler = EngineRuntimeConfig {
            workflow_compiler_capacity: 0,
            ..Default::default()
        };

        // Act
        let fields =
            [concurrency, documents, attempts, compiler].map(|config| match config.validate() {
                Err(RuntimeConfigError::OutOfRange { field, .. }) => Some(field),
                _ => None,
            });

        // Assert
        assert_eq!(
            fields,
            [
                Some("worker.concurrency"),
                Some("validatedDocumentCapacity"),
                Some("casRetryPolicy.maxAttempts"),
                Some("workflowCompilerCapacity"),
            ]
        );
    }

    #[test]
    fn cas_base_delay_must_not_exceed_the_max_delay() {
        // Arrange
        let config = EngineRuntimeConfig {
            cas_retry_policy: CasRetryPolicyConfig {
                base_delay_ms: 10,
                max_delay_ms: 1,
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let result = config.validate();

        // Assert
        assert!(matches!(
            result,
            Err(RuntimeConfigError::Invalid {
                field: "casRetryPolicy.baseDelayMs",
                ..
            })
        ));
    }

    #[test]
    fn unknown_fields_are_rejected_by_the_wire_contract() {
        // Arrange
        let input = r#"{"worker":{"bogus":1}}"#;

        // Act
        let error = serde_json::from_str::<EngineRuntimeConfig>(input)
            .expect_err("unknown fields must not be ignored");

        // Assert
        assert!(error.to_string().contains("unknown field"));
    }

    #[test]
    fn max_in_flight_activations_defaults_to_eight_times_concurrency() {
        // Arrange
        let config: EngineRuntimeConfig =
            from_value(json!({ "worker": { "concurrency": 3 } })).expect("config parses");

        // Act
        let effective = config.worker.effective_max_in_flight_activations();
        let serialized = serde_json::to_value(&config).expect("config serializes");

        // Assert
        assert_eq!(config.worker.max_in_flight_activations, None);
        assert_eq!(effective, 24);
        assert_eq!(config.integer_at("worker.maxInFlightActivations"), None);
        assert!(serialized["worker"].get("maxInFlightActivations").is_none());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn max_job_wait_defaults_to_one_second_and_rejects_out_of_range_values() {
        let default_config = EngineRuntimeConfig::default();
        let too_short: EngineRuntimeConfig = from_value(json!({
            "worker": { "maxJobWaitMs": 0 }
        }))
        .expect("config parses");
        let too_long: EngineRuntimeConfig = from_value(json!({
            "worker": { "maxJobWaitMs": 60_001 }
        }))
        .expect("config parses");

        assert_eq!(default_config.worker.max_job_wait_ms, 1_000);
        assert_eq!(
            default_config.integer_at("worker.maxJobWaitMs"),
            Some(1_000)
        );
        assert!(default_config.validate().is_ok());
        for config in [too_short, too_long] {
            let validation = config.validate();
            assert!(
                matches!(
                    validation,
                    Err(RuntimeConfigError::OutOfRange {
                        field: "worker.maxJobWaitMs",
                        ..
                    })
                ),
                "unexpected result: {validation:?}"
            );
        }
    }

    #[test]
    fn stateless_execution_admission_is_unbounded_by_default_and_range_checked() {
        let defaults = EngineRuntimeConfig::default();
        let too_small: EngineRuntimeConfig = from_value(json!({
            "executions": { "maxInFlight": 0 }
        }))
        .expect("config parses");
        let too_large: EngineRuntimeConfig = from_value(json!({
            "executions": { "maxInFlight": 1_000_001 }
        }))
        .expect("config parses");
        let configured: EngineRuntimeConfig = from_value(json!({
            "executions": { "maxInFlight": 12 }
        }))
        .expect("config parses");

        assert_eq!(defaults.executions.max_in_flight, None);
        assert_eq!(defaults.integer_at("executions.maxInFlight"), None);
        assert!(defaults.validate().is_ok());
        assert_eq!(configured.integer_at("executions.maxInFlight"), Some(12));
        assert!(configured.validate().is_ok());
        for config in [too_small, too_large] {
            let validation = config.validate();
            assert!(
                matches!(
                    validation,
                    Err(RuntimeConfigError::OutOfRange {
                        field: "executions.maxInFlight",
                        ..
                    })
                ),
                "unexpected result: {validation:?}"
            );
        }
    }

    #[test]
    fn derived_max_in_flight_activations_is_capped_at_the_registry_maximum() {
        // Arrange
        let config: EngineRuntimeConfig =
            from_value(json!({ "worker": { "concurrency": 4096 } })).expect("config parses");

        // Act
        let effective = config.worker.effective_max_in_flight_activations();

        // Assert
        assert_eq!(effective, MAX_RUNTIME_IN_FLIGHT_ACTIVATIONS);
        assert_eq!(effective, 16_384);
    }

    #[test]
    fn max_in_flight_activations_below_concurrency_is_rejected() {
        // Arrange
        let below: EngineRuntimeConfig = from_value(json!({
            "worker": { "concurrency": 4, "maxInFlightActivations": 3 }
        }))
        .expect("config parses");
        let equal: EngineRuntimeConfig = from_value(json!({
            "worker": { "concurrency": 4, "maxInFlightActivations": 4 }
        }))
        .expect("config parses");

        // Act
        let below_result = below.validate();
        let equal_result = equal.validate();

        // Assert
        assert!(matches!(
            below_result,
            Err(RuntimeConfigError::Invalid {
                field: "worker.maxInFlightActivations",
                ..
            })
        ));
        assert!(equal_result.is_ok());
        assert_eq!(equal.worker.effective_max_in_flight_activations(), 4);
        assert_eq!(equal.integer_at("worker.maxInFlightActivations"), Some(4));
    }

    #[test]
    fn worker_validation_rejects_blank_identity_fields() {
        // Arrange
        let cases = [
            (
                "owner_id",
                WorkerConfig {
                    owner_id: " ".into(),
                    ..Default::default()
                },
            ),
            (
                "capacity_class",
                WorkerConfig {
                    capacity_class: " ".into(),
                    ..Default::default()
                },
            ),
            (
                "labels",
                WorkerConfig {
                    labels: BTreeMap::from([(String::new(), "v".into())]),
                    ..Default::default()
                },
            ),
        ];

        // Act
        let outcomes = cases.map(|(field, config)| (field, config.validate().is_err()));

        // Assert
        for (field, rejected) in outcomes {
            assert!(rejected, "{field}");
        }
    }

    #[test]
    fn worker_duration_helpers_and_descriptor_read_the_config() {
        // Arrange
        let config = WorkerConfig {
            delivery_retry_delay_ms: 7,
            ..Default::default()
        };

        // Act
        let descriptor = config.descriptor(Utc::now());

        // Assert
        assert_eq!(
            config.claim_lease(),
            Duration::from_millis(DEFAULT_CLAIM_LEASE_MS)
        );
        assert_eq!(config.delivery_retry_delay(), Duration::from_millis(7));
        assert_eq!(
            config.shutdown_grace(),
            Duration::from_millis(DEFAULT_SHUTDOWN_GRACE_MS)
        );
        assert_eq!(descriptor.worker_id, "worker");
    }

    #[test]
    fn engine_validation_covers_nested_configuration_errors() {
        // Arrange
        let placement = EngineRuntimeConfig {
            placement: PlacementConfig {
                stale_after_ms: 0,
                ..Default::default()
            },
            ..Default::default()
        };
        let blob = EngineRuntimeConfig {
            blob_offload: BlobOffloadConfig {
                threshold_bytes: 0,
                ..Default::default()
            },
            ..Default::default()
        };
        let limits = EngineRuntimeConfig {
            limits: LimitSet {
                state_bytes: 0,
                ..Default::default()
            },
            ..Default::default()
        };
        let retention = EngineRuntimeConfig {
            retention: RetentionPolicy {
                result: Some(Duration::from_secs(10)),
                metadata: Some(Duration::from_secs(1)),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let results = [placement, blob, limits, retention].map(|config| config.validate());

        // Assert
        assert!(matches!(
            results[0],
            Err(RuntimeConfigError::OutOfRange {
                field: "placement.staleAfterMs",
                ..
            })
        ));
        assert!(matches!(
            results[1],
            Err(RuntimeConfigError::Invalid {
                field: "blobOffload",
                ..
            })
        ));
        assert!(matches!(results[2], Err(RuntimeConfigError::Limits(_))));
        assert!(matches!(results[3], Err(RuntimeConfigError::Retention(_))));
    }

    #[test]
    fn dependency_concurrency_settings_have_bounded_values_and_identifiers() {
        let valid = EngineRuntimeConfig {
            dependencies: BTreeMap::from([(
                "FLEKTOR.SQL:QUERY".into(),
                DependencyConcurrencyConfig {
                    max_in_flight: Some(8),
                    acquire_timeout_ms: Some(250),
                },
            )]),
            ..EngineRuntimeConfig::default()
        };
        assert!(valid.validate().is_ok());

        let zero_limit = EngineRuntimeConfig {
            dependencies: BTreeMap::from([(
                "FLEKTOR.SQL:QUERY".into(),
                DependencyConcurrencyConfig {
                    max_in_flight: Some(0),
                    acquire_timeout_ms: None,
                },
            )]),
            ..EngineRuntimeConfig::default()
        };
        assert!(zero_limit.validate().is_err());

        let too_long_binding = EngineRuntimeConfig {
            dependencies: BTreeMap::from([(
                "a".repeat(65),
                DependencyConcurrencyConfig::default(),
            )]),
            ..EngineRuntimeConfig::default()
        };
        assert!(too_long_binding.validate().is_err());
    }

    #[test]
    fn runtime_config_errors_display_their_field() {
        // Arrange
        let errors = [
            RuntimeConfigError::Invalid {
                field: "x",
                message: "y",
            },
            RuntimeConfigError::OutOfRange {
                field: "x",
                bounds: "[1, 2]".into(),
            },
            RuntimeConfigError::Limits("x".into()),
            RuntimeConfigError::Retention("x".into()),
            RuntimeConfigError::Placement("x".into()),
        ];

        // Act
        let rendered = errors.map(|error| error.to_string());

        // Assert
        assert_eq!(rendered[0], "x: y");
        assert_eq!(rendered[1], "x: must be within [1, 2]");
        assert!(rendered[2].contains("limits"));
        assert!(rendered[3].contains("retention"));
        assert!(rendered[4].contains("placement"));
    }

    #[test]
    fn empty_nested_sections_parse_with_defaults() {
        // Arrange
        let input = r#"{"worker":{},"casRetryPolicy":{}}"#;

        // Act
        let config: EngineRuntimeConfig = serde_json::from_str(input).expect("config parses");

        // Assert
        assert_eq!(config.worker, WorkerConfig::default());
        assert_eq!(config.cas_retry_policy, CasRetryPolicyConfig::default());
    }

    #[test]
    fn runtime_config_rejects_credentials_tokens_and_egress_origins() {
        // Arrange
        let forbidden = [
            json!({"credentials": {"password": "sentinel"}}),
            json!({"token": "sentinel"}),
            json!({"egressOrigins": ["https://sentinel.example"]}),
        ];

        // Act
        let results = forbidden.map(from_value::<EngineRuntimeConfig>);

        // Assert
        assert!(results.iter().all(Result::is_err));
    }
}

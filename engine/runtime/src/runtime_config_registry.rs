//! Single registry of the keys accepted by [`EngineRuntimeConfig`].
//!
//! Each key declares its JSON path, whether a reload may change it, the kind of value with its
//! hard bounds, and the source of its default. Core keys live here; Host-approved connector
//! ceilings are supplied by the connector port catalog and projected into this registry.
//! Validation, reload resolution, and schema synchronization consume the combined view.
//!
//! Adding a Core key requires a registry entry, the field with `#[serde(default)]`, the schema
//! property with its `x-flektor-mutability` annotation, the TypeScript consumer, and per-key tests.
//! Connector ceiling keys are projected from the Host-approved port catalog.

use std::fmt::Display;
use std::sync::OnceLock;

use crate::config::{
    DEFAULT_AUDIT_MAX_ATTEMPTS, DEFAULT_AUDIT_MAX_IN_FLIGHT, DEFAULT_AUDIT_TIMEOUT_MS,
    DEFAULT_CAPACITY_CLASS, DEFAULT_CAS_BASE_DELAY_MS, DEFAULT_CAS_MAX_ATTEMPTS,
    DEFAULT_CAS_MAX_DELAY_MS, DEFAULT_CLAIM_LEASE_MS, DEFAULT_DELIVERY_RETRY_DELAY_MS,
    DEFAULT_EVENT_DISPATCH_LIMIT, DEFAULT_IDLE_RECEIVE_WAIT_MS, DEFAULT_MAX_JOB_WAIT_MS,
    DEFAULT_OUTBOX_SWEEP_INTERVAL_MS, DEFAULT_QUEUE_CAPACITY, DEFAULT_RECEIVE_BATCH_SIZE,
    DEFAULT_REDACTION_PLAN_CAPACITY, DEFAULT_SHUTDOWN_GRACE_MS, DEFAULT_SINK_TIMEOUT_MS,
    DEFAULT_VALIDATED_DOCUMENT_CAPACITY, DEFAULT_WORKER_CONCURRENCY, DEFAULT_WORKER_OWNER_ID,
    DEFAULT_WORKFLOW_CALL_POLL_INTERVAL_MS, DEFAULT_WORKFLOW_COMPILER_CAPACITY,
    EngineRuntimeConfig, MAX_QUEUE_CAPACITY, MAX_SINK_TIMEOUT_MS,
    MAX_TRACE_SAMPLE_RATE_BASIS_POINTS, MIN_SINK_TIMEOUT_MS, RuntimeConfigError,
};
use crate::contracts::ports::{
    DEFAULT_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD, DEFAULT_BATCH_RECOVERY_MAX_EXECUTIONS,
    DEFAULT_BATCH_RECOVERY_MAX_IN_FLIGHT, DEFAULT_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE,
    DEFAULT_BATCH_RECOVERY_PREVIEW_TTL_SECONDS, DEFAULT_BATCH_RECOVERY_RATE_PER_SECOND,
    DEFAULT_VISIBILITY_ENABLED, DEFAULT_VISIBILITY_LAG_THRESHOLD_MS,
    DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES, DEFAULT_VISIBILITY_MAX_ATTRIBUTES,
    DEFAULT_VISIBILITY_MAX_CARDINALITY, DEFAULT_VISIBILITY_QUERY_RATE_PER_MINUTE,
    DEFAULT_VISIBILITY_REBUILD_RATE, MAX_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD,
    MAX_BATCH_RECOVERY_MAX_EXECUTIONS, MAX_BATCH_RECOVERY_MAX_IN_FLIGHT,
    MAX_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE, MAX_BATCH_RECOVERY_PREVIEW_TTL_SECONDS,
    MAX_BATCH_RECOVERY_RATE_PER_SECOND, MAX_VISIBILITY_ATTRIBUTE_BYTES, MAX_VISIBILITY_ATTRIBUTES,
    MAX_VISIBILITY_CARDINALITY, MAX_VISIBILITY_LAG_THRESHOLD_MS, MAX_VISIBILITY_QUERY_PAGE_SIZE,
    MAX_VISIBILITY_QUERY_RATE_PER_MINUTE, MAX_VISIBILITY_QUERY_TERMS, MAX_VISIBILITY_REBUILD_RATE,
};
use crate::contracts::ports::{HOST_CONNECTOR_CEILING_DESCRIPTORS, HostConnectorCeilingClass};
use crate::contracts::telemetry::{DEFAULT_MAX_WORKFLOW_LABELS, MAX_WORKFLOW_LABELS};
use crate::domain::runtime::ChangeClass;
use crate::domain::state::{
    DEFAULT_ARCHIVE_CHUNK_BYTES, DEFAULT_ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE,
    DEFAULT_ARCHIVE_MAX_BYTES, DEFAULT_ARCHIVE_MAX_CONCURRENT,
    DEFAULT_ARCHIVE_MAX_CONCURRENT_PER_SCOPE, DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S,
    DEFAULT_PUBLICATION_TERMINAL_RETENTION_S, MAX_ARCHIVE_CHUNK_BYTES,
};
use crate::domain::workflow::{DEFAULT_MAX_TIMER_MS, MAX_TIMER_MS};
use crate::operational_limits_impl::{
    DEFAULT_MAX_BATCH_REQUESTS, DEFAULT_MAX_CONCURRENT_STREAMS, DEFAULT_MAX_CONTROL_PAGE_SIZE,
    DEFAULT_MAX_CONTROL_RECEIPTS, DEFAULT_MAX_INFLIGHT_MESSAGES_PER_SCOPE,
    DEFAULT_MAX_INFLIGHT_MESSAGES_PER_WORKFLOW, DEFAULT_MAX_NODE_TEST_SESSIONS,
    DEFAULT_MAX_REQUEST_BYTES, DEFAULT_MAX_RESULT_SESSIONS,
    DEFAULT_PROMISE_CALLBACK_MAX_DEADLINE_MS, DEFAULT_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES,
    DEFAULT_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE, DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION,
    DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE, DEFAULT_PROMISE_MAX_TTL_MS,
    DEFAULT_SCHEDULE_BACKFILL_OCCURRENCES, DEFAULT_SCHEDULE_BACKFILL_RANGE_MS,
    DEFAULT_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE, DEFAULT_SERVER_BODY_READ_TIMEOUT_MS,
    DEFAULT_SERVER_CONCURRENCY_PER_CONNECTION, DEFAULT_SERVER_HEADER_READ_TIMEOUT_MS,
    DEFAULT_SERVER_HTTP2_KEEPALIVE_S, DEFAULT_SERVER_HTTP2_KEEPALIVE_TIMEOUT_S,
    DEFAULT_SERVER_HTTP2_MAX_CONCURRENT_STREAMS, DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES,
    DEFAULT_SERVER_TCP_KEEPALIVE_S, DEFAULT_TERMINAL_MONITOR_MAX_FAILURES,
    DEFAULT_TERMINAL_MONITOR_RETRY_INITIAL_MS, DEFAULT_TERMINAL_MONITOR_RETRY_MAX_MS,
    DEFAULT_WATCH_POLL_INTERVAL_MS, MAX_PROMISE_CALLBACK_MAX_DEADLINE_MS,
    MAX_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES, MAX_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE,
    MAX_PROMISE_MAX_TTL_MS, MAX_SCHEDULE_BACKFILL_OCCURRENCES, MAX_SCHEDULE_BACKFILL_RANGE_MS,
    MAX_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE,
};
pub const MAX_RUNTIME_WORKER_CONCURRENCY: usize = 4096;
pub const MAX_RUNTIME_IN_FLIGHT_ACTIVATIONS: usize = 16_384;
pub const MAX_RUNTIME_CACHE_CAPACITY: usize = 4096;
pub const MAX_RUNTIME_CAS_ATTEMPTS: usize = 64;
pub const MAX_RUNTIME_DURATION_MS: u64 = 86_400_000;

/// Whether a runtime configuration reload may change a key while the Host runs.
///
/// A `StartupOnly` key keeps its active value on reload; the requested change is reported as
/// pending restart instead of rejecting the snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutability {
    Dynamic,
    StartupOnly,
}

impl Mutability {
    /// Returns the value of the `x-flektor-mutability` schema annotation.
    #[must_use]
    pub const fn schema_annotation(self) -> &'static str {
        match self {
            Self::Dynamic => "dynamic",
            Self::StartupOnly => "startupOnly",
        }
    }
}

/// Inclusive bounds `[min, max]` of a configuration value.
///
/// Every bounded key has a finite maximum; there is no unbounded form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfigRange<T> {
    min: T,
    max: T,
}

impl<T: Copy> ConfigRange<T> {
    #[must_use]
    pub const fn new(min: T, max: T) -> Self {
        Self { min, max }
    }

    #[must_use]
    pub const fn min(&self) -> T {
        self.min
    }

    #[must_use]
    pub const fn max(&self) -> T {
        self.max
    }
}

impl<T: Copy + PartialOrd + Display> ConfigRange<T> {
    #[must_use]
    pub fn contains(&self, value: T) -> bool {
        self.min <= value && value <= self.max
    }

    /// Rejects `value` outside the range with an error that names `field` and the bounds but
    /// never echoes the rejected value.
    pub fn check(&self, field: &'static str, value: T) -> Result<(), RuntimeConfigError> {
        if self.contains(value) {
            Ok(())
        } else {
            Err(RuntimeConfigError::OutOfRange {
                field,
                bounds: format!("[{}, {}]", self.min, self.max),
            })
        }
    }
}

/// Value shape of a registry key.
///
/// `Section` keys are objects whose invariants belong to their owning type (placement, limits,
/// retention, and similar policies) and are validated by that type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyKind {
    Integer(ConfigRange<u64>),
    Boolean,
    Text { min_len: usize },
    OptionalText { min_len: usize },
    Collection,
    Section,
}

/// Effective default of a registry key; `TypeDefault` delegates to the owning type's `Default`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefaultSource {
    Integer(u64),
    Boolean(bool),
    Text(&'static str),
    TypeDefault,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConstantClass {
    Operational,
    PolicyDefault,
    SafetyCeiling,
}

impl ConstantClass {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Operational => "A",
            Self::PolicyDefault => "B",
            Self::SafetyCeiling => "D",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PerfType {
    ResourceProtection,
    Throughput,
    Time,
    CacheCapacity,
    Batching,
    Observability,
    Semantics,
}

impl PerfType {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ResourceProtection => "T1",
            Self::Throughput => "T2",
            Self::Time => "T3",
            Self::CacheCapacity => "T4",
            Self::Batching => "T5",
            Self::Observability => "T6",
            Self::Semantics => "T7",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutonomyLevel {
    Startup,
    Reloadable,
    Adaptive,
}

impl AutonomyLevel {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Startup => "startup",
            Self::Reloadable => "reloadable",
            Self::Adaptive => "adaptive",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdaptiveSpec {
    pub min: u64,
    pub max: u64,
    pub signal: &'static str,
    pub cooldown_ms: u64,
    pub kill_switch: &'static str,
}

impl AdaptiveSpec {
    #[must_use]
    pub const fn is_complete(self) -> bool {
        self.min <= self.max
            && !self.signal.is_empty()
            && self.cooldown_ms > 0
            && !self.kill_switch.is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeConfigMetadata {
    pub class: ConstantClass,
    pub perf_type: PerfType,
    pub level: AutonomyLevel,
    pub formula: Option<&'static str>,
    pub invariants: &'static [&'static str],
    pub adaptive: Option<AdaptiveSpec>,
    pub process_scoped: bool,
}

impl RuntimeConfigMetadata {
    #[must_use]
    pub const fn new(class: ConstantClass, perf_type: PerfType, level: AutonomyLevel) -> Self {
        Self {
            class,
            perf_type,
            level,
            formula: None,
            invariants: &[],
            adaptive: None,
            process_scoped: false,
        }
    }

    #[must_use]
    pub const fn with_formula(mut self, formula: &'static str) -> Self {
        self.formula = Some(formula);
        self
    }

    #[must_use]
    pub const fn with_invariants(mut self, invariants: &'static [&'static str]) -> Self {
        self.invariants = invariants;
        self
    }

    #[must_use]
    pub const fn with_adaptive(mut self, adaptive: AdaptiveSpec) -> Self {
        self.adaptive = Some(adaptive);
        self
    }

    #[must_use]
    pub const fn with_process_scope(mut self) -> Self {
        self.process_scoped = true;
        self
    }
}

/// One entry of the runtime configuration registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeConfigKey {
    pub path: &'static str,
    pub change_class: ChangeClass,
    pub host_options_path: Option<&'static str>,
    pub mutability: Mutability,
    pub kind: KeyKind,
    pub default_source: DefaultSource,
    /// When false, the effective-config view omits this key.
    pub exposable: bool,
    pub class: ConstantClass,
    pub perf_type: PerfType,
    pub level: AutonomyLevel,
    pub formula: Option<&'static str>,
    pub invariants: &'static [&'static str],
    pub adaptive: Option<AdaptiveSpec>,
    pub process_scoped: bool,
}

impl RuntimeConfigKey {
    #[must_use]
    pub const fn new(
        path: &'static str,
        change_class: ChangeClass,
        mutability: Mutability,
        kind: KeyKind,
        default_source: DefaultSource,
        metadata: RuntimeConfigMetadata,
    ) -> Self {
        Self {
            path,
            change_class,
            host_options_path: None,
            mutability,
            kind,
            default_source,
            exposable: true,
            class: metadata.class,
            perf_type: metadata.perf_type,
            level: metadata.level,
            formula: metadata.formula,
            invariants: metadata.invariants,
            adaptive: metadata.adaptive,
            process_scoped: metadata.process_scoped,
        }
    }

    /// Marks a key as omitted from the effective-config view.
    #[must_use]
    pub const fn with_exposable(mut self, exposable: bool) -> Self {
        self.exposable = exposable;
        self
    }

    #[must_use]
    pub const fn with_host_options_path(mut self, path: &'static str) -> Self {
        self.host_options_path = Some(path);
        self
    }

    #[must_use]
    pub const fn is_startup_only(&self) -> bool {
        matches!(self.mutability, Mutability::StartupOnly)
    }

    #[must_use]
    pub const fn change_class(&self) -> ChangeClass {
        self.change_class
    }

    /// Checks the bounds this key owns; non-integer kinds are validated by their owning type.
    pub fn check(&self, config: &EngineRuntimeConfig) -> Result<(), RuntimeConfigError> {
        match (self.kind, config.integer_at(self.path)) {
            (KeyKind::Integer(range), Some(value)) => range.check(self.path, value),
            _ => Ok(()),
        }
    }
}

/// Catalog of every key of [`EngineRuntimeConfig`].
pub struct RuntimeConfigRegistry;

impl RuntimeConfigRegistry {
    #[must_use]
    pub fn keys() -> &'static [RuntimeConfigKey] {
        static KEYS: OnceLock<Vec<RuntimeConfigKey>> = OnceLock::new();
        KEYS.get_or_init(|| {
            let mut keys = BASE_KEYS.to_vec();
            keys.extend(HOST_CONNECTOR_CEILING_DESCRIPTORS.iter().map(|descriptor| {
                let startup_only = matches!(descriptor.change_class(), ChangeClass::Restart);
                let (mutability, level) = if startup_only {
                    (Mutability::StartupOnly, AutonomyLevel::Startup)
                } else {
                    (Mutability::Dynamic, AutonomyLevel::Reloadable)
                };
                let perf_type = match descriptor.class() {
                    HostConnectorCeilingClass::Time => PerfType::Time,
                    HostConnectorCeilingClass::ResourceProtection => PerfType::ResourceProtection,
                };
                RuntimeConfigKey::new(
                    descriptor.path(),
                    descriptor.change_class(),
                    mutability,
                    KeyKind::Integer(ConfigRange::new(descriptor.minimum(), descriptor.maximum())),
                    DefaultSource::Integer(descriptor.default()),
                    RuntimeConfigMetadata::new(ConstantClass::SafetyCeiling, perf_type, level),
                )
            }));
            keys
        })
    }

    #[must_use]
    pub fn get(path: &str) -> Option<&'static RuntimeConfigKey> {
        Self::keys().iter().find(|key| key.path == path)
    }

    #[must_use]
    pub fn get_host_options(path: &str) -> Option<&'static RuntimeConfigKey> {
        Self::keys()
            .iter()
            .find(|key| key.host_options_path.unwrap_or(key.path) == path)
    }

    pub fn startup_only() -> impl Iterator<Item = &'static str> {
        Self::keys()
            .iter()
            .filter(|key| key.is_startup_only())
            .map(|key| key.path)
    }

    pub fn process_scoped() -> impl Iterator<Item = &'static str> {
        Self::keys()
            .iter()
            .filter(|key| key.process_scoped)
            .map(|key| key.path)
    }

    /// Checks every registered bound before any structural rule, so an out-of-range value is
    /// always reported against its own key.
    pub fn validate(config: &EngineRuntimeConfig) -> Result<(), RuntimeConfigError> {
        Self::keys().iter().try_for_each(|key| key.check(config))
    }
}

const WORKER_CONCURRENCY: ConfigRange<u64> =
    ConfigRange::new(1, MAX_RUNTIME_WORKER_CONCURRENCY as u64);
const MAX_IN_FLIGHT_ACTIVATIONS: ConfigRange<u64> =
    ConfigRange::new(1, MAX_RUNTIME_IN_FLIGHT_ACTIVATIONS as u64);
const MAX_IN_FLIGHT_EXECUTIONS: ConfigRange<u64> = ConfigRange::new(1, 1_000_000);
const RETAINED_PAYLOAD_BYTES: ConfigRange<u64> = ConfigRange::new(1, 9_007_199_254_740_991);
const QUEUE_CAPACITY: ConfigRange<u64> = ConfigRange::new(1_025, MAX_QUEUE_CAPACITY as u64);
const CLAIM_LEASE_MS: ConfigRange<u64> = ConfigRange::new(1_000, 3_600_000);
const DELIVERY_RETRY_DELAY_MS: ConfigRange<u64> = ConfigRange::new(1, 60_000);
const SHUTDOWN_GRACE_MS: ConfigRange<u64> = ConfigRange::new(1, 300_000);
const IDLE_RECEIVE_WAIT_MS: ConfigRange<u64> = ConfigRange::new(1, 1_000);
const RECEIVE_BATCH_SIZE: ConfigRange<u64> = ConfigRange::new(1, 256);
const MAX_JOB_WAIT_MS: ConfigRange<u64> = ConfigRange::new(1, 60_000);
const WORKFLOW_CALL_POLL_INTERVAL_MS: ConfigRange<u64> = ConfigRange::new(1, 60_000);
const EVENT_DISPATCH_LIMIT: ConfigRange<u64> = ConfigRange::new(1, 1_024);
const OUTBOX_SWEEP_INTERVAL_MS: ConfigRange<u64> = ConfigRange::new(10, 60_000);
const CACHE_CAPACITY: ConfigRange<u64> = ConfigRange::new(1, MAX_RUNTIME_CACHE_CAPACITY as u64);
const CAS_ATTEMPTS: ConfigRange<u64> = ConfigRange::new(1, MAX_RUNTIME_CAS_ATTEMPTS as u64);
const CAS_DELAY_MS: ConfigRange<u64> = ConfigRange::new(1, 60_000);
const SAMPLE_RATE_BASIS_POINTS: ConfigRange<u64> =
    ConfigRange::new(0, MAX_TRACE_SAMPLE_RATE_BASIS_POINTS as u64);
const CONNECTOR_IDEMPOTENCY_S: ConfigRange<u64> = ConfigRange::new(3_600, 7_776_000);
const PUBLICATION_TERMINAL_S: ConfigRange<u64> = ConfigRange::new(3_600, 2_592_000);
const ARCHIVE_AFTER_S: ConfigRange<u64> = ConfigRange::new(0, 31_536_000);
const ARCHIVE_CHUNK_BYTES: ConfigRange<u64> = ConfigRange::new(1, MAX_ARCHIVE_CHUNK_BYTES as u64);
const ARCHIVE_MAX_BYTES: ConfigRange<u64> = ConfigRange::new(1, DEFAULT_ARCHIVE_MAX_BYTES);
const ARCHIVE_MAX_CONCURRENT: ConfigRange<u64> = ConfigRange::new(1, 256);
const ARCHIVE_MAX_CONCURRENT_PER_SCOPE: ConfigRange<u64> = ConfigRange::new(1, 64);
const ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE: ConfigRange<u64> = ConfigRange::new(1, 10_000);
const CONTROL_PAGE_SIZE: ConfigRange<u64> = ConfigRange::new(1, 1_024);
const CONCURRENT_STREAMS: ConfigRange<u64> = ConfigRange::new(1, 4_096);
const LISTENER_CONNECTIONS: ConfigRange<u64> = ConfigRange::new(1, 65_536);
const BATCH_REQUESTS: ConfigRange<u64> = ConfigRange::new(1, 10_000);
const REQUEST_BYTES: ConfigRange<u64> = ConfigRange::new(65_536, 67_108_864);
const INFLIGHT_PER_WORKFLOW: ConfigRange<u64> = ConfigRange::new(1, 4_096);
const INFLIGHT_PER_SCOPE: ConfigRange<u64> = ConfigRange::new(1, 65_536);
const SESSION_CAPACITY: ConfigRange<u64> = ConfigRange::new(16, 1_000_000);
const WATCH_POLL_MS: ConfigRange<u64> = ConfigRange::new(10, 5_000);
const MONITOR_FAILURES: ConfigRange<u64> = ConfigRange::new(1, 100);
const MONITOR_INITIAL_MS: ConfigRange<u64> = ConfigRange::new(1, 10_000);
const MONITOR_MAX_MS: ConfigRange<u64> = ConfigRange::new(1, 60_000);
const PROMISE_TTL_MS: ConfigRange<u64> = ConfigRange::new(1, MAX_PROMISE_MAX_TTL_MS);
const WORKFLOW_TIMER_MS: ConfigRange<u64> = ConfigRange::new(1, MAX_TIMER_MS);
const PROMISE_PENDING_PER_EXECUTION: ConfigRange<u64> =
    ConfigRange::new(1, DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION);
const PROMISE_PENDING_PER_SCOPE: ConfigRange<u64> =
    ConfigRange::new(1, DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE);
const PROMISE_CALLBACK_PAYLOAD_BYTES: ConfigRange<u64> =
    ConfigRange::new(1, MAX_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES);
const PROMISE_CALLBACK_REQUESTS_PER_MINUTE: ConfigRange<u64> =
    ConfigRange::new(1, MAX_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE);
const PROMISE_CALLBACK_DEADLINE_MS: ConfigRange<u64> =
    ConfigRange::new(1, MAX_PROMISE_CALLBACK_MAX_DEADLINE_MS);
const SCHEDULE_BACKFILL_RANGE_MS: ConfigRange<u64> =
    ConfigRange::new(1, MAX_SCHEDULE_BACKFILL_RANGE_MS);
const SCHEDULE_BACKFILL_OCCURRENCES: ConfigRange<u64> =
    ConfigRange::new(1, MAX_SCHEDULE_BACKFILL_OCCURRENCES);
const SCHEDULE_CONCURRENT_BACKFILLS: ConfigRange<u64> =
    ConfigRange::new(1, MAX_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE);
const WORKFLOW_LABELS: ConfigRange<u64> = ConfigRange::new(1, MAX_WORKFLOW_LABELS as u64);
const PLACEMENT_STALE_AFTER_MS: ConfigRange<u64> = ConfigRange::new(1, MAX_RUNTIME_DURATION_MS);
const WORKER_SLOTS: ConfigRange<u64> = ConfigRange::new(1, MAX_RUNTIME_WORKER_CONCURRENCY as u64);
const SINK_TIMEOUT_MS: ConfigRange<u64> =
    ConfigRange::new(MIN_SINK_TIMEOUT_MS, MAX_SINK_TIMEOUT_MS);
const AUDIT_TIMEOUT_MS: ConfigRange<u64> = ConfigRange::new(10, 60_000);
const AUDIT_MAX_ATTEMPTS: ConfigRange<u64> = ConfigRange::new(1, 10);
const AUDIT_MAX_IN_FLIGHT: ConfigRange<u64> = ConfigRange::new(1, 4_096);
const SERVER_CONNECTION_CONCURRENCY: ConfigRange<u64> = ConfigRange::new(1, 4_096);
const SERVER_HTTP2_STREAMS: ConfigRange<u64> = ConfigRange::new(1, 4_096);
const SERVER_STREAM_CHUNK_BYTES: ConfigRange<u64> =
    ConfigRange::new(1_024, DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES);
const SERVER_KEEPALIVE_S: ConfigRange<u64> = ConfigRange::new(1, 3_600);
const SERVER_TIMEOUT_MS: ConfigRange<u64> = ConfigRange::new(1, 300_000);
const VISIBILITY_LAG_THRESHOLD_MS: ConfigRange<u64> =
    ConfigRange::new(1, MAX_VISIBILITY_LAG_THRESHOLD_MS);
const VISIBILITY_REBUILD_RATE: ConfigRange<u64> =
    ConfigRange::new(1, MAX_VISIBILITY_REBUILD_RATE as u64);
const VISIBILITY_MAX_ATTRIBUTES: ConfigRange<u64> =
    ConfigRange::new(1, MAX_VISIBILITY_ATTRIBUTES as u64);
const VISIBILITY_MAX_ATTRIBUTE_BYTES: ConfigRange<u64> =
    ConfigRange::new(1, MAX_VISIBILITY_ATTRIBUTE_BYTES as u64);
const VISIBILITY_MAX_CARDINALITY: ConfigRange<u64> =
    ConfigRange::new(1, MAX_VISIBILITY_CARDINALITY as u64);
const VISIBILITY_QUERY_RATE_PER_MINUTE: ConfigRange<u64> =
    ConfigRange::new(1, MAX_VISIBILITY_QUERY_RATE_PER_MINUTE as u64);
const VISIBILITY_QUERY_MAX_PAGE_SIZE: ConfigRange<u64> =
    ConfigRange::new(1, MAX_VISIBILITY_QUERY_PAGE_SIZE as u64);
const VISIBILITY_QUERY_MAX_TERMS: ConfigRange<u64> =
    ConfigRange::new(1, MAX_VISIBILITY_QUERY_TERMS as u64);
const RECOVERY_MAX_BATCH_EXECUTIONS: ConfigRange<u64> =
    ConfigRange::new(1, MAX_BATCH_RECOVERY_MAX_EXECUTIONS as u64);
const RECOVERY_PREVIEW_TTL_SECONDS: ConfigRange<u64> =
    ConfigRange::new(1, MAX_BATCH_RECOVERY_PREVIEW_TTL_SECONDS);
const RECOVERY_MAX_PREVIEWS_PER_SCOPE: ConfigRange<u64> =
    ConfigRange::new(1, MAX_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE as u64);
const RECOVERY_MAX_IN_FLIGHT: ConfigRange<u64> =
    ConfigRange::new(1, MAX_BATCH_RECOVERY_MAX_IN_FLIGHT as u64);
const RECOVERY_RATE_PER_SECOND: ConfigRange<u64> =
    ConfigRange::new(1, MAX_BATCH_RECOVERY_RATE_PER_SECOND as u64);
const RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD: ConfigRange<u64> =
    ConfigRange::new(1, MAX_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD as u64);

static BASE_KEYS: &[RuntimeConfigKey] = &[
    RuntimeConfigKey::new(
        "executions",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "executions.maxInFlight",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(MAX_IN_FLIGHT_EXECUTIONS),
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("executions.maxInFlight"),
    RuntimeConfigKey::new(
        "dependencies",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Reloadable,
        ),
    ),
    RuntimeConfigKey::new(
        "queue.capacity",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(QUEUE_CAPACITY),
        DefaultSource::Integer(DEFAULT_QUEUE_CAPACITY as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("queue.capacity"),
    RuntimeConfigKey::new(
        "worker.concurrency",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(WORKER_CONCURRENCY),
        DefaultSource::Integer(DEFAULT_WORKER_CONCURRENCY as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Reloadable,
        )
        .with_formula("little_law_poisson_margin"),
    )
    .with_host_options_path("worker.concurrency"),
    RuntimeConfigKey::new(
        "worker.maxInFlightActivations",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(MAX_IN_FLIGHT_ACTIVATIONS),
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Reloadable,
        )
        .with_invariants(&["worker.maxInFlightActivations >= worker.concurrency"]),
    )
    .with_host_options_path("worker.maxInFlightActivations"),
    RuntimeConfigKey::new(
        "worker.ownerId",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Text { min_len: 1 },
        DefaultSource::Text(DEFAULT_WORKER_OWNER_ID),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "worker.claimLeaseMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(CLAIM_LEASE_MS),
        DefaultSource::Integer(DEFAULT_CLAIM_LEASE_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        )
        .with_formula("claim_lease_rtt_margin"),
    )
    .with_host_options_path("worker.claimLeaseMs"),
    RuntimeConfigKey::new(
        "worker.deliveryRetryDelayMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(DELIVERY_RETRY_DELAY_MS),
        DefaultSource::Integer(DEFAULT_DELIVERY_RETRY_DELAY_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("worker.deliveryRetryDelayMs"),
    RuntimeConfigKey::new(
        "worker.shutdownGraceMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(SHUTDOWN_GRACE_MS),
        DefaultSource::Integer(DEFAULT_SHUTDOWN_GRACE_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("worker.shutdownGraceMs"),
    RuntimeConfigKey::new(
        "worker.idleReceiveWaitMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(IDLE_RECEIVE_WAIT_MS),
        DefaultSource::Integer(DEFAULT_IDLE_RECEIVE_WAIT_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        )
        .with_formula("idle_wait_latency_budget"),
    )
    .with_host_options_path("worker.idleReceiveWaitMs"),
    RuntimeConfigKey::new(
        "worker.receiveBatchSize",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(RECEIVE_BATCH_SIZE),
        DefaultSource::Integer(DEFAULT_RECEIVE_BATCH_SIZE as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Batching,
            AutonomyLevel::Startup,
        )
        .with_formula("batch_amortization_latency_bound"),
    )
    .with_host_options_path("worker.receiveBatchSize"),
    RuntimeConfigKey::new(
        "worker.maxJobWaitMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(MAX_JOB_WAIT_MS),
        DefaultSource::Integer(DEFAULT_MAX_JOB_WAIT_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("worker.maxJobWaitMs"),
    RuntimeConfigKey::new(
        "workflowCallPollIntervalMs",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(WORKFLOW_CALL_POLL_INTERVAL_MS),
        DefaultSource::Integer(DEFAULT_WORKFLOW_CALL_POLL_INTERVAL_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("workflowCallPollIntervalMs"),
    RuntimeConfigKey::new(
        "worker.eventDispatchLimit",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(EVENT_DISPATCH_LIMIT),
        DefaultSource::Integer(DEFAULT_EVENT_DISPATCH_LIMIT as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Batching,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("worker.eventDispatchLimit"),
    RuntimeConfigKey::new(
        "worker.outboxSweepIntervalMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(OUTBOX_SWEEP_INTERVAL_MS),
        DefaultSource::Integer(DEFAULT_OUTBOX_SWEEP_INTERVAL_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("worker.outboxSweepIntervalMs"),
    RuntimeConfigKey::new(
        "worker.labels",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Collection,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "worker.capabilities",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Collection,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "worker.capacityClass",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Text { min_len: 1 },
        DefaultSource::Text(DEFAULT_CAPACITY_CLASS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "worker.protocolRange",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "worker.scopes",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Collection,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "placement.enforcement",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Text { min_len: 1 },
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "placement.staleAfterMs",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(PLACEMENT_STALE_AFTER_MS),
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "placement.maxWorkerSlots",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(WORKER_SLOTS),
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "blobOffload",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "limits.maxTimerMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(WORKFLOW_TIMER_MS),
        DefaultSource::Integer(DEFAULT_MAX_TIMER_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("limits.maxTimerMs"),
    RuntimeConfigKey::new(
        "workflowCompilerCapacity",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(CACHE_CAPACITY),
        DefaultSource::Integer(DEFAULT_WORKFLOW_COMPILER_CAPACITY as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::CacheCapacity,
            AutonomyLevel::Reloadable,
        )
        .with_formula("distinct_workflow_cache_floor")
        .with_process_scope(),
    )
    .with_host_options_path("caches.workflowCompilerCapacity"),
    RuntimeConfigKey::new(
        "validatedDocumentCapacity",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(CACHE_CAPACITY),
        DefaultSource::Integer(DEFAULT_VALIDATED_DOCUMENT_CAPACITY as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::CacheCapacity,
            AutonomyLevel::Reloadable,
        )
        .with_formula("distinct_workflow_cache_floor")
        .with_process_scope(),
    )
    .with_host_options_path("caches.validatedDocumentCapacity"),
    RuntimeConfigKey::new(
        "redactionPlanCapacity",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(CACHE_CAPACITY),
        DefaultSource::Integer(DEFAULT_REDACTION_PLAN_CAPACITY as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::CacheCapacity,
            AutonomyLevel::Reloadable,
        )
        .with_process_scope(),
    )
    .with_host_options_path("caches.redactionPlanCapacity"),
    RuntimeConfigKey::new(
        "casRetryPolicy.maxAttempts",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(CAS_ATTEMPTS),
        DefaultSource::Integer(DEFAULT_CAS_MAX_ATTEMPTS as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Reloadable,
        )
        .with_formula("conflict_failure_budget")
        .with_process_scope(),
    )
    .with_host_options_path("casRetry.maxAttempts"),
    RuntimeConfigKey::new(
        "casRetryPolicy.baseDelayMs",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(CAS_DELAY_MS),
        DefaultSource::Integer(DEFAULT_CAS_BASE_DELAY_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Reloadable,
        )
        .with_invariants(&["casRetry.baseDelayMs <= casRetry.maxDelayMs"])
        .with_process_scope(),
    )
    .with_host_options_path("casRetry.baseDelayMs"),
    RuntimeConfigKey::new(
        "casRetryPolicy.maxDelayMs",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(CAS_DELAY_MS),
        DefaultSource::Integer(DEFAULT_CAS_MAX_DELAY_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Reloadable,
        )
        .with_invariants(&["casRetry.baseDelayMs <= casRetry.maxDelayMs"])
        .with_process_scope(),
    )
    .with_host_options_path("casRetry.maxDelayMs"),
    RuntimeConfigKey::new(
        "allowNodeTerminate",
        ChangeClass::NewStarts,
        Mutability::StartupOnly,
        KeyKind::Boolean,
        DefaultSource::Boolean(false),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "limits",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "limits.retainedPayloadBytes",
        ChangeClass::NewStarts,
        Mutability::StartupOnly,
        KeyKind::Integer(RETAINED_PAYLOAD_BYTES),
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("limits.retainedPayloadBytes"),
    RuntimeConfigKey::new(
        "retention.result",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.journal",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.snapshots",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.idempotency",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.metadata",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.sharedState",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.sharedStatePermanent",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Boolean,
        DefaultSource::Boolean(false),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.connectorIdempotencyS",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(CONNECTOR_IDEMPOTENCY_S),
        DefaultSource::Integer(DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.publicationTerminalS",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(PUBLICATION_TERMINAL_S),
        DefaultSource::Integer(DEFAULT_PUBLICATION_TERMINAL_RETENTION_S),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.archive.enabled",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Boolean,
        DefaultSource::Boolean(false),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.archive.archiveAfterS",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(ARCHIVE_AFTER_S),
        DefaultSource::Integer(0),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.archive.chunkBytes",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(ARCHIVE_CHUNK_BYTES),
        DefaultSource::Integer(DEFAULT_ARCHIVE_CHUNK_BYTES as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.archive.maxBytes",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(ARCHIVE_MAX_BYTES),
        DefaultSource::Integer(DEFAULT_ARCHIVE_MAX_BYTES),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.archive.maxConcurrent",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(ARCHIVE_MAX_CONCURRENT),
        DefaultSource::Integer(DEFAULT_ARCHIVE_MAX_CONCURRENT as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.archive.maxConcurrentPerScope",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(ARCHIVE_MAX_CONCURRENT_PER_SCOPE),
        DefaultSource::Integer(DEFAULT_ARCHIVE_MAX_CONCURRENT_PER_SCOPE as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "retention.archive.exportsPerScopePerMinute",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE),
        DefaultSource::Integer(DEFAULT_ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.enabled",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Boolean,
        DefaultSource::Boolean(DEFAULT_VISIBILITY_ENABLED),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.lagThresholdMs",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(VISIBILITY_LAG_THRESHOLD_MS),
        DefaultSource::Integer(DEFAULT_VISIBILITY_LAG_THRESHOLD_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.rebuildRatePerSecond",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(VISIBILITY_REBUILD_RATE),
        DefaultSource::Integer(DEFAULT_VISIBILITY_REBUILD_RATE as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.maxAttributes",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(VISIBILITY_MAX_ATTRIBUTES),
        DefaultSource::Integer(DEFAULT_VISIBILITY_MAX_ATTRIBUTES as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.maxAttributeBytes",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(VISIBILITY_MAX_ATTRIBUTE_BYTES),
        DefaultSource::Integer(DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.maxCardinality",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(VISIBILITY_MAX_CARDINALITY),
        DefaultSource::Integer(DEFAULT_VISIBILITY_MAX_CARDINALITY as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.queryRatePerMinute",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(VISIBILITY_QUERY_RATE_PER_MINUTE),
        DefaultSource::Integer(DEFAULT_VISIBILITY_QUERY_RATE_PER_MINUTE as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.queryMaxPageSize",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(VISIBILITY_QUERY_MAX_PAGE_SIZE),
        DefaultSource::Integer(MAX_VISIBILITY_QUERY_PAGE_SIZE as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "visibility.queryMaxTerms",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(VISIBILITY_QUERY_MAX_TERMS),
        DefaultSource::Integer(MAX_VISIBILITY_QUERY_TERMS as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "recovery.maxBatchExecutions",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(RECOVERY_MAX_BATCH_EXECUTIONS),
        DefaultSource::Integer(DEFAULT_BATCH_RECOVERY_MAX_EXECUTIONS as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "recovery.previewTtlSeconds",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(RECOVERY_PREVIEW_TTL_SECONDS),
        DefaultSource::Integer(DEFAULT_BATCH_RECOVERY_PREVIEW_TTL_SECONDS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "recovery.maxPreviewsPerScope",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(RECOVERY_MAX_PREVIEWS_PER_SCOPE),
        DefaultSource::Integer(DEFAULT_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "recovery.maxInFlight",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(RECOVERY_MAX_IN_FLIGHT),
        DefaultSource::Integer(DEFAULT_BATCH_RECOVERY_MAX_IN_FLIGHT as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "recovery.ratePerSecond",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(RECOVERY_RATE_PER_SECOND),
        DefaultSource::Integer(DEFAULT_BATCH_RECOVERY_RATE_PER_SECOND as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "recovery.consecutiveFailureThreshold",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD),
        DefaultSource::Integer(DEFAULT_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Semantics,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "decisionTrace",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "decisionBudget",
        ChangeClass::NewStarts,
        Mutability::StartupOnly,
        KeyKind::Section,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "telemetry.spans.enabled",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Boolean,
        DefaultSource::Boolean(false),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.spans.enabled"),
    RuntimeConfigKey::new(
        "telemetry.spans.sampleRateBasisPoints",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(SAMPLE_RATE_BASIS_POINTS),
        DefaultSource::Integer(MAX_TRACE_SAMPLE_RATE_BASIS_POINTS as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        )
        .with_formula("telemetry_overhead_budget"),
    )
    .with_host_options_path("observability.spans.sampleRateBasisPoints"),
    RuntimeConfigKey::new(
        "observability.metrics.intervalMs",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(ConfigRange::new(1, 86400000)),
        DefaultSource::Integer(15_000),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("observability.metrics.intervalMs"),
    RuntimeConfigKey::new(
        "observability.metrics.maxSeries",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Integer(ConfigRange::new(1, 10000)),
        DefaultSource::Integer(10_000),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("observability.metrics.maxSeries"),
    RuntimeConfigKey::new(
        "observability.metrics.bucketProfiles",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Collection,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("observability.metrics.bucketProfiles"),
    RuntimeConfigKey::new(
        "observability.metrics.views",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Collection,
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("observability.metrics.views"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.enabled",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Boolean,
        DefaultSource::Boolean(true),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.enabled"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.maxMetricsPerWorkflow",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(ConfigRange::new(1, 1000000)),
        DefaultSource::Integer(32),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.maxMetricsPerWorkflow"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.maxDimensionsPerMetric",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(ConfigRange::new(1, 1000000)),
        DefaultSource::Integer(4),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.maxDimensionsPerMetric"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.maxValuesPerDimension",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(ConfigRange::new(1, 1000000)),
        DefaultSource::Integer(50),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.maxValuesPerDimension"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.maxNodeLabelsPerWorkflow",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(ConfigRange::new(1, 1000000)),
        DefaultSource::Integer(32),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.maxNodeLabelsPerWorkflow"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.maxBucketBoundaries",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(ConfigRange::new(1, 1000000)),
        DefaultSource::Integer(32),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.maxBucketBoundaries"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.maxSeriesPerWorkflow",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Integer(ConfigRange::new(1, 1000000)),
        DefaultSource::Integer(5_000),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.maxSeriesPerWorkflow"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.openValues",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Text { min_len: 1 },
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.openValues"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.onExceed",
        ChangeClass::Immediate,
        Mutability::Dynamic,
        KeyKind::Text { min_len: 1 },
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Reloadable,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.onExceed"),
    RuntimeConfigKey::new(
        "observability.metrics.workflow.customPrefix",
        ChangeClass::Restart,
        Mutability::StartupOnly,
        KeyKind::Text { min_len: 1 },
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("observability.metrics.workflow.customPrefix"),
    RuntimeConfigKey::new(
        "observability.maxWorkflowLabels",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(WORKFLOW_LABELS),
        DefaultSource::Integer(DEFAULT_MAX_WORKFLOW_LABELS as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "observability.sinkTimeoutMs",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(SINK_TIMEOUT_MS),
        DefaultSource::Integer(DEFAULT_SINK_TIMEOUT_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "observability.minimumLogLevel",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::OptionalText { min_len: 1 },
        DefaultSource::TypeDefault,
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "observability.summaryEventsEnabled",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Boolean,
        DefaultSource::Boolean(false),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "audit.timeoutMs",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(AUDIT_TIMEOUT_MS),
        DefaultSource::Integer(DEFAULT_AUDIT_TIMEOUT_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("audit.timeoutMs"),
    RuntimeConfigKey::new(
        "audit.maxAttempts",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(AUDIT_MAX_ATTEMPTS),
        DefaultSource::Integer(DEFAULT_AUDIT_MAX_ATTEMPTS as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("audit.maxAttempts"),
    RuntimeConfigKey::new(
        "audit.maxInFlight",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(AUDIT_MAX_IN_FLIGHT),
        DefaultSource::Integer(DEFAULT_AUDIT_MAX_IN_FLIGHT as u64),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("audit.maxInFlight"),
    RuntimeConfigKey::new(
        "audit.begin",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Boolean,
        DefaultSource::Boolean(true),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Observability,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("audit.begin"),
    RuntimeConfigKey::new(
        "server.maxEngineConnections",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(LISTENER_CONNECTIONS),
        DefaultSource::Integer(1_024),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("listeners.engine.maxConnections"),
    RuntimeConfigKey::new(
        "server.maxWorkerConnections",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(LISTENER_CONNECTIONS),
        DefaultSource::Integer(1_024),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("listeners.worker.maxConnections"),
    RuntimeConfigKey::new(
        "server.maxControlConnections",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(LISTENER_CONNECTIONS),
        DefaultSource::Integer(1_024),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("listeners.control.maxConnections"),
    RuntimeConfigKey::new(
        "server.maxAdminConnections",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(LISTENER_CONNECTIONS),
        DefaultSource::Integer(1_024),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    )
    .with_host_options_path("listeners.admin.maxConnections"),
    RuntimeConfigKey::new(
        "server.maxConcurrentStreams",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(CONCURRENT_STREAMS),
        DefaultSource::Integer(DEFAULT_MAX_CONCURRENT_STREAMS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.concurrencyPerConnection",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(SERVER_CONNECTION_CONCURRENCY),
        DefaultSource::Integer(DEFAULT_SERVER_CONCURRENCY_PER_CONNECTION),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.http2MaxConcurrentStreams",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(SERVER_HTTP2_STREAMS),
        DefaultSource::Integer(DEFAULT_SERVER_HTTP2_MAX_CONCURRENT_STREAMS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.maxStreamChunkBytes",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(SERVER_STREAM_CHUNK_BYTES),
        DefaultSource::Integer(DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.http2KeepaliveS",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(SERVER_KEEPALIVE_S),
        DefaultSource::Integer(DEFAULT_SERVER_HTTP2_KEEPALIVE_S),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.http2KeepaliveTimeoutS",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(SERVER_KEEPALIVE_S),
        DefaultSource::Integer(DEFAULT_SERVER_HTTP2_KEEPALIVE_TIMEOUT_S),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.tcpKeepaliveS",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(SERVER_KEEPALIVE_S),
        DefaultSource::Integer(DEFAULT_SERVER_TCP_KEEPALIVE_S),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.headerReadTimeoutMs",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(SERVER_TIMEOUT_MS),
        DefaultSource::Integer(DEFAULT_SERVER_HEADER_READ_TIMEOUT_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.bodyReadTimeoutMs",
        ChangeClass::Rolling,
        Mutability::StartupOnly,
        KeyKind::Integer(SERVER_TIMEOUT_MS),
        DefaultSource::Integer(DEFAULT_SERVER_BODY_READ_TIMEOUT_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::PolicyDefault,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.maxBatchRequests",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(BATCH_REQUESTS),
        DefaultSource::Integer(DEFAULT_MAX_BATCH_REQUESTS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Batching,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.maxRequestBytes",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(REQUEST_BYTES),
        DefaultSource::Integer(DEFAULT_MAX_REQUEST_BYTES),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.maxControlPageSize",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(CONTROL_PAGE_SIZE),
        DefaultSource::Integer(DEFAULT_MAX_CONTROL_PAGE_SIZE),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Batching,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.maxInflightMessagesPerWorkflow",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(INFLIGHT_PER_WORKFLOW),
        DefaultSource::Integer(DEFAULT_MAX_INFLIGHT_MESSAGES_PER_WORKFLOW),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "server.maxInflightMessagesPerScope",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(INFLIGHT_PER_SCOPE),
        DefaultSource::Integer(DEFAULT_MAX_INFLIGHT_MESSAGES_PER_SCOPE),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Throughput,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "sessions.maxResultSessions",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(SESSION_CAPACITY),
        DefaultSource::Integer(DEFAULT_MAX_RESULT_SESSIONS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        )
        .with_formula("memory_budget_per_session"),
    ),
    RuntimeConfigKey::new(
        "sessions.maxControlReceipts",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(SESSION_CAPACITY),
        DefaultSource::Integer(DEFAULT_MAX_CONTROL_RECEIPTS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "sessions.maxNodeTestSessions",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(SESSION_CAPACITY),
        DefaultSource::Integer(DEFAULT_MAX_NODE_TEST_SESSIONS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "sessions.watchPollIntervalMs",
        ChangeClass::Immediate,
        Mutability::StartupOnly,
        KeyKind::Integer(WATCH_POLL_MS),
        DefaultSource::Integer(DEFAULT_WATCH_POLL_INTERVAL_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "sessions.terminalMonitor.maxFailures",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(MONITOR_FAILURES),
        DefaultSource::Integer(DEFAULT_TERMINAL_MONITOR_MAX_FAILURES),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "sessions.terminalMonitor.retryInitialMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(MONITOR_INITIAL_MS),
        DefaultSource::Integer(DEFAULT_TERMINAL_MONITOR_RETRY_INITIAL_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Startup,
        )
        .with_invariants(&[
            "sessions.terminalMonitor.retryInitialMs <= sessions.terminalMonitor.retryMaxMs",
        ]),
    ),
    RuntimeConfigKey::new(
        "sessions.terminalMonitor.retryMaxMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(MONITOR_MAX_MS),
        DefaultSource::Integer(DEFAULT_TERMINAL_MONITOR_RETRY_MAX_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::Time,
            AutonomyLevel::Startup,
        )
        .with_invariants(&[
            "sessions.terminalMonitor.retryInitialMs <= sessions.terminalMonitor.retryMaxMs",
        ]),
    ),
    RuntimeConfigKey::new(
        "promises.maxTtlMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(PROMISE_TTL_MS),
        DefaultSource::Integer(DEFAULT_PROMISE_MAX_TTL_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "promises.maxPendingPerExecution",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(PROMISE_PENDING_PER_EXECUTION),
        DefaultSource::Integer(DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "promises.maxPendingPerScope",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(PROMISE_PENDING_PER_SCOPE),
        DefaultSource::Integer(DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "promises.maxCallbackPayloadBytes",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(PROMISE_CALLBACK_PAYLOAD_BYTES),
        DefaultSource::Integer(DEFAULT_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "promises.maxCallbackRequestsPerMinute",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(PROMISE_CALLBACK_REQUESTS_PER_MINUTE),
        DefaultSource::Integer(DEFAULT_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "promises.maxCallbackDeadlineMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(PROMISE_CALLBACK_DEADLINE_MS),
        DefaultSource::Integer(DEFAULT_PROMISE_CALLBACK_MAX_DEADLINE_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "schedules.maxBackfillRangeMs",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(SCHEDULE_BACKFILL_RANGE_MS),
        DefaultSource::Integer(DEFAULT_SCHEDULE_BACKFILL_RANGE_MS),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::Time,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "schedules.maxBackfillOccurrences",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(SCHEDULE_BACKFILL_OCCURRENCES),
        DefaultSource::Integer(DEFAULT_SCHEDULE_BACKFILL_OCCURRENCES),
        RuntimeConfigMetadata::new(
            ConstantClass::SafetyCeiling,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
    RuntimeConfigKey::new(
        "schedules.maxConcurrentBackfillsPerScope",
        ChangeClass::AfterDrain,
        Mutability::StartupOnly,
        KeyKind::Integer(SCHEDULE_CONCURRENT_BACKFILLS),
        DefaultSource::Integer(DEFAULT_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE),
        RuntimeConfigMetadata::new(
            ConstantClass::Operational,
            PerfType::ResourceProtection,
            AutonomyLevel::Startup,
        ),
    ),
];

#[cfg(test)]
#[path = "runtime_config_registry_tests.rs"]
mod tests;

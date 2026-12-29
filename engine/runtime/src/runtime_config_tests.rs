use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::config::{DependencyConcurrencyConfig, EngineRuntimeConfig};
use crate::contracts::configuration::{
    RUNTIME_CONFIG_SCHEMA_VERSION, RuntimeConfigContext, RuntimeConfigProvider,
    RuntimeConfigSnapshot, RuntimeConfigValues,
};
use crate::contracts::ports::LogLevel;
use crate::contracts::telemetry::{DecisionTraceLevel, MetricView, MetricsOnExceed, OpenValues};
use crate::domain::context::{Capability, Scope};
use crate::domain::error::CoreError;
use crate::domain::runtime::RuntimeConfigRejection;
use crate::domain::state::RetentionPolicy;
use crate::domain::utils::{Version, VersionRange};
use crate::domain::workflow::LimitMode;
use crate::operational_limits_impl::ServerLimitsConfig;
use crate::placement::PlacementEnforcement;
use crate::runtime_config::{
    ConfigOrigin, ConfigValueSources, NoopRuntimeConfigApplier, RETAINED_REVISION_CAPACITY,
    ResolvedConfigValue, RuntimeConfigApplier, RuntimeConfigManager, RuntimeConfigReloadOptions,
};
use crate::runtime_config_registry::{
    KeyKind, Mutability, RuntimeConfigKey, RuntimeConfigRegistry,
};

struct Provider {
    snapshot: RuntimeConfigSnapshot,
}

#[async_trait]
impl RuntimeConfigProvider for Provider {
    async fn load(
        &self,
        _context: &RuntimeConfigContext,
    ) -> Result<RuntimeConfigSnapshot, CoreError> {
        Ok(self.snapshot.clone())
    }
}

struct Fixture;

struct FailingApplier;

impl RuntimeConfigApplier for FailingApplier {
    fn apply_runtime_config(&self, _config: &EngineRuntimeConfig) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "secret-sentinel".into(),
        })
    }
}

#[test]
fn configuration_sources_follow_the_declared_precedence() {
    // Arrange
    let host_options = ConfigValueSources::new(1_u64)
        .with_environment(2)
        .with_file(3)
        .with_host_options(1)
        .resolve();
    let file = ConfigValueSources::new(1_u64)
        .with_environment(2)
        .with_file(3)
        .resolve();
    let environment = ConfigValueSources::new(1_u64).with_environment(2).resolve();
    let default = ConfigValueSources::new(1_u64).resolve();

    // Act
    let resolved = [host_options, file, environment, default];

    // Assert
    assert_eq!(
        resolved,
        [
            ResolvedConfigValue {
                value: 1,
                origin: ConfigOrigin::HostOptions,
            },
            ResolvedConfigValue {
                value: 3,
                origin: ConfigOrigin::File,
            },
            ResolvedConfigValue {
                value: 2,
                origin: ConfigOrigin::Environment,
            },
            ResolvedConfigValue {
                value: 1,
                origin: ConfigOrigin::Default,
            },
        ]
    );
}

#[tokio::test]
async fn explicit_host_option_equal_to_default_keeps_its_origin() {
    // Arrange
    let manager = RuntimeConfigManager::from_config_with_origins(
        EngineRuntimeConfig::default(),
        ConfigOrigin::Option,
        &[("worker.concurrency", ConfigOrigin::HostOptions)],
    )
    .expect("valid config origins");

    // Act
    let entry = manager
        .effective_config()
        .await
        .entries
        .into_iter()
        .find(|entry| entry.path == "worker.concurrency")
        .expect("registered concurrency entry");

    // Assert
    assert_eq!(entry.value, json!(1));
    assert_eq!(entry.origin, ConfigOrigin::HostOptions);
}

#[tokio::test]
async fn dependency_reload_rejects_limits_above_registered_provider_capacity() {
    let manager = Fixture::manager();
    manager
        .register_dependency_capacities(BTreeMap::from([("FLEKTOR.SQL:QUERY".into(), 4)]))
        .expect("register provider capacity");
    let mut requested = EngineRuntimeConfig::default();
    requested.dependencies.insert(
        "FLEKTOR.SQL:QUERY".into(),
        DependencyConcurrencyConfig {
            max_in_flight: Some(5),
            acquire_timeout_ms: Some(100),
        },
    );

    let result = manager
        .apply(Fixture::snapshot("above-provider-capacity", &requested))
        .await;

    assert!(result.is_err());
    assert!(manager.config().await.dependencies.is_empty());
    assert_eq!(
        manager
            .status()
            .await
            .last_rejection
            .expect("rejection recorded")
            .code,
        "INVALID"
    );
}

#[tokio::test]
async fn config_status_groups_keys_by_reload_change_class() {
    let status = Fixture::manager().status_view().await;

    assert!(
        status
            .dynamic_paths
            .iter()
            .any(|path| path == "worker.concurrency")
    );
    assert!(
        status
            .after_drain_paths
            .iter()
            .any(|path| path == "queue.capacity")
    );
    assert!(
        status
            .restart_paths
            .iter()
            .any(|path| path == "worker.ownerId")
    );
}

impl Fixture {
    const DEPENDENCY_BINDING: &'static str = "FLEKTOR.SQL:QUERY";

    fn snapshot(revision: &str, config: &EngineRuntimeConfig) -> RuntimeConfigSnapshot {
        RuntimeConfigSnapshot::new(revision, Self::values(config))
    }

    fn values(config: &EngineRuntimeConfig) -> RuntimeConfigValues {
        serde_json::to_value(config)
            .unwrap()
            .as_object()
            .unwrap()
            .clone()
    }

    fn manager() -> Arc<RuntimeConfigManager> {
        RuntimeConfigManager::from_config(EngineRuntimeConfig::default()).unwrap()
    }

    /// Returns a valid configuration that differs from the default only at `key`.
    fn changed(key: &RuntimeConfigKey) -> EngineRuntimeConfig {
        let mut config = EngineRuntimeConfig::default();
        match key.path {
            "limits.maxTimerMs" => config.limits.max_timer_ms += 1,
            "limits.retainedPayloadBytes" => {
                config.limits.retained_payload_bytes = Some(1024 * 1024);
            }
            "queue.capacity" => config.queue.capacity += 1,
            "worker.maxJobWaitMs" => config.worker.max_job_wait_ms += 1,
            "audit.timeoutMs" => config.audit.timeout_ms += 1,
            "audit.maxAttempts" => config.audit.max_attempts += 1,
            "audit.maxInFlight" => config.audit.max_in_flight += 1,
            "audit.begin" => config.audit.begin = !config.audit.begin,
            "worker.concurrency" => config.worker.concurrency = 8,
            "worker.maxInFlightActivations" => {
                config.worker.max_in_flight_activations = Some(2);
            }
            "worker.ownerId" => config.worker.owner_id = "other".into(),
            "worker.claimLeaseMs" => config.worker.claim_lease_ms = 1_001,
            "worker.deliveryRetryDelayMs" => config.worker.delivery_retry_delay_ms = 1,
            "worker.shutdownGraceMs" => config.worker.shutdown_grace_ms = 1,
            "worker.idleReceiveWaitMs" => config.worker.idle_receive_wait_ms = 11,
            "worker.receiveBatchSize" => config.worker.receive_batch_size = 2,
            "worker.eventDispatchLimit" => config.worker.event_dispatch_limit = 65,
            "worker.outboxSweepIntervalMs" => {
                config.worker.outbox_sweep_interval_ms = 501;
            }
            "worker.labels" => {
                config.worker.labels = BTreeMap::from([("zone".into(), "a".into())]);
            }
            "worker.capabilities" => {
                config.worker.capabilities = BTreeSet::from([Capability::new("gpu").unwrap()]);
            }
            "worker.capacityClass" => config.worker.capacity_class = "large".into(),
            "worker.protocolRange" => {
                config.worker.protocol_range = VersionRange {
                    min: Version::init(),
                    max_exclusive: Version::new(1, 2, 0),
                };
            }
            "worker.scopes" => {
                config.worker.scopes = BTreeSet::from([Scope::new("tenant-a").unwrap()]);
            }
            "placement" => config.placement.stale_after_ms += 1,
            "placement.enforcement" => {
                config.placement.enforcement = PlacementEnforcement::Enforce;
            }
            "placement.staleAfterMs" => config.placement.stale_after_ms += 1,
            "placement.maxWorkerSlots" => config.placement.max_worker_slots = Some(2),
            "blobOffload" => config.blob_offload.enabled = !config.blob_offload.enabled,
            "workflowCompilerCapacity" => config.workflow_compiler_capacity = 1,
            "validatedDocumentCapacity" => config.validated_document_capacity = 1,
            "redactionPlanCapacity" => config.redaction_plan_capacity = 257,
            "casRetryPolicy.maxAttempts" => config.cas_retry_policy.max_attempts = 1,
            "casRetryPolicy.baseDelayMs" => config.cas_retry_policy.base_delay_ms = 2,
            "casRetryPolicy.maxDelayMs" => config.cas_retry_policy.max_delay_ms = 1,
            "workflowCallPollIntervalMs" => config.workflow_call_poll_interval_ms += 1,
            "allowNodeTerminate" => config.allow_node_terminate = true,
            "limits" => config.limits = config.limits.clone().with_mode(LimitMode::Observe),
            "executions" | "executions.maxInFlight" => {
                config.executions.max_in_flight = Some(1);
            }
            "dependencies" => {
                config.dependencies.insert(
                    Fixture::DEPENDENCY_BINDING.into(),
                    DependencyConcurrencyConfig {
                        max_in_flight: Some(1),
                        acquire_timeout_ms: None,
                    },
                );
            }
            "retention.result" => {
                config.retention.result = Some(Duration::from_secs(1));
            }
            "retention.journal" => {
                config.retention.journal = Some(Duration::from_secs(1));
            }
            "retention.snapshots" => {
                config.retention.snapshots = Some(Duration::from_secs(1));
            }
            "retention.idempotency" => {
                config.retention.idempotency = Some(Duration::from_secs(1));
            }
            "retention.metadata" => {
                config.retention.metadata = Some(Duration::from_secs(1));
            }
            "retention.sharedState" => {
                config.retention.shared_state = Some(Duration::from_secs(1));
            }
            "retention.sharedStatePermanent" => {
                config.retention.shared_state_permanent = !config.retention.shared_state_permanent;
            }
            "retention.connectorIdempotencyS" => config.retention.connector_idempotency_s += 1,
            "retention.publicationTerminalS" => config.retention.publication_terminal_s += 1,
            "retention.archive.enabled" => {
                config.retention.archive.enabled = true;
            }
            "retention.archive.archiveAfterS" => {
                config.retention.archive.archive_after_s += 1;
            }
            "retention.archive.chunkBytes" => {
                config.retention.archive.chunk_bytes += 1;
            }
            "retention.archive.maxBytes" => config.retention.archive.max_bytes -= 1,
            "retention.archive.maxConcurrent" => {
                config.retention.archive.max_concurrent += 1;
            }
            "retention.archive.maxConcurrentPerScope" => {
                config.retention.archive.max_concurrent_per_scope += 1;
            }
            "retention.archive.exportsPerScopePerMinute" => {
                config.retention.archive.exports_per_scope_per_minute += 1;
            }
            "schedules.maxBackfillRangeMs" => {
                config.schedules.max_backfill_range_ms -= 1;
            }
            "schedules.maxBackfillOccurrences" => {
                config.schedules.max_backfill_occurrences -= 1;
            }
            "schedules.maxConcurrentBackfillsPerScope" => {
                config.schedules.max_concurrent_backfills_per_scope += 1;
            }
            "server.maxConcurrentStreams" => config.server.max_concurrent_streams += 1,
            "server.maxEngineConnections" => {
                config.server.max_engine_connections += 1;
            }
            "server.maxWorkerConnections" => {
                config.server.max_worker_connections += 1;
            }
            "server.maxControlConnections" => {
                config.server.max_control_connections += 1;
            }
            "server.maxAdminConnections" => {
                config.server.max_admin_connections += 1;
            }
            "server.concurrencyPerConnection" => {
                config.server.concurrency_per_connection += 1;
            }
            "server.http2MaxConcurrentStreams" => {
                config.server.http2_max_concurrent_streams += 1;
            }
            "server.maxStreamChunkBytes" => {
                config.server.max_stream_chunk_bytes -= 1;
            }
            "server.http2KeepaliveS" => config.server.http2_keepalive_s += 1,
            "server.http2KeepaliveTimeoutS" => {
                config.server.http2_keepalive_timeout_s += 1;
            }
            "server.tcpKeepaliveS" => config.server.tcp_keepalive_s += 1,
            "server.headerReadTimeoutMs" => config.server.header_read_timeout_ms += 1,
            "server.bodyReadTimeoutMs" => config.server.body_read_timeout_ms += 1,
            "server.maxBatchRequests" => config.server.max_batch_requests += 1,
            "server.maxRequestBytes" => config.server.max_request_bytes += 1,
            "server.maxControlPageSize" => config.server.max_control_page_size += 1,
            "server.maxInflightMessagesPerWorkflow" => {
                config.server.max_inflight_messages_per_workflow += 1;
            }
            "server.maxInflightMessagesPerScope" => {
                config.server.max_inflight_messages_per_scope += 1;
            }
            "sessions.maxResultSessions" => config.sessions.max_result_sessions += 1,
            "sessions.maxControlReceipts" => config.sessions.max_control_receipts += 1,
            "sessions.maxNodeTestSessions" => config.sessions.max_node_test_sessions += 1,
            "sessions.watchPollIntervalMs" => config.sessions.watch_poll_interval_ms += 1,
            "sessions.terminalMonitor.maxFailures" => {
                config.sessions.terminal_monitor.max_failures += 1;
            }
            "sessions.terminalMonitor.retryInitialMs" => {
                config.sessions.terminal_monitor.retry_initial_ms += 1;
            }
            "sessions.terminalMonitor.retryMaxMs" => {
                config.sessions.terminal_monitor.retry_max_ms += 1;
            }
            "promises.maxTtlMs" => config.promises.max_ttl_ms += 1,
            "promises.maxPendingPerExecution" => {
                config.promises.max_pending_per_execution -= 1;
            }
            "promises.maxPendingPerScope" => {
                config.promises.max_pending_per_scope -= 1;
            }
            "promises.maxCallbackPayloadBytes" => {
                config.promises.max_callback_payload_bytes += 1;
            }
            "promises.maxCallbackRequestsPerMinute" => {
                config.promises.max_callback_requests_per_minute += 1;
            }
            "promises.maxCallbackDeadlineMs" => {
                config.promises.max_callback_deadline_ms -= 1;
            }
            "visibility.enabled" => config.visibility.enabled = true,
            "visibility.lagThresholdMs" => config.visibility.lag_threshold_ms += 1,
            "visibility.rebuildRatePerSecond" => {
                config.visibility.rebuild_rate_per_second += 1;
            }
            "visibility.maxAttributes" => config.visibility.max_attributes -= 1,
            "visibility.maxAttributeBytes" => config.visibility.max_attribute_bytes -= 1,
            "visibility.maxCardinality" => config.visibility.max_cardinality -= 1,
            "visibility.queryRatePerMinute" => {
                config.visibility.query_rate_per_minute += 1;
            }
            "visibility.queryMaxPageSize" => {
                config.visibility.query_max_page_size -= 1;
            }
            "visibility.queryMaxTerms" => {
                config.visibility.query_max_terms -= 1;
            }
            "recovery.maxBatchExecutions" => {
                config.recovery.max_batch_executions -= 1;
            }
            "recovery.previewTtlSeconds" => {
                config.recovery.preview_ttl_seconds -= 1;
            }
            "recovery.maxPreviewsPerScope" => {
                config.recovery.max_previews_per_scope += 1;
            }
            "recovery.maxInFlight" => config.recovery.max_in_flight += 1,
            "recovery.ratePerSecond" => config.recovery.rate_per_second += 1,
            "recovery.consecutiveFailureThreshold" => {
                config.recovery.consecutive_failure_threshold += 1;
            }
            connector_path if connector_path.starts_with("connectors.") => {
                let current = config
                    .integer_at(connector_path)
                    .expect("connector registry value");
                let changed = if connector_path.ends_with("maxConnections") {
                    current + 1
                } else {
                    current - 1
                };
                assert!(config.connectors.set(connector_path, changed));
            }
            "decisionTrace" => config.decision_trace.level = DecisionTraceLevel::Summary,
            "decisionBudget" => config.decision_budget.reserve_ms += 1,
            "telemetry.spans.enabled" => config.telemetry.spans.enabled = true,
            "telemetry.spans.sampleRateBasisPoints" => {
                config.telemetry.spans.sample_rate_basis_points = 0;
            }
            "observability.maxWorkflowLabels" => {
                config.observability.max_workflow_labels = 1;
            }
            "observability.metrics.intervalMs" => config.observability.metrics.interval_ms += 1,
            "observability.metrics.maxSeries" => config.observability.metrics.max_series -= 1,
            "observability.metrics.bucketProfiles" => {
                config
                    .observability
                    .metrics
                    .bucket_profiles
                    .insert("test".into(), vec![1.0, 2.0]);
            }
            "observability.metrics.views" => {
                config.observability.metrics.views.insert(
                    "flektor_wf_test".into(),
                    MetricView {
                        enabled: false,
                        ..MetricView::default()
                    },
                );
            }
            "observability.metrics.workflow.enabled" => {
                config.observability.metrics.workflow.enabled = false;
            }
            "observability.metrics.workflow.maxMetricsPerWorkflow" => {
                config
                    .observability
                    .metrics
                    .workflow
                    .max_metrics_per_workflow += 1;
            }
            "observability.metrics.workflow.maxDimensionsPerMetric" => {
                config
                    .observability
                    .metrics
                    .workflow
                    .max_dimensions_per_metric += 1;
            }
            "observability.metrics.workflow.maxValuesPerDimension" => {
                config
                    .observability
                    .metrics
                    .workflow
                    .max_values_per_dimension += 1;
            }
            "observability.metrics.workflow.maxNodeLabelsPerWorkflow" => {
                config
                    .observability
                    .metrics
                    .workflow
                    .max_node_labels_per_workflow += 1;
            }
            "observability.metrics.workflow.maxBucketBoundaries" => {
                config.observability.metrics.workflow.max_bucket_boundaries += 1;
            }
            "observability.metrics.workflow.maxSeriesPerWorkflow" => {
                config
                    .observability
                    .metrics
                    .workflow
                    .max_series_per_workflow += 1;
            }
            "observability.metrics.workflow.openValues" => {
                config.observability.metrics.workflow.open_values = OpenValues::Denied;
            }
            "observability.metrics.workflow.onExceed" => {
                config.observability.metrics.workflow.on_exceed = MetricsOnExceed::Disable;
            }
            "observability.metrics.workflow.customPrefix" => {
                config.observability.metrics.workflow.custom_prefix = "flektor_custom_".into();
            }
            "observability.sinkTimeoutMs" => {
                config.observability.sink_timeout_ms += 1;
            }
            "observability.minimumLogLevel" => {
                config.observability.minimum_log_level = Some(LogLevel::Warn);
            }
            "observability.summaryEventsEnabled" => {
                config.observability.summary_events_enabled = true;
            }
            other => panic!("no changed fixture for registry key {other}"),
        }
        config
    }

    fn read<'v>(values: &'v RuntimeConfigValues, path: &str) -> Option<&'v Value> {
        let mut segments = path.split('.');
        let root = values.get(segments.next()?)?;
        segments.try_fold(root, |current, segment| current.get(segment))
    }
}

#[tokio::test]
async fn loads_and_exposes_a_normalized_snapshot() {
    // Arrange
    let values = serde_json::from_value(json!({"worker": {"concurrency": 2}})).unwrap();
    let provider = Arc::new(Provider {
        snapshot: RuntimeConfigSnapshot::new("one", values),
    });

    // Act
    let manager = RuntimeConfigManager::from_provider(
        provider,
        RuntimeConfigContext::default(),
        RuntimeConfigReloadOptions::default(),
    )
    .await
    .expect("manager");

    // Assert
    assert_eq!(manager.config().await.worker.concurrency, 2);
    assert_eq!(
        manager.snapshot().await.schema_version,
        RUNTIME_CONFIG_SCHEMA_VERSION
    );
}

#[tokio::test]
async fn startup_only_change_applies_dynamic_keys_and_reports_pending_restart() {
    // Arrange
    let manager = Fixture::manager();
    let mut requested = EngineRuntimeConfig::default();
    requested.worker.owner_id = "other".into();
    requested.workflow_compiler_capacity = 65;

    // Act
    let changed = manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("startup-only changes are deferred, not rejected");

    // Assert
    let config = manager.config().await;
    let status = manager.status().await;
    assert!(changed);
    assert_eq!(config.workflow_compiler_capacity, 65);
    assert_eq!(config.worker.owner_id, "worker");
    assert_eq!(status.pending_restart, ["worker.ownerId"]);
    assert_eq!(status.desired_revision.as_deref(), Some("two"));
    assert_eq!(status.rejected_reloads, 0);
    assert_eq!(
        Fixture::read(&manager.snapshot().await.values, "worker.ownerId"),
        Some(&json!("worker"))
    );
}

#[tokio::test]
async fn startup_only_change_alone_keeps_the_active_snapshot() {
    // Arrange
    let manager = Fixture::manager();
    let active = manager.snapshot().await;
    let requested = EngineRuntimeConfig {
        allow_node_terminate: true,
        ..EngineRuntimeConfig::default()
    };

    // Act
    let changed = manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("deferred");

    // Assert
    let status = manager.status().await;
    assert!(!changed);
    assert_eq!(manager.snapshot().await.fingerprint, active.fingerprint);
    assert_eq!(status.pending_restart, ["allowNodeTerminate"]);
    assert_eq!(status.successful_reloads, 0);
}

#[tokio::test]
async fn limits_and_retention_without_live_effect_are_not_counted_as_applied() {
    // Arrange
    let manager = Fixture::manager();
    let active = manager.snapshot().await;
    let mut requested = EngineRuntimeConfig::default();
    requested.limits.document_bytes += 1;
    requested.retention.connector_idempotency_s += 1;

    // Act
    let changed = manager
        .apply(Fixture::snapshot("desired", &requested))
        .await
        .expect("startup-only values are retained as desired state");
    let status = manager.status().await;
    let status_view = manager.status_view().await;

    // Assert
    assert!(!changed);
    assert_eq!(manager.snapshot().await, active);
    assert_eq!(status.successful_reloads, 0);
    assert_eq!(status.unchanged_reloads, 1);
    assert_eq!(
        status.pending_restart,
        ["limits", "retention.connectorIdempotencyS"]
    );
    assert_eq!(status.desired_revision.as_deref(), Some("desired"));
    assert_eq!(status_view.configuration_revision, 0);
}

#[tokio::test]
async fn pending_restart_is_cleared_when_the_snapshot_returns_to_the_active_values() {
    // Arrange
    let manager = Fixture::manager();
    let mut requested = EngineRuntimeConfig::default();
    requested.worker.owner_id = "other".into();
    manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("deferred");

    // Act
    manager
        .apply(Fixture::snapshot("three", &EngineRuntimeConfig::default()))
        .await
        .expect("matching snapshot");

    // Assert
    let status = manager.status().await;
    assert!(status.pending_restart.is_empty());
    assert_eq!(status.desired_revision, None);
}

#[tokio::test]
async fn invalid_value_in_one_key_applies_nothing() {
    // Arrange
    let manager = Fixture::manager();
    let active = manager.snapshot().await;
    let invalid = RuntimeConfigSnapshot::new(
        "two",
        serde_json::from_value(json!({
            "worker": {"concurrency": 8, "ownerId": "other"},
            "workflowCompilerCapacity": 0
        }))
        .unwrap(),
    );

    // Act
    let error = manager.apply(invalid).await.expect_err("out of range");

    // Assert
    let status = manager.status().await;
    assert_eq!(error.to_string(), "<redacted>");
    let rejection = manager
        .reload_observations()
        .await
        .pop()
        .expect("rejection observation");
    assert_eq!(rejection.error_code.as_deref(), Some("OUT_OF_RANGE"));
    assert_eq!(
        rejection.error_field.as_deref(),
        Some("workflowCompilerCapacity")
    );
    assert_eq!(manager.snapshot().await, active);
    assert_eq!(manager.config().await, EngineRuntimeConfig::default());
    assert_eq!(status.rejected_reloads, 1);
    assert!(status.pending_restart.is_empty());
}

#[tokio::test]
async fn applies_dynamic_updates_and_keeps_the_previous_snapshot_on_invalid_input() {
    // Arrange
    let manager = Fixture::manager();
    let requested = EngineRuntimeConfig {
        workflow_compiler_capacity: 65,
        ..EngineRuntimeConfig::default()
    };
    let invalid = RuntimeConfigSnapshot::new(
        "three",
        serde_json::from_value(json!({"worker": {"concurrency": 0}})).unwrap(),
    );

    // Act
    let changed = manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("update");
    let rejected = manager.apply(invalid).await;

    // Assert
    assert!(changed);
    assert!(rejected.is_err());
    assert_eq!(manager.config().await.workflow_compiler_capacity, 65);
    assert_eq!(manager.status().await.rejected_reloads, 1);
}

#[tokio::test]
async fn each_dynamic_key_reloads_in_place() {
    // Arrange
    let keys = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| key.mutability == Mutability::Dynamic);

    // Act
    let mut outcomes = Vec::new();
    for key in keys {
        let manager = Fixture::manager();
        manager
            .register_dependency_capacities(BTreeMap::from([(
                Fixture::DEPENDENCY_BINDING.into(),
                4,
            )]))
            .expect("register provider capacity");
        let requested = Fixture::changed(key);
        let changed = manager
            .apply(Fixture::snapshot("two", &requested))
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", key.path));
        outcomes.push((key.path, changed, manager.config().await == requested));
    }

    // Assert
    for (path, changed, applied) in outcomes {
        assert!(changed, "{path} must change the effective snapshot");
        assert!(applied, "{path} must be applied on reload");
    }
}

#[tokio::test]
async fn each_startup_only_key_reports_pending_restart() {
    // Arrange
    let keys = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| key.is_startup_only());

    // Act
    let mut outcomes = Vec::new();
    for key in keys {
        let manager = Fixture::manager();
        manager
            .apply(Fixture::snapshot("two", &Fixture::changed(key)))
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", key.path));
        outcomes.push((
            key.path,
            manager.status().await.pending_restart,
            manager.config().await == EngineRuntimeConfig::default(),
        ));
    }

    // Assert
    for (path, pending_restart, kept) in outcomes {
        let reported = RuntimeConfigRegistry::startup_only()
            .find(|candidate| {
                *candidate == path
                    || path
                        .strip_prefix(*candidate)
                        .is_some_and(|rest| rest.starts_with('.'))
            })
            .unwrap_or(path);
        assert_eq!(pending_restart, [reported]);
        assert!(kept, "{path} must keep its active value");
    }
}

#[tokio::test]
async fn each_integer_key_rejection_applies_nothing() {
    // Arrange
    let keys = RuntimeConfigRegistry::keys()
        .iter()
        .filter_map(|key| match key.kind {
            KeyKind::Integer(range) => Some((key.path, range.max() + 1)),
            _ => None,
        });

    // Act
    let mut outcomes = Vec::new();
    for (path, above_max) in keys {
        let manager = Fixture::manager();
        let active = manager.snapshot().await;
        let mut values = Fixture::values(&EngineRuntimeConfig::default());
        let (parent, leaf) = path.rsplit_once('.').unwrap_or(("", path));
        let target = if parent.is_empty() {
            &mut values
        } else {
            parent
                .split('.')
                .try_fold(&mut values, |current, segment| {
                    current.get_mut(segment).and_then(Value::as_object_mut)
                })
                .unwrap()
        };
        target.insert(leaf.to_owned(), json!(above_max));
        let error = manager
            .apply(RuntimeConfigSnapshot::new("two", values))
            .await
            .err();
        let rejection = manager
            .reload_observations()
            .await
            .pop()
            .expect("rejection observation");
        outcomes.push((
            path,
            error,
            rejection.error_code,
            rejection.error_field,
            manager.snapshot().await == active,
        ));
    }

    // Assert
    for (path, error, code, field, unchanged) in outcomes {
        let error = error.unwrap_or_else(|| panic!("{path} above max must be rejected"));
        assert_eq!(error.to_string(), "<redacted>");
        assert_eq!(code.as_deref(), Some("OUT_OF_RANGE"));
        assert_eq!(field.as_deref(), Some(path));
        assert!(unchanged, "{path} rejection must apply nothing");
    }
}

#[tokio::test]
async fn reload_of_one_key_marks_only_that_key_with_reload_origin() {
    // Arrange
    let manager = Fixture::manager();
    let requested = EngineRuntimeConfig {
        workflow_compiler_capacity: 65,
        ..EngineRuntimeConfig::default()
    };

    // Act
    manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("reload");
    let view = manager.effective_config().await;

    // Assert
    let compiler_capacity = view
        .entries
        .iter()
        .find(|entry| entry.path == "workflowCompilerCapacity")
        .expect("compiler capacity");
    assert_eq!(compiler_capacity.origin, ConfigOrigin::Reload);
    assert_eq!(compiler_capacity.value, json!(65));
    assert!(view.entries.iter().all(|entry| {
        entry.path == "workflowCompilerCapacity" || entry.origin == ConfigOrigin::Default
    }));
}

#[tokio::test]
async fn provider_snapshot_marks_only_keys_that_differ_from_the_default() {
    // Arrange
    let values = serde_json::from_value(json!({"worker": {"concurrency": 2}})).unwrap();
    let provider = Arc::new(Provider {
        snapshot: RuntimeConfigSnapshot::new("one", values),
    });

    // Act
    let manager = RuntimeConfigManager::from_provider(
        provider,
        RuntimeConfigContext::default(),
        RuntimeConfigReloadOptions::default(),
    )
    .await
    .expect("manager");
    let view = manager.effective_config().await;
    let baseline = Fixture::manager().effective_config().await;

    // Assert
    let concurrency = view
        .entries
        .iter()
        .find(|entry| entry.path == "worker.concurrency")
        .expect("concurrency");
    assert_eq!(concurrency.origin, ConfigOrigin::Provider);
    assert!(view.entries.iter().any(|entry| {
        entry.path != "worker.concurrency" && entry.origin == ConfigOrigin::Default
    }));
    for entry in &view.entries {
        let base = baseline
            .entries
            .iter()
            .find(|item| item.path == entry.path)
            .expect("registry key");
        let expected = if entry.value == base.value {
            ConfigOrigin::Default
        } else {
            ConfigOrigin::Provider
        };
        assert_eq!(entry.origin, expected, "{}", entry.path);
    }
}

#[tokio::test]
async fn effective_config_reports_pending_restart_with_the_desired_value() {
    // Arrange
    let manager = Fixture::manager();
    let mut requested = EngineRuntimeConfig::default();
    requested.worker.owner_id = "other".into();

    // Act
    manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("deferred");
    let view = manager.effective_config().await;

    // Assert
    let owner = view
        .entries
        .iter()
        .find(|entry| entry.path == "worker.ownerId")
        .expect("owner");
    assert!(owner.pending_restart);
    assert_eq!(owner.value, json!("worker"));
    assert_eq!(owner.desired_value, Some(json!("other")));
    assert_eq!(owner.origin, ConfigOrigin::Default);
    assert_eq!(view.pending_restart_paths, ["worker.ownerId"]);
    assert_eq!(view.desired_revision.as_deref(), Some("two"));
}

#[tokio::test]
async fn effective_config_does_not_mutate_the_manager_state() {
    // Arrange
    let manager = Fixture::manager();
    let requested = EngineRuntimeConfig {
        workflow_compiler_capacity: 65,
        ..EngineRuntimeConfig::default()
    };
    manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("reload");
    let before_snapshot = manager.snapshot().await;
    let before_status = manager.status().await;
    let before_observations = manager.reload_observations().await;

    // Act
    let first = manager.effective_config().await;
    let second = manager.effective_config().await;

    // Assert
    assert_eq!(first, second);
    assert_eq!(manager.snapshot().await, before_snapshot);
    assert_eq!(manager.status().await, before_status);
    assert_eq!(manager.reload_observations().await, before_observations);
}

#[tokio::test]
async fn failed_reapply_is_recorded_without_advancing_the_applied_revision() {
    // Arrange
    let manager = Fixture::manager();
    let initial = manager.snapshot().await;
    let mut requested = EngineRuntimeConfig::default();
    requested.worker.concurrency = 4;

    // Act
    let error = manager
        .apply_with(Fixture::snapshot("next", &requested), &FailingApplier)
        .await
        .expect_err("worker reapplication fails");
    let status = manager.status_view().await;
    let observations = manager.reload_observations().await;

    // Assert
    assert_eq!(error.to_string(), "<redacted>");
    assert_eq!(manager.snapshot().await, initial);
    assert_eq!(status.revision, "static");
    assert_eq!(status.desired_revision.as_deref(), Some("next"));
    assert_eq!(status.reloads_applied, 0);
    assert_eq!(status.apply_failed_reloads, 1);
    assert_eq!(
        status.last_rejection,
        Some(RuntimeConfigRejection {
            code: "APPLY_FAILED".into(),
            keys: vec!["worker.concurrency".into()],
        })
    );
    assert_eq!(observations[0].name, "runtime_config.apply_failed");
    assert!(!format!("{status:?}{observations:?}").contains("secret-sentinel"));
}

#[tokio::test]
async fn rollback_restores_a_retained_revision_atomically() {
    // Arrange
    let manager = Fixture::manager();
    let first = EngineRuntimeConfig {
        workflow_compiler_capacity: 65,
        ..EngineRuntimeConfig::default()
    };
    let second = EngineRuntimeConfig {
        workflow_compiler_capacity: 66,
        ..first.clone()
    };
    manager
        .apply(Fixture::snapshot("first", &first))
        .await
        .expect("first revision");
    manager
        .apply(Fixture::snapshot("second", &second))
        .await
        .expect("second revision");

    // Act
    let changed = manager
        .rollback_with("first", &NoopRuntimeConfigApplier)
        .await
        .expect("retained revision");
    let config = manager.config().await;
    let snapshot = manager.snapshot().await;

    // Assert
    assert!(changed);
    assert_eq!(config.workflow_compiler_capacity, 65);
    assert_eq!(snapshot.revision, "first");
}

#[tokio::test]
async fn rollback_rejects_a_revision_outside_the_retained_window() {
    // Arrange
    let manager = Fixture::manager();
    for index in 0..RETAINED_REVISION_CAPACITY + 1 {
        let config = EngineRuntimeConfig {
            workflow_compiler_capacity: 65 + index,
            ..EngineRuntimeConfig::default()
        };
        manager
            .apply(Fixture::snapshot(&format!("revision-{index}"), &config))
            .await
            .expect("revision applies");
    }

    // Act
    let error = manager
        .rollback_with("static", &NoopRuntimeConfigApplier)
        .await
        .expect_err("initial revision has been evicted");

    // Assert
    assert!(matches!(error, CoreError::CommandNotFound { .. }));
    assert_eq!(
        manager.retained_revisions().await.len(),
        RETAINED_REVISION_CAPACITY
    );
}

#[tokio::test]
async fn reload_applied_rejected_and_unchanged_increment_the_right_outcome() {
    // Arrange
    let manager = Fixture::manager();
    let requested = EngineRuntimeConfig {
        workflow_compiler_capacity: 65,
        ..EngineRuntimeConfig::default()
    };
    let applied_snapshot = Fixture::snapshot("two", &requested);
    let invalid = RuntimeConfigSnapshot::new(
        "three",
        serde_json::from_value(json!({"workflowCompilerCapacity": 999_999})).unwrap(),
    );

    // Act
    manager
        .apply(applied_snapshot.clone())
        .await
        .expect("applied");
    let unchanged = manager.apply(applied_snapshot).await.expect("unchanged");
    let rejected = manager.apply(invalid).await;

    // Assert
    assert!(!unchanged);
    assert!(rejected.is_err());
    let status = manager.status().await;
    assert_eq!(status.successful_reloads, 1);
    assert_eq!(status.unchanged_reloads, 1);
    assert_eq!(status.rejected_reloads, 1);
}

#[tokio::test]
async fn reload_event_carries_revision_and_fingerprint_without_values() {
    // Arrange
    let manager = Fixture::manager();
    let requested = EngineRuntimeConfig {
        workflow_compiler_capacity: 65,
        ..EngineRuntimeConfig::default()
    };
    let invalid = RuntimeConfigSnapshot::new(
        "three",
        serde_json::from_value(json!({"workflowCompilerCapacity": 999_999})).unwrap(),
    );

    // Act
    manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("applied");
    let applied_error = manager.apply(invalid).await.expect_err("rejected");
    let observations = manager.reload_observations().await;

    // Assert
    assert_eq!(observations.len(), 2);
    let applied = &observations[0];
    let snapshot = manager.snapshot().await;
    assert_eq!(applied.name, "runtime_config.reloaded");
    assert_eq!(applied.revision, "two");
    assert_eq!(applied.fingerprint, snapshot.fingerprint);
    assert_eq!(applied.changed_key_count, 1);
    assert!(applied.error_code.is_none());
    let rejected = &observations[1];
    assert_eq!(rejected.name, "runtime_config.rejected");
    assert_eq!(rejected.error_code.as_deref(), Some("OUT_OF_RANGE"));
    assert_eq!(
        rejected.error_field.as_deref(),
        Some("workflowCompilerCapacity")
    );
    assert_eq!(rejected.changed_key_count, 0);
    let rendered = serde_json::to_string(&observations).expect("observation json");
    assert!(!rendered.contains("999999"));
    assert!(!rendered.contains("999_999"));
    assert_eq!(applied_error.to_string(), "<redacted>");
    assert!(!applied_error.to_string().contains("999999"));
}

#[tokio::test]
async fn every_new_key_keeps_the_previous_effective_default() {
    // Arrange
    let config = EngineRuntimeConfig::default();
    let expected = [
        ("retention.connectorIdempotencyS", 604_800_u64),
        ("retention.publicationTerminalS", 259_200),
        ("retention.archive.archiveAfterS", 0),
        ("retention.archive.chunkBytes", 8 * 1024 * 1024),
        ("retention.archive.maxBytes", 1024 * 1024 * 1024),
        ("retention.archive.maxConcurrent", 16),
        ("retention.archive.maxConcurrentPerScope", 4),
        ("retention.archive.exportsPerScopePerMinute", 60),
        ("server.maxControlPageSize", 256),
        ("server.maxEngineConnections", 1_024),
        ("server.maxWorkerConnections", 1_024),
        ("server.maxControlConnections", 1_024),
        ("server.maxAdminConnections", 1_024),
        ("server.maxInflightMessagesPerWorkflow", 64),
        ("server.maxInflightMessagesPerScope", 1_024),
        ("server.maxConcurrentStreams", 64),
        ("server.maxBatchRequests", 1_024),
        ("server.maxRequestBytes", 16 * 1024 * 1024),
        ("sessions.maxResultSessions", 4_096),
        ("sessions.maxControlReceipts", 4_096),
        ("sessions.maxNodeTestSessions", 4_096),
        ("sessions.watchPollIntervalMs", 250),
        ("workflowCallPollIntervalMs", 250),
        ("sessions.terminalMonitor.maxFailures", 5),
        ("sessions.terminalMonitor.retryInitialMs", 50),
        ("sessions.terminalMonitor.retryMaxMs", 1_000),
        ("connectors.flektor-docker.maxTimeoutMs", 300_000),
        ("connectors.flektor-docker.maxOutputBytes", 64 * 1024 * 1024),
        ("connectors.flektor-shell.maxTimeoutMs", 300_000),
        ("connectors.flektor-shell.maxOutputBytes", 64 * 1024 * 1024),
        ("connectors.flektor-kubernetes.maxTimeoutMs", 300_000),
        ("connectors.flektor-kubernetes.maxLogBytes", 8 * 1024 * 1024),
        ("connectors.flektor-ssh.maxTimeoutMs", 300_000),
        ("connectors.flektor-s3.maxTimeoutMs", 300_000),
        ("connectors.flektor-s3.maxBytes", 512 * 1024 * 1024),
        ("connectors.flektor-http.maxTimeoutMs", 120_000),
        ("connectors.flektor-http.maxBytes", 512 * 1024 * 1024),
        ("connectors.flektor-dataframe.maxThreads", 256),
    ];

    // Act
    let actual = expected.map(|(path, _)| config.integer_at(path));

    // Assert
    for (index, (path, value)) in expected.iter().enumerate() {
        assert_eq!(actual[index], Some(*value), "{path}");
    }
}

#[tokio::test]
async fn each_key_rejects_below_min_and_above_max_without_partial_application() {
    // Arrange
    let manager = Fixture::manager();
    let active = manager.snapshot().await;
    let below = EngineRuntimeConfig {
        workflow_compiler_capacity: 65,
        retention: RetentionPolicy {
            connector_idempotency_s: 3_599,
            ..RetentionPolicy::default()
        },
        ..EngineRuntimeConfig::default()
    };
    let above = EngineRuntimeConfig {
        workflow_compiler_capacity: 65,
        server: ServerLimitsConfig {
            max_engine_connections: 1_024,
            max_control_connections: 1_024,
            max_admin_connections: 1_024,
            max_control_page_size: 1_025,
            ..Default::default()
        },
        ..EngineRuntimeConfig::default()
    };

    // Act
    let rejected_below = manager
        .apply(Fixture::snapshot("below", &below))
        .await
        .expect_err("below minimum");
    let rejected_above = manager
        .apply(Fixture::snapshot("above", &above))
        .await
        .expect_err("above maximum");

    // Assert
    let observations = manager.reload_observations().await;
    assert_eq!(rejected_below.to_string(), "<redacted>");
    assert_eq!(rejected_above.to_string(), "<redacted>");
    assert_eq!(
        observations[0].error_field.as_deref(),
        Some("retention.connectorIdempotencyS")
    );
    assert_eq!(
        observations[1].error_field.as_deref(),
        Some("server.maxControlPageSize")
    );
    assert_eq!(manager.snapshot().await, active);
    assert_eq!(manager.config().await.worker.concurrency, 1);
    assert_eq!(manager.status().await.rejected_reloads, 2);
    assert!(manager.status().await.pending_restart.is_empty());
}

#[test]
fn terminal_monitor_rejects_initial_greater_than_max() {
    // Arrange
    let mut config = EngineRuntimeConfig::default();
    config.sessions.terminal_monitor.retry_initial_ms = 100;
    config.sessions.terminal_monitor.retry_max_ms = 50;

    // Act
    let error = config.validate().expect_err("unordered retry budget");

    // Assert
    assert!(
        error
            .to_string()
            .contains("sessions.terminalMonitor.retryInitialMs")
    );
    assert!(error.to_string().contains("must not exceed retryMaxMs"));
}

#[tokio::test]
async fn startup_only_keys_remain_pending_after_reload() {
    // Arrange
    let manager = Fixture::manager();
    let mut requested = EngineRuntimeConfig::default();
    requested.retention.connector_idempotency_s = 7_200;
    requested.retention.publication_terminal_s = 3_600;
    requested.server.max_control_page_size = 32;
    assert!(
        requested
            .connectors
            .set("connectors.flektor-dataframe.maxThreads", 128)
    );

    // Act
    let changed = manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("reload");
    let active = manager.config().await;
    let pending = manager.status().await.pending_restart;

    // Assert
    assert!(!changed);
    assert_eq!(
        pending,
        [
            "retention.connectorIdempotencyS",
            "retention.publicationTerminalS",
            "server.maxControlPageSize",
            "connectors.flektor-dataframe.maxThreads",
        ]
    );
    assert_eq!(active, EngineRuntimeConfig::default());
}

#[tokio::test]
async fn startup_only_keys_are_reported_as_pending_restart() {
    // Arrange
    let manager = Fixture::manager();
    let mut requested = EngineRuntimeConfig::default();
    requested.server.max_concurrent_streams = 128;
    requested.sessions.max_result_sessions = 32;
    requested.sessions.terminal_monitor.retry_initial_ms = 75;
    requested.worker.concurrency = 4;

    // Act
    let changed = manager
        .apply(Fixture::snapshot("two", &requested))
        .await
        .expect("reload");
    let status = manager.status().await;
    let active = manager.config().await;

    // Assert
    assert!(changed);
    assert_eq!(
        status.pending_restart,
        [
            "server.maxConcurrentStreams",
            "sessions.maxResultSessions",
            "sessions.terminalMonitor.retryInitialMs"
        ]
    );
    assert_eq!(active.server.max_concurrent_streams, 64);
    assert_eq!(active.sessions.max_result_sessions, 4_096);
    assert_eq!(active.sessions.terminal_monitor.retry_initial_ms, 50);
    assert_eq!(active.worker.concurrency, 4);
}

#[test]
fn explicit_descriptor_retention_is_a_floor_for_the_configured_value() {
    // Arrange
    let lowered = RetentionPolicy {
        connector_idempotency_s: 3_600,
        ..RetentionPolicy::default()
    };
    let default_policy = RetentionPolicy::default();

    // Act
    let floored = lowered.connector_idempotency_floor(Some(604_800));
    let raised = default_policy.connector_idempotency_floor(Some(3_600));
    let configured = lowered.connector_idempotency_floor(None);

    // Assert
    assert_eq!(floored, 604_800);
    assert_eq!(raised, 604_800);
    assert_eq!(configured, 3_600);
}

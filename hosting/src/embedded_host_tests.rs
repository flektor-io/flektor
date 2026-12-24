use super::pb::GetHostStatusResponse;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Mutex as SyncMutex;
use std::sync::{Arc, Mutex};
use std::time::Duration as TimeDuration;
use std::time::Duration;
use tracing::field::Field as FieldField;
use tracing::field::Visit as FieldVisit;
use tracing::span::Attributes as SpanAttributes;
use tracing::span::Id as SpanId;
use tracing::span::Record as SpanRecord;
use tracing::subscriber::with_default as SubscriberWithDefault;

use async_trait::async_trait;
use chrono::Utc;
use serde_json::{Value, json};
use tokio::sync::RwLock;

use super::pb::ExecutionDetail;
use super::{ControlErrorCode, control, trace_for_view};
use crate::contracts::configuration::{
    RuntimeConfigContext, RuntimeConfigProvider, RuntimeConfigSnapshot,
};
use crate::contracts::ports::{
    HostAdminStoreConnectorKey, HostAdminStorePort, HostDrainDisposition, HostDrainOutcome,
};
use crate::core_runtime::internal::DEFAULT_WATCH_POLL_INTERVAL_MS;
use crate::domain::context::{
    DefinitionHash, ExecutionContext, ProductScope, ProfileScope, ProfileSelector,
    RuntimeProfileBinding, RuntimeProfileRef, VersionedSecretRef,
};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FailureBehavior, NodeFailure};
use crate::domain::runtime::AdmissionSnapshot;
use crate::domain::state::{
    ErrorAttribution, ExecutionView, FeatureDecisionSnapshot, Timeline, TimelineEntry,
};
use crate::domain::utils::Version;
use crate::domain::workflow::{
    DefinitionDigest, ExecutionBinding, RemoteReference, RemoteReferenceType,
    RemoteResolutionClock, RemoteResolveError, ResolvedRemote, WorkflowDocument,
    WorkflowRegistryError, WorkflowStatus,
};
use crate::engine_core::host::plugin_status::{
    HostPluginIdentity, HostPluginPackageStatus, HostPluginState, HostPluginStatusProvider,
    HostPluginStatusSnapshot,
};
use crate::engine_core::host::{HostBuilder, RuntimeConfig};
use crate::engine_core::internal;
use crate::engine_core::internal::{
    ControlScope, EngineRuntimeConfig, ExecutionRef, FlektorRuntime, RestartReceipt,
    RestartReceiptOutcome, RuntimeConfigManager, RuntimeConfigReloadOptions,
};
use crate::protocol_impl::control::{ControlHost, ControlRequestContext};
use crate::protocol_impl::embedded_host::{
    EmbeddedControlHost, EmbeddedWatchState, SystemClock, canonical_document_bytes,
    canonical_document_digest, canonical_json, conversion, core_error, core_ref, detail,
    durable_error_envelope, ensure_scope, log_terminal_cleanup_failure, registration_response,
    registry_error, remote_provenance, remote_resolution_error, restart_receipt, summary,
    timeline_entry,
};

struct SequencedRuntimeConfigProvider(Mutex<VecDeque<RuntimeConfigSnapshot>>);

struct FixedPluginStatusProvider(Vec<HostPluginPackageStatus>);

#[derive(Default)]
struct LastDrainStore(Mutex<Option<HostDrainOutcome>>);

#[async_trait]
impl HostAdminStorePort for LastDrainStore {
    async fn load_admission_snapshot(&self) -> Result<Option<AdmissionSnapshot>, CoreError> {
        Ok(None)
    }

    async fn compare_and_set_admission_snapshot(
        &self,
        _expected_revision: u64,
        _snapshot: &AdmissionSnapshot,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn load_last_drain_outcome(&self) -> Result<Option<HostDrainOutcome>, CoreError> {
        Ok(self.0.lock().expect("drain store lock").clone())
    }

    async fn record_last_drain_outcome(&self, outcome: &HostDrainOutcome) -> Result<(), CoreError> {
        *self.0.lock().expect("drain store lock") = Some(outcome.clone());
        Ok(())
    }
}

#[tokio::test]
async fn terminal_signals_work_when_the_runtime_starts_before_the_control_host() {
    // Arrange
    let host = HostBuilder::in_memory().build().expect("Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    runtime.serve().expect("serve");

    // Act
    let control = EmbeddedControlHost::from_runtime("s".repeat(64), runtime).expect("control Host");

    // Assert
    assert!(control.terminal_signals_enabled);
}

async fn status_with_persisted_last_drain(outcome: HostDrainOutcome) -> GetHostStatusResponse {
    let token = "d".repeat(64);
    let store = Arc::new(LastDrainStore(Mutex::new(Some(outcome))));
    let replacement_host = HostBuilder::in_memory()
        .connector_port::<HostAdminStoreConnectorKey>(store as Arc<dyn HostAdminStorePort>)
        .build()
        .expect("replacement Host");
    let runtime = FlektorRuntime::from_host(replacement_host).expect("replacement runtime");
    let host = EmbeddedControlHost::from_runtime(token.clone(), runtime)
        .expect("replacement control Host");
    host.grant_test_organization(&token, "test-org");
    host.host_status(
        ControlRequestContext {
            authorization: Some(format!("Bearer {token}")),
        },
        ControlScope {
            organization: "test-org".into(),
            namespace: "acme".into(),
            environment: "prod".into(),
        },
    )
    .await
    .expect("GetHostStatus")
}

#[async_trait]
impl HostPluginStatusProvider for FixedPluginStatusProvider {
    async fn snapshot(&self, limit: usize) -> HostPluginStatusSnapshot {
        HostPluginStatusSnapshot {
            packages: self.0.iter().take(limit).cloned().collect(),
            truncated: self.0.len() > limit,
        }
    }
}

impl SequencedRuntimeConfigProvider {
    fn new() -> Self {
        Self(Mutex::new(VecDeque::from([
            Self::snapshot("initial", 64),
            Self::snapshot("updated", 65),
        ])))
    }

    fn snapshot(revision: &str, capacity: usize) -> RuntimeConfigSnapshot {
        let config = EngineRuntimeConfig {
            workflow_compiler_capacity: capacity,
            ..EngineRuntimeConfig::default()
        };
        let values = serde_json::to_value(config)
            .expect("runtime config serialization")
            .as_object()
            .expect("runtime config object")
            .clone();
        RuntimeConfigSnapshot::new(revision, values)
    }
}

#[async_trait]
impl RuntimeConfigProvider for SequencedRuntimeConfigProvider {
    async fn load(
        &self,
        _context: &RuntimeConfigContext,
    ) -> Result<RuntimeConfigSnapshot, CoreError> {
        self.0
            .lock()
            .expect("runtime config snapshot lock")
            .pop_front()
            .ok_or_else(|| CoreError::Message {
                message: "runtime config test provider is exhausted".into(),
            })
    }
}

type CapturedEvents = Arc<SyncMutex<Vec<Vec<(String, String)>>>>;

#[derive(Default)]
struct CapturingSubscriber(CapturedEvents);

impl tracing::Subscriber for CapturingSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _attributes: &SpanAttributes<'_>) -> SpanId {
        SpanId::from_u64(1)
    }

    fn record(&self, _span: &SpanId, _values: &SpanRecord<'_>) {}

    fn record_follows_from(&self, _span: &SpanId, _follows: &SpanId) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(Vec<(String, String)>);

        impl FieldVisit for Fields {
            fn record_debug(&mut self, field: &FieldField, value: &dyn fmt::Debug) {
                self.0.push((field.name().to_owned(), format!("{value:?}")));
            }

            fn record_str(&mut self, field: &FieldField, value: &str) {
                self.0.push((field.name().to_owned(), value.to_owned()));
            }
        }

        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        self.0.lock().expect("log capture lock").push(fields.0);
    }

    fn enter(&self, _span: &SpanId) {}

    fn exit(&self, _span: &SpanId) {}
}

#[test]
fn terminal_cleanup_log_keeps_safe_classification_without_execution_identity() {
    // Arrange
    let events = Arc::new(SyncMutex::new(Vec::new()));
    let subscriber = CapturingSubscriber(Arc::clone(&events));
    let error = internal::CoreError::Store {
        reason: "provider-secret-payload".into(),
    };

    // Act
    SubscriberWithDefault(subscriber, || {
        log_terminal_cleanup_failure("purge", &error);
    });

    // Assert
    let captured = events.lock().expect("log capture lock");
    let fields = captured.first().expect("one structured warning event");
    let field = |name: &str| {
        fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.as_str())
            .unwrap_or_else(|| panic!("missing structured field {name}"))
    };
    assert!(field("cleanup_phase").contains("purge"));
    assert!(!field("error_scope").is_empty());
    assert!(!field("error_code").is_empty());
    assert!(!field("error_category").is_empty());
    assert!(!fields.iter().any(|(name, _)| name == "correlation_id"));
    assert!(!format!("{fields:?}").contains("cleanup-correlation"));
    assert!(field("message").contains("retry policy exhausted"));
    assert!(!format!("{fields:?}").contains("provider-secret-payload"));
}

fn view(version: &str, status: WorkflowStatus) -> ExecutionView {
    ExecutionView {
        schema_version: 1,
        engine_semantics: Default::default(),
        pinned_protocol: None,
        program: None,
        random_seed: Some(4),
        generation: 2,
        execution: ExecutionRef::new("execution", "run").expect("execution"),
        target: Default::default(),
        definition: Arc::new(WorkflowDocument::default()),
        definition_hash: DefinitionHash::new("sha256:definition").expect("definition hash"),
        event: Default::default(),
        context: Default::default(),
        config: Default::default(),
        feature_decision_catalog_digest: Default::default(),
        runtime_config_revision: None,
        runtime_config_fingerprint: None,
        feature_decision_snapshot: FeatureDecisionSnapshot::empty(),
        extensions_state: BTreeMap::new(),
        workflow_extension_state: BTreeMap::new(),
        workflow_circuit_admission: None,
        workflow_extension_journal_changes: BTreeMap::new(),
        extension_versions: BTreeMap::new(),
        variables: Default::default(),
        state: Default::default(),
        kv_state: BTreeMap::new(),
        status,
        revision: 7,
        pending_invocations: BTreeMap::new(),
        metadata: ExecutionContext {
            workflow_id: "workflow".into(),
            version: version.into(),
            namespace: "acme".into(),
            environment: "prod".into(),
            scope: ProductScope {
                organization_id: "test-org".into(),
                project_id: "acme".into(),
                environment: "prod".into(),
            },
            ..Default::default()
        },
        started_at: Some(Utc::now()),
        finished_at: Some(Utc::now()),
        termination_error: None,
        retention: None,
        timeline: Timeline::default().into(),
        timeline_boundary: None,
        incidents: Vec::new(),
        nodes: BTreeMap::new().into(),
        hook_results: Vec::new(),
        control: Default::default(),
        pins: Default::default(),
    }
}

#[test]
fn execution_detail_exposes_definition_and_profile_pins() {
    // Arrange
    let mut execution = view("2.0.0", WorkflowStatus::Running);
    let definition = ExecutionBinding::new(
        ProductScope::new("acme", "orders", "prod").expect("scope"),
        "orders",
        Version::new(2, 0, 0),
        DefinitionDigest::from_canonical_bytes(b"orders-v2"),
    )
    .expect("definition binding")
    .with_version_tag("stable")
    .expect("version tag");
    execution.pins.definition = Some(definition);
    execution.pins.runtime_profile = Some(RuntimeProfileBinding {
        requested: ProfileSelector::pinned("payments", 3),
        effective: RuntimeProfileRef {
            profile_id: "payments".into(),
            version: 3,
            scope: ProfileScope::new("acme", Some("prod".into())),
            fingerprint: "sha256:profile".into(),
        },
        config_fingerprint: "sha256:config".into(),
        secret_refs: vec![
            VersionedSecretRef::new("payments-token", "payments/token", 1)
                .expect("test secret reference"),
        ],
        resolved_at: Utc::now(),
        ..Default::default()
    });

    // Act
    let detail = conversion::detail(&execution);

    // Assert
    assert_eq!(
        detail.definition.expect("definition pin").version_tag,
        "stable"
    );
    assert_eq!(
        detail
            .runtime_profile
            .expect("runtime profile pin")
            .secret_targets,
        ["payments/token"]
    );
}

#[test]
fn execution_trace_only_exposes_trace_id_when_span_export_is_enabled() {
    // Arrange
    let trace_id = "0af7651916cd43dd8448eb211c80319c";
    let mut execution = view("1.0.0", WorkflowStatus::Running);
    execution.metadata.trace_id = trace_id.into();

    // Act
    let disabled = trace_for_view(&execution, false);
    let enabled = trace_for_view(&execution, true);

    // Assert
    assert_eq!(disabled.trace_id, None);
    assert!(
        serde_json::to_value(&disabled)
            .expect("trace serializes")
            .get("traceId")
            .is_none()
    );
    assert_eq!(enabled.trace_id.as_deref(), Some(trace_id));
    assert_eq!(
        serde_json::to_value(&enabled).expect("trace serializes")["traceId"],
        trace_id
    );
}

#[test]
fn durable_error_for_cancelled_execution_ignores_an_earlier_node_failure() {
    // Arrange
    let mut cancelled = view("1.0.0", WorkflowStatus::Cancelled);
    cancelled.termination_error = Some("cancelled by operator".into());
    cancelled.timeline_mut().push(TimelineEntry {
        node_id: "retrying-node".into(),
        terminal_status: "failed".into(),
        failure: Some(NodeFailure::new(
            ErrorCode::NodeTimeout,
            "earlier attempt timed out",
            FailureBehavior::retry(),
        )),
        ..Default::default()
    });

    // Act
    let error = durable_error_envelope(&cancelled, "cancelled");

    // Assert
    assert_eq!(error.scope, "engine");
    assert_eq!(error.code_str(), "CANCELLED");
    assert_eq!(error.message, "cancelled by operator");
    assert_eq!(error.node, None);
}

#[test]
fn durable_error_for_failed_execution_uses_the_latest_terminal_node_failure() {
    // Arrange
    let mut failed = view("1.0.0", WorkflowStatus::Failed);
    failed.timeline_mut().extend([
        TimelineEntry {
            node_id: "first-node".into(),
            terminal_status: "failed".into(),
            failure: Some(NodeFailure::new(
                ErrorCode::NodeTimeout,
                "first node timed out",
                FailureBehavior::Fail,
            )),
            ..Default::default()
        },
        TimelineEntry {
            node_id: "terminal-node".into(),
            terminal_status: "failed".into(),
            failure: Some(NodeFailure::new(
                ErrorCode::AuthorizationDenied,
                "terminal node denied",
                FailureBehavior::Fail,
            )),
            ..Default::default()
        },
    ]);

    // Act
    let error = durable_error_envelope(&failed, "failed");

    // Assert
    assert_eq!(error.code_str(), "AUTHORIZATION_DENIED");
    assert_eq!(error.node.as_deref(), Some("terminal-node"));
    assert_eq!(error.message, "terminal node denied");
}

#[test]
fn durable_error_envelope_preserves_a_valid_application_operator_code() {
    // Arrange
    let mut failed = view("1.0.0", WorkflowStatus::Failed);
    let mut details = serde_json::Map::new();
    details.insert(
        "applicationCode".into(),
        Value::String("APP.SDK10.UNAVAILABLE".into()),
    );
    failed.timeline_mut().push(TimelineEntry {
        node_id: "lookup".into(),
        terminal_status: "failed".into(),
        failure: Some(
            NodeFailure::new(
                ErrorCode::NodeFailed,
                "service unavailable",
                FailureBehavior::Fail,
            )
            .with_details(details),
        ),
        ..Default::default()
    });

    // Act
    let error = durable_error_envelope(&failed, "failed");
    let wire = serde_json::to_value(&error).expect("error envelope serializes");

    // Assert
    assert_eq!(error.code_str(), "APP.SDK10.UNAVAILABLE");
    assert_eq!(error.node.as_deref(), Some("lookup"));
    assert_eq!(wire["scope"], "engine");
    assert_eq!(wire["category"], "unknown");
    assert_eq!(wire["retryable"], false);
    assert_eq!(wire["terminal"], false);
    assert_eq!(wire["details"]["applicationCode"], "APP.SDK10.UNAVAILABLE");
}

#[test]
fn durable_error_envelope_rejects_unsafe_application_code_overrides() {
    // Arrange
    let mut failed = view("1.0.0", WorkflowStatus::Failed);
    let mut details = serde_json::Map::new();
    details.insert(
        "applicationCode".into(),
        Value::String("APP.customer secret".into()),
    );
    failed.timeline_mut().push(TimelineEntry {
        node_id: "lookup".into(),
        terminal_status: "failed".into(),
        failure: Some(
            NodeFailure::new(
                ErrorCode::NodeFailed,
                "service unavailable",
                FailureBehavior::Fail,
            )
            .with_details(details),
        ),
        ..Default::default()
    });

    // Act
    let error = durable_error_envelope(&failed, "failed");

    // Assert
    assert_eq!(error.code_str(), "NODE_FAILED");
}

#[test]
fn embedded_projection_helpers_preserve_scope_versions_and_canonical_digests() {
    // Arrange
    let running = view("", WorkflowStatus::Running);
    let finished = view("2.1.0", WorkflowStatus::Succeeded);
    let entry = TimelineEntry {
        node_id: "node".into(),
        error_message: "failed".into(),
        attribution: Some(ErrorAttribution {
            id: "error".into(),
            activity: "activity".into(),
            node_id: "node".into(),
            code: ErrorCode::NodeFailed,
            phase: ErrorPhase::NodeRun,
            retryable: true,
            parent_error_id: Some("parent".into()),
        }),
        ..Default::default()
    };
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "acme".into(),
        environment: "prod".into(),
    };
    let remote = RemoteReference {
        reference_type: RemoteReferenceType::Http,
        source_ref: "https://example.com/workflow.json".into(),
        parameters: BTreeMap::new(),
        expected_digest: None,
        revision_hint: None,
        entrypoint: None,
    };
    let resolved = ResolvedRemote {
        bytes: br#"{}"#.to_vec(),
        immutable_reference: "https://example.com/workflow.json@sha256:abc".into(),
        resolved_revision: "sha256:abc".into(),
        source_ref: None,
        entrypoint: None,
        resolver: Some("http".into()),
        signature: None,
    };

    // Act
    let running_summary = summary(&running);
    let finished_summary = summary(&finished);
    let running_detail = detail(&running);
    let mapped_entry = timeline_entry(8, &entry);
    let canonical = canonical_json(json!({"z": [{"b": 2, "a": 1}], "a": true}));
    let document_bytes = canonical_document_bytes(&Default::default()).expect("document");
    let document_digest = canonical_document_digest(&Default::default()).expect("digest");
    let same_scope = ensure_scope(&running, &scope);
    let wrong_scope = ensure_scope(
        &running,
        &ControlScope {
            organization: "test-org".into(),
            namespace: "other".into(),
            environment: "prod".into(),
        },
    );
    let provenance = remote_provenance(&remote, &resolved).expect("provenance");
    let response = registration_response("workflow", "1.0.0", "digest", false);
    let reference = core_ref(&running.execution);
    let clock = <SystemClock as RemoteResolutionClock>::now(&SystemClock);

    // Assert
    assert_eq!(running_summary.workflow_version, "1.0.0");
    assert_eq!(finished_summary.workflow_version, "2.1.0");
    assert!(running_detail.redacted_view_json.starts_with(b"{"));
    assert_eq!(mapped_entry.error_code, "NODE_FAILED");
    assert_eq!(mapped_entry.parent_error_id, "parent");
    assert_eq!(canonical["a"], true);
    assert_eq!(canonical["z"][0]["a"], 1);
    assert!(!document_bytes.is_empty());
    assert!(document_digest.starts_with("sha256:"));
    assert!(same_scope.is_ok());
    assert!(wrong_scope.is_err());
    assert_eq!(provenance.source, "remote");
    assert_eq!(response.outcome, "Created");
    assert_eq!(reference.execution_id, "execution");
    assert!(clock > TimeDuration::ZERO);
}

#[tokio::test]
async fn embedded_error_and_watch_helpers_cover_terminal_and_failure_mappings() {
    // Arrange
    let execution = ExecutionRef::new("execution", "run").expect("execution");
    let runtime = Arc::new(RwLock::new(FlektorRuntime::in_memory().expect("runtime")));
    let mut watch = EmbeddedWatchState {
        runtime,
        execution: execution.clone(),
        scope: ControlScope {
            organization: "test-org".into(),
            namespace: "acme".into(),
            environment: "prod".into(),
        },
        cursor: 4,
        initial_snapshot: Some(ExecutionDetail::default()),
        pending: Default::default(),
        complete: false,
        poll_interval: Duration::from_millis(DEFAULT_WATCH_POLL_INTERVAL_MS),
    };
    let restart = RestartReceipt {
        source_execution: execution.clone(),
        new_execution: ExecutionRef::new("new", "run").expect("new execution"),
        outcome: RestartReceiptOutcome::Deduplicated,
        dedupe_key: "control:key".into(),
    };

    // Act
    let first_event = watch.next_event().await;
    let invalid = core_error("invalid request");
    let not_found = core_error("execution was not found");
    let conflict = core_error("revision conflict");
    let internal = core_error("backend failed");
    let registry = [
        registry_error(WorkflowRegistryError::NotFound),
        registry_error(WorkflowRegistryError::RegistrationConflict),
        registry_error(WorkflowRegistryError::UnsupportedTarget("wasm".into())),
        registry_error(WorkflowRegistryError::RegistrationRejected),
    ];
    let remote = [
        remote_resolution_error(RemoteResolveError::NotFound),
        remote_resolution_error(RemoteResolveError::Unauthorized),
        remote_resolution_error(RemoteResolveError::Timeout),
        remote_resolution_error(RemoteResolveError::Network { retryable: false }),
        remote_resolution_error(RemoteResolveError::DigestMismatch),
    ];
    let receipts = [
        restart_receipt(RestartReceipt {
            outcome: RestartReceiptOutcome::Created,
            ..restart.clone()
        }),
        restart_receipt(restart.clone()),
        restart_receipt(RestartReceipt {
            outcome: RestartReceiptOutcome::Conflict,
            ..restart
        }),
    ];

    // Assert
    assert!(matches!(first_event, Some(Ok(event)) if event.cursor == 4));
    assert_eq!(invalid.code, ControlErrorCode::InvalidArgument);
    assert_eq!(not_found.code, ControlErrorCode::NotFound);
    assert_eq!(conflict.code, ControlErrorCode::Conflict);
    assert_eq!(internal.code, ControlErrorCode::Internal);
    assert_eq!(registry[0].code, ControlErrorCode::NotFound);
    assert_eq!(registry[1].code, ControlErrorCode::Conflict);
    assert_eq!(remote[0].code, ControlErrorCode::NotFound);
    assert_eq!(remote[1].code, ControlErrorCode::PermissionDenied);
    assert_eq!(remote[2].code, ControlErrorCode::Unavailable);
    assert_eq!(remote[3].code, ControlErrorCode::InvalidArgument);
    assert_eq!(remote[4].code, ControlErrorCode::InvalidArgument);
    assert_eq!(receipts[0].outcome, "created");
    assert_eq!(receipts[1].outcome, "deduplicated");
    assert_eq!(receipts[2].outcome, "conflict");
}

#[tokio::test]
async fn embedded_host_authentication_and_constructor_limits_fail_closed() {
    // Arrange
    let token = "a".repeat(64);
    let host = EmbeddedControlHost::new(token.clone()).expect("host");
    let valid_context = ControlRequestContext {
        authorization: Some(format!("Bearer {token}")),
    };
    let invalid_context = ControlRequestContext {
        authorization: Some("Bearer wrong".into()),
    };

    // Act
    let valid_authentication = host.authenticate(&valid_context);
    let invalid_authentication = host.authenticate(&invalid_context);
    let short_token = EmbeddedControlHost::new("short");
    let short_control_token =
        EmbeddedControlHost::with_port_bridge("short", "in-memory://bridge", "b".repeat(64)).await;
    let empty_endpoint =
        EmbeddedControlHost::with_port_bridge(token.clone(), "", "b".repeat(64)).await;
    let short_bridge_token =
        EmbeddedControlHost::with_port_bridge(token, "in-memory://bridge", "short").await;
    let shutdown = host.shutdown(TimeDuration::from_millis(1)).await;

    // Assert
    assert!(valid_authentication.is_ok());
    assert_eq!(
        invalid_authentication.expect_err("invalid token").code,
        ControlErrorCode::Unauthenticated
    );
    assert!(short_token.is_err());
    assert!(short_control_token.is_err());
    assert!(empty_endpoint.is_err());
    assert!(short_bridge_token.is_err());
    assert!(shutdown.is_ok());
}

#[tokio::test]
async fn runtime_config_reload_does_not_change_the_host_token() {
    // Arrange
    let original_token = "a".repeat(64);
    let replacement_token = "b".repeat(64);
    let runtime = FlektorRuntime::create_with_provider(
        RuntimeConfig::test(),
        Arc::new(SequencedRuntimeConfigProvider::new()),
        RuntimeConfigContext::default(),
        RuntimeConfigReloadOptions::default(),
    )
    .await
    .expect("runtime");
    let host =
        EmbeddedControlHost::from_runtime(original_token.clone(), runtime).expect("embedded host");
    let manager = host.runtime.read().await.runtime_config();
    let original_context = ControlRequestContext {
        authorization: Some(format!("Bearer {original_token}")),
    };
    let replacement_context = ControlRequestContext {
        authorization: Some(format!("Bearer {replacement_token}")),
    };

    // Act
    let reloaded = manager.reload().await.expect("runtime config reload");
    let original_authentication = host.authenticate(&original_context);
    let replacement_authentication = host.authenticate(&replacement_context);

    // Assert
    assert!(reloaded);
    assert_eq!(manager.config().await.workflow_compiler_capacity, 65);
    assert!(original_authentication.is_ok());
    assert_eq!(
        replacement_authentication
            .expect_err("replacement token must require a restart")
            .code,
        ControlErrorCode::Unauthenticated
    );
}

#[tokio::test]
async fn read_only_host_diagnostics_require_the_same_scope_as_get_info() {
    // Arrange
    let token = "c".repeat(64);
    let host = EmbeddedControlHost::new(token.clone()).expect("host");
    host.grant_test_organization(&token, "test-org");
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {token}")),
    };
    let invalid = ControlScope::default();
    let valid = ControlScope {
        organization: "test-org".into(),
        namespace: "acme".into(),
        environment: "prod".into(),
    };

    // Act
    let info_invalid = host.info(context.clone(), invalid.clone()).await;
    let effective_invalid = host.effective_config(context.clone(), invalid).await;
    let status_invalid = host
        .host_status(context.clone(), ControlScope::default())
        .await;
    let info_valid = host.info(context.clone(), valid.clone()).await;
    let effective_valid = host.effective_config(context, valid).await;
    let status_valid = host
        .host_status(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            ControlScope {
                organization: "test-org".into(),
                namespace: "acme".into(),
                environment: "prod".into(),
            },
        )
        .await;

    // Assert
    let info_error = info_invalid.expect_err("info scope");
    let effective_error = effective_invalid.expect_err("effective scope");
    let status_error = status_invalid.expect_err("status scope");
    assert_eq!(info_error.code, effective_error.code);
    assert_eq!(effective_error.code, status_error.code);
    assert!(info_valid.is_ok());
    assert!(effective_valid.is_ok());
    assert!(status_valid.is_ok());
}

#[tokio::test]
async fn get_info_keeps_its_existing_response_shape() {
    // Arrange
    let token = "i".repeat(64);
    let host = EmbeddedControlHost::new(token.clone()).expect("host");
    host.grant_test_organization(&token, "test-org");
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {token}")),
    };
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "acme".into(),
        environment: "prod".into(),
    };

    // Act
    let response = host.info(context, scope).await.expect("GetInfo");

    // Assert
    assert_eq!(response.capabilities.len(), 10);
    assert_eq!(response.required_actions.len(), 9);
    assert_eq!(response.event_retention_seconds, 0);
    assert!(response.plugin_packages.is_empty());
    assert!(response.descriptor.is_some());
}

#[tokio::test]
async fn host_profile_identity_is_exposed_by_get_info_and_host_status() {
    // Arrange
    let token = "p".repeat(64);
    let mut host = EmbeddedControlHost::new(token.clone()).expect("host");
    host.grant_test_organization(&token, "test-org");
    Arc::get_mut(&mut host)
        .expect("exclusive Host")
        .host_profile = Some(("stateless".into(), 1));
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {token}")),
    };
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "acme".into(),
        environment: "prod".into(),
    };

    // Act
    let info = host
        .info(context.clone(), scope.clone())
        .await
        .expect("GetInfo");
    let status = host
        .host_status(context, scope)
        .await
        .expect("GetHostStatus");

    // Assert
    let info_profile = info
        .descriptor
        .expect("descriptor")
        .profile
        .expect("profile identity");
    let status_profile = status.profile.expect("profile identity");
    assert_eq!(info_profile.id, "stateless");
    assert_eq!(info_profile.version, 1);
    assert_eq!(status_profile.id, "stateless");
    assert_eq!(status_profile.version, 1);
    assert!(!status.schedules.expect("schedule status").durable);
}

#[tokio::test]
async fn persisted_last_drain_outcome_is_reported_in_host_status() {
    // Arrange
    let graceful = status_with_persisted_last_drain(HostDrainOutcome {
        outcome: HostDrainDisposition::Completed,
        deadline_ms: 1000,
        pending: 0,
        aborted: 0,
        finished_at: Utc::now(),
    })
    .await;
    let forced = status_with_persisted_last_drain(HostDrainOutcome {
        outcome: HostDrainDisposition::Forced,
        deadline_ms: 0,
        pending: 4,
        aborted: 2,
        finished_at: Utc::now(),
    })
    .await;

    // Act
    let graceful_drain = graceful.last_drain.expect("graceful last drain");
    let forced_drain = forced.last_drain.expect("forced last drain");

    // Assert
    assert_eq!(graceful_drain.outcome, "completed");
    assert_eq!(graceful_drain.deadline_ms, 1000);
    assert_eq!(graceful_drain.pending, 0);
    assert_eq!(graceful_drain.aborted, 0);
    assert_eq!(forced_drain.outcome, "forced");
    assert_eq!(forced_drain.deadline_ms, 0);
    assert_eq!(forced_drain.pending, 4);
    assert_eq!(forced_drain.aborted, 2);
    assert_eq!(
        forced_drain
            .observation
            .expect("last drain observation")
            .source,
        "live"
    );
}

#[tokio::test]
async fn get_host_status_exposes_plugin_identity_lifecycle_and_pin_count() {
    // Arrange
    let token = "s".repeat(64);
    let identity = HostPluginIdentity {
        package_id: "flektor.connector.http".into(),
        version: "1.2.3".into(),
        target_triple: "aarch64-apple-darwin".into(),
        artifact_sha256: "sha256:artifact".into(),
    };
    let runtime_host = HostBuilder::in_memory().build().expect("Host");
    let runtime_config =
        RuntimeConfigManager::from_config(EngineRuntimeConfig::default()).expect("runtime config");
    let runtime = FlektorRuntime::from_host_with_runtime_manager_and_plugin_status(
        runtime_host,
        runtime_config,
        Some(Arc::new(FixedPluginStatusProvider(vec![
            HostPluginPackageStatus {
                desired_identity: Some(identity.clone()),
                applied_identity: Some(identity.clone()),
                state: HostPluginState::Active,
                installed: true,
                verified: true,
                active: true,
                ..HostPluginPackageStatus::default()
            },
        ]))),
    )
    .expect("runtime");
    let host = EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control host");
    host.grant_test_organization(&token, "test-org");
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {token}")),
    };
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "acme".into(),
        environment: "prod".into(),
    };

    // Act
    let response = host
        .host_status(context, scope)
        .await
        .expect("GetHostStatus");
    let rendered = serde_json::to_string(&response).expect("status JSON");

    // Assert
    let plugin = response
        .plugin_packages
        .first()
        .expect("plugin package status");
    assert_eq!(plugin.state, "active");
    assert!(plugin.installed);
    assert!(plugin.verified);
    assert!(plugin.active);
    assert!(!plugin.failed);
    assert_eq!(plugin.pin_count, 0);
    assert!(plugin.pins_available);
    let desired = plugin
        .desired_identity
        .as_ref()
        .expect("desired package identity");
    let applied = plugin
        .applied_identity
        .as_ref()
        .expect("applied package identity");
    assert_eq!(desired.package_id, identity.package_id);
    assert_eq!(desired.version, identity.version);
    assert_eq!(desired.target_triple, identity.target_triple);
    assert_eq!(desired.artifact_sha256, identity.artifact_sha256);
    assert_eq!(applied, desired);
    assert!(!rendered.contains("secret"));
    assert!(!response.plugin_packages_truncated);
}

#[tokio::test]
async fn host_status_exposes_safe_error_codes_without_secret_values() {
    // Arrange
    let token = "h".repeat(64);
    let host = EmbeddedControlHost::new(token.clone()).expect("host");
    host.grant_test_organization(&token, "test-org");
    let manager = { host.runtime.read().await.runtime_config() };
    let invalid = RuntimeConfigSnapshot::new(
        "sentinel-revision",
        serde_json::from_value(json!({
            "worker": {"ownerId": "sentinel-config-value"},
            "workflowCompilerCapacity": 0,
            "egressOrigins": ["https://sentinel.example"]
        }))
        .expect("runtime config values"),
    );
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {token}")),
    };
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "acme".into(),
        environment: "prod".into(),
    };

    // Act
    let _ = manager.apply(invalid).await;
    let response = host.host_status(context, scope).await.expect("host status");
    let rendered = serde_json::to_string(&response).expect("response json");
    let config = response.config.as_ref().expect("config projection");
    let cluster = response
        .cluster
        .as_ref()
        .expect("cluster status projection");

    // Assert
    assert_eq!(
        config
            .last_rejection
            .as_ref()
            .expect("typed rejection")
            .code,
        "SCHEMA"
    );
    assert!(
        config
            .last_rejection
            .as_ref()
            .is_some_and(|rejection| rejection.keys.is_empty())
    );
    assert!(config.last_error_code.is_empty());
    assert!(config.last_error_field.is_empty());
    assert!(!rendered.contains(&token));
    assert!(!rendered.contains("egressOrigins"));
    assert!(!rendered.contains("sentinel-config-value"));
    assert!(!rendered.contains("sentinel.example"));
    assert!(!cluster.membership_available);
    assert!(!cluster.stale_claims_recent_available);
    assert!(cluster.self_owner_fingerprint.is_empty());
}

#[tokio::test]
async fn effective_config_never_contains_the_token_egress_origins_or_credentials() {
    // Arrange
    let token = "d".repeat(64);
    let mut host = EmbeddedControlHost::new(token.clone()).expect("host");
    host.grant_test_organization(&token, "test-org");
    Arc::get_mut(&mut host)
        .expect("new host is uniquely owned")
        .capacity_findings
        .push(json!({
            "rule": "sessions_capacity",
            "keys": ["sessions.maxResultSessions"],
            "message": "Configured result sessions are below the declared load estimate.",
            "severity": "warning"
        }));
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {token}")),
    };
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "acme".into(),
        environment: "prod".into(),
    };
    let secrets = [
        ("token", json!(token)),
        ("egressOrigins", json!(["https://secret.example"])),
        ("credentials", json!({"password": "secret-value"})),
        ("portBridgeToken", json!("bridge-token-value")),
    ];

    // Act
    let response = host
        .effective_config(context, scope)
        .await
        .expect("effective config");
    let rendered = serde_json::to_string(&response).expect("response json");

    // Assert
    assert!(!rendered.contains(&token));
    assert!(!rendered.to_ascii_lowercase().contains("egressorigin"));
    assert!(!rendered.to_ascii_lowercase().contains("credential"));
    assert!(!rendered.contains("bridge-token-value"));
    assert!(
        response
            .entries
            .iter()
            .any(|entry| entry.path == "resultReservationMs")
    );
    let findings = response
        .entries
        .iter()
        .find(|entry| entry.path == "capacity.findings")
        .expect("effective config exposes capacity findings");
    assert_eq!(
        serde_json::from_str::<Value>(&findings.value_json).expect("finding JSON"),
        json!([{
            "rule": "sessions_capacity",
            "keys": ["sessions.maxResultSessions"],
            "message": "Configured result sessions are below the declared load estimate.",
            "severity": "warning"
        }])
    );
    for (path, value) in secrets {
        assert!(!control::exportable_host_option(path, &value), "{path}");
    }
    assert!(control::exportable_host_option(
        "allowPrivateNetworks",
        &json!(false)
    ));
    assert!(!control::exportable_host_option(
        "resultReservationMs",
        &json!("5000")
    ));
}

#[test]
fn contract_files_include_the_new_rpc() {
    // Arrange
    let proto = include_str!("../proto/transport/proto/flektor_control_v1.proto");
    let retry_catalog = include_str!("../resources/contracts/retry-catalog.json");
    let matrix = include_str!("../resources/contracts/sdk-capability-matrix.json");
    let baseline = include_str!("../resources/contracts/contract-baseline.json");

    // Act
    let proto_declares_rpc = proto.contains("rpc GetEffectiveConfig(");
    let catalog_lists_method =
        retry_catalog.contains("flektor.control.v1.ControlService.GetEffectiveConfig");
    let matrix_lists_capability = matrix.contains("\"control.effective-config\"");
    let baseline_lists_method =
        baseline.contains("flektor.control.v1.ControlService.GetEffectiveConfig");
    let host_status_rpc = proto.contains("rpc GetHostStatus(");
    let host_status_catalog =
        retry_catalog.contains("flektor.control.v1.ControlService.GetHostStatus");
    let host_status_matrix = matrix.contains("\"host-status\"");
    let host_status_baseline = baseline.contains("flektor.control.v1.ControlService.GetHostStatus");

    // Assert
    assert!(proto_declares_rpc);
    assert!(catalog_lists_method);
    assert!(matrix_lists_capability);
    assert!(baseline_lists_method);
    assert!(host_status_rpc);
    assert!(host_status_catalog);
    assert!(host_status_matrix);
    assert!(host_status_baseline);
}

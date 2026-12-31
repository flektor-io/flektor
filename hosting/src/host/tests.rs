use std::any::Any;
use std::collections::BTreeMap;
use std::mem::take as MemTake;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::time::timeout;

use crate::adapters::engine_membership::InMemoryEngineMembership;
use crate::application::operators::{BuiltinOperators, Mapping};
use crate::contracts::configuration::DecisionBudgetConfig;
use crate::contracts::ports::{
    ActivationCompletion, ActivationIntent, ActivationReceipt, AuthorizationDecision,
    AuthorizationPermission, AuthorizationPort, AuthorizationRequest, BlobOffloadConfig,
    BuiltinRegistry, ConnectorKey, DURABLE_ACTIVATION_CAPABILITIES_V1, DecisionTracePort,
    DurableActivationCancelRequest, DurableActivationClaimRequest, DurableActivationConnectorKey,
    DurableActivationError, DurableActivationLease, DurableActivationPort,
    DurableActivationReconcileRequest, DurableActivationRecord, DurableActivationReleaseRequest,
    DurableActivationRenewal, EngineMembershipConfig, EngineMembershipState, EventDeliveryPolicy,
    JobConsumer, JobQueue, LogRecord, LogSink as LogSinkPort, MetricRecord, MetricsSink,
    PersistenceCapabilities, PlacementPort, ResourceLifecycle, RuntimeEvent, RuntimeEventSink,
    RuntimePorts, SecretError, SecretProvider, SemanticCommitRequest, StateStorePort,
};
use crate::contracts::telemetry::{
    DecisionTraceEvent, DecisionTraceLevel, DecisionTraceLimits, WorkflowMetricsBudgets,
};
use crate::core_runtime::execution::TestIdGen;
use crate::core_runtime::internal::EngineIdentityOptions;
use crate::core_runtime::local::volatile::{
    VolatileClock, VolatileExecutionStore, VolatileJobQueue, VolatileStateStore,
};
use crate::domain::context::{
    Capability, Locality, NodeContext, ProfileSelector, SelectorFingerprint, WorkerDescriptor,
    WorkerSelector,
};
use crate::domain::error::{CoreError, FlektorError};
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::runtime::{AdmissionSelector, SecretString};
use crate::domain::state::Job;
use crate::domain::state::RetentionPolicy;
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
#[cfg(feature = "yaml")]
use crate::domain::workflow::DocumentHash;
use crate::domain::workflow::{
    DefinitionError, DefinitionTrustRootPort, LimitSet, Workflow, WorkflowDocument,
};
use crate::engine_core::internal::UnregisteredFunctionResolver;

use super::observability::ObservabilityBundle;
use super::persistence::PersistenceBundle;
use super::queue::QueueBundle;
use crate::contracts::ports;
use crate::engine_core::host::builder::{AdapterBundle, ConnectorAdapter, HostBuilder};
use crate::engine_core::host::config::{
    AdapterRef, BuiltinsConfig, ConnectorBindingConfig, DecisionTraceConfig, HostConfig,
    LaneBindingConfig, OperationBindingConfig, PortBindingConfig, ProfileBindingConfig,
    RemoteFailurePolicy, RemotePortClass, RemotePortConfig, WorkerBindingConfig,
};
use crate::engine_core::host::diagnostics::{
    DiagnosticSeverity, HostDiagnostic, HostDiagnosticCode,
};
use crate::engine_core::host::host_state::{HostError, HostLifecycleState};
use crate::engine_core::host::product::{
    FlektorRuntime, RuntimeConfig, RuntimeProfile, WorkflowSource,
};
use crate::engine_core::host::state::{
    Bindings, HostMode, HostState, LaneBinding, OperationBinding, OperationKind, ProfileBinding,
    WorkerBinding,
};
use flektor_plugin_sdk::{ConnectorPackageManifest, StaticConnectorPackage};

mod lifecycle;

struct TestConnectorKey;

impl ConnectorKey for TestConnectorKey {
    type Port = u32;

    const NAME: &'static str = "test.connector";
}

fn document_with(id: &str, nodes: Vec<NodeDefinition>) -> WorkflowDocument {
    WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: id.into(),
            entry: nodes
                .first()
                .map(|node| vec![node.id.clone()])
                .unwrap_or_default(),
            event_schema: Some(JsonMap::from_iter([(
                String::from("type"),
                Value::String("object".into()),
            )])),
            ..Workflow::default()
        },
        nodes,
    )
}

fn mapping_document() -> WorkflowDocument {
    document_with(
        "facade-test",
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    )
}

fn node(id: &str, operation: Operation) -> NodeDefinition {
    NodeDefinition {
        id: id.into(),
        operation,
        ..NodeDefinition::default()
    }
}

fn selector(label: &str, value: &str) -> WorkerSelector {
    WorkerSelector {
        required_labels: BTreeMap::from([(label.into(), value.into())]),
        ..WorkerSelector::default()
    }
}

#[test]
fn host_builder_starts_with_the_core_package_only() {
    let host = HostBuilder::new().build().expect("core host");
    assert!(host.registry().lookup("MAPPING").is_some());
}

#[derive(Default)]
struct AllowAuthorization;

#[async_trait]
impl AuthorizationPort for AllowAuthorization {
    async fn authorize(
        &self,
        _request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        Ok(AuthorizationDecision::Allow {
            decision_id: "decision".into(),
            policy_revision: "revision".into(),
            granting_permission: AuthorizationPermission::WorkflowStart,
        })
    }
}

#[derive(Default)]
struct Secrets;

#[async_trait]
impl SecretProvider for Secrets {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        Ok(SecretString::new(name))
    }
}

#[derive(Default)]
struct TrustRoot;

#[async_trait]
impl DefinitionTrustRootPort for TrustRoot {
    async fn ed25519_public_key(&self, _key_id: &str) -> Result<Option<Vec<u8>>, DefinitionError> {
        Ok(None)
    }
}

#[derive(Default)]
struct Trace;

#[async_trait]
impl DecisionTracePort for Trace {
    async fn emit(
        &self,
        _context: &NodeContext,
        _event: DecisionTraceEvent,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

#[derive(Default)]
struct EventSink;

#[async_trait]
impl RuntimeEventSink for EventSink {
    async fn emit(&self, _context: &NodeContext, _event: RuntimeEvent) -> Result<(), CoreError> {
        Ok(())
    }
}

#[derive(Default)]
struct LogSink;

#[async_trait]
impl ports::LogSink for LogSink {
    async fn emit(&self, _context: &NodeContext, _record: LogRecord) -> Result<(), CoreError> {
        Ok(())
    }
}

struct MetricsCollector {
    records: Mutex<Vec<MetricRecord>>,
}

#[async_trait]
impl MetricsSink for MetricsCollector {
    async fn emit(&self, _context: &NodeContext, record: MetricRecord) -> Result<(), CoreError> {
        self.records.lock().expect("metrics lock").push(record);
        Ok(())
    }
}

#[derive(Default)]
struct Placement;

#[async_trait]
impl PlacementPort for Placement {
    async fn register(
        &self,
        _context: &NodeContext,
        _descriptor: WorkerDescriptor,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn observe(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
        _at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn set_draining(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
        _draining: bool,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn candidates(
        &self,
        _context: &NodeContext,
        _selector: &WorkerSelector,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(Vec::new())
    }

    async fn descriptor(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
    ) -> Result<Option<WorkerDescriptor>, CoreError> {
        Ok(None)
    }

    async fn workers(&self, _context: &NodeContext) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(Vec::new())
    }

    async fn scan_stale(
        &self,
        _context: &NodeContext,
        _now: chrono::DateTime<chrono::Utc>,
        _threshold: Duration,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(Vec::new())
    }

    async fn recover_stale(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
        _expected_generation: u64,
        _at: chrono::DateTime<chrono::Utc>,
    ) -> Result<WorkerDescriptor, CoreError> {
        Err(CoreError::Message {
            message: "no stale worker".into(),
        })
    }

    async fn notify_on_compatible(
        &self,
        _context: &NodeContext,
        _fingerprint: &SelectorFingerprint,
        _selector: &WorkerSelector,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

struct Resource {
    name: &'static str,
    healthy: AtomicBool,
    fail_shutdown: bool,
    quiesced: AtomicUsize,
}

#[async_trait]
impl ResourceLifecycle for Resource {
    fn name(&self) -> &str {
        self.name
    }

    fn quiesce(&self) {
        self.quiesced.fetch_add(1, Ordering::Relaxed);
    }

    async fn health(&self) -> Result<(), CoreError> {
        self.healthy
            .load(Ordering::Acquire)
            .then_some(())
            .ok_or_else(|| CoreError::Message {
                message: "resource unavailable".into(),
            })
    }

    async fn shutdown(&self, _deadline: Duration) -> Result<(), CoreError> {
        if self.fail_shutdown {
            Err(CoreError::Message {
                message: "resource shutdown failed".into(),
            })
        } else {
            Ok(())
        }
    }
}

fn valid_remote_port() -> RemotePortConfig {
    RemotePortConfig {
        kind: "state".into(),
        endpoint: "https://adapter.example/state".into(),
        class: RemotePortClass::RemotableWithBudget,
        deadline_ms: Some(50),
        failure_policy: RemoteFailurePolicy::RejectAdmission,
    }
}

#[test]
fn builder_loads_every_public_configuration_path_and_round_trips_it() {
    let queue = VolatileJobQueue::new(8);
    let state = VolatileStateStore::new();
    let state_port: Arc<dyn StateStorePort> = state;
    let resource = Arc::new(Resource {
        name: "resource",
        healthy: AtomicBool::new(true),
        fail_shutdown: false,
        quiesced: AtomicUsize::default(),
    });
    let limits = LimitSet::default();
    let config = HostConfig {
        profiles: vec![ProfileBindingConfig {
            id: "profile".into(),
            version: Some(2),
            namespace: Some("tenant".into()),
            config: JsonMap::from_iter([(String::from("enabled"), Value::Bool(true))]),
        }],
        workers: vec![WorkerBindingConfig {
            labels: JsonMap::from_iter([
                (String::from("zone"), json!("local")),
                (String::from("ignored"), json!(true)),
            ]),
            capabilities: vec!["mapping".into()],
            locality: Some("local".into()),
        }],
        lanes: vec![LaneBindingConfig {
            name: "main".into(),
            max_concurrent: Some(2),
            limits: Some(limits.clone()),
        }],
        jobs: Some(AdapterRef::new("jobs")),
        operations: vec![
            OperationBindingConfig {
                name: "declared".into(),
                endpoint: None,
                ..OperationBindingConfig::default()
            },
            OperationBindingConfig {
                name: "endpoint".into(),
                endpoint: Some("https://operation.example".into()),
                ..OperationBindingConfig::default()
            },
        ],
        builtins: Some(BuiltinsConfig {
            all: false,
            kinds: vec!["mapping".into()],
        }),
        authorization: Some(AdapterRef::new("authorization")),
        secrets: Some(AdapterRef::new("secrets")),
        limits: Some(limits),
        retention: Some(RetentionPolicy::default()),
        blob_offload: Some(BlobOffloadConfig::default()),
        event_delivery: Some(EventDeliveryPolicy::default()),
        decision_budget: Some(DecisionBudgetConfig::default()),
        decision_trace: Some(DecisionTraceConfig {
            adapter: Some(AdapterRef::new("decision_trace")),
            level: Some(DecisionTraceLevel::Summary),
            limits: Some(DecisionTraceLimits::default()),
        }),
        event_sink: Some(AdapterRef::new("event_sink")),
        log_sink: Some(AdapterRef::new("log_sink")),
        extensions: vec!["cfg.extension".into()],
        connector_ports: vec![ConnectorBindingConfig {
            name: "connector".into(),
            adapter: AdapterRef::new("connector"),
        }],
        ports: vec![PortBindingConfig {
            kind: "state".into(),
            adapter: AdapterRef::new("state"),
        }],
        remote_ports: vec![valid_remote_port()],
        resources: vec![AdapterRef::new("resource")],
        ..HostConfig::default()
    };

    let builder = HostBuilder::new()
        .port("state", state_port)
        .expect("state port")
        .jobs(queue.clone())
        .queue(queue.clone(), queue.clone())
        .store(VolatileExecutionStore::new(Some(queue)))
        .clock(Arc::new(VolatileClock::default()))
        .id_generator(Arc::new(TestIdGen::default()))
        .authorization(Arc::new(AllowAuthorization))
        .secrets(Arc::new(Secrets))
        .trust_root(Arc::new(TrustRoot))
        .placement_port(Arc::new(Placement))
        .worker(
            JsonMap::from_iter([(String::from("zone"), json!("local"))]),
            ["mapping"],
            Some(Locality::Local),
        )
        .profile("profile", Some(2), Some("tenant".into()), JsonMap::new())
        .lane("main", Some(2), Some(LimitSet::default()))
        .operation_handler("handler", Arc::new(|| Box::new(Mapping::new(None))))
        .operation_endpoint("endpoint", "https://operation.example")
        .builtins(BuiltinsConfig {
            all: false,
            kinds: vec!["mapping".into()],
        })
        .limits(LimitSet::default())
        .retention(RetentionPolicy::default())
        .blob_offload(BlobOffloadConfig::default())
        .event_delivery(EventDeliveryPolicy::default())
        .decision_budget(DecisionBudgetConfig::default())
        .decision_trace(
            Some(Arc::new(Trace)),
            Some(DecisionTraceLevel::Summary),
            Some(DecisionTraceLimits::default()),
        )
        .event_sink(Arc::new(EventSink))
        .log_sink(Arc::new(LogSink))
        .extension("manual.extension")
        .connector_port_named("connector", Arc::new(7_u32))
        .resource(resource)
        .load(config);

    let host = builder.build().expect("fully configured host");
    assert!(host.jobs().is_some());
    assert!(host.consumer().is_some());
    assert!(host.store().is_some());
    assert!(host.clock().is_some());
    assert!(host.id_generator().is_some());
    assert!(host.ports().has("state"));
    assert!(host.ports().has("manual.extension"));
    assert!(host.ports().has("cfg.extension"));
    assert_eq!(host.config().profiles.len(), 2);
    assert_eq!(host.config().workers[0].locality.as_deref(), Some("local"));
    assert_eq!(host.config().lanes[0].name, "main");
    assert_eq!(host.config().operations.len(), 4);
    assert_eq!(host.config().remote_ports, vec![valid_remote_port()]);
}

#[test]
fn builder_reports_invalid_ports_adapters_and_remote_references() {
    let invalid_remote = RemotePortConfig {
        kind: "id_generator".into(),
        endpoint: "https://adapter.example/clock".into(),
        class: RemotePortClass::Remotable,
        deadline_ms: None,
        failure_policy: RemoteFailurePolicy::FailHost,
    };
    let error = HostBuilder::new()
        .load(HostConfig {
            remote_ports: vec![invalid_remote],
            ..HostConfig::default()
        })
        .build()
        .err()
        .expect("id generator cannot be remote");
    assert!(error.to_string().contains("<redacted>"));

    let error = HostBuilder::new()
        .load(HostConfig {
            jobs: Some(AdapterRef::new("missing-jobs")),
            ..HostConfig::default()
        })
        .build()
        .err()
        .expect("missing adapter");
    assert!(error.to_string().contains("<redacted>"));

    let mismatch = Arc::new(ConnectorAdapter::new(
        "other.extension",
        Arc::new(1_u32) as Arc<dyn Any + Send + Sync>,
    ));
    assert!(
        HostBuilder::new()
            .port("extension", mismatch)
            .err()
            .expect("extension mismatch")
            .to_string()
            .contains("<redacted>")
    );

    let wrong_kind = Arc::new(ConnectorAdapter::new(
        "wrong",
        Arc::new(1_u32) as Arc<dyn Any + Send + Sync>,
    ));
    assert!(
        HostBuilder::new()
            .port("state", wrong_kind)
            .err()
            .expect("wrong port adapter")
            .to_string()
            .contains("<redacted>")
    );

    let erased: Arc<dyn Any + Send + Sync> = Arc::new(1_u32);
    assert!(HostBuilder::new().port("extension", erased).is_err());

    let matching = Arc::new(ConnectorAdapter::new(
        "extension",
        Arc::new(1_u32) as Arc<dyn Any + Send + Sync>,
    ));
    let host = HostBuilder::new()
        .port("extension", matching)
        .expect("matching extension")
        .build()
        .expect("extension host");
    assert!(host.ports().has("extension"));

    let host = HostBuilder::new()
        .connector_port::<TestConnectorKey>(Arc::new(7))
        .build()
        .expect("typed connector host");
    assert!(host.ports().has("test.connector"));

    let error = HostBuilder::new()
        .extension("state")
        .build()
        .err()
        .expect("built-in names cannot be extensions");
    assert!(error.to_string().contains("<redacted>"));

    let error = HostBuilder::new()
        .load(HostConfig {
            ports: vec![PortBindingConfig {
                kind: String::new(),
                adapter: AdapterRef::new("missing"),
            }],
            ..HostConfig::default()
        })
        .build()
        .err()
        .expect("empty runtime port");
    assert!(error.to_string().contains("<redacted>"));
}

#[test]
fn builder_installs_all_and_selected_builtins_and_detects_duplicates() {
    let selected = HostBuilder::new()
        .builtins(BuiltinsConfig {
            all: false,
            kinds: vec!["mapping".into(), " ".into(), "missing".into()],
        })
        .build()
        .expect("selected builtins");
    assert!(selected.registry().lookup("mapping").is_some());
    assert!(selected.registry().lookup("delay").is_none());

    let all = HostBuilder::new()
        .builtins_all()
        .build()
        .expect("all builtins");
    assert!(all.registry().lookup("delay").is_some());
    assert!(BuiltinOperators::builtin_kinds().contains("MAPPING"));
    assert!(BuiltinOperators::builtin_kinds().contains("DELAY"));

    let existing = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let error = HostBuilder::new()
        .registry(existing)
        .builtins_all()
        .build()
        .err()
        .expect("duplicate builtin catalog");
    assert!(error.to_string().contains("<redacted>"));
}

#[test]
fn builder_reports_missing_runtime_ports_from_admitted_documents() {
    let delay = document_with("missing-port", vec![node("delay", Operation::Delay)]);
    let diagnostics = HostBuilder::new().check(&delay);
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic.selector == "scheduler")
    );

    let custom = document_with(
        "admission-start",
        vec![node("custom", Operation::Custom("vendor.custom".into()))],
    );
    let mut host = HostBuilder::new().build().expect("host");
    host.check(&custom);
    assert!(matches!(host.start(), Err(HostError::Admission(_))));
}

#[test]
fn durable_promises_require_an_authority_before_admission() {
    // Arrange
    let mut promise_node = node("promise", Operation::Promise);
    promise_node.input.insert("mode".into(), json!("create"));
    let promise = document_with("durable-promise-preflight", vec![promise_node]);

    // Act
    let diagnostics = HostBuilder::new().builtins_all().check(&promise);

    // Assert
    assert!(diagnostics.iter().any(|diagnostic| {
        diagnostic.code == HostDiagnosticCode::MissingPort && diagnostic.selector == "promises"
    }));
    assert!(
        HostBuilder::in_memory()
            .builtins_all()
            .check(&promise)
            .is_empty()
    );
}

#[tokio::test]
async fn durable_worker_activation_readiness_rejects_a_missing_authority() {
    // Arrange
    let host = HostBuilder::new()
        .extension("worker_activation")
        .build()
        .expect("host can be constructed before readiness is checked");

    // Act
    let readiness = host.readiness().await;

    // Assert
    assert!(!readiness.ready);
    assert!(readiness.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == HostDiagnosticCode::MissingPort
            && diagnostic.selector == "durableActivation"
    }));
}

struct IncompleteActivationAuthority;

#[async_trait]
impl DurableActivationPort for IncompleteActivationAuthority {
    fn capabilities(&self) -> Vec<String> {
        DURABLE_ACTIVATION_CAPABILITIES_V1
            .iter()
            .take(DURABLE_ACTIVATION_CAPABILITIES_V1.len() - 1)
            .map(|capability| (*capability).to_owned())
            .collect()
    }

    async fn enqueue(
        &self,
        _intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn claim_batch(
        &self,
        _request: DurableActivationClaimRequest,
    ) -> Result<Vec<DurableActivationLease>, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn reconcile(
        &self,
        _request: DurableActivationReconcileRequest,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn accept(
        &self,
        _receipt: ActivationReceipt,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn renew(
        &self,
        _renewal: DurableActivationRenewal,
    ) -> Result<DurableActivationLease, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn complete(
        &self,
        _completion: ActivationCompletion,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn cancel(
        &self,
        _request: DurableActivationCancelRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn release(
        &self,
        _request: DurableActivationReleaseRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn recover_expired(
        &self,
        _limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn mark_semantic_committed(
        &self,
        _request: SemanticCommitRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }

    async fn purge_terminal(
        &self,
        _retention: chrono::Duration,
        _limit: usize,
    ) -> Result<u64, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "readiness fixture".into(),
        ))
    }
}

#[tokio::test]
async fn durable_worker_activation_readiness_rejects_incomplete_capabilities() {
    // Arrange
    let authority: Arc<dyn DurableActivationPort> = Arc::new(IncompleteActivationAuthority);
    let host = HostBuilder::new()
        .extension("worker_activation")
        .connector_port::<DurableActivationConnectorKey>(authority)
        .build()
        .expect("host can be constructed before readiness is checked");

    // Act
    let readiness = host.readiness().await;

    // Assert
    assert!(!readiness.ready);
    assert!(readiness.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == HostDiagnosticCode::InsufficientPersistenceCapability
            && diagnostic.selector == "durableActivation"
            && diagnostic
                .message
                .contains("durableActivation.durableReopen.v1")
    }));
}

#[tokio::test]
async fn stateless_in_memory_host_does_not_require_durable_worker_activation() {
    // Arrange
    let host = HostBuilder::in_memory()
        .extension("worker_activation")
        .build()
        .expect("in-memory host");

    // Act
    let readiness = host.readiness().await;

    // Assert
    assert!(
        readiness
            .diagnostics
            .iter()
            .all(|diagnostic| { diagnostic.selector != "durableActivation" }),
        "stateless in-memory readiness must not require durableActivation: {:?}",
        readiness.diagnostics
    );
}

#[test]
fn admission_returns_every_diagnostic_code_and_respects_bindings() {
    let mut workflow = Workflow {
        id: "admission".into(),
        runtime_profile: Some(ProfileSelector::new("missing-profile")),
        queue: Some("missing-queue".into()),
        placement: Some(selector("zone", "remote")),
        entry: vec!["delay".into()],
        ..Workflow::default()
    };
    let mut delay = node("delay", Operation::Delay);
    delay.placement = Some(selector("zone", "remote"));
    let unknown = node("unknown", Operation::Custom("vendor.unknown".into()));
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        MemTake(&mut workflow),
        vec![delay, unknown],
    );
    let diagnostics = HostBuilder::new().check(&document);
    let codes = diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code)
        .collect::<Vec<_>>();
    assert!(codes.contains(&HostDiagnosticCode::MissingPort));
    assert!(codes.contains(&HostDiagnosticCode::UnboundProfile));
    assert!(codes.contains(&HostDiagnosticCode::UnboundQueue));
    assert!(codes.contains(&HostDiagnosticCode::UnsatisfiablePlacement));
    assert!(codes.contains(&HostDiagnosticCode::UnknownOperation));

    let matching = HostBuilder::new()
        .profile("profile", None, None, JsonMap::new())
        .lane("queue", None, None)
        .worker(
            JsonMap::from_iter([(String::from("zone"), json!("local"))]),
            ["mapping"],
            Some(Locality::Local),
        )
        .builtins(BuiltinsConfig {
            all: false,
            kinds: vec!["state".into()],
        });
    let mut bound = document;
    bound.workflow.runtime_profile = Some(ProfileSelector::new("profile"));
    bound.workflow.queue = Some("queue".into());
    bound.workflow.placement = Some(selector("zone", "local"));
    bound.nodes[0].placement = Some(selector("zone", "local"));
    bound.nodes[0].operation = Operation::Mapping;
    bound.nodes[1].operation = Operation::State;
    let state_port: Arc<dyn StateStorePort> = VolatileStateStore::new();
    let diagnostics = matching
        .port("state", state_port)
        .expect("state port")
        .check(&bound);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");

    let all_builtins = HostBuilder::new().builtins_all();
    let mut builtin_document = mapping_document();
    builtin_document.nodes[0].operation = Operation::State;
    assert!(!all_builtins.check(&builtin_document).is_empty());
}

#[test]
fn in_memory_hosts_skip_placement_admission() {
    let state = HostState {
        #[cfg(feature = "ingress-http")]
        http_ingress: None,
        #[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
        archive: None,
        mode: HostMode::InMemory,
        engine_identity: EngineIdentityOptions::default(),
        ports: RuntimePorts::default(),
        event_consumers: Vec::new(),
        limits_declared: false,
        metrics: None,
        registry: Arc::new(BuiltinRegistry::new()),
        jobs: None,
        consumer: None,
        store: None,
        clock: None,
        id_generator: None,
        authorization: None,
        placement: None,
        secrets: None,
        trust_roots: Vec::new(),
        bindings: Bindings::default(),
        declared_adapters: Default::default(),
        admitted: Vec::new(),
        metric_registrations: Default::default(),
        builtins: None,
        config_ports: Default::default(),
        remote_ports: Vec::new(),
        package_manifests: Vec::new(),
        unavailable_optional_capabilities: Default::default(),
        expression_functions: Arc::new(UnregisteredFunctionResolver),
        #[cfg(any(test, feature = "testing"))]
        volatile_cleanup: None,
    };
    let mut workflow = mapping_document();
    workflow.workflow.placement = Some(selector("zone", "remote"));
    assert!(state.admission(&workflow).is_empty());

    let mut with_catalog = state;
    with_catalog.registry = Arc::new(BuiltinOperators::with_builtins().expect("builtins"));
    workflow.nodes[0].operation = Operation::State;
    assert!(with_catalog.admission(&workflow).iter().any(|diagnostic| {
        diagnostic.code == HostDiagnosticCode::MissingPort && diagnostic.selector == "state"
    }));
}

#[test]
fn state_bindings_cover_matching_and_configuration_edge_cases() {
    assert!(LaneBinding::default().accepts("anything"));
    assert!(
        LaneBinding {
            name: Some("main".into()),
            ..LaneBinding::default()
        }
        .accepts("main")
    );
    assert!(
        !LaneBinding {
            name: Some("main".into()),
            ..LaneBinding::default()
        }
        .accepts("other")
    );

    let worker = WorkerBinding::from_config(WorkerBindingConfig {
        labels: JsonMap::from_iter([
            (String::from("zone"), json!("local")),
            (String::from("ignored"), json!(true)),
        ]),
        capabilities: vec!["mapping".into()],
        locality: Some("local".into()),
    });
    assert!(worker.matches(&WorkerSelector::default()));
    assert!(worker.matches(&selector("zone", "local")));
    assert!(!worker.matches(&selector("zone", "remote")));
    let mut capability_selector = selector("zone", "local");
    capability_selector
        .required_capabilities
        .insert(Capability::new("missing").expect("capability"));
    assert!(!worker.matches(&capability_selector));
    capability_selector.locality = Locality::Remote;
    assert!(!worker.matches(&capability_selector));

    assert_eq!(
        WorkerBinding::from_config(WorkerBindingConfig {
            locality: Some("remote".into()),
            ..WorkerBindingConfig::default()
        })
        .locality,
        Some(Locality::Remote)
    );
    assert_eq!(
        WorkerBinding::from_config(WorkerBindingConfig {
            locality: Some("unsupported".into()),
            ..WorkerBindingConfig::default()
        })
        .locality,
        None
    );
    let remote_selector = WorkerSelector {
        locality: Locality::Remote,
        ..WorkerSelector::default()
    };
    assert!(WorkerBinding::from_config(WorkerBindingConfig::default()).matches(&remote_selector));
    assert!(
        WorkerBinding::from_config(WorkerBindingConfig {
            locality: Some("any".into()),
            ..WorkerBindingConfig::default()
        })
        .matches(&remote_selector)
    );

    let worker_host = HostBuilder::new()
        .worker(JsonMap::new(), Vec::<String>::new(), Some(Locality::Remote))
        .worker(JsonMap::new(), Vec::<String>::new(), Some(Locality::Any))
        .build()
        .expect("worker host");
    assert_eq!(worker_host.config().workers.len(), 2);
    assert_eq!(
        worker_host.config().workers[0].locality.as_deref(),
        Some("remote")
    );
    assert_eq!(
        worker_host.config().workers[1].locality.as_deref(),
        Some("any")
    );

    let profile = ProfileBinding {
        id: Some("profile".into()),
        version: Some(2),
        namespace: Some("tenant".into()),
        config: JsonMap::new(),
    };
    assert!(profile.accepts(&ProfileSelector::pinned("profile", 2).with_namespace("tenant")));
    assert!(!profile.accepts(&ProfileSelector::pinned("other", 2).with_namespace("tenant")));
    assert!(!profile.accepts(&ProfileSelector::pinned("profile", 3).with_namespace("tenant")));
    assert!(!profile.accepts(&ProfileSelector::pinned("profile", 2).with_namespace("other")));

    let wildcard = ProfileBinding {
        id: None,
        version: None,
        namespace: None,
        config: JsonMap::new(),
    };
    assert!(wildcard.accepts(&ProfileSelector::new("anything")));

    let operation = OperationBinding {
        name: Some("Custom".into()),
        kind: OperationKind::Endpoint("endpoint".into()),
        token: None,
        version: 1,
    };
    assert!(operation.accepts("custom"));
    assert!(!operation.accepts("other"));
    assert!(
        OperationBinding {
            name: None,
            kind: OperationKind::Endpoint("endpoint".into()),
            token: None,
            version: 1,
        }
        .accepts("anything")
    );
}

#[tokio::test]
async fn host_lifecycle_and_resource_health_are_explicit() {
    let healthy = Arc::new(Resource {
        name: "healthy",
        healthy: AtomicBool::new(true),
        fail_shutdown: false,
        quiesced: AtomicUsize::default(),
    });
    let unavailable = Arc::new(Resource {
        name: "unavailable",
        healthy: AtomicBool::new(false),
        fail_shutdown: false,
        quiesced: AtomicUsize::default(),
    });
    let failing = Arc::new(Resource {
        name: "failing",
        healthy: AtomicBool::new(true),
        fail_shutdown: true,
        quiesced: AtomicUsize::default(),
    });

    let mut built = HostBuilder::new()
        .resource(healthy.clone())
        .resource(unavailable.clone())
        .build()
        .expect("host");
    assert_eq!(built.lifecycle_state(), HostLifecycleState::Built);
    assert_eq!(built.resource_health().await.len(), 2);
    assert!(matches!(built.quiesce(), Err(HostError::Usage(_))));
    built.start().expect("start");
    assert!(matches!(built.start(), Err(HostError::Usage(_))));
    built.quiesce().expect("quiesce");
    assert_eq!(built.lifecycle_state(), HostLifecycleState::Draining);
    built.quiesce().expect("idempotent quiesce");
    built
        .shutdown(Duration::from_millis(10))
        .await
        .expect("shutdown");
    assert_eq!(built.lifecycle_state(), HostLifecycleState::Shutdown);
    assert!(built.shutdown(Duration::ZERO).await.is_err());
    assert_eq!(healthy.quiesced.load(Ordering::Relaxed), 1);
    assert_eq!(unavailable.quiesced.load(Ordering::Relaxed), 1);

    let mut failing_host = HostBuilder::new().resource(failing).build().expect("host");
    failing_host.start().expect("start");
    failing_host.quiesce().expect("quiesce");
    assert!(failing_host.shutdown(Duration::ZERO).await.is_err());
}

#[test]
fn host_records_admissions_once_and_exposes_optional_adapters() {
    let queue = VolatileJobQueue::new(2);
    let state: Arc<dyn StateStorePort> = VolatileStateStore::new();
    let mut host = HostBuilder::new()
        .port("state", state)
        .expect("state")
        .queue(queue.clone(), queue.clone())
        .store(VolatileExecutionStore::new(Some(queue)))
        .clock(Arc::new(VolatileClock::default()))
        .id_generator(Arc::new(TestIdGen::default()))
        .build()
        .expect("host");
    let document = mapping_document();
    assert!(host.check(&document).is_empty());
    assert!(host.check(&document).is_empty());
    assert!(host.jobs().is_some());
    assert!(host.consumer().is_some());
    assert!(host.store().is_some());
    assert!(host.clock().is_some());
    assert!(host.id_generator().is_some());
    assert!(host.config().jobs.is_some());
}

#[test]
fn diagnostic_codes_and_values_are_stable() {
    let codes = [
        (HostDiagnosticCode::MissingPort, "missing_port"),
        (HostDiagnosticCode::UnboundProfile, "unbound_profile"),
        (HostDiagnosticCode::UnboundQueue, "unbound_queue"),
        (
            HostDiagnosticCode::UnsatisfiablePlacement,
            "unsatisfiable_placement",
        ),
        (HostDiagnosticCode::UnknownOperation, "unknown_operation"),
    ];
    for (code, expected) in codes {
        assert_eq!(code.as_str(), expected);
    }
    let diagnostic = HostDiagnostic::new(
        HostDiagnosticCode::UnknownOperation,
        "node",
        Some("binding".into()),
        "message",
    );
    assert_eq!(diagnostic.selector, "node");
    assert_eq!(diagnostic.binding.as_deref(), Some("binding"));
}

#[tokio::test]
async fn optional_capability_provider_degrades_readiness_only_for_dependent_workflows() {
    let capability = "flektor.http.request.v1";
    let mut builder = HostBuilder::in_memory()
        .optional_capability_provider_unavailable(capability, ["FLEKTOR.HTTP:REQUEST"]);
    let independent = builder.diagnose(&[mapping_document()]);
    assert!(independent.iter().any(|diagnostic| {
        diagnostic.severity == DiagnosticSeverity::Warning
            && diagnostic.code == HostDiagnosticCode::MissingService
            && diagnostic.component == "capability-provider"
            && diagnostic.selector == capability
    }));
    let mut host = builder
        .build()
        .expect("host with optional capability missing");
    host.start()
        .expect("optional provider does not prevent startup");
    let readiness = host.readiness_handle().readiness().await;
    assert!(readiness.ready);
    assert!(readiness.diagnostics.iter().any(|diagnostic| {
        diagnostic.severity == DiagnosticSeverity::Warning
            && diagnostic.code == HostDiagnosticCode::MissingService
            && diagnostic.selector == capability
    }));

    let dependent = document_with(
        "http-flow",
        vec![node(
            "request",
            Operation::Custom("FLEKTOR.HTTP:REQUEST".into()),
        )],
    );
    let mut dependent_builder = HostBuilder::in_memory()
        .optional_capability_provider_unavailable(capability, ["FLEKTOR.HTTP:REQUEST"]);
    let blocked = dependent_builder.diagnose(&[dependent]);
    assert!(blocked.iter().any(|diagnostic| {
        diagnostic.severity == DiagnosticSeverity::Error
            && diagnostic.code == HostDiagnosticCode::MissingService
            && diagnostic.selector == capability
    }));
    let mut dependent_host = dependent_builder.build().expect("dependent host");
    assert!(matches!(
        dependent_host.start(),
        Err(HostError::Admission(_))
    ));
}

#[test]
fn missing_messaging_ack_provider_blocks_workflow_admission() {
    // Arrange
    let capability = "flektor.messaging.ack.v1";
    let document = document_with(
        "messaging-ack-flow",
        vec![node(
            "ack",
            Operation::Custom("FLEKTOR.MESSAGING:ACK".into()),
        )],
    );
    let mut builder = HostBuilder::in_memory()
        .optional_capability_provider_unavailable(capability, ["FLEKTOR.MESSAGING:ACK"]);

    // Act
    let diagnostics = builder.diagnose(&[document]);

    // Assert
    assert!(diagnostics.iter().any(|diagnostic| {
        diagnostic.severity == DiagnosticSeverity::Error
            && diagnostic.code == HostDiagnosticCode::MissingService
            && diagnostic.selector == capability
    }));
}

#[test]
#[cfg(feature = "yaml")]
fn workflow_sources_normalize_document_json_and_yaml() {
    let document = mapping_document();
    let direct = WorkflowSource::Document(document.clone())
        .normalize()
        .expect("document source");
    let document_source = WorkflowSource::Document(document.clone())
        .normalize()
        .expect("document source");
    let json_source = WorkflowSource::Json(serde_json::to_string(&document).expect("json"))
        .normalize()
        .expect("json source");
    let yaml = r#"
api_version: 1.0.0
workflow:
  id: facade-test
  entry:
    - start
  event_schema:
    type: object
nodes:
  - id: start
    operation: mapping
"#;
    let yaml_source = WorkflowSource::Yaml(yaml.into())
        .normalize()
        .expect("yaml source");

    let expected = DocumentHash::definition_hash(&direct).expect("digest");
    assert_eq!(
        DocumentHash::definition_hash(&document_source).unwrap(),
        expected
    );
    assert_eq!(
        DocumentHash::definition_hash(&json_source).unwrap(),
        expected
    );
    assert_eq!(
        DocumentHash::definition_hash(&yaml_source).unwrap(),
        expected
    );
    assert!(WorkflowSource::Json("not json".into()).normalize().is_err());
    assert!(
        WorkflowSource::Yaml("workflow: [".into())
            .normalize()
            .is_err()
    );
}

#[test]
#[cfg(not(feature = "yaml"))]
fn workflow_source_reports_yaml_feature_unavailable_and_keeps_json() {
    // Arrange
    let yaml = WorkflowSource::Yaml("workflow: {}".into());
    let json = WorkflowSource::Json(
        serde_json::to_string(&mapping_document()).expect("serialize valid JSON workflow"),
    );

    // Act
    let yaml_result = yaml.normalize();
    let json_result = json.normalize();

    // Assert
    assert!(matches!(
        yaml_result,
        Err(CoreError::InvalidCommand { reason: message })
            if message == "YAML authoring requires the `yaml` feature"
    ));
    assert!(json_result.is_ok());
}

#[test]
fn workflow_normalization_rejects_invalid_documents_and_canonicalization_conflicts() {
    let invalid = WorkflowSource::Document(WorkflowDocument::default())
        .normalize()
        .expect_err("invalid document");
    assert!(invalid.to_string().contains("<redacted>"));

    let conflict = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "conflict".into(),
            response_node: Some("other".into()),
            entry: vec!["finish".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "finish".into(),
            operation: Operation::End,
            respond: true,
            ..NodeDefinition::default()
        }],
    );
    let conflict = WorkflowSource::Document(conflict)
        .normalize()
        .expect_err("canonicalization conflict");
    assert!(conflict.to_string().contains("<redacted>"));

    let duplicate_respond = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "duplicate-respond".into(),
            entry: vec!["a".into()],
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "a".into(),
                operation: Operation::End,
                respond: true,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "b".into(),
                operation: Operation::End,
                respond: true,
                ..NodeDefinition::default()
            },
        ],
    );
    assert!(
        WorkflowSource::Document(duplicate_respond)
            .normalize()
            .is_err()
    );
}

#[test]
fn runtime_registration_rejects_duplicates_and_unknown_workflows() {
    let mut runtime = FlektorRuntime::create(RuntimeConfig::default()).expect("runtime");
    let source = WorkflowSource::Document(mapping_document());
    assert_eq!(runtime.register(source.clone()).unwrap(), "facade-test");
    assert!(runtime.register(source).is_err());
    assert!(runtime.workflow("facade-test").is_some());
    assert!(runtime.workflow("missing").is_none());
    assert!(runtime.start("missing", json!({})).is_err());

    let mut runtime = FlektorRuntime::create(RuntimeConfig::default()).expect("runtime");
    let unknown = document_with(
        "unknown-registration",
        vec![node("start", Operation::Custom("VENDOR.UNKNOWN".into()))],
    );
    assert!(runtime.register(WorkflowSource::Document(unknown)).is_err());
}

#[test]
fn runtime_configuration_round_trips_and_serve_requires_tokio_and_adapters() {
    let config = RuntimeConfig::production(HostConfig::default());
    let encoded = serde_json::to_value(&config).expect("runtime config");
    let decoded: RuntimeConfig = serde_json::from_value(encoded).expect("decoded config");
    assert_eq!(decoded.profile, RuntimeProfile::Production);

    let mut runtime = FlektorRuntime::create(RuntimeConfig::default()).expect("runtime");
    let error = runtime.serve().expect_err("tokio runtime required");
    assert!(matches!(error, HostError::Usage(_)));
}

#[tokio::test(flavor = "current_thread")]
async fn runtime_serves_durably_and_shuts_down_through_the_public_lifecycle() {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let membership = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership"),
    );
    let host = HostBuilder::new()
        .queue(queue.clone(), queue.clone())
        .store(store)
        .clock(clock)
        .engine_membership_port(membership)
        .id_generator(Arc::new(TestIdGen::default()))
        .builtins_all()
        .build()
        .expect("durable host");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    runtime
        .register(WorkflowSource::Document(mapping_document()))
        .expect("registration");
    runtime.serve().expect("serve");
    assert_eq!(
        runtime.host().lifecycle_state(),
        HostLifecycleState::Started
    );
    assert!(
        runtime
            .register(WorkflowSource::Document(mapping_document()))
            .is_err()
    );

    let handle = runtime
        .start("facade-test", json!({"value": 1}))
        .expect("start");
    assert_eq!(handle.workflow_id, "facade-test");
    assert_eq!(handle.input["value"], 1);
    assert!(runtime.start("unknown", json!({})).is_err());
    assert!(
        runtime
            .start_durable("facade-test", json!("event"), json!({}))
            .await
            .is_err()
    );
    assert!(
        runtime
            .start_durable("facade-test", json!({}), json!("context"))
            .await
            .is_err()
    );
    let durable = runtime
        .start_durable("facade-test", json!({"event": true}), json!({}))
        .await
        .expect("durable start");
    assert_eq!(durable.workflow_id, "facade-test");
    assert!(runtime.resource_health().await.is_empty());
    timeout(Duration::from_secs(1), async {
        loop {
            let status = runtime.read_handle().host_status().await;
            if status.as_ref().is_ok_and(|status| {
                status.membership.state == Some(EngineMembershipState::Active)
                    && status.membership.epoch.is_some()
            }) {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("membership becomes active");
    let paused = runtime
        .pause_admission(AdmissionSelector::Host, "maintenance", None, Some(0))
        .await
        .expect("pause admission");
    assert!(paused.is_paused());
    let rejected = runtime
        .start_durable("facade-test", json!({"event": true}), json!({}))
        .await
        .expect_err("paused admission rejects starts");
    assert!(matches!(
        rejected,
        CoreError::HostAdmissionPaused {
            retry_after_ms: None
        }
    ));
    let resumed = runtime
        .resume_admission(&AdmissionSelector::Host, Some(paused.revision()))
        .await
        .expect("resume admission");
    assert!(!resumed.is_paused());
    runtime
        .start_durable("facade-test", json!({"event": true}), json!({}))
        .await
        .expect("start after resume");
    runtime
        .drain(
            Duration::from_secs(2),
            "rolling replacement",
            Some(resumed.revision()),
        )
        .await
        .expect("administrative drain");
    assert_eq!(
        runtime.host().lifecycle_state(),
        HostLifecycleState::Shutdown
    );
}

#[tokio::test(flavor = "current_thread")]
async fn serve_stops_at_the_durable_adapter_boundary_and_shutdown_can_finish() {
    let mut runtime = FlektorRuntime::create(RuntimeConfig::default()).expect("runtime");
    runtime
        .register(WorkflowSource::Document(mapping_document()))
        .expect("registration");
    let error = runtime.serve().expect_err("missing durable adapters");
    assert!(matches!(error, HostError::Usage(_)));
    assert_eq!(runtime.host().lifecycle_state(), HostLifecycleState::Built);
    let error = runtime
        .start_durable("facade-test", json!({}), json!({}))
        .await
        .expect_err("runtime remains built");
    assert!(error.to_string().contains("<redacted>"));
    runtime
        .shutdown(Duration::from_millis(10))
        .await
        .expect("shutdown without worker");
}

#[test]
fn new_hosts_are_validation_hosts_without_durable_adapters() {
    // Arrange
    let host = HostBuilder::new().build().expect("validation host");

    // Act
    let adapters = (host.store(), host.jobs(), host.consumer());

    // Assert
    assert!(adapters.0.is_none());
    assert!(adapters.1.is_none());
    assert!(adapters.2.is_none());
}

#[test]
fn in_memory_hosts_install_explicit_local_persistence() {
    // Arrange
    let mut host = HostBuilder::in_memory().build().expect("in-memory host");

    // Act
    let diagnostics = host.check(&mapping_document());
    let started = host.start();

    // Assert
    assert!(diagnostics.is_empty());
    assert!(started.is_ok());
    assert_eq!(host.lifecycle_state(), HostLifecycleState::Started);
}

struct LifecycleQueue {
    inner: Arc<VolatileJobQueue>,
    resource: Arc<LifecycleQueueResource>,
}

#[async_trait]
impl JobQueue for LifecycleQueue {
    fn lifecycle_resource(&self) -> Option<Arc<dyn ResourceLifecycle>> {
        Some(Arc::clone(&self.resource) as Arc<dyn ResourceLifecycle>)
    }

    async fn enqueue(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        self.inner.enqueue(context, job).await
    }

    async fn enqueue_after(
        &self,
        context: &NodeContext,
        job: Job,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.inner.enqueue_after(context, job, delay).await
    }
}

struct LifecycleQueueResource {
    starts: AtomicUsize,
}

#[async_trait]
impl ResourceLifecycle for LifecycleQueueResource {
    fn start(&self) -> Result<(), CoreError> {
        self.starts.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn quiesce(&self) {}
}

#[tokio::test]
async fn host_starts_queue_provider_lifecycle_when_queue_is_attached() {
    // Arrange
    let inner = VolatileJobQueue::new(2);
    let resource = Arc::new(LifecycleQueueResource {
        starts: AtomicUsize::new(0),
    });
    let queue = Arc::new(LifecycleQueue {
        inner: Arc::clone(&inner),
        resource: Arc::clone(&resource),
    });
    let queue_port: Arc<dyn JobQueue> = queue;
    let consumer_port: Arc<dyn JobConsumer> = inner;
    let mut host = HostBuilder::in_memory()
        .queue(queue_port, consumer_port)
        .build()
        .expect("Host with queue provider lifecycle");

    // Act
    host.start().expect("start Host");
    let starts = resource.starts.load(Ordering::Acquire);
    host.quiesce().expect("quiesce Host");
    host.shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown Host");

    // Assert
    assert_eq!(starts, 1);
}

#[test]
fn persistence_and_queue_bundles_wire_their_own_ports() {
    // Arrange
    let queue = VolatileJobQueue::new(4);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let state_store = VolatileStateStore::new();
    let bundle = PersistenceBundle::new(store).with_state_store(state_store);

    // Act
    let adapters = AdapterBundle::new()
        .persistence(bundle)
        .queue(QueueBundle::new(queue.clone(), queue));
    let host = HostBuilder::new()
        .adapters(adapters)
        .expect("adapter families install")
        .build()
        .expect("configured host");

    // Assert
    assert!(host.store().is_some());
    assert!(host.jobs().is_some());
    assert!(host.consumer().is_some());
    assert!(host.ports().state.is_some());
    assert!(host.ports().event_ingress.is_some());
}

#[test]
fn durable_adapter_composition_requires_engine_membership_before_start() {
    // Arrange
    let queue = VolatileJobQueue::new(4);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    store.set_capabilities(PersistenceCapabilities::durable());
    let adapters = AdapterBundle::new()
        .persistence(PersistenceBundle::new(store))
        .queue(QueueBundle::new(queue.clone(), queue));
    let mut host = HostBuilder::new()
        .adapters(adapters)
        .expect("adapter families install")
        .build()
        .expect("configured host");

    // Act
    let error = host.start().expect_err("durable authority is required");

    // Assert
    assert!(error.to_string().contains("membership"));
    assert_eq!(host.lifecycle_state(), HostLifecycleState::Built);
}

#[test]
fn insufficient_persistence_capabilities_are_reported_before_start() {
    // Arrange
    let queue = VolatileJobQueue::new(4);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    store.set_capabilities(PersistenceCapabilities {
        atomic_commit: false,
        ..PersistenceCapabilities::default()
    });
    let mut host = HostBuilder::new()
        .queue(queue.clone(), queue)
        .store(store)
        .build()
        .expect("host");
    host.check(&mapping_document());

    // Act
    let result = host.start();

    // Assert
    assert!(
        matches!(result, Err(HostError::Admission(message)) if message.contains("atomic_commit"))
    );
    assert_eq!(host.lifecycle_state(), HostLifecycleState::Built);
}

#[tokio::test(flavor = "current_thread")]
async fn observability_bundle_and_metrics_are_best_effort() {
    // Arrange
    let collector = Arc::new(MetricsCollector {
        records: Mutex::new(Vec::new()),
    });
    let host = HostBuilder::in_memory()
        .observability(ObservabilityBundle::new(
            None,
            None,
            None,
            Some(collector.clone()),
        ))
        .build()
        .expect("host");
    let context = NodeContext::new();

    // Act
    host.emit_metric(
        &context,
        MetricRecord {
            name: "workflow.duration".into(),
            value: 12.0,
            workflow_id: Some("workflow".into()),
            execution_id: Some("execution".into()),
            trace_id: Some("trace".into()),
            ..MetricRecord::default()
        },
    )
    .await;

    // Assert
    assert_eq!(collector.records.lock().expect("metrics lock").len(), 1);
    assert!(host.ports().log_sink.is_none());
}

#[test]
fn diagnose_returns_serializable_persistence_and_service_findings() {
    // Arrange
    let mut manifest = ConnectorPackageManifest::new("acme.database", "acme.database", "1.0.0");
    manifest.required_services.push("database".into());
    let package = StaticConnectorPackage::new(manifest, Vec::new());
    let mut builder = HostBuilder::new().install(package);

    // Act
    let diagnostics = builder.diagnose(&[mapping_document()]);
    let encoded = serde_json::to_string(&diagnostics).expect("diagnostics JSON");

    // Assert
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::MissingExecutionStore)
    );
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::MissingEngineMembership)
    );
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::MissingService)
    );
    assert!(encoded.contains("missing_execution_store"));
}

#[tokio::test(flavor = "current_thread")]
async fn readiness_reports_unhealthy_resources_and_serializes() {
    // Arrange
    let resource = Arc::new(Resource {
        name: "database",
        healthy: AtomicBool::new(false),
        fail_shutdown: false,
        quiesced: AtomicUsize::default(),
    });
    let host = HostBuilder::in_memory()
        .resource(resource)
        .build()
        .expect("host");

    // Act
    let readiness = host.readiness().await;
    let encoded = serde_json::to_string(&readiness).expect("readiness JSON");

    // Assert
    assert!(!readiness.ready);
    assert!(
        readiness
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::UnhealthyResource)
    );
    assert!(encoded.contains("unhealthy_resource"));
}

#[tokio::test(flavor = "current_thread")]
async fn readiness_requires_started_lifecycle_and_recovers_with_resource_health() {
    // Arrange
    let resource = Arc::new(Resource {
        name: "database-sentinel",
        healthy: AtomicBool::new(false),
        fail_shutdown: false,
        quiesced: AtomicUsize::default(),
    });
    let resource_port: Arc<dyn ResourceLifecycle> = resource.clone();
    let mut host = HostBuilder::in_memory()
        .resource(resource_port)
        .build()
        .expect("in-memory host");
    let readiness = host.readiness_handle();

    // Act
    let built = readiness.readiness().await;
    host.start().expect("start host");
    let unavailable = readiness.readiness().await;
    resource.healthy.store(true, Ordering::Release);
    let recovered = readiness.readiness().await;

    // Assert
    assert_eq!(built.lifecycle, HostLifecycleState::Built);
    assert!(!built.ready);
    assert!(!unavailable.ready);
    assert!(
        unavailable
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::UnhealthyResource)
    );
    assert!(recovered.ready);
    assert!(recovered.diagnostics.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn durable_host_does_not_start_admitted_work_without_engine_membership() {
    let queue = VolatileJobQueue::new(1);
    let host = HostBuilder::new()
        .queue(queue.clone(), queue.clone())
        .store(VolatileExecutionStore::new(Some(queue)))
        .id_generator(Arc::new(TestIdGen::default()))
        .builtins_all()
        .build()
        .expect("durable host");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    runtime
        .register(WorkflowSource::Document(mapping_document()))
        .expect("registration");

    let error = runtime.serve().expect_err("membership is required");

    assert!(error.to_string().contains("membership"));
}

#[tokio::test(flavor = "current_thread")]
async fn durable_start_requires_a_started_runtime() {
    let runtime = FlektorRuntime::create(RuntimeConfig::default()).expect("runtime");
    let error = runtime
        .start_durable("missing", json!({}), json!({}))
        .await
        .expect_err("runtime is not serving");
    assert!(error.to_string().contains("<redacted>"));
}

#[test]
fn workflow_metric_admission_enforces_budgets_and_descriptor_shapes() {
    let mut document = mapping_document();
    document.workflow.metrics_policy = Some(
        serde_json::from_value(json!({
            "metrics": {"admission_shape_test": {"kind": "counter", "unit": "1"}}
        }))
        .unwrap(),
    );
    document.nodes[0].metrics = Some(
        serde_json::from_value(json!({
            "label": "start", "use": ["admission_shape_test"]
        }))
        .unwrap(),
    );

    let budgets = WorkflowMetricsBudgets {
        max_series_per_workflow: 1,
        ..Default::default()
    };
    let diagnostics = HostBuilder::new()
        .workflow_metrics(budgets)
        .check(&document);
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::MetricsBudgetExceeded)
    );

    let mut host = HostBuilder::new().build().expect("host");
    assert!(host.check(&document).is_empty());
    document
        .workflow
        .metrics_policy
        .as_mut()
        .unwrap()
        .metrics
        .get_mut("admission_shape_test")
        .unwrap()
        .unit = "s".into();
    assert!(
        host.check(&document)
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::MetricsDescriptorConflict)
    );
}

#[derive(Default)]
struct RecordingSinks {
    logs: Mutex<Vec<LogRecord>>,
    events: Mutex<Vec<RuntimeEvent>>,
}

#[async_trait]
impl LogSinkPort for RecordingSinks {
    async fn emit(&self, _context: &NodeContext, record: LogRecord) -> Result<(), CoreError> {
        self.logs.lock().expect("log records").push(record);
        Ok(())
    }
}

#[async_trait]
impl RuntimeEventSink for RecordingSinks {
    async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        self.events.lock().expect("runtime events").push(event);
        Ok(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_log_node_reaches_the_sinks_with_redacted_captured_values() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let membership = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership"),
    );
    let sinks = Arc::new(RecordingSinks::default());
    let host = HostBuilder::new()
        .queue(queue.clone(), queue.clone())
        .store(store)
        .clock(clock)
        .engine_membership_port(membership)
        .id_generator(Arc::new(TestIdGen::default()))
        .log_sink(sinks.clone())
        .event_sink(sinks.clone())
        .builtins_all()
        .build()
        .expect("durable host");
    let region = NodeDefinition {
        id: "region".into(),
        operation: Operation::Set,
        input: JsonMap::from_iter([("set".into(), json!({"region": "ar"}))]),
        ..NodeDefinition::default()
    };
    let mut document = document_with(
        "observed",
        vec![
            region,
            NodeDefinition {
                id: "note".into(),
                operation: Operation::from_kind("log"),
                input: JsonMap::from_iter([
                    ("level".into(), json!("warn")),
                    ("message".into(), json!("priced")),
                    ("fields".into(), json!({"total": 5, "cardNumber": "4111"})),
                ]),
                trace: serde_json::from_value(json!({"input": {}, "output": {}})).expect("trace"),
                ..NodeDefinition::default()
            },
        ],
    );
    document.workflow.entry = vec!["region".into(), "note".into()];
    document.workflow.sensitive_data = vec!["cardNumber".into()];
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    runtime
        .register(WorkflowSource::Document(document))
        .expect("registration");
    runtime.serve().expect("serve");

    // Act
    runtime
        .start_durable("observed", json!({}), json!({}))
        .await
        .expect("durable start");
    timeout(Duration::from_secs(5), async {
        while !sinks
            .events
            .lock()
            .expect("runtime events")
            .iter()
            .any(|event| event.event_type.as_str() == "workflow_finished")
        {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("workflow finishes");

    // Assert
    let logs = sinks.logs.lock().expect("log records");
    assert_eq!(logs.len(), 2);
    let written = logs
        .iter()
        .find(|record| record.node_id.as_deref() == Some("region"))
        .expect("built-in record");
    assert_eq!(written.fields["set"], json!(["region"]));
    assert!(!format!("{:?}", written.fields).contains("\"ar\""));
    let authored = logs
        .iter()
        .find(|record| record.node_id.as_deref() == Some("note"))
        .expect("authored record");
    assert_eq!(authored.message, "priced");
    assert_eq!(authored.fields["total"], 5);
    assert_ne!(authored.fields["cardNumber"], "4111");
    let events = sinks.events.lock().expect("runtime events");
    let finished = |node: &str| {
        events
            .iter()
            .find(|event| {
                event.event_type.as_str() == "node_finished"
                    && event.node_id.as_deref() == Some(node)
            })
            .expect("node_finished")
    };
    let note = finished("note");
    assert_eq!(note.attributes["input"]["message"], "priced");
    assert_eq!(note.attributes["output"]["level"], "warn");
    assert!(!format!("{:?}", note.attributes).contains("4111"));
    let region = finished("region");
    assert!(!region.attributes.contains_key("input"));
    assert!(!region.attributes.contains_key("output"));
}

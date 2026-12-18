//! Integration tests for embedded control host workflows and lifecycle.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::configuration::RuntimeConfigSnapshot;
use flektor_contracts::domain::context::{
    DefinitionHash, InvocationId, NodeContext, ProductScope, TransitionId,
};
use flektor_contracts::domain::error::{
    CoreError, ErrorCode, ErrorPhase, FailureBehavior, FlektorError, NodeFailure,
};
use flektor_contracts::domain::node::{
    NodeDefinition, Operation, PromiseRef, ResolvedInput, RunOutcome, WakeReason,
};
use flektor_contracts::domain::runtime::RequestFingerprint;
#[cfg(feature = "code")]
use flektor_contracts::domain::runtime::VersionRange;
use flektor_contracts::domain::state::{
    FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, Job, JobKind, JobNodeRef,
    NORMALIZED_SCHEMA_VERSION, NamespaceStateScope, StateKey, StateMutation, StateOperation,
    StateScope, WakePayload, WorkflowStateScope,
};
use flektor_contracts::domain::workflow::{
    DefinitionError, DefinitionTrustRootPort, LimitSet, RemoteReference, RemoteResolveError,
    RemoteResolverPort, ResolvedRemote, WorkflowDocument,
};
use flektor_contracts::ports::{
    AdminRole, AuthorizationDecision, AuthorizationDenyReason, AuthorizationPermission,
    AuthorizationPort, AuthorizationRequest, BuiltinRegistry, DurablePromisePort, EffectClass,
    EffectDeclaration, EngineMembershipConfig, EngineMembershipPort, Error as OperatorError,
    EventDelivery, EventDeliveryStatus, EventPort, ExecutionEventIngressStore,
    ExecutionFlowControlStore, ExecutionJournalStore, JobConsumer, JobQueue, NodeFactory,
    NodeOperator, NodeRuntime, OperatorDescriptor, OperatorRegistration, PersistenceCapabilities,
    ReleaseFlowControl, RetainedObligation, RuntimeEvent, RuntimeEventSink, ScheduleRequest,
    SchedulerAdapter, ScopeGrant, SecretError, SecretProvider, SecretString, StateStorePort,
};
#[cfg(feature = "metrics")]
use flektor_contracts::telemetry::names::STATELESS_TERMINAL_CLEANUP_FAILURE;
use flektor_core::application::operators::schema::task_rules;
use flektor_host::embedded_host::{
    EmbeddedControlHost, EmbeddedControlOptions, ResultReservationWindow, ScopedControlCredential,
};
use flektor_host::host::{
    AdapterBundle, FlektorRuntime, FlektorRuntime as InternalFlektorRuntime, HostBuilder,
    PersistenceBundle, QueueBundle,
};
#[cfg(feature = "code")]
use flektor_host::protocol_impl::flektor_code_v1 as code_pb;
use flektor_host::protocol_impl::{DraftRevision, DraftRevisionError, DraftRevisionSource};
use flektor_host::protocol_impl::{
    control::{ControlError, ControlErrorCode, ControlHost, ControlRequestContext},
    flektor_control_v1 as pb,
};
use flektor_runtime::composition::internal::EngineRuntimeConfig;
use flektor_runtime::composition::internal::{
    AuthoringWorkflow, ControlScope, ExecutionControlRequest, ExecutionRef, RemoteControlAction,
};
use flektor_runtime::execution::SystemClock;
use flektor_runtime::internal::{
    CleanupReport, ExecutionAdmissionConfig, VolatileExecutionCleanup,
};
use flektor_runtime::local::fault_injection::{
    FaultAction, FaultBarrier, FaultInjector, FaultParkObserver,
};
use flektor_runtime::local::settle::Settle;
use flektor_runtime::local::volatile::{
    VolatileEventBus, VolatileExecutionStore, VolatileJobQueue, VolatileStateStore,
};
use flektor_sdk::adapters::engine_membership::InMemoryEngineMembership;
use flektor_sdk::audit::AUDIT_APPEND_CAPABILITY;
#[cfg(feature = "code")]
use flektor_sdk::code::{
    CodeWorkflowManifest, DefinitionDigest, HandlerConcurrency, HandlerKind, HandlerManifest,
    PayloadDescriptor, SdkIdentity,
};
use flektor_sdk::execution_audit::InMemoryExecutionAudit;
use flektor_sdk::runtime::RuntimeBuilder;
use futures::StreamExt;
use prost::Message;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::thread::Builder as ThreadBuilder;
use std::time::Duration as TimeDuration;
use std::time::Duration;
use tokio::runtime::Builder as ClippyTokioRuntimeBuilder;
use tokio::sync::Notify as SyncNotify;
use tokio::sync::mpsc::UnboundedReceiver as SyncMpscUnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender as SyncMpscUnboundedSender;
use tokio::sync::mpsc::unbounded_channel as SyncMpscUnboundedChannel;
use tokio::task::JoinHandle as TaskJoinHandle;
use tokio::task::JoinHandle;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::Instant as TimeInstant;
use tokio::time::advance as TimeAdvance;
use tokio::time::timeout as TimeTimeout;

#[cfg(feature = "metrics")]
type RecordedMetricCounter = (String, Vec<(String, String)>, Arc<AtomicU64>);

#[cfg(feature = "metrics")]
#[derive(Default)]
struct HostCleanupRecorder(Mutex<Vec<RecordedMetricCounter>>);

#[cfg(feature = "metrics")]
struct HostCleanupCounter(Arc<AtomicU64>);

#[cfg(feature = "metrics")]
impl metrics::CounterFn for HostCleanupCounter {
    fn increment(&self, value: u64) {
        self.0.fetch_add(value, Ordering::Relaxed);
    }

    fn absolute(&self, value: u64) {
        self.0.fetch_max(value, Ordering::Relaxed);
    }
}

#[cfg(feature = "metrics")]
impl metrics::Recorder for HostCleanupRecorder {
    fn describe_counter(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn register_counter(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Counter {
        let counter = Arc::new(AtomicU64::new(0));
        self.0.lock().expect("recorder lock").push((
            key.name().to_owned(),
            key.labels()
                .map(|label| (label.key().to_owned(), label.value().to_owned()))
                .collect(),
            Arc::clone(&counter),
        ));
        metrics::Counter::from_arc(Arc::new(HostCleanupCounter(counter)))
    }

    fn register_gauge(
        &self,
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

#[cfg(feature = "metrics")]
impl HostCleanupRecorder {
    fn samples(&self) -> Vec<(Vec<(String, String)>, u64)> {
        self.0
            .lock()
            .expect("recorder lock")
            .iter()
            .filter(|(name, _, _)| name == STATELESS_TERMINAL_CLEANUP_FAILURE)
            .map(|(_, labels, counter)| (labels.clone(), counter.load(Ordering::Relaxed)))
            .collect()
    }
}

struct RuntimeTestScheduler {
    queue: Arc<VolatileJobQueue>,
    store: Arc<VolatileExecutionStore>,
    ids: AtomicU64,
}

struct HoldingTestScheduler {
    ids: AtomicU64,
}

#[async_trait]
impl SchedulerAdapter for HoldingTestScheduler {
    async fn schedule(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _request: ScheduleRequest,
    ) -> Result<String, CoreError> {
        Ok(format!(
            "held-schedule-{}",
            self.ids.fetch_add(1, Ordering::Relaxed)
        ))
    }

    async fn cancel(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _schedule_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

#[async_trait]
impl SchedulerAdapter for RuntimeTestScheduler {
    async fn schedule(
        &self,
        context: &NodeContext,
        _resource: Option<&str>,
        request: ScheduleRequest,
    ) -> Result<String, CoreError> {
        let id = format!(
            "runtime-schedule-{}",
            self.ids.fetch_add(1, Ordering::Relaxed)
        );
        let view = self
            .store
            .load(context, &request.execution)
            .await?
            .ok_or_else(|| CoreError::Store {
                reason: "scheduled execution is missing".into(),
            })?;
        self.queue
            .enqueue(
                context,
                Job {
                    schema_version: NORMALIZED_SCHEMA_VERSION,
                    execution: request.execution,
                    invocation_id: InvocationId::new(request.invocation_id)
                        .expect("scheduled invocation id"),
                    namespace: view.metadata.namespace,
                    environment: view.metadata.environment,
                    enqueued_at: Some(chrono::Utc::now()),
                    generation: view.generation,
                    definition_hash: view.definition_hash,
                    transition_id: TransitionId::new(id.clone()).expect("scheduled transition id"),
                    node: JobNodeRef::named(request.node.id.clone()).expect("scheduled node id"),
                    kind: JobKind::Wake {
                        reason: WakeReason::Timer,
                        payload: WakePayload {
                            event: request.payload,
                            ..WakePayload::default()
                        },
                    },
                },
            )
            .await?;
        Ok(id)
    }

    async fn cancel(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _schedule_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

async fn build_control_durable_test_host() -> Arc<EmbeddedControlHost> {
    build_control_durable_test_host_with_store().await.0
}

async fn build_control_durable_test_host_with_store()
-> (Arc<EmbeddedControlHost>, Arc<VolatileExecutionStore>) {
    build_control_durable_test_host_with_authorizer(None).await
}

async fn build_control_durable_test_host_with_authorizer(
    authorization: Option<Arc<dyn AuthorizationPort>>,
) -> (Arc<EmbeddedControlHost>, Arc<VolatileExecutionStore>) {
    build_durable_test_host(authorization, true).await
}

async fn build_durable_test_host(
    authorization: Option<Arc<dyn AuthorizationPort>>,
    scoped: bool,
) -> (Arc<EmbeddedControlHost>, Arc<VolatileExecutionStore>) {
    let queue = VolatileJobQueue::new(32);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    store.set_capabilities(PersistenceCapabilities::durable());
    let state = VolatileStateStore::new();
    let scheduler: Arc<dyn SchedulerAdapter> = Arc::new(HoldingTestScheduler {
        ids: AtomicU64::new(0),
    });
    let events: Arc<dyn EventPort> = VolatileEventBus::new(queue.clone());
    let membership: Arc<dyn EngineMembershipPort> = Arc::new(
        InMemoryEngineMembership::new(Arc::new(SystemClock), EngineMembershipConfig::default())
            .expect("membership adapter"),
    );
    let adapters = AdapterBundle::new()
        .persistence(PersistenceBundle::new(store.clone()).with_state_store(state))
        .queue(QueueBundle::new(queue.clone(), queue))
        .port("scheduler", scheduler)
        .port("events", events)
        .port("engine_membership", membership);
    let mut builder = RuntimeBuilder::new().with_in_process_adapters(adapters);
    if let Some(authorization) = authorization {
        builder = builder.with_authorization(authorization);
    }
    let mut runtime = builder.build().await.expect("durable in-process runtime");
    runtime.serve().expect("serve durable runtime");
    let host =
        EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("durable embedded host");
    if scoped {
        configure_test_scope(&host);
    }
    (host, store)
}

#[test]
fn durable_migration_plan_is_read_only_scoped_and_redacts_execution_data() {
    run_with_large_stack(
        durable_migration_plan_is_read_only_scoped_and_redacts_execution_data_inner,
    );
}

async fn durable_migration_plan_is_read_only_scoped_and_redacts_execution_data_inner() {
    // Arrange
    let allowed_scope = ProductScope::new("test-org", "test", "local").expect("product scope");
    let authorization: Arc<dyn AuthorizationPort> = Arc::new(TestMigrationAuthorization {
        allowed_scope,
        deny_apply: false,
    });
    let (host, store) = build_control_durable_test_host_with_authorizer(Some(authorization)).await;
    let source_document = fixed_delay_document("migration-plan", 60_000);
    let target_document = fixed_delay_document("migration-plan", 60_000);
    for (version, request_id) in [("1.0.0", "migration-source"), ("2.0.0", "migration-target")] {
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: request_id.into(),
                idempotency_key: request_id.into(),
                workflow_id: "migration-plan".into(),
                workflow_version: version.into(),
                digest: document_digest(if version == "1.0.0" {
                    &source_document
                } else {
                    &target_document
                }),
                document_json: if version == "1.0.0" {
                    source_document.clone()
                } else {
                    target_document.clone()
                },
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("workflow version registration");
    }
    let secret = "migration-plan-sentinel-payload";
    let started = host
        .start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: false,
                include_node_outputs: false,
                scope: Some(scope()),
                request_id: "migration-plan-start".into(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                workflow_json: Vec::new(),
                input_json: serde_json::to_vec(&json!({"secret": secret})).expect("input JSON"),
                profile: None,
                registered_workflow_id: "migration-plan".into(),
                registered_workflow_version: "1.0.0".into(),
                registered_workflow_version_tag: String::new(),
                idempotency_key: String::new(),
                execution_id: "migration-plan-execution".into(),
                run_id: "run-0".into(),
            },
        )
        .await
        .expect("start durable execution")
        .execution
        .expect("execution reference");
    let execution_ref = ExecutionRef::new(&started.execution_id, &started.run_id)
        .expect("durable execution reference");
    ControlProbe::waits_for_waiting_node(&host, &execution_ref, "wait").await;
    let view = store
        .load(&NodeContext::new(), &execution_ref)
        .await
        .expect("load started execution")
        .expect("started execution view");
    assert!(!view.status.is_terminal());
    assert_eq!(view.metadata.namespace, "test");
    assert_eq!(view.metadata.environment, "local");
    assert!(view.pins.definition.is_some());
    let commit_attempts = store.commit_attempts();
    let successful_commits = store.successful_commits();
    let active_claims = store.active_claim_count();

    // Act
    let plan = host
        .plan_migration(
            context(),
            pb::PlanMigrationRequest {
                scope: Some(scope()),
                execution: Some(started.clone()),
                target_version: "2.0.0".into(),
                transform_digest: String::new(),
            },
        )
        .await
        .expect("read-only migration plan");
    let foreign_scope = host
        .plan_migration(
            context(),
            pb::PlanMigrationRequest {
                scope: Some(pb::Scope {
                    organization: "foreign-org".into(),
                    project: "foreign".into(),
                    environment: "local".into(),
                }),
                execution: Some(started),
                target_version: "2.0.0".into(),
                transform_digest: String::new(),
            },
        )
        .await;

    // Assert
    assert_eq!(plan.classification, "compatible");
    assert!(plan.blockers.is_empty());
    assert!(plan.timers[0].preserved);
    assert!(!plan.plan_digest.is_empty());
    assert!(plan.pin_digest_before.starts_with("sha256:"));
    assert!(plan.pin_digest_after.starts_with("sha256:"));
    assert_ne!(plan.pin_digest_before, plan.pin_digest_after);
    assert_eq!(store.commit_attempts(), commit_attempts);
    assert_eq!(store.successful_commits(), successful_commits);
    assert_eq!(store.active_claim_count(), active_claims);
    assert!(
        !serde_json::to_string(&plan)
            .expect("plan JSON")
            .contains(secret)
    );
    let error = foreign_scope.expect_err("foreign scope must not receive a migration plan");
    assert_eq!(error.envelope.code, ErrorCode::AuthorizationDenied);
}

struct TestMigrationAuthorization {
    allowed_scope: ProductScope,
    deny_apply: bool,
}

#[async_trait]
impl AuthorizationPort for TestMigrationAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        if self.deny_apply && request.permission == AuthorizationPermission::ExecutionMigrateApply {
            Ok(AuthorizationDecision::Deny {
                decision_id: "migration-apply-denied".into(),
                reason: AuthorizationDenyReason::PermissionDenied,
            })
        } else if request.permission != AuthorizationPermission::ExecutionMigratePlan
            || request.scope == self.allowed_scope
        {
            Ok(AuthorizationDecision::Allow {
                decision_id: "migration-plan-allow".into(),
                policy_revision: "1".into(),
                granting_permission: request.permission,
            })
        } else {
            Ok(AuthorizationDecision::Deny {
                decision_id: "migration-plan-deny".into(),
                reason: AuthorizationDenyReason::PermissionDenied,
            })
        }
    }
}

#[test]
fn durable_migration_plan_requires_configured_scope_authorization() {
    run_with_large_stack(durable_migration_plan_requires_configured_scope_authorization_inner);
}

async fn durable_migration_plan_requires_configured_scope_authorization_inner() {
    // Arrange
    let (host, _store) = build_durable_test_host(None, false).await;

    // Act
    let result = host
        .plan_migration(
            context(),
            pb::PlanMigrationRequest {
                scope: Some(scope()),
                execution: Some(pb::ExecutionRef {
                    execution_id: "unauthorized-migration".into(),
                    run_id: "run-0".into(),
                }),
                target_version: "2.0.0".into(),
                transform_digest: String::new(),
            },
        )
        .await;

    // Assert
    assert_eq!(
        result
            .expect_err("migration planning requires an authorization port")
            .envelope
            .code,
        ErrorCode::AuthorizationDenied
    );
}

struct TestRemoteResolver {
    document: Vec<u8>,
    calls: Arc<AtomicUsize>,
    entrypoint: Option<String>,
}

struct MissingTrustRoot;

#[async_trait]
impl DefinitionTrustRootPort for MissingTrustRoot {
    async fn ed25519_public_key(&self, _key_id: &str) -> Result<Option<Vec<u8>>, DefinitionError> {
        Ok(None)
    }
}

#[async_trait]
impl RemoteResolverPort for TestRemoteResolver {
    async fn resolve(
        &self,
        _reference: &RemoteReference,
        _fingerprint: Option<&RequestFingerprint>,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ResolvedRemote {
            bytes: self.document.clone(),
            immutable_reference: "https://example.invalid/workflow@main".into(),
            resolved_revision: "commit-1".into(),
            source_ref: Some("https://example.invalid/workflow".into()),
            entrypoint: self.entrypoint.clone(),
            resolver: Some("test".into()),
            signature: None,
        })
    }
}

fn scope() -> pb::Scope {
    pb::Scope {
        organization: "test-org".into(),
        project: "test".into(),
        environment: "local".into(),
    }
}

fn context() -> ControlRequestContext {
    ControlRequestContext {
        authorization: Some(format!("Bearer {}", "a".repeat(64))),
    }
}

fn authorized_stateless_test_host() -> Arc<EmbeddedControlHost> {
    let token = "a".repeat(64);
    let host = EmbeddedControlHost::new(token.clone()).expect("stateless host");
    configure_test_scope(&host);
    host
}

fn configure_test_scope(host: &EmbeddedControlHost) {
    let token = "a".repeat(64);
    let grants = AdminRole::ALL
        .into_iter()
        .map(|role| ScopeGrant {
            organization: "test-org".into(),
            project: Some("test".into()),
            environment: Some("local".into()),
            role,
        })
        .collect();
    host.configure_scope_credentials(vec![
        ScopedControlCredential::static_token(token, grants).expect("test scope credential"),
    ])
    .expect("configure test scope credential");
}

struct ControlProbe;

impl ControlProbe {
    const BOUND: Duration = Duration::from_secs(5);

    async fn detail_with_summary(
        host: &EmbeddedControlHost,
        execution: &ExecutionRef,
    ) -> pb::ExecutionDetail {
        TimeTimeout(
            Self::BOUND,
            Settle::until(|| async {
                host.get_execution(context(), Self::scope(), execution.clone())
                    .await
                    .ok()
                    .filter(|detail| detail.summary.is_some())
            }),
        )
        .await
        .expect("execution summary becomes visible")
    }

    async fn waits_for_waiting_node(
        host: &EmbeddedControlHost,
        execution: &ExecutionRef,
        node: &str,
    ) {
        let pointer = format!("/state/statuses/{node}");
        let observed = RefCell::new(String::new());
        let outcome = TimeTimeout(
            Self::BOUND,
            Settle::until_true(|| async {
                let Ok(detail) = host
                    .get_execution(context(), Self::scope(), execution.clone())
                    .await
                else {
                    return false;
                };
                let view = serde_json::from_slice::<Value>(&detail.redacted_view_json)
                    .unwrap_or(Value::Null);
                let running = detail
                    .summary
                    .as_ref()
                    .is_some_and(|summary| summary.status == "running");
                let waiting = view.pointer(&pointer).and_then(Value::as_str) == Some("waiting");
                *observed.borrow_mut() = format!(
                    "summary={:?}, statuses={:?}",
                    detail.summary.as_ref().map(|summary| &summary.status),
                    view.pointer("/state/statuses")
                );
                running && waiting
            }),
        )
        .await;
        assert!(
            outcome.is_ok(),
            "execution did not reach waiting node {node}: {}",
            observed.borrow()
        );
    }

    fn scope() -> ControlScope {
        ControlScope {
            organization: "test-org".into(),
            namespace: "test".into(),
            environment: "local".into(),
        }
    }
}

fn empty_feature_decision_snapshot_json() -> Vec<u8> {
    serde_json::to_vec(&FeatureDecisionSnapshot::empty()).expect("empty feature snapshot")
}

fn run_with_large_stack<F, Fut, T>(factory: F) -> T
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = T>,
    T: Send + 'static,
{
    ThreadBuilder::new()
        .name("flektor-protocol-test".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = ClippyTokioRuntimeBuilder::new_current_thread()
                .enable_all()
                .build()
                .expect("create test runtime");
            runtime.block_on(factory())
        })
        .expect("spawn large-stack test thread")
        .join()
        .expect("large-stack test thread")
}

fn run_with_large_stack_paused<F, Fut, T>(factory: F) -> T
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = T>,
    T: Send + 'static,
{
    ThreadBuilder::new()
        .name("flektor-protocol-test-paused-time".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = ClippyTokioRuntimeBuilder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .expect("create paused test runtime");
            runtime.block_on(factory())
        })
        .expect("spawn large-stack test thread")
        .join()
        .expect("large-stack test thread")
}

#[cfg(feature = "metrics")]
fn run_with_large_stack_and_recorder<F, Fut, T>(recorder: Arc<HostCleanupRecorder>, factory: F) -> T
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = T>,
    T: Send + 'static,
{
    ThreadBuilder::new()
        .name("flektor-protocol-metrics-test".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = ClippyTokioRuntimeBuilder::new_current_thread()
                .enable_all()
                .build()
                .expect("create test runtime");
            metrics::with_local_recorder(recorder.as_ref(), || runtime.block_on(factory()))
        })
        .expect("spawn metrics test thread")
        .join()
        .expect("metrics test thread")
}

fn document() -> Vec<u8> {
    document_with_id("embedded")
}

fn document_with_id(id: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "apiVersion": "1.0.0",
        "workflow": { "id": id, "entry": ["start"] },
        "nodes": [{ "id": "start", "operation": "core.mapping", "input": {} }]
    }))
    .expect("document")
}

fn fixed_delay_document(id: &str, duration_ms: u64) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "apiVersion": "1.0.0",
        "workflow": { "id": id, "entry": ["wait"] },
        "nodes": [{
            "id": "wait",
            "operation": "core.delay",
            "input": { "durationMs": duration_ms }
        }]
    }))
    .expect("fixed delay document")
}

fn stateless_test_host() -> (Arc<EmbeddedControlHost>, Arc<VolatileExecutionStore>) {
    stateless_test_host_with_retention(1, LimitSet::default().terminal_execution_retention_count)
}

fn stateless_test_host_with_retention(
    retention_ms: u64,
    retention_count: usize,
) -> (Arc<EmbeddedControlHost>, Arc<VolatileExecutionStore>) {
    let queue = VolatileJobQueue::new(32);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let runtime_host = HostBuilder::in_memory_with(queue, store.clone())
        .limits(LimitSet {
            terminal_execution_retention_ms: retention_ms,
            terminal_execution_retention_count: retention_count,
            ..LimitSet::default()
        })
        .builtins_all()
        .build()
        .expect("in-memory host with a test store");
    let runtime = FlektorRuntime::from_host(runtime_host).expect("runtime");
    let host = EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("host");
    configure_test_scope(&host);
    (host, store)
}

fn stateless_test_host_with_audit(audit: Arc<InMemoryExecutionAudit>) -> Arc<EmbeddedControlHost> {
    let queue = VolatileJobQueue::new(32);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let runtime_host = HostBuilder::in_memory_with(queue, store)
        .limits(LimitSet {
            terminal_execution_retention_ms: 1,
            ..LimitSet::default()
        })
        .builtins_all()
        .adapters(AdapterBundle::new().execution_audit(audit))
        .expect("install execution audit adapter")
        .build()
        .expect("in-memory host with execution audit");
    let runtime = FlektorRuntime::from_host(runtime_host).expect("runtime");
    let host = EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("host");
    configure_test_scope(&host);
    host
}

fn stateless_start_request(
    workflow_id: &str,
    execution_id: &str,
    duration_ms: u64,
    collect_result: bool,
) -> pb::StartExecutionRequest {
    pb::StartExecutionRequest {
        timeout_ms: None,
        collect_result,
        scope: Some(scope()),
        request_id: format!("{execution_id}-start"),
        workflow_json: fixed_delay_document(workflow_id, duration_ms),
        input_json: br#"{}"#.to_vec(),
        feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
        feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
        execution_id: execution_id.into(),
        run_id: "run-0".into(),
        ..Default::default()
    }
}

fn stateless_mapping_start_request(
    workflow_id: &str,
    execution_id: &str,
    collect_result: bool,
) -> pb::StartExecutionRequest {
    let mut request = stateless_start_request(workflow_id, execution_id, 1, collect_result);
    request.workflow_json = document_with_id(workflow_id);
    request
}

fn document_with_event_catalog() -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "apiVersion": "1.0.0",
        "workflow": { "id": "catalog", "entry": ["start"] },
        "nodes": [{ "id": "start", "operation": "core.mapping", "input": {} }],
        "eventCatalog": {
            "revision": "1",
            "events": {
                "order.created": {
                    "name": "order.created",
                    "schema": { "type": "object" }
                }
            }
        }
    }))
    .expect("document with event catalog")
}

fn document_digest(document: &[u8]) -> String {
    fn canonical(value: Value) -> Value {
        match value {
            Value::Object(object) => {
                let mut entries = object.into_iter().collect::<Vec<_>>();
                entries.sort_by(|left, right| left.0.cmp(&right.0));
                Value::Object(
                    entries
                        .into_iter()
                        .map(|(key, value)| (key, canonical(value)))
                        .collect(),
                )
            }
            Value::Array(values) => Value::Array(values.into_iter().map(canonical).collect()),
            primitive => primitive,
        }
    }
    let workflow: AuthoringWorkflow = serde_json::from_slice(document).expect("document JSON");
    let value = serde_json::to_value(workflow).expect("canonical document");
    let bytes = serde_json::to_vec(&canonical(value)).expect("canonical document");
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

#[test]
fn embedded_host_resolves_and_registers_a_remote_graph() {
    run_with_large_stack(embedded_host_resolves_and_registers_a_remote_graph_inner);
}

async fn embedded_host_resolves_and_registers_a_remote_graph_inner() {
    let calls = Arc::new(AtomicUsize::new(0));
    let host = EmbeddedControlHost::with_remote_resolver(
        "a".repeat(64),
        TestRemoteResolver {
            document: document_with_id("remote"),
            calls: Arc::clone(&calls),
            entrypoint: None,
        },
    )
    .expect("host");
    configure_test_scope(&host);

    let registered = host
        .register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "remote-register".into(),
                idempotency_key: "remote-register".into(),
                workflow_id: "remote".into(),
                workflow_version: "1.0.0".into(),
                document_json: Vec::new(),
                digest: String::new(),
                source_ref_json: serde_json::to_vec(&serde_json::json!({
                    "referenceType": "git",
                    "sourceRef": "https://example.invalid/workflow",
                    "revisionHint": "main",
                    "expectedDigest": document_digest(&document_with_id("remote"))
                }))
                .expect("source ref"),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("registration");

    assert_eq!(registered.workflow_id, "remote");
    assert_eq!(
        registered.digest,
        document_digest(&document_with_id("remote"))
    );
    assert!(!registered.duplicate);

    let started = host
        .start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: false,
                include_node_outputs: false,
                scope: Some(scope()),
                request_id: "remote-start".into(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                workflow_json: Vec::new(),
                input_json: br#"{"ok":true}"#.to_vec(),
                profile: None,
                registered_workflow_id: "remote".into(),
                registered_workflow_version: "1.0.0".into(),
                registered_workflow_version_tag: String::new(),
                idempotency_key: String::new(),
                execution_id: String::new(),
                run_id: String::new(),
            },
        )
        .await
        .expect("remote start");

    assert!(started.execution.is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn embedded_host_rejects_an_unsigned_remote_graph_when_trust_is_required() {
    run_with_large_stack(
        embedded_host_rejects_an_unsigned_remote_graph_when_trust_is_required_inner,
    );
}

async fn embedded_host_rejects_an_unsigned_remote_graph_when_trust_is_required_inner() {
    let host = EmbeddedControlHost::with_remote_resolver_and_trust_root(
        "a".repeat(64),
        TestRemoteResolver {
            document: document_with_id("unsigned-remote"),
            calls: Arc::new(AtomicUsize::new(0)),
            entrypoint: None,
        },
        MissingTrustRoot,
    )
    .expect("host");
    configure_test_scope(&host);

    let error = host
        .register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "unsigned-remote-register".into(),
                idempotency_key: "unsigned-remote-register".into(),
                workflow_id: "unsigned-remote".into(),
                workflow_version: "1.0.0".into(),
                document_json: Vec::new(),
                digest: String::new(),
                source_ref_json: serde_json::to_vec(&serde_json::json!({
                    "referenceType": "git",
                    "sourceRef": "https://example.invalid/workflow",
                    "revisionHint": "main"
                }))
                .expect("source ref"),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect_err("unsigned definition must be rejected");

    assert_eq!(error.code, ControlErrorCode::InvalidArgument);
}

#[test]
fn embedded_host_accepts_an_oci_remote_graph_through_the_resolver_port() {
    run_with_large_stack(embedded_host_accepts_an_oci_remote_graph_through_the_resolver_port_inner);
}

async fn embedded_host_accepts_an_oci_remote_graph_through_the_resolver_port_inner() {
    let calls = Arc::new(AtomicUsize::new(0));
    let host = EmbeddedControlHost::with_remote_resolver(
        "a".repeat(64),
        TestRemoteResolver {
            document: document_with_id("oci-remote"),
            calls: Arc::clone(&calls),
            entrypoint: Some("workflow".into()),
        },
    )
    .expect("host");
    configure_test_scope(&host);

    let registered = host
        .register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "oci-remote-register".into(),
                idempotency_key: "oci-remote-register".into(),
                workflow_id: "oci-remote".into(),
                workflow_version: "1.0.0".into(),
                document_json: Vec::new(),
                digest: String::new(),
                source_ref_json: serde_json::to_vec(&serde_json::json!({
                    "referenceType": "oci",
                    "sourceRef": "oci://registry.example.invalid/workflow:latest",
                    "entrypoint": "workflow"
                }))
                .expect("source ref"),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("registration");

    assert_eq!(registered.workflow_id, "oci-remote");
    assert_eq!(
        registered.digest,
        document_digest(&document_with_id("oci-remote"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
#[cfg(feature = "code")]
fn embedded_host_registers_and_deduplicates_a_code_manifest() {
    run_with_large_stack(embedded_host_registers_and_deduplicates_a_code_manifest_inner);
}

#[cfg(feature = "code")]
async fn embedded_host_registers_and_deduplicates_a_code_manifest_inner() {
    let host = authorized_stateless_test_host();
    let manifest = CodeWorkflowManifest {
        protocol: VersionRange::v1(),
        sdk: SdkIdentity {
            language: "rust".into(),
            version: "1".into(),
        },
        code_version: "rev-1".into(),
        handlers: vec![HandlerManifest {
            name: "run".into(),
            kind: HandlerKind::WorkflowMain,
            input: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            output: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            concurrency: HandlerConcurrency::PerKey,
        }],
        capabilities: Default::default(),
        commands: ["version".into()].into(),
    };
    let manifest_json = serde_json::to_vec(&manifest).expect("manifest");
    let digest = DefinitionDigest::from_canonical_bytes(&manifest_json).to_string();
    let request = code_pb::RegisterWorkflowRequest {
        scope: Some(scope()),
        request_id: "code-register".into(),
        idempotency_key: "code-register".into(),
        workflow_id: "code-workflow".into(),
        workflow_version: "1.0.0".into(),
        manifest_json,
        artifact_json: Vec::new(),
        digest,
        worker_id: "worker-1".into(),
        source_ref_json: Vec::new(),
    };

    let first = host
        .register_code_workflow_enabled(context(), request.clone())
        .await
        .expect("code registration");
    let duplicate = host
        .register_code_workflow_enabled(context(), request)
        .await
        .expect("duplicate code registration");

    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert_eq!(first.workflow_id, "code-workflow");
}

#[test]
#[cfg(feature = "code")]
fn embedded_host_rejects_a_code_workflow_with_an_unavailable_audit_capability() {
    run_with_large_stack(
        embedded_host_rejects_a_code_workflow_with_an_unavailable_audit_capability_inner,
    );
}

#[cfg(feature = "code")]
async fn embedded_host_rejects_a_code_workflow_with_an_unavailable_audit_capability_inner() {
    // Arrange
    let host = authorized_stateless_test_host();
    let mut manifest = CodeWorkflowManifest {
        protocol: VersionRange::v1(),
        sdk: SdkIdentity {
            language: "rust".into(),
            version: "1".into(),
        },
        code_version: "rev-requires-audit".into(),
        handlers: vec![HandlerManifest {
            name: "run".into(),
            kind: HandlerKind::WorkflowMain,
            input: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            output: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            concurrency: HandlerConcurrency::PerKey,
        }],
        capabilities: Default::default(),
        commands: ["version".into()].into(),
    };
    manifest.capabilities.insert(AUDIT_APPEND_CAPABILITY.into());
    let manifest_json = serde_json::to_vec(&manifest).expect("manifest");
    let request = code_pb::RegisterWorkflowRequest {
        scope: Some(scope()),
        request_id: "audit-capability-register".into(),
        idempotency_key: "audit-capability-register".into(),
        workflow_id: "audit-required-code-workflow".into(),
        workflow_version: "1.0.0".into(),
        manifest_json,
        artifact_json: Vec::new(),
        digest: String::new(),
        worker_id: "worker-1".into(),
        source_ref_json: Vec::new(),
    };

    // Act
    let error = host
        .register_code_workflow_enabled(context(), request)
        .await
        .expect_err("missing audit provider must reject registration");

    // Assert
    assert_eq!(error.code, ControlErrorCode::InvalidArgument);
    assert_eq!(error.envelope.code, ErrorCode::CapabilityUnavailable);
    assert_eq!(error.envelope.phase, ErrorPhase::Validation);
}

struct DeclaredAuditOperator {
    spec: NodeDefinition,
}

#[async_trait]
impl NodeOperator for DeclaredAuditOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, OperatorError> {
        Ok(RunOutcome::complete(input.values))
    }
}

#[test]
fn embedded_graph_validation_rejects_a_declared_audit_capability_without_a_provider() {
    run_with_large_stack(
        embedded_graph_validation_rejects_a_declared_audit_capability_without_a_provider_inner,
    );
}

async fn embedded_graph_validation_rejects_a_declared_audit_capability_without_a_provider_inner() {
    // Arrange
    let capability = AUDIT_APPEND_CAPABILITY;
    let operation = "ACME.TEST:AUDIT";
    let registry = BuiltinRegistry::new();
    let factory: NodeFactory = Arc::new(move || {
        Box::new(DeclaredAuditOperator {
            spec: NodeDefinition {
                operation: Operation::Custom(operation.into()),
                ..NodeDefinition::default()
            },
        })
    });
    registry
        .register_task(OperatorRegistration {
            descriptor: OperatorDescriptor {
                kind: operation.into(),
                schema_version: 1,
                label: "Audit requiring node".into(),
                description: "Test operator declaring business audit".into(),
                category: "test".into(),
                icon: String::new(),
                config_schema: Default::default(),
                output_schema: Default::default(),
                graph_rules: Default::default(),
                capabilities: vec![capability.into()],
                required_ports: Vec::new(),
                required_assets: Vec::new(),
                effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
                effect_variants: Default::default(),
            },
            factory,
        })
        .expect("register audit requiring operator");
    let core_host = HostBuilder::new()
        .registry(Arc::new(registry))
        .build()
        .expect("core host");
    let runtime = InternalFlektorRuntime::from_host(core_host).expect("runtime");
    let host = EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("host");
    configure_test_scope(&host);
    let workflow_id = "graph-requires-audit";
    let document = serde_json::to_vec(&serde_json::json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": workflow_id, "entry": ["audit"]},
        "nodes": [{"id": "audit", "operation": operation, "input": {}}]
    }))
    .expect("workflow document");

    // Act
    let validation = host
        .validate_graph_workflow(
            context(),
            pb::ValidateGraphWorkflowRequest {
                request_id: "graph-audit-validate".into(),
                scope: Some(scope()),
                document_json: document.clone(),
            },
        )
        .await
        .expect("validation report");
    let registration = host
        .register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "graph-audit-register".into(),
                idempotency_key: "graph-audit-register".into(),
                workflow_id: workflow_id.into(),
                workflow_version: "1.0.0".into(),
                digest: document_digest(&document),
                document_json: document,
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await;

    // Assert
    assert!(!validation.valid);
    assert_eq!(validation.diagnostics[0].code, "CAPABILITY_UNAVAILABLE");
    let error = registration.expect_err("missing audit provider must reject registration");
    assert_eq!(error.envelope.code, ErrorCode::CapabilityUnavailable);
    assert_eq!(error.envelope.phase, ErrorPhase::Validation);
}

#[test]
#[cfg(feature = "code")]
fn embedded_host_resolves_and_registers_a_remote_code_manifest() {
    run_with_large_stack(embedded_host_resolves_and_registers_a_remote_code_manifest_inner);
}

#[cfg(feature = "code")]
async fn embedded_host_resolves_and_registers_a_remote_code_manifest_inner() {
    let calls = Arc::new(AtomicUsize::new(0));
    let manifest = CodeWorkflowManifest {
        protocol: VersionRange::v1(),
        sdk: SdkIdentity {
            language: "rust".into(),
            version: "1".into(),
        },
        code_version: "rev-remote".into(),
        handlers: vec![HandlerManifest {
            name: "run".into(),
            kind: HandlerKind::WorkflowMain,
            input: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            output: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            concurrency: HandlerConcurrency::PerKey,
        }],
        capabilities: Default::default(),
        commands: ["version".into()].into(),
    };
    let manifest_json = serde_json::to_vec(&manifest).expect("manifest");
    let digest = DefinitionDigest::from_canonical_bytes(&manifest_json).to_string();
    let host = EmbeddedControlHost::with_remote_resolver(
        "a".repeat(64),
        TestRemoteResolver {
            document: manifest_json,
            calls: Arc::clone(&calls),
            entrypoint: Some("run".into()),
        },
    )
    .expect("host");
    configure_test_scope(&host);

    let registered = host
        .register_code_workflow_enabled(
            context(),
            code_pb::RegisterWorkflowRequest {
                scope: Some(scope()),
                request_id: "remote-code-register".into(),
                idempotency_key: "remote-code-register".into(),
                workflow_id: "remote-code".into(),
                workflow_version: "1.0.0".into(),
                manifest_json: Vec::new(),
                artifact_json: Vec::new(),
                digest: digest.clone(),
                worker_id: "worker-remote".into(),
                source_ref_json: serde_json::to_vec(&serde_json::json!({
                    "referenceType": "oci",
                    "sourceRef": "oci://registry.example.invalid/remote-code:latest",
                    "expectedDigest": digest.clone(),
                    "entrypoint": "run"
                }))
                .expect("source ref"),
            },
        )
        .await
        .expect("remote code registration");

    assert_eq!(registered.workflow_id, "remote-code");
    assert_eq!(registered.digest, digest);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn embedded_host_registers_starts_and_observes_a_graph() {
    run_with_large_stack(|| async {
        // Arrange
        let host = authorized_stateless_test_host();
        let document = fixed_delay_document("embedded", 1_000);
        let registered = host
            .register_graph_workflow(
                context(),
                pb::RegisterGraphWorkflowRequest {
                    scope: Some(scope()),
                    request_id: "register-1".into(),
                    idempotency_key: "register-1".into(),
                    workflow_id: "embedded".into(),
                    workflow_version: "1.0.0".into(),
                    document_json: document.clone(),
                    digest: document_digest(&document),
                    source_ref_json: Vec::new(),
                    event_catalog_digest: String::new(),
                    migration_map_json: Vec::new(),
                },
            )
            .await
            .expect("registration");

        let duplicate = host
            .register_graph_workflow(
                context(),
                pb::RegisterGraphWorkflowRequest {
                    scope: Some(scope()),
                    request_id: "register-2".into(),
                    idempotency_key: "register-2".into(),
                    workflow_id: "embedded".into(),
                    workflow_version: "1.0.0".into(),
                    document_json: document.clone(),
                    digest: document_digest(&document),
                    source_ref_json: Vec::new(),
                    event_catalog_digest: String::new(),
                    migration_map_json: Vec::new(),
                },
            )
            .await
            .expect("duplicate registration");

        // Act
        let started = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: false,
                    include_node_outputs: false,
                    scope: Some(scope()),
                    request_id: "start-1".into(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    workflow_json: Vec::new(),
                    input_json: br#"{"ok":true}"#.to_vec(),
                    profile: None,
                    registered_workflow_id: "embedded".into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    idempotency_key: String::new(),
                    execution_id: String::new(),
                    run_id: String::new(),
                },
            )
            .await
            .expect("start");
        let execution = started.execution.expect("execution");
        let reference =
            ExecutionRef::new(execution.execution_id, execution.run_id).expect("reference");
        let detail = ControlProbe::detail_with_summary(&host, &reference).await;

        // Assert
        assert!(!registered.duplicate);
        assert_eq!(registered.outcome, "Created");
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.outcome, "Deduplicated");
        assert!(detail.summary.is_some());
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("stateless host shutdown");
    });
}

#[test]
fn stateless_start_admission_rejects_only_new_work_at_its_limit() {
    run_with_large_stack(|| async {
        // Arrange
        let queue = VolatileJobQueue::new(32);
        let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
        let runtime_host = HostBuilder::in_memory_with(queue, store)
            .builtins_all()
            .build()
            .expect("in-memory host");
        let runtime = FlektorRuntime::from_host_with_runtime_config(
            runtime_host,
            EngineRuntimeConfig {
                executions: ExecutionAdmissionConfig {
                    max_in_flight: Some(1),
                },
                ..EngineRuntimeConfig::default()
            },
        )
        .expect("runtime with bounded stateless starts");
        let host =
            EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("embedded host");
        configure_test_scope(&host);
        let start_request = |request_id: &str, execution_id: &str| pb::StartExecutionRequest {
            timeout_ms: None,
            scope: Some(scope()),
            request_id: request_id.into(),
            workflow_json: fixed_delay_document("admission-bound", 250),
            input_json: br#"{}"#.to_vec(),
            feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            execution_id: execution_id.into(),
            run_id: "run-0".into(),
            ..Default::default()
        };

        // Act
        let first = host
            .start_execution(
                context(),
                start_request("admission-first", "admission-first"),
            )
            .await
            .expect("first execution is admitted");
        let rejected = host
            .start_execution(
                context(),
                start_request("admission-rejected", "admission-rejected"),
            )
            .await
            .expect_err("a second active execution exceeds the configured limit");

        // Assert
        assert_eq!(rejected.code, ControlErrorCode::ResourceExhausted);
        assert_eq!(rejected.envelope.code_str(), "HOST_BACKLOG_PRESSURE");
        assert_eq!(rejected.envelope.details["currentCount"], 1);
        assert_eq!(rejected.envelope.details["limit"], 1);
        let first_execution = first.execution.expect("first execution reference");
        let first_reference =
            ExecutionRef::new(first_execution.execution_id, first_execution.run_id)
                .expect("execution reference");
        TimeTimeout(
            Duration::from_secs(5),
            Settle::until_true(|| async {
                host.get_execution(context(), ControlProbe::scope(), first_reference.clone())
                    .await
                    .ok()
                    .and_then(|detail| detail.summary)
                    .is_some_and(|summary| {
                        matches!(summary.status.as_str(), "succeeded" | "completed")
                    })
            }),
        )
        .await
        .expect("first execution reaches terminal state");
        let after_terminal = host
            .start_execution(
                context(),
                start_request("admission-after-terminal", "admission-after-terminal"),
            )
            .await
            .expect("a terminal execution no longer consumes start capacity");
        assert!(after_terminal.execution.is_some());
        host.shutdown(Duration::from_secs(2))
            .await
            .expect("stateless host shutdown");
    });
}

#[test]
fn ephemeral_execution_result_is_delivered_once_then_purged() {
    run_with_large_stack_paused(|| async {
        // Arrange
        let (host, _store) = stateless_test_host();
        let document = fixed_delay_document("ephemeral-result-workflow", 30);
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: "ephemeral-result".into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });

        // Act
        let started_at = TimeInstant::now();
        host.start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: true,
                include_node_outputs: false,
                scope: Some(scope()),
                request_id: "ephemeral-result-start".into(),
                workflow_json: document,
                input_json: br#"{}"#.to_vec(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                execution_id: "ephemeral-result".into(),
                run_id: "run-0".into(),
                ..Default::default()
            },
        )
        .await
        .expect("start ephemeral workflow");

        let terminal = TimeTimeout(TimeDuration::from_secs(5), result_task)
            .await
            .expect("terminal result deadline")
            .expect("terminal result task")
            .expect("terminal result delivery");

        // Assert
        assert!(matches!(
            terminal.status.as_str(),
            "succeeded" | "completed"
        ));
        assert!(started_at.elapsed() >= TimeDuration::from_millis(30));
        assert!(terminal.error_message.is_empty());
        let output: Value = serde_json::from_slice(&terminal.result_json).expect("result JSON");
        assert!(output.is_object());

        let mut purged = false;
        for _ in 0..50 {
            match host
                .get_execution(
                    context(),
                    ControlScope {
                        organization: "test-org".into(),
                        namespace: scope().project,
                        environment: scope().environment,
                    },
                    ExecutionRef::new("ephemeral-result", "run-0").expect("execution ref"),
                )
                .await
            {
                Err(error) if error.code == ControlErrorCode::NotFound => {
                    purged = true;
                    break;
                }
                Ok(_) => {
                    TimeAdvance(Duration::from_millis(2)).await;
                    TaskYieldNow().await;
                }
                Err(error) => panic!("unexpected execution lookup error: {error}"),
            }
        }
        assert!(
            purged,
            "terminal execution should be purged after result delivery"
        );
        let duplicate = host
            .take_execution_result(
                context(),
                pb::TakeExecutionResultRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "ephemeral-result".into(),
                        run_id: "run-0".into(),
                    }),
                },
            )
            .await
            .expect_err("a purged result cannot be subscribed to again");
        assert_eq!(duplicate.code, ControlErrorCode::NotFound);
    });
}

#[test]
fn stateless_result_is_released_after_a_redacted_execution_audit_completion() {
    run_with_large_stack_paused(|| async {
        // Arrange
        let audit = Arc::new(InMemoryExecutionAudit::new());
        let host = stateless_test_host_with_audit(audit.clone());
        let request = pb::StartExecutionRequest {
            collect_result: true,
            scope: Some(scope()),
            request_id: "execution-audit-start".into(),
            workflow_json: fixed_delay_document("execution-audit", 1),
            input_json: br#"{"sensitive":"AUDIT-SENTINEL"}"#.to_vec(),
            feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            execution_id: "execution-audit-result".into(),
            run_id: "run-0".into(),
            ..Default::default()
        };
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: "execution-audit-result".into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });

        // Act
        host.start_execution(context(), request)
            .await
            .expect("start audited workflow");
        let result = TimeTimeout(TimeDuration::from_secs(5), result_task)
            .await
            .expect("audited result deadline")
            .expect("audited result task")
            .expect("deliver audited result");
        let records = audit.records().await;
        let encoded_records = serde_json::to_string(&records).expect("audit records JSON");

        // Assert
        assert!(matches!(result.status.as_str(), "succeeded" | "completed"));
        assert_eq!(records.len(), 2);
        assert!(
            records[0]["inputDigest"]
                .as_str()
                .is_some_and(|value| { value.starts_with("sha256:") })
        );
        assert!(matches!(
            records[1]["status"].as_str(),
            Some("succeeded" | "completed")
        ));
        assert!(
            records[1]["outputDigest"]
                .as_str()
                .is_some_and(|value| { value.starts_with("sha256:") })
        );
        assert!(!encoded_records.contains("AUDIT-SENTINEL"));
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("stateless host shutdown");
    });
}

#[test]
fn stateless_and_in_process_profiles_deliver_equivalent_terminal_results() {
    run_with_large_stack(|| async {
        // Arrange
        let stateless = authorized_stateless_test_host();
        let durable = {
            let queue = VolatileJobQueue::new(16);
            let store = VolatileExecutionStore::new(Some(queue.clone()));
            store.set_capabilities(PersistenceCapabilities::durable());
            let state = VolatileStateStore::new();
            let membership: Arc<dyn EngineMembershipPort> = Arc::new(
                InMemoryEngineMembership::new(
                    Arc::new(SystemClock),
                    EngineMembershipConfig::default(),
                )
                .expect("membership adapter"),
            );
            let adapters = AdapterBundle::new()
                .persistence(PersistenceBundle::new(store).with_state_store(state))
                .queue(QueueBundle::new(queue.clone(), queue))
                .port("engine_membership", membership);
            let mut runtime = RuntimeBuilder::new()
                .with_in_process_adapters(adapters)
                .build()
                .await
                .expect("durable in-process runtime");
            runtime.serve().expect("serve durable runtime");
            let host = EmbeddedControlHost::from_runtime("a".repeat(64), runtime)
                .expect("durable embedded host");
            configure_test_scope(&host);
            host
        };
        let document = serde_json::to_vec(&serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "profile-comparison", "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "core.end",
                "input": {"answer": 42}
            }]
        }))
        .expect("workflow document");
        let control_scope = ControlScope {
            organization: "test-org".into(),
            namespace: "test".into(),
            environment: "local".into(),
        };
        let profiles = [
            ("stateless", stateless.clone()),
            ("in-process", durable.clone()),
        ];
        let mut observations = Vec::new();

        // Act
        for (profile, host) in profiles {
            let execution_id = format!("profile-comparison-{profile}");
            let result_execution_id = execution_id.clone();
            let result_host = Arc::clone(&host);
            let mut result_task = tokio::spawn(async move {
                result_host
                    .take_execution_result(
                        context(),
                        pb::TakeExecutionResultRequest {
                            scope: Some(scope()),
                            execution: Some(pb::ExecutionRef {
                                execution_id: result_execution_id,
                                run_id: "run-0".into(),
                            }),
                        },
                    )
                    .await
            });
            Settle::turns(1).await;
            if result_task.is_finished() {
                let subscription = (&mut result_task).await;
                panic!(
                    "terminal-result subscription failed before start for {profile}: {subscription:?}"
                );
            }
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: true,
                    include_node_outputs: true,
                    scope: Some(scope()),
                    request_id: format!("profile-comparison-{profile}-start"),
                    workflow_json: document.clone(),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: execution_id.clone(),
                    run_id: "run-0".into(),
                    ..Default::default()
                },
            )
            .await
            .expect("start workflow");
            let terminal = TimeTimeout(TimeDuration::from_secs(15), result_task)
                .await
                .unwrap_or_else(|_| panic!("terminal result timed out for {profile}"))
                .expect("result task")
                .expect("terminal result");
            let trace: Value = serde_json::from_str(&terminal.trace_json).expect("trace JSON");
            let trace_projection = serde_json::json!({
                "nodeOutputsStatus": trace["nodeOutputsStatus"],
                "nodes": trace["nodes"].as_array().expect("trace nodes").iter().map(|node| {
                    serde_json::json!({
                        "nodeId": node["nodeId"],
                        "outputCaptureStatus": node["outputCaptureStatus"],
                        "outputs": node["outputs"],
                    })
                }).collect::<Vec<_>>(),
            });
            let retained_trace = host
                .get_execution_trace(
                    context(),
                    pb::GetExecutionTraceRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: execution_id.clone(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await;
            let retained_trace = retained_trace.expect("terminal trace remains queryable");
            let retained_trace: Value =
                serde_json::from_str(&retained_trace.trace_json).expect("retained trace JSON");
            assert_eq!(retained_trace, trace);
            let persisted = host
                .get_execution(
                    context(),
                    control_scope.clone(),
                    ExecutionRef::new(&execution_id, "run-0").expect("execution ref"),
                )
                .await
                .is_ok();
            observations.push((
                profile,
                terminal.status,
                serde_json::from_slice::<Value>(&terminal.result_json).expect("result JSON"),
                trace_projection,
                persisted,
            ));
        }

        // Assert
        for observation in observations.iter().skip(1) {
            assert_eq!(observations[0].1, observation.1);
            assert_eq!(observations[0].2, observation.2);
            assert_eq!(observations[0].3, observation.3);
            assert!(observation.4, "durable result must remain queryable");
        }
        assert_eq!(observations[0].2, serde_json::json!({"answer": 42}));
        assert_eq!(
            observations[0].3["nodes"][0]["outputs"],
            serde_json::json!({"answer": 42})
        );
        assert!(
            observations[0].4,
            "stateless history remains queryable during retention"
        );
        stateless
            .shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown stateless host");
        durable
            .shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown durable host");
    });
}

#[test]
fn stateless_and_in_process_profiles_deliver_equivalent_failure_results() {
    run_with_large_stack(|| async {
        // Arrange
        let stateless = authorized_stateless_test_host();
        let (in_process, in_process_store_for_diagnostics) = {
            let queue = VolatileJobQueue::new(16);
            let store = VolatileExecutionStore::new(Some(queue.clone()));
            store.set_capabilities(PersistenceCapabilities::durable());
            let state = VolatileStateStore::new();
            let scheduler: Arc<dyn SchedulerAdapter> = Arc::new(RuntimeTestScheduler {
                queue: queue.clone(),
                store: store.clone(),
                ids: AtomicU64::new(0),
            });
            let membership: Arc<dyn EngineMembershipPort> = Arc::new(
                InMemoryEngineMembership::new(
                    Arc::new(SystemClock),
                    EngineMembershipConfig::default(),
                )
                .expect("membership adapter"),
            );
            let adapters = AdapterBundle::new()
                .persistence(PersistenceBundle::new(store.clone()).with_state_store(state))
                .queue(QueueBundle::new(queue.clone(), queue))
                .port("scheduler", scheduler)
                .port("engine_membership", membership);
            let mut runtime = RuntimeBuilder::new()
                .with_in_process_adapters(adapters)
                .build()
                .await
                .expect("durable in-process runtime");
            runtime.serve().expect("serve durable runtime");
            let host = EmbeddedControlHost::from_runtime("a".repeat(64), runtime)
                .expect("durable embedded host");
            configure_test_scope(&host);
            (host, store)
        };
        let document = serde_json::to_vec(&serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "profile-failure-comparison", "entry": ["captured"]},
            "nodes": [
                {
                    "id": "captured",
                    "operation": "core.mapping",
                    "input": {"answer": 42}
                },
                {
                    "id": "failure",
                    "operation": "core.assert",
                    "input": {"condition": {"$eq": ["trace-secret-token", "different"]}},
                    "retries": {
                        "maxAttempts": 3,
                        "backoffMs": 1,
                        "maxBackoffMs": 1,
                        "onMaxAttempts": "fail"
                    }
                }
            ],
            "edges": [{"from": "captured", "to": "failure"}]
        }))
        .expect("workflow document");
        let profiles = vec![
            ("stateless", stateless.clone(), None),
            (
                "in-process",
                in_process.clone(),
                Some(in_process_store_for_diagnostics),
            ),
        ];
        let mut observations = Vec::new();

        // Act
        for (profile, host, diagnostic_store) in profiles {
            let execution_id = format!("profile-failure-{profile}");
            let result_host = Arc::clone(&host);
            let result_execution_id = execution_id.clone();
            let result_task = tokio::spawn(async move {
                result_host
                    .take_execution_result(
                        context(),
                        pb::TakeExecutionResultRequest {
                            scope: Some(scope()),
                            execution: Some(pb::ExecutionRef {
                                execution_id: result_execution_id,
                                run_id: "run-0".into(),
                            }),
                        },
                    )
                    .await
            });
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: true,
                    include_node_outputs: true,
                    scope: Some(scope()),
                    request_id: format!("profile-failure-{profile}-start"),
                    workflow_json: document.clone(),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: execution_id.clone(),
                    run_id: "run-0".into(),
                    ..Default::default()
                },
            )
            .await
            .expect("start failing workflow");
            let result = TimeTimeout(TimeDuration::from_secs(15), result_task).await;
            let terminal = match result {
                Ok(result_task) => result_task
                    .expect("result task")
                    .expect("terminal failure result"),
                Err(_) => {
                    if let Some(store) = diagnostic_store {
                        let execution = ExecutionRef::new(&execution_id, "run-0")
                            .expect("diagnostic execution");
                        let snapshot = store.load(&NodeContext::new(), &execution).await;
                        eprintln!("durable retry result timed out; snapshot={snapshot:?}");
                    }
                    let bridge_snapshot = host
                        .get_execution(
                            context(),
                            ControlScope {
                                organization: "test-org".into(),
                                namespace: "test".into(),
                                environment: "local".into(),
                            },
                            ExecutionRef::new(&execution_id, "run-0")
                                .expect("bridge diagnostic execution"),
                        )
                        .await;
                    let bridge_view = bridge_snapshot.as_ref().ok().and_then(|detail| {
                        serde_json::from_slice::<Value>(&detail.redacted_view_json).ok()
                    });
                    eprintln!(
                        "{profile} retry result timed out; status={:?} revision={:?} pending={:?} states={:?}",
                        bridge_view.as_ref().and_then(|view| view.get("status")),
                        bridge_view.as_ref().and_then(|view| view.get("revision")),
                        bridge_view
                            .as_ref()
                            .and_then(|view| view.get("pending_invocations")),
                        bridge_view
                            .as_ref()
                            .and_then(|view| view.pointer("/state/statuses")),
                    );
                    panic!("{profile} failure result timed out")
                }
            };
            let trace: Value = serde_json::from_str(&terminal.trace_json).expect("trace JSON");
            let trace_projection = serde_json::json!({
                "nodeOutputsStatus": trace["nodeOutputsStatus"],
                "nodes": trace["nodes"].as_array().expect("trace nodes").iter().map(|node| {
                    serde_json::json!({
                        "nodeId": node["nodeId"],
                        "status": node["status"],
                        "attempts": node["attempts"].as_array().map_or(0, Vec::len),
                        "outputCaptureStatus": node["outputCaptureStatus"],
                        "outputs": node["outputs"],
                    })
                }).collect::<Vec<_>>(),
                "edges": trace["edges"].as_array().expect("trace edges").iter().map(|edge| {
                    serde_json::json!({
                        "from": edge["fromNode"],
                        "to": edge["toNode"],
                        "on": edge["on"],
                    })
                }).collect::<Vec<_>>(),
            });
            let retained_trace = host
                .get_execution_trace(
                    context(),
                    pb::GetExecutionTraceRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: execution_id.clone(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await;
            let retained_trace = retained_trace.expect("terminal trace remains queryable");
            let retained_trace: Value =
                serde_json::from_str(&retained_trace.trace_json).expect("retained trace JSON");
            assert_eq!(retained_trace, trace);
            let persisted = host
                .get_execution(
                    context(),
                    ControlScope {
                        organization: "test-org".into(),
                        namespace: "test".into(),
                        environment: "local".into(),
                    },
                    ExecutionRef::new(&execution_id, "run-0").expect("execution ref"),
                )
                .await
                .is_ok();
            observations.push((
                profile,
                terminal.status,
                terminal.error_message,
                trace_projection,
                persisted,
            ));
        }

        // Assert
        assert_eq!(observations[0].1, "failed");
        for observation in observations.iter().skip(1) {
            assert_eq!(observations[0].1, observation.1);
            assert_eq!(observations[0].2, observation.2);
            assert_eq!(observations[0].3, observation.3);
            assert!(observation.4, "durable result must remain queryable");
        }
        assert!(
            observations[0].4,
            "stateless history remains queryable during retention"
        );
        assert_eq!(
            observations[0].3["nodes"][0]["outputs"],
            serde_json::json!({"answer": 42})
        );
        assert_eq!(observations[0].3["nodes"][1]["attempts"], 3);
        stateless
            .shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown stateless host");
        in_process
            .shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown durable host");
    });
}

#[test]
fn execution_diagnosis_baseline_captures_retry_skip_compensation_and_view() {
    run_with_large_stack(|| async {
        // Arrange
        let queue = VolatileJobQueue::new(16);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        store.set_capabilities(PersistenceCapabilities::durable());
        let state = VolatileStateStore::new();
        let scheduler: Arc<dyn SchedulerAdapter> = Arc::new(RuntimeTestScheduler {
            queue: queue.clone(),
            store: store.clone(),
            ids: AtomicU64::new(0),
        });
        let membership: Arc<dyn EngineMembershipPort> = Arc::new(
            InMemoryEngineMembership::new(Arc::new(SystemClock), EngineMembershipConfig::default())
                .expect("membership adapter"),
        );
        let adapters = AdapterBundle::new()
            .persistence(PersistenceBundle::new(store.clone()).with_state_store(state))
            .queue(QueueBundle::new(queue.clone(), queue))
            .port("scheduler", scheduler)
            .port("engine_membership", membership);
        let mut runtime = RuntimeBuilder::new()
            .with_in_process_adapters(adapters)
            .build()
            .await
            .expect("diagnosis runtime");
        runtime.serve().expect("serve diagnosis runtime");
        let host =
            EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("diagnosis host");
        configure_test_scope(&host);
        let execution_id = "execution-diagnosis-baseline";
        let workflow = serde_json::to_vec(&json!({
            "apiVersion": "1.0.0",
            "workflow": {
                "id": "execution-diagnosis-baseline",
                "entry": ["reserve"],
                "sensitiveData": ["condition"],
                "trace": {"capture": {"inputs": "declared"}}
            },
            "nodes": [
                {
                    "id": "reserve",
                    "operation": "core.mapping",
                    "input": {"reservation": "held"},
                    "compensateWith": "release",
                    "trace": {
                        "input": {"fields": ["reservation"]},
                        "output": {"fields": ["reservation"]}
                    }
                },
                {
                    "id": "charge",
                    "operation": "core.assert",
                    "input": {"condition": {"$eq": [1, 2]}},
                    "trace": {"input": {"fields": ["condition"]}},
                    "retries": {
                        "maxAttempts": 3,
                        "backoffMs": 1,
                        "maxBackoffMs": 1,
                        "onMaxAttempts": "fail"
                    }
                },
                {
                    "id": "ship",
                    "operation": "core.mapping",
                    "input": {"shipped": true}
                },
                {
                    "id": "release",
                    "operation": "core.mapping",
                    "input": {"reservation": "released"}
                }
            ],
            "edges": [
                {"from": "reserve", "to": "charge"},
                {"from": "charge", "to": "ship"}
            ]
        }))
        .expect("workflow JSON");
        let validation = host
            .validate_graph_workflow(
                context(),
                pb::ValidateGraphWorkflowRequest {
                    scope: Some(scope()),
                    request_id: "execution-diagnosis-baseline-validation".into(),
                    document_json: workflow.clone(),
                },
            )
            .await
            .expect("validate diagnosis workflow");
        assert!(validation.valid, "{:?}", validation.diagnostics);
        let result_host = Arc::clone(&host);
        let result_execution_id = execution_id.to_owned();
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: result_execution_id,
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });

        // Act
        host.start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: true,
                include_node_outputs: true,
                scope: Some(scope()),
                request_id: "execution-diagnosis-baseline-start".into(),
                workflow_json: workflow,
                input_json: br#"{}"#.to_vec(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                execution_id: execution_id.into(),
                run_id: "run-0".into(),
                ..Default::default()
            },
        )
        .await
        .expect("start diagnosis workflow");
        let terminal = TimeTimeout(Duration::from_secs(15), result_task)
            .await
            .expect("terminal result deadline")
            .expect("terminal result task")
            .expect("terminal workflow result");
        let execution = ExecutionRef::new(execution_id, "run-0").expect("execution ref");
        let detail = host
            .get_execution(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                execution.clone(),
            )
            .await
            .expect("retained execution view");
        let view: Value = serde_json::from_slice(&detail.redacted_view_json).expect("view JSON");
        let trace: Value = serde_json::from_str(&terminal.trace_json).expect("trace JSON");
        let control_trace = host
            .get_execution_trace(
                context(),
                pb::GetExecutionTraceRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id: execution_id.into(),
                        run_id: "run-0".into(),
                    }),
                },
            )
            .await
            .expect("trace RPC");
        let capture = host
            .set_capture(
                context(),
                pb::SetCaptureRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id: execution_id.into(),
                        run_id: "run-0".into(),
                    }),
                    outputs_enabled: false,
                    expected_revision: detail.summary.as_ref().expect("summary").revision,
                    command_id: "diagnosis-disable-capture".into(),
                },
            )
            .await
            .expect("SetCapture RPC");
        let timeline = view["timeline"].as_array().expect("timeline array");
        let snapshots = json!({
            "result": {
                "status": terminal.status,
                "errorMessage": terminal.error_message,
                "errorEnvelope": serde_json::from_slice::<Value>(&terminal.error_envelope_json)
                    .unwrap_or(Value::Null),
                "resultJson": serde_json::from_slice::<Value>(&terminal.result_json)
                    .unwrap_or(Value::Null),
            },
            "timeline": timeline,
            "trace": trace,
            "execution": view,
        });

        // Assert
        assert_eq!(snapshots["result"]["status"], "compensated");
        assert_eq!(
            snapshots["result"]["errorMessage"],
            "workflow reached a terminal state without a node failure"
        );
        assert_eq!(
            snapshots["result"]["errorEnvelope"]["code"],
            "WORKFLOW_TERMINATED"
        );
        assert_eq!(snapshots["result"]["resultJson"], Value::Null);
        assert!(!snapshots.to_string().contains("trace-secret-token"));
        assert_eq!(snapshots["execution"]["nodes"]["charge"]["attempts"], 3);
        assert_eq!(snapshots["execution"]["nodes"]["ship"]["status"], "skipped");
        assert_eq!(
            snapshots["execution"]["nodes"]["reserve"]["status"],
            "compensated"
        );
        assert_eq!(
            snapshots["execution"]["nodes"]["release"]["status"],
            "succeeded"
        );
        assert_eq!(snapshots["trace"]["nodes"][0]["nodeId"], "charge");
        assert_eq!(
            snapshots["trace"]["nodes"][0]["attempts"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            snapshots["trace"]["nodes"][0]["attempts"][0]["errorCode"],
            "NODE_FAILED"
        );
        assert_eq!(
            snapshots["trace"]["nodes"][0]["attempts"][0]["errorPhase"],
            "node_run"
        );
        assert_eq!(
            snapshots["trace"]["nodes"][0]["attempts"][0]["retryable"],
            true
        );
        assert_eq!(
            snapshots["trace"]["nodes"][0]["attempts"][0]["retryDecision"],
            "retry"
        );
        assert_eq!(
            snapshots["trace"]["nodes"][0]["attempts"][0]["inputCaptureStatus"],
            "projected"
        );
        assert_eq!(
            snapshots["trace"]["nodes"][0]["attempts"][0]["input"]["condition"],
            "••••"
        );
        assert_eq!(snapshots["trace"]["nodes"][2]["nodeId"], "reserve");
        assert_eq!(
            snapshots["trace"]["nodes"][2]["attempts"][0]["inputCaptureStatus"],
            "projected"
        );
        assert_eq!(
            snapshots["trace"]["nodes"][2]["attempts"][0]["input"],
            json!({"reservation": "held"})
        );
        assert_eq!(
            snapshots["trace"]["nodes"][2]["outputCaptureStatus"],
            "projected"
        );
        assert_eq!(
            snapshots["trace"]["nodes"][2]["outputs"],
            json!({"reservation": "held"})
        );
        assert_eq!(
            snapshots["trace"]["nodes"][0]["attempts"][2]["retryDecision"],
            "exhausted"
        );
        assert!(
            snapshots["trace"]["nodes"][0]["attempts"][0]["errorId"]
                .as_str()
                .is_some_and(|error_id| error_id.starts_with("err_"))
        );
        assert_eq!(snapshots["trace"]["nodes"][2]["nodeId"], "reserve");
        assert_eq!(snapshots["trace"]["nodes"][2]["status"], "compensated");
        assert_eq!(snapshots["trace"]["nodes"][2]["compensatedBy"], "release");
        assert_eq!(snapshots["trace"]["nodes"][1]["compensates"], "reserve");
        assert_eq!(
            snapshots["trace"]["nodes"][3]["skipReason"]["kind"],
            "unreachable"
        );
        assert!(timeline.iter().any(|entry| entry["kind"] == "node_skipped"));
        assert!(
            timeline
                .iter()
                .any(|entry| entry["kind"] == "node_compensated")
        );
        assert_eq!(
            serde_json::from_str::<Value>(&control_trace.trace_json).expect("trace RPC JSON"),
            snapshots["trace"]
        );
        assert!(!capture.outputs_enabled);
        assert!(capture.revision > detail.summary.as_ref().expect("summary").revision);

        host.shutdown(Duration::from_secs(2))
            .await
            .expect("shutdown diagnosis host");
    });
}

#[test]
fn explain_readiness_rpc_reports_pending_upstream_status() {
    run_with_large_stack(|| async {
        let host = build_control_durable_test_host().await;
        let workflow_id = "readiness-query";
        let document = serde_json::to_vec(&json!({
            "apiVersion": "1.0.0",
            "workflow": { "id": workflow_id, "entry": ["wait"] },
            "nodes": [
                {
                    "id": "wait",
                    "operation": "wait_event",
                    "input": {
                        "eventName": "readiness.wait",
                        "correlationKey": "readiness-query",
                        "timeoutMs": 30000
                    }
                },
                { "id": "confirm", "operation": "core.mapping", "input": {} }
            ],
            "edges": [{ "from": "wait", "to": "confirm" }],
            "eventCatalog": {
                "revision": "1",
                "events": {
                    "readiness.wait": {
                        "name": "readiness.wait",
                        "schema": { "type": "object" }
                    }
                }
            }
        }))
        .expect("workflow document");
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "readiness-query-register".into(),
                idempotency_key: "readiness-query-register".into(),
                workflow_id: workflow_id.into(),
                workflow_version: "1.0.0".into(),
                digest: document_digest(&document),
                document_json: document,
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("register readiness workflow");
        let execution = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: false,
                    scope: Some(scope()),
                    request_id: "readiness-query-start".into(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    input_json: br#"{}"#.to_vec(),
                    registered_workflow_id: workflow_id.into(),
                    registered_workflow_version: "1.0.0".into(),
                    execution_id: "readiness-query-execution".into(),
                    run_id: "run-0".into(),
                    ..Default::default()
                },
            )
            .await
            .expect("start readiness workflow")
            .execution
            .expect("execution reference");
        let execution_ref =
            ExecutionRef::new(&execution.execution_id, &execution.run_id).expect("execution ref");
        ControlProbe::waits_for_waiting_node(&host, &execution_ref, "wait").await;

        let response = host
            .explain_readiness(
                context(),
                pb::ExplainReadinessRequest {
                    scope: Some(scope()),
                    execution: Some(execution),
                    node_id: "confirm".into(),
                },
            )
            .await
            .expect("ExplainReadiness RPC");
        let explanation: Value =
            serde_json::from_str(&response.readiness_json).expect("readiness JSON");

        assert_eq!(explanation["nodes"][0]["node"], "confirm");
        assert_eq!(explanation["nodes"][0]["ready"], false);
        assert_eq!(explanation["nodes"][0]["terms"]["upstream"], "wait");
        assert_eq!(explanation["nodes"][0]["terms"]["on"], "succeeded");
        assert_eq!(
            explanation["nodes"][0]["terms"]["upstreamStatus"],
            "waiting"
        );
        let all_pending = host
            .explain_readiness(
                context(),
                pb::ExplainReadinessRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id: execution_ref.execution_id.to_string(),
                        run_id: execution_ref.run_id.to_string(),
                    }),
                    node_id: String::new(),
                },
            )
            .await
            .expect("ExplainReadiness all pending RPC");
        let all_pending: Value =
            serde_json::from_str(&all_pending.readiness_json).expect("readiness JSON");
        assert_eq!(all_pending["nodes"].as_array().unwrap().len(), 1);
        assert!(all_pending["nodes"].as_array().unwrap().iter().any(|node| {
            node["node"] == "confirm" && node["terms"]["upstreamStatus"] == "waiting"
        }));
        host.shutdown(Duration::from_secs(2))
            .await
            .expect("shutdown readiness host");
    });
}

#[test]
fn stateless_and_in_process_profiles_deliver_equivalent_control_results() {
    run_with_large_stack(|| async {
        for (action_name, action, expected_status) in [
            ("cancel", RemoteControlAction::Cancel, "cancelled"),
            ("terminate", RemoteControlAction::Terminate, "failed"),
        ] {
            let mut observations = Vec::new();
            let mut profiles = vec![("stateless", authorized_stateless_test_host())];
            profiles.push(("in-process", build_control_durable_test_host().await));
            for (profile, host) in profiles {
                // Arrange
                let workflow_id = format!("profile-{profile}-{action_name}-workflow");
                let execution_id = format!("profile-{profile}-{action_name}-execution");
                let document = serde_json::to_vec(&serde_json::json!({
                    "apiVersion": "1.0.0",
                    "workflow": { "id": workflow_id, "entry": ["wait"] },
                    "nodes": [{
                        "id": "wait",
                        "operation": "wait_event",
                        "input": {
                            "eventName": "profile.control.wait",
                            "correlationKey": execution_id,
                            "timeoutMs": 30_000
                        }
                    }],
                    "eventCatalog": {
                        "revision": "1",
                        "events": {
                            "profile.control.wait": {
                                "name": "profile.control.wait",
                                "schema": { "type": "object" }
                            }
                        }
                    }
                }))
                .expect("workflow document");
                host.register_graph_workflow(
                    context(),
                    pb::RegisterGraphWorkflowRequest {
                        scope: Some(scope()),
                        request_id: format!("{profile}-{action_name}-register"),
                        idempotency_key: format!("{profile}-{action_name}-register"),
                        workflow_id: workflow_id.clone(),
                        workflow_version: "1.0.0".into(),
                        digest: document_digest(&document),
                        document_json: document,
                        source_ref_json: Vec::new(),
                        event_catalog_digest: String::new(),
                        migration_map_json: Vec::new(),
                    },
                )
                .await
                .expect("register workflow");
                let result_host = Arc::clone(&host);
                let result_execution_id = execution_id.clone();
                let result_task = tokio::spawn(async move {
                    result_host
                        .take_execution_result(
                            context(),
                            pb::TakeExecutionResultRequest {
                                scope: Some(scope()),
                                execution: Some(pb::ExecutionRef {
                                    execution_id: result_execution_id,
                                    run_id: "run-0".into(),
                                }),
                            },
                        )
                        .await
                });

                // Act
                host.start_execution(
                    context(),
                    pb::StartExecutionRequest {
                        timeout_ms: None,
                        collect_result: true,
                        scope: Some(scope()),
                        request_id: format!("{profile}-{action_name}-start"),
                        workflow_json: Vec::new(),
                        input_json: br#"{}"#.to_vec(),
                        feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                        feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                        execution_id: execution_id.clone(),
                        run_id: "run-0".into(),
                        registered_workflow_id: workflow_id,
                        registered_workflow_version: "1.0.0".into(),
                        registered_workflow_version_tag: String::new(),
                        ..Default::default()
                    },
                )
                .await
                .expect("start waiting workflow");
                let execution = ExecutionRef::new(&execution_id, "run-0").expect("execution");
                let control_scope = ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                };
                let mut last_execution_state = String::new();
                let running = TimeTimeout(TimeDuration::from_secs(5), async {
                    loop {
                        let detail = host
                            .get_execution(context(), control_scope.clone(), execution.clone())
                            .await
                            .unwrap_or_else(|error| {
                                panic!("{profile} active execution: {error:?}")
                            });
                        let view = serde_json::from_slice::<Value>(&detail.redacted_view_json)
                            .unwrap_or(Value::Null);
                        last_execution_state = format!(
                            "summary={:?}, statuses={:?}, subscriptions={:?}",
                            detail
                                .summary
                                .as_ref()
                                .map(|summary| (&summary.status, summary.revision)),
                            view.pointer("/state/statuses"),
                            view.pointer("/state/subscriptions"),
                        );
                        if detail
                            .summary
                            .as_ref()
                            .is_some_and(|summary| summary.status == "running")
                            && serde_json::from_slice::<Value>(&detail.redacted_view_json)
                                .ok()
                                .and_then(|view| {
                                    view.pointer("/state/statuses/wait")
                                        .and_then(Value::as_str)
                                        .map(str::to_owned)
                                })
                                .as_deref()
                                == Some("waiting")
                        {
                            break detail;
                        }
                        Settle::turns(1).await;
                    }
                })
                .await
                .unwrap_or_else(|_| {
                    panic!("{profile} workflow did not reach waiting state: {last_execution_state}")
                });
                host.submit_control(
                    context(),
                    ExecutionControlRequest {
                        scope: control_scope.clone(),
                        execution: execution.clone(),
                        command_id: format!("{profile}-{action_name}-command"),
                        expected_revision: running.summary.expect("running summary").revision,
                        reason: format!("test {action_name}"),
                        action: action.clone(),
                    },
                )
                .await
                .expect("terminal control command");
                let terminal = TimeTimeout(TimeDuration::from_secs(5), result_task)
                    .await
                    .expect("terminal result deadline")
                    .expect("terminal result task")
                    .expect("terminal result delivery");
                let trace: Value = serde_json::from_str(&terminal.trace_json).expect("trace JSON");
                let trace_projection = serde_json::json!({
                    "nodes": trace["nodes"].as_array().expect("trace nodes").iter().map(|node| {
                        serde_json::json!({
                            "nodeId": node["nodeId"],
                            "status": node["status"],
                            "attempts": node["attempts"].as_array().map_or(0, Vec::len),
                            "outputs": node["outputs"],
                        })
                    }).collect::<Vec<_>>(),
                    "edges": trace["edges"].as_array().expect("trace edges").iter().map(|edge| {
                        serde_json::json!({
                            "from": edge["fromNode"],
                            "to": edge["toNode"],
                            "on": edge["on"],
                        })
                    }).collect::<Vec<_>>(),
                });
                observations.push((
                    profile,
                    terminal.status,
                    terminal.error_message,
                    trace_projection,
                ));

                // Assert
                assert_eq!(
                    observations.last().expect("control observation").1,
                    expected_status
                );
                assert!(
                    host.get_execution(context(), control_scope.clone(), execution.clone())
                        .await
                        .is_ok(),
                    "terminal history remains queryable during its retention window"
                );
                host.shutdown(TimeDuration::from_secs(2))
                    .await
                    .expect("Host shutdown");
            }

            assert_eq!(observations[0].0, "stateless");
            for observation in observations.iter().skip(1) {
                assert_eq!(observations[0].1, observation.1);
                assert_eq!(observations[0].2, observation.2);
                assert_eq!(observations[0].3, observation.3);
            }
        }
    });
}

#[test]
fn stateless_cleanup_keeps_registered_definitions_reusable() {
    run_with_large_stack(|| async {
        // Arrange
        let host = authorized_stateless_test_host();
        let workflow_id = "reusable-after-purge";
        let document = serde_json::to_vec(&serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": workflow_id, "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "core.end",
                "input": {"reused": true}
            }]
        }))
        .expect("workflow document");
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "reusable-after-purge-register".into(),
                idempotency_key: "reusable-after-purge-register".into(),
                workflow_id: workflow_id.into(),
                workflow_version: "1.0.0".into(),
                digest: document_digest(&document),
                document_json: document,
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("register workflow");
        let mut outcomes = Vec::new();

        // Act
        for generation in 0..2 {
            let execution_id = format!("reusable-after-purge-{generation}");
            let result_execution_id = execution_id.clone();
            let result_host = Arc::clone(&host);
            let result_task = tokio::spawn(async move {
                result_host
                    .take_execution_result(
                        context(),
                        pb::TakeExecutionResultRequest {
                            scope: Some(scope()),
                            execution: Some(pb::ExecutionRef {
                                execution_id: result_execution_id,
                                run_id: "run-0".into(),
                            }),
                        },
                    )
                    .await
            });
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: true,
                    scope: Some(scope()),
                    request_id: format!("reusable-after-purge-start-{generation}"),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id,
                    run_id: "run-0".into(),
                    registered_workflow_id: workflow_id.into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    ..Default::default()
                },
            )
            .await
            .expect("start registered workflow after prior purge");
            let terminal = result_task
                .await
                .expect("result task")
                .expect("terminal result");
            outcomes.push((
                terminal.status,
                serde_json::from_slice::<Value>(&terminal.result_json).expect("result JSON"),
            ));
        }

        // Assert
        assert_eq!(outcomes[0], outcomes[1]);
        assert!(matches!(outcomes[0].0.as_str(), "succeeded" | "completed"));
        assert_eq!(outcomes[0].1, serde_json::json!({"reused": true}));
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown stateless host");
    });
}

#[test]
fn stateless_idempotency_deduplicates_active_runs_and_releases_keys_after_purge() {
    run_with_large_stack(|| async {
        // Arrange
        let (host, _store) = stateless_test_host();
        let workflow_id = "stateless-idempotency-lifecycle";
        let document = fixed_delay_document(workflow_id, 10_000);
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "stateless-idempotency-register".into(),
                idempotency_key: "stateless-idempotency-register".into(),
                workflow_id: workflow_id.into(),
                workflow_version: "1.0.0".into(),
                digest: document_digest(&document),
                document_json: document,
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("register workflow");
        let control_scope = ControlScope {
            organization: "test-org".into(),
            namespace: "test".into(),
            environment: "local".into(),
        };

        // Act
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: "stateless-idempotency-first-run".into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });
        let first = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: true,
                    scope: Some(scope()),
                    request_id: "stateless-idempotency-first".into(),
                    idempotency_key: "stateless-idempotency-key".into(),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "stateless-idempotency-first-run".into(),
                    run_id: "run-0".into(),
                    registered_workflow_id: workflow_id.into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    ..Default::default()
                },
            )
            .await
            .expect("start first generation");
        let first_execution_ref = first.execution.as_ref().expect("first execution");
        let first_execution = ExecutionRef::new(
            &first_execution_ref.execution_id,
            &first_execution_ref.run_id,
        )
        .expect("first execution ref");
        let running = TimeTimeout(TimeDuration::from_secs(5), async {
            loop {
                let detail = host
                    .get_execution(context(), control_scope.clone(), first_execution.clone())
                    .await
                    .expect("active execution");
                if detail
                    .summary
                    .as_ref()
                    .is_some_and(|summary| summary.status == "running")
                {
                    break detail;
                }
                Settle::turns(1).await;
            }
        })
        .await
        .expect("first generation entered running state");
        let active_duplicate = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "stateless-idempotency-active-duplicate".into(),
                    idempotency_key: "stateless-idempotency-key".into(),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "stateless-idempotency-duplicate-run".into(),
                    run_id: "run-0".into(),
                    registered_workflow_id: workflow_id.into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    ..Default::default()
                },
            )
            .await
            .expect("deduplicate active generation");
        assert_eq!(
            first
                .execution
                .as_ref()
                .expect("first execution")
                .execution_id,
            active_duplicate
                .execution
                .as_ref()
                .expect("deduplicated execution")
                .execution_id
        );
        assert!(
            host.get_execution(context(), control_scope.clone(), first_execution.clone())
                .await
                .is_ok()
        );
        host.submit_control(
            context(),
            ExecutionControlRequest {
                scope: control_scope.clone(),
                execution: first_execution.clone(),
                command_id: "stateless-idempotency-first-cancel".into(),
                expected_revision: running.summary.expect("running summary").revision,
                reason: "finish idempotency lifecycle test".into(),
                action: RemoteControlAction::Cancel,
            },
        )
        .await
        .expect("cancel first generation");
        let terminal = TimeTimeout(TimeDuration::from_secs(5), result_task)
            .await
            .expect("terminal result deadline")
            .expect("terminal result task")
            .expect("terminal cancellation result");
        assert_eq!(terminal.status, "cancelled");
        TimeTimeout(TimeDuration::from_secs(5), async {
            loop {
                if host
                    .get_execution(context(), control_scope.clone(), first_execution.clone())
                    .await
                    .is_err()
                {
                    break;
                }
                Settle::turns(1).await;
            }
        })
        .await
        .expect("first generation was purged");
        let next = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "stateless-idempotency-next".into(),
                    idempotency_key: "stateless-idempotency-key".into(),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "stateless-idempotency-next-run".into(),
                    run_id: "run-0".into(),
                    registered_workflow_id: workflow_id.into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    ..Default::default()
                },
            )
            .await
            .expect("reuse key after purge");

        // Assert
        assert_eq!(
            next.execution
                .as_ref()
                .expect("next generation execution")
                .execution_id,
            first_execution.execution_id.as_str()
        );
        assert!(
            host.get_execution(context(), control_scope, first_execution)
                .await
                .is_ok()
        );
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("stateless Host shutdown");
    });
}

#[test]
fn stateless_cleanup_failure_closes_readiness_and_blocks_new_starts() {
    run_with_parkable_workers(|| async {
        // Arrange
        let queue = VolatileJobQueue::new(32);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let (held, faults, mut retry_held) = HeldPurge::new();
        faults.arm_once(FaultBarrier::BeforeExecutionPurge);
        faults.arm_once_with_action(FaultBarrier::AfterExecutionPurge, FaultAction::Park);
        store.set_fault_injector(faults);
        let runtime_host = HostBuilder::in_memory_with(queue, store.clone())
            .limits(LimitSet {
                terminal_execution_retention_ms: 1,
                ..LimitSet::default()
            })
            .build()
            .expect("in-memory host with an injected test store");
        let runtime = FlektorRuntime::from_host(runtime_host).expect("runtime");
        let host =
            EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("embedded host");
        configure_test_scope(&host);
        let execution_id = "cleanup-retry";
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: execution_id.into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });

        // Act
        let started = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: true,
                    scope: Some(scope()),
                    request_id: "cleanup-retry-start".into(),
                    workflow_json: document_with_id("cleanup-retry-workflow"),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: execution_id.into(),
                    run_id: "run-0".into(),
                    ..Default::default()
                },
            )
            .await
            .expect("start workflow");
        let started_execution = started.execution.expect("execution reference");
        let started_detail = host
            .get_execution(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                ExecutionRef::new(&started_execution.execution_id, &started_execution.run_id)
                    .expect("execution ref"),
            )
            .await
            .expect("execution visible after start");
        assert!(started_detail.summary.is_some());
        let terminal = match TimeTimeout(TimeDuration::from_secs(5), result_task).await {
            Ok(joined) => joined.expect("result task").expect("terminal result"),
            Err(_) => {
                let detail = host
                    .get_execution(
                        context(),
                        ControlScope {
                            organization: "test-org".into(),
                            namespace: "test".into(),
                            environment: "local".into(),
                        },
                        ExecutionRef::new(execution_id, "run-0").expect("execution ref"),
                    )
                    .await;
                panic!("terminal result deadline; execution state: {detail:?}");
            }
        };
        HeldPurge::reached(&mut retry_held).await;
        let second_start = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "cleanup-retry-next".into(),
                    workflow_json: document_with_id("cleanup-retry-next-workflow"),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "cleanup-retry-next".into(),
                    run_id: "run-0".into(),
                    ..Default::default()
                },
            )
            .await
            .expect_err("pending cleanup must gate new starts");
        let during_cleanup = host
            .info(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
            )
            .await
            .expect("readiness during cleanup");
        held.release();
        let after_cleanup = TimeTimeout(TimeDuration::from_secs(2), async {
            loop {
                let info = host
                    .info(
                        context(),
                        ControlScope {
                            organization: "test-org".into(),
                            namespace: "test".into(),
                            environment: "local".into(),
                        },
                    )
                    .await
                    .expect("readiness during cleanup retry");
                let cleanup_pending = info.descriptor.as_ref().is_some_and(|descriptor| {
                    descriptor.diagnostics.iter().any(|diagnostic| {
                        diagnostic.starts_with("stateless_execution_cleanup_pending:")
                    })
                });
                if !cleanup_pending {
                    break info;
                }
                Settle::turns(1).await;
            }
        })
        .await
        .expect("cleanup retry eventually clears readiness");

        // Assert
        assert!(matches!(
            terminal.status.as_str(),
            "succeeded" | "completed"
        ));
        assert_eq!(second_start.code, ControlErrorCode::Unavailable);
        let during_descriptor = during_cleanup.descriptor.expect("host descriptor");
        assert!(!during_descriptor.ready);
        assert!(
            during_descriptor
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.starts_with("stateless_execution_cleanup_pending:"))
        );
        let after_descriptor = after_cleanup.descriptor.expect("host descriptor");
        assert!(
            !after_descriptor.diagnostics.iter().any(|diagnostic| {
                diagnostic.starts_with("stateless_execution_cleanup_pending:")
            })
        );
        let purged = host
            .get_execution(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                ExecutionRef::new(execution_id, "run-0").expect("execution ref"),
            )
            .await;
        assert!(
            purged.is_err(),
            "terminal execution should be absent after cleanup"
        );
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown after cleanup");
    });
}

const PENDING_CLEANUP_START_MESSAGE: &str =
    "stateless execution cleanup is pending; new starts are temporarily unavailable";

struct PurgeParkProbe {
    reached: SyncMpscUnboundedSender<()>,
}

impl FaultParkObserver for PurgeParkProbe {
    fn reached(&self, _barrier: FaultBarrier) {
        let _ = self.reached.send(());
    }
}

struct HeldPurge(FaultInjector);

impl HeldPurge {
    fn new() -> (Self, FaultInjector, SyncMpscUnboundedReceiver<()>) {
        let (reached, receiver) = SyncMpscUnboundedChannel();
        let faults =
            FaultInjector::default().with_park_observer(Arc::new(PurgeParkProbe { reached }));
        (Self(faults.clone()), faults, receiver)
    }

    async fn reached(receiver: &mut SyncMpscUnboundedReceiver<()>) {
        TimeTimeout(TimeDuration::from_secs(5), receiver.recv())
            .await
            .expect("purge reaches the held barrier within the bound")
            .expect("park probe channel stays open");
    }

    fn release(&self) {
        self.0.release_parked();
    }
}

impl Drop for HeldPurge {
    fn drop(&mut self) {
        self.0.release_parked();
    }
}

fn run_with_parkable_workers<F, Fut, T>(factory: F) -> T
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = T>,
    T: Send + 'static,
{
    ThreadBuilder::new()
        .name("flektor-protocol-test-parkable".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = ClippyTokioRuntimeBuilder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()
                .expect("create parkable test runtime");
            runtime.block_on(factory())
        })
        .expect("spawn parkable test thread")
        .join()
        .expect("parkable test thread")
}

async fn start_purge_held_in_progress(
    execution_id: &'static str,
    idempotency_key: &'static str,
) -> (Arc<EmbeddedControlHost>, HeldPurge, TaskJoinHandle<()>) {
    let queue = VolatileJobQueue::new(32);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let (held, faults, mut reached_receiver) = HeldPurge::new();
    faults.arm_once_with_action(FaultBarrier::BeforeExecutionPurge, FaultAction::Park);
    store.set_fault_injector(faults);
    let runtime_host = HostBuilder::in_memory_with(queue, store)
        .limits(LimitSet {
            terminal_execution_retention_ms: 1,
            ..LimitSet::default()
        })
        .build()
        .expect("in-memory host with an injected test store");
    let runtime = FlektorRuntime::from_host(runtime_host).expect("runtime");
    let host = EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("embedded host");
    configure_test_scope(&host);
    let result_host = Arc::clone(&host);
    let keyless = execution_id.is_empty();
    let result_task = tokio::spawn(async move {
        if keyless {
            return;
        }
        let _ = result_host
            .take_execution_result(
                context(),
                pb::TakeExecutionResultRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id: execution_id.into(),
                        run_id: "run-0".into(),
                    }),
                },
            )
            .await;
    });
    host.start_execution(
        context(),
        pb::StartExecutionRequest {
            timeout_ms: None,
            collect_result: !keyless,
            scope: Some(scope()),
            request_id: format!("{execution_id}-start"),
            workflow_json: document_with_id("purge-in-progress-workflow"),
            input_json: br#"{}"#.to_vec(),
            feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            execution_id: execution_id.into(),
            run_id: if keyless {
                String::new()
            } else {
                "run-0".into()
            },
            idempotency_key: idempotency_key.into(),
            ..Default::default()
        },
    )
    .await
    .expect("start the execution whose purge is held");
    HeldPurge::reached(&mut reached_receiver).await;
    (host, held, result_task)
}

#[test]
fn stateless_cleanup_in_progress_does_not_block_other_starts() {
    run_with_parkable_workers(|| async {
        // Arrange
        let (host, held, result_task) = start_purge_held_in_progress("purge-held-first", "").await;

        // Act
        let other_start = TimeTimeout(
            TimeDuration::from_secs(5),
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "purge-held-other-start".into(),
                    workflow_json: document_with_id("purge-held-other-workflow"),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "purge-held-other".into(),
                    run_id: "run-0".into(),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("start within the bound");
        let info = host
            .info(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
            )
            .await
            .expect("readiness while a purge is in progress");
        held.release();

        // Assert
        assert!(
            other_start.is_ok(),
            "an in-progress purge that has not failed must not block other starts"
        );
        let descriptor = info.descriptor.expect("host descriptor");
        assert!(
            !descriptor
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.starts_with("stateless_execution_cleanup_pending:"))
        );
        let _ = TimeTimeout(TimeDuration::from_secs(5), result_task).await;
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown after the purge completes");
    });
}

#[test]
fn stateless_start_reusing_an_id_pending_purge_is_rejected() {
    run_with_parkable_workers(|| async {
        // Arrange
        let (host, held, result_task) = start_purge_held_in_progress("purge-held-reuse", "").await;

        // Act
        let reused = TimeTimeout(
            TimeDuration::from_secs(5),
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "purge-held-reuse-again".into(),
                    workflow_json: document_with_id("purge-held-reuse-workflow"),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "purge-held-reuse".into(),
                    run_id: "run-1".into(),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("start within the bound");
        held.release();

        // Assert
        let error = reused.expect_err("an id whose previous record is purging is rejected");
        assert_eq!(error.code, ControlErrorCode::Unavailable);
        assert_eq!(error.message, PENDING_CLEANUP_START_MESSAGE);
        let _ = TimeTimeout(TimeDuration::from_secs(5), result_task).await;
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown after the purge completes");
    });
}

#[test]
fn stateless_start_reusing_an_idempotency_key_pending_purge_is_rejected() {
    run_with_parkable_workers(|| async {
        // Arrange
        let (host, held, result_task) =
            start_purge_held_in_progress("purge-held-idempotent", "purge-held-idempotency-key")
                .await;

        // Act
        let reused = TimeTimeout(
            TimeDuration::from_secs(5),
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "purge-held-idempotent-again".into(),
                    workflow_json: document_with_id("purge-held-idempotent-workflow"),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "purge-held-idempotent-other".into(),
                    run_id: "run-0".into(),
                    idempotency_key: "purge-held-idempotency-key".into(),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("start within the bound");
        held.release();

        // Assert
        let error = reused.expect_err("an idempotent start is rejected while a purge is pending");
        assert_eq!(error.code, ControlErrorCode::Unavailable);
        assert_eq!(error.message, PENDING_CLEANUP_START_MESSAGE);
        let _ = TimeTimeout(TimeDuration::from_secs(5), result_task).await;
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown after the purge completes");
    });
}

#[test]
fn stateless_sdk_style_start_with_fresh_key_is_not_blocked_by_an_in_progress_purge() {
    run_with_parkable_workers(|| async {
        // Arrange
        let (host, held, result_task) =
            start_purge_held_in_progress("purge-held-idempotent", "purge-held-idempotency-key")
                .await;

        // Act
        let reused = TimeTimeout(
            TimeDuration::from_secs(5),
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "purge-held-idempotent-again".into(),
                    workflow_json: document_with_id("purge-held-idempotent-workflow"),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "purge-held-sdk-style".into(),
                    run_id: "run-0".into(),
                    idempotency_key: "purge-held-fresh-key".into(),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("start within the bound");
        held.release();

        // Assert
        assert!(
            reused.is_ok(),
            "a fresh idempotency key and execution id must not be blocked by an in-progress purge"
        );
        let _ = TimeTimeout(TimeDuration::from_secs(5), result_task).await;
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown after the purge completes");
    });
}

#[test]
fn stateless_keyless_start_pending_purge_is_rejected() {
    run_with_parkable_workers(|| async {
        // Arrange
        let (host, held, result_task) = start_purge_held_in_progress("", "").await;

        // Act
        let repeated = TimeTimeout(
            TimeDuration::from_secs(5),
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "purge-held-keyless-again".into(),
                    workflow_json: document_with_id("purge-in-progress-workflow"),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("start within the bound");
        held.release();

        // Assert
        let error = repeated.expect_err("a keyless start is rejected while a purge is pending");
        assert_eq!(error.code, ControlErrorCode::Unavailable);
        assert_eq!(error.message, PENDING_CLEANUP_START_MESSAGE);
        let _ = TimeTimeout(TimeDuration::from_secs(5), result_task).await;
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown after the purge completes");
    });
}

#[test]
fn stateless_terminal_monitor_retries_transient_load_failures_without_changing_outcome() {
    run_with_large_stack(|| async {
        // Arrange
        let (host, store) = stateless_test_host();
        let execution_id = "terminal-load-transient";
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: execution_id.into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });
        store.fail_execution_loads(
            ExecutionRef::new(execution_id, "run-0").expect("execution reference"),
            2,
        );
        let started = host
            .start_execution(
                context(),
                stateless_mapping_start_request(
                    "terminal-load-transient-workflow",
                    execution_id,
                    true,
                ),
            )
            .await
            .expect("start workflow");
        let _execution = started.execution.expect("execution reference");

        // Act
        let terminal = match TimeTimeout(TimeDuration::from_secs(5), result_task).await {
            Ok(joined) => joined
                .expect("result task")
                .expect("terminal result after transient read failures"),
            Err(_) => {
                let detail = host
                    .get_execution(
                        context(),
                        ControlScope {
                            organization: "test-org".into(),
                            namespace: "test".into(),
                            environment: "local".into(),
                        },
                        ExecutionRef::new("terminal-load-transient", "run-0")
                            .expect("execution reference"),
                    )
                    .await;
                panic!(
                    "terminal result deadline after {} injected read errors; execution: {detail:?}",
                    store.injected_load_failure_count()
                );
            }
        };

        // Assert
        assert!(matches!(
            terminal.status.as_str(),
            "succeeded" | "completed"
        ));
        assert_eq!(store.injected_load_failure_count(), 2);
        let readiness = host
            .info(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
            )
            .await
            .expect("readiness after recovered load failures");
        assert!(
            !readiness
                .descriptor
                .expect("descriptor")
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.starts_with("stateless_execution_cleanup_pending:"))
        );
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown after monitor recovery");
    });
}

#[test]
fn protocol_cleanup_discards_undispatched_deliveries_after_retention_eviction() {
    run_with_large_stack(|| async {
        // Arrange
        let (host, store) = stateless_test_host_with_retention(5_000, 1);
        let mut expected_pending = None;

        for index in 0..3 {
            let execution_id = format!("undispatched-cleanup-{index}");
            let result_host = Arc::clone(&host);
            let result_execution = execution_id.clone();
            let result_task = tokio::spawn(async move {
                result_host
                    .take_execution_result(
                        context(),
                        pb::TakeExecutionResultRequest {
                            scope: Some(scope()),
                            execution: Some(pb::ExecutionRef {
                                execution_id: result_execution,
                                run_id: "run-0".into(),
                            }),
                        },
                    )
                    .await
            });
            host.start_execution(
                context(),
                stateless_mapping_start_request(
                    "undispatched-cleanup-workflow",
                    &execution_id,
                    true,
                ),
            )
            .await
            .expect("start workflow");
            let terminal = TimeTimeout(Duration::from_secs(5), result_task)
                .await
                .expect("terminal result deadline")
                .expect("terminal result task")
                .expect("terminal result");
            assert!(matches!(
                terminal.status.as_str(),
                "succeeded" | "completed"
            ));

            let previous = expected_pending.unwrap_or_else(|| store.pending_outbox());
            assert!(previous > 0, "workflow must create event deliveries");
            TimeTimeout(Duration::from_secs(2), async {
                Settle::until_true(|| async { store.pending_outbox() <= previous }).await
            })
            .await
            .expect("evicted execution deliveries are cleaned");
            assert_eq!(store.pending_outbox(), previous);
            expected_pending = Some(previous);
        }

        host.shutdown(Duration::from_secs(2))
            .await
            .expect("stateless host shutdown");
    });
}

#[cfg(feature = "metrics")]
#[test]
fn stateless_terminal_monitor_bounds_load_failures_and_reports_low_cardinality_metric() {
    let recorder = Arc::new(HostCleanupRecorder::default());
    let test_recorder = Arc::clone(&recorder);
    run_with_large_stack_and_recorder(Arc::clone(&recorder), move || async move {
        // Arrange
        let (host, store) = stateless_test_host();
        let execution_id = "terminal-load-exhausted";
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: execution_id.into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });
        store.fail_execution_loads(
            ExecutionRef::new(execution_id, "run-0").expect("execution reference"),
            100,
        );
        let started = host
            .start_execution(
                context(),
                stateless_mapping_start_request(
                    "terminal-load-exhausted-workflow",
                    execution_id,
                    true,
                ),
            )
            .await
            .expect("start workflow");
        let _execution = started.execution.expect("execution reference");

        // Act
        let info = TimeTimeout(TimeDuration::from_secs(3), async {
            loop {
                let info = host
                    .info(
                        context(),
                        ControlScope {
                            organization: "test-org".into(),
                            namespace: "test".into(),
                            environment: "local".into(),
                        },
                    )
                    .await
                    .expect("readiness during terminal load failure");
                let pending = info.descriptor.as_ref().is_some_and(|descriptor| {
                    descriptor.diagnostics.iter().any(|diagnostic| {
                        diagnostic.starts_with("stateless_execution_cleanup_pending:")
                    })
                });
                if pending {
                    break info;
                }
                Settle::turns(1).await;
            }
        })
        .await
        .expect("bounded load retries must report readiness failure");
        let outcome_error = TimeTimeout(TimeDuration::from_secs(1), result_task)
            .await
            .expect("result subscription closes after bounded retries")
            .expect("result task")
            .expect_err("the host must not invent a terminal workflow outcome");
        let blocked_start = host
            .start_execution(
                context(),
                stateless_start_request(
                    "blocked-after-load-failure",
                    "blocked-after-load-failure",
                    1,
                    false,
                ),
            )
            .await
            .expect_err("new starts are gated after monitor exhaustion");

        // Assert
        assert_eq!(outcome_error.code, ControlErrorCode::Unavailable);
        assert_eq!(blocked_start.code, ControlErrorCode::Unavailable);
        assert!(!info.descriptor.expect("descriptor").ready);
        assert_eq!(store.injected_load_failure_count(), 5);
        assert_eq!(
            test_recorder.samples(),
            vec![(vec![("phase".into(), "load".into())], 1)]
        );
        let shutdown = host.shutdown(TimeDuration::from_secs(2)).await;
        assert!(
            shutdown
                .expect_err("pending cleanup must remain visible")
                .contains("stateless terminal cleanup still pending")
        );
    });
}

#[cfg(feature = "metrics")]
#[test]
fn stateless_terminal_monitor_bounds_purge_failures_after_delivering_outcome() {
    let recorder = Arc::new(HostCleanupRecorder::default());
    let test_recorder = Arc::clone(&recorder);
    run_with_large_stack_and_recorder(Arc::clone(&recorder), move || async move {
        // Arrange
        let (host, store) = stateless_test_host();
        let faults = FaultInjector::default();
        faults.arm(FaultBarrier::BeforeExecutionPurge, 100);
        store.set_fault_injector(faults);
        let execution_id = "terminal-purge-exhausted";
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: execution_id.into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });

        // Act
        let started = host
            .start_execution(
                context(),
                stateless_mapping_start_request(
                    "terminal-purge-exhausted-workflow",
                    execution_id,
                    true,
                ),
            )
            .await
            .expect("start workflow");
        let terminal = TimeTimeout(TimeDuration::from_secs(5), result_task)
            .await
            .expect("terminal result deadline")
            .expect("result task")
            .expect("terminal result must be delivered before purge retries");
        TimeTimeout(TimeDuration::from_secs(3), async {
            loop {
                let exhausted = test_recorder.samples().iter().any(|(labels, value)| {
                    labels == &vec![("phase".into(), "purge".into())] && *value == 1
                });
                if exhausted {
                    break;
                }
                Settle::turns(1).await;
            }
        })
        .await
        .expect("bounded purge retries must emit one failure metric");
        let info = host
            .info(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
            )
            .await
            .expect("readiness after bounded purge retries");
        let retained = host
            .get_execution(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                ExecutionRef::new(
                    &started.execution.expect("execution reference").execution_id,
                    "run-0",
                )
                .expect("execution reference"),
            )
            .await
            .expect("failed purge retains the terminal record");

        // Assert
        assert!(matches!(
            terminal.status.as_str(),
            "succeeded" | "completed"
        ));
        assert!(!info.descriptor.expect("descriptor").ready);
        assert!(retained.summary.is_some());
        assert_eq!(
            test_recorder.samples(),
            vec![(vec![("phase".into(), "purge".into())], 1)]
        );
        let shutdown = host.shutdown(TimeDuration::from_secs(2)).await;
        assert!(
            shutdown
                .expect_err("pending purge must remain visible")
                .contains("stateless terminal cleanup still pending")
        );
    });
}

#[test]
fn stateless_terminal_monitor_shutdown_cancels_and_joins_active_task() {
    run_with_large_stack(|| async {
        // Arrange
        let (host, store) = stateless_test_host();
        let execution_id = "terminal-monitor-shutdown";
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: execution_id.into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });
        store.fail_execution_loads(
            ExecutionRef::new(execution_id, "run-0").expect("execution reference"),
            1,
        );
        let started = host
            .start_execution(
                context(),
                stateless_mapping_start_request(
                    "terminal-monitor-shutdown-workflow",
                    "terminal-monitor-shutdown",
                    true,
                ),
            )
            .await
            .expect("start terminal workflow");
        let _execution = started.execution.expect("execution reference");
        TimeTimeout(TimeDuration::from_secs(1), async {
            while store.injected_load_failure_count() == 0 {
                Settle::turns(1).await;
            }
        })
        .await
        .expect("monitor reaches its cancellable retry wait");

        // Act
        let shutdown = host.shutdown(TimeDuration::from_secs(2)).await;

        // Assert
        shutdown.expect("shutdown cancels and joins the active monitor");
        assert_eq!(
            result_task
                .await
                .expect("result task")
                .expect_err("shutdown closes an undelivered result subscription")
                .code,
            ControlErrorCode::Unavailable
        );
    });
}

#[test]
fn stateless_cancel_and_terminate_results_remain_queryable_after_delivery() {
    run_with_large_stack(|| async {
        for (action_name, action, expected_status) in [
            ("cancel", RemoteControlAction::Cancel, "cancelled"),
            ("terminate", RemoteControlAction::Terminate, "failed"),
        ] {
            // Arrange
            let host = authorized_stateless_test_host();
            let workflow_id = format!("stateless-{action_name}-workflow");
            let execution_id = format!("stateless-{action_name}-execution");
            let document = serde_json::to_vec(&serde_json::json!({
                "apiVersion": "1.0.0",
                "workflow": { "id": workflow_id, "entry": ["wait"] },
                "nodes": [{
                    "id": "wait",
                    "operation": "wait_event",
                    "input": {
                        "eventName": "cleanup.wait",
                        "correlationKey": execution_id,
                        "timeoutMs": 30_000
                    }
                }],
                "eventCatalog": {
                    "revision": "1",
                    "events": {
                        "cleanup.wait": {
                            "name": "cleanup.wait",
                            "schema": { "type": "object" }
                        }
                    }
                }
            }))
            .expect("workflow document");
            let digest = document_digest(&document);
            host.register_graph_workflow(
                context(),
                pb::RegisterGraphWorkflowRequest {
                    scope: Some(scope()),
                    request_id: format!("{action_name}-register"),
                    idempotency_key: format!("{action_name}-register"),
                    workflow_id: workflow_id.clone(),
                    workflow_version: "1.0.0".into(),
                    document_json: document,
                    digest,
                    source_ref_json: Vec::new(),
                    event_catalog_digest: String::new(),
                    migration_map_json: Vec::new(),
                },
            )
            .await
            .expect("register workflow");
            let result_execution_id = execution_id.clone();
            let result_host = Arc::clone(&host);
            let result_task = tokio::spawn(async move {
                result_host
                    .take_execution_result(
                        context(),
                        pb::TakeExecutionResultRequest {
                            scope: Some(scope()),
                            execution: Some(pb::ExecutionRef {
                                execution_id: result_execution_id,
                                run_id: "run-0".into(),
                            }),
                        },
                    )
                    .await
            });
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: true,
                    scope: Some(scope()),
                    request_id: format!("{action_name}-start"),
                    workflow_json: Vec::new(),
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: execution_id.clone(),
                    run_id: "run-0".into(),
                    registered_workflow_id: workflow_id,
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    ..Default::default()
                },
            )
            .await
            .expect("start workflow");
            let execution = ExecutionRef::new(&execution_id, "run-0").expect("execution ref");
            let control_scope = ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            };
            let running = TimeTimeout(TimeDuration::from_secs(5), async {
                loop {
                    let detail = host
                        .get_execution(context(), control_scope.clone(), execution.clone())
                        .await
                        .expect("active execution");
                    if detail
                        .summary
                        .as_ref()
                        .is_some_and(|summary| summary.status == "running")
                    {
                        break detail;
                    }
                    Settle::turns(1).await;
                }
            })
            .await
            .expect("workflow entered running state");
            let revision = running.summary.expect("running summary").revision;

            // Act
            host.submit_control(
                context(),
                ExecutionControlRequest {
                    scope: control_scope.clone(),
                    execution: execution.clone(),
                    command_id: format!("{action_name}-command"),
                    expected_revision: revision,
                    reason: format!("test {action_name}"),
                    action,
                },
            )
            .await
            .expect("terminal control command");
            let result = match TimeTimeout(TimeDuration::from_secs(5), result_task).await {
                Ok(joined) => joined
                    .expect("result task")
                    .expect("terminal result delivery"),
                Err(_) => {
                    let current = host
                        .get_execution(context(), control_scope.clone(), execution.clone())
                        .await;
                    let status = current
                        .as_ref()
                        .ok()
                        .and_then(|detail| detail.summary.as_ref())
                        .map(|summary| summary.status.clone());
                    let error = current.as_ref().err().map(|error| error.code.clone());
                    panic!(
                        "terminal result timed out for {action_name}; status={status:?}; error={error:?}"
                    );
                }
            };
            assert!(
                host.get_execution(context(), control_scope.clone(), execution.clone())
                    .await
                    .is_ok(),
                "terminal history remains queryable during its retention window"
            );

            // Assert
            assert_eq!(result.status, expected_status);
            host.shutdown(TimeDuration::from_secs(2))
                .await
                .expect("stateless Host shutdown");
        }
    });
}

#[test]
fn ephemeral_execution_keeps_running_after_result_subscriber_disconnects() {
    run_with_large_stack(|| async {
        // Arrange
        let host = authorized_stateless_test_host();
        let result_host = Arc::clone(&host);
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(
                    context(),
                    pb::TakeExecutionResultRequest {
                        scope: Some(scope()),
                        execution: Some(pb::ExecutionRef {
                            execution_id: "disconnected-result".into(),
                            run_id: "run-0".into(),
                        }),
                    },
                )
                .await
        });
        Settle::turns(1).await;
        result_task.abort();

        let document = fixed_delay_document("disconnected-result-workflow", 30);
        let started_at = TimeInstant::now();

        // Act
        host.start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: true,
                include_node_outputs: false,
                scope: Some(scope()),
                request_id: "disconnected-result-start".into(),
                workflow_json: document,
                input_json: br#"{}"#.to_vec(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                execution_id: "disconnected-result".into(),
                run_id: "run-0".into(),
                ..Default::default()
            },
        )
        .await
        .expect("start continues after result subscriber disconnects");

        let deadline = TimeInstant::now() + TimeDuration::from_secs(5);
        let terminal_status = loop {
            match host
                .get_execution(
                    context(),
                    ControlScope {
                        organization: "test-org".into(),
                        namespace: scope().project,
                        environment: scope().environment,
                    },
                    ExecutionRef::new("disconnected-result", "run-0").expect("execution ref"),
                )
                .await
            {
                Ok(detail) => {
                    if let Some(summary) = detail.summary.filter(|summary| {
                        matches!(
                            summary.status.as_str(),
                            "succeeded" | "completed" | "failed"
                        )
                    }) {
                        break summary.status;
                    }
                    assert!(TimeInstant::now() < deadline);
                    Settle::turns(1).await;
                }
                Err(error) if error.code == ControlErrorCode::NotFound => {
                    panic!("execution was purged before the retention window elapsed")
                }
                Err(error) => panic!("unexpected execution lookup error: {error}"),
            }
        };

        // Assert
        assert!(started_at.elapsed() >= TimeDuration::from_millis(30));
        assert_eq!(terminal_status, "succeeded");
    });
}

#[test]
fn ephemeral_active_execution_is_not_recovered_by_a_new_host() {
    run_with_large_stack(|| async {
        let host = authorized_stateless_test_host();
        let document = fixed_delay_document("before-restart", 10000);
        let started = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: false,
                    include_node_outputs: false,
                    scope: Some(scope()),
                    request_id: "before-restart-start".into(),
                    workflow_json: document,
                    input_json: br#"{}"#.to_vec(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    execution_id: "before-restart".into(),
                    run_id: "run-0".into(),
                    ..Default::default()
                },
            )
            .await
            .expect("start in-memory delayed workflow");
        let execution = started.execution.expect("execution reference");
        let control_scope = ControlScope {
            organization: "test-org".into(),
            namespace: scope().project,
            environment: scope().environment,
        };
        let execution_ref =
            ExecutionRef::new(execution.execution_id, execution.run_id).expect("execution ref");
        assert!(
            host.get_execution(context(), control_scope.clone(), execution_ref.clone())
                .await
                .is_ok()
        );

        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("stop first host");
        drop(host);

        let restarted = authorized_stateless_test_host();
        let missing = restarted
            .get_execution(context(), control_scope, execution_ref)
            .await
            .expect_err("in-memory execution is not recovered by a new host");
        assert_eq!(missing.code, ControlErrorCode::NotFound);
    });
}

#[test]
fn embedded_host_computes_a_graph_digest_when_the_request_omits_it() {
    run_with_large_stack(embedded_host_computes_a_graph_digest_when_the_request_omits_it_inner);
}

async fn embedded_host_computes_a_graph_digest_when_the_request_omits_it_inner() {
    let host = authorized_stateless_test_host();
    let registered = host
        .register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "register-without-digest".into(),
                idempotency_key: "register-without-digest".into(),
                workflow_id: "embedded".into(),
                workflow_version: "1.0.0".into(),
                document_json: document(),
                digest: String::new(),
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("registration");

    assert_eq!(registered.digest, document_digest(&document()));
    assert!(!registered.duplicate);
}

#[test]
fn embedded_host_deduplicates_published_events_by_scope_and_event_id() {
    run_with_large_stack(embedded_host_deduplicates_published_events_by_scope_and_event_id_inner);
}

async fn embedded_host_deduplicates_published_events_by_scope_and_event_id_inner() {
    // Arrange
    let host = authorized_stateless_test_host();
    let request = pb::PublishEventRequest {
        scope: Some(scope()),
        event_id: "event-1".into(),
        event_name: "orders.created".into(),
        correlation_key: "order-1".into(),
        payload_json: br#"{"order":1}"#.to_vec(),
        occurred_at: String::new(),
    };

    // Act
    let first = host
        .publish_event(context(), request.clone())
        .await
        .expect("first publish");
    let second = host
        .publish_event(context(), request)
        .await
        .expect("duplicate publish");

    // Assert
    assert!(!first.duplicate);
    assert!(second.duplicate);
    assert_eq!(first.event_id, second.event_id);
}

#[test]
fn embedded_host_returns_engine_owned_validation_diagnostics() {
    run_with_large_stack(embedded_host_returns_engine_owned_validation_diagnostics_inner);
}

async fn embedded_host_returns_engine_owned_validation_diagnostics_inner() {
    let host = authorized_stateless_test_host();
    let report = host
        .validate_graph_workflow(
            context(),
            pb::ValidateGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "validate-1".into(),
                document_json: document(),
            },
        )
        .await
        .expect("validation report");
    assert!(report.valid);
    assert!(!report.structural_only);

    let invalid = host
        .validate_graph_workflow(
            context(),
            pb::ValidateGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "validate-2".into(),
                document_json:
                    br#"{"apiVersion":"1.0.0","workflow":{"id":"bad","entry":[]},"nodes":[]}"#
                        .to_vec(),
            },
        )
        .await
        .expect("invalid report");
    assert!(!invalid.valid);
    assert!(
        invalid
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.source == "engine")
    );
}

#[test]
fn embedded_host_preserves_explicit_execution_reference() {
    run_with_large_stack(embedded_host_preserves_explicit_execution_reference_inner);
}

#[test]
fn embedded_control_host_exposes_read_and_control_contracts() {
    run_with_large_stack(embedded_control_host_exposes_read_and_control_contracts_inner);
}

#[test]
fn failed_non_atomic_control_releases_its_claim_for_a_retry() {
    run_with_large_stack(|| async {
        // Arrange
        let (host, _store) = build_control_durable_test_host_with_store().await;
        let workflow_id = "failed-queue-control";
        let execution_id = "failed-queue-control-execution";
        let document = fixed_delay_document(workflow_id, 30_000);
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "failed-queue-control-register".into(),
                idempotency_key: "failed-queue-control-register".into(),
                workflow_id: workflow_id.into(),
                workflow_version: "1.0.0".into(),
                digest: document_digest(&document),
                document_json: document,
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("register delayed workflow");
        let started = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "failed-queue-control-start".into(),
                    registered_workflow_id: workflow_id.into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    input_json: br#"{}"#.to_vec(),
                    execution_id: execution_id.into(),
                    run_id: "run-0".into(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    ..Default::default()
                },
            )
            .await
            .expect("start delayed workflow");
        let execution = ExecutionRef::new(
            &started.execution.expect("execution reference").execution_id,
            "run-0",
        )
        .expect("execution");
        let detail = host
            .get_execution(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                execution.clone(),
            )
            .await
            .expect("read execution revision");
        let revision = detail.summary.expect("execution summary").revision;
        let request = ExecutionControlRequest {
            scope: ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution,
            command_id: "failed-queue-control-command".into(),
            expected_revision: revision,
            reason: "remove a missing queue item".into(),
            action: RemoteControlAction::Dequeue {
                item_id: "missing-control-queue-item".into(),
                expected_revision: revision,
                reason: "remove missing item".into(),
                actor: "test-operator".into(),
                idempotency_key: "failed-queue-control-idempotency".into(),
            },
        };

        // Act
        let first_attempt = host.submit_control(context(), request.clone()).await;
        let retry = TimeTimeout(
            TimeDuration::from_secs(2),
            host.submit_control(context(), request),
        )
        .await;

        // Assert
        let first_error = first_attempt.expect_err("missing queue item must fail");
        let retry_error = retry
            .expect("retry must not wait for the control lease to expire")
            .expect_err("missing queue item must still fail");
        assert_eq!(retry_error.code, first_error.code);
        assert_ne!(retry_error.code, ControlErrorCode::Unavailable);
        host.shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown durable host");
    });
}

#[test]
fn stateless_result_delivers_captured_node_outputs_before_purging_execution() {
    run_with_large_stack(|| async {
        // Arrange
        let host = authorized_stateless_test_host();
        let workflow_id = "trace-output-capture";
        let execution_id = "trace-output-capture-execution";
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "trace-output-capture-register".into(),
                idempotency_key: "trace-output-capture-register".into(),
                workflow_id: workflow_id.into(),
                workflow_version: "1.0.0".into(),
                document_json: serde_json::to_vec(&serde_json::json!({
                    "apiVersion": "1.0.0",
                "workflow": {
                    "id": workflow_id,
                    "entry": ["end"],
                    "sensitiveData": ["credential"]
                },
                "nodes": [{
                    "id": "end",
                    "operation": "core.end",
                    "input": {"answer": 42, "credential": "trace-secret-canary"}
                    }]
                }))
                .expect("document"),
                digest: String::new(),
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("registration");
        let result_host = Arc::clone(&host);
        let result_request = pb::TakeExecutionResultRequest {
            scope: Some(scope()),
            execution: Some(pb::ExecutionRef {
                execution_id: execution_id.into(),
                run_id: "run-0".into(),
            }),
        };
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(context(), result_request)
                .await
        });

        // Act
        let started = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "trace-output-capture-start".into(),
                    workflow_json: Vec::new(),
                    input_json: b"{}".to_vec(),
                    profile: None,
                    registered_workflow_id: workflow_id.into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    idempotency_key: String::new(),
                    execution_id: execution_id.into(),
                    run_id: "run-0".into(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    collect_result: true,
                    include_node_outputs: true,
                },
            )
            .await
            .expect("start");
        let terminal = result_task
            .await
            .expect("result task")
            .expect("terminal result");
        let trace: Value = serde_json::from_str(&terminal.trace_json).expect("trace JSON");

        // Assert
        assert_eq!(
            started.execution.expect("execution").execution_id,
            execution_id
        );
        assert!(matches!(
            terminal.status.as_str(),
            "succeeded" | "completed"
        ));
        assert_eq!(
            serde_json::from_slice::<Value>(&terminal.result_json).expect("workflow result"),
            serde_json::json!({"answer": 42, "credential": "••••"})
        );
        assert_eq!(trace["nodeOutputsStatus"], "complete");
        assert_eq!(trace["nodes"][0]["nodeId"], "end");
        assert_eq!(trace["nodes"][0]["outputCaptureStatus"], "included");
        assert_eq!(
            trace["nodes"][0]["outputs"],
            serde_json::json!({"answer": 42, "credential": "••••"})
        );
        assert!(
            !terminal.trace_json.contains("trace-secret-canary"),
            "sensitive definition data must not leak into the diagnostic trace"
        );
        let retained = host
            .get_execution(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                ExecutionRef::new(execution_id, "run-0").expect("execution ref"),
            )
            .await;
        assert!(
            retained.is_ok(),
            "stateless terminal execution remains queryable during retention"
        );
    });
}

#[test]
fn stateless_failed_result_keeps_previously_committed_node_outputs_in_trace() {
    run_with_large_stack(|| async {
        // Arrange
        let host = authorized_stateless_test_host();
        let workflow_id = "trace-output-capture-failure";
        let execution_id = "trace-output-capture-failure-execution";
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "trace-output-capture-failure-register".into(),
                idempotency_key: "trace-output-capture-failure-register".into(),
                workflow_id: workflow_id.into(),
                workflow_version: "1.0.0".into(),
                document_json: serde_json::to_vec(&serde_json::json!({
                    "apiVersion": "1.0.0",
                    "workflow": {"id": workflow_id, "entry": ["captured"]},
                    "nodes": [
                        {
                            "id": "captured",
                            "operation": "core.mapping",
                            "input": {"answer": 42}
                        },
                        {
                            "id": "failure",
                            "operation": "core.assert",
                            "input": {"condition": {"$eq": [1, 2]}}
                        }
                    ],
                    "edges": [{"from": "captured", "to": "failure"}]
                }))
                .expect("document"),
                digest: String::new(),
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("registration");
        let result_host = Arc::clone(&host);
        let result_request = pb::TakeExecutionResultRequest {
            scope: Some(scope()),
            execution: Some(pb::ExecutionRef {
                execution_id: execution_id.into(),
                run_id: "run-0".into(),
            }),
        };
        let result_task = tokio::spawn(async move {
            result_host
                .take_execution_result(context(), result_request)
                .await
        });

        // Act
        host.start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                scope: Some(scope()),
                request_id: "trace-output-capture-failure-start".into(),
                workflow_json: Vec::new(),
                input_json: b"{}".to_vec(),
                profile: None,
                registered_workflow_id: workflow_id.into(),
                registered_workflow_version: "1.0.0".into(),
                registered_workflow_version_tag: String::new(),
                idempotency_key: String::new(),
                execution_id: execution_id.into(),
                run_id: "run-0".into(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                collect_result: true,
                include_node_outputs: true,
            },
        )
        .await
        .expect("start");
        let terminal = result_task
            .await
            .expect("result task")
            .expect("terminal result");
        let trace: Value = serde_json::from_str(&terminal.trace_json).expect("trace JSON");

        // Assert
        assert_eq!(terminal.status, "failed");
        assert!(!terminal.error_message.is_empty());
        assert_eq!(trace["nodeOutputsStatus"], "complete");
        assert_eq!(trace["nodes"][0]["nodeId"], "captured");
        assert_eq!(
            trace["nodes"][0]["outputs"],
            serde_json::json!({"answer": 42})
        );
        assert_eq!(trace["nodes"][0]["outputCaptureStatus"], "included");
        assert_eq!(trace["nodes"][1]["nodeId"], "failure");
        assert_eq!(trace["nodes"][1]["outputCaptureStatus"], "unavailable");
    });
}

#[test]
fn over_budget_trace_capture_preserves_results_and_durable_journal() {
    run_with_large_stack(|| async {
        // Arrange
        async fn execute(
            host: &Arc<EmbeddedControlHost>,
            workflow_json: &[u8],
            execution_id: &str,
            include_node_outputs: bool,
        ) -> pb::TakeExecutionResultResponse {
            let result_host = Arc::clone(host);
            let result_execution_id = execution_id.to_owned();
            let result_task = tokio::spawn(async move {
                result_host
                    .take_execution_result(
                        context(),
                        pb::TakeExecutionResultRequest {
                            scope: Some(scope()),
                            execution: Some(pb::ExecutionRef {
                                execution_id: result_execution_id,
                                run_id: "run-0".into(),
                            }),
                        },
                    )
                    .await
            });
            host.start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: format!("{execution_id}-start"),
                    workflow_json: workflow_json.to_vec(),
                    input_json: b"{}".to_vec(),
                    execution_id: execution_id.into(),
                    run_id: "run-0".into(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    collect_result: true,
                    include_node_outputs,
                    ..Default::default()
                },
            )
            .await
            .expect("start execution");
            TimeTimeout(TimeDuration::from_secs(15), result_task)
                .await
                .expect("terminal result timeout")
                .expect("result task")
                .expect("terminal result")
        }

        let stateless = authorized_stateless_test_host();
        let durable = build_control_durable_test_host().await;
        let large_value = "x".repeat(300 * 1024);
        let workflow_json = serde_json::to_vec(&serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "trace-budget", "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "core.end",
                "input": {"large": large_value.clone(), "value": 42}
            }]
        }))
        .expect("workflow document");
        let failure_workflow_json = serde_json::to_vec(&serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "trace-budget-failure", "entry": ["captured"]},
            "nodes": [
                {
                    "id": "captured",
                    "operation": "core.mapping",
                    "input": {"large": large_value.clone(), "value": 42}
                },
                {
                    "id": "failure",
                    "operation": "core.assert",
                    "input": {"condition": {"$eq": [1, 2]}}
                }
            ],
            "edges": [{"from": "captured", "to": "failure"}]
        }))
        .expect("failing workflow document");

        // Act
        let stateless_default = execute(
            &stateless,
            &workflow_json,
            "budget-stateless-default",
            false,
        )
        .await;
        let stateless_capture =
            execute(&stateless, &workflow_json, "budget-stateless-capture", true).await;
        let durable_default =
            execute(&durable, &workflow_json, "budget-durable-default", false).await;
        let durable_capture =
            execute(&durable, &workflow_json, "budget-durable-capture", true).await;
        let stateless_failure_default = execute(
            &stateless,
            &failure_workflow_json,
            "budget-stateless-failure-default",
            false,
        )
        .await;
        let stateless_failure_capture = execute(
            &stateless,
            &failure_workflow_json,
            "budget-stateless-failure-capture",
            true,
        )
        .await;
        let durable_failure_default = execute(
            &durable,
            &failure_workflow_json,
            "budget-durable-failure-default",
            false,
        )
        .await;
        let durable_failure_capture = execute(
            &durable,
            &failure_workflow_json,
            "budget-durable-failure-capture",
            true,
        )
        .await;
        let durable_ref = pb::ExecutionRef {
            execution_id: "budget-durable-capture".into(),
            run_id: "run-0".into(),
        };
        let control_scope = ControlScope {
            organization: "test-org".into(),
            namespace: "test".into(),
            environment: "local".into(),
        };
        let snapshot_default = durable
            .get_execution(
                context(),
                control_scope.clone(),
                ExecutionRef::new("budget-durable-default", "run-0").expect("execution ref"),
            )
            .await
            .expect("durable default execution");
        let journal_default = durable
            .list_timeline(
                context(),
                pb::ListTimelineRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "budget-durable-default".into(),
                        run_id: "run-0".into(),
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("durable default journal");
        let snapshot_before_trace = durable
            .get_execution(
                context(),
                control_scope.clone(),
                ExecutionRef::new("budget-durable-capture", "run-0").expect("execution ref"),
            )
            .await
            .expect("durable execution before trace query");
        let journal_before_trace = durable
            .list_timeline(
                context(),
                pb::ListTimelineRequest {
                    scope: Some(scope()),
                    execution: Some(durable_ref.clone()),
                    ..Default::default()
                },
            )
            .await
            .expect("durable journal before trace query");
        let queried_trace = durable
            .get_execution_trace(
                context(),
                pb::GetExecutionTraceRequest {
                    scope: Some(scope()),
                    execution: Some(durable_ref),
                },
            )
            .await
            .expect("durable trace remains queryable");
        let queried_failure_trace = durable
            .get_execution_trace(
                context(),
                pb::GetExecutionTraceRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "budget-durable-failure-capture".into(),
                        run_id: "run-0".into(),
                    }),
                },
            )
            .await
            .expect("durable failure trace remains queryable");
        let snapshot_after_trace = durable
            .get_execution(
                context(),
                control_scope,
                ExecutionRef::new("budget-durable-capture", "run-0").expect("execution ref"),
            )
            .await
            .expect("durable execution after trace query");
        let journal_after_trace = durable
            .list_timeline(
                context(),
                pb::ListTimelineRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "budget-durable-capture".into(),
                        run_id: "run-0".into(),
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("durable journal after trace query");

        // Assert
        for (baseline, captured) in [
            (&stateless_default, &stateless_capture),
            (&durable_default, &durable_capture),
        ] {
            assert_eq!(baseline.status, captured.status);
            assert_eq!(baseline.result_json, captured.result_json);
            assert_eq!(baseline.error_message, captured.error_message);
            assert_eq!(baseline.error_envelope_json, captured.error_envelope_json);
            let result: Value =
                serde_json::from_slice(&captured.result_json).expect("terminal result JSON");
            assert_eq!(result["large"].as_str().map(str::len), Some(300 * 1024));
            assert_eq!(result["value"], 42);
        }
        for (baseline, captured) in [
            (&stateless_failure_default, &stateless_failure_capture),
            (&durable_failure_default, &durable_failure_capture),
        ] {
            assert_eq!(baseline.status, "failed");
            assert_eq!(captured.status, baseline.status);
            assert_eq!(captured.result_json, baseline.result_json);
            assert_eq!(captured.error_message, baseline.error_message);
            assert_eq!(captured.error_envelope_json, baseline.error_envelope_json);
        }
        let default_trace: Value =
            serde_json::from_str(&stateless_default.trace_json).expect("default trace JSON");
        let captured_trace: Value =
            serde_json::from_str(&stateless_capture.trace_json).expect("captured trace JSON");
        let durable_trace: Value =
            serde_json::from_str(&durable_capture.trace_json).expect("durable trace JSON");
        let queried_trace: Value =
            serde_json::from_str(&queried_trace.trace_json).expect("queried trace JSON");
        let failure_trace: Value = serde_json::from_str(&stateless_failure_capture.trace_json)
            .expect("failure trace JSON");
        let durable_failure_trace: Value =
            serde_json::from_str(&durable_failure_capture.trace_json)
                .expect("durable failure trace JSON");
        let queried_failure_trace: Value = serde_json::from_str(&queried_failure_trace.trace_json)
            .expect("queried failure trace JSON");
        let capture_projection = |trace: &Value| {
            serde_json::json!({
                "nodeOutputsStatus": trace["nodeOutputsStatus"],
                "nodes": trace["nodes"].as_array().expect("trace nodes").iter().map(|node| {
                    serde_json::json!({
                        "nodeId": node["nodeId"],
                        "status": node["status"],
                        "outputCaptureStatus": node["outputCaptureStatus"],
                        "outputs": node["outputs"],
                    })
                }).collect::<Vec<_>>(),
            })
        };
        let execution_state_projection = |detail: &pb::ExecutionDetail| {
            let view: Value = serde_json::from_slice(&detail.redacted_view_json)
                .expect("execution snapshot JSON");
            let nodes = view["nodes"]
                .as_object()
                .expect("execution snapshot nodes")
                .iter()
                .map(|(node_id, node)| {
                    (
                        node_id.clone(),
                        serde_json::json!({
                            "status": node["status"],
                            "output": node["output"],
                            "heldOutput": node["heldOutput"],
                            "error": node["error"],
                            "attempts": node["attempts"],
                            "maxAttempts": node["maxAttempts"],
                        }),
                    )
                })
                .collect::<serde_json::Map<_, _>>();
            serde_json::json!({
                "status": view["status"],
                "state": view["state"],
                "nodes": nodes,
            })
        };
        let journal_projection = |response: &pb::ListTimelineResponse| {
            response
                .entries
                .iter()
                .map(|entry| {
                    serde_json::json!({
                        "kind": entry.kind,
                        "nodeId": entry.node_id,
                        "terminalStatus": entry.terminal_status,
                        "errorCode": entry.error_code,
                        "errorPhase": entry.error_phase,
                        "errorMessage": entry.error_message,
                    })
                })
                .collect::<Vec<_>>()
        };
        assert!(default_trace.get("nodeOutputsStatus").is_none());
        assert_eq!(captured_trace["nodeOutputsStatus"], "budget_exceeded");
        assert_eq!(
            captured_trace["nodes"][0]["outputCaptureStatus"],
            "omitted_budget"
        );
        assert!(captured_trace["nodes"][0].get("outputs").is_none());
        assert_eq!(
            capture_projection(&durable_trace),
            capture_projection(&captured_trace)
        );
        assert_eq!(queried_trace, durable_trace);
        assert_eq!(failure_trace["nodeOutputsStatus"], "budget_exceeded");
        assert_eq!(
            failure_trace["nodes"][0]["outputCaptureStatus"],
            "omitted_budget"
        );
        assert_eq!(
            failure_trace["nodes"][1]["outputCaptureStatus"],
            "unavailable"
        );
        assert_eq!(
            capture_projection(&durable_failure_trace),
            capture_projection(&failure_trace)
        );
        assert_eq!(queried_failure_trace, durable_failure_trace);
        assert_eq!(
            snapshot_before_trace.redacted_view_json,
            snapshot_after_trace.redacted_view_json
        );
        assert_eq!(
            execution_state_projection(&snapshot_default),
            execution_state_projection(&snapshot_before_trace)
        );
        assert_eq!(
            journal_projection(&journal_default),
            journal_projection(&journal_before_trace)
        );
        assert_eq!(
            journal_before_trace.encode_to_vec(),
            journal_after_trace.encode_to_vec()
        );

        stateless
            .shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown stateless host");
        durable
            .shutdown(TimeDuration::from_secs(2))
            .await
            .expect("shutdown durable host");
    });
}

#[test]
fn embedded_wake_wait_control_receipt_commits_with_its_transition() {
    run_with_large_stack(|| async {
        // Arrange
        let host = authorized_stateless_test_host();
        let document = serde_json::to_vec(&serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": { "id": "control-wake", "entry": ["approval"] },
            "nodes": [
                {
                    "id": "approval",
                    "operation": "wait_event",
                    "input": {
                        "eventName": "control.approval",
                        "correlationKey": "control-wake",
                        "timeoutMs": 30000
                    }
                },
                {
                    "id": "hold",
                    "operation": "wait_event",
                    "input": {
                        "eventName": "control.hold",
                        "correlationKey": "control-wake",
                        "timeoutMs": 30000
                    }
                }
            ],
            "edges": [{ "from": "approval", "to": "hold" }],
            "eventCatalog": {
                "revision": "1",
                "events": {
                    "control.approval": {
                        "name": "control.approval",
                        "schema": { "type": "object" }
                    },
                    "control.hold": {
                        "name": "control.hold",
                        "schema": { "type": "object" }
                    }
                }
            }
        }))
        .expect("workflow document");

        // Act
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "register-control-wake".into(),
                idempotency_key: "register-control-wake".into(),
                workflow_id: "control-wake".into(),
                workflow_version: "1.0.0".into(),
                document_json: document.clone(),
                digest: document_digest(&document),
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("workflow registration");
        let started = host
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    collect_result: false,
                    include_node_outputs: false,
                    scope: Some(scope()),
                    request_id: "start-control-wake".into(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    workflow_json: Vec::new(),
                    input_json: br#"{}"#.to_vec(),
                    profile: None,
                    registered_workflow_id: "control-wake".into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    idempotency_key: String::new(),
                    execution_id: "control-wake-execution".into(),
                    run_id: "run-0".into(),
                },
            )
            .await
            .expect("execution start");
        let started = started.execution.expect("execution reference");
        let execution = ExecutionRef::new(started.execution_id.clone(), started.run_id.clone())
            .expect("core execution reference");
        ControlProbe::waits_for_waiting_node(&host, &execution, "approval").await;
        let detail = host
            .get_execution(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                execution.clone(),
            )
            .await
            .expect("waiting execution detail");
        let expected_revision = detail.summary.expect("execution summary").revision;
        let request = ExecutionControlRequest {
            scope: ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution: execution.clone(),
            command_id: "control-wake-command".into(),
            expected_revision,
            reason: "approve through control".into(),
            action: RemoteControlAction::WakeWait {
                node: "approval".into(),
                payload: serde_json::from_value(serde_json::json!({ "approved": true }))
                    .expect("wake payload"),
            },
        };
        let applied = host
            .submit_control(context(), request.clone())
            .await
            .expect("wake wait control");
        let duplicate = host
            .submit_control(context(), request)
            .await
            .expect("duplicate wake wait control");
        let receipt = host
            .get_control_receipt(
                context(),
                ControlScope {
                    organization: "test-org".into(),
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                execution,
                "control-wake-command".into(),
            )
            .await
            .expect("wake wait receipt");

        // Assert
        assert!(applied.applied_revision > expected_revision);
        assert!(!applied.applied_at.is_empty());
        assert_eq!(duplicate.status, pb::CommandStatus::Duplicate as i32);
        assert_eq!(duplicate.applied_revision, applied.applied_revision);
        assert_eq!(duplicate.applied_at, applied.applied_at);
        assert_eq!(receipt.applied_revision, applied.applied_revision);
        assert_eq!(receipt.applied_at, applied.applied_at);
    });
}

#[test]
fn embedded_rerun_cancel_and_terminate_receipts_commit_with_transitions() {
    run_with_large_stack(|| async {
        // Arrange
        let host = authorized_stateless_test_host();
        host.retain_in_memory_execution_history();
        let workflow_id = "control-cancel-terminate";
        let document = serde_json::to_vec(&serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": { "id": workflow_id, "entry": ["wait"] },
            "nodes": [{
                "id": "wait",
                "operation": "wait_event",
                "input": {
                    "eventName": "control.wait",
                    "correlationKey": "control-cancel-terminate",
                    "timeoutMs": 30000
                }
            }],
            "eventCatalog": {
                "revision": "1",
                "events": {
                    "control.wait": {
                        "name": "control.wait",
                        "schema": { "type": "object" }
                    }
                }
            }
        }))
        .expect("workflow document");
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "register-control-cancel-terminate".into(),
                idempotency_key: "register-control-cancel-terminate".into(),
                workflow_id: workflow_id.into(),
                workflow_version: "1.0.0".into(),
                document_json: document.clone(),
                digest: document_digest(&document),
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("workflow registration");

        // Act
        for (action_name, action, expected_status) in [
            ("cancel", RemoteControlAction::Cancel, "cancelled"),
            ("terminate", RemoteControlAction::Terminate, "failed"),
            (
                "rerun",
                RemoteControlAction::RerunFrom {
                    node: "wait".into(),
                },
                "running",
            ),
        ] {
            let execution_id = format!("control-{action_name}-execution");
            let started = host
                .start_execution(
                    context(),
                    pb::StartExecutionRequest {
                        timeout_ms: None,
                        collect_result: false,
                        include_node_outputs: false,
                        scope: Some(scope()),
                        request_id: format!("start-{action_name}"),
                        feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                        feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                        workflow_json: Vec::new(),
                        input_json: br#"{}"#.to_vec(),
                        profile: None,
                        registered_workflow_id: workflow_id.into(),
                        registered_workflow_version: "1.0.0".into(),
                        registered_workflow_version_tag: String::new(),
                        idempotency_key: String::new(),
                        execution_id,
                        run_id: "run-0".into(),
                    },
                )
                .await
                .expect("execution start")
                .execution
                .expect("execution reference");
            let execution = ExecutionRef::new(&started.execution_id, &started.run_id)
                .expect("core execution reference");
            ControlProbe::waits_for_waiting_node(&host, &execution, "wait").await;
            let control_scope = ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            };
            let before = host
                .get_execution(context(), control_scope.clone(), execution.clone())
                .await
                .expect("waiting execution");
            let request = ExecutionControlRequest {
                scope: control_scope.clone(),
                execution: execution.clone(),
                command_id: format!("control-{action_name}-command"),
                expected_revision: before.summary.expect("execution summary").revision,
                reason: format!("{action_name} through control"),
                action,
            };

            let applied = host
                .submit_control(context(), request.clone())
                .await
                .expect("lifecycle control");
            let after = host
                .get_execution(context(), control_scope.clone(), execution.clone())
                .await
                .expect("controlled execution");
            let duplicate = host
                .submit_control(context(), request.clone())
                .await
                .expect("duplicate lifecycle control");
            let receipt = host
                .get_control_receipt(
                    context(),
                    control_scope,
                    execution,
                    request.command_id.clone(),
                )
                .await
                .expect("lifecycle control receipt");

            // Assert
            assert_eq!(
                after.summary.expect("controlled execution summary").status,
                expected_status
            );
            assert_eq!(applied.applied_revision, duplicate.applied_revision);
            assert_eq!(applied.applied_at, duplicate.applied_at);
            assert_eq!(duplicate.status, pb::CommandStatus::Duplicate as i32);
            assert_eq!(receipt.applied_revision, applied.applied_revision);
            assert_eq!(receipt.applied_at, applied.applied_at);
        }
    });
}

async fn embedded_control_host_exposes_read_and_control_contracts_inner() {
    // Arrange
    let host = authorized_stateless_test_host();
    let workflow_id = "embedded-control-surface";
    let execution_id = "control-surface-execution";
    host.register_graph_workflow(
        context(),
        pb::RegisterGraphWorkflowRequest {
            scope: Some(scope()),
            request_id: "control-surface-register".into(),
            idempotency_key: "control-surface-register".into(),
            workflow_id: workflow_id.into(),
            workflow_version: "1.0.0".into(),
            document_json: document_with_id(workflow_id),
            digest: String::new(),
            source_ref_json: Vec::new(),
            event_catalog_digest: String::new(),
            migration_map_json: Vec::new(),
        },
    )
    .await
    .expect("registration");
    let started = host
        .start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: false,
                include_node_outputs: false,
                scope: Some(scope()),
                request_id: "control-surface-start".into(),
                workflow_json: Vec::new(),
                input_json: br#"{}"#.to_vec(),
                profile: None,
                registered_workflow_id: workflow_id.into(),
                registered_workflow_version: "1.0.0".into(),
                registered_workflow_version_tag: String::new(),
                idempotency_key: String::new(),
                execution_id: execution_id.into(),
                run_id: "run-0".into(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
            },
        )
        .await
        .expect("start");
    let started_reference = started.execution.clone().expect("execution");
    let execution = ExecutionRef::new(&started_reference.execution_id, &started_reference.run_id)
        .expect("execution");

    // Act
    let info = host
        .info(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
        )
        .await
        .expect("info");
    let listed = host
        .list_executions(
            context(),
            pb::ListExecutionsRequest {
                scope: Some(scope()),
                page_size: 0,
                page_token: String::new(),
                workflow_id: workflow_id.into(),
                statuses: vec![],
            },
        )
        .await
        .expect("list");
    let detail = host
        .get_execution(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution.clone(),
        )
        .await
        .expect("detail");
    let pending = host
        .get_pending_execution_status(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution.clone(),
        )
        .await;
    let held = host
        .hold_pending_gate(
            context(),
            pb::HoldPendingGateRequest {
                scope: Some(scope()),
                execution: Some(started_reference.clone()),
                gate_id: "control-surface-gate".into(),
                reason: "maintenance".into(),
                expected_revision: detail.summary.as_ref().expect("summary").revision as u64,
                idempotency_key: "control-surface-hold".into(),
            },
        )
        .await
        .expect("held gate");
    let released = host
        .release_pending_gate(
            context(),
            pb::ReleasePendingGateRequest {
                scope: Some(scope()),
                execution: Some(started_reference.clone()),
                gate_id: "control-surface-gate".into(),
                expected_revision: held.gate.as_ref().expect("held gate message").revision,
                idempotency_key: "control-surface-release".into(),
            },
        )
        .await
        .expect("released gate");
    let timeline = host
        .list_timeline(
            context(),
            pb::ListTimelineRequest {
                scope: Some(scope()),
                execution: Some(pb::ExecutionRef {
                    execution_id: started_reference.execution_id.clone(),
                    run_id: started_reference.run_id.clone(),
                }),
                page_size: 10,
                page_token: String::new(),
                node_ids: vec![],
                event_kinds: vec![],
            },
        )
        .await
        .expect("timeline");
    let mut watched = host
        .watch_execution(
            context(),
            pb::WatchExecutionRequest {
                scope: Some(scope()),
                execution: Some(pb::ExecutionRef {
                    execution_id: started_reference.execution_id.clone(),
                    run_id: started_reference.run_id.clone(),
                }),
                after_cursor: 0,
                node_ids: vec![],
                event_kinds: vec![],
            },
        )
        .await
        .expect("watch");
    let first_watched = watched.next().await;
    let event = host
        .publish_event(
            context(),
            pb::PublishEventRequest {
                scope: Some(scope()),
                event_id: "control-surface-event".into(),
                event_name: "control.surface".into(),
                correlation_key: String::new(),
                payload_json: Vec::new(),
                occurred_at: String::new(),
            },
        )
        .await
        .expect("event");
    let command_detail = host
        .get_execution(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution.clone(),
        )
        .await
        .expect("command detail");
    let command_request = ExecutionControlRequest {
        scope: ControlScope {
            organization: "test-org".into(),
            namespace: "test".into(),
            environment: "local".into(),
        },
        execution: execution.clone(),
        command_id: "control-surface-command".into(),
        expected_revision: command_detail.summary.as_ref().expect("summary").revision,
        reason: "coverage contract".into(),
        action: RemoteControlAction::Pause,
    };
    let command = host
        .submit_control(context(), command_request.clone())
        .await;
    let duplicate_command = host
        .submit_control(context(), command_request.clone())
        .await;
    let conflicting_command = host
        .submit_control(
            context(),
            ExecutionControlRequest {
                reason: "different payload".into(),
                ..command_request.clone()
            },
        )
        .await;
    let conflicting_action_command = host
        .submit_control(
            context(),
            ExecutionControlRequest {
                action: RemoteControlAction::Resume,
                ..command_request.clone()
            },
        )
        .await;
    let conflicting_revision_command = host
        .submit_control(
            context(),
            ExecutionControlRequest {
                expected_revision: command_request.expected_revision + 1,
                ..command_request.clone()
            },
        )
        .await;
    let after_conflicts = host
        .get_execution(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution.clone(),
        )
        .await
        .expect("read execution after conflicting requests");
    let resume_request = ExecutionControlRequest {
        scope: ControlScope {
            organization: "test-org".into(),
            namespace: "test".into(),
            environment: "local".into(),
        },
        execution: execution.clone(),
        command_id: "control-surface-resume".into(),
        expected_revision: command.as_ref().expect("pause command").applied_revision,
        reason: "resume after pause".into(),
        action: RemoteControlAction::Resume,
    };
    let resume_command = host.submit_control(context(), resume_request.clone()).await;
    let duplicate_resume_command = host.submit_control(context(), resume_request.clone()).await;
    let preview = host
        .preview_restart(
            context(),
            pb::PreviewRestartRequest {
                scope: Some(scope()),
                execution: Some(started_reference.clone()),
                up_to_sequence: 0,
                target_definition_json: Vec::new(),
                target_version: String::new(),
            },
        )
        .await;
    let restarted = host
        .restart_as_new(
            context(),
            pb::RestartAsNewRequest {
                scope: Some(scope()),
                execution: Some(started_reference.clone()),
                command_id: "control-surface-restart".into(),
                expected_revision: detail.summary.as_ref().expect("summary").revision,
                reason: "control surface".into(),
                derive: None,
                target_definition_json: Vec::new(),
                target_version: String::new(),
            },
        )
        .await;
    let receipt = host
        .get_control_receipt(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution.clone(),
            "control-surface-command".into(),
        )
        .await;
    let resume_receipt = host
        .get_control_receipt(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution.clone(),
            "control-surface-resume".into(),
        )
        .await;
    let missing_receipt = host
        .get_control_receipt(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution.clone(),
            "missing-control-surface-command".into(),
        )
        .await;
    let wrong_scope_receipt = host
        .get_control_receipt(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "other-tenant".into(),
                environment: "local".into(),
            },
            execution.clone(),
            "control-surface-command".into(),
        )
        .await;
    let replay = host
        .export_replay(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            execution,
        )
        .await;

    // Assert
    assert_eq!(
        started.execution.as_ref().expect("started").execution_id,
        execution_id
    );
    assert_eq!(info.protocol, "flektor.control.v1");
    assert_eq!(listed.executions.len(), 1);
    assert!(detail.summary.is_some());
    assert_eq!(
        pending
            .expect("pending status")
            .execution
            .expect("pending execution")
            .execution_id,
        execution_id
    );
    assert_eq!(held.gate.expect("held gate message").state, "held");
    assert_eq!(
        released.gate.expect("released gate message").state,
        "released"
    );
    assert!(timeline.entries.iter().all(|entry| !entry.kind.is_empty()));
    assert!(first_watched.is_some());
    assert_eq!(event.event_id, "control-surface-event");
    let command = command.expect("pause command");
    assert_eq!(command.command_id, "control-surface-command");
    assert!(command.applied_revision > 0);
    assert!(!command.applied_at.is_empty());
    let duplicate_command = duplicate_command.expect("duplicate pause");
    assert_eq!(
        duplicate_command.status,
        pb::CommandStatus::Duplicate as i32
    );
    assert_eq!(duplicate_command.applied_revision, command.applied_revision);
    assert_eq!(duplicate_command.applied_at, command.applied_at);
    assert!(matches!(
        conflicting_command,
        Err(error) if error.code == ControlErrorCode::Conflict
    ));
    assert!(matches!(
        conflicting_action_command,
        Err(error) if error.code == ControlErrorCode::Conflict
    ));
    assert!(matches!(
        conflicting_revision_command,
        Err(error) if error.code == ControlErrorCode::Conflict
    ));
    assert_eq!(
        after_conflicts
            .summary
            .expect("summary after conflicts")
            .revision,
        command.applied_revision
    );
    let resume_command = resume_command.expect("resume command");
    assert_eq!(resume_command.command_id, "control-surface-resume");
    assert!(resume_command.applied_revision > command.applied_revision);
    assert!(!resume_command.applied_at.is_empty());
    let duplicate_resume_command = duplicate_resume_command.expect("duplicate resume");
    assert_eq!(
        duplicate_resume_command.status,
        pb::CommandStatus::Duplicate as i32
    );
    assert_eq!(
        duplicate_resume_command.applied_revision,
        resume_command.applied_revision
    );
    assert_eq!(
        duplicate_resume_command.applied_at,
        resume_command.applied_at
    );
    assert!(preview.is_err());
    assert!(restarted.is_err());
    let receipt = receipt.expect("control receipt");
    assert_eq!(receipt.command_id, "control-surface-command");
    assert_eq!(receipt.applied_revision, command.applied_revision);
    assert_eq!(receipt.applied_at, command.applied_at);
    let resume_receipt = resume_receipt.expect("resume control receipt");
    assert_eq!(resume_receipt.command_id, "control-surface-resume");
    assert_eq!(
        resume_receipt.applied_revision,
        resume_command.applied_revision
    );
    assert_eq!(resume_receipt.applied_at, resume_command.applied_at);
    assert!(matches!(missing_receipt, Err(error) if error.code == ControlErrorCode::NotFound));
    assert!(matches!(
        wrong_scope_receipt,
        Err(error) if error.code == ControlErrorCode::PermissionDenied
    ));
    assert!(replay.is_ok());
}

async fn embedded_host_preserves_explicit_execution_reference_inner() {
    let host = authorized_stateless_test_host();
    let document = fixed_delay_document("embedded-explicit", 1_000);
    host.register_graph_workflow(
        context(),
        pb::RegisterGraphWorkflowRequest {
            scope: Some(scope()),
            request_id: "register-explicit".into(),
            idempotency_key: "register-explicit".into(),
            workflow_id: "embedded-explicit".into(),
            workflow_version: "1.0.0".into(),
            document_json: document.clone(),
            digest: document_digest(&document),
            source_ref_json: Vec::new(),
            event_catalog_digest: String::new(),
            migration_map_json: Vec::new(),
        },
    )
    .await
    .expect("registration");
    let started = host
        .start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: false,
                include_node_outputs: false,
                scope: Some(scope()),
                request_id: "start-explicit".into(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                workflow_json: Vec::new(),
                input_json: br#"{"ok":true}"#.to_vec(),
                profile: None,
                registered_workflow_id: "embedded-explicit".into(),
                registered_workflow_version: "1.0.0".into(),
                registered_workflow_version_tag: String::new(),
                idempotency_key: String::new(),
                execution_id: "client-execution".into(),
                run_id: "client-run".into(),
            },
        )
        .await
        .expect("start");
    let execution = started.execution.expect("execution");
    assert_eq!(execution.execution_id, "client-execution");
    assert_eq!(execution.run_id, "client-run");
    let reference = ExecutionRef::new("client-execution", "client-run").expect("reference");
    let detail = ControlProbe::detail_with_summary(&host, &reference).await;
    assert_eq!(
        detail
            .summary
            .expect("summary")
            .execution
            .expect("execution")
            .execution_id,
        "client-execution"
    );
    host.shutdown(TimeDuration::from_secs(2))
        .await
        .expect("stateless host shutdown");
}

#[test]
fn embedded_host_rejects_a_digest_that_does_not_match_the_document() {
    run_with_large_stack(embedded_host_rejects_a_digest_that_does_not_match_the_document_inner);
}

async fn embedded_host_rejects_a_digest_that_does_not_match_the_document_inner() {
    let host = authorized_stateless_test_host();
    let error = host
        .register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "register-bad-digest".into(),
                idempotency_key: "register-bad-digest".into(),
                workflow_id: "embedded".into(),
                workflow_version: "1.0.0".into(),
                document_json: document(),
                digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000"
                    .into(),
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect_err("digest mismatch");
    assert_eq!(error.code, ControlErrorCode::InvalidArgument);
}

#[test]
fn embedded_host_rejects_a_catalog_digest_that_does_not_match_the_document() {
    run_with_large_stack(
        embedded_host_rejects_a_catalog_digest_that_does_not_match_the_document_inner,
    );
}

async fn embedded_host_rejects_a_catalog_digest_that_does_not_match_the_document_inner() {
    let host = authorized_stateless_test_host();
    let error = host
        .register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "register-bad-catalog-digest".into(),
                idempotency_key: "register-bad-catalog-digest".into(),
                workflow_id: "catalog".into(),
                workflow_version: "1.0.0".into(),
                document_json: document_with_event_catalog(),
                digest: String::new(),
                source_ref_json: Vec::new(),
                event_catalog_digest: format!("sha256:{}", "b".repeat(64)),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect_err("catalog digest mismatch");
    assert_eq!(error.code, ControlErrorCode::InvalidArgument);
}

#[test]
fn embedded_host_keeps_workflow_versions_independent() {
    run_with_large_stack(embedded_host_keeps_workflow_versions_independent_inner);
}

async fn embedded_host_keeps_workflow_versions_independent_inner() {
    let host = authorized_stateless_test_host();
    for (version, request_id) in [("1.0.0", "register-v1"), ("2.0.0", "register-v2")] {
        let response = host
            .register_graph_workflow(
                context(),
                pb::RegisterGraphWorkflowRequest {
                    scope: Some(scope()),
                    request_id: request_id.into(),
                    idempotency_key: request_id.into(),
                    workflow_id: "versioned".into(),
                    workflow_version: version.into(),
                    document_json: document_with_id("versioned"),
                    digest: document_digest(&document_with_id("versioned")),
                    source_ref_json: Vec::new(),
                    event_catalog_digest: String::new(),
                    migration_map_json: Vec::new(),
                },
            )
            .await
            .expect("registration");
        assert!(!response.duplicate);
    }
    let started = host
        .start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: false,
                include_node_outputs: false,
                scope: Some(scope()),
                request_id: "start-v2".into(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                workflow_json: Vec::new(),
                input_json: br#"{}"#.to_vec(),
                profile: None,
                registered_workflow_id: "versioned".into(),
                registered_workflow_version: "2.0.0".into(),
                registered_workflow_version_tag: String::new(),
                idempotency_key: String::new(),
                execution_id: String::new(),
                run_id: String::new(),
            },
        )
        .await
        .expect("versioned start");
    let execution = started.execution.expect("versioned execution");
    let detail = host
        .get_execution(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            ExecutionRef::new(execution.execution_id, execution.run_id).expect("reference"),
        )
        .await
        .expect("versioned detail");
    assert_eq!(detail.summary.expect("summary").workflow_version, "2.0.0");

    let latest_started = host
        .start_execution(
            context(),
            pb::StartExecutionRequest {
                timeout_ms: None,
                collect_result: false,
                scope: Some(scope()),
                request_id: "start-latest".into(),
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                input_json: br#"{}"#.to_vec(),
                registered_workflow_id: "versioned".into(),
                ..Default::default()
            },
        )
        .await
        .expect("latest start");
    let latest_execution = latest_started.execution.expect("latest execution");
    let latest_detail = host
        .get_execution(
            context(),
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            },
            ExecutionRef::new(latest_execution.execution_id, latest_execution.run_id)
                .expect("latest reference"),
        )
        .await
        .expect("latest detail");
    assert_eq!(
        latest_detail.summary.expect("summary").workflow_version,
        "2.0.0"
    );
}

#[test]
fn embedded_stateless_host_does_not_restore_workflows_after_restart() {
    run_with_large_stack(|| async {
        let host = authorized_stateless_test_host();
        let document = document_with_id("ephemeral-workflow");
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "ephemeral-register".into(),
                idempotency_key: "ephemeral-register".into(),
                workflow_id: "ephemeral-workflow".into(),
                workflow_version: "1.0.0".into(),
                digest: document_digest(&document),
                document_json: document,
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("register workflow in the first Host");
        host.shutdown(TimeDuration::from_secs(5))
            .await
            .expect("first Host shutdown");
        drop(host);

        let restarted = authorized_stateless_test_host();
        let error = restarted
            .start_execution(
                context(),
                pb::StartExecutionRequest {
                    timeout_ms: None,
                    scope: Some(scope()),
                    request_id: "restart-start".into(),
                    input_json: b"{}".to_vec(),
                    registered_workflow_id: "ephemeral-workflow".into(),
                    registered_workflow_version: "1.0.0".into(),
                    registered_workflow_version_tag: String::new(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                    ..Default::default()
                },
            )
            .await
            .expect_err("stateless restart must not restore the registry");
        assert_eq!(error.code, ControlErrorCode::NotFound);
    });
}

#[test]
fn embedded_host_starts_registered_workflows_concurrently() {
    run_with_large_stack(|| async {
        let host = authorized_stateless_test_host();
        host.register_graph_workflow(
            context(),
            pb::RegisterGraphWorkflowRequest {
                scope: Some(scope()),
                request_id: "register-concurrent".into(),
                idempotency_key: "register-concurrent".into(),
                workflow_id: "embedded".into(),
                workflow_version: "1.0.0".into(),
                document_json: document(),
                digest: document_digest(&document()),
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            },
        )
        .await
        .expect("registration");
        let mut joins = Vec::new();
        for index in 0..32 {
            let host = host.clone();
            joins.push(tokio::spawn(async move {
                host.start_execution(
                    context(),
                    pb::StartExecutionRequest {
                        timeout_ms: None,
                        collect_result: false,
                        include_node_outputs: false,
                        scope: Some(scope()),
                        request_id: format!("start-concurrent-{index}"),
                        feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                        feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
                        workflow_json: Vec::new(),
                        input_json: br#"{"ok":true}"#.to_vec(),
                        profile: None,
                        registered_workflow_id: "embedded".into(),
                        registered_workflow_version: "1.0.0".into(),
                        registered_workflow_version_tag: String::new(),
                        idempotency_key: String::new(),
                        execution_id: format!("concurrent-{index}"),
                        run_id: "run-0".into(),
                    },
                )
                .await
            }));
        }
        for join in joins {
            join.await
                .expect("join")
                .expect("concurrent start")
                .execution
                .expect("execution");
        }
    });
}

#[derive(Clone)]
struct FixtureDraftRevisionSource {
    revision: i64,
    document: WorkflowDocument,
    loads: Arc<AtomicUsize>,
}

#[async_trait]
impl DraftRevisionSource for FixtureDraftRevisionSource {
    async fn load_exact(
        &self,
        scope: &ControlScope,
        draft_id: &str,
        expected_revision: i64,
    ) -> Result<DraftRevision, DraftRevisionError> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        if scope.namespace != "test" || scope.environment != "local" || draft_id != "draft" {
            return Err(DraftRevisionError::NotFound);
        }
        if expected_revision != self.revision {
            return Err(DraftRevisionError::Stale {
                expected: expected_revision,
                actual: self.revision,
            });
        }
        Ok(DraftRevision {
            revision: self.revision,
            document: self.document.clone(),
        })
    }
}

struct NodeTestFixtureOperator {
    spec: NodeDefinition,
    calls: Arc<AtomicUsize>,
    observed_input: Arc<Mutex<Option<serde_json::Map<String, Value>>>>,
    fail_until: usize,
    failure_message: String,
    block: bool,
    started: Arc<SyncNotify>,
    release: Arc<SyncNotify>,
}

#[async_trait]
impl NodeOperator for NodeTestFixtureOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, OperatorError> {
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        *self.observed_input.lock().expect("input capture mutex") = Some(input.values.clone());
        self.started.notify_one();
        if self.block {
            self.release.notified().await;
        }
        if attempt <= self.fail_until {
            return Err(OperatorError::Classified(Box::new(NodeFailure::new(
                ErrorCode::AdapterFailed,
                self.failure_message.clone(),
                FailureBehavior::retry(),
            ))));
        }
        Ok(RunOutcome::complete(input.values))
    }
}

struct NodeTestFixture {
    host: Arc<EmbeddedControlHost>,
    calls: Arc<AtomicUsize>,
    observed_input: Arc<Mutex<Option<serde_json::Map<String, Value>>>>,
    loads: Arc<AtomicUsize>,
    started: Arc<SyncNotify>,
    release: Arc<SyncNotify>,
}

fn node_test_document(target_operation: &str, retries: bool) -> WorkflowDocument {
    let retry_policy = retries.then_some(serde_json::json!({
        "max_attempts": 3,
        "backoff_ms": 1,
        "max_backoff_ms": 1,
        "on_max_attempts": "fail"
    }));
    let mut target = serde_json::json!({
        "id": "target",
        "operation": target_operation,
        "input": {
            "event": "@event.value",
            "context": "@context.value",
            "variable": "@variables.value",
            "upstream": "@node.source.output.value",
            "config": "@config.mode"
        }
    });
    if let Some(retry_policy) = retry_policy {
        target["policies"] = serde_json::json!({"retries": retry_policy});
    }
    let document = serde_json::json!({
        "api_version": "1.0.0",
        "workflow": {"id": "draft", "entry": ["source"]},
        "nodes": [
            {
                "id": "source",
                "operation": "MAPPING",
                "input": {"value": "actual upstream output"}
            },
            target
        ],
        "edges": [{"from": "source", "to": "target"}]
    });
    let document =
        WorkflowDocument::from_json_str(&document.to_string()).expect("node-test draft document");
    if retries {
        assert_eq!(
            document.nodes[1]
                .policies
                .retries
                .as_ref()
                .map(|policy| policy.max_attempts),
            Some(3)
        );
    }
    document
}

fn node_test_fixture(
    target_operation: &str,
    retries: bool,
    fail_until: usize,
    block: bool,
) -> NodeTestFixture {
    build_node_test_fixture(
        node_test_document(target_operation, retries),
        fail_until,
        block,
        false,
        "fixture transient failure".into(),
    )
}

fn build_node_test_fixture(
    document: WorkflowDocument,
    fail_until: usize,
    block: bool,
    with_secret_provider: bool,
    failure_message: String,
) -> NodeTestFixture {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed_input = Arc::new(Mutex::new(None));
    let started = Arc::new(SyncNotify::new());
    let release = Arc::new(SyncNotify::new());
    let operator_calls = Arc::clone(&calls);
    let operator_input = Arc::clone(&observed_input);
    let operator_started = Arc::clone(&started);
    let operator_release = Arc::clone(&release);
    let operator_failure_message = failure_message;
    let factory: NodeFactory = Arc::new(move || {
        Box::new(NodeTestFixtureOperator {
            spec: NodeDefinition {
                operation: Operation::Custom("ACME.TEST:CAPTURE".into()),
                ..NodeDefinition::default()
            },
            calls: Arc::clone(&operator_calls),
            observed_input: Arc::clone(&operator_input),
            fail_until,
            failure_message: operator_failure_message.clone(),
            block,
            started: Arc::clone(&operator_started),
            release: Arc::clone(&operator_release),
        })
    });
    let registry = BuiltinRegistry::new();
    registry
        .register_task(OperatorRegistration {
            descriptor: OperatorDescriptor {
                kind: "ACME.TEST:CAPTURE".into(),
                schema_version: 1,
                label: "Test capture".into(),
                description: "Test-only node-test fixture operator".into(),
                category: "test".into(),
                icon: String::new(),
                config_schema: Default::default(),
                output_schema: Default::default(),
                graph_rules: task_rules(false),
                capabilities: Vec::new(),
                required_ports: Vec::new(),
                required_assets: Vec::new(),
                effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
                effect_variants: Default::default(),
            },
            factory,
        })
        .expect("register fixture operator");
    let builder = HostBuilder::new().registry(Arc::new(registry));
    let builder = if with_secret_provider {
        builder.secrets(Arc::new(NodeTestSecretProvider))
    } else {
        builder
    };
    let core_host = builder.build().expect("fixture Host");
    let runtime = InternalFlektorRuntime::from_host(core_host).expect("fixture runtime");
    let loads = Arc::new(AtomicUsize::new(0));
    let source = FixtureDraftRevisionSource {
        revision: 7,
        document,
        loads: Arc::clone(&loads),
    };
    let host =
        EmbeddedControlHost::from_runtime_with_node_test_source("a".repeat(64), runtime, source)
            .expect("embedded test Host");
    configure_test_scope(&host);
    NodeTestFixture {
        host,
        calls,
        observed_input,
        loads,
        started,
        release,
    }
}

struct NodeTestSecretProvider;

#[async_trait]
impl SecretProvider for NodeTestSecretProvider {
    async fn resolve(&self, _name: &str) -> Result<SecretString, SecretError> {
        Ok(SecretString::new("node-test-secret-canary"))
    }
}

fn node_test_request() -> pb::StartNodeTestRequest {
    pb::StartNodeTestRequest {
        scope: Some(scope()),
        request_id: "node-test-request-1".into(),
        draft_id: "draft".into(),
        expected_revision: 7,
        node_id: "target".into(),
        event_json: br#"{"value":"event fixture"}"#.to_vec(),
        context_json: br#"{"value":"context fixture"}"#.to_vec(),
        variables_json: br#"{"value":"variable fixture"}"#.to_vec(),
        config_override_json: br#"{"mode":"override fixture"}"#.to_vec(),
        upstream_outputs_json: br#"{"source":{"value":"upstream fixture"}}"#.to_vec(),
        ..Default::default()
    }
}

fn take_node_test_request(start: &pb::StartNodeTestResponse) -> pb::TakeExecutionResultRequest {
    pb::TakeExecutionResultRequest {
        scope: Some(scope()),
        execution: start.execution.clone(),
    }
}

#[test]
fn node_test_uses_the_selected_host_operator_and_resolves_all_local_fixtures() {
    run_with_large_stack(|| async {
        // Arrange
        let fixture = node_test_fixture("ACME.TEST:CAPTURE", false, 0, false);
        let request = node_test_request();

        // Act
        let started = fixture
            .host
            .start_node_test(context(), request)
            .await
            .expect("node test accepted");
        let result = fixture
            .host
            .take_execution_result(context(), take_node_test_request(&started))
            .await
            .expect("node test result");
        let result_json: Value =
            serde_json::from_slice(&result.result_json).expect("node test result JSON");

        // Assert
        assert_eq!(result.status, "succeeded", "result: {result_json}");
        assert_eq!(result_json["status"], "succeeded");
        assert_eq!(result_json["attempts"], 1);
        let resolved = serde_json::json!({
            "event": "event fixture",
            "context": "context fixture",
            "variable": "variable fixture",
            "upstream": "upstream fixture",
            "config": "override fixture"
        });
        assert_eq!(result_json["resolvedInput"], resolved);
        assert_eq!(result_json["output"], resolved);
        assert_eq!(
            *fixture.observed_input.lock().expect("input capture mutex"),
            Some(resolved.as_object().expect("resolved object").clone())
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.loads.load(Ordering::SeqCst), 1);
        let execution = started.execution.clone().expect("execution reference");
        let core_execution = ExecutionRef::new(execution.execution_id.clone(), execution.run_id)
            .expect("execution ref");
        assert_eq!(
            fixture
                .host
                .get_execution(
                    context(),
                    ControlScope {
                        organization: "test-org".into(),
                        namespace: "test".into(),
                        environment: "local".into(),
                    },
                    core_execution,
                )
                .await
                .expect_err("delivered node test is not queryable")
                .code,
            ControlErrorCode::NotFound
        );
        let listed = fixture
            .host
            .list_executions(
                context(),
                pb::ListExecutionsRequest {
                    scope: Some(scope()),
                    ..Default::default()
                },
            )
            .await
            .expect("stateless workflow list");
        assert!(listed.executions.is_empty());
        assert_eq!(
            fixture
                .host
                .take_execution_result(context(), take_node_test_request(&started))
                .await
                .expect_err("terminal result is delivered once")
                .code,
            ControlErrorCode::NotFound
        );
    });
}

#[test]
fn node_test_policy_controls_retries_and_stale_revisions_fail_before_operator_io() {
    run_with_large_stack(|| async {
        // Arrange
        let fixture = node_test_fixture("ACME.TEST:CAPTURE", true, 2, false);
        let mut request = node_test_request();
        request.expected_revision = 6;

        // Act
        let stale = fixture
            .host
            .start_node_test(context(), request)
            .await
            .expect_err("stale revision must be rejected");

        // Assert
        assert_eq!(stale.code, ControlErrorCode::Conflict);
        assert_eq!(stale.envelope.code, ErrorCode::ExecutionConflict);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);

        // Arrange
        let mut request = node_test_request();
        request.use_node_policy = false;

        // Act
        let started = fixture
            .host
            .start_node_test(context(), request)
            .await
            .expect("node test accepted");
        let result = fixture
            .host
            .take_execution_result(context(), take_node_test_request(&started))
            .await
            .expect("single-attempt result");
        let result_json: Value =
            serde_json::from_slice(&result.result_json).expect("node test result JSON");

        // Assert
        assert_eq!(result.status, "failed");
        assert_eq!(result_json["attempts"], 1);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);

        // Arrange
        let retry_fixture = node_test_fixture("ACME.TEST:CAPTURE", true, 2, false);
        let mut request = node_test_request();
        request.use_node_policy = true;
        request.timeout_ms = 120_000;

        // Act
        let started = retry_fixture
            .host
            .start_node_test(context(), request)
            .await
            .expect("retrying node test accepted");
        let result = retry_fixture
            .host
            .take_execution_result(context(), take_node_test_request(&started))
            .await
            .expect("retrying node test result");
        let result_json: Value =
            serde_json::from_slice(&result.result_json).expect("node test result JSON");

        // Assert
        assert_eq!(result.status, "succeeded", "result: {result_json}");
        assert_eq!(result_json["attempts"], 3);
        assert_eq!(retry_fixture.calls.load(Ordering::SeqCst), 3);
    });
}

#[test]
fn node_test_deadline_and_cancel_interrupt_an_uncooperative_operator() {
    run_with_large_stack(|| async {
        // Arrange
        let timed_fixture = node_test_fixture("ACME.TEST:CAPTURE", false, 0, true);
        let mut request = node_test_request();
        request.timeout_ms = 20;

        // Act
        let started = timed_fixture
            .host
            .start_node_test(context(), request)
            .await
            .expect("node test accepted");
        let timed_result = timed_fixture
            .host
            .take_execution_result(context(), take_node_test_request(&started))
            .await
            .expect("deadline result");
        let timed_json: Value =
            serde_json::from_slice(&timed_result.result_json).expect("deadline result JSON");

        // Assert
        assert_eq!(timed_result.status, "timed_out");
        assert_eq!(timed_json["error"]["code"], "NODE_TIMEOUT");

        // Arrange
        let cancel_fixture = node_test_fixture("ACME.TEST:CAPTURE", false, 0, true);
        let started_waiter = Arc::clone(&cancel_fixture.started);
        let started_signal = started_waiter.notified();
        tokio::pin!(started_signal);
        started_signal.as_mut().enable();
        let request = node_test_request();

        // Act
        let start = cancel_fixture
            .host
            .start_node_test(context(), request)
            .await
            .expect("node test accepted");
        started_signal.await;
        let execution = start.execution.clone().expect("execution reference");
        let receipt = cancel_fixture
            .host
            .submit_control(
                context(),
                ExecutionControlRequest {
                    scope: ControlScope {
                        organization: "test-org".into(),
                        namespace: "test".into(),
                        environment: "local".into(),
                    },
                    execution: ExecutionRef::new(execution.execution_id, execution.run_id)
                        .expect("execution ref"),
                    command_id: "cancel-node-test".into(),
                    expected_revision: 0,
                    reason: "cancel fixture invocation".into(),
                    action: RemoteControlAction::Cancel,
                },
            )
            .await
            .expect("node test cancellation accepted");
        let cancelled = cancel_fixture
            .host
            .take_execution_result(context(), take_node_test_request(&start))
            .await
            .expect("cancelled node test result");
        let cancelled_json: Value =
            serde_json::from_slice(&cancelled.result_json).expect("cancelled result JSON");

        // Assert
        assert_eq!(receipt.message, "node test cancellation requested");
        assert_eq!(cancelled.status, "cancelled");
        assert_eq!(cancelled_json["error"]["code"], "CANCELLED");
    });
}

#[test]
fn interrupted_node_test_result_delivery_cannot_be_recovered() {
    run_with_large_stack(|| async {
        // Arrange
        let fixture = node_test_fixture("ACME.TEST:CAPTURE", false, 0, true);
        let started_waiter = Arc::clone(&fixture.started);
        let started_signal = started_waiter.notified();
        tokio::pin!(started_signal);
        started_signal.as_mut().enable();

        // Act
        let started = fixture
            .host
            .start_node_test(context(), node_test_request())
            .await
            .expect("node test accepted");
        started_signal.await;
        let result_host = Arc::clone(&fixture.host);
        let result_request = take_node_test_request(&started);
        let waiter = tokio::spawn(async move {
            result_host
                .take_execution_result(context(), result_request)
                .await
        });
        TaskYieldNow().await;
        waiter.abort();
        let _ = waiter.await;
        fixture.release.notify_one();
        let execution = started.execution.clone().expect("execution reference");
        let core_execution = ExecutionRef::new(execution.execution_id.clone(), execution.run_id)
            .expect("execution ref");
        TimeTimeout(TimeDuration::from_secs(2), async {
            loop {
                let detail = fixture
                    .host
                    .get_execution(
                        context(),
                        ControlScope {
                            organization: "test-org".into(),
                            namespace: "test".into(),
                            environment: "local".into(),
                        },
                        core_execution.clone(),
                    )
                    .await;
                if detail.is_err() {
                    break;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("lost result session was purged");
        let retry = fixture
            .host
            .take_execution_result(context(), take_node_test_request(&started))
            .await;

        // Assert
        assert_eq!(
            retry.expect_err("lost result is not recoverable").code,
            ControlErrorCode::NotFound
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn unsupported_node_tests_are_classified_before_operator_dispatch() {
    run_with_large_stack(|| async {
        // Arrange
        let fixture = node_test_fixture("DELAY", false, 0, false);

        // Act
        let error = fixture
            .host
            .start_node_test(context(), node_test_request())
            .await
            .expect_err("control-flow operator cannot run individually");

        // Assert
        assert_eq!(error.code, ControlErrorCode::InvalidArgument);
        assert_eq!(error.envelope.code, ErrorCode::UnsupportedOperator);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn node_test_preflight_rejects_missing_nodes_invalid_mappings_and_unknown_operators() {
    run_with_large_stack(|| async {
        // Arrange
        let missing_node_fixture = node_test_fixture("ACME.TEST:CAPTURE", false, 0, false);
        let mut missing_node_request = node_test_request();
        missing_node_request.node_id = "not-in-draft".into();

        // Act
        let missing_node = missing_node_fixture
            .host
            .start_node_test(context(), missing_node_request)
            .await
            .expect_err("missing node must fail preflight");

        // Assert
        assert_eq!(missing_node.code, ControlErrorCode::NotFound);
        assert_eq!(missing_node_fixture.calls.load(Ordering::SeqCst), 0);

        // Arrange
        let mut invalid_document = node_test_document("ACME.TEST:CAPTURE", false);
        invalid_document
            .nodes
            .iter_mut()
            .find(|node| node.id == "target")
            .expect("target node")
            .input
            .insert("missing".into(), Value::String("@variables.missing".into()));
        let invalid_fixture =
            build_node_test_fixture(invalid_document, 0, false, false, "unused".into());

        // Act
        let invalid_mapping = invalid_fixture
            .host
            .start_node_test(context(), node_test_request())
            .await
            .expect_err("unresolved mapping must fail preflight");

        // Assert
        assert_eq!(invalid_mapping.code, ControlErrorCode::InvalidArgument);
        assert_eq!(invalid_fixture.calls.load(Ordering::SeqCst), 0);

        // Arrange
        let unknown_operator_fixture = node_test_fixture("ACME.TEST:MISSING", false, 0, false);

        // Act
        let unknown_operator = unknown_operator_fixture
            .host
            .start_node_test(context(), node_test_request())
            .await
            .expect_err("unregistered operator must fail preflight");

        // Assert
        assert_eq!(unknown_operator.code, ControlErrorCode::InvalidArgument);
        assert_eq!(unknown_operator_fixture.calls.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn node_test_requires_the_selected_hosts_bearer_before_loading_a_draft() {
    run_with_large_stack(|| async {
        // Arrange
        let fixture = node_test_fixture("ACME.TEST:CAPTURE", false, 0, false);
        let mut unauthorized = context();
        unauthorized.authorization = Some("Bearer invalid-token".into());

        // Act
        let denied = fixture
            .host
            .start_node_test(unauthorized, node_test_request())
            .await
            .expect_err("invalid Host credentials must be rejected");

        // Assert
        assert_eq!(denied.code, ControlErrorCode::Unauthenticated);
        assert_eq!(fixture.loads.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn node_test_redacts_secret_input_output_and_operator_error() {
    run_with_large_stack(|| async {
        // Arrange
        let mut document = node_test_document("ACME.TEST:CAPTURE", false);
        document
            .nodes
            .iter_mut()
            .find(|node| node.id == "target")
            .expect("target node")
            .input
            .insert("token".into(), Value::String("@secret.api_key".into()));
        let fixture =
            build_node_test_fixture(document.clone(), 0, false, true, "operator failed".into());

        // Act
        let started = fixture
            .host
            .start_node_test(context(), node_test_request())
            .await
            .expect("node test accepted");
        let result = fixture
            .host
            .take_execution_result(context(), take_node_test_request(&started))
            .await
            .expect("node test result");
        let result_text = String::from_utf8_lossy(&result.result_json);
        let result_json: Value =
            serde_json::from_slice(&result.result_json).expect("node test result JSON");

        // Assert
        assert!(!result_text.contains("node-test-secret-canary"));
        assert_ne!(
            result_json["resolvedInput"]["token"],
            "node-test-secret-canary"
        );
        assert_ne!(result_json["output"]["token"], "node-test-secret-canary");

        // Arrange
        let error_fixture = build_node_test_fixture(
            document,
            1,
            false,
            true,
            "operator error: node-test-secret-canary".into(),
        );

        // Act
        let started = error_fixture
            .host
            .start_node_test(context(), node_test_request())
            .await
            .expect("node test accepted");
        let result = error_fixture
            .host
            .take_execution_result(context(), take_node_test_request(&started))
            .await
            .expect("failed node test result");
        let result_text = String::from_utf8_lossy(&result.result_json);
        let result_json: Value =
            serde_json::from_slice(&result.result_json).expect("node test result JSON");

        // Assert
        assert_eq!(result.status, "failed");
        assert!(!result_text.contains("node-test-secret-canary"));
        assert_ne!(
            result_json["resolvedInput"]["token"],
            "node-test-secret-canary"
        );
        assert!(
            !result_json["error"]["message"]
                .as_str()
                .expect("error message")
                .contains("node-test-secret-canary")
        );
    });
}

/// Runtime event sink that accepts every event, so pending deliveries are live obligations.
struct AcceptingEventSink;

#[async_trait]
impl RuntimeEventSink for AcceptingEventSink {
    async fn emit(&self, _context: &NodeContext, _event: RuntimeEvent) -> Result<(), CoreError> {
        Ok(())
    }
}

/// Stateless Host composed around caller-owned volatile stores and its real cleanup coordinator.
struct StatelessCleanupHarness {
    host: Arc<EmbeddedControlHost>,
    queue: Arc<VolatileJobQueue>,
    cleanup: Arc<VolatileExecutionCleanup>,
}

impl StatelessCleanupHarness {
    async fn new(reservation_ms: u64) -> Self {
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
        let builder = HostBuilder::in_memory_with(Arc::clone(&queue), store);
        Self::compose(builder, queue, reservation_ms).await
    }

    async fn with_event_sink(reservation_ms: u64) -> Self {
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
        let builder = HostBuilder::in_memory_with(Arc::clone(&queue), store)
            .event_sink(Arc::new(AcceptingEventSink));
        Self::compose(builder, queue, reservation_ms).await
    }

    async fn compose(
        builder: HostBuilder,
        queue: Arc<VolatileJobQueue>,
        reservation_ms: u64,
    ) -> Self {
        let runtime_host = builder
            .limits(LimitSet {
                terminal_execution_retention_ms: 1,
                ..LimitSet::default()
            })
            .builtins_all()
            .build()
            .expect("in-memory host");
        let runtime = FlektorRuntime::from_host(runtime_host).expect("runtime");
        let host = EmbeddedControlHost::from_runtime_with_options(
            "a".repeat(64),
            runtime,
            None,
            EmbeddedControlOptions {
                require_graph_admission: false,
                result_reservation: ResultReservationWindow::try_from(reservation_ms)
                    .expect("reservation window"),
                ..EmbeddedControlOptions::default()
            },
        )
        .expect("stateless host");
        configure_test_scope(&host);
        let cleanup = host
            .volatile_cleanup()
            .await
            .expect("volatile host exposes its cleanup coordinator");
        Self {
            host,
            queue,
            cleanup,
        }
    }

    fn control_scope() -> ControlScope {
        ControlScope {
            organization: "test-org".into(),
            namespace: "test".into(),
            environment: "local".into(),
        }
    }

    fn execution(execution_id: &str) -> ExecutionRef {
        ExecutionRef::new(execution_id, "run-0").expect("execution reference")
    }

    fn take(
        &self,
        execution_id: &str,
    ) -> JoinHandle<Result<pb::TakeExecutionResultResponse, ControlError>> {
        let host = Arc::clone(&self.host);
        let execution_id = execution_id.to_owned();
        tokio::spawn(async move {
            host.take_execution_result(
                context(),
                pb::TakeExecutionResultRequest {
                    scope: Some(scope()),
                    execution: Some(pb::ExecutionRef {
                        execution_id,
                        run_id: "run-0".into(),
                    }),
                },
            )
            .await
        })
    }

    fn waiting_document(workflow_id: &str, correlation: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "apiVersion": "1.0.0",
            "workflow": { "id": workflow_id, "entry": ["wait"] },
            "nodes": [{
                "id": "wait",
                "operation": "wait_event",
                "input": {
                    "eventName": "cleanup.wait",
                    "correlationKey": correlation,
                    "timeoutMs": 30_000
                }
            }],
            "eventCatalog": {
                "revision": "1",
                "events": {
                    "cleanup.wait": { "name": "cleanup.wait", "schema": { "type": "object" } }
                }
            }
        }))
        .expect("waiting workflow document")
    }

    async fn running_revision(&self, execution: &ExecutionRef) -> i64 {
        TimeTimeout(Duration::from_secs(5), async {
            loop {
                if let Ok(detail) = self
                    .host
                    .get_execution(context(), Self::control_scope(), execution.clone())
                    .await
                    && let Some(summary) = detail.summary
                    && summary.status == "running"
                {
                    return summary.revision;
                }
                Settle::turns(1).await;
            }
        })
        .await
        .expect("execution entered the running state")
    }

    async fn cancel(&self, execution: &ExecutionRef, revision: i64) {
        self.host
            .submit_control(
                context(),
                ExecutionControlRequest {
                    scope: Self::control_scope(),
                    execution: execution.clone(),
                    command_id: format!("{}-cancel", execution.execution_id),
                    expected_revision: revision,
                    reason: "cleanup test".into(),
                    action: RemoteControlAction::Cancel,
                },
            )
            .await
            .expect("cancel execution");
    }

    async fn wait_released(&self, execution: &ExecutionRef) {
        TimeTimeout(Duration::from_secs(5), async {
            loop {
                if self
                    .cleanup
                    .inventory(execution)
                    .expect("inventory")
                    .is_released()
                {
                    return;
                }
                Settle::turns(1).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "terminal execution was released: {:?}",
                self.cleanup.inventory(execution)
            )
        });
    }

    async fn put_state(&self, scope: StateScope, key: &str) {
        self.cleanup
            .state()
            .apply(
                &NodeContext::new(),
                StateMutation {
                    scope,
                    operations: vec![StateOperation::Set {
                        key: StateKey::user(key).expect("state key"),
                        value: json!(1),
                        expected_revision: Some(0),
                    }],
                    fencing_token: None,
                },
            )
            .await
            .expect("write state");
    }

    fn restore_view(&self, execution: &ExecutionRef, status: &str, root: Option<&ExecutionRef>) {
        let snapshot =
            serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot");
        let mut metadata = json!({
            "now": "2026-01-02T03:04:05Z",
            "namespace": "test",
            "environment": "local",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot,
        });
        if let Some(root) = root {
            metadata["rootExecution"] = serde_json::to_value(root).expect("root reference");
        }
        let view = serde_json::from_value(json!({
            "schema_version": 1,
            "execution": execution,
            "definition": {
                "api_version": "1.0.0",
                "workflow": {"id": "cleanup", "event_schema": {"type": "object"}},
                "nodes": []
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "state": {},
            "metadata": metadata,
            "status": status,
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .expect("execution view");
        self.cleanup
            .store()
            .restore_view(view)
            .expect("restore execution view");
    }

    async fn retain_obligations(&self, execution: &ExecutionRef) {
        self.queue
            .enqueue(
                &NodeContext::new(),
                Job {
                    schema_version: NORMALIZED_SCHEMA_VERSION,
                    execution: execution.clone(),
                    invocation_id: InvocationId::new("publication").expect("invocation id"),
                    namespace: "test".into(),
                    environment: "local".into(),
                    enqueued_at: None,
                    generation: 0,
                    definition_hash: DefinitionHash::legacy_empty(),
                    transition_id: TransitionId::new("publication").expect("transition id"),
                    node: JobNodeRef::named("publish").expect("job node reference"),
                    kind: JobKind::PublishEvent,
                },
            )
            .await
            .expect("enqueue publication");
        self.cleanup
            .store()
            .enqueue_event_deliveries(
                &NodeContext::new(),
                vec![EventDelivery {
                    delivery_id: format!("{}-delivery", execution.execution_id),
                    event: RuntimeEvent {
                        execution: execution.clone(),
                        ..RuntimeEvent::default()
                    },
                    status: EventDeliveryStatus::Pending,
                    ..EventDelivery::default()
                }],
            )
            .await
            .expect("record delivery");
        self.cleanup
            .store()
            .track_flow_control_release(execution, "release-1", Utc::now());
    }

    async fn clean(&self, execution: &ExecutionRef) -> CleanupReport {
        self.cleanup
            .cleanup_execution(&NodeContext::new(), &Self::control_scope(), execution)
            .await
            .expect("cleanup execution")
    }
}

#[test]
fn stateless_cleanup_releases_execution_scoped_state_promises_and_timers() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::new(5_000).await;
        let execution = StatelessCleanupHarness::execution("cleanup-scoped");
        let result = harness.take("cleanup-scoped");
        let mut request =
            stateless_start_request("cleanup-scoped-workflow", "cleanup-scoped", 1, true);
        request.workflow_json =
            StatelessCleanupHarness::waiting_document("cleanup-scoped-workflow", "cleanup-scoped");
        harness
            .host
            .start_execution(context(), request)
            .await
            .expect("start waiting workflow");
        let revision = harness.running_revision(&execution).await;
        harness
            .put_state(StateScope::Execution(execution.clone()), "local")
            .await;
        harness
            .put_state(StateScope::RootExecution(execution.clone()), "root")
            .await;
        harness
            .cleanup
            .promises()
            .create(
                &NodeContext::new(),
                PromiseRef::new(execution.clone(), "approval").expect("promise"),
                None,
            )
            .await
            .expect("create promise");
        harness
            .cleanup
            .scheduler()
            .schedule(
                &NodeContext::new(),
                None,
                ScheduleRequest {
                    execution: execution.clone(),
                    invocation_id: "invocation".into(),
                    node_id: "timer".into(),
                    node: NodeDefinition {
                        id: "timer".into(),
                        ..NodeDefinition::default()
                    },
                    wake_at: Utc::now() + ChronoDuration::hours(1),
                    payload: Default::default(),
                },
            )
            .await
            .expect("schedule timer");

        // Act
        harness.cancel(&execution, revision).await;
        let outcome = TimeTimeout(Duration::from_secs(5), result)
            .await
            .expect("terminal result deadline")
            .expect("result task")
            .expect("terminal result");
        harness.wait_released(&execution).await;

        // Assert
        let inventory = harness.cleanup.inventory(&execution).expect("inventory");
        assert_eq!(outcome.status, "cancelled");
        assert_eq!(inventory.execution_state_entries, 0);
        assert_eq!(inventory.root_state_entries, 0);
        assert_eq!(inventory.promises, 0);
        assert_eq!(inventory.timers, 0);
        assert!(!inventory.execution_view);
    });
}

#[test]
fn stateless_cleanup_keeps_workflow_namespace_and_entity_state() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::new(5_000).await;
        let execution = StatelessCleanupHarness::execution("cleanup-shared");
        let workflow = StateScope::Workflow(WorkflowStateScope {
            namespace: "test".into(),
            environment: "local".into(),
            workflow_id: "cleanup-shared-workflow".into(),
        });
        let namespace = StateScope::Namespace(NamespaceStateScope {
            namespace: "test".into(),
            environment: "local".into(),
            name: "shared".into(),
        });
        harness.put_state(workflow.clone(), "workflow").await;
        harness.put_state(namespace.clone(), "namespace").await;
        let result = harness.take("cleanup-shared");

        // Act
        harness
            .host
            .start_execution(
                context(),
                stateless_mapping_start_request("cleanup-shared-workflow", "cleanup-shared", true),
            )
            .await
            .expect("start mapping workflow");
        result.await.expect("result task").expect("terminal result");
        harness.wait_released(&execution).await;

        // Assert
        assert_eq!(harness.cleanup.state().scope_len(&workflow), 1);
        assert_eq!(harness.cleanup.state().scope_len(&namespace), 1);
    });
}

#[test]
fn stateless_cleanup_releases_root_execution_state_only_when_root_terminates() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::new(5_000).await;
        let root = StatelessCleanupHarness::execution("cleanup-root");
        let child = StatelessCleanupHarness::execution("cleanup-root-child");
        harness.restore_view(&child, "running", Some(&root));
        harness
            .put_state(StateScope::RootExecution(root.clone()), "root")
            .await;
        let result = harness.take("cleanup-root");
        harness
            .host
            .start_execution(
                context(),
                stateless_mapping_start_request("cleanup-root-workflow", "cleanup-root", true),
            )
            .await
            .expect("start root workflow");
        result.await.expect("result task").expect("terminal result");
        TimeTimeout(Duration::from_secs(5), async {
            while harness.cleanup.store().holds_execution_view(&root) {
                Settle::turns(1).await;
            }
        })
        .await
        .expect("root execution was purged");
        let kept_while_child_runs = harness
            .cleanup
            .state()
            .scope_len(&StateScope::RootExecution(root.clone()));
        harness.restore_view(&child, "succeeded", Some(&root));

        // Act
        let report = harness.clean(&child).await;

        // Assert
        assert_eq!(kept_while_child_runs, 1);
        assert_eq!(report.state_entries_removed, 1);
        assert_eq!(
            harness
                .cleanup
                .state()
                .scope_len(&StateScope::RootExecution(root)),
            0
        );
    });
}

#[test]
fn stateless_cleanup_is_idempotent_and_returns_zero_on_second_call() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::new(5_000).await;
        let execution = StatelessCleanupHarness::execution("cleanup-idempotent");
        let result = harness.take("cleanup-idempotent");
        harness
            .host
            .start_execution(
                context(),
                stateless_mapping_start_request(
                    "cleanup-idempotent-workflow",
                    "cleanup-idempotent",
                    true,
                ),
            )
            .await
            .expect("start workflow");
        result.await.expect("result task").expect("terminal result");
        harness.wait_released(&execution).await;

        // Act
        let report = harness.clean(&execution).await;

        // Assert
        assert!(report.released_nothing());
        assert!(report.purge.retained.is_empty());
    });
}

#[test]
fn stateless_purge_report_lists_retained_obligation_classes() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::with_event_sink(5_000).await;
        let execution = StatelessCleanupHarness::execution("cleanup-retained");
        harness.restore_view(&execution, "succeeded", None);
        harness.retain_obligations(&execution).await;

        // Act
        let report = harness.clean(&execution).await;

        // Assert
        assert_eq!(
            report.purge.retained,
            vec![
                "publish_event_jobs".to_owned(),
                "undelivered_event_deliveries".to_owned(),
                "unacknowledged_flow_control_releases".to_owned(),
            ]
        );
        assert!(
            RetainedObligation::ALL
                .into_iter()
                .all(|obligation| report.purge.retains(obligation))
        );
        assert!(!format!("{:?}", report.purge.retained).contains("cleanup-retained"));
    });
}

#[test]
fn stateless_retained_obligations_drain_after_publication_delivery_and_acknowledgement() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::with_event_sink(5_000).await;
        let execution = StatelessCleanupHarness::execution("cleanup-drain");
        harness.restore_view(&execution, "succeeded", None);
        harness.retain_obligations(&execution).await;
        let retained = harness.clean(&execution).await;
        let store = Arc::clone(harness.cleanup.store());

        // Act
        let publication = harness
            .queue
            .receive(&NodeContext::new())
            .await
            .expect("receive publication");
        publication
            .control
            .ack(&NodeContext::new())
            .await
            .expect("ack publication");
        let mut delivery = store
            .lease_event_deliveries(&NodeContext::new(), Utc::now(), Duration::from_secs(30), 8)
            .await
            .expect("lease delivery")
            .pop()
            .expect("leased delivery");
        delivery.status = EventDeliveryStatus::Delivered;
        store
            .settle_event_delivery(&NodeContext::new(), delivery)
            .await
            .expect("settle delivery");
        store
            .ack_flow_control_release(
                &NodeContext::new(),
                &ReleaseFlowControl {
                    execution: execution.clone(),
                    transition_id: "release-1".into(),
                },
            )
            .await
            .expect("ack flow-control release");
        let drained = harness.clean(&execution).await;

        // Assert
        assert_eq!(retained.purge.retained.len(), 3);
        assert!(drained.purge.retained.is_empty());
        assert!(
            harness
                .cleanup
                .inventory(&execution)
                .expect("inventory")
                .is_released()
        );
    });
}

#[test]
fn stateless_second_take_after_purge_expires_with_not_found() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::new(1_000).await;
        let execution = StatelessCleanupHarness::execution("cleanup-second-take");
        let first = harness.take("cleanup-second-take");
        harness
            .host
            .start_execution(
                context(),
                stateless_mapping_start_request(
                    "cleanup-second-take-workflow",
                    "cleanup-second-take",
                    true,
                ),
            )
            .await
            .expect("start workflow");
        first.await.expect("result task").expect("first delivery");
        harness.wait_released(&execution).await;

        // Act
        let started_at = TimeInstant::now();
        let second = harness
            .take("cleanup-second-take")
            .await
            .expect("second result task");

        // Assert
        assert_eq!(
            second
                .expect_err("purged result is not delivered again")
                .code,
            ControlErrorCode::NotFound
        );
        assert!(started_at.elapsed() >= Duration::from_millis(1_000));
    });
}

#[tokio::test(start_paused = true)]
async fn stateless_orphan_reservation_expires_after_the_configured_window() {
    // Arrange
    let harness = StatelessCleanupHarness::new(1_000).await;
    let started_at = TimeInstant::now();

    // Act
    let orphan = harness
        .take("cleanup-orphan")
        .await
        .expect("orphan result task");

    // Assert
    assert_eq!(
        orphan.expect_err("orphan reservation expires").code,
        ControlErrorCode::NotFound
    );
    assert_eq!(started_at.elapsed(), Duration::from_millis(1_000));
}

#[test]
fn stateless_abandoned_subscription_removes_only_its_own_registration() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::new(60_000).await;
        let abandoned = harness.take("cleanup-abandoned");
        Settle::turns(1).await;
        abandoned.abort();
        let _ = abandoned.await;
        let current = harness.take("cleanup-abandoned");

        // Act
        harness
            .host
            .start_execution(
                context(),
                stateless_mapping_start_request(
                    "cleanup-abandoned-workflow",
                    "cleanup-abandoned",
                    true,
                ),
            )
            .await
            .expect("start workflow");
        let outcome = TimeTimeout(Duration::from_secs(5), current)
            .await
            .expect("terminal result deadline")
            .expect("result task")
            .expect("current subscriber receives the outcome");

        // Assert
        assert!(matches!(outcome.status.as_str(), "succeeded" | "completed"));
    });
}

#[test]
fn stateless_failed_start_removes_the_reservation() {
    run_with_large_stack(|| async {
        // Arrange
        let harness = StatelessCleanupHarness::new(60_000).await;
        let waiter = harness.take("cleanup-failed-start");
        let mut request = stateless_mapping_start_request(
            "cleanup-failed-start-workflow",
            "cleanup-failed-start",
            true,
        );
        request.workflow_json = Vec::new();
        request.registered_workflow_id = "cleanup-missing-workflow".into();
        request.registered_workflow_version = "1.0.0".into();

        // Act
        let started = harness.host.start_execution(context(), request).await;
        let waited = TimeTimeout(Duration::from_secs(2), waiter)
            .await
            .expect("waiter ends before the reservation window")
            .expect("result task");
        let retry = harness.take("cleanup-failed-start");
        Settle::turns(1).await;

        // Assert
        assert!(started.is_err());
        assert_eq!(
            waited.expect_err("failed start ends the reservation").code,
            ControlErrorCode::NotFound
        );
        assert!(
            !retry.is_finished(),
            "a new reservation registers without conflict"
        );
        retry.abort();
    });
}

#[test]
fn control_page_size_remains_at_startup_value_after_runtime_config_reload() {
    run_with_large_stack(|| async {
        // Arrange
        let queue = VolatileJobQueue::new(32);
        let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
        let runtime_host = HostBuilder::in_memory_with(queue, store)
            .builtins_all()
            .build()
            .expect("in-memory host");
        let runtime = FlektorRuntime::from_host(runtime_host).expect("runtime");
        let manager = runtime.runtime_config();
        let host =
            EmbeddedControlHost::from_runtime("a".repeat(64), runtime).expect("embedded host");
        configure_test_scope(&host);
        let mut lowered = EngineRuntimeConfig::default();
        lowered.server.max_control_page_size = 16;
        let values = serde_json::to_value(&lowered)
            .expect("config json")
            .as_object()
            .expect("config object")
            .clone();
        let scope = || ControlScope {
            organization: "test-org".into(),
            namespace: "test".into(),
            environment: "local".into(),
        };

        // Act
        let before = host
            .info(context(), scope())
            .await
            .expect("info")
            .max_page_size;
        manager
            .apply(RuntimeConfigSnapshot::new("lowered", values))
            .await
            .expect("reload");
        let after = host
            .info(context(), scope())
            .await
            .expect("info")
            .max_page_size;
        let pending_restart = manager.status().await.pending_restart;

        // Assert
        assert_eq!(before, 256);
        assert_eq!(after, before);
        assert!(
            pending_restart.contains(&"server.maxControlPageSize"),
            "the lowered page size is reported as pending restart"
        );
    });
}

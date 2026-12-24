#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::time::Duration;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify as SyncNotify;
use tokio::time::error::Elapsed as TimeErrorElapsed;
use tokio::time::sleep as TimeSleep;

use async_trait::async_trait;
use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionContext, NodeContext};
use flektor_contracts::domain::{
    context::{ExecutionRef, Principal, PrincipalKind, ProductScope},
    error::{CoreError, FlektorError},
    state::{Job, StateMapExt},
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance, MIGRATION_MAP_FORMAT,
        MigrationMap, MigrationNodeMapping, NodeStatus, WorkflowProgram, WorkflowRegistration,
        WorkflowStatus,
    },
};
use flektor_contracts::ports::{
    AcceptedTokens, AuthorizationDecision, AuthorizationDenyReason, AuthorizationPermission,
    AuthorizationPort, AuthorizationRequest, BatchLedgerConnectorKey, BatchPreviewConnectorKey,
    EventDeliveryPolicy, EventEnvelope, EventIngressPort, EventIngressRequest, EventIngressScope,
    EventPort, ExecutionJournalStore, ExecutionStore, ExecutionVisibilityQueryConnectorKey,
    ExecutionVisibilityQueryPort, IdentityError, JobConsumer, JobControl, JobDelivery, JobQueue,
    RequestIdentityVerifier, VerifiedIdentity, VisibilityCount, VisibilityFilter, VisibilityQuery,
    VisibilityQueryError, VisibilityQueryPage,
};
use flektor_contracts::ports::{EffectClass, EffectDeclaration};
use flektor_host::host::FlektorRuntime;
use flektor_host::host::HostBuilder;
use flektor_host::protocol_impl::{
    control::{CONTROL_PROTOCOL, ControlHost, ControlRequestContext},
    embedded_host::EmbeddedControlHost,
    flektor_control_v1 as pb,
};
use flektor_host::storage_postgres_implementation::{
    LeasedPostgresJob, PostgresBase, PostgresBatchLedgerStore, PostgresBatchPreviewStore,
    PostgresJobOutbox, PostgresModule, PostgresOptions, PostgresStorage, PostgresTls,
    PostgresVisibilityIndexer, PostgresVisibilityQuery, TlsMode, VisibilityCursorKeys,
    VisibilityOptions,
};
use flektor_plugin_sdk::{
    Invocation, OperatorDescriptor, OperatorError, OperatorHandler, OperatorOutput,
    OperatorRegistration, SecretHandleResolver, StaticConnectorPackage,
};
use flektor_runtime::composition::internal::{EngineRuntimeConfig, StartOptions};
use flektor_runtime::event_ingress::DurableEventBroker;
use flektor_runtime::execution::SystemClock;
use flektor_sdk::runtime::WorkflowSource;
use serde_json::json;
use testcontainers_modules::postgres::Postgres;
use tokio::{task::yield_now, time::timeout};

const TOKEN: &str = "batch-startup-startup-test-token-0123456789abcdef";
const WORKFLOW_ID: &str = "batch-startup-startup-workflow";
const FAILED_NODE: &str = "recover";
const OPERATOR_KIND: &str = "ACME.RECOVERY:STARTUP";
const MIGRATION_WORKFLOW_ID: &str = "batch-startup-migration-workflow";
const MIGRATION_OPERATOR_KIND: &str = "ACME.MIGRATION:STEP";

struct TestSecretResolver(String);

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/test-dsn" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ));
        }
        Ok(self.0.as_bytes().to_vec())
    }
}

struct RecoveryProvider {
    fail_initially: AtomicBool,
    successful_effects: AtomicUsize,
}

impl RecoveryProvider {
    fn new() -> Self {
        Self {
            fail_initially: AtomicBool::new(true),
            successful_effects: AtomicUsize::new(0),
        }
    }
}

#[derive(Default)]
struct MigrationProvider {
    hold_next_lease: AtomicBool,
    invocation_entered: SyncNotify,
    release_invocation: SyncNotify,
}

impl MigrationProvider {
    fn hold_next_lease(&self) {
        self.hold_next_lease.store(true, Ordering::Release);
    }

    async fn wait_for_invocation(&self) -> Result<(), TimeErrorElapsed> {
        timeout(Duration::from_secs(10), self.invocation_entered.notified()).await
    }

    fn release(&self) {
        self.release_invocation.notify_one();
    }
}

#[async_trait]
impl OperatorHandler for RecoveryProvider {
    async fn invoke(&self, _invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        if self.fail_initially.load(Ordering::Acquire) {
            return Err(OperatorError::new(
                "RECOVERY_FIXTURE_INITIAL_FAILURE",
                "simulated initial provider failure",
            ));
        }
        self.successful_effects.fetch_add(1, Ordering::AcqRel);
        Ok(OperatorOutput {
            output: json!({"recovered": true}),
            ..OperatorOutput::default()
        })
    }
}

#[async_trait]
impl OperatorHandler for MigrationProvider {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        let should_hold = invocation.operation_kind == MIGRATION_OPERATOR_KIND
            && self.hold_next_lease.swap(false, Ordering::AcqRel);
        if should_hold {
            self.invocation_entered.notify_one();
            self.release_invocation.notified().await;
        }
        Ok(OperatorOutput {
            output: json!({"completed": true}),
            ..OperatorOutput::default()
        })
    }
}

#[derive(Default)]
struct RecoveryAuthorization {
    allow_recovery: AtomicBool,
}

#[async_trait]
impl AuthorizationPort for RecoveryAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        if request.permission == AuthorizationPermission::ExecutionBulk
            && !self.allow_recovery.load(Ordering::Acquire)
        {
            return Ok(AuthorizationDecision::Deny {
                decision_id: "startup-recovery-revoked".into(),
                reason: AuthorizationDenyReason::PermissionDenied,
            });
        }
        Ok(AuthorizationDecision::Allow {
            decision_id: "startup-recovery-allow".into(),
            policy_revision: "startup-recovery-test".into(),
            granting_permission: request.permission,
        })
    }
}

struct TestIdentityVerifier {
    accepted_tokens: Arc<AcceptedTokens>,
}

struct PostgresOutboxQueue {
    outbox: PostgresJobOutbox,
    owner: String,
}

impl PostgresOutboxQueue {
    fn new(storage: PostgresStorage, owner: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            outbox: PostgresJobOutbox::new(storage),
            owner: owner.into(),
        })
    }

    fn delivery(&self, leased: LeasedPostgresJob) -> JobDelivery {
        JobDelivery {
            job: leased.job.clone(),
            control: Arc::new(PostgresOutboxJobControl {
                outbox: self.outbox.clone(),
                job_id: leased.job_id,
                job: leased.job,
            }),
        }
    }
}

struct PostgresOutboxJobControl {
    outbox: PostgresJobOutbox,
    job_id: String,
    job: Job,
}

#[async_trait]
impl JobControl for PostgresOutboxJobControl {
    async fn ack(&self, _context: &NodeContext) -> Result<(), CoreError> {
        self.outbox.acknowledge(&self.job_id).await
    }

    async fn retry(
        &self,
        context: &NodeContext,
        _error: &CoreError,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.outbox
            .enqueue_retry(context, &self.job_id, self.job.clone(), delay)
            .await
            .map(|_| ())
    }
}

#[async_trait]
impl JobQueue for PostgresOutboxQueue {
    async fn enqueue(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        self.outbox.enqueue(context, job, Duration::ZERO).await?;
        Ok(())
    }

    async fn enqueue_after(
        &self,
        context: &NodeContext,
        job: Job,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.outbox.enqueue(context, job, delay).await?;
        Ok(())
    }
}

#[async_trait]
impl JobConsumer for PostgresOutboxQueue {
    async fn receive_batch(
        &self,
        _context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        self.outbox
            .lease_pending(&self.owner, Duration::from_secs(5), limit)
            .await
            .map(|jobs| jobs.into_iter().map(|job| self.delivery(job)).collect())
    }
}

#[async_trait]
impl RequestIdentityVerifier for TestIdentityVerifier {
    async fn verify(
        &self,
        token: &str,
        expected_audience: &str,
        now: chrono::DateTime<Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        if expected_audience != CONTROL_PROTOCOL || !self.accepted_tokens.accepts(token, now) {
            return Err(IdentityError::BadSignature);
        }
        Ok(VerifiedIdentity {
            principal: Principal {
                subject: "batch-startup-startup-owner".into(),
                kind: PrincipalKind::User,
                on_behalf_of: Some("incident-commander".into()),
            },
            issuer: "batch-startup-startup-test".into(),
            key_id: "batch-startup-startup-test-key".into(),
            expires_at: now + chrono::Duration::minutes(5),
        })
    }

    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        Some(Arc::clone(&self.accepted_tokens))
    }
}

fn recovery_provider_package(provider: Arc<RecoveryProvider>) -> StaticConnectorPackage {
    let descriptor = OperatorDescriptor {
        kind: OPERATOR_KIND.into(),
        schema_version: 1,
        label: "startup recovery test provider".into(),
        description: "Fails once and records recovery effects.".into(),
        category: "test".into(),
        icon: "box".into(),
        config_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
        ..OperatorDescriptor::default()
    };
    StaticConnectorPackage::from_registrations(
        "acme.recovery",
        "acme.recovery",
        "1.0.0",
        vec![OperatorRegistration::new(descriptor, provider)],
    )
}

fn migration_provider_package(provider: Arc<MigrationProvider>) -> StaticConnectorPackage {
    let descriptor = OperatorDescriptor {
        kind: MIGRATION_OPERATOR_KIND.into(),
        schema_version: 1,
        label: "startup migration test provider".into(),
        description: "Holds one invocation while a batch migration preview is inspected.".into(),
        category: "test".into(),
        icon: "box".into(),
        config_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({"terminal": false, "inputs": {"min": 1}})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
        ..OperatorDescriptor::default()
    };
    StaticConnectorPackage::from_registrations(
        "acme.migration",
        "acme.migration",
        "1.0.0",
        vec![OperatorRegistration::new(descriptor, provider)],
    )
}

fn workflow_source() -> WorkflowSource {
    WorkflowSource::Json(
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": WORKFLOW_ID, "entry": [FAILED_NODE]},
            "nodes": [{"id": FAILED_NODE, "operation": OPERATOR_KIND, "input": {}}]
        })
        .to_string(),
    )
}

fn workflow_registration(scope: ProductScope) -> WorkflowRegistration {
    let document = workflow_source()
        .normalize()
        .expect("normalize startup recovery workflow");
    WorkflowRegistration {
        scope,
        definition_id: WORKFLOW_ID.into(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: DefinitionLifecycle::Validated,
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: None,
    }
}

fn migration_workflow_registration(
    scope: ProductScope,
    version: Version,
    is_target: bool,
) -> WorkflowRegistration {
    let mapped_node = if is_target { "mapped_v2" } else { "mapped" };
    let changed_node_input = if is_target {
        json!({"revision": 2})
    } else {
        json!({"revision": 1})
    };
    let document = WorkflowSource::Json(
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": MIGRATION_WORKFLOW_ID, "entry": ["lease"]},
            "nodes": [
                {"id": "lease", "operation": MIGRATION_OPERATOR_KIND, "input": {}},
                {"id": "gate_a", "operation": "wait_event", "input": {
                    "eventName": "node.batch-migration.gate_a",
                    "correlationKey": "batch-migration-gate_a",
                    "timeoutMs": 60000
                }, "policies": {"timeout": 60000}},
                {"id": mapped_node, "operation": MIGRATION_OPERATOR_KIND, "input": {}},
                {"id": "gate_b", "operation": "wait_event", "input": {
                    "eventName": "node.batch-migration.gate_b",
                    "correlationKey": "batch-migration-gate_b",
                    "timeoutMs": 60000
                }, "policies": {"timeout": 60000}},
                {"id": "changed", "operation": MIGRATION_OPERATOR_KIND, "input": changed_node_input},
                {"id": "gate_c", "operation": "wait_event", "input": {
                    "eventName": "node.batch-migration.gate_c",
                    "correlationKey": "batch-migration-gate_c",
                    "timeoutMs": 60000
                }, "policies": {"timeout": 60000}}
            ],
            "edges": [
                {"from": "lease", "to": "gate_a"},
                {"from": "gate_a", "to": mapped_node},
                {"from": mapped_node, "to": "gate_b"},
                {"from": "gate_b", "to": "changed"},
                {"from": "changed", "to": "gate_c"}
            ]
        })
        .to_string(),
    )
    .normalize()
    .expect("normalize batch migration workflow");
    WorkflowRegistration {
        scope,
        definition_id: MIGRATION_WORKFLOW_ID.into(),
        version,
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: DefinitionLifecycle::Validated,
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: is_target.then(|| MigrationMap {
            format: MIGRATION_MAP_FORMAT.into(),
            nodes: vec![MigrationNodeMapping {
                from: "mapped".into(),
                to: "mapped_v2".into(),
            }],
            data: Vec::new(),
            defaults: Vec::new(),
        }),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The startup fixture wires storage, queue, authorization, both recovery stores, the visibility query, the provider, and scope explicitly so each test states what it replaces."
)]
async fn runtime(
    storage: &PostgresStorage,
    queue: Arc<PostgresOutboxQueue>,
    authorization: Arc<RecoveryAuthorization>,
    preview_store: Arc<PostgresBatchPreviewStore>,
    ledger_store: Arc<PostgresBatchLedgerStore>,
    visibility_query: Arc<dyn ExecutionVisibilityQueryPort>,
    provider: Arc<RecoveryProvider>,
    migration_provider: Arc<MigrationProvider>,
    scope: ProductScope,
    additional_workflows: Vec<WorkflowRegistration>,
) -> FlektorRuntime {
    let execution_store: Arc<dyn ExecutionStore> = Arc::new(storage.clone());
    let job_queue: Arc<dyn JobQueue> = queue.clone();
    let job_consumer: Arc<dyn JobConsumer> = queue;
    let event_broker = DurableEventBroker::new(
        execution_store.clone(),
        job_queue.clone(),
        Arc::new(SystemClock),
        EventDeliveryPolicy::default(),
    );
    let event_port: Arc<dyn EventPort> = event_broker.clone();
    let event_ingress_port: Arc<dyn EventIngressPort> = event_broker;
    let host = HostBuilder::in_memory()
        .store(execution_store)
        .queue(job_queue, job_consumer)
        .port("events", event_port)
        .expect("install PostgreSQL event port")
        .event_ingress(event_ingress_port)
        .authorization(authorization)
        .connector_port::<BatchPreviewConnectorKey>(preview_store)
        .connector_port::<BatchLedgerConnectorKey>(ledger_store)
        .connector_port::<ExecutionVisibilityQueryConnectorKey>(visibility_query)
        .install(recovery_provider_package(provider))
        .install(migration_provider_package(migration_provider))
        .build()
        .expect("compose startup recovery Host");
    let mut config = EngineRuntimeConfig::default();
    config.visibility.enabled = true;
    if !additional_workflows.is_empty() {
        config.worker.concurrency = 4;
        config.worker.receive_batch_size = 4;
    }
    config.recovery.max_batch_executions = 4;
    config.recovery.max_in_flight = 1;
    config.recovery.rate_per_second = 1;
    config.recovery.consecutive_failure_threshold = 20;
    let mut runtime = FlektorRuntime::from_host_with_runtime_config(host, config)
        .expect("build startup recovery runtime");
    runtime
        .register_workflow(workflow_registration(scope))
        .await
        .expect("register recovery workflow");
    for registration in additional_workflows {
        runtime
            .register_workflow(registration)
            .await
            .expect("register additional startup recovery workflow");
    }
    runtime.serve().expect("serve startup recovery runtime");
    runtime
}

async fn wait_for_node_status(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
    node: &str,
    expected: NodeStatus,
) {
    timeout(Duration::from_secs(30), async {
        loop {
            let context = NodeContext::new().with_execution(
                execution,
                "batch-startup-migration-test",
                &ExecutionContext {
                    scope: scope.clone(),
                    namespace: scope.project_id.clone(),
                    environment: scope.environment.clone(),
                    ..Default::default()
                },
            );
            if storage
                .load(&context, execution)
                .await
                .expect("read migration execution")
                .is_some_and(|view| {
                    let node_ready = view
                        .nodes
                        .get(node)
                        .is_some_and(|node| node.status == expected);
                    let wait_ready = expected != NodeStatus::Waiting
                        || view
                            .state
                            .subscriptions()
                            .entries()
                            .iter()
                            .any(|subscription| {
                                subscription.node == node && subscription.state.is_active()
                            });
                    node_ready && wait_ready
                })
            {
                return;
            }
            yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "execution {} did not reach node {} status {:?}",
            execution.execution_id, node, expected
        )
    });
}

async fn publish_migration_gate(
    runtime: &FlektorRuntime,
    scope: &ProductScope,
    execution: &ExecutionRef,
    node: &str,
) {
    let event_type = format!("node.batch-migration.{node}");
    let correlation_key = format!("batch-migration-{node}");
    let view = runtime
        .load_execution(execution)
        .await
        .expect("read migration gate execution")
        .expect("migration gate execution exists");
    let subscriptions = view.state.subscriptions();
    let matching_wait = subscriptions.entries().iter().any(|subscription| {
        subscription.node == node
            && subscription.state.is_active()
            && subscription
                .kind
                .matches_event(&event_type, &correlation_key)
    });
    assert!(
        matching_wait,
        "execution {} has no active wait for {event_type} with correlation {correlation_key}; waits for {node}: {:#?}",
        execution.execution_id,
        subscriptions
            .entries()
            .iter()
            .filter(|subscription| subscription.node == node)
            .collect::<Vec<_>>()
    );
    let receipt = runtime
        .publish_event(EventIngressRequest {
            scope: EventIngressScope {
                namespace: scope.project_id.clone(),
                environment: scope.environment.clone(),
            },
            event: EventEnvelope {
                event_type,
                event_id: format!("batch-migration-{}-{node}", execution.execution_id),
                correlation_key,
                scope: Some(scope.clone()),
                ..EventEnvelope::default()
            },
            target_execution: Some(execution.clone()),
            target_node: Some(node.into()),
            source_identity: None,
            event_catalog_digest: None,
        })
        .await
        .expect("publish migration gate event");
    assert_eq!(
        receipt.delivered_waits, 1,
        "signal did not reach the active wait for execution {} node {node}",
        execution.execution_id
    );
}

struct PurgeAfterVisibilityQuery {
    inner: PostgresVisibilityQuery,
    storage: PostgresStorage,
    scope: ProductScope,
    target: ExecutionRef,
    purged: AtomicBool,
}

#[async_trait]
impl ExecutionVisibilityQueryPort for PurgeAfterVisibilityQuery {
    async fn query(
        &self,
        scope: &ProductScope,
        query: VisibilityQuery,
    ) -> Result<VisibilityQueryPage, VisibilityQueryError> {
        let page = self.inner.query(scope, query).await?;
        if scope == &self.scope
            && !self.purged.load(Ordering::Acquire)
            && page
                .executions
                .iter()
                .any(|summary| summary.execution == self.target)
        {
            sqlx::query(
                "DELETE FROM flektor_executions
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND execution_id = $4 AND run_id = $5",
            )
            .bind(&self.scope.organization_id)
            .bind(&self.scope.project_id)
            .bind(&self.scope.environment)
            .bind(self.target.execution_id.as_str())
            .bind(self.target.run_id.as_str())
            .execute(self.storage.pool())
            .await
            .map_err(|_| VisibilityQueryError::Storage)?;
            self.purged.store(true, Ordering::Release);
        }
        Ok(page)
    }

    async fn count(
        &self,
        scope: &ProductScope,
        filter: VisibilityFilter,
    ) -> Result<VisibilityCount, VisibilityQueryError> {
        self.inner.count(scope, filter).await
    }
}

async fn postgres_is_available() -> bool {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP startup recovery: set FLEKTOR_TEST_SERVICES=1");
        return false;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP startup recovery: Docker is unavailable");
        return false;
    }
    true
}

#[tokio::test]
async fn concurrent_revision_change_and_purged_or_leased_runs_are_resolved_per_item() {
    if !postgres_is_available().await {
        return;
    }

    // Arrange
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresBase::Standard.modules().with(PostgresModule::Batch))
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("configure test TLS");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("migrate PostgreSQL");
    let scope = ProductScope::new("local", "batch-startup-recovery", "integration")
        .expect("batch recovery scope");
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("configure visibility indexer");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable visibility index");
    let preview_store =
        Arc::new(PostgresBatchPreviewStore::new(storage.clone()).expect("selected schema module"));
    let ledger_store =
        Arc::new(PostgresBatchLedgerStore::new(storage.clone()).expect("selected schema module"));
    let authorization = Arc::new(RecoveryAuthorization {
        allow_recovery: AtomicBool::new(true),
    });
    let provider = Arc::new(RecoveryProvider::new());
    let queue = PostgresOutboxQueue::new(storage.clone(), "batch-startup-recovery-worker");
    let changed_execution = ExecutionRef::new("batch-startup-recovery-changed", "run-0")
        .expect("changed execution ref");
    let leased_execution =
        ExecutionRef::new("batch-startup-recovery-leased", "run-0").expect("leased execution ref");
    let purged_execution =
        ExecutionRef::new("batch-startup-recovery-purged", "run-0").expect("purged execution ref");
    let visibility_query: Arc<dyn ExecutionVisibilityQueryPort> =
        Arc::new(PurgeAfterVisibilityQuery {
            inner: PostgresVisibilityQuery::new(
                storage.clone(),
                VisibilityCursorKeys::new([74; 32], None),
            )
            .expect("selected schema module"),
            storage: storage.clone(),
            scope: scope.clone(),
            target: purged_execution.clone(),
            purged: AtomicBool::new(false),
        });
    let runtime = runtime(
        &storage,
        Arc::clone(&queue),
        Arc::clone(&authorization),
        preview_store,
        ledger_store.clone(),
        visibility_query,
        Arc::clone(&provider),
        Arc::new(MigrationProvider::default()),
        scope.clone(),
        Vec::new(),
    )
    .await;
    let executions = [
        changed_execution.clone(),
        leased_execution.clone(),
        purged_execution.clone(),
    ];
    for execution in &executions {
        let mut start = StartOptions {
            execution: Some(execution.clone()),
            ..StartOptions::default()
        };
        start.metadata.scope = scope.clone();
        start.metadata.namespace.clone_from(&scope.project_id);
        start.metadata.environment.clone_from(&scope.environment);
        runtime
            .start_durable_with_options(WORKFLOW_ID, json!({}), json!({}), start)
            .await
            .expect("start source execution");
    }
    timeout(Duration::from_secs(30), async {
        loop {
            let mut all_failed = true;
            for execution in &executions {
                let context = NodeContext::new().with_execution(
                    execution,
                    "batch-startup-recovery-test",
                    &ExecutionContext {
                        scope: scope.clone(),
                        namespace: scope.project_id.clone(),
                        environment: scope.environment.clone(),
                        ..Default::default()
                    },
                );
                all_failed &= storage
                    .load(&context, execution)
                    .await
                    .expect("read source execution")
                    .is_some_and(|view| view.status == WorkflowStatus::Failed);
            }
            if all_failed {
                return;
            }
            yield_now().await;
        }
    })
    .await
    .expect("all source executions reach Failed");
    provider.fail_initially.store(false, Ordering::Release);
    while indexer
        .process_batch(&scope, "batch-startup-recovery-indexer", Utc::now(), 256)
        .await
        .expect("index visibility updates")
        > 0
    {}
    sqlx::query(
        "INSERT INTO flektor_node_claims
         (execution_id, run_id, invocation_id, node, generation, owner_id,
          engine_instance_id, engine_epoch, fencing_token, expires_at)
         VALUES ($1, $2, 'batch-startup-recovery-active-claim', $3, 0, 'batch-startup-recovery-worker',
                 NULL, NULL, 1, $4)",
    )
    .bind(leased_execution.execution_id.as_str())
    .bind(leased_execution.run_id.as_str())
    .bind(FAILED_NODE)
    .bind(Utc::now() + chrono::Duration::minutes(1))
    .execute(storage.pool())
    .await
    .expect("insert a live node lease for the failed execution");
    let identity_verifier = Arc::new(TestIdentityVerifier {
        accepted_tokens: Arc::new(AcceptedTokens::new(TOKEN).expect("accepted test token")),
    });
    let host = EmbeddedControlHost::from_runtime_with_visibility_identity_verifier(
        TOKEN.into(),
        runtime,
        identity_verifier,
    )
    .expect("compose authenticated Control Host");
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {TOKEN}")),
    };
    let scope_message = pb::Scope {
        organization: scope.organization_id.clone(),
        project: scope.project_id.clone(),
        environment: scope.environment.clone(),
    };

    // Act
    let preview = host
        .preview_batch(
            context.clone(),
            pb::PreviewBatchRequest {
                scope: Some(scope_message.clone()),
                selector: Some(pb::BatchSelector {
                    workflow_id: WORKFLOW_ID.into(),
                    failed_node: FAILED_NODE.into(),
                    ..pb::BatchSelector::default()
                }),
                action: Some(pb::BatchAction {
                    r#type: "rerun_from_failed_node".into(),
                    target_version: String::new(),
                    reason: String::new(),
                }),
                cursor: String::new(),
                page_size: 10,
                command_id: Some("batch-startup-recovery-preview".into()),
            },
        )
        .await
        .expect("preview failed durable executions");
    let preview_items = preview
        .items
        .iter()
        .filter_map(|item| {
            item.execution
                .as_ref()
                .map(|execution| (execution.execution_id.to_string(), item))
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(preview.total, 3);
    assert_eq!(preview.eligible, 1);
    assert_eq!(preview.ineligible, 2);
    assert!(preview_items[leased_execution.execution_id.as_str()].reason == "active_lease");
    assert!(preview_items[purged_execution.execution_id.as_str()].reason == "purged");
    assert!(preview_items[changed_execution.execution_id.as_str()].eligible);
    let rejected_apply = host
        .apply_batch(
            context.clone(),
            pb::ApplyBatchRequest {
                scope: Some(scope_message.clone()),
                preview_id: preview.preview_id.clone(),
                preview_digest: "sha256:wrong-preview-digest".into(),
                command_id: "batch-startup-recovery-rejected-digest".into(),
            },
        )
        .await
        .expect_err("Apply rejects a mismatched preview digest");
    let batch_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_batch_recovery_batches
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("count batches after rejected Apply");
    assert_eq!(rejected_apply.envelope.code_str(), "BATCH_PREVIEW_EXPIRED");
    assert_eq!(batch_count, 0);
    sqlx::query(
        "UPDATE flektor_executions
         SET revision = revision + 1,
             view_json = jsonb_set(
                 view_json,
                 '{revision}',
                 to_jsonb((view_json ->> 'revision')::bigint + 1),
                 false
             )
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(changed_execution.execution_id.as_str())
    .bind(changed_execution.run_id.as_str())
    .execute(storage.pool())
    .await
    .expect("simulate a concurrent execution revision change after preview");
    let applied = host
        .apply_batch(
            context.clone(),
            pb::ApplyBatchRequest {
                scope: Some(scope_message.clone()),
                preview_id: preview.preview_id,
                preview_digest: preview.preview_digest,
                command_id: "batch-startup-recovery-apply".into(),
            },
        )
        .await
        .expect("apply resolves the conflicting and ineligible items");
    let batch = applied.batch.expect("batch receipt");
    let results = host
        .get_batch(
            context.clone(),
            pb::GetBatchRequest {
                scope: Some(scope_message),
                batch_id: batch.batch_id.clone(),
                cursor: String::new(),
                page_size: 10,
                command_id: String::new(),
            },
        )
        .await
        .expect("read all per-item outcomes");
    let outcomes = results
        .items
        .iter()
        .filter_map(|result| {
            result.preview.as_ref().and_then(|preview| {
                preview
                    .execution
                    .as_ref()
                    .map(|execution| (execution.execution_id.to_string(), result.outcome.as_str()))
            })
        })
        .collect::<BTreeMap<_, _>>();

    // Assert
    assert_eq!(batch.state, "completed");
    assert_eq!(batch.restarted, 0);
    assert_eq!(batch.conflicts, 1);
    assert_eq!(batch.ineligible, 2);
    assert_eq!(
        outcomes[changed_execution.execution_id.as_str()],
        "conflict"
    );
    assert_eq!(
        outcomes[leased_execution.execution_id.as_str()],
        "ineligible"
    );
    assert_eq!(
        outcomes[purged_execution.execution_id.as_str()],
        "ineligible"
    );
    assert_eq!(provider.successful_effects.load(Ordering::Acquire), 0);
    host.shutdown(Duration::from_secs(10))
        .await
        .expect("stop Control Host");
}

#[tokio::test]
async fn postgres_batch_migrates_mixed_items_and_persists_each_migration_receipt() {
    if !postgres_is_available().await {
        return;
    }

    // Arrange
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host_address = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host_address}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresBase::Standard.modules().with(PostgresModule::Batch))
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("configure test TLS");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("migrate PostgreSQL");
    let scope = ProductScope::new("local", "batch-startup-migration", "integration")
        .expect("batch migration scope");
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("configure visibility indexer");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable visibility index");
    let preview_store =
        Arc::new(PostgresBatchPreviewStore::new(storage.clone()).expect("selected schema module"));
    let ledger_store =
        Arc::new(PostgresBatchLedgerStore::new(storage.clone()).expect("selected schema module"));
    let authorization = Arc::new(RecoveryAuthorization {
        allow_recovery: AtomicBool::new(true),
    });
    let provider = Arc::new(RecoveryProvider::new());
    let migration_provider = Arc::new(MigrationProvider::default());
    let queue = PostgresOutboxQueue::new(storage.clone(), "batch-startup-migration-worker");
    let leased_execution =
        ExecutionRef::new("batch-migration-00-leased", "run-0").expect("leased execution ref");
    let compatible_execution = ExecutionRef::new("batch-migration-10-compatible", "run-0")
        .expect("compatible execution ref");
    let transformed_execution = ExecutionRef::new("batch-migration-20-transformed", "run-0")
        .expect("transformed execution ref");
    let blocked_execution =
        ExecutionRef::new("batch-migration-30-blocked", "run-0").expect("blocked execution ref");
    migration_provider.hold_next_lease();
    let workflows = vec![
        migration_workflow_registration(scope.clone(), Version::new(1, 0, 0), false),
        migration_workflow_registration(scope.clone(), Version::new(2, 0, 0), true),
    ];
    let visibility_query: Arc<dyn ExecutionVisibilityQueryPort> = Arc::new(
        PostgresVisibilityQuery::new(storage.clone(), VisibilityCursorKeys::new([75; 32], None))
            .expect("selected schema module"),
    );
    let runtime = runtime(
        &storage,
        Arc::clone(&queue),
        Arc::clone(&authorization),
        preview_store,
        ledger_store,
        visibility_query,
        provider,
        Arc::clone(&migration_provider),
        scope.clone(),
        workflows,
    )
    .await;
    let mut start = StartOptions {
        execution: Some(leased_execution.clone()),
        ..StartOptions::default()
    };
    start.metadata.scope = scope.clone();
    start.metadata.namespace.clone_from(&scope.project_id);
    start.metadata.environment.clone_from(&scope.environment);
    runtime
        .start_durable_versioned_with_options(
            MIGRATION_WORKFLOW_ID,
            Some("1.0.0"),
            json!({}),
            json!({}),
            start,
        )
        .await
        .expect("start execution with an active operator lease");
    migration_provider
        .wait_for_invocation()
        .await
        .expect("migration provider invocation did not become active");

    for execution in [
        &compatible_execution,
        &transformed_execution,
        &blocked_execution,
    ] {
        let mut start = StartOptions {
            execution: Some(execution.clone()),
            ..StartOptions::default()
        };
        start.metadata.scope = scope.clone();
        start.metadata.namespace.clone_from(&scope.project_id);
        start.metadata.environment.clone_from(&scope.environment);
        runtime
            .start_durable_versioned_with_options(
                MIGRATION_WORKFLOW_ID,
                Some("1.0.0"),
                json!({}),
                json!({}),
                start,
            )
            .await
            .expect("start source workflow execution");
        wait_for_node_status(&storage, &scope, execution, "gate_a", NodeStatus::Waiting).await;
    }
    wait_for_node_status(
        &storage,
        &scope,
        &leased_execution,
        "lease",
        NodeStatus::Running,
    )
    .await;
    publish_migration_gate(&runtime, &scope, &transformed_execution, "gate_a").await;
    wait_for_node_status(
        &storage,
        &scope,
        &transformed_execution,
        "gate_b",
        NodeStatus::Waiting,
    )
    .await;
    publish_migration_gate(&runtime, &scope, &blocked_execution, "gate_a").await;
    wait_for_node_status(
        &storage,
        &scope,
        &blocked_execution,
        "gate_b",
        NodeStatus::Waiting,
    )
    .await;
    publish_migration_gate(&runtime, &scope, &blocked_execution, "gate_b").await;
    wait_for_node_status(
        &storage,
        &scope,
        &blocked_execution,
        "gate_c",
        NodeStatus::Waiting,
    )
    .await;
    while indexer
        .process_batch(&scope, "batch-startup-migration-indexer", Utc::now(), 256)
        .await
        .expect("index migration visibility updates")
        > 0
    {}
    let identity_verifier = Arc::new(TestIdentityVerifier {
        accepted_tokens: Arc::new(AcceptedTokens::new(TOKEN).expect("accepted test token")),
    });
    let host = EmbeddedControlHost::from_runtime_with_visibility_identity_verifier(
        TOKEN.into(),
        runtime,
        identity_verifier,
    )
    .expect("compose authenticated Control Host");
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {TOKEN}")),
    };
    let request_scope = pb::Scope {
        organization: scope.organization_id.clone(),
        project: scope.project_id.clone(),
        environment: scope.environment.clone(),
    };

    // Act
    let preview = host
        .preview_batch(
            context.clone(),
            pb::PreviewBatchRequest {
                scope: Some(request_scope.clone()),
                selector: Some(pb::BatchSelector {
                    workflow_id: MIGRATION_WORKFLOW_ID.into(),
                    pinned_workflow_version: "1.0.0".into(),
                    statuses: vec!["RUNNING".into(), "WAITING".into()],
                    ..pb::BatchSelector::default()
                }),
                action: Some(pb::BatchAction {
                    r#type: "migrate".into(),
                    target_version: "2.0.0".into(),
                    reason: String::new(),
                }),
                cursor: String::new(),
                page_size: 10,
                command_id: Some("batch-startup-migration-preview".into()),
            },
        )
        .await
        .expect("preview mixed workflow migrations");
    let preview_items = preview
        .items
        .iter()
        .filter_map(|item| {
            item.execution
                .as_ref()
                .map(|execution| (execution.execution_id.to_string(), item))
        })
        .collect::<BTreeMap<_, _>>();

    // Assert the read-only migration classifications before releasing the lease.
    assert_eq!(preview.total, 4);
    assert_eq!(preview.eligible, 4);
    assert_eq!(preview.ineligible, 0);
    assert_eq!(preview.by_plan_class.get("compatible"), Some(&1));
    assert_eq!(preview.by_plan_class.get("requires_transform"), Some(&1));
    assert_eq!(preview.by_plan_class.get("blocked"), Some(&2));
    assert_eq!(
        preview_items[compatible_execution.execution_id.as_str()].plan_class,
        "compatible"
    );
    assert_eq!(
        preview_items[transformed_execution.execution_id.as_str()].plan_class,
        "requires_transform"
    );
    assert_eq!(
        preview_items[leased_execution.execution_id.as_str()].plan_class,
        "blocked"
    );
    assert!(
        preview_items[leased_execution.execution_id.as_str()]
            .blockers
            .iter()
            .any(|blocker| blocker.code == "active_lease")
    );
    assert!(
        !preview_items[leased_execution.execution_id.as_str()]
            .unblocks_at
            .is_empty()
    );
    assert_eq!(
        preview_items[blocked_execution.execution_id.as_str()].plan_class,
        "blocked"
    );
    assert!(
        preview_items[blocked_execution.execution_id.as_str()]
            .blockers
            .iter()
            .any(|blocker| blocker.code == "completed_node_changed")
    );
    for execution in [
        &compatible_execution,
        &transformed_execution,
        &leased_execution,
        &blocked_execution,
    ] {
        let node_context = NodeContext::new().with_execution(
            execution,
            "batch-startup-migration-revision-check",
            &ExecutionContext {
                scope: scope.clone(),
                namespace: scope.project_id.clone(),
                environment: scope.environment.clone(),
                ..Default::default()
            },
        );
        let view = storage
            .load(&node_context, execution)
            .await
            .expect("load migration execution before apply")
            .expect("migration execution exists before apply");
        assert_eq!(
            preview_items[execution.execution_id.as_str()].observed_revision,
            view.revision,
            "preview revision changed before Apply for {}",
            execution.execution_id
        );
    }

    let host_for_apply = Arc::clone(&host);
    let context_for_apply = context.clone();
    let request = pb::ApplyBatchRequest {
        scope: Some(request_scope.clone()),
        preview_id: preview.preview_id,
        preview_digest: preview.preview_digest,
        command_id: "batch-startup-migration-apply".into(),
    };
    let apply_task =
        tokio::spawn(async move { host_for_apply.apply_batch(context_for_apply, request).await });
    TimeSleep(Duration::from_millis(500)).await;
    migration_provider.release();
    let applied = apply_task
        .await
        .expect("join batch migration apply")
        .expect("apply mixed workflow migrations");
    let batch = applied.batch.expect("batch receipt");
    let results = host
        .get_batch(
            context,
            pb::GetBatchRequest {
                scope: Some(request_scope),
                batch_id: batch.batch_id,
                cursor: String::new(),
                page_size: 10,
                command_id: String::new(),
            },
        )
        .await
        .expect("read migration outcomes");
    let results = results
        .items
        .iter()
        .filter_map(|item| {
            item.preview
                .as_ref()
                .and_then(|preview| preview.execution.as_ref())
                .map(|execution| (execution.execution_id.to_string(), item))
        })
        .collect::<BTreeMap<_, _>>();

    assert_eq!(batch.state, "completed");
    for execution in [
        &compatible_execution,
        &transformed_execution,
        &leased_execution,
    ] {
        let result = results[execution.execution_id.as_str()];
        assert_eq!(
            result.outcome, "migrated",
            "execution {} failed migration with {}",
            execution.execution_id, result.error_code
        );
        assert!(!result.migration_receipt_id.is_empty());
    }
    let blocked_result = results[blocked_execution.execution_id.as_str()];
    assert_eq!(blocked_result.outcome, "blocked");
    assert_eq!(blocked_result.error_code, "MIGRATION_BLOCKED");
    assert!(
        blocked_result
            .blocker_codes
            .iter()
            .any(|code| code == "completed_node_changed")
    );
    assert!(blocked_result.migration_receipt_id.is_empty());
    host.shutdown(Duration::from_secs(10))
        .await
        .expect("stop Control Host");
}

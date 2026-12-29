#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use futures::stream::iter as StreamIter;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Mutex as SyncMutex;
use tokio::sync::Notify as SyncNotify;

use async_trait::async_trait;
use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionContext, NodeContext};
use flektor_contracts::domain::state::ExecutionView;
use flektor_contracts::domain::{
    context::{ExecutionRef, Principal, PrincipalKind, ProductScope},
    error::{CoreError, FlektorError},
    state::Job,
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance, NodeStatus, WorkflowProgram,
        WorkflowRegistration, WorkflowStatus,
    },
};
use flektor_contracts::ports::{
    AcceptedTokens, AuthorizationDecision, AuthorizationDenyReason, AuthorizationPermission,
    AuthorizationPort, AuthorizationRequest, BatchLedgerConnectorKey, BatchLedgerPort,
    BatchPreviewConnectorKey, ExecutionJournalStore, ExecutionStore,
    ExecutionVisibilityQueryConnectorKey, IdentityError, JobConsumer, JobControl, JobDelivery,
    JobQueue, RequestIdentityVerifier, VerifiedIdentity,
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
    PostgresBase, PostgresBatchLedgerStore, PostgresBatchPreviewStore, PostgresJobOutbox,
    PostgresModule, PostgresOptions, PostgresStorage, PostgresTls, PostgresVisibilityIndexer,
    PostgresVisibilityQuery, TlsMode, VisibilityCursorKeys, VisibilityOptions,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::SecretHandleResolver;
use flektor_runtime::composition::internal::{EngineRuntimeConfig, StartOptions};
use flektor_sdk::{
    plugins::api::{
        Invocation, OperatorDescriptor, OperatorError, OperatorHandler, OperatorOutput,
        OperatorRegistration, StaticConnectorPackage,
    },
    runtime::WorkflowSource,
};
use futures::StreamExt;
use serde_json::json;
use sqlx::Row;
use testcontainers_modules::{postgres::Postgres, testcontainers::ImageExt};
use tokio::{
    sync::{Barrier, Mutex, Semaphore, mpsc},
    task::yield_now,
    time::{sleep, timeout},
};

const EXECUTION_COUNT: usize = 1_000;
const FAILED_CONTROL_COUNT: usize = 100;
const MAX_IN_FLIGHT: usize = 128;
const FAILED_CONTROL_RELEASE_WAVE: usize = 16;
const RATE_PER_SECOND: usize = 1_000;
const RATE_WINDOW_INTERVALS: usize = 100;
/// Controls are timed when they reach authorization, a scheduling delay after their permit.
const RATE_WINDOW_JITTER: Duration = Duration::from_millis(10);
/// Status reads share one thread with the runtime under test, so they must leave it idle time.
const STATUS_POLL_INTERVAL: Duration = Duration::from_millis(100);
const WORKFLOW_ID: &str = "batch-recovery-recovery-workflow";
const FAILED_NODE: &str = "charge";
const OPERATOR_KIND: &str = "ACME.RECOVERY:BATCH";
const TOKEN: &str = "batch-recovery-test-token-0123456789abcdef";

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

struct VolatileJobQueue {
    sender: mpsc::Sender<Job>,
    receiver: Mutex<mpsc::Receiver<Job>>,
    retry_outbox: PostgresJobOutbox,
}

impl VolatileJobQueue {
    fn new(capacity: usize, retry_outbox: PostgresJobOutbox) -> Arc<Self> {
        let (sender, receiver) = mpsc::channel(capacity.max(1));
        Arc::new(Self {
            sender,
            receiver: Mutex::new(receiver),
            retry_outbox,
        })
    }

    async fn enqueue_relayed(&self, job: Job) -> Result<(), CoreError> {
        self.sender.send(job).await.map_err(|_| CoreError::Queue {
            reason: "test queue is closed".into(),
        })
    }
}

struct PostgresOutboxJobQueue {
    outbox: PostgresJobOutbox,
}

#[async_trait]
impl JobQueue for PostgresOutboxJobQueue {
    async fn enqueue(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        self.outbox
            .enqueue(context, job, Duration::ZERO)
            .await
            .map(|_| ())
    }

    async fn enqueue_after(
        &self,
        context: &NodeContext,
        job: Job,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.outbox.enqueue(context, job, delay).await.map(|_| ())
    }
}

struct PostgresOutboxTestRelay {
    outbox: PostgresJobOutbox,
    queue: Arc<VolatileJobQueue>,
    owner: String,
    drain_lock: Mutex<()>,
}

impl PostgresOutboxTestRelay {
    fn new(outbox: PostgresJobOutbox, queue: Arc<VolatileJobQueue>) -> Self {
        Self {
            outbox,
            queue,
            owner: "batch-recovery-test-relay".into(),
            drain_lock: Mutex::new(()),
        }
    }

    async fn drain_pending(&self) -> Result<usize, CoreError> {
        let _drain = self.drain_lock.lock().await;
        let leased = self
            .outbox
            .lease_pending(&self.owner, Duration::from_secs(30), MAX_IN_FLIGHT)
            .await
            .map_err(|error| CoreError::Queue {
                reason: format!("relay lease failed: {error}"),
            })?;
        let mut transferred = 0;
        for entry in leased {
            if let Err(error) = self.queue.enqueue_relayed(entry.job).await {
                let _ = self
                    .outbox
                    .release_lease(&entry.job_id, &entry.lease_token)
                    .await;
                return Err(error);
            }
            let mut acknowledgment = Err(CoreError::Queue {
                reason: "relay acknowledgement did not run".into(),
            });
            for attempt in 0..3 {
                acknowledgment = self.outbox.acknowledge(&entry.job_id).await;
                if acknowledgment.is_ok() {
                    break;
                }
                if attempt < 2 {
                    yield_now().await;
                }
            }
            acknowledgment.map_err(|error| CoreError::Queue {
                reason: format!("relay acknowledge failed after retries: {error}"),
            })?;
            self.outbox
                .delete_acknowledged(&entry.job_id)
                .await
                .map_err(|error| CoreError::Queue {
                    reason: format!("relay delete failed: {error}"),
                })?;
            transferred += 1;
        }
        Ok(transferred)
    }
}

struct TestQueueJobControl {
    job: Mutex<Option<Job>>,
    retry_outbox: PostgresJobOutbox,
}

#[async_trait]
impl JobControl for TestQueueJobControl {
    async fn ack(&self, _context: &NodeContext) -> Result<(), CoreError> {
        self.job
            .lock()
            .await
            .take()
            .map(|_| ())
            .ok_or_else(|| CoreError::Queue {
                reason: "test delivery is no longer active".into(),
            })
    }

    async fn retry(
        &self,
        context: &NodeContext,
        _error: &CoreError,
        delay: Duration,
    ) -> Result<(), CoreError> {
        let job = self
            .job
            .lock()
            .await
            .take()
            .ok_or_else(|| CoreError::Queue {
                reason: "test delivery is no longer active".into(),
            })?;
        self.retry_outbox
            .enqueue(context, job, delay)
            .await
            .map(|_| ())
    }
}

#[async_trait]
impl JobConsumer for VolatileJobQueue {
    async fn receive_batch(
        &self,
        _context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut receiver = self.receiver.lock().await;
        let first = receiver.recv().await.ok_or_else(|| CoreError::Queue {
            reason: "test queue is closed".into(),
        })?;
        let mut jobs = Vec::with_capacity(limit);
        jobs.push(first);
        while jobs.len() < limit {
            match receiver.try_recv() {
                Ok(job) => jobs.push(job),
                Err(_) => break,
            }
        }
        drop(receiver);
        Ok(jobs
            .into_iter()
            .map(|job| JobDelivery {
                control: Arc::new(TestQueueJobControl {
                    job: Mutex::new(Some(job.clone())),
                    retry_outbox: self.retry_outbox.clone(),
                }),
                job,
            })
            .collect())
    }
}

struct RecoveryProvider {
    fail_initial_executions: AtomicBool,
    initial_failures: AtomicUsize,
    successful_effects: AtomicUsize,
    effects_by_execution: SyncMutex<BTreeMap<String, usize>>,
}

impl RecoveryProvider {
    fn new() -> Self {
        Self {
            fail_initial_executions: AtomicBool::new(true),
            initial_failures: AtomicUsize::new(0),
            successful_effects: AtomicUsize::new(0),
            effects_by_execution: SyncMutex::new(BTreeMap::new()),
        }
    }

    async fn wait_for_successful_effects(&self, expected: usize, relay: &PostgresOutboxTestRelay) {
        timeout(Duration::from_secs(60), async {
            loop {
                if self.successful_effects.load(Ordering::Acquire) >= expected {
                    return;
                }
                relay
                    .drain_pending()
                    .await
                    .expect("relay durable jobs to the test queue");
                if self.successful_effects.load(Ordering::Acquire) >= expected {
                    return;
                }
                yield_now().await;
            }
        })
        .await
        .expect("recovered provider effects complete");
    }
}

#[async_trait]
impl OperatorHandler for RecoveryProvider {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        if self.fail_initial_executions.load(Ordering::Acquire) {
            self.initial_failures.fetch_add(1, Ordering::AcqRel);
            return Err(OperatorError::new(
                "RECOVERY_FIXTURE_INITIAL_FAILURE",
                "simulated initial provider failure",
            ));
        }
        let mut effects = self.effects_by_execution.lock().await;
        *effects.entry(invocation.execution_id).or_default() += 1;
        self.successful_effects.fetch_add(1, Ordering::AcqRel);
        Ok(OperatorOutput {
            output: json!({"recovered": true}),
            ..OperatorOutput::default()
        })
    }
}

struct ControlledAuthorization {
    successful_control_barrier: Barrier,
    release_failed_controls: Semaphore,
    failed_control_waiters: AtomicUsize,
    failed_control_waiters_ready: SyncNotify,
    control_attempts: AtomicUsize,
    failed_controls: AtomicUsize,
    active_controls: AtomicUsize,
    peak_active_controls: AtomicUsize,
    control_times: SyncMutex<Vec<Instant>>,
    accepted_by_execution: SyncMutex<BTreeMap<String, usize>>,
}

impl ControlledAuthorization {
    fn new() -> Self {
        Self {
            successful_control_barrier: Barrier::new(MAX_IN_FLIGHT - FAILED_CONTROL_COUNT),
            release_failed_controls: Semaphore::new(0),
            failed_control_waiters: AtomicUsize::new(0),
            failed_control_waiters_ready: SyncNotify::new(),
            control_attempts: AtomicUsize::new(0),
            failed_controls: AtomicUsize::new(0),
            active_controls: AtomicUsize::new(0),
            peak_active_controls: AtomicUsize::new(0),
            control_times: SyncMutex::new(Vec::with_capacity(EXECUTION_COUNT)),
            accepted_by_execution: SyncMutex::new(BTreeMap::new()),
        }
    }

    async fn wait_for_failed_control_wave(&self) {
        timeout(Duration::from_secs(30), async {
            loop {
                let ready = self.failed_control_waiters_ready.notified();
                if self.failed_control_waiters.load(Ordering::Acquire) >= FAILED_CONTROL_COUNT {
                    return;
                }
                ready.await;
            }
        })
        .await
        .expect("first failed control wave reaches authorization");
    }

    fn release_failed_control_wave(&self, count: usize) {
        self.release_failed_controls.add_permits(count);
    }
}

struct ActiveControl<'a>(&'a ControlledAuthorization);

impl Drop for ActiveControl<'_> {
    fn drop(&mut self) {
        self.0.active_controls.fetch_sub(1, Ordering::AcqRel);
    }
}

#[async_trait]
impl AuthorizationPort for ControlledAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        if request.permission == AuthorizationPermission::WorkflowControl {
            let control_started_at = Instant::now();
            let active = self.active_controls.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak_active_controls
                .fetch_max(active, Ordering::AcqRel);
            let _active = ActiveControl(self);
            self.control_times.lock().await.push(control_started_at);
            let attempt = self.control_attempts.fetch_add(1, Ordering::AcqRel);
            if attempt < FAILED_CONTROL_COUNT {
                let waiting = self.failed_control_waiters.fetch_add(1, Ordering::AcqRel) + 1;
                if waiting == FAILED_CONTROL_COUNT {
                    self.failed_control_waiters_ready.notify_one();
                }
                self.release_failed_controls
                    .acquire()
                    .await
                    .expect("failed control gate remains open")
                    .forget();
                self.failed_controls.fetch_add(1, Ordering::AcqRel);
                return Ok(AuthorizationDecision::Deny {
                    decision_id: format!("batch-recovery-denied-{attempt}"),
                    reason: AuthorizationDenyReason::PermissionDenied,
                });
            }
            if attempt < MAX_IN_FLIGHT {
                self.successful_control_barrier.wait().await;
            }
            *self
                .accepted_by_execution
                .lock()
                .await
                .entry(request.resource.id)
                .or_default() += 1;
            yield_now().await;
        }
        Ok(AuthorizationDecision::Allow {
            decision_id: "batch-recovery-allow".into(),
            policy_revision: "batch-recovery-test-policy".into(),
            granting_permission: request.permission,
        })
    }
}

struct TestIdentityVerifier {
    accepted_tokens: Arc<AcceptedTokens>,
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
                subject: "batch-recovery-operator".into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
            issuer: "batch-recovery-test-issuer".into(),
            key_id: "batch-recovery-test-key".into(),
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
        label: "batch recovery test provider".into(),
        description: "Simulates a terminal provider failure and successful recovery.".into(),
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

fn workflow_registration(scope: ProductScope) -> WorkflowRegistration {
    let source = WorkflowSource::Json(
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": WORKFLOW_ID, "entry": [FAILED_NODE]},
            "nodes": [{"id": FAILED_NODE, "operation": OPERATOR_KIND, "input": {}}]
        })
        .to_string(),
    );
    let document = source.normalize().expect("normalize recovery workflow");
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

async fn wait_for_execution_status(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
    expected: WorkflowStatus,
) -> ExecutionView {
    timeout(Duration::from_secs(60), async {
        loop {
            let context = NodeContext::new().with_execution(
                execution,
                "batch-recovery-soak",
                &ExecutionContext {
                    scope: scope.clone(),
                    namespace: scope.project_id.clone(),
                    environment: scope.environment.clone(),
                    ..ExecutionContext::default()
                },
            );
            if let Some(view) = storage
                .load(&context, execution)
                .await
                .expect("read durable execution")
                && view.status == expected
            {
                return view;
            }
            sleep(STATUS_POLL_INTERVAL).await;
        }
    })
    .await
    .expect("durable execution reaches the expected status")
}

async fn index_all_visibility_updates(indexer: &PostgresVisibilityIndexer, scope: &ProductScope) {
    while indexer
        .process_batch(scope, "batch-recovery-visibility-indexer", Utc::now(), 256)
        .await
        .expect("index execution updates")
        > 0
    {}
}

async fn postgres_is_available() -> bool {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL batch recovery: set FLEKTOR_TEST_SERVICES=1");
        return false;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL batch recovery: Docker is unavailable");
        return false;
    }
    true
}

#[tokio::test]
async fn thousand_failed_executions_trip_control_submit_failures_resume_and_do_not_repeat_accepted_controls()
 {
    if !postgres_is_available().await {
        return;
    }

    // Arrange
    let container = FixturePort::start(
        Postgres::default().with_cmd(["-c", "max_connections=256", "-c", "fsync=off"]),
        5432,
    )
    .await
    .expect("start PostgreSQL with capacity for the bounded recovery wave");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let postgres_options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresBase::Standard.modules().with(PostgresModule::Batch))
        .with_max_connections(192)
        .expect("configure PostgreSQL pool for the 128-control soak wave")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("configure test TLS");
    let storage = PostgresStorage::connect(postgres_options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("migrate PostgreSQL");
    let scope = ProductScope::new("local", "batch-recovery-batch", "integration")
        .expect("batch recovery scope");
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("configure visibility indexer");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable execution visibility");
    let provider = Arc::new(RecoveryProvider::new());
    let authorization = Arc::new(ControlledAuthorization::new());
    let preview_store =
        Arc::new(PostgresBatchPreviewStore::new(storage.clone()).expect("selected schema module"));
    let ledger_store =
        Arc::new(PostgresBatchLedgerStore::new(storage.clone()).expect("selected schema module"));
    let ledger_port: Arc<dyn BatchLedgerPort> = ledger_store.clone();
    let outbox = PostgresJobOutbox::new(storage.clone());
    let test_queue = VolatileJobQueue::new(4_096, outbox.clone());
    let relay = Arc::new(PostgresOutboxTestRelay::new(
        outbox.clone(),
        Arc::clone(&test_queue),
    ));
    let visibility_query = Arc::new(
        PostgresVisibilityQuery::new(storage.clone(), VisibilityCursorKeys::new([16; 32], None))
            .expect("selected schema module"),
    );
    let execution_store: Arc<dyn ExecutionStore> = Arc::new(storage.clone());
    let job_queue: Arc<dyn JobQueue> = Arc::new(PostgresOutboxJobQueue {
        outbox: outbox.clone(),
    });
    let job_consumer: Arc<dyn JobConsumer> = test_queue.clone();
    let host = HostBuilder::in_memory()
        .store(execution_store)
        .queue(job_queue, job_consumer)
        .authorization(authorization.clone())
        .connector_port::<BatchPreviewConnectorKey>(preview_store)
        .connector_port::<BatchLedgerConnectorKey>(Arc::clone(&ledger_port))
        .connector_port::<ExecutionVisibilityQueryConnectorKey>(visibility_query)
        .install(recovery_provider_package(Arc::clone(&provider)))
        .build()
        .expect("compose durable runtime Host");
    let mut runtime_config = EngineRuntimeConfig::default();
    runtime_config.visibility.enabled = true;
    runtime_config.recovery.max_batch_executions = EXECUTION_COUNT;
    runtime_config.recovery.max_in_flight = MAX_IN_FLIGHT;
    runtime_config.recovery.rate_per_second = RATE_PER_SECOND;
    runtime_config.recovery.consecutive_failure_threshold = FAILED_CONTROL_COUNT;
    let mut runtime = FlektorRuntime::from_host_with_runtime_config(host, runtime_config)
        .expect("build durable runtime");
    runtime
        .register_workflow(workflow_registration(scope.clone()))
        .await
        .expect("register durable recovery workflow");
    runtime.serve().expect("serve durable runtime");
    let runtime_ref = &runtime;
    let relay_ref = &relay;
    let start_scope = scope.clone();
    let executions = StreamIter(0..EXECUTION_COUNT)
        .map(move |ordinal| {
            let execution =
                ExecutionRef::new(format!("batch-recovery-execution-{ordinal:04}"), "run-0")
                    .expect("execution reference");
            let mut options = StartOptions {
                execution: Some(execution),
                ..StartOptions::default()
            };
            options.metadata.scope = start_scope.clone();
            options
                .metadata
                .namespace
                .clone_from(&start_scope.project_id);
            options
                .metadata
                .environment
                .clone_from(&start_scope.environment);
            let runtime = runtime_ref;
            let relay = relay_ref;
            async move {
                let execution = runtime
                    .start_durable_with_options(WORKFLOW_ID, json!({}), json!({}), options)
                    .await
                    .expect("start initial execution")
                    .execution
                    .expect("durable execution identity");
                relay
                    .drain_pending()
                    .await
                    .expect("relay initial execution job to VolatileJobQueue");
                execution
            }
        })
        .buffer_unordered(64)
        .collect::<Vec<_>>()
        .await;
    let storage_ref = &storage;
    let wait_scope = &scope;
    let initial_views = StreamIter(executions.iter())
        .map(move |execution| {
            let storage = storage_ref;
            let scope = wait_scope;
            async move {
                wait_for_execution_status(storage, scope, execution, WorkflowStatus::Failed).await
            }
        })
        .buffer_unordered(64)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(initial_views.len(), EXECUTION_COUNT);
    assert_eq!(
        provider.initial_failures.load(Ordering::Acquire),
        EXECUTION_COUNT
    );
    assert!(initial_views.iter().all(|view| {
        view.nodes
            .get(FAILED_NODE)
            .is_some_and(|node| node.status == NodeStatus::Failed)
    }));
    provider
        .fail_initial_executions
        .store(false, Ordering::Release);
    index_all_visibility_updates(&indexer, &scope).await;
    let preview_identity = Arc::new(TestIdentityVerifier {
        accepted_tokens: Arc::new(AcceptedTokens::new(TOKEN).expect("accepted test token")),
    });
    let control_host = EmbeddedControlHost::from_runtime_with_visibility_identity_verifier(
        TOKEN.into(),
        runtime,
        preview_identity,
    )
    .expect("compose authenticated embedded Control Host");
    let context = ControlRequestContext {
        authorization: Some(format!("Bearer {TOKEN}")),
    };
    let scope_message = pb::Scope {
        organization: scope.organization_id.clone(),
        project: scope.project_id.clone(),
        environment: scope.environment.clone(),
    };

    // Act
    let preview = control_host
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
                page_size: 200,
                command_id: Some("batch-recovery-preview-1".into()),
            },
        )
        .await
        .expect("preview failed executions");
    let indexed_rows = sqlx::query(
        "SELECT execution_id, workflow_id, status, failed_node, source_revision
         FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
         ORDER BY execution_id LIMIT 8",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_all(storage.pool())
    .await
    .expect("inspect indexed rows for soak preview")
    .into_iter()
    .map(|row| {
        (
            row.try_get::<String, _>("execution_id"),
            row.try_get::<String, _>("workflow_id"),
            row.try_get::<String, _>("status"),
            row.try_get::<Option<String>, _>("failed_node"),
            row.try_get::<i64, _>("source_revision"),
        )
    })
    .collect::<Vec<_>>();
    assert_eq!(
        preview.total, EXECUTION_COUNT as u64,
        "preview returned no/too few candidates: total={}, eligible={}, ineligible={}, items={:#?}, indexed rows={indexed_rows:#?}",
        preview.total, preview.eligible, preview.ineligible, preview.items,
    );
    assert_eq!(
        preview.eligible, EXECUTION_COUNT as u64,
        "preview classification mismatch: total={}, eligible={}, ineligible={}, items={:#?}, indexed rows={indexed_rows:#?}",
        preview.total, preview.eligible, preview.ineligible, preview.items,
    );
    assert_eq!(preview.ineligible, 0);
    let apply_host = Arc::clone(&control_host);
    let apply_context = context.clone();
    let apply_scope = scope_message.clone();
    let apply_task = tokio::spawn(async move {
        apply_host
            .apply_batch(
                apply_context,
                pb::ApplyBatchRequest {
                    scope: Some(apply_scope),
                    preview_id: preview.preview_id,
                    preview_digest: preview.preview_digest,
                    command_id: "batch-recovery-apply-1".into(),
                },
            )
            .await
    });
    authorization.wait_for_failed_control_wave().await;
    provider
        .wait_for_successful_effects(MAX_IN_FLIGHT - FAILED_CONTROL_COUNT, &relay)
        .await;
    timeout(Duration::from_secs(30), async {
        loop {
            let receipt = ledger_store
                .load_batch_by_command(&scope, "batch-recovery-apply-1", Utc::now())
                .await
                .expect("read in-flight durable batch");
            if receipt.is_some_and(|receipt| {
                receipt.restarted >= (MAX_IN_FLIGHT - FAILED_CONTROL_COUNT) as u64
            }) {
                return;
            }
            yield_now().await;
        }
    })
    .await
    .expect("first page successful controls are confirmed in the durable ledger");
    let mut released_failures = 0;
    while released_failures < FAILED_CONTROL_COUNT {
        let wave = (FAILED_CONTROL_COUNT - released_failures).min(FAILED_CONTROL_RELEASE_WAVE);
        authorization.release_failed_control_wave(wave);
        released_failures += wave;
        timeout(Duration::from_secs(30), async {
            loop {
                let receipt = ledger_store
                    .load_batch_by_command(&scope, "batch-recovery-apply-1", Utc::now())
                    .await
                    .expect("read batch after releasing denied controls");
                if receipt.is_some_and(|receipt| receipt.failed >= released_failures as u64) {
                    return;
                }
                yield_now().await;
            }
        })
        .await
        .expect("released authorization denials are recorded in the ledger");
    }
    let apply_result = timeout(Duration::from_secs(60), apply_task)
        .await
        .expect("initial Apply settles within deadline")
        .expect("Apply task completes");
    let apply = match apply_result {
        Ok(receipt) => receipt,
        Err(error) => {
            let batch = ledger_store
                .load_batch_by_command(&scope, "batch-recovery-apply-1", Utc::now())
                .await
                .expect("load ledger receipt after Apply failure");
            let item_outcomes = if let Some(batch) = &batch {
                sqlx::query(
                    "SELECT outcome, count(*) AS count
                     FROM flektor_batch_recovery_batch_items
                     WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                       AND batch_id = $4 GROUP BY outcome ORDER BY outcome",
                )
                .bind(&scope.organization_id)
                .bind(&scope.project_id)
                .bind(&scope.environment)
                .bind(&batch.batch_id)
                .fetch_all(storage.pool())
                .await
                .expect("inspect batch item outcomes after Apply failure")
                .into_iter()
                .map(|row| {
                    (
                        row.try_get::<String, _>("outcome"),
                        row.try_get::<i64, _>("count"),
                    )
                })
                .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            panic!(
                "Apply failed after first control wave: error={error:?}, batch={batch:#?}, item outcomes={item_outcomes:#?}"
            );
        }
    };
    let failure_scenario = apply.batch.expect("Apply receipt batch");
    assert_eq!(failure_scenario.state, "tripped");
    assert_eq!(failure_scenario.failed, FAILED_CONTROL_COUNT as u64);
    assert_eq!(
        failure_scenario.restarted,
        (MAX_IN_FLIGHT - FAILED_CONTROL_COUNT) as u64
    );
    assert_eq!(
        authorization.failed_controls.load(Ordering::Acquire),
        FAILED_CONTROL_COUNT
    );
    let resume_request = pb::BatchControlRequest {
        scope: Some(scope_message.clone()),
        batch_id: failure_scenario.batch_id.clone(),
        command_id: "batch-recovery-resume-1".into(),
        expected_revision: failure_scenario.revision,
    };
    let resume_host = Arc::clone(&control_host);
    let resume_context = context.clone();
    let resume_request_for_task = resume_request.clone();
    let resume_task = tokio::spawn(async move {
        resume_host
            .resume_batch(resume_context, resume_request_for_task)
            .await
    });
    let mut resume_task = Some(resume_task);
    let resumed = timeout(Duration::from_secs(120), async {
        loop {
            relay
                .drain_pending()
                .await
                .expect("relay resumed controls to VolatileJobQueue");
            if resume_task.as_ref().is_some_and(|task| task.is_finished()) {
                return resume_task
                    .take()
                    .expect("resume task remains available")
                    .await;
            }
            yield_now().await;
        }
    })
    .await
    .expect("resumed batch settles within deadline")
    .expect("resume task joins")
    .expect("resume pending controls");
    let recovered_resume_receipt = control_host
        .get_batch(
            context.clone(),
            pb::GetBatchRequest {
                scope: Some(scope_message.clone()),
                batch_id: String::new(),
                cursor: String::new(),
                page_size: 1,
                command_id: "batch-recovery-resume-1".into(),
            },
        )
        .await
        .expect("query exact resume command receipt");
    let completed_batch = resumed.batch.expect("resumed batch receipt");
    let recovered_resume_receipt = recovered_resume_receipt
        .command_receipt
        .expect("resume receipt is returned by command ID");
    assert_eq!(
        recovered_resume_receipt.command_id,
        "batch-recovery-resume-1"
    );
    assert_eq!(
        recovered_resume_receipt
            .batch
            .expect("resume receipt batch")
            .state,
        "running"
    );
    provider
        .wait_for_successful_effects(EXECUTION_COUNT - FAILED_CONTROL_COUNT, &relay)
        .await;
    let accepted_controls = authorization.accepted_by_execution.lock().await.clone();
    let control_times = authorization.control_times.lock().await.clone();
    let mut ordered_control_times = control_times;
    ordered_control_times.sort_unstable();
    let duplicate_resume = control_host
        .resume_batch(context.clone(), resume_request)
        .await
        .expect("repeat the same resume command");

    // Assert
    assert_eq!(completed_batch.state, "completed");
    assert_eq!(completed_batch.failed, FAILED_CONTROL_COUNT as u64);
    assert_eq!(
        completed_batch.restarted,
        (EXECUTION_COUNT - FAILED_CONTROL_COUNT) as u64
    );
    assert!(duplicate_resume.duplicate);
    assert_eq!(
        authorization.control_attempts.load(Ordering::Acquire),
        EXECUTION_COUNT
    );
    assert_eq!(
        authorization.peak_active_controls.load(Ordering::Acquire),
        MAX_IN_FLIGHT
    );
    assert_eq!(ordered_control_times.len(), EXECUTION_COUNT);
    let minimum_window =
        Duration::from_secs(1) * RATE_WINDOW_INTERVALS as u32 / RATE_PER_SECOND as u32;
    for window in ordered_control_times.windows(RATE_WINDOW_INTERVALS + 1) {
        let elapsed = window[RATE_WINDOW_INTERVALS].duration_since(window[0]);
        assert!(
            elapsed + RATE_WINDOW_JITTER >= minimum_window,
            "control submissions exceeded the configured rate: {elapsed:?}"
        );
    }
    assert_eq!(
        accepted_controls.len(),
        EXECUTION_COUNT - FAILED_CONTROL_COUNT
    );
    assert!(accepted_controls.values().all(|accepted| *accepted == 1));
    let effects = provider.effects_by_execution.lock().await;
    assert_eq!(effects.len(), accepted_controls.len());
    assert!(effects.values().all(|count| *count == 1));
    for execution in executions.iter() {
        let view = wait_for_execution_status(
            &storage,
            &scope,
            execution,
            if accepted_controls.contains_key(execution.execution_id.as_str()) {
                WorkflowStatus::Succeeded
            } else {
                WorkflowStatus::Failed
            },
        )
        .await;
        assert_eq!(
            view.status,
            if accepted_controls.contains_key(execution.execution_id.as_str()) {
                WorkflowStatus::Succeeded
            } else {
                WorkflowStatus::Failed
            }
        );
    }
    control_host
        .shutdown(Duration::from_secs(10))
        .await
        .expect("shutdown durable Control Host");
}

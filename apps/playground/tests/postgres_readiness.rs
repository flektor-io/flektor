#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{
    collections::BTreeSet,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify as SyncNotify;
use tokio::task::JoinHandle as TaskJoinHandle;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;
use tokio_util::sync::CancellationToken as SyncCancellationToken;

use async_trait::async_trait;
use flektor_contracts::domain::context::ExecutionContext;
use flektor_contracts::domain::state::ExecutionView;
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::NodeStatus;
use flektor_contracts::domain::workflow::{
    DefinitionArtifact, DefinitionProvenance, VersionSelector, WorkflowProgram,
    WorkflowRegistration, WorkflowRegistryRecord, WorkflowStatus,
};
use flektor_contracts::domain::{
    context::{
        DefinitionHash, ExecutionRef, InvocationId, NodeContext, ProductScope, TransitionId,
    },
    error::CoreError,
    node::{PromiseRef, WakeReason},
    state::{Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, PromiseToken, WakePayload},
};
use flektor_contracts::ports::{
    DurablePromisePort, EventDeliveryPolicy, EventEnvelope, EventIngressPort, EventIngressRequest,
    EventIngressScope, EventPort, ExecutionJournalStore, ExecutionWorkflowRegistryStore, JobQueue,
    PublicationSink, PublishEventIntent, ResourceLifecycle, SchedulerAdapter, TimerPort,
};
use flektor_host::host::HostBuilder;
use flektor_host::host::{FlektorRuntime, QueueBundle, WorkflowSource};
use flektor_host::storage_postgres_implementation::{
    PostgresJobOutbox, PostgresMigrator, PostgresOptions, PostgresPromiseStore, PostgresScheduler,
    PostgresStorage, PostgresStorageError, PostgresTimer, PostgresTls, PromiseEscrowKey, TlsMode,
};
use flektor_queue_kafka::{KafkaOptions, KafkaQueueBundle};
use flektor_runtime::composition::internal::{
    ControlScope, ExecutionControlRequest, RemoteControlAction, StartOptions,
};
use flektor_runtime::event_ingress::DurableEventBroker;
use flektor_runtime::execution::SystemClock;
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use serde_json::json;
use testcontainers_modules::{
    kafka::apache::Kafka,
    postgres::Postgres,
    testcontainers::{
        core::{CmdWaitFor, ExecCommand},
        runners::AsyncRunner,
    },
};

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

#[tokio::test]
async fn postgres_resource_keeps_host_unready_until_schema_and_restore_checks_pass() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL Host readiness: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL Host readiness: Docker is unavailable");
        return;
    }

    // Arrange
    let container = Postgres::default().start().await.expect("start PostgreSQL");
    let host_address = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host_address}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = Arc::new(
        PostgresStorage::connect(options, &resolver)
            .await
            .expect("connect PostgreSQL"),
    );
    let mut host = HostBuilder::in_memory()
        .resource(Arc::new(storage.readiness_resource()))
        .build()
        .expect("build Host with PostgreSQL readiness resource");
    host.start().expect("start Host");

    // Act
    let before_migration = host.readiness().await;
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL schema");
    let after_migration = host.readiness().await;
    host.quiesce().expect("quiesce Host");
    host.shutdown(Duration::from_secs(2))
        .await
        .expect("shut down Host");
    storage.pool().close().await;

    // Assert
    assert!(!before_migration.ready);
    assert!(
        before_migration
            .resources
            .iter()
            .any(|resource| { resource.resource == "postgres-storage" })
    );
    assert!(
        after_migration.ready,
        "Host diagnostics: {:?}",
        after_migration.diagnostics
    );
}

#[tokio::test]
async fn runtime_workflow_start_recovers_after_postgres_backup_restore_and_kafka_restart() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL Runtime conformance: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL Runtime conformance: Docker is unavailable");
        return;
    }

    // Arrange
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let kafka_host = kafka.get_host().await.expect("Kafka host");
    let kafka_port = kafka.get_host_port_ipv4(9092).await.expect("Kafka port");
    let container = Postgres::default().start().await.expect("start PostgreSQL");
    let host_address = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host_address}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = Arc::new(
        PostgresStorage::connect(options.clone(), &resolver)
            .await
            .expect("connect PostgreSQL"),
    );
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL schema");
    let kafka_options = KafkaOptions::new(
        format!("{kafka_host}:{kafka_port}"),
        "postgres-readiness-postgres-runtime",
        "postgres-readiness-postgres-runtime-workers",
    );
    let outbox = PostgresJobOutbox::new(storage.as_ref().clone());
    let kafka_bundle = KafkaQueueBundle::connect(
        kafka_options.clone(),
        outbox.clone(),
        &resolver,
        "postgres-readiness-runtime-relay",
    )
    .await
    .expect("compose PostgreSQL outbox and Kafka queue");
    let host = HostBuilder::in_memory()
        .store(storage.clone())
        .queue_bundle(QueueBundle::new(
            kafka_bundle.job_queue.clone(),
            kafka_bundle.job_consumer.clone(),
        ))
        .resource(Arc::new(storage.readiness_resource()))
        .build()
        .expect("compose Runtime before the outbox relay starts");
    let mut runtime = FlektorRuntime::from_host(host).expect("build Runtime");
    let workflow_id = "postgres-readiness-postgres-runtime";
    let document = WorkflowSource::Json(
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": workflow_id, "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "end",
                "input": {"answer": 135}
            }]
        })
        .to_string(),
    )
    .normalize()
    .expect("normalize workflow");
    let registration = WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: workflow_id.into(),
        version: Version::init(),
        version_tag: Some("deployment".into()),
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: None,
    };
    runtime
        .register_workflow(registration.clone())
        .await
        .expect("register durable workflow");

    // Act
    runtime.serve().expect("serve Runtime");
    let start_options = StartOptions {
        execution: Some(
            ExecutionRef::new("postgres-readiness-postgres-runtime", "run-0")
                .expect("execution reference"),
        ),
        ..StartOptions::default()
    };
    let started = runtime
        .start_durable_with_options(workflow_id, json!({}), json!({}), start_options)
        .await
        .expect("start durable workflow");
    let execution = started.execution.expect("execution reference");
    let pending_start = storage
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load execution after start commit")
        .expect("start commit remains durable before relay startup");
    let start_journal = storage
        .replay_events(&NodeContext::new(), &execution)
        .await
        .expect("read committed start journal before restart");
    let outbox_before_relay = outbox
        .stats()
        .await
        .expect("inspect durable job before relay startup");
    let backup_id = "postgres-readiness-runtime-backup";
    let backup_point = PostgresMigrator::new(storage.pool().clone())
        .record_backup_point(backup_id)
        .await
        .expect("record backup consistency point");
    let mut backup_restore = container
        .exec(
            ExecCommand::new([
                "sh",
                "-c",
                "set -eu; pg_dump -U postgres -d postgres --format=custom --file=/tmp/flektor-postgres-readiness-.dump; createdb -U postgres restored; pg_restore --exit-on-error -U postgres -d restored /tmp/flektor-postgres-readiness-.dump",
            ])
            .with_env_vars([("PGPASSWORD", "postgres")])
            .with_cmd_ready_condition(CmdWaitFor::exit()),
        )
        .await
        .expect("run PostgreSQL backup and restore tools");
    let backup_output = backup_restore
        .stdout_to_vec()
        .await
        .expect("read backup command output");
    let backup_error = backup_restore
        .stderr_to_vec()
        .await
        .expect("read backup command errors");
    assert_eq!(
        backup_restore
            .exit_code()
            .await
            .expect("backup command status"),
        Some(0),
        "pg_dump and pg_restore failed: {}{}",
        String::from_utf8_lossy(&backup_output),
        String::from_utf8_lossy(&backup_error)
    );
    runtime
        .shutdown(Duration::from_secs(2))
        .await
        .expect("stop Runtime after the initial commit");
    drop(runtime);
    drop(kafka_bundle);
    storage.pool().close().await;
    assert!(
        outbox_before_relay.unpublished > 0,
        "the start job stays in the PostgreSQL outbox"
    );

    let restored_resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host_address}:{port}/restored?sslmode=disable"
    ));
    let reopened = PostgresStorage::connect(options, &restored_resolver)
        .await
        .expect("connect to restored PostgreSQL backup");
    let restored_migrator = PostgresMigrator::new(reopened.pool().clone());
    restored_migrator
        .mark_restore_pending(&backup_point.backup_id)
        .await
        .expect("mark restored backup pending relay reconciliation");
    assert!(matches!(
        reopened.verify_ready().await,
        Err(PostgresStorageError::RestoreReconciliationRequired)
    ));
    let reopened_outbox = PostgresJobOutbox::new(reopened.clone());
    let reopened_kafka_bundle = KafkaQueueBundle::connect(
        kafka_options,
        reopened_outbox.clone(),
        &restored_resolver,
        "postgres-readiness-runtime-relay-after-restart",
    )
    .await
    .expect("reconnect Kafka relay after Runtime restart");
    let restored_relay_resource = reopened_kafka_bundle.relay_resource();
    restored_relay_resource
        .start()
        .expect("start relay to reconcile the restored outbox");
    TimeTimeout(Duration::from_secs(10), async {
        loop {
            if reopened_outbox
                .stats()
                .await
                .expect("inspect restored outbox reconciliation")
                .unpublished
                == 0
            {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("restored relay publishes pending outbox rows");
    restored_migrator
        .mark_restore_reconciled(&backup_point.backup_id)
        .await
        .expect("record external relay reconciliation");
    reopened
        .verify_ready()
        .await
        .expect("restored PostgreSQL is ready after relay reconciliation");
    let reopened_host = HostBuilder::in_memory()
        .store(Arc::new(reopened.clone()))
        .queue_bundle(QueueBundle::new(
            reopened_kafka_bundle.job_queue.clone(),
            reopened_kafka_bundle.job_consumer.clone(),
        ))
        .resource(Arc::new(reopened.readiness_resource()))
        .resource(restored_relay_resource)
        .build()
        .expect("recompose Runtime after restart");
    let mut reopened_runtime =
        FlektorRuntime::from_host(reopened_host).expect("rebuild Runtime after restart");
    reopened_runtime
        .register_workflow(registration.clone())
        .await
        .expect("restore durable workflow registration");
    let conflicting_tag = WorkflowRegistration {
        version: Version::new(1, 0, 1),
        ..registration.clone()
    };
    let conflict = reopened
        .register_workflow(WorkflowRegistryRecord::new(conflicting_tag))
        .await;
    assert!(matches!(conflict, Err(CoreError::ExecutionConflict)));
    let deployment = reopened
        .lookup_workflow(
            &ProductScope::default(),
            workflow_id,
            VersionSelector::Deployment,
        )
        .await
        .expect("lookup durable deployment tag")
        .expect("deployment tag remains durable after restart");
    assert_eq!(deployment.registration.definition_id, workflow_id);
    reopened_runtime
        .serve()
        .expect("serve Runtime after restart");
    let completed = TimeTimeout(Duration::from_secs(10), async {
        loop {
            if let Some(view) = reopened_runtime
                .read_handle()
                .load_execution(&execution)
                .await
                .expect("load execution after restart")
                && view.status.is_terminal()
            {
                break view;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("recovered workflow reaches a terminal state");
    let restarted_start = reopened_runtime
        .start_durable_with_options(
            workflow_id,
            json!({}),
            json!({}),
            StartOptions {
                execution: Some(execution.clone()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("deduplicate workflow start after restart");
    let context = NodeContext::new();
    let recovered = reopened
        .load(&context, &execution)
        .await
        .expect("load recovered execution")
        .expect("execution remains durable");
    let journal = reopened
        .replay_events(&context, &execution)
        .await
        .expect("replay committed journal");
    let transition_ids = journal
        .iter()
        .map(|event| event.transition_id.as_str())
        .collect::<BTreeSet<_>>();
    reopened_runtime
        .shutdown(Duration::from_secs(2))
        .await
        .expect("shutdown Runtime after recovered execution");
    drop(reopened_runtime);
    drop(reopened_kafka_bundle);

    // Assert
    assert_eq!(completed.status, WorkflowStatus::Succeeded);
    assert_eq!(recovered.status, WorkflowStatus::Succeeded);
    assert_eq!(pending_start.status, WorkflowStatus::Running);
    assert!(!start_journal.is_empty());
    assert_eq!(restarted_start.execution.as_ref(), Some(&execution));
    assert!(completed.revision >= pending_start.revision);
    assert_eq!(completed.revision, recovered.revision);
    assert!(journal.len() >= start_journal.len());
    assert!(!journal.is_empty());
    assert_eq!(transition_ids.len(), journal.len());
}

#[derive(Default)]
struct AmbiguousPublicationSink {
    calls: AtomicUsize,
    allow_retries: AtomicBool,
    effect_keys: Mutex<BTreeSet<String>>,
    first_attempt: SyncNotify,
    retry_attempt: SyncNotify,
    release_retry: SyncNotify,
    post_restart_attempt: SyncNotify,
}

#[async_trait]
impl PublicationSink for AmbiguousPublicationSink {
    async fn publish(
        &self,
        context: &NodeContext,
        intent: PublishEventIntent,
    ) -> Result<(), CoreError> {
        let attempt = self.calls.fetch_add(1, Ordering::AcqRel);
        if self.allow_retries.load(Ordering::Acquire) {
            self.post_restart_attempt.notify_one();
        }
        self.effect_keys
            .lock()
            .expect("publication effect keys lock")
            .insert(intent.effect_key);
        if attempt == 0 {
            self.first_attempt.notify_one();
            // Model an external service applying the effect before its acknowledgement is lost.
            return Err(CoreError::Message {
                message: "simulated lost publication acknowledgement".into(),
            });
        }
        if !self.allow_retries.load(Ordering::Acquire) {
            self.retry_attempt.notify_one();
            tokio::select! {
                () = context.cancellation.cancelled() => {
                    return Err(CoreError::Message { message: "publication worker was interrupted".into() });
                }
                () = self.release_retry.notified() => {}
            }
        }
        Ok(())
    }
}

async fn connect_postgres_runtime(
    options: &PostgresOptions,
    resolver: &TestSecretResolver,
    kafka_options: &KafkaOptions,
    relay_owner: &str,
    start_relay_with_host: bool,
    sink: Arc<AmbiguousPublicationSink>,
    registrations: &[WorkflowRegistration],
) -> (Arc<PostgresStorage>, KafkaQueueBundle, FlektorRuntime) {
    let storage = Arc::new(
        PostgresStorage::connect(options.clone(), resolver)
            .await
            .expect("reconnect PostgreSQL for Runtime restart"),
    );
    let outbox = PostgresJobOutbox::new(storage.as_ref().clone());
    let kafka_bundle =
        KafkaQueueBundle::connect(kafka_options.clone(), outbox, resolver, relay_owner)
            .await
            .expect("reconnect Kafka for Runtime restart");
    let mut host_builder = HostBuilder::in_memory()
        .store(storage.clone())
        .queue_bundle(QueueBundle::new(
            kafka_bundle.job_queue.clone(),
            kafka_bundle.job_consumer.clone(),
        ))
        .resource(Arc::new(storage.readiness_resource()))
        .publication_sink(sink);
    let queue: Arc<dyn JobQueue> = kafka_bundle.job_queue.clone();
    let clock = Arc::new(SystemClock);
    let event_broker = DurableEventBroker::new(
        storage.clone(),
        queue,
        clock,
        EventDeliveryPolicy::default(),
    );
    let event_port: Arc<dyn EventPort> = event_broker.clone();
    host_builder = host_builder
        .port("events", event_port)
        .expect("install PostgreSQL event port");
    let event_ingress_port: Arc<dyn EventIngressPort> = event_broker;
    host_builder = host_builder.event_ingress(event_ingress_port);
    let scheduler = PostgresScheduler::new(storage.as_ref().clone());
    let scheduler_port: Arc<dyn SchedulerAdapter> = Arc::new(scheduler.clone());
    host_builder = host_builder
        .port("scheduler", scheduler_port)
        .expect("install PostgreSQL scheduler");
    host_builder = host_builder.resource(Arc::new(PostgresScheduleDispatchResource::new(
        scheduler,
        kafka_bundle.job_queue.clone(),
    )));
    if start_relay_with_host {
        host_builder = host_builder.resource(kafka_bundle.relay_resource());
    }
    let timer: Arc<dyn TimerPort> = Arc::new(PostgresTimer::new(storage.as_ref().clone()));
    host_builder = host_builder
        .port("timer", timer)
        .expect("install PostgreSQL timer");
    let promises: Arc<dyn DurablePromisePort> = Arc::new(PostgresPromiseStore::new(
        storage.as_ref().clone(),
        PromiseEscrowKey::new([0x13; 32]),
    ));
    host_builder = host_builder
        .port("promises", promises)
        .expect("install PostgreSQL promises");
    let host = host_builder.build().expect("build restarted Runtime Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("build restarted Runtime");
    for registration in registrations {
        registration.validate().unwrap_or_else(|error| {
            panic!(
                "invalid registration {}: {error}",
                registration.definition_id
            )
        });
        WorkflowRegistryRecord::new(registration.clone())
            .validate()
            .unwrap_or_else(|error| {
                panic!(
                    "invalid registry record {}: {error}",
                    registration.definition_id
                )
            });
        runtime
            .register_workflow(registration.clone())
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "restore workflow registration {} after Runtime restart: {error}",
                    registration.definition_id
                )
            });
    }
    runtime.serve().expect("serve restarted Runtime");
    (storage, kafka_bundle, runtime)
}

struct PostgresScheduleDispatchResource {
    scheduler: PostgresScheduler,
    queue: Arc<dyn JobQueue>,
    cancellation: SyncCancellationToken,
    task: Mutex<Option<TaskJoinHandle<()>>>,
}

impl PostgresScheduleDispatchResource {
    fn new(scheduler: PostgresScheduler, queue: Arc<dyn JobQueue>) -> Self {
        Self {
            scheduler,
            queue,
            cancellation: SyncCancellationToken::new(),
            task: Mutex::new(None),
        }
    }

    async fn run(
        scheduler: PostgresScheduler,
        queue: Arc<dyn JobQueue>,
        cancellation: SyncCancellationToken,
    ) {
        const HOLDER: &str = "postgres-readiness-restart-schedule-dispatcher";
        loop {
            tokio::select! {
                () = cancellation.cancelled() => break,
                () = TimeSleep(Duration::from_millis(20)) => {}
            }
            let context = NodeContext::new();
            let leases = match scheduler
                .claim_due(&context, HOLDER, Duration::from_secs(30), 64)
                .await
            {
                Ok(leases) => leases,
                Err(_) => continue,
            };
            for lease in leases {
                let schedule_id = lease.schedule_id.clone();
                let fencing_token = lease.fencing_token;
                let request = lease.request;
                let job = Job {
                    schema_version: NORMALIZED_SCHEMA_VERSION,
                    execution: request.execution,
                    invocation_id: InvocationId::new(request.invocation_id)
                        .expect("scheduled invocation id"),
                    namespace: "local".into(),
                    environment: "local".into(),
                    enqueued_at: Some(context.now()),
                    generation: 0,
                    definition_hash: DefinitionHash::legacy_empty(),
                    transition_id: TransitionId::new(schedule_id.clone())
                        .expect("scheduled transition id"),
                    node: JobNodeRef::named(request.node.id).expect("scheduled node id"),
                    kind: JobKind::Wake {
                        reason: WakeReason::Timer,
                        payload: WakePayload {
                            event: request.payload,
                            ..WakePayload::default()
                        },
                    },
                };
                if queue.enqueue(&context, job).await.is_ok() {
                    let _ = scheduler
                        .complete(&schedule_id, HOLDER, fencing_token)
                        .await;
                } else {
                    let _ = scheduler.release(&schedule_id, HOLDER, fencing_token).await;
                }
            }
        }
    }
}

#[async_trait]
impl ResourceLifecycle for PostgresScheduleDispatchResource {
    fn start(&self) -> Result<(), CoreError> {
        let mut task = self.task.lock().map_err(|_| CoreError::Message {
            message: "schedule dispatcher lock poisoned".into(),
        })?;
        if task.is_none() {
            *task = Some(tokio::spawn(Self::run(
                self.scheduler.clone(),
                Arc::clone(&self.queue),
                self.cancellation.child_token(),
            )));
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "postgres-schedule-dispatcher"
    }

    fn quiesce(&self) {
        self.cancellation.cancel();
    }

    async fn health(&self) -> Result<(), CoreError> {
        let task = self.task.lock().map_err(|_| CoreError::Message {
            message: "schedule dispatcher lock poisoned".into(),
        })?;
        if task.as_ref().is_some_and(TaskJoinHandle::is_finished) {
            return Err(CoreError::Message {
                message: "PostgreSQL schedule dispatcher stopped unexpectedly".into(),
            });
        }
        Ok(())
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.cancellation.cancel();
        let task = self
            .task
            .lock()
            .map_err(|_| CoreError::Message {
                message: "schedule dispatcher lock poisoned".into(),
            })?
            .take();
        if let Some(task) = task {
            TimeTimeout(deadline, task)
                .await
                .map_err(|_| CoreError::Message {
                    message: "schedule dispatcher shutdown timed out".into(),
                })?
                .map_err(|_| CoreError::Message {
                    message: "schedule dispatcher task failed".into(),
                })?;
        }
        Ok(())
    }
}

fn postgres_workflow_registration(
    workflow_id: &str,
    document_json: serde_json::Value,
) -> WorkflowRegistration {
    let document = WorkflowSource::Json(document_json.to_string())
        .normalize()
        .expect("normalize PostgreSQL recovery workflow");
    WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: workflow_id.into(),
        version: Version::init(),
        version_tag: Some("deployment".into()),
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: None,
    }
}

async fn wait_for_open_wait(storage: &PostgresStorage, execution: &ExecutionRef, node: &str) {
    let result = TimeTimeout(Duration::from_secs(20), async {
        loop {
            let waits = storage
                .open_waits(&NodeContext::new(), execution)
                .await
                .expect("load durable event waits");
            if waits.iter().any(|wait| wait.node == node) {
                break;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if result.is_err() {
        let state = storage
            .load(&NodeContext::new(), execution)
            .await
            .expect("load execution after wait registration timeout")
            .map(|view| (view.status, view.nodes));
        panic!("workflow did not register wait at {node}; persisted state: {state:#?}");
    }
}

async fn wait_for_node_success(
    storage: &PostgresStorage,
    execution: &ExecutionRef,
    node: &str,
) -> ExecutionView {
    TimeTimeout(Duration::from_secs(20), async {
        loop {
            if let Some(view) = storage
                .load(&NodeContext::new(), execution)
                .await
                .expect("load execution while waiting for node commit")
                && view
                    .nodes
                    .get(node)
                    .is_some_and(|state| state.status == NodeStatus::Succeeded)
            {
                break view;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("workflow node {node} did not commit"))
}

async fn wait_for_execution_terminal(
    storage: &PostgresStorage,
    execution: &ExecutionRef,
) -> ExecutionView {
    TimeTimeout(Duration::from_secs(20), async {
        loop {
            if let Some(view) = storage
                .load(&NodeContext::new(), execution)
                .await
                .expect("load child execution while waiting for terminal state")
                && view.status.is_terminal()
            {
                break view;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("child workflow did not reach a terminal state")
}

async fn publish_postgres_signal(runtime: &FlektorRuntime, execution: &ExecutionRef, node: &str) {
    let event_type = format!("node.postgres-readiness.{node}");
    let correlation_key = format!("postgres-readiness-restart-{node}");
    let receipt = runtime
        .publish_event(EventIngressRequest {
            scope: EventIngressScope {
                namespace: "local".into(),
                environment: "local".into(),
            },
            event: EventEnvelope {
                event_type,
                event_id: format!("postgres-readiness-restart-event-{node}"),
                correlation_key,
                scope: Some(ProductScope::default()),
                ..EventEnvelope::default()
            },
            target_execution: Some(execution.clone()),
            target_node: Some(node.into()),
            source_identity: None,
            event_catalog_digest: None,
        })
        .await
        .expect("publish durable PostgreSQL signal");
    assert_eq!(receipt.delivered_waits, 1, "signal targets one active wait");
}

#[tokio::test]
async fn postgres_runtime_recovers_one_workflow_across_timer_signal_child_promise_control_and_effect()
 {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL Runtime kill points: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL Runtime kill points: Docker is unavailable");
        return;
    }

    let kafka = Kafka::default().start().await.expect("start Kafka");
    let kafka_host = kafka.get_host().await.expect("Kafka host");
    let kafka_port = kafka.get_host_port_ipv4(9092).await.expect("Kafka port");
    let container = Postgres::default().start().await.expect("start PostgreSQL");
    let host_address = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host_address}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let kafka_options = KafkaOptions::new(
        format!("{kafka_host}:{kafka_port}"),
        "postgres-readiness-restart-recovery",
        "postgres-readiness-restart-workers",
    );
    let parent_id = "postgres-readiness-restart-parent";
    let child_id = "postgres-readiness-restart-child";
    let execution = ExecutionRef::new(parent_id, "run-0").expect("parent execution reference");
    let child_registration = postgres_workflow_registration(
        child_id,
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": child_id, "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "end",
                "input": {"answer": "child-complete"}
            }]
        }),
    );
    let parent_registration = postgres_workflow_registration(
        parent_id,
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": parent_id, "entry": ["timer"]},
            "nodes": [
                {"id": "timer", "operation": "delay", "input": {"durationMs": 10}},
                {"id": "gate_timer", "operation": "wait_event", "input": {
                    "eventName": "node.postgres-readiness.gate_timer", "correlationKey": "postgres-readiness-restart-gate_timer", "timeoutMs": 60000
                }},
                {"id": "child", "operation": "workflow_call", "input": {
                    "workflowId": child_id, "version": "1.0.0",
                    "input": {"map": {}}, "async": true
                }},
                {"id": "gate_child", "operation": "wait_event", "input": {
                    "eventName": "node.postgres-readiness.gate_child", "correlationKey": "postgres-readiness-restart-gate_child", "timeoutMs": 60000
                }},
                {"id": "promise", "operation": "promise", "input": {"mode": "await", "name": "approval"}},
                {"id": "gate_promise", "operation": "wait_event", "input": {
                    "eventName": "node.postgres-readiness.gate_promise", "correlationKey": "postgres-readiness-restart-gate_promise", "timeoutMs": 60000
                }},
                {"id": "publication", "operation": "publish_event", "input": {
                    "destination": "postgres-readiness-recovery", "type": "workflow.completed",
                    "key": "postgres-readiness-restart-completion", "payload": {"durable": true}
                }},
                {"id": "finish", "operation": "end", "input": {"answer": 135}}
            ],
            "edges": [
                {"from": "timer", "to": "gate_timer"},
                {"from": "gate_timer", "to": "child"},
                {"from": "child", "to": "gate_child"},
                {"from": "gate_child", "to": "promise"},
                {"from": "promise", "to": "gate_promise"},
                {"from": "gate_promise", "to": "publication"},
                {"from": "publication", "to": "finish"}
            ]
        }),
    );
    let registrations = vec![child_registration, parent_registration];
    let migration_storage = Arc::new(
        PostgresStorage::connect(options.clone(), &resolver)
            .await
            .expect("connect PostgreSQL for promise setup"),
    );
    PostgresMigrator::new(migration_storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL migrations");
    migration_storage.pool().close().await;

    let sink = Arc::new(AmbiguousPublicationSink::default());
    let (mut storage, mut kafka_bundle, mut runtime) = connect_postgres_runtime(
        &options,
        &resolver,
        &kafka_options,
        "postgres-readiness-restart-runtime-0",
        false,
        Arc::clone(&sink),
        &registrations,
    )
    .await;
    let start = runtime
        .start_durable_with_options(
            parent_id,
            json!({}),
            json!({}),
            StartOptions {
                execution: Some(execution.clone()),
                metadata: ExecutionContext {
                    namespace: "local".into(),
                    environment: "local".into(),
                    ..Default::default()
                },
                ..StartOptions::default()
            },
        )
        .await
        .expect("start combined PostgreSQL recovery workflow");
    assert_eq!(start.execution.as_ref(), Some(&execution));
    let promise_store =
        PostgresPromiseStore::new(storage.as_ref().clone(), PromiseEscrowKey::new([0x13; 32]));
    let promise_ref = PromiseRef::new(execution.clone(), "approval").expect("approval promise");
    let (_promise, token) = promise_store
        .create(
            &NodeContext::new(),
            promise_ref,
            Some(Duration::from_secs(300)),
        )
        .await
        .expect("persist the workflow promise after the durable execution start");
    let token: PromiseToken = token.expect("external promise receives a settlement token");
    promise_store
        .resolve_external(&NodeContext::new(), &token, json!({"approved": true}))
        .await
        .expect("resolve the durable promise before its await node");
    let initial_relay = kafka_bundle.relay_resource();
    initial_relay
        .start()
        .expect("start relay after durable promise setup");
    wait_for_open_wait(&storage, &execution, "gate_timer").await;

    // Pause and restart at the timer/signal boundary. The open wait is durable and the control
    // transition is recorded before the Host is stopped.
    let before_pause = storage
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load execution before pause")
        .expect("execution exists before pause");
    runtime
        .control_execution(ExecutionControlRequest {
            scope: ControlScope {
                organization: "test-org".into(),
                namespace: "local".into(),
                environment: "local".into(),
            },
            execution: execution.clone(),
            command_id: "postgres-readiness-restart-pause-at-timer-signal".into(),
            expected_revision: before_pause.revision,
            reason: "exercise a durable control boundary".into(),
            action: RemoteControlAction::Pause,
        })
        .await
        .expect("persist pause before restart");
    runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop Runtime at timer/signal boundary");
    initial_relay.quiesce();
    initial_relay
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop initial relay before reconnecting Kafka");
    drop(runtime);
    drop(initial_relay);
    drop(kafka_bundle);

    (storage, kafka_bundle, runtime) = connect_postgres_runtime(
        &options,
        &resolver,
        &kafka_options,
        "postgres-readiness-restart-runtime-1",
        true,
        Arc::clone(&sink),
        &registrations,
    )
    .await;
    let paused = storage
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load paused execution after restart")
        .expect("paused execution remains durable");
    runtime
        .control_execution(ExecutionControlRequest {
            scope: ControlScope {
                organization: "test-org".into(),
                namespace: "local".into(),
                environment: "local".into(),
            },
            execution: execution.clone(),
            command_id: "postgres-readiness-restart-resume-after-restart".into(),
            expected_revision: paused.revision,
            reason: "resume the durable signal wait".into(),
            action: RemoteControlAction::Resume,
        })
        .await
        .expect("resume workflow after Runtime restart");
    publish_postgres_signal(&runtime, &execution, "gate_timer").await;
    wait_for_open_wait(&storage, &execution, "gate_child").await;
    let after_child = storage
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load execution after child boundary")
        .expect("execution remains durable after child boundary");
    assert_eq!(
        after_child.nodes.get("child").map(|node| node.status),
        Some(NodeStatus::Succeeded),
        "the child call commits before its following signal gate"
    );
    let child_execution = ExecutionRef::new(
        after_child.nodes["child"].output["executionId"]
            .as_str()
            .expect("child execution id"),
        after_child.nodes["child"].output["runId"]
            .as_str()
            .expect("child run id"),
    )
    .expect("child execution reference");
    let child_completed = wait_for_execution_terminal(&storage, &child_execution).await;
    assert_eq!(child_completed.status, WorkflowStatus::Succeeded);
    runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop Runtime at child boundary");
    drop(runtime);
    drop(kafka_bundle);

    (storage, kafka_bundle, runtime) = connect_postgres_runtime(
        &options,
        &resolver,
        &kafka_options,
        "postgres-readiness-restart-runtime-2",
        true,
        Arc::clone(&sink),
        &registrations,
    )
    .await;
    publish_postgres_signal(&runtime, &execution, "gate_child").await;
    wait_for_open_wait(&storage, &execution, "gate_promise").await;
    let after_promise = storage
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load execution after promise boundary")
        .expect("execution remains durable after promise boundary");
    assert_eq!(
        after_promise.nodes.get("promise").map(|node| node.status),
        Some(NodeStatus::Succeeded),
        "the resolved PostgreSQL promise is replayed before the following signal gate"
    );
    runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop Runtime at promise boundary");
    drop(runtime);
    drop(kafka_bundle);

    (storage, kafka_bundle, runtime) = connect_postgres_runtime(
        &options,
        &resolver,
        &kafka_options,
        "postgres-readiness-restart-runtime-3",
        true,
        Arc::clone(&sink),
        &registrations,
    )
    .await;
    publish_postgres_signal(&runtime, &execution, "gate_promise").await;
    let publication_commit = wait_for_node_success(&storage, &execution, "publication").await;
    assert_eq!(publication_commit.status, WorkflowStatus::Running);
    TimeTimeout(Duration::from_secs(20), sink.first_attempt.notified())
        .await
        .expect("external publication reaches the sink after its outbox commit");
    TimeTimeout(Duration::from_secs(20), sink.retry_attempt.notified())
        .await
        .expect("ambiguous external result is retried with the stable effect identity");
    let interrupted_shutdown = runtime.shutdown(Duration::from_millis(100)).await;
    assert!(
        interrupted_shutdown.is_err(),
        "the Runtime is force-stopped while the external sink is in flight"
    );
    drop(runtime);
    drop(kafka_bundle);
    sink.allow_retries.store(true, Ordering::Release);
    sink.release_retry.notify_waiters();

    (storage, kafka_bundle, runtime) = connect_postgres_runtime(
        &options,
        &resolver,
        &kafka_options,
        "postgres-readiness-restart-runtime-4",
        true,
        Arc::clone(&sink),
        &registrations,
    )
    .await;
    TimeTimeout(
        Duration::from_secs(20),
        sink.post_restart_attempt.notified(),
    )
    .await
    .expect("external effect is redelivered after Runtime restart");
    let completed = TimeTimeout(Duration::from_secs(30), async {
        loop {
            if let Some(view) = storage
                .load(&NodeContext::new(), &execution)
                .await
                .expect("load workflow after external effect retry")
                && view.status.is_terminal()
            {
                break view;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("workflow completes after the external publication is retried");
    let journal = storage
        .replay_events(&NodeContext::new(), &execution)
        .await
        .expect("load combined recovery journal");
    let transition_ids = journal
        .iter()
        .map(|event| event.transition_id.as_str())
        .collect::<BTreeSet<_>>();
    runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop final Runtime after recovery");
    drop(runtime);
    drop(kafka_bundle);

    assert_eq!(completed.status, WorkflowStatus::Succeeded);
    assert_eq!(completed.nodes["finish"].output["answer"], json!(135));
    assert_eq!(
        child_completed.nodes["finish"].output["answer"],
        json!("child-complete")
    );
    assert_eq!(completed.revision as usize, journal.len());
    assert_eq!(transition_ids.len(), journal.len());
    assert!(sink.calls.load(Ordering::Acquire) >= 3);
    assert_eq!(
        sink.effect_keys
            .lock()
            .expect("publication effect keys lock")
            .len(),
        1,
        "ambiguous delivery reuses one logical effect identity"
    );
}

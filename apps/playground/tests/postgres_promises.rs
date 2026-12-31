#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::{collections::BTreeSet, process::Command, sync::Arc, time::Duration};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

use flektor_contracts::domain::state::ExecutionView;
use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    node::PromiseRef,
    state::PromiseState,
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowProgram,
        WorkflowRegistration, WorkflowStatus,
    },
};
use flektor_contracts::ports::{DurablePromisePort, ExecutionJournalStore};
use flektor_host::host::HostBuilder;
use flektor_host::host::{FlektorRuntime, QueueBundle};
use flektor_host::queue_kafka::{KafkaOptions, KafkaQueueBundle};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresJobOutbox, PostgresModule, PostgresOptions, PostgresPromiseStore,
    PostgresPromiseWakeResource, PostgresStorage, PostgresTls, PromiseEscrowKey, TlsMode,
};
use flektor_runtime::composition::internal::StartOptions;
use flektor_runtime::internal::PromiseLimitsConfig;
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use serde_json::json;
use testcontainers_modules::{kafka::apache::Kafka, postgres::Postgres};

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

async fn connect_storage(
    options: &PostgresOptions,
    resolver: &TestSecretResolver,
) -> PostgresStorage {
    PostgresStorage::connect(options.clone(), resolver)
        .await
        .expect("connect PostgreSQL storage")
}

fn context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope.clone_from(scope);
    context.execution.execution = execution.clone();
    context.execution.invocation_id = "promise-owner".into();
    context
}

fn registration(scope: ProductScope, workflow_id: &str) -> WorkflowRegistration {
    let document = WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {"id": workflow_id, "entry": ["approval"]},
            "nodes": [
                {"id": "approval", "operation": "promise", "input": {
                    "mode": "await", "name": "approval"
                }},
                {"id": "finish", "operation": "end", "input": {"answer": 144}}
            ],
            "edges": [{"from": "approval", "to": "finish"}]
        })
        .to_string(),
    )
    .expect("parse promise workflow document");
    WorkflowRegistration {
        scope,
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

async fn build_runtime(
    storage: &PostgresStorage,
    bundle: &KafkaQueueBundle,
    workflow: &WorkflowRegistration,
    start_relay_with_host: bool,
) -> FlektorRuntime {
    let mut builder = HostBuilder::in_memory()
        .store(Arc::new(storage.clone()))
        .queue_bundle(QueueBundle::new(
            bundle.job_queue.clone(),
            bundle.job_consumer.clone(),
        ))
        .resource(Arc::new(storage.readiness_resource()))
        .postgres_promises(
            storage.clone(),
            PromiseEscrowKey::new([0x14; 32]),
            &PromiseLimitsConfig::default(),
        )
        .expect("compose PostgreSQL promise provider and wake consumer");
    if start_relay_with_host {
        builder = builder.resource(bundle.relay_resource());
    }
    let host = builder.build().expect("build PostgreSQL promise Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("build PostgreSQL promise Runtime");
    runtime
        .register_workflow(workflow.clone())
        .await
        .expect("register promise workflow");
    runtime
}

async fn wait_for_waiter(
    promises: &PostgresPromiseStore,
    context: &NodeContext,
    promise: &PromiseRef,
) {
    TimeTimeout(Duration::from_secs(20), async {
        loop {
            if let Some(view) = promises
                .peek(context, promise)
                .await
                .expect("read promise while waiting")
                && matches!(view.state, PromiseState::Pending { ref waiters } if !waiters.is_empty())
            {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("workflow registers its durable promise waiter");
}

async fn wait_for_terminal(
    storage: &PostgresStorage,
    context: &NodeContext,
    execution: &ExecutionRef,
) -> ExecutionView {
    TimeTimeout(Duration::from_secs(30), async {
        loop {
            if let Some(view) = storage
                .load(context, execution)
                .await
                .expect("load durable promise workflow")
                && view.status.is_terminal()
            {
                break view;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("workflow resumes and completes after the durable wake")
}

#[tokio::test]
async fn postgres_promise_wait_resumes_once_after_wake_handoff_restart_and_callback_retry() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL promise Runtime recovery: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL promise Runtime recovery: Docker is unavailable");
        return;
    }

    // Arrange
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let kafka_host = kafka.get_host().await.expect("Kafka host");
    let kafka_port = kafka.get_host_port_ipv4(9092).await.expect("Kafka port");
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let postgres_host = postgres.get_host().await.expect("PostgreSQL host");
    let postgres_port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{postgres_host}:{postgres_port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Standard
                .modules()
                .with(PostgresModule::Promises),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("configure PostgreSQL test TLS");
    let storage = connect_storage(&options, &resolver).await;
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    let kafka_options = KafkaOptions::new(
        format!("{kafka_host}:{kafka_port}"),
        "postgres-promises-promise-jobs",
        "postgres-promises-promise-workers",
    );
    let outbox = PostgresJobOutbox::new(storage.clone());
    let first_bundle = KafkaQueueBundle::connect(
        kafka_options.clone(),
        outbox.clone(),
        &resolver,
        "postgres-promises-promise-relay-0",
    )
    .await
    .expect("connect first Kafka relay");
    let scope = ProductScope::new("postgres-promises", "promises", "test").expect("scope");
    let workflow_id = "postgres-promises-promise-recovery";
    let execution = ExecutionRef::new(workflow_id, "run-0").expect("execution");
    let context = context(&scope, &execution);
    let workflow = registration(scope.clone(), workflow_id);
    let promise_ref = PromiseRef::new(execution.clone(), "approval").expect("promise reference");
    let mut first_runtime = build_runtime(&storage, &first_bundle, &workflow, false).await;
    first_runtime.serve().expect("serve first Runtime");
    let start = first_runtime
        .start_durable_with_options(
            workflow_id,
            json!({}),
            json!({}),
            StartOptions {
                execution: Some(execution.clone()),
                metadata: ExecutionContext {
                    scope: scope.clone(),
                    namespace: "postgres-promises".into(),
                    environment: "test".into(),
                    ..Default::default()
                },
                ..StartOptions::default()
            },
        )
        .await
        .expect("start durable promise workflow");
    assert_eq!(start.execution.as_ref(), Some(&execution));
    let first_promises =
        PostgresPromiseStore::new(storage.clone(), PromiseEscrowKey::new([0x14; 32]))
            .expect("selected schema module");
    let (_, token) = first_promises
        .create(
            &context,
            promise_ref.clone(),
            Some(Duration::from_secs(300)),
        )
        .await
        .expect("create promise for running workflow");
    let token = token.expect("new promise returns its callback token");
    let first_relay = first_bundle.relay_resource();
    first_relay.start().expect("start first relay");
    wait_for_waiter(&first_promises, &context, &promise_ref).await;
    first_runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop Runtime before settlement");
    first_relay.quiesce();
    first_relay
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop first relay");
    drop(first_runtime);
    drop(first_relay);
    drop(first_bundle);
    drop(first_promises);
    storage.pool().close().await;

    let restarted_storage = connect_storage(&options, &resolver).await;
    let restarted_bundle = KafkaQueueBundle::connect(
        kafka_options.clone(),
        PostgresJobOutbox::new(restarted_storage.clone()),
        &resolver,
        "postgres-promises-promise-relay-1",
    )
    .await
    .expect("connect relay after pre-settlement restart");
    let restarted_promises =
        PostgresPromiseStore::new(restarted_storage.clone(), PromiseEscrowKey::new([0x14; 32]))
            .expect("selected schema module");
    let mut second_runtime =
        build_runtime(&restarted_storage, &restarted_bundle, &workflow, true).await;
    second_runtime
        .serve()
        .expect("serve Runtime before settlement");
    wait_for_waiter(&restarted_promises, &context, &promise_ref).await;
    second_runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop Runtime with the promise still pending");
    drop(second_runtime);
    drop(restarted_bundle);
    drop(restarted_promises);
    restarted_storage.pool().close().await;

    let settlement_storage = connect_storage(&options, &resolver).await;
    let settlement_store = PostgresPromiseStore::new(
        settlement_storage.clone(),
        PromiseEscrowKey::new([0x14; 32]),
    )
    .expect("selected schema module");
    let content_digest = format!("sha256:{}", "a".repeat(64));
    let settlement = settlement_store
        .resolve_external_idempotent(
            &context,
            &token,
            "postgres-promises-lost-response",
            &content_digest,
            json!({"approved": true}),
        )
        .await
        .expect("persist settlement, receipt, and wake before restart");
    assert!(!settlement.duplicate);
    settlement_storage.pool().close().await;

    let handoff_storage = connect_storage(&options, &resolver).await;
    let wake_resource =
        PostgresPromiseWakeResource::new(handoff_storage.clone()).expect("selected schema module");
    let dispatched = wake_resource
        .dispatch_pending(16)
        .await
        .expect("transfer committed promise wake to the durable job outbox");
    assert_eq!(dispatched, 1);
    handoff_storage.pool().close().await;

    let recovered_storage = connect_storage(&options, &resolver).await;
    let recovered_bundle = KafkaQueueBundle::connect(
        kafka_options,
        PostgresJobOutbox::new(recovered_storage.clone()),
        &resolver,
        "postgres-promises-promise-relay-2",
    )
    .await
    .expect("connect relay after settlement restart");
    let mut recovered_runtime =
        build_runtime(&recovered_storage, &recovered_bundle, &workflow, true).await;
    recovered_runtime
        .serve()
        .expect("serve Runtime to recover durable wake");

    // Act
    let completed = wait_for_terminal(&recovered_storage, &context, &execution).await;
    let recovered_promises =
        PostgresPromiseStore::new(recovered_storage.clone(), PromiseEscrowKey::new([0x14; 32]))
            .expect("selected schema module");
    let duplicate_callback = recovered_promises
        .resolve_external_idempotent(
            &context,
            &token,
            "postgres-promises-lost-response",
            &content_digest,
            json!({"approved": true}),
        )
        .await
        .expect("replay callback after Runtime restart");
    let wake_monitor = PostgresPromiseWakeResource::new(recovered_storage.clone())
        .expect("selected schema module");
    let duplicate_wakes = wake_monitor
        .dispatch_pending(16)
        .await
        .expect("verify all durable wakes have been dispatched");
    let journal = recovered_storage
        .replay_events(&context, &execution)
        .await
        .expect("read completed workflow journal");
    let transitions = journal
        .iter()
        .map(|event| event.transition_id.as_str())
        .collect::<BTreeSet<_>>();

    // Assert
    assert_eq!(completed.status, WorkflowStatus::Succeeded);
    assert_eq!(completed.nodes["finish"].output["answer"], json!(144));
    assert!(duplicate_callback.duplicate);
    assert_eq!(duplicate_wakes, 0);
    assert_eq!(transitions.len(), journal.len());
    recovered_runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop recovered Runtime and lifecycle resources");
}

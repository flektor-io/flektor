#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::{
    collections::BTreeSet,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    DefinitionArtifact, DefinitionProvenance, WorkflowProgram, WorkflowRegistration, WorkflowStatus,
};
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    state::Job,
};
use flektor_contracts::ports::{
    ExecutionJournalStore, JobConsumer, JobControl, JobDelivery, JobQueue,
};
use flektor_host::host::HostBuilder;
use flektor_host::host::{FlektorRuntime, QueueBundle, WorkflowSource};
use flektor_host::storage_postgres_implementation::{
    PostgresJobOutbox, PostgresMigrator, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_queue_kafka::{KafkaOptions, KafkaQueueBundle};
use flektor_runtime::composition::internal::StartOptions;
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use rdkafka::{
    ClientConfig,
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use serde_json::json;
use testcontainers_modules::{kafka::apache::Kafka, postgres::Postgres};

struct ManualRelayQueue {
    inner: Arc<dyn JobQueue>,
}

#[async_trait]
impl JobQueue for ManualRelayQueue {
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

#[derive(Clone)]
enum AckBehavior {
    FailOnce(Arc<AtomicBool>),
    CountSuccess(Arc<AtomicUsize>),
}

struct AckProbeConsumer {
    inner: Arc<dyn JobConsumer>,
    behavior: AckBehavior,
}

struct AckProbeControl {
    inner: Arc<dyn JobControl>,
    behavior: AckBehavior,
}

#[async_trait]
impl JobConsumer for AckProbeConsumer {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        let mut deliveries = self.inner.receive_batch(context, limit).await?;
        for delivery in &mut deliveries {
            delivery.control = Arc::new(AckProbeControl {
                inner: Arc::clone(&delivery.control),
                behavior: self.behavior.clone(),
            });
        }
        Ok(deliveries)
    }
}

#[async_trait]
impl JobControl for AckProbeControl {
    async fn ack(&self, context: &NodeContext) -> Result<(), CoreError> {
        match &self.behavior {
            AckBehavior::FailOnce(failed) if !failed.swap(true, Ordering::AcqRel) => {
                Err(CoreError::Queue {
                    reason: "injected offset ACK failure".into(),
                })
            }
            AckBehavior::FailOnce(_) => self.inner.ack(context).await,
            AckBehavior::CountSuccess(count) => {
                self.inner.ack(context).await?;
                count.fetch_add(1, Ordering::Release);
                Ok(())
            }
        }
    }

    async fn retry(
        &self,
        context: &NodeContext,
        error: &CoreError,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.inner.retry(context, error, delay).await
    }
}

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
async fn duplicate_kafka_delivery_keeps_one_durable_transition_history() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Kafka authority: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP Kafka authority: Docker is unavailable");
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
    let storage = Arc::new(
        PostgresStorage::connect(
            PostgresOptions::new("postgres/test-dsn")
                .with_tls(PostgresTls {
                    mode: TlsMode::Disable,
                    root_certificate: None,
                    client_certificate: None,
                    client_key: None,
                })
                .expect("configure PostgreSQL test TLS"),
            &resolver,
        )
        .await
        .expect("connect PostgreSQL"),
    );
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL schema");
    let options = KafkaOptions::new(
        format!("{kafka_host}:{kafka_port}"),
        "kafka-authority-authority-jobs",
        "kafka-authority-authority-workers",
    );
    let outbox = PostgresJobOutbox::new(storage.as_ref().clone());
    let kafka_bundle = KafkaQueueBundle::connect(
        options.clone(),
        outbox.clone(),
        &resolver,
        "kafka-authority-authority-relay",
    )
    .await
    .expect("compose durable queue");
    let host = HostBuilder::in_memory()
        .store(storage.clone())
        .queue_bundle(QueueBundle::new(
            Arc::new(ManualRelayQueue {
                inner: kafka_bundle.job_queue.clone(),
            }),
            kafka_bundle.job_consumer.clone(),
        ))
        .resource(Arc::new(storage.readiness_resource()))
        .build()
        .expect("compose runtime with manual relay control");
    let mut runtime = FlektorRuntime::from_host(host).expect("build runtime");
    let workflow_id = "kafka-authority-duplicate-delivery";
    let document = WorkflowSource::Json(
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": workflow_id, "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "end",
                "input": {"answer": 137}
            }]
        })
        .to_string(),
    )
    .normalize()
    .expect("normalize workflow");
    runtime
        .register_workflow(WorkflowRegistration {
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
        })
        .await
        .expect("register durable workflow");
    runtime.serve().expect("serve runtime");
    let started = runtime
        .start_durable_with_options(
            workflow_id,
            json!({}),
            json!({}),
            StartOptions {
                execution: Some(
                    ExecutionRef::new(workflow_id, "run-0").expect("execution reference"),
                ),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start durable workflow");
    let execution = started.execution.expect("execution reference");
    let pending = outbox
        .lease_pending("kafka-authority-test-publisher", Duration::from_secs(10), 1)
        .await
        .expect("lease initial outbox job")
        .pop()
        .expect("initial workflow job");
    let payload = serde_json::to_vec(&json!({
        "job_id": &pending.job_id,
        "job": &pending.job,
    }))
    .expect("serialize duplicate job");
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", format!("{kafka_host}:{kafka_port}"))
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()
        .expect("create duplicate producer");
    // Act
    for _delivery in 0..2 {
        let header = OwnedHeaders::new().insert(Header {
            key: "flektor-job-id",
            value: Some(pending.job_id.as_bytes()),
        });
        let record = FutureRecord::to("kafka-authority-authority-jobs")
            .key(execution.execution_id.as_str())
            .payload(&payload)
            .headers(header.clone());
        producer
            .send(record, Duration::from_secs(5))
            .await
            .expect("publish duplicate delivery");
    }
    let completed = TimeTimeout(Duration::from_secs(15), async {
        loop {
            if let Some(view) = runtime
                .read_handle()
                .load_execution(&execution)
                .await
                .expect("load durable execution")
                && view.status.is_terminal()
            {
                break view;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("duplicate Kafka delivery completes the workflow");
    let journal = storage
        .replay_events(&NodeContext::new(), &execution)
        .await
        .expect("read durable journal");
    let transition_ids = journal
        .iter()
        .map(|event| event.transition_id.as_str())
        .collect::<BTreeSet<_>>();
    runtime
        .shutdown(Duration::from_secs(2))
        .await
        .expect("shut down runtime");
    drop(runtime);
    drop(kafka_bundle);
    storage.pool().close().await;

    // Assert
    assert_eq!(completed.status, WorkflowStatus::Succeeded);
    assert!(!journal.is_empty());
    assert_eq!(transition_ids.len(), journal.len());
}

#[tokio::test]
async fn semantic_commit_survives_lost_offset_ack_and_consumer_restart() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Kafka ACK recovery: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP Kafka ACK recovery: Docker is unavailable");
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
    let storage = Arc::new(
        PostgresStorage::connect(
            PostgresOptions::new("postgres/test-dsn")
                .with_tls(PostgresTls {
                    mode: TlsMode::Disable,
                    root_certificate: None,
                    client_certificate: None,
                    client_key: None,
                })
                .expect("configure PostgreSQL test TLS"),
            &resolver,
        )
        .await
        .expect("connect PostgreSQL"),
    );
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL schema");
    let options = KafkaOptions::new(
        format!("{kafka_host}:{kafka_port}"),
        "kafka-authority-ack-cut-jobs",
        "kafka-authority-ack-cut-workers",
    );
    let outbox = PostgresJobOutbox::new(storage.as_ref().clone());
    let first_bundle = KafkaQueueBundle::connect(
        options.clone(),
        outbox.clone(),
        &resolver,
        "kafka-authority-ack-cut-relay",
    )
    .await
    .expect("compose first Kafka queue");
    let ack_failed = Arc::new(AtomicBool::new(false));
    let first_consumer: Arc<dyn JobConsumer> = Arc::new(AckProbeConsumer {
        inner: first_bundle.job_consumer.clone(),
        behavior: AckBehavior::FailOnce(Arc::clone(&ack_failed)),
    });
    let first_host = HostBuilder::in_memory()
        .store(storage.clone())
        .queue_bundle(QueueBundle::new(
            first_bundle.job_queue.clone(),
            first_consumer,
        ))
        .resource(Arc::new(storage.readiness_resource()))
        .build()
        .expect("compose first runtime");
    let mut first_runtime = FlektorRuntime::from_host(first_host).expect("build first runtime");
    let workflow_id = "kafka-authority-ack-cut-recovery";
    let document = WorkflowSource::Json(
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": workflow_id, "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "end",
                "input": {"answer": 137}
            }]
        })
        .to_string(),
    )
    .normalize()
    .expect("normalize workflow");
    first_runtime
        .register_workflow(WorkflowRegistration {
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
            program: WorkflowProgram::Graph {
                document: document.clone(),
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
        .await
        .expect("register workflow on first runtime");
    first_runtime.serve().expect("serve first runtime");
    let started = first_runtime
        .start_durable_with_options(
            workflow_id,
            json!({}),
            json!({}),
            StartOptions {
                execution: Some(
                    ExecutionRef::new(workflow_id, "run-0").expect("execution reference"),
                ),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start durable workflow");
    let execution = started.execution.expect("execution reference");
    let committed_view = TimeTimeout(Duration::from_secs(15), async {
        loop {
            if let Some(view) = first_runtime
                .read_handle()
                .load_execution(&execution)
                .await
                .expect("load durable execution")
                && view.status.is_terminal()
                && ack_failed.load(Ordering::Acquire)
            {
                break view;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("semantic commit completes before the injected offset ACK failure");
    let journal_before_restart = storage
        .replay_events(&NodeContext::new(), &execution)
        .await
        .expect("read journal after semantic commit");
    first_runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("shutdown first runtime and relay");
    drop(first_runtime);
    drop(first_bundle);

    let second_bundle = KafkaQueueBundle::connect(
        options,
        outbox.clone(),
        &resolver,
        "kafka-authority-ack-cut-relay-restarted",
    )
    .await
    .expect("reconnect Kafka queue after restart");
    let successful_acks = Arc::new(AtomicUsize::new(0));
    let second_consumer: Arc<dyn JobConsumer> = Arc::new(AckProbeConsumer {
        inner: second_bundle.job_consumer.clone(),
        behavior: AckBehavior::CountSuccess(Arc::clone(&successful_acks)),
    });
    let second_host = HostBuilder::in_memory()
        .store(storage.clone())
        .queue_bundle(QueueBundle::new(
            second_bundle.job_queue.clone(),
            second_consumer,
        ))
        .resource(Arc::new(storage.readiness_resource()))
        .build()
        .expect("compose recovery runtime");
    let mut second_runtime =
        FlektorRuntime::from_host(second_host).expect("build recovery runtime");
    second_runtime
        .register_workflow(WorkflowRegistration {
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
        })
        .await
        .expect("register workflow on recovery runtime");
    second_runtime.serve().expect("serve recovery runtime");
    TimeTimeout(Duration::from_secs(15), async {
        while successful_acks.load(Ordering::Acquire) == 0 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("redelivered job is acknowledged after restart");
    let recovered = second_runtime
        .read_handle()
        .load_execution(&execution)
        .await
        .expect("load recovered execution")
        .expect("execution survives restart");
    let journal_after_restart = storage
        .replay_events(&NodeContext::new(), &execution)
        .await
        .expect("read journal after redelivery");
    second_runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("shutdown recovery runtime and relay");
    drop(second_runtime);
    drop(second_bundle);
    storage.pool().close().await;

    // Assert
    assert_eq!(committed_view.status, WorkflowStatus::Succeeded);
    assert_eq!(recovered.status, WorkflowStatus::Succeeded);
    assert_eq!(
        journal_after_restart
            .iter()
            .map(|event| (
                event.sequence,
                event.transition_id.as_str(),
                event.kind.as_str(),
                event.generation,
                event.revision,
            ))
            .collect::<Vec<_>>(),
        journal_before_restart
            .iter()
            .map(|event| (
                event.sequence,
                event.transition_id.as_str(),
                event.kind.as_str(),
                event.generation,
                event.revision,
            ))
            .collect::<Vec<_>>(),
        "redelivery after a lost offset ACK must not append another semantic transition"
    );
    assert!(ack_failed.load(Ordering::Acquire));
    assert!(successful_acks.load(Ordering::Acquire) > 0);
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{sync::Arc, time::Duration};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::task::yield_now as TaskYieldNow;

use chrono::Utc;
use flektor_contracts::domain::{
    context::{
        DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeContext, ProductScope,
        TransitionId,
    },
    state::{Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION},
};
use flektor_contracts::ports::{JobConsumer, JobQueue, QueueObservationPort, QueueState};
use flektor_host::storage_postgres_implementation::{
    PostgresJobOutbox, PostgresMigrator, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_queue_kafka::{KafkaOptions, KafkaQueueBundle};
use rdkafka::{
    ClientConfig,
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use sqlx::query;
use testcontainers_modules::{kafka::apache::Kafka, postgres::Postgres};

struct TestSecretResolver {
    dsn: String,
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/test-dsn" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ));
        }
        Ok(self.dsn.as_bytes().to_vec())
    }
}

#[tokio::test]
async fn relay_consumes_and_commits_a_real_kafka_job() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Kafka queue conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let kafka_host = kafka.get_host().await.expect("Kafka host");
    let kafka_port = kafka.get_host_port_ipv4(9092).await.expect("Kafka port");
    let postgres = Postgres::default().start().await.expect("start PostgreSQL");
    let postgres_host = postgres.get_host().await.expect("PostgreSQL host");
    let postgres_port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!(
            "postgres://postgres:postgres@{postgres_host}:{postgres_port}/postgres?sslmode=disable"
        ),
    };
    let postgres_options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS options");
    let storage = PostgresStorage::connect(postgres_options, &resolver)
        .await
        .expect("connect PostgreSQL");
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("migrate PostgreSQL");
    let execution = ExecutionRef::new("kafka-job-execution", "run-0").expect("execution ref");
    let scope = ProductScope::new("org-a", "project-a", "production").expect("scope");
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'running', 0, '{}'::jsonb, '{}'::jsonb, $7)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("workflow-a")
    .bind(Utc::now())
    .execute(storage.pool())
    .await
    .expect("insert execution authority");
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new("invocation-a").expect("job invocation id"),
        namespace: "test".into(),
        environment: scope.environment.clone(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::new("sha256:test").expect("job definition hash"),
        transition_id: TransitionId::new("transition-a").expect("job transition id"),
        node: JobNodeRef::named("root").expect("job node reference"),
        kind: JobKind::default(),
    };
    let metadata = ExecutionContext {
        execution: execution.clone(),
        scope,
        invocation_id: job.invocation_id.to_string(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&execution, "invocation-a", &metadata);
    let outbox = PostgresJobOutbox::new(storage.clone());
    let kafka_options = KafkaOptions::new(
        format!("{kafka_host}:{kafka_port}"),
        "flektor-internal-jobs-test",
        "flektor-internal-workers-test",
    )
    .with_flow_control(1024 * 1024, 2, 2 * 1024 * 1024);
    let bundle = KafkaQueueBundle::connect(
        kafka_options.clone(),
        outbox.clone(),
        &resolver,
        "relay-test",
    )
    .await
    .expect("compose Kafka queue");
    bundle
        .job_queue
        .enqueue(&context, job.clone())
        .await
        .expect("enqueue into PostgreSQL outbox");
    let relay_resource = bundle.relay_resource();
    relay_resource.start().expect("start Host relay resource");

    // Act
    let mut deliveries = Vec::new();
    for _attempt in 0..100 {
        deliveries = bundle
            .job_consumer
            .receive_batch(&context, 1)
            .await
            .expect("receive Kafka job");
        if !deliveries.is_empty() {
            break;
        }
    }
    let delivery = deliveries.pop().expect("Kafka job delivery");
    relay_resource
        .health()
        .await
        .expect("Kafka relay resource remains healthy");
    let outbox_stats = outbox.stats().await.expect("inspect published outbox job");
    assert_eq!(outbox_stats.unpublished, 0);
    relay_resource.quiesce();
    relay_resource
        .shutdown(Duration::from_secs(1))
        .await
        .expect("stop Host relay resource");
    let competing_bundle = KafkaQueueBundle::connect(
        kafka_options.clone(),
        outbox.clone(),
        &resolver,
        "relay-rebalance-test",
    )
    .await
    .expect("join Kafka consumer group");
    let mut reassigned_deliveries = Vec::new();
    for _attempt in 0..100 {
        let _previous_assignment_poll = bundle
            .job_consumer
            .receive_batch(&context, 1)
            .await
            .expect("poll revoked Kafka assignment");
        reassigned_deliveries = competing_bundle
            .job_consumer
            .receive_batch(&context, 1)
            .await
            .expect("receive Kafka job after rebalance");
        if !reassigned_deliveries.is_empty() {
            break;
        }
    }
    let reassigned_delivery = reassigned_deliveries
        .pop()
        .expect("redeliver job after partition reassignment");
    let reassigned_execution = reassigned_delivery.job.execution.clone();
    let stale_ack = delivery.control.ack(&context).await;
    drop(reassigned_delivery);
    drop(delivery);
    drop(competing_bundle);
    drop(bundle);
    let bundle = KafkaQueueBundle::connect(
        kafka_options.clone(),
        outbox.clone(),
        &resolver,
        "relay-recovery-test",
    )
    .await
    .expect("recompose Kafka queue after consumer restart");
    let mut deliveries = Vec::new();
    for _attempt in 0..100 {
        deliveries = bundle
            .job_consumer
            .receive_batch(&context, 1)
            .await
            .expect("receive redelivered Kafka job");
        if !deliveries.is_empty() {
            break;
        }
    }
    let delivery = deliveries.pop().expect("redelivered Kafka job");
    delivery
        .control
        .ack(&context)
        .await
        .expect("commit offset after durable acknowledgement");
    delivery
        .control
        .ack(&context)
        .await
        .expect("repeated acknowledgement is idempotent");
    let mut uncertain_job = job.clone();
    uncertain_job.invocation_id =
        InvocationId::new("lost-publish-response").expect("job invocation id");
    uncertain_job.transition_id =
        TransitionId::new("transition-lost-publish-response").expect("job transition id");
    bundle
        .job_queue
        .enqueue(&context, uncertain_job.clone())
        .await
        .expect("enqueue job for ambiguous publish");
    let uncertain_publish = outbox
        .lease_pending("relay-lost-response", Duration::from_secs(10), 1)
        .await
        .expect("lease job for ambiguous publish")
        .pop()
        .expect("leased job");
    let uncertain_payload = serde_json::to_vec(&serde_json::json!({
        "job_id": &uncertain_publish.job_id,
        "job": &uncertain_publish.job,
    }))
    .expect("serialize uncertain publish");
    let uncertain_producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", format!("{kafka_host}:{kafka_port}"))
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()
        .expect("create fault-injection producer");
    let uncertain_headers = OwnedHeaders::new().insert(Header {
        key: "flektor-job-id",
        value: Some(uncertain_publish.job_id.as_bytes()),
    });
    let uncertain_record = FutureRecord::to("flektor-internal-jobs-test")
        .key(uncertain_job.execution.execution_id.as_str())
        .payload(&uncertain_payload)
        .headers(uncertain_headers);
    uncertain_producer
        .send(uncertain_record, Duration::from_secs(5))
        .await
        .expect("broker accepts publish before its response is discarded");
    outbox
        .release_lease(&uncertain_publish.job_id, &uncertain_publish.lease_token)
        .await
        .expect("release lease after lost publish response");
    let recovered_publish_count = bundle
        .relay
        .run_once(1)
        .await
        .expect("retry uncertain Kafka publish");
    let mut duplicate_deliveries = Vec::new();
    for _attempt in 0..100 {
        duplicate_deliveries = bundle
            .job_consumer
            .receive_batch(&context, 2)
            .await
            .expect("receive at-least-once duplicate");
        if duplicate_deliveries.len() == 2 {
            break;
        }
        for delivery in duplicate_deliveries.drain(..) {
            delivery
                .control
                .ack(&context)
                .await
                .expect("settle partial duplicate batch");
        }
    }
    let duplicate_count = duplicate_deliveries.len();
    let duplicate_invocations = duplicate_deliveries
        .iter()
        .map(|delivery| delivery.job.invocation_id.clone())
        .collect::<Vec<_>>();
    for delivery in duplicate_deliveries {
        delivery
            .control
            .ack(&context)
            .await
            .expect("ack duplicate after outbox cleanup");
    }
    let mut failed_confirmation_job = job.clone();
    failed_confirmation_job.invocation_id =
        InvocationId::new("failed-outbox-confirmation").expect("job invocation id");
    failed_confirmation_job.transition_id =
        TransitionId::new("transition-failed-outbox-confirmation").expect("job transition id");
    bundle
        .job_queue
        .enqueue(&context, failed_confirmation_job.clone())
        .await
        .expect("enqueue job for outbox confirmation failure");
    query(
        "CREATE FUNCTION fail_job_outbox_confirmation() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'injected outbox confirmation failure';
             RETURN NEW;
         END;
         $$",
    )
    .execute(storage.pool())
    .await
    .expect("install outbox confirmation fault");
    query(
        "CREATE TRIGGER fail_job_outbox_confirmation
         BEFORE UPDATE OF published_at ON flektor_internal_job_outbox
         FOR EACH ROW
         WHEN (OLD.published_at IS NULL AND NEW.published_at IS NOT NULL)
         EXECUTE FUNCTION fail_job_outbox_confirmation()",
    )
    .execute(storage.pool())
    .await
    .expect("enable outbox confirmation fault");
    let confirmation_failure = bundle.relay.run_once(1).await;
    query("DROP TRIGGER fail_job_outbox_confirmation ON flektor_internal_job_outbox")
        .execute(storage.pool())
        .await
        .expect("remove outbox confirmation fault");
    query("DROP FUNCTION fail_job_outbox_confirmation()")
        .execute(storage.pool())
        .await
        .expect("remove outbox confirmation fault function");
    let confirmation_retry_count = bundle
        .relay
        .run_once(1)
        .await
        .expect("retry publish after outbox confirmation failure");
    let mut failed_confirmation_deliveries = Vec::new();
    for _attempt in 0..100 {
        failed_confirmation_deliveries = bundle
            .job_consumer
            .receive_batch(&context, 2)
            .await
            .expect("receive duplicate after outbox confirmation retry");
        if failed_confirmation_deliveries.len() == 2 {
            break;
        }
        for delivery in failed_confirmation_deliveries.drain(..) {
            delivery
                .control
                .ack(&context)
                .await
                .expect("settle partial outbox confirmation delivery");
        }
    }
    let failed_confirmation_invocations = failed_confirmation_deliveries
        .iter()
        .map(|delivery| delivery.job.invocation_id.clone())
        .collect::<Vec<_>>();
    for delivery in failed_confirmation_deliveries.drain(..) {
        delivery
            .control
            .ack(&context)
            .await
            .expect("ack duplicate after outbox confirmation retry");
    }
    let observation = bundle
        .observation
        .observe_queue(&context, "internal-jobs")
        .await
        .expect("observe Kafka queue");
    for invocation_id in ["backpressure-a", "backpressure-b"] {
        let mut pending_job = job.clone();
        pending_job.invocation_id = InvocationId::new(invocation_id).expect("job invocation id");
        pending_job.transition_id =
            TransitionId::new(format!("transition-{invocation_id}")).expect("job transition id");
        bundle
            .job_queue
            .enqueue(&context, pending_job)
            .await
            .expect("enqueue bounded-flow jobs");
    }
    let relayed_jobs = bundle.relay.run_once(2).await.expect("relay jobs");
    let bounded_deliveries = bundle
        .job_consumer
        .receive_batch(&context, 2)
        .await
        .expect("fill bounded consumer window");
    let bounded_delivery_count = bounded_deliveries.len();
    let waiting_context = context.detached();
    let cancellation = waiting_context.cancellation.clone();
    let consumer = Arc::clone(&bundle.job_consumer);
    let waiting = tokio::spawn(async move { consumer.receive_batch(&waiting_context, 1).await });
    TaskYieldNow().await;
    cancellation.cancel();

    let cancelled_receive = waiting.await.expect("join cancelled receive");
    let saturated = bundle
        .observation
        .observe_queue(&context, "internal-jobs")
        .await
        .expect("observe saturated queue");
    let saturated_in_flight = saturated
        .states
        .iter()
        .find(|state| state.state == QueueState::Claimed)
        .map(|state| state.depth);
    for delivery in bounded_deliveries {
        delivery
            .control
            .ack(&context)
            .await
            .expect("ack bounded-flow job");
    }
    let mut resumed_job = job.clone();
    resumed_job.invocation_id =
        InvocationId::new("backpressure-resumed").expect("job invocation id");
    resumed_job.transition_id =
        TransitionId::new("transition-backpressure-resumed").expect("job transition id");
    bundle
        .job_queue
        .enqueue(&context, resumed_job.clone())
        .await
        .expect("enqueue after releasing capacity");
    let resumed_relay_count = bundle.relay.run_once(1).await.expect("relay resumed job");
    let mut resumed_deliveries = Vec::new();
    for _attempt in 0..100 {
        resumed_deliveries = bundle
            .job_consumer
            .receive_batch(&context, 1)
            .await
            .expect("receive after releasing capacity");
        if !resumed_deliveries.is_empty() {
            break;
        }
    }
    let resumed_delivery = resumed_deliveries.pop().expect("receive resumed Kafka job");
    let resumed_invocation = resumed_delivery.job.invocation_id.clone();
    resumed_delivery
        .control
        .ack(&context)
        .await
        .expect("ack after capacity resumes");
    let mut expired_context = NodeContext::new();
    expired_context.execution.deadline_at = Some(Utc::now());
    let expired_receive = bundle.job_consumer.receive_batch(&expired_context, 1).await;

    // Assert
    assert_eq!(reassigned_execution, job.execution);
    assert!(stale_ack.is_err());
    assert_eq!(delivery.job.execution, job.execution);
    assert_eq!(observation.provider, "kafka");
    assert_eq!(observation.states.len(), 3);
    assert!(observation.health.ok);
    assert_eq!(
        observation.labels.get("provider").map(String::as_str),
        Some("kafka")
    );
    assert_eq!(recovered_publish_count, 1);
    assert_eq!(duplicate_count, 2);
    assert!(confirmation_failure.is_err());
    assert_eq!(confirmation_retry_count, 1);
    assert_eq!(
        failed_confirmation_invocations,
        [
            failed_confirmation_job.invocation_id.clone(),
            failed_confirmation_job.invocation_id.clone()
        ]
    );
    assert_eq!(
        duplicate_invocations,
        [
            uncertain_job.invocation_id.clone(),
            uncertain_job.invocation_id.clone()
        ]
    );
    assert_eq!(relayed_jobs, 2);
    assert_eq!(bounded_delivery_count, 2);
    assert!(cancelled_receive.is_err());
    assert_eq!(saturated_in_flight, Some(2));
    assert_eq!(resumed_relay_count, 1);
    assert_eq!(resumed_invocation, resumed_job.invocation_id);
    assert!(expired_receive.is_err());
}

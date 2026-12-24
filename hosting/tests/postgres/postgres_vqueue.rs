#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, time::Duration};

use chrono::Utc;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    state::Job,
};
use flektor_contracts::{
    ports::VQueuePort,
    queue::{ItemTransition, QueueItem, VQueueId},
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresOptions, PostgresStorage, PostgresTls, PostgresVQueue,
    TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};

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

async fn start_store() -> Option<(ContainerAsync<Postgres>, PostgresStorage)> {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP PostgreSQL virtual queue tests: set FLEKTOR_TEST_SERVICES=1 to run services"
        );
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL virtual queue tests: Docker is unavailable");
        return None;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL test container");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresBase::Minimal.modules().with(PostgresModule::Queues))
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL test storage");
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    Some((container, storage))
}

fn context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution = ExecutionContext {
        scope: scope.clone(),
        execution: execution.clone(),
        ..ExecutionContext::default()
    };
    context
}

fn item(queue: &VQueueId, execution: &ExecutionRef, invocation_id: &str) -> QueueItem {
    let job: Job = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "execution": execution,
        "invocation_id": invocation_id,
        "namespace": "vqueue-project",
        "environment": "integration",
        "generation": 1,
        "transition_id": format!("transition-{invocation_id}"),
        "node": {"id": "step", "operation": "mapping"}
    }))
    .expect("job");
    QueueItem::new_at(job, Utc::now()).with_queue(queue.clone())
}

#[tokio::test]
async fn postgres_vqueue_pause_keeps_items_and_resume_delivers_them() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("org-vqueue", "project-vqueue", "integration").expect("scope");
    let execution = ExecutionRef::new("vqueue-execution", "run-0").expect("execution");
    let context = context(&scope, &execution);
    let queue = VQueueId::named("orders");
    let vqueue = PostgresVQueue::new(storage).expect("selected schema module");

    // Act
    vqueue
        .set_paused(&context, &queue, true)
        .await
        .expect("pause queue");
    let receipt = vqueue
        .enqueue(&context, item(&queue, &execution, "invocation-vqueue-1"))
        .await
        .expect("enqueue item");
    let stats_while_paused = vqueue.stats(&context, &queue).await.expect("paused stats");
    let withheld = vqueue
        .next(&context, &queue, "host-a", Duration::from_secs(30))
        .await
        .expect("paused queue has no delivery");
    let inactive_queues = vqueue
        .active_queues(&context, 10)
        .await
        .expect("active queues while paused");
    vqueue
        .set_paused(&context, &queue, false)
        .await
        .expect("resume queue");
    let active_queues = vqueue
        .active_queues(&context, 10)
        .await
        .expect("active queues after resume");
    let delivery = vqueue
        .next(&context, &queue, "host-a", Duration::from_secs(30))
        .await
        .expect("claim item after resume");
    vqueue
        .transition(
            &context,
            "invocation-vqueue-1",
            ItemTransition::FinishSucceeded,
        )
        .await
        .expect("finish delivered item");
    let stats_after_finish = vqueue
        .stats(&context, &queue)
        .await
        .expect("finished stats");
    let active_queues_after_finish = vqueue
        .active_queues(&context, 10)
        .await
        .expect("active queues after finish");

    // Assert
    assert!(!receipt.duplicate);
    assert_eq!(stats_while_paused.inbox, 1);
    assert!(stats_while_paused.paused_queue);
    assert!(withheld.is_none());
    assert!(inactive_queues.is_empty());
    assert_eq!(active_queues, vec![queue]);
    assert_eq!(
        delivery.map(|item| item.item.item_id),
        Some(receipt.item_id)
    );
    assert_eq!(stats_after_finish.finished, 1);
    assert!(active_queues_after_finish.is_empty());
}

#[tokio::test]
async fn postgres_vqueue_enqueue_is_idempotent_and_rejects_changed_requests() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope =
        ProductScope::new("org-vqueue-dedup", "project-vqueue", "integration").expect("scope");
    let execution = ExecutionRef::new("vqueue-execution-dedup", "run-0").expect("execution");
    let context = context(&scope, &execution);
    let queue = VQueueId::named("orders");
    let vqueue = PostgresVQueue::new(storage).expect("selected schema module");
    let request_item = item(&queue, &execution, "invocation-vqueue-dedup");

    // Act
    let first = vqueue
        .enqueue(&context, request_item.clone())
        .await
        .expect("enqueue item");
    let duplicate = vqueue
        .enqueue(&context, request_item.clone())
        .await
        .expect("deduplicate item");
    let changed = vqueue
        .enqueue(
            &context,
            item(&queue, &execution, "invocation-vqueue-dedup").with_lock_hint(true),
        )
        .await;

    // Assert
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert_eq!(first.seq, duplicate.seq);
    assert_eq!(first.item_id, duplicate.item_id);
    assert!(matches!(changed, Err(CoreError::ExecutionConflict)));
}

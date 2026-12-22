#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::process::Command;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::ports::ResourceLifecycle;
use flektor_host::storage_postgres_implementation::{
    MAX_PROCESSED_ROW_SWEEP_BATCH, MIN_PROCESSED_ROW_AGE, MIN_PROCESSED_ROW_SWEEP_PERIOD,
    PostgresMigrator, PostgresOptions, PostgresProcessedRowSweeper, PostgresStorage,
    PostgresStorageError, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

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
        eprintln!("SKIP PostgreSQL processed-row sweep: set FLEKTOR_TEST_SERVICES=1");
        return None;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL processed-row sweep: Docker is unavailable");
        return None;
    }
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
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply migrations");
    Some((container, storage))
}

async fn insert_release(
    storage: &PostgresStorage,
    transition: &str,
    acknowledged_at: Option<DateTime<Utc>>,
) {
    sqlx::query(
        "INSERT INTO flektor_flow_control_releases
            (execution_id, run_id, transition_id, created_at, acknowledged_at)
         VALUES ('execution', 'run', $1, $2, $3)",
    )
    .bind(transition)
    .bind(Utc::now() - ChronoDuration::hours(2))
    .bind(acknowledged_at)
    .execute(storage.pool())
    .await
    .expect("insert release");
}

async fn count(storage: &PostgresStorage, table: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(storage.pool())
        .await
        .expect("count rows")
}

async fn insert_visibility_update(
    storage: &PostgresStorage,
    sequence: i64,
    indexed_at: Option<DateTime<Utc>>,
) {
    let mut connection = storage.pool().acquire().await.expect("connection");
    sqlx::query("SET session_replication_role = replica")
        .execute(&mut *connection)
        .await
        .expect("disable foreign-key triggers for the fixture");
    sqlx::query(
        "INSERT INTO flektor_visibility_index_updates
            (organization_id, project_id, environment, sequence, execution_id, run_id,
             source_revision, schema_version, payload, created_at, indexed_at)
         VALUES ('org', 'project', 'env', $1, $2, 'run', $1, 1, '{}'::jsonb, $3, $4)",
    )
    .bind(sequence)
    .bind(format!("execution-{sequence}"))
    .bind(Utc::now() - ChronoDuration::hours(2))
    .bind(indexed_at)
    .execute(&mut *connection)
    .await
    .expect("insert visibility update");
}

async fn insert_activation(
    storage: &PostgresStorage,
    id: &str,
    state: &str,
    committed_at: Option<DateTime<Utc>>,
) {
    sqlx::query(
        "INSERT INTO flektor_durable_activations
            (activation_id, idempotency_key, intent_digest, queue, state, fence,
             delivery_attempt, semantic_committed_at, updated_at, record_json)
         VALUES ($1, $1, 'digest', 'queue', $2, 0, 0, $3, now(), '{}'::jsonb)",
    )
    .bind(id)
    .bind(state)
    .bind(committed_at)
    .execute(storage.pool())
    .await
    .expect("insert activation");
}

#[tokio::test]
async fn sweep_rejects_a_batch_or_age_outside_the_accepted_range() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Act
    let zero_batch = PostgresProcessedRowSweeper::new(storage.clone(), 0, MIN_PROCESSED_ROW_AGE);
    let large_batch = PostgresProcessedRowSweeper::new(
        storage.clone(),
        MAX_PROCESSED_ROW_SWEEP_BATCH + 1,
        MIN_PROCESSED_ROW_AGE,
    );
    let short_age = PostgresProcessedRowSweeper::new(storage, 10, Duration::from_secs(1));

    // Assert
    for result in [zero_batch, large_batch, short_age] {
        assert!(matches!(
            result,
            Err(PostgresStorageError::InvalidOption { .. })
        ));
    }
}

#[tokio::test]
async fn sweep_removes_only_processed_rows_older_than_the_age_and_honors_the_batch() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let now = Utc::now();
    let old = now - ChronoDuration::hours(1);
    let recent = now - ChronoDuration::seconds(10);

    // Arrange
    insert_release(&storage, "old-1", Some(old)).await;
    insert_release(&storage, "old-2", Some(old)).await;
    insert_release(&storage, "old-3", Some(old)).await;
    insert_release(&storage, "recent", Some(recent)).await;
    insert_release(&storage, "pending", None).await;
    sqlx::query(
        "INSERT INTO flektor_visibility_scopes
            (organization_id, project_id, environment, enabled, next_sequence, indexed_through)
         VALUES ('org', 'project', 'env', TRUE, 10, 3)",
    )
    .execute(storage.pool())
    .await
    .expect("insert visibility scope");
    insert_visibility_update(&storage, 1, Some(old)).await;
    insert_visibility_update(&storage, 2, Some(recent)).await;
    insert_visibility_update(&storage, 3, None).await;
    insert_visibility_update(&storage, 4, Some(old)).await;
    insert_activation(&storage, "old-terminal", "semantic_committed", Some(old)).await;
    insert_activation(
        &storage,
        "recent-terminal",
        "semantic_committed",
        Some(recent),
    )
    .await;
    insert_activation(&storage, "pending", "pending", None).await;
    let sweeper = PostgresProcessedRowSweeper::new(storage.clone(), 2, MIN_PROCESSED_ROW_AGE)
        .expect("sweeper");

    // Act
    let first = sweeper.sweep(now).await.expect("first sweep");
    let second = sweeper.sweep(now).await.expect("second sweep");

    // Assert
    assert_eq!(first.flow_control_releases, 2);
    assert_eq!(second.flow_control_releases, 1);
    assert_eq!(first.visibility_updates, 1);
    assert_eq!(second.visibility_updates, 0);
    assert_eq!(first.durable_activations, 1);
    assert_eq!(second.durable_activations, 0);
    assert_eq!(count(&storage, "flektor_flow_control_releases").await, 2);
    assert_eq!(count(&storage, "flektor_visibility_index_updates").await, 3);
    assert_eq!(count(&storage, "flektor_durable_activations").await, 2);
}

#[tokio::test]
async fn sweep_resource_removes_old_processed_rows_until_it_is_shut_down() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Arrange
    insert_release(&storage, "old", Some(Utc::now() - ChronoDuration::hours(1))).await;
    insert_release(&storage, "pending", None).await;
    let resource = PostgresProcessedRowSweeper::new(storage.clone(), 10, MIN_PROCESSED_ROW_AGE)
        .expect("sweeper")
        .resource(MIN_PROCESSED_ROW_SWEEP_PERIOD)
        .expect("resource");

    // Act
    resource.start().expect("start sweep");
    TimeTimeout(Duration::from_secs(10), async {
        while count(&storage, "flektor_flow_control_releases").await != 1 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("the sweep removes the old acknowledged row");
    let healthy = resource.health().await;
    resource
        .shutdown(Duration::from_secs(5))
        .await
        .expect("shutdown");
    let after_shutdown = resource.health().await;
    let totals = resource.totals();

    // Assert
    assert!(healthy.is_ok());
    assert!(after_shutdown.is_err());
    assert_eq!(count(&storage, "flektor_flow_control_releases").await, 1);
    assert_eq!(totals.removed.flow_control_releases, 1);
    assert_eq!(totals.removed.visibility_updates, 0);
    assert_eq!(totals.failed_sweeps, 0);
}

#[tokio::test]
async fn sweep_resource_rejects_a_period_below_the_minimum() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Act
    let result = PostgresProcessedRowSweeper::new(storage, 10, MIN_PROCESSED_ROW_AGE)
        .expect("sweeper")
        .resource(Duration::from_millis(10));

    // Assert
    assert!(matches!(
        result,
        Err(PostgresStorageError::InvalidOption { .. })
    ));
}

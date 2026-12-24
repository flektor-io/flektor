#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::{process::Command, time::Duration};
use tokio::time::timeout as TimeTimeout;

use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    error::{CoreError, StorageFailureKind},
    node::NodeDefinition,
};
use flektor_contracts::{
    ports::ExecutionJournalStore,
    ports::{LockAcquireRequest, LockPort},
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use sqlx::postgres::PgPoolOptions;
use testcontainers_modules::postgres::Postgres;

use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresLockPort, PostgresModule, PostgresOptions, PostgresStorage, PostgresTls,
    TlsMode,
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
async fn postgres_timeout_and_connection_termination_are_bounded_and_recoverable() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL failure injection: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL failure injection: Docker is unavailable");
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
    let dsn = format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable");
    let resolver = TestSecretResolver(dsn.clone());
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresBase::Minimal.modules().with(PostgresModule::Locks))
        .with_max_connections(4)
        .expect("connection pool bounds")
        .with_lock_timeout_ms(20)
        .expect("lock timeout bounds")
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
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    let scope = ProductScope::new("failure-org", "postgres", "integration").expect("scope");
    let mut context = NodeContext::new();
    context.execution.scope = scope.clone();
    let lock = PostgresLockPort::new(storage.clone()).expect("selected schema module");
    let first_execution = ExecutionRef::new("failure-owner-a", "run-0").expect("execution");
    context.execution.execution = first_execution.clone();
    let request = |execution: ExecutionRef, invocation: &str, owner: &str| LockAcquireRequest {
        execution,
        invocation_id: invocation.into(),
        node: NodeDefinition::default(),
        lock_key: "failure-timeout-lock".into(),
        owner_token: owner.into(),
        ttl: Some(Duration::from_secs(30)),
        wait: Some(Duration::from_secs(30)),
        expected_revision: None,
    };
    let _lease = lock
        .acquire_or_wait(
            &context,
            request(first_execution, "invocation-a", "owner-a"),
        )
        .await
        .expect("acquire the lock");
    let scope_key = serde_json::to_string(&scope).expect("encode scope");
    let mut blocker = storage.pool().begin().await.expect("begin lock blocker");
    sqlx::query(
        "SELECT 1 FROM flektor_resource_locks
         WHERE scope_key = $1 AND lock_key = $2 FOR UPDATE",
    )
    .bind(&scope_key)
    .bind("failure-timeout-lock")
    .fetch_one(&mut *blocker)
    .await
    .expect("hold the lock row");

    // Act
    let second_execution = ExecutionRef::new("failure-owner-b", "run-0").expect("execution");
    context.execution.execution = second_execution.clone();
    let timeout_result = lock
        .acquire_or_wait(
            &context,
            request(second_execution.clone(), "invocation-b", "owner-b"),
        )
        .await;
    blocker.rollback().await.expect("release lock blocker");

    let mut victim = storage
        .pool()
        .acquire()
        .await
        .expect("acquire connection to terminate");
    let backend_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *victim)
        .await
        .expect("read backend id");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&dsn)
        .await
        .expect("connect fault injector");
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(backend_pid)
        .fetch_one(&admin)
        .await
        .expect("terminate selected backend");
    let interrupted_query = sqlx::query("SELECT 1").fetch_one(&mut *victim).await;
    drop(victim);
    let recovered_query = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(storage.pool())
        .await;
    admin.close().await;

    let paused = Command::new("docker")
        .args(["pause", container.id()])
        .output()
        .expect("pause PostgreSQL container");
    let partitioned_query = TimeTimeout(
        Duration::from_millis(100),
        storage.load(&context, &second_execution),
    )
    .await;
    let resumed = Command::new("docker")
        .args(["unpause", container.id()])
        .output()
        .expect("resume PostgreSQL container");
    let recovered_after_partition = storage.load(&context, &second_execution).await;

    // Assert
    assert!(matches!(
        timeout_result,
        Err(CoreError::StorageFailure(StorageFailureKind::Retryable))
    ));
    let timeout_message = timeout_result
        .expect_err("lock row must time out")
        .to_string();
    assert!(!timeout_message.contains("failure-timeout-lock"));
    assert!(terminated);
    assert!(interrupted_query.is_err());
    assert_eq!(
        recovered_query.expect("pool reconnects after backend loss"),
        1
    );
    assert!(paused.status.success());
    assert!(partitioned_query.is_err() || partitioned_query.is_ok_and(|result| result.is_err()));
    assert!(resumed.status.success());
    assert!(
        recovered_after_partition
            .expect("pool reconnects after partition")
            .is_none()
    );
    storage.pool().close().await;
}

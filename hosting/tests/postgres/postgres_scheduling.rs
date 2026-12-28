#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext},
    node::NodeDefinition,
};
use flektor_contracts::ports::{ScheduleRequest, SchedulerAdapter, TimerPort};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use sqlx::Row;
use testcontainers_modules::postgres::Postgres;

use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresOptions, PostgresScheduler, PostgresStorage, PostgresTimer, PostgresTls,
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
async fn timer_survives_a_restart_after_commit() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL timer restart: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL timer restart: Docker is unavailable");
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
        .with_modules(PostgresBase::Minimal.modules())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("connect first host");
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    let execution = ExecutionRef::new("postgres-timer-restart", "run-0").expect("execution");
    sqlx::query(
        "INSERT INTO flektor_executions
            (execution_id, run_id, organization_id, project_id, environment, workflow_id,
             status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, 'test-org', 'postgres', 'integration', 'timer-restart',
                 'running', 0, '{}'::jsonb, '{}'::jsonb, clock_timestamp())",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .execute(storage.pool())
    .await
    .expect("create execution fixture");
    let timer = PostgresTimer::new(storage.clone());
    let mut context = NodeContext::new();
    context.execution.execution = execution.clone();
    context.execution.invocation_id = "timer-invocation".into();
    context.cancellation.cancel();
    let timer_requested_at = Utc::now();
    let timer_duration = Duration::from_secs(30 * 24 * 60 * 60);
    let scheduler = PostgresScheduler::new(storage.clone());
    let schedule_id = scheduler
        .schedule(
            &context,
            None,
            ScheduleRequest {
                execution: execution.clone(),
                invocation_id: "schedule-invocation".into(),
                node_id: "scheduled-node".into(),
                node: NodeDefinition::default(),
                wake_at: Utc::now() - ChronoDuration::seconds(1),
                payload: Default::default(),
            },
        )
        .await
        .expect("persist due schedule before restart");
    let schedule_lease = scheduler
        .claim_due(
            &context,
            "scheduler-before-restart",
            Duration::from_secs(30),
            1,
        )
        .await
        .expect("claim schedule before restart")
        .into_iter()
        .next()
        .expect("due schedule is claimed");
    sqlx::query(
        "UPDATE flektor_durable_schedules
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE schedule_id = $1",
    )
    .bind(&schedule_id)
    .execute(storage.pool())
    .await
    .expect("expire schedule lease before restart");

    // Act
    let interrupted_wait = timer.wait(&context, Some("node-a"), timer_duration).await;
    let committed = sqlx::query(
        "SELECT timer_id, due_at, status FROM flektor_durable_timers
         WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind("timer-invocation")
    .fetch_one(storage.pool())
    .await
    .expect("read committed timer");
    let timer_id: String = committed.try_get("timer_id").expect("timer id");
    let due_at: chrono::DateTime<chrono::Utc> = committed.try_get("due_at").expect("deadline");
    let status: String = committed.try_get("status").expect("timer status");
    storage.pool().close().await;

    let reopened = PostgresStorage::connect(options, &resolver)
        .await
        .expect("reconnect after host restart");
    let recovered_timer = PostgresTimer::new(reopened.clone());
    let mut recovered_context = NodeContext::new();
    recovered_context.execution.execution = execution;
    recovered_context.execution.invocation_id = "timer-invocation".into();
    let recovered_wait = recovered_timer
        .wait(&context, Some("node-a"), timer_duration)
        .await;
    let recovered_schedules = PostgresScheduler::new(reopened.clone())
        .claim_due(
            &recovered_context,
            "scheduler-after-restart",
            Duration::from_secs(30),
            1,
        )
        .await
        .expect("restarted scheduler reclaims its expired lease");
    let recovered = sqlx::query(
        "SELECT timer_id, due_at, status FROM flektor_durable_timers WHERE timer_id = $1",
    )
    .bind(&timer_id)
    .fetch_one(reopened.pool())
    .await
    .expect("read timer after restart");

    // Assert
    assert!(interrupted_wait.is_err());
    assert!(recovered_wait.is_err());
    assert_eq!(status, "pending");
    assert!(due_at - timer_requested_at > ChronoDuration::days(29));
    assert!(due_at - timer_requested_at < ChronoDuration::days(31));
    assert_eq!(
        recovered.try_get::<String, _>("timer_id").unwrap(),
        timer_id
    );
    assert_eq!(
        recovered
            .try_get::<chrono::DateTime<chrono::Utc>, _>("due_at")
            .unwrap(),
        due_at
    );
    assert_eq!(recovered.try_get::<String, _>("status").unwrap(), "pending");
    assert_eq!(recovered_schedules.len(), 1);
    assert_eq!(recovered_schedules[0].schedule_id, schedule_id);
    assert!(recovered_schedules[0].fencing_token > schedule_lease.fencing_token);
}

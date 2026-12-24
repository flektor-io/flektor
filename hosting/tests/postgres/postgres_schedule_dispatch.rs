#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::node::{NodeDefinition, Operation, ResolvedInput, RunOutcome};
use flektor_contracts::domain::state::NORMALIZED_SCHEMA_VERSION;
use flektor_contracts::ports::{
    EffectClass, EffectDeclaration, Error as OperatorError, NodeFactory, NodeOperator, NodeRuntime,
    OperatorDescriptor, OperatorRegistration, Registry, ScheduleRequest, SchedulerAdapter,
};
use flektor_core::application::operators::BuiltinOperators;
use flektor_core::application::operators::schema::task_rules;
use flektor_host::host::{BuiltinsConfig, HostBuilder};
use flektor_host::storage_postgres_implementation::{PostgresScheduler, PostgresStorage};
use serde_json::{Value, json};
use sqlx::types::Json;
use tokio::task::yield_now;
use tokio::time::timeout as TimeTimeout;

use crate::postgres_terminal_wakeups::{SharedHost, connect, start_database};

const WAIT: Duration = Duration::from_secs(20);
const FLAKY_KIND: &str = "ACME.TEST:FLAKY";

/// Fails its first attempt and succeeds afterwards.
struct FlakyOperator {
    spec: NodeDefinition,
    attempts: Arc<AtomicUsize>,
}

#[async_trait]
impl NodeOperator for FlakyOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, OperatorError> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(OperatorError::Failed("first attempt".into()));
        }
        Ok(RunOutcome::complete(input.values))
    }
}

impl FlakyOperator {
    fn registry(attempts: &Arc<AtomicUsize>) -> Arc<dyn Registry> {
        let registry = Arc::new(BuiltinOperators::with_builtins().expect("built-in registry"));
        let attempts = Arc::clone(attempts);
        let factory: NodeFactory = Arc::new(move || {
            Box::new(Self {
                spec: NodeDefinition {
                    id: "only".into(),
                    operation: Operation::Custom(FLAKY_KIND.into()),
                    ..NodeDefinition::default()
                },
                attempts: Arc::clone(&attempts),
            })
        });
        let schema = || {
            json!({"type": "object"})
                .as_object()
                .cloned()
                .unwrap_or_default()
        };
        registry
            .as_operator_registry()
            .register_task(OperatorRegistration {
                descriptor: OperatorDescriptor {
                    kind: FLAKY_KIND.into(),
                    schema_version: 1,
                    label: "Flaky test operator".into(),
                    description: "Fails its first attempt".into(),
                    category: "test".into(),
                    config_schema: schema(),
                    output_schema: schema(),
                    graph_rules: task_rules(false),
                    effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                    ..OperatorDescriptor::default()
                },
                factory,
            })
            .expect("flaky operator registration");
        registry
    }
}

/// Stores one running execution without a Host, so that wakes can refer to it.
async fn insert_execution(storage: &PostgresStorage, execution: &ExecutionRef, generation: i64) {
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, 'org', 'project', 'staging', 'wakes', 'running', 1, $3, '{}', now())",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(Json(json!({
        "generation": generation,
        "metadata": {"namespace": "orders", "environment": "staging"}
    })))
    .execute(storage.pool())
    .await
    .expect("insert execution");
}

async fn store_wake(
    scheduler: &PostgresScheduler,
    execution: &ExecutionRef,
    node: &str,
    delay: chrono::Duration,
) -> String {
    scheduler
        .schedule(
            &NodeContext::new(),
            None,
            ScheduleRequest {
                execution: execution.clone(),
                invocation_id: format!("invocation-{node}"),
                node_id: node.into(),
                node: NodeDefinition {
                    id: node.into(),
                    operation: Operation::Delay,
                    ..NodeDefinition::default()
                },
                wake_at: Utc::now() + delay,
                payload: Default::default(),
            },
        )
        .await
        .expect("store wake")
}

#[tokio::test]
async fn a_durable_host_resumes_delays_and_retries() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let host = SharedHost::compose(
        &dsn,
        HostBuilder::new()
            .registry(FlakyOperator::registry(&attempts))
            .builtins(BuiltinsConfig {
                all: false,
                kinds: Vec::new(),
            }),
        true,
        vec![
            SharedHost::node_registration(
                "pause",
                &json!({"operation": "delay", "input": {"durationMs": 300}}),
            ),
            SharedHost::node_registration(
                "retry",
                &json!({
                    "operation": FLAKY_KIND,
                    "input": {},
                    "policies": {"retries": {"max_attempts": 3, "backoff_ms": 100}}
                }),
            ),
        ],
    )
    .await;

    // Act
    let started = Utc::now();
    let (paused, finished) = TimeTimeout(WAIT, host.run("pause", "delay-1".into()))
        .await
        .expect("the delay ends");
    let (retried, _) = TimeTimeout(WAIT, host.run("retry", "retry-1".into()))
        .await
        .expect("the retry runs");
    host.control.shutdown(WAIT).await.expect("stop Host");

    // Assert
    let elapsed = finished - started;
    assert_eq!(paused, "succeeded");
    assert!(elapsed >= chrono::Duration::milliseconds(300));
    assert!(
        elapsed < chrono::Duration::milliseconds(900),
        "a new delay must not wait for the periodic check: {elapsed}"
    );
    assert_eq!(retried, "succeeded");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn another_host_resumes_the_delay_of_a_stopped_host() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let delay = || {
        vec![SharedHost::node_registration(
            "pause",
            &json!({"operation": "delay", "input": {"durationMs": 1_500}}),
        )]
    };
    let storage = connect(&dsn).await;
    let first = SharedHost::compose(&dsn, HostBuilder::new().builtins_all(), true, delay()).await;
    let abandoned = TimeTimeout(
        Duration::from_millis(700),
        first.run("pause", "orphan".into()),
    )
    .await;
    first.control.shutdown(WAIT).await.expect("stop first Host");
    let pending: String =
        sqlx::query_scalar("SELECT status FROM flektor_executions WHERE execution_id = 'orphan'")
            .fetch_one(storage.pool())
            .await
            .expect("read pending status");

    // Act
    let second = SharedHost::compose(&dsn, HostBuilder::new().builtins_all(), true, delay()).await;
    let resumed = TimeTimeout(WAIT, async {
        loop {
            let status: String = sqlx::query_scalar(
                "SELECT status FROM flektor_executions WHERE execution_id = 'orphan'",
            )
            .fetch_one(storage.pool())
            .await
            .expect("read resumed status");
            if status == "succeeded" {
                return status;
            }
            yield_now().await;
        }
    })
    .await;
    second
        .control
        .shutdown(WAIT)
        .await
        .expect("stop second Host");

    // Assert
    assert!(abandoned.is_err(), "the first Host stops during the delay");
    assert_ne!(pending, "succeeded");
    assert_eq!(resumed.as_deref(), Ok("succeeded"));
}

#[tokio::test]
async fn concurrent_dispatchers_hand_off_each_wake_once_with_the_scope_of_its_execution() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let first = PostgresScheduler::new(storage.clone());
    let second = PostgresScheduler::new(connect(&dsn).await);
    let execution = ExecutionRef::new("many", "run-0").expect("execution");
    insert_execution(&storage, &execution, 4).await;
    for index in 0..60 {
        store_wake(
            &first,
            &execution,
            &format!("node-{index}"),
            chrono::Duration::seconds(-1),
        )
        .await;
    }
    let future = store_wake(&first, &execution, "future", chrono::Duration::hours(1)).await;
    let broken = store_wake(&first, &execution, "broken", chrono::Duration::seconds(-60)).await;
    sqlx::query("UPDATE flektor_durable_schedules SET request_json = '{}' WHERE schedule_id = $1")
        .bind(&broken)
        .execute(storage.pool())
        .await
        .expect("corrupt one wake");

    // Act
    let drain = |scheduler: PostgresScheduler| async move {
        let mut read = 0;
        loop {
            match scheduler.dispatch_due(7).await.expect("dispatch wakes") {
                0 => return read,
                count => read += count,
            }
        }
    };
    let (by_first, by_second) = tokio::join!(drain(first.clone()), drain(second));
    let left = drain(first).await;
    let jobs: Vec<(Json<Value>, String, String)> =
        sqlx::query_as("SELECT job_json, project_id, environment FROM flektor_internal_job_outbox")
            .fetch_all(storage.pool())
            .await
            .expect("read jobs");
    let status = |id: String| {
        let pool = storage.pool().clone();
        async move {
            sqlx::query_scalar::<_, String>(
                "SELECT status FROM flektor_durable_schedules WHERE schedule_id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .expect("read wake status")
        }
    };

    // Assert
    assert_eq!(by_first + by_second + left, 61);
    assert_eq!(jobs.len(), 60);
    for (Json(job), project, environment) in &jobs {
        assert_eq!(job["schema_version"], json!(NORMALIZED_SCHEMA_VERSION));
        assert_eq!(job["generation"], json!(4));
        assert_eq!(job["namespace"], json!("orders"));
        assert_eq!(
            (project.as_str(), environment.as_str()),
            ("project", "staging")
        );
    }
    assert_eq!(status(future).await, "pending");
    assert_eq!(status(broken).await, "cancelled");
}

#[tokio::test]
async fn a_due_wake_waits_until_the_step_that_stored_it_has_been_suspended() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let scheduler = PostgresScheduler::new(storage.clone());
    let execution = ExecutionRef::new("short", "run-0").expect("execution");
    insert_execution(&storage, &execution, 1).await;
    let past = chrono::Duration::seconds(-1);
    for (node, claim_ends_in) in [("running", "1 minute"), ("abandoned", "-1 minute")] {
        store_wake(&scheduler, &execution, node, past).await;
        sqlx::query(
            "INSERT INTO flektor_node_claims
             (execution_id, run_id, invocation_id, node, generation, owner_id, fencing_token,
              expires_at)
             VALUES ('short', 'run-0', 'invocation-' || $1, $1, 1, 'worker', 1,
                     now() + $2::text::interval)",
        )
        .bind(node)
        .bind(claim_ends_in)
        .execute(storage.pool())
        .await
        .expect("claim step");
    }
    let resumed = || async {
        sqlx::query_scalar::<_, String>(
            "SELECT node_id FROM flektor_durable_schedules
             WHERE status = 'fired' ORDER BY node_id",
        )
        .fetch_all(storage.pool())
        .await
        .expect("read resumed steps")
    };

    // Act
    let while_running = scheduler.dispatch_due(10).await.expect("dispatch wakes");
    let resumed_while_running = resumed().await;
    sqlx::query("DELETE FROM flektor_node_claims WHERE node = 'running'")
        .execute(storage.pool())
        .await
        .expect("release claim");
    let once_suspended = scheduler.dispatch_due(10).await.expect("dispatch wakes");

    // Assert
    assert_eq!(while_running, 1);
    assert_eq!(resumed_while_running, ["abandoned"]);
    assert_eq!(once_suspended, 1);
    assert_eq!(resumed().await, ["abandoned", "running"]);
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, time::Duration};

use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    state::{
        HumanScalarType, HumanTaskCompletion, HumanTaskSpec, PrincipalRef, PrincipalSelector,
        ScalarField,
    },
};
use flektor_contracts::ports::HumanTaskPort;
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresHumanTaskStore, PostgresModule, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::json;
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
        eprintln!("SKIP PostgreSQL human-task tests: set FLEKTOR_TEST_SERVICES=1 to run services");
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL human-task tests: Docker is unavailable");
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
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::HumanTasks),
        )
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
    context.execution.scope.clone_from(scope);
    context.execution.execution = execution.clone();
    context
}

async fn insert_execution(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
) {
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, 'human-task-test', 'running', 0,
                 '{}'::jsonb, '{}'::jsonb, now())",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .execute(storage.pool())
    .await
    .expect("insert execution fixture");
}

fn task_spec(task_id: &str) -> HumanTaskSpec {
    HumanTaskSpec {
        task_id: task_id.into(),
        title: format!("Review {task_id}"),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        assignee: Some(PrincipalSelector::Role {
            role: "approver".into(),
        }),
        deadline: Some(Duration::from_secs(60)),
        ..HumanTaskSpec::default()
    }
}

#[tokio::test]
async fn human_task_decision_is_idempotent_and_scoped() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let tasks = PostgresHumanTaskStore::new(storage.clone()).expect("selected schema module");
    let scope_a = ProductScope::new("org-a", "project", "production").expect("scope A");
    let scope_b = ProductScope::new("org-b", "project", "production").expect("scope B");
    let execution_a = ExecutionRef::new("human-task-a", "run-0").expect("execution A");
    let execution_b = ExecutionRef::new("human-task-b", "run-0").expect("execution B");
    let context_a = context(&scope_a, &execution_a);
    let context_b = context(&scope_b, &execution_b);
    insert_execution(&storage, &scope_a, &execution_a).await;
    insert_execution(&storage, &scope_b, &execution_b).await;
    let spec = task_spec("approval");

    // Act
    let created = tasks
        .create_task(&context_a, execution_a.clone(), "review", &spec)
        .await
        .expect("create task");
    let duplicate_create = tasks
        .create_task(&context_a, execution_a.clone(), "review", &spec)
        .await
        .expect("repeat task creation");
    let hidden_from_other_scope = tasks
        .peek_task(&context_b, &execution_a, "approval")
        .await
        .expect("peek from another scope");
    let completion = HumanTaskCompletion {
        input: json!({"approved": true}),
        principal: Some(PrincipalRef::from_subject("user-42").with_label("Reviewer")),
        ..HumanTaskCompletion::default()
    };
    let first_decision = tasks
        .complete_task(&context_a, &execution_a, "approval", completion.clone())
        .await
        .expect("complete task");
    let repeated_decision = tasks
        .complete_task(&context_a, &execution_a, "approval", completion)
        .await
        .expect("repeat task completion");
    let saved = tasks
        .peek_task(&context_a, &execution_a, "approval")
        .await
        .expect("read saved task")
        .expect("saved task exists");
    let other_scope_tasks = tasks
        .list_tasks(&context_b, &execution_a)
        .await
        .expect("list from another scope");
    let same_id_in_other_scope = tasks
        .create_task(&context_b, execution_b.clone(), "review", &spec)
        .await
        .expect("create same task id in another scope");
    let cross_scope_completion = tasks
        .complete_task(
            &context_b,
            &execution_a,
            "approval",
            HumanTaskCompletion {
                input: json!({"approved": false}),
                ..HumanTaskCompletion::default()
            },
        )
        .await;

    // Assert
    assert_eq!(duplicate_create, created);
    assert!(created.deadline_at.is_some());
    assert_eq!(created.spec.assignee, spec.assignee);
    assert!(hidden_from_other_scope.is_none());
    assert!(!first_decision.duplicate);
    assert!(repeated_decision.duplicate);
    assert_eq!(first_decision.digest, repeated_decision.digest);
    assert_eq!(saved.state, "succeeded");
    assert_eq!(saved.assignee, spec.assignee);
    assert_eq!(saved.deadline_at, created.deadline_at);
    assert!(
        saved
            .completed_by
            .expect("decision principal")
            .matches_subject("user-42")
    );
    assert!(other_scope_tasks.is_empty());
    assert_eq!(same_id_in_other_scope.execution, execution_b);
    assert!(matches!(
        cross_scope_completion,
        Err(CoreError::HumanTaskNotFound)
    ));
}

#[tokio::test]
async fn expiry_marks_only_overdue_awaiting_tasks() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let tasks = PostgresHumanTaskStore::new(storage.clone()).expect("selected schema module");
    let scope = ProductScope::new("org-a", "project", "production").expect("scope");
    let execution = ExecutionRef::new("human-task-expiry", "run-0").expect("execution");
    let context = context(&scope, &execution);
    insert_execution(&storage, &scope, &execution).await;
    let created = tasks
        .create_task(
            &context,
            execution.clone(),
            "review",
            &task_spec("approval"),
        )
        .await
        .expect("create task");
    let deadline = created.deadline_at.expect("task has a deadline");

    // Act
    let before = tasks
        .expire_overdue(deadline - chrono::Duration::seconds(1))
        .await
        .expect("sweep before the deadline");
    let at = tasks
        .expire_overdue(deadline)
        .await
        .expect("sweep at the deadline");
    let again = tasks
        .expire_overdue(deadline)
        .await
        .expect("repeat the sweep");
    let saved = tasks
        .peek_task(&context, &execution, "approval")
        .await
        .expect("read task")
        .expect("task exists");

    // Assert
    assert_eq!((before, at, again), (0, 1, 0));
    assert_eq!(saved.state, "expired");
}

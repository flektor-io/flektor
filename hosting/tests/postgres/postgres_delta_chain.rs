#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, sync::Arc};

use chrono::Utc;
use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    state::{ExecutionView, FeatureDecisionSnapshot},
    utils::Version,
    workflow::{Workflow, WorkflowDocument, WorkflowStatus},
};
use flektor_contracts::ports::{
    ChainedTransition, Effects, ExecutionJournalStore, StartRequest, TransitionDelta,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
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
        eprintln!("SKIP PostgreSQL delta chain: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL delta chain: Docker is unavailable");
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
        .with_modules(PostgresBase::Minimal.modules())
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

fn execution_view(execution: &ExecutionRef, scope: ProductScope) -> ExecutionView {
    let snapshot = FeatureDecisionSnapshot::empty();
    let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": execution,
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": snapshot,
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "metadata": {
            "namespace": "test",
            "environment": "integration",
            "workflowId": "delta-chain",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    view.definition = Arc::new(WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "delta-chain".into(),
            ..Workflow::default()
        },
        Vec::new(),
    ));
    view.metadata.execution = view.execution.clone();
    view.metadata.scope = scope;
    view.metadata.now = Some(Utc::now());
    view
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

fn chain(
    start: &ExecutionView,
    execution: &ExecutionRef,
) -> (Vec<ChainedTransition>, ExecutionView) {
    let mut first = start.clone();
    first.revision += 1;
    first.metadata.now = Some(Utc::now());
    let mut second = first.clone();
    second.revision += 1;
    second.status = WorkflowStatus::Succeeded;
    second.finished_at = Some(Utc::now());
    second.metadata.now = second.finished_at;
    let steps = [(start, &first, "chain-1"), (&first, &second, "chain-2")]
        .into_iter()
        .map(|(before, after, id)| ChainedTransition {
            delta: TransitionDelta::from_transition(
                before,
                after,
                id.to_owned(),
                execution.clone(),
                None,
                None,
                None,
            )
            .expect("delta"),
            effects: Effects::default(),
        })
        .collect();
    (steps, second)
}

async fn event_count(storage: &PostgresStorage) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM flektor_execution_events")
        .fetch_one(storage.pool())
        .await
        .expect("count events")
}

#[tokio::test]
async fn a_chain_commits_every_transition_with_its_own_revision_and_event() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Arrange
    let scope = ProductScope::new("org-chain", "project-chain", "integration").expect("scope");
    let execution = ExecutionRef::new("chain-execution", "run-0").expect("execution");
    let context = context(&scope, &execution);
    let start = storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, scope), Vec::new()),
        )
        .await
        .expect("start")
        .view;
    let events_before = event_count(&storage).await;
    let (steps, last) = chain(&start, &execution);

    // Act
    let commits = storage
        .commit_delta_chain(&context, steps)
        .await
        .expect("commit chain");

    // Assert
    assert!(storage.supports_delta_chain());
    assert_eq!(
        commits
            .iter()
            .map(|commit| commit.view.revision)
            .collect::<Vec<_>>(),
        vec![start.revision + 1, start.revision + 2]
    );
    assert!(commits.iter().all(|commit| commit.committed));
    assert_eq!(commits[1].view.status, last.status);
    assert_eq!(event_count(&storage).await, events_before + 2);
}

#[tokio::test]
async fn a_chain_whose_second_transition_fails_leaves_the_execution_unchanged() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Arrange
    let scope = ProductScope::new("org-chain", "project-chain", "integration").expect("scope");
    let execution = ExecutionRef::new("chain-rollback", "run-0").expect("execution");
    let context = context(&scope, &execution);
    let start = storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, scope), Vec::new()),
        )
        .await
        .expect("start")
        .view;
    let events_before = event_count(&storage).await;
    let (mut steps, _) = chain(&start, &execution);
    steps[1].delta.engine_instance_id = Some("unknown-engine".into());

    // Act
    let result = storage.commit_delta_chain(&context, steps).await;
    let stored = storage
        .load(&context, &execution)
        .await
        .expect("load")
        .expect("execution");

    // Assert
    assert!(matches!(result, Err(CoreError::InvalidFencing)));
    assert_eq!(stored.revision, start.revision);
    assert_eq!(event_count(&storage).await, events_before);
}

#[tokio::test]
async fn a_chain_that_skips_a_revision_is_rejected_before_it_touches_the_store() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Arrange
    let scope = ProductScope::new("org-chain", "project-chain", "integration").expect("scope");
    let execution = ExecutionRef::new("chain-gap", "run-0").expect("execution");
    let context = context(&scope, &execution);
    let start = storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, scope), Vec::new()),
        )
        .await
        .expect("start")
        .view;
    let (mut steps, _) = chain(&start, &execution);
    steps[1].delta.expected_revision += 5;

    // Act
    let result = storage.commit_delta_chain(&context, steps).await;

    // Assert
    assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
}

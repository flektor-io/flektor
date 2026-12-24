#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, sync::Arc, time::Duration};

use chrono::Utc;
use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    state::{ExecutionView, FeatureDecisionSnapshot},
    utils::Version,
    workflow::{Workflow, WorkflowDocument, WorkflowStatus},
};
use flektor_contracts::ports::{
    Effects, PurgeScope, ReleaseFlowControl, RetainedObligation, StartRequest, TransitionDelta,
};
use flektor_contracts::ports::{
    ExecutionFlowControlStore, ExecutionJournalStore, ExecutionRetentionStore,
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
        eprintln!(
            "SKIP PostgreSQL flow-control release recovery: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL flow-control release recovery: Docker is unavailable");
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
            "workflowId": "flow-control-releases",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    view.definition = Arc::new(WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "flow-control-releases".into(),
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

#[tokio::test]
async fn terminal_commit_persists_and_recovers_flow_control_release_obligation() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("org-release", "project-release", "integration").expect("scope");
    let execution = ExecutionRef::new("flow-release-execution", "run-0").expect("execution");
    let context = context(&scope, &execution);
    let start = storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, scope), Vec::new()),
        )
        .await
        .expect("start execution");
    let before = start.view;
    let mut after = before.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Succeeded;
    after.finished_at = Some(Utc::now());
    after.metadata.now = after.finished_at;
    let release = ReleaseFlowControl {
        execution: execution.clone(),
        transition_id: "terminal-transition".into(),
    };
    let delta = TransitionDelta::from_transition(
        &before,
        &after,
        release.transition_id.clone(),
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("terminal delta");

    // Act
    storage
        .commit_delta(
            &context,
            delta,
            Effects {
                flow_control_releases: vec![release.clone()],
                ..Effects::default()
            },
        )
        .await
        .expect("atomically persist terminal transition and release obligation");
    let purge = storage
        .purge_execution(&context, &execution, PurgeScope::Everything)
        .await
        .expect("retain execution context while release is pending");
    let stats = storage
        .flow_control_release_stats(&context, Utc::now())
        .await
        .expect("read release backlog");
    let claimed = storage
        .claim_flow_control_releases(&context, Utc::now(), 10, Duration::from_secs(30))
        .await
        .expect("claim release");
    let competing_claim = storage
        .claim_flow_control_releases(&context, Utc::now(), 10, Duration::from_secs(30))
        .await
        .expect("prevent simultaneous duplicate claim");
    storage
        .fail_flow_control_release(&context, &claimed[0], Utc::now(), "temporary")
        .await
        .expect("make failed release retryable");
    let retry = storage
        .claim_flow_control_releases(&context, Utc::now(), 10, Duration::from_secs(30))
        .await
        .expect("reclaim failed release");
    storage
        .ack_flow_control_release(&context, &retry[0])
        .await
        .expect("acknowledge Redis release");
    storage
        .ack_flow_control_release(&context, &retry[0])
        .await
        .expect("accept duplicate acknowledgement");
    let completed = storage
        .flow_control_release_stats(&context, Utc::now())
        .await
        .expect("read completed release backlog");

    // Assert
    assert!(storage.supports_flow_control_release_recovery());
    assert!(purge.retains(RetainedObligation::UnacknowledgedFlowControlReleases));
    assert!(!purge.metadata_removed);
    assert_eq!(stats.pending, 1);
    assert_eq!(claimed, vec![release]);
    assert!(competing_claim.is_empty());
    assert_eq!(retry.len(), 1);
    assert_eq!(completed.pending, 0);
}

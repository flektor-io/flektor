#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::fmt::Debug;
use std::process::Command;
use std::time::Duration;

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::deployment::{DeploymentId, RolloutDecision};
use flektor_contracts::domain::state::{
    FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, NORMALIZED_SCHEMA_VERSION,
};
use flektor_contracts::ports::{
    ExecutionClaimsAndGatesStore, ExecutionDeliveryView, ExecutionJournalStore, NodeClaimRequest,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use sqlx::types::Json;
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::task::yield_now;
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
        eprintln!(
            "SKIP PostgreSQL delivery view tests: set FLEKTOR_TEST_SERVICES=1 to run services"
        );
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL delivery view tests: Docker is unavailable");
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

/// One stored execution whose view differs from a valid running execution in the named way.
struct StoredCase {
    name: &'static str,
    view: Value,
}

impl StoredCase {
    fn new(name: &'static str, change: impl FnOnce(&mut Value)) -> Self {
        let snapshot = FeatureDecisionSnapshot::empty();
        let mut view = json!({
            "schema_version": NORMALIZED_SCHEMA_VERSION,
            "execution": {"executionId": name, "runId": "run-0"},
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "state": {},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "definition_hash": "",
            "metadata": {
                "namespace": "delivery",
                "environment": "integration",
                "workflowId": "delivery-view",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot
            }
        });
        change(&mut view);
        Self { name, view }
    }

    fn incident(execution_id: &str, id: u64, node: &str) -> Value {
        json!({
            "incidentId": id,
            "executionId": execution_id,
            "type": "Failed",
            "nodeId": node,
            "activity": "core.mapping",
            "invocationId": "invocation",
            "state": "open",
            "message": "failed",
            "firstTransitionId": 1,
            "lastTransitionId": 1
        })
    }

    async fn insert(&self, storage: &PostgresStorage) {
        sqlx::query(
            "INSERT INTO flektor_executions
             (execution_id, run_id, organization_id, project_id, environment, workflow_id,
              status, revision, view_json, definition_json, updated_at)
             VALUES ($1, 'run-0', 'delivery', 'view', 'integration', 'delivery-view',
                     'running', 1, $2, $3, now())",
        )
        .bind(self.name)
        .bind(Json(&self.view))
        .bind(Json(json!({
            "api_version": "1.0.0",
            "workflow": {"id": "delivery-view", "event_schema": {"type": "object"}},
            "nodes": []
        })))
        .execute(storage.pool())
        .await
        .expect("insert stored execution");
    }
}

/// The comparable outcome of a delivery read: its facts, or the error that a worker classifies.
fn outcome(read: Result<Option<ExecutionDeliveryView>, impl Debug>) -> Value {
    match read {
        Ok(None) => Value::Null,
        Ok(Some(view)) => json!({
            "status": view.status,
            "definition": *view.definition,
            "deployment": view.deployment,
        }),
        Err(error) => json!({"error": format!("{error:?}")}),
    }
}

#[tokio::test]
async fn delivery_facts_match_the_complete_view_for_valid_and_malformed_rows() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let cases = [
        StoredCase::new("running", |_| {}),
        StoredCase::new("terminal", |view| view["status"] = json!("succeeded")),
        StoredCase::new("deployment", |view| {
            let scope = ProductScope::new("delivery", "view", "integration").expect("scope");
            view["pins"] = json!({"deployment": RolloutDecision {
                deployment: DeploymentId::new(scope, "blue").expect("deployment"),
                build_id: "build-1".into(),
                policy_revision: 3,
                bucket: 7,
            }});
        }),
        StoredCase::new("incidents", |view| {
            view["incidents"] = json!([
                StoredCase::incident("incidents", 1, "a"),
                StoredCase::incident("incidents", 2, "b"),
            ]);
        }),
        StoredCase::new("duplicate-incident", |view| {
            view["incidents"] = json!([
                StoredCase::incident("duplicate-incident", 1, "a"),
                StoredCase::incident("duplicate-incident", 1, "b"),
            ]);
        }),
        StoredCase::new("foreign-incident", |view| {
            view["incidents"] = json!([StoredCase::incident("another-execution", 1, "a")]);
        }),
        StoredCase::new("malformed-incident", |view| {
            view["incidents"] = json!([{"incidentId": 1}]);
        }),
        StoredCase::new("unknown-status", |view| view["status"] = json!("bogus")),
        StoredCase::new("missing-status", |view| {
            view.as_object_mut().expect("view").remove("status");
        }),
        StoredCase::new("legacy-without-hash", |view| {
            view.as_object_mut()
                .expect("view")
                .remove("definition_hash");
        }),
    ];
    for case in &cases {
        case.insert(&storage).await;
    }
    let context = NodeContext::new();

    // Act
    let mut results = Vec::new();
    for name in cases.iter().map(|case| case.name).chain(["missing-row"]) {
        let execution = ExecutionRef::new(name, "run-0").expect("execution reference");
        let complete = storage.load(&context, &execution).await.and_then(|view| {
            view.as_ref()
                .map(ExecutionDeliveryView::from_view)
                .transpose()
        });
        let facts = storage.load_delivery_view(&context, &execution).await;
        results.push((name, outcome(complete), outcome(facts)));
    }

    // Assert
    for (name, complete, facts) in &results {
        assert_eq!(facts, complete, "{name}");
    }
    let failed: Vec<_> = results
        .iter()
        .filter(|(_, complete, _)| complete.get("error").is_some())
        .map(|(name, ..)| *name)
        .collect();
    assert_eq!(
        failed,
        [
            "duplicate-incident",
            "foreign-incident",
            "malformed-incident",
            "unknown-status",
            "missing-status",
        ]
    );
}

fn claim_request(execution: &ExecutionRef, node: &str, invocation_id: &str) -> NodeClaimRequest {
    NodeClaimRequest {
        execution: execution.clone(),
        node: node.into(),
        invocation_id: invocation_id.into(),
        generation: 0,
        owner_id: "owner".into(),
        engine_instance_id: None,
        engine_epoch: None,
        fencing_token: None,
        now: Utc::now(),
        lease_duration: Duration::from_secs(30),
    }
}

fn node_state(name: &str, status: &str) -> Value {
    json!({
        "name": name, "status": status, "output": {}, "error": "", "attempts": 0,
        "started_at": "2026-01-01T00:00:00Z", "finished_at": "2026-01-01T00:00:00Z"
    })
}

#[tokio::test]
async fn a_claim_accepts_only_runnable_nodes_and_pending_invocations() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    StoredCase::new("claims", |view| {
        view["nodes"] = json!({
            "waiting": node_state("waiting", "pending"),
            "active": node_state("active", "running"),
            "done": node_state("done", "succeeded"),
            "waking": node_state("waking", "waiting"),
        });
        view["pending_invocations"] = json!({"waking": "wake-1"});
    })
    .insert(&storage)
    .await;
    let context = NodeContext::new();
    let execution = ExecutionRef::new("claims", "run-0").expect("execution reference");
    let absent = ExecutionRef::new("absent", "run-0").expect("execution reference");
    let requests = [
        claim_request(&execution, "waiting", "invocation-1"),
        claim_request(&execution, "active", "invocation-2"),
        claim_request(&execution, "waking", "wake-1"),
        claim_request(&execution, "done", "invocation-3"),
        claim_request(&execution, "waking", "invocation-4"),
        claim_request(&execution, "unknown", "invocation-5"),
        claim_request(&absent, "waiting", "invocation-6"),
    ];

    // Act
    let mut claimed = Vec::new();
    for request in requests {
        claimed.push(
            storage
                .claim(&context, request)
                .await
                .expect("claim")
                .is_some(),
        );
    }
    let current = storage
        .view_revision_matches(&context, &execution, 1)
        .await
        .expect("current revision");
    let stale = storage
        .view_revision_matches(&context, &execution, 2)
        .await
        .expect("stale revision");
    let missing = storage
        .view_revision_matches(&context, &absent, 1)
        .await
        .expect("missing execution");

    // Assert
    assert_eq!(claimed, [true, true, true, false, false, false, false]);
    assert!(current);
    assert!(!stale);
    assert!(!missing);
}

#[tokio::test]
async fn a_claim_that_waited_for_a_commit_sees_the_committed_node_status() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    StoredCase::new("contended", |view| {
        view["nodes"] = json!({"node": node_state("node", "running")});
    })
    .insert(&storage)
    .await;
    let execution = ExecutionRef::new("contended", "run-0").expect("execution reference");
    let mut completion = storage.pool().begin().await.expect("begin completion");
    sqlx::query(
        "UPDATE flektor_executions
         SET revision = 2, view_json = jsonb_set(view_json, '{nodes,node,status}', '\"succeeded\"')
         WHERE execution_id = 'contended'",
    )
    .execute(&mut *completion)
    .await
    .expect("complete the node");

    // Act
    let claim = tokio::spawn({
        let storage = storage.clone();
        async move {
            storage
                .claim(
                    &NodeContext::new(),
                    claim_request(&execution, "node", "invocation-1"),
                )
                .await
        }
    });
    let waiting = TimeTimeout(Duration::from_secs(10), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock')",
        )
        .fetch_one(storage.pool())
        .await
        .expect("read lock waits")
        {
            yield_now().await;
        }
    })
    .await;
    completion.commit().await.expect("commit completion");
    let claim = claim.await.expect("claim task").expect("claim");

    // Assert
    assert!(waiting.is_ok(), "the claim must wait for the completion");
    assert!(
        claim.is_none(),
        "a completed node must not be claimed again"
    );
}

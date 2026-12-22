#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    node::CircuitBreakerPolicy,
    state::{ExecutionView, FeatureDecisionSnapshot},
    utils::Version,
    workflow::{Workflow, WorkflowDocument, WorkflowStatus},
};
use flektor_contracts::ports::{
    CircuitBreakerStore, Effects, ExecutionFlowControlStore, ExecutionJournalStore,
    FlowControlAdmission, FlowControlAdmissionRequest, FlowControlDirective, FlowControlStorePort,
    ReleaseFlowControl, StartRequest, TransitionDelta,
};
use flektor_control_redis::{
    RedisCircuitBreakerStore, RedisControlPlane, RedisFlowControlStore, RedisOptions,
};
use flektor_host::storage_postgres_implementation::{
    PostgresMigrator, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use serde_json::json;
use testcontainers_modules::{
    postgres::Postgres,
    redis::Redis,
    testcontainers::{ContainerAsync, core::ImageExt, runners::AsyncRunner},
};

struct TestSecretResolver {
    postgres_dsn: String,
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "postgres/test-dsn" {
            Ok(self.postgres_dsn.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "secret.not_found",
                "test secret handle is not configured",
            ))
        }
    }
}

fn context(scope: &ProductScope, execution: &ExecutionRef, now: DateTime<Utc>) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution = ExecutionContext {
        scope: scope.clone(),
        execution: execution.clone(),
        workflow_id: "flow-control-releases".into(),
        environment: "integration".into(),
        now: Some(now),
        ..ExecutionContext::default()
    };
    context
}

fn execution_view(execution: ExecutionRef, scope: ProductScope) -> ExecutionView {
    let feature_decision_snapshot = FeatureDecisionSnapshot::empty();
    let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": execution,
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": feature_decision_snapshot,
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "metadata": {
            "namespace": "test",
            "environment": "integration",
            "workflowId": "flow-control-releases",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": feature_decision_snapshot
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
    view
}

async fn start_services() -> Option<(
    ContainerAsync<Postgres>,
    PostgresStorage,
    ContainerAsync<Redis>,
    Arc<RedisControlPlane>,
)> {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP combined recovery: set FLEKTOR_TEST_SERVICES=1");
        return None;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP combined recovery: Docker is unavailable");
        return None;
    }

    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL test service");
    let postgres_host = postgres.get_host().await.expect("PostgreSQL host");
    let postgres_port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL mapped port");
    let resolver = TestSecretResolver {
        postgres_dsn: format!(
            "postgres://postgres:postgres@{postgres_host}:{postgres_port}/postgres?sslmode=disable"
        ),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("PostgreSQL test TLS options");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL test service");
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL migrations");

    let redis = Redis::default()
        .with_tag("7.4")
        .start()
        .await
        .expect("start Redis 7.4 test service");
    let redis_host = redis.get_host().await.expect("Redis host");
    let redis_port = redis
        .get_host_port_ipv4(6379)
        .await
        .expect("Redis mapped port");
    let endpoint = format!("redis://{redis_host}:{redis_port}/0");
    let run_scope = format!(
        "redis_recovery-{}",
        Utc::now().timestamp_nanos_opt().expect("timestamp")
    );
    let redis_options = RedisOptions::new(endpoint)
        .expect("Redis test endpoint")
        .with_scope("test", &run_scope)
        .with_timeouts(Duration::from_secs(1), Duration::from_millis(500))
        .expect("Redis test timeouts");
    let redis_plane = RedisControlPlane::connect(redis_options, &resolver)
        .await
        .expect("connect Redis test service");

    Some((postgres, storage, redis, redis_plane))
}

#[tokio::test]
async fn postgres_outbox_and_redis_release_recover_after_lost_ack() {
    // Arrange
    let Some((_postgres, storage, redis_container, redis_plane)) = start_services().await else {
        return;
    };
    let scope = ProductScope::new(
        "org-redis_recovery",
        "project-redis_recovery",
        "integration",
    )
    .expect("product scope");
    let now = Utc::now();
    let execution = ExecutionRef::new("flow-release-owner", "run-0").expect("execution");
    let execution_context = context(&scope, &execution, now);
    let flow = RedisFlowControlStore::new(Arc::clone(&redis_plane));
    let request = FlowControlAdmissionRequest {
        namespace: "test".into(),
        environment: "integration".into(),
        workflow_id: "flow-control-releases".into(),
        directive: FlowControlDirective::Concurrency {
            limit: 1,
            scope: "workflow".into(),
        },
        key: Some("shared".into()),
        execution: execution.clone(),
        now,
        payload: None,
        idempotency_key: None,
    };
    let admission = flow
        .admit(&execution_context, request.clone())
        .await
        .expect("admit execution before terminal commit");
    assert!(matches!(admission, FlowControlAdmission::Granted { .. }));

    let started = storage
        .start(
            &execution_context,
            StartRequest::new(execution_view(execution.clone(), scope.clone()), Vec::new()),
        )
        .await
        .expect("persist execution before terminal transition");
    let before = started.view;
    let mut after = before.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Succeeded;
    after.finished_at = Some(now);
    after.metadata.now = Some(now);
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
    .expect("terminal transition delta");

    // Act
    storage
        .commit_delta(
            &execution_context,
            delta,
            Effects {
                flow_control_releases: vec![release.clone()],
                ..Effects::default()
            },
        )
        .await
        .expect("commit transition and release obligation atomically");
    let claimed = storage
        .claim_flow_control_releases(&execution_context, now, 10, Duration::from_secs(30))
        .await
        .expect("claim committed release obligation");
    let after_pre_redis_crash = storage
        .claim_flow_control_releases(
            &execution_context,
            now + chrono::Duration::seconds(31),
            10,
            Duration::from_secs(30),
        )
        .await
        .expect("reclaim after crash before the Redis call");
    flow.release_execution_once(&execution_context, &after_pre_redis_crash[0])
        .await
        .expect("apply the recovered Redis release");

    let replacement =
        ExecutionRef::new("flow-release-replacement", "run-0").expect("replacement execution");
    let replacement_context = context(&scope, &replacement, now);
    let replacement_request = FlowControlAdmissionRequest {
        execution: replacement.clone(),
        ..request.clone()
    };
    let replacement_admission = flow
        .admit(&replacement_context, replacement_request)
        .await
        .expect("reuse released quota while PostgreSQL ACK is outstanding");

    let recovered = storage
        .claim_flow_control_releases(
            &execution_context,
            now + chrono::Duration::seconds(62),
            10,
            Duration::from_secs(30),
        )
        .await
        .expect("reclaim after relay lease expiry");
    flow.release_execution_once(&execution_context, &recovered[0])
        .await
        .expect("repeat idempotent Redis release after lost ACK");
    storage
        .ack_flow_control_release(&execution_context, &recovered[0])
        .await
        .expect("ack recovered release");

    let competitor =
        ExecutionRef::new("flow-release-competitor", "run-0").expect("competitor execution");
    let competitor_context = context(&scope, &competitor, now);
    let competitor_admission = flow
        .admit(
            &competitor_context,
            FlowControlAdmissionRequest {
                execution: competitor,
                ..request
            },
        )
        .await
        .expect("verify duplicate release did not remove replacement lease");
    let pending = storage
        .flow_control_release_stats(&execution_context, now + chrono::Duration::seconds(62))
        .await
        .expect("read recovered outbox state");

    let mut breaker_context = execution_context.clone();
    breaker_context.execution.invocation_id = "breaker-invocation".into();
    let breaker = RedisCircuitBreakerStore::new(Arc::clone(&redis_plane))
        .with_decision_store(Arc::new(storage.clone()));
    let breaker_policy = CircuitBreakerPolicy {
        group: "orders".into(),
        threshold: 1,
        open_for_ms: 30_000,
        key: None,
    };
    let fingerprint = format!("sha256:{}", "d".repeat(64));
    let initial_breaker_admission = breaker
        .allow_for_invocation(
            &breaker_context,
            "orders:replay",
            &breaker_policy,
            &fingerprint,
        )
        .await
        .expect("persist breaker decision before effect");
    breaker
        .record(&breaker_context, "orders:replay", false, &breaker_policy)
        .await
        .expect("change transient Redis breaker state");
    redis_container
        .stop_with_timeout(Some(1))
        .await
        .expect("stop Redis after persisting breaker decision");
    let breaker_replay = breaker
        .allow_for_invocation(
            &breaker_context,
            "orders:replay",
            &breaker_policy,
            &fingerprint,
        )
        .await
        .expect("replay persisted decision while Redis is unavailable");

    // Assert
    assert_eq!(claimed, vec![release.clone()]);
    assert_eq!(after_pre_redis_crash, vec![release.clone()]);
    assert_eq!(recovered, vec![release]);
    assert!(matches!(
        replacement_admission,
        FlowControlAdmission::Granted { .. }
    ));
    assert!(matches!(
        competitor_admission,
        FlowControlAdmission::Rejected { .. }
    ));
    assert_eq!(pending.pending, 0);
    assert!(initial_breaker_admission);
    assert!(breaker_replay);
}

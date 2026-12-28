#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use serde_json::Value;
use sqlx::types::Json as TypesJson;
use std::collections::BTreeMap;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::time::Instant as TimeInstant;
use std::{sync::Arc, time::Duration as StdDuration};
use tokio::task::{spawn, yield_now as TaskYieldNow};
use tokio::time::timeout as TimeTimeout;

use chrono::{Duration, Utc};
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    state::{ExecutionView, FeatureDecisionSnapshot},
    utils::{JsonMap, Version},
    workflow::{Workflow, WorkflowDocument, WorkflowStatus},
};
use flektor_contracts::{
    ports::{Effects, PurgeScope, StartRequest, TransitionDelta},
    ports::{
        ExecutionJournalStore, ExecutionRetentionStore, ExecutionVisibilityQueryPort,
        ResourceLifecycle, VisibilityFilter, VisibilityOrder, VisibilityQuery,
    },
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use futures::future::join_all;
use serde_json::json;
use sqlx::Row;
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{
        ContainerAsync,
        core::{CmdWaitFor, ExecCommand},
    },
};

use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresOptions, PostgresStorage, PostgresTls,
    PostgresVisibilityIndexer, PostgresVisibilityQuery, TlsMode, VisibilityAttribute,
    VisibilityAttributeType, VisibilityCursorKeys, VisibilityOptions, VisibilityRebuildCursor,
    VisibilitySchema,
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

pub(crate) fn execution_view(execution: &ExecutionRef, scope: ProductScope) -> ExecutionView {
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
            "workflowId": "visibility-workflow",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    view.definition = Arc::new(WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "visibility-workflow".into(),
            sensitive_data: vec!["account.ssn".into()],
            ..Workflow::default()
        },
        Vec::new(),
    ));
    view.metadata.execution = view.execution.clone();
    view.metadata.scope = scope;
    view.metadata.now = Some(Utc::now());
    view
}

pub(crate) fn test_context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope.clone_from(scope);
    context.execution.execution = execution.clone();
    context
}

async fn postgres_is_available() -> bool {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL visibility: set FLEKTOR_TEST_SERVICES=1");
        return false;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL visibility: Docker is unavailable");
        return false;
    }
    true
}

async fn start_postgres_store() -> Option<(ContainerAsync<Postgres>, PostgresStorage)> {
    if !postgres_is_available().await {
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
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Visibility),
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
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("apply migrations");
    Some((container, storage))
}

async fn wait_for_indexed_rows(
    indexer: &PostgresVisibilityIndexer,
    scope: &ProductScope,
    expected: u64,
) {
    TimeTimeout(StdDuration::from_secs(10), async {
        loop {
            if indexer
                .progress(scope, Utc::now())
                .await
                .expect("read visibility progress")
                .indexed_rows
                >= expected
            {
                return;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("visibility indexer should catch up");
}

pub(crate) async fn commit_status(
    storage: &PostgresStorage,
    context: &NodeContext,
    before: &ExecutionView,
    execution: &ExecutionRef,
    status: WorkflowStatus,
    transition_id: &str,
) -> ExecutionView {
    let mut after = before.clone();
    after.revision += 1;
    after.status = status;
    let now = Utc::now();
    after.finished_at = status.is_terminal().then_some(now);
    after.metadata.now = Some(now);
    let delta = TransitionDelta::from_transition(
        before,
        &after,
        transition_id,
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("status transition");
    storage
        .commit_delta(context, delta, Effects::default())
        .await
        .expect("commit status transition");
    after
}

#[tokio::test]
async fn visibility_indexer_resumes_fenced_updates_and_rebuilds_from_the_journal() {
    if !postgres_is_available().await {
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
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Visibility),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("connect PostgreSQL");
    let migrations = storage.migrate_schema().await.expect("apply migrations");
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("visibility defaults");
    let scope = ProductScope::new("visibility-org", "postgres", "integration").expect("scope");
    let execution = ExecutionRef::new("visibility-run", "run-0").expect("execution");
    let context = test_context(&scope, &execution);

    // Act
    let disabled_view = execution_view(&execution, scope.clone());
    storage
        .start(&context, StartRequest::new(disabled_view, Vec::new()))
        .await
        .expect("start while disabled");
    let disabled_updates: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_visibility_index_updates
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("count disabled obligations");

    let enabled_scope =
        ProductScope::new("visibility-live-org", "postgres", "integration").expect("enabled scope");
    indexer
        .set_scope_enabled(&enabled_scope, true, Utc::now())
        .await
        .expect("enable visibility scope");
    let schema = VisibilitySchema {
        version: 1,
        attributes: vec![
            VisibilityAttribute {
                name: "region".into(),
                value_type: VisibilityAttributeType::Keyword,
            },
            VisibilityAttribute {
                name: "attempts".into(),
                value_type: VisibilityAttributeType::Int,
            },
            VisibilityAttribute {
                name: "active".into(),
                value_type: VisibilityAttributeType::Bool,
            },
            VisibilityAttribute {
                name: "startedAt".into(),
                value_type: VisibilityAttributeType::DateTime,
            },
            VisibilityAttribute {
                name: "password".into(),
                value_type: VisibilityAttributeType::Keyword,
            },
            VisibilityAttribute {
                name: "account.ssn".into(),
                value_type: VisibilityAttributeType::Keyword,
            },
        ],
    };
    indexer
        .register_schema(&enabled_scope, "visibility-workflow", &schema, Utc::now())
        .await
        .expect("register declared search attributes");
    let enabled_execution =
        ExecutionRef::new("visibility-live-run", "run-0").expect("enabled execution");
    let root_execution = ExecutionRef::new("visibility-root", "run-0").expect("root execution");
    let parent_execution =
        ExecutionRef::new("visibility-parent", "run-2").expect("parent execution");
    let enabled_context = test_context(&enabled_scope, &enabled_execution);
    let mut live_view = execution_view(&enabled_execution.clone(), enabled_scope.clone());
    live_view.metadata.root_execution = Some(root_execution.clone());
    live_view.metadata.parent_execution = Some(parent_execution.clone());
    live_view
        .metadata
        .visibility_attributes
        .insert("region".into(), json!("west"));
    live_view
        .metadata
        .visibility_attributes
        .insert("attempts".into(), json!(3));
    live_view
        .metadata
        .visibility_attributes
        .insert("active".into(), json!(true));
    live_view
        .metadata
        .visibility_attributes
        .insert("startedAt".into(), json!("2026-10-19T12:00:00Z"));
    live_view
        .metadata
        .visibility_attributes
        .insert("password".into(), json!("visibility-secret-sentinel"));
    live_view
        .metadata
        .visibility_attributes
        .insert("account.ssn".into(), json!("visibility-ssn-sentinel"));
    storage
        .start(&enabled_context, StartRequest::new(live_view, Vec::new()))
        .await
        .expect("commit execution and index obligation");
    let progress_before = indexer
        .progress(&enabled_scope, Utc::now())
        .await
        .expect("read lag before indexing");

    let claimed_at = Utc::now();
    let first_lease = indexer
        .claim_next(&enabled_scope, "indexer-a", claimed_at, None)
        .await
        .expect("claim durable obligation")
        .expect("pending obligation");
    let recovered_lease = indexer
        .claim_next(
            &enabled_scope,
            "indexer-b",
            claimed_at + Duration::seconds(31),
            None,
        )
        .await
        .expect("claim expired lease")
        .expect("expired obligation is recoverable");
    let stale_result = indexer
        .apply(first_lease, claimed_at + Duration::seconds(32))
        .await;
    indexer
        .apply(recovered_lease, claimed_at + Duration::seconds(32))
        .await
        .expect("apply current fence");
    let progress_after = indexer
        .progress(&enabled_scope, claimed_at + Duration::seconds(32))
        .await
        .expect("read indexed progress");
    let projected_attributes: TypesJson<Value> = sqlx::query_scalar(
        "SELECT attributes FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&enabled_scope.organization_id)
    .bind(&enabled_scope.project_id)
    .bind(&enabled_scope.environment)
    .bind(enabled_execution.execution_id.as_str())
    .bind(enabled_execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read projected search attributes");
    let projected_parent: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT parent_execution_id, parent_run_id FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&enabled_scope.organization_id)
    .bind(&enabled_scope.project_id)
    .bind(&enabled_scope.environment)
    .bind(enabled_execution.execution_id.as_str())
    .bind(enabled_execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read projected root execution");

    let invalid_execution =
        ExecutionRef::new("visibility-invalid", "run-0").expect("invalid-attribute execution");
    let invalid_context = test_context(&enabled_scope, &invalid_execution);
    let mut invalid_view = execution_view(&invalid_execution.clone(), enabled_scope.clone());
    invalid_view
        .metadata
        .visibility_attributes
        .insert("region".into(), json!(42));
    let invalid_result = storage
        .start(
            &invalid_context,
            StartRequest::new(invalid_view, Vec::new()),
        )
        .await;

    sqlx::query(
        "DELETE FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&enabled_scope.organization_id)
    .bind(&enabled_scope.project_id)
    .bind(&enabled_scope.environment)
    .execute(storage.pool())
    .await
    .expect("simulate restored projection loss");
    let rebuilt = indexer
        .rebuild_batch(
            &enabled_scope,
            VisibilityRebuildCursor { after: None },
            10,
            claimed_at + Duration::seconds(33),
        )
        .await
        .expect("rebuild from authoritative journal");
    let visibility_query =
        PostgresVisibilityQuery::new(storage.clone(), VisibilityCursorKeys::new([9; 32], None))
            .expect("selected schema module");
    let after_restore = visibility_query
        .query(
            &enabled_scope,
            VisibilityQuery {
                filter: VisibilityFilter::default(),
                order: VisibilityOrder::default(),
                page_size: 10,
                cursor: None,
            },
        )
        .await
        .expect("query rebuilt projection after restore");

    let restored = sqlx::query(
        "SELECT execution_id, status, source_revision, attributes FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&enabled_scope.organization_id)
    .bind(&enabled_scope.project_id)
    .bind(&enabled_scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("read restored projection");
    let restored_execution: String = restored.try_get("execution_id").expect("execution id");
    let restored_status: String = restored.try_get("status").expect("status");
    let restored_revision: i64 = restored.try_get("source_revision").expect("revision");
    let restored_attributes: TypesJson<Value> = restored.try_get("attributes").expect("attributes");

    let purged_execution =
        ExecutionRef::new("visibility-purged-run", "run-0").expect("purged execution");
    let purged_context = test_context(&enabled_scope, &purged_execution);
    let purged_start = storage
        .start(
            &purged_context,
            StartRequest::new(
                execution_view(&purged_execution.clone(), enabled_scope.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("commit execution to be purged");
    let mut terminal_view = purged_start.view.clone();
    terminal_view.revision += 1;
    terminal_view.status = WorkflowStatus::Succeeded;
    terminal_view.finished_at = Some(Utc::now());
    terminal_view.metadata.now = terminal_view.finished_at;
    let terminal_delta = TransitionDelta::from_transition(
        &purged_start.view,
        &terminal_view,
        "visibility-purge-terminal",
        purged_execution.clone(),
        None,
        None,
        None,
    )
    .expect("terminal transition");
    storage
        .commit_delta(&purged_context, terminal_delta, Effects::default())
        .await
        .expect("commit terminal status before retention purge");
    let purge_report = storage
        .purge_execution(&purged_context, &purged_execution, PurgeScope::Everything)
        .await
        .expect("purge terminal execution through retention store");
    let after_purge =
        ExecutionRef::new("visibility-after-purge", "run-0").expect("following execution");
    let after_purge_context = test_context(&enabled_scope, &after_purge);
    storage
        .start(
            &after_purge_context,
            StartRequest::new(
                execution_view(&after_purge.clone(), enabled_scope.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("commit execution after purge");
    let processed_after_purge = indexer
        .process_batch(&enabled_scope, "indexer-c", Utc::now(), 1)
        .await
        .expect("index after purged sequence gap");
    let after_retention = visibility_query
        .query(
            &enabled_scope,
            VisibilityQuery {
                filter: VisibilityFilter::default(),
                order: VisibilityOrder::default(),
                page_size: 10,
                cursor: None,
            },
        )
        .await
        .expect("query projection after retention purge");
    let indexed_after_purge: i64 = sqlx::query_scalar(
        "SELECT indexed_through FROM flektor_visibility_scopes
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&enabled_scope.organization_id)
    .bind(&enabled_scope.project_id)
    .bind(&enabled_scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("read progress after purge");
    let purged_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&enabled_scope.organization_id)
    .bind(&enabled_scope.project_id)
    .bind(&enabled_scope.environment)
    .bind(purged_execution.execution_id.as_str())
    .bind(purged_execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check purged projection row");
    let purged_obligations: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_visibility_index_updates
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&enabled_scope.organization_id)
    .bind(&enabled_scope.project_id)
    .bind(&enabled_scope.environment)
    .bind(purged_execution.execution_id.as_str())
    .bind(purged_execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check purged visibility obligations");

    let indexed_after: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&enabled_scope.organization_id)
    .bind(&enabled_scope.project_id)
    .bind(&enabled_scope.environment)
    .bind(after_purge.execution_id.as_str())
    .bind(after_purge.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check post-purge projection row");

    // Assert
    assert_eq!(migrations.applied, migrations.current);
    assert_eq!(disabled_updates, 0);
    assert!(progress_before.enabled);
    assert_eq!(progress_before.pending_updates, 1);
    assert_eq!(progress_before.indexed_rows, 0);
    assert!(stale_result.is_err());
    assert_eq!(progress_after.pending_updates, 0);
    assert_eq!(progress_after.indexed_rows, 1);
    assert_eq!(progress_after.indexed_through, 1);
    assert_eq!(projected_attributes.0["region"], "west");
    assert_eq!(projected_attributes.0["attempts"], 3);
    assert_eq!(projected_attributes.0["active"], true);
    assert_eq!(
        projected_attributes.0["startedAt"],
        "2026-10-19T12:00:00+00:00"
    );
    assert!(projected_attributes.0.get("password").is_none());
    assert!(projected_attributes.0.get("account.ssn").is_none());
    assert_eq!(
        projected_parent,
        (
            Some(parent_execution.execution_id.to_string()),
            Some(parent_execution.run_id.to_string())
        )
    );
    assert!(
        !invalid_result
            .expect_err("wrong type must reject start")
            .to_string()
            .contains("42")
    );
    assert_eq!(rebuilt.indexed, 1);
    assert!(rebuilt.complete);
    assert_eq!(after_restore.executions.len(), 1);
    assert_eq!(
        after_restore.executions[0].execution.execution_id,
        enabled_execution.execution_id
    );
    assert_eq!(restored_execution, enabled_execution.execution_id.as_str());
    assert_eq!(restored_status, "running");
    assert_eq!(restored_revision, 1);
    assert_eq!(restored_attributes.0["region"], "west");
    assert!(restored_attributes.0.get("password").is_none());
    assert_eq!(processed_after_purge, 1);
    assert_eq!(after_retention.executions.len(), 2);
    assert!(
        after_retention
            .executions
            .iter()
            .all(|execution| { execution.execution.execution_id != purged_execution.execution_id })
    );
    assert!(!purge_report.already_absent);
    assert_eq!(indexed_after_purge, 4);
    assert_eq!(purged_rows, 0);
    assert_eq!(purged_obligations, 0);
    assert_eq!(indexed_after, 1);
}

#[tokio::test]
async fn duplicate_and_out_of_order_updates_preserve_the_newest_projection() {
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };

    // Arrange
    let scope =
        ProductScope::new("visibility-order-org", "postgres", "integration").expect("scope");
    let execution = ExecutionRef::new("visibility-order-run", "run-0").expect("execution");
    let context = test_context(&scope, &execution);
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("visibility defaults");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable scope");
    let started = storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, scope.clone()), Vec::new()),
        )
        .await
        .expect("start execution");
    let paused = commit_status(
        &storage,
        &context,
        &started.view,
        &execution,
        WorkflowStatus::Paused,
        "visibility-order-paused",
    )
    .await;
    commit_status(
        &storage,
        &context,
        &paused,
        &execution,
        WorkflowStatus::Succeeded,
        "visibility-order-succeeded",
    )
    .await;

    let revision_two_payload: TypesJson<Value> = sqlx::query_scalar(
        "SELECT payload FROM flektor_visibility_index_updates
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND sequence = 2",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("read second revision payload");
    let revision_three_payload: TypesJson<Value> = sqlx::query_scalar(
        "SELECT payload FROM flektor_visibility_index_updates
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND sequence = 3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("read third revision payload");
    let mut older_payload = revision_two_payload.0.clone();
    older_payload["sourceRevision"] = serde_json::json!(0);
    let mut newer_payload = revision_three_payload.0;
    newer_payload["sourceRevision"] = serde_json::json!(3);
    let mut reordered_older_payload = revision_two_payload.0;
    reordered_older_payload["sourceRevision"] = serde_json::json!(2);

    // Act
    sqlx::query(
        "UPDATE flektor_visibility_index_updates SET source_revision = 0, payload = $4
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND sequence = 2",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(TypesJson(older_payload))
    .execute(storage.pool())
    .await
    .expect("temporarily free the unique source revision");
    sqlx::query(
        "UPDATE flektor_visibility_index_updates SET source_revision = 2, payload = $4
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND sequence = 3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(TypesJson(reordered_older_payload))
    .execute(storage.pool())
    .await
    .expect("move the older update after the newer update");
    sqlx::query(
        "UPDATE flektor_visibility_index_updates SET source_revision = 3, payload = $4
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND sequence = 2",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(TypesJson(newer_payload))
    .execute(storage.pool())
    .await
    .expect("place the newest update before the older update");

    let duplicate = indexer
        .claim_next(&scope, "visibility-order-owner", Utc::now(), None)
        .await
        .expect("claim first update")
        .expect("first update exists");
    let duplicate_retry = duplicate.clone();
    indexer
        .apply(duplicate, Utc::now())
        .await
        .expect("apply first delivery");
    let duplicate_result = indexer.apply(duplicate_retry, Utc::now()).await;
    let reordered_count = indexer
        .process_batch(&scope, "visibility-order-owner", Utc::now(), 2)
        .await
        .expect("process updates in reordered revision order");
    let projection: (i64, String) = sqlx::query_as(
        "SELECT source_revision, status FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read final projection");
    let progress = indexer
        .progress(&scope, Utc::now())
        .await
        .expect("read final progress");

    // Assert
    assert!(duplicate_result.is_err());
    assert_eq!(reordered_count, 2);
    assert_eq!(projection, (3, "succeeded".into()));
    assert_eq!(progress.pending_updates, 0);
    assert_eq!(progress.indexed_through, 3);
}

#[tokio::test]
async fn full_rebuild_after_postgres_restore_matches_the_saved_projection() {
    let Some((container, storage)) = start_postgres_store().await else {
        return;
    };

    // Arrange
    let scope =
        ProductScope::new("visibility-restore-org", "postgres", "integration").expect("scope");
    let execution = ExecutionRef::new("visibility-restore-run", "run-0").expect("execution");
    let context = test_context(&scope, &execution);
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("visibility defaults");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable scope");
    storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, scope.clone()), Vec::new()),
        )
        .await
        .expect("start execution");
    indexer
        .process_batch(&scope, "visibility-restore-owner", Utc::now(), 1)
        .await
        .expect("index initial projection");

    let projection_snapshot: TypesJson<Value> = sqlx::query_scalar(
        "SELECT COALESCE(
             jsonb_agg(to_jsonb(indexed) - 'indexed_at'
                       ORDER BY indexed.execution_id, indexed.run_id),
             '[]'::jsonb)
         FROM flektor_execution_index AS indexed
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("snapshot indexed projection");

    // Act
    let mut restore = container
        .exec(
            ExecCommand::new([
                "sh",
                "-c",
                "set -eu; pg_dump -U postgres -d postgres --format=custom --file=/tmp/flektor-visibility-.dump; createdb -U postgres restored; pg_restore --exit-on-error -U postgres -d restored /tmp/flektor-visibility-.dump",
            ])
            .with_env_vars([("PGPASSWORD", "postgres")])
            .with_cmd_ready_condition(CmdWaitFor::exit()),
        )
        .await
        .expect("run PostgreSQL backup and restore");
    let restore_stdout = restore.stdout_to_vec().await.expect("read restore output");
    let restore_stderr = restore.stderr_to_vec().await.expect("read restore errors");
    assert_eq!(
        restore.exit_code().await.expect("restore exit code"),
        Some(0),
        "pg_dump and pg_restore failed: {}{}",
        String::from_utf8_lossy(&restore_stdout),
        String::from_utf8_lossy(&restore_stderr)
    );

    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let restored_resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/restored?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Visibility),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let restored = PostgresStorage::connect(options, &restored_resolver)
        .await
        .expect("connect restored database");
    let restored_snapshot: TypesJson<Value> = sqlx::query_scalar(
        "SELECT COALESCE(
             jsonb_agg(to_jsonb(indexed) - 'indexed_at'
                       ORDER BY indexed.execution_id, indexed.run_id),
             '[]'::jsonb)
         FROM flektor_execution_index AS indexed
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(restored.pool())
    .await
    .expect("read restored projection");
    sqlx::query(
        "DELETE FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .execute(restored.pool())
    .await
    .expect("remove derived projection after restore");

    let mut cursor = VisibilityRebuildCursor { after: None };
    loop {
        let rebuild_indexer =
            PostgresVisibilityIndexer::new(restored.clone(), VisibilityOptions::default())
                .expect("rebuild indexer after process restart");
        let report = rebuild_indexer
            .rebuild_batch(&scope, cursor, 1, Utc::now())
            .await
            .expect("rebuild one journal page");
        cursor = report.cursor;
        if report.complete {
            break;
        }
    }
    let rebuilt_snapshot: TypesJson<Value> = sqlx::query_scalar(
        "SELECT COALESCE(
             jsonb_agg(to_jsonb(indexed) - 'indexed_at'
                       ORDER BY indexed.execution_id, indexed.run_id),
             '[]'::jsonb)
         FROM flektor_execution_index AS indexed
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(restored.pool())
    .await
    .expect("read rebuilt projection");

    // Assert
    assert_eq!(restored_snapshot.0, projection_snapshot.0);
    assert_eq!(rebuilt_snapshot.0, projection_snapshot.0);
}

#[tokio::test]
async fn visibility_cardinality_limit_counts_pending_obligations_before_start_commit() {
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };

    // Arrange
    let scope =
        ProductScope::new("visibility-cardinality-org", "postgres", "integration").expect("scope");
    let options = VisibilityOptions {
        max_cardinality: 1,
        ..VisibilityOptions::default()
    };
    let indexer =
        PostgresVisibilityIndexer::new(storage.clone(), options).expect("visibility options");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable scope");
    indexer
        .register_schema(
            &scope,
            "visibility-workflow",
            &VisibilitySchema {
                version: 1,
                attributes: vec![VisibilityAttribute {
                    name: "tier".into(),
                    value_type: VisibilityAttributeType::Keyword,
                }],
            },
            Utc::now(),
        )
        .await
        .expect("register search attribute schema");
    let first_execution =
        ExecutionRef::new("visibility-cardinality-first", "run-0").expect("first execution");
    let first_context = test_context(&scope, &first_execution);
    let mut first_view = execution_view(&first_execution.clone(), scope.clone());
    first_view
        .metadata
        .visibility_attributes
        .insert("tier".into(), serde_json::json!("blue"));
    storage
        .start(&first_context, StartRequest::new(first_view, Vec::new()))
        .await
        .expect("accept the first distinct attribute value");

    // Act
    let second_execution =
        ExecutionRef::new("visibility-cardinality-second", "run-0").expect("second execution");
    let second_context = test_context(&scope, &second_execution);
    let mut second_view = execution_view(&second_execution.clone(), scope.clone());
    second_view
        .metadata
        .visibility_attributes
        .insert("tier".into(), serde_json::json!("green-private-value"));
    let rejected = storage
        .start(&second_context, StartRequest::new(second_view, Vec::new()))
        .await;
    let second_execution_after_rejection = storage
        .load(&second_context, &second_execution)
        .await
        .expect("read rejected execution")
        .is_some();
    let second_obligations: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_visibility_index_updates
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(second_execution.execution_id.as_str())
    .bind(second_execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count rejected execution obligations");

    // Assert
    let error = rejected.expect_err("second distinct value exceeds cardinality cap");
    assert!(matches!(&error, CoreError::InvalidCommand { .. }));
    assert!(!error.to_string().contains("green-private-value"));
    assert!(!second_execution_after_rejection);
    assert_eq!(second_obligations, 0);
}

#[tokio::test]
async fn visibility_reuses_unchanged_pending_attributes_but_checks_changed_values() {
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };

    let scope =
        ProductScope::new("visibility-unchanged-org", "postgres", "integration").expect("scope");
    let indexer = PostgresVisibilityIndexer::new(
        storage.clone(),
        VisibilityOptions {
            max_cardinality: 2,
            ..VisibilityOptions::default()
        },
    )
    .expect("visibility options");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable scope");
    indexer
        .register_schema(
            &scope,
            "visibility-workflow",
            &VisibilitySchema {
                version: 1,
                attributes: vec![VisibilityAttribute {
                    name: "tier".into(),
                    value_type: VisibilityAttributeType::Keyword,
                }],
            },
            Utc::now(),
        )
        .await
        .expect("register search attribute schema");

    let first_execution =
        ExecutionRef::new("visibility-unchanged-first", "run-0").expect("first execution");
    let first_context = test_context(&scope, &first_execution);
    let mut first_view = execution_view(&first_execution.clone(), scope.clone());
    first_view
        .metadata
        .visibility_attributes
        .insert("tier".into(), json!("blue"));
    let first = storage
        .start(&first_context, StartRequest::new(first_view, Vec::new()))
        .await
        .expect("start first execution");

    let second_execution =
        ExecutionRef::new("visibility-unchanged-second", "run-0").expect("second execution");
    let second_context = test_context(&scope, &second_execution);
    let mut second_view = execution_view(&second_execution, scope.clone());
    second_view
        .metadata
        .visibility_attributes
        .insert("tier".into(), json!("green"));
    storage
        .start(&second_context, StartRequest::new(second_view, Vec::new()))
        .await
        .expect("start second execution within cardinality cap");

    assert_eq!(
        indexer
            .process_batch(&scope, "visibility-unchanged-owner", Utc::now(), 2)
            .await
            .expect("index initial attributes"),
        2
    );

    let mut changed_to_red = first.view.clone();
    changed_to_red.revision += 1;
    changed_to_red.metadata.now = Some(Utc::now());
    changed_to_red
        .metadata
        .visibility_attributes
        .insert("tier".into(), json!("red"));
    let changed_delta = TransitionDelta::from_transition(
        &first.view,
        &changed_to_red,
        "visibility-change-to-red",
        first_execution.clone(),
        None,
        None,
        None,
    )
    .expect("changed attribute delta");
    let changed_to_red = storage
        .commit_delta(&first_context, changed_delta, Effects::default())
        .await
        .expect("change attribute below cardinality cap")
        .view;

    sqlx::query(
        "UPDATE flektor_visibility_scopes SET max_cardinality = 1
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .execute(storage.pool())
    .await
    .expect("lower cardinality cap to the current count");

    let mut unchanged = changed_to_red.clone();
    unchanged.revision += 1;
    unchanged.metadata.now = Some(Utc::now());
    let unchanged_delta = TransitionDelta::from_transition(
        &changed_to_red,
        &unchanged,
        "visibility-unchanged-value",
        first_execution.clone(),
        None,
        None,
        None,
    )
    .expect("unchanged attribute delta");
    let unchanged = storage
        .commit_delta(&first_context, unchanged_delta, Effects::default())
        .await
        .expect("unchanged pending value does not consume new cardinality")
        .view;

    let mut changed = unchanged.clone();
    changed.revision += 1;
    changed.metadata.now = Some(Utc::now());
    changed
        .metadata
        .visibility_attributes
        .insert("tier".into(), json!("yellow"));
    let changed_delta = TransitionDelta::from_transition(
        &unchanged,
        &changed,
        "visibility-changed-value",
        first_execution,
        None,
        None,
        None,
    )
    .expect("changed attribute delta");
    let error = storage
        .commit_delta(&first_context, changed_delta, Effects::default())
        .await
        .expect_err("new value exceeds the cardinality cap");

    assert!(matches!(
        error,
        CoreError::InvalidCommand { reason: message }
            if message == "visibility attribute cardinality limit exceeded"
    ));
}

#[tokio::test]
async fn visibility_indexer_resource_runs_and_stops_with_host_lifecycle() {
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };

    // Arrange
    let scope =
        ProductScope::new("visibility-resource-org", "postgres", "integration").expect("scope");
    let execution = ExecutionRef::new("visibility-resource-run", "run-0").expect("execution");
    let context = test_context(&scope, &execution);
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("visibility defaults");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable visibility scope");
    storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, scope.clone()), Vec::new()),
        )
        .await
        .expect("commit visibility obligation");
    let resource = indexer
        .resource("visibility-resource-owner")
        .expect("build lifecycle resource");

    // Act
    resource.start().expect("start lifecycle resource");
    resource.health().await.expect("resource task is healthy");
    wait_for_indexed_rows(&indexer, &scope, 1).await;
    resource.quiesce();
    resource
        .shutdown(StdDuration::from_secs(2))
        .await
        .expect("shut down visibility resource");

    // Assert
    assert_eq!(resource.name(), "postgres-visibility-indexer");
    assert!(resource.health().await.is_err());
}

#[tokio::test]
#[ignore = "manual PostgreSQL index storage and lag cost campaign"]
async fn visibility_cost_campaign_measures_index_storage_writes_and_lag() {
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };

    // Arrange
    let scope = ProductScope::new("visibility-cost-org", "postgres", "integration").expect("scope");
    let options = VisibilityOptions::default();
    let indexer =
        PostgresVisibilityIndexer::new(storage.clone(), options).expect("visibility defaults");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable visibility scope");
    indexer
        .register_schema(
            &scope,
            "visibility-workflow",
            &VisibilitySchema {
                version: 1,
                attributes: vec![VisibilityAttribute {
                    name: "region".into(),
                    value_type: VisibilityAttributeType::Keyword,
                }],
            },
            Utc::now(),
        )
        .await
        .expect("register cost campaign schema");
    let resource = indexer
        .resource("visibility-cost-campaign")
        .expect("build lifecycle resource");
    resource.start().expect("start indexer");
    let started_at = TimeInstant::now();
    let mut max_lag_ms = 0_u64;

    // Act
    for number in 0..1_000 {
        let execution =
            ExecutionRef::new(format!("visibility-cost-{number:04}"), "run-0").expect("execution");
        let context = test_context(&scope, &execution);
        let mut view = execution_view(&execution, scope.clone());
        view.metadata.visibility_attributes.insert(
            "region".into(),
            serde_json::json!(format!("region-{}", number % 20)),
        );
        storage
            .start(&context, StartRequest::new(view, Vec::new()))
            .await
            .expect("commit measured execution");
        if number % 25 == 0 {
            let progress = indexer
                .progress(&scope, Utc::now())
                .await
                .expect("sample visibility lag");
            max_lag_ms = max_lag_ms.max(progress.lag_ms);
        }
    }
    let enqueue_elapsed = started_at.elapsed();
    TimeTimeout(StdDuration::from_secs(60), async {
        loop {
            let progress = indexer
                .progress(&scope, Utc::now())
                .await
                .expect("read visibility progress");
            max_lag_ms = max_lag_ms.max(progress.lag_ms);
            if progress.indexed_rows == 1_000 && progress.pending_updates == 0 {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("indexer catches up with campaign workload");
    let indexing_elapsed = started_at.elapsed().saturating_sub(enqueue_elapsed);
    resource.quiesce();
    resource
        .shutdown(StdDuration::from_secs(2))
        .await
        .expect("stop cost campaign indexer");

    let postgres_version: String = sqlx::query_scalar("SELECT version()")
        .fetch_one(storage.pool())
        .await
        .expect("read PostgreSQL version");
    let relation_sizes = sqlx::query(
        "SELECT indexrelname, pg_relation_size(indexrelid) AS bytes
         FROM pg_stat_user_indexes
         WHERE schemaname = current_schema() AND relname = 'flektor_execution_index'
         ORDER BY indexrelname",
    )
    .fetch_all(storage.pool())
    .await
    .expect("measure each visibility index");
    let per_index_bytes: Vec<serde_json::Value> = relation_sizes
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "name": row.try_get::<String, _>("indexrelname").expect("index name"),
                "bytes": row.try_get::<i64, _>("bytes").expect("index bytes"),
            })
        })
        .collect();
    let table_bytes: i64 =
        sqlx::query_scalar("SELECT pg_relation_size('flektor_execution_index'::regclass)")
            .fetch_one(storage.pool())
            .await
            .expect("measure projection heap");
    let total_relation_bytes: i64 =
        sqlx::query_scalar("SELECT pg_total_relation_size('flektor_execution_index'::regclass)")
            .fetch_one(storage.pool())
            .await
            .expect("measure projection and indexes");
    let report = serde_json::json!({
        "executions": 1_000,
        "indexedRows": 1_000,
        "pendingUpdates": 0,
        "postgresVersion": postgres_version,
        "enqueueMilliseconds": enqueue_elapsed.as_millis(),
        "indexingDrainMilliseconds": indexing_elapsed.as_millis(),
        "enqueueExecutionsPerSecond": 1_000_f64 / enqueue_elapsed.as_secs_f64(),
        "indexingLagMaxObservedMs": max_lag_ms,
        "projectionHeapBytes": table_bytes,
        "projectionTotalBytes": total_relation_bytes,
        "projectionBytesPerExecution": total_relation_bytes / 1_000,
        "indexBytes": per_index_bytes,
        "indexSpecificDmlStatementsPerProjectedCommit": {
            "commitTransaction": 2,
            "indexerTransaction": 3,
            "total": 5,
        },
    });

    // Assert
    assert_eq!(
        resource.name(),
        "postgres-visibility-indexer",
        "the measured workload ran through the Host lifecycle resource"
    );
    assert_eq!(report["indexedRows"], 1_000);
    assert_eq!(report["pendingUpdates"], 0);
    assert!(
        !report["indexBytes"]
            .as_array()
            .expect("index byte report")
            .is_empty()
    );
    println!("visibility_VISIBILITY_COST={report}");
}

/// A scope with visibility enabled, as one group of concurrent publishers sees it.
struct PublishingScope {
    storage: PostgresStorage,
    indexer: PostgresVisibilityIndexer,
    scope: ProductScope,
}

impl PublishingScope {
    async fn enabled(
        storage: &PostgresStorage,
        organization: &str,
        max_cardinality: usize,
    ) -> Self {
        let publishing = Self {
            storage: storage.clone(),
            indexer: PostgresVisibilityIndexer::new(
                storage.clone(),
                VisibilityOptions {
                    max_cardinality,
                    ..VisibilityOptions::default()
                },
            )
            .expect("visibility options"),
            scope: ProductScope::new(organization, "postgres", "integration").expect("scope"),
        };
        publishing
            .indexer
            .set_scope_enabled(&publishing.scope, true, Utc::now())
            .await
            .expect("enable scope");
        publishing
    }

    async fn register_tier(&self, version: i32) {
        self.indexer
            .register_schema(
                &self.scope,
                "visibility-workflow",
                &Self::tier_schema(version),
                Utc::now(),
            )
            .await
            .expect("register schema");
    }

    fn tier_schema(version: i32) -> VisibilitySchema {
        VisibilitySchema {
            version,
            attributes: vec![VisibilityAttribute {
                name: "tier".into(),
                value_type: VisibilityAttributeType::Keyword,
            }],
        }
    }

    async fn start(&self, execution_id: &str, tier: &str) -> Result<ExecutionView, CoreError> {
        self.start_with(execution_id, Self::tier(tier)).await
    }

    async fn advance(&self, before: &ExecutionView, tier: &str) -> ExecutionView {
        self.advance_with(before, Self::tier(tier))
            .await
            .expect("commit")
    }

    fn tier(tier: &str) -> JsonMap {
        JsonMap::from_iter([("tier".to_owned(), json!(tier))])
    }

    async fn start_with(
        &self,
        execution_id: &str,
        attributes: JsonMap,
    ) -> Result<ExecutionView, CoreError> {
        let execution = ExecutionRef::new(execution_id, "run-0").expect("execution");
        let mut view = execution_view(&execution, self.scope.clone());
        view.metadata.visibility_attributes = attributes;
        self.storage
            .start(
                &test_context(&self.scope, &execution),
                StartRequest::new(view, Vec::new()),
            )
            .await
            .map(|started| started.view)
    }

    async fn advance_with(
        &self,
        before: &ExecutionView,
        attributes: JsonMap,
    ) -> Result<ExecutionView, CoreError> {
        let mut after = before.clone();
        after.revision += 1;
        after.metadata.now = Some(Utc::now());
        after.metadata.visibility_attributes = attributes;
        let delta = TransitionDelta::from_transition(
            before,
            &after,
            format!("revision-{}", after.revision),
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta");
        self.storage
            .commit_delta(
                &test_context(&self.scope, &before.execution),
                delta,
                Effects::default(),
            )
            .await
            .map(|commit| commit.view)
    }

    /// Decides with one complete scan for each attribute whether `attributes` fit `limit`. This is
    /// the reference for the statement that publications use.
    async fn fits_cardinality(&self, execution: &str, attributes: &JsonMap, limit: i64) -> bool {
        let previous = sqlx::query_scalar::<_, Option<TypesJson<JsonMap>>>(
            "SELECT COALESCE(
                (SELECT payload -> 'attributes' FROM flektor_visibility_index_updates
                 WHERE organization_id = $1 AND execution_id = $2 AND indexed_at IS NULL
                 ORDER BY sequence DESC LIMIT 1),
                (SELECT attributes FROM flektor_execution_index
                 WHERE organization_id = $1 AND execution_id = $2))",
        )
        .bind(&self.scope.organization_id)
        .bind(execution)
        .fetch_one(self.storage.pool())
        .await
        .expect("previous attributes")
        .map(|attributes| attributes.0)
        .unwrap_or_default();
        for (name, value) in attributes {
            if previous.get(name) == Some(value) {
                continue;
            }
            let (cardinality, contains_value): (i64, bool) = sqlx::query_as(
                "WITH current_values AS (
                         SELECT idx.attributes -> $6 AS value
                         FROM flektor_execution_index AS idx
                         WHERE idx.organization_id = $1 AND idx.project_id = $2
                           AND idx.environment = $3
                           AND (idx.execution_id, idx.run_id) <> ($4, $5)
                           AND idx.attributes ? $6
                           AND NOT EXISTS (
                               SELECT 1 FROM flektor_visibility_index_updates AS pending
                               WHERE pending.organization_id = idx.organization_id
                                 AND pending.project_id = idx.project_id
                                 AND pending.environment = idx.environment
                                 AND pending.execution_id = idx.execution_id
                                 AND pending.run_id = idx.run_id
                                 AND pending.indexed_at IS NULL
                           )
                         UNION ALL
                         SELECT latest.payload -> 'attributes' -> $6 AS value
                         FROM (
                             SELECT DISTINCT ON (execution_id, run_id)
                                    execution_id, run_id, payload
                             FROM flektor_visibility_index_updates
                             WHERE organization_id = $1 AND project_id = $2
                               AND environment = $3 AND indexed_at IS NULL
                               AND (execution_id, run_id) <> ($4, $5)
                             ORDER BY execution_id, run_id, sequence DESC
                         ) AS latest
                         WHERE (latest.payload -> 'attributes') ? $6
                     )
                     SELECT COUNT(DISTINCT value)::BIGINT,
                            COALESCE(BOOL_OR(value = $7), FALSE)
                     FROM current_values WHERE value IS NOT NULL",
            )
            .bind(&self.scope.organization_id)
            .bind(&self.scope.project_id)
            .bind(&self.scope.environment)
            .bind(execution)
            .bind("run-0")
            .bind(name)
            .bind(TypesJson(value))
            .fetch_one(self.storage.pool())
            .await
            .expect("reference cardinality");
            if !contains_value && cardinality >= limit {
                return false;
            }
        }
        true
    }

    /// Returns the sequence, the schema version, and the stored tier of each publication.
    async fn published(&self) -> Vec<(i64, i32, Option<String>)> {
        sqlx::query_as(
            "SELECT sequence, schema_version, payload -> 'attributes' ->> 'tier'
             FROM flektor_visibility_index_updates
             WHERE organization_id = $1 ORDER BY sequence",
        )
        .bind(&self.scope.organization_id)
        .fetch_all(self.storage.pool())
        .await
        .expect("published updates")
    }

    /// Starts an execution, and runs `change` in a transaction that already held the scope row when
    /// the publication reached it.
    async fn start_during(self: &Arc<Self>, change: &'static str, tier: &'static str) {
        let mut transaction = self.storage.pool().begin().await.expect("transaction");
        sqlx::query(
            "SELECT 1 FROM flektor_visibility_scopes WHERE organization_id = $1 FOR UPDATE",
        )
        .bind(&self.scope.organization_id)
        .execute(&mut *transaction)
        .await
        .expect("hold the scope row");
        let publishing = Arc::clone(self);
        let started = spawn(async move {
            let execution = format!("raced-{}", publishing.scope.organization_id);
            publishing.start(&execution, tier).await
        });
        TimeTimeout(StdDuration::from_secs(10), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock')",
                )
                .fetch_one(self.storage.pool())
                .await
                .expect("read activity");
                if waiting {
                    return;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("the publication waits for the scope row");
        sqlx::query(change)
            .bind(&self.scope.organization_id)
            .bind(TypesJson(
                serde_json::to_value(Self::tier_schema(2)).expect("schema"),
            ))
            .execute(&mut *transaction)
            .await
            .expect("change the scope");
        transaction.commit().await.expect("commit the change");
        started
            .await
            .expect("start task")
            .expect("start an execution");
    }
}

#[tokio::test]
async fn a_publication_uses_the_schema_that_was_committed_while_it_waited() {
    // Arrange
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };
    for (organization, tier) in [("first-schema", None), ("next-schema", Some(1))] {
        let publishing = Arc::new(PublishingScope::enabled(&storage, organization, 5).await);
        if let Some(version) = tier {
            publishing.register_tier(version).await;
        }

        // Act
        publishing
            .start_during(
                "WITH scope AS (
                    UPDATE flektor_visibility_scopes SET schema_revision = schema_revision + 1
                    WHERE organization_id = $1
                    RETURNING organization_id, project_id, environment
                 )
                 INSERT INTO flektor_visibility_attribute_schemas
                    (organization_id, project_id, environment, workflow_id, schema_version,
                     schema_json, updated_at)
                 SELECT organization_id, project_id, environment, 'visibility-workflow', 2, $2, now()
                 FROM scope
                 ON CONFLICT (organization_id, project_id, environment, workflow_id)
                 DO UPDATE SET schema_version = 2, schema_json = EXCLUDED.schema_json",
                "blue",
            )
            .await;

        // Assert
        assert_eq!(
            publishing.published().await,
            [(1, 2, Some("blue".to_owned()))]
        );
    }
}

#[tokio::test]
async fn a_scope_that_is_disabled_while_a_publication_waits_gets_no_update() {
    // Arrange
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };
    for (organization, schema) in [("plain", false), ("with-schema", true)] {
        let publishing = Arc::new(PublishingScope::enabled(&storage, organization, 5).await);
        if schema {
            publishing.register_tier(1).await;
        }

        // Act
        publishing
            .start_during(
                "UPDATE flektor_visibility_scopes SET enabled = $2::jsonb IS NULL
                 WHERE organization_id = $1",
                "blue",
            )
            .await;

        // Assert
        assert_eq!(publishing.published().await, []);
    }
}

#[tokio::test]
async fn concurrent_publishers_share_one_sequence_and_one_cardinality_cap() {
    // Arrange
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };
    let publishing = PublishingScope::enabled(&storage, "shared", 3).await;
    publishing.register_tier(1).await;
    let names = (0..12)
        .map(|index| (format!("execution-{index}"), format!("tier-{index}")))
        .collect::<Vec<_>>();

    // Act
    let started = join_all(
        names
            .iter()
            .map(|(execution, tier)| publishing.start(execution, tier)),
    )
    .await;
    let accepted = started
        .iter()
        .filter_map(|result| result.as_ref().ok())
        .collect::<Vec<_>>();
    join_all(accepted.iter().map(|view| async {
        let tier = view.metadata.visibility_attributes["tier"]
            .as_str()
            .expect("tier");
        let mut current = (*view).clone();
        for _ in 0..4 {
            current = publishing.advance(&current, tier).await;
        }
    }))
    .await;
    let published = publishing.published().await;
    let mut indexed = 0;
    while indexed < published.len() {
        let batch = publishing
            .indexer
            .process_batch(&publishing.scope, "owner", Utc::now(), 100)
            .await
            .expect("index");
        assert!(batch > 0);
        indexed += batch;
    }

    // Assert
    assert_eq!(accepted.len(), 3);
    assert!(
        started
            .iter()
            .filter_map(|result| result.as_ref().err())
            .all(|error| matches!(
                error,
                CoreError::InvalidCommand { reason }
                    if reason == "visibility attribute cardinality limit exceeded"
            ))
    );
    assert_eq!(
        published
            .iter()
            .map(|(sequence, ..)| *sequence)
            .collect::<Vec<_>>(),
        (1..=15).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn cardinality_decisions_match_a_complete_scan_of_each_attribute() {
    const LIMIT: i64 = 3;
    // Arrange
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };
    let schema = VisibilitySchema {
        version: 1,
        attributes: [
            ("tier", VisibilityAttributeType::Keyword),
            ("level", VisibilityAttributeType::Int),
            ("active", VisibilityAttributeType::Bool),
        ]
        .map(|(name, value_type)| VisibilityAttribute {
            name: name.into(),
            value_type,
        })
        .to_vec(),
    };
    let mut scopes = Vec::new();
    for organization in ["left", "right"] {
        let publishing = PublishingScope::enabled(&storage, organization, 3).await;
        publishing
            .indexer
            .register_schema(
                &publishing.scope,
                "visibility-workflow",
                &schema,
                Utc::now(),
            )
            .await
            .expect("register schema");
        scopes.push((publishing, BTreeMap::<String, ExecutionView>::new()));
    }
    let mut state = 7_u64;
    let mut random = |bound: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % bound
    };
    let (mut accepted, mut rejected) = (0, 0);

    // Act and assert
    for _step in 0..400 {
        let (publishing, views) = &mut scopes[random(2) as usize];
        if random(6) == 0 {
            let batch = 1 + random(4) as usize;
            publishing
                .indexer
                .process_batch(&publishing.scope, "owner", Utc::now(), batch)
                .await
                .expect("index a part of the updates");
        }
        let execution = format!("{}-{}", publishing.scope.organization_id, random(7));
        let mut attributes = JsonMap::new();
        if random(4) > 0 {
            attributes.insert("tier".into(), json!(format!("tier-{}", random(5))));
        }
        if random(4) > 0 {
            attributes.insert("level".into(), json!(random(5)));
        }
        if random(4) > 0 {
            attributes.insert("active".into(), json!(random(2) == 0));
        }
        let fits = publishing
            .fits_cardinality(&execution, &attributes, LIMIT)
            .await;
        let published = match views.get(&execution) {
            Some(before) => publishing.advance_with(before, attributes.clone()).await,
            None => publishing.start_with(&execution, attributes.clone()).await,
        };
        assert_eq!(published.is_ok(), fits, "{execution}: {attributes:?}");
        match published {
            Ok(view) => {
                accepted += 1;
                views.insert(execution, view);
            }
            Err(error) => {
                rejected += 1;
                assert!(matches!(
                    error,
                    CoreError::InvalidCommand { reason }
                        if reason == "visibility attribute cardinality limit exceeded"
                ));
            }
        }
    }
    assert!(accepted > 50 && rejected > 50, "{accepted} {rejected}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement: set FLEKTOR_TEST_SERVICES=1 and run with --ignored --nocapture"]
async fn measure_cardinality_checks() {
    const COMMITS: usize = 60;
    const NAMES: [&str; 5] = ["a", "b", "c", "d", "e"];
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };
    for records in [100_i64, 10_000, 100_000] {
        // Arrange
        let publishing =
            PublishingScope::enabled(&storage, &format!("cardinality-{records}"), 1000).await;
        publishing
            .indexer
            .register_schema(
                &publishing.scope,
                "visibility-workflow",
                &VisibilitySchema {
                    version: 1,
                    attributes: NAMES
                        .map(|name| VisibilityAttribute {
                            name: name.into(),
                            value_type: VisibilityAttributeType::Int,
                        })
                        .to_vec(),
                },
                Utc::now(),
            )
            .await
            .expect("register schema");
        for statement in [
            "INSERT INTO flektor_executions (
                 execution_id, run_id, organization_id, project_id, environment, workflow_id,
                 status, revision, view_json, definition_json, started_at, updated_at)
             SELECT $1 || series, 'run-0', $1, 'postgres', 'integration', 'visibility-workflow',
                    'running', 1, '{}'::jsonb, '{}'::jsonb, now(), now()
             FROM generate_series(1, $2::bigint) AS series",
            "INSERT INTO flektor_execution_index (
                 organization_id, project_id, environment, execution_id, run_id, workflow_id,
                 workflow_version, pinned_workflow_version, workflow_digest, status,
                 source_revision, started_at, updated_at, schema_version, attributes, indexed_at)
             SELECT $1, 'postgres', 'integration', $1 || series, 'run-0', 'visibility-workflow',
                    '1.0.0', '1.0.0', 'digest', 'running', 1, now(), now(), 1,
                    jsonb_build_object('a', series % 500, 'b', series % 500, 'c', series % 500,
                                       'd', series % 500, 'e', series % 500), now()
             FROM generate_series(1, $2::bigint) AS series",
        ] {
            sqlx::query(statement)
                .bind(&publishing.scope.organization_id)
                .bind(records)
                .execute(storage.pool())
                .await
                .expect("seed records");
        }
        sqlx::query("ANALYZE")
            .execute(storage.pool())
            .await
            .expect("analyze");
        for (case, first_value, attributes) in [
            ("1 attribute, value in use", 0, 1),
            ("5 attributes, values in use", 0, 5),
            ("1 attribute, new value", 10_000, 1),
            ("5 attributes, new values", 10_000, 5),
        ] {
            // Act
            let mut current = publishing
                .start_with(&format!("{case}-{records}"), JsonMap::new())
                .await
                .expect("start");
            let mut commits = Vec::with_capacity(COMMITS);
            for commit in 0..COMMITS {
                let changed = NAMES[..attributes]
                    .iter()
                    .map(|name| ((*name).to_owned(), json!(first_value + commit % 90)))
                    .collect();
                let started = TimeInstant::now();
                current = publishing
                    .advance_with(&current, changed)
                    .await
                    .expect("commit");
                commits.push(started.elapsed());
            }
            commits.sort_unstable();

            // Assert
            assert_eq!(commits.len(), COMMITS);
            println!(
                "{records} records, {case}: commit p50 {:.2} ms",
                commits[COMMITS / 2].as_secs_f64() * 1e3
            );
        }
    }
}

#[tokio::test]
async fn a_publication_that_rolls_back_leaves_no_gap_for_the_indexer() {
    // Arrange
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };
    let publishing = PublishingScope::enabled(&storage, "rollback", 5).await;
    for statement in [
        "CREATE FUNCTION reject_update() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN RAISE EXCEPTION 'rejected at commit'; END $$",
        "CREATE CONSTRAINT TRIGGER reject_update
         AFTER INSERT ON flektor_visibility_index_updates DEFERRABLE INITIALLY DEFERRED
         FOR EACH ROW WHEN (NEW.execution_id LIKE 'rejected-%') EXECUTE PROCEDURE reject_update()",
    ] {
        sqlx::query(statement)
            .execute(storage.pool())
            .await
            .expect("reject some publications at commit");
    }
    let names = (0..12)
        .map(|index| {
            let outcome = if index % 2 == 0 {
                "accepted"
            } else {
                "rejected"
            };
            format!("{outcome}-{index}")
        })
        .collect::<Vec<_>>();

    // Act
    let started = join_all(names.iter().map(|name| publishing.start(name, "blue"))).await;
    let indexed = publishing
        .indexer
        .process_batch(&publishing.scope, "owner", Utc::now(), 100)
        .await
        .expect("index");

    // Assert
    assert_eq!(started.iter().filter(|result| result.is_ok()).count(), 6);
    assert_eq!(
        publishing
            .published()
            .await
            .iter()
            .map(|(sequence, ..)| *sequence)
            .collect::<Vec<_>>(),
        (1..=6).collect::<Vec<_>>()
    );
    assert_eq!(indexed, 6);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement: set FLEKTOR_TEST_SERVICES=1 and run with --ignored --nocapture"]
async fn measure_concurrent_publications() {
    const WRITERS: usize = 16;
    const COMMITS: usize = 30;
    // Arrange
    let Some((_container, storage)) = start_postgres_store().await else {
        return;
    };
    for (name, enabled, schema, changing, scopes) in [
        ("disabled, one scope", false, false, false, 1),
        ("no schema, one scope", true, false, false, 1),
        ("no schema, 16 scopes", true, false, false, WRITERS),
        ("unchanged attribute, one scope", true, true, false, 1),
        ("changed attribute, one scope", true, true, true, 1),
    ] {
        for round in 0..3 {
            let mut publishers = Vec::new();
            for index in 0..scopes {
                let publishing =
                    PublishingScope::enabled(&storage, &format!("{name}-{round}-{index}"), 1000)
                        .await;
                if schema {
                    publishing.register_tier(1).await;
                }
                publishing
                    .indexer
                    .set_scope_enabled(&publishing.scope, enabled, Utc::now())
                    .await
                    .expect("set scope");
                publishers.push(publishing);
            }
            let names = (0..WRITERS)
                .map(|writer| format!("{name}-{round}-{writer}"))
                .collect::<Vec<_>>();
            let views =
                join_all(names.iter().enumerate().map(|(writer, execution)| {
                    publishers[writer % scopes].start(execution, "tier-0")
                }))
                .await;

            // Act
            let started = TimeInstant::now();
            let mut commits = join_all(views.into_iter().enumerate().map(|(writer, view)| {
                let publishing = &publishers[writer % scopes];
                async move {
                    let mut current = view.expect("started");
                    let mut commits = Vec::with_capacity(COMMITS);
                    for commit in 0..COMMITS {
                        let tier = format!("tier-{}", if changing { commit % 5 } else { 0 });
                        let commit_started = TimeInstant::now();
                        current = publishing.advance(&current, &tier).await;
                        commits.push(commit_started.elapsed());
                    }
                    commits
                }
            }))
            .await
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
            commits.sort_unstable();

            // Assert
            assert_eq!(commits.len(), WRITERS * COMMITS);
            println!(
                "{name}: {:.0} commits/s, p50 {:.1} ms, p99 {:.1} ms",
                commits.len() as f64 / started.elapsed().as_secs_f64(),
                commits[commits.len() / 2].as_secs_f64() * 1e3,
                commits[commits.len() * 99 / 100].as_secs_f64() * 1e3,
            );
        }
    }
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use sqlx::types::Json as TypesJson;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::sync::Arc;
use std::time::Instant;

use chrono::{Duration, TimeZone, Utc};
use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    deployment::{DeploymentId, RolloutDecision},
    state::{ExecutionView, FeatureDecisionSnapshot},
    utils::Version,
    workflow::{Workflow, WorkflowDocument},
};
use flektor_contracts::{
    ports::StartRequest,
    ports::{
        ExecutionJournalStore, ExecutionVisibilityQueryPort, VISIBILITY_COUNT_CAP,
        VisibilityAttributeOperator, VisibilityAttributeTerm, VisibilityAttributeValue,
        VisibilityFilter, VisibilityOrder, VisibilityOrderDirection, VisibilityOrderKey,
        VisibilityQuery, VisibilityQueryError, VisibilityTimeRange,
    },
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresOptions, PostgresStorage, PostgresTls,
    PostgresVisibilityIndexer, PostgresVisibilityQuery, TlsMode, VisibilityAttribute,
    VisibilityAttributeType, VisibilityCursorKeys, VisibilityOptions, VisibilitySchema,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use testcontainers_modules::postgres::Postgres;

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

fn execution_view(
    execution: &ExecutionRef,
    scope: ProductScope,
    now: chrono::DateTime<Utc>,
) -> ExecutionView {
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
            "namespace": scope.project_id,
            "environment": scope.environment,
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
    view.metadata.scope = scope.clone();
    view.metadata.version = "1.0.0".into();
    view.metadata.now = Some(now);
    view.pins.deployment = Some(RolloutDecision {
        deployment: DeploymentId::new(scope, "default").expect("deployment id"),
        build_id: "build-a".into(),
        policy_revision: 1,
        bucket: 0,
    });
    view.metadata
        .visibility_attributes
        .insert("region".into(), json!("west"));
    view.metadata
        .visibility_attributes
        .insert("password".into(), json!("visibility-secret-sentinel"));
    view.metadata
        .visibility_attributes
        .insert("account.ssn".into(), json!("visibility-ssn-sentinel"));
    view
}

fn test_context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope.clone_from(scope);
    context.execution.execution = execution.clone();
    context
}

async fn postgres_is_available() -> bool {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL visibility query: set FLEKTOR_TEST_SERVICES=1");
        return false;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL visibility query: Docker is unavailable");
        return false;
    }
    true
}

async fn seed_index_range(storage: &PostgresStorage, scope: &ProductScope, first: i64, last: i64) {
    let now = Utc::now();
    sqlx::query(
        "INSERT INTO flektor_executions (
             execution_id, run_id, organization_id, project_id, environment, workflow_id,
             status, revision, view_json, definition_json, started_at, updated_at
         )
         SELECT 'visibility-load-' || series::TEXT, 'run-0', $1, $2, $3,
                'visibility-workflow', 'running', 1, '{}'::JSONB, '{}'::JSONB, $6, $6
         FROM generate_series($4::BIGINT, $5::BIGINT) AS series",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(first)
    .bind(last)
    .bind(now)
    .execute(storage.pool())
    .await
    .expect("seed execution rows for visibility query campaign");
    sqlx::query(
        "INSERT INTO flektor_execution_index (
             organization_id, project_id, environment, execution_id, run_id, workflow_id,
             workflow_version, pinned_workflow_version, workflow_digest, status, source_revision,
             started_at, updated_at,
             schema_version, attributes, indexed_at
         )
         SELECT $1, $2, $3, 'visibility-load-' || series::TEXT, 'run-0',
                'visibility-workflow', '1.0.0', '1.0.0', 'test-digest', 'running', 1, $6, $6,
                1, '{}'::JSONB, $6
         FROM generate_series($4::BIGINT, $5::BIGINT) AS series",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(first)
    .bind(last)
    .bind(now)
    .execute(storage.pool())
    .await
    .expect("seed projection rows for visibility query campaign");
    sqlx::query(
        "UPDATE flektor_visibility_scopes
         SET indexed_through = $4, next_sequence = $4 + 1, last_indexed_at = $5
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(last)
    .bind(now)
    .execute(storage.pool())
    .await
    .expect("advance visibility progress for query campaign");
}

#[tokio::test]
async fn visibility_query_scopes_filters_pages_and_invalidates_cursors_on_schema_change() {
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
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("apply migrations");
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("visibility defaults");
    let first_scope = ProductScope::new("visibility-query-org-a", "postgres", "integration")
        .expect("first scope");
    let second_scope = ProductScope::new("visibility-query-org-b", "postgres", "integration")
        .expect("second scope");
    let schema = VisibilitySchema {
        version: 1,
        attributes: vec![
            VisibilityAttribute {
                name: "region".into(),
                value_type: VisibilityAttributeType::Keyword,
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
    for scope in [&first_scope, &second_scope] {
        indexer
            .set_scope_enabled(scope, true, Utc::now())
            .await
            .expect("enable visibility scope");
        indexer
            .register_schema(scope, "visibility-workflow", &schema, Utc::now())
            .await
            .expect("register declared search attributes");
    }
    let base_time = Utc
        .timestamp_opt(1_800_000_000, 0)
        .single()
        .expect("timestamp");
    let mut first_scope_ids = Vec::new();
    for index in 0..3 {
        let execution =
            ExecutionRef::new(format!("visibility-a-{index}"), "run-0").expect("execution");
        let context = test_context(&first_scope, &execution);
        storage
            .start(
                &context,
                StartRequest::new(
                    execution_view(
                        &execution.clone(),
                        first_scope.clone(),
                        base_time + Duration::seconds(index),
                    ),
                    Vec::new(),
                ),
            )
            .await
            .expect("start first-scope execution");
        first_scope_ids.push(execution.execution_id);
    }
    let second_execution = ExecutionRef::new("visibility-b-0", "run-0").expect("execution");
    let second_context = test_context(&second_scope, &second_execution);
    storage
        .start(
            &second_context,
            StartRequest::new(
                execution_view(&second_execution.clone(), second_scope.clone(), base_time),
                Vec::new(),
            ),
        )
        .await
        .expect("start second-scope execution");
    indexer
        .process_batch(&first_scope, "query-indexer", base_time, 16)
        .await
        .expect("index first-scope executions");
    indexer
        .process_batch(&second_scope, "query-indexer", base_time, 16)
        .await
        .expect("index second-scope execution");
    sqlx::query(
        "UPDATE flektor_execution_index SET failed_node = 'charge'
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = 'run-0'",
    )
    .bind(&first_scope.organization_id)
    .bind(&first_scope.project_id)
    .bind(&first_scope.environment)
    .bind(first_scope_ids[0].as_str())
    .execute(storage.pool())
    .await
    .expect("seed failed-node projection");
    let provider =
        PostgresVisibilityQuery::new(storage.clone(), VisibilityCursorKeys::new([7; 32], None))
            .expect("selected schema module");
    let filter = VisibilityFilter {
        statuses: vec!["running".into()],
        pinned_workflow_versions: vec!["1.0.0".into()],
        pinned_build_ids: vec!["build-a".into()],
        attributes: vec![VisibilityAttributeTerm {
            name: "region".into(),
            operator: VisibilityAttributeOperator::Equal,
            value: VisibilityAttributeValue::Keyword("west".into()),
        }],
        ..VisibilityFilter::default()
    };
    let query = VisibilityQuery {
        filter: filter.clone(),
        order: VisibilityOrder {
            direction: VisibilityOrderDirection::Descending,
            ..VisibilityOrder::default()
        },
        page_size: 2,
        cursor: None,
    };

    // Act
    let first_page = provider
        .query(&first_scope, query.clone())
        .await
        .expect("query first page");
    let failed_node_page = provider
        .query(
            &first_scope,
            VisibilityQuery {
                filter: VisibilityFilter {
                    failed_node: Some("charge".into()),
                    ..VisibilityFilter::default()
                },
                page_size: 10,
                ..query.clone()
            },
        )
        .await
        .expect("query by failed node");
    let build_page = provider
        .query(
            &first_scope,
            VisibilityQuery {
                filter: VisibilityFilter {
                    pinned_build_ids: vec!["build-a".into()],
                    ..VisibilityFilter::default()
                },
                page_size: 10,
                ..query.clone()
            },
        )
        .await
        .expect("query by pinned build");
    let cursor = first_page.next_cursor.clone().expect("next cursor");
    let second_page = provider
        .query(
            &first_scope,
            VisibilityQuery {
                cursor: Some(cursor.clone()),
                ..query.clone()
            },
        )
        .await
        .expect("query next page");
    let concurrent_first_page = provider
        .query(&first_scope, query.clone())
        .await
        .expect("query first page before concurrent order update");
    let concurrent_cursor = concurrent_first_page
        .next_cursor
        .clone()
        .expect("concurrent page cursor");
    sqlx::query(
        "UPDATE flektor_execution_index SET updated_at = $1
         WHERE organization_id = $2 AND project_id = $3 AND environment = $4
           AND execution_id = $5 AND run_id = 'run-0'",
    )
    .bind(base_time + Duration::seconds(10))
    .bind(&first_scope.organization_id)
    .bind(&first_scope.project_id)
    .bind(&first_scope.environment)
    .bind(first_scope_ids[0].as_str())
    .execute(storage.pool())
    .await
    .expect("move one row across the concurrent order cursor");
    let concurrent_second_page = provider
        .query(
            &first_scope,
            VisibilityQuery {
                cursor: Some(concurrent_cursor),
                ..query.clone()
            },
        )
        .await
        .expect("query next page after concurrent order update");
    let foreign_cursor = provider
        .query(
            &second_scope,
            VisibilityQuery {
                cursor: Some(cursor.clone()),
                ..query.clone()
            },
        )
        .await;
    let tampered_cursor = format!("{cursor}0");
    let tampered_result = provider
        .query(
            &first_scope,
            VisibilityQuery {
                cursor: Some(tampered_cursor),
                ..query.clone()
            },
        )
        .await;
    let count = provider
        .count(&first_scope, filter.clone())
        .await
        .expect("count first-scope executions");
    let status_only_count = provider
        .count(
            &first_scope,
            VisibilityFilter {
                statuses: vec!["running".into()],
                ..VisibilityFilter::default()
            },
        )
        .await
        .expect("count by status without workflow filter");
    let updated_range_count = provider
        .count(
            &first_scope,
            VisibilityFilter {
                updated_at: Some(VisibilityTimeRange {
                    from: Some(base_time + Duration::seconds(1)),
                    to: Some(base_time + Duration::seconds(2)),
                }),
                ..VisibilityFilter::default()
            },
        )
        .await
        .expect("count by updated-at range without workflow filter");
    let combined_filter_count = provider
        .count(
            &first_scope,
            VisibilityFilter {
                statuses: vec!["running".into()],
                updated_at: Some(VisibilityTimeRange {
                    from: Some(base_time + Duration::seconds(1)),
                    to: Some(base_time + Duration::seconds(2)),
                }),
                ..VisibilityFilter::default()
            },
        )
        .await
        .expect("count by status and updated-at range");
    let workflow_filter_count = provider
        .count(
            &first_scope,
            VisibilityFilter {
                workflow_ids: vec!["visibility-workflow".into()],
                statuses: vec!["running".into()],
                ..VisibilityFilter::default()
            },
        )
        .await
        .expect("count by workflow and status");
    let updated_range_page = provider
        .query(
            &first_scope,
            VisibilityQuery {
                filter: VisibilityFilter {
                    statuses: vec!["running".into()],
                    updated_at: Some(VisibilityTimeRange {
                        from: Some(base_time + Duration::seconds(1)),
                        to: Some(base_time + Duration::seconds(2)),
                    }),
                    ..VisibilityFilter::default()
                },
                order: VisibilityOrder {
                    key: VisibilityOrderKey::UpdatedAt,
                    direction: VisibilityOrderDirection::Ascending,
                },
                page_size: 10,
                cursor: None,
            },
        )
        .await
        .expect("list status and updated-at range without workflow filter");
    let second_scope_page = provider
        .query(
            &second_scope,
            VisibilityQuery {
                filter: filter.clone(),
                page_size: 10,
                ..query.clone()
            },
        )
        .await
        .expect("query second scope");
    indexer
        .register_schema(&first_scope, "visibility-workflow", &schema, Utc::now())
        .await
        .expect("repeat unchanged schema registration");
    let unchanged_schema_cursor = provider
        .query(
            &first_scope,
            VisibilityQuery {
                cursor: Some(cursor.clone()),
                ..query.clone()
            },
        )
        .await;
    let changed_schema = VisibilitySchema {
        version: 2,
        attributes: schema.attributes.clone(),
    };
    indexer
        .register_schema(
            &first_scope,
            "visibility-workflow",
            &changed_schema,
            Utc::now(),
        )
        .await
        .expect("advance schema revision");
    let changed_schema_cursor = provider
        .query(
            &first_scope,
            VisibilityQuery {
                cursor: Some(cursor),
                ..query
            },
        )
        .await;

    // Assert
    assert_eq!(VISIBILITY_COUNT_CAP, 10_000);
    assert_eq!(first_page.executions.len(), 2);
    assert_eq!(first_page.executions[0].pinned_workflow_version, "1.0.0");
    assert_eq!(
        first_page.executions[0].pinned_build_id.as_deref(),
        Some("build-a")
    );
    assert_eq!(build_page.executions.len(), 3);
    assert_eq!(failed_node_page.executions.len(), 1);
    assert_eq!(
        failed_node_page.executions[0].execution.execution_id,
        first_scope_ids[0]
    );
    assert_eq!(second_page.executions.len(), 1);
    assert_eq!(concurrent_first_page.executions.len(), 2);
    assert!(concurrent_second_page.executions.is_empty());
    assert!(first_page.next_cursor.is_some());
    assert!(second_page.next_cursor.is_none());
    assert_eq!(
        first_page
            .executions
            .iter()
            .chain(&second_page.executions)
            .map(|execution| execution.execution.execution_id.as_str())
            .collect::<CollectionsBTreeSet<_>>(),
        first_scope_ids
            .iter()
            .map(|execution_id| execution_id.as_str())
            .collect()
    );
    assert!(first_page.executions.iter().all(|execution| {
        execution.attributes.contains_key("region")
            && !execution.attributes.contains_key("password")
            && !execution.attributes.contains_key("account.ssn")
    }));
    assert_eq!(count.count, 3);
    assert!(!count.at_least);
    assert_eq!(status_only_count.count, 3);
    assert_eq!(updated_range_count.count, 2);
    assert_eq!(combined_filter_count.count, 2);
    assert_eq!(workflow_filter_count.count, 3);
    assert_eq!(updated_range_page.executions.len(), 2);
    assert_eq!(
        updated_range_page.executions[0].execution.execution_id,
        first_scope_ids[1]
    );
    assert_eq!(
        updated_range_page.executions[1].execution.execution_id,
        first_scope_ids[2]
    );
    assert_eq!(second_scope_page.executions.len(), 1);
    assert_eq!(
        second_scope_page.executions[0].execution.execution_id,
        second_execution.execution_id
    );
    assert_eq!(foreign_cursor, Err(VisibilityQueryError::InvalidCursor));
    assert_eq!(tampered_result, Err(VisibilityQueryError::InvalidCursor));
    assert!(unchanged_schema_cursor.is_ok());
    assert_eq!(
        changed_schema_cursor,
        Err(VisibilityQueryError::InvalidCursor)
    );
}

#[tokio::test]
async fn visibility_query_cost_curve_and_count_cap_stay_bounded_by_page_size() {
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
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("apply migrations");
    let scope = ProductScope::new("visibility-cost-org", "postgres", "campaign")
        .expect("visibility campaign scope");
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("visibility defaults");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable query campaign scope");
    let provider =
        PostgresVisibilityQuery::new(storage.clone(), VisibilityCursorKeys::new([11; 32], None))
            .expect("selected schema module");
    let filter = VisibilityFilter {
        statuses: vec!["running".into()],
        ..VisibilityFilter::default()
    };

    // Act
    let mut seeded = 0_i64;
    let mut curve = Vec::with_capacity(3);
    for total_rows in [100_i64, 1_000, 10_000] {
        seed_index_range(&storage, &scope, seeded + 1, total_rows).await;
        seeded = total_rows;
        sqlx::query("ANALYZE flektor_execution_index")
            .execute(storage.pool())
            .await
            .expect("analyze projected rows");
        let mut samples = Vec::with_capacity(5);
        let mut output_bytes = 0;
        let mut output_rows = 0;
        for _ in 0..5 {
            let started = Instant::now();
            let page = provider
                .query(
                    &scope,
                    VisibilityQuery {
                        filter: filter.clone(),
                        order: VisibilityOrder::default(),
                        page_size: 25,
                        cursor: None,
                    },
                )
                .await
                .expect("read bounded visibility page");
            samples.push(started.elapsed().as_micros());
            output_bytes = serde_json::to_vec(&page)
                .expect("serialize bounded response")
                .len();
            output_rows = page.executions.len();
        }
        samples.sort_unstable();
        curve.push((total_rows, samples[2], output_rows, output_bytes));
    }
    let plan: TypesJson<Value> = sqlx::query_scalar(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
         SELECT i.execution_id, i.run_id, i.workflow_id, i.workflow_version,
                i.workflow_digest, i.status, i.source_revision, i.started_at,
                i.updated_at, i.finished_at, i.parent_execution_id, i.parent_run_id,
                i.error_class, i.error_code, i.attributes
         FROM flektor_execution_index AS i
         WHERE i.organization_id = $1 AND i.project_id = $2 AND i.environment = $3
           AND i.status = 'running'
         ORDER BY i.updated_at DESC, i.execution_id ASC, i.run_id ASC
         LIMIT 26",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("explain bounded projection query");
    let plan_text = plan.0.to_string();
    let exact_count = provider
        .count(&scope, VisibilityFilter::default())
        .await
        .expect("count exact cap");
    seed_index_range(&storage, &scope, 10_001, 10_001).await;
    let capped_count = provider
        .count(&scope, VisibilityFilter::default())
        .await
        .expect("count above cap");

    // Assert
    assert!(curve.iter().all(|(_, _, rows, _)| *rows == 25));
    assert!(curve.iter().all(|(_, _, rows, _)| *rows <= 25));
    assert!(
        curve
            .windows(2)
            .all(|pair| pair[0].3.abs_diff(pair[1].3) < 256)
    );
    assert!(!plan_text.contains("\"Node Type\": \"Sort\""));
    assert_eq!(exact_count.count, VISIBILITY_COUNT_CAP);
    assert!(!exact_count.at_least);
    assert_eq!(capped_count.count, VISIBILITY_COUNT_CAP);
    assert!(capped_count.at_least);
    for (total_rows, median_micros, output_rows, response_bytes) in curve {
        eprintln!(
            "VISIBILITY_QUERY_CURVE rows={total_rows} page_rows={output_rows} response_bytes={response_bytes} median_us={median_micros}"
        );
    }
    eprintln!("VISIBILITY_QUERY_PLAN {plan_text}");
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::time::Instant as TimeInstant;
use std::{process::Command, sync::Arc, time::Duration};
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowProgram,
        WorkflowRegistration, WorkflowStatus,
    },
};
use flektor_contracts::ports::{EngineMembershipConfig, ExecutionJournalStore, JobQueue};
use flektor_host::host::HostBuilder;
use flektor_host::host::{FlektorRuntime, QueueBundle};
use flektor_host::storage_postgres_implementation::{
    PostgresJobQueue, PostgresMembership, PostgresMigrator, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_runtime::composition::internal::StartOptions;
use serde_json::{Value, json};
use testcontainers_modules::{postgres::Postgres, testcontainers::ImageExt};

const CHAIN_NODES: usize = 40;
const EXECUTIONS: usize = 1;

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

fn chain_registration(scope: ProductScope) -> WorkflowRegistration {
    let nodes: Vec<Value> = (0..CHAIN_NODES)
        .map(|index| json!({"id": format!("n{index}"), "operation": "mapping"}))
        .collect();
    let edges: Vec<Value> = (1..CHAIN_NODES)
        .map(|index| json!({"from": format!("n{}", index - 1), "to": format!("n{index}")}))
        .collect();
    let document = WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {"id": "claim-renewals", "entry": ["n0"]},
            "nodes": nodes,
            "edges": edges
        })
        .to_string(),
    )
    .expect("valid chain workflow document");
    WorkflowRegistration {
        scope,
        definition_id: "claim-renewals".into(),
        version: Version::init(),
        version_tag: Some("measurement".into()),
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: None,
    }
}

fn runtime(storage: Arc<PostgresStorage>) -> FlektorRuntime {
    let postgres_queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
    let job_queue: Arc<dyn JobQueue> = postgres_queue.clone();
    let host = HostBuilder::in_memory()
        .store(storage.clone())
        .engine_membership_port(Arc::new(
            PostgresMembership::new(storage.as_ref().clone(), EngineMembershipConfig::default())
                .expect("configure PostgreSQL engine membership"),
        ))
        .queue_bundle(QueueBundle::new(job_queue, postgres_queue))
        .resource(Arc::new(storage.readiness_resource()))
        .build()
        .expect("build PostgreSQL-backed Host");
    FlektorRuntime::from_host(host).expect("build PostgreSQL-backed Runtime")
}

fn execution_context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope = scope.clone();
    context.execution.execution = execution.clone();
    context
}

#[tokio::test]
#[ignore = "measurement: requires Docker and FLEKTOR_TEST_SERVICES=1"]
async fn durable_chain_reports_claim_statements_per_activation() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL claim measurement: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL claim measurement: Docker is unavailable");
        return;
    }
    let container = FixturePort::start(
        Postgres::default().with_cmd([
            "postgres",
            "-c",
            "shared_preload_libraries=pg_stat_statements",
            "-c",
            "pg_stat_statements.track=all",
        ]),
        5432,
    )
    .await
    .expect("start PostgreSQL");
    let host = container.get_host().await.expect("PostgreSQL host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("PostgreSQL options");
    let storage = Arc::new(
        PostgresStorage::connect(options, &resolver)
            .await
            .expect("connect PostgreSQL"),
    );
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL migrations");
    sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        .execute(storage.pool())
        .await
        .expect("enable pg_stat_statements");

    let scope = ProductScope::default();
    let mut runtime = runtime(Arc::clone(&storage));
    runtime
        .register_workflow(chain_registration(scope.clone()))
        .await
        .expect("register chain workflow");
    runtime.serve().expect("serve Runtime");
    sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(storage.pool())
        .await
        .expect("reset statement statistics");

    // Act
    let started = TimeInstant::now();
    let mut executions = Vec::new();
    for index in 0..EXECUTIONS {
        let execution =
            ExecutionRef::new(format!("claim-renewals-{index}"), "run-0").expect("execution");
        runtime
            .start_durable_with_options(
                "claim-renewals",
                json!({}),
                json!({}),
                StartOptions {
                    execution: Some(execution.clone()),
                    metadata: ExecutionContext {
                        scope: scope.clone(),
                        namespace: "local".into(),
                        environment: "local".into(),
                        ..ExecutionContext::default()
                    },
                    ..StartOptions::default()
                },
            )
            .await
            .expect("start chain execution");
        executions.push(execution);
    }
    let mut final_revisions = Vec::new();
    for execution in &executions {
        let view = TimeTimeout(Duration::from_secs(90), async {
            let started = TimeInstant::now();
            let mut last_revision = 0;
            loop {
                if let Some(view) = storage
                    .load(&execution_context(&scope, execution), execution)
                    .await
                    .expect("load execution")
                {
                    if view.revision != last_revision {
                        last_revision = view.revision;
                        eprintln!(
                            "progress t={:?} revision={}",
                            started.elapsed(),
                            view.revision
                        );
                    }
                    if view.status == WorkflowStatus::Succeeded {
                        break view;
                    }
                }
                TimeSleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        let Ok(view) = view else {
            let last = storage
                .load(&execution_context(&scope, execution), execution)
                .await
                .expect("load stalled execution")
                .expect("stalled execution exists");
            let statuses: Vec<String> = last
                .nodes
                .iter()
                .filter(|(_, node)| format!("{:?}", node.status) != "Pending")
                .map(|(name, node)| format!("{name}:{:?}", node.status))
                .take(6)
                .collect();
            panic!(
                "chain execution stalled: status={:?} revision={} timeline={} active_nodes={statuses:?}",
                last.status,
                last.revision,
                last.timeline.len()
            );
        };
        final_revisions.push(view.revision);
    }
    let elapsed = started.elapsed();

    // Assert and report
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT query, calls FROM pg_stat_statements
         WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
           AND (query ILIKE '%flektor_node_claims%' OR query ILIKE '%flektor_execution_events%'
                OR query ILIKE 'UPDATE flektor_executions%')
         ORDER BY calls DESC",
    )
    .fetch_all(storage.pool())
    .await
    .expect("read statement statistics");
    let statements: Vec<Value> = rows
        .iter()
        .map(|(query, calls)| {
            json!({
                "query": query.split_whitespace().collect::<Vec<_>>().join(" "),
                "callsPerExecution": *calls as f64 / EXECUTIONS as f64
            })
        })
        .collect();
    println!(
        "{}",
        json!({
            "lane": "durable_chain_claims",
            "nodes": CHAIN_NODES,
            "executions": EXECUTIONS,
            "finalRevisions": final_revisions,
            "elapsedMillisPerExecution": elapsed.as_secs_f64() * 1_000.0 / EXECUTIONS as f64,
            "statements": statements
        })
    );
    assert_eq!(final_revisions.len(), EXECUTIONS);
}

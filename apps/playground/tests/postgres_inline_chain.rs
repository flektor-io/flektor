#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::BTreeMap;
use std::env::var as EnvVar;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use flektor_contracts::domain::context::{
    ExecutionContext, ExecutionRef, NodeContext, ProductScope,
};
use flektor_contracts::domain::state::ExecutionView;
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowProgram,
    WorkflowRegistration, WorkflowStatus,
};
use flektor_contracts::ports::{EngineMembershipConfig, ExecutionJournalStore};
use flektor_host::host::{FlektorRuntime, HostBuilder, QueueBundle};
use flektor_host::storage_postgres_implementation::{
    PostgresJobQueue, PostgresMembership, PostgresMigrator, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_runtime::composition::internal::{
    ControlScope, ExecutionControlRequest, RemoteControlAction, StartOptions,
};
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use testcontainers_modules::postgres::Postgres;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

const MAPPING_COUNT: usize = 12;

/// Whether the sibling at an index needs its own activation.
type SeparateSibling = fn(usize) -> bool;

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

fn runtime(storage: &Arc<PostgresStorage>, inline_chain_limit: usize) -> FlektorRuntime {
    let queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
    let host = HostBuilder::in_memory()
        .store(storage.clone())
        .engine_membership_port(Arc::new(
            PostgresMembership::new(storage.as_ref().clone(), EngineMembershipConfig::default())
                .expect("configure PostgreSQL engine membership"),
        ))
        .queue_bundle(QueueBundle::new(queue.clone(), queue))
        .resource(Arc::new(storage.readiness_resource()))
        .inline_chain_limit(inline_chain_limit)
        .build()
        .expect("build PostgreSQL-backed Host");
    FlektorRuntime::from_host(host).expect("build PostgreSQL-backed Runtime")
}

fn registration(
    scope: ProductScope,
    definition_id: &str,
    mapping_count: usize,
) -> WorkflowRegistration {
    let mut nodes = Vec::new();
    for index in 0..mapping_count {
        let input = if index == 0 {
            json!({"payload": "chain"})
        } else {
            json!({"payload": format!("@node.node-{:03}.output.payload", index - 1)})
        };
        nodes.push(json!({
            "id": format!("node-{index:03}"),
            "operation": "mapping",
            "input": input
        }));
    }
    nodes.push(json!({
        "id": "finish",
        "operation": "end",
        "input": {"payload": format!("@node.node-{:03}.output.payload", mapping_count - 1)}
    }));
    let edges = (0..mapping_count)
        .map(|index| {
            let next = if index + 1 == mapping_count {
                "finish".to_owned()
            } else {
                format!("node-{:03}", index + 1)
            };
            json!({"from": format!("node-{index:03}"), "to": next})
        })
        .collect::<Vec<_>>();
    let document = WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {"id": definition_id, "entry": ["node-000"]},
            "nodes": nodes,
            "edges": edges
        })
        .to_string(),
    )
    .expect("valid workflow document");
    WorkflowRegistration {
        scope,
        definition_id: definition_id.into(),
        version: Version::init(),
        version_tag: Some("test".into()),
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

async fn run_chain(
    storage: &Arc<PostgresStorage>,
    inline_chain_limit: usize,
    registration: WorkflowRegistration,
) -> (ExecutionView, Vec<Value>, Duration) {
    let scope = ProductScope::default();
    let definition_id = registration.definition_id.clone();
    let definition_id = definition_id.as_str();
    let mut runtime = runtime(storage, inline_chain_limit);
    runtime
        .register_workflow(registration)
        .await
        .expect("register chain workflow");
    runtime.serve().expect("serve the Host");
    let execution = ExecutionRef::new(
        format!("{definition_id}-{}", Utc::now().timestamp_micros()),
        "run-0",
    )
    .expect("execution reference");
    let started = Instant::now();
    runtime
        .start_durable_with_options(
            definition_id,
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
        .expect("start the chain execution");
    let mut context = NodeContext::new();
    context.execution.scope = scope;
    context.execution.execution = execution.clone();
    let view = TimeTimeout(Duration::from_secs(30), async {
        loop {
            if let Some(view) = storage
                .load(&context, &execution)
                .await
                .expect("load the execution")
                && view.status == WorkflowStatus::Succeeded
            {
                break view;
            }
            TimeSleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the chain execution did not succeed");
    let elapsed = started.elapsed();
    let events = runtime
        .replay_execution(&execution)
        .await
        .expect("replay the execution events")
        .into_iter()
        .map(|event| {
            let mut value = serde_json::to_value(event).expect("serialize the replayed event");
            strip_volatile(&mut value);
            let normalized = value
                .to_string()
                .replace(execution.execution_id.as_str(), "EXECUTION")
                .replace(definition_id, "DEFINITION");
            serde_json::from_str(&normalized).expect("normalized replayed event")
        })
        .collect();
    runtime
        .shutdown(Duration::from_secs(10))
        .await
        .expect("stop the Host");
    (view, events, elapsed)
}

async fn fences(storage: &PostgresStorage, view: &ExecutionView) -> i64 {
    sqlx::query_scalar(
        "SELECT next_fence FROM flektor_execution_fence_counters
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(view.execution.execution_id.as_str())
    .bind(view.execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read the claim fence counter")
}

async fn journal(storage: &PostgresStorage, view: &ExecutionView) -> Vec<(i64, i64, Value)> {
    let rows: Vec<(i64, i64, Value)> = sqlx::query_as(
        "SELECT sequence, revision, event_json FROM flektor_execution_events
         WHERE execution_id = $1 AND run_id = $2 ORDER BY sequence",
    )
    .bind(view.execution.execution_id.as_str())
    .bind(view.execution.run_id.as_str())
    .fetch_all(storage.pool())
    .await
    .expect("read the journal rows");
    rows.into_iter()
        .map(|(sequence, revision, mut event)| {
            if let Value::Object(map) = &mut event {
                for key in ["definition", "definition_hash", "target", "program", "pins"] {
                    map.remove(key);
                }
            }
            strip_volatile(&mut event);
            let normalized = event
                .to_string()
                .replace(view.execution.execution_id.as_str(), "EXECUTION")
                .replace("inline-chain-off", "DEFINITION")
                .replace("inline-chain-on", "DEFINITION");
            let event = serde_json::from_str(&normalized).expect("normalized journal event");
            (sequence, revision, event)
        })
        .collect()
}

fn strip_volatile(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|key, _| {
                let lower = key.to_ascii_lowercase();
                !(lower == "now"
                    || lower.contains("digest")
                    || lower.contains("hash")
                    || lower == "pins"
                    || lower == "program"
                    || lower == "workflow_revision"
                    || lower.contains("seed")
                    || lower.contains("time")
                    || lower.ends_with("at")
                    || lower.contains("id")
                    || lower.contains("duration")
                    || lower.contains("owner")
                    || lower.contains("token")
                    || lower.contains("lease"))
            });
            map.values_mut().for_each(strip_volatile);
        }
        Value::Array(items) => items.iter_mut().for_each(strip_volatile),
        _ => {}
    }
}

fn first_difference(left: &Value, right: &Value, path: &str) -> Option<String> {
    match (left, right) {
        (Value::Object(a), Value::Object(b)) => {
            for key in a.keys().chain(b.keys()) {
                let child = format!("{path}/{key}");
                match (a.get(key), b.get(key)) {
                    (Some(x), Some(y)) => {
                        if let Some(found) = first_difference(x, y, &child) {
                            return Some(found);
                        }
                    }
                    _ => return Some(format!("{child} present on one side only")),
                }
            }
            None
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => a
            .iter()
            .zip(b)
            .enumerate()
            .find_map(|(index, (x, y))| first_difference(x, y, &format!("{path}/{index}"))),
        _ if left == right => None,
        _ => Some(format!("{path}: {left} != {right}")),
    }
}

#[tokio::test]
async fn an_inline_chain_commits_the_same_final_view_as_separate_activations() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL inline chain: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL inline chain: Docker is unavailable");
        return;
    }
    // Arrange
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = postgres.get_host().await.expect("PostgreSQL host");
    let port = postgres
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

    // Act
    let (separate, separate_replay, _) = Box::pin(run_chain(
        &storage,
        0,
        registration(ProductScope::default(), "inline-chain-off", MAPPING_COUNT),
    ))
    .await;
    let (chained, chained_replay, _) = Box::pin(run_chain(
        &storage,
        32,
        registration(ProductScope::default(), "inline-chain-on", MAPPING_COUNT),
    ))
    .await;

    // Assert
    let mut separate_json = serde_json::to_value(&separate).expect("serialize the separate view");
    let mut chained_json = serde_json::to_value(&chained).expect("serialize the chained view");
    for view in [&mut separate_json, &mut chained_json] {
        if let Value::Object(map) = view {
            for key in ["definition", "definition_hash", "target", "program", "pins"] {
                map.remove(key);
            }
        }
        strip_volatile(view);
    }
    let separate_fences = fences(&storage, &separate).await;
    let chained_fences = fences(&storage, &chained).await;
    assert!(separate_fences > i64::try_from(MAPPING_COUNT).expect("count"));
    assert!(
        chained_fences < separate_fences,
        "the chain must take fewer claims than separate activations"
    );
    let separate_journal = journal(&storage, &separate).await;
    let chained_journal = journal(&storage, &chained).await;
    assert_eq!(separate_journal.len(), chained_journal.len());
    for (left, right) in separate_journal.iter().zip(&chained_journal) {
        assert_eq!(left.0, right.0);
        assert_eq!(left.1, right.1);
        assert_eq!(
            first_difference(&left.2, &right.2, "/event"),
            None,
            "journal row {} differs",
            left.0
        );
    }
    assert!(!separate_replay.is_empty());
    assert_eq!(
        first_difference(
            &Value::Array(separate_replay),
            &Value::Array(chained_replay),
            "/replay"
        ),
        None,
        "the replayed events differ"
    );
    assert_eq!(separate.revision, chained.revision);
    assert_eq!(separate.status, chained.status);
    assert_eq!(
        first_difference(&separate_json, &chained_json, ""),
        None,
        "the stored views differ"
    );
    let claims_after_chain: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM flektor_node_claims")
        .fetch_one(storage.pool())
        .await
        .expect("count node claims");
    assert_eq!(claims_after_chain, 0);
}

#[tokio::test]
async fn cancelling_while_a_chain_runs_still_reaches_a_terminal_state_without_stuck_claims() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL inline chain cancellation: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL inline chain cancellation: Docker is unavailable");
        return;
    }
    // Arrange
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = postgres.get_host().await.expect("PostgreSQL host");
    let port = postgres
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
    let scope = ProductScope::default();
    let mut runtime = runtime(&storage, 32);
    runtime
        .register_workflow(registration(scope.clone(), "inline-chain-cancel", 60))
        .await
        .expect("register chain workflow");
    runtime.serve().expect("serve the Host");
    let execution = ExecutionRef::new("inline-chain-cancel-run", "run-0").expect("reference");
    runtime
        .start_durable_with_options(
            "inline-chain-cancel",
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
        .expect("start the chain execution");
    let mut context = NodeContext::new();
    context.execution.scope = scope;
    context.execution.execution = execution.clone();

    // Act
    for attempt in 0..50 {
        let current = storage
            .load(&context, &execution)
            .await
            .expect("load the execution")
            .expect("execution exists");
        if current.status.is_terminal() {
            break;
        }
        let cancelled = runtime
            .control_execution(ExecutionControlRequest {
                scope: ControlScope {
                    organization: "test-org".into(),
                    namespace: "local".into(),
                    environment: "local".into(),
                },
                execution: execution.clone(),
                command_id: format!("inline-chain-cancel-{attempt}"),
                expected_revision: current.revision,
                reason: "cancel while a chain runs".into(),
                action: RemoteControlAction::Cancel,
            })
            .await;
        if cancelled.is_ok() {
            break;
        }
    }
    let view = TimeTimeout(Duration::from_secs(30), async {
        loop {
            if let Some(view) = storage
                .load(&context, &execution)
                .await
                .expect("load the execution")
                && view.status.is_terminal()
            {
                break view;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cancelled chain execution never reached a terminal state");

    // Assert
    assert!(matches!(
        view.status,
        WorkflowStatus::Cancelled | WorkflowStatus::Succeeded
    ));
    let claims = TimeTimeout(Duration::from_secs(10), async {
        loop {
            let claims: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM flektor_node_claims")
                .fetch_one(storage.pool())
                .await
                .expect("count node claims");
            if claims == 0 {
                break claims;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        claims,
        Ok(0),
        "node claims were not released after the terminal commit"
    );
    let pending = TimeTimeout(Duration::from_secs(10), async {
        loop {
            let pending: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM flektor_internal_job_outbox WHERE acknowledged_at IS NULL",
            )
            .fetch_one(storage.pool())
            .await
            .expect("count pending jobs");
            if pending == 0 {
                break pending;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(pending, Ok(0), "queued jobs were never acknowledged");
}

fn fan_out_registration(
    scope: ProductScope,
    definition_id: &str,
    width: usize,
    separate: impl Fn(usize) -> bool,
) -> WorkflowRegistration {
    let mut nodes =
        vec![json!({"id": "head", "operation": "mapping", "input": {"payload": "fan"}})];
    let mut edges = Vec::new();
    for index in 0..width {
        let id = format!("leaf-{index:03}");
        let mut leaf = json!({
            "id": id,
            "operation": "mapping",
            "input": {"payload": "@node.head.output.payload"}
        });
        if separate(index) {
            leaf["policies"] = json!({"retries": {"max_attempts": 2, "backoff_ms": 1}});
        }
        nodes.push(leaf);
        edges.push(json!({"from": "head", "to": id}));
        edges.push(json!({"from": id, "to": "join"}));
    }
    nodes.push(json!({"id": "join", "operation": "end", "input": {"payload": "joined"}}));
    let document = WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {"id": definition_id, "entry": ["head"]},
            "nodes": nodes,
            "edges": edges
        })
        .to_string(),
    )
    .expect("valid fan-out workflow document");
    WorkflowRegistration {
        scope,
        definition_id: definition_id.into(),
        version: Version::init(),
        version_tag: Some("test".into()),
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

/// Siblings that a chain may run, mixed with siblings that need their own activation, for chains
/// that are disabled, stop between siblings, and reach the maximum length.
#[tokio::test]
async fn chained_siblings_run_once_and_finish_like_separate_activations() {
    const WIDTH: usize = 12;
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL chained siblings: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    // Arrange
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = postgres.get_host().await.expect("PostgreSQL host");
    let port = postgres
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
    let shapes: [(&str, SeparateSibling); 3] = [
        ("all", |_| false),
        ("first-separate", |index| index == 0),
        ("alternate", |index| index % 2 == 1),
    ];

    for (shape, separate) in shapes {
        let mut baseline = None;
        for limit in [0, 2, 5, 33] {
            // Act
            let definition_id = format!("siblings-{shape}-{limit}");
            let registration =
                fan_out_registration(ProductScope::default(), &definition_id, WIDTH, separate);
            let (view, _, _) = Box::pin(run_chain(&storage, limit, registration)).await;
            let mut finished: Vec<String> = sqlx::query_scalar(
                "SELECT transition_id FROM flektor_execution_events WHERE execution_id = $1",
            )
            .bind(view.execution.execution_id.as_str())
            .fetch_all(storage.pool())
            .await
            .expect("read the transitions");
            let events = finished.len();
            finished.sort_unstable();
            finished.dedup();

            // Assert
            let case = format!("{shape} {limit}");
            let nodes = view
                .nodes
                .iter()
                .map(|(id, node)| {
                    (
                        id.to_string(),
                        node.status,
                        node.attempts,
                        serde_json::to_value(&node.output).expect("node output"),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(nodes.len(), WIDTH + 2, "{case}");
            assert_eq!(finished.len(), events, "{case}: a transition is repeated");
            assert!(view.pending_invocations.is_empty(), "{case}");
            let outcome = (view.revision, events, nodes);
            match &baseline {
                None => baseline = Some(outcome),
                Some(baseline) => assert_eq!(&outcome, baseline, "{case}"),
            }
        }
    }
    let claims: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM flektor_node_claims")
        .fetch_one(storage.pool())
        .await
        .expect("count node claims");
    assert_eq!(claims, 0);
}

/// Measurement lane for PERF-16: time of a fan-out of 100 siblings, run with `--ignored`.
#[tokio::test]
#[ignore = "measurement lane, run explicitly with FLEKTOR_TEST_SERVICES=1"]
async fn measure_chained_siblings() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL chained siblings: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = postgres.get_host().await.expect("PostgreSQL host");
    let port = postgres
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
    for hosts in [1, 3] {
        let mut millis = BTreeMap::<usize, Vec<f64>>::new();
        let mut claims = BTreeMap::<usize, Vec<i64>>::new();
        for run in 0..12 {
            // Every run stops its Hosts, and each limit goes first in half of the runs.
            for limit in if run % 2 == 0 { [0, 33] } else { [33, 0] } {
                let mut others = (1..hosts)
                    .map(|_| runtime(&storage, limit))
                    .collect::<Vec<_>>();
                for other in &mut others {
                    other.serve().expect("serve another Host");
                }
                let definition_id = format!("measured-siblings-{hosts}-{limit}-{run}");
                let registration =
                    fan_out_registration(ProductScope::default(), &definition_id, 100, |_| false);
                let (view, _, elapsed) = Box::pin(run_chain(&storage, limit, registration)).await;
                for mut other in others {
                    other
                        .shutdown(Duration::from_secs(10))
                        .await
                        .expect("stop another Host");
                }
                let claimed = fences(&storage, &view).await - 1;
                claims.entry(limit).or_default().push(claimed);
                millis
                    .entry(limit)
                    .or_default()
                    .push(elapsed.as_secs_f64() * 1e3);
            }
        }
        for (limit, mut millis) in millis {
            millis.sort_by(f64::total_cmp);
            eprintln!(
                "MEASURE siblings hosts={hosts} limit={limit} median_ms={:.1} min_ms={:.1} \
                 max_ms={:.1} claims={:?}",
                millis[millis.len() / 2],
                millis[0],
                millis[millis.len() - 1],
                claims[&limit]
            );
        }
    }
}

/// Measurement lane for PERF-25 WP1: bytes held by one fan-out with a join, run with `--ignored`.
#[tokio::test]
#[ignore = "measurement lane, run explicitly with FLEKTOR_TEST_SERVICES=1"]
async fn storage_bytes_of_a_fan_out_with_a_join() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL fan-out measurement: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = postgres.get_host().await.expect("PostgreSQL host");
    let port = postgres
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
    for width in [8_usize, 32] {
        let definition_id = format!("fan-out-{width}");
        let scope = ProductScope::default();
        let mut runtime = runtime(&storage, 0);
        runtime
            .register_workflow(fan_out_registration(
                scope.clone(),
                &definition_id,
                width,
                |_| false,
            ))
            .await
            .expect("register fan-out workflow");
        runtime.serve().expect("serve the Host");
        let execution = ExecutionRef::new(format!("{definition_id}-run"), "run-0").expect("ref");
        runtime
            .start_durable_with_options(
                &definition_id,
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
            .expect("start the fan-out execution");
        let mut context = NodeContext::new();
        context.execution.scope = scope;
        context.execution.execution = execution.clone();
        let view = TimeTimeout(Duration::from_secs(60), async {
            loop {
                if let Some(view) = storage
                    .load(&context, &execution)
                    .await
                    .expect("load the execution")
                    && view.status.is_terminal()
                {
                    break view;
                }
                TimeSleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the fan-out execution never finished");
        let (events, journal_bytes): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), COALESCE(SUM(pg_column_size(event_json)), 0)::bigint
             FROM flektor_execution_events WHERE execution_id = $1",
        )
        .bind(execution.execution_id.as_str())
        .fetch_one(storage.pool())
        .await
        .expect("measure the journal");
        let view_bytes: i64 = sqlx::query_scalar(
            "SELECT pg_column_size(view_json)::bigint FROM flektor_executions WHERE execution_id = $1",
        )
        .bind(execution.execution_id.as_str())
        .fetch_one(storage.pool())
        .await
        .expect("measure the view");
        eprintln!(
            "MEASURE fan_out width={width} status={:?} revision={} events={events} journal_bytes={journal_bytes} view_bytes={view_bytes}",
            view.status, view.revision
        );
        drop(runtime);
    }
}

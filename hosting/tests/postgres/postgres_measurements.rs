#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::consts::ARCH as EnvConstsARCH;
use std::env::consts::OS as EnvConstsOS;
use std::env::var as EnvVar;
use std::hint::black_box;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::DefinitionHash;
use flektor_contracts::domain::context::{
    ExecutionRef, InvocationId, NodeContext, ProductScope, TransitionId,
};
use flektor_contracts::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
use flektor_contracts::domain::state::{
    AttemptRecord, ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    FencingToken, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, NodeState, TimelineEntry,
};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    AttemptStatus, EventKind, NodeStatus, Workflow, WorkflowDocument, WorkflowStatus,
};
use flektor_contracts::ports::{
    Effects, ExecutionClaimsAndGatesStore, ExecutionJournalStore, ExecutionRetentionStore,
    NodeClaimRequest, PurgeScope, StartRequest, TransitionDelta,
};
use flektor_host::storage_postgres_implementation::{
    PostgresJobOutbox, PostgresMigrator, PostgresOptions, PostgresStorage, PostgresTls,
    PostgresVisibilityIndexer, TlsMode, VisibilityAttribute, VisibilityAttributeType,
    VisibilityOptions, VisibilitySchema,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::types::Json;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};

struct TestSecretResolver(String);

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/perf00-dsn" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown benchmark database handle",
            ));
        }
        Ok(self.0.as_bytes().to_vec())
    }
}

async fn start_storage() -> (ContainerAsync<Postgres>, PostgresStorage) {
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
    .expect("start PostgreSQL benchmark service");
    let host = container.get_host().await.expect("PostgreSQL host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/perf00-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("benchmark TLS options");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect benchmark PostgreSQL");
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL migrations");
    sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        .execute(storage.pool())
        .await
        .expect("enable pg_stat_statements");
    (container, storage)
}

fn scope() -> ProductScope {
    ProductScope::new("perf00", "measurements", "integration").expect("benchmark scope")
}

fn execution_view(execution: &ExecutionRef, scope: &ProductScope) -> ExecutionView {
    let snapshot = FeatureDecisionSnapshot::empty();
    let mut view: ExecutionView = serde_json::from_value(json!({
        "schema_version": NORMALIZED_SCHEMA_VERSION,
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
            "namespace": "perf00",
            "environment": "integration",
            "workflowId": "perf00-measurements",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("benchmark execution view");
    view.definition = Arc::new(WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "perf00-measurements".into(),
            ..Workflow::default()
        },
        Vec::new(),
    ));
    view.metadata.execution = view.execution.clone();
    view.metadata.scope = scope.clone();
    view.metadata.now = Some(Utc::now());
    view
}

fn test_context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope = scope.clone();
    context.execution.execution = execution.clone();
    context.execution.namespace = "perf00".into();
    context.execution.environment = "integration".into();
    context
}

fn digest(lane: &str, size: usize) -> String {
    format!(
        "sha256:{}",
        hex::encode(Sha256::digest(
            format!("postgres-storage-perf00-v1:{lane}:{size}").as_bytes()
        ))
    )
}

fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
    samples.sort_unstable();
    samples[((samples.len() - 1) * percentile).div_ceil(100)]
}

fn selected(lane: &str, size: usize) -> bool {
    let selected_lane = EnvVar("FLEKTOR_BENCH_LANE").ok();
    let selected_size = EnvVar("FLEKTOR_BENCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok());
    selected_lane.as_deref().is_none_or(|value| value == lane)
        && selected_size.is_none_or(|value| value == size)
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn measurement_record(mut measurement: Value) -> Value {
    if measurement.get("payloadBytes").is_none() {
        measurement["payloadBytes"] = json!(0);
    }
    if measurement.get("outputBytes").is_none() {
        measurement["outputBytes"] = json!(0);
    }
    measurement["cacheState"] =
        json!("local PostgreSQL testcontainer; fixture rows prepared before each timed operation");
    measurement["boundary"] = json!("in-process PostgreSQL storage adapter");
    measurement["providerIncluded"] = json!(false);
    measurement["startupIncluded"] = json!(false);
    json!({
        "schemaVersion": 3,
        "benchmark": "postgres-measurements",
        "workloadRevision": "postgres-storage-perf00-v1",
        "profile": "release",
        "featureSet": "postgres-integration",
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| {
            value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)
        }),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"])
                .is_some_and(|status| !status.is_empty())
        },
        "platform": {"os": EnvConstsOS, "arch": EnvConstsARCH},
        "digest": measurement["digest"],
        "boundary": "in-process PostgreSQL storage adapter with local testcontainer",
        "providerIncluded": false,
        "startupIncluded": false,
        "measurements": [measurement]
    })
}

async fn record_commit(
    storage: &PostgresStorage,
    context: &NodeContext,
    before: &ExecutionView,
    transition_id: &str,
    attribute: Option<Value>,
) -> ExecutionView {
    let mut after = before.clone();
    after.revision = after.revision.saturating_add(1);
    let now = Utc::now();
    after.metadata.now = Some(now);
    if let Some(attribute) = attribute {
        after
            .metadata
            .visibility_attributes
            .insert("tenant".into(), attribute);
    }
    let entry = TimelineEntry {
        kind: EventKind::NodeStarted,
        node_id: "benchmark-node".into(),
        at: now,
        ..TimelineEntry::default()
    };
    after.timeline_mut().push(entry);
    let delta = TransitionDelta::from_transition(
        before,
        &after,
        transition_id,
        before.execution.clone(),
        None,
        None,
        None,
    )
    .expect("benchmark commit delta");
    storage
        .commit_delta(context, delta, Effects::default())
        .await
        .expect("commit benchmark transition");
    after
}

async fn commit_bytes_lane(storage: &PostgresStorage, size: usize) -> Value {
    let scope = scope();
    let execution = ExecutionRef::new(format!("perf00-commit-bytes-{size}"), "run-0")
        .expect("execution identity");
    let context = test_context(&scope, &execution);
    let mut view = execution_view(&execution, &scope);
    storage
        .start(&context, StartRequest::new(view.clone(), Vec::new()))
        .await
        .expect("start commit-bytes execution");
    let definition_before: Value = sqlx::query_scalar(
        "SELECT definition_json FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read registered definition");
    let mut samples = Vec::with_capacity(size);
    let started = Instant::now();
    for index in 0..size {
        let commit_started = Instant::now();
        view = record_commit(
            storage,
            &context,
            &view,
            &format!("commit-bytes-{index}"),
            None,
        )
        .await;
        assert_eq!(view.revision, (index + 2) as i64);
        assert_eq!(view.timeline.len(), index + 1);
        samples.push(commit_started.elapsed().as_nanos());
    }
    let elapsed = started.elapsed().as_nanos();
    let view_bytes: i64 = sqlx::query_scalar(
        "SELECT pg_column_size(view_json)::BIGINT FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read stored view size");
    let event_bytes: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(pg_column_size(event_json)), 0)
         FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read stored event sizes");
    let event_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_events
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count stored events");
    let definition_after: Value = sqlx::query_scalar(
        "SELECT definition_json FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read definition after ordinary commits");
    let events_with_before: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_events
         WHERE execution_id = $1 AND run_id = $2 AND event_json ? 'before'",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count events persisting a before view");
    assert_eq!(event_count, size as i64 + 1);
    assert_eq!(definition_after, definition_before);
    assert_eq!(events_with_before, 0);
    let p50_nanos = percentile(&mut samples, 50);
    let p95_nanos = percentile(&mut samples, 95);
    let p99_nanos = percentile(&mut samples, 99);
    let sampled_elapsed_nanos = samples.iter().copied().sum::<u128>();
    json!({
        "lane": "commit_bytes",
        "size": size,
        "sizeUnit": "commits",
        "p50Nanos": p50_nanos,
        "p95Nanos": p95_nanos,
        "p99Nanos": p99_nanos,
        "throughputCallsPerSecond": if sampled_elapsed_nanos == 0 { Value::Null } else { json!(size as f64 / (sampled_elapsed_nanos as f64 / 1_000_000_000.0)) },
        "elapsedNanosPerCommit": elapsed / size as u128,
        "viewJsonBytes": view_bytes,
        "eventJsonBytes": event_bytes,
        "outputBytes": view_bytes + event_bytes,
        "expected": {"commits": size, "storedEvents": size + 1},
        "warmupIterations": 0,
        "measuredIterations": size,
        "digest": digest("commit_bytes", size)
    })
}

#[derive(Clone, Copy)]
struct ShapeVariant {
    name: &'static str,
    fenced: bool,
    visibility: bool,
}

async fn commit_shape_lane(storage: &PostgresStorage, size: usize, variant: ShapeVariant) -> Value {
    let scope = ProductScope::new(
        format!("perf18-{}-{size}", variant.name.replace('_', "-")),
        "measurements",
        "integration",
    )
    .expect("shape scope");
    if variant.visibility {
        let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
            .expect("visibility options");
        indexer
            .set_scope_enabled(&scope, true, Utc::now())
            .await
            .expect("enable visibility for benchmark scope");
        indexer
            .register_schema(
                &scope,
                "perf00-measurements",
                &VisibilitySchema {
                    version: 1,
                    attributes: vec![VisibilityAttribute {
                        name: "tenant".into(),
                        value_type: VisibilityAttributeType::Keyword,
                    }],
                },
                Utc::now(),
            )
            .await
            .expect("register one visibility attribute");
    }
    let execution = ExecutionRef::new(format!("perf18-shape-{}-{size}", variant.name), "run-0")
        .expect("execution identity");
    let context = test_context(&scope, &execution);
    let mut view = execution_view(&execution, &scope);
    if variant.fenced {
        view.pending_invocations
            .insert("benchmark-node".into(), "shape-invocation".into());
    }
    storage
        .start(&context, StartRequest::new(view.clone(), Vec::new()))
        .await
        .expect("start shape execution");
    let claim = if variant.fenced {
        Some(
            storage
                .claim(
                    &context,
                    NodeClaimRequest {
                        execution: execution.clone(),
                        node: "benchmark-node".into(),
                        invocation_id: "shape-invocation".into(),
                        generation: 1,
                        owner_id: "shape-host".into(),
                        engine_instance_id: None,
                        engine_epoch: None,
                        fencing_token: None,
                        now: Utc::now(),
                        lease_duration: Duration::from_secs(300),
                    },
                )
                .await
                .expect("claim for the fenced lane")
                .expect("claim owned"),
        )
    } else {
        None
    };
    sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(storage.pool())
        .await
        .expect("reset statement statistics");
    let wal_start: String = sqlx::query_scalar("SELECT pg_current_wal_lsn()::text")
        .fetch_one(storage.pool())
        .await
        .expect("read starting WAL position");
    let started = Instant::now();
    for index in 0..size {
        let mut after = view.clone();
        after.revision = after.revision.saturating_add(1);
        let now = Utc::now();
        after.metadata.now = Some(now);
        if variant.visibility {
            after
                .metadata
                .visibility_attributes
                .insert("tenant".into(), json!(format!("tenant-{}", index % 4)));
        }
        after.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeStarted,
            node_id: "benchmark-node".into(),
            at: now,
            ..TimelineEntry::default()
        });
        let mut delta = TransitionDelta::from_transition(
            &view,
            &after,
            format!("shape-{}-{index}", variant.name),
            view.execution.clone(),
            claim.as_ref().map(|claim| claim.invocation_id.clone()),
            claim
                .as_ref()
                .map(|claim| FencingToken(claim.fencing_token.0)),
            None,
        )
        .expect("shape commit delta");
        if claim.is_some() {
            delta.claim_owner_id = Some("shape-host".into());
        }
        storage
            .commit_delta(&context, delta, Effects::default())
            .await
            .expect("commit shape transition");
        view = after;
    }
    let elapsed = started.elapsed().as_nanos();
    let wal_bytes: i64 =
        sqlx::query_scalar("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::BIGINT")
            .bind(&wal_start)
            .fetch_one(storage.pool())
            .await
            .expect("read WAL bytes");
    let rows: Vec<(String, i64, f64)> = sqlx::query_as(
        "SELECT query, calls,
                COALESCE(to_jsonb(s)->>'total_exec_time', to_jsonb(s)->>'total_time')::float8
         FROM pg_stat_statements s
         WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
           AND query NOT LIKE '%pg_stat_statements%' AND query NOT LIKE '%pg_current_wal_lsn%'
         ORDER BY calls DESC, query",
    )
    .fetch_all(storage.pool())
    .await
    .expect("read statement statistics");
    let server_version: String = sqlx::query_scalar("SHOW server_version")
        .fetch_one(storage.pool())
        .await
        .expect("read server version");
    let total_calls: i64 = rows.iter().map(|(_, calls, _)| *calls).sum();
    let statements: Vec<Value> = rows
        .iter()
        .map(|(query, calls, total_ms)| {
            json!({
                "query": query.split_whitespace().collect::<Vec<_>>().join(" "),
                "callsPerTransition": *calls as f64 / size as f64,
                "totalMillisPerTransition": total_ms / size as f64
            })
        })
        .collect();
    let view_bytes: i64 = sqlx::query_scalar(
        "SELECT pg_column_size(view_json)::BIGINT FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read stored view size");
    let event_bytes: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(pg_column_size(event_json)), 0)::BIGINT
         FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read stored event sizes");
    json!({
        "lane": "commit_shape",
        "variant": variant.name,
        "fenced": variant.fenced,
        "visibilityAttribute": variant.visibility,
        "size": size,
        "sizeUnit": "commits",
        "statementsPerTransition": total_calls as f64 / size as f64,
        "statements": statements,
        "serverVersion": server_version,
        "walBytesPerTransition": wal_bytes as f64 / size as f64,
        "viewJsonBytes": view_bytes,
        "eventJsonBytesTotal": event_bytes,
        "eventJsonBytesPerTransition": event_bytes as f64 / (size as f64 + 1.0),
        "elapsedNanosPerCommit": elapsed / size as u128,
        "expected": {"commits": size},
        "warmupIterations": 0,
        "measuredIterations": size,
        "digest": digest(&format!("commit_shape_{}", variant.name), size)
    })
}

async fn failed_attempt_input_lane(
    storage: &PostgresStorage,
    input_bytes: usize,
    capture_input: bool,
) -> Value {
    let scope = scope();
    let mode = if capture_input { "captured" } else { "omitted" };
    let execution = ExecutionRef::new(format!("dbg00-failed-input-{mode}-{input_bytes}"), "run-0")
        .expect("execution identity");
    let context = test_context(&scope, &execution);
    let view = execution_view(&execution, &scope);
    storage
        .start(&context, StartRequest::new(view.clone(), Vec::new()))
        .await
        .expect("start failed-attempt measurement execution");

    let now = Utc::now();
    let failure = NodeFailure::new(
        ErrorCode::NodeFailed,
        "benchmark node failed",
        FailureBehavior::Fail,
    );
    let input = capture_input.then(|| {
        let mut input = serde_json::Map::new();
        input.insert("payload".into(), json!("x".repeat(input_bytes)));
        input
    });
    let input_json_bytes = input
        .as_ref()
        .map(|value| {
            serde_json::to_vec(value)
                .expect("serialize captured input")
                .len()
        })
        .unwrap_or_default();
    let attempt = AttemptRecord {
        attempt: 1,
        status: AttemptStatus::Failed,
        started_at: Some(now),
        execution_duration_ms: Some(1.0),
        error: failure.message.clone(),
        failure: Some(failure.clone()),
        input,
        input_capture_status: Some(if capture_input {
            "captured".into()
        } else {
            "omitted_policy".into()
        }),
        source: None,
        cache: None,
        at: now,
    };
    let failed_node = NodeState {
        name: "benchmark-node".into(),
        status: NodeStatus::Failed,
        error: failure.message.clone(),
        attempts: 1,
        max_attempts: 1,
        started_at: now,
        finished_at: now,
        attempt_history: vec![attempt],
        ..NodeState::default()
    };

    let mut after = view.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Failed;
    after.started_at = Some(now);
    after.finished_at = Some(now);
    after
        .nodes_mut()
        .insert("benchmark-node".into(), failed_node);
    let entry = TimelineEntry {
        kind: EventKind::NodeFailedTerminal,
        node_id: "benchmark-node".into(),
        at: now,
        error_message: failure.message.clone(),
        failure: Some(failure),
        ..TimelineEntry::default()
    };
    after.timeline_mut().push(entry);

    let commit_started = Instant::now();
    let delta = TransitionDelta::from_transition(
        &view,
        &after,
        format!("failed-attempt-input-{mode}-{input_bytes}"),
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("failed-attempt input commit delta");
    storage
        .commit_delta(&context, delta, Effects::default())
        .await
        .expect("commit failed-attempt input measurement");
    let elapsed_nanos = commit_started.elapsed().as_nanos();
    let view_bytes: i64 = sqlx::query_scalar(
        "SELECT pg_column_size(view_json)::BIGINT FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read stored failed-attempt view size");
    let event_bytes: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(pg_column_size(event_json)), 0)
         FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read stored failed-attempt event sizes");
    let event_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_events
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count failed-attempt durable events");
    assert_eq!(event_count, 2);

    json!({
        "lane": "dbg_failed_attempt_input",
        "size": input_bytes,
        "sizeUnit": "inputPayloadBytes",
        "captureEnabled": capture_input,
        "captureStatus": if capture_input { "captured" } else { "omitted_policy" },
        "inputJsonBytes": input_json_bytes,
        "elapsedNanos": elapsed_nanos,
        "viewJsonBytes": view_bytes,
        "eventJsonBytes": event_bytes,
        "outputBytes": view_bytes + event_bytes,
        "expected": {"terminalFailure": true, "durableEvents": 2},
        "warmupIterations": 0,
        "measuredIterations": 1,
        "digest": digest("dbg_failed_attempt_input", input_bytes)
    })
}

async fn visibility_commit_lane(storage: &PostgresStorage, size: usize) -> Value {
    let scope = scope();
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("visibility options");
    indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable visibility for benchmark scope");
    indexer
        .register_schema(
            &scope,
            "perf00-measurements",
            &VisibilitySchema {
                version: 1,
                attributes: vec![VisibilityAttribute {
                    name: "tenant".into(),
                    value_type: VisibilityAttributeType::Keyword,
                }],
            },
            Utc::now(),
        )
        .await
        .expect("register one visibility attribute");
    let mut samples = Vec::with_capacity(size);
    for index in 0..size {
        let execution = ExecutionRef::new(format!("perf00-visibility-{size}-{index}"), "run-0")
            .expect("visibility execution identity");
        let context = test_context(&scope, &execution);
        let mut view = execution_view(&execution, &scope);
        view.metadata
            .visibility_attributes
            .insert("tenant".into(), json!("tenant-a"));
        storage
            .start(&context, StartRequest::new(view.clone(), Vec::new()))
            .await
            .expect("start visibility execution");
        let started = Instant::now();
        view = record_commit(
            storage,
            &context,
            &view,
            &format!("visibility-{size}-{index}"),
            Some(json!("tenant-a")),
        )
        .await;
        assert_eq!(view.revision, 2);
        assert_eq!(view.timeline.len(), 1);
        black_box(view.revision);
        samples.push(started.elapsed().as_nanos());
    }
    let indexed_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT execution_id) FROM flektor_visibility_index_updates
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id LIKE $4",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(format!("perf00-visibility-{size}-%"))
    .fetch_one(storage.pool())
    .await
    .expect("count visibility index updates");
    assert_eq!(indexed_count, size as i64);
    let previous_attribute_plan = if size == 10_000 {
        sqlx::query_scalar::<_, Json<Value>>(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
             SELECT COALESCE(
                 (SELECT payload -> 'attributes'
                  FROM flektor_visibility_index_updates
                  WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                    AND execution_id = $4 AND run_id = $5 AND indexed_at IS NULL
                  ORDER BY sequence DESC LIMIT 1),
                 (SELECT attributes FROM flektor_execution_index
                  WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                    AND execution_id = $4 AND run_id = $5)
             ) AS attributes",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(format!("perf00-visibility-{size}-{}", size - 1))
        .bind("run-0")
        .fetch_one(storage.pool())
        .await
        .expect("explain previous visibility attributes lookup")
        .0
    } else {
        Value::Null
    };
    let p50_nanos = percentile(&mut samples, 50);
    let p95_nanos = percentile(&mut samples, 95);
    let p99_nanos = percentile(&mut samples, 99);
    let sampled_elapsed_nanos = samples.iter().copied().sum::<u128>();
    json!({
        "lane": "visibility_commit",
        "size": size,
        "sizeUnit": "executions",
        "p50Nanos": p50_nanos,
        "p95Nanos": p95_nanos,
        "p99Nanos": p99_nanos,
        "throughputCallsPerSecond": if sampled_elapsed_nanos == 0 { Value::Null } else { json!(size as f64 / (sampled_elapsed_nanos as f64 / 1_000_000_000.0)) },
        "digest": digest("visibility_commit", size),
        "declaredAttributes": 1,
        "expected": {"indexedExecutions": size, "declaredAttributes": 1},
        "warmupIterations": 0,
        "measuredIterations": size,
        "previousAttributeLookupPlan": previous_attribute_plan
    })
}

async fn outbox_lease_lane(storage: &PostgresStorage, size: usize) -> Value {
    let scope = scope();
    let iterations = EnvVar("FLEKTOR_BENCH_ITERATIONS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(5);
    let outbox = PostgresJobOutbox::new(storage.clone());
    let execution = ExecutionRef::new(format!("perf00-outbox-{size}"), "run-0")
        .expect("outbox execution identity");
    let mut context = test_context(&scope, &execution);
    context.execution.now = Some(Utc::now() - ChronoDuration::minutes(1));
    let view = execution_view(&execution, &scope);
    storage
        .start(&context, StartRequest::new(view, Vec::new()))
        .await
        .expect("start outbox benchmark execution");
    for batch in 0..iterations {
        for index in 0..size {
            let invocation_id = format!("invocation-{batch}-{index}");
            let job = Job {
                schema_version: NORMALIZED_SCHEMA_VERSION,
                execution: execution.clone(),
                invocation_id: InvocationId::new(invocation_id.clone()).expect("job invocation id"),
                namespace: "perf00".into(),
                environment: scope.environment.clone(),
                enqueued_at: None,
                generation: 0,
                definition_hash: DefinitionHash::new("sha256:benchmark")
                    .expect("job definition hash"),
                transition_id: TransitionId::new(format!("outbox-{batch}-{index}"))
                    .expect("job transition id"),
                node: JobNodeRef::named("benchmark-node").expect("job node reference"),
                kind: JobKind::WorkflowCallCancellation,
            };
            outbox
                .enqueue(&context, job, Duration::ZERO)
                .await
                .expect("prepare outbox batch");
        }
    }
    let mut samples = Vec::with_capacity(iterations);
    let prepared: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::BIGINT FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL
           AND quarantined_at IS NULL",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count prepared outbox batch");
    assert_eq!(prepared, (size * iterations) as i64);
    for batch in 0..iterations {
        let started = Instant::now();
        let leased = outbox
            .lease_pending(
                &format!("perf00-relay-{batch}"),
                Duration::from_secs(60),
                size,
            )
            .await
            .expect("lease prepared outbox batch");
        samples.push(started.elapsed().as_nanos());
        assert_eq!(leased.len(), size);
    }
    sqlx::query("DELETE FROM flektor_internal_job_outbox WHERE execution_id = $1 AND run_id = $2")
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .execute(storage.pool())
        .await
        .expect("clear measured outbox batch");
    let p50_nanos = percentile(&mut samples, 50);
    let p95_nanos = percentile(&mut samples, 95);
    let p99_nanos = percentile(&mut samples, 99);
    let sampled_elapsed_nanos = samples.iter().copied().sum::<u128>();
    json!({
        "lane": "outbox_lease",
        "size": size,
        "sizeUnit": "jobsPerBatch",
        "p50Nanos": p50_nanos,
        "p95Nanos": p95_nanos,
        "p99Nanos": p99_nanos,
        "throughputCallsPerSecond": if sampled_elapsed_nanos == 0 { Value::Null } else { json!(iterations as f64 / (sampled_elapsed_nanos as f64 / 1_000_000_000.0)) },
        "digest": digest("outbox_lease", size),
        "expected": {"leasedPerBatch": size, "preparedJobs": size * iterations},
        "warmupIterations": 0,
        "measuredIterations": iterations
    })
}

async fn durable_backlog_observation_lane(storage: &PostgresStorage, size: usize) -> Value {
    let scope = scope();
    let execution = ExecutionRef::new(format!("cap00-backlog-{size}"), "run-0")
        .expect("backlog measurement execution identity");
    let context = test_context(&scope, &execution);
    storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, &scope), Vec::new()),
        )
        .await
        .expect("start backlog measurement execution");
    let delayed_since = Utc::now() - ChronoDuration::minutes(10);
    sqlx::query(
        "INSERT INTO flektor_execution_outbox
         (execution_id, run_id, transition_id, item_index, payload, created_at)
         SELECT $1, $2, 'delayed-' || item::TEXT, 0, '{}'::jsonb, $4
         FROM generate_series(0, $3::INTEGER - 1) AS item",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(i32::try_from(size).expect("backlog measurement size fits i32"))
    .bind(delayed_since)
    .execute(storage.pool())
    .await
    .expect("prepare delayed durable backlog");

    let outbox = PostgresJobOutbox::new(storage.clone());
    let iterations = EnvVar("FLEKTOR_BENCH_ITERATIONS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(5);
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        let observations = outbox
            .durable_backlog_stats()
            .await
            .expect("observe delayed durable backlog");
        samples.push(started.elapsed().as_nanos());
        let execution_outbox = observations
            .iter()
            .find(|observation| observation.kind.as_str() == "execution")
            .expect("execution outbox observation");
        assert_eq!(execution_outbox.pending, size as u64);
        assert!(
            execution_outbox
                .oldest_age_seconds
                .is_some_and(|age| age >= 600)
        );
    }
    sqlx::query("DELETE FROM flektor_execution_outbox WHERE execution_id = $1 AND run_id = $2")
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .execute(storage.pool())
        .await
        .expect("clear delayed durable backlog");

    let p50_nanos = percentile(&mut samples, 50);
    let p95_nanos = percentile(&mut samples, 95);
    let p99_nanos = percentile(&mut samples, 99);
    let sampled_elapsed_nanos = samples.iter().copied().sum::<u128>();
    json!({
        "lane": "durable_backlog_observation",
        "size": size,
        "sizeUnit": "delayedExecutionOutboxRows",
        "p50Nanos": p50_nanos,
        "p95Nanos": p95_nanos,
        "p99Nanos": p99_nanos,
        "throughputCallsPerSecond": if sampled_elapsed_nanos == 0 { Value::Null } else { json!(iterations as f64 / (sampled_elapsed_nanos as f64 / 1_000_000_000.0)) },
        "digest": digest("durable_backlog_observation", size),
        "expected": {"pending": size, "oldestAgeSecondsAtLeast": 600},
        "warmupIterations": 0,
        "measuredIterations": iterations
    })
}

fn benchmark_job(execution: &ExecutionRef, scope: &ProductScope, suffix: &str) -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new(format!("invocation-{suffix}"))
            .expect("job invocation id"),
        namespace: "perf00".into(),
        environment: scope.environment.clone(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::new("sha256:benchmark").expect("job definition hash"),
        transition_id: TransitionId::new(format!("transition-{suffix}"))
            .expect("job transition id"),
        node: JobNodeRef::named("benchmark-node").expect("job node reference"),
        kind: JobKind::WorkflowCallCancellation,
    }
}

async fn count_rows(storage: &PostgresStorage, table: &str, execution: &ExecutionRef) -> i64 {
    let sql = match table {
        "flektor_internal_job_outbox" => {
            "SELECT COUNT(*)::BIGINT FROM flektor_internal_job_outbox WHERE execution_id = $1 AND run_id = $2"
        }
        "flektor_execution_outbox" => {
            "SELECT COUNT(*)::BIGINT FROM flektor_execution_outbox WHERE execution_id = $1 AND run_id = $2"
        }
        "flektor_executions" => {
            "SELECT COUNT(*)::BIGINT FROM flektor_executions WHERE execution_id = $1 AND run_id = $2"
        }
        _ => unreachable!("measurement counts a listed table"),
    };
    sqlx::query_scalar(sql)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(storage.pool())
        .await
        .expect("count execution rows")
}

async fn outbox_purge_lane(storage: &PostgresStorage, size: usize) -> Value {
    let scope = scope();
    let execution = ExecutionRef::new(format!("perf00-outbox-purge-{size}"), "run-0")
        .expect("outbox purge execution identity");
    let context = test_context(&scope, &execution);
    let start_jobs = (0..size)
        .map(|index| benchmark_job(&execution, &scope, &format!("start-{index}")))
        .collect::<Vec<_>>();
    let started = storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, &scope), start_jobs),
        )
        .await
        .expect("start execution with jobs");
    let mut running = started.view.clone();
    running.revision += 1;
    let delta = TransitionDelta::from_transition(
        &started.view,
        &running,
        "outbox-purge-running",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("running transition");
    let committed = storage
        .commit_delta(
            &context,
            delta,
            Effects::with_jobs(vec![benchmark_job(&execution, &scope, "transition")]),
        )
        .await
        .expect("commit transition with one job");
    let internal_after_commits =
        count_rows(storage, "flektor_internal_job_outbox", &execution).await;
    let execution_outbox_after_commits =
        count_rows(storage, "flektor_execution_outbox", &execution).await;
    let outbox = PostgresJobOutbox::new(storage.clone());
    let leased = outbox
        .lease_pending(
            "perf00-outbox-purge-relay",
            Duration::from_secs(60),
            size + 1,
        )
        .await
        .expect("lease execution jobs");
    for job in &leased {
        outbox
            .acknowledge_leased(&job.job_id, &job.lease_token)
            .await
            .expect("acknowledge leased job");
    }
    let internal_after_ack = count_rows(storage, "flektor_internal_job_outbox", &execution).await;
    let mut terminal = committed.view.clone();
    terminal.revision += 1;
    terminal.status = WorkflowStatus::Succeeded;
    terminal.finished_at = Some(Utc::now());
    terminal.metadata.now = terminal.finished_at;
    let delta = TransitionDelta::from_transition(
        &committed.view,
        &terminal,
        "outbox-purge-terminal",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("terminal transition");
    storage
        .commit_delta(&context, delta, Effects::default())
        .await
        .expect("commit terminal transition");
    let report = storage
        .purge_execution(&context, &execution, PurgeScope::Everything)
        .await
        .expect("purge terminal execution");
    let execution_rows_after_purge = count_rows(storage, "flektor_executions", &execution).await;
    let pending_after_purge: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::BIGINT FROM flektor_execution_outbox
         WHERE execution_id = $1 AND run_id = $2 AND delivered_at IS NULL",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count undelivered execution outbox rows");
    json!({
        "lane": "outbox_purge",
        "size": size,
        "sizeUnit": "startJobs",
        "digest": digest("outbox_purge", size),
        "observed": {
            "jobsLeasedAndAcknowledged": leased.len(),
            "internalJobOutboxRowsAfterCommits": internal_after_commits,
            "internalJobOutboxRowsAfterAcknowledgement": internal_after_ack,
            "executionOutboxRowsAfterCommits": execution_outbox_after_commits,
            "purgeRetained": serde_json::to_value(&report.retained).expect("retained classes"),
            "purgeJournalEventsRemoved": report.journal_events_removed,
            "executionRowsAfterPurge": execution_rows_after_purge,
            "undeliveredExecutionOutboxRowsAfterPurge": pending_after_purge
        },
        "warmupIterations": 0,
        "measuredIterations": 1
    })
}

fn growth_payload(compressible: bool, step: usize, bytes: usize) -> String {
    if compressible {
        let unit = format!("step-{step}-");
        return unit.repeat(bytes / unit.len() + 1)[..bytes].to_owned();
    }
    let mut payload = String::with_capacity(bytes + 64);
    let mut block = Sha256::digest(format!("storage-growth-{step}").as_bytes());
    while payload.len() < bytes {
        payload.push_str(&hex::encode(block));
        block = Sha256::digest(block);
    }
    payload.truncate(bytes);
    payload
}

async fn dead_and_live_bytes(storage: &PostgresStorage, relation: &str) -> (i64, i64) {
    sqlx::query_as(
        "SELECT COALESCE(SUM(s.tuple_len), 0)::BIGINT, COALESCE(SUM(s.dead_tuple_len), 0)::BIGINT
         FROM (SELECT $1::regclass AS rel
               UNION ALL
               SELECT reltoastrelid::regclass FROM pg_class
               WHERE oid = $1::regclass AND reltoastrelid <> 0) AS r,
              LATERAL pgstattuple(r.rel) AS s",
    )
    .bind(relation)
    .fetch_one(storage.pool())
    .await
    .expect("pgstattuple relation bytes")
}

async fn relation_bytes(storage: &PostgresStorage, relation: &str) -> (i64, i64) {
    sqlx::query_as(
        "SELECT pg_table_size($1::regclass)::BIGINT, pg_indexes_size($1::regclass)::BIGINT",
    )
    .bind(relation)
    .fetch_one(storage.pool())
    .await
    .expect("relation table and index bytes")
}

async fn storage_growth_lane(
    storage: &PostgresStorage,
    transitions: usize,
    payload_bytes: usize,
    compressible: bool,
) -> Value {
    let scope = scope();
    let kind = if compressible {
        "compressible"
    } else {
        "incompressible"
    };
    let execution = ExecutionRef::new(
        format!("perf00-growth-{transitions}-{payload_bytes}-{kind}"),
        "run-0",
    )
    .expect("growth execution identity");
    let context = test_context(&scope, &execution);
    sqlx::query("CREATE EXTENSION IF NOT EXISTS pgstattuple")
        .execute(storage.pool())
        .await
        .expect("enable pgstattuple");
    sqlx::query("VACUUM flektor_executions")
        .execute(storage.pool())
        .await
        .expect("vacuum executions before lane");
    let (executions_live_before, executions_dead_before) =
        dead_and_live_bytes(storage, "flektor_executions").await;
    let (executions_table_before, executions_index_before) =
        relation_bytes(storage, "flektor_executions").await;
    let (events_table_before, events_index_before) =
        relation_bytes(storage, "flektor_execution_events").await;
    let wal_before: String = sqlx::query_scalar("SELECT pg_current_wal_lsn()::TEXT")
        .fetch_one(storage.pool())
        .await
        .expect("WAL position before lane");
    let mut current = storage
        .start(
            &context,
            StartRequest::new(execution_view(&execution, &scope), Vec::new()),
        )
        .await
        .expect("start growth execution")
        .view;
    let mut commits = Vec::with_capacity(transitions);
    for step in 0..transitions {
        let mut next = current.clone();
        next.revision += 1;
        next.variables.insert(
            format!("node_{step}"),
            Value::String(growth_payload(compressible, step, payload_bytes)),
        );
        let delta = TransitionDelta::from_transition(
            &current,
            &next,
            format!("growth-{step}"),
            execution.clone(),
            None,
            None,
            None,
        )
        .expect("growth transition");
        let started = Instant::now();
        current = storage
            .commit_delta(&context, delta, Effects::default())
            .await
            .expect("commit growth transition")
            .view;
        commits.push(started.elapsed().as_micros());
    }
    let wal_bytes: i64 =
        sqlx::query_scalar("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::BIGINT")
            .bind(&wal_before)
            .fetch_one(storage.pool())
            .await
            .expect("WAL bytes for lane");
    let (mut replays, mut last_events) = (Vec::new(), Vec::new());
    for _ in 0..21 {
        let started = Instant::now();
        let events = storage
            .replay_events(&context, &execution)
            .await
            .expect("replay growth execution");
        replays.push(started.elapsed().as_micros());
        assert_eq!(events.len(), transitions + 1);
        for (step, event) in events.iter().enumerate() {
            let payload: usize = event
                .after
                .variables
                .values()
                .filter_map(Value::as_str)
                .map(str::len)
                .sum();
            assert_eq!(payload, step * payload_bytes);
        }
        let started = Instant::now();
        let page = storage
            .replay_events_page(&context, &execution, Some(transitions as u64 - 1), 1)
            .await
            .expect("read the last event");
        last_events.push(started.elapsed().as_micros());
        assert_eq!(page.events.len(), 1);
    }
    let (executions_live_after, executions_dead_after) =
        dead_and_live_bytes(storage, "flektor_executions").await;
    let (executions_table_dirty, executions_index_dirty) =
        relation_bytes(storage, "flektor_executions").await;
    let (events_table_after, events_index_after) =
        relation_bytes(storage, "flektor_execution_events").await;
    sqlx::query("VACUUM flektor_executions")
        .execute(storage.pool())
        .await
        .expect("vacuum executions after lane");
    let (executions_table_vacuumed, executions_index_vacuumed) =
        relation_bytes(storage, "flektor_executions").await;
    let (final_view_stored, final_view_text): (i64, i64) = sqlx::query_as(
        "SELECT pg_column_size(view_json)::BIGINT, octet_length(view_json::TEXT)::BIGINT
         FROM flektor_executions WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("final view bytes");
    let (journal_rows, journal_stored, journal_text, journal_envelope_text): (i64, i64, i64, i64) =
        sqlx::query_as(
            "SELECT COUNT(*)::BIGINT,
                COALESCE(SUM(pg_column_size(event_json)), 0)::BIGINT,
                COALESCE(SUM(octet_length(event_json::TEXT)), 0)::BIGINT,
                COALESCE(SUM(octet_length((event_json - 'after')::TEXT)), 0)::BIGINT
         FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(storage.pool())
        .await
        .expect("journal bytes");
    json!({
        "lane": "storage_growth",
        "size": transitions,
        "sizeUnit": "transitions",
        "payloadBytes": payload_bytes,
        "payloadKind": kind,
        "digest": digest(&format!("storage_growth_{payload_bytes}_{kind}"), transitions),
        "observed": {
            "journalRows": journal_rows,
            "journalStoredBytes": journal_stored,
            "journalTextBytes": journal_text,
            "journalEnvelopeTextBytes": journal_envelope_text,
            "finalViewStoredBytes": final_view_stored,
            "finalViewTextBytes": final_view_text,
            "journalToFinalViewStoredRatio": journal_stored as f64 / final_view_stored as f64,
            "walBytes": wal_bytes,
            "commitP50Micros": percentile(&mut commits, 50),
            "commitP95Micros": percentile(&mut commits, 95),
            "replayP50Micros": percentile(&mut replays, 50),
            "lastEventP50Micros": percentile(&mut last_events, 50),
            "executionsDeadTupleBytesAdded": executions_dead_after - executions_dead_before,
            "executionsLiveTupleBytesAdded": executions_live_after - executions_live_before,
            "executionsTableBytesAdded": executions_table_dirty - executions_table_before,
            "executionsIndexBytesAdded": executions_index_dirty - executions_index_before,
            "executionsTableBytesAddedAfterVacuum": executions_table_vacuumed - executions_table_before,
            "executionsIndexBytesAddedAfterVacuum": executions_index_vacuumed - executions_index_before,
            "eventsTableBytesAdded": events_table_after - events_table_before,
            "eventsIndexBytesAdded": events_index_after - events_index_before
        },
        "warmupIterations": 0,
        "measuredIterations": 1
    })
}

#[tokio::test]
#[ignore = "requires Docker and FLEKTOR_TEST_SERVICES=1"]
async fn postgres_measurement_lanes_emit_baseline_json() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL measurement lanes: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    let (_container, storage) = start_storage().await;
    for size in [50usize, 200, 800] {
        if selected("commit_bytes", size) {
            println!(
                "{}",
                measurement_record(commit_bytes_lane(&storage, size).await)
            );
        }
    }
    for size in [32usize, 128, 512, 2_048] {
        for variant in [
            ShapeVariant {
                name: "plain",
                fenced: false,
                visibility: false,
            },
            ShapeVariant {
                name: "fenced",
                fenced: true,
                visibility: false,
            },
            ShapeVariant {
                name: "visibility",
                fenced: false,
                visibility: true,
            },
            ShapeVariant {
                name: "fenced_visibility",
                fenced: true,
                visibility: true,
            },
        ] {
            if selected("commit_shape", size) {
                println!(
                    "{}",
                    measurement_record(commit_shape_lane(&storage, size, variant).await)
                );
            }
        }
    }
    for size in [1_024usize, 65_536, 262_000] {
        if selected("dbg_failed_attempt_input", size) {
            for capture_input in [false, true] {
                println!(
                    "{}",
                    measurement_record(
                        failed_attempt_input_lane(&storage, size, capture_input).await
                    )
                );
            }
        }
    }
    for size in [100usize, 1_000, 10_000] {
        if selected("visibility_commit", size) {
            println!(
                "{}",
                measurement_record(visibility_commit_lane(&storage, size).await)
            );
        }
    }
    for size in [1usize, 64, 1_000] {
        if selected("outbox_lease", size) {
            println!(
                "{}",
                measurement_record(outbox_lease_lane(&storage, size).await)
            );
        }
    }
    for size in [1usize, 64, 1_000] {
        if selected("durable_backlog_observation", size) {
            println!(
                "{}",
                measurement_record(durable_backlog_observation_lane(&storage, size).await)
            );
        }
    }
    for size in [1usize, 4] {
        if selected("outbox_purge", size) {
            println!(
                "{}",
                measurement_record(outbox_purge_lane(&storage, size).await)
            );
        }
    }
    for transitions in [10usize, 40, 50, 160, 200] {
        if selected("storage_growth", transitions) {
            for payload_bytes in [256usize, 2_048, 16_384] {
                for compressible in [true, false] {
                    println!(
                        "{}",
                        measurement_record(
                            storage_growth_lane(&storage, transitions, payload_bytes, compressible)
                                .await
                        )
                    );
                }
            }
        }
    }
}

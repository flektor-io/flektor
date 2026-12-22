#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{
    DefinitionHash, ExecutionRef, InvocationId, NodeContext, ProductScope, TransitionId,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{
    ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, Job, JobKind,
    JobNodeRef, NORMALIZED_SCHEMA_VERSION,
};
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_contracts::ports::{
    Effects, ExecutionJournalStore, OutboxMessage, StartRequest, TransitionDelta,
};
use flektor_host::storage_postgres_implementation::PostgresStorage;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::types::Json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::{Instant as TimeInstant, sleep_until as TimeSleepUntil};

use crate::postgres_terminal_wakeups::{connect, start_database};

const TRANSITION: &str = "fan-out";

type StoredJob = (
    String,
    i32,
    Json<Value>,
    String,
    String,
    String,
    DateTime<Utc>,
);

fn view(execution: &ExecutionRef) -> ExecutionView {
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
            "namespace": "orders",
            "environment": "staging",
            "workflowId": "fan-out",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    view.definition = Arc::new(WorkflowDocument::default());
    view.metadata.execution = execution.clone();
    view.metadata.scope = ProductScope::new("acme", "orders", "staging").expect("scope");
    view.metadata.now = Some(Utc::now());
    view
}

fn job(execution: &ExecutionRef, index: usize, payload: &str) -> Job {
    let mut node = JobNodeRef::named(format!("node-{index}")).expect("node");
    node.input = JsonMap::from_iter([("payload".into(), json!(payload))]);
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new(format!("invocation-{index}")).expect("invocation"),
        namespace: "orders".into(),
        environment: "staging".into(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new(TRANSITION).expect("transition"),
        node,
        kind: JobKind::Run,
    }
}

/// Starts `execution` and commits one transition that carries `effects`.
async fn commit(
    storage: &PostgresStorage,
    execution: &ExecutionRef,
    effects: Effects,
) -> Result<(), CoreError> {
    let before = view(execution);
    let mut context = NodeContext::new();
    context.execution.scope = before.metadata.scope.clone();
    context.execution.execution = execution.clone();
    storage
        .start(&context, StartRequest::new(before.clone(), Vec::new()))
        .await?;
    let mut after = before.clone();
    after.revision += 1;
    after.metadata.now = Some(Utc::now());
    let delta = TransitionDelta::from_transition(
        &before,
        &after,
        TRANSITION,
        execution.clone(),
        None,
        None,
        None,
    )?;
    storage
        .commit_delta(&context, delta, effects)
        .await
        .map(|_| ())
}

async fn stored_jobs(storage: &PostgresStorage, execution: &ExecutionRef) -> Vec<StoredJob> {
    sqlx::query_as(
        "SELECT job_id, item_index, job_json, organization_id, project_id, environment, available_at
         FROM flektor_internal_job_outbox WHERE execution_id = $1 ORDER BY item_index",
    )
    .bind(execution.execution_id.as_str())
    .fetch_all(storage.pool())
    .await
    .expect("read stored jobs")
}

/// The identity that a stored job has had since the first release of the outbox.
fn expected_job_id(execution: &ExecutionRef, index: usize) -> String {
    let identity = serde_json::to_vec(&(
        "transition-v1",
        &execution.execution_id,
        &execution.run_id,
        TRANSITION,
        i32::try_from(index).expect("index"),
    ))
    .expect("identity");
    format!("job:v1:{}", hex::encode(Sha256::digest(identity)))
}

#[tokio::test]
async fn a_transition_stores_every_job_once_with_its_index_and_scope() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let sizes = [(0, 0), (1, 0), (0, 1), (127, 1), (128, 1), (300, 5)];

    // Act
    let mut results = Vec::new();
    for (direct, converted) in sizes {
        let execution =
            ExecutionRef::new(format!("mixed-{direct}-{converted}"), "run-0").expect("execution");
        let jobs: Vec<_> = (0..direct + converted)
            .map(|index| job(&execution, index, "value"))
            .collect();
        let effects = Effects {
            jobs: jobs[..direct].to_vec(),
            outbox: jobs[direct..]
                .iter()
                .map(|job| OutboxMessage::Job { job: job.clone() })
                .collect(),
            ..Effects::default()
        };
        commit(&storage, &execution, effects)
            .await
            .expect("commit fan-out");
        results.push((
            execution.clone(),
            jobs,
            stored_jobs(&storage, &execution).await,
        ));
    }

    // Assert
    for (execution, jobs, stored) in results {
        assert_eq!(stored.len(), jobs.len(), "{}", execution.execution_id);
        for (index, (job, row)) in jobs.iter().zip(&stored).enumerate() {
            let (job_id, item_index, Json(payload), organization, project, environment, available) =
                row;
            assert_eq!(*job_id, expected_job_id(&execution, index));
            assert_eq!(usize::try_from(*item_index), Ok(index));
            assert_eq!(*payload, serde_json::to_value(job).expect("job"));
            assert_eq!(
                [
                    organization.as_str(),
                    project.as_str(),
                    environment.as_str()
                ],
                ["acme", "orders", "staging"]
            );
            assert!(*available <= Utc::now());
        }
    }
}

#[tokio::test]
async fn a_rejected_job_in_a_later_batch_leaves_nothing_behind() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let execution = ExecutionRef::new("rejected", "run-0").expect("execution");
    let mut jobs: Vec<_> = (0..200)
        .map(|index| job(&execution, index, "value"))
        .collect();
    // PostgreSQL cannot store this character in JSONB.
    jobs[180] = job(&execution, 180, "\u{0}");

    // Act
    let outcome = commit(&storage, &execution, Effects::with_jobs(jobs)).await;
    let stored = stored_jobs(&storage, &execution).await;
    let revision: i64 = sqlx::query_scalar(
        "SELECT revision FROM flektor_executions WHERE execution_id = 'rejected'",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read revision");

    // Assert
    assert!(matches!(outcome, Err(CoreError::Store { .. })));
    assert!(stored.is_empty());
    assert_eq!(revision, 1);
}

#[tokio::test]
async fn large_payloads_are_stored_across_batches() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let execution = ExecutionRef::new("large", "run-0").expect("execution");
    let payload = "x".repeat(400 * 1024);
    let jobs: Vec<_> = (0..9)
        .map(|index| job(&execution, index, &payload))
        .collect();

    // Act
    commit(&storage, &execution, Effects::with_jobs(jobs))
        .await
        .expect("commit large jobs");
    let stored = stored_jobs(&storage, &execution).await;

    // Assert
    let indexes: Vec<_> = stored.iter().map(|row| row.1).collect();
    assert_eq!(indexes, (0..9).collect::<Vec<_>>());
    assert!(
        stored
            .iter()
            .all(|row| row.2.0["node"]["input"]["payload"] == json!(payload))
    );
}

/// Forwards TCP to PostgreSQL and delivers every chunk `delay` later in each direction.
struct SlowNetwork;

impl SlowNetwork {
    async fn open(target: String, delay: Duration) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let port = listener.local_addr().expect("proxy address").port();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(&target).await.expect("reach PostgreSQL");
                client.set_nodelay(true).expect("client nodelay");
                server.set_nodelay(true).expect("server nodelay");
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::spawn(Self::forward(client_read, server_write, delay));
                tokio::spawn(Self::forward(server_read, client_write, delay));
            }
        });
        port
    }

    async fn forward(
        mut from: impl AsyncReadExt + Unpin,
        mut to: impl AsyncWriteExt + Unpin + Send + 'static,
        delay: Duration,
    ) {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(TimeInstant, Vec<u8>)>();
        tokio::spawn(async move {
            while let Some((due, bytes)) = receiver.recv().await {
                TimeSleepUntil(due).await;
                if to.write_all(&bytes).await.is_err() {
                    return;
                }
            }
        });
        let mut buffer = vec![0; 64 * 1024];
        while let Ok(read) = from.read(&mut buffer).await {
            if read == 0
                || sender
                    .send((TimeInstant::now() + delay, buffer[..read].to_vec()))
                    .is_err()
            {
                return;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement: set FLEKTOR_TEST_SERVICES=1 and run with --ignored --nocapture"]
async fn measure_fan_out_commit() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let address = dsn
        .split(['@', '/'])
        .find(|part| part.contains(':') && !part.starts_with("postgres"))
        .expect("database address")
        .to_owned();
    for one_way in [Duration::ZERO, Duration::from_micros(500)] {
        let storage = if one_way.is_zero() {
            connect(&dsn).await
        } else {
            let port = SlowNetwork::open(address.clone(), one_way).await;
            connect(&dsn.replace(&address, &format!("127.0.0.1:{port}"))).await
        };
        let mut exchanges = Vec::new();
        for _ in 0..50 {
            let started = Instant::now();
            sqlx::query("SELECT 1")
                .execute(storage.pool())
                .await
                .expect("measure one exchange");
            exchanges.push(started.elapsed());
        }
        exchanges.sort_unstable();
        let exchange = exchanges[25].as_secs_f64() * 1e3;
        for (jobs, rounds) in [
            (0_usize, 60_usize),
            (1, 60),
            (16, 30),
            (128, 12),
            (1_024, 5),
        ] {
            let mut samples = Vec::with_capacity(rounds);
            for round in 0..rounds {
                let execution = ExecutionRef::new(
                    format!("measure-{}-{jobs}-{round}", one_way.as_micros()),
                    "run-0",
                )
                .expect("execution");
                let before = view(&execution);
                let mut context = NodeContext::new();
                context.execution.scope = before.metadata.scope.clone();
                context.execution.execution = execution.clone();
                storage
                    .start(&context, StartRequest::new(before.clone(), Vec::new()))
                    .await
                    .expect("start");
                let mut after = before.clone();
                after.revision += 1;
                after.metadata.now = Some(Utc::now());
                let delta = TransitionDelta::from_transition(
                    &before,
                    &after,
                    TRANSITION,
                    execution.clone(),
                    None,
                    None,
                    None,
                )
                .expect("delta");
                let payload = "x".repeat(1024);
                let effects =
                    Effects::with_jobs((0..jobs).map(|i| job(&execution, i, &payload)).collect());
                let started = Instant::now();
                storage
                    .commit_delta(&context, delta, effects)
                    .await
                    .expect("commit");
                samples.push(started.elapsed());
            }
            samples.sort_unstable();
            println!(
                "exchange_ms={exchange:.2} jobs={jobs} commit_ms p50={:.2} max={:.2}",
                samples[rounds / 2].as_secs_f64() * 1e3,
                samples[rounds - 1].as_secs_f64() * 1e3,
            );
        }
    }
}

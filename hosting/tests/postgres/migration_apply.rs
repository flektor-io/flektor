#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::{
    env,
    net::SocketAddr,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::io::copy as IoCopy;
use tokio::net::lookup_host as NetLookupHost;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

use chrono::Utc;
use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_contracts::domain::{
    context::{
        DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeContext, ProductScope,
        TransitionId,
    },
    state::{
        ExecutionPins, ExecutionView, FeatureDecisionSnapshot, Job, JobKind, JobNodeRef,
        NORMALIZED_SCHEMA_VERSION, OperatorPin,
    },
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionProvenance, DocumentHash, ExecutionBinding, MigrationReceipt,
        MigrationVersionDigest, Workflow, WorkflowDocument, WorkflowStatus,
    },
};
use flektor_contracts::ports::{
    ControlReceiptClaimOutcome, ControlReceiptClaimRequest, ControlReceiptCommit,
    ControlReceiptIdentity, Effects, ExternalExecutionJournalClaimOutcome,
    ExternalExecutionJournalRequest, PurgeScope, StartRequest, StateMigrationCommit,
    TransitionDelta,
};
use flektor_contracts::ports::{
    ExecutionClaimsAndGatesStore, ExecutionControlReceiptStore, ExecutionJournalStore,
    ExecutionRetentionStore,
};
use flektor_host::storage_postgres_implementation::{
    PostgresMigrator, PostgresOptions, PostgresStorage, PostgresTls, PostgresVisibilityIndexer,
    TlsMode, VisibilityOptions,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::AssertSqlSafe;
use std::fs::{read_dir, read_to_string};
use std::path::Path;
use testcontainers_modules::postgres::Postgres;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

use crate::postgres_terminal_wakeups::{connect, start_database};

/// One row for each table that migration 53 drops.
const DROPPED_TABLE_ROWS: [(&str, &str); 10] = [
    (
        "flektor_workflow_schedule_receipts",
        "VALUES ('o', 'p', 'e', 'command', 'schedule', 'fingerprint', '{}', now())",
    ),
    (
        "flektor_rollout_command_receipts",
        "VALUES ('o', 'p', 'e', 'command', 'fingerprint', '{}', now())",
    ),
    (
        "flektor_build_state_command_receipts",
        "VALUES ('o', 'p', 'e', 'deployment', 'command', 'fingerprint', '{}', now())",
    ),
    (
        "flektor_scope_retention_policy_receipts",
        "VALUES ('o', 'p', 'e', 'command', 'fingerprint', 1, '{}', now())",
    ),
    (
        "flektor_retention_hold_receipts",
        "VALUES ('o', 'p', 'e', 'command', 'fingerprint', '{}', now())",
    ),
    (
        "flektor_archive_purge_receipts",
        "VALUES ('o', 'p', 'e', 'execution', 'run', 'command', 'fingerprint', '{}', now())",
    ),
    (
        "flektor_archive_restore_receipts",
        "VALUES ('o', 'p', 'e', 'execution', 'run', 'command', 'fingerprint', '{}', now())",
    ),
    (
        "flektor_execution_outbox",
        "(execution_id, run_id, transition_id, item_index, payload, created_at)
         VALUES ('execution', 'run', 'transition', 0, '{}', now())",
    ),
    (
        "flektor_execution_outbox_reconciliation_log",
        "VALUES (1, 'runtime_event', 0, 0, now())",
    ),
    (
        "flektor_workflow_registry_version_lifecycle",
        "VALUES ('o', 'p', 'e', 'workflow', '1.0.0', 'reason', 'actor', now())",
    ),
];

#[derive(Debug, PartialEq, Eq)]
struct DurableTransitionState {
    revision: i64,
    events: i64,
    job_outbox: i64,
    control_receipts: i64,
    migration_receipts: i64,
    visibility_updates: i64,
    visibility_projection_revision: i64,
}

struct CommitAcknowledgementProxy {
    address: SocketAddr,
    cut_next_commit: Arc<AtomicBool>,
    cut_count: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl CommitAcknowledgementProxy {
    async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind PostgreSQL commit acknowledgement proxy");
        let address = listener
            .local_addr()
            .expect("read PostgreSQL proxy address");
        let cut_next_commit = Arc::new(AtomicBool::new(false));
        let cut_count = Arc::new(AtomicUsize::new(0));
        let task_cut = Arc::clone(&cut_next_commit);
        let task_count = Arc::clone(&cut_count);
        let task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    break;
                };
                let Ok(server) = TcpStream::connect(upstream).await else {
                    continue;
                };
                forward_postgres(client, server, &task_cut, &task_count).await;
            }
        });
        Self {
            address,
            cut_next_commit,
            cut_count,
            task,
        }
    }

    fn arm(&self) {
        self.cut_next_commit.store(true, Ordering::SeqCst);
    }

    fn cut_count(&self) -> usize {
        self.cut_count.load(Ordering::SeqCst)
    }
}

impl Drop for CommitAcknowledgementProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn forward_postgres(
    client: TcpStream,
    server: TcpStream,
    cut_next_commit: &AtomicBool,
    cut_count: &AtomicUsize,
) {
    let (mut client_read, mut client_write) = client.into_split();
    let (mut server_read, mut server_write) = server.into_split();
    let client_to_server = tokio::spawn(async move {
        let _ = IoCopy(&mut client_read, &mut server_write).await;
    });
    let mut pending = Vec::with_capacity(8 * 1024);
    let mut chunk = [0_u8; 8 * 1024];
    while let Ok(read) = server_read.read(&mut chunk).await {
        if read == 0 {
            break;
        }
        pending.extend_from_slice(&chunk[..read]);
        loop {
            if pending.len() < 5 {
                break;
            }
            let length =
                u32::from_be_bytes([pending[1], pending[2], pending[3], pending[4]]) as usize;
            if length < 4 {
                client_to_server.abort();
                return;
            }
            let frame_length = length + 1;
            if pending.len() < frame_length {
                break;
            }
            let frame: Vec<u8> = pending.drain(..frame_length).collect();
            let commit_complete = frame[0] == b'C' && frame.get(5..) == Some(b"COMMIT\0");
            if commit_complete && cut_next_commit.swap(false, Ordering::SeqCst) {
                cut_count.fetch_add(1, Ordering::SeqCst);
                client_to_server.abort();
                return;
            }
            if client_write.write_all(&frame).await.is_err() {
                client_to_server.abort();
                return;
            }
        }
    }
    client_to_server.abort();
}

fn normal_transition_view(execution: &ExecutionRef, scope: &ProductScope) -> ExecutionView {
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
            "namespace": "durable-cuts",
            "environment": "test",
            "workflowId": "durable-cuts",
            "version": "1.0.0",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("normal transition execution view");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "durable-cuts".into(),
            ..Workflow::default()
        },
        Vec::new(),
    );
    let artifact =
        DefinitionArtifact::from_workflow_document(&document, DefinitionProvenance::local());
    view.execution = execution.clone();
    view.metadata.execution = execution.clone();
    view.metadata.scope = scope.clone();
    view.metadata.now = Some(Utc::now());
    view.definition = Arc::new(document);
    view.definition_hash =
        DefinitionHash::new(artifact.digest.as_str()).expect("definition artifact hash");
    view.pins.definition = Some(
        ExecutionBinding::new(
            scope.clone(),
            "durable-cuts",
            Version::new(1, 0, 0),
            artifact.digest,
        )
        .expect("normal transition definition binding"),
    );
    view.pins.definition_provenance = Some(artifact.provenance);
    view
}

fn normal_transition_delta(
    before: &ExecutionView,
    transition_id: &str,
) -> (TransitionDelta, Effects) {
    let mut after = before.clone();
    after.revision += 1;
    after.status = match &before.status {
        WorkflowStatus::Running => WorkflowStatus::Paused,
        _ => WorkflowStatus::Running,
    };
    after.metadata.now = Some(Utc::now());
    let delta = TransitionDelta::from_transition(
        before,
        &after,
        transition_id,
        before.execution.clone(),
        None,
        None,
        None,
    )
    .expect("build normal transition delta");
    let effects = Effects {
        jobs: vec![Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: before.execution.clone(),
            invocation_id: InvocationId::new(format!("{transition_id}-invocation"))
                .expect("job invocation id"),
            namespace: "durable-cuts".into(),
            environment: "test".into(),
            enqueued_at: None,
            generation: 1,
            definition_hash: before.definition_hash.clone(),
            transition_id: TransitionId::new(transition_id).expect("job transition id"),
            node: JobNodeRef::named("node-a").expect("job node reference"),
            kind: JobKind::Run,
        }],
        ..Effects::default()
    };
    (delta, effects)
}

async fn durable_transition_state(
    storage: &PostgresStorage,
    execution: &ExecutionRef,
    scope: &ProductScope,
) -> DurableTransitionState {
    let revision: i64 = sqlx::query_scalar(
        "SELECT revision FROM flektor_executions WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read execution revision");
    let events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count execution events");
    let job_outbox: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count internal job outbox rows");
    let control_receipts: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_scoped_control_receipts
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count control receipts");
    let migration_receipts: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_migration_receipts
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count migration receipts");
    let visibility_updates: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_visibility_index_updates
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
    .expect("count visibility updates");
    let visibility_projection_revision: i64 = sqlx::query_scalar(
        "SELECT COALESCE(
            (SELECT source_revision FROM flektor_execution_index
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5),
            0
         )",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read indexed visibility projection revision");
    DurableTransitionState {
        revision,
        events,
        job_outbox,
        control_receipts,
        migration_receipts,
        visibility_updates,
        visibility_projection_revision,
    }
}

fn assert_single_transition_added(before: &DurableTransitionState, after: &DurableTransitionState) {
    assert_eq!(after.revision, before.revision + 1);
    assert_eq!(after.events, before.events + 1);
    assert_eq!(after.job_outbox, before.job_outbox + 1);
    assert_eq!(after.control_receipts, before.control_receipts);
    assert_eq!(after.migration_receipts, before.migration_receipts);
    assert_eq!(after.visibility_updates, before.visibility_updates + 1);
    assert_eq!(
        after.visibility_projection_revision,
        before.visibility_projection_revision
    );
}

#[tokio::test]
async fn normal_transition_failure_boundaries_recover_without_duplicate_durable_effects() {
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP DUR-00 ordinary transition boundaries: set FLEKTOR_TEST_SERVICES=1 with Docker"
        );
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP DUR-00 ordinary transition boundaries: Docker is unavailable");
        return;
    }

    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL for ordinary transition recovery");
    let host = container.get_host().await.expect("PostgreSQL host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let direct_dsn = format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable");
    let resolver = TestSecretResolver(direct_dsn.clone());
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let store = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("connect ordinary transition store");
    PostgresMigrator::new(store.pool().clone())
        .migrate()
        .await
        .expect("migrate PostgreSQL schema");

    let scope = ProductScope::new("tenant", "durable-cuts", "test").expect("scope");
    let execution =
        ExecutionRef::new("postgres-durable-transition-cuts", "run-0").expect("execution");
    let mut context = NodeContext::new();
    context.execution = ExecutionContext {
        scope: scope.clone(),
        execution: execution.clone(),
        ..ExecutionContext::default()
    };
    let visibility_indexer =
        PostgresVisibilityIndexer::new(store.clone(), VisibilityOptions::default())
            .expect("visibility indexer options");
    visibility_indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable visibility projection for transaction cuts");
    let started = store
        .start(
            &context,
            StartRequest::new(normal_transition_view(&execution, &scope), Vec::new()),
        )
        .await
        .expect("start normal transition execution");
    assert_eq!(
        visibility_indexer
            .process_batch(&scope, "durable-cuts-indexer", Utc::now(), 8)
            .await
            .expect("index the initial execution view"),
        1
    );

    sqlx::query(
        "CREATE FUNCTION flektor_block_durable_transition_cut() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(1510120::bigint);
             RETURN NEW;
         END;
         $$",
    )
    .execute(store.pool())
    .await
    .expect("install test-only durable transition synchronization point");

    let boundaries = [
        (
            "execution-row-update",
            "flektor_executions",
            "CREATE TRIGGER flektor_durable_cut_0
             BEFORE UPDATE ON flektor_executions
             FOR EACH ROW EXECUTE FUNCTION flektor_block_durable_transition_cut()",
            "DROP TRIGGER flektor_durable_cut_0 ON flektor_executions",
        ),
        (
            "event-append",
            "flektor_execution_events",
            "CREATE TRIGGER flektor_durable_cut_1
             BEFORE INSERT ON flektor_execution_events
             FOR EACH ROW EXECUTE FUNCTION flektor_block_durable_transition_cut()",
            "DROP TRIGGER flektor_durable_cut_1 ON flektor_execution_events",
        ),
        (
            "job-outbox-append",
            "flektor_internal_job_outbox",
            "CREATE TRIGGER flektor_durable_cut_2
             BEFORE INSERT ON flektor_internal_job_outbox
             FOR EACH ROW EXECUTE FUNCTION flektor_block_durable_transition_cut()",
            "DROP TRIGGER flektor_durable_cut_2 ON flektor_internal_job_outbox",
        ),
        (
            "visibility-update",
            "flektor_visibility_index_updates",
            "CREATE TRIGGER flektor_durable_cut_3
             BEFORE INSERT ON flektor_visibility_index_updates
             FOR EACH ROW EXECUTE FUNCTION flektor_block_durable_transition_cut()",
            "DROP TRIGGER flektor_durable_cut_3 ON flektor_visibility_index_updates",
        ),
    ];
    let mut before = started.view;
    for (name, query_needle, create_trigger, drop_trigger) in boundaries {
        let transition_id = format!("durable-cut-{name}");
        let (delta, effects) = normal_transition_delta(&before, &transition_id);
        let before_state = durable_transition_state(&store, &execution, &scope).await;
        sqlx::query(create_trigger)
            .execute(store.pool())
            .await
            .expect("install transaction-boundary trigger");

        let mut blocker = store
            .pool()
            .acquire()
            .await
            .expect("acquire transaction-boundary blocker connection");
        sqlx::query("SELECT pg_advisory_lock(1510120::bigint)")
            .execute(&mut *blocker)
            .await
            .expect("hold transaction-boundary advisory lock");
        let interrupted_store = store.clone();
        let interrupted_context = context.clone();
        let interrupted_delta = delta.clone();
        let interrupted_effects = effects.clone();
        let interrupted = tokio::spawn(async move {
            interrupted_store
                .commit_delta(&interrupted_context, interrupted_delta, interrupted_effects)
                .await
        });
        let backend = TimeTimeout(Duration::from_secs(10), async {
            loop {
                if let Some(pid) = sqlx::query_scalar::<_, i32>(
                    "SELECT pid FROM pg_stat_activity
                     WHERE pid <> pg_backend_pid()
                       AND wait_event_type = 'Lock'
                       AND position($1 in query) > 0
                     ORDER BY backend_start DESC
                     LIMIT 1",
                )
                .bind(query_needle)
                .fetch_optional(&mut *blocker)
                .await
                .expect("find backend blocked at the requested transaction cut")
                {
                    break pid;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("ordinary transition reached the selected pre-COMMIT write");
        eprintln!(
            "DUR-00 WP1 service gate=FLEKTOR_TEST_SERVICES=1+Docker cut={name} before={before_state:?} retry_identity={transition_id}"
        );
        let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(backend)
            .fetch_one(&mut *blocker)
            .await
            .expect("terminate backend at the selected transaction cut");
        assert!(terminated, "PostgreSQL terminated the blocked transaction");
        assert!(
            interrupted
                .await
                .expect("interrupted transition task")
                .is_err(),
            "the interrupted transaction reports failure"
        );
        sqlx::query("SELECT pg_advisory_unlock(1510120::bigint)")
            .execute(&mut *blocker)
            .await
            .expect("release transaction-boundary advisory lock");
        drop(blocker);
        sqlx::query(drop_trigger)
            .execute(store.pool())
            .await
            .expect("remove transaction-boundary trigger");

        let after_interruption = durable_transition_state(&store, &execution, &scope).await;
        assert_eq!(after_interruption, before_state);
        assert_eq!(
            store
                .load(&context, &execution)
                .await
                .expect("load after transaction cut")
                .expect("execution remains available")
                .revision,
            before_state.revision
        );

        let restarted_host_store = PostgresStorage::connect(options.clone(), &resolver)
            .await
            .expect("connect replacement Host storage after backend termination");
        let retry = restarted_host_store
            .commit_delta(&context, delta, effects)
            .await
            .expect("retry the same ordinary transition identity");
        assert_eq!(retry.view.revision, before_state.revision + 1);
        let after_retry = durable_transition_state(&store, &execution, &scope).await;
        assert_single_transition_added(&before_state, &after_retry);
        let retry_event_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_execution_events
             WHERE execution_id = $1 AND run_id = $2 AND transition_id = $3",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(&transition_id)
        .fetch_one(store.pool())
        .await
        .expect("count retried transition event");
        let retry_job_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_internal_job_outbox
             WHERE execution_id = $1 AND run_id = $2 AND transition_id = $3",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(&transition_id)
        .fetch_one(store.pool())
        .await
        .expect("count retried transition job");
        assert_eq!(retry_event_count, 1);
        assert_eq!(retry_job_count, 1);
        assert_eq!(
            visibility_indexer
                .process_batch(&scope, "durable-cuts-indexer", Utc::now(), 8)
                .await
                .expect("apply the committed visibility update"),
            1
        );
        let after_projection = durable_transition_state(&store, &execution, &scope).await;
        assert_eq!(
            after_projection.visibility_projection_revision,
            before_state.revision + 1
        );
        eprintln!(
            "DUR-00 WP1 recovered cut={name} state={after_projection:?} events={retry_event_count} jobs={retry_job_count}"
        );
        before = retry.view;
    }
    sqlx::query("DROP FUNCTION flektor_block_durable_transition_cut()")
        .execute(store.pool())
        .await
        .expect("remove transaction-boundary trigger function");

    let upstream = NetLookupHost((host.to_string(), port))
        .await
        .expect("resolve PostgreSQL service host")
        .find(SocketAddr::is_ipv4)
        .expect("PostgreSQL service address");
    let proxy = CommitAcknowledgementProxy::start(upstream).await;
    let proxy_resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{}/postgres?sslmode=disable",
        proxy.address
    ));
    let proxy_options = PostgresOptions::new("postgres/test-dsn")
        .with_max_connections(1)
        .expect("single-connection acknowledgement-loss pool")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("proxy TLS configuration");
    let proxy_store = PostgresStorage::connect(proxy_options, &proxy_resolver)
        .await
        .expect("connect through PostgreSQL acknowledgement proxy");
    let (delta, effects) = normal_transition_delta(&before, "durable-cut-commit-ack-loss");
    let before_ack_loss = durable_transition_state(&store, &execution, &scope).await;
    proxy.arm();
    let lost_ack = proxy_store
        .commit_delta(&context, delta.clone(), effects.clone())
        .await;
    assert!(lost_ack.is_err(), "the COMMIT response is lost to the Host");
    assert_eq!(proxy.cut_count(), 1, "the proxy dropped a COMMIT response");
    let after_commit_before_retry = durable_transition_state(&store, &execution, &scope).await;
    assert_single_transition_added(&before_ack_loss, &after_commit_before_retry);
    let retry_store = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect replacement Host after lost COMMIT response");
    let retry = retry_store
        .commit_delta(&context, delta, effects)
        .await
        .expect("retry the same transition identity after acknowledgement loss");
    assert_eq!(retry.view.revision, before_ack_loss.revision + 1);
    let after_ack_retry = durable_transition_state(&store, &execution, &scope).await;
    assert_eq!(after_ack_retry, after_commit_before_retry);
    assert_eq!(
        visibility_indexer
            .process_batch(&scope, "durable-cuts-indexer", Utc::now(), 8)
            .await
            .expect("apply visibility update after acknowledgement-loss retry"),
        1
    );
    let after_ack_projection = durable_transition_state(&store, &execution, &scope).await;
    assert_eq!(
        after_ack_projection.visibility_projection_revision,
        before_ack_loss.revision + 1
    );
    eprintln!(
        "DUR-00 WP1 acknowledgement-loss service gate=FLEKTOR_TEST_SERVICES=1+Docker cut=after-PostgreSQL-COMMIT-before-client-response retry_identity=durable-cut-commit-ack-loss state={after_ack_projection:?}"
    );
    store.pool().close().await;
}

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

fn migration_pins_digest(pins: &ExecutionPins) -> String {
    let encoded = serde_json::to_vec(pins).expect("encode execution pins");
    let mut hasher = Sha256::new();
    hasher.update(b"flektor-execution-pins-v1\0");
    hasher.update(encoded);
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

#[tokio::test]
async fn migration_commit_persists_target_snapshot_journal_and_receipt_together() {
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL migration apply: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL migration apply: Docker is unavailable");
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
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let store = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("connect PostgreSQL");
    PostgresMigrator::new(store.pool().clone())
        .migrate()
        .await
        .expect("migrate PostgreSQL schema");
    let scope = ProductScope::new("tenant", "migration-apply", "test").expect("scope");
    let execution = ExecutionRef::new("postgres-migration-apply", "run-0").expect("execution");
    let source_document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "migration-apply".into(),
            ..Workflow::default()
        },
        Vec::new(),
    );
    let source_artifact =
        DefinitionArtifact::from_workflow_document(&source_document, DefinitionProvenance::local());
    let source_binding = ExecutionBinding::new(
        scope.clone(),
        "migration-apply",
        Version::new(1, 0, 0),
        source_artifact.digest.clone(),
    )
    .expect("source binding");
    let snapshot = FeatureDecisionSnapshot::empty();
    let mut before: ExecutionView = serde_json::from_value(json!({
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
            "namespace": "migration-apply",
            "environment": "test",
            "workflowId": "migration-apply",
            "version": "1.0.0",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("source execution view");
    before.execution = execution.clone();
    before.metadata.execution = execution.clone();
    before.metadata.scope = scope.clone();
    before.metadata.now = Some(Utc::now());
    before.definition = Arc::new(source_document.clone());
    before.definition_hash =
        DefinitionHash::new(DocumentHash::definition_hash(&source_document).expect("source hash"))
            .expect("source definition hash");
    before.pins.definition = Some(source_binding);
    before.pins.definition_provenance = Some(source_artifact.provenance.clone());
    let started = store
        .start(
            &NodeContext::new(),
            StartRequest::new(before.clone(), Vec::new()),
        )
        .await
        .expect("start execution");
    let target_document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "migration-apply".into(),
            ..Workflow::default()
        },
        Vec::new(),
    );
    let target_artifact =
        DefinitionArtifact::from_workflow_document(&target_document, DefinitionProvenance::local());
    let target_binding = ExecutionBinding::new(
        scope.clone(),
        "migration-apply",
        Version::new(1, 1, 0),
        target_artifact.digest.clone(),
    )
    .expect("target binding");
    let command_id = "migration-command-1";
    let fingerprint = format!("sha256:{}", "b".repeat(64));
    let claim = match store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            identity: ControlReceiptIdentity {
                scope: scope.clone(),
                execution: execution.clone(),
                command_id: command_id.into(),
            },
            fingerprint: fingerprint.clone(),
            owner_id: "migration-host".into(),
            lease_ms: 30_000,
        })
        .await
        .expect("claim migration receipt")
    {
        ControlReceiptClaimOutcome::Claimed { claim } => claim,
        outcome => panic!("expected migration receipt claim, got {outcome:?}"),
    };
    let now = Utc::now();
    let mut after = started.view.clone();
    after.revision += 1;
    after.metadata.version = "1.1.0".into();
    after.metadata.now = Some(now);
    let target_definition_hash =
        DefinitionHash::new(DocumentHash::definition_hash(&target_document).expect("target hash"))
            .expect("target definition hash");
    after.definition = Arc::new(target_document);
    after.definition_hash = target_definition_hash.clone();
    after.pins.definition = Some(target_binding);
    after.pins.definition_provenance = Some(target_artifact.provenance);
    after.pins.operators.insert(
        "core.mapping".into(),
        OperatorPin::native(
            "core.mapping",
            "1",
            format!("sha256:{}", "d".repeat(64)),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
        ),
    );
    let receipt = MigrationReceipt {
        migration_id: "mig_postgres_fixture".into(),
        scope: scope.clone(),
        execution: execution.clone(),
        command_id: command_id.into(),
        expected_revision: Some(started.view.revision as i64),
        principal: Some("migration-test-operator".into()),
        source_ref: MigrationVersionDigest {
            workflow_id: "migration-apply".into(),
            version: "1.0.0".into(),
            digest: source_artifact.digest.to_string(),
        },
        target_ref: MigrationVersionDigest {
            workflow_id: "migration-apply".into(),
            version: "1.1.0".into(),
            digest: target_artifact.digest.to_string(),
        },
        plan_digest: format!("sha256:{}", "c".repeat(64)),
        pin_digest_before: migration_pins_digest(&started.view.pins),
        pin_digest_after: migration_pins_digest(&after.pins),
        transform_id: "identity".into(),
        transform_version: 1,
        applied_revision: after.revision,
        applied_at: now,
    };
    let mut delta = TransitionDelta::from_transition(
        &started.view,
        &after,
        "migration-transition-1",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("migration delta");
    delta.control_receipt = Some(ControlReceiptCommit {
        claim,
        receipt_template: serde_json::to_vec(&receipt).expect("receipt JSON"),
    });
    delta.state_migration = Some(StateMigrationCommit {
        receipt: receipt.clone(),
        target_definition: Arc::clone(&after.definition),
    });

    // Act
    sqlx::query(
        "CREATE FUNCTION flektor_block_migration_receipt() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(1510114::bigint);
             RETURN NEW;
         END;
         $$",
    )
    .execute(store.pool())
    .await
    .expect("install transaction-cut trigger function");
    sqlx::query(
        "CREATE TRIGGER flektor_block_migration_receipt_trigger
         BEFORE INSERT ON flektor_migration_receipts
         FOR EACH ROW EXECUTE FUNCTION flektor_block_migration_receipt()",
    )
    .execute(store.pool())
    .await
    .expect("install transaction-cut trigger");
    let mut advisory_lock = store
        .pool()
        .acquire()
        .await
        .expect("acquire advisory-lock connection");
    sqlx::query("SELECT pg_advisory_lock(1510114::bigint)")
        .execute(&mut *advisory_lock)
        .await
        .expect("hold migration receipt advisory lock");
    let commit_store = store.clone();
    let commit_context = NodeContext::new();
    let commit_delta = delta.clone();
    let mut interrupted_commit = tokio::spawn(async move {
        commit_store
            .commit_state_migration(&commit_context, commit_delta, Effects::default())
            .await
    });
    let blocked_backend = TimeTimeout(Duration::from_secs(10), async {
        loop {
            if let Some(pid) = sqlx::query_scalar::<_, i32>(
                "SELECT pid FROM pg_stat_activity
                 WHERE pid <> pg_backend_pid()
                   AND wait_event_type = 'Lock'
                   AND position('flektor_migration_receipts' in query) > 0
                 ORDER BY backend_start DESC
                 LIMIT 1",
            )
            .fetch_optional(&mut *advisory_lock)
            .await
            .expect("find blocked migration transaction")
            {
                break pid;
            }
            if interrupted_commit.is_finished() {
                match (&mut interrupted_commit).await {
                    Ok(Ok(_)) => panic!("migration transaction committed before its receipt write"),
                    Ok(Err(error)) => {
                        panic!("migration transaction failed before its receipt write: {error}")
                    }
                    Err(error) => panic!(
                        "migration transaction task stopped before its receipt write: {error}"
                    ),
                }
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("migration transaction reached its receipt write");
    let backend_terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(blocked_backend)
        .fetch_one(&mut *advisory_lock)
        .await
        .expect("terminate blocked migration transaction");
    assert!(backend_terminated);
    assert!(
        interrupted_commit
            .await
            .expect("interrupted commit task")
            .is_err()
    );
    sqlx::query("SELECT pg_advisory_unlock(1510114::bigint)")
        .execute(&mut *advisory_lock)
        .await
        .expect("release migration receipt advisory lock");
    drop(advisory_lock);
    let unchanged = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load after interrupted commit")
        .expect("execution survives interrupted commit");
    let events_after_interruption = store
        .replay_events(&NodeContext::new(), &execution)
        .await
        .expect("read journal after interrupted commit");
    assert_eq!(unchanged.revision, started.view.revision);
    assert_eq!(unchanged.metadata.version, "1.0.0");
    assert!(
        !events_after_interruption
            .iter()
            .any(|event| event.kind == "execution.migrated")
    );
    assert!(
        store
            .get_migration_receipt(&scope, &receipt.migration_id)
            .await
            .expect("lookup receipt after interrupted commit")
            .is_none()
    );

    // Interrupt again after the snapshot and both receipts have been written
    // inside the transaction, while the journal append is blocked.
    sqlx::query(
        "DROP TRIGGER flektor_block_migration_receipt_trigger ON flektor_migration_receipts",
    )
    .execute(store.pool())
    .await
    .expect("remove receipt transaction-cut trigger");
    sqlx::query("DROP FUNCTION flektor_block_migration_receipt()")
        .execute(store.pool())
        .await
        .expect("remove receipt transaction-cut function");
    sqlx::query(
        "CREATE FUNCTION flektor_block_migration_event() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(1510115::bigint);
             RETURN NEW;
         END;
         $$",
    )
    .execute(store.pool())
    .await
    .expect("install journal transaction-cut trigger function");
    sqlx::query(
        "CREATE TRIGGER flektor_block_migration_event_trigger
         BEFORE INSERT ON flektor_execution_events
         FOR EACH ROW EXECUTE FUNCTION flektor_block_migration_event()",
    )
    .execute(store.pool())
    .await
    .expect("install journal transaction-cut trigger");
    let mut journal_lock = store
        .pool()
        .acquire()
        .await
        .expect("acquire journal advisory-lock connection");
    sqlx::query("SELECT pg_advisory_lock(1510115::bigint)")
        .execute(&mut *journal_lock)
        .await
        .expect("hold migration journal advisory lock");
    let commit_store = store.clone();
    let commit_context = NodeContext::new();
    let commit_delta = delta.clone();
    let interrupted_after_receipts = tokio::spawn(async move {
        commit_store
            .commit_state_migration(&commit_context, commit_delta, Effects::default())
            .await
    });
    let journal_backend = TimeTimeout(Duration::from_secs(10), async {
        loop {
            if let Some(pid) = sqlx::query_scalar::<_, i32>(
                "SELECT pid FROM pg_stat_activity
                 WHERE pid <> pg_backend_pid()
                   AND wait_event_type = 'Lock'
                   AND position('flektor_execution_events' in query) > 0
                 ORDER BY backend_start DESC
                 LIMIT 1",
            )
            .fetch_optional(&mut *journal_lock)
            .await
            .expect("find migration transaction blocked on journal append")
            {
                break pid;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("migration transaction reached its journal append");
    let journal_backend_terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(journal_backend)
        .fetch_one(&mut *journal_lock)
        .await
        .expect("terminate migration transaction after receipt writes");
    assert!(journal_backend_terminated);
    assert!(
        interrupted_after_receipts
            .await
            .expect("interrupted after-receipt commit task")
            .is_err()
    );
    sqlx::query("SELECT pg_advisory_unlock(1510115::bigint)")
        .execute(&mut *journal_lock)
        .await
        .expect("release migration journal advisory lock");
    drop(journal_lock);
    sqlx::query("DROP TRIGGER flektor_block_migration_event_trigger ON flektor_execution_events")
        .execute(store.pool())
        .await
        .expect("remove journal transaction-cut trigger");
    sqlx::query("DROP FUNCTION flektor_block_migration_event()")
        .execute(store.pool())
        .await
        .expect("remove journal transaction-cut function");
    let unchanged_after_receipts = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load after interruption at journal append")
        .expect("execution survives second interruption");
    let events_after_receipt_interruption = store
        .replay_events(&NodeContext::new(), &execution)
        .await
        .expect("read journal after second interruption");
    assert_eq!(unchanged_after_receipts.revision, started.view.revision);
    assert_eq!(unchanged_after_receipts.metadata.version, "1.0.0");
    assert!(
        events_after_receipt_interruption
            .iter()
            .all(|event| event.kind != "execution.migrated")
    );
    assert!(
        store
            .get_migration_receipt(&scope, &receipt.migration_id)
            .await
            .expect("lookup receipt after second interruption")
            .is_none()
    );

    let acknowledged_response = store
        .commit_state_migration(&NodeContext::new(), delta, Effects::default())
        .await
        .expect("atomic migration commit");
    drop(acknowledged_response);
    store.pool().close().await;
    let reopened = PostgresStorage::connect(options, &resolver)
        .await
        .expect("reopen PostgreSQL store");
    let loaded = reopened
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load migrated execution")
        .expect("execution exists");
    let events = reopened
        .replay_events(&NodeContext::new(), &execution)
        .await
        .expect("read migration journal");
    let persisted_receipt = reopened
        .get_migration_receipt(&scope, &receipt.migration_id)
        .await
        .expect("lookup migration receipt")
        .expect("migration receipt exists");

    // Assert
    assert_eq!(loaded.revision, after.revision);
    assert_eq!(loaded.metadata.version, "1.1.0");
    assert_eq!(loaded.definition_hash, target_definition_hash);
    assert_eq!(loaded.pins, after.pins);
    assert_eq!(
        loaded.pins.definition.as_ref().unwrap().version,
        Version::new(1, 1, 0)
    );
    let event = events.last().expect("migration event");
    assert_eq!(event.kind, "execution.migrated");
    assert_eq!(
        event.migration.as_ref().unwrap().migration_id,
        receipt.migration_id
    );
    let stored_definition: serde_json::Value = sqlx::query_scalar(
        "SELECT definition_json FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(reopened.pool())
    .await
    .expect("read migrated definition");
    assert_eq!(
        stored_definition,
        serde_json::to_value(&*after.definition).expect("encode target definition")
    );
    assert_eq!(persisted_receipt.fingerprint, fingerprint);
    assert_eq!(persisted_receipt.receipt, receipt);
    assert_eq!(
        persisted_receipt.receipt.pin_digest_before,
        migration_pins_digest(&started.view.pins)
    );
    assert_eq!(
        persisted_receipt.receipt.pin_digest_after,
        migration_pins_digest(&after.pins)
    );
    let now = Utc::now();
    let mut terminal = loaded.clone();
    terminal.revision += 1;
    terminal.status = WorkflowStatus::Succeeded;
    terminal.finished_at = Some(now);
    terminal.metadata.now = Some(now);
    let terminal_delta = TransitionDelta::from_transition(
        &loaded,
        &terminal,
        "migration-finish-transition",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("terminal transition");
    reopened
        .commit_delta(&NodeContext::new(), terminal_delta, Effects::default())
        .await
        .expect("finish migrated execution");
    let definition_after_ordinary_commit: serde_json::Value = sqlx::query_scalar(
        "SELECT definition_json FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(reopened.pool())
    .await
    .expect("read definition after ordinary commit");
    assert_eq!(definition_after_ordinary_commit, stored_definition);
    let mut journal_context = NodeContext::new();
    journal_context.execution = ExecutionContext {
        scope: scope.clone(),
        execution: execution.clone(),
        ..ExecutionContext::default()
    };
    let journal_request = ExternalExecutionJournalRequest {
        connector: "ssh".into(),
        invocation_id: "migration-purge-invocation".into(),
        fingerprint: format!("sha256:{}", "f".repeat(64)),
    };
    let journal_claim = reopened
        .claim_external_execution(&journal_context, journal_request)
        .await
        .expect("claim external execution receipt");
    let ExternalExecutionJournalClaimOutcome::Claimed { claim } = journal_claim else {
        panic!("new external execution must acquire a claim");
    };
    reopened
        .complete_external_execution(&journal_context, &claim, b"provider receipt")
        .await
        .expect("persist external execution receipt");
    let mut purge_context = NodeContext::new();
    purge_context.execution.scope = scope.clone();
    purge_context.execution.execution = execution.clone();
    let journal_only = reopened
        .purge_execution(&purge_context, &execution, PurgeScope::JournalOnly)
        .await
        .expect("purge journal while retaining external receipt");
    assert_eq!(journal_only.receipts_removed, 0);
    let external_receipts_after_journal_purge: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_external_execution_journal
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(reopened.pool())
    .await
    .expect("count external receipts after journal-only purge");
    assert_eq!(external_receipts_after_journal_purge, 1);
    let result_and_journal = reopened
        .purge_execution(&purge_context, &execution, PurgeScope::ResultAndJournal)
        .await
        .expect("purge result and journal with external receipt");
    assert_eq!(result_and_journal.receipts_removed, 1);
    assert!(result_and_journal.result_removed);
    let purge = reopened
        .purge_execution(&purge_context, &execution, PurgeScope::Everything)
        .await
        .expect("purge execution after retention");
    assert!(purge.receipts_removed >= 2);
    assert!(
        reopened
            .get_migration_receipt(&scope, &receipt.migration_id)
            .await
            .expect("lookup purged migration receipt")
            .is_none()
    );
    let external_receipts_after_purge: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_external_execution_journal
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(reopened.pool())
    .await
    .expect("count external receipts after purge");
    assert_eq!(external_receipts_after_purge, 0);
    reopened.pool().close().await;
}

/// Applies the migrations before `version` as the migrator of an earlier release did.
async fn migrate_before(storage: &PostgresStorage, version: i64) {
    sqlx::raw_sql(
        "CREATE TABLE flektor_schema_migrations (
            version BIGINT PRIMARY KEY,
            checksum TEXT NOT NULL,
            applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )",
    )
    .execute(storage.pool())
    .await
    .expect("create migration history");
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/migrations");
    let mut paths = read_dir(directory)
        .expect("list migrations")
        .map(|entry| entry.expect("migration entry").path())
        .collect::<Vec<_>>();
    paths.sort();
    for path in paths {
        let name = path.file_name().expect("migration name").to_string_lossy();
        let applied: i64 = name[..4].parse().expect("migration version");
        if applied >= version {
            break;
        }
        let source = read_to_string(&path).expect("read migration");
        let checksum = format!("sha256:{}", hex::encode(Sha256::digest(source.as_bytes())));
        sqlx::raw_sql(AssertSqlSafe(source))
            .execute(storage.pool())
            .await
            .expect("apply earlier migration");
        sqlx::query("INSERT INTO flektor_schema_migrations (version, checksum) VALUES ($1, $2)")
            .bind(applied)
            .bind(checksum)
            .execute(storage.pool())
            .await
            .expect("record earlier migration");
    }
}

async fn table_count(storage: &PostgresStorage) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM pg_tables WHERE schemaname = current_schema()")
        .fetch_one(storage.pool())
        .await
        .expect("count tables")
}

#[tokio::test]
async fn table_consolidation_refuses_to_drop_a_table_with_data() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let current = connect(&dsn).await;
    sqlx::raw_sql("CREATE DATABASE earlier_release")
        .execute(current.pool())
        .await
        .expect("create earlier database");
    let earlier = connect(&dsn.replace("/postgres?", "/earlier_release?")).await;
    migrate_before(&earlier, 53).await;
    let migrator = PostgresMigrator::new(earlier.pool().clone());
    let tables_before = table_count(&earlier).await;

    // Act
    let mut refusals = Vec::new();
    for (table, row) in DROPPED_TABLE_ROWS {
        // The replica role skips foreign keys, so a row needs no parent rows.
        sqlx::raw_sql(AssertSqlSafe(format!(
            "BEGIN; SET LOCAL session_replication_role = replica; INSERT INTO {table} {row}; COMMIT"
        )))
        .execute(earlier.pool())
        .await
        .expect("seed dropped table");
        let refused = migrator.migrate().await.is_err();
        let version = migrator.status().await.expect("migration status").version;
        let removed = sqlx::query(AssertSqlSafe(format!("DELETE FROM {table}")))
            .execute(earlier.pool())
            .await
            .expect("empty dropped table")
            .rows_affected();
        refusals.push((table, refused, version, removed));
    }
    let report = migrator.migrate().await.expect("migrate empty tables");
    let tables_after = table_count(&earlier).await;
    let new_database_tables = table_count(&current).await;

    // Assert
    assert_eq!(
        refusals,
        DROPPED_TABLE_ROWS.map(|(table, _)| (table, true, 52, 1))
    );
    assert_eq!(report.applied_versions, vec![53, 54]);
    assert_eq!(tables_before, 83);
    assert_eq!(tables_after, 75);
    assert_eq!(new_database_tables, 75);
}

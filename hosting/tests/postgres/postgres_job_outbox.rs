#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::{collections::BTreeSet, env, sync::Arc, time::Duration};
use tokio::time::timeout as TimeTimeout;

use chrono::Utc;
use flektor_contracts::domain::{
    context::{
        DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeContext, ProductScope,
        TransitionId,
    },
    error::CoreError,
    state::{Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION},
};
use flektor_contracts::ports::{JobConsumer, JobQueue, MAX_JOB_DELIVERY_ATTEMPTS};
use flektor_host::storage_postgres_implementation::{
    PostgresJobOutbox, PostgresJobQueue, PostgresModuleSet, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use sqlx::Row;
use testcontainers_modules::postgres::Postgres;
use tokio::sync::Barrier;
use tokio::task::yield_now;

struct TestSecretResolver {
    dsn: String,
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/test-dsn" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ));
        }
        Ok(self.dsn.as_bytes().to_vec())
    }
}

#[tokio::test]
async fn postgres_outbox_leases_confirms_retries_and_acknowledges_jobs() {
    // Arrange
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL job outbox: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresModuleSet::all())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS options");
    let storage = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("connect PostgreSQL");
    storage
        .migrate_schema()
        .await
        .expect("run PostgreSQL migrations");
    let execution = ExecutionRef::new("job-execution", "run-0").expect("execution identity");
    let scope = ProductScope::new("org-a", "project-a", "production").expect("product scope");
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'running', 0, '{}'::jsonb, '{}'::jsonb, $7)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("workflow-a")
    .bind(Utc::now())
    .execute(storage.pool())
    .await
    .expect("insert execution authority row");
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new("invocation-a").expect("job invocation id"),
        namespace: "test".into(),
        environment: scope.environment.clone(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::new("sha256:test").expect("job definition hash"),
        transition_id: TransitionId::new("transition-a").expect("job transition id"),
        node: JobNodeRef::named("root").expect("job node reference"),
        kind: JobKind::WorkflowCallCancellation,
    };
    let metadata = ExecutionContext {
        execution: execution.clone(),
        scope,
        invocation_id: job.invocation_id.to_string(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&execution, "invocation-a", &metadata);
    let outbox = PostgresJobOutbox::new(storage.clone());

    // Act
    let source_id = outbox
        .enqueue(&context, job.clone(), Duration::ZERO)
        .await
        .expect("enqueue job in PostgreSQL");
    let durable_stats = outbox
        .durable_backlog_stats()
        .await
        .expect("observe deliverable durable PostgreSQL outboxes");
    assert_eq!(durable_stats.len(), 5);
    assert!(
        durable_stats
            .iter()
            .all(|stats| stats.kind.as_str() != "execution")
    );
    let job_stats = durable_stats
        .iter()
        .find(|stats| stats.kind.as_str() == "job")
        .expect("job outbox observation");
    assert_eq!(job_stats.pending, 1);
    drop(outbox);
    storage.pool().close().await;
    let reopened_storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("reopen PostgreSQL storage after worker restart");
    let outbox = PostgresJobOutbox::new(reopened_storage);
    let leased = outbox
        .lease_pending("relay-a", Duration::from_secs(5), 1)
        .await
        .expect("lease pending job");
    assert_eq!(leased.len(), 1);
    assert!(matches!(
        leased[0].job.kind,
        JobKind::WorkflowCallCancellation
    ));
    let second_lease = outbox
        .lease_pending("relay-b", Duration::from_secs(5), 1)
        .await
        .expect("do not lease an active job twice");
    outbox
        .confirm_published(&source_id, &leased[0].lease_token, "flektor.jobs", 0, 7)
        .await
        .expect("record Kafka publish confirmation");
    outbox
        .confirm_published(&source_id, &leased[0].lease_token, "flektor.jobs", 0, 7)
        .await
        .expect("accept a repeated publish receipt");
    let retry_id = outbox
        .enqueue_retry(&context, &source_id, job, Duration::ZERO)
        .await
        .expect("persist retry before acknowledging the source");
    outbox
        .delete_acknowledged(&source_id)
        .await
        .expect("delete durable source after its offset commit");
    let duplicate_ack = outbox.acknowledge(&source_id).await;
    let stats = outbox.stats().await.expect("read outbox stats");

    // Assert
    assert!(second_lease.is_empty());
    assert_ne!(source_id, retry_id);
    assert!(duplicate_ack.is_ok());
    assert_eq!(stats.pending, 1);
    assert!(stats.bytes > 0);
    assert_eq!(stats.unpublished, 1);
    assert!(stats.unpublished_bytes > 0);
    assert!(stats.unpublished_oldest_age_seconds.is_some());
    assert!(
        outbox
            .lease_pending("relay-c", Duration::from_secs(5), 1)
            .await
            .expect("lease retry")
            .iter()
            .any(|retry| {
                retry.job_id == retry_id
                    && matches!(retry.job.kind, JobKind::WorkflowCallCancellation)
            })
    );
}

#[tokio::test]
async fn postgres_outbox_batches_lease_updates_and_skips_locked_rows() {
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL outbox batch: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresModuleSet::all())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS options");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage
        .migrate_schema()
        .await
        .expect("run PostgreSQL migrations");
    let execution = ExecutionRef::new("batch-execution", "run-0").expect("execution identity");
    let scope = ProductScope::new("org-a", "project-a", "production").expect("product scope");
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'running', 0, '{}'::jsonb, '{}'::jsonb, $7)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("workflow-batch")
    .bind(Utc::now())
    .execute(storage.pool())
    .await
    .expect("insert execution authority row");
    let metadata = ExecutionContext {
        execution: execution.clone(),
        scope: scope.clone(),
        invocation_id: "batch-invocation".into(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&execution, "batch-invocation", &metadata);
    let outbox = PostgresJobOutbox::new(storage.clone());
    for index in 0..256 {
        let job = Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: execution.clone(),
            invocation_id: InvocationId::new(format!("batch-invocation-{index}"))
                .expect("job invocation id"),
            namespace: "test".into(),
            environment: scope.environment.clone(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::new("sha256:batch").expect("job definition hash"),
            transition_id: TransitionId::new(format!("batch-transition-{index}"))
                .expect("job transition id"),
            node: JobNodeRef::named("root").expect("job node reference"),
            kind: JobKind::WorkflowCallCancellation,
        };
        outbox
            .enqueue(&context, job, Duration::ZERO)
            .await
            .expect("enqueue batch job");
    }
    sqlx::query("CREATE TABLE flektor_test_outbox_update_count (statement_count BIGINT NOT NULL)")
        .execute(storage.pool())
        .await
        .expect("create statement counter");
    sqlx::query("INSERT INTO flektor_test_outbox_update_count VALUES (0)")
        .execute(storage.pool())
        .await
        .expect("initialize statement counter");
    sqlx::query(
        "CREATE FUNCTION flektor_test_count_outbox_update() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             UPDATE flektor_test_outbox_update_count SET statement_count = statement_count + 1;
             RETURN NULL;
         END;
         $$",
    )
    .execute(storage.pool())
    .await
    .expect("create statement counter function");
    sqlx::query(
        "CREATE TRIGGER flektor_test_outbox_update_count
         AFTER UPDATE ON flektor_internal_job_outbox
         FOR EACH STATEMENT EXECUTE FUNCTION flektor_test_count_outbox_update()",
    )
    .execute(storage.pool())
    .await
    .expect("count outbox update statements");

    let barrier = Arc::new(Barrier::new(3));
    let first_outbox = outbox.clone();
    let first_barrier = Arc::clone(&barrier);
    let first = tokio::spawn(async move {
        first_barrier.wait().await;
        first_outbox
            .lease_pending("relay-a", Duration::from_secs(60), 256)
            .await
            .expect("lease first batch")
    });
    let second_outbox = outbox.clone();
    let second_barrier = Arc::clone(&barrier);
    let second = tokio::spawn(async move {
        second_barrier.wait().await;
        second_outbox
            .lease_pending("relay-b", Duration::from_secs(60), 256)
            .await
            .expect("lease competing batch")
    });
    barrier.wait().await;
    let first_leases = first.await.expect("first batch task");
    let second_leases = second.await.expect("competing batch task");

    let first_ids = first_leases
        .iter()
        .map(|lease| lease.job_id.as_str())
        .collect::<BTreeSet<_>>();
    let second_ids = second_leases
        .iter()
        .map(|lease| lease.job_id.as_str())
        .collect::<BTreeSet<_>>();
    assert!(first_ids.is_disjoint(&second_ids));
    assert_eq!(first_ids.len() + second_ids.len(), 256);
    let tokens = first_leases
        .iter()
        .chain(&second_leases)
        .map(|lease| lease.lease_token.as_str())
        .collect::<BTreeSet<_>>();
    assert_eq!(tokens.len(), 256);

    let updated_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND attempts = 1
           AND lease_owner IS NOT NULL AND lease_token IS NOT NULL
           AND lease_expires_at > clock_timestamp()",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("verify batch lease fields");
    let update_statements: i64 =
        sqlx::query_scalar("SELECT statement_count FROM flektor_test_outbox_update_count")
            .fetch_one(storage.pool())
            .await
            .expect("read update statement count");
    let expected_update_statements = [&first_leases, &second_leases]
        .into_iter()
        .filter(|leases| !leases.is_empty())
        .count() as i64;
    assert_eq!(updated_rows, 256);
    assert_eq!(update_statements, expected_update_statements);

    let mixed_job = |suffix: &str| Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new(format!("mixed-invocation-{suffix}"))
            .expect("job invocation id"),
        namespace: "test".into(),
        environment: scope.environment.clone(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::new("sha256:mixed").expect("job definition hash"),
        transition_id: TransitionId::new(format!("mixed-transition-{suffix}"))
            .expect("job transition id"),
        node: JobNodeRef::named("root").expect("job node reference"),
        kind: JobKind::WorkflowCallCancellation,
    };
    let mut accepted_ids = BTreeSet::new();
    for suffix in ["accepted-a", "accepted-b"] {
        accepted_ids.insert(
            outbox
                .enqueue(&context, mixed_job(suffix), Duration::ZERO)
                .await
                .expect("enqueue mixed batch job"),
        );
    }
    let attempt_limited_id = outbox
        .enqueue(&context, mixed_job("attempt-limited"), Duration::ZERO)
        .await
        .expect("enqueue attempt-limited job");
    sqlx::query("UPDATE flektor_internal_job_outbox SET attempts = $2 WHERE job_id = $1")
        .bind(&attempt_limited_id)
        .bind(i32::try_from(MAX_JOB_DELIVERY_ATTEMPTS).expect("attempt limit fits in i32"))
        .execute(storage.pool())
        .await
        .expect("set attempt-limited job attempts");
    let invalid_payload_id = "invalid-mixed-payload";
    sqlx::query(
        "INSERT INTO flektor_internal_job_outbox
         (job_id, execution_id, run_id, organization_id, project_id, environment,
          transition_id, item_index, job_json, available_at, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, 0, '{}'::jsonb,
                 clock_timestamp(), clock_timestamp())",
    )
    .bind(invalid_payload_id)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("mixed-transition-invalid")
    .execute(storage.pool())
    .await
    .expect("insert invalid payload row");
    sqlx::query("UPDATE flektor_test_outbox_update_count SET statement_count = 0")
        .execute(storage.pool())
        .await
        .expect("reset mixed update statement count");

    let mixed_leases = outbox
        .lease_pending("relay-mixed", Duration::from_secs(60), 3)
        .await
        .expect("lease valid jobs around quarantined rows");
    let mixed_ids = mixed_leases
        .iter()
        .map(|lease| lease.job_id.clone())
        .collect::<BTreeSet<_>>();
    let mixed_tokens = mixed_leases
        .iter()
        .map(|lease| lease.lease_token.as_str())
        .collect::<BTreeSet<_>>();
    let quarantined_rows = sqlx::query(
        "SELECT job_id, quarantine_reason FROM flektor_internal_job_outbox
         WHERE quarantined_at IS NOT NULL ORDER BY job_id",
    )
    .fetch_all(storage.pool())
    .await
    .expect("read quarantined rows")
    .into_iter()
    .map(|row| {
        (
            row.try_get::<String, _>("job_id")
                .expect("quarantined job id"),
            row.try_get::<String, _>("quarantine_reason")
                .expect("quarantine reason"),
        )
    })
    .collect::<Vec<_>>();
    let update_statements_after_mixed: i64 =
        sqlx::query_scalar("SELECT statement_count FROM flektor_test_outbox_update_count")
            .fetch_one(storage.pool())
            .await
            .expect("read mixed update statement count");
    let stats = outbox.stats().await.expect("read mixed outbox stats");
    for lease in &mixed_leases {
        let row = sqlx::query(
            "SELECT attempts, lease_owner, lease_token,
                    lease_expires_at > clock_timestamp() AS lease_is_live
             FROM flektor_internal_job_outbox WHERE job_id = $1",
        )
        .bind(&lease.job_id)
        .fetch_one(storage.pool())
        .await
        .expect("read mixed batch lease fields");
        assert_eq!(row.try_get::<i32, _>("attempts").expect("attempts"), 1);
        assert_eq!(
            row.try_get::<String, _>("lease_owner")
                .expect("lease owner"),
            "relay-mixed"
        );
        assert_eq!(
            row.try_get::<String, _>("lease_token")
                .expect("lease token"),
            lease.lease_token
        );
        assert!(
            row.try_get::<bool, _>("lease_is_live")
                .expect("lease expiry")
        );
    }

    assert_eq!(mixed_leases.len(), 2);
    assert_eq!(mixed_ids, accepted_ids);
    assert_eq!(mixed_tokens.len(), 2);
    assert!(
        mixed_leases
            .iter()
            .all(|lease| lease.lease_token.len() == 36)
    );
    assert_eq!(
        quarantined_rows,
        vec![
            (invalid_payload_id.into(), "invalid_payload".into()),
            (attempt_limited_id, "attempt_limit".into()),
        ]
    );
    assert_eq!(stats.quarantined, 2);
    assert_eq!(update_statements_after_mixed, 3);
}

#[tokio::test]
async fn postgres_job_queue_fences_acknowledgement_and_retries() {
    // Arrange
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL Host queue: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresModuleSet::all())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS options");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage
        .migrate_schema()
        .await
        .expect("run PostgreSQL migrations");
    let execution = ExecutionRef::new("queue-execution", "run-0").expect("execution identity");
    let scope = ProductScope::new("org-a", "project-a", "production").expect("product scope");
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'running', 0, '{}'::jsonb, '{}'::jsonb, $7)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("workflow-queue")
    .bind(Utc::now())
    .execute(storage.pool())
    .await
    .expect("insert execution authority row");
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new("queue-invocation").expect("job invocation id"),
        namespace: "test".into(),
        environment: scope.environment.clone(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::new("sha256:test").expect("job definition hash"),
        transition_id: TransitionId::new("queue-transition").expect("job transition id"),
        node: JobNodeRef::named("root").expect("job node reference"),
        kind: JobKind::default(),
    };
    let metadata = ExecutionContext {
        execution: execution.clone(),
        scope,
        invocation_id: job.invocation_id.to_string(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&execution, "queue-invocation", &metadata);
    let queue = PostgresJobQueue::new(storage);

    // Act
    queue
        .enqueue(&context, job)
        .await
        .expect("enqueue through Host JobQueue");
    let mut delivery = queue
        .receive_batch(&context, 1)
        .await
        .expect("receive queued job");
    let first = delivery.pop().expect("one queued job");
    first
        .control
        .retry(
            &context,
            &CoreError::Queue {
                reason: "retry test".into(),
            },
            Duration::ZERO,
        )
        .await
        .expect("persist retry under the lease fence");
    let stale_ack = first.control.ack(&context).await;
    let mut retry = queue
        .receive_batch(&context, 1)
        .await
        .expect("receive retried job");
    let retried = retry.pop().expect("one retried job");
    retried
        .control
        .ack(&context)
        .await
        .expect("acknowledge retried job");
    let drained = queue
        .receive_batch(&context, 1)
        .await
        .expect("confirm queue drained");

    // Assert
    assert!(matches!(stale_ack, Err(CoreError::InvalidFencing)));
    assert!(drained.is_empty());
}

#[tokio::test]
async fn postgres_job_queue_quarantines_poison_and_bounds_crash_redelivery() {
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP PostgreSQL job quarantine: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresModuleSet::all())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS options");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage
        .migrate_schema()
        .await
        .expect("run PostgreSQL migrations");
    let execution = ExecutionRef::new("quarantine-execution", "run-0").expect("execution");
    let scope = ProductScope::new("org-a", "project-a", "production").expect("scope");
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'running', 0, '{}'::jsonb, '{}'::jsonb, $7)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("workflow-quarantine")
    .bind(Utc::now())
    .execute(storage.pool())
    .await
    .expect("insert execution authority row");
    let context = NodeContext::new().with_execution(
        &execution,
        "quarantine-invocation",
        &ExecutionContext {
            execution: execution.clone(),
            scope: scope.clone(),
            invocation_id: "quarantine-invocation".into(),
            ..ExecutionContext::default()
        },
    );
    let make_job = |name: &str| Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new(format!("invocation-{name}")).expect("job invocation id"),
        namespace: "test".into(),
        environment: scope.environment.clone(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::new("sha256:test").expect("job definition hash"),
        transition_id: TransitionId::new(format!("transition-{name}")).expect("job transition id"),
        node: JobNodeRef::named("root").expect("job node reference"),
        kind: JobKind::default(),
    };
    let outbox = PostgresJobOutbox::new(storage.clone());
    let queue = PostgresJobQueue::new(storage.clone());
    let poison_id = outbox
        .enqueue(&context, make_job("poison"), Duration::ZERO)
        .await
        .expect("enqueue poison candidate");
    let valid = make_job("valid");
    outbox
        .enqueue(&context, valid.clone(), Duration::ZERO)
        .await
        .expect("enqueue valid candidate");
    sqlx::query("UPDATE flektor_internal_job_outbox SET job_json = '{}'::jsonb WHERE job_id = $1")
        .bind(&poison_id)
        .execute(storage.pool())
        .await
        .expect("corrupt job payload");

    let deliveries = queue
        .receive_batch(&context, 2)
        .await
        .expect("poison row is quarantined while later rows are leased");
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].job.transition_id, valid.transition_id);
    deliveries[0]
        .control
        .ack(&context)
        .await
        .expect("acknowledge valid row");
    let poison_reason: String = sqlx::query_scalar(
        "SELECT quarantine_reason FROM flektor_internal_job_outbox WHERE job_id = $1",
    )
    .bind(&poison_id)
    .fetch_one(storage.pool())
    .await
    .expect("read poison quarantine reason");
    assert_eq!(poison_reason, "invalid_payload");

    let crashed_id = outbox
        .enqueue(&context, make_job("crashed"), Duration::ZERO)
        .await
        .expect("enqueue abandoned job");
    sqlx::query(
        "UPDATE flektor_internal_job_outbox
         SET attempts = $2, lease_owner = 'crashed-worker', lease_token = 'crashed-token',
             lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE job_id = $1",
    )
    .bind(&crashed_id)
    .bind(i32::try_from(MAX_JOB_DELIVERY_ATTEMPTS).expect("attempt count"))
    .execute(storage.pool())
    .await
    .expect("simulate crash after the final claimed attempt");
    let no_ninth_delivery = queue
        .receive_batch(&context, 1)
        .await
        .expect("final claimed attempt is quarantined before another dispatch");
    let crash_reason: String = sqlx::query_scalar(
        "SELECT quarantine_reason FROM flektor_internal_job_outbox WHERE job_id = $1",
    )
    .bind(&crashed_id)
    .fetch_one(storage.pool())
    .await
    .expect("read crash quarantine reason");
    assert!(no_ninth_delivery.is_empty());
    assert_eq!(crash_reason, "attempt_limit");

    let bounded = make_job("bounded");
    let bounded_id = outbox
        .enqueue(&context, bounded.clone(), Duration::ZERO)
        .await
        .expect("enqueue retry-cap job");
    for _ in 0..MAX_JOB_DELIVERY_ATTEMPTS {
        // The retry time comes from the client clock and PostgreSQL compares it with its own, so a
        // server clock that is slightly behind makes the job claimable a moment later.
        let delivery = TimeTimeout(Duration::from_secs(5), async {
            loop {
                let received = queue
                    .receive_batch(&context, 1)
                    .await
                    .expect("receive bounded retry");
                if let Some(delivery) = received.into_iter().next() {
                    return delivery;
                }
                yield_now().await;
            }
        })
        .await
        .expect("job is claimable until its final attempt");
        delivery
            .control
            .retry(
                &context,
                &CoreError::Queue {
                    reason: "retry attempt".into(),
                },
                Duration::ZERO,
            )
            .await
            .expect("retry or quarantine at the cap");
    }
    let bounded_state = sqlx::query(
        "SELECT attempts, quarantine_reason FROM flektor_internal_job_outbox WHERE job_id = $1",
    )
    .bind(&bounded_id)
    .fetch_one(storage.pool())
    .await
    .expect("read bounded retry state");
    let attempts: i32 = bounded_state.try_get("attempts").expect("attempt count");
    let reason: String = bounded_state
        .try_get("quarantine_reason")
        .expect("quarantine reason");
    assert_eq!(
        attempts,
        i32::try_from(MAX_JOB_DELIVERY_ATTEMPTS).expect("attempt count")
    );
    assert_eq!(reason, "attempt_limit");
}

#[tokio::test]
#[ignore = "measurement: set FLEKTOR_TEST_SERVICES=1 and run with --ignored --nocapture"]
async fn postgres_job_queue_receive_dropped_in_flight_can_orphan_leases() {
    // Arrange
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL receive cancellation: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    const JOBS: usize = 300;
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresModuleSet::all())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS options");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage
        .migrate_schema()
        .await
        .expect("run PostgreSQL migrations");
    let execution = ExecutionRef::new("cancel-execution", "run-0").expect("execution identity");
    let scope = ProductScope::new("org-a", "project-a", "production").expect("product scope");
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'running', 0, '{}'::jsonb, '{}'::jsonb, $7)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("workflow-cancel")
    .bind(Utc::now())
    .execute(storage.pool())
    .await
    .expect("insert execution authority row");
    let metadata = ExecutionContext {
        execution: execution.clone(),
        scope: scope.clone(),
        invocation_id: "cancel-invocation".into(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&execution, "cancel-invocation", &metadata);
    let queue = PostgresJobQueue::new(storage.clone());
    for index in 0..JOBS {
        let job = Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: execution.clone(),
            invocation_id: InvocationId::new(format!("cancel-invocation-{index}"))
                .expect("job invocation id"),
            namespace: "test".into(),
            environment: scope.environment.clone(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::new("sha256:test").expect("job definition hash"),
            transition_id: TransitionId::new(format!("cancel-transition-{index}"))
                .expect("job transition id"),
            node: JobNodeRef::named("root").expect("job node reference"),
            kind: JobKind::default(),
        };
        queue.enqueue(&context, job).await.expect("enqueue job");
    }

    // Act
    let mut delivered = 0_usize;
    let mut dropped = 0_usize;
    for attempt in 0..JOBS {
        let budget = Duration::from_micros(100 + (attempt as u64 % 40) * 100);
        match TimeTimeout(budget, queue.receive_batch(&context, 1)).await {
            Ok(Ok(mut deliveries)) => {
                if let Some(delivery) = deliveries.pop() {
                    delivery.control.ack(&context).await.expect("acknowledge");
                    delivered += 1;
                }
            }
            Ok(Err(_)) => panic!("receive failed"),
            Err(_) => dropped += 1,
        }
    }
    let leased_unacknowledged: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE acknowledged_at IS NULL AND lease_expires_at > clock_timestamp()",
    )
    .fetch_one(storage.pool())
    .await
    .expect("count orphaned leases");
    let unleased: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE acknowledged_at IS NULL AND lease_expires_at IS NULL",
    )
    .fetch_one(storage.pool())
    .await
    .expect("count unleased jobs");

    // Assert
    eprintln!(
        "receive dropped by timeout: {dropped}; delivered and acknowledged: {delivered}; \
         leased without an owner: {leased_unacknowledged}; still unleased: {unleased}"
    );
    assert_eq!(
        delivered as i64 + leased_unacknowledged + unleased,
        JOBS as i64
    );
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::current_exe as EnvCurrentExe;
use std::env::var as EnvVar;
use std::future::pending as FuturePending;
use std::{
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use chrono::Utc;
use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    state::ExecutionView,
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowProgram,
        WorkflowRegistration, WorkflowStatus,
    },
};
use flektor_contracts::ports::{EffectClass, EffectDeclaration};
use flektor_contracts::ports::{
    EngineMembershipConfig, ExecutionClaimsAndGatesStore, ExecutionJournalStore, JobConsumer,
    JobDelivery, JobQueue, NodeClaimRequest,
};
use flektor_host::host::HostBuilder;
use flektor_host::host::{FlektorRuntime, QueueBundle};
use flektor_host::storage_postgres_implementation::{
    PostgresJobOutbox, PostgresJobQueue, PostgresMembership, PostgresMigrator, PostgresOptions,
    PostgresStorage, PostgresTls, TlsMode,
};
use flektor_runtime::composition::internal::{EngineRuntimeConfig, StartOptions};
use flektor_sdk::plugins::api::{
    Invocation, OperatorDescriptor, OperatorError, OperatorHandler, OperatorOutput,
    OperatorRegistration, SecretHandleResolver, StaticConnectorPackage,
};
use serde_json::json;
use sqlx::PgPool;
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

struct EmptyJobConsumer;

#[async_trait]
impl JobConsumer for EmptyJobConsumer {
    async fn receive_batch(
        &self,
        _context: &NodeContext,
        _limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        Ok(Vec::new())
    }
}

struct ChildProcess(Child);

impl Drop for ChildProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct TestOperator {
    pool: PgPool,
    actor: String,
    block_after_signal: bool,
}

#[async_trait]
impl OperatorHandler for TestOperator {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        sqlx::query(
            "INSERT INTO flektor_test_postgres_redelivery_invocations (execution_id, actor)
             VALUES ($1, $2)",
        )
        .bind(invocation.execution_id.as_str())
        .bind(&self.actor)
        .execute(&self.pool)
        .await
        .map_err(|_| {
            OperatorError::new(
                "postgres_redelivery.signal_failed",
                "test signal insert failed",
            )
        })?;
        if self.block_after_signal {
            return FuturePending::<Result<OperatorOutput, OperatorError>>().await;
        }
        Ok(OperatorOutput {
            output: json!({"recovered": true}),
            ..OperatorOutput::default()
        })
    }
}

fn postgres_redelivery_package(
    pool: PgPool,
    actor: &str,
    block_after_signal: bool,
) -> StaticConnectorPackage {
    let descriptor = OperatorDescriptor {
        kind: "FLEKTOR.POSTGRES_REDELIVERY:BLOCK".into(),
        schema_version: 1,
        config_schema: serde_json::from_value(json!({"type": "object"}))
            .expect("test config schema"),
        output_schema: serde_json::from_value(json!({"type": "object"}))
            .expect("test output schema"),
        effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
        ..OperatorDescriptor::default()
    };
    StaticConnectorPackage::from_registrations(
        "flektor-postgres_redelivery-fixture",
        "flektor.postgres_redelivery",
        "1.0.0",
        vec![OperatorRegistration::new(
            descriptor,
            Arc::new(TestOperator {
                pool,
                actor: actor.into(),
                block_after_signal,
            }),
        )],
    )
}

fn postgres_redelivery_runtime(
    storage: Arc<PostgresStorage>,
    package: StaticConnectorPackage,
    owner_id: &str,
    retry_delay_ms: u64,
) -> FlektorRuntime {
    let postgres_queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
    let host = HostBuilder::in_memory()
        .install(package)
        .store(storage.clone())
        .engine_membership_port(Arc::new(
            PostgresMembership::new(storage.as_ref().clone(), EngineMembershipConfig::default())
                .expect("configure PostgreSQL engine membership"),
        ))
        .queue_bundle(QueueBundle::new(postgres_queue.clone(), postgres_queue))
        .resource(Arc::new(storage.readiness_resource()))
        .build()
        .expect("build PostgreSQL-backed  Host");
    let mut config = EngineRuntimeConfig::default();
    config.worker.owner_id = owner_id.into();
    config.worker.delivery_retry_delay_ms = retry_delay_ms;
    FlektorRuntime::from_host_with_runtime_config(host, config)
        .expect("build PostgreSQL-backed  Runtime")
}

fn runtime(storage: Arc<PostgresStorage>, consume_jobs: bool) -> FlektorRuntime {
    let postgres_queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
    let job_queue: Arc<dyn JobQueue> = postgres_queue.clone();
    let job_consumer: Arc<dyn JobConsumer> = if consume_jobs {
        postgres_queue
    } else {
        Arc::new(EmptyJobConsumer)
    };
    let host = HostBuilder::in_memory()
        .store(storage.clone())
        .engine_membership_port(Arc::new(
            PostgresMembership::new(storage.as_ref().clone(), EngineMembershipConfig::default())
                .expect("configure PostgreSQL engine membership"),
        ))
        .queue_bundle(QueueBundle::new(job_queue, job_consumer))
        .resource(Arc::new(storage.readiness_resource()))
        .build()
        .expect("build PostgreSQL-backed Host");
    FlektorRuntime::from_host(host).expect("build PostgreSQL-backed Runtime")
}

fn registration(scope: ProductScope) -> WorkflowRegistration {
    let document = WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {"id": "postgres_redelivery-recovery", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "end", "input": {"recovered": true}}],
            "edges": []
        })
        .to_string(),
    )
    .expect("valid workflow document");
    WorkflowRegistration {
        scope,
        definition_id: "postgres_redelivery-recovery".into(),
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

fn postgres_redelivery_registration(scope: ProductScope) -> WorkflowRegistration {
    let document = WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {"id": "postgres_redelivery-crash-recovery", "entry": ["block"]},
            "nodes": [{"id": "block", "operation": "FLEKTOR.POSTGRES_REDELIVERY:BLOCK", "input": {}}],
            "edges": []
        })
        .to_string(),
    )
    .expect("valid  workflow document");
    WorkflowRegistration {
        scope,
        definition_id: "postgres_redelivery-crash-recovery".into(),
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

fn execution_context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope = scope.clone();
    context.execution.execution = execution.clone();
    context
}

async fn wait_for_status(
    storage: &PostgresStorage,
    context: &NodeContext,
    execution: &ExecutionRef,
    expected: WorkflowStatus,
) -> ExecutionView {
    TimeTimeout(Duration::from_secs(20), async {
        loop {
            if let Some(view) = storage
                .load(context, execution)
                .await
                .expect("load execution while waiting for redelivery recovery")
                && view.status == expected
            {
                break view;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("PostgreSQL redelivery did not recover the execution")
}

async fn wait_for_pending_job_count(
    storage: &PostgresStorage,
    execution: &ExecutionRef,
    expected: i64,
) {
    TimeTimeout(Duration::from_secs(5), async {
        loop {
            let pending: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM flektor_internal_job_outbox
                 WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL
                   AND quarantined_at IS NULL",
            )
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .fetch_one(storage.pool())
            .await
            .expect("read pending PostgreSQL job count");
            if pending == expected {
                break;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("PostgreSQL outbox did not reach the expected pending job count");
}

#[tokio::test]
async fn postgres_redelivery_owner_process_runs_blocked_node() {
    if EnvVar("FLEKTOR__OWNER_PROCESS").as_deref() != Ok("1") {
        return;
    }
    let dsn = EnvVar("FLEKTOR_POSTGRES_DSN").expect("PostgreSQL DSN");
    let execution_id = EnvVar("FLEKTOR_EXECUTION_ID").expect("execution ID");
    let resolver = TestSecretResolver(dsn);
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
            .expect("connect child Host to PostgreSQL"),
    );
    let scope = ProductScope::default();
    let mut owner = postgres_redelivery_runtime(
        Arc::clone(&storage),
        postgres_redelivery_package(storage.pool().clone(), "crashed-owner", true),
        "postgres_redelivery-crashed-owner",
        100,
    );
    owner
        .register_workflow(postgres_redelivery_registration(scope.clone()))
        .await
        .expect("register  blocking workflow");
    owner.serve().expect("serve blocking owner Host");
    owner
        .start_durable_with_options(
            "postgres_redelivery-crash-recovery",
            json!({}),
            json!({}),
            StartOptions {
                execution: Some(
                    ExecutionRef::new(execution_id, "run-0").expect("execution reference"),
                ),
                metadata: ExecutionContext {
                    scope,
                    namespace: "local".into(),
                    environment: "local".into(),
                    ..ExecutionContext::default()
                },
                ..StartOptions::default()
            },
        )
        .await
        .expect("start long-running  node");
    FuturePending::<()>().await;
}

#[tokio::test]
async fn postgres_killed_engine_retries_busy_redelivery_then_recovers() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL Engine crash: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL Engine crash: Docker is unavailable");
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
    sqlx::query(
        "CREATE TABLE flektor_test_postgres_redelivery_invocations (
             execution_id TEXT NOT NULL,
             actor TEXT NOT NULL,
             created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
         )",
    )
    .execute(storage.pool())
    .await
    .expect("create owner-process signal table");

    let scope = ProductScope::default();
    let execution_id = format!(
        "postgres_redelivery-crash-{}",
        Utc::now().timestamp_micros()
    );
    let execution = ExecutionRef::new(&execution_id, "run-0").expect("execution reference");
    let context = execution_context(&scope, &execution);
    let mut owner = ChildProcess(
        Command::new(EnvCurrentExe().expect("current test binary"))
            .args([
                "--exact",
                "postgres_redelivery_owner_process_runs_blocked_node",
                "--nocapture",
            ])
            .env("FLEKTOR__OWNER_PROCESS", "1")
            .env("FLEKTOR_POSTGRES_DSN", &resolver.0)
            .env("FLEKTOR_EXECUTION_ID", &execution_id)
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn the original Host process"),
    );
    TimeTimeout(Duration::from_secs(30), async {
        loop {
            if owner
                .0
                .try_wait()
                .expect("inspect original Host process")
                .is_some()
            {
                panic!("original Host process exited before entering the blocked node");
            }
            let running: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM flektor_test_postgres_redelivery_invocations
                 WHERE execution_id = $1 AND actor = 'crashed-owner'",
            )
            .bind(&execution_id)
            .fetch_one(storage.pool())
            .await
            .expect("check original Host entered the node");
            if running > 0 {
                break;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("original Host entered the long-running node");

    let leased_job: (String, String) = sqlx::query_as(
        "SELECT job_id, lease_token FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL
           AND lease_token IS NOT NULL
         ORDER BY created_at, job_id LIMIT 1",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read the original live queue lease");
    let active_claims: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_node_claims
         WHERE execution_id = $1 AND run_id = $2 AND expires_at > clock_timestamp()",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("verify original Host holds a live node claim");
    assert_eq!(active_claims, 1);
    sqlx::query(
        "UPDATE flektor_internal_job_outbox
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE job_id = $1",
    )
    .bind(&leased_job.0)
    .execute(storage.pool())
    .await
    .expect("expire only the queue lease while the node claim remains live");

    let mut replacement = postgres_redelivery_runtime(
        Arc::clone(&storage),
        postgres_redelivery_package(storage.pool().clone(), "replacement", false),
        "postgres_redelivery-replacement",
        3_000,
    );
    replacement
        .serve()
        .expect("serve busy-redelivery replacement Host");
    TimeTimeout(Duration::from_secs(10), async {
        loop {
            if owner
                .0
                .try_wait()
                .expect("inspect original Host process")
                .is_some()
            {
                panic!("original Host exited before the replacement retried its delivery");
            }
            let deferred: Option<(i32, bool, bool)> = sqlx::query_as(
                "SELECT attempts, lease_owner IS NULL,
                        available_at > clock_timestamp()
                 FROM flektor_internal_job_outbox
                 WHERE job_id = $1 AND acknowledged_at IS NULL",
            )
            .bind(&leased_job.0)
            .fetch_optional(storage.pool())
            .await
            .expect("check busy redelivery state");
            if deferred.is_some_and(|(attempts, lease_is_clear, delayed)| {
                attempts >= 2 && lease_is_clear && delayed
            }) {
                break;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("busy redelivery is durably retried instead of acknowledged");
    let replacement_calls: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_test_postgres_redelivery_invocations
         WHERE execution_id = $1 AND actor = 'replacement'",
    )
    .bind(execution.execution_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check replacement did not run the live node");
    assert_eq!(replacement_calls, 0);
    let outbox = PostgresJobOutbox::new(storage.as_ref().clone());
    assert!(matches!(
        outbox
            .acknowledge_leased(&leased_job.0, &leased_job.1)
            .await,
        Err(CoreError::InvalidFencing)
    ));
    replacement
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop busy-redelivery replacement Host");

    let owner_status = owner.0.try_wait().expect("inspect running owner");
    assert!(owner_status.is_none());
    owner
        .0
        .kill()
        .expect("kill the in-flight original Host process");
    let _ = owner.0.wait().expect("reap crashed original Host process");
    sqlx::query(
        "UPDATE flektor_node_claims SET expires_at = clock_timestamp() - interval '1 second'
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .execute(storage.pool())
    .await
    .expect("expire the crashed owner's durable claim");

    TimeTimeout(Duration::from_secs(5), async {
        loop {
            let ready: bool = sqlx::query_scalar(
                "SELECT available_at <= clock_timestamp()
                 FROM flektor_internal_job_outbox WHERE job_id = $1",
            )
            .bind(&leased_job.0)
            .fetch_one(storage.pool())
            .await
            .expect("check retried job availability");
            if ready {
                break;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("busy retry delay expires after the original process is killed");

    let mut recovery = postgres_redelivery_runtime(
        Arc::clone(&storage),
        postgres_redelivery_package(storage.pool().clone(), "recovery", false),
        "postgres_redelivery-recovery",
        100,
    );
    recovery.serve().expect("serve recovery Host");
    let recovered =
        wait_for_status(&storage, &context, &execution, WorkflowStatus::Succeeded).await;
    let recovery_calls: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_test_postgres_redelivery_invocations
         WHERE execution_id = $1 AND actor = 'recovery'",
    )
    .bind(execution.execution_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("verify recovery Host ran the node");
    wait_for_pending_job_count(&storage, &execution, 0).await;
    let next_fence: i64 = sqlx::query_scalar(
        "SELECT next_fence FROM flektor_execution_fence_counters
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read recovery fencing counter");
    assert_eq!(recovered.status, WorkflowStatus::Succeeded);
    assert_eq!(recovery_calls, 1);
    assert!(next_fence >= 3, "recovery must use a newer claim fence");
    recovery
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop recovery Host");
}

#[tokio::test]
async fn postgres_busy_redelivery_survives_owner_crash_and_recovers_after_claim_expiry() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL redelivery: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL redelivery: Docker is unavailable");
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

    let scope = ProductScope::default();
    let execution =
        ExecutionRef::new("postgres_redelivery-recovery", "run-0").expect("execution reference");
    let context = execution_context(&scope, &execution);
    let mut first_runtime = runtime(Arc::clone(&storage), false);
    first_runtime
        .register_workflow(registration(scope.clone()))
        .await
        .expect("register recovery workflow");
    first_runtime.serve().expect("serve owner Runtime");
    first_runtime
        .start_durable_with_options(
            "postgres_redelivery-recovery",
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
        .expect("persist execution and initial job");

    let owner_queue = PostgresJobQueue::new(storage.as_ref().clone());
    let mut owner_deliveries = owner_queue
        .receive_batch(&context, 1)
        .await
        .expect("lease the initial PostgreSQL job");
    let owner_delivery = owner_deliveries.pop().expect("initial job delivery");
    assert_eq!(owner_delivery.job.execution, execution);
    let job = owner_delivery.job.clone();
    let stale_control = Arc::clone(&owner_delivery.control);
    let initial_claim = storage
        .claim(
            &context,
            NodeClaimRequest {
                execution: execution.clone(),
                node: job.node.id.to_string(),
                invocation_id: job.invocation_id.to_string(),
                generation: job.generation,
                owner_id: "crashed-owner".into(),
                engine_instance_id: Some("boot-a".into()),
                engine_epoch: Some(1),
                fencing_token: None,
                now: Utc::now(),
                lease_duration: Duration::from_secs(30),
            },
        )
        .await
        .expect("persist original owner claim")
        .expect("original owner acquired claim");
    assert_eq!(initial_claim.owner_id, "crashed-owner");
    drop(owner_delivery);

    let job_id: String = sqlx::query_scalar(
        "SELECT job_id FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL
         ORDER BY created_at, job_id LIMIT 1",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("find durable job row");
    sqlx::query(
        "UPDATE flektor_internal_job_outbox
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE job_id = $1",
    )
    .bind(&job_id)
    .execute(storage.pool())
    .await
    .expect("expire the original queue lease after worker crash");

    let replacement_queue = PostgresJobQueue::new(storage.as_ref().clone());
    let mut busy_deliveries = replacement_queue
        .receive_batch(&context, 1)
        .await
        .expect("redeliver after queue lease expiry");
    let busy_delivery = busy_deliveries
        .pop()
        .expect("busy execution must be redelivered");
    let busy_claim = storage
        .claim(
            &context,
            NodeClaimRequest {
                execution: execution.clone(),
                node: job.node.id.to_string(),
                invocation_id: job.invocation_id.to_string(),
                generation: job.generation,
                owner_id: "replacement-before-expiry".into(),
                engine_instance_id: Some("boot-b".into()),
                engine_epoch: Some(1),
                fencing_token: None,
                now: Utc::now(),
                lease_duration: Duration::from_secs(30),
            },
        )
        .await
        .expect("check the still-live node claim");
    assert!(
        busy_claim.is_none(),
        "live owner claim must fence redelivery"
    );
    busy_delivery
        .control
        .retry(&context, &CoreError::ExecutionConflict, Duration::ZERO)
        .await
        .expect("defer busy delivery without losing its durable row");
    let attempt_count: i32 = sqlx::query_scalar(
        "SELECT attempts FROM flektor_internal_job_outbox
         WHERE job_id = $1 AND acknowledged_at IS NULL",
    )
    .bind(&job_id)
    .fetch_one(storage.pool())
    .await
    .expect("read retried delivery attempt count");
    assert_eq!(
        attempt_count, 2,
        "busy redelivery remains eligible for retry"
    );
    assert!(matches!(
        stale_control.ack(&context).await,
        Err(CoreError::InvalidFencing)
    ));

    sqlx::query(
        "UPDATE flektor_node_claims SET expires_at = clock_timestamp() - interval '1 second'
         WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(job.invocation_id.as_str())
    .execute(storage.pool())
    .await
    .expect("expire the abandoned node claim after owner crash");
    let pending_after_busy: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL
           AND quarantined_at IS NULL",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("verify busy delivery is still durable");
    assert_eq!(pending_after_busy, 1);

    let mut recovery_runtime = runtime(Arc::clone(&storage), true);
    recovery_runtime.serve().expect("serve recovery Runtime");
    let recovered =
        wait_for_status(&storage, &context, &execution, WorkflowStatus::Succeeded).await;
    wait_for_pending_job_count(&storage, &execution, 0).await;
    let next_fence: i64 = sqlx::query_scalar(
        "SELECT next_fence FROM flektor_execution_fence_counters
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read durable claim fencing counter");
    assert_eq!(recovered.status, WorkflowStatus::Succeeded);
    assert!(
        u64::try_from(next_fence).expect("next fence is positive") > initial_claim.fencing_token.0,
        "recovery must use a newer fencing token than the crashed owner"
    );
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, sync::Arc, time::Duration};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::task::JoinHandle as TaskJoinHandle;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

use chrono::Utc;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::{
    context::{
        DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeContext, ProductScope,
        TransitionId,
    },
    node::WakeReason,
    state::{ExecutionView, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, WakePayload},
    workflow::WorkflowStatus,
};
use flektor_contracts::ports::{
    DURABLE_ACTIVATION_PORT_NAME, DurableActivationPort, EngineMembershipConfig, JobQueue,
    ResourceLifecycle, SchedulerAdapter,
};
use flektor_host::host::HostBuilder;
use flektor_host::host::{FlektorRuntime, QueueBundle};
use flektor_host::storage_postgres_implementation::{
    PostgresDurableActivationStore, PostgresJobQueue, PostgresMembership, PostgresMigrator,
    PostgresOptions, PostgresScheduleLease, PostgresScheduler, PostgresStorage, PostgresTls,
    TlsMode,
};
use flektor_runtime::composition::internal::StartOptions;
use flektor_sdk::{
    code::{
        host::{
            CodeEntrypointFuture, CodeWorkerAdapter, CodeWorkerRegistry, CodeWorkflowDefinition,
            workflow_extension,
        },
        runtime::CodeContext,
    },
    plugins::api::{OperatorError, SecretHandleResolver},
};
use serde_json::{Value, json};
use sqlx::PgPool;
use testcontainers_modules::postgres::Postgres;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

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

struct ScheduleDispatchResource {
    scheduler: PostgresScheduler,
    queue: Arc<dyn JobQueue>,
    cancellation: CancellationToken,
    task: Mutex<Option<TaskJoinHandle<()>>>,
}

impl ScheduleDispatchResource {
    fn new(scheduler: PostgresScheduler, queue: Arc<dyn JobQueue>) -> Self {
        Self {
            scheduler,
            queue,
            cancellation: CancellationToken::new(),
            task: Mutex::new(None),
        }
    }

    async fn run(
        scheduler: PostgresScheduler,
        queue: Arc<dyn JobQueue>,
        cancellation: CancellationToken,
    ) {
        const HOLDER: &str = "long-code-replay--schedule-dispatcher";
        loop {
            tokio::select! {
                () = cancellation.cancelled() => break,
                () = TimeSleep(Duration::from_millis(10)) => {}
            }
            let context = NodeContext::new();
            let leases = match scheduler
                .claim_due(&context, HOLDER, Duration::from_secs(30), 64)
                .await
            {
                Ok(leases) => leases,
                Err(_) => continue,
            };
            for lease in leases {
                Self::dispatch(&scheduler, queue.as_ref(), &context, lease).await;
            }
        }
    }

    async fn dispatch(
        scheduler: &PostgresScheduler,
        queue: &dyn JobQueue,
        context: &NodeContext,
        lease: PostgresScheduleLease,
    ) {
        const HOLDER: &str = "long-code-replay--schedule-dispatcher";
        let schedule_id = lease.schedule_id;
        let fencing_token = lease.fencing_token;
        let request = lease.request;
        let job = Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: request.execution,
            invocation_id: InvocationId::new(request.invocation_id)
                .expect("scheduled invocation id"),
            namespace: "local".into(),
            environment: "local".into(),
            enqueued_at: Some(context.now()),
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(schedule_id.clone()).expect("scheduled transition id"),
            node: JobNodeRef::named(request.node.id).expect("scheduled node id"),
            kind: JobKind::Wake {
                reason: WakeReason::Timer,
                payload: WakePayload {
                    event: request.payload,
                    ..WakePayload::default()
                },
            },
        };
        if queue.enqueue(context, job).await.is_ok() {
            let _ = scheduler
                .complete(&schedule_id, HOLDER, fencing_token)
                .await;
        } else {
            let _ = scheduler.release(&schedule_id, HOLDER, fencing_token).await;
        }
    }
}

#[async_trait::async_trait]
impl ResourceLifecycle for ScheduleDispatchResource {
    fn start(&self) -> Result<(), CoreError> {
        let mut task = self.task.try_lock().map_err(|_| CoreError::Message {
            message: "schedule dispatcher lock unavailable".into(),
        })?;
        if task.is_none() {
            *task = Some(tokio::spawn(Self::run(
                self.scheduler.clone(),
                Arc::clone(&self.queue),
                self.cancellation.child_token(),
            )));
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "-postgres-schedule-dispatcher"
    }

    fn quiesce(&self) {
        self.cancellation.cancel();
    }

    async fn health(&self) -> Result<(), CoreError> {
        let task = self.task.lock().await;
        if task.as_ref().is_some_and(TaskJoinHandle::is_finished) {
            return Err(CoreError::Message {
                message: "PostgreSQL schedule dispatcher stopped unexpectedly".into(),
            });
        }
        Ok(())
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.cancellation.cancel();
        let task = self.task.lock().await.take();
        if let Some(task) = task {
            TimeTimeout(deadline, task)
                .await
                .map_err(|_| CoreError::Message {
                    message: "schedule dispatcher shutdown timed out".into(),
                })?
                .map_err(|_| CoreError::Message {
                    message: "schedule dispatcher task failed".into(),
                })?;
        }
        Ok(())
    }
}

fn long_replay<'a>(ctx: &'a mut CodeContext, _input: Value) -> CodeEntrypointFuture<'a> {
    Box::pin(async move {
        // Keep each response within the 256-command batch limit while building a long journal.
        for step in 0_u32..250 {
            ctx.state_set(
                format!("replay-state-{step}").into_bytes(),
                step.to_be_bytes().to_vec(),
                "application/octet-stream".into(),
            )?;
        }
        let batch_boundary = ctx.sleep(0, None)?;
        let _ = ctx.resolve(&batch_boundary)?;

        for step in 250_u32..300 {
            ctx.state_set(
                format!("replay-state-{step}").into_bytes(),
                step.to_be_bytes().to_vec(),
                "application/octet-stream".into(),
            )?;
        }

        // Leave a durable timer pending after 300 state writes and one completed timer. The test
        // fires this exact timer after shutting down the first Runtime, then recovers from PostgreSQL.
        let timer = ctx.sleep(60_000, Some("restart-gate"))?;
        let _ = ctx.resolve(&timer)?;
        Ok(json!({"completedSteps": 301}))
    })
}

fn definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("long-code-replay-code-long-replay", "1.0.0")
        .entrypoint("long-code-replay_code_long_replay", long_replay)
        .expect("valid  Code definition")
}

fn runtime(storage: Arc<PostgresStorage>) -> FlektorRuntime {
    let postgres_queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
    let queue: Arc<dyn JobQueue> = postgres_queue.clone();
    let mut host_builder = HostBuilder::in_memory()
        .store(storage.clone())
        .engine_membership_port(Arc::new(
            PostgresMembership::new(storage.as_ref().clone(), EngineMembershipConfig::default())
                .expect("configure PostgreSQL membership"),
        ))
        .queue_bundle(QueueBundle::new(postgres_queue.clone(), postgres_queue))
        .resource(Arc::new(storage.readiness_resource()));
    let scheduler = PostgresScheduler::new(storage.as_ref().clone());
    let scheduler_port: Arc<dyn SchedulerAdapter> = Arc::new(scheduler.clone());
    host_builder = host_builder
        .port("scheduler", scheduler_port)
        .expect("install PostgreSQL scheduler");
    host_builder = host_builder.resource(Arc::new(ScheduleDispatchResource::new(scheduler, queue)));
    let activation: Arc<dyn DurableActivationPort> =
        Arc::new(PostgresDurableActivationStore::new(storage.pool().clone()));
    host_builder = host_builder
        .port(DURABLE_ACTIVATION_PORT_NAME, activation)
        .expect("install PostgreSQL durable activation port");
    let host = host_builder.build().expect("build PostgreSQL-backed Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("build PostgreSQL-backed Runtime");
    let definition = definition();
    let mut registry = CodeWorkerRegistry::default();
    registry
        .register_workflow(definition.clone())
        .expect("register  Code worker");
    runtime
        .mount_workflow_extension(workflow_extension(Arc::new(registry)).expect("Code extension"))
        .expect("mount Code extension");
    runtime
}

async fn wait_for_command_count(
    runtime: &FlektorRuntime,
    pool: &PgPool,
    execution: &ExecutionRef,
    expected: usize,
) -> ExecutionView {
    let mut last_observation = String::from("execution has not been persisted yet");
    let result = TimeTimeout(Duration::from_secs(180), async {
        loop {
            if let Some(view) = runtime
                .load_execution(execution)
                .await
                .expect("load  execution")
            {
                let journal = view.workflow_extension_state.get("code");
                let count = journal.map_or(0, |journal| journal.commands.len());
                let notifications = journal.map_or(0, |journal| journal.notifications.len());
                let cursor = journal.map(|journal| journal.observed_cursor);
                last_observation = format!(
                    "status={:?}, command_count={count}, notifications={notifications}, cursor={cursor:?}, extension_keys={:?}, journal_owners={:?}, node_ids={:?}",
                    view.status,
                    view.extensions_state.keys().collect::<Vec<_>>(),
                    view.workflow_extension_state.keys().collect::<Vec<_>>(),
                    view.nodes.keys().collect::<Vec<_>>(),
                );
                if count >= expected {
                    break view;
                }
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if result.is_err() {
        let schedules: Vec<String> = sqlx::query_scalar(
            "SELECT format('%s:%s:%s', status, next_fire_at <= clock_timestamp(),
                coalesce(claim_owner, ''))
             FROM flektor_durable_schedules
             WHERE execution_id = $1 AND run_id = $2 ORDER BY next_fire_at",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_all(pool)
        .await
        .unwrap_or_default();
        let jobs: Vec<String> = sqlx::query_scalar(
            "SELECT format('%s:%s:%s:%s', acknowledged_at IS NOT NULL,
                available_at <= clock_timestamp(), coalesce(lease_owner, ''),
                coalesce(lease_expires_at > clock_timestamp(), false))
             FROM flektor_internal_job_outbox
             WHERE execution_id = $1 AND run_id = $2 ORDER BY created_at, job_id",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_all(pool)
        .await
        .unwrap_or_default();
        panic!(
            "Code replay did not reach the durable restart gate: {last_observation}; schedules={schedules:?}; outbox={jobs:?}"
        );
    }
    result.expect("timeout error is handled above")
}

async fn register_and_serve(runtime: &mut FlektorRuntime, scope: ProductScope) {
    let definition = definition();
    runtime
        .register_workflow(
            CodeWorkerAdapter::from_descriptor(definition.into_descriptor())
                .registration(scope)
                .expect("Code workflow registration"),
        )
        .await
        .expect("register  workflow");
    runtime.serve().expect("serve  Runtime");
}

#[tokio::test]
async fn postgres_code_replay_over_300_entries_recovers_after_runtime_restart() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL Code replay: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL Code replay: Docker is unavailable");
        return;
    }

    let postgres = Postgres::default().start().await.expect("start PostgreSQL");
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
    let execution = ExecutionRef::new("long-code-replay-", "run-0").expect("execution reference");
    let mut first_runtime = runtime(Arc::clone(&storage));
    register_and_serve(&mut first_runtime, scope.clone()).await;
    first_runtime
        .start_durable_versioned_with_options(
            "long-code-replay-code-long-replay",
            Some("1.0.0"),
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
        .expect("start PostgreSQL Code workflow");

    let waiting = wait_for_command_count(&first_runtime, storage.pool(), &execution, 302).await;
    assert_eq!(waiting.status, WorkflowStatus::Running);
    assert_eq!(
        waiting.workflow_extension_state["code"].commands.len(),
        302,
        "the committed Code replay journal includes more than 300 steps and the restart gate"
    );
    let pending_gate: String = sqlx::query_scalar(
        "SELECT status FROM flektor_durable_schedules
         WHERE execution_id = $1 AND run_id = $2 AND status = 'pending'
         ORDER BY next_fire_at DESC LIMIT 1",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("find persisted  restart timer");
    assert_eq!(pending_gate, "pending");

    first_runtime
        .shutdown(Duration::from_secs(3))
        .await
        .expect("shutdown first PostgreSQL Runtime");
    let wake_deadline = (Utc::now() - chrono::Duration::seconds(1)).to_rfc3339();
    let advanced_wake = sqlx::query(
        "UPDATE flektor_executions
         SET view_json = jsonb_set(
             view_json,
             '{extensions_state,code,__flektor_pending_sleep,wakeAt}',
             to_jsonb($3::text),
             false
         )
         WHERE execution_id = $1 AND run_id = $2
           AND view_json #> '{extensions_state,code,__flektor_pending_sleep}' IS NOT NULL",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&wake_deadline)
    .execute(storage.pool())
    .await
    .expect("advance the persisted Code wake deadline");
    assert_eq!(
        advanced_wake.rows_affected(),
        1,
        "the Code extension sleep deadline is durable before restart"
    );
    let expedited = sqlx::query(
        "UPDATE flektor_durable_schedules
         SET next_fire_at = clock_timestamp() - interval '1 second',
             status = 'pending', claim_owner = NULL, lease_expires_at = NULL
         WHERE execution_id = $1 AND run_id = $2 AND status IN ('pending', 'leased')",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .execute(storage.pool())
    .await
    .expect("make the persisted restart schedule due");
    assert_eq!(
        expedited.rows_affected(),
        1,
        "one restart schedule is pending"
    );
    sqlx::query(
        "UPDATE flektor_node_claims
         SET expires_at = clock_timestamp() - interval '1 second'
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .execute(storage.pool())
    .await
    .expect("expire any claim held by the stopped Runtime");
    sqlx::query(
        "UPDATE flektor_internal_job_outbox
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .execute(storage.pool())
    .await
    .expect("expire any delivery lease held by the stopped Runtime");

    let mut recovery_runtime = runtime(Arc::clone(&storage));
    register_and_serve(&mut recovery_runtime, scope.clone()).await;
    let mut recovery_observation = String::from("execution has not been loaded after restart");
    let result = TimeTimeout(Duration::from_secs(60), async {
        loop {
            if let Some(view) = recovery_runtime
                .load_execution(&execution)
                .await
                .expect("load recovered  execution")
            {
                let count = view
                    .workflow_extension_state
                    .get("code")
                    .map_or(0, |journal| journal.commands.len());
                recovery_observation = format!(
                    "status={:?}, command_count={count}, termination={:?}, nodes={:?}",
                    view.status,
                    view.termination_error,
                    view.nodes.keys().collect::<Vec<_>>(),
                );
                if view.status.is_terminal() {
                    break view;
                }
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if result.is_err() {
        let schedules: Vec<String> = sqlx::query_scalar(
            "SELECT format('%s:%s:%s', status, next_fire_at <= clock_timestamp(),
                coalesce(claim_owner, ''))
             FROM flektor_durable_schedules
             WHERE execution_id = $1 AND run_id = $2 ORDER BY next_fire_at",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_all(storage.pool())
        .await
        .unwrap_or_default();
        let jobs: Vec<String> = sqlx::query_scalar(
            "SELECT format('%s:%s:%s:%s', acknowledged_at IS NOT NULL,
                available_at <= clock_timestamp(), coalesce(lease_owner, ''),
                coalesce(lease_expires_at > clock_timestamp(), false))
             FROM flektor_internal_job_outbox
             WHERE execution_id = $1 AND run_id = $2 ORDER BY created_at, job_id",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_all(storage.pool())
        .await
        .unwrap_or_default();
        panic!(
            "PostgreSQL Code replay did not recover after Runtime restart: {recovery_observation}; schedules={schedules:?}; outbox={jobs:?}"
        );
    }
    let terminal = result.expect("timeout error is handled above");

    assert_eq!(terminal.status, WorkflowStatus::Succeeded);
    assert_eq!(
        terminal.workflow_extension_state["code"].commands.len(),
        302,
        "restart replays the complete journal without duplicating committed commands"
    );
    recovery_runtime
        .shutdown(Duration::from_secs(3))
        .await
        .expect("shutdown recovery Runtime");
}

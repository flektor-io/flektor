#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::{process::Command, sync::Arc, time::Duration};
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    runtime::AdmissionSelector,
    state::ExecutionView,
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowProgram,
        WorkflowRegistration, WorkflowStatus,
    },
};
use flektor_contracts::ports::{
    EngineMembershipConfig, ExecutionJournalStore, JobConsumer, JobDelivery, JobQueue,
};
use flektor_host::host::HostBuilder;
use flektor_host::host::{FlektorRuntime, QueueBundle};
use flektor_host::storage_postgres_implementation::{
    PostgresJobQueue, PostgresMembership, PostgresMigrator, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_runtime::composition::internal::{
    ControlScope, ExecutionControlRequest, RemoteControlAction, StartOptions,
};
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use sqlx::{Row, types::Json};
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

fn execution_context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope = scope.clone();
    context.execution.execution = execution.clone();
    context
}

fn registration(scope: ProductScope, workflow_id: &str) -> WorkflowRegistration {
    let document = WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {"id": workflow_id, "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "end", "input": {"ok": true}}],
            "edges": []
        })
        .to_string(),
    )
    .expect("valid parent workflow document");
    WorkflowRegistration {
        scope,
        definition_id: workflow_id.into(),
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

async fn connect_storage(
    options: &PostgresOptions,
    resolver: &TestSecretResolver,
) -> Arc<PostgresStorage> {
    Arc::new(
        PostgresStorage::connect(options.clone(), resolver)
            .await
            .expect("connect PostgreSQL"),
    )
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

async fn wait_for_status(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
    expected: WorkflowStatus,
) -> ExecutionView {
    TimeTimeout(Duration::from_secs(20), async {
        loop {
            if let Some(view) = storage
                .load(&execution_context(scope, execution), execution)
                .await
                .expect("load execution while waiting for workflow-call recovery")
                && view.status == expected
            {
                break view;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("workflow-call cancellation did not recover after Runtime restart")
}

#[tokio::test]
async fn postgres_runtime_recovers_a_workflow_call_cascade_after_a_mid_cascade_failure() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL workflow-call recovery: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL workflow-call recovery: Docker is unavailable");
        return;
    }

    let container = FixturePort::start(Postgres::default(), 5432)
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
    let storage = connect_storage(&options, &resolver).await;
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL migrations");

    let scope = ProductScope::default();
    let parent =
        ExecutionRef::new("workflow-call-recovery-parent", "run-0").expect("parent reference");
    let first_child =
        ExecutionRef::new("workflow-call-recovery-child-a", "run-0").expect("first child");
    let blocked_child =
        ExecutionRef::new("workflow-call-recovery-child-z", "run-0").expect("blocked child");
    let mut first_runtime = runtime(Arc::clone(&storage), false);
    first_runtime
        .register_workflow(registration(scope.clone(), "parent"))
        .await
        .expect("register parent workflow");
    first_runtime
        .register_workflow(registration(scope.clone(), "child"))
        .await
        .expect("register child workflow");
    first_runtime.serve().expect("serve first Runtime");
    first_runtime
        .start_durable_with_options(
            "parent",
            json!({}),
            json!({}),
            StartOptions {
                execution: Some(parent.clone()),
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
        .expect("persist parent through Runtime");
    for (child, invocation) in [
        (&first_child, "workflow-call:call-a"),
        (&blocked_child, "workflow-call:call-z"),
    ] {
        first_runtime
            .start_durable_with_options(
                "child",
                json!({}),
                json!({}),
                StartOptions {
                    execution: Some(child.clone()),
                    metadata: ExecutionContext {
                        scope: scope.clone(),
                        namespace: "local".into(),
                        environment: "local".into(),
                        invocation_id: invocation.into(),
                        parent_execution: Some(parent.clone()),
                        workflow_call_depth: 1,
                        ..ExecutionContext::default()
                    },
                    ..StartOptions::default()
                },
            )
            .await
            .expect("persist workflow-call child through Runtime");
    }

    sqlx::query("CREATE TABLE flektor_test_cancel_failure (execution_id TEXT PRIMARY KEY)")
        .execute(storage.pool())
        .await
        .expect("create cancellation fault fixture");
    sqlx::query("INSERT INTO flektor_test_cancel_failure (execution_id) VALUES ($1)")
        .bind(blocked_child.execution_id.as_str())
        .execute(storage.pool())
        .await
        .expect("select the second child as the injected failure point");
    sqlx::query(
        "CREATE FUNCTION flektor_test_reject_child_cancel() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.status = 'cancelled' AND EXISTS (
                 SELECT 1 FROM flektor_test_cancel_failure
                 WHERE execution_id = NEW.execution_id
             ) THEN
                 RAISE EXCEPTION 'injected mid-cascade failure';
             END IF;
             RETURN NEW;
         END;
         $$",
    )
    .execute(storage.pool())
    .await
    .expect("install one-shot mid-cascade fault");
    sqlx::query(
        "CREATE TRIGGER flektor_test_reject_child_cancel
         BEFORE UPDATE OF status ON flektor_executions
         FOR EACH ROW EXECUTE FUNCTION flektor_test_reject_child_cancel()",
    )
    .execute(storage.pool())
    .await
    .expect("install PostgreSQL cancellation fault trigger");

    let current_parent = first_runtime
        .read_handle()
        .load_execution(&parent)
        .await
        .expect("load parent before cancellation")
        .expect("parent exists before cancellation");
    let cancellation = first_runtime
        .control_execution(ExecutionControlRequest {
            scope: ControlScope {
                organization: "test-org".into(),
                namespace: "local".into(),
                environment: "local".into(),
            },
            execution: parent.clone(),
            command_id: "workflow-call-recovery-cancel-parent".into(),
            expected_revision: current_parent.revision,
            reason: "exercise durable cancellation recovery".into(),
            action: RemoteControlAction::Cancel,
        })
        .await;
    assert!(
        cancellation.is_err(),
        "the injected child failure must stop the synchronous cascade: {cancellation:?}"
    );

    let parent_after_failure = storage
        .load(&execution_context(&scope, &parent), &parent)
        .await
        .expect("load cancelled parent")
        .expect("parent exists");
    let first_after_failure = storage
        .load(&execution_context(&scope, &first_child), &first_child)
        .await
        .expect("load first child after injected failure")
        .expect("first child exists");
    let blocked_after_failure = storage
        .load(&execution_context(&scope, &blocked_child), &blocked_child)
        .await
        .expect("load blocked child after injected failure")
        .expect("blocked child exists");
    assert_eq!(parent_after_failure.status, WorkflowStatus::Cancelled);
    assert_eq!(first_after_failure.status, WorkflowStatus::Cancelled);
    assert_eq!(blocked_after_failure.status, WorkflowStatus::Running);

    let queued_jobs = sqlx::query(
        "SELECT job_json FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(parent.execution_id.as_str())
    .bind(parent.run_id.as_str())
    .fetch_all(storage.pool())
    .await
    .expect("load durable cancellation job");
    assert!(queued_jobs.iter().any(|row| {
        row.try_get::<Json<Value>, _>("job_json")
            .is_ok_and(|job| job.0["kind"]["type"] == "workflow_call_cancellation")
    }));

    sqlx::query("DROP TRIGGER flektor_test_reject_child_cancel ON flektor_executions")
        .execute(storage.pool())
        .await
        .expect("remove mid-cascade fault");
    sqlx::query("DROP FUNCTION flektor_test_reject_child_cancel()")
        .execute(storage.pool())
        .await
        .expect("drop fault function");
    sqlx::query("DROP TABLE flektor_test_cancel_failure")
        .execute(storage.pool())
        .await
        .expect("drop fault fixture");
    first_runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop Runtime after injected mid-cascade failure");
    drop(first_runtime);
    drop(storage);

    let reopened_storage = connect_storage(&options, &resolver).await;
    let mut reopened_runtime = runtime(Arc::clone(&reopened_storage), true);
    reopened_runtime
        .serve()
        .expect("serve Runtime after restart");
    TimeTimeout(Duration::from_secs(5), async {
        loop {
            match reopened_runtime
                .resume_admission(&AdmissionSelector::Host, None)
                .await
            {
                Ok(_) => break,
                Err(CoreError::AdapterNotConfigured { .. }) => {
                    TimeSleep(Duration::from_millis(20)).await;
                }
                Err(error) => panic!("resume Host admission after Runtime restart: {error}"),
            }
        }
    })
    .await
    .expect("restarted Runtime did not acquire engine membership");
    let recovered = wait_for_status(
        &reopened_storage,
        &scope,
        &blocked_child,
        WorkflowStatus::Cancelled,
    )
    .await;
    assert_eq!(recovered.status, WorkflowStatus::Cancelled);
    reopened_runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("stop restarted Runtime");
}

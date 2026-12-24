#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use flektor_contracts::domain::state::{FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowProgram,
    WorkflowRegistration,
};
use flektor_contracts::ports::{
    AdminRole, EngineMembershipConfig, EngineMembershipPort, ExecutionJournalStore,
    SchedulerAdapter, ScopeGrant, TerminalWakeId, TerminalWakeup, TimerPort,
};
use flektor_host::embedded_host::ScopedControlCredential;
use flektor_host::host::{
    AdapterBundle, FlektorRuntime, HostBuilder, PersistenceBundle, QueueBundle,
};
use flektor_host::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use flektor_host::protocol_impl::{ControlHost, EmbeddedControlHost, flektor_control_v1 as pb};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresJobQueue, PostgresMembership, PostgresModuleSet, PostgresOptions,
    PostgresScheduleDispatcher, PostgresScheduler, PostgresStateStore, PostgresStorage,
    PostgresTimer, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use futures::StreamExt;
use futures::stream::BoxStream;
use serde_json::{Value, json};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{sleep as TimeSleep, timeout as TimeTimeout};

const WAIT: Duration = Duration::from_secs(20);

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

pub(crate) async fn start_database() -> Option<(ContainerAsync<Postgres>, String)> {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP PostgreSQL terminal wake-up tests: set FLEKTOR_TEST_SERVICES=1 to run services"
        );
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL terminal wake-up tests: Docker is unavailable");
        return None;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL test container");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let dsn = format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable");
    let storage = connect(&dsn).await;
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    Some((container, dsn))
}

/// Opens a storage with its own pool, as another process would.
pub(crate) async fn connect(dsn: &str) -> PostgresStorage {
    connect_with(dsn, PostgresBase::Standard.modules()).await
}

/// Opens a storage that selects `modules`.
pub(crate) async fn connect_with(dsn: &str, modules: PostgresModuleSet) -> PostgresStorage {
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(modules)
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    PostgresStorage::connect(options, &TestSecretResolver(dsn.to_owned()))
        .await
        .expect("connect PostgreSQL test storage")
}

async fn next(hints: &mut BoxStream<'static, TerminalWakeup>) -> TerminalWakeup {
    TimeTimeout(WAIT, hints.next())
        .await
        .expect("a hint arrives")
        .expect("the stream stays open")
}

/// One Host over the shared database. Every Host can run the steps of any execution.
pub(crate) struct SharedHost {
    pub(crate) control: Arc<EmbeddedControlHost>,
    token: String,
    /// Bounds concurrent starts, which contend for one quota row of the organization.
    starts: Semaphore,
}

impl SharedHost {
    pub(crate) const SCOPE: [&'static str; 3] = ["local", "terminal", "integration"];

    /// Starts a Host that stores delays but never resumes them.
    async fn start(dsn: &str) -> Self {
        Self::compose(dsn, HostBuilder::new().builtins_all(), false, Vec::new()).await
    }

    /// Starts a Host from `builder`. With `dispatches`, it also resumes stored delays.
    pub(crate) async fn compose(
        dsn: &str,
        builder: HostBuilder,
        dispatches: bool,
        workflows: Vec<WorkflowRegistration>,
    ) -> Self {
        let storage = Arc::new(connect(dsn).await);
        let queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
        let state = Arc::new(PostgresStateStore::new(storage.as_ref().clone()));
        let scheduler = PostgresScheduler::new(storage.as_ref().clone());
        let mut adapters = AdapterBundle::new()
            .persistence(PersistenceBundle::new(storage.clone()).with_state_store(state))
            .queue(QueueBundle::new(queue.clone(), queue))
            .port(
                "engine_membership",
                Arc::new(
                    PostgresMembership::new(
                        storage.as_ref().clone(),
                        EngineMembershipConfig::default(),
                    )
                    .expect("configure engine membership"),
                ) as Arc<dyn EngineMembershipPort>,
            )
            .port(
                "timer",
                Arc::new(PostgresTimer::new(storage.as_ref().clone())) as Arc<dyn TimerPort>,
            )
            .port(
                "scheduler",
                Arc::new(scheduler.clone()) as Arc<dyn SchedulerAdapter>,
            )
            .resource(Arc::new(storage.readiness_resource()));
        if dispatches {
            adapters = adapters.resource(Arc::new(PostgresScheduleDispatcher::new(scheduler)));
        }
        let host = builder
            .adapters(adapters)
            .expect("compose durable Host")
            .build()
            .expect("build Host");
        let mut runtime = FlektorRuntime::from_host(host).expect("build runtime");
        runtime
            .register_workflow(Self::registration("wake", "mapping", &json!({"value": 1})))
            .await
            .expect("register workflow");
        runtime
            .register_workflow(Self::registration(
                "idle",
                "delay",
                &json!({"durationMs": 1}),
            ))
            .await
            .expect("register idle workflow");
        for workflow in workflows {
            runtime
                .register_workflow(workflow)
                .await
                .expect("register workflow");
        }
        runtime.serve().expect("start worker and resources");
        let token = "t".repeat(64);
        let control =
            EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("embedded Host");
        control
            .configure_scope_credentials(vec![
                ScopedControlCredential::static_token(
                    token.clone(),
                    vec![ScopeGrant {
                        organization: Self::SCOPE[0].into(),
                        project: None,
                        environment: None,
                        role: AdminRole::WorkflowUser,
                    }],
                )
                .expect("credential"),
            ])
            .expect("scope credentials");
        Self {
            control,
            token,
            starts: Semaphore::new(4),
        }
    }

    fn registration(id: &str, operation: &str, input: &Value) -> WorkflowRegistration {
        Self::node_registration(id, &json!({"operation": operation, "input": input}))
    }

    /// Registers a workflow with one node, whose fields come from `node`.
    pub(crate) fn node_registration(id: &str, node: &Value) -> WorkflowRegistration {
        let mut node = node.clone();
        node["id"] = json!("only");
        let document = WorkflowDocument::from_json_str(
            &json!({
                "api_version": "1.0.0",
                "workflow": {"id": id, "entry": ["only"], "event_schema": {"type": "object"}},
                "nodes": [node]
            })
            .to_string(),
        )
        .expect("workflow document");
        WorkflowRegistration {
            scope: ProductScope::new(Self::SCOPE[0], Self::SCOPE[1], Self::SCOPE[2])
                .expect("scope"),
            definition_id: id.into(),
            version: Version::init(),
            version_tag: Some("production".into()),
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

    fn context(&self) -> ControlRequestContext {
        ControlRequestContext {
            authorization: Some(format!("Bearer {}", self.token)),
        }
    }

    fn scope() -> Option<pb::Scope> {
        Some(pb::Scope {
            organization: Self::SCOPE[0].into(),
            project: Self::SCOPE[1].into(),
            environment: Self::SCOPE[2].into(),
        })
    }

    /// Waits for the result of an execution that this Host did not start.
    async fn take_result(
        &self,
        execution_id: &str,
    ) -> Result<pb::TakeExecutionResultResponse, ControlError> {
        self.control
            .take_execution_result(
                self.context(),
                pb::TakeExecutionResultRequest {
                    scope: Self::scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: execution_id.into(),
                        run_id: "run-0".into(),
                    }),
                },
            )
            .await
    }

    /// Starts an execution and waits for its result. Returns its status and when it arrived.
    pub(crate) async fn run(
        &self,
        workflow: &str,
        execution_id: String,
    ) -> (String, DateTime<Utc>) {
        let permit = self.starts.acquire().await.expect("start permit");
        let result = self.control.take_execution_result(
            self.context(),
            pb::TakeExecutionResultRequest {
                scope: Self::scope(),
                execution: Some(pb::ExecutionRef {
                    execution_id: execution_id.clone(),
                    run_id: "run-0".into(),
                }),
            },
        );
        let start = async {
            let started = self
                .control
                .start_execution(
                    self.context(),
                    pb::StartExecutionRequest {
                        scope: Self::scope(),
                        request_id: format!("start-{execution_id}"),
                        execution_id,
                        run_id: "run-0".into(),
                        collect_result: true,
                        input_json: b"{}".to_vec(),
                        feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                        feature_decision_snapshot_json: serde_json::to_vec(
                            &FeatureDecisionSnapshot::empty(),
                        )
                        .expect("feature decision snapshot"),
                        registered_workflow_id: workflow.into(),
                        registered_workflow_version: "1.0.0".into(),
                        ..Default::default()
                    },
                )
                .await;
            drop(permit);
            started
        };
        let (result, start) = tokio::join!(result, start);
        start.expect("start execution");
        (result.expect("execution result").status, Utc::now())
    }
}

/// Resumes every delayed execution. No Host does it, so idle executions wait for this call.
async fn resume_idle(storage: &PostgresStorage) {
    let scheduler = PostgresScheduler::new(storage.clone());
    while scheduler.dispatch_due(256).await.expect("resume delays") > 0 {}
}

#[tokio::test]
async fn hints_reach_another_process_and_the_stream_recovers_a_lost_connection() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let receiver = connect(&dsn).await;
    let writer = connect(&dsn).await;
    let ended = TerminalWakeId::for_execution(
        &ExecutionRef::new("ended", "run-0").expect("execution reference"),
    );
    let announce = |payload: String| {
        let pool = writer.pool().clone();
        async move {
            sqlx::query("SELECT pg_notify('flektor_execution_terminal', $1)")
                .bind(payload)
                .execute(&pool)
                .await
                .expect("send hint");
        }
    };
    let mut hints = receiver.terminal_wakeups().expect("PostgreSQL sends hints");

    // Act
    let connected = next(&mut hints).await;
    announce("not-a-wake-id".into()).await;
    announce(ended.as_str().into()).await;
    let first = next(&mut hints).await;
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE query LIKE 'LISTEN%' AND pid <> pg_backend_pid()",
    )
    .execute(writer.pool())
    .await
    .expect("drop the listening connection");
    let lost = next(&mut hints).await;
    let reconnected = next(&mut hints).await;
    announce(ended.as_str().into()).await;
    let second = next(&mut hints).await;
    receiver.pool().close().await;

    // Assert
    assert_eq!(connected, TerminalWakeup::Connected);
    assert_eq!(first, TerminalWakeup::Terminal(ended.clone()));
    assert_eq!(lost, TerminalWakeup::Disconnected);
    assert_eq!(reconnected, TerminalWakeup::Connected);
    assert_eq!(second, TerminalWakeup::Terminal(ended));
}

#[tokio::test]
async fn a_result_arrives_when_another_process_finishes_the_execution() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let first = SharedHost::start(&dsn).await;
    let second = SharedHost::start(&dsn).await;

    // Act
    let mut statuses = Vec::new();
    for index in 0..8 {
        let (status, _) = TimeTimeout(WAIT, first.run("wake", format!("remote-{index}")))
            .await
            .expect("the result arrives");
        statuses.push(status);
    }
    first.control.shutdown(WAIT).await.expect("stop first Host");
    second
        .control
        .shutdown(WAIT)
        .await
        .expect("stop second Host");

    // Assert
    assert_eq!(statuses, vec!["succeeded"; 8]);
}

#[tokio::test]
async fn only_the_starting_host_delivers_a_result() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let probe = connect(&dsn).await;
    let first = SharedHost::start(&dsn).await;
    let second = SharedHost::start(&dsn).await;
    let running = "asked-while-running";
    let started = first.run("idle", running.into());
    let asked = async {
        while sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM flektor_executions WHERE execution_id = $1 AND revision > 1",
        )
        .bind(running)
        .fetch_one(probe.pool())
        .await
        .expect("count executions")
            == 0
        {
            TimeSleep(Duration::from_millis(20)).await;
        }
        let result = TimeTimeout(Duration::from_secs(5), second.take_result(running));
        let resume = async {
            TimeSleep(Duration::from_millis(500)).await;
            resume_idle(&probe).await;
        };
        tokio::join!(result, resume).0
    };

    // Act
    let (started, while_running) = TimeTimeout(WAIT, async { tokio::join!(started, asked) })
        .await
        .expect("the starting Host delivers the result");
    let after_the_end = TimeTimeout(WAIT, second.take_result(running))
        .await
        .expect("the reservation expires");
    first.control.shutdown(WAIT).await.expect("stop first Host");
    second
        .control
        .shutdown(WAIT)
        .await
        .expect("stop second Host");

    // Assert
    assert_eq!(started.0, "succeeded");
    assert!(
        while_running.is_err(),
        "another Host accepts the subscription and never completes it"
    );
    assert_eq!(
        after_the_end.expect_err("no Host-local result").code,
        ControlErrorCode::NotFound
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement: set FLEKTOR_TEST_SERVICES=1 and run with --ignored --nocapture"]
async fn measure_idle_queries_and_result_delay() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let probe = connect(&dsn).await;
    let transactions = || async {
        sqlx::query("SELECT pg_stat_clear_snapshot()")
            .execute(probe.pool())
            .await
            .expect("refresh statistics");
        sqlx::query_scalar::<_, i64>(
            "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()",
        )
        .fetch_one(probe.pool())
        .await
        .expect("read transaction count")
    };

    let first = Arc::new(SharedHost::start(&dsn).await);
    let second = SharedHost::start(&dsn).await;
    TimeSleep(Duration::from_secs(3)).await;
    let before = transactions().await;
    TimeSleep(Duration::from_secs(5)).await;
    println!("waiting=0 tx_per_s={}", (transactions().await - before) / 5);

    for waiting in [1_usize, 100, 500] {
        // Act
        let mut results = JoinSet::new();
        for index in 0..waiting {
            let first = Arc::clone(&first);
            results.spawn(async move {
                let id = format!("idle-{waiting}-{index}");
                let (status, arrived) = first.run("idle", id.clone()).await;
                (id, status, arrived)
            });
        }
        while sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM flektor_executions
             WHERE execution_id LIKE $1 AND revision > 1",
        )
        .bind(format!("idle-{waiting}-%"))
        .fetch_one(probe.pool())
        .await
        .expect("count executions")
            < i64::try_from(waiting).expect("count")
        {
            TimeSleep(Duration::from_millis(50)).await;
        }
        TimeSleep(Duration::from_secs(1)).await;
        let before = transactions().await;
        TimeSleep(Duration::from_secs(5)).await;
        let idle = transactions().await - before;
        let pending = results.len();
        resume_idle(&probe).await;
        let mut delays = Vec::new();
        while let Some(result) = results.join_next().await {
            let (id, status, arrived) = result.expect("result task");
            assert_eq!(status, "succeeded");
            let finished: DateTime<Utc> = sqlx::query_scalar(
                "SELECT updated_at FROM flektor_executions WHERE execution_id = $1",
            )
            .bind(id)
            .fetch_one(probe.pool())
            .await
            .expect("read finish time");
            delays.push((arrived - finished).num_microseconds().unwrap_or(i64::MAX));
        }
        delays.sort_unstable();

        // Assert
        assert_eq!(pending, waiting, "every caller must still be waiting");
        println!(
            "waiting={waiting} tx_per_s={} delay_us p50={} p99={} max={}",
            idle / 5,
            delays[delays.len() / 2],
            delays[delays.len() * 99 / 100],
            delays[delays.len() - 1],
        );
    }
    first.control.shutdown(WAIT).await.expect("stop first Host");
    second
        .control
        .shutdown(WAIT)
        .await
        .expect("stop second Host");
}

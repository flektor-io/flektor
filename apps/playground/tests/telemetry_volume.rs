#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::{BTreeMap, BTreeSet};
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use flektor_contracts::domain::context::{
    DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeContext, ProductScope,
    TransitionId,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::node::{NodeDefinition, Operation, WakeReason};
use flektor_contracts::domain::state::{
    ExecutionView, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, WakePayload,
};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    DefinitionArtifact, DefinitionProvenance, Edge, Endpoint, EventKind, NodeStatus, Workflow,
    WorkflowDocument, WorkflowProgram, WorkflowRegistration, WorkflowStatus,
};
use flektor_contracts::ports::{
    EffectClass, EffectDeclaration, EngineMembershipConfig, EventDeliveryPolicy, EventEnvelope,
    EventIngressRequest, EventIngressScope, EventPort, ExecutionStore, JobQueue, LogRecord,
    LogSink, ResourceLifecycle, RuntimeEvent, RuntimeEventSink, SchedulerAdapter, TimerPort,
};
use flektor_host::host::{FlektorRuntime, HostBuilder, ObservabilityBundle, QueueBundle};
use flektor_host::storage_postgres_implementation::{
    PostgresJobQueue, PostgresMembership, PostgresMigrator, PostgresOptions, PostgresScheduler,
    PostgresStorage, PostgresTimer, PostgresTls, TlsMode,
};
use flektor_infrastructure_telemetry::{ExportProfile, OtlpOptions, TelemetryProfile};
use flektor_plugin_sdk::{
    ConnectorErrorKind, Invocation, OperatorDescriptor, OperatorError, OperatorHandler,
    OperatorOutput, OperatorRegistration, SecretHandleResolver, StaticConnectorPackage,
};
use flektor_runtime::composition::internal::{EngineRuntimeConfig, StartOptions};
use flektor_runtime::event_ingress::DurableEventBroker;
use flektor_runtime::execution::SystemClock;
use flektor_runtime::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
use serde::Serialize;
use serde_json::{Value, json};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::{ContainerAsync, runners::AsyncRunner};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::{sleep as TimeSleep, timeout as TimeTimeout};

const OPERATOR_KIND: &str = "FLEKTOR.OPS_02_VOLUME:STEP";

#[derive(Default)]
struct CapturedEvents(Mutex<Vec<RuntimeEvent>>);

#[async_trait]
impl RuntimeEventSink for CapturedEvents {
    async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        self.0.lock().expect("event capture lock").push(event);
        Ok(())
    }
}

#[derive(Default)]
struct CapturedLogs(AtomicUsize);

#[async_trait]
impl LogSink for CapturedLogs {
    async fn emit(&self, _context: &NodeContext, _record: LogRecord) -> Result<(), CoreError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct VolumeOperator;

#[async_trait]
impl OperatorHandler for VolumeOperator {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        match invocation.node_id.as_str() {
            "retry_then_success" if invocation.attempt < 3 => {
                Err(OperatorError::new("OPS_02_RETRY", "retry fixture failure")
                    .with_kind(ConnectorErrorKind::Transient))
            }
            "terminal_failure" => Err(OperatorError::new(
                "OPS_02_TERMINAL",
                "terminal fixture failure",
            )),
            _ => Ok(OperatorOutput {
                output: json!({"completed": true}),
                ..OperatorOutput::default()
            }),
        }
    }
}

fn volume_operator_package() -> StaticConnectorPackage {
    let descriptor = OperatorDescriptor {
        kind: OPERATOR_KIND.into(),
        schema_version: 1,
        config_schema: serde_json::from_value(json!({"type": "object"}))
            .expect("operator config schema"),
        output_schema: serde_json::from_value(json!({"type": "object"}))
            .expect("operator output schema"),
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..OperatorDescriptor::default()
    };
    StaticConnectorPackage::from_registrations(
        "flektor-ops-02-volume-fixture",
        "flektor.ops_02_volume",
        "1.0.0",
        vec![OperatorRegistration::new(
            descriptor,
            Arc::new(VolumeOperator),
        )],
    )
}

struct RuntimeFixture {
    runtime: FlektorRuntime,
    events: Arc<CapturedEvents>,
    logs: Arc<CapturedLogs>,
}

impl RuntimeFixture {
    fn observability(
        events: &Arc<CapturedEvents>,
        logs: &Arc<CapturedLogs>,
    ) -> ObservabilityBundle {
        ObservabilityBundle::new(
            Some(Arc::clone(logs) as Arc<dyn LogSink>),
            Some(Arc::clone(events) as Arc<dyn RuntimeEventSink>),
            None,
            None,
        )
    }

    fn runtime_config(owner: &str) -> EngineRuntimeConfig {
        let mut config = EngineRuntimeConfig::default();
        config.worker.owner_id = owner.into();
        config.observability.summary_events_enabled = true;
        config
    }

    fn memory() -> Self {
        let events = Arc::new(CapturedEvents::default());
        let logs = Arc::new(CapturedLogs::default());
        let queue = VolatileJobQueue::new(4096);
        let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
        store.disable_event_delivery();
        let host = HostBuilder::in_memory_with(queue, store)
            .install(volume_operator_package())
            .observability(Self::observability(&events, &logs))
            .build()
            .expect("build in-memory volume Host");
        let runtime = FlektorRuntime::from_host_with_runtime_config(
            host,
            Self::runtime_config("ops-02-volume-memory"),
        )
        .expect("build in-memory volume Runtime");
        Self {
            runtime,
            events,
            logs,
        }
    }

    async fn postgres(storage: Arc<PostgresStorage>) -> Self {
        let events = Arc::new(CapturedEvents::default());
        let logs = Arc::new(CapturedLogs::default());
        let queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
        let store: Arc<dyn ExecutionStore> = storage.clone();
        let job_queue: Arc<dyn JobQueue> = queue.clone();
        let broker = DurableEventBroker::new(
            Arc::clone(&store),
            Arc::clone(&job_queue),
            Arc::new(SystemClock),
            EventDeliveryPolicy::default(),
        );
        let scheduler = PostgresScheduler::new(storage.as_ref().clone());
        let host = HostBuilder::in_memory()
            .install(volume_operator_package())
            .store(Arc::clone(&store))
            .engine_membership_port(Arc::new(
                PostgresMembership::new(
                    storage.as_ref().clone(),
                    EngineMembershipConfig::default(),
                )
                .expect("configure PostgreSQL membership"),
            ))
            .queue_bundle(QueueBundle::new(queue.clone(), queue.clone()))
            .resource(Arc::new(storage.readiness_resource()))
            .resource(Arc::new(PostgresScheduleDispatchResource::new(
                scheduler.clone(),
                job_queue,
            )))
            .observability(Self::observability(&events, &logs))
            .port("events", Arc::clone(&broker) as Arc<dyn EventPort>)
            .expect("install PostgreSQL event port")
            .event_ingress(broker.clone())
            .port(
                "scheduler",
                Arc::new(scheduler) as Arc<dyn SchedulerAdapter>,
            )
            .expect("install PostgreSQL scheduler")
            .port(
                "timer",
                Arc::new(PostgresTimer::new(storage.as_ref().clone())) as Arc<dyn TimerPort>,
            )
            .expect("install PostgreSQL timer");
        let built = host.build().expect("build PostgreSQL volume Host");
        let runtime = FlektorRuntime::from_host_with_runtime_config(
            built,
            Self::runtime_config("ops-02-volume-postgres"),
        )
        .expect("build PostgreSQL volume Runtime");
        Self {
            runtime,
            events,
            logs,
        }
    }

    async fn run_scenarios(&mut self, prefix: &str) -> BTreeMap<String, String> {
        let scenarios = [
            (
                "linear_5_adopted_trace",
                linear_workflow("linear_5_adopted_trace", 5),
            ),
            ("linear_40", linear_workflow("linear_40", 40)),
            ("linear_160", linear_workflow("linear_160", 160)),
            ("fanout_1", fanout_workflow("fanout_1", 1)),
            ("fanout_32", fanout_workflow("fanout_32", 32)),
            ("wait_wake_timeout", wait_workflow()),
            ("retry_success", retry_workflow()),
            ("terminal_failure", terminal_failure_workflow()),
        ];
        let mut scenario_ids = BTreeMap::new();
        for (scenario, document) in scenarios {
            let workflow_id = document.workflow.id.clone();
            let execution_id = format!("{prefix}-{scenario}");
            let registration = registration(document);
            assert!(
                registration.validate().is_ok(),
                "invalid registration for {scenario}: {:?}",
                registration.validate()
            );
            let registered = self.runtime.register_workflow(registration).await;
            assert!(registered.is_ok(), "register {scenario}: {registered:?}");
            let execution = ExecutionRef::new(&execution_id, "run-0").expect("execution ref");
            let options = StartOptions {
                execution: Some(execution.clone()),
                metadata: ExecutionContext {
                    scope: ProductScope::default(),
                    namespace: "local".into(),
                    environment: "local".into(),
                    ..ExecutionContext::default()
                },
                ..StartOptions::default()
            };
            let mut options = options;
            if scenario == "linear_5_adopted_trace" {
                options.metadata.trace_id = "4bf92f3577b34da6a3ce929d0e0e4736".into();
                options.metadata.span_id = "00f067aa0ba902b7".into();
            }
            self.runtime
                .start_durable_with_options(&workflow_id, json!({}), json!({}), options)
                .await
                .expect("start volume workflow");
            if scenario == "wait_wake_timeout" {
                wait_for_node_status(&self.runtime, &execution, "wait_for_event").await;
                self.runtime
                    .publish_event(EventIngressRequest {
                        scope: EventIngressScope {
                            namespace: "local".into(),
                            environment: "local".into(),
                        },
                        event: EventEnvelope {
                            event_type: "node.ops02.volume.ready".into(),
                            event_id: format!("{prefix}-ready-event"),
                            correlation_key: "ops02-volume-key".into(),
                            scope: Some(ProductScope::default()),
                            ..EventEnvelope::default()
                        },
                        target_execution: Some(execution.clone()),
                        target_node: Some("wait_for_event".into()),
                        source_identity: None,
                        event_catalog_digest: None,
                    })
                    .await
                    .expect("wake first wait");
            }
            let view = wait_for_terminal(&self.runtime, &execution).await;
            wait_for_captured_terminal(&self.events, &execution, scenario).await;
            assert_reconstructed_facts(&self.events, &execution, &view);
            if scenario == "wait_wake_timeout" {
                let events = self.events.0.lock().expect("event capture lock");
                let events = events
                    .iter()
                    .filter(|event| event.execution == execution)
                    .collect::<Vec<_>>();
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| event.event_type == EventKind::ExecutionSuspended)
                        .count(),
                    2
                );
                let timeout = &view.nodes["wait_for_timeout"];
                assert!(
                    timeout.error == "wait timed out"
                        || timeout.output.get("timedOut") == Some(&json!(true)),
                    "{prefix}: expected a timeout: {timeout:?}"
                );
            } else if scenario == "terminal_failure" {
                assert_eq!(view.status, WorkflowStatus::Failed);
            } else {
                assert_eq!(
                    view.status,
                    WorkflowStatus::Succeeded,
                    "{prefix} {scenario}: {:?}",
                    view.nodes
                        .iter()
                        .filter(|(_, node)| !node.error.is_empty())
                        .map(|(id, node)| (id, &node.error))
                        .collect::<Vec<_>>()
                );
            }
            if scenario == "linear_5_adopted_trace" {
                let events = self.events.0.lock().expect("event capture lock");
                let execution_events = events
                    .iter()
                    .filter(|event| event.execution == execution)
                    .collect::<Vec<_>>();
                assert!(!execution_events.is_empty());
                assert!(
                    execution_events
                        .iter()
                        .all(|event| { event.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736" })
                );
            }
            scenario_ids.insert(execution_id, scenario.into());
        }
        scenario_ids
    }
}

fn assert_reconstructed_facts(
    captured: &CapturedEvents,
    execution: &ExecutionRef,
    view: &ExecutionView,
) {
    let events = captured.0.lock().expect("event capture lock");
    let events = events
        .iter()
        .filter(|event| &event.execution == execution)
        .collect::<Vec<_>>();
    let summary = events
        .iter()
        .rev()
        .find_map(|event| event.attributes.get("summary").and_then(Value::as_array))
        .expect("terminal event carries a summary");
    assert_eq!(summary.len(), view.nodes.len());
    let mut compared = 0;
    for (index, (node_id, node)) in view.nodes.iter().enumerate() {
        let entry = &summary[index];
        assert_eq!(entry["node_index"], index);
        assert_eq!(entry["status"], node.status.as_str());
        assert_eq!(entry["attempts"], node.attempts.max(0));
        if let Some(event) = events.iter().rev().find(|event| {
            event.node_id.as_deref() == Some(node_id.as_str())
                && matches!(
                    event.event_type,
                    EventKind::NodeFinished | EventKind::WaitWoken
                )
        }) {
            for key in ["status", "attempts", "ready_at", "finished_at"] {
                assert_eq!(
                    event.attributes.get(key),
                    entry.get(key),
                    "{node_id}: {key}"
                );
            }
            let lifecycle_history = event.attributes["attempt_history"]
                .as_array()
                .expect("lifecycle attempt history");
            let summary_history = entry["attempt_history"]
                .as_array()
                .expect("summary attempt history");
            assert_eq!(lifecycle_history.len(), summary_history.len());
            for (lifecycle, summary) in lifecycle_history.iter().zip(summary_history) {
                let mut lifecycle = lifecycle.clone();
                let mut summary = summary.clone();
                let lifecycle_duration = lifecycle.as_object_mut().unwrap().remove("duration_ms");
                let summary_duration = summary.as_object_mut().unwrap().remove("duration_ms");
                match (lifecycle_duration, summary_duration) {
                    (Some(left), Some(right)) => assert!(
                        (left.as_f64().unwrap() - right.as_f64().unwrap()).abs() < 1e-9,
                        "{node_id}: duration differs"
                    ),
                    (None, None) => (),
                    _ => panic!("{node_id}: duration presence differs"),
                }
                assert_eq!(lifecycle, summary, "{node_id}: attempt history");
            }
            compared += 1;
        }
    }
    assert!(compared > 0, "no lifecycle node facts were compared");
}

fn registration(document: WorkflowDocument) -> WorkflowRegistration {
    let workflow_id = document.workflow.id.clone();
    WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: workflow_id,
        version: Version::init(),
        version_tag: Some("telemetry-volume".into()),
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

fn document(id: &str, entry: Vec<String>, nodes: Vec<NodeDefinition>) -> WorkflowDocument {
    WorkflowDocument::new(
        Version::init(),
        Workflow {
            id: id.into(),
            entry,
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        nodes,
    )
}

fn mapping_node(id: String) -> NodeDefinition {
    NodeDefinition {
        id,
        ..NodeDefinition::default()
    }
}

fn linear_workflow(id: &str, count: usize) -> WorkflowDocument {
    let mut nodes = Vec::with_capacity(count);
    let mut edges = Vec::with_capacity(count.saturating_sub(1));
    for index in 0..count {
        nodes.push(mapping_node(format!("node_{index}")));
        if index > 0 {
            edges.push(edge(
                &format!("node_{}", index - 1),
                &format!("node_{index}"),
            ));
        }
    }
    let mut document = document(id, vec!["node_0".into()], nodes);
    document.edges = edges;
    document
}

fn fanout_workflow(id: &str, width: usize) -> WorkflowDocument {
    let mut nodes = vec![mapping_node("root".into()), mapping_node("join".into())];
    let mut edges = Vec::with_capacity(width * 2);
    for index in 0..width {
        let branch = format!("branch_{index}");
        nodes.push(mapping_node(branch.clone()));
        edges.push(edge("root", &branch));
        edges.push(edge(&branch, "join"));
    }
    let mut document = document(id, vec!["root".into()], nodes);
    document.edges = edges;
    document
}

fn wait_workflow() -> WorkflowDocument {
    let mut first = mapping_node("wait_for_event".into());
    first.operation = Operation::WaitEvent;
    first.input = json!({
        "eventName": "node.ops02.volume.ready",
        "correlationKey": "ops02-volume-key",
        "timeoutMs": 5_000
    })
    .as_object()
    .expect("wait input map")
    .clone();
    let mut second = mapping_node("wait_for_timeout".into());
    second.operation = Operation::WaitEvent;
    second.input = json!({
        "eventName": "node.ops02.volume.never",
        "correlationKey": "ops02-timeout-key",
        "timeoutMs": 100
    })
    .as_object()
    .expect("timeout input map")
    .clone();
    let mut document = document(
        "wait_wake_timeout",
        vec!["wait_for_event".into()],
        vec![first, second, mapping_node("finish".into())],
    );
    document.edges = vec![
        edge("wait_for_event", "wait_for_timeout"),
        edge("wait_for_timeout", "finish"),
    ];
    document
}

fn retry_workflow() -> WorkflowDocument {
    let mut node = custom_node("retry_then_success");
    node.policies = serde_json::from_value(json!({"retries": {
        "max_attempts": 3,
        "backoff_ms": 1,
        "on_max_attempts": "fail"
    }}))
    .expect("retry policies");
    document("retry_success", vec![node.id.clone()], vec![node])
}

fn terminal_failure_workflow() -> WorkflowDocument {
    let node = custom_node("terminal_failure");
    document("terminal_failure", vec![node.id.clone()], vec![node])
}

fn custom_node(id: &str) -> NodeDefinition {
    NodeDefinition {
        id: id.into(),
        operation: Operation::from_kind(OPERATOR_KIND),
        ..NodeDefinition::default()
    }
}

fn edge(from: &str, to: &str) -> Edge {
    Edge {
        from: Endpoint::node(from),
        to: Endpoint::node(to),
        on: None,
        when: None,
        error: None,
    }
}

async fn wait_for_node_status(runtime: &FlektorRuntime, execution: &ExecutionRef, node: &str) {
    TimeTimeout(Duration::from_secs(10), async {
        loop {
            if runtime
                .load_execution(execution)
                .await
                .expect("load waiting execution")
                .is_some_and(|view| {
                    view.nodes
                        .get(node)
                        .is_some_and(|state| state.status == NodeStatus::Waiting)
                })
            {
                break;
            }
            TimeSleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first wait did not suspend");
}

async fn wait_for_terminal(runtime: &FlektorRuntime, execution: &ExecutionRef) -> ExecutionView {
    TimeTimeout(Duration::from_secs(30), async {
        loop {
            if let Some(view) = runtime
                .load_execution(execution)
                .await
                .expect("load volume execution")
                && view.status.is_terminal()
            {
                break view;
            }
            TimeSleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("volume workflow did not reach a terminal state")
}

async fn wait_for_captured_terminal(
    events: &CapturedEvents,
    execution: &ExecutionRef,
    scenario: &str,
) {
    let delivered = TimeTimeout(Duration::from_secs(10), async {
        loop {
            let has_terminal = events
                .0
                .lock()
                .expect("event capture lock")
                .iter()
                .any(|event| {
                    event.execution == *execution
                        && (matches!(
                            event.event_type,
                            EventKind::WorkflowFinished
                                | EventKind::ExecutionTerminated
                                | EventKind::ExecutionCancelled
                        ) || (event.event_type == EventKind::WaitWoken
                            && event.attributes.contains_key("summary")))
                });
            if has_terminal {
                break;
            }
            TimeSleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if delivered.is_err() {
        let kinds = events
            .0
            .lock()
            .expect("event capture lock")
            .iter()
            .filter(|event| event.execution == *execution)
            .map(|event| event.event_type)
            .collect::<Vec<_>>();
        panic!("terminal event was not delivered for {scenario}; received {kinds:?}");
    }
}

struct PostgresScheduleDispatchResource {
    scheduler: PostgresScheduler,
    queue: Arc<dyn JobQueue>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl PostgresScheduleDispatchResource {
    fn new(scheduler: PostgresScheduler, queue: Arc<dyn JobQueue>) -> Self {
        Self {
            scheduler,
            queue,
            task: Mutex::new(None),
        }
    }

    async fn run(scheduler: PostgresScheduler, queue: Arc<dyn JobQueue>) {
        const HOLDER: &str = "ops-02-telemetry-volume-scheduler";
        loop {
            TimeSleep(Duration::from_millis(10)).await;
            let context = NodeContext::new();
            let leases = match scheduler
                .claim_due(&context, HOLDER, Duration::from_secs(30), 64)
                .await
            {
                Ok(leases) => leases,
                Err(_) => continue,
            };
            for lease in leases {
                let schedule_id = lease.schedule_id.clone();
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
                    transition_id: TransitionId::new(schedule_id.clone())
                        .expect("scheduled transition id"),
                    node: JobNodeRef::named(request.node.id).expect("scheduled node id"),
                    kind: JobKind::Wake {
                        reason: WakeReason::Timer,
                        payload: WakePayload {
                            event: request.payload,
                            ..WakePayload::default()
                        },
                    },
                };
                if queue.enqueue(&context, job).await.is_ok() {
                    let _ = scheduler
                        .complete(&schedule_id, HOLDER, fencing_token)
                        .await;
                } else {
                    let _ = scheduler.release(&schedule_id, HOLDER, fencing_token).await;
                }
            }
        }
    }
}

#[async_trait]
impl ResourceLifecycle for PostgresScheduleDispatchResource {
    fn start(&self) -> Result<(), CoreError> {
        let mut task = self.task.lock().expect("schedule task lock");
        if task.is_none() {
            *task = Some(tokio::spawn(Self::run(
                self.scheduler.clone(),
                Arc::clone(&self.queue),
            )));
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "ops-02-telemetry-volume-scheduler"
    }

    async fn health(&self) -> Result<(), CoreError> {
        Ok(())
    }

    fn quiesce(&self) {}

    async fn shutdown(&self, _deadline: Duration) -> Result<(), CoreError> {
        if let Some(task) = self.task.lock().expect("schedule task lock").take() {
            task.abort();
        }
        Ok(())
    }
}

struct PostgresFixture {
    _container: ContainerAsync<Postgres>,
    storage: Arc<PostgresStorage>,
}

struct TestSecretResolver(String);

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "postgres/ops-02-volume" {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "TEST_SECRET_UNAVAILABLE",
                "unknown test handle",
            ))
        }
    }
}

impl PostgresFixture {
    async fn start() -> Option<Self> {
        if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP OPS-02 PostgreSQL measurement: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        if !ProcessCommand::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP OPS-02 PostgreSQL measurement: Docker is unavailable");
            return None;
        }
        let container = Postgres::default()
            .start()
            .await
            .expect("start OPS-02 PostgreSQL service");
        let host = container.get_host().await.expect("PostgreSQL host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("PostgreSQL port");
        let resolver = TestSecretResolver(format!(
            "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
        ));
        let options = PostgresOptions::new("postgres/ops-02-volume")
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .expect("configure PostgreSQL options");
        let storage = Arc::new(
            PostgresStorage::connect(options, &resolver)
                .await
                .expect("connect PostgreSQL service"),
        );
        PostgresMigrator::new(storage.pool().clone())
            .migrate()
            .await
            .expect("apply PostgreSQL migrations");
        Some(Self {
            _container: container,
            storage,
        })
    }
}

#[derive(Default, Serialize)]
struct KindBytes {
    count: usize,
    total_bytes: usize,
    min_bytes: usize,
    max_bytes: usize,
}

#[derive(Default, Serialize)]
struct ScenarioBytes {
    records: usize,
    total_bytes: usize,
    kinds: BTreeMap<String, KindBytes>,
}

fn project_profile(profile: ExportProfile, event: &RuntimeEvent) -> bool {
    match profile {
        ExportProfile::Full => true,
        ExportProfile::Lifecycle => !matches!(
            event.event_type,
            EventKind::NodeStarted | EventKind::NodeRetrying | EventKind::NodeWaiting
        ),
        ExportProfile::Summary => !matches!(
            event.event_type,
            EventKind::NodeStarted
                | EventKind::NodeRetrying
                | EventKind::NodeWaiting
                | EventKind::NodeFinished
                | EventKind::NodeSkipped
        ),
    }
}

fn without_added_facts(event: &RuntimeEvent) -> RuntimeEvent {
    let mut event = event.clone();
    for key in [
        "attempts",
        "attempt_history",
        "ready_at",
        "finished_at",
        "summary",
    ] {
        event.attributes.remove(key);
    }
    if event.event_type == EventKind::WaitWoken {
        event.attributes.remove("status");
    }
    event
}

async fn capture_otlp_records(events: &[RuntimeEvent], profile: ExportProfile) -> Vec<Value> {
    let projected_count = events
        .iter()
        .filter(|event| project_profile(profile, event))
        .count();
    if projected_count == 0 {
        return Vec::new();
    }
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind telemetry volume collector");
    let address = listener.local_addr().expect("collector address");
    let collector = tokio::spawn(async move {
        let mut records = Vec::with_capacity(projected_count);
        loop {
            let Ok(Ok((mut socket, _))) =
                TimeTimeout(Duration::from_secs(2), listener.accept()).await
            else {
                break;
            };
            let batch = read_otlp_request(&mut socket).await;
            records.extend(
                batch["resourceLogs"][0]["scopeLogs"][0]["logRecords"]
                    .as_array()
                    .expect("OTLP log records")
                    .iter()
                    .cloned(),
            );
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .expect("respond to collector request");
        }
        records
    });
    let sinks = TelemetryProfile::otlp(
        OtlpOptions::new(format!("http://{address}/"))
            .export_profile(profile)
            .batch_size(512)
            .queue_capacity(projected_count.max(1)),
    )
    .expect("configure measurement OTLP exporter");
    let event_sink = sinks.events().expect("OTLP event sink");
    for event in events.iter().cloned() {
        event_sink
            .emit(&NodeContext::new(), event)
            .await
            .expect("send captured runtime event to OTLP encoder");
    }
    sinks.shutdown().await;
    collector.await.expect("collector task")
}

async fn read_otlp_request(socket: &mut TcpStream) -> Value {
    let mut request = Vec::new();
    let mut chunk = [0_u8; 4096];
    let (header_end, content_length) = loop {
        let read = socket.read(&mut chunk).await.expect("read OTLP request");
        assert_ne!(read, 0, "collector received a closed request");
        request.extend_from_slice(&chunk[..read]);
        if let Some(header_end) = request.windows(4).position(|value| value == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&request[..header_end]).to_ascii_lowercase();
            let content_length = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .and_then(|value| value.trim().parse::<usize>().ok())
                .expect("OTLP request content length");
            if request.len() >= header_end + 4 + content_length {
                break (header_end, content_length);
            }
        }
    };
    serde_json::from_slice(&request[header_end + 4..header_end + 4 + content_length])
        .expect("decode OTLP JSON request")
}

fn report_profile(
    events: &[RuntimeEvent],
    records: &[Value],
    scenario_ids: &BTreeMap<String, String>,
    profile: ExportProfile,
) -> Value {
    let mut scenarios_by_record = BTreeMap::new();
    for event in events
        .iter()
        .filter(|event| project_profile(profile, event))
    {
        let key = (
            event.trace_id.to_ascii_lowercase(),
            event.span_id.to_ascii_lowercase(),
            event.event_type.as_str().to_owned(),
        );
        let scenario = scenario_ids
            .get(&event.execution.execution_id.to_string())
            .expect("scenario for captured execution");
        scenarios_by_record.insert(key, scenario.clone());
    }
    let mut by_scenario: BTreeMap<String, ScenarioBytes> = BTreeMap::new();
    for record in records {
        let trace_id = record["traceId"].as_str().expect("OTLP trace ID");
        let span_id = record["spanId"].as_str().expect("OTLP span ID");
        let event_type = record["body"]["stringValue"]
            .as_str()
            .expect("OTLP event type");
        let scenario = scenarios_by_record
            .get(&(trace_id.into(), span_id.into(), event_type.into()))
            .expect("scenario for encoded OTLP record");
        let bytes = serde_json::to_vec(record)
            .expect("encode one OTLP log record")
            .len();
        let entry = by_scenario.entry(scenario.clone()).or_default();
        entry.records += 1;
        entry.total_bytes += bytes;
        let kind = entry.kinds.entry(event_type.into()).or_default();
        if kind.count == 0 {
            kind.min_bytes = bytes;
        } else {
            kind.min_bytes = kind.min_bytes.min(bytes);
        }
        kind.max_bytes = kind.max_bytes.max(bytes);
        kind.count += 1;
        kind.total_bytes += bytes;
    }
    serde_json::to_value(by_scenario).expect("serialize telemetry measurement")
}

async fn profile_report(
    events: &[RuntimeEvent],
    scenario_ids: &BTreeMap<String, String>,
    profile: ExportProfile,
) -> Value {
    let records = capture_otlp_records(events, profile).await;
    report_profile(events, &records, scenario_ids, profile)
}

fn correlation_report(events: &[RuntimeEvent], scenario_ids: &BTreeMap<String, String>) -> Value {
    let mut by_execution: BTreeMap<&str, Vec<&RuntimeEvent>> = BTreeMap::new();
    for event in events {
        by_execution
            .entry(event.execution.execution_id.as_str())
            .or_default()
            .push(event);
    }
    let mut report = BTreeMap::new();
    for (execution_id, execution_events) in by_execution {
        let scenario = scenario_ids
            .get(execution_id)
            .expect("scenario for correlation execution");
        let traces = execution_events
            .iter()
            .map(|event| event.trace_id.as_str())
            .collect::<BTreeSet<_>>();
        let mut node_spans: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for event in &execution_events {
            if let Some(node_id) = event.node_id.as_deref() {
                node_spans
                    .entry(node_id)
                    .or_default()
                    .insert(event.span_id.as_str());
            }
        }
        let unique_spans = node_spans
            .values()
            .filter_map(|spans| spans.iter().next().copied())
            .collect::<BTreeSet<_>>();
        let adopted_trace_preserved = if scenario == "linear_5_adopted_trace" {
            Some(traces.len() == 1 && traces.contains("4bf92f3577b34da6a3ce929d0e0e4736"))
        } else {
            None
        };
        report.insert(
            scenario.clone(),
            json!({
                "recordsShareTrace": !execution_events.is_empty()
                    && traces.len() == 1
                    && !traces.contains(""),
                "nodeSpansDistinguishable": !node_spans.is_empty()
                    && node_spans.values().all(|spans| spans.len() == 1)
                    && unique_spans.len() == node_spans.len(),
                "nodeRecordNodes": node_spans.len(),
                "adoptedTracePreserved": adopted_trace_preserved,
            }),
        );
    }
    serde_json::to_value(report).expect("serialize correlation measurement")
}

async fn measure_composition(label: &str, fixture: &mut RuntimeFixture) -> Value {
    fixture.runtime.serve().expect("serve measurement runtime");
    // Keep the scenario future off the test task's stack.
    let scenarios = Box::pin(fixture.run_scenarios(label)).await;
    let events = fixture.events.0.lock().expect("event capture lock").clone();
    let baseline = events.iter().map(without_added_facts).collect::<Vec<_>>();
    let full_current = events
        .iter()
        .map(|event| {
            let mut event = event.clone();
            event.attributes.remove("summary");
            event
        })
        .collect::<Vec<_>>();
    let report = json!({
        "logRecords": fixture.logs.0.load(Ordering::Relaxed),
        "runtimeEvents": events.len(),
        "correlation": correlation_report(&events, &scenarios),
        "baselineFull": profile_report(&baseline, &scenarios, ExportProfile::Full).await,
        "currentFull": profile_report(&full_current, &scenarios, ExportProfile::Full).await,
        "lifecycle": profile_report(&full_current, &scenarios, ExportProfile::Lifecycle).await,
        "summary": profile_report(&events, &scenarios, ExportProfile::Summary).await,
    });
    fixture
        .runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("shutdown telemetry volume runtime");
    println!("OPS-02 volume {label}: {report}");
    report
}

#[tokio::test]
async fn telemetry_volume_is_recorded_for_memory_and_postgres_compositions() {
    // Arrange and measure the always-available in-memory composition.
    let mut memory = RuntimeFixture::memory();
    let memory_report = Box::pin(measure_composition("memory", &mut memory)).await;

    // Measure the same functional scenario matrix against PostgreSQL when its service is enabled.
    let Some(postgres) = PostgresFixture::start().await else {
        eprintln!("PostgreSQL measurement remains pending for the Docker-enabled validation job");
        assert!(memory_report["currentFull"].is_object());
        return;
    };
    let mut durable = RuntimeFixture::postgres(Arc::clone(&postgres.storage)).await;
    let postgres_report = Box::pin(measure_composition("postgres", &mut durable)).await;

    // Assert
    assert!(memory_report["currentFull"].is_object());
    assert!(memory_report["lifecycle"].is_object());
    assert!(memory_report["summary"].is_object());
    assert!(
        memory_report["correlation"]
            .as_object()
            .expect("memory correlation report")
            .values()
            .all(|scenario| scenario["recordsShareTrace"] == true)
    );
    assert_eq!(
        memory_report["correlation"]["linear_5_adopted_trace"]["adoptedTracePreserved"],
        true
    );
    assert!(postgres_report["currentFull"].is_object());
}

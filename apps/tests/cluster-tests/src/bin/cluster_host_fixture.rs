use std::env::var as EnvVar;
use std::error::Error;
use std::io::Error as IoError;
use std::io::ErrorKind as IoErrorKind;
use std::net::SocketAddr;
use std::process::exit as ProcessExit;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinSet as TaskJoinSet;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{
    Clock, DefinitionHash, ExecutionRef, InvocationId, NodeContext, TransitionId,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::node::WakeReason;
use flektor_contracts::domain::state::{
    Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, WakePayload,
};
use flektor_contracts::ports::{
    EngineMembershipConfig, EngineMembershipPort, FlowControlStorePort, JobQueue, PublicationSink,
    PublishEventIntent, ResourceLifecycle, SchedulerAdapter, TimerPort,
};
use flektor_control_redis::{RedisControlPlane, RedisFlowControlStore, RedisOptions};
use flektor_host::host::{FlektorRuntime, FlektorRuntimeReadHandle, WorkflowSource};
use flektor_host::host::{HostBuilder, QueueBundle};
use flektor_host::storage_postgres_implementation::{
    PostgresJobOutbox, PostgresMembership, PostgresOptions, PostgresScheduler, PostgresStorage,
    PostgresTimer, PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_queue_kafka::{KafkaOptions, KafkaQueueBundle};
use flektor_runtime::composition::internal::StartOptions;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, Semaphore, watch};
use tokio::task::JoinHandle;

struct FixturePublicationSink(SocketAddr);

#[async_trait]
impl PublicationSink for FixturePublicationSink {
    async fn publish(
        &self,
        _context: &NodeContext,
        intent: PublishEventIntent,
    ) -> Result<(), CoreError> {
        let mut stream = TcpStream::connect(self.0)
            .await
            .map_err(|_| CoreError::Message {
                message: "fixture publication destination is unavailable".into(),
            })?;
        let request = json!({
            "destination": intent.destination,
            "effectKey": intent.effect_key
        });
        stream
            .write_all(format!("{request}\n").as_bytes())
            .await
            .map_err(|_| CoreError::Message {
                message: "fixture publication request failed".into(),
            })?;
        let mut response = String::new();
        BufReader::new(stream)
            .read_line(&mut response)
            .await
            .map_err(|_| CoreError::Message {
                message: "fixture publication acknowledgement failed".into(),
            })?;
        if response.trim() == "ACK" {
            Ok(())
        } else {
            Err(CoreError::Message {
                message: "fixture publication acknowledgement was lost".into(),
            })
        }
    }
}

struct ScheduleDispatchResource {
    scheduler: PostgresScheduler,
    queue: Arc<dyn JobQueue>,
    owner: String,
    cancellation: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ScheduleDispatchResource {
    fn new(scheduler: PostgresScheduler, queue: Arc<dyn JobQueue>, owner: String) -> Self {
        let (cancellation, _) = watch::channel(false);
        Self {
            scheduler,
            queue,
            owner,
            cancellation,
            task: Mutex::new(None),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The local cluster fixture only schedules identifiers and nodes produced by its valid test requests."
    )]
    async fn run(
        scheduler: PostgresScheduler,
        queue: Arc<dyn JobQueue>,
        owner: String,
        mut cancellation: watch::Receiver<bool>,
    ) {
        loop {
            tokio::select! {
                changed = cancellation.changed() => {
                    if changed.is_err() || *cancellation.borrow() {
                        break;
                    }
                }
                () = TimeSleep(Duration::from_millis(20)) => {}
            }
            if *cancellation.borrow() {
                break;
            }

            let context = NodeContext::new();
            let leases = match scheduler
                .claim_due(&context, &owner, Duration::from_secs(30), 64)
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
                        .complete(&schedule_id, &owner, fencing_token)
                        .await;
                } else {
                    let _ = scheduler.release(&schedule_id, &owner, fencing_token).await;
                }
            }
        }
    }
}

#[async_trait]
impl ResourceLifecycle for ScheduleDispatchResource {
    fn start(&self) -> Result<(), CoreError> {
        let mut task = self.task.lock().map_err(|_| CoreError::Message {
            message: "schedule dispatcher lock poisoned".into(),
        })?;
        if task.is_none() {
            *task = Some(tokio::spawn(Self::run(
                self.scheduler.clone(),
                Arc::clone(&self.queue),
                self.owner.clone(),
                self.cancellation.subscribe(),
            )));
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "postgres-schedule-dispatcher"
    }

    fn quiesce(&self) {
        self.cancellation.send_replace(true);
    }

    async fn health(&self) -> Result<(), CoreError> {
        let task = self.task.lock().map_err(|_| CoreError::Message {
            message: "schedule dispatcher lock poisoned".into(),
        })?;
        if task.as_ref().is_some_and(JoinHandle::is_finished) {
            return Err(CoreError::Message {
                message: "PostgreSQL schedule dispatcher stopped unexpectedly".into(),
            });
        }
        Ok(())
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.cancellation.send_replace(true);
        let task = self
            .task
            .lock()
            .map_err(|_| CoreError::Message {
                message: "schedule dispatcher lock poisoned".into(),
            })?
            .take();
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

struct FixtureSecrets(String);

impl SecretHandleResolver for FixtureSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "postgres/test-dsn" {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "secret.not_found",
                "unknown fixture handle",
            ))
        }
    }
}

struct ControlledClock(AtomicI64);

impl ControlledClock {
    fn new(offset_millis: i64) -> Self {
        Self(AtomicI64::new(offset_millis))
    }

    fn set_offset_millis(&self, offset_millis: i64) {
        self.0.store(offset_millis, Ordering::Release);
    }
}

impl Clock for ControlledClock {
    fn now(&self) -> chrono::DateTime<Utc> {
        Utc::now() + ChronoDuration::milliseconds(self.0.load(Ordering::Acquire))
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let owner_id = EnvVar("FLEKTOR_CLUSTER_OWNER_ID")?;
    let effect_destination = EnvVar("FLEKTOR_CLUSTER_EFFECT_DESTINATION")?.parse::<SocketAddr>()?;
    let postgres_dsn = EnvVar("FLEKTOR_CLUSTER_POSTGRES_DSN")?;
    let postgres_options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .map_err(|_| "invalid PostgreSQL fixture options")?;
    let secrets = FixtureSecrets(postgres_dsn);
    let storage = PostgresStorage::connect(postgres_options, &secrets)
        .await
        .map_err(|_| "PostgreSQL fixture connection failed")?;
    let outbox = PostgresJobOutbox::new(storage.clone());
    let kafka = KafkaQueueBundle::connect(
        KafkaOptions::new(
            EnvVar("FLEKTOR_CLUSTER_KAFKA_BOOTSTRAP")?,
            EnvVar("FLEKTOR_CLUSTER_KAFKA_TOPIC")?,
            EnvVar("FLEKTOR_CLUSTER_KAFKA_GROUP")?,
        ),
        outbox,
        &secrets,
        format!("{owner_id}-relay"),
    )
    .await
    .map_err(|_| "Kafka fixture connection failed")?;
    let redis_options = RedisOptions::new(EnvVar("FLEKTOR_CLUSTER_REDIS_URL")?)?
        .with_scope("cluster-test", EnvVar("FLEKTOR_CLUSTER_REDIS_SCOPE")?)
        .with_timeouts(Duration::from_secs(2), Duration::from_secs(1))
        .map_err(|_| "invalid Redis fixture options")?;
    let redis = RedisControlPlane::connect(redis_options, &secrets)
        .await
        .map_err(|_| "Redis fixture connection failed")?;
    let flow_control: Arc<dyn FlowControlStorePort> =
        Arc::new(RedisFlowControlStore::new(Arc::clone(&redis)));
    let membership: Arc<dyn EngineMembershipPort> = Arc::new(PostgresMembership::new(
        storage.clone(),
        EngineMembershipConfig::default(),
    )?);
    let clock = Arc::new(ControlledClock::new(0));
    let scheduler = PostgresScheduler::new(storage.clone());
    let host = HostBuilder::new()
        .builtins_all()
        .publication_sink(Arc::new(FixturePublicationSink(effect_destination)))
        .store(Arc::new(storage.clone()))
        .queue_bundle(QueueBundle::new(
            kafka.job_queue.clone(),
            kafka.job_consumer.clone(),
        ))
        .engine_membership_port(membership)
        .clock(Arc::clone(&clock) as Arc<dyn Clock>)
        .resource(Arc::new(storage.readiness_resource()))
        .resource(redis)
        .resource(Arc::new(ScheduleDispatchResource::new(
            scheduler.clone(),
            kafka.job_queue.clone(),
            format!("{owner_id}-schedule-dispatch"),
        )))
        .port(
            "timer",
            Arc::new(PostgresTimer::new(storage.clone())) as Arc<dyn TimerPort>,
        )
        .map_err(|_| "PostgreSQL timer port could not be composed")?
        .port(
            "scheduler",
            Arc::new(scheduler) as Arc<dyn SchedulerAdapter>,
        )
        .map_err(|_| "PostgreSQL scheduler port could not be composed")?
        .port("flow_control", flow_control)
        .map_err(|_| "Redis flow-control port could not be composed")?
        .build()
        .map_err(|_| "Host fixture could not be composed")?;
    let mut runtime =
        FlektorRuntime::from_host(host).map_err(|_| "Host runtime could not be created")?;
    runtime.register(WorkflowSource::Json(
        r#"{"api_version":"1.0.0","workflow":{"id":"cluster-fixture","entry":["finish"]},"nodes":[{"id":"finish","operation":"end"}]}"#.into(),
    ))
    .map_err(|_| "Host fixture workflow could not be registered")?;
    runtime.register(WorkflowSource::Json(
        r#"{"api_version":"1.0.0","workflow":{"id":"cluster-drain-fixture","entry":["pause"]},"nodes":[{"id":"pause","operation":"delay","input":{"durationMs":15000}}]}"#.into(),
    ))
    .map_err(|_| "Host drain fixture workflow could not be registered")?;
    runtime.register(WorkflowSource::Json(
        r#"{"api_version":"1.0.0","workflow":{"id":"cluster-capacity-timer","entry":["pause"]},"nodes":[{"id":"pause","operation":"delay","input":{"durationMs":"@event.durationMs"}},{"id":"finish","operation":"end"}],"edges":[{"from":"pause","to":"finish"}]}"#.into(),
    ))
    .map_err(|_| "Host capacity timer workflow could not be registered")?;
    runtime.register(WorkflowSource::Json(
        r#"{"api_version":"1.0.0","workflow":{"id":"cluster-effect-deduplicating-fixture","entry":["publish","finish"]},"nodes":[{"id":"publish","operation":"publish_event","input":{"destination":"fixture/deduplicating","type":"workflow.completed","key":"cluster-effect","payload":{"fixture":true}}},{"id":"finish","operation":"end"}],"edges":[{"from":"publish","to":"finish"}]}"#.into(),
    ))
    .map_err(|_| "Host deduplicating effect workflow could not be registered")?;
    runtime.register(WorkflowSource::Json(
        r#"{"api_version":"1.0.0","workflow":{"id":"cluster-effect-non-deduplicating-fixture","entry":["publish","finish"]},"nodes":[{"id":"publish","operation":"publish_event","input":{"destination":"fixture/non-deduplicating","type":"workflow.completed","key":"cluster-effect","payload":{"fixture":true}}},{"id":"finish","operation":"end"}],"edges":[{"from":"publish","to":"finish"}]}"#.into(),
    ))
    .map_err(|_| "Host non-deduplicating effect workflow could not be registered")?;
    runtime
        .serve()
        .map_err(|_| "Host fixture could not be served")?;

    let read_handle = runtime.read_handle();
    let runtime = Arc::new(RwLock::new(runtime));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    println!("READY {address}");
    let command_slots = Arc::new(Semaphore::new(512));
    let mut command_tasks = TaskJoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let permit = Arc::clone(&command_slots).acquire_owned().await?;
                let read_handle = read_handle.clone();
                let clock = Arc::clone(&clock);
                let runtime = Arc::clone(&runtime);
                let owner_id = owner_id.clone();
                command_tasks.spawn(async move {
                    let _permit = permit;
                    Box::pin(handle_command(stream, read_handle, clock, runtime, &owner_id)).await
                });
            }
            Some(result) = command_tasks.join_next(), if !command_tasks.is_empty() => {
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) if client_disconnected(error.as_ref()) => {}
                    Ok(Err(error)) => return Err(error),
                    Err(error) => return Err(Box::new(error)),
                }
            }
        }
    }
}

fn client_disconnected(error: &(dyn Error + 'static)) -> bool {
    error.downcast_ref::<IoError>().is_some_and(|error| {
        matches!(
            error.kind(),
            IoErrorKind::BrokenPipe | IoErrorKind::ConnectionAborted | IoErrorKind::ConnectionReset
        )
    })
}

async fn handle_command(
    mut stream: TcpStream,
    read_handle: FlektorRuntimeReadHandle,
    clock: Arc<ControlledClock>,
    runtime: Arc<RwLock<FlektorRuntime>>,
    owner_id: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut line = String::new();
    BufReader::new(&mut stream).read_line(&mut line).await?;
    let response = match line.trim() {
        "status" => {
            let readiness = read_handle.readiness().await;
            json!({
                "alive": true,
                "ready": readiness.ready,
                "lifecycle": format!("{:?}", readiness.lifecycle),
                "diagnostics": readiness
                    .diagnostics
                    .iter()
                    .map(|diagnostic| diagnostic.code.as_str())
                    .collect::<Vec<_>>(),
                "resources": readiness.resources
                    .iter()
                    .map(|resource| json!({"resource": resource.resource, "health": resource.health}))
                    .collect::<Vec<_>>()
            })
        }
        command if command == "execution" || command.starts_with("execution ") => {
            let execution_id = command
                .strip_prefix("execution ")
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{owner_id}-execution"));
            let execution = ExecutionRef::new(execution_id, "run-0")?;
            match read_handle.load_execution(&execution).await {
                Ok(Some(view)) => json!({
                    "present": true,
                    "terminal": view.status.is_terminal(),
                    "status": format!("{:?}", view.status),
                    "nodes": view
                        .nodes
                        .iter()
                        .map(|(id, node)| json!({
                            "node": id,
                            "status": format!("{:?}", node.status),
                            "attempts": node.attempts,
                            "maxAttempts": node.max_attempts,
                            "error": node.error
                        }))
                        .collect::<Vec<_>>(),
                    "pendingInvocations": view.pending_invocations.len()
                }),
                Ok(None) => json!({"present": false, "terminal": false}),
                Err(_) => json!({"present": false, "terminal": false}),
            }
        }
        "start" => {
            let runtime = runtime.read().await;
            json!({"started": start_work(&runtime, owner_id).await})
        }
        command if command.starts_with("start ") => {
            let execution_suffix = &command[6..];
            let valid_suffix = !execution_suffix.is_empty()
                && execution_suffix.len() <= 64
                && execution_suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
            if valid_suffix {
                let runtime = runtime.read().await;
                json!({"started": start_workflow(
                    &runtime,
                    owner_id,
                    "cluster-fixture",
                    execution_suffix,
                ).await})
            } else {
                json!({"started": false})
            }
        }
        "start-drain-work" => {
            let runtime = runtime.read().await;
            json!({"started": start_drain_work(&runtime, owner_id).await})
        }
        command if command.starts_with("start-soak ") => {
            let execution_suffix = &command[11..];
            let valid_suffix = !execution_suffix.is_empty()
                && execution_suffix.len() <= 64
                && execution_suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
            if valid_suffix {
                let runtime = runtime.read().await;
                json!({"started": start_workflow(
                    &runtime,
                    owner_id,
                    "cluster-drain-fixture",
                    execution_suffix,
                ).await})
            } else {
                json!({"started": false})
            }
        }
        command if command.starts_with("start-capacity-timer ") => {
            let mut parts = command[21..].splitn(2, ' ');
            let duration_ms = parts.next().and_then(|value| value.parse::<u64>().ok());
            let execution_suffix = parts.next().unwrap_or_default();
            let valid_suffix = !execution_suffix.is_empty()
                && execution_suffix.len() <= 64
                && execution_suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
            let started = if let Some(duration_ms) =
                duration_ms.filter(|duration| (0..=132_000).contains(duration))
                && valid_suffix
            {
                let runtime = runtime.read().await;
                start_workflow_with_event(
                    &runtime,
                    owner_id,
                    "cluster-capacity-timer",
                    execution_suffix,
                    json!({"durationMs": duration_ms}),
                )
                .await
            } else {
                false
            };
            json!({"started": started})
        }
        "start-effect-deduplicating" => {
            let runtime = runtime.read().await;
            json!({"started": start_effect_work(&runtime, owner_id, true).await})
        }
        "start-effect-non-deduplicating" => {
            let runtime = runtime.read().await;
            json!({"started": start_effect_work(&runtime, owner_id, false).await})
        }
        command if command.starts_with("start-effect-deduplicating ") => {
            let execution_suffix = &command[27..];
            let valid_suffix = !execution_suffix.is_empty()
                && execution_suffix.len() <= 64
                && execution_suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
            if valid_suffix {
                let runtime = runtime.read().await;
                json!({"started": start_effect_work_with_suffix(
                    &runtime,
                    owner_id,
                    true,
                    execution_suffix,
                ).await})
            } else {
                json!({"started": false})
            }
        }
        command if command.starts_with("start-effect-non-deduplicating ") => {
            let execution_suffix = &command[31..];
            let valid_suffix = !execution_suffix.is_empty()
                && execution_suffix.len() <= 64
                && execution_suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
            if valid_suffix {
                let runtime = runtime.read().await;
                json!({"started": start_effect_work_with_suffix(
                    &runtime,
                    owner_id,
                    false,
                    execution_suffix,
                ).await})
            } else {
                json!({"started": false})
            }
        }
        "start-lost-response" => {
            let runtime = runtime.read().await;
            let _ = start_work(&runtime, owner_id).await;
            return Ok(());
        }
        "drain" => {
            let mut runtime = runtime.write().await;
            json!({
                "drained": runtime
                    .drain(Duration::from_secs(30), "cluster fixture replacement", None)
                    .await
                    .is_ok()
            })
        }
        command if command.starts_with("skew ") => {
            let offset = command[5..].parse::<i64>()?;
            clock.set_offset_millis(offset);
            json!({"skewed": true})
        }
        _ => json!({"error": "unsupported command"}),
    };
    stream.write_all(format!("{response}\n").as_bytes()).await?;
    Ok(())
}

async fn start_work(runtime: &FlektorRuntime, owner_id: &str) -> bool {
    start_workflow(runtime, owner_id, "cluster-fixture", "execution").await
}

async fn start_drain_work(runtime: &FlektorRuntime, owner_id: &str) -> bool {
    start_workflow(
        runtime,
        owner_id,
        "cluster-drain-fixture",
        "drain-execution",
    )
    .await
}

async fn start_effect_work(runtime: &FlektorRuntime, owner_id: &str, deduplicating: bool) -> bool {
    let execution_suffix = if deduplicating {
        "effect-deduplicating"
    } else {
        "effect-non-deduplicating"
    };
    start_effect_work_with_suffix(runtime, owner_id, deduplicating, execution_suffix).await
}

async fn start_effect_work_with_suffix(
    runtime: &FlektorRuntime,
    owner_id: &str,
    deduplicating: bool,
    execution_suffix: &str,
) -> bool {
    let (workflow_id, suffix) = if deduplicating {
        ("cluster-effect-deduplicating-fixture", execution_suffix)
    } else {
        ("cluster-effect-non-deduplicating-fixture", execution_suffix)
    };
    start_workflow(runtime, owner_id, workflow_id, suffix).await
}

async fn start_workflow(
    runtime: &FlektorRuntime,
    owner_id: &str,
    workflow_id: &str,
    execution_suffix: &str,
) -> bool {
    start_workflow_with_event(runtime, owner_id, workflow_id, execution_suffix, json!({})).await
}

async fn start_workflow_with_event(
    runtime: &FlektorRuntime,
    owner_id: &str,
    workflow_id: &str,
    execution_suffix: &str,
    event: Value,
) -> bool {
    let Ok(execution) = ExecutionRef::new(format!("{owner_id}-{execution_suffix}"), "run-0") else {
        return false;
    };
    runtime
        .start_durable_with_options(
            workflow_id,
            event,
            json!({}),
            StartOptions {
                execution: Some(execution),
                ..StartOptions::default()
            },
        )
        .await
        .is_ok()
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("cluster Host fixture failed: {error}");
        ProcessExit(1);
    }
}

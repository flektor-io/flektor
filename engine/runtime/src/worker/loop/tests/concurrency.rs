use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

use crate::application::operators::BuiltinOperators;
use crate::application::operators::schema::task_rules;
use crate::config::EngineRuntimeConfig;
use crate::contracts::ports::{
    AuthorizationMode, Error as OperatorError, NodeFactory, NodeOperator, NodeRuntime,
    OperatorDescriptor, OperatorRegistration, Registry, RuntimePorts,
};
use crate::contracts::ports::{EffectClass, EffectDeclaration, JobConsumer, JobDelivery};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Operation, ResolvedInput, RunOutcome};
use crate::domain::utils::{JsonMap, Version};
use crate::domain::workflow::{Workflow, WorkflowDocument};
use crate::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
use crate::worker::r#loop::{Options, Orchestrator, WorkerResources};

struct BlockingOperator {
    spec: NodeDefinition,
    starts: mpsc::UnboundedSender<oneshot::Sender<()>>,
    active: Arc<AtomicUsize>,
    maximum: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
}

struct ActiveNode(Arc<AtomicUsize>);

impl Drop for ActiveNode {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl NodeOperator for BlockingOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, OperatorError> {
        let current = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.maximum.fetch_max(current, Ordering::SeqCst);
        let _active = ActiveNode(Arc::clone(&self.active));
        let (release, released) = oneshot::channel();
        self.starts
            .send(release)
            .map_err(|_| OperatorError::Message("worker test receiver dropped".into()))?;
        released
            .await
            .map_err(|_| OperatorError::Message("worker test release dropped".into()))?;
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(RunOutcome::complete(input.values))
    }
}

struct TrackedReceiveConsumer {
    inner: Arc<VolatileJobQueue>,
    started: Arc<AtomicUsize>,
    abandoned: Arc<AtomicUsize>,
}

struct PendingReceive {
    abandoned: Arc<AtomicUsize>,
    finished: bool,
}

impl Drop for PendingReceive {
    fn drop(&mut self) {
        if !self.finished {
            self.abandoned.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[async_trait]
impl JobConsumer for TrackedReceiveConsumer {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        self.inner.receive_batch(context, limit).await
    }

    async fn receive_batch_wait(
        &self,
        context: &NodeContext,
        limit: usize,
        wait: Duration,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        self.started.fetch_add(1, Ordering::SeqCst);
        let mut pending = PendingReceive {
            abandoned: Arc::clone(&self.abandoned),
            finished: false,
        };
        let result = self.inner.receive_batch_wait(context, limit, wait).await;
        pending.finished = true;
        result
    }
}

/// Blocks in each receive like a Kafka consumer and, like it, fails a receive that is cancelled.
struct CancellationRejectingConsumer {
    inner: Arc<VolatileJobQueue>,
}

#[async_trait]
impl JobConsumer for CancellationRejectingConsumer {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        tokio::select! {
            biased;
            () = context.cancellation.cancelled() => Err(CoreError::Queue {
                reason: "consumer was cancelled".into(),
            }),
            result = self.inner.receive_batch_wait(context, limit, Duration::from_millis(20)) => result,
        }
    }
}

async fn run_blocking_nodes(concurrency: usize) -> usize {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let (starts, mut started) = mpsc::unbounded_channel();
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let registry = blocking_registry(
        starts,
        Arc::clone(&active),
        Arc::clone(&maximum),
        Arc::clone(&completed),
    );
    let mut config = EngineRuntimeConfig::host_default();
    config.worker.concurrency = concurrency;
    config.worker.receive_batch_size = concurrency;
    let resources = WorkerResources {
        queue: queue.clone(),
        consumer: queue.clone(),
        store,
        cache: None,
        registry,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        authorization: AuthorizationMode::disabled(),
        placement: None,
        planner: Default::default(),
    };
    let worker = Arc::new(
        Orchestrator::new(Options::from_config(&config, resources)).expect("orchestrator"),
    );
    let workflow_count = concurrency + 1;
    for index in 0..workflow_count {
        let mut input = JsonMap::new();
        input.insert("case".into(), serde_json::json!(index));
        worker
            .start(&NodeContext::new(), blocking_document(), input)
            .await
            .expect("start blocking workflow");
    }
    assert_eq!(queue.pending(), workflow_count);

    let context = NodeContext::new();
    let mut runner = {
        let worker = Arc::clone(&worker);
        let context = context.clone();
        tokio::spawn(async move { worker.run_worker(&context).await })
    };
    let mut releases = Vec::with_capacity(workflow_count);
    for _ in 0..concurrency {
        let release = tokio::select! {
            result = &mut runner => panic!("worker stopped before node start: {result:?}"),
            result = timeout(Duration::from_secs(5), started.recv()) => result
                .expect("worker starts nodes")
                .expect("blocking node start notification"),
        };
        releases.push(release);
    }
    assert_eq!(active.load(Ordering::SeqCst), concurrency);
    assert_eq!(worker.handle().in_flight(), concurrency);
    for _ in 0..8 {
        TaskYieldNow().await;
    }
    assert!(started.try_recv().is_err());

    releases.remove(0).send(()).expect("release one node");
    let next_release = tokio::select! {
        result = &mut runner => panic!("worker stopped before next node start: {result:?}"),
        result = timeout(Duration::from_secs(5), started.recv()) => result
            .expect("next node starts after admission frees")
            .expect("next blocking node start notification"),
    };
    releases.push(next_release);
    assert_eq!(active.load(Ordering::SeqCst), concurrency);
    for release in releases {
        release.send(()).expect("release blocking node");
    }
    timeout(Duration::from_secs(5), async {
        while completed.load(Ordering::SeqCst) < workflow_count || worker.handle().in_flight() != 0
        {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("all blocking nodes complete");

    context.cancellation.cancel();
    runner
        .await
        .expect("worker task")
        .expect("worker stops cleanly");
    maximum.load(Ordering::SeqCst)
}

fn blocking_registry(
    starts: mpsc::UnboundedSender<oneshot::Sender<()>>,
    active: Arc<AtomicUsize>,
    maximum: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
) -> Arc<dyn Registry> {
    let registry = BuiltinOperators::with_builtins().expect("built-in registry");
    let spec = NodeDefinition {
        id: "blocking".into(),
        operation: Operation::Custom("ACME.TEST:BLOCKING".into()),
        ..NodeDefinition::default()
    };
    let factory: NodeFactory = Arc::new(move || {
        Box::new(BlockingOperator {
            spec: spec.clone(),
            starts: starts.clone(),
            active: Arc::clone(&active),
            maximum: Arc::clone(&maximum),
            completed: Arc::clone(&completed),
        })
    });
    registry
        .register_task(OperatorRegistration {
            descriptor: OperatorDescriptor {
                kind: "ACME.TEST:BLOCKING".into(),
                schema_version: 1,
                label: "Blocking test operator".into(),
                description: "Test operator for worker admission".into(),
                category: "test".into(),
                config_schema: serde_json::json!({"type": "object"})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                output_schema: serde_json::json!({"type": "object"})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                graph_rules: task_rules(false),
                effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                ..OperatorDescriptor::default()
            },
            factory,
        })
        .expect("register blocking operator");
    Arc::new(registry)
}

fn blocking_document() -> WorkflowDocument {
    WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "blocking-concurrency".into(),
            entry: vec!["blocking".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "blocking".into(),
            operation: Operation::Custom("ACME.TEST:BLOCKING".into()),
            ..NodeDefinition::default()
        }],
    )
}

#[tokio::test]
async fn worker_concurrency_from_engine_runtime_config_bounds_blocking_nodes() {
    // Arrange
    let concurrency = 3;

    // Act
    let maximum = run_blocking_nodes(concurrency).await;

    // Assert
    assert_eq!(maximum, concurrency);
}

#[tokio::test]
async fn default_worker_concurrency_runs_one_blocking_node_at_a_time() {
    // Arrange
    let concurrency = EngineRuntimeConfig::default().worker.concurrency;

    // Act
    let maximum = run_blocking_nodes(concurrency).await;

    // Assert
    assert_eq!(maximum, 1);
}

#[tokio::test]
async fn forced_worker_shutdown_releases_claims_after_aborting_in_flight_work() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let (starts, mut started) = mpsc::unbounded_channel();
    let active = Arc::new(AtomicUsize::new(0));
    let registry = blocking_registry(
        starts,
        Arc::clone(&active),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let mut config = EngineRuntimeConfig::host_default();
    config.worker.shutdown_grace_ms = 1;
    let resources = WorkerResources {
        queue: queue.clone(),
        consumer: queue,
        store: store.clone(),
        cache: None,
        registry,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        authorization: AuthorizationMode::disabled(),
        placement: None,
        planner: Default::default(),
    };
    let worker = Arc::new(
        Orchestrator::new(Options::from_config(&config, resources)).expect("orchestrator"),
    );
    worker
        .start(&NodeContext::new(), blocking_document(), JsonMap::new())
        .await
        .expect("start blocking workflow");
    let worker_task = {
        let worker = Arc::clone(&worker);
        tokio::spawn(async move { worker.run_worker(&NodeContext::new()).await })
    };
    let _release = timeout(Duration::from_secs(5), started.recv())
        .await
        .expect("worker starts blocking node")
        .expect("blocking node start notification");
    assert_eq!(store.active_claim_count(), 1);

    // Act
    worker.handle().quiesce();
    let outcome = timeout(Duration::from_secs(5), worker_task)
        .await
        .expect("worker completes forced shutdown")
        .expect("worker task")
        .expect("worker shutdown");

    // Assert
    assert_eq!(outcome.aborted, 1);
    assert_eq!(outcome.claims_released, 1);
    assert_eq!(store.active_claim_count(), 0);
    assert_eq!(active.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn completed_delivery_does_not_abandon_an_in_flight_receive() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let (starts, mut started_nodes) = mpsc::unbounded_channel();
    let completed = Arc::new(AtomicUsize::new(0));
    let registry = blocking_registry(
        starts,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::clone(&completed),
    );
    let receives_started = Arc::new(AtomicUsize::new(0));
    let receives_abandoned = Arc::new(AtomicUsize::new(0));
    let consumer = Arc::new(TrackedReceiveConsumer {
        inner: queue.clone(),
        started: Arc::clone(&receives_started),
        abandoned: Arc::clone(&receives_abandoned),
    });
    let mut config = EngineRuntimeConfig::host_default();
    config.worker.concurrency = 2;
    config.worker.receive_batch_size = 1;
    config.worker.idle_receive_wait_ms = 60_000;
    let resources = WorkerResources {
        queue: queue.clone(),
        consumer,
        store,
        cache: None,
        registry,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        authorization: AuthorizationMode::disabled(),
        placement: None,
        planner: Default::default(),
    };
    let worker = Arc::new(
        Orchestrator::new(Options::from_config(&config, resources)).expect("orchestrator"),
    );
    worker
        .start(&NodeContext::new(), blocking_document(), JsonMap::new())
        .await
        .expect("start blocking workflow");
    let context = NodeContext::new();
    let runner = {
        let worker = Arc::clone(&worker);
        let context = context.clone();
        tokio::spawn(async move { worker.run_worker(&context).await })
    };
    let release = timeout(Duration::from_secs(5), started_nodes.recv())
        .await
        .expect("worker starts the blocking node")
        .expect("blocking node start notification");
    timeout(Duration::from_secs(5), async {
        while receives_started.load(Ordering::SeqCst) < 2 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("worker waits for more work while the node runs");

    // Act
    release.send(()).expect("release blocking node");
    timeout(Duration::from_secs(5), async {
        while completed.load(Ordering::SeqCst) < 1 || worker.handle().in_flight() != 0 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("blocking node completes");
    for _ in 0..64 {
        TaskYieldNow().await;
    }
    let abandoned_before_shutdown = receives_abandoned.load(Ordering::SeqCst);
    context.cancellation.cancel();
    runner
        .await
        .expect("worker task")
        .expect("worker stops cleanly");

    // Assert
    assert_eq!(abandoned_before_shutdown, 0);
    assert_eq!(queue.pending(), 0);
}

#[tokio::test]
async fn completed_delivery_does_not_cancel_a_receive_that_rejects_cancellation() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let (starts, mut started_nodes) = mpsc::unbounded_channel();
    let completed = Arc::new(AtomicUsize::new(0));
    let registry = blocking_registry(
        starts,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::clone(&completed),
    );
    let consumer = Arc::new(CancellationRejectingConsumer {
        inner: queue.clone(),
    });
    let mut config = EngineRuntimeConfig::host_default();
    config.worker.concurrency = 2;
    config.worker.receive_batch_size = 1;
    let resources = WorkerResources {
        queue: queue.clone(),
        consumer,
        store,
        cache: None,
        registry,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        authorization: AuthorizationMode::disabled(),
        placement: None,
        planner: Default::default(),
    };
    let worker = Arc::new(
        Orchestrator::new(Options::from_config(&config, resources)).expect("orchestrator"),
    );
    worker
        .start(&NodeContext::new(), blocking_document(), JsonMap::new())
        .await
        .expect("start first workflow");
    let context = NodeContext::new();
    let runner = {
        let worker = Arc::clone(&worker);
        let context = context.clone();
        tokio::spawn(async move { worker.run_worker(&context).await })
    };
    let first_release = timeout(Duration::from_secs(5), started_nodes.recv())
        .await
        .expect("worker starts the first node")
        .expect("first node start notification");

    // Act
    first_release.send(()).expect("release first node");
    timeout(Duration::from_secs(5), async {
        while completed.load(Ordering::SeqCst) < 1 || worker.handle().in_flight() != 0 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("first node completes");
    let mut second_input = JsonMap::new();
    second_input.insert("case".into(), serde_json::json!("second"));
    worker
        .start(&NodeContext::new(), blocking_document(), second_input)
        .await
        .expect("start second workflow");
    let second_release = timeout(Duration::from_secs(5), started_nodes.recv())
        .await
        .expect("the worker keeps receiving after a delivery completes")
        .expect("second node start notification");

    // Assert
    second_release.send(()).expect("release second node");
    context.cancellation.cancel();
    runner
        .await
        .expect("worker task")
        .expect("worker stops cleanly");
}

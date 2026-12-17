use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Duration as ChronoDuration;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::application::operators::BuiltinOperators;
use crate::application::operators::schema::task_rules;
use crate::config::EngineRuntimeConfig;
use crate::contracts::ports::{
    AuthorizationMode, EffectClass, EffectDeclaration, Error as OperatorError,
    ExecutionJournalStore, NodeFactory, NodeOperator, NodeRuntime, OperatorDescriptor,
    OperatorRegistration, Registry, RuntimePorts,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, NodePolicies, Operation, ResolvedInput, RunOutcome};
use crate::domain::utils::{JsonMap, Version};
use crate::domain::workflow::{Workflow, WorkflowDocument, WorkflowStatus};
use crate::local::settle::Settle;
use crate::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
use crate::policy::admission::AdmissionController;
use crate::worker::r#loop::{
    Options, Orchestrator, ShutdownOutcome, TerminalCallback, WorkerResources,
};

const EXTERNAL_WAIT: &str = "ACME.TEST:EXTERNAL_WAIT";
const BOUNDED_WAIT: Duration = Duration::from_secs(5);

struct ExternalWaitProbe {
    gate: Semaphore,
    calls: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
    completed: AtomicUsize,
    slots_attached: AtomicUsize,
    retain_contexts: bool,
    retained: Mutex<Vec<NodeContext>>,
}

impl Default for ExternalWaitProbe {
    fn default() -> Self {
        Self {
            gate: Semaphore::new(0),
            calls: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            slots_attached: AtomicUsize::new(0),
            retain_contexts: false,
            retained: Mutex::new(Vec::new()),
        }
    }
}

impl ExternalWaitProbe {
    fn release(&self) {
        self.gate.add_permits(1);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn completed(&self) -> usize {
        self.completed.load(Ordering::SeqCst)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn slots_attached(&self) -> usize {
        self.slots_attached.load(Ordering::SeqCst)
    }
}

struct ActiveCall<'a>(&'a AtomicUsize);

impl Drop for ActiveCall<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ExternalWaitOperator {
    spec: NodeDefinition,
    probe: Arc<ExternalWaitProbe>,
}

#[async_trait]
impl NodeOperator for ExternalWaitOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, OperatorError> {
        if self.probe.retain_contexts {
            self.probe
                .retained
                .lock()
                .expect("retained contexts")
                .push(context.clone());
        }
        let slot = context.executor_slot.clone();
        if let Some(slot) = &slot {
            self.probe.slots_attached.fetch_add(1, Ordering::SeqCst);
            slot.suspend();
        }
        let current = self.probe.active.fetch_add(1, Ordering::SeqCst) + 1;
        let active = ActiveCall(&self.probe.active);
        self.probe.peak.fetch_max(current, Ordering::SeqCst);
        self.probe.calls.fetch_add(1, Ordering::SeqCst);
        let permit = self
            .probe
            .gate
            .acquire()
            .await
            .map_err(|_| OperatorError::Message("external wait gate closed".into()))?;
        drop(permit);
        drop(active);
        if let Some(slot) = &slot {
            slot.resume().await;
        }
        self.probe.completed.fetch_add(1, Ordering::SeqCst);
        Ok(RunOutcome::complete(input.values))
    }
}

struct SlotHarness {
    worker: Arc<Orchestrator>,
    store: Arc<VolatileExecutionStore>,
    probe: Arc<ExternalWaitProbe>,
    context: NodeContext,
    runner: Option<JoinHandle<Result<ShutdownOutcome, CoreError>>>,
}

struct SlotHarnessOptions {
    concurrency: usize,
    max_in_flight_activations: usize,
    claim_lease: Option<Duration>,
    node_timeout_ms: Option<u64>,
    on_terminal: Option<TerminalCallback>,
    retain_contexts: bool,
}

impl SlotHarnessOptions {
    fn new(concurrency: usize, max_in_flight_activations: usize) -> Self {
        Self {
            concurrency,
            max_in_flight_activations,
            claim_lease: None,
            node_timeout_ms: None,
            on_terminal: None,
            retain_contexts: false,
        }
    }
}

impl SlotHarness {
    async fn start(options: SlotHarnessOptions, executions: usize) -> (Self, Vec<ExecutionRef>) {
        let queue = VolatileJobQueue::new(16);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let probe = Arc::new(ExternalWaitProbe {
            retain_contexts: options.retain_contexts,
            ..ExternalWaitProbe::default()
        });
        let mut config = EngineRuntimeConfig::host_default();
        config.worker.concurrency = options.concurrency;
        config.worker.max_in_flight_activations = Some(options.max_in_flight_activations);
        config.worker.shutdown_grace_ms = 5_000;
        config.validate().expect("valid worker configuration");
        let resources = WorkerResources {
            queue: queue.clone(),
            consumer: queue,
            store: store.clone(),
            cache: None,
            registry: external_wait_registry(Arc::clone(&probe)),
            clock: None,
            id_gen: None,
            ports: RuntimePorts::default(),
            authorization: AuthorizationMode::disabled(),
            placement: None,
            planner: Default::default(),
        };
        let mut worker_options = Options::from_config(&config, resources);
        if let Some(claim_lease) = options.claim_lease {
            worker_options.claim_lease = claim_lease;
        }
        worker_options.on_terminal = options.on_terminal;
        let worker = Arc::new(Orchestrator::new(worker_options).expect("orchestrator"));
        let mut started = Vec::with_capacity(executions);
        for index in 0..executions {
            let mut input = JsonMap::new();
            input.insert("case".into(), serde_json::json!(index));
            let execution_id = worker
                .start(
                    &NodeContext::new(),
                    external_wait_document(options.node_timeout_ms),
                    input,
                )
                .await
                .expect("start external wait workflow");
            started.push(ExecutionRef::new(execution_id, "run-0").expect("execution"));
        }
        let context = NodeContext::new();
        let runner = {
            let worker = Arc::clone(&worker);
            let context = context.clone();
            tokio::spawn(async move { worker.run_worker(&context).await })
        };
        let harness = Self {
            worker,
            store,
            probe,
            context,
            runner: Some(runner),
        };
        (harness, started)
    }

    async fn wait_for_calls(&self, calls: usize) {
        let probe = Arc::clone(&self.probe);
        timeout(
            BOUNDED_WAIT,
            Settle::until_true(|| {
                let probe = Arc::clone(&probe);
                async move { probe.calls() >= calls }
            }),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{calls} activations reach the external wait; {} did",
                self.probe.calls()
            )
        });
    }

    async fn wait_for_status(&self, execution: &ExecutionRef, status: WorkflowStatus) {
        let store = Arc::clone(&self.store);
        timeout(
            BOUNDED_WAIT,
            Settle::until_true(|| {
                let store = Arc::clone(&store);
                let execution = execution.clone();
                async move {
                    store
                        .load(&NodeContext::new(), &execution)
                        .await
                        .ok()
                        .flatten()
                        .is_some_and(|view| view.status == status)
                }
            }),
        )
        .await
        .unwrap_or_else(|_| panic!("execution reaches {status:?}"));
    }

    async fn wait_for_idle_worker(&self) {
        let worker = Arc::clone(&self.worker);
        timeout(
            BOUNDED_WAIT,
            Settle::until_true(|| {
                let worker = Arc::clone(&worker);
                async move { worker.handle().in_flight() == 0 }
            }),
        )
        .await
        .expect("worker finishes its deliveries");
    }

    async fn stop(&mut self) -> ShutdownOutcome {
        self.context.cancellation.cancel();
        let runner = self.runner.take().expect("worker runs");
        timeout(BOUNDED_WAIT, runner)
            .await
            .expect("worker stops")
            .expect("worker task")
            .expect("worker stops cleanly")
    }

    async fn drain(&mut self) -> ShutdownOutcome {
        let runner = self.runner.take().expect("worker runs");
        timeout(BOUNDED_WAIT, runner)
            .await
            .expect("worker drains")
            .expect("worker task")
            .expect("worker drains cleanly")
    }
}

fn external_wait_registry(probe: Arc<ExternalWaitProbe>) -> Arc<dyn Registry> {
    let registry = BuiltinOperators::with_builtins().expect("built-in registry");
    let spec = NodeDefinition {
        id: "external".into(),
        operation: Operation::Custom(EXTERNAL_WAIT.into()),
        ..NodeDefinition::default()
    };
    let factory: NodeFactory = Arc::new(move || {
        Box::new(ExternalWaitOperator {
            spec: spec.clone(),
            probe: Arc::clone(&probe),
        })
    });
    let object_schema = serde_json::json!({"type": "object"})
        .as_object()
        .cloned()
        .unwrap_or_default();
    registry
        .register_task(OperatorRegistration {
            descriptor: OperatorDescriptor {
                kind: EXTERNAL_WAIT.into(),
                schema_version: 1,
                label: "External wait test operator".into(),
                description: "Test operator that releases its executor slot while it waits".into(),
                category: "test".into(),
                config_schema: object_schema.clone(),
                output_schema: object_schema,
                graph_rules: task_rules(false),
                effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                ..OperatorDescriptor::default()
            },
            factory,
        })
        .expect("register external wait operator");
    Arc::new(registry)
}

fn external_wait_document(node_timeout_ms: Option<u64>) -> WorkflowDocument {
    WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "external-wait".into(),
            entry: vec!["external".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "external".into(),
            operation: Operation::Custom(EXTERNAL_WAIT.into()),
            policies: NodePolicies {
                timeout: node_timeout_ms,
                ..NodePolicies::default()
            },
            ..NodeDefinition::default()
        }],
    )
}

#[tokio::test]
async fn suspended_activations_do_not_count_against_concurrency() {
    // Arrange
    let (mut harness, executions) = SlotHarness::start(SlotHarnessOptions::new(1, 4), 2).await;

    // Act
    harness.wait_for_calls(2).await;
    harness.probe.release();
    for execution in &executions {
        harness
            .wait_for_status(execution, WorkflowStatus::Succeeded)
            .await;
    }
    harness.wait_for_idle_worker().await;
    let outcome = harness.stop().await;

    // Assert
    assert_eq!(harness.probe.slots_attached(), 2);
    assert_eq!(harness.probe.completed(), 2);
    assert_eq!(harness.worker.admission_controller.permits_in_use(), 0);
    assert_eq!(outcome.aborted, 0);
}

#[tokio::test]
async fn max_in_flight_activations_is_never_exceeded() {
    // Arrange
    let (mut harness, executions) = SlotHarness::start(SlotHarnessOptions::new(1, 2), 5).await;

    // Act
    harness.wait_for_calls(2).await;
    Settle::turns(256).await;
    let calls_while_full = harness.probe.calls();
    harness.probe.release();
    for execution in &executions {
        harness
            .wait_for_status(execution, WorkflowStatus::Succeeded)
            .await;
    }
    harness.wait_for_idle_worker().await;
    harness.stop().await;

    // Assert
    assert_eq!(calls_while_full, 2);
    assert_eq!(harness.probe.completed(), 5);
    assert_eq!(harness.probe.peak(), 2);
    assert_eq!(harness.worker.effective_max_in_flight_activations(), 2);
}

#[tokio::test]
async fn timed_out_capability_call_reacquires_before_commit() {
    // Arrange
    let controller = Arc::new(OnceLock::<Arc<AdmissionController>>::new());
    let permits_at_terminal = Arc::new(AtomicUsize::new(usize::MAX));
    let on_terminal: TerminalCallback = {
        let controller = Arc::clone(&controller);
        let permits_at_terminal = Arc::clone(&permits_at_terminal);
        Arc::new(move |_context, _view| {
            let permits = controller
                .get()
                .map_or(usize::MAX, |controller| controller.permits_in_use());
            permits_at_terminal.store(permits, Ordering::SeqCst);
            Ok(())
        })
    };
    let options = SlotHarnessOptions {
        node_timeout_ms: Some(100),
        on_terminal: Some(on_terminal),
        ..SlotHarnessOptions::new(1, 1)
    };
    let (mut harness, executions) = SlotHarness::start(options, 1).await;
    controller
        .set(Arc::clone(&harness.worker.admission_controller))
        .unwrap_or_else(|_| panic!("controller is set once"));

    // Act
    harness.wait_for_calls(1).await;
    harness
        .wait_for_status(&executions[0], WorkflowStatus::Failed)
        .await;
    harness.wait_for_idle_worker().await;
    harness.stop().await;
    let view = harness
        .store
        .load(&NodeContext::new(), &executions[0])
        .await
        .expect("load execution")
        .expect("execution exists");

    // Assert
    assert_eq!(harness.probe.completed(), 0);
    assert_eq!(view.status, WorkflowStatus::Failed);
    assert_eq!(permits_at_terminal.load(Ordering::SeqCst), 1);
    assert_eq!(harness.worker.admission_controller.permits_in_use(), 0);
}

#[tokio::test]
async fn drain_completes_with_a_suspended_activation() {
    // Arrange
    let (mut harness, executions) = SlotHarness::start(SlotHarnessOptions::new(1, 4), 1).await;
    harness.wait_for_calls(1).await;

    // Act
    harness.worker.handle().quiesce();
    harness.probe.release();
    let outcome = harness.drain().await;
    let view = harness
        .store
        .load(&NodeContext::new(), &executions[0])
        .await
        .expect("load execution")
        .expect("execution exists");

    // Assert
    assert_eq!(outcome.drained, 1);
    assert_eq!(outcome.aborted, 0);
    assert_eq!(view.status, WorkflowStatus::Succeeded);
    assert_eq!(harness.worker.admission_controller.permits_in_use(), 0);
}

#[tokio::test]
async fn claim_lease_renews_while_suspended() {
    // Arrange
    let lease = Duration::from_millis(150);
    let options = SlotHarnessOptions {
        claim_lease: Some(lease),
        ..SlotHarnessOptions::new(1, 4)
    };
    let (mut harness, executions) = SlotHarness::start(options, 1).await;
    harness.wait_for_calls(1).await;
    let expiry_at_suspension = harness
        .store
        .claim_expiries_for_testing()
        .into_iter()
        .max()
        .expect("the suspended activation holds its claim");

    let lease_after_expiry = expiry_at_suspension
        + ChronoDuration::from_std(lease).expect("lease converts to a chrono duration");

    // Act
    let store = Arc::clone(&harness.store);
    let renewed = timeout(
        BOUNDED_WAIT,
        Settle::until(|| {
            let store = Arc::clone(&store);
            async move {
                store
                    .claim_expiries_for_testing()
                    .into_iter()
                    .max()
                    .filter(|expiry| *expiry > lease_after_expiry)
            }
        }),
    )
    .await;
    let calls_while_suspended = harness.probe.calls();
    harness.probe.release();
    harness
        .wait_for_status(&executions[0], WorkflowStatus::Succeeded)
        .await;
    harness.wait_for_idle_worker().await;
    harness.stop().await;

    // Assert
    assert!(
        renewed.is_ok(),
        "the claim is renewed past its original lease"
    );
    assert_eq!(calls_while_suspended, 1);
    assert_eq!(harness.store.active_claim_count(), 0);
}

#[tokio::test]
async fn finished_delivery_releases_its_permit_while_a_context_clone_is_alive() {
    // Arrange
    let options = SlotHarnessOptions {
        retain_contexts: true,
        ..SlotHarnessOptions::new(1, 4)
    };
    let (mut harness, executions) = SlotHarness::start(options, 1).await;
    harness.wait_for_calls(1).await;

    // Act
    harness.probe.release();
    harness
        .wait_for_status(&executions[0], WorkflowStatus::Succeeded)
        .await;
    harness.wait_for_idle_worker().await;
    harness.stop().await;
    let permits_after_delivery = harness.worker.admission_controller.permits_in_use();

    // Assert
    assert_eq!(
        harness
            .probe
            .retained
            .lock()
            .expect("retained contexts")
            .len(),
        1
    );
    assert_eq!(permits_after_delivery, 0);
}

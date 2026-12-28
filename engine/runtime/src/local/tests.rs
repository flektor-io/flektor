use crate::application::plan::SkippedNode;
use crate::contracts::ports::{BuiltinRegistry, OperatorRegistry, TimerPort};
use crate::domain::context::{
    ExecutionContext, ExecutionRef, ExecutionRef as DomainExecutionRef, RunId,
};
use crate::domain::error::CoreError;
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::node::{
    ControlRequest, LifecycleHooks, NodeExecutionState, Operation, Precondition, PromiseCombinator,
    PromiseRef,
};
use crate::domain::node::{SuspendRequest, WaitTimeout};
use crate::domain::state::{CombinatorOutcome, CombinatorValue};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::SkipReason;
use futures::future::join_all as FutureJoinAll;
use std::slice::from_ref as SliceFromRef;
use tokio::runtime::Builder as RuntimeBuilder;

use crate::application::operators::BuiltinOperators;
use crate::application::validate::WorkflowDocumentIntoValidatedExt;
use crate::contracts::ports::DurablePromisePort;
use crate::contracts::ports::{Error, NodeFactory, NodeOperator, Registry};
use crate::contracts::ports::{RuntimeEvent, RuntimeEventSink, RuntimePorts};
use crate::contracts::telemetry::{NodeMetricFacts, NodeMetricsObserver};
use crate::domain::node::{ContinueAsNew, Output};
use crate::domain::state::AttemptRecord;
use crate::domain::state::{
    PromiseComposition, StateKey, StateMutation, StateOperation, StateScope, WorkflowStateScope,
};
use crate::domain::utils::Version;
use crate::domain::workflow::Workflow;
use crate::domain::workflow::{Edge, Endpoint};
use crate::execution_platform::DEFAULT_PLATFORM;
use crate::local::volatile::{
    VolatileCache, VolatileClock, VolatileEventBus, VolatileJobQueue, VolatilePromiseStore,
    VolatileStateStore,
};
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use proptest::prelude::{any, prop_assert_eq, proptest};
use proptest::test_runner::Config as ProptestConfig;
use std::sync::Mutex;

use crate::local::runner::resolve_suspend_locally;
use crate::local::runner::{
    Arc, BTreeMap, BudgetScratch, Clock, CompletedNode, Duration, ErrorEvent, EventKind,
    EventScratch, HookMoment, IdGenerator, LocalHookExecutionContext, LocalHookOutcome,
    LocalReducerInput, NodeContext, NodeDefinition, NodeRuntime, NodeState, NodeStatus,
    OnBudgetExhausted, OutcomeState, OutputValidation, ResolvedInput, RunOutcome, RunScope, Runner,
    RuntimePortSet, SagaStack, ScheduledNode, SchemaMode, Semaphore, SuspensionCause, SystemClock,
    TimelineEntry, VecDeque, VolatileRegistry, WaveEnv, WorkflowCompiler, WorkflowDocument,
    WorkflowStatus, already_started_in_batch, append_unique_scheduled, apply_init_hook_status,
    apply_terminal_output, await_next_wake, budget_exhausted_node, execute_local_hook,
    execute_node, failed_result, finalize_local_status, initial_pending, local_execution_ref,
    local_hook_name, local_produces_output, local_reducer_state, local_runtime_event_id,
    node_event_attributes, node_exec, planner, redact_completed_item, schema_mode,
    terminal_event_kind,
};
use serde_json::{Value, json};

fn ir(value: Value) -> WorkflowDocument {
    if value.as_object().is_some_and(serde_json::Map::is_empty) {
        return WorkflowDocument::default();
    }
    serde_json::from_value(value).expect("typed document")
}

fn registry() -> Arc<dyn Registry> {
    Arc::new(BuiltinOperators::with_builtins().expect("registry"))
}

#[derive(Clone)]
struct OutcomeRegistry {
    base: Arc<dyn Registry>,
    outcome: RunOutcome,
}

impl Registry for OutcomeRegistry {
    fn register(&self, kind: &str, factory: NodeFactory) -> Result<(), CoreError> {
        self.base.register(kind, factory)
    }

    fn lookup(&self, _kind: &str) -> Option<NodeFactory> {
        let outcome = self.outcome.clone();
        Some(Arc::new(move || {
            Box::new(OutcomeNode {
                spec: NodeDefinition {
                    id: "outcome".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
                outcome: outcome.clone(),
            })
        }))
    }

    fn as_operator_registry(&self) -> &dyn OperatorRegistry {
        self.base.as_operator_registry()
    }
}

struct OutcomeNode {
    spec: NodeDefinition,
    outcome: RunOutcome,
}

#[async_trait]
impl NodeOperator for OutcomeNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        _input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        Ok(self.outcome.clone())
    }
}

async fn execute_test_outcome(outcome: RunOutcome, ports: RuntimePorts) -> CompletedNode {
    let spec = NodeDefinition {
        id: "outcome".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };
    let runtime = NodeRuntime::with_ports(ports);
    let registry = OutcomeRegistry {
        base: registry(),
        outcome,
    };
    let scheduled = ScheduledNode {
        spec: Arc::new(spec.clone()),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let input = ResolvedInput {
        node: Arc::new(spec),
        ..ResolvedInput::default()
    };
    execute_node(
        &NodeContext::new(),
        &registry,
        scheduled,
        2,
        input,
        &runtime,
        OutputValidation {
            output_validator: None,
            schema_mode: SchemaMode::Observe,
        },
    )
    .await
}

fn runner() -> Runner {
    Runner::new().with_registry(registry())
}

struct FixedIdGen;

impl IdGenerator for FixedIdGen {
    fn new_id(&self) -> String {
        "exec-fijo".into()
    }
}

struct CollectSink(Arc<Mutex<Vec<RuntimeEvent>>>);

#[async_trait]
impl RuntimeEventSink for CollectSink {
    async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        self.0.lock().expect("event sink lock").push(event);
        Ok(())
    }
}

fn linear() -> WorkflowDocument {
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "local".into(),
            entry: vec!["start".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Default::default()
        },
        vec![
            NodeDefinition {
                id: "start".into(),
                operation: Operation::Mapping,
                input: json!({"values": {"ok": true}})
                    .as_object()
                    .cloned()
                    .unwrap(),
                ..Default::default()
            },
            NodeDefinition {
                id: "End".into(),
                operation: Operation::End,
                ..Default::default()
            },
        ],
    );
    document.edges.push(Edge {
        from: Endpoint::node("start"),
        to: Endpoint::node("End"),
        on: None,
        when: None,
        error: None,
    });
    document
}

fn budget_document(policy: Option<OnBudgetExhausted>) -> WorkflowDocument {
    let degrades = matches!(policy, Some(OnBudgetExhausted::Degrade { .. }));
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            entry: vec!["decide".into()],
            id: "presupuesto".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            on_budget_exhausted: policy,
            ..Default::default()
        },
        vec![
            NodeDefinition {
                id: "decide".into(),
                operation: Operation::Mapping,
                input: json!({"riesgo": "calculado"}).as_object().cloned().unwrap(),
                ..Default::default()
            },
            NodeDefinition {
                id: "conservadora".into(),
                operation: Operation::Mapping,
                input: json!({"riesgo": "derivado_a_revision"})
                    .as_object()
                    .cloned()
                    .unwrap(),
                ..Default::default()
            },
        ],
    );
    if !degrades {
        document.nodes.pop();
    }
    document
}

fn generated_replay_document(node_count: usize) -> WorkflowDocument {
    let mut nodes = (0..node_count)
        .map(|index| NodeDefinition {
            id: format!("step-{index}"),
            operation: Operation::Mapping,
            input: json!({"value": "@event.value", "step": index})
                .as_object()
                .cloned()
                .unwrap_or_default(),
            ..NodeDefinition::default()
        })
        .collect::<Vec<_>>();
    nodes.push(NodeDefinition {
        id: "End".into(),
        operation: Operation::End,
        ..NodeDefinition::default()
    });
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "generated-replay".into(),
            entry: vec!["step-0".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Default::default()
        },
        nodes,
    );
    for index in 0..node_count {
        let target = if index + 1 == node_count {
            "End".to_owned()
        } else {
            format!("step-{}", index + 1)
        };
        document.edges.push(Edge {
            from: Endpoint::node(format!("step-{index}")),
            to: Endpoint::node(target),
            on: None,
            when: None,
            error: None,
        });
    }
    document
}

fn exhausted_context() -> NodeContext {
    let clock: Arc<dyn Clock> = Arc::new(VolatileClock::default());
    let now = clock.now();
    NodeContext {
        clock,
        execution: ExecutionContext {
            deadline_at: Some(now - chrono::Duration::milliseconds(1)),
            budget_reserve_ms: Some(10),
            ..ExecutionContext::default()
        },
        ..NodeContext::new()
    }
}

#[tokio::test]
async fn an_exhausted_budget_without_policy_still_fails() {
    let result = runner()
        .with_clock(Arc::new(VolatileClock::default()))
        .run(
            &exhausted_context(),
            budget_document(None),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run");
    assert_eq!(result.status, WorkflowStatus::Failed);
}

#[tokio::test]
async fn degrading_on_an_exhausted_budget_completes_successfully() {
    let result = runner()
        .with_clock(Arc::new(VolatileClock::default()))
        .run(
            &exhausted_context(),
            budget_document(Some(OnBudgetExhausted::Degrade {
                node: "conservadora".into(),
            })),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run");

    assert_eq!(result.status, WorkflowStatus::Succeeded);
    let degraded = result.nodes.get("conservadora").expect("conservadora");
    assert_eq!(degraded.status, NodeStatus::Succeeded);
    assert_eq!(
        degraded.output.get("riesgo").and_then(Value::as_str),
        Some("derivado_a_revision")
    );
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| matches!(entry.cause, Some(SuspensionCause::BudgetExhausted { .. }))),
        "el vencimiento debe quedar registrado con causa propia"
    );
}

#[tokio::test]
async fn terminating_on_an_exhausted_budget_completes_with_the_declared_output() {
    let output = json!({"riesgo": "rechazado_por_tiempo"})
        .as_object()
        .cloned()
        .unwrap();
    let result = runner()
        .with_clock(Arc::new(VolatileClock::default()))
        .run(
            &exhausted_context(),
            budget_document(Some(OnBudgetExhausted::Terminate {
                output: output.clone(),
            })),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run");

    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.output, output);
}

#[tokio::test]
async fn without_a_budget_the_run_is_untouched() {
    let result = runner()
        .with_clock(Arc::new(VolatileClock::default()))
        .run(
            &NodeContext::new(),
            budget_document(Some(OnBudgetExhausted::Degrade {
                node: "conservadora".into(),
            })),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run");

    assert_eq!(result.status, WorkflowStatus::Succeeded);
    let decided = result.nodes.get("decide").expect("decide");
    assert_eq!(decided.status, NodeStatus::Succeeded);
    assert!(
        !result
            .timeline
            .iter()
            .any(|entry| matches!(entry.cause, Some(SuspensionCause::BudgetExhausted { .. }))),
        "sin presupuesto no hay registro de vencimiento"
    );
}

#[tokio::test]
async fn a_budgeted_run_replays_to_the_same_result() {
    let document = budget_document(Some(OnBudgetExhausted::Degrade {
        node: "conservadora".into(),
    }));
    let context = exhausted_context();

    let first = runner()
        .with_clock(Arc::new(VolatileClock::default()))
        .with_id_gen(Arc::new(FixedIdGen))
        .run(&context, document.clone(), JsonMap::new(), JsonMap::new())
        .await
        .expect("primera corrida");
    let second = runner()
        .with_clock(Arc::new(VolatileClock::default()))
        .with_id_gen(Arc::new(FixedIdGen))
        .run(&context, document, JsonMap::new(), JsonMap::new())
        .await
        .expect("segunda corrida");

    assert_eq!(first.status, second.status);
    assert_eq!(first.output, second.output);
    let mut first_nodes = first.nodes.clone();
    let mut second_nodes = second.nodes.clone();
    for attempt in first_nodes
        .values_mut()
        .chain(second_nodes.values_mut())
        .flat_map(|node| &mut node.attempt_history)
    {
        // This field is measured from wall time; replay stability covers workflow semantics.
        attempt.execution_duration_ms = None;
    }
    assert_eq!(
        serde_json::to_value(&first_nodes).expect("primera"),
        serde_json::to_value(&second_nodes).expect("segunda"),
        "el vencimiento se deriva del instante de admision registrado, no de una lectura nueva"
    );
    assert_eq!(
        serde_json::to_value(&first.timeline).expect("primera"),
        serde_json::to_value(&second.timeline).expect("segunda"),
        "con el reloj inyectado el timeline completo es reproducible"
    );
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 16, ..ProptestConfig::default() })]

    #[test]
    fn generated_workflow_reexecution_matches_its_original_result(
        node_count in 1usize..=6,
        event_value in any::<i64>(),
    ) {
        let document = generated_replay_document(node_count);
        let event = json!({"value": event_value}).as_object().cloned().unwrap_or_default();
        let runtime = RuntimeBuilder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread test runtime");
        let (first, replayed) = runtime.block_on(async {
            let first = runner()
                .with_clock(Arc::new(VolatileClock::default()))
                .with_id_gen(Arc::new(FixedIdGen))
                .run(&NodeContext::new(), document.clone(), event.clone(), JsonMap::new())
                .await
                .expect("original generated workflow run");
            let replayed = runner()
                .with_clock(Arc::new(VolatileClock::default()))
                .with_id_gen(Arc::new(FixedIdGen))
                .run(&NodeContext::new(), document, event, JsonMap::new())
                .await
                .expect("replayed generated workflow run");
            (first, replayed)
        });

        let mut first_nodes = first.nodes.clone();
        let mut replayed_nodes = replayed.nodes.clone();
        for attempt in first_nodes
            .values_mut()
            .chain(replayed_nodes.values_mut())
            .flat_map(|node| &mut node.attempt_history)
        {
            attempt.execution_duration_ms = None;
        }

        prop_assert_eq!(first.status, replayed.status);
        prop_assert_eq!(first.output, replayed.output);
        prop_assert_eq!(first_nodes, replayed_nodes);
        prop_assert_eq!(first.timeline, replayed.timeline);
    }
}

#[test]
fn the_builder_defaults_are_the_conservative_ones() {
    let runner = Runner::new();
    assert_eq!(runner.concurrency, 1);
    assert!(runner.registry.is_none());
    assert!(runner.cache.is_none());

    let runner = Runner::new().with_concurrency(0);
    assert_eq!(runner.concurrency.max(1), 1);
}

#[test]
fn the_node_runtime_carries_the_runner_ports() {
    let runner = Runner::new();
    let runtime = runner.node_runtime_for("");
    assert!(runtime.cache.is_none());
    assert!(!runtime.ports.has("http"));
    assert!(runtime.ports.circuit_breaker.is_some());

    let with_cache = Runner::new().with_cache(VolatileCache::new(None));
    assert!(with_cache.node_runtime_for("").cache.is_some());
}

#[tokio::test]
async fn local_node_execution_resolves_suspend_variants_and_terminal_outcomes() {
    let complete = execute_test_outcome(
        RunOutcome::Complete(Output {
            values: JsonMap::from_iter([(String::from("value"), json!(1))]),
            ..Default::default()
        }),
        RuntimePorts::default(),
    )
    .await;
    assert_eq!(complete.result.status, NodeStatus::Succeeded);
    assert_eq!(complete.result.output["value"], 1);
    assert_eq!(complete.wave, 2);

    let state = VolatileStateStore::new();
    let state_mutation = StateMutation {
        scope: StateScope::Workflow(WorkflowStateScope {
            namespace: "tests".into(),
            environment: "local".into(),
            workflow_id: "local".into(),
        }),
        operations: vec![StateOperation::Set {
            key: StateKey::user("state-value").unwrap(),
            value: json!(true),
            expected_revision: Some(0),
        }],
        fencing_token: None,
    };
    let complete_with_state = execute_test_outcome(
        RunOutcome::CompleteWithState {
            output: Default::default(),
            state_mutation,
        },
        RuntimePorts {
            state: Some(state.clone()),
            ..RuntimePorts::default()
        },
    )
    .await;
    assert_eq!(complete_with_state.result.status, NodeStatus::Succeeded);

    let suspended = execute_test_outcome(
        RunOutcome::Suspend(SuspendRequest::Timer {
            duration: Duration::ZERO,
        }),
        RuntimePorts::default(),
    )
    .await;
    assert_eq!(suspended.result.status, NodeStatus::Succeeded);
    assert!(suspended.suspension.is_some());
    assert_eq!(suspended.result.output["waitedMs"], 0);

    let patched = execute_test_outcome(
        RunOutcome::SuspendWithExtensionState {
            request: SuspendRequest::Repeat {
                duration: Duration::ZERO,
                iteration: 1,
                next_at: chrono::Utc::now(),
            },
            state_patch: Default::default(),
        },
        RuntimePorts::default(),
    )
    .await;
    assert_eq!(patched.result.status, NodeStatus::Succeeded);
    assert!(patched.suspension.is_some());
    assert!(patched.extension_state.is_empty());

    for outcome in [
        RunOutcome::ContinueAsNew(ContinueAsNew {
            next_run_id: "next".into(),
            event: Value::Null,
            context: Value::Null,
            variables: Value::Null,
            metadata: Value::Null,
        }),
        RunOutcome::Control(ControlRequest::StartTry {
            control_id: "try".into(),
            parent_node: "parent".into(),
            body: Vec::new(),
            compensate: Vec::new(),
            finally: Vec::new(),
        }),
    ] {
        let result = execute_test_outcome(outcome, RuntimePorts::default()).await;
        assert_eq!(result.result.status, NodeStatus::Failed);
        assert!(result.err.is_some());
    }

    let cancelled = NodeContext::new();
    cancelled.cancellation.cancel();
    let spec = NodeDefinition {
        id: "outcome".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };
    let registry = OutcomeRegistry {
        base: registry(),
        outcome: RunOutcome::Suspend(SuspendRequest::Timer {
            duration: Duration::from_secs(1),
        }),
    };
    let completed = execute_node(
        &cancelled,
        &registry,
        ScheduledNode {
            spec: Arc::new(spec.clone()),
            matched_trigger_rule_index: 0,
            matched_trigger: JsonMap::new(),
        },
        0,
        ResolvedInput {
            node: Arc::new(spec),
            ..ResolvedInput::default()
        },
        &NodeRuntime::default(),
        OutputValidation {
            output_validator: None,
            schema_mode: SchemaMode::Observe,
        },
    )
    .await;
    assert_eq!(completed.result.status, NodeStatus::Failed);
    assert!(completed.err.unwrap().contains("context canceled"));
}

#[tokio::test]
async fn local_suspend_helpers_use_event_and_promise_ports_for_resolved_values() {
    let mut context = NodeContext::new();
    context.execution.execution = ExecutionRef::new("local", "run-0").unwrap();
    let input = ResolvedInput::default();
    let event_bus = VolatileEventBus::new(VolatileJobQueue::new(8));
    let event_runtime = NodeRuntime::with_ports(RuntimePorts {
        events: Some(event_bus),
        ..RuntimePorts::default()
    });
    let event = resolve_suspend_locally(
        &context,
        &input,
        &event_runtime,
        SuspendRequest::ExternalSignal {
            topic: "billing.updated".into(),
            correlation_key: "invoice-7".into(),
            timeout: Duration::ZERO,
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        },
    )
    .await
    .expect("event port response");
    assert_eq!(event["eventName"], "billing.updated");
    assert_eq!(event["correlationKey"], "invoice-7");
    assert_eq!(event["matched"], true);

    let promises = VolatilePromiseStore::new();
    let promise = PromiseRef::new(context.execution.execution.clone(), "approval").unwrap();
    let (record, token) = promises
        .create(&context, promise.clone(), None)
        .await
        .unwrap();
    let pending = resolve_suspend_locally(
        &context,
        &input,
        &NodeRuntime::with_ports(RuntimePorts {
            promises: Some(promises.clone()),
            ..RuntimePorts::default()
        }),
        SuspendRequest::Promise {
            promise: promise.clone(),
            timeout: None,
        },
    )
    .await;
    assert!(pending.unwrap_err().contains("remains pending"));
    promises
        .resolve(&context, &token.unwrap(), json!({"approved": true}))
        .await
        .unwrap();
    let resolved = resolve_suspend_locally(
        &context,
        &input,
        &NodeRuntime::with_ports(RuntimePorts {
            promises: Some(promises),
            ..RuntimePorts::default()
        }),
        SuspendRequest::Promise {
            promise,
            timeout: None,
        },
    )
    .await
    .expect("resolved promise");
    assert_eq!(resolved["value"], json!({"approved": true}));
    assert_eq!(record.promise.name, "approval");
}

struct TimerPortProbe;

#[async_trait]
impl TimerPort for TimerPortProbe {
    async fn wait(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _duration: Duration,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

#[tokio::test]
async fn local_suspend_helpers_cover_missing_ports_rejections_and_cancellation() {
    let execution = ExecutionRef::new("local-suspend", "run-0").unwrap();
    let promise = PromiseRef::new(execution.clone(), "approval").unwrap();
    let input = ResolvedInput::default();
    let cancelled = NodeContext::new();
    cancelled.cancellation.cancel();

    // Arrange
    let timer = resolve_suspend_locally(
        &NodeContext::new(),
        &input,
        &NodeRuntime::with_ports(RuntimePorts {
            timer: Some(Arc::new(TimerPortProbe)),
            ..RuntimePorts::default()
        }),
        SuspendRequest::Timer {
            duration: Duration::ZERO,
        },
    )
    .await
    .expect("timer port");
    let missing_promise = resolve_suspend_locally(
        &NodeContext::new(),
        &input,
        &NodeRuntime::default(),
        SuspendRequest::Promise {
            promise: promise.clone(),
            timeout: None,
        },
    )
    .await;
    let missing_composition = resolve_suspend_locally(
        &NodeContext::new(),
        &input,
        &NodeRuntime::with_ports(RuntimePorts {
            promises: Some(VolatilePromiseStore::new()),
            ..RuntimePorts::default()
        }),
        SuspendRequest::PromiseComposition {
            composition: PromiseCombinator::Promise(promise.clone()),
            timeout: None,
        },
    )
    .await;

    // Act
    let timer_cancelled = resolve_suspend_locally(
        &cancelled,
        &input,
        &NodeRuntime::default(),
        SuspendRequest::Timer {
            duration: Duration::from_secs(1),
        },
    )
    .await;
    let event_cancelled = resolve_suspend_locally(
        &cancelled,
        &input,
        &NodeRuntime::default(),
        SuspendRequest::Event {
            event_name: "event".into(),
            correlation_key: "key".into(),
            timeout: Duration::from_secs(1),
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        },
    )
    .await;
    let unsupported = [
        SuspendRequest::Lock {
            lock_key: "lock".into(),
            wait_id: "wait".into(),
            timeout: Duration::ZERO,
        },
        SuspendRequest::Control {
            control_id: "control".into(),
            parent_node: "parent".into(),
        },
        SuspendRequest::HumanTask {
            task_id: "task".into(),
            form_fingerprint: "form".into(),
            deadline: None,
        },
    ];
    let unsupported_context = NodeContext::new();
    let unsupported_runtime = NodeRuntime::default();
    let mut unsupported_errors = Vec::new();
    for request in unsupported {
        unsupported_errors.push(
            resolve_suspend_locally(&unsupported_context, &input, &unsupported_runtime, request)
                .await,
        );
    }

    // Assert
    assert_eq!(timer["waitedMs"], 0);
    assert!(missing_promise.unwrap_err().contains("DurablePromisePort"));
    assert!(
        missing_composition
            .unwrap_err()
            .contains("not found after registration")
    );
    assert_eq!(timer_cancelled.unwrap_err(), "context canceled");
    assert_eq!(event_cancelled.unwrap_err(), "context canceled");
    assert!(unsupported_errors.iter().all(Result::is_err));
}

#[tokio::test]
async fn local_node_execution_fails_closed_for_unsupported_and_state_without_ports() {
    let spec = NodeDefinition {
        id: "custom".into(),
        operation: Operation::Custom("missing".into()),
        ..NodeDefinition::default()
    };

    // Arrange
    let registry = BuiltinRegistry::new();
    let unsupported = execute_node(
        &NodeContext::new(),
        &registry,
        ScheduledNode {
            spec: Arc::new(spec.clone()),
            matched_trigger_rule_index: 0,
            matched_trigger: JsonMap::new(),
        },
        1,
        ResolvedInput {
            node: Arc::new(spec),
            ..ResolvedInput::default()
        },
        &NodeRuntime::default(),
        OutputValidation {
            output_validator: None,
            schema_mode: SchemaMode::Observe,
        },
    )
    .await;
    let state = execute_test_outcome(
        RunOutcome::CompleteWithState {
            output: Default::default(),
            state_mutation: StateMutation {
                scope: StateScope::Workflow(WorkflowStateScope {
                    namespace: "tests".into(),
                    environment: "local".into(),
                    workflow_id: "local".into(),
                }),
                operations: Vec::new(),
                fencing_token: None,
            },
        },
        RuntimePorts::default(),
    )
    .await;

    // Act
    let unsupported_error = unsupported.err.clone().unwrap_or_default();
    let state_error = state.err.clone().unwrap_or_default();

    // Assert
    assert_eq!(unsupported.result.status, NodeStatus::Failed);
    assert!(unsupported_error.contains("unavailable"));
    assert_eq!(state.result.status, NodeStatus::Failed);
    assert!(state_error.contains("StateStorePort"));
}

#[tokio::test]
async fn local_node_execution_reports_suspend_and_state_application_errors() {
    let spec = NodeDefinition {
        id: "outcome-errors".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };
    let scheduled = ScheduledNode {
        spec: Arc::new(spec.clone()),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let input = ResolvedInput {
        node: Arc::new(spec.clone()),
        ..ResolvedInput::default()
    };
    let registry = OutcomeRegistry {
        base: registry(),
        outcome: RunOutcome::Suspend(SuspendRequest::Event {
            event_name: "missing".into(),
            correlation_key: "key".into(),
            timeout: Duration::ZERO,
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        }),
    };
    let suspended = execute_node(
        &NodeContext::new(),
        &registry,
        scheduled,
        0,
        input,
        &NodeRuntime::default(),
        OutputValidation {
            output_validator: None,
            schema_mode: SchemaMode::Observe,
        },
    )
    .await;
    assert_eq!(suspended.result.status, NodeStatus::Failed);
    assert!(suspended.err.unwrap().contains("WAIT_EVENT timeout"));

    let state = VolatileStateStore::new();
    let state_error = execute_test_outcome(
        RunOutcome::CompleteWithState {
            output: Default::default(),
            state_mutation: StateMutation {
                scope: StateScope::Workflow(WorkflowStateScope {
                    namespace: "tests".into(),
                    environment: "local".into(),
                    workflow_id: "local".into(),
                }),
                operations: vec![StateOperation::Set {
                    key: StateKey::user("state-error").unwrap(),
                    value: json!(true),
                    expected_revision: Some(9),
                }],
                fencing_token: None,
            },
        },
        RuntimePorts {
            state: Some(state),
            ..RuntimePorts::default()
        },
    )
    .await;
    assert_eq!(state_error.result.status, NodeStatus::Failed);
    assert!(state_error.err.unwrap().contains("conflict"));

    let composition = execute_test_outcome(
        RunOutcome::SuspendWithExtensionState {
            request: SuspendRequest::PromiseComposition {
                composition: PromiseCombinator::All(Vec::new()),
                timeout: None,
            },
            state_patch: Default::default(),
        },
        RuntimePorts {
            promises: Some(VolatilePromiseStore::new()),
            ..RuntimePorts::default()
        },
    )
    .await;
    assert_eq!(composition.result.status, NodeStatus::Failed);
    assert!(composition.err.is_some());
}

#[tokio::test]
async fn local_promise_compositions_resolve_reject_and_remain_pending_explicitly() {
    let execution = ExecutionRef::new("local-composition", "run-0").unwrap();
    let promise = PromiseRef::new(execution.clone(), "approval").unwrap();
    let composition = PromiseCombinator::All(vec![PromiseCombinator::Promise(promise.clone())]);
    let promises = VolatilePromiseStore::new();
    let mut resolved = PromiseComposition::new(composition.clone(), Utc::now());
    resolved.outcome = CombinatorOutcome::Resolved {
        values: vec![CombinatorValue {
            promise: promise.clone(),
            value: json!(true),
        }],
        decided_by: vec![promise.clone()],
    };
    promises.set_composition_outcome(resolved);
    let runtime = NodeRuntime::with_ports(RuntimePorts {
        promises: Some(promises.clone()),
        ..RuntimePorts::default()
    });
    let resolved_output = resolve_suspend_locally(
        &NodeContext::new(),
        &ResolvedInput::default(),
        &runtime,
        SuspendRequest::PromiseComposition {
            composition: composition.clone(),
            timeout: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(resolved_output["values"][0]["value"], true);

    let failure = NodeFailure::new(
        ErrorCode::InvalidInput,
        "composition rejected",
        FailureBehavior::Fail,
    );
    let mut rejected = PromiseComposition::new(composition.clone(), Utc::now());
    rejected.outcome = CombinatorOutcome::Rejected {
        error: ErrorEvent::from_failure(&failure, 1),
    };
    promises.set_composition_outcome(rejected);
    let rejected_output = resolve_suspend_locally(
        &NodeContext::new(),
        &ResolvedInput::default(),
        &runtime,
        SuspendRequest::PromiseComposition {
            composition: composition.clone(),
            timeout: None,
        },
    )
    .await;
    assert_eq!(rejected_output.unwrap_err(), "composition rejected");

    let pending = VolatilePromiseStore::new();
    pending.set_composition_outcome(PromiseComposition::new(composition.clone(), Utc::now()));
    let pending_output = resolve_suspend_locally(
        &NodeContext::new(),
        &ResolvedInput::default(),
        &NodeRuntime::with_ports(RuntimePorts {
            promises: Some(pending),
            ..RuntimePorts::default()
        }),
        SuspendRequest::PromiseComposition {
            composition,
            timeout: None,
        },
    )
    .await;
    assert!(pending_output.unwrap_err().contains("remains pending"));
}

#[test]
fn local_runner_derives_decision_budget_and_rejects_missing_planner_configuration() {
    let local_runner = Runner::new();
    let mut definition = budget_document(None);
    definition.workflow.decision_budget_ms = Some(10);
    let derived = local_runner.budget_context(&NodeContext::new(), &definition);
    assert!(derived.execution.deadline_at.is_some());
    assert_eq!(derived.execution.budget_reserve_ms, Some(10));

    let mut context = NodeContext::new();
    context.execution.deadline_at = Some(context.now());
    let derived = local_runner.budget_context(&context, &definition);
    assert_eq!(derived.execution.deadline_at, context.execution.deadline_at);
    assert_eq!(derived.execution.budget_reserve_ms, Some(10));

    let missing_registry = Runner::new().new_planner(&linear(), JsonMap::new(), JsonMap::new());
    assert!(
        matches!(missing_registry, Err(CoreError::Message { message }) if message.contains("registry"))
    );
    let invalid = runner().new_planner(&ir(json!({})), JsonMap::new(), JsonMap::new());
    assert!(invalid.is_err());
}

#[tokio::test]
async fn local_budget_policy_covers_failures_without_a_valid_degrade_target() {
    let failed = runner()
        .with_clock(Arc::new(VolatileClock::default()))
        .run(
            &exhausted_context(),
            budget_document(Some(OnBudgetExhausted::Fail)),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .unwrap();
    assert_eq!(failed.status, WorkflowStatus::Failed);

    let invalid_degrade = runner()
        .with_clock(Arc::new(VolatileClock::default()))
        .run(
            &exhausted_context(),
            budget_document(Some(OnBudgetExhausted::Degrade {
                node: "not-defined".into(),
            })),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await;
    assert!(invalid_degrade.is_err());
}

#[tokio::test]
async fn local_runner_helper_branches_preserve_identity_status_and_scheduling() {
    let mapping = NodeDefinition {
        id: "mapping".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };
    let end = NodeDefinition {
        id: "end".into(),
        operation: Operation::End,
        ..NodeDefinition::default()
    };
    let scheduled = |spec: NodeDefinition| ScheduledNode {
        spec: Arc::new(spec),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let now = Utc::now();
    let failed = failed_result(
        scheduled(mapping.clone()),
        mapping.clone(),
        now,
        now,
        2,
        "failure".into(),
        1,
    );
    let mut timeline = vec![TimelineEntry {
        kind: EventKind::NodeStarted,
        node_id: "mapping".into(),
        scheduling_batch_index: 1,
        ..TimelineEntry::default()
    }];
    let duplicate = append_unique_scheduled(
        vec![scheduled(mapping.clone())],
        vec![scheduled(mapping.clone()), scheduled(end.clone())],
    );
    let mut results = BTreeMap::new();
    results.insert(
        "mapping".into(),
        NodeState {
            status: NodeStatus::Failed,
            error: node_exec::retry::DEADLINE_EXPIRED.into(),
            ..NodeState::default()
        },
    );
    let mut context = NodeContext::new();
    context.execution.execution = ExecutionRef::new("runner", "run-2").unwrap();
    let mut planner = runner()
        .new_planner(&linear(), JsonMap::new(), JsonMap::new())
        .unwrap();
    let initial = vec![scheduled(mapping.clone())];
    let initial_after = vec![scheduled(end.clone())];
    apply_init_hook_status(&mut planner, &initial, true);
    let with_hook = initial_pending(initial.clone(), initial_after.clone(), true);
    let without_hook = initial_pending(initial, initial_after, false);
    let (status, error) = finalize_local_status(
        &planner,
        &SagaStack::default(),
        &mut results,
        true,
        &Some("hook failed".into()),
        &linear(),
    )
    .unwrap();

    let mut future_pending = VecDeque::from([(
        scheduled(end.clone()),
        0,
        Some(Utc::now() + chrono::Duration::milliseconds(100)),
    )]);
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let waited = await_next_wake(&DEFAULT_PLATFORM, &clock, &future_pending).await;
    future_pending.clear();
    let no_wait = await_next_wake(&DEFAULT_PLATFORM, &clock, &future_pending).await;

    let explicit_ref = local_execution_ref("runner", &context);
    let default_ref = local_execution_ref("runner", &NodeContext::new());
    let attributes = node_event_attributes(&failed.result);
    let budget_node = budget_exhausted_node(&results);
    let hook_name = local_hook_name("mapping", HookMoment::Success);
    let terminal_failed = terminal_event_kind(WorkflowStatus::Failed);
    let terminal_success = terminal_event_kind(WorkflowStatus::Succeeded);
    let started = already_started_in_batch(&timeline, "mapping", 1);
    timeline.clear();
    let not_started = already_started_in_batch(&timeline, "mapping", 1);
    let output_for_response = local_produces_output(Some("mapping"), &failed);
    let output_for_end = local_produces_output(
        None,
        &failed_result(
            scheduled(end.clone()),
            end,
            now,
            now,
            1,
            "failure".into(),
            0,
        ),
    );
    let output_for_non_terminal = local_produces_output(None, &failed);

    assert_eq!(duplicate.len(), 2);
    assert_eq!(with_hook.front().unwrap().0.spec.id, "end");
    assert_eq!(without_hook.front().unwrap().0.spec.id, "mapping");
    assert_eq!(status, WorkflowStatus::Failed);
    assert_eq!(error.as_deref(), Some("hook failed"));
    assert!(waited);
    assert!(!no_wait);
    assert_eq!(explicit_ref.run_id.as_ref(), "run-2");
    assert_eq!(default_ref.run_id.as_ref(), "run-0");
    assert_eq!(attributes["status"], "failed");
    assert!(budget_node.is_some());
    assert!(hook_name.contains("success"));
    assert_eq!(terminal_failed, EventKind::ExecutionTerminated);
    assert_eq!(terminal_success, EventKind::WorkflowFinished);
    assert!(started);
    assert!(!not_started);
    assert!(output_for_response);
    assert!(output_for_end);
    assert!(!output_for_non_terminal);
}

#[tokio::test]
async fn a_runner_without_registry_refuses_to_run() {
    let err = Runner::new()
        .run(
            &NodeContext::new(),
            linear(),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect_err("registry is required");
    assert!(err.to_string().contains("<redacted>"), "{err}");
}

#[tokio::test]
async fn a_linear_workflow_completes_and_records_both_nodes() {
    let result = runner()
        .run(
            &NodeContext::new(),
            linear(),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run");

    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.nodes.len(), 2);
    assert_eq!(result.nodes["start"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["End"].status, NodeStatus::Succeeded);

    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::NodeFinished)
    );
}

#[tokio::test]
async fn event_sink_receives_node_results_before_run_returns() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let runner = runner().with_ports(RuntimePorts {
        event_sink: Some(Arc::new(CollectSink(events.clone()))),
        ..RuntimePorts::default()
    });
    let result = runner
        .run(
            &NodeContext::new(),
            linear(),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run");
    let events = events.lock().expect("event sink lock");
    assert!(events.iter().any(|event| {
        event.event_type == EventKind::NodeFinished
            && event.node_id.as_deref() == Some("start")
            && event.attributes.get("output").is_some()
    }));
    assert_eq!(
        events.last().map(|event| event.event_type),
        Some(EventKind::WorkflowFinished)
    );
    assert_eq!(result.status, WorkflowStatus::Succeeded);
}

#[tokio::test]
async fn an_invalid_definition_is_rejected_before_running_anything() {
    let err = runner()
        .run(
            &NodeContext::new(),
            ir(json!({})),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect_err("empty IR is invalid");
    assert!(!err.to_string().is_empty());
}

#[tokio::test]
async fn local_admission_applies_input_defaults_and_can_enforce_schema() {
    let workflow = Workflow {
        id: "schema-local".into(),
        entry: vec!["start".into()],
        input_schema: Some(
            json!({
                "type": "object",
                "properties": {"channel": {"type": "string", "default": "web"}},
                "required": ["channel"]
            })
            .as_object()
            .cloned()
            .unwrap(),
        ),

        event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
        ..Default::default()
    };
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        workflow,
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            input: json!({"channel": "@event.channel"})
                .as_object()
                .cloned()
                .unwrap(),
            ..Default::default()
        }],
    );
    let result = runner()
        .run(
            &NodeContext::new(),
            document.clone(),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("observe mode accepts and canonicalizes");
    assert_eq!(result.nodes["start"].output["channel"], "web");

    let mut context = NodeContext::new();
    context
        .execution
        .metadata
        .insert("schemaMode".into(), json!("enforce"));
    let mut strict_document = document.clone();
    strict_document
        .workflow
        .input_schema
        .as_mut()
        .and_then(|schema| schema.get_mut("properties"))
        .and_then(|properties| properties.get_mut("channel"))
        .and_then(|channel| channel.as_object_mut())
        .map(|channel| channel.remove("default"));
    let error = runner()
        .run(&context, strict_document, JsonMap::new(), JsonMap::new())
        .await
        .expect_err("missing required input");
    assert!(
        matches!(error, CoreError::Structured(ref structured) if structured.code == "INVALID_INPUT")
    );
}

#[tokio::test]
async fn mocked_nodes_short_circuit_the_real_operator() {
    let mocks = [(
        "start".to_string(),
        json!({"mocked": true}).as_object().cloned().unwrap(),
    )]
    .into_iter()
    .collect();
    let result = Runner::new()
        .with_registry(VolatileRegistry::new(Some(registry()), mocks))
        .run(
            &NodeContext::new(),
            linear(),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run");

    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(
        result.nodes["start"].output.get("mocked"),
        Some(&json!(true))
    );
}

#[tokio::test]
async fn lifecycle_hooks_run_in_order_and_publish_observable_results() {
    // Arrange
    let mut document = linear();
    document.hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        success: Some(Box::new(NodeDefinition {
            id: "success-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        exit: Some(Box::new(NodeDefinition {
            id: "exit-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };

    // Act
    let result = runner()
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run with lifecycle hooks");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.hook_results.len(), 3);
    assert_eq!(result.hook_results[0].moment, HookMoment::Init);
    assert_eq!(result.hook_results[1].moment, HookMoment::Success);
    assert_eq!(result.hook_results[2].moment, HookMoment::Exit);
    assert!(result.timeline.iter().any(|entry| {
        entry.node_id == "__flektor_hook:init:init-hook" && entry.kind == EventKind::NodeFinished
    }));
}

#[tokio::test]
async fn local_delay_completes_with_a_waited_duration() {
    // Arrange
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "local-delay".into(),
            entry: vec!["delay".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Default::default()
        },
        vec![NodeDefinition {
            id: "delay".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1}).as_object().cloned().unwrap(),
            ..Default::default()
        }],
    );

    // Act
    let result = runner()
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("local delay");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.nodes["delay"].output["waitedMs"], 1);
}

#[tokio::test]
async fn local_transition_time_is_available_to_mapping_and_trigger_conditions() {
    // Arrange
    let now = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
    let clock = Arc::new(VolatileClock::at(now));
    let first = NodeDefinition {
        id: "first".into(),
        operation: Operation::Mapping,
        input: json!({
            "reference": "@execution.now",
            "operator": {"$now": []}
        })
        .as_object()
        .cloned()
        .unwrap(),
        ..NodeDefinition::default()
    };
    let second = NodeDefinition {
        id: "second".into(),
        operation: Operation::Mapping,
        input: json!({"observed": "@execution.now"})
            .as_object()
            .cloned()
            .unwrap(),
        ..NodeDefinition::default()
    };
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "durable-time".into(),
            entry: vec!["first".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Default::default()
        },
        vec![first, second],
    );
    document.edges.push(Edge {
        from: Endpoint::node("first"),
        to: Endpoint::node("second"),
        on: None,
        when: Some(
            json!({"$eq": ["@execution.now", {"$now": []}]})
                .as_object()
                .cloned()
                .unwrap(),
        ),
        error: None,
    });

    // Act
    let result = runner()
        .with_clock(clock)
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("durable time run");

    // Assert
    let encoded_now = Value::String(now.to_rfc3339());
    assert_eq!(
        result.nodes["first"].output.get("reference"),
        Some(&encoded_now)
    );
    assert_eq!(
        result.nodes["first"].output.get("operator"),
        Some(&encoded_now)
    );
    assert_eq!(
        result.nodes["second"].output.get("observed"),
        Some(&encoded_now)
    );
}

#[tokio::test]
async fn local_suspend_helpers_report_unsupported_durable_requests_and_cancellation() {
    // Arrange
    let context = NodeContext::new();
    context.cancellation.cancel();
    let input = ResolvedInput::default();
    let runtime = NodeRuntime::default();
    let execution = DomainExecutionRef::new("local", "run-0").expect("execution");
    let promise = PromiseRef::new(execution, "result").expect("promise");
    let requests = [
        SuspendRequest::Lock {
            lock_key: "lock".into(),
            wait_id: "wait".into(),
            timeout: Duration::ZERO,
        },
        SuspendRequest::Control {
            control_id: "control".into(),
            parent_node: "parent".into(),
        },
        SuspendRequest::HumanTask {
            task_id: "task".into(),
            form_fingerprint: "form".into(),
            deadline: None,
        },
    ];

    // Act
    let unsupported = FutureJoinAll(
        requests
            .into_iter()
            .map(|request| resolve_suspend_locally(&context, &input, &runtime, request)),
    )
    .await;
    let timer = resolve_suspend_locally(
        &context,
        &input,
        &runtime,
        SuspendRequest::Timer {
            duration: Duration::from_secs(1),
        },
    )
    .await;
    let event = resolve_suspend_locally(
        &NodeContext::new(),
        &input,
        &runtime,
        SuspendRequest::Event {
            event_name: "event".into(),
            correlation_key: "key".into(),
            timeout: Duration::ZERO,
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        },
    )
    .await;
    let promise_error = resolve_suspend_locally(
        &NodeContext::new(),
        &input,
        &runtime,
        SuspendRequest::Promise {
            promise,
            timeout: None,
        },
    )
    .await;
    let composition_error = resolve_suspend_locally(
        &NodeContext::new(),
        &input,
        &runtime,
        SuspendRequest::PromiseComposition {
            composition: PromiseCombinator::All(Vec::new()),
            timeout: None,
        },
    )
    .await;

    // Assert
    assert!(unsupported.iter().all(Result::is_err));
    assert_eq!(timer.expect_err("cancelled timer"), "context canceled");
    assert!(
        event
            .expect_err("event timeout")
            .contains("WAIT_EVENT timeout")
    );
    assert!(
        promise_error
            .expect_err("promise adapter")
            .contains("DurablePromisePort")
    );
    assert!(
        composition_error
            .expect_err("composition adapter")
            .contains("DurablePromisePort")
    );
}

#[test]
fn local_helpers_choose_terminal_output_and_default_run_identity() {
    // Arrange
    let context = NodeContext::new();
    let end = NodeDefinition {
        id: "End".into(),
        operation: Operation::End,
        ..NodeDefinition::default()
    };

    // Act
    let execution = local_execution_ref("execution", &context);
    let hook_name = local_hook_name("cleanup", HookMoment::Exit);
    let event_id = local_runtime_event_id("execution", 4, "finished", Some("End"), "invocation");

    // Assert
    assert_eq!(execution.execution_id.as_ref(), "execution");
    assert_eq!(execution.run_id.as_ref(), "run-0");
    assert_eq!(hook_name, "__flektor_hook:exit:cleanup");
    assert_eq!(event_id.len(), 64);
    assert!(
        event_id
            .chars()
            .all(|character| character.is_ascii_hexdigit())
    );
    assert!(RuntimePortSet::effective_kind(&end).eq_ignore_ascii_case("END"));
}

#[test]
fn local_schema_mode_and_node_attributes_preserve_observable_values() {
    // Arrange
    let mut metadata = JsonMap::new();
    metadata.insert("schemaMode".into(), json!("enforce"));
    let state = NodeState {
        name: "mapping".into(),
        status: NodeStatus::Succeeded,
        output: JsonMap::from_iter([("value".into(), json!(7))]).into(),
        attempts: 2,
        ..NodeState::default()
    };

    // Act
    let mode = schema_mode(&metadata);
    let attributes = node_event_attributes(&state);

    // Assert
    assert_eq!(mode, SchemaMode::Enforce);
    assert_eq!(attributes["status"], "succeeded");
    assert_eq!(attributes["output"]["value"], 7);
    assert_eq!(attributes["attempts"], 2);
}

#[test]
fn local_identity_and_schema_mode_helpers_cover_explicit_and_default_values() {
    // Arrange
    let mut context = NodeContext::new();
    context.execution.execution.run_id = RunId::new("run-7").expect("run id");
    let mut metadata = JsonMap::from_iter([("schemaMode".into(), json!("observe"))]);

    // Act
    let explicit_execution = local_execution_ref("execution", &context);
    let observe = schema_mode(&metadata);
    metadata.insert("schemaMode".into(), json!("unknown"));
    let fallback = schema_mode(&metadata);
    let default_mode = schema_mode(&JsonMap::new());

    // Assert
    assert_eq!(explicit_execution.run_id.as_ref(), "run-7");
    assert_eq!(observe, SchemaMode::Observe);
    assert_eq!(fallback, SchemaMode::Observe);
    assert_eq!(default_mode, SchemaMode::Observe);
}

#[test]
fn scheduled_node_deduplication_keeps_first_occurrence_order() {
    // Arrange
    let first = ScheduledNode {
        spec: Arc::new(NodeDefinition {
            id: "first".into(),
            ..NodeDefinition::default()
        }),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let duplicate = ScheduledNode {
        spec: Arc::new(NodeDefinition {
            id: "first".into(),
            ..NodeDefinition::default()
        }),
        matched_trigger_rule_index: 1,
        matched_trigger: JsonMap::new(),
    };
    let second = ScheduledNode {
        spec: Arc::new(NodeDefinition {
            id: "second".into(),
            ..NodeDefinition::default()
        }),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };

    // Act
    let scheduled = append_unique_scheduled(vec![first], vec![duplicate, second]);

    // Assert
    assert_eq!(
        scheduled
            .iter()
            .map(|node| node.spec.id.as_str())
            .collect::<Vec<_>>(),
        vec!["first", "second"]
    );
    assert_eq!(scheduled[0].matched_trigger_rule_index, 0);
}

#[test]
fn failed_result_records_error_status_attempts_and_wave() {
    // Arrange
    let spec = NodeDefinition {
        id: "mapping".into(),
        ..NodeDefinition::default()
    };
    let scheduled = ScheduledNode {
        spec: Arc::new(spec.clone()),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let started = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
        .expect("timestamp")
        .with_timezone(&chrono::Utc);
    let finished = started + chrono::Duration::milliseconds(5);

    // Act
    let result = failed_result(
        scheduled,
        spec,
        started,
        finished,
        3,
        "operator failed".into(),
        2,
    );

    // Assert
    assert_eq!(result.result.status, NodeStatus::Failed);
    assert_eq!(result.result.attempts, 3);
    assert_eq!(result.result.error, "operator failed");
    assert_eq!(result.err.as_deref(), Some("operator failed"));
    assert_eq!(result.result.started_at, started);
    assert_eq!(result.result.finished_at, finished);
    assert_eq!(result.wave, 2);
}

#[test]
fn local_helpers_redact_completed_items_choose_outputs_and_select_initial_pending() {
    // Arrange
    let spec = NodeDefinition {
        id: "mapping".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };
    let scheduled = ScheduledNode {
        spec: Arc::new(spec.clone()),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let mut item = CompletedNode {
        scheduled: scheduled.clone(),
        spec,
        result: NodeState {
            name: "mapping".into(),
            output: JsonMap::from_iter([("secret".into(), json!("value"))]).into(),
            error: "secret error".into(),
            attempt_history: vec![AttemptRecord {
                error: "secret attempt".into(),
                ..AttemptRecord::default()
            }],
            ..NodeState::default()
        },
        err: Some("secret failure".into()),
        wave: 0,
        variables: Default::default(),
        extension_state: Default::default(),
        suspension: None,
    };
    let sensitive = json!({
        "workflow": {
            "sensitive_data": [
                "secret"
            ]
        }
    })
    .as_object()
    .cloned()
    .expect("definition view");
    let first = vec![scheduled];
    let second = vec![ScheduledNode {
        spec: Arc::new(NodeDefinition {
            id: "second".into(),
            ..NodeDefinition::default()
        }),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    }];

    // Act
    redact_completed_item(&mut item, &sensitive);
    let mapping_output = local_produces_output(None, &item);
    let response_output = local_produces_output(Some("mapping"), &item);
    let chosen_without_hook = initial_pending(first.clone(), second.clone(), false);
    let chosen_with_hook = initial_pending(first, second, true);

    // Assert
    assert_eq!(item.result.output["secret"], "••••");
    assert_eq!(item.result.error, "secret error");
    assert_eq!(item.result.attempt_history[0].error, "secret attempt");
    assert_eq!(item.err.as_deref(), Some("secret failure"));
    assert!(!mapping_output);
    assert!(response_output);
    assert_eq!(
        chosen_without_hook
            .front()
            .map(|item| item.0.spec.id.as_str()),
        Some("mapping")
    );
    assert_eq!(
        chosen_with_hook.front().map(|item| item.0.spec.id.as_str()),
        Some("second")
    );
}

#[tokio::test]
async fn local_repeat_limit_failure_persists_failed_result_and_timeline() {
    // Arrange
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "local-repeat-limit".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Default::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            policies: serde_json::from_value(json!({
                "repeat": {
                    "mode": "while",
                    "condition": {"$eq": [1, 1]},
                    "interval_ms": 1,
                    "limit": 1,
                    "on_limit": "fail"
                }
            }))
            .expect("repeat policy"),
            ..NodeDefinition::default()
        }],
    );

    // Act
    let result = runner()
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("local repeat run");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Failed);
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Failed);
    assert_eq!(
        result.nodes["mapping"].error,
        "repeat limit exhausted before the condition was satisfied"
    );
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| { entry.node_id == "mapping" && entry.kind == EventKind::NodeFinished })
    );
}

#[tokio::test]
async fn local_repeat_waits_then_completes_after_the_configured_limit() {
    // Arrange
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "local-repeat-complete".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Default::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            policies: serde_json::from_value(json!({
                "repeat": {
                    "mode": "while",
                    "condition": {"$eq": [1, 1]},
                    "interval_ms": 1,
                    "limit": 2,
                    "on_limit": "complete"
                }
            }))
            .expect("repeat policy"),
            ..NodeDefinition::default()
        }],
    );

    // Act
    let result = runner()
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("local repeat run");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| { entry.node_id == "mapping" && entry.kind == EventKind::NodeWaiting })
    );
}

#[tokio::test]
async fn local_mock_failure_retries_and_persists_retry_observations() {
    // Arrange
    let mut document = linear();
    document.nodes[0].policies = serde_json::from_value(json!({
        "retries": {"max_attempts": 2, "backoff_ms": 1}
    }))
    .expect("retry policy");
    document.hooks.failure = Some(Box::new(NodeDefinition {
        id: "failure-hook".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }));
    document.hooks.exit = Some(Box::new(NodeDefinition {
        id: "exit-hook".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }));
    let mocks = [
        (
            "start".to_string(),
            json!({"error": "mock failure"})
                .as_object()
                .cloned()
                .unwrap(),
        ),
        (
            "exit-hook".to_string(),
            json!({"error": "exit failure"})
                .as_object()
                .cloned()
                .unwrap(),
        ),
    ]
    .into_iter()
    .collect();
    let runner = Runner::new().with_registry(VolatileRegistry::new(Some(registry()), mocks));

    // Act
    let result = runner
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("local retry run");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Failed);
    assert_eq!(result.nodes["start"].attempts, 2);
    assert!(
        result
            .hook_results
            .iter()
            .any(|hook| hook.moment == HookMoment::Failure)
    );
    assert!(
        result
            .hook_results
            .iter()
            .any(|hook| hook.moment == HookMoment::Exit)
    );
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| { entry.node_id == "start" && entry.kind == EventKind::NodeRetrying })
    );
}

#[tokio::test]
async fn local_init_hook_failure_persists_failure_and_skips_initial_work() {
    // Arrange
    let mut document = linear();
    document.hooks.init = Some(Box::new(NodeDefinition {
        id: "init-hook".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }));
    let mocks = [(
        "init-hook".to_string(),
        json!({"error": "init failure"})
            .as_object()
            .cloned()
            .unwrap(),
    )]
    .into_iter()
    .collect();
    let runner = Runner::new().with_registry(VolatileRegistry::new(Some(registry()), mocks));

    // Act
    let result = runner
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("local init failure run");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Failed);
    assert_eq!(result.hook_results[0].moment, HookMoment::Init);
    assert_eq!(result.hook_results[0].status, NodeExecutionState::Failed);
    assert!(result.timeline.iter().any(|entry| {
        entry.node_id == "__flektor_hook:init:init-hook" && entry.error_message == "init failure"
    }));
}

#[tokio::test]
async fn local_helpers_cover_skips_elapsed_wakes_terminal_variables_and_reducer_identity() {
    let runner = runner();
    let skipped = SkippedNode {
        name: "guarded".into(),
        reason: SkipReason::Precondition {
            id: "guard".into(),
            index: 0,
        },
    };
    let mut revision = 0;
    runner
        .emit_initial_skips(
            &NodeContext::new(),
            "helper-execution",
            &mut revision,
            SliceFromRef(&skipped),
        )
        .await;
    assert_eq!(revision, 0);

    let now = Utc::now();
    let due = VecDeque::from([(
        ScheduledNode {
            spec: Arc::new(NodeDefinition {
                id: "due".into(),
                ..NodeDefinition::default()
            }),
            matched_trigger_rule_index: 0,
            matched_trigger: JsonMap::new(),
        },
        0,
        Some(now - chrono::Duration::milliseconds(1)),
    )]);
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    assert!(!await_next_wake(&DEFAULT_PLATFORM, &clock, &due).await);

    let definition = linear();
    let planner = runner
        .new_planner(&definition, JsonMap::new(), JsonMap::new())
        .unwrap();
    let mut terminal_definition = definition.clone();
    terminal_definition.workflow.response_node = Some("start".into());
    let mut results = BTreeMap::new();
    results.insert(
        "start".into(),
        NodeState {
            name: "start".into(),
            status: NodeStatus::Succeeded,
            output: JsonMap::from_iter([("kind".into(), json!("variables"))]).into(),
            ..NodeState::default()
        },
    );
    let mut terminal_output = JsonMap::new();
    apply_terminal_output(
        &terminal_definition,
        &results,
        &planner,
        &mut terminal_output,
    )
    .unwrap();
    assert!(terminal_output.is_empty());

    let mut response_definition = definition.clone();
    response_definition.workflow.response_node = Some("missing".into());
    let (status, error) = finalize_local_status(
        &planner,
        &SagaStack::default(),
        &mut results,
        false,
        &None,
        &response_definition,
    )
    .unwrap();
    assert_eq!(status, WorkflowStatus::Failed);
    assert!(error.unwrap().contains("unreachable"));

    let validated = definition
        .into_validated(registry().as_operator_registry())
        .unwrap();
    let compiled = WorkflowCompiler::global()
        .get_or_compile(&validated)
        .unwrap();
    let mut context = NodeContext::new();
    context.execution.execution.run_id = RunId::new("run-2").expect("run id");
    let current = failed_result(
        ScheduledNode {
            spec: Arc::new(NodeDefinition {
                id: "start".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }),
            matched_trigger_rule_index: 0,
            matched_trigger: JsonMap::new(),
        },
        NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        },
        now,
        now,
        1,
        "failed".into(),
        0,
    );
    let pending = VecDeque::from([(current.scheduled.clone(), 1, None)]);
    let mut limits = RuntimePorts::default().limits;
    limits.timeline_entries = 2;
    let reducer = local_reducer_state(&LocalReducerInput {
        execution_id: "helper-execution",
        context: &context,
        event: &JsonMap::new(),
        workflow_context: &JsonMap::new(),
        definition: &linear(),
        compiled: &compiled,
        planner_options: &planner::Options::default(),
        planner: &planner,
        limits: &limits,
        timeline: &[],
        results: &BTreeMap::new(),
        pending: &pending,
        saga: &SagaStack::default(),
        current: &current,
    });
    assert_eq!(reducer.view.execution.run_id.as_ref(), "run-2");
    assert!(!reducer.view.pending_invocations.is_empty());
    assert!(reducer.limits.guard_timeline_entries(3).is_err());
}

#[tokio::test]
async fn local_runner_persists_initial_skips_and_emits_their_runtime_events() {
    let mut document = linear();
    document.nodes[0].preconditions = vec![Precondition {
        condition: json!({"$eq": [1, 2]}).as_object().cloned().unwrap(),
        negate: false,
        id: Some("guard".into()),
    }];
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut context = NodeContext::new();
    context.execution.execution = ExecutionRef::new("local", "run-2").expect("execution");
    let result = runner()
        .with_ports(RuntimePorts {
            event_sink: Some(Arc::new(CollectSink(events.clone()))),
            ..RuntimePorts::default()
        })
        .run(&context, document, JsonMap::new(), JsonMap::new())
        .await
        .expect("skip run");

    assert!(
        result
            .timeline
            .iter()
            .any(|entry| { entry.kind == EventKind::NodeSkipped && entry.node_id == "start" })
    );
    assert!(
        events
            .lock()
            .expect("events")
            .iter()
            .any(|event| event.event_type == EventKind::NodeSkipped)
    );
}

#[tokio::test]
async fn local_runner_keeps_pending_entry_invocations_when_concurrency_is_one() {
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "local-pending-entries".into(),
            entry: vec!["first".into(), "second".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "first".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "second".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );

    let result = runner()
        .with_concurrency(1)
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("entry run");

    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.nodes["first"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["second"].status, NodeStatus::Succeeded);
}

#[tokio::test]
async fn local_runner_reports_missing_hook_registry_and_wake_time() {
    let definition = linear();
    let planner = runner()
        .new_planner(&definition, JsonMap::new(), JsonMap::new())
        .expect("planner");
    let hook = execute_local_hook(&LocalHookExecutionContext {
        runner: &Runner::new(),
        context: &NodeContext::new(),
        definition: &definition,
        planner: &planner,
        hook: &NodeDefinition::default(),
        moment: HookMoment::Exit,
        outcome: LocalHookOutcome {
            status: "failed",
            failed_node: None,
            error: None,
        },
    })
    .await;
    assert!(hook.is_err());

    let pending = VecDeque::from([(
        ScheduledNode {
            spec: Arc::new(NodeDefinition::default()),
            matched_trigger_rule_index: 0,
            matched_trigger: JsonMap::new(),
        },
        0,
        None,
    )]);
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    assert!(!await_next_wake(&DEFAULT_PLATFORM, &clock, &pending).await);
}

#[tokio::test]
async fn local_runner_budget_helpers_cover_missing_budget_target_and_degrade_failure() {
    let definition = budget_document(Some(OnBudgetExhausted::Degrade {
        node: "conservadora".into(),
    }));
    let local_runner = runner();
    let planner = local_runner
        .new_planner(&definition, JsonMap::new(), JsonMap::new())
        .expect("planner");
    let local_registry = local_runner.registry.clone().expect("registry");
    let clock: Arc<dyn Clock> = Arc::new(VolatileClock::default());
    let context = NodeContext::new();
    let scope = RunScope {
        context: &context,
        definition: &definition,
        execution_id: "budget-test",
    };
    let env = WaveEnv {
        mode: SchemaMode::Observe,
        clock: &clock,
        registry: &local_registry,
        semaphore: Arc::new(Semaphore::new(1)),
    };
    let mut results = BTreeMap::from([(
        "decide".into(),
        NodeState {
            name: "decide".into(),
            status: NodeStatus::Failed,
            error: node_exec::retry::DEADLINE_EXPIRED.into(),
            ..NodeState::default()
        },
    )]);
    let mut terminal_output = JsonMap::new();
    let mut timeline = Vec::new();
    let mut runtime_events = Vec::new();
    let mut runtime_event_revision = 0;
    let mut hook_results = Vec::new();
    let mut events = EventScratch {
        timeline: &mut timeline,
        runtime_events: &mut runtime_events,
        runtime_event_revision: &mut runtime_event_revision,
        hook_results: &mut hook_results,
    };
    let mut status = WorkflowStatus::Failed;
    let mut termination_error = Some("expired".into());
    let mut outcome = OutcomeState {
        status: &mut status,
        termination_error: &mut termination_error,
    };
    local_runner
        .apply_budget_policy(
            &scope,
            &env,
            &planner,
            &mut BudgetScratch {
                results: &mut results,
                terminal_output: &mut terminal_output,
            },
            &mut events,
            &mut outcome,
        )
        .await
        .expect("missing budget is ignored");

    let invalid = local_runner
        .run_degrade_node(&scope, &env, &planner, &mut results, "missing")
        .await;
    assert!(invalid.is_err());

    let failing_runner = Runner::new().with_registry(Arc::new(OutcomeRegistry {
        base: registry(),
        outcome: RunOutcome::Control(ControlRequest::StartTry {
            control_id: "try".into(),
            parent_node: "parent".into(),
            body: Vec::new(),
            compensate: Vec::new(),
            finally: Vec::new(),
        }),
    }));
    let failing_registry = failing_runner.registry.clone().expect("failing registry");
    let failing_env = WaveEnv {
        registry: &failing_registry,
        ..env
    };
    let definition = budget_document(Some(OnBudgetExhausted::Degrade {
        node: "conservadora".into(),
    }));
    let planner = failing_runner
        .new_planner(&definition, JsonMap::new(), JsonMap::new())
        .expect("failing planner");
    let scope = RunScope {
        context: &context,
        definition: &definition,
        execution_id: "budget-failure",
    };
    status = WorkflowStatus::Failed;
    termination_error = Some("expired".into());
    let mut outcome = OutcomeState {
        status: &mut status,
        termination_error: &mut termination_error,
    };
    failing_runner
        .apply_budget_policy(
            &scope,
            &failing_env,
            &planner,
            &mut BudgetScratch {
                results: &mut results,
                terminal_output: &mut terminal_output,
            },
            &mut events,
            &mut outcome,
        )
        .await
        .expect("degrade failure");
    assert_eq!(status, WorkflowStatus::Failed);
}

#[tokio::test]
async fn local_runner_outcome_hooks_cover_compensated_cancelled_and_failed_hooks() {
    let mut definition = linear();
    definition.hooks.success = Some(Box::new(NodeDefinition {
        id: "success-hook".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }));
    definition.hooks.cancelled = Some(Box::new(NodeDefinition {
        id: "cancelled-hook".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }));
    definition.hooks.failure = Some(Box::new(NodeDefinition {
        id: "failure-hook".into(),
        operation: Operation::Mapping,
        input: json!({"token": "@secret.MISSING"})
            .as_object()
            .cloned()
            .unwrap(),
        policies: serde_json::from_value(json!({"hook_failure": "fail"})).expect("policy"),
        ..NodeDefinition::default()
    }));
    let local_runner = runner();
    let planner = local_runner
        .new_planner(&definition, JsonMap::new(), JsonMap::new())
        .expect("planner");
    let context = NodeContext::new();
    let scope = RunScope {
        context: &context,
        definition: &definition,
        execution_id: "hooks-test",
    };
    let results = BTreeMap::from([(
        "start".into(),
        NodeState {
            name: "start".into(),
            status: NodeStatus::Succeeded,
            ..NodeState::default()
        },
    )]);
    let mut timeline = Vec::new();
    let mut runtime_events = Vec::new();
    let mut runtime_event_revision = 0;
    let mut hook_results = Vec::new();
    let mut events = EventScratch {
        timeline: &mut timeline,
        runtime_events: &mut runtime_events,
        runtime_event_revision: &mut runtime_event_revision,
        hook_results: &mut hook_results,
    };
    let mut status = WorkflowStatus::Compensated;
    let mut termination_error = None;
    local_runner
        .run_outcome_hooks(
            &scope,
            &planner,
            &results,
            &mut events,
            &mut OutcomeState {
                status: &mut status,
                termination_error: &mut termination_error,
            },
            false,
        )
        .await
        .expect("compensated hook");
    status = WorkflowStatus::Cancelled;
    local_runner
        .run_outcome_hooks(
            &scope,
            &planner,
            &results,
            &mut events,
            &mut OutcomeState {
                status: &mut status,
                termination_error: &mut termination_error,
            },
            false,
        )
        .await
        .expect("cancelled hook");
    status = WorkflowStatus::Failed;
    termination_error = Some("node failed".into());
    local_runner
        .run_outcome_hooks(
            &scope,
            &planner,
            &results,
            &mut events,
            &mut OutcomeState {
                status: &mut status,
                termination_error: &mut termination_error,
            },
            false,
        )
        .await
        .expect("failed hook");
    assert_eq!(status, WorkflowStatus::Failed);
    assert!(termination_error.is_some());
}

#[tokio::test]
async fn local_runner_adds_saga_idempotency_to_a_compensation_job() {
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "local-saga".into(),
            entry: vec!["charge".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "charge".into(),
                operation: Operation::Mapping,
                policies: serde_json::from_value(json!({
                    "compensate_with": "refund"
                }))
                .expect("compensation policy"),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "fail".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "refund".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );
    let mut document = document;
    document.edges.push(Edge {
        from: Endpoint::node("charge"),
        to: Endpoint::node("fail"),
        on: None,
        when: None,
        error: None,
    });
    let mocks = [(
        "fail".to_string(),
        json!({"error": "failure"}).as_object().cloned().unwrap(),
    )]
    .into_iter()
    .collect();
    let result = Runner::new()
        .with_registry(VolatileRegistry::new(Some(registry()), mocks))
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("saga run");

    assert_eq!(result.nodes["refund"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["charge"].status, NodeStatus::Compensated);
}

#[tokio::test]
async fn local_runner_records_an_immediate_suspend_in_the_execution_timeline() {
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "local-suspend-run".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let registry = OutcomeRegistry {
        base: registry(),
        outcome: RunOutcome::Suspend(SuspendRequest::Timer {
            duration: Duration::ZERO,
        }),
    };
    let result = Runner::new()
        .with_registry(Arc::new(registry))
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("suspend run");

    assert!(result.timeline.iter().any(|entry| {
        entry.kind == EventKind::ExecutionSuspended && entry.node_id == "mapping"
    }));
}

#[tokio::test]
async fn local_runner_fails_an_attempt_when_secret_input_cannot_be_materialized() {
    let mut document = linear();
    document.nodes[0].input = json!({"token": "@secret.API_KEY"})
        .as_object()
        .cloned()
        .unwrap();
    let result = runner()
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("secret failure run");

    assert_eq!(result.status, WorkflowStatus::Failed);
    assert!(result.nodes["start"].error.contains("<redacted>"));
}

#[tokio::test]
async fn local_runner_converts_a_secret_resolution_failure_in_an_exit_hook_to_a_failure() {
    let mut document = linear();
    document.hooks.exit = Some(Box::new(NodeDefinition {
        id: "exit-hook".into(),
        operation: Operation::Mapping,
        input: json!({"token": "@secret.API_KEY"})
            .as_object()
            .cloned()
            .unwrap(),
        ..NodeDefinition::default()
    }));
    let result = runner()
        .run(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("exit hook failure run");

    assert_eq!(result.status, WorkflowStatus::Failed);
    assert!(result.hook_results.iter().any(|hook| {
        hook.moment == HookMoment::Exit && hook.status == NodeExecutionState::Failed
    }));
}

struct CollectNodeMetrics(Mutex<Vec<(String, String)>>);

impl NodeMetricsObserver for CollectNodeMetrics {
    fn node_completed(&self, facts: &NodeMetricFacts<'_>) {
        self.0
            .lock()
            .expect("observer lock")
            .push((facts.node_id.into(), facts.outcome.into()));
    }
}

#[tokio::test]
async fn node_metrics_observer_receives_each_completed_node_once() {
    let observer = Arc::new(CollectNodeMetrics(Mutex::new(Vec::new())));
    let runner = runner().with_ports(RuntimePorts {
        node_metrics_observer: Some(observer.clone()),
        ..RuntimePorts::default()
    });
    runner
        .run(
            &NodeContext::new(),
            linear(),
            JsonMap::new(),
            JsonMap::new(),
        )
        .await
        .expect("run");
    let events = observer.0.lock().expect("observer lock");
    assert_eq!(events.len(), 2);
    assert!(
        events
            .iter()
            .any(|(node, status)| node == "start" && status == "succeeded")
    );
    assert!(
        events
            .iter()
            .any(|(node, status)| node == "End" && status == "succeeded")
    );
}

#[cfg(feature = "metrics")]
mod workflow_metric_emissions {
    use std::sync::Mutex;

    use metrics::{
        Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
    };
    use serde_json::json;
    use tokio::runtime::Builder;

    use super::{JsonMap, NodeContext, linear, runner};

    #[derive(Default)]
    struct Capture(Mutex<Vec<Key>>);

    impl Recorder for Capture {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
            self.0.lock().unwrap().push(key.clone());
            Counter::noop()
        }
        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }
        fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
            self.0.lock().unwrap().push(key.clone());
            Histogram::noop()
        }
    }

    #[test]
    fn committed_nodes_emit_bounded_custom_and_builtin_metrics() {
        let mut document = linear();
        document.workflow.metrics_policy = Some(
            serde_json::from_value(json!({
                "builtIn": {"node.duration": true},
                "metrics": {"amount": {"kind": "histogram", "unit": "By", "value": "@event.amount",
                    "dimensions": {"tier": {"from": "@event.tier", "values": ["gold"]}}}}
            }))
            .unwrap(),
        );
        document.nodes[0].metrics = Some(
            serde_json::from_value(json!({
                "label": "start", "use": ["amount"]
            }))
            .unwrap(),
        );
        let event = json!({"amount": 42, "tier": "gold"})
            .as_object()
            .unwrap()
            .clone();
        let capture = Capture::default();
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        metrics::with_local_recorder(&capture, || {
            runtime
                .block_on(runner().run(&NodeContext::new(), document, event, JsonMap::new()))
                .unwrap();
        });
        let keys = capture.0.lock().unwrap();
        let custom: Vec<_> = keys
            .iter()
            .filter(|key| key.name() == "flektor_wf_amount")
            .collect();
        assert_eq!(custom.len(), 1);
        assert!(
            custom[0]
                .labels()
                .any(|label| label.key() == "tier" && label.value() == "gold")
        );
        assert!(
            custom[0]
                .labels()
                .any(|label| label.key() == "node" && label.value() == "start")
        );
        assert_eq!(
            keys.iter()
                .filter(|key| key.name() == "flektor_workflow_node_duration_seconds")
                .count(),
            2
        );
    }
}

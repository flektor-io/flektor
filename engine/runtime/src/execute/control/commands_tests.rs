use crate::domain::state::HumanTaskCompletion;

use crate::application::operators::BuiltinOperators;
use crate::application::plan::ControlPlanError;
use crate::contracts::durable::ExecutionCommandPort;
use crate::contracts::durable_signals::{
    QueryRequest, QueryResult, SignalReceipt, SignalRequest, UpdateReceipt, UpdateRequest,
    UpdateResult,
};
use crate::contracts::durable_types::ContinueAsNewRequest;
use crate::contracts::durable_types::{
    DurableCheckpoint, DurableControlEvent, DurableControlMessage,
};
use crate::contracts::durable_types::{HeartbeatReceipt, HeartbeatRequest};
use crate::contracts::ports::StateStorePort;
use crate::contracts::ports::{
    BuiltinRegistry, DurablePromisePort, HumanTaskPort, LockAcquireRequest, LockAcquireResult,
    LockPort, NodeFactory, NodeOperator, OperatorDescriptor, OperatorRegistration,
    OperatorRegistry,
};
use crate::contracts::ports::{Registry, RuntimePorts};
use crate::domain::node::{ExecutionSnapshot, Operation, PromiseCombinator, PromiseRef};
use crate::domain::state::{PromiseComposition, PromiseToken};
use crate::execute::control::commands::{
    Arc, CombinatorOutcome, ControlPlanCompiler, ControlRequest, CoreError, Error, ExecutionRef,
    ForEachAggregate, ForEachAggregateMode, ForEachAggregateSource, JsonMap, NodeContext,
    NodeDefinition, NodeRuntime, Output, ResolvedInput, RunOutcome, StateKey, StateMutation,
    StateOperation, StateScope, SuspendRequest, Value, aggregate_for_each, control_error,
    core_error, factory, stable_request_id, target_execution, workflow_scope,
};
use crate::local::volatile::{
    VolatileHumanTaskStore, VolatileJobQueue, VolatileLockPort, VolatilePromiseStore,
    VolatileRegistry, VolatileStateStore,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Barrier;

struct InFlightProbe {
    active: AtomicUsize,
    peak: AtomicUsize,
    barrier: Barrier,
}

struct BoundedRegistry {
    base: BuiltinRegistry,
    probe: Arc<InFlightProbe>,
}

struct BoundedNode {
    probe: Arc<InFlightProbe>,
}

impl OperatorRegistry for BoundedRegistry {
    fn register_task(&self, registration: OperatorRegistration) -> Result<(), CoreError> {
        self.base.register_task(registration)
    }

    fn contains_kind(&self, kind: &str) -> bool {
        self.base.contains_kind(kind)
    }

    fn descriptor_for(&self, kind: &str) -> Option<Arc<OperatorDescriptor>> {
        self.base.descriptor_for(kind)
    }

    fn list_task_descriptors(&self) -> Vec<OperatorDescriptor> {
        self.base.list_task_descriptors()
    }
}

impl Registry for BoundedRegistry {
    fn register(&self, kind: &str, factory: NodeFactory) -> Result<(), CoreError> {
        self.base.register(kind, factory)
    }

    fn lookup(&self, kind: &str) -> Option<NodeFactory> {
        self.base.lookup(kind)?;
        let probe = Arc::clone(&self.probe);
        Some(Arc::new(move || {
            Box::new(BoundedNode {
                probe: Arc::clone(&probe),
            })
        }))
    }

    fn as_operator_registry(&self) -> &dyn OperatorRegistry {
        self
    }
}

#[async_trait::async_trait]
impl NodeOperator for BoundedNode {
    fn spec(&self) -> &NodeDefinition {
        static SPEC: OnceLock<NodeDefinition> = OnceLock::new();
        SPEC.get_or_init(|| NodeDefinition {
            id: "work".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        let active = self.probe.active.fetch_add(1, Ordering::SeqCst) + 1;
        let mut peak = self.probe.peak.load(Ordering::SeqCst);
        while active > peak {
            match self
                .probe
                .peak
                .compare_exchange(peak, active, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => break,
                Err(observed) => peak = observed,
            }
        }
        self.probe.barrier.wait().await;
        self.probe.active.fetch_sub(1, Ordering::SeqCst);
        Ok(Output {
            values: input.values,
            ..Output::default()
        }
        .into_outcome())
    }
}

struct SignalProbe;

#[async_trait::async_trait]
impl ExecutionCommandPort for SignalProbe {
    async fn signal(&self, request: SignalRequest) -> Result<SignalReceipt, CoreError> {
        Ok(SignalReceipt {
            request_id: request.request_id,
            accepted: true,
            duplicate: false,
            sequence: 7,
            accepted_at: chrono::Utc::now(),
            revision: 0,
            value: None,
        })
    }

    async fn query(&self, _request: QueryRequest) -> Result<QueryResult, CoreError> {
        Err(CoreError::Message {
            message: "query is not used".into(),
        })
    }

    async fn update(&self, _request: UpdateRequest) -> Result<UpdateReceipt, CoreError> {
        Err(CoreError::Message {
            message: "update is not used".into(),
        })
    }

    async fn update_result(
        &self,
        _execution: &ExecutionRef,
        _update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError> {
        Ok(None)
    }

    async fn checkpoint(
        &self,
        _execution: &ExecutionRef,
        _invocation_id: &str,
    ) -> Result<Option<DurableCheckpoint>, CoreError> {
        Ok(None)
    }

    async fn drain_control_outbox(
        &self,
        _execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlMessage>, CoreError> {
        Ok(Vec::new())
    }

    async fn control_events(
        &self,
        _execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlEvent>, CoreError> {
        Ok(Vec::new())
    }

    async fn record_heartbeat(
        &self,
        _request: HeartbeatRequest,
    ) -> Result<HeartbeatReceipt, CoreError> {
        Err(CoreError::Message {
            message: "heartbeat is not used".into(),
        })
    }

    async fn continue_as_new(
        &self,
        _request: ContinueAsNewRequest,
    ) -> Result<ExecutionRef, CoreError> {
        Err(CoreError::Message {
            message: "continue is not used".into(),
        })
    }
}

fn context() -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.execution = ExecutionRef::new("control-test", "run-0").unwrap();
    context.execution.workflow_id = "control-test".into();
    context.execution.namespace = "tests".into();
    context.execution.environment = "local".into();
    context.execution.invocation_id = "node:0:control".into();
    context
}

fn spec(kind: Operation, input: Value) -> NodeDefinition {
    NodeDefinition {
        id: "control".into(),
        operation: kind,
        input: match input {
            Value::Object(input) => input,
            _ => Default::default(),
        },
        ..Default::default()
    }
}

#[tokio::test]
async fn lock_uses_a_state_cas_and_is_releasable() {
    let context = context();
    let queue = VolatileJobQueue::new(16);
    let lock = VolatileLockPort::new(queue.clone());
    let runtime = NodeRuntime::with_ports(RuntimePorts {
        lock: Some(lock.clone()),
        ..RuntimePorts::default()
    });
    let node = spec(
        Operation::Lock,
        json!({"key": "account", "mode": "acquire"}),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let outcome = factory(node.clone())()
        .run(&context, input, &runtime)
        .await
        .expect("lock acquisition");
    assert!(matches!(outcome, RunOutcome::Complete(_)));

    let release = spec(
        Operation::Lock,
        json!({"key": "account", "mode": "release", "fencingToken": 1}),
    );
    let input = ResolvedInput {
        node: Arc::new(release.clone()),
        values: release.input.clone(),
        ..ResolvedInput::default()
    };
    factory(release)()
        .run(&context, input, &runtime)
        .await
        .expect("lock release");
}

#[tokio::test]
async fn lock_wait_has_a_stable_timeout_when_another_execution_holds_it() {
    let context = context();
    let queue = VolatileJobQueue::new(16);
    let lock = VolatileLockPort::new(queue.clone());
    let holder = ExecutionRef::new("holder", "run-0").unwrap();
    let held_node = spec(Operation::Lock, json!({"key": "account"}));
    let held = lock
        .acquire_or_wait(
            &context,
            LockAcquireRequest {
                execution: holder,
                invocation_id: "holder:0:lock".into(),
                node: held_node,
                lock_key: "account".into(),
                owner_token: "other-owner".into(),
                ttl: None,
                wait: None,
                expected_revision: None,
            },
        )
        .await
        .expect("holder acquires");
    assert!(matches!(held, LockAcquireResult::Acquired { .. }));
    let runtime = NodeRuntime::with_ports(RuntimePorts {
        lock: Some(lock),
        ..RuntimePorts::default()
    });
    let node = spec(
        Operation::Lock,
        json!({"key": "account", "mode": "acquire", "wait": "1ms"}),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let outcome = factory(node)()
        .run(&context, input, &runtime)
        .await
        .expect("held lock registers a durable wait");
    assert!(matches!(
        outcome,
        RunOutcome::Suspend(SuspendRequest::Lock { .. })
    ));
}

fn human_task_node() -> NodeDefinition {
    spec(
        Operation::HumanTask,
        json!({
            "taskId": "approve-refund",
            "title": "Aprobar reembolso",
            "form": [
                {"name": "approved", "type": "boolean"},
                {"name": "note", "type": "string", "default": "", "redacted": true}
            ]
        }),
    )
}

async fn run_human_task(context: &NodeContext, tasks: Arc<VolatileHumanTaskStore>) -> RunOutcome {
    let node = human_task_node();
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    factory(node)()
        .run(
            context,
            input,
            &NodeRuntime::with_ports(RuntimePorts {
                human_tasks: Some(tasks),
                ..RuntimePorts::default()
            }),
        )
        .await
        .expect("human task reaches its control point")
}

#[tokio::test]
async fn a_human_task_suspends_instead_of_holding_the_worker() {
    let context = context();
    let tasks = VolatileHumanTaskStore::new();
    let outcome = run_human_task(&context, tasks.clone()).await;

    let RunOutcome::Suspend(SuspendRequest::HumanTask {
        task_id,
        form_fingerprint,
        ..
    }) = outcome
    else {
        panic!("a human task must suspend, never complete inline");
    };
    assert_eq!(task_id, "approve-refund");
    assert!(form_fingerprint.starts_with("sha256:"));

    let view = tasks
        .peek_task(&context, &context.execution.execution, "approve-refund")
        .await
        .unwrap()
        .expect("the task is durable before the worker is released");
    assert_eq!(view.state, "awaiting");
}

#[tokio::test]
async fn reaching_a_completed_task_again_resolves_without_suspending() {
    let context = context();
    let tasks = VolatileHumanTaskStore::new();
    run_human_task(&context, tasks.clone()).await;

    let receipt = tasks
        .complete_task(
            &context,
            &context.execution.execution,
            "approve-refund",
            HumanTaskCompletion {
                input: json!({"approved": true}),
                ..Default::default()
            },
        )
        .await
        .expect("the completion is admitted");
    assert!(!receipt.duplicate);

    let outcome = run_human_task(&context, tasks).await;
    let RunOutcome::Complete(output) = outcome else {
        panic!("a terminal task must not suspend again");
    };
    assert_eq!(output.values["state"], json!("succeeded"));
    assert_eq!(
        output.values["input"],
        json!({"approved": true, "note": ""})
    );
}

#[tokio::test]
async fn a_human_task_without_its_port_is_a_configuration_error() {
    let context = context();
    let node = human_task_node();
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let error = factory(node)()
        .run(&context, input, &NodeRuntime::default())
        .await
        .expect_err("the port is required");
    assert!(error.to_string().contains("<redacted>"));
}

#[tokio::test]
async fn promise_await_returns_a_durable_suspend_without_a_token() {
    let context = context();
    let promises = VolatilePromiseStore::new();
    let promise = PromiseRef::new(context.execution.execution.clone(), "approval").unwrap();
    promises.create(&context, promise, None).await.unwrap();
    let node = spec(
        Operation::Promise,
        json!({"mode": "await", "name": "approval"}),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let outcome = factory(node)()
        .run(
            &context,
            input,
            &NodeRuntime::with_ports(RuntimePorts {
                promises: Some(promises),
                ..RuntimePorts::default()
            }),
        )
        .await
        .expect("promise await");
    assert!(matches!(
        outcome,
        RunOutcome::Suspend(SuspendRequest::Promise { .. })
    ));
    let encoded = serde_json::to_string(&outcome).unwrap();
    assert!(!encoded.contains("token"));
}

#[tokio::test]
async fn for_each_persists_indexed_results_and_replays_without_repeating_them() {
    let context = context();
    let state = VolatileStateStore::new();
    let registry = Arc::new(BuiltinOperators::with_builtins().unwrap());
    let runtime = NodeRuntime::with_ports(RuntimePorts {
        state: Some(state),
        ..RuntimePorts::default()
    });
    let runtime = NodeRuntime {
        registry: Some(registry),
        ..runtime
    };
    let node = spec(
        Operation::ForEach,
        json!({
            "items": [1, 2, 3],
            "as": "value",
            "maxConcurrency": 2,
            "onError": "collect",
            "body": [{
                "id": "mapping",
                "operation": "MAPPING",
                "input": {"value": "@item.value"}
            }]
        }),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let outcome = factory(node.clone())()
        .run(&context, input, &runtime)
        .await
        .expect("for_each execution");
    assert!(matches!(outcome, RunOutcome::Complete(_)));
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let replay = factory(node)()
        .run(&context, input, &runtime)
        .await
        .expect("for_each replay");
    assert!(matches!(replay, RunOutcome::Complete(_)));
}

#[tokio::test]
async fn while_runs_sequentially_and_restores_variable_progress_on_replay() {
    let context = context();
    let state = VolatileStateStore::new();
    let runtime = NodeRuntime {
        ports: RuntimePorts {
            state: Some(state),
            ..RuntimePorts::default()
        },
        registry: Some(Arc::new(BuiltinOperators::with_builtins().unwrap())),
        ..NodeRuntime::default()
    };
    let node = spec(
        Operation::While,
        json!({
            "condition": {"$eq": ["@variables.hasMore", true]},
            "body": [{
                "id": "finish",
                "operation": "set",
                "input": {"set": {"hasMore": false}}
            }],
            "limit": 3,
            "onLimit": "fail"
        }),
    );
    let snapshot = Arc::new(ExecutionSnapshot {
        variables: JsonMap::from_iter([("hasMore".into(), json!(true))]),
        ..ExecutionSnapshot::default()
    });
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        snapshot: Arc::clone(&snapshot),
        ..ResolvedInput::default()
    };

    let first = factory(node.clone())()
        .run(&context, input, &runtime)
        .await
        .expect("while execution");
    let RunOutcome::Complete(output) = first else {
        panic!("while must complete after its condition becomes false");
    };
    assert_eq!(output.values["iterations"], json!(1));
    assert_eq!(output.values["limitReached"], json!(false));
    assert_eq!(output.variables.set["hasMore"], json!(false));

    let replay_input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        snapshot,
        ..ResolvedInput::default()
    };
    let replay = factory(node)()
        .run(&context, replay_input, &runtime)
        .await
        .expect("while replay");
    let RunOutcome::Complete(replay_output) = replay else {
        panic!("while replay must complete from its persisted variable state");
    };
    assert_eq!(replay_output.values["iterations"], json!(1));
    assert_eq!(replay_output.values["limitReached"], json!(false));
}

#[tokio::test]
async fn while_complete_policy_returns_when_the_iteration_limit_is_reached() {
    let context = context();
    let state = VolatileStateStore::new();
    let runtime = NodeRuntime {
        ports: RuntimePorts {
            state: Some(state),
            ..RuntimePorts::default()
        },
        registry: Some(Arc::new(BuiltinOperators::with_builtins().unwrap())),
        ..NodeRuntime::default()
    };
    let node = spec(
        Operation::While,
        json!({
            "condition": {"$eq": [true, true]},
            "body": [{
                "id": "noop",
                "operation": "mapping",
                "input": {"values": {"iteration": "@item.index"}}
            }],
            "limit": 1,
            "onLimit": "complete"
        }),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };

    let outcome = factory(node)()
        .run(&context, input, &runtime)
        .await
        .expect("while reaches configured limit");

    let RunOutcome::Complete(output) = outcome else {
        panic!("complete policy must complete the while node");
    };
    assert_eq!(output.values["iterations"], json!(1));
    assert_eq!(output.values["limitReached"], json!(true));
}

#[tokio::test]
async fn while_interval_suspends_after_persisting_an_iteration() {
    let context = context();
    let state = VolatileStateStore::new();
    let runtime = NodeRuntime {
        ports: RuntimePorts {
            state: Some(state),
            ..RuntimePorts::default()
        },
        registry: Some(Arc::new(BuiltinOperators::with_builtins().unwrap())),
        ..NodeRuntime::default()
    };
    let node = spec(
        Operation::While,
        json!({
            "condition": {"$eq": [true, true]},
            "body": [{
                "id": "noop",
                "operation": "mapping",
                "input": {"values": {"index": "@item.index"}}
            }],
            "limit": 3,
            "intervalMs": 10
        }),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };

    let outcome = factory(node)()
        .run(&context, input, &runtime)
        .await
        .expect("while interval");

    assert!(matches!(
        outcome,
        RunOutcome::Suspend(SuspendRequest::Timer { .. })
    ));
}

#[tokio::test]
async fn for_each_cartesian_expansion_is_bounded_ordered_and_replayable() {
    let context = context();
    let state = VolatileStateStore::new();
    let runtime = NodeRuntime {
        ports: RuntimePorts {
            state: Some(state),
            ..RuntimePorts::default()
        },
        registry: Some(Arc::new(BuiltinOperators::with_builtins().unwrap())),
        ..NodeRuntime::default()
    };
    let node = spec(
        Operation::ForEach,
        json!({
            "combinations": {
                "mode": "cartesian",
                "dimensions": [[1, 2, 3], ["a", "b", "c", "d"]]
            },
            "as": "item",
            "maxConcurrency": 4,
            "onError": "collect",
            "body": [],
            "aggregate": {"mode": "pick", "source": "results", "index": 7}
        }),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let first = factory(node.clone())()
        .run(&context, input, &runtime)
        .await
        .expect("matrix execution");
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let replay = factory(node)()
        .run(&context, input, &runtime)
        .await
        .expect("matrix replay");
    let (RunOutcome::Complete(first), RunOutcome::Complete(replay)) = (first, replay) else {
        panic!("matrix must complete")
    };
    assert_eq!(first.values, replay.values);
    let output = first;
    assert_eq!(output.values["results"].as_array().map(Vec::len), Some(12));
    assert_eq!(output.values["results"][0], json!([1, "a"]));
    assert_eq!(output.values["results"][11], json!([3, "d"]));
    assert_eq!(output.values["aggregate"], json!([2, "d"]));
}

#[tokio::test]
async fn for_each_never_exceeds_its_configured_in_flight_limit() {
    let context = context();
    let state = VolatileStateStore::new();
    let probe = Arc::new(InFlightProbe {
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        barrier: Barrier::new(4),
    });
    let runtime = NodeRuntime {
        ports: RuntimePorts {
            state: Some(state),
            ..RuntimePorts::default()
        },
        registry: Some(Arc::new(BoundedRegistry {
            base: BuiltinOperators::with_builtins().unwrap(),
            probe: Arc::clone(&probe),
        })),
        ..NodeRuntime::default()
    };
    let node = spec(
        Operation::ForEach,
        json!({
            "combinations": {
                "mode": "cartesian",
                "dimensions": [[1, 2, 3], ["a", "b", "c", "d"]]
            },
            "as": "item",
            "maxConcurrency": 4,
            "body": [{
                "id": "work",
                "operation": "MAPPING",
                "input": {"value": "@item"}
            }]
        }),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };

    let outcome = factory(node)()
        .run(&context, input, &runtime)
        .await
        .expect("bounded matrix execution");

    assert!(matches!(outcome, RunOutcome::Complete(_)));
    assert_eq!(probe.peak.load(Ordering::SeqCst), 4);
}

#[test]
fn for_each_aggregation_is_deterministic_for_results_and_failures() {
    let results = vec![json!("a"), json!("b"), json!("c")];
    let failed = vec![json!({"index": 1, "error": "failed"})];
    let concat_results = ForEachAggregate {
        mode: ForEachAggregateMode::Concat,
        source: ForEachAggregateSource::Results,
        index: None,
    };
    let concat_failed = ForEachAggregate {
        mode: ForEachAggregateMode::Concat,
        source: ForEachAggregateSource::Failed,
        index: None,
    };
    let join_results = ForEachAggregate {
        mode: ForEachAggregateMode::Join,
        source: ForEachAggregateSource::Results,
        index: None,
    };
    let join_failed = ForEachAggregate {
        mode: ForEachAggregateMode::Join,
        source: ForEachAggregateSource::Failed,
        index: None,
    };
    let pick_results = ForEachAggregate {
        mode: ForEachAggregateMode::Pick,
        source: ForEachAggregateSource::Results,
        index: Some(2),
    };
    let first_success = ForEachAggregate {
        mode: ForEachAggregateMode::Pick,
        source: ForEachAggregateSource::Results,
        index: None,
    };
    let pick_failed = ForEachAggregate {
        mode: ForEachAggregateMode::Pick,
        source: ForEachAggregateSource::Failed,
        index: None,
    };

    assert_eq!(
        aggregate_for_each(&[json!([1, 2]), json!([3])], &[], &concat_results),
        json!([1, 2, 3])
    );
    assert_eq!(
        aggregate_for_each(&results, &failed, &concat_failed),
        json!([{"index": 1, "error": "failed"}])
    );
    assert_eq!(
        aggregate_for_each(&results, &[], &join_results),
        json!("abc")
    );
    assert_eq!(
        aggregate_for_each(
            &[json!("a"), Value::Null, json!("c")],
            &[json!({"index": 1, "error": "failed"})],
            &join_results,
        ),
        json!("ac")
    );
    assert_eq!(
        aggregate_for_each(&results, &failed, &join_failed),
        json!([{"index": 1, "error": "failed"}])
    );
    assert_eq!(
        aggregate_for_each(&results, &failed, &pick_results),
        json!("c")
    );
    assert_eq!(
        aggregate_for_each(&results, &failed, &first_success),
        json!("a")
    );
    assert_eq!(
        aggregate_for_each(&results, &failed, &pick_failed),
        json!({"index": 1, "error": "failed"})
    );
}

#[test]
fn promise_resolve_requires_a_token_and_value() {
    let node = spec(Operation::Promise, json!({"mode": "resolve"}));
    let error =
        ControlPlanCompiler::compile(&node).expect_err("resolve without token must be invalid");
    assert_eq!(error, ControlPlanError::Missing("token"));
    assert_eq!(error.to_string(), "control input `token` is required");
}

#[tokio::test]
async fn continue_as_new_is_terminal_and_carries_only_named_state() {
    let context = context();
    let state = VolatileStateStore::new();
    let scope = workflow_scope(&context).expect("workflow scope");
    state
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: StateKey::user("cursor").unwrap(),
                    value: json!(42),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await
        .unwrap();
    state
        .apply(
            &context,
            StateMutation {
                scope,
                operations: vec![StateOperation::Set {
                    key: StateKey::user("discarded").unwrap(),
                    value: json!("must not cross"),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await
        .unwrap();
    let node = spec(
        Operation::ContinueAsNew,
        json!({
            "event": {"page": 2},
            "carryState": ["cursor"]
        }),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let outcome = factory(node)()
        .run(
            &context,
            input,
            &NodeRuntime::with_ports(RuntimePorts {
                state: Some(state),
                ..RuntimePorts::default()
            }),
        )
        .await
        .unwrap();
    let RunOutcome::ContinueAsNew(request) = outcome else {
        panic!("continue_as_new must not become an ordinary completion");
    };
    assert_eq!(request.variables, json!({"cursor": 42}));
    assert_eq!(request.event, json!({"page": 2}));
}

#[test]
fn control_helpers_resolve_scopes_and_targets_deterministically() {
    // Arrange
    let context = context();

    // Act
    let scope = workflow_scope(&context).expect("workflow scope");
    let same_workflow = target_execution(&context, &json!({"workflow": "control-test"}))
        .expect("same workflow target");
    let explicit = target_execution(&context, &json!({"executionId": "other", "runId": "run-2"}))
        .expect("explicit target");
    let missing_target = target_execution(&context, &json!({"workflow": "other"}));
    let request_id = stable_request_id(&context, "signal", &json!({"value": 1}));
    let same_request_id = stable_request_id(&context, "signal", &json!({"value": 1}));
    let core = core_error(CoreError::ExecutionNotFound);
    let control = control_error("invalid control");

    // Assert
    assert!(matches!(scope, StateScope::Workflow(_)));
    assert_eq!(same_workflow, context.execution.execution);
    assert_eq!(explicit.execution_id.as_ref(), "other");
    assert!(matches!(
        missing_target,
        Err(CoreError::UnsupportedTarget { .. })
    ));
    assert_eq!(request_id, same_request_id);
    assert!(matches!(core, Error::Failed(message) if message.contains("execution not found")));
    assert!(matches!(control, Error::Failed(message) if message == "invalid control"));
}

#[tokio::test]
async fn promise_create_resolve_and_await_cover_terminal_promise_paths() {
    let context = context();
    let promises = VolatilePromiseStore::new();
    let promise_ref = PromiseRef::new(context.execution.execution.clone(), "approval")
        .expect("promise reference");
    let (_, token) = promises
        .create(&context, promise_ref, None)
        .await
        .expect("pre-create promise");
    let raw_token = token.expect("raw token").as_str().to_owned();
    let runtime = NodeRuntime::with_ports(RuntimePorts {
        promises: Some(promises),
        ..RuntimePorts::default()
    });
    let create = spec(
        Operation::Promise,
        json!({"mode": "create", "name": "approval"}),
    );
    let create_input = ResolvedInput {
        node: Arc::new(create.clone()),
        values: create.input.clone(),
        ..ResolvedInput::default()
    };
    let RunOutcome::Complete(created) = factory(create)()
        .run(&context, create_input, &runtime)
        .await
        .expect("create promise")
    else {
        panic!("promise creation must complete");
    };
    assert!(created.values["tokenDigest"].as_str().is_some());
    let resolve = spec(
        Operation::Promise,
        json!({"mode": "resolve", "token": raw_token, "value": {"approved": true}}),
    );
    let resolve_input = ResolvedInput {
        node: Arc::new(resolve.clone()),
        values: resolve.input.clone(),
        ..ResolvedInput::default()
    };
    let resolved = factory(resolve)()
        .run(&context, resolve_input, &runtime)
        .await
        .expect("resolve promise");
    assert!(matches!(resolved, RunOutcome::Complete(_)));
    let await_node = spec(
        Operation::Promise,
        json!({"mode": "await", "name": "approval"}),
    );
    let await_input = ResolvedInput {
        node: Arc::new(await_node.clone()),
        values: await_node.input.clone(),
        ..ResolvedInput::default()
    };
    let awaited = factory(await_node)()
        .run(&context, await_input, &runtime)
        .await
        .expect("await resolved promise");
    assert!(matches!(awaited, RunOutcome::Complete(_)));
}

#[tokio::test]
async fn external_promise_resolution_is_single_assignment_under_concurrency() {
    let context = context();
    let promises = VolatilePromiseStore::new();
    let promise =
        PromiseRef::new(context.execution.execution.clone(), "approval").expect("promise");
    let (_, token) = promises
        .create(&context, promise, None)
        .await
        .expect("create");
    let token = token.expect("token");

    let (first, second) = tokio::join!(
        promises.resolve_external(&context, &token, json!({"approved": true})),
        promises.resolve_external(&context, &token, json!({"approved": false})),
    );
    let receipts = [
        first.expect("first settlement"),
        second.expect("second settlement"),
    ];

    assert_eq!(
        receipts.iter().filter(|receipt| !receipt.duplicate).count(),
        1
    );
    assert_eq!(
        receipts.iter().filter(|receipt| receipt.duplicate).count(),
        1
    );
    assert_eq!(
        PromiseToken::parse("A".repeat(64)),
        Err(CoreError::PromiseUnauthorized)
    );
}

#[tokio::test]
async fn for_each_collects_and_fail_fast_reports_inline_body_errors() {
    let context = context();
    let base: Arc<dyn Registry> = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let mocks = HashMap::from([(
        "mapping".into(),
        JsonMap::from_iter([("error".into(), json!("body failed"))]),
    )]);
    let registry = VolatileRegistry::new(Some(base), mocks);
    let state = VolatileStateStore::new();
    let runtime = NodeRuntime {
        ports: RuntimePorts {
            state: Some(state),
            ..RuntimePorts::default()
        },
        registry: Some(registry),
        ..NodeRuntime::default()
    };
    for mode in ["collect", "fail_fast"] {
        let mut mode_context = context.clone();
        mode_context.execution.invocation_id = format!("for-each-{mode}");
        let node = spec(
            Operation::ForEach,
            json!({
                "items": [1], "as": "value", "maxConcurrency": 1,
                "onError": mode,
                "body": [{"id": "mapping", "operation": "MAPPING", "input":{"value":"@item.value"}}]
            }),
        );
        let input = ResolvedInput {
            node: Arc::new(node.clone()),
            values: node.input.clone(),
            ..ResolvedInput::default()
        };
        let result = factory(node)().run(&mode_context, input, &runtime).await;
        if mode == "collect" {
            let RunOutcome::Complete(output) = result.expect("collect") else {
                panic!("collect must complete");
            };
            assert_eq!(output.values["failed"][0]["index"], json!(0));
        } else {
            assert!(result.is_err());
        }
    }
}

#[tokio::test]
async fn control_nodes_cover_missing_ports_combinators_and_terminal_task_output() {
    let context = context();

    let signal = spec(
        Operation::Signal,
        json!({
            "target": {"execution_id": "other", "run_id": "run-1"},
            "name": "refresh",
            "payload": {"ok": true}
        }),
    );
    let signal_input = ResolvedInput {
        node: Arc::new(signal.clone()),
        values: signal.input.clone(),
        ..ResolvedInput::default()
    };
    assert!(
        factory(signal)()
            .run(&context, signal_input, &NodeRuntime::default())
            .await
            .is_err()
    );

    let lock = spec(
        Operation::Lock,
        json!({"key": "account", "mode": "release"}),
    );
    let lock_input = ResolvedInput {
        node: Arc::new(lock.clone()),
        values: lock.input.clone(),
        ..ResolvedInput::default()
    };
    let lock_error = factory(lock)()
        .run(
            &context,
            lock_input,
            &NodeRuntime::with_ports(RuntimePorts {
                lock: Some(VolatileLockPort::new(VolatileJobQueue::new(4))),
                ..RuntimePorts::default()
            }),
        )
        .await
        .expect_err("release needs its fencing token");
    assert!(lock_error.to_string().contains("<redacted>"));

    let combinator = spec(
        Operation::Promise,
        json!({"mode": "await", "combinator": "all", "of": ["approval"]}),
    );
    let combinator_input = ResolvedInput {
        node: Arc::new(combinator.clone()),
        values: combinator.input.clone(),
        ..ResolvedInput::default()
    };
    let pending = factory(combinator)()
        .run(
            &context,
            combinator_input,
            &NodeRuntime::with_ports(RuntimePorts {
                promises: Some(VolatilePromiseStore::new()),
                ..RuntimePorts::default()
            }),
        )
        .await
        .expect("pending composition");
    assert!(matches!(
        pending,
        RunOutcome::Suspend(SuspendRequest::PromiseComposition { .. })
    ));

    let for_each = spec(
        Operation::ForEach,
        json!({
            "items": [1],
            "as": "item",
            "maxConcurrency": 1,
            "body": []
        }),
    );
    let for_each_input = ResolvedInput {
        node: Arc::new(for_each.clone()),
        values: for_each.input.clone(),
        ..ResolvedInput::default()
    };
    assert!(
        factory(for_each)()
            .run(&context, for_each_input, &NodeRuntime::default())
            .await
            .is_err()
    );

    let continue_as_new = spec(
        Operation::ContinueAsNew,
        json!({"event": {}, "carryState": ["cursor"]}),
    );
    let continue_input = ResolvedInput {
        node: Arc::new(continue_as_new.clone()),
        values: continue_as_new.input.clone(),
        ..ResolvedInput::default()
    };
    assert!(
        factory(continue_as_new)()
            .run(&context, continue_input, &NodeRuntime::default())
            .await
            .is_err()
    );

    let rejected_tasks = VolatileHumanTaskStore::new();
    run_human_task(&context, rejected_tasks.clone()).await;
    rejected_tasks
        .reject_task(
            &context,
            &context.execution.execution,
            "approve-refund",
            HumanTaskCompletion {
                input: json!({"approved": false}),
                reason: Some("not enough evidence".into()),
                ..Default::default()
            },
        )
        .await
        .expect("reject task");
    let rejected = run_human_task(&context, rejected_tasks).await;
    assert!(
        matches!(rejected, RunOutcome::Complete(output) if output.values["reason"] == "not enough evidence")
    );

    let cancelled_tasks = VolatileHumanTaskStore::new();
    run_human_task(&context, cancelled_tasks.clone()).await;
    cancelled_tasks
        .cancel_task(
            &context,
            &context.execution.execution,
            "approve-refund",
            "withdrawn",
        )
        .await
        .expect("cancel task");
    let cancelled = run_human_task(&context, cancelled_tasks).await;
    assert!(
        matches!(cancelled, RunOutcome::Complete(output) if output.values["reason"] == "withdrawn")
    );
}

#[tokio::test]
async fn control_nodes_expose_specs_and_complete_resolved_compositions() {
    let context = context();
    let signal = spec(
        Operation::Signal,
        json!({
            "target": {"execution_id": "other", "run_id": "run-1"},
            "signal": "refresh"
        }),
    );
    let signal_input = ResolvedInput {
        node: Arc::new(signal.clone()),
        values: signal.input.clone(),
        ..ResolvedInput::default()
    };
    let signal_node = factory(signal)();
    assert_eq!(signal_node.spec().id, "control");
    assert!(signal_node.validate().is_ok());
    let signal_error = signal_node
        .run(&context, signal_input, &NodeRuntime::default())
        .await
        .expect_err("signal port is required");
    assert!(signal_error.to_string().contains("<redacted>"));

    let promise =
        PromiseRef::new(context.execution.execution.clone(), "approval").expect("promise");
    let composition = PromiseCombinator::All(vec![PromiseCombinator::Promise(promise)]);
    let mut resolved = PromiseComposition::new(composition, chrono::Utc::now());
    resolved.outcome = CombinatorOutcome::Resolved {
        values: Vec::new(),
        decided_by: Vec::new(),
    };
    let promises = VolatilePromiseStore::new();
    promises.set_composition_outcome(resolved);
    let node = spec(
        Operation::Promise,
        json!({"mode": "await", "combinator": "all", "of": ["approval"]}),
    );
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let output = factory(node)()
        .run(
            &context,
            input,
            &NodeRuntime::with_ports(RuntimePorts {
                promises: Some(promises),
                ..RuntimePorts::default()
            }),
        )
        .await
        .expect("resolved composition");
    assert!(matches!(output, RunOutcome::Complete(output) if output.values["resolved"] == true));
}

#[tokio::test]
async fn signal_and_try_control_nodes_return_their_durable_outcomes() {
    let context = context();
    let signal = spec(
        Operation::Signal,
        json!({
            "target": {"workflow": "control-test"},
            "signal": "refresh",
            "payload": {"force": true}
        }),
    );
    let signal_input = ResolvedInput {
        node: Arc::new(signal.clone()),
        values: signal.input.clone(),
        ..ResolvedInput::default()
    };
    let signal_outcome = factory(signal)()
        .run(
            &context,
            signal_input,
            &NodeRuntime::with_ports(RuntimePorts {
                control: Some(Arc::new(SignalProbe)),
                ..RuntimePorts::default()
            }),
        )
        .await
        .expect("signal control");

    let try_node = spec(
        Operation::Try,
        json!({
            "body": [{"id": "step", "operation": "MAPPING"}],
            "compensate": []
        }),
    );
    let try_input = ResolvedInput {
        node: Arc::new(try_node.clone()),
        values: try_node.input.clone(),
        ..ResolvedInput::default()
    };
    let try_outcome = factory(try_node)()
        .run(&context, try_input, &NodeRuntime::default())
        .await
        .expect("try control");

    assert!(matches!(
        signal_outcome,
        RunOutcome::Complete(output)
            if output.values["delivered"] == true
                && output.values["sequence"] == 7
    ));
    assert!(
        matches!(try_outcome, RunOutcome::Control(ControlRequest::StartTry { control_id, body, .. }) if control_id.starts_with("control:sha256:") && body.len() == 1)
    );
}

#[test]
fn control_validation_and_target_edges_are_explicit() {
    let valid = factory(spec(
        Operation::Promise,
        json!({"mode": "await", "name": "p"}),
    ))();
    assert!(valid.validate().is_ok());
    let invalid = factory(spec(Operation::Mapping, json!({})))();
    assert!(invalid.validate().is_err());
    let context = context();
    assert!(matches!(
        target_execution(&context, &json!({})),
        Err(CoreError::UnsupportedTarget { .. })
    ));
    assert!(matches!(
        target_execution(&context, &json!({"executionId": "other"})),
        Err(CoreError::UnsupportedTarget { .. })
    ));
    let mut no_workflow = context;
    no_workflow.execution.workflow_id.clear();
    assert!(matches!(
        workflow_scope(&no_workflow),
        Ok(StateScope::Workflow(_))
    ));
}

async fn completed_output(operation: Operation, input: Value) -> JsonMap {
    let node = spec(operation, input);
    let resolved = ResolvedInput {
        node: Arc::new(node.clone()),
        values: node.input.clone(),
        ..ResolvedInput::default()
    };
    let RunOutcome::Complete(output) = factory(node)()
        .run(&context(), resolved, &NodeRuntime::default())
        .await
        .expect("control node")
    else {
        panic!("the control node must complete");
    };
    output.values
}

#[tokio::test]
async fn control_outputs_use_only_the_fields_their_schema_declares() {
    // Arrange
    let nodes = [
        (
            Operation::Match,
            json!({"selector": "gold", "cases": [{"id": "gold", "equals": "gold", "branch": "vip"}]}),
        ),
        (
            Operation::PublishEvent,
            json!({"destination": "orders", "type": "order.paid", "payload": {"id": 1}}),
        ),
    ];

    for (operation, input) in nodes {
        // Act
        let output = completed_output(operation.clone(), input).await;

        // Assert
        let descriptor = BuiltinOperators::with_builtins()
            .expect("built-in registry")
            .descriptor_for(&operation.to_string())
            .expect("built-in descriptor");
        let declared = descriptor.output_schema["properties"]
            .as_object()
            .expect("declared fields");
        for field in output.keys() {
            assert!(declared.contains_key(field), "{operation}: {field}");
        }
    }
}

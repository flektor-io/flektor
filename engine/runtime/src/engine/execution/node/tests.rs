use crate::contracts::ports::{IdGenerator, OperatorDescriptor, OperatorRegistration};
use crate::domain::context::{
    DefinitionHash, ExecutionContext, InvocationId, NodeContext, TransitionId,
};
use crate::domain::error::CoreError;
use crate::domain::node::{HookMoment, OnRepeatLimit, RunOutcome, SubscriptionKind, WakeReason};
use crate::domain::state::{
    ExecutionView, ExpressionFunctionMemoEntry, FEATURE_DECISION_CATALOG_DIGEST,
    FeatureDecisionSnapshot, Job, JobKind, STATE_LIFECYCLE_FAILED_NODE,
    STATE_LIFECYCLE_OUTCOME_STATUS, STATE_LIFECYCLE_TERMINAL_ERROR, StateMapExt,
};
use crate::domain::workflow::{EdgeOutcome, NodeStatus, SchemaMode, SkipReason, WorkflowStatus};
use crate::engine::execution::node::{
    RunAttempt, RunJob, WakeTransitionInput, human_task_event_kind, lifecycle_outcome_value,
    normalize_timer_wake_reason, repeat_limit_failure_behavior, run_outcome_parts, wake_error,
    wake_output, wake_result,
};
use crate::execute::retry::{AttemptResult, FailureResolution};
use crate::execute::{execute_with_resilience_resolving, lookup_factory};
use crate::kernel::TxnOutcome;
#[cfg(feature = "metrics")]
use std::collections::BTreeSet;
use std::panic::catch_unwind as PanicCatchUnwind;
use std::sync::PoisonError as SyncPoisonError;
#[cfg(feature = "metrics")]
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::time::Instant as TimeInstant;

use crate::application::operators::BuiltinOperators;
use crate::contracts::ports::ExecutionJournalStore;
use crate::contracts::ports::{
    CacheProvider, ControlReceiptClaimOutcome, ControlReceiptClaimRequest, ControlReceiptIdentity,
    Error, ExpressionFunctionConnectorKey, ExpressionFunctionInvocation, ExpressionFunctionPort,
    ExpressionFunctionResult, FlowControlAdmission, FlowControlAdmissionRequest, FlowControlLease,
    FlowControlStorePort, HumanTaskPort, JobConsumer, NodeFactory, NodeOperator, NodeRuntime,
    TelemetrySpanSink,
};
#[cfg(feature = "metrics")]
use crate::contracts::ports::{LogRecord, LogSink, RuntimeEvent, RuntimeEventSink};
use crate::contracts::ports::{OperatorRegistry, Registry, RuntimePorts};
#[cfg(feature = "metrics")]
use crate::contracts::telemetry::MetricCatalog;
use crate::contracts::telemetry::TelemetrySpan;
use crate::domain::context::ControlReceiptContext;
use crate::domain::context::ExecutionRef;
use crate::domain::context::ProductScope;
use crate::domain::error::FailureBehavior;
use crate::domain::error::{ErrorCode, NodeFailure};
use crate::domain::node::ResolvedInput;
use crate::domain::node::{
    Breakpoint, BreakpointMode, CacheErrorPolicy, CachePolicy, ContinueAsNew, ControlRequest,
    DebounceControl, FlowControl, LifecycleHooks, NodeDefinition, NodePolicies, Operation, Output,
    Precondition, SuspendRequest,
};
use crate::domain::state::{
    AttemptRecord, ControlStepPhase, ControlWake, HumanTaskCompletion, NodeCacheResult,
};
use crate::domain::state::{JobNodeRef, NORMALIZED_SCHEMA_VERSION, WakePayload};
use crate::domain::state::{StateMutation, StateScope};
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::EventKind;
use crate::domain::workflow::{AttemptStatus, Edge, Endpoint, SuspensionCause};
use crate::domain::workflow::{Workflow, WorkflowDocument, WorkflowFunction};
use crate::engine::{Engine, Options, StartOptions};
#[cfg(feature = "metrics")]
use crate::local::Runner;
use crate::local::fault_injection::{FaultBarrier, FaultInjector};
use crate::local::volatile::{
    VolatileClock, VolatileEventBus, VolatileExecutionStore, VolatileHumanTaskStore,
    VolatileJobQueue, VolatileRegistry, VolatileScheduler,
};
use crate::operator_fixtures::OperatorFixtures;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::HashMap;
#[cfg(feature = "metrics")]
use std::env;
#[cfg(feature = "metrics")]
use std::fs;
use std::future::pending;
use std::mem::size_of_val;
#[cfg(feature = "metrics")]
use std::path::Path;
use std::slice;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct AllowExpressionFunctionPort {
    batches: Mutex<Vec<Vec<ExpressionFunctionInvocation>>>,
}

#[async_trait::async_trait]
impl ExpressionFunctionPort for AllowExpressionFunctionPort {
    async fn resolve_batch(
        &self,
        _context: &NodeContext,
        calls: &[ExpressionFunctionInvocation],
    ) -> Result<Vec<ExpressionFunctionResult>, CoreError> {
        self.batches
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .push(calls.to_vec());
        Ok(calls
            .iter()
            .map(|call| ExpressionFunctionResult {
                call_key: call.call_key.clone(),
                value: Some(Value::Bool(true)),
                error_code: None,
            })
            .collect())
    }

    fn supports(&self, function: &WorkflowFunction) -> bool {
        function.name == "app.is_allowed" && function.version == "1" && function.args == 0
    }
}

#[cfg(feature = "metrics")]
#[path = "tests/observability_reference.rs"]
mod observability_reference;
#[cfg(feature = "metrics")]
use observability_reference::ReferenceWorkflow;

#[derive(Clone)]
struct OutcomeRegistry {
    base: Arc<dyn Registry>,
    outcome: RunOutcome,
    failure: Option<String>,
}

impl OperatorRegistry for OutcomeRegistry {
    fn register_task(&self, registration: OperatorRegistration) -> Result<(), CoreError> {
        self.base.as_operator_registry().register_task(registration)
    }

    fn contains_kind(&self, kind: &str) -> bool {
        self.base.as_operator_registry().contains_kind(kind)
    }

    fn descriptor_for(&self, kind: &str) -> Option<Arc<OperatorDescriptor>> {
        self.base.as_operator_registry().descriptor_for(kind)
    }

    fn list_task_descriptors(&self) -> Vec<OperatorDescriptor> {
        self.base.as_operator_registry().list_task_descriptors()
    }
}

impl Registry for OutcomeRegistry {
    fn register(&self, kind: &str, factory: NodeFactory) -> Result<(), CoreError> {
        self.base.register(kind, factory)
    }

    fn lookup(&self, kind: &str) -> Option<NodeFactory> {
        self.base.lookup(kind)?;
        let outcome = self.outcome.clone();
        let failure = self.failure.clone();
        Some(Arc::new(move || {
            Box::new(OutcomeNode {
                spec: NodeDefinition::default(),
                outcome: outcome.clone(),
                failure: failure.clone(),
            }) as Box<dyn NodeOperator>
        }))
    }

    fn as_operator_registry(&self) -> &dyn OperatorRegistry {
        self
    }
}

struct OutcomeNode {
    spec: NodeDefinition,
    outcome: RunOutcome,
    failure: Option<String>,
}

struct NodeDebouncePort {
    execution: Mutex<Option<ExecutionRef>>,
}

struct RecordingSpanSink(Arc<Mutex<Vec<TelemetrySpan>>>);

#[async_trait::async_trait]
impl TelemetrySpanSink for RecordingSpanSink {
    async fn emit(&self, span: TelemetrySpan) -> Result<(), CoreError> {
        self.0.lock().expect("span lock").push(span);
        Ok(())
    }
}

struct FailingSpanSink;

#[async_trait::async_trait]
impl TelemetrySpanSink for FailingSpanSink {
    async fn emit(&self, _span: TelemetrySpan) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "span sink failed".into(),
        })
    }
}

struct PendingSpanSink;

#[cfg(feature = "metrics")]
struct RecordingEventSink(Arc<Mutex<Vec<RuntimeEvent>>>);

#[cfg(feature = "metrics")]
struct RecordingLogSink(Arc<Mutex<Vec<LogRecord>>>);

/// Evictions of the process-wide caches depend on what other tests cached before.
#[cfg(feature = "metrics")]
const SHARED_CACHE_EVICTIONS: [&str; 2] = [
    "flektor_validation_cache_evictions_total",
    "flektor_workflow_compiler_evictions_total",
];

#[cfg(feature = "metrics")]
#[derive(Default)]
struct SnapshotRecorder(Mutex<Vec<Value>>);

#[cfg(feature = "metrics")]
impl SnapshotRecorder {
    fn record(&self, kind: &str, key: &metrics::Key) {
        let mut labels = key
            .labels()
            .map(|label| (label.key().to_owned(), label.value().to_owned()))
            .collect::<Vec<_>>();
        labels.sort_unstable();
        self.0.lock().expect("metrics snapshot lock").push(json!({
            "kind": kind,
            "name": key.name(),
            "labels": labels,
        }));
    }

    fn emissions(&self) -> Vec<Value> {
        let mut metrics = self.0.lock().expect("metrics snapshot lock").clone();
        metrics.sort_by_key(Value::to_string);
        metrics.dedup();
        metrics
    }

    fn snapshot(&self) -> Vec<Value> {
        let mut metrics = self
            .emissions()
            .iter()
            .filter(|metric| {
                !metric["name"]
                    .as_str()
                    .is_some_and(|name| SHARED_CACHE_EVICTIONS.contains(&name))
            })
            .map(|metric| {
                json!({
                    "kind": metric["kind"],
                    "name": metric["name"],
                    "labelKeys": metric["labels"].as_array().expect("metric labels")
                        .iter().map(|label| label[0].clone()).collect::<Vec<_>>(),
                })
            })
            .collect::<Vec<_>>();
        metrics.sort_by_key(Value::to_string);
        metrics.dedup();
        metrics
    }
}

#[cfg(feature = "metrics")]
impl metrics::Recorder for SnapshotRecorder {
    fn describe_counter(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn register_counter(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Counter {
        self.record("counter", key);
        metrics::Counter::noop()
    }

    fn register_gauge(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Gauge {
        self.record("gauge", key);
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        self.record("histogram", key);
        metrics::Histogram::noop()
    }
}

#[async_trait::async_trait]
impl TelemetrySpanSink for PendingSpanSink {
    async fn emit(&self, _span: TelemetrySpan) -> Result<(), CoreError> {
        pending().await
    }
}

#[cfg(feature = "metrics")]
#[async_trait::async_trait]
impl RuntimeEventSink for RecordingEventSink {
    async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        self.0.lock().expect("runtime event lock").push(event);
        Ok(())
    }
}

#[cfg(feature = "metrics")]
#[async_trait::async_trait]
impl LogSink for RecordingLogSink {
    async fn emit(&self, _context: &NodeContext, record: LogRecord) -> Result<(), CoreError> {
        self.0.lock().expect("log record lock").push(record);
        Ok(())
    }
}

#[async_trait::async_trait]
impl FlowControlStorePort for NodeDebouncePort {
    async fn admit(
        &self,
        _context: &NodeContext,
        request: FlowControlAdmissionRequest,
    ) -> Result<FlowControlAdmission, CoreError> {
        *self.execution.lock().expect("flow-control execution") = Some(request.execution);
        Ok(FlowControlAdmission::Deferred {
            token: "node-debounce".into(),
            due_at: request.now + chrono::Duration::seconds(1),
            payload: request.payload.expect("debounce payload"),
            execution: self
                .execution
                .lock()
                .expect("flow-control execution")
                .clone(),
        })
    }

    async fn release(
        &self,
        _context: &NodeContext,
        _lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn confirm(
        &self,
        _context: &NodeContext,
        _lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn release_execution(
        &self,
        _context: &NodeContext,
        _execution: ExecutionRef,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn flush_debounce(
        &self,
        _context: &NodeContext,
        token: &str,
        _now: DateTime<Utc>,
    ) -> Result<Option<FlowControlAdmission>, CoreError> {
        assert_eq!(token, "node-debounce");
        let execution = self
            .execution
            .lock()
            .expect("flow-control execution")
            .clone()
            .expect("deferred execution");
        Ok(Some(FlowControlAdmission::Granted {
            lease: FlowControlLease {
                lease_id: "node-debounce-lease".into(),
                execution,
                scope_key: "node-debounce".into(),
                release_on_terminal: false,
                previous: None,
                idempotency_key: None,
            },
            replaced: None,
            payload: Some(json!({"latest": true})),
        }))
    }
}

#[async_trait::async_trait]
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
        if let Some(failure) = &self.failure {
            return Err(Error::Message(failure.clone()));
        }
        Ok(self.outcome.clone())
    }
}

#[test]
fn human_task_wake_states_map_to_their_runtime_events() {
    // Arrange
    let states = [
        ("completed", EventKind::HumanTaskCompleted),
        ("rejected", EventKind::HumanTaskRejected),
        ("expired", EventKind::HumanTaskExpired),
        ("cancelled", EventKind::HumanTaskCancelled),
    ];

    // Act
    let events = states
        .iter()
        .map(|(state, _)| {
            human_task_event_kind(
                &WakeReason::HumanTask,
                &JsonMap::from_iter([("state".into(), json!(state))]),
            )
        })
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(
        events,
        states
            .iter()
            .map(|(_, event)| Some(*event))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        human_task_event_kind(&WakeReason::Event, &JsonMap::new()),
        None
    );
    assert_eq!(
        human_task_event_kind(
            &WakeReason::HumanTask,
            &JsonMap::from_iter([("state".into(), json!("unknown"))]),
        ),
        None
    );
}

#[test]
fn wake_outputs_preserve_reason_specific_payload_shapes() {
    // Arrange
    let control_output = JsonMap::from_iter([("value".into(), json!(true))]);
    let event_payload = WakePayload {
        event_name: Some("order.created".into()),
        correlation_digest: Some("digest".into()),
        event: JsonMap::from_iter([("id".into(), json!(7))]),
        ..WakePayload::default()
    };
    let promise_payload = WakePayload {
        promise_value: Some(json!(42)),
        ..WakePayload::default()
    };
    let human_task_payload = WakePayload {
        event: JsonMap::from_iter([("state".into(), json!("completed"))]),
        ..WakePayload::default()
    };

    // Act
    let control = wake_output(
        &WakeReason::Event,
        &WakePayload {
            control_output: Some(control_output.clone()),
            ..WakePayload::default()
        },
    );
    let timer = wake_output(&WakeReason::Timer, &WakePayload::default());
    let event = wake_output(&WakeReason::Event, &event_payload);
    let promise = wake_output(&WakeReason::Promise, &promise_payload);
    let timeout = wake_output(&WakeReason::Timeout, &WakePayload::default());
    let lock = wake_output(&WakeReason::Lock, &WakePayload::default());
    let human_task = wake_output(&WakeReason::HumanTask, &human_task_payload);

    // Assert
    assert_eq!(control, control_output);
    assert_eq!(timer["woken"], true);
    assert_eq!(timer["reason"], "timer");
    assert_eq!(event["matched"], true);
    assert_eq!(event["event"], json!({"id": 7}));
    assert_eq!(event["eventName"], "order.created");
    assert_eq!(event["correlationDigest"], "digest");
    assert_eq!(promise["value"], 42);
    assert!(timeout.is_empty());
    assert!(lock.is_empty());
    assert_eq!(human_task["reason"], "human_task");
    assert_eq!(human_task["state"], "completed");
}

#[test]
fn a_callback_wait_returns_the_payload_it_received() {
    // Arrange
    let received = WakePayload {
        promise_value: Some(json!({"approved": true})),
        ..WakePayload::default()
    };

    // Act
    let (output, error) = wake_result(&Operation::WaitCallback, &WakeReason::Promise, &received);

    // Assert
    assert_eq!(
        Value::Object(output),
        json!({"payload": {"approved": true}})
    );
    assert_eq!(error, None);
}

#[test]
fn wake_errors_distinguish_control_timeout_promise_and_non_error_reasons() {
    // Arrange
    let promise_error = WakePayload {
        promise_error: Some(json!({"message": "promise failed"})),
        ..WakePayload::default()
    };
    let control_error = WakePayload {
        control_error: Some("control failed".into()),
        ..WakePayload::default()
    };
    let node_timeout_payload = WakePayload {
        event: JsonMap::from_iter([("nodeTimeout".into(), json!(true))]),
        ..WakePayload::default()
    };

    // Act
    let control = wake_error(&WakeReason::Event, &control_error);
    let timeout = wake_error(&WakeReason::Timeout, &WakePayload::default());
    let node_timeout = wake_error(&WakeReason::Timeout, &node_timeout_payload);
    let promise = wake_error(&WakeReason::Promise, &promise_error);
    let lock = wake_error(&WakeReason::Lock, &WakePayload::default());
    let event = wake_error(&WakeReason::Event, &WakePayload::default());

    // Assert
    assert_eq!(control.as_deref(), Some("control failed"));
    assert_eq!(timeout.as_deref(), Some("wait timed out"));
    assert_eq!(node_timeout.as_deref(), Some("node timed out"));
    assert_eq!(promise.as_deref(), Some("promise failed"));
    assert_eq!(lock, None);
    assert_eq!(event, None);
}

#[test]
fn timer_wakes_marked_as_timeouts_become_timeout_reasons() {
    let node_timeout = normalize_timer_wake_reason(
        WakeReason::Timer,
        &WakePayload {
            event: JsonMap::from_iter([("nodeTimeout".into(), json!(true))]),
            ..WakePayload::default()
        },
    );
    let event_timeout = normalize_timer_wake_reason(
        WakeReason::Timer,
        &WakePayload {
            event: JsonMap::from_iter([("eventTimeout".into(), json!(true))]),
            ..WakePayload::default()
        },
    );
    let ordinary_timer = normalize_timer_wake_reason(WakeReason::Timer, &WakePayload::default());

    assert_eq!(node_timeout, WakeReason::Timeout);
    assert_eq!(event_timeout, WakeReason::Timeout);
    assert_eq!(ordinary_timer, WakeReason::Timer);
}

#[test]
fn run_outcome_parts_preserve_outputs_variables_extensions_and_state_mutations() {
    // Arrange
    let mut output = Output::default();
    output.values.insert("answer".into(), json!(42));
    output.variables.set.insert("region".into(), json!("ar"));
    let state_mutation = StateMutation {
        scope: StateScope::Execution(ExecutionRef::new("execution", "run").unwrap()),
        operations: Vec::new(),
        fencing_token: None,
    };

    // Act
    let complete = run_outcome_parts(RunOutcome::Complete(output.clone()));
    let complete_with_state = run_outcome_parts(RunOutcome::CompleteWithState {
        output,
        state_mutation,
    });
    let suspended = run_outcome_parts(RunOutcome::Suspend(SuspendRequest::Timer {
        duration: Duration::from_secs(1),
    }));

    // Assert
    assert_eq!(complete.output["answer"], 42);
    assert_eq!(complete.variables.set["region"], "ar");
    assert!(complete.state_mutation.is_none());
    assert!(complete_with_state.state_mutation.is_some());
    assert!(suspended.output.is_empty());
    assert!(suspended.variables.set.is_empty());
    assert!(suspended.state_mutation.is_none());
}

#[test]
fn repeat_limit_failure_behavior_matches_the_requested_policy() {
    // Arrange

    // Act
    let fail = repeat_limit_failure_behavior(OnRepeatLimit::Fail);
    let pause = repeat_limit_failure_behavior(OnRepeatLimit::Pause);

    // Assert
    assert!(matches!(fail, FailureBehavior::Fail));
    assert!(matches!(
        pause,
        FailureBehavior::Pause { reason }
            if reason == "repeat limit exhausted"
    ));
}

#[test]
fn unreachable_outcome_guards_are_explicitly_exercised() {
    // Arrange
    let control = RunOutcome::Control(ControlRequest::StartTry {
        control_id: "try".into(),
        parent_node: "parent".into(),
        body: Vec::new(),
        compensate: Vec::new(),
        finally: Vec::new(),
    });
    let continue_as_new = RunOutcome::ContinueAsNew(ContinueAsNew {
        next_run_id: "next".into(),
        event: Value::Null,
        context: Value::Null,
        variables: Value::Null,
        metadata: Value::Null,
    });

    // Act
    let control_panicked = PanicCatchUnwind(|| run_outcome_parts(control)).is_err();
    let continue_panicked = PanicCatchUnwind(|| run_outcome_parts(continue_as_new)).is_err();
    let repeat_panicked =
        PanicCatchUnwind(|| repeat_limit_failure_behavior(OnRepeatLimit::Complete)).is_err();
    let wake_panicked =
        PanicCatchUnwind(|| wake_output(&WakeReason::Repeat, &WakePayload::default())).is_err();
    let missing_state = human_task_event_kind(&WakeReason::HumanTask, &JsonMap::new());
    let malformed_promise = wake_error(
        &WakeReason::Promise,
        &WakePayload {
            promise_error: Some(json!("not-an-error")),
            ..WakePayload::default()
        },
    );

    // Assert
    assert!(control_panicked);
    assert!(continue_panicked);
    assert!(repeat_panicked);
    assert!(wake_panicked);
    assert_eq!(missing_state, None);
    assert_eq!(malformed_promise, None);
}

#[test]
fn lifecycle_outcome_value_reports_terminal_state_failure_and_duration() {
    // Arrange
    let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": {
            "executionId": "outcome",
            "runId": "run-0"
        },
        "definition": {
            "api_version": "1.0.0",
            "workflow": {
                "id": "outcome",
                "event_schema": {
                    "type": "object"
                }
            },
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "failed",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {},
        "started_at": "2024-01-01T00:00:00Z",
        "workflow": {}
    }))
    .expect("outcome view");
    view.state
        .insert(STATE_LIFECYCLE_OUTCOME_STATUS.into(), json!("failed"));
    view.state
        .insert(STATE_LIFECYCLE_FAILED_NODE.into(), json!("mapping"));
    view.state.insert(
        STATE_LIFECYCLE_TERMINAL_ERROR.into(),
        json!({"message": "operator failed"}),
    );

    // Act
    let outcome = lifecycle_outcome_value(
        &view,
        DateTime::parse_from_rfc3339("2024-01-01T00:00:02Z")
            .expect("now")
            .with_timezone(&Utc),
    );

    // Assert
    assert_eq!(outcome["status"], "failed");
    assert_eq!(outcome["failed_node"], "mapping");
    assert_eq!(outcome["error"]["message"], "operator failed");
    assert_eq!(outcome["duration_ms"], 2_000);
    let mut running_view = view.clone();
    running_view.state.clear();
    running_view.started_at = None;
    running_view.status = WorkflowStatus::Running;
    assert_eq!(
        lifecycle_outcome_value(&running_view, Utc::now())["status"],
        "running"
    );
}

fn engine_with_ports_and_owner(
    queue: Arc<VolatileJobQueue>,
    ports: RuntimePorts,
    owner_id: &str,
) -> Engine {
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let base = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    Engine::new(Options {
        store,
        queue,
        registry: VolatileRegistry::new(Some(base), HashMap::new()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: owner_id.into(),
        planner: Default::default(),
    })
    .expect("engine")
}

fn engine_with_ports(queue: Arc<VolatileJobQueue>, ports: RuntimePorts) -> Engine {
    engine_with_ports_and_owner(queue, ports, "execution-tests")
}

fn engine_with_queue(queue: Arc<VolatileJobQueue>) -> Engine {
    engine_with_ports(queue, RuntimePorts::default())
}

#[tokio::test]
async fn expression_function_results_are_appended_after_the_node_start_event() {
    let queue = VolatileJobQueue::new(1);
    let engine = engine_with_queue(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "expression-function-journal".into(),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            input: json!({"values": {"answer": 42}})
                .as_object()
                .expect("mapping input")
                .clone(),
            ..NodeDefinition::default()
        }],
    );
    let context = NodeContext::new();
    let started = engine
        .start_view_with_options(
            &context,
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start workflow");
    let job = queue
        .receive_batch(&context, 1)
        .await
        .expect("receive node job")
        .remove(0)
        .job;
    let claim_context = NodeContext::new().with_execution(
        &job.execution,
        &job.invocation_id,
        &ExecutionContext {
            execution: job.execution.clone(),
            invocation_id: job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    engine
        .claim(&claim_context, &job)
        .await
        .expect("claim node job")
        .expect("job claim");
    let memo = ExpressionFunctionMemoEntry {
        call_key: "sha256:call-key".into(),
        name: "app.answer".into(),
        version: "1".into(),
        result: json!(42),
    };

    engine
        .persist_expression_function_results(&claim_context, &job, slice::from_ref(&memo))
        .await
        .expect("persist function results");
    let loaded = engine
        .load(&context, &started.execution)
        .await
        .expect("load execution")
        .expect("execution exists");
    let start = loaded
        .timeline
        .iter()
        .rposition(|entry| entry.kind == EventKind::NodeStarted && entry.node_id == "mapping")
        .expect("node start event");
    let recorded = loaded.timeline[start + 1..]
        .iter()
        .filter(|entry| {
            entry.kind == EventKind::ExpressionFunctionResultsRecorded && entry.node_id == "mapping"
        })
        .collect::<Vec<_>>();
    assert!(
        loaded.timeline[start]
            .expression_function_results
            .is_empty()
    );
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].expression_function_results, vec![memo.clone()]);
    assert_eq!(recorded[0].at, loaded.timeline[start].at);
    engine
        .persist_expression_function_results(&claim_context, &job, slice::from_ref(&memo))
        .await
        .expect("an identical memo is idempotent");
    let reloaded = engine
        .load(&context, &started.execution)
        .await
        .expect("reload execution")
        .expect("execution exists");
    assert_eq!(reloaded.timeline.len(), loaded.timeline.len());
}

#[tokio::test]
async fn async_expression_functions_resolve_initial_preconditions_and_journal_with_start() {
    let queue = VolatileJobQueue::new(4);
    let function_port = Arc::new(AllowExpressionFunctionPort {
        batches: Mutex::new(Vec::new()),
    });
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<ExpressionFunctionConnectorKey>(function_port.clone());
    let engine = engine_with_ports(queue.clone(), ports);
    assert!(
        engine
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .is_ok(),
        "engine retains the typed expression-function port"
    );
    assert!(
        engine
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .expect("expression-function port")
            .supports(&WorkflowFunction {
                name: "app.is_allowed".into(),
                version: "1".into(),
                args: 0,
                args_schema: None,
                result_schema: None,
            })
    );
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "expression-start-functions".into(),
            entry: vec!["source".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "source".into(),
            operation: Operation::Mapping,
            preconditions: vec![Precondition {
                condition: json!({"$call": {"fn": "app.is_allowed", "args": []}})
                    .as_object()
                    .expect("precondition")
                    .clone(),
                negate: false,
                id: Some("application-approval".into()),
            }],
            ..NodeDefinition::default()
        }],
    );
    document.functions.push(WorkflowFunction {
        name: "app.is_allowed".into(),
        version: "1".into(),
        args: 0,
        args_schema: None,
        result_schema: None,
    });

    let context = NodeContext::new();
    let started = engine
        .start_view_with_options(
            &context,
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap_or_else(|error| {
            let batches = function_port
                .batches
                .lock()
                .unwrap_or_else(SyncPoisonError::into_inner)
                .len();
            match error {
                CoreError::Message { message } => panic!("{message}; batches={batches}"),
                error => panic!("{error:?}; batches={batches}"),
            }
        });

    let workflow_started = started
        .timeline
        .iter()
        .find(|entry| entry.kind == EventKind::WorkflowStarted)
        .expect("workflow start event");
    assert_eq!(workflow_started.expression_function_results.len(), 1);
    assert_eq!(started.nodes["source"].status, NodeStatus::Running);
    assert_eq!(
        function_port
            .batches
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .len(),
        1
    );
    assert_eq!(queue.pending(), 1);
}

#[tokio::test]
async fn async_expression_functions_resolve_transition_conditions_and_replay_from_the_journal() {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let function_port = Arc::new(AllowExpressionFunctionPort {
        batches: Mutex::new(Vec::new()),
    });
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<ExpressionFunctionConnectorKey>(function_port.clone());
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: VolatileRegistry::new(
            Some(Arc::new(
                BuiltinOperators::with_builtins().expect("registry"),
            )),
            HashMap::new(),
        ),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "expression-transition-functions".into(),
        planner: Default::default(),
    })
    .expect("engine");
    assert!(
        engine
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .is_ok(),
        "engine retains the typed expression-function port"
    );
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "expression-transition-functions".into(),
            entry: vec!["source".into()],
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "source".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "next".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );
    document.functions.push(WorkflowFunction {
        name: "app.is_allowed".into(),
        version: "1".into(),
        args: 0,
        args_schema: None,
        result_schema: None,
    });
    document.edges.push(Edge {
        from: Endpoint::node("source"),
        to: Endpoint::node("next"),
        on: None,
        when: Some(
            json!({"$call": {"fn": "app.is_allowed", "args": []}})
                .as_object()
                .expect("edge condition")
                .clone(),
        ),
        error: None,
    });
    let context = NodeContext::new();
    let started = engine
        .start_view_with_options(
            &context,
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start workflow");
    let job = queue
        .receive_batch(&context, 1)
        .await
        .expect("receive source job")
        .remove(0)
        .job;

    engine
        .handle_run(&context, job)
        .await
        .unwrap_or_else(|error| {
            let batches = function_port
                .batches
                .lock()
                .unwrap_or_else(SyncPoisonError::into_inner)
                .len();
            match error {
                CoreError::Message { message } => panic!("{message}; batches={batches}"),
                error => panic!("{error:?}; batches={batches}"),
            }
        });

    let completed = store
        .load(&context, &started.execution)
        .await
        .expect("load execution")
        .expect("execution exists");
    let source_finished = completed
        .timeline
        .iter()
        .rev()
        .find(|entry| entry.kind == EventKind::NodeFinished && entry.node_id == "source")
        .expect("source completion event");
    assert_eq!(source_finished.expression_function_results.len(), 1);
    assert_eq!(
        source_finished.expression_function_results[0].name,
        "app.is_allowed"
    );
    assert_eq!(
        source_finished.expression_function_results[0].result,
        Value::Bool(true)
    );
    assert_eq!(completed.nodes["next"].status, NodeStatus::Running);
    assert_eq!(
        function_port
            .batches
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .len(),
        1
    );

    let replayed = store
        .replay_events(&context, &started.execution)
        .await
        .expect("replay durable transitions");
    assert!(replayed.iter().any(|event| {
        event.after.timeline.iter().any(|entry| {
            entry.kind == EventKind::NodeFinished
                && entry.node_id == "source"
                && entry.expression_function_results == source_finished.expression_function_results
        })
    }));
    assert_eq!(
        function_port
            .batches
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .len(),
        1,
        "replay uses the journaled result without calling the Host"
    );
}

fn engine() -> Engine {
    engine_with_queue(VolatileJobQueue::new(1))
}

#[test]
fn run_and_dispatch_futures_stay_below_the_workspace_size_threshold() {
    let engine = engine();
    let context = NodeContext::new();
    let job = job_for(
        ExecutionRef::new("future-size", "run-0").expect("execution"),
        "future-size-invocation",
        "future-size-transition",
        "node",
        0,
    );
    let run = engine.handle_run(&context, job.clone());
    let dispatch = engine.handle_job(&context, job);
    let run_bytes = size_of_val(&run);
    let dispatch_bytes = size_of_val(&dispatch);

    assert!(
        run_bytes <= 100_000,
        "handle_run future is {run_bytes} bytes"
    );
    assert!(
        dispatch_bytes <= 100_000,
        "handle_job future is {dispatch_bytes} bytes"
    );
}

fn engine_with_clock(queue: Arc<VolatileJobQueue>, clock: Arc<VolatileClock>) -> Engine {
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let base = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    Engine::new(Options {
        store,
        queue,
        registry: VolatileRegistry::new(Some(base), HashMap::new()),
        cache: None,
        clock: Some(clock),
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "execution-clock-tests".into(),
        planner: Default::default(),
    })
    .expect("engine")
}

fn engine_with_builtin_registry() -> Engine {
    let queue = VolatileJobQueue::new(1);
    let registry = BuiltinOperators::with_builtins().unwrap();
    OperatorFixtures::install_cache(registry.as_operator_registry());
    Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(registry),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "execution-port-tests".into(),
        planner: Default::default(),
    })
    .unwrap()
}

fn due_context(queue: &VolatileJobQueue) -> NodeContext {
    let mut context = NodeContext::new();
    if let Some(due_at) = queue.next_due_at() {
        context.clock = Arc::new(VolatileClock::at(due_at));
    }
    context
}

fn engine_with_wait_ports(queue: Arc<VolatileJobQueue>) -> Engine {
    let ports = RuntimePorts {
        scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
        events: Some(VolatileEventBus::new(queue.clone())),
        ..RuntimePorts::default()
    };
    engine_with_ports_and_owner(queue, ports, "execution-wake-tests")
}

fn engine_with_human_task_ports(
    queue: Arc<VolatileJobQueue>,
    human_tasks: Arc<VolatileHumanTaskStore>,
) -> Engine {
    let ports = RuntimePorts {
        scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
        events: Some(VolatileEventBus::new(queue.clone())),
        human_tasks: Some(human_tasks),
        ..RuntimePorts::default()
    };
    Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "post-gate-tests".into(),
        planner: Default::default(),
    })
    .unwrap()
}

fn engine_with_outcome(queue: Arc<VolatileJobQueue>, outcome: RunOutcome) -> Engine {
    let base: Arc<dyn Registry> = Arc::new(BuiltinOperators::with_builtins().unwrap());
    Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(OutcomeRegistry {
            base,
            outcome,
            failure: None,
        }),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "outcome-tests".into(),
        planner: Default::default(),
    })
    .unwrap()
}

fn engine_with_failure(queue: Arc<VolatileJobQueue>, failure: impl Into<String>) -> Engine {
    let base: Arc<dyn Registry> = Arc::new(BuiltinOperators::with_builtins().unwrap());
    Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(OutcomeRegistry {
            base,
            outcome: RunOutcome::Complete(Output::default()),
            failure: Some(failure.into()),
        }),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "failure-tests".into(),
        planner: Default::default(),
    })
    .unwrap()
}

fn job_for(
    execution: ExecutionRef,
    invocation_id: &str,
    transition_id: &str,
    node: &str,
    generation: i64,
) -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution,
        invocation_id: InvocationId::new(invocation_id).expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new(transition_id).expect("transition id"),
        node: JobNodeRef::named(node).expect("node id"),
        kind: JobKind::Run,
    }
}

fn ports_with_span_sink(sink: Arc<dyn TelemetrySpanSink>) -> RuntimePorts {
    RuntimePorts {
        span_sink: Some(sink),
        span_sampling_enabled: true,
        span_sampling_rate_basis_points: 10_000,
        ..RuntimePorts::default()
    }
}

async fn complete_mapping(engine: &Engine, workflow_id: &str) -> ExecutionView {
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: workflow_id.into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: view.execution.clone(),
        invocation_id: InvocationId::new(&view.pending_invocations["mapping"])
            .expect("invocation id"),
        namespace: view.metadata.namespace.clone(),
        environment: view.metadata.environment.clone(),
        enqueued_at: None,
        generation: view.generation,
        definition_hash: view.definition_hash.clone(),
        transition_id: TransitionId::new("mapping-transition").expect("transition id"),
        node: JobNodeRef::named("mapping").expect("node id"),
        kind: JobKind::Run,
    };
    engine
        .handle_run(&NodeContext::new(), job)
        .await
        .expect("handle mapping");
    engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view")
}

#[derive(Default)]
struct ReplayTestCache {
    entries: Mutex<HashMap<String, Vec<u8>>>,
    lookups: AtomicUsize,
}

#[async_trait::async_trait]
impl CacheProvider for ReplayTestCache {
    async fn get(&self, _context: &NodeContext, key: &str) -> Result<Option<Vec<u8>>, CoreError> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .entries
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .get(key)
            .cloned())
    }

    async fn set(
        &self,
        _context: &NodeContext,
        key: &str,
        value: Vec<u8>,
        _ttl: chrono::Duration,
    ) -> Result<(), CoreError> {
        self.entries
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .insert(key.to_owned(), value);
        Ok(())
    }

    async fn delete(&self, _context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        Ok(self
            .entries
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .remove(key)
            .is_some())
    }

    async fn exists(&self, _context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        Ok(self
            .entries
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .contains_key(key))
    }
}

#[tokio::test]
async fn cache_hit_completion_replays_after_the_cache_entry_is_deleted() {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let base = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let cache = Arc::new(ReplayTestCache::default());
    let make_engine = |owner_id: &str| {
        Engine::new(Options {
            store: store.clone(),
            queue: queue.clone(),
            registry: VolatileRegistry::new(Some(base.clone()), HashMap::new()),
            cache: Some(cache.clone()),
            clock: None,
            id_gen: None,
            ports: RuntimePorts::default(),
            claim_lease: Duration::from_secs(30),
            owner_id: owner_id.into(),
            planner: Default::default(),
        })
        .expect("engine")
    };
    let engine = make_engine("node-cache-replay-before-restart");
    let mut node = NodeDefinition {
        id: "mapping".into(),
        operation: Operation::Mapping,
        input: JsonMap::from_iter([("answer".into(), json!(42))]),
        ..NodeDefinition::default()
    };
    node.policies = NodePolicies {
        cache: Some(CachePolicy {
            key: json!("replay-output"),
            ttl_seconds: Some(60),
            condition: None,
            scope: None,
            namespace: None,
            on_error: Some(CacheErrorPolicy::Fail),
            max_value_bytes: None,
            store_when: None,
            expires_at: None,
            max_ttl_seconds: None,
            lookup_when: None,
            single_flight: None,
        }),
        ..NodePolicies::default()
    };
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "node-cache-restart-and-replay".into(),
                    event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                    entry: vec!["mapping".into()],
                    ..Workflow::default()
                },
                vec![node],
            ),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start cache execution");
    let initial_jobs = queue
        .receive_batch(&NodeContext::new(), 8)
        .await
        .expect("initial cache job");
    let first_job = initial_jobs
        .into_iter()
        .find(|delivery| delivery.job.node.id == "mapping")
        .map(|delivery| delivery.job)
        .expect("mapping job");
    let commit_fault = FaultInjector::default();
    commit_fault.arm_once(FaultBarrier::BeforeCommitDelta);
    store.set_fault_injector(commit_fault);

    let first_attempt = engine
        .handle_run(&NodeContext::new(), first_job.clone())
        .await;
    assert!(first_attempt.is_err());
    assert_eq!(
        cache
            .entries
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .len(),
        1,
        "the cache write completes before the failed journal commit"
    );
    let retried_jobs = queue
        .receive_batch(&NodeContext::new(), 8)
        .await
        .expect("requeued cache job");
    let retry_job = retried_jobs
        .into_iter()
        .find(|delivery| delivery.job.node.id == "mapping")
        .map(|delivery| delivery.job)
        .unwrap_or(first_job);
    drop(engine);
    let restarted = make_engine("node-cache-replay-after-restart");
    restarted
        .handle_run(&NodeContext::new(), retry_job)
        .await
        .expect("retry on restarted engine uses the cache hit");
    let completed = restarted
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load cache hit result")
        .expect("cache hit execution");
    let attempt = completed.nodes["mapping"].attempt_history[0].clone();
    assert_eq!(attempt.source.as_deref(), Some("cache"));
    assert_eq!(
        attempt.cache.expect("cache result").result,
        NodeCacheResult::Hit
    );
    assert_eq!(cache.lookups.load(Ordering::SeqCst), 2);
    assert_eq!(completed.nodes["mapping"].output["answer"], 42);

    cache
        .entries
        .lock()
        .unwrap_or_else(SyncPoisonError::into_inner)
        .clear();
    let lookups_before_replay = cache.lookups.load(Ordering::SeqCst);
    let replayed_events = store
        .replay_events(&NodeContext::new(), &view.execution)
        .await
        .expect("replay cache hit completion");
    let replayed = replayed_events.last().expect("replayed event");

    assert_eq!(cache.lookups.load(Ordering::SeqCst), lookups_before_replay);
    assert_eq!(
        replayed.after.nodes["mapping"].status,
        NodeStatus::Succeeded
    );
    assert_eq!(replayed.after.nodes["mapping"].output["answer"], 42);
    assert_eq!(
        replayed.after.nodes["mapping"].attempt_history[0]
            .source
            .as_deref(),
        Some("cache")
    );
}

#[tokio::test]
async fn downstream_ack_node_is_not_scheduled_until_the_processing_commit_succeeds() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let base = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: VolatileRegistry::new(Some(base), HashMap::new()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "messaging-ack-commit-order-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "messaging-ack-commit-order".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["process".into()],
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "process".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "ack".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );
    document.edges = vec![Edge {
        from: Endpoint::node("process"),
        to: Endpoint::node("ack"),
        on: None,
        when: None,
        error: None,
    }];
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start execution");
    let first_job = job_for(
        view.execution.clone(),
        &view.pending_invocations["process"],
        "process-transition",
        "process",
        view.generation,
    );
    let initial_deliveries = queue
        .receive_batch(&NodeContext::new(), 8)
        .await
        .expect("initial jobs");
    let process_job = initial_deliveries
        .into_iter()
        .find(|delivery| delivery.job.node.id == "process")
        .map(|delivery| delivery.job)
        .unwrap_or(first_job.clone());
    let commit_fault = FaultInjector::default();
    commit_fault.arm_once(FaultBarrier::BeforeCommitDelta);
    store.set_fault_injector(commit_fault);

    // Act
    let first_attempt = engine
        .handle_run(&NodeContext::new(), process_job.clone())
        .await;
    let after_failed_commit = queue
        .receive_batch(&NodeContext::new(), 8)
        .await
        .expect("jobs after failed commit");
    let ack_was_queued_before_processing_commit = after_failed_commit
        .iter()
        .any(|delivery| delivery.job.node.id == "ack");
    let retry_job = after_failed_commit
        .into_iter()
        .find(|delivery| delivery.job.node.id == "process")
        .map(|delivery| delivery.job)
        .unwrap_or(process_job);
    engine
        .handle_run(&NodeContext::new(), retry_job)
        .await
        .expect("processing node commits on retry");
    let ack_deliveries = queue
        .receive_batch(&NodeContext::new(), 8)
        .await
        .expect("ACK node is queued after processing commit");
    let ack_job = ack_deliveries
        .into_iter()
        .find(|delivery| delivery.job.node.id == "ack")
        .map(|delivery| delivery.job)
        .expect("ACK node queued");
    engine
        .handle_run(&NodeContext::new(), ack_job)
        .await
        .expect("ACK node runs after durable processing commit");

    // Assert
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load completed execution")
        .expect("execution exists");
    assert!(first_attempt.is_err());
    assert!(!ack_was_queued_before_processing_commit);
    assert_eq!(result.nodes["process"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["ack"].status, NodeStatus::Succeeded);
}

#[tokio::test]
async fn node_debounce_flushes_the_durable_payload_before_execution() {
    let now = "2026-01-02T03:04:05Z"
        .parse::<DateTime<Utc>>()
        .expect("timestamp");
    let clock = Arc::new(VolatileClock::at(now));
    let mut context = NodeContext::new();
    context.clock = clock.clone();
    let queue = VolatileJobQueue::new(8);
    let flow_port = Arc::new(NodeDebouncePort {
        execution: Mutex::new(None),
    });
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(clock.clone()),
        id_gen: None,
        ports: RuntimePorts {
            flow_control: Some(flow_port),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "node-debounce-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "node-debounce".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["start".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            input: json!({"initial": true}).as_object().unwrap().clone(),
            flow_control: Some(FlowControl {
                debounce: Some(DebounceControl {
                    period_ms: 1000,
                    timeout_ms: 5000,
                }),
                ..FlowControl::default()
            }),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &context,
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start");
    let first_job = queue
        .receive_batch(&context, 1)
        .await
        .expect("first job")
        .remove(0)
        .job;

    engine.handle_run(&context, first_job).await.expect("defer");
    clock.set(now + chrono::Duration::seconds(1));
    let deferred_job = queue
        .receive_batch(&context, 1)
        .await
        .expect("deferred job")
        .remove(0)
        .job;
    engine
        .handle_run(&context, deferred_job.clone())
        .await
        .expect("flush");
    let completed = engine
        .load(&context, &view.execution)
        .await
        .expect("load")
        .expect("view");

    assert_eq!(
        deferred_job.node.flow_control_token.as_deref(),
        Some("node-debounce")
    );
    assert_eq!(completed.nodes["start"].status, NodeStatus::Succeeded);
    assert_eq!(
        completed.nodes["start"].output.as_ref(),
        &JsonMap::from_iter([("latest".into(), Value::Bool(true))])
    );
    assert!(queue.is_empty());
}

#[test]
fn mapping_nodes_do_not_require_runtime_ports() {
    // Arrange
    let engine = engine_with_builtin_registry();
    let node = NodeDefinition {
        id: "mapping".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };

    // Act
    let error = engine
        .required_ports_error(&node, &NodeRuntime::default())
        .expect("required ports");

    // Assert
    assert!(error.is_none());
}

#[test]
fn nodes_with_required_runtime_ports_report_missing_adapters() {
    // Arrange
    let engine = engine_with_builtin_registry();
    let node = NodeDefinition {
        id: "decision".into(),
        operation: Operation::Custom("FLEKTOR.CACHE:OPERATION".into()),
        ..NodeDefinition::default()
    };

    // Act
    let error = engine
        .required_ports_error(&node, &NodeRuntime::default())
        .unwrap()
        .unwrap();

    // Assert
    assert!(
        matches!(error, CoreError::AdapterNotConfigured { adapter: message } if message.contains("cache"))
    );
}

#[tokio::test]
async fn hook_runner_rejects_non_hook_jobs_before_loading_execution_state() {
    // Arrange
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("execution", "run").expect("execution"),
        invocation_id: InvocationId::new("invocation").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition").expect("transition id"),
        node: JobNodeRef::named("mapping").expect("node id"),
        kind: JobKind::Run,
    };

    // Act
    let error = engine()
        .handle_hook_run(&NodeContext::new(), job)
        .await
        .expect_err("run job must not enter the hook runner");

    // Assert
    assert!(
        matches!(error, CoreError::Message { message } if message == "non-hook dispatched to hook runner")
    );
}

#[tokio::test]
async fn run_handler_reports_missing_executions_and_ignores_stale_jobs() {
    // Arrange
    let engine = engine();
    let missing_execution = ExecutionRef::new("missing", "run-0").unwrap();
    let missing_job = job_for(missing_execution, "invocation", "transition", "mapping", 0);
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "stale-job".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let stale_job = job_for(
        view.execution.clone(),
        &view.pending_invocations["mapping"],
        "stale-transition",
        "mapping",
        view.generation,
    );

    // Act
    let missing_result = engine.handle_run(&NodeContext::new(), missing_job).await;
    let stale_result = engine.handle_run(&NodeContext::new(), stale_job).await;

    // Assert
    assert!(matches!(missing_result, Err(CoreError::ExecutionNotFound)));
    assert!(stale_result.is_ok());
}

#[tokio::test]
async fn wake_handler_reports_missing_executions_before_processing_payloads() {
    // Arrange
    let engine = engine();
    let job = job_for(
        ExecutionRef::new("missing-wake", "run-0").expect("execution"),
        "invocation",
        "transition",
        "mapping",
        0,
    );

    // Act
    let result = engine
        .handle_wake(
            &NodeContext::new(),
            job,
            WakeReason::Event,
            WakePayload::default(),
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::ExecutionNotFound)));
}

#[tokio::test]
async fn handling_a_mapping_job_persists_its_completed_node_state() {
    // Arrange
    let engine = engine();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "execution-tests".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let invocation_id = view.pending_invocations["mapping"].clone();
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: view.execution.clone(),
        invocation_id: InvocationId::new(invocation_id).expect("invocation id"),
        namespace: view.metadata.namespace.clone(),
        environment: view.metadata.environment.clone(),
        enqueued_at: None,
        generation: view.generation,
        definition_hash: view.definition_hash.clone(),
        transition_id: TransitionId::new("mapping-transition").expect("transition id"),
        node: JobNodeRef::named("mapping").expect("node id"),
        kind: JobKind::Run,
    };

    // Act
    engine
        .handle_run(&NodeContext::new(), job)
        .await
        .expect("handle mapping");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");
    // Assert
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    assert_eq!(result.status, WorkflowStatus::Succeeded);
}

#[tokio::test]
async fn mapping_completion_emits_one_bounded_span_after_commit() {
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let engine = engine_with_ports(
        VolatileJobQueue::new(1),
        ports_with_span_sink(Arc::new(RecordingSpanSink(Arc::clone(&recorded)))),
    );

    let result = complete_mapping(&engine, "telemetry-span-success").await;

    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    let spans = recorded.lock().expect("span lock");
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "node.execute");
    assert_eq!(spans[0].attributes["workflow_id"], "telemetry-span-success");
    assert_eq!(spans[0].attributes["node_id"], "mapping");
    assert_eq!(spans[0].attributes["result"], "succeeded");
    assert!(spans[0].attributes.contains_key("duration_ms"));
    assert!(!spans[0].attributes.contains_key("execution_id"));
}

#[tokio::test]
async fn a_broken_span_sink_does_not_change_a_committed_mapping_result() {
    let engine = engine_with_ports(
        VolatileJobQueue::new(1),
        ports_with_span_sink(Arc::new(FailingSpanSink)),
    );

    let result = complete_mapping(&engine, "telemetry-span-failure").await;

    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    assert_eq!(result.status, WorkflowStatus::Succeeded);
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_span_sink_bounds_mapping_completion_after_commit() {
    // Arrange
    let timeout = Duration::from_millis(25);
    let mut ports = ports_with_span_sink(Arc::new(PendingSpanSink));
    ports.telemetry_sink_timeout = timeout;
    let engine = engine_with_ports(VolatileJobQueue::new(1), ports);
    let started = TimeInstant::now();

    // Act
    let result = complete_mapping(&engine, "telemetry-span-timeout").await;
    let elapsed = started.elapsed();

    // Assert
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert!(
        elapsed <= timeout,
        "workflow completion took {elapsed:?}, exceeding the {timeout:?} sink timeout"
    );
}

#[tokio::test]
async fn a_debug_breakpoint_persists_a_redacted_snapshot_without_scheduling_a_retry() {
    // Arrange
    let engine = engine();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "debug-breakpoint".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            breakpoint: Some(Breakpoint {
                on: BreakpointMode::Failure,
            }),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let job = job_for(
        view.execution.clone(),
        &view.pending_invocations["mapping"],
        "debug-transition",
        "mapping",
        view.generation,
    );
    let node_context = NodeContext::new().with_execution(
        &job.execution,
        &job.invocation_id,
        &ExecutionContext::default(),
    );
    engine
        .claim(&node_context, &job)
        .await
        .expect("claim")
        .expect("claimed view");
    let failure = NodeFailure::new(
        ErrorCode::NodeFailed,
        "password=secret-value",
        FailureBehavior::Fail,
    )
    .with_details(JsonMap::from_iter([(
        "password".into(),
        json!("secret-value"),
    )]));
    let attempt = AttemptResult {
        attempt: 1,
        max_attempts: 1,
        history: vec![AttemptRecord {
            attempt: 1,
            status: AttemptStatus::Failed,
            error: "password=secret-value".into(),
            failure: Some(failure),
            at: Utc::now(),
            ..AttemptRecord::default()
        }],
        failure: Some(FailureResolution {
            failure: NodeFailure::new(
                ErrorCode::NodeFailed,
                "password=secret-value",
                FailureBehavior::Fail,
            ),
            requested: FailureBehavior::Fail,
            applied: FailureBehavior::Fail,
        }),
        finished_at: Some(Utc::now()),
        retry_deadline_at: None,
        retry_scheduled: false,
        debug_suspension: true,
    };

    // Act
    engine
        .persist_debug_suspend(&node_context, &job, &attempt)
        .await
        .expect("debug suspension");
    let suspended = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load suspended view")
        .expect("suspended view");
    let events = engine
        .store
        .replay_events(&NodeContext::new(), &view.execution)
        .await
        .expect("replay events");
    let replayed = events.last().expect("debug transition");

    // Assert
    assert_eq!(suspended.status, WorkflowStatus::Paused);
    assert_eq!(suspended.nodes["mapping"].status, NodeStatus::Waiting);
    assert_eq!(suspended.nodes["mapping"].attempts, 1);
    assert_eq!(suspended.nodes["mapping"].attempt_history.len(), 1);
    assert!(
        serde_json::to_string(&suspended)
            .expect("serialize view")
            .contains("••••")
    );
    assert!(
        !serde_json::to_string(&suspended)
            .expect("serialize view")
            .contains("secret-value")
    );
    assert!(matches!(
        suspended.timeline.last().and_then(|entry| entry.cause.as_ref()),
        Some(SuspensionCause::Debug {
            node_id,
            attempt: 1,
            resumed: false,
        }) if node_id == "mapping"
    ));
    assert!(suspended.pending_invocations.contains_key("mapping"));
    assert_eq!(replayed.after.status, suspended.status);
    assert_eq!(
        replayed.after.nodes["mapping"].status,
        suspended.nodes["mapping"].status
    );
    assert!(matches!(
        replayed
            .after
            .timeline
            .last()
            .and_then(|entry| entry.cause.as_ref()),
        Some(SuspensionCause::Debug {
            node_id,
            attempt: 1,
            resumed: false,
        }) if node_id == "mapping"
    ));
}

#[tokio::test]
async fn handling_a_failing_breakpoint_job_persists_debug_instead_of_retrying() {
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_failure(queue.clone(), "password=secret-value");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "debug-breakpoint-handler".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            breakpoint: Some(Breakpoint {
                on: BreakpointMode::Failure,
            }),
            policies: serde_json::from_value(json!({
                "retries": {
                    "max_attempts": 3,
                    "backoff_ms": 1000
                }
            }))
            .expect("retry policy"),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");

    engine
        .handle_job(&NodeContext::new(), deliveries.remove(0).job)
        .await
        .expect("handle failing breakpoint job");
    let suspended = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load suspended view")
        .expect("suspended view");

    assert_eq!(suspended.status, WorkflowStatus::Paused);
    assert_eq!(suspended.nodes["mapping"].status, NodeStatus::Waiting);
    assert_eq!(suspended.nodes["mapping"].attempts, 1);
    assert!(suspended.pending_invocations.contains_key("mapping"));
    assert!(
        queue
            .receive_batch(&NodeContext::new(), 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        suspended.timeline.last().and_then(|entry| entry.cause.as_ref()),
        Some(SuspensionCause::Debug { node_id, attempt: 1, .. }) if node_id == "mapping"
    ));
}

#[tokio::test]
async fn handling_a_mapping_job_executes_and_persists_the_next_set_node() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_queue(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "execution-chain".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "set".into(),
                operation: Operation::Set,
                input: json!({"set": {"region": "ar"}})
                    .as_object()
                    .unwrap()
                    .clone(),
                ..NodeDefinition::default()
            },
        ],
    );
    let mut document = document;
    document.edges = vec![Edge {
        from: Endpoint::node("mapping"),
        to: Endpoint::node("set"),
        on: None,
        when: None,
        error: None,
    }];
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");

    // Act
    let mut initial_deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");
    let mapping_job = initial_deliveries.remove(0).job;
    engine
        .handle_run(&NodeContext::new(), mapping_job)
        .await
        .expect("handle mapping");
    let mut deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("next job");
    let set_job = deliveries.remove(0).job;
    engine
        .handle_run(&NodeContext::new(), set_job)
        .await
        .expect("handle set");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    assert_eq!(
        result.nodes["set"].status,
        NodeStatus::Succeeded,
        "set node state: {:?}",
        result.nodes["set"]
    );
    assert_eq!(result.variables["region"], "ar");
    assert_eq!(result.status, WorkflowStatus::Succeeded);
}

#[tokio::test]
async fn repeat_limit_complete_finishes_the_node_without_requeueing() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "repeat-limit".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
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
                    "on_limit": "complete"
                }
            }))
            .expect("repeat policy"),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("repeat job");

    // Act
    engine
        .handle_run(&NodeContext::new(), deliveries.remove(0).job)
        .await
        .expect("repeat limit completion");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert!(result.repeat_state("mapping").is_none());
}

#[tokio::test]
async fn repeat_limit_fail_persists_a_terminal_node_error() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "repeat-limit-fail".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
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
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("repeat job");

    // Act
    engine
        .handle_run(&NodeContext::new(), deliveries.remove(0).job)
        .await
        .expect("repeat limit failure");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Failed);
    assert_eq!(result.nodes["mapping"].error, "repeat limit exhausted");
    assert_eq!(result.status, WorkflowStatus::Failed);
}

#[tokio::test]
async fn repeat_limit_pause_persists_a_pausing_workflow_and_failure() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "repeat-limit-pause".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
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
                    "on_limit": "pause"
                }
            }))
            .expect("repeat policy"),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("repeat job");

    // Act
    engine
        .handle_run(&NodeContext::new(), deliveries.remove(0).job)
        .await
        .expect("repeat limit pause");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Failed);
    assert_eq!(result.nodes["mapping"].error, "repeat limit exhausted");
    assert_eq!(result.status, WorkflowStatus::Paused);
}

#[tokio::test]
async fn handling_a_delay_job_persists_a_timer_suspension() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let scheduler = VolatileScheduler::new(queue.clone(), None);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: VolatileRegistry::new(
            Some(Arc::new(
                BuiltinOperators::with_builtins().expect("registry"),
            )),
            HashMap::new(),
        ),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(scheduler),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "delay-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "delay-execution".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["delay".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "delay".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1000}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial delay job");
    let job = deliveries.remove(0).job;

    // Act
    engine
        .handle_run(&NodeContext::new(), job)
        .await
        .expect("handle delay");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["delay"].status, NodeStatus::Waiting);
    assert_eq!(
        result.timeline.last().map(|entry| entry.kind),
        Some(EventKind::ExecutionSuspended)
    );
}

#[tokio::test]
async fn failed_attempts_reject_control_and_continue_as_new_outcomes() {
    // Arrange
    let engine = engine();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "failed-outcome".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let node = view.definition.node("mapping").expect("node").clone();
    let planner = engine.new_planner_for_view(&view).expect("planner");
    let job = job_for(
        view.execution.clone(),
        &view.pending_invocations["mapping"],
        "failed-transition",
        "mapping",
        view.generation,
    );
    let attempt = AttemptResult {
        attempt: 1,
        max_attempts: 1,
        history: Vec::new(),
        failure: None,
        finished_at: None,
        retry_deadline_at: None,
        retry_scheduled: false,
        debug_suspension: false,
    };

    // Act
    let control = engine
        .persist_run_outcome(
            RunJob {
                context: &NodeContext::new(),
                job: &job,
            },
            &node,
            &planner,
            &view,
            RunOutcome::Control(ControlRequest::StartTry {
                control_id: "control".into(),
                parent_node: "mapping".into(),
                body: Vec::new(),
                compensate: Vec::new(),
                finally: Vec::new(),
            }),
            RunAttempt {
                run_err: Some("failed"),
                attempt: attempt.clone(),
                expression_function_results: Vec::new(),
            },
        )
        .await;
    let continue_as_new = engine
        .persist_run_outcome(
            RunJob {
                context: &NodeContext::new(),
                job: &job,
            },
            &node,
            &planner,
            &view,
            RunOutcome::ContinueAsNew(ContinueAsNew {
                next_run_id: "next-run".into(),
                event: json!({}),
                context: json!({}),
                variables: json!({}),
                metadata: json!({}),
            }),
            RunAttempt {
                run_err: Some("failed"),
                attempt,
                expression_function_results: Vec::new(),
            },
        )
        .await;

    // Assert
    assert!(matches!(
        control,
        Err(CoreError::InvalidCommand { reason: message }) if message.contains("control")
    ));
    assert!(matches!(
        continue_as_new,
        Err(CoreError::InvalidCommand { reason: message }) if message.contains("continue_as_new")
    ));
}

#[tokio::test]
async fn revoked_pinned_secret_pauses_the_execution_without_restarting_it() {
    // Arrange
    let engine = engine();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "revoked-secret".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            input: json!({"apiKey": "@secret.API_KEY"})
                .as_object()
                .cloned()
                .unwrap(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let node = view.definition.node("mapping").expect("node").clone();
    let planner = engine.new_planner_for_view(&view).expect("planner");
    let job = job_for(
        view.execution.clone(),
        &view.pending_invocations["mapping"],
        "revoked-secret-transition",
        "mapping",
        view.generation,
    );
    let claim_context = NodeContext::new().with_execution(
        &job.execution,
        &job.invocation_id,
        &ExecutionContext {
            execution: job.execution.clone(),
            invocation_id: job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    engine
        .claim(&claim_context, &job)
        .await
        .expect("claim revoked secret attempt")
        .expect("job claim");
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let factory = lookup_factory(&registry, &node).expect("mapping factory");
    let (outcome, attempt, run_error) = execute_with_resilience_resolving(
        &NodeContext::new(),
        factory,
        &node,
        &NodeRuntime::default(),
        None,
        SchemaMode::Observe,
        || async {
            Err(CoreError::SecretVersionRevoked {
                secret: "revoked-secret-name".into(),
                version: "revoked-secret-version".into(),
            })
        },
    )
    .await;

    // Act
    engine
        .persist_run_outcome(
            RunJob {
                context: &claim_context,
                job: &job,
            },
            &node,
            &planner,
            &view,
            outcome,
            RunAttempt {
                run_err: run_error.as_deref(),
                attempt,
                expression_function_results: Vec::new(),
            },
        )
        .await
        .expect("persist paused attempt");
    let current = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load execution")
        .expect("execution exists");

    // Assert
    assert_eq!(current.status, WorkflowStatus::Paused);
    assert_eq!(
        current.control.pause_reason,
        "pinned secret version is revoked"
    );
    assert!(!current.control.pause_reason.contains("revoked-secret-name"));
    assert!(
        !current
            .control
            .pause_reason
            .contains("revoked-secret-version")
    );
}

#[tokio::test]
async fn run_handler_releases_jobs_when_execution_is_paused() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "control-state".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let paused = engine
        .start_view_with_options(
            &NodeContext::new(),
            document.clone(),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("paused view");
    let mut paused_deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("paused job");
    let paused_job = paused_deliveries.remove(0).job;
    engine
        .pause(&NodeContext::new(), &paused.execution, "maintenance")
        .await
        .expect("pause");

    // Act
    engine
        .handle_run(&NodeContext::new(), paused_job.clone())
        .await
        .expect("paused run is ignored");
    let wake_error = engine
        .handle_wake(
            &NodeContext::new(),
            paused_job,
            WakeReason::Timer,
            WakePayload::default(),
        )
        .await
        .expect_err("paused wake for a non-waiting node");
    let paused_result = engine
        .load(&NodeContext::new(), &paused.execution)
        .await
        .expect("paused result")
        .expect("paused execution");

    // Assert
    assert!(matches!(
        paused_result.status,
        WorkflowStatus::Pausing | WorkflowStatus::Paused
    ));
    assert!(
        matches!(wake_error, CoreError::Message { message } if message.contains("not waiting"))
    );
    assert_eq!(paused_result.nodes["mapping"].status, NodeStatus::Running);
}

#[tokio::test]
async fn timer_wake_completes_a_waiting_delay_and_persists_wait_events() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "wake-delay".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["delay".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "delay".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();

    // Act
    let mut initial = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .unwrap();
    let wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .unwrap();
    let wake_job = wake[0].job.clone();
    engine
        .handle_wake(
            &NodeContext::new(),
            wake_job.clone(),
            WakeReason::Timer,
            WakePayload {
                control: Some(ControlWake {
                    control_id: "missing-control".into(),
                    parent_node: "delay".into(),
                    phase: ControlStepPhase::Body,
                    index: 0,
                }),
                ..WakePayload::default()
            },
        )
        .await
        .unwrap();
    engine
        .handle_wake(
            &NodeContext::new(),
            wake_job.clone(),
            WakeReason::Timer,
            WakePayload::default(),
        )
        .await
        .unwrap();
    engine
        .handle_wake(
            &NodeContext::new(),
            wake_job.clone(),
            WakeReason::Timer,
            WakePayload::default(),
        )
        .await
        .unwrap();
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();
    let stale = engine
        .build_wake_transition(WakeTransitionInput {
            materialize_context: &NodeContext::new(),
            current: result.clone(),
            job: &wake_job,
            output: JsonMap::new(),
            run_err: None,
            error_code: ErrorCode::NodeFailed,
            control_failures: Vec::new(),
            human_task_event: None,
            function_resolver: None,
            skip: false,
            timed_out: false,
        })
        .await
        .unwrap();

    // Assert
    assert!(matches!(stale, TxnOutcome::Noop { .. }));
    assert_eq!(result.nodes["delay"].status, NodeStatus::Succeeded);
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::WaitWoken)
    );
}

#[tokio::test]
async fn human_task_wake_persists_completion_event_and_payload() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "wake-human".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["delay".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "delay".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .expect("delay suspension");
    let mut wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .expect("wake job");

    // Act
    engine
        .handle_wake(
            &NodeContext::new(),
            wake.remove(0).job,
            WakeReason::HumanTask,
            WakePayload {
                event: JsonMap::from_iter([
                    ("state".into(), json!("completed")),
                    ("taskId".into(), json!("task-1")),
                ]),
                ..WakePayload::default()
            },
        )
        .await
        .expect("human task wake");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["delay"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["delay"].output["state"], "completed");
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::HumanTaskCompleted)
    );
}

#[tokio::test]
async fn post_human_task_holds_and_releases_a_step_result_once() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let human_tasks = VolatileHumanTaskStore::new_with_queue(queue.clone(), None);
    let engine = engine_with_human_task_ports(queue.clone(), human_tasks.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "post-approval".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["submit".into()],
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "submit".into(),
                operation: Operation::Mapping,
                input: json!({"values": {"order": "held"}})
                    .as_object()
                    .unwrap()
                    .clone(),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "approve".into(),
                operation: Operation::HumanTask,
                input: json!({
                    "taskId": "approve-order",
                    "title": "Approve order",
                    "mode": "post",
                    "step": {"node_id": "submit"},
                    "on_reject": "skip",
                    "reminder": {"every": "1m", "max_reminders": 2},
                    "form": [{"name": "approved", "type": "boolean"}]
                })
                .as_object()
                .unwrap()
                .clone(),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "after".into(),
                operation: Operation::Mapping,
                input: json!({"values": {"done": true}})
                    .as_object()
                    .unwrap()
                    .clone(),
                ..NodeDefinition::default()
            },
        ],
    );
    let mut document = document;
    document.edges = vec![Edge {
        from: Endpoint::node("approve"),
        to: Endpoint::node("after"),
        on: None,
        when: None,
        error: None,
    }];
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("submit job")
        .remove(0)
        .job;

    // Act
    engine
        .handle_run(&NodeContext::new(), initial)
        .await
        .expect("submit completes");
    let gate_job = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("approval job")
        .remove(0)
        .job;
    engine
        .handle_run(&NodeContext::new(), gate_job.clone())
        .await
        .expect("approval suspends");
    let mut gate_wake = gate_job;
    gate_wake.kind = JobKind::Wake {
        reason: WakeReason::HumanTask,
        payload: WakePayload::default(),
    };
    let duplicate_wake = gate_wake.clone();
    let held = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load held view")
        .expect("held view");
    let task = human_tasks
        .record(&view.execution, "approve-order")
        .expect("task record");
    let task_json = serde_json::to_value(&task).expect("serialize task");
    engine
        .complete_human_task(
            &NodeContext::new(),
            &view.execution,
            "approve-order",
            HumanTaskCompletion {
                input: json!({"approved": true}),
                ..HumanTaskCompletion::default()
            },
        )
        .await
        .expect("approve task");
    engine
        .handle_wake(
            &NodeContext::new(),
            gate_wake,
            WakeReason::HumanTask,
            WakePayload {
                event: JsonMap::from_iter([("state".into(), json!("completed"))]),
                ..WakePayload::default()
            },
        )
        .await
        .expect("approval wake");
    engine
        .handle_wake(
            &NodeContext::new(),
            duplicate_wake,
            WakeReason::HumanTask,
            WakePayload {
                event: JsonMap::from_iter([("state".into(), json!("completed"))]),
                ..WakePayload::default()
            },
        )
        .await
        .expect("duplicate approval wake is a no-op");
    let released = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load released view")
        .expect("released view");

    // Assert
    assert!(
        held.nodes["submit"].output.is_empty(),
        "{:?}",
        held.nodes["submit"]
    );
    let held_output = held.nodes["submit"]
        .held_output
        .as_ref()
        .unwrap_or_else(|| panic!("held output: {:?}", held.nodes["submit"]));
    assert_eq!(held_output.get("values"), Some(&json!({"order": "held"})));
    assert_eq!(
        task.spec
            .held_result
            .as_ref()
            .expect("held reference")
            .node_id,
        "submit"
    );
    assert!(task.spec.reminder.is_some());
    assert!(task_json.get("held_output").is_none());
    assert_eq!(
        released.nodes["submit"].held_output, None,
        "released={:?} held={:?}",
        released.nodes["submit"], held.nodes["submit"]
    );
    assert_eq!(released.nodes["submit"].output["values"]["order"], "held");
    assert_eq!(released.nodes["approve"].status, NodeStatus::Succeeded);
    assert_eq!(released.nodes["after"].status, NodeStatus::Running);
    assert_eq!(
        released
            .timeline
            .iter()
            .filter(|entry| entry.node_id == "submit" && entry.kind == EventKind::NodeFinished)
            .count(),
        1
    );
}

async fn prepared_post_gate(
    on_reject: &str,
    on_expire: &str,
    on_cancel: &str,
    with_compensation: bool,
) -> (
    Engine,
    Arc<VolatileJobQueue>,
    Arc<VolatileHumanTaskStore>,
    ExecutionView,
    Job,
) {
    let queue = VolatileJobQueue::new(16);
    let human_tasks = VolatileHumanTaskStore::new_with_queue(queue.clone(), None);
    let engine = engine_with_human_task_ports(queue.clone(), human_tasks.clone());
    let mut nodes = vec![
        NodeDefinition {
            id: "submit".into(),
            operation: Operation::Mapping,
            input: json!({"values": {"order": "held"}})
                .as_object()
                .unwrap()
                .clone(),
            policies: if with_compensation {
                NodePolicies {
                    compensate_with: Some("undo".into()),
                    ..NodePolicies::default()
                }
            } else {
                NodePolicies::default()
            },
            ..NodeDefinition::default()
        },
        NodeDefinition {
            id: "approve".into(),
            operation: Operation::HumanTask,
            input: json!({
                "taskId": "approve-order",
                "title": "Approve order",
                "mode": "post",
                "step": {"node_id": "submit"},
                "on_reject": on_reject,
                "onExpire": on_expire,
                "onCancel": on_cancel,
                "form": [{"name": "approved", "type": "boolean"}]
            })
            .as_object()
            .unwrap()
            .clone(),
            ..NodeDefinition::default()
        },
        NodeDefinition {
            id: "after".into(),
            operation: Operation::Mapping,
            input: json!({"values": {"done": true}})
                .as_object()
                .unwrap()
                .clone(),
            ..NodeDefinition::default()
        },
    ];
    if with_compensation {
        nodes.push(NodeDefinition {
            id: "undo".into(),
            operation: Operation::Mapping,
            input: json!({"values": {"undone": true}})
                .as_object()
                .unwrap()
                .clone(),
            ..NodeDefinition::default()
        });
    }
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "post-approval-fixture".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["submit".into()],
            ..Workflow::default()
        },
        nodes,
    );
    document.edges = vec![Edge {
        from: Endpoint::node("approve"),
        to: Endpoint::node("after"),
        on: None,
        when: None,
        error: None,
    }];
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("submit job")
        .remove(0)
        .job;
    engine
        .handle_run(&NodeContext::new(), initial)
        .await
        .expect("submit completes");
    let gate_job = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("approval job")
        .remove(0)
        .job;
    engine
        .handle_run(&NodeContext::new(), gate_job.clone())
        .await
        .expect("approval suspends");
    let mut wake = gate_job;
    wake.kind = JobKind::Wake {
        reason: WakeReason::HumanTask,
        payload: WakePayload::default(),
    };
    assert_eq!(wake.node.id, "approve");
    let definition_gate = view
        .definition
        .nodes
        .iter()
        .find(|node| node.id == "approve")
        .expect("approval definition");
    assert_eq!(definition_gate.input.get("mode"), Some(&json!("post")));
    assert_eq!(
        definition_gate.input.get("on_reject"),
        Some(&json!(on_reject))
    );
    (engine, queue, human_tasks, view, wake)
}

async fn claimed_human_task_receipt_context(
    engine: &Engine,
    execution: &ExecutionRef,
    command_id: &str,
) -> (NodeContext, ControlReceiptIdentity, i64) {
    let current = engine
        .store
        .load(&NodeContext::new(), execution)
        .await
        .expect("load current execution")
        .expect("execution exists");
    let scope = ProductScope::new("test-org", "post-gate-tests", "test").expect("scope");
    let identity = ControlReceiptIdentity {
        scope: scope.clone(),
        execution: execution.clone(),
        command_id: command_id.into(),
    };
    let ControlReceiptClaimOutcome::Claimed { claim } = engine
        .store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            identity: identity.clone(),
            fingerprint: format!("sha256:{command_id}"),
            owner_id: "embedded-control-test".into(),
            lease_ms: 30_000,
        })
        .await
        .expect("claim control receipt")
    else {
        panic!("the control command should own its receipt claim");
    };
    let metadata = ExecutionContext {
        scope: scope.clone(),
        namespace: "post-gate-tests".into(),
        environment: "test".into(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new()
        .with_execution(execution, command_id, &metadata)
        .with_control_receipt(ControlReceiptContext {
            scope,
            execution: execution.clone(),
            command_id: identity.command_id.clone(),
            fingerprint: claim.fingerprint.clone(),
            expected_revision: current.revision,
            owner_id: claim.owner_id.clone(),
            fence: claim.fence,
            expires_at: claim.expires_at,
            receipt_template: format!("receipt-{command_id}").into_bytes(),
        });
    (context, identity, current.revision)
}

#[tokio::test]
async fn completing_human_task_commits_its_control_receipt_with_the_transition() {
    // Arrange
    let (engine, _queue, _human_tasks, view, _wake) =
        prepared_post_gate("skip", "fail", "fail", false).await;
    let (context, identity, revision) =
        claimed_human_task_receipt_context(&engine, &view.execution, "approve-command").await;

    // Act
    let (_, transitioned) = engine
        .complete_human_task(
            &context,
            &view.execution,
            "approve-order",
            HumanTaskCompletion {
                input: json!({"approved": true}),
                ..HumanTaskCompletion::default()
            },
        )
        .await
        .expect("complete human task");
    let committed = engine
        .store
        .lookup_scoped_control_receipt(&identity)
        .await
        .expect("lookup committed receipt")
        .expect("receipt committed with the transition");

    // Assert
    assert!(transitioned.revision > revision);
    assert_eq!(committed.applied_revision, Some(transitioned.revision));
    assert!(committed.applied_at.is_some());
    assert_eq!(committed.receipt, b"receipt-approve-command");
}

#[tokio::test]
async fn rejecting_human_task_commits_its_control_receipt_with_the_transition() {
    // Arrange
    let (engine, _queue, _human_tasks, view, _wake) =
        prepared_post_gate("skip", "fail", "fail", false).await;
    let (context, identity, revision) =
        claimed_human_task_receipt_context(&engine, &view.execution, "reject-command").await;

    // Act
    let (_, transitioned) = engine
        .reject_human_task(
            &context,
            &view.execution,
            "approve-order",
            HumanTaskCompletion {
                input: json!({"approved": false}),
                reason: Some("review rejected".into()),
                ..HumanTaskCompletion::default()
            },
        )
        .await
        .expect("reject human task");
    let committed = engine
        .store
        .lookup_scoped_control_receipt(&identity)
        .await
        .expect("lookup committed receipt")
        .expect("receipt committed with the transition");

    // Assert
    assert!(transitioned.revision > revision);
    assert_eq!(committed.applied_revision, Some(transitioned.revision));
    assert!(committed.applied_at.is_some());
}

#[tokio::test]
async fn cancelling_human_task_commits_its_control_receipt_with_the_transition() {
    // Arrange
    let (engine, _queue, _human_tasks, view, _wake) =
        prepared_post_gate("skip", "fail", "continue", false).await;
    let (context, identity, revision) =
        claimed_human_task_receipt_context(&engine, &view.execution, "cancel-command").await;

    // Act
    let (_, transitioned) = engine
        .cancel_human_task(
            &context,
            &view.execution,
            "approve-order",
            "approval no longer needed",
        )
        .await
        .expect("cancel human task");
    let committed = engine
        .store
        .lookup_scoped_control_receipt(&identity)
        .await
        .expect("lookup committed receipt")
        .expect("receipt committed with the transition");

    // Assert
    assert!(transitioned.revision > revision);
    assert_eq!(committed.applied_revision, Some(transitioned.revision));
    assert!(committed.applied_at.is_some());
}

#[tokio::test]
async fn rejecting_post_approval_with_skip_hides_the_result_and_rejects_duplicates() {
    // Arrange
    let (engine, queue, _human_tasks, view, _wake) =
        prepared_post_gate("skip", "fail", "fail", false).await;

    // Act
    let cancellation = engine
        .cancel_human_task(
            &NodeContext::new(),
            &view.execution,
            "approve-order",
            "not authorized for approval",
        )
        .await;
    let receipt = engine
        .reject_human_task(
            &NodeContext::new(),
            &view.execution,
            "approve-order",
            HumanTaskCompletion {
                input: json!({"approved": false}),
                reason: Some("manual rejection".into()),
                ..HumanTaskCompletion::default()
            },
        )
        .await
        .expect("reject task");
    let duplicate = engine
        .complete_human_task(
            &NodeContext::new(),
            &view.execution,
            "approve-order",
            HumanTaskCompletion {
                input: json!({"approved": true}),
                ..HumanTaskCompletion::default()
            },
        )
        .await;
    let wake = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("durable rejection wake")
        .remove(0)
        .job;
    engine
        .handle_job(&NodeContext::new(), wake)
        .await
        .expect("rejection wake");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");
    // Assert
    assert!(cancellation.is_err());
    assert!(!receipt.0.duplicate);
    assert!(duplicate.is_err());
    assert_eq!(result.nodes["submit"].status, NodeStatus::Skipped);
    assert_eq!(result.nodes["submit"].held_output, None);
    assert_eq!(result.nodes["approve"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["after"].status, NodeStatus::Running);
    assert_eq!(
        result.nodes["submit"].skip_reason,
        Some(SkipReason::PostApprovalRejected)
    );
}

#[tokio::test]
async fn rejecting_post_approval_with_compensation_schedules_only_the_compensator() {
    // Arrange
    let (engine, queue, _human_tasks, view, _wake) =
        prepared_post_gate("compensate", "fail", "fail", true).await;

    // Act
    engine
        .reject_human_task(
            &NodeContext::new(),
            &view.execution,
            "approve-order",
            HumanTaskCompletion {
                input: json!({"approved": false}),
                ..HumanTaskCompletion::default()
            },
        )
        .await
        .expect("reject task");
    let wake = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("durable rejection wake")
        .remove(0)
        .job;
    engine
        .handle_job(&NodeContext::new(), wake)
        .await
        .expect("rejection wake");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");
    let queued = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("compensator job")
        .remove(0)
        .job;

    // Assert
    assert_eq!(result.status, WorkflowStatus::Compensating);
    assert_eq!(result.nodes["submit"].status, NodeStatus::Compensating);
    assert_eq!(result.nodes["undo"].status, NodeStatus::Running);
    assert_eq!(result.state["statuses"]["after"], "pending");
    assert_eq!(queued.node.id, "undo");
    assert!(matches!(queued.kind, JobKind::Compensate { .. }));
}

#[tokio::test]
async fn expiring_post_approval_with_fail_keeps_the_result_held() {
    // Arrange
    let (engine, _queue, human_tasks, view, wake) =
        prepared_post_gate("skip", "fail", "fail", false).await;

    // Act
    human_tasks
        .expire_task(&NodeContext::new(), &view.execution, "approve-order")
        .await
        .expect("expire task");
    engine
        .handle_wake(
            &NodeContext::new(),
            wake,
            WakeReason::HumanTask,
            WakePayload {
                event: JsonMap::from_iter([("state".into(), json!("expired"))]),
                ..WakePayload::default()
            },
        )
        .await
        .expect("expiry wake");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Failed);
    assert_eq!(result.nodes["approve"].status, NodeStatus::Failed);
    assert!(result.nodes["submit"].output.is_empty());
    assert!(result.nodes["submit"].held_output.is_some());
    assert_eq!(result.state["statuses"]["after"], "skipped");
}

#[tokio::test]
async fn delayed_init_hook_wake_persists_the_hook_result() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "delayed-init-hook".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    document.hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut hook = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("hook job");
    engine
        .handle_job(&NodeContext::new(), hook.remove(0).job)
        .await
        .expect("hook suspension");
    let mut wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .expect("hook wake");
    let wake_job = wake.remove(0).job;

    // Act
    engine
        .handle_hook_wake(
            &NodeContext::new(),
            wake_job.clone(),
            HookMoment::Init,
            WakeReason::Timer,
            WakePayload::default(),
        )
        .await
        .expect("hook wake");
    engine
        .handle_hook_wake(
            &NodeContext::new(),
            wake_job,
            HookMoment::Init,
            WakeReason::Timer,
            WakePayload::default(),
        )
        .await
        .expect("duplicate hook wake");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert!(
        result
            .hook_results
            .iter()
            .any(|hook| hook.moment == HookMoment::Init)
    );
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.node_id == "__flektor_hook:init:init")
    );
}

#[tokio::test]
async fn timeout_wake_marks_a_waiting_delay_as_failed() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "timeout-delay".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["delay".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "delay".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1000}).as_object().unwrap().clone(),
            policies: serde_json::from_value(json!({"timeout": 1})).unwrap(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();

    // Act
    let mut initial = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .unwrap();
    let mut wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(2))
        .await
        .unwrap();
    engine
        .handle_wake(
            &NodeContext::new(),
            wake.remove(0).job,
            WakeReason::Timeout,
            WakePayload::default(),
        )
        .await
        .unwrap();
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();

    // Assert
    assert_eq!(result.nodes["delay"].status, NodeStatus::Failed);
    assert_eq!(result.nodes["delay"].error, "wait timed out");
    assert_eq!(result.status, WorkflowStatus::Failed);
}

#[tokio::test]
async fn lock_wake_requeues_a_waiting_job_as_an_extension_wake() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "lock-wake".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["delay".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "delay".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1000}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        }],
    );
    engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();

    // Act
    let mut initial = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .unwrap();
    let mut wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(2))
        .await
        .unwrap();
    engine
        .handle_wake(
            &NodeContext::new(),
            wake.remove(0).job,
            WakeReason::Lock,
            WakePayload::default(),
        )
        .await
        .unwrap();
    let mut retry = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();

    // Assert
    assert!(matches!(
        retry.remove(0).job.kind,
        JobKind::ExtensionWake { .. }
    ));
}

/// Suspends one `core.wait_event` step that asks for a day, and returns how long it really waits.
async fn event_wait_duration(policies: NodePolicies) -> chrono::Duration {
    let queue = VolatileJobQueue::new(16);
    let ports = RuntimePorts {
        scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
        events: Some(VolatileEventBus::new(queue.clone())),
        ..RuntimePorts::default()
    };
    let engine = engine_with_ports(queue.clone(), ports);
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "long-wait".into(),
            entry: vec!["wait".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "wait".into(),
            operation: Operation::WaitEvent,
            input: JsonMap::from_iter([
                ("eventName".into(), json!("order.created")),
                ("correlationKey".into(), json!("order-1")),
                ("timeoutMs".into(), json!(86_400_000)),
            ]),
            policies,
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");
    let started = chrono::Utc::now();
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .expect("suspend on the event");
    let suspended = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load")
        .expect("execution");
    let subscriptions = suspended.state.subscriptions();
    let expires_at = subscriptions.entries()[0]
        .expires_at
        .expect("the wait expires");
    expires_at - started
}

#[tokio::test]
async fn an_event_wait_lasts_its_own_timeout_when_the_node_declares_no_limit() {
    // Act
    let duration = event_wait_duration(NodePolicies::default()).await;

    // Assert
    assert!(duration > chrono::Duration::hours(23), "{duration}");
}

#[tokio::test]
async fn a_declared_node_limit_still_shortens_an_event_wait() {
    // Act
    let duration = event_wait_duration(NodePolicies {
        timeout: Some(60_000),
        ..NodePolicies::default()
    })
    .await;

    // Assert
    assert!(duration <= chrono::Duration::seconds(61), "{duration}");
}

#[tokio::test]
async fn event_wake_resolves_a_wait_event_with_payload_and_correlation() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let event_bus = VolatileEventBus::new(queue.clone());
    let ports = RuntimePorts {
        scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
        events: Some(event_bus.clone()),
        ..RuntimePorts::default()
    };
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "event-wake-tests".into(),
        planner: Default::default(),
    })
    .unwrap();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "wake-event".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["wait".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "wait".into(),
            operation: Operation::WaitEvent,
            input: json!({
                "eventName": "order.created",
                "correlationKey": "order-1",
                "timeoutMs": 1000
            })
            .as_object()
            .unwrap()
            .clone(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();

    // Act
    let mut initial = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .unwrap();
    event_bus
        .deliver(
            &NodeContext::new(),
            "order.created",
            "order-1",
            JsonMap::from_iter([("orderId".into(), json!(7))]),
        )
        .await
        .unwrap();
    let mut wake = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_wake(
            &NodeContext::new(),
            wake.remove(0).job,
            WakeReason::Event,
            WakePayload {
                event_name: Some("order.created".into()),
                correlation_digest: Some(SubscriptionKind::correlation_digest("order-1")),
                event: JsonMap::from_iter([("orderId".into(), json!(7))]),
                ..WakePayload::default()
            },
        )
        .await
        .unwrap();
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();

    // Assert
    assert_eq!(result.nodes["wait"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["wait"].output["event"]["orderId"], 7);
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::WaitWoken)
    );
}

#[tokio::test]
async fn a_non_matching_event_keeps_the_wait_open_until_a_matching_event_arrives() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let event_bus = VolatileEventBus::new(queue.clone());
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
            events: Some(event_bus.clone()),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "event-match-tests".into(),
        planner: Default::default(),
    })
    .unwrap();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "wait-match".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["wait".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "wait".into(),
            operation: Operation::WaitEvent,
            input: json!({
                "eventName": "order.created",
                "correlationKey": "order-1",
                "timeoutMs": 1000,
                "match": {"$eq": ["@event.kind", "order"]}
            })
            .as_object()
            .unwrap()
            .clone(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .expect("wait suspension");
    let suspended = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("suspended view")
        .expect("suspended execution");
    assert_eq!(
        suspended.nodes["wait"].status,
        NodeStatus::Waiting,
        "{}",
        suspended.nodes["wait"].error
    );

    // Act
    event_bus
        .deliver(
            &NodeContext::new(),
            "order.created",
            "order-1",
            JsonMap::from_iter([("kind".into(), json!("invoice"))]),
        )
        .await
        .expect("non-matching event");
    let mut wakes = queue
        .receive_batch(&due_context(&queue), 2)
        .await
        .expect("timeout and event wakes");
    assert_eq!(
        wakes
            .iter()
            .map(|delivery| delivery.job.execution.clone())
            .collect::<Vec<_>>(),
        vec![view.execution.clone(), view.execution.clone()]
    );
    let event_job = wakes.pop().expect("event wake").job;
    assert_eq!(event_job.execution, view.execution);
    let (event_reason, event_payload) = match event_job.kind.clone() {
        JobKind::Wake { reason, payload } => (reason, payload),
        _ => panic!("expected event wake"),
    };
    assert_eq!(event_reason, WakeReason::Event);
    assert_eq!(event_payload.event["kind"], "invoice");
    assert_eq!(
        event_job.node.input["match"],
        json!({"$eq": ["@event.kind", "order"]})
    );
    engine
        .handle_wake(&NodeContext::new(), event_job, event_reason, event_payload)
        .await
        .expect("non-matching wake");
    let waiting = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("waiting view")
        .expect("waiting execution");
    event_bus
        .deliver(
            &NodeContext::new(),
            "order.created",
            "order-1",
            JsonMap::from_iter([("kind".into(), json!("order"))]),
        )
        .await
        .expect("matching event");
    let mut matching_wake = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("matching wake");
    let matching_job = matching_wake.remove(0).job;
    let duplicate_job = matching_job.clone();
    let (matching_reason, matching_payload) = match matching_job.kind.clone() {
        JobKind::Wake { reason, payload } => (reason, payload),
        _ => panic!("expected matching wake"),
    };
    store.fail_next_commits(1);
    engine
        .handle_wake(
            &NodeContext::new(),
            matching_job,
            matching_reason.clone(),
            matching_payload.clone(),
        )
        .await
        .expect("matching wake");
    engine
        .handle_wake(
            &NodeContext::new(),
            duplicate_job,
            matching_reason,
            matching_payload,
        )
        .await
        .expect("duplicate matching wake");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("result view")
        .expect("result execution");

    // Assert
    assert_eq!(waiting.nodes["wait"].status, NodeStatus::Waiting);
    assert!(waiting.state.subscriptions().active_for("wait").is_some());
    assert_eq!(result.nodes["wait"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["wait"].output["event"]["kind"], "order");
    assert_eq!(
        result
            .timeline
            .iter()
            .filter(|entry| entry.kind == EventKind::WaitWoken)
            .count(),
        1
    );
}

async fn run_wait_timeout_outcome() -> ExecutionView {
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "wait-timeout".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["wait".into()],
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "wait".into(),
                operation: Operation::WaitEvent,
                input: json!({
                    "eventName": "order.created",
                    "correlationKey": "order-1",
                    "timeoutMs": 1000
                })
                .as_object()
                .unwrap()
                .clone(),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "timeout_route".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "success_route".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );
    document.edges = vec![
        Edge {
            from: Endpoint::node("wait"),
            to: Endpoint::node("timeout_route"),
            on: Some(EdgeOutcome::TimedOut),
            when: None,
            error: None,
        },
        Edge {
            from: Endpoint::node("wait"),
            to: Endpoint::node("success_route"),
            on: Some(EdgeOutcome::Succeeded),
            when: None,
            error: None,
        },
    ];
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .expect("wait suspension");
    let mut wake = queue
        .receive_batch(&due_context(&queue), 1)
        .await
        .expect("timeout wake");
    let wake_job = wake.remove(0).job;
    let wake_payload = match wake_job.kind.clone() {
        JobKind::Wake { payload, .. } => payload,
        _ => panic!("expected timeout wake"),
    };
    engine
        .handle_wake(
            &NodeContext::new(),
            wake_job,
            WakeReason::Timer,
            wake_payload,
        )
        .await
        .expect("timeout wake");
    let mut route_jobs = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("timeout route job");
    let route_job = route_jobs.remove(0).job;
    assert_eq!(route_job.node.id, "timeout_route");
    engine
        .handle_run(&NodeContext::new(), route_job)
        .await
        .expect("timeout route");
    engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("result view")
        .expect("result execution")
}

#[tokio::test]
async fn a_suspending_wait_routes_timeout_as_a_successful_timed_out_outcome() {
    // Arrange
    let result = run_wait_timeout_outcome().await;

    // Act
    let wait_node = &result.nodes["wait"];

    // Assert
    assert_eq!(wait_node.status, NodeStatus::Succeeded);
    assert_eq!(wait_node.output["matched"], false);
    assert_eq!(wait_node.output["timedOut"], true);
    assert_eq!(result.nodes["timeout_route"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["success_route"].status, NodeStatus::Skipped);
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert!(
        result
            .timeline
            .iter()
            .filter(|entry| entry.kind == EventKind::WaitTimedOut && entry.node_id == "wait")
            .count()
            == 1
    );
}

#[tokio::test]
async fn an_open_wait_query_returns_the_durable_subscription_snapshot() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let event_bus = VolatileEventBus::new(queue.clone());
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
            events: Some(event_bus),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "open-wait-tests".into(),
        planner: Default::default(),
    })
    .unwrap();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "open-wait".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["wait".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "wait".into(),
            operation: Operation::WaitEvent,
            input: json!({
                "eventName": "order.created",
                "correlationKey": "order-1",
                "timeoutMs": 1000
            })
            .as_object()
            .unwrap()
            .clone(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");

    // Act
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .expect("wait suspension");
    let open = store
        .open_waits(&NodeContext::new(), &view.execution)
        .await
        .expect("open waits");

    // Assert
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].node, "wait");
    assert_eq!(open[0].event, "order.created");
    assert_eq!(open[0].correlation, "order-1");
    assert!(open[0].expires_at.is_some());
    assert!(open[0].state.is_active());
}

#[tokio::test]
async fn promise_error_wake_fails_the_init_hook_with_an_observable_error() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "promise-init-hook".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    document.hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut hook = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("hook job");
    engine
        .handle_job(&NodeContext::new(), hook.remove(0).job)
        .await
        .expect("hook suspension");
    let wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .expect("hook wake");

    // Act
    engine
        .handle_hook_wake(
            &NodeContext::new(),
            wake[0].job.clone(),
            HookMoment::Init,
            WakeReason::Promise,
            WakePayload {
                promise_error: Some(json!({"message": "promise failed"})),
                ..WakePayload::default()
            },
        )
        .await
        .expect("promise hook wake");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Failed);
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.error_message == "promise failed")
    );
}

#[tokio::test]
async fn repeat_hook_wake_requeues_the_pending_hook_job() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "repeat-init-hook".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    document.hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut hook = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("hook job");
    engine
        .handle_job(&NodeContext::new(), hook.remove(0).job)
        .await
        .expect("hook suspension");
    let wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .expect("hook wake");

    // Act
    engine
        .handle_hook_wake(
            &NodeContext::new(),
            wake[0].job.clone(),
            HookMoment::Init,
            WakeReason::Repeat,
            WakePayload::default(),
        )
        .await
        .expect("repeat hook wake");
    let queued = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("requeued hook");

    // Assert
    assert!(matches!(
        queued[0].job.kind,
        JobKind::Hook {
            moment: HookMoment::Init
        }
    ));
}

#[tokio::test]
async fn repeat_wake_requeues_the_node_and_persists_the_next_iteration() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_wait_ports(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "repeat-wake".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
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
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .expect("first iteration");
    let mut wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .expect("repeat wake");
    let wake_job = wake.remove(0).job;

    // Act
    engine
        .handle_wake(
            &NodeContext::new(),
            wake_job,
            WakeReason::Repeat,
            WakePayload::default(),
        )
        .await
        .expect("repeat wake");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Running);
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::WaitWoken)
    );
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::NodeStarted)
    );
    assert!(queue.pending() > 0);
}

#[tokio::test]
async fn repeat_wake_without_repeat_state_keeps_the_waiting_node_unchanged() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_wait_ports(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "repeat-wake-no-state".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["delay".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "delay".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1000}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut initial = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("initial job");
    engine
        .handle_run(&NodeContext::new(), initial.remove(0).job)
        .await
        .expect("delay suspension");
    let mut wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .expect("timer wake");

    // Act
    engine
        .handle_wake(
            &NodeContext::new(),
            wake.remove(0).job,
            WakeReason::Repeat,
            WakePayload::default(),
        )
        .await
        .expect("repeat wake without state");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["delay"].status, NodeStatus::Waiting);
    assert_eq!(result.status, WorkflowStatus::Running);
    assert_eq!(queue.pending(), 0);
}

#[tokio::test]
async fn a_timer_wake_commits_ready_nodes_and_releases_the_wake_claim() {
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "wake-chain".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["delay".into()],
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "delay".into(),
                operation: Operation::Delay,
                input: json!({"durationMs": 1}).as_object().unwrap().clone(),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );
    let mut document = document;
    document.edges = vec![Edge {
        from: Endpoint::node("delay"),
        to: Endpoint::node("mapping"),
        on: None,
        when: None,
        error: None,
    }];
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let initial = queue.receive(&NodeContext::new()).await.expect("delay job");
    engine
        .handle_run(&NodeContext::new(), initial.job)
        .await
        .expect("delay suspension");
    let wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .expect("timer wake")
        .remove(0);

    engine
        .handle_wake(
            &NodeContext::new(),
            wake.job,
            WakeReason::Timer,
            WakePayload::default(),
        )
        .await
        .expect("timer wake");
    let next = queue
        .receive(&NodeContext::new())
        .await
        .expect("mapping job");

    assert_eq!(next.job.node.id, "mapping");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");
    assert_eq!(result.nodes["delay"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Running);
}

#[tokio::test]
async fn a_condition_after_a_wait_resolves_its_function_before_it_can_fail() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let function_port = Arc::new(AllowExpressionFunctionPort {
        batches: Mutex::new(Vec::new()),
    });
    let mut engine = engine_with_wait_ports(queue.clone());
    engine
        .ports
        .insert_connector::<ExpressionFunctionConnectorKey>(function_port.clone());
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "wake-function".into(),
            entry: vec!["delay".into()],
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "delay".into(),
                operation: Operation::Delay,
                input: json!({"durationMs": 1}).as_object().unwrap().clone(),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );
    document.functions.push(WorkflowFunction {
        name: "app.is_allowed".into(),
        version: "1".into(),
        args: 0,
        args_schema: None,
        result_schema: None,
    });
    document.edges = vec![Edge {
        from: Endpoint::node("delay"),
        to: Endpoint::node("mapping"),
        on: None,
        when: json!({"$call": {"fn": "app.is_allowed", "args": []}})
            .as_object()
            .cloned(),
        error: None,
    }];
    let context = NodeContext::new();
    let view = engine
        .start_view_with_options(
            &context,
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let initial = queue.receive(&context).await.expect("delay job");
    engine
        .handle_run(&context, initial.job)
        .await
        .expect("delay suspension");
    let wake = queue
        .receive_batch_wait(&context, 1, Duration::from_secs(5))
        .await
        .expect("timer wake")
        .remove(0);

    // Act
    engine
        .handle_wake(
            &context,
            wake.job,
            WakeReason::Timer,
            WakePayload::default(),
        )
        .await
        .expect("wake");

    // Assert
    let result = engine
        .load(&context, &view.execution)
        .await
        .expect("load result")
        .expect("result view");
    let batches = function_port
        .batches
        .lock()
        .unwrap_or_else(SyncPoisonError::into_inner)
        .len();
    assert_eq!(batches, 1);
    assert_eq!(result.nodes["delay"].status, NodeStatus::Succeeded);
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Running);
}

#[tokio::test]
async fn a_paused_wake_is_released_and_recorded_as_a_requested_wake() {
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let ports = RuntimePorts {
        scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
        events: Some(VolatileEventBus::new(queue.clone())),
        ..RuntimePorts::default()
    };
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "paused-wake-tests".into(),
        planner: Default::default(),
    })
    .unwrap();
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "paused-wake".into(),
                    event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                    entry: vec!["delay".into()],
                    ..Workflow::default()
                },
                vec![NodeDefinition {
                    id: "delay".into(),
                    operation: Operation::Delay,
                    input: json!({"durationMs": 1}).as_object().unwrap().clone(),
                    ..NodeDefinition::default()
                }],
            ),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let initial = queue.receive(&NodeContext::new()).await.expect("delay job");
    engine
        .handle_run(&NodeContext::new(), initial.job)
        .await
        .expect("delay suspension");
    let mut paused = store
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load paused view")
        .expect("paused view");
    paused.control.pause_requested = true;
    store.restore_view(paused).expect("restore paused view");
    let wake = queue
        .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
        .await
        .expect("timer wake")
        .remove(0);

    engine
        .handle_wake(
            &NodeContext::new(),
            wake.job,
            WakeReason::Timer,
            WakePayload::default(),
        )
        .await
        .expect("paused wake");
    let paused_result = store
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load paused result")
        .expect("paused result");
    assert!(
        paused_result
            .state
            .subscriptions()
            .active_for("delay")
            .and_then(|subscription| subscription.requested_wake.as_ref())
            .is_some()
    );
}

#[tokio::test]
async fn hook_wakes_map_event_promise_timeout_lock_and_human_payloads() {
    let cases = [
        (
            WakeReason::Event,
            WakePayload {
                event_name: Some("hook.event".into()),
                correlation_digest: Some("digest".into()),
                event: JsonMap::from_iter([("value".into(), json!(1))]),
                ..WakePayload::default()
            },
        ),
        (
            WakeReason::Promise,
            WakePayload {
                promise_value: Some(json!(2)),
                ..WakePayload::default()
            },
        ),
        (WakeReason::Timeout, WakePayload::default()),
        (WakeReason::Lock, WakePayload::default()),
        (
            WakeReason::HumanTask,
            WakePayload {
                event: JsonMap::from_iter([("state".into(), json!("completed"))]),
                ..WakePayload::default()
            },
        ),
    ];
    for (index, (reason, payload)) in cases.into_iter().enumerate() {
        let queue = VolatileJobQueue::new(8);
        let engine = engine_with_wait_ports(queue.clone());
        let mut document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: format!("hook-wake-{index}"),
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                entry: vec!["mapping".into()],
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }],
        );
        document.hooks.init = Some(Box::new(NodeDefinition {
            id: "init".into(),
            operation: Operation::Delay,
            input: json!({"durationMs": 1}).as_object().unwrap().clone(),
            ..NodeDefinition::default()
        }));
        engine
            .start_view_with_options(
                &NodeContext::new(),
                document,
                JsonMap::new(),
                JsonMap::new(),
                StartOptions::default(),
            )
            .await
            .expect("start hook workflow");
        let hook = queue.receive(&NodeContext::new()).await.expect("hook job");
        engine
            .handle_job(&NodeContext::new(), hook.job)
            .await
            .expect("hook suspension");
        let wake = queue
            .receive_batch_wait(&NodeContext::new(), 1, Duration::from_secs(5))
            .await
            .expect("hook wake")
            .remove(0);
        engine
            .handle_hook_wake(
                &NodeContext::new(),
                wake.job,
                HookMoment::Init,
                reason,
                payload,
            )
            .await
            .expect("hook wake");
    }
}

#[tokio::test]
async fn init_hook_completion_releases_the_workflow_into_its_initial_job() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "init-hook".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    document.hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();

    // Act
    let mut init = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_job(&NodeContext::new(), init.remove(0).job)
        .await
        .unwrap();
    let mut mapping = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_job(&NodeContext::new(), mapping.remove(0).job)
        .await
        .unwrap();
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();

    // Assert
    assert!(
        result
            .hook_results
            .iter()
            .any(|hook| hook.moment == HookMoment::Init)
    );
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    assert_eq!(result.status, WorkflowStatus::Succeeded);
}

#[tokio::test]
async fn terminal_exit_hook_completion_persists_the_terminal_workflow_state() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "exit-hook".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    document.hooks = LifecycleHooks {
        exit: Some(Box::new(NodeDefinition {
            id: "exit".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();

    // Act
    let mut mapping = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_job(&NodeContext::new(), mapping.remove(0).job)
        .await
        .unwrap();
    let mut exit = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    engine
        .handle_job(&NodeContext::new(), exit.remove(0).job)
        .await
        .unwrap();
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();

    // Assert
    assert!(
        result
            .hook_results
            .iter()
            .any(|hook| hook.moment == HookMoment::Exit)
    );
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert!(result.finished_at.is_some());
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::WorkflowFinished)
    );
}

#[tokio::test]
async fn hook_runner_rejects_state_continue_and_control_outcomes() {
    let outcomes = [
        (
            RunOutcome::CompleteWithState {
                output: Output::default(),
                state_mutation: StateMutation {
                    scope: StateScope::Execution(ExecutionRef::new("hook-state", "run-0").unwrap()),
                    operations: Vec::new(),
                    fencing_token: None,
                },
            },
            "STATE cannot run",
        ),
        (
            RunOutcome::ContinueAsNew(ContinueAsNew {
                next_run_id: "next".into(),
                event: json!({}),
                context: json!({}),
                variables: json!({}),
                metadata: json!({}),
            }),
            "CONTINUE_AS_NEW cannot run",
        ),
        (
            RunOutcome::Control(ControlRequest::StartTry {
                control_id: "nested".into(),
                parent_node: "parent".into(),
                body: Vec::new(),
                compensate: Vec::new(),
                finally: Vec::new(),
            }),
            "control nodes are not valid",
        ),
    ];
    for (index, (outcome, expected)) in outcomes.into_iter().enumerate() {
        let queue = VolatileJobQueue::new(8);
        let engine = engine_with_outcome(queue.clone(), outcome);
        let mut document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: format!("hook-outcome-{index}"),
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                entry: vec!["mapping".into()],
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }],
        );
        document.hooks.init = Some(Box::new(NodeDefinition {
            id: "init".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }));
        engine
            .start_view_with_options(
                &NodeContext::new(),
                document,
                JsonMap::new(),
                JsonMap::new(),
                StartOptions::default(),
            )
            .await
            .unwrap();
        let mut delivery = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
        let error = engine
            .handle_job(&NodeContext::new(), delivery.remove(0).job)
            .await
            .expect_err("invalid hook outcome");
        assert!(
            error.to_string().contains("<redacted>"),
            "rejection for {expected} must hide the supplied message"
        );
    }
}

#[tokio::test]
async fn durable_node_outcome_persists_control_and_extension_state_suspension() {
    let queue = VolatileJobQueue::new(16);
    let engine = engine_with_wait_ports(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "persist-outcomes".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let mut delivery = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    let job = delivery.remove(0).job;
    let claim_context = NodeContext::new().with_execution(
        &job.execution,
        &job.invocation_id,
        &ExecutionContext {
            execution: job.execution.clone(),
            invocation_id: job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    engine.claim(&claim_context, &job).await.unwrap().unwrap();
    let node = view.definition.node("mapping").unwrap().clone();
    let planner = engine.new_planner_for_view(&view).unwrap();
    let attempt = AttemptResult {
        attempt: 1,
        max_attempts: 1,
        history: Vec::new(),
        failure: None,
        finished_at: None,
        retry_deadline_at: None,
        retry_scheduled: false,
        debug_suspension: false,
    };

    let control = engine
        .persist_run_outcome(
            RunJob {
                context: &claim_context,
                job: &job,
            },
            &node,
            &planner,
            &view,
            RunOutcome::Control(ControlRequest::StartTry {
                control_id: "try-direct".into(),
                parent_node: "mapping".into(),
                body: Vec::new(),
                compensate: Vec::new(),
                finally: Vec::new(),
            }),
            RunAttempt {
                run_err: None,
                attempt: attempt.clone(),
                expression_function_results: Vec::new(),
            },
        )
        .await;
    assert!(control.is_ok(), "{control:?}");

    let current = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();
    let control_job = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .unwrap()
        .remove(0)
        .job;
    let control_context = NodeContext::new().with_execution(
        &control_job.execution,
        &control_job.invocation_id,
        &ExecutionContext {
            execution: control_job.execution.clone(),
            invocation_id: control_job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    let suspended = engine
        .persist_run_outcome(
            RunJob {
                context: &control_context,
                job: &control_job,
            },
            &node,
            &planner,
            &current,
            RunOutcome::SuspendWithExtensionState {
                request: SuspendRequest::Timer {
                    duration: Duration::from_secs(1),
                },
                state_patch: Default::default(),
            },
            RunAttempt {
                run_err: None,
                attempt,
                expression_function_results: Vec::new(),
            },
        )
        .await;
    assert!(suspended.is_ok());
}

#[tokio::test]
async fn durable_retry_persists_attempts_and_requeues_the_same_node() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let mut ports = ports_with_span_sink(Arc::new(RecordingSpanSink(Arc::clone(&recorded))));
    ports.scheduler = Some(VolatileScheduler::new(queue.clone(), None));
    ports.events = Some(VolatileEventBus::new(queue.clone()));
    let engine = engine_with_ports(queue.clone(), ports);
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "durable-retry".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let mut delivery = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    let job = delivery.remove(0).job;
    let claim_context = NodeContext::new().with_execution(
        &job.execution,
        &job.invocation_id,
        &ExecutionContext {
            execution: job.execution.clone(),
            invocation_id: job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    engine.claim(&claim_context, &job).await.unwrap().unwrap();
    let node = view.definition.node("mapping").unwrap().clone();
    let planner = engine.new_planner_for_view(&view).unwrap();
    let retry_deadline = Utc::now() + chrono::Duration::seconds(30);
    let attempt = AttemptResult {
        attempt: 1,
        max_attempts: 3,
        history: vec![AttemptRecord {
            attempt: 1,
            status: AttemptStatus::Retrying,
            error: "transient failure".into(),
            failure: Some(NodeFailure::new(
                ErrorCode::NodeFailed,
                "transient failure",
                FailureBehavior::retry(),
            )),
            at: Utc::now(),
            ..AttemptRecord::default()
        }],
        failure: None,
        finished_at: None,
        retry_deadline_at: Some(retry_deadline),
        retry_scheduled: true,
        debug_suspension: false,
    };

    // Act
    engine
        .persist_run_outcome(
            RunJob {
                context: &claim_context,
                job: &job,
            },
            &node,
            &planner,
            &view,
            RunOutcome::Suspend(SuspendRequest::Retry {
                duration: Duration::from_millis(1),
                deadline_at: Some(retry_deadline),
            }),
            RunAttempt {
                run_err: None,
                attempt,
                expression_function_results: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(recorded.lock().expect("span lock").len(), 1);
    let waiting = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();
    let wake = queue.receive(&due_context(&queue)).await.unwrap().job;
    engine
        .handle_wake(
            &NodeContext::new(),
            wake,
            WakeReason::Timer,
            WakePayload {
                event: JsonMap::from_iter([("retry".into(), Value::Bool(true))]),
                ..WakePayload::default()
            },
        )
        .await
        .unwrap();
    let requeued = queue.receive(&NodeContext::new()).await.unwrap().job;
    let running = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();

    // Assert
    assert_eq!(waiting.nodes["mapping"].status, NodeStatus::Waiting);
    assert_eq!(waiting.nodes["mapping"].attempts, 1);
    assert_eq!(waiting.nodes["mapping"].attempt_history.len(), 1);
    assert_eq!(
        waiting.nodes["mapping"].retry_deadline_at,
        Some(retry_deadline)
    );
    assert!(matches!(requeued.kind, JobKind::Run));
    assert_eq!(running.nodes["mapping"].status, NodeStatus::Running);
    assert!(running.nodes["mapping"].retry_deadline_at.is_some());
    assert!(
        running
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::WaitWoken)
    );

    engine
        .handle_run(&NodeContext::new(), requeued)
        .await
        .unwrap();
    assert_eq!(recorded.lock().expect("span lock").len(), 2);
}

#[tokio::test]
async fn durable_node_input_uses_the_current_transition_clock() {
    // Arrange
    let first_now = "2026-01-02T03:04:05Z".parse::<DateTime<Utc>>().unwrap();
    let second_now = "2026-01-02T03:04:06Z".parse::<DateTime<Utc>>().unwrap();
    let clock = Arc::new(VolatileClock::at(first_now));
    let queue = VolatileJobQueue::new(1);
    let engine = engine_with_clock(queue.clone(), clock.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "durable-node-clock".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            input: json!({"captured": {"$now": []}})
                .as_object()
                .unwrap()
                .clone(),
            ..NodeDefinition::default()
        }],
    );
    let started = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let job = queue.receive(&NodeContext::new()).await.unwrap().job;
    clock.set(second_now);

    // Act
    engine.handle_run(&NodeContext::new(), job).await.unwrap();
    let finished = engine
        .load(&NodeContext::new(), &started.execution)
        .await
        .unwrap()
        .unwrap();

    // Assert
    assert_eq!(finished.metadata.now, Some(second_now));
    assert_eq!(
        finished.nodes["mapping"].output["captured"],
        Value::String(second_now.to_rfc3339())
    );
}

#[cfg(feature = "metrics")]
#[test]
fn skipped_nodes_emit_the_outcome_without_attempts() {
    let runtime = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "metrics-skipped".into(),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            preconditions: vec![Precondition {
                condition: json!({"$eq": [1, 2]})
                    .as_object()
                    .expect("condition")
                    .clone(),
                negate: false,
                id: Some("guard".into()),
            }],
            ..NodeDefinition::default()
        }],
    );
    let local = SnapshotRecorder::default();
    metrics::with_local_recorder(&local, || {
        runtime
            .block_on(
                Runner::new()
                    .with_registry(Arc::new(
                        BuiltinOperators::with_builtins().expect("registry"),
                    ))
                    .run(
                        &NodeContext::new(),
                        document.clone(),
                        JsonMap::new(),
                        JsonMap::new(),
                    ),
            )
            .expect("local execution");
    });
    let durable = SnapshotRecorder::default();
    metrics::with_local_recorder(&durable, || {
        runtime.block_on(async {
            let engine = engine_with_queue(VolatileJobQueue::new(1));
            engine
                .start_view_with_options(
                    &NodeContext::new(),
                    document,
                    JsonMap::new(),
                    JsonMap::new(),
                    StartOptions::default(),
                )
                .await
                .expect("start");
        });
    });
    for recorder in [&local, &durable] {
        let emissions = recorder.emissions();
        assert!(emissions.iter().any(|metric| {
            metric["name"] == "flektor_node_duration_seconds"
                && metric["labels"]
                    .as_array()
                    .expect("labels")
                    .iter()
                    .any(|label| label == &json!(["outcome", "skipped"]))
        }));
        assert!(
            !emissions
                .iter()
                .any(|metric| metric["name"] == "flektor_node_attempts_total")
        );
    }
}

#[cfg(feature = "metrics")]
#[test]
fn local_and_durable_workflows_emit_the_same_completion_series() {
    let runtime = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "metrics-parity".into(),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            input: json!({"values": {"answer": 42}})
                .as_object()
                .expect("input")
                .clone(),
            ..NodeDefinition::default()
        }],
    );
    let local = SnapshotRecorder::default();
    metrics::with_local_recorder(&local, || {
        runtime
            .block_on(
                Runner::new()
                    .with_registry(Arc::new(
                        BuiltinOperators::with_builtins().expect("registry"),
                    ))
                    .run(
                        &NodeContext::new(),
                        document.clone(),
                        JsonMap::new(),
                        JsonMap::new(),
                    ),
            )
            .expect("local execution");
    });
    let durable = SnapshotRecorder::default();
    metrics::with_local_recorder(&durable, || {
        runtime.block_on(async {
            let queue = VolatileJobQueue::new(1);
            let engine = engine_with_queue(queue.clone());
            let context = NodeContext::new();
            engine
                .start_view_with_options(
                    &context,
                    document,
                    JsonMap::new(),
                    JsonMap::new(),
                    StartOptions::default(),
                )
                .await
                .expect("start");
            let job = queue
                .receive_batch(&context, 1)
                .await
                .expect("receive")
                .remove(0)
                .job;
            engine.handle_job(&context, job).await.expect("handle");
        });
    });
    let completion_series = |recorder: &SnapshotRecorder| {
        recorder
            .emissions()
            .into_iter()
            .filter(|metric| {
                matches!(
                    metric["name"].as_str(),
                    Some(
                        "flektor_node_duration_seconds"
                            | "flektor_node_attempts_total"
                            | "flektor_node_queue_wait_seconds"
                            | "flektor_node_attempt_duration_seconds"
                            | "flektor_workflow_duration_seconds"
                            | "flektor_workflow_total"
                    )
                )
            })
            .collect::<Vec<_>>()
    };
    let local = completion_series(&local);
    let durable = completion_series(&durable);
    assert!(!local.is_empty());
    assert_eq!(local, durable);
}

#[cfg(feature = "metrics")]
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "This test updates the checked observability fixture only when explicitly requested."
)]
fn reference_workflow_signals_match_the_observability_snapshot_and_reject_secret_sentinels() {
    // Arrange
    let runtime = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .expect("current-thread runtime");
    let recorder = SnapshotRecorder::default();
    let sentinel = "flektor-observability-secret-sentinel";
    let spans = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let logs = Arc::new(Mutex::new(Vec::new()));
    let ports = RuntimePorts {
        event_sink: Some(Arc::new(RecordingEventSink(Arc::clone(&events)))),
        log_sink: Some(Arc::new(RecordingLogSink(Arc::clone(&logs)))),
        span_sink: Some(Arc::new(RecordingSpanSink(Arc::clone(&spans)))),
        span_sampling_enabled: true,
        span_sampling_rate_basis_points: 10_000,
        summary_events_enabled: true,
        ..RuntimePorts::default()
    };
    let captured = metrics::with_local_recorder(&recorder, || {
        let outcomes = runtime.block_on(ReferenceWorkflow::exercise(ports, sentinel));

        let mut spans_snapshot = spans
            .lock()
            .expect("span capture lock")
            .iter()
            .map(|span| {
                json!({
                    "kind": span.kind.as_str(),
                    "name": span.name,
                    "attributeKeys": span.attributes.keys().collect::<Vec<_>>(),
                })
            })
            .collect::<Vec<_>>();
        spans_snapshot.sort_by_key(Value::to_string);
        let mut logs_snapshot = logs
            .lock()
            .expect("log capture lock")
            .iter()
            .map(|record| {
                json!({
                    "level": format!("{:?}", record.level).to_lowercase(),
                    "message": record.message,
                    "code": record.fields.get("code"),
                    "fieldKeys": record.fields.keys().collect::<Vec<_>>(),
                })
            })
            .collect::<Vec<_>>();
        logs_snapshot.sort_by_key(Value::to_string);
        json!({
            "metrics": recorder.snapshot(),
            "spans": spans_snapshot,
            "logs": logs_snapshot,
            "outcomes": outcomes,
        })
    });

    // Assert
    assert!(!captured["metrics"].as_array().expect("metrics").is_empty());
    let emissions = recorder.emissions();
    let node_operations = emissions
        .iter()
        .filter(|metric| metric["name"] == "flektor_node_duration_seconds")
        .flat_map(|metric| metric["labels"].as_array().expect("labels"))
        .filter(|label| label[0] == "operation")
        .filter_map(|label| label[1].as_str())
        .collect::<BTreeSet<_>>();
    assert!(node_operations.contains("core.mapping"));
    assert!(node_operations.contains("observability.reference"));
    assert!(!captured["spans"].as_array().expect("spans").is_empty());
    assert_eq!(captured["logs"].as_array().expect("logs").len(), 3);
    assert!(!events.lock().expect("event capture lock").is_empty());

    let captured_events = events.lock().expect("event capture lock");
    let retry_finished = captured_events
        .iter()
        .filter(|event| {
            event.event_type == EventKind::NodeFinished && event.node_id.as_deref() == Some("retry")
        })
        .collect::<Vec<_>>();
    assert_eq!(retry_finished.len(), 3);
    for finished in retry_finished {
        assert_eq!(finished.attributes["attempts"], 2);
        assert!(finished.attributes["ready_at"].is_string());
        assert!(finished.attributes["finished_at"].is_string());
        let started = captured_events
            .iter()
            .find(|event| {
                event.event_type == EventKind::NodeStarted
                    && event.execution == finished.execution
                    && event.node_id == finished.node_id
            })
            .expect("NodeStarted event for completed retry node");
        assert_eq!(
            finished.attributes["ready_at"],
            started.occurred_at.to_rfc3339()
        );
        let retry_events = captured_events
            .iter()
            .filter(|event| {
                event.event_type == EventKind::NodeRetrying && event.execution == finished.execution
            })
            .map(|event| {
                json!({
                    "attempt": event.attributes["attempt"],
                    "error": event.attributes["error"],
                })
            })
            .collect::<Vec<_>>();
        let history = finished.attributes["attempt_history"]
            .as_array()
            .expect("complete attempt history");
        assert_eq!(history.len(), 2);
        assert!(history.iter().all(|attempt| {
            attempt.get("input").is_none()
                && attempt.get("input_capture_status").is_none()
                && attempt.get("failure").is_none()
        }));
        let retrying = history
            .iter()
            .filter(|attempt| attempt["status"] == "retrying")
            .map(|attempt| json!({"attempt": attempt["attempt"], "error": attempt["error"]}))
            .collect::<Vec<_>>();
        assert_eq!(retrying, retry_events);
    }
    let terminal_events = captured_events
        .iter()
        .filter(|event| {
            matches!(
                event.event_type,
                EventKind::WorkflowFinished
                    | EventKind::ExecutionTerminated
                    | EventKind::ExecutionCancelled
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(terminal_events.len(), 3);
    for event in terminal_events {
        let summary = event.attributes["summary"]
            .as_array()
            .expect("terminal summary");
        assert!(!summary.is_empty());
        assert!(summary.iter().all(|node| {
            node["status"].is_string()
                && node["attempts"].is_number()
                && node["attempt_history"].is_array()
                && node["node_index"].is_number()
                && node["ready_at"].is_string()
                && node["finished_at"].is_string()
                && node.get("id").is_none()
        }));
    }
    drop(captured_events);

    let all_signals = json!({
        "captured": captured,
        "metricEmissions": recorder.emissions(),
        "events": events.lock().expect("event capture lock").iter().collect::<Vec<_>>(),
        "spans": spans.lock().expect("span capture lock").iter().collect::<Vec<_>>(),
        "logs": logs.lock().expect("log capture lock").iter().collect::<Vec<_>>(),
    })
    .to_string();
    assert!(
        !all_signals.contains(sentinel),
        "a telemetry signal exposed the secret sentinel"
    );

    for metric in recorder.emissions() {
        let name = metric["name"].as_str().expect("metric name");
        let descriptor = MetricCatalog::get(name)
            .unwrap_or_else(|| panic!("uncatalogued metric emission: {name}"));
        assert_eq!(
            metric["kind"].as_str(),
            Some(descriptor.kind.as_str()),
            "metric type differs from its catalog descriptor: {name}"
        );
        let labels = metric["labels"].as_array().expect("metric labels");
        for label in labels {
            let key = label[0].as_str().expect("metric label key");
            assert!(
                descriptor.labels.contains(&key),
                "uncatalogued label {key} on metric {name}"
            );
            assert_ne!(label[1].as_str(), Some(sentinel));
        }
    }

    let mut snapshot: Value = serde_json::from_str(include_str!(
        "../../../../../../contracts/1.0.0/fixtures/observability-snapshot.json"
    ))
    .expect("valid observability snapshot");
    if env::var("UPDATE_OBSERVABILITY_SNAPSHOT").as_deref() == Ok("1") {
        let snapshot_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../contracts/1.0.0/fixtures/observability-snapshot.json");
        assert!(
            snapshot_path.is_file(),
            "snapshot updates must run from the workspace runtime crate"
        );
        snapshot["referenceWorkflow"] = captured;
        fs::write(
            &snapshot_path,
            format!(
                "{}\n",
                serde_json::to_string_pretty(&snapshot).expect("serialize observability snapshot")
            ),
        )
        .expect("update observability snapshot");
    } else {
        assert_eq!(
            snapshot["referenceWorkflow"], captured,
            "reference workflow telemetry differs from contracts/1.0.0/fixtures/observability-snapshot.json; rerun with UPDATE_OBSERVABILITY_SNAPSHOT=1 to review an intentional change"
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum TimelineReaders {
    None,
    Live,
}

#[derive(Default)]
struct SequentialIds {
    next: AtomicUsize,
}

impl IdGenerator for SequentialIds {
    fn new_id(&self) -> String {
        format!("differential-{}", self.next.fetch_add(1, Ordering::SeqCst))
    }
}

fn differential_engine(queue: Arc<VolatileJobQueue>, failure: Option<&str>) -> Engine {
    let base: Arc<dyn Registry> = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let registry: Arc<dyn Registry> = match failure {
        Some(failure) => Arc::new(OutcomeRegistry {
            base,
            outcome: RunOutcome::Complete(Output::default()),
            failure: Some(failure.into()),
        }),
        None => base,
    };
    Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry,
        cache: None,
        clock: Some(Arc::new(VolatileClock::default())),
        id_gen: Some(Arc::new(SequentialIds::default())),
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "timeline-differential".into(),
        planner: Default::default(),
    })
    .expect("differential engine")
}

struct DrivenExecution {
    view: ExecutionView,
    retained: Vec<(ExecutionView, usize)>,
}

fn differential_document(
    workflow_id: &str,
    entry: &[&str],
    nodes: &[&str],
    edges: &[(&str, &str)],
) -> WorkflowDocument {
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: workflow_id.into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: entry.iter().map(|node| (*node).into()).collect(),
            ..Workflow::default()
        },
        nodes
            .iter()
            .map(|node| NodeDefinition {
                id: (*node).into(),
                operation: Operation::Mapping,
                input: JsonMap::from_iter([("node".into(), json!(node))]),
                ..NodeDefinition::default()
            })
            .collect(),
    );
    document.edges = edges
        .iter()
        .map(|(from, to)| Edge {
            from: Endpoint::node(*from),
            to: Endpoint::node(*to),
            on: None,
            when: None,
            error: None,
        })
        .collect();
    document
}

async fn drive_to_terminal(
    engine: &Engine,
    queue: &VolatileJobQueue,
    document: WorkflowDocument,
    readers: TimelineReaders,
) -> DrivenExecution {
    let context = NodeContext::new();
    let started = engine
        .start_view_with_options(
            &context,
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start differential execution");
    let mut retained = Vec::new();
    for _ in 0..256 {
        let deliveries = queue
            .receive_batch(&context, 64)
            .await
            .expect("receive differential jobs");
        if deliveries.is_empty() {
            break;
        }
        for delivery in deliveries {
            engine
                .handle_job(&context, delivery.job)
                .await
                .expect("handle differential job");
            delivery
                .control
                .ack(&context)
                .await
                .expect("ack differential job");
            if readers == TimelineReaders::Live {
                let view = engine
                    .load(&context, &started.execution)
                    .await
                    .expect("load for a live reader")
                    .expect("stored differential view");
                let length = view.timeline.len();
                retained.push((view, length));
            }
        }
    }
    let view = engine
        .load(&context, &started.execution)
        .await
        .expect("load differential result")
        .expect("stored differential result");
    DrivenExecution { view, retained }
}

fn differential_digest(view: &ExecutionView) -> Value {
    json!({
        "status": view.status,
        "revision": view.revision,
        "timeline": serde_json::to_value(&*view.timeline).expect("timeline"),
        "timelineBoundary": view.timeline_boundary,
        "incidents": view.incidents,
        "nodes": nodes_without_durations(serde_json::to_value(&view.nodes).expect("nodes")),
    })
}

/// Drops the measured wall time of each attempt, the only field that differs between two runs on a
/// fixed clock.
fn nodes_without_durations(mut nodes: Value) -> Value {
    for node in nodes
        .as_object_mut()
        .into_iter()
        .flat_map(|nodes| nodes.values_mut())
    {
        for attempt in node
            .get_mut("attemptHistory")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            attempt
                .as_object_mut()
                .map(|attempt| attempt.remove("executionDurationMs"));
        }
    }
    nodes
}

async fn assert_readers_do_not_change_the_result(
    failure: Option<&str>,
    document: WorkflowDocument,
    label: &str,
) -> ExecutionView {
    let unique_queue = VolatileJobQueue::new(64);
    let unique_engine = differential_engine(unique_queue.clone(), failure);
    let shared_queue = VolatileJobQueue::new(64);
    let shared_engine = differential_engine(shared_queue.clone(), failure);

    let unique = drive_to_terminal(
        &unique_engine,
        &unique_queue,
        document.clone(),
        TimelineReaders::None,
    )
    .await;
    let shared = drive_to_terminal(
        &shared_engine,
        &shared_queue,
        document,
        TimelineReaders::Live,
    )
    .await;

    assert!(
        unique.view.status.is_terminal(),
        "{label}: {:?}",
        unique.view.status
    );
    assert_eq!(
        differential_digest(&shared.view),
        differential_digest(&unique.view),
        "{label}"
    );
    assert!(
        !shared.retained.is_empty(),
        "{label}: no live readers were held"
    );
    for (reader, length) in &shared.retained {
        assert_eq!(
            reader.timeline.len(),
            *length,
            "{label}: a reader's timeline changed"
        );
    }
    shared.view
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_fan_out_commits_match_with_and_without_live_timeline_readers() {
    // Arrange
    let document = differential_document(
        "timeline-differential-fan-out",
        &["a", "b", "c", "d"],
        &["a", "b", "c", "d", "join", "after"],
        &[
            ("a", "join"),
            ("b", "join"),
            ("c", "join"),
            ("d", "join"),
            ("join", "after"),
        ],
    );

    // Act
    let view = Box::pin(assert_readers_do_not_change_the_result(
        None, document, "fan-out",
    ))
    .await;

    // Assert
    let first_batch = view
        .timeline
        .iter()
        .filter(|entry| entry.kind == EventKind::NodeStarted && entry.scheduling_batch_index == 0)
        .map(|entry| entry.node_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(first_batch, ["a", "b", "c", "d"]);
    assert_eq!(view.status, WorkflowStatus::Succeeded);
}

#[tokio::test(flavor = "current_thread")]
async fn seeded_chains_and_diamonds_match_with_and_without_live_timeline_readers() {
    for seed in 0..64_u64 {
        // Arrange
        let mut state = seed;
        let mut next = || {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut value = state;
            value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            value ^ (value >> 31)
        };
        let layers = 1 + (next() % 5) as usize;
        let mut names = Vec::new();
        let mut layer_names: Vec<Vec<String>> = Vec::new();
        for layer in 0..layers {
            let width = 1 + (next() % 3) as usize;
            let current = (0..width)
                .map(|index| format!("l{layer}n{index}"))
                .collect::<Vec<_>>();
            names.extend(current.iter().cloned());
            layer_names.push(current);
        }
        let mut edges = Vec::new();
        for pair in layer_names.windows(2) {
            for to in &pair[1] {
                for from in &pair[0] {
                    edges.push((from.clone(), to.clone()));
                }
            }
        }
        let entry = layer_names[0]
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let nodes = names.iter().map(String::as_str).collect::<Vec<_>>();
        let edges = edges
            .iter()
            .map(|(from, to)| (from.as_str(), to.as_str()))
            .collect::<Vec<_>>();
        let document = differential_document(
            &format!("timeline-differential-{seed}"),
            &entry,
            &nodes,
            &edges,
        );

        // Act
        let view = Box::pin(assert_readers_do_not_change_the_result(
            None,
            document,
            &format!("seed {seed}"),
        ))
        .await;

        // Assert
        assert_eq!(view.status, WorkflowStatus::Succeeded, "seed {seed}");
        assert_eq!(
            view.timeline_boundary
                .as_ref()
                .map(|boundary| boundary.length),
            Some(view.timeline.len()),
            "seed {seed}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn failing_concurrent_nodes_derive_the_same_incidents_with_and_without_live_readers() {
    // Arrange
    let document = differential_document(
        "timeline-differential-failure",
        &["left", "right"],
        &["left", "right", "join"],
        &[("left", "join"), ("right", "join")],
    );

    // Act
    let view = Box::pin(assert_readers_do_not_change_the_result(
        Some("differential failure"),
        document,
        "failure",
    ))
    .await;

    // Assert
    assert_eq!(view.status, WorkflowStatus::Failed);
    assert!(!view.incidents.is_empty(), "failed nodes derive incidents");
}

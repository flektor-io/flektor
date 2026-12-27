use crate::contracts::ports::{
    ControlReceiptClaimOutcome, ControlReceiptClaimRequest, ControlReceiptIdentity, RuntimeEvent,
    RuntimeEventSink,
};
use crate::contracts::ports::{
    ExecutionClaimsAndGatesStore, ExecutionControlReceiptStore, ExecutionEventIngressStore,
    ExecutionJournalStore,
};
use crate::domain::node::{
    Breakpoint, BreakpointMode, EventSubscription, SubscriptionKind, SubscriptionState,
    Subscriptions,
};
use crate::domain::state::{
    HumanScalarType, HumanTaskCompletion, HumanTaskSpec, STATE_LIFECYCLE_OUTCOME_STATUS,
    STATE_LIFECYCLE_TERMINAL_ERROR, ScalarField, StateMapExt,
};

use crate::application::operators::BuiltinOperators;
use crate::contracts::ports::HumanTaskPort;
use crate::contracts::ports::{BlobInput, BlobStorePort};
use crate::contracts::ports::{
    EventDelivery, EventDeliveryPolicy, EventDeliveryStatus, JobConsumer, NodeClaimRequest,
    StartRequest,
};
use crate::contracts::ports::{Registry, RuntimePorts};
use crate::control::BreakpointResumeMode;
use crate::domain::context::ControlReceiptContext;
use crate::domain::context::ExecutionContext;
use crate::domain::context::ExecutionRef;
use crate::domain::context::ProductScope;
use crate::domain::context::{Clock, DefinitionHash, InvocationId, TransitionId};
use crate::domain::error::CoreError;
use crate::domain::node::WakeReason;
use crate::domain::node::{HookMoment, LifecycleHooks, NodeDefinition, Operation};
use crate::domain::state::{
    AttemptRecord, ExecutionControl, ExecutionPins, Incident, IncidentState, IncidentType, JobKind,
    JobNodeRef, NORMALIZED_SCHEMA_VERSION, NodeState, RetentionMarks, StreamRunPhase,
    StreamRunState, StreamWindowState, StreamWindowStatus, Timeline, TryRunState, TryStepState,
    TryStepStatus, WakePayload,
};
use crate::domain::state::{STATE_LIFECYCLE_TERMINAL_STATUS, STATE_STATUSES};
use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::SuspensionCause;
use crate::domain::workflow::{AttemptStatus, EventKind, NodeStatus};
use crate::domain::workflow::{Edge, Endpoint, Workflow, WorkflowDocument};
use crate::domain::workflow::{LimitMode, LimitSet};
use crate::engine::Options;
use crate::engine::lifecycle::start::{
    Engine, ExecutionView, Job, NodeContext, NodeProvenance, ReuseDecision, ReusePlan,
    STATE_CLAIMS, STATE_SUBSCRIPTIONS, TimelineEntry, WorkflowStatus, apply_reuse_plan,
    has_unconfirmed_effects, planner_seed, push_control_terminal, put_control_lifecycle_keys,
};
use crate::engine::wiring::WORKFLOW_TIMEOUT_MARKER;
use crate::local::volatile::{
    VolatileBlobStore, VolatileClock, VolatileExecutionStore, VolatileHumanTaskStore,
    VolatileJobQueue, VolatileRegistry,
};
use crate::restart::{
    DurableSeed, JournalRange, RestartAsNewSelector, RestartReceiptOutcome, ReuseEntry, ReuseReason,
};
use crate::restart::{JournalSequence, RestartRequest};
use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, atomic::Ordering};
use std::time::Duration;

struct Harness {
    engine: Engine,
    store: Arc<VolatileExecutionStore>,
    queue: Arc<VolatileJobQueue>,
    blobs: Arc<VolatileBlobStore>,
    human_tasks: Arc<VolatileHumanTaskStore>,
    clock: Arc<VolatileClock>,
}

fn context() -> NodeContext {
    NodeContext::new()
}

async fn claimed_control_context(
    harness: &Harness,
    execution: &ExecutionRef,
    expected_revision: i64,
    command_id: &str,
) -> (NodeContext, ControlReceiptIdentity) {
    let scope = ProductScope::new("test-org", "lifecycle-tests", "test").expect("scope");
    let identity = ControlReceiptIdentity {
        scope: scope.clone(),
        execution: execution.clone(),
        command_id: command_id.into(),
    };
    let ControlReceiptClaimOutcome::Claimed { claim } = harness
        .store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            identity: identity.clone(),
            fingerprint: format!("sha256:{command_id}"),
            owner_id: "lifecycle-control-test".into(),
            lease_ms: 30_000,
        })
        .await
        .expect("claim control receipt")
    else {
        panic!("first control request should own its receipt claim");
    };
    let context = NodeContext::new().with_control_receipt(ControlReceiptContext {
        scope,
        execution: execution.clone(),
        command_id: identity.command_id.clone(),
        fingerprint: claim.fingerprint.clone(),
        expected_revision,
        owner_id: claim.owner_id,
        fence: claim.fence,
        expires_at: claim.expires_at,
        receipt_template: format!("receipt-{command_id}").into_bytes(),
    });
    (context, identity)
}

fn registry() -> Arc<dyn Registry> {
    let base = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    VolatileRegistry::new(Some(base), HashMap::new())
}

fn execution() -> ExecutionRef {
    ExecutionRef::new("lifecycle", "run-0").expect("execution")
}

fn node(name: &str, status: NodeStatus) -> (String, NodeState) {
    (
        name.to_owned(),
        NodeState {
            name: name.to_owned(),
            status,
            ..NodeState::default()
        },
    )
}

fn definition(names: &[&str]) -> WorkflowDocument {
    let entry = names
        .first()
        .map(|name| (*name).to_string())
        .unwrap_or_default();
    WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "lifecycle".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec![entry],
            ..Workflow::default()
        },
        names
            .iter()
            .map(|name| NodeDefinition {
                id: (*name).into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            })
            .collect(),
    )
}

fn view_with(
    status: WorkflowStatus,
    definition: WorkflowDocument,
    nodes: BTreeMap<String, NodeState>,
) -> ExecutionView {
    let statuses = nodes
        .iter()
        .map(|(name, node)| (name.clone(), Value::String(node.status.to_string())))
        .collect::<JsonMap>();
    ExecutionView {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        engine_semantics: ENGINE_SEMANTICS_VERSION,
        pinned_protocol: None,
        program: None,
        random_seed: Some(7),
        generation: 0,
        execution: execution(),
        target: Default::default(),
        definition: Arc::new(definition),
        definition_hash: DefinitionHash::legacy_empty(),
        event: JsonMap::new().into(),
        context: JsonMap::new().into(),
        config: JsonMap::new().into(),
        runtime_config_revision: None,
        runtime_config_fingerprint: None,
        feature_decision_catalog_digest: Default::default(),
        feature_decision_snapshot: Default::default(),
        workflow_circuit_admission: None,
        extensions_state: BTreeMap::new(),
        workflow_extension_state: BTreeMap::new(),
        workflow_extension_journal_changes: BTreeMap::new(),
        extension_versions: BTreeMap::new(),
        variables: JsonMap::new().into(),
        state: JsonMap::from_iter([("statuses".into(), Value::Object(statuses))]).into(),
        kv_state: BTreeMap::new(),
        status,
        revision: 1,
        pending_invocations: BTreeMap::new(),
        metadata: ExecutionContext::default(),
        started_at: Some(Utc::now()),
        finished_at: None,
        termination_error: None,
        retention: None,
        timeline: Arc::new(Timeline::default()),
        timeline_boundary: None,
        incidents: Vec::new(),
        nodes: nodes.into(),
        hook_results: Vec::new(),
        control: ExecutionControl::default(),
        pins: ExecutionPins::default(),
    }
}

struct FlakySink {
    failures: AtomicUsize,
    seen: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl RuntimeEventSink for FlakySink {
    async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        self.seen.lock().expect("sink lock").push(event.event_id);
        if self
            .failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(CoreError::Message {
                message: "sink down".into(),
            });
        }
        Ok(())
    }
}

fn delivery_engine(
    failures: usize,
    policy: EventDeliveryPolicy,
) -> (Engine, Arc<VolatileExecutionStore>, Arc<Mutex<Vec<String>>>) {
    let queue = VolatileJobQueue::new(32);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::new(FlakySink {
        failures: AtomicUsize::new(failures),
        seen: Arc::clone(&seen),
    });
    let ports = RuntimePorts {
        event_sink: Some(sink),
        event_delivery: policy,
        ..Default::default()
    };
    let engine = Engine::new(Options {
        store: store.clone(),
        queue,
        registry: registry(),
        cache: None,
        clock: Some(Arc::new(VolatileClock::default()) as Arc<dyn Clock>),
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "delivery-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    (engine, store, seen)
}

fn pending(id: &str) -> EventDelivery {
    EventDelivery {
        delivery_id: id.into(),
        event: RuntimeEvent {
            event_id: id.into(),
            ..Default::default()
        },
        status: EventDeliveryStatus::Pending,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_delivered_event_leaves_the_outbox() {
    let (engine, store, seen) = delivery_engine(0, EventDeliveryPolicy::default());
    let context = context();
    store
        .enqueue_event_deliveries(&context, vec![pending("evt-1")])
        .await
        .expect("enqueue");

    let delivered = engine
        .dispatch_event_deliveries(&context, 16)
        .await
        .expect("dispatch");

    assert_eq!(delivered, 1);
    assert_eq!(seen.lock().expect("seen").len(), 1);
    assert!(
        store
            .lease_event_deliveries(
                &context,
                chrono::Utc::now() + chrono::Duration::hours(1),
                Duration::from_secs(1),
                16
            )
            .await
            .expect("lease")
            .is_empty(),
        "una entrega confirmada no vuelve a intentarse"
    );
}

#[tokio::test]
async fn a_failing_sink_retries_with_the_same_event_id() {
    let policy = EventDeliveryPolicy {
        base_delay_ms: 0,
        ..EventDeliveryPolicy::default()
    };
    let (engine, store, seen) = delivery_engine(2, policy);
    let context = context();
    store
        .enqueue_event_deliveries(&context, vec![pending("evt-1")])
        .await
        .expect("enqueue");

    for _ in 0..3 {
        engine
            .dispatch_event_deliveries(&context, 16)
            .await
            .expect("dispatch");
    }

    let attempts = seen.lock().expect("seen").clone();
    assert_eq!(attempts.len(), 3, "dos fallos y un exito");
    assert!(
        attempts.iter().all(|id| id == "evt-1"),
        "el event_id es estable entre reintentos: {attempts:?}"
    );
}

#[tokio::test]
async fn an_exhausted_delivery_lands_in_the_dead_letter_queue() {
    let policy = EventDeliveryPolicy {
        max_attempts: 2,
        base_delay_ms: 0,
        ..EventDeliveryPolicy::default()
    };
    let (engine, store, _) = delivery_engine(usize::MAX, policy);
    let context = context();
    store
        .enqueue_event_deliveries(&context, vec![pending("evt-1")])
        .await
        .expect("enqueue");

    for _ in 0..2 {
        engine
            .dispatch_event_deliveries(&context, 16)
            .await
            .expect("dispatch");
    }

    let dead = store.dead_lettered_events(&context).await.expect("dlq");
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].delivery_id, "evt-1");
    assert_eq!(dead[0].attempt, 2);
    assert!(
        dead[0].last_error.is_some(),
        "la DLQ registra el error clasificado"
    );
}

#[tokio::test]
async fn a_store_without_delivery_support_falls_back_without_failing() {
    let (engine, _, _) = delivery_engine(usize::MAX, EventDeliveryPolicy::default());
    let context = context();
    assert_eq!(
        engine
            .dispatch_event_deliveries(&context, 16)
            .await
            .expect("un outbox vacio no es un error"),
        0
    );
}

#[test]
fn runtime_resume_requeues_running_stream_windows_as_durable_work() {
    // Arrange
    let harness = harness();
    let mut view = persisted_view(&harness, WorkflowStatus::Running, &["stream-node"]);
    view.control.stream_runs.insert(
        "stream-1".into(),
        StreamRunState {
            control_id: "stream-1".into(),
            parent_node: "stream-node".into(),
            parent_invocation_id: "parent-invocation".into(),
            configuration: json!({"schemaVersion": 1}),
            phase: StreamRunPhase::Active,
            pending_windows: [(
                "delivery-1".into(),
                StreamWindowState {
                    window: json!({"deliveryId": "delivery-1", "byteCount": 1}),
                    status: StreamWindowStatus::Running,
                    attempts: 2,
                    ..StreamWindowState::default()
                },
            )]
            .into_iter()
            .collect(),
            ..StreamRunState::default()
        },
    );
    let now = harness.clock.now();

    // Act
    let jobs = harness
        .engine
        .resume_stream_jobs(&mut view, now)
        .expect("stream jobs");

    // Assert
    assert_eq!(
        view.control.stream_runs["stream-1"].pending_windows["delivery-1"].status,
        StreamWindowStatus::Pending
    );
    assert!(jobs.iter().any(|job| matches!(
        job.kind,
        JobKind::StreamCoordinator { ref control_id } if control_id == "stream-1"
    )));
    assert!(jobs.iter().any(|job| matches!(
        job.kind,
        JobKind::StreamWindow { ref control_id, ref delivery_id }
            if control_id == "stream-1" && delivery_id == "delivery-1"
    )));
}

fn harness() -> Harness {
    harness_with_limits(LimitSet::default())
}

fn harness_with_limits(limits: LimitSet) -> Harness {
    let queue = VolatileJobQueue::new(32);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let blobs = VolatileBlobStore::new();
    let human_tasks = VolatileHumanTaskStore::new_with_queue(queue.clone(), None);
    let clock = Arc::new(VolatileClock::default());
    let clock_for_engine: Arc<dyn Clock> = clock.clone();
    let ports = RuntimePorts {
        blob_store: Some(blobs.clone()),
        human_tasks: Some(human_tasks.clone()),
        limits,
        ..Default::default()
    };
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: registry(),
        cache: None,
        clock: Some(clock_for_engine),
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "lifecycle-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    Harness {
        engine,
        store,
        queue,
        blobs,
        human_tasks,
        clock,
    }
}

fn persisted_view(harness: &Harness, status: WorkflowStatus, names: &[&str]) -> ExecutionView {
    let nodes = names
        .iter()
        .map(|name| node(name, NodeStatus::Pending))
        .collect();
    let view = view_with(status, definition(names), nodes);
    harness
        .store
        .restore_view(view.clone())
        .expect("restore view");
    view
}

fn waiting_view(harness: &Harness, paused: bool) -> ExecutionView {
    let invocation_id = "wait-invocation";
    let mut view = view_with(
        WorkflowStatus::Running,
        definition(&["wait"]),
        BTreeMap::from([node("wait", NodeStatus::Waiting)]),
    );
    view.pending_invocations
        .insert("wait".into(), invocation_id.into());
    let mut subscriptions = Subscriptions::default();
    subscriptions.register(EventSubscription {
        node: "wait".into(),
        invocation_id: invocation_id.into(),
        kind: SubscriptionKind::event("wake", "correlation"),
        registered_at: Utc::now(),
        expires_at: None,
        state: SubscriptionState::Pending,
        registration: json!({
            "kind": "event",
            "eventName": "wake",
            "correlationKey": "correlation"
        }),
        requested_wake: None,
    });
    view.state.insert(
        STATE_SUBSCRIPTIONS.into(),
        serde_json::to_value(subscriptions).expect("subscriptions"),
    );
    view.control.pause_requested = paused;
    if paused {
        view.control.pause_reason = "maintenance".into();
    }
    harness
        .store
        .restore_view(view.clone())
        .expect("restore view");
    view
}

async fn seed_terminal_execution(harness: &Harness) -> ExecutionView {
    let view = view_with(
        WorkflowStatus::Succeeded,
        definition(&["start"]),
        BTreeMap::from([node("start", NodeStatus::Succeeded)]),
    );
    harness
        .store
        .start(&context(), StartRequest::new(view, Vec::new()))
        .await
        .expect("seed execution")
        .view
}

#[test]
fn reused_nodes_keep_provenance_and_non_reused_nodes_are_reset() {
    // Arrange
    let source = execution();
    let mut state = view_with(
        WorkflowStatus::Running,
        definition(&["kept", "rerun"]),
        BTreeMap::from([
            node("kept", NodeStatus::Succeeded),
            node("rerun", NodeStatus::Failed),
        ]),
    );
    Arc::make_mut(&mut state.nodes_mut().get_mut("kept").unwrap().output)
        .insert("value".into(), json!(true));
    Arc::make_mut(&mut state.nodes_mut().get_mut("rerun").unwrap().output)
        .insert("stale".into(), json!(true));
    state.nodes_mut().get_mut("rerun").unwrap().error = "old error".into();
    state.nodes_mut().get_mut("rerun").unwrap().attempts = 3;
    let plan = ReusePlan {
        source_execution: source.clone(),
        source_definition_fingerprint: "source".into(),
        target_definition_fingerprint: "target".into(),
        prefix: JournalRange {
            first_sequence: JournalSequence(0),
            last_sequence: JournalSequence(2),
        },
        seed: DurableSeed(11),
        entries: vec![
            ReuseEntry {
                node_id: "kept".into(),
                occurrence: 0,
                decision: ReuseDecision::Reuse,
                reason: ReuseReason::DefinitionUnchanged,
                source_range: JournalRange {
                    first_sequence: JournalSequence(1),
                    last_sequence: JournalSequence(2),
                },
                output_fingerprint: None,
            },
            ReuseEntry {
                node_id: "rerun".into(),
                occurrence: 0,
                decision: ReuseDecision::Rerun,
                reason: ReuseReason::DefinitionChanged,
                source_range: JournalRange {
                    first_sequence: JournalSequence(1),
                    last_sequence: JournalSequence(2),
                },
                output_fingerprint: None,
            },
        ],
        blockers: Vec::new(),
        warnings: Vec::new(),
    };

    // Act
    apply_reuse_plan(&mut state, &plan, &source);

    // Assert
    assert!(matches!(
        state.nodes["kept"].provenance,
        Some(NodeProvenance::Reused {
            source_sequence: 2,
            ..
        })
    ));
    assert_eq!(state.nodes["kept"].output["value"], true);
    assert_eq!(state.nodes["rerun"].status, NodeStatus::Pending);
    assert!(state.nodes["rerun"].output.is_empty());
    assert!(state.nodes["rerun"].error.is_empty());
    assert_eq!(state.nodes["rerun"].attempts, 0);
}

#[test]
fn planner_seed_contains_statuses_and_completed_outputs_only() {
    // Arrange
    let mut completed = node("completed", NodeStatus::Succeeded).1;
    Arc::make_mut(&mut completed.output).insert("answer".into(), json!(42));
    let state = view_with(
        WorkflowStatus::Running,
        definition(&["completed", "pending"]),
        BTreeMap::from([
            ("completed".into(), completed),
            node("pending", NodeStatus::Pending),
        ]),
    );

    // Act
    let (statuses, outputs) = planner_seed(&state);

    // Assert
    assert_eq!(statuses["completed"], NodeStatus::Succeeded);
    assert_eq!(statuses["pending"], NodeStatus::Pending);
    assert_eq!(outputs.get("completed").unwrap()["answer"], 42);
    assert!(!outputs.contains_key("pending"));
}

#[test]
fn lifecycle_keys_record_and_clear_terminal_reasons() {
    // Arrange
    let mut state = JsonMap::from_iter([(STATE_LIFECYCLE_TERMINAL_ERROR.into(), json!("old"))]);

    // Act
    put_control_lifecycle_keys(&mut state, WorkflowStatus::Cancelled, "cancelled by user");

    // Assert
    assert_eq!(state[STATE_LIFECYCLE_TERMINAL_STATUS], "cancelled");
    assert_eq!(state[STATE_LIFECYCLE_OUTCOME_STATUS], "cancelled");
    assert_eq!(state[STATE_LIFECYCLE_TERMINAL_ERROR], "cancelled by user");

    // Act
    put_control_lifecycle_keys(&mut state, WorkflowStatus::Succeeded, "");

    // Assert
    assert_eq!(state[STATE_LIFECYCLE_TERMINAL_STATUS], "succeeded");
    assert!(state.get(STATE_LIFECYCLE_TERMINAL_ERROR).is_none());
}

#[test]
fn terminal_snapshots_use_status_specific_events_and_errors() {
    // Arrange
    for (status, kind) in [
        (WorkflowStatus::Cancelled, EventKind::ExecutionCancelled),
        (WorkflowStatus::Failed, EventKind::ExecutionTerminated),
        (WorkflowStatus::Paused, EventKind::ExecutionPaused),
    ] {
        let mut state = view_with(status, definition(&[]), BTreeMap::new());
        let now = Utc::now();

        // Act
        push_control_terminal(&mut state, status, "reason", now, true);

        // Assert
        assert_eq!(state.finished_at, Some(now));
        assert_eq!(state.termination_error.as_deref(), Some("reason"));
        assert_eq!(state.timeline.last().unwrap().kind, kind);
        assert_eq!(
            state.timeline.last().unwrap().terminal_status,
            status.to_string()
        );
    }
}

#[test]
fn an_outbox_marker_is_true_only_for_a_boolean_true_value() {
    // Arrange
    let mut state = view_with(WorkflowStatus::Running, definition(&[]), BTreeMap::new());

    // Act
    assert!(!has_unconfirmed_effects(&state));

    state.state.insert("pending_outbox".into(), json!("true"));
    assert!(!has_unconfirmed_effects(&state));
    state.state.insert("pending_outbox".into(), json!(true));
    // Assert
    assert!(has_unconfirmed_effects(&state));
}

#[tokio::test]
async fn loading_a_missing_execution_returns_none() {
    // Arrange
    let harness = harness();

    // Act
    let result = harness
        .engine
        .load(&context(), &execution())
        .await
        .expect("load");

    // Assert
    assert!(result.is_none());
}

#[tokio::test]
async fn loading_an_execution_without_definition_pins_is_rejected() {
    // Arrange
    let harness = harness();
    persisted_view(&harness, WorkflowStatus::Running, &["start"]);

    // Act
    let error = harness
        .engine
        .load(&context(), &execution())
        .await
        .expect_err("missing pins must be rejected");

    // Assert
    assert!(
        matches!(error, CoreError::PolicyRejected { reason: message } if message.contains("definition binding"))
    );
}

#[tokio::test]
async fn sweeping_an_empty_outbox_returns_zero() {
    // Arrange
    let harness = harness();

    // Act
    let published = harness
        .engine
        .sweep_outbox(&context())
        .await
        .expect("sweep");

    // Assert
    assert_eq!(published, 0);
    assert_eq!(harness.store.pending_outbox(), 0);
}

#[tokio::test]
async fn previewing_a_terminal_execution_returns_a_reusable_plan_and_token() {
    // Arrange
    let harness = harness();
    let original = seed_terminal_execution(&harness).await;

    // Act
    let preview = harness
        .engine
        .preview_restart(&context(), &original.execution, 0, None, None, None)
        .await
        .expect("preview");

    // Assert
    assert_eq!(preview.plan.source_execution, original.execution);
    assert!(preview.plan.blockers.is_empty());
    assert_eq!(preview.plan.prefix.last_sequence, JournalSequence(0));
    assert!(preview.token.digest.starts_with("sha256:"));
    assert!(preview.token.expires_at > harness.engine.clock.now());
}

#[tokio::test]
async fn previewing_a_missing_execution_returns_execution_not_found() {
    // Arrange
    let harness = harness();

    // Act
    let error = harness
        .engine
        .preview_restart(&context(), &execution(), 0, None, None, None)
        .await
        .expect_err("missing execution");

    // Assert
    assert!(matches!(error, CoreError::ExecutionNotFound));
}

#[tokio::test]
async fn previewing_a_running_execution_rejects_a_non_terminal_prefix() {
    // Arrange
    let harness = harness();
    let view = persisted_view(&harness, WorkflowStatus::Running, &["start"]);

    // Act
    let error = harness
        .engine
        .preview_restart(&context(), &view.execution, 0, None, None, None)
        .await
        .expect_err("running execution");

    // Assert
    assert!(matches!(error, CoreError::RestartNotTerminal { .. }));
}

#[tokio::test]
async fn restarting_with_a_stale_preview_token_is_rejected() {
    // Arrange
    let harness = harness();
    let original = seed_terminal_execution(&harness).await;
    let preview = harness
        .engine
        .preview_restart(&context(), &original.execution, 0, None, None, None)
        .await
        .expect("preview");

    // Act
    let error = harness
        .engine
        .restart_from_prefix(
            &context(),
            &original.execution,
            RestartRequest {
                up_to_sequence: JournalSequence(0),
                target_definition: Some(definition(&["changed"])),
                target_version: None,
                preview_token: Some(preview.token),
                profile_override: None,
                reason: "retry with changed definition".into(),
            },
        )
        .await
        .expect_err("stale preview");

    // Assert
    assert!(matches!(error, CoreError::PreviewExpired { .. }));
}

#[tokio::test]
async fn restarting_a_reusable_prefix_creates_a_new_execution_and_restart_link() {
    // Arrange
    let harness = harness();
    let original = seed_terminal_execution(&harness).await;
    let restarted_at = harness.clock.now();

    // Act
    let restarted = harness
        .engine
        .restart_from_prefix(
            &context(),
            &original.execution,
            RestartRequest {
                up_to_sequence: JournalSequence(0),
                target_definition: None,
                target_version: None,
                preview_token: None,
                profile_override: None,
                reason: "replay from the terminal boundary".into(),
            },
        )
        .await
        .expect("restart");

    // Assert
    assert_ne!(restarted.execution, original.execution);
    assert_eq!(restarted.status, WorkflowStatus::Running);
    assert_eq!(restarted.generation, 0);
    assert_eq!(
        restarted.metadata.restarted_from,
        Some(original.execution.clone())
    );
    assert_eq!(restarted.metadata.now, Some(restarted_at));
    assert_eq!(
        restarted.timeline.last().unwrap().kind,
        EventKind::ExecutionRestarted
    );
    assert!(harness.store.restart_link(&original.execution, 0).is_some());
}

#[tokio::test]
async fn restarting_a_prefix_starts_without_source_incidents() {
    let harness = harness();
    let mut original = seed_terminal_execution(&harness).await;
    original.incidents.push(Incident {
        incident_id: Incident::incident_id(
            &original.execution.execution_id,
            "start",
            IncidentType::Failed,
        ),
        execution_id: original.execution.execution_id.to_string(),
        r#type: IncidentType::Failed,
        node_id: "start".into(),
        activity: "start".into(),
        invocation_id: "invocation".into(),
        state: IncidentState::Open,
        message: "failure".into(),
        first_transition_id: 1,
        last_transition_id: 1,
        resolved_at: None,
    });
    harness
        .store
        .restore_view(original.clone())
        .expect("restore source");

    let restarted = harness
        .engine
        .restart_from_prefix(
            &context(),
            &original.execution,
            RestartRequest {
                up_to_sequence: JournalSequence(0),
                target_definition: None,
                target_version: None,
                preview_token: None,
                profile_override: None,
                reason: "restart without source incidents".into(),
            },
        )
        .await
        .expect("restart");

    assert!(restarted.incidents.is_empty());
}

#[tokio::test]
async fn repeating_the_same_restart_request_returns_the_existing_execution() {
    // Arrange
    let harness = harness();
    let original = seed_terminal_execution(&harness).await;
    let request = || RestartRequest {
        up_to_sequence: JournalSequence(0),
        target_definition: None,
        target_version: None,
        preview_token: None,
        profile_override: None,
        reason: "repeat the restart command".into(),
    };

    // Act
    let first = harness
        .engine
        .restart_from_prefix(&context(), &original.execution, request())
        .await
        .expect("first restart");
    let queued_after_first = harness.queue.pending();
    let second = harness
        .engine
        .restart_from_prefix(&context(), &original.execution, request())
        .await
        .expect("duplicate restart");

    // Assert
    assert_eq!(second.execution, first.execution);
    assert_eq!(second.revision, first.revision);
    assert_eq!(harness.queue.pending(), queued_after_first);
}

#[tokio::test]
async fn restart_as_new_derives_selected_state_and_outputs_idempotently() {
    // Arrange
    let harness = harness();
    let mut original = seed_terminal_execution(&harness).await;
    original.state.insert("customer".into(), json!("acme"));
    original.state.insert("not-selected".into(), json!(true));
    Arc::make_mut(
        &mut original
            .nodes_mut()
            .get_mut("start")
            .expect("start node")
            .output,
    )
    .insert("answer".into(), json!(42));
    harness
        .store
        .restore_view(original.clone())
        .expect("restore source");
    let selector = RestartAsNewSelector {
        state_keys: vec!["customer".into()],
        invocation_outputs: vec!["start".into()],
        promise_views: Vec::new(),
    };

    // Act
    let first = harness
        .engine
        .restart_as_new(
            &context(),
            &original.execution,
            selector.clone(),
            None,
            None,
            "continue as a new execution".into(),
        )
        .await
        .expect("restart as new");
    let queued_after_first = harness.queue.pending();
    let second = harness
        .engine
        .restart_as_new(
            &context(),
            &original.execution,
            selector,
            None,
            None,
            "retry the same operation".into(),
        )
        .await
        .expect("duplicate restart as new");
    let derived = harness
        .store
        .load(&context(), &first.new_execution)
        .await
        .expect("load derived")
        .expect("derived execution");
    let source = harness
        .store
        .load(&context(), &original.execution)
        .await
        .expect("load source")
        .expect("source execution");

    // Assert
    assert_eq!(first.outcome, RestartReceiptOutcome::Created);
    assert_eq!(second.outcome, RestartReceiptOutcome::Deduplicated);
    assert_eq!(second.new_execution, first.new_execution);
    assert_eq!(harness.queue.pending(), queued_after_first);
    assert_ne!(derived.execution, source.execution);
    assert_eq!(source.status, WorkflowStatus::Succeeded);
    assert_eq!(derived.state.get("customer"), Some(&json!("acme")));
    assert!(!derived.state.contains_key("not-selected"));
    assert_eq!(
        derived.nodes["start"].output.get("answer"),
        Some(&json!(42))
    );
    assert_eq!(
        derived.metadata.restarted_from,
        Some(original.execution.clone())
    );
}

#[tokio::test]
async fn validate_rerun_from_reuses_planning_without_mutating_the_execution() {
    // Arrange
    let harness = harness();
    let original = persisted_view(&harness, WorkflowStatus::Failed, &["start"]);
    let queued_before = harness.queue.pending();

    // Act
    harness
        .engine
        .validate_rerun_from(&context(), &original.execution, "start")
        .await
        .expect("rerun should pass the shared planner validation");
    let stored = harness
        .store
        .load(&context(), &original.execution)
        .await
        .expect("load source")
        .expect("source execution");

    // Assert
    assert_eq!(stored.revision, original.revision);
    assert_eq!(stored.status, WorkflowStatus::Failed);
    assert_eq!(harness.queue.pending(), queued_before);
}

#[tokio::test]
async fn validate_restart_as_new_reuses_preparation_without_creating_an_execution() {
    // Arrange
    let harness = harness();
    let original = seed_terminal_execution(&harness).await;
    let queued_before = harness.queue.pending();

    // Act
    harness
        .engine
        .validate_restart_as_new(
            &context(),
            &original.execution,
            RestartAsNewSelector::default(),
            None,
            None,
        )
        .await
        .expect("restart-as-new should pass the shared preparation");
    let executions = harness
        .store
        .list_executions(&context(), None, &[], 16)
        .await
        .expect("list executions");

    // Assert
    assert_eq!(executions.len(), 1);
    assert_eq!(executions[0].execution, original.execution);
    assert_eq!(harness.queue.pending(), queued_before);
}

#[tokio::test]
async fn reset_to_point_reuses_preview_token_and_is_idempotent() {
    let harness = harness();
    let original = seed_terminal_execution(&harness).await;
    let preview = harness
        .engine
        .preview_restart(&context(), &original.execution, 0, None, None, None)
        .await
        .expect("preview");

    let first = harness
        .engine
        .reset_to_point(
            &context(),
            &original.execution,
            0,
            preview.token.clone(),
            "reset to the validated prefix".into(),
        )
        .await
        .expect("reset");
    let queued_after_first = harness.queue.pending();
    let second = harness
        .engine
        .reset_to_point(
            &context(),
            &original.execution,
            0,
            preview.token,
            "retry the reset".into(),
        )
        .await
        .expect("duplicate reset");

    assert_ne!(first.execution, original.execution);
    assert_eq!(second.execution, first.execution);
    assert_eq!(harness.queue.pending(), queued_after_first);
}

#[tokio::test]
async fn restart_as_new_rejects_retention_overflow_before_creation() {
    let harness = harness_with_limits(LimitSet {
        state_bytes: 1,
        mode: LimitMode::Enforce,
        ..LimitSet::default()
    });
    let mut original = seed_terminal_execution(&harness).await;
    original.state.insert("customer".into(), json!("acme"));
    harness
        .store
        .restore_view(original.clone())
        .expect("restore source");

    let error = harness
        .engine
        .restart_as_new(
            &context(),
            &original.execution,
            RestartAsNewSelector {
                state_keys: vec!["customer".into()],
                invocation_outputs: Vec::new(),
                promise_views: Vec::new(),
            },
            None,
            None,
            "reject oversized derived state".into(),
        )
        .await
        .expect_err("retention overflow");
    let executions = harness
        .store
        .list_executions(&context(), None, &[], 16)
        .await
        .expect("list executions");

    assert!(matches!(error, CoreError::RetentionViolation { .. }));
    assert_eq!(executions.len(), 1);
    assert_eq!(executions[0].execution, original.execution);
    assert_eq!(harness.queue.pending(), 0);
}

#[tokio::test]
async fn cancelling_an_active_execution_records_the_reason_and_terminal_event() {
    // Arrange
    let harness = harness();
    persisted_view(&harness, WorkflowStatus::Running, &["start"]);

    // Act
    let result = harness
        .engine
        .cancel(&context(), &execution(), "requested by operator")
        .await
        .expect("cancel");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Cancelled);
    assert_eq!(result.control.cancellation_reason, "requested by operator");
    assert!(result.control.cancellation_requested);
    assert_eq!(
        result.termination_error.as_deref(),
        Some("requested by operator")
    );
    assert_eq!(
        result.timeline.last().unwrap().kind,
        EventKind::ExecutionCancelled
    );
    assert_eq!(
        harness
            .store
            .load(&context(), &execution())
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowStatus::Cancelled
    );
}

#[tokio::test]
async fn workflow_timeout_wake_uses_the_cancellation_path_with_a_stable_code() {
    let harness = harness();
    let mut view = persisted_view(&harness, WorkflowStatus::Running, &["start"]);
    view.metadata.workflow_timeout_at = Some(harness.clock.now() - ChronoDuration::seconds(1));
    harness
        .store
        .restore_view(view)
        .expect("restore timed execution");
    let execution = execution();
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new("execution-timeout:run-0").expect("invocation id"),
        namespace: "test".into(),
        environment: "test".into(),
        enqueued_at: Some(harness.clock.now()),
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("execution-timeout-transition").expect("transition id"),
        node: JobNodeRef::named("__flektor_execution_timeout").expect("node id"),
        kind: JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload {
                event: JsonMap::from_iter([(WORKFLOW_TIMEOUT_MARKER.into(), Value::Bool(true))]),
                ..WakePayload::default()
            },
        },
    };

    harness
        .engine
        .handle_job(&context(), job)
        .await
        .expect("handle workflow timeout");
    let snapshot = harness
        .store
        .load(&context(), &execution)
        .await
        .expect("load timed execution")
        .expect("execution exists");

    assert_eq!(snapshot.status, WorkflowStatus::Cancelled);
    assert_eq!(
        snapshot.termination_error.as_deref(),
        Some("EXECUTION_TIMEOUT")
    );
}

#[tokio::test]
async fn cancelling_a_workflow_cascades_only_through_workflow_call_children() {
    let harness = harness();
    let parent = persisted_view(&harness, WorkflowStatus::Running, &["start"]);
    let child_execution = ExecutionRef::new("workflow-call-child", "run-0").expect("child");
    let grandchild_execution =
        ExecutionRef::new("workflow-call-grandchild", "run-0").expect("grandchild");
    let detached_execution = ExecutionRef::new("deferred-child", "run-0").expect("deferred");

    let mut child = view_with(
        WorkflowStatus::Running,
        definition(&["start"]),
        BTreeMap::from([node("start", NodeStatus::Pending)]),
    );
    child.execution = child_execution.clone();
    child.metadata.execution = child_execution.clone();
    child.metadata.parent_execution = Some(parent.execution.clone());
    child.metadata.invocation_id = "workflow-call:parent-call".into();
    child.metadata.workflow_call_depth = 1;
    harness.store.restore_view(child).expect("restore child");

    let mut grandchild = view_with(
        WorkflowStatus::Running,
        definition(&["start"]),
        BTreeMap::from([node("start", NodeStatus::Pending)]),
    );
    grandchild.execution = grandchild_execution.clone();
    grandchild.metadata.execution = grandchild_execution.clone();
    grandchild.metadata.parent_execution = Some(child_execution.clone());
    grandchild.metadata.invocation_id = "extension:code:child-call".into();
    grandchild.metadata.workflow_call_depth = 2;
    harness
        .store
        .restore_view(grandchild)
        .expect("restore grandchild");

    let mut detached = view_with(
        WorkflowStatus::Running,
        definition(&["start"]),
        BTreeMap::from([node("start", NodeStatus::Pending)]),
    );
    detached.execution = detached_execution.clone();
    detached.metadata.execution = detached_execution.clone();
    detached.metadata.parent_execution = Some(parent.execution.clone());
    detached.metadata.invocation_id = "defer:notify".into();
    harness
        .store
        .restore_view(detached)
        .expect("restore deferred child");

    harness
        .engine
        .cancel(&context(), &parent.execution, "parent cancelled")
        .await
        .expect("cancel parent and workflow-call descendants");

    let child_status = harness
        .store
        .load(&context(), &child_execution)
        .await
        .expect("load child")
        .expect("child exists")
        .status;
    let grandchild_status = harness
        .store
        .load(&context(), &grandchild_execution)
        .await
        .expect("load grandchild")
        .expect("grandchild exists")
        .status;
    let detached_status = harness
        .store
        .load(&context(), &detached_execution)
        .await
        .expect("load deferred child")
        .expect("deferred child exists")
        .status;
    assert_eq!(child_status, WorkflowStatus::Cancelled);
    assert_eq!(grandchild_status, WorkflowStatus::Cancelled);
    assert_eq!(detached_status, WorkflowStatus::Running);
}

#[tokio::test]
async fn workflow_call_cancellation_outbox_recovers_an_interrupted_cascade() {
    let harness = harness();
    let parent = persisted_view(&harness, WorkflowStatus::Running, &["start"]);
    let child_execution =
        ExecutionRef::new("workflow-call-child-recovery", "run-0").expect("child execution");
    let mut child = view_with(
        WorkflowStatus::Running,
        definition(&["start"]),
        BTreeMap::from([node("start", NodeStatus::Pending)]),
    );
    child.execution = child_execution.clone();
    child.metadata.execution = child_execution.clone();
    child.metadata.parent_execution = Some(parent.execution.clone());
    child.metadata.invocation_id = "workflow-call:parent-call".into();
    child.metadata.workflow_call_depth = 1;
    harness.store.restore_view(child).expect("restore child");

    // Commit the parent cancellation without running its synchronous cascade to model a process
    // stopping after the state transition but before descendant propagation.
    let cancelled = harness
        .engine
        .control_execution(
            &context(),
            &parent.execution,
            WorkflowStatus::Cancelled,
            "operator request".into(),
            true,
        )
        .await
        .expect("commit parent cancellation");
    assert_eq!(cancelled.status, WorkflowStatus::Cancelled);
    assert_eq!(harness.queue.pending(), 1);

    let delivery = harness
        .queue
        .receive(&context())
        .await
        .expect("receive durable cancellation obligation");
    assert!(matches!(
        delivery.job.kind,
        JobKind::WorkflowCallCancellation
    ));
    assert_eq!(
        harness
            .store
            .load(&context(), &child_execution)
            .await
            .expect("load child before recovery")
            .expect("child exists")
            .status,
        WorkflowStatus::Running
    );

    harness
        .engine
        .handle_job(&context(), delivery.job)
        .await
        .expect("recover descendant cancellation from outbox job");

    assert_eq!(
        harness
            .store
            .load(&context(), &child_execution)
            .await
            .expect("load recovered child")
            .expect("child exists")
            .status,
        WorkflowStatus::Cancelled
    );
}

#[tokio::test]
async fn cancelling_an_active_try_runs_its_cleanup_before_terminal_cancellation() {
    // Arrange
    let harness = harness();
    let mut view = view_with(
        WorkflowStatus::Running,
        definition(&["parent"]),
        BTreeMap::from([node("parent", NodeStatus::Waiting)]),
    );
    view.pending_invocations
        .insert("parent".into(), "parent-invocation".into());
    view.control.try_runs.insert(
        "try-cleanup".into(),
        TryRunState {
            control_id: "try-cleanup".into(),
            parent_node: "parent".into(),
            parent_invocation_id: "parent-invocation".into(),
            body_descriptors: vec![json!({"id": "work", "operation": "MAPPING"})],
            body: vec![TryStepState {
                status: TryStepStatus::Completed,
                ..TryStepState::default()
            }],
            completion_order: vec![0],
            compensation_descriptors: vec![json!({
                "for": "work",
                "with": {"id": "undo", "operation": "MAPPING"}
            })],
            finally_descriptors: vec![json!({
                "id": "cleanup",
                "operation": "MAPPING"
            })],
            finally: vec![TryStepState::default()],
            ..TryRunState::default()
        },
    );
    harness
        .store
        .restore_view(view.clone())
        .expect("restore active try");

    // Act
    let cancelling = harness
        .engine
        .cancel(&context(), &execution(), "requested by operator")
        .await
        .expect("schedule try cleanup");
    let compensation = harness
        .queue
        .receive(&context())
        .await
        .expect("compensation job");
    harness
        .engine
        .handle_control_step(&context(), compensation.job)
        .await
        .expect("run compensation");
    let cancellation = harness
        .queue
        .receive(&context())
        .await
        .expect("workflow-call cancellation recovery job");
    assert!(matches!(
        cancellation.job.kind,
        JobKind::WorkflowCallCancellation
    ));
    harness
        .engine
        .handle_job(&context(), cancellation.job)
        .await
        .expect("process workflow-call cancellation recovery job");
    let finally = harness
        .queue
        .receive(&context())
        .await
        .expect("finally job");
    harness
        .engine
        .handle_control_step(&context(), finally.job)
        .await
        .expect("run finally");
    let resume = harness.queue.receive(&context()).await.expect("resume job");
    harness
        .engine
        .handle_control_step(&context(), resume.job)
        .await
        .expect("finish cancellation");
    let result = harness
        .store
        .load(&context(), &execution())
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(cancelling.status, WorkflowStatus::Compensating);
    assert_eq!(result.status, WorkflowStatus::Cancelled);
    assert!(result.control.try_runs["try-cleanup"].finished);
    assert_eq!(
        result.control.try_runs["try-cleanup"].finally[0].status,
        TryStepStatus::Completed
    );
    assert_eq!(
        result.timeline.last().map(|entry| entry.kind),
        Some(EventKind::ExecutionCancelled)
    );
}

#[tokio::test]
async fn terminating_an_active_execution_records_the_reason_and_terminal_event() {
    // Arrange
    let harness = harness();
    persisted_view(&harness, WorkflowStatus::Running, &["start"]);

    // Act
    let result = harness
        .engine
        .terminate(&context(), &execution(), "fatal failure")
        .await
        .expect("terminate");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Failed);
    assert_eq!(result.termination_error.as_deref(), Some("fatal failure"));
    assert_eq!(
        result.timeline.last().unwrap().kind,
        EventKind::ExecutionTerminated
    );
}

#[tokio::test]
async fn controlling_a_terminal_execution_is_a_persist_free_noop() {
    // Arrange
    let harness = harness();
    let initial = persisted_view(&harness, WorkflowStatus::Succeeded, &["start"]);

    // Act
    let result = harness
        .engine
        .cancel(&context(), &execution(), "too late")
        .await
        .expect("terminal cancellation");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.revision, initial.revision);
    assert_eq!(result.timeline.len(), initial.timeline.len());
}

#[tokio::test]
async fn pausing_an_active_execution_records_the_pause_reason() {
    // Arrange
    let harness = harness();
    persisted_view(&harness, WorkflowStatus::Running, &["start"]);

    // Act
    let result = harness
        .engine
        .pause(&context(), &execution(), "maintenance")
        .await
        .expect("pause");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Paused);
    assert!(result.control.pause_requested);
    assert_eq!(result.control.pause_reason, "maintenance");
    assert_eq!(
        result.timeline.last().unwrap().kind,
        EventKind::WorkflowPaused
    );
}

#[tokio::test]
async fn lifecycle_transitions_replace_stale_context_time_with_the_engine_clock() {
    // Arrange
    let harness = harness();
    persisted_view(&harness, WorkflowStatus::Running, &["start"]);
    let current = chrono::DateTime::parse_from_rfc3339("2026-04-05T06:07:08Z")
        .expect("current timestamp")
        .with_timezone(&Utc);
    harness.clock.set(current);
    let stale = chrono::DateTime::parse_from_rfc3339("2025-01-01T00:00:00Z")
        .expect("stale timestamp")
        .with_timezone(&Utc);
    let mut context = context();
    context.execution.now = Some(stale);

    // Act
    let result = harness
        .engine
        .pause(&context, &execution(), "maintenance")
        .await
        .expect("pause");

    // Assert
    assert_eq!(result.metadata.now, Some(current));
    assert_eq!(result.timeline.last().expect("pause event").at, current);
}

#[tokio::test]
async fn resuming_a_terminal_execution_preserves_the_terminal_snapshot() {
    // Arrange
    let harness = harness();
    let initial = persisted_view(&harness, WorkflowStatus::Succeeded, &["start"]);

    // Act
    let result = harness
        .engine
        .resume(&context(), &execution())
        .await
        .expect("resume");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.revision, initial.revision);
    assert_eq!(result.timeline.len(), initial.timeline.len());
}

#[tokio::test]
async fn waking_an_node_without_a_pending_invocation_is_rejected() {
    // Arrange
    let harness = harness();
    persisted_view(&harness, WorkflowStatus::Running, &["start"]);

    // Act
    let error = harness
        .engine
        .wake_wait(
            &context(),
            &execution(),
            "start",
            WakeReason::Event,
            JsonMap::new(),
        )
        .await
        .expect_err("non-waiting node must be rejected");

    // Assert
    assert!(matches!(error, CoreError::Message { message } if message == "node is not waiting"));
}

#[tokio::test]
async fn pausing_with_an_active_claim_enters_the_pausing_state() {
    // Arrange
    let harness = harness();
    let mut view = persisted_view(&harness, WorkflowStatus::Running, &["start"]);
    view.nodes_mut().get_mut("start").unwrap().status = NodeStatus::Running;
    view.state
        .insert(STATE_STATUSES.into(), json!({"start": "running"}));
    view.pending_invocations
        .insert("start".into(), "start-invocation".into());
    harness.store.restore_view(view).expect("restore claims");
    harness
        .store
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution(),
                node: "start".into(),
                invocation_id: "start-invocation".into(),
                generation: 0,
                owner_id: "claim-owner".into(),
                engine_instance_id: None,
                engine_epoch: None,
                fencing_token: None,
                now: Utc::now(),
                lease_duration: Duration::from_secs(30),
            },
        )
        .await
        .expect("claim")
        .expect("claim granted");

    // Act
    let result = harness
        .engine
        .pause(&context(), &execution(), "wait for the active claim")
        .await
        .expect("pause");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Pausing);
    assert!(result.control.pause_requested);
}

#[tokio::test]
async fn resuming_a_paused_execution_clears_the_pause_request_and_records_the_transition() {
    // Arrange
    let harness = harness();
    let mut view = view_with(
        WorkflowStatus::Paused,
        definition(&["start"]),
        BTreeMap::from([node("start", NodeStatus::Pending)]),
    );
    view.control.pause_requested = true;
    view.control.pause_reason = "maintenance".into();
    harness
        .store
        .restore_view(view)
        .expect("restore paused view");

    // Act
    let result = harness
        .engine
        .resume(&context(), &execution())
        .await
        .expect("resume");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Running);
    assert!(!result.control.pause_requested);
    assert!(result.control.pause_reason.is_empty());
    assert_eq!(
        result.timeline.last().unwrap().kind,
        EventKind::WorkflowResumed
    );
}

#[tokio::test]
async fn waking_a_waiting_node_records_the_payload_and_enqueues_a_wake_job() {
    // Arrange
    let harness = harness();
    let view = waiting_view(&harness, false);
    let payload = JsonMap::from_iter([("answer".into(), json!(42))]);

    // Act
    let result = harness
        .engine
        .wake_wait(
            &context(),
            &view.execution,
            "wait",
            WakeReason::Event,
            payload.clone(),
        )
        .await
        .expect("wake");

    // Assert
    let subscriptions = result.state.subscriptions();
    let subscription = subscriptions.active_for("wait").expect("subscription");
    assert_eq!(subscription.state, SubscriptionState::Enqueued);
    assert_eq!(
        subscription.requested_wake.as_ref().unwrap().payload,
        payload
    );
    assert_eq!(
        result.timeline.last().unwrap().kind,
        EventKind::WaitWakeRequested
    );
    assert_eq!(harness.queue.pending(), 1);
}

#[tokio::test]
async fn waking_the_same_node_twice_is_a_noop_after_the_first_request() {
    // Arrange
    let harness = harness();
    let view = waiting_view(&harness, false);
    let first = harness
        .engine
        .wake_wait(
            &context(),
            &view.execution,
            "wait",
            WakeReason::Event,
            JsonMap::from_iter([("answer".into(), json!(42))]),
        )
        .await
        .expect("first wake");

    // Act
    let second = harness
        .engine
        .wake_wait(
            &context(),
            &view.execution,
            "wait",
            WakeReason::Event,
            JsonMap::from_iter([("answer".into(), json!(99))]),
        )
        .await
        .expect("duplicate wake");

    // Assert
    assert_eq!(second.revision, first.revision);
    assert_eq!(second.timeline.len(), first.timeline.len());
    assert_eq!(harness.queue.pending(), 1);
}

#[tokio::test]
async fn waking_a_paused_node_records_a_pending_wake_without_enqueuing() {
    // Arrange
    let harness = harness();
    let view = waiting_view(&harness, true);

    // Act
    let result = harness
        .engine
        .wake_wait(
            &context(),
            &view.execution,
            "wait",
            WakeReason::Event,
            JsonMap::from_iter([("answer".into(), json!(42))]),
        )
        .await
        .expect("paused wake");

    // Assert
    let subscriptions = result.state.subscriptions();
    let subscription = subscriptions.active_for("wait").expect("subscription");
    assert_eq!(subscription.state, SubscriptionState::Pending);
    assert!(subscription.requested_wake.is_some());
    assert_eq!(harness.queue.pending(), 0);
}

#[tokio::test]
async fn resuming_a_wait_with_a_requested_wake_requeues_the_wake_job() {
    // Arrange
    let harness = harness();
    let paused = waiting_view(&harness, true);
    let requested = harness
        .engine
        .wake_wait(
            &context(),
            &paused.execution,
            "wait",
            WakeReason::Event,
            JsonMap::from_iter([(String::from("answer"), json!(42))]),
        )
        .await
        .expect("request wake while paused");
    let mut resumable = requested.clone();
    resumable.control.pause_requested = false;
    resumable.control.pause_reason.clear();
    resumable.status = WorkflowStatus::Paused;
    harness
        .store
        .restore_view(resumable)
        .expect("restore paused view");

    // Act
    let resumed = harness
        .engine
        .resume(&context(), &requested.execution)
        .await
        .expect("resume requested wake");

    // Assert
    assert_eq!(resumed.status, WorkflowStatus::Running);
    assert_eq!(harness.queue.pending(), 1);
    let subscriptions = resumed.state.subscriptions();
    assert_eq!(
        subscriptions.active_for("wait").unwrap().state,
        SubscriptionState::Enqueued
    );
}

#[tokio::test]
async fn rerunning_a_failed_node_resets_its_attempt_budget_and_schedules_it_again() {
    // Arrange
    let harness = harness();
    let mut view = persisted_view(&harness, WorkflowStatus::Failed, &["start"]);
    let failed = view.nodes_mut().get_mut("start").unwrap();
    failed.status = NodeStatus::Failed;
    failed.attempts = 1;
    failed.attempt_history.push(AttemptRecord {
        attempt: 1,
        status: AttemptStatus::Failed,
        ..AttemptRecord::default()
    });
    failed.error = "previous failure".into();
    Arc::make_mut(&mut failed.output).insert("stale".into(), json!(true));
    view.state
        .insert(STATE_STATUSES.into(), json!({"start": "failed"}));
    harness
        .store
        .restore_view(view.clone())
        .expect("restore completed node");

    // Act
    let result = harness
        .engine
        .rerun(&context(), &view.execution, "start")
        .await
        .expect("rerun");

    // Assert
    assert_eq!(result.generation, 1);
    assert_eq!(result.status, WorkflowStatus::Running);
    assert_eq!(result.nodes["start"].status, NodeStatus::Running);
    assert_eq!(result.nodes["start"].attempts, 0);
    assert!(result.nodes["start"].attempt_history.is_empty());
    assert!(result.nodes["start"].error.is_empty());
    assert!(result.nodes["start"].output.is_empty());
    assert_eq!(
        result.timeline.last().unwrap().kind,
        EventKind::WorkflowRerun
    );
    assert_eq!(harness.queue.pending(), 1);
}

#[tokio::test]
async fn resuming_a_debug_breakpoint_restarts_only_the_failed_node_by_default() {
    // Arrange
    let harness = harness();
    let mut document = definition(&["start", "mapping"]);
    document.workflow.entry = vec!["start".into()];
    document.edges = vec![Edge {
        from: Endpoint::node("start"),
        to: Endpoint::node("mapping"),
        on: None,
        when: None,
        error: None,
    }];
    document.nodes[1].breakpoint = Some(Breakpoint {
        on: BreakpointMode::Failure,
    });
    let mapping_invocation = "mapping-invocation";
    let mut view = view_with(
        WorkflowStatus::Paused,
        document,
        BTreeMap::from([
            (
                "start".into(),
                NodeState {
                    name: "start".into(),
                    status: NodeStatus::Succeeded,
                    ..NodeState::default()
                },
            ),
            (
                "mapping".into(),
                NodeState {
                    name: "mapping".into(),
                    status: NodeStatus::Waiting,
                    attempts: 1,
                    ..NodeState::default()
                },
            ),
        ]),
    );
    view.pending_invocations
        .insert("mapping".into(), mapping_invocation.into());
    view.timeline = Arc::new(
        vec![
            EventKind::NodeStarted,
            EventKind::NodeFinished,
            EventKind::NodeStarted,
            EventKind::ExecutionSuspended,
        ]
        .into_iter()
        .enumerate()
        .map(|(index, kind)| TimelineEntry {
            kind,
            node_id: if index < 2 {
                "start".into()
            } else {
                "mapping".into()
            },
            cause: (index == 3).then_some(SuspensionCause::Debug {
                node_id: "mapping".into(),
                attempt: 1,
                resumed: false,
            }),
            ..TimelineEntry::default()
        })
        .collect::<Timeline>(),
    );
    view.state.insert(
        STATE_STATUSES.into(),
        json!({"start": "succeeded", "mapping": "waiting"}),
    );
    harness
        .store
        .restore_view(view.clone())
        .expect("restore view");
    let (control_context, receipt_identity) = claimed_control_context(
        &harness,
        &view.execution,
        view.revision,
        "resume-breakpoint",
    )
    .await;

    // Act
    let resumed = harness
        .engine
        .resume_from_breakpoint(
            &control_context,
            &view.execution,
            "mapping",
            BreakpointResumeMode::Node,
            "inspect failure".into(),
        )
        .await
        .expect("resume breakpoint");
    let committed_receipt = harness
        .store
        .lookup_scoped_control_receipt(&receipt_identity)
        .await
        .expect("lookup breakpoint receipt")
        .expect("receipt committed with resumed transition");

    // Assert
    assert_eq!(resumed.status, WorkflowStatus::Running);
    assert_eq!(resumed.generation, 1);
    assert_eq!(
        resumed
            .timeline
            .iter()
            .filter(|entry| entry.kind == EventKind::NodeStarted && entry.node_id == "start")
            .count(),
        1
    );
    assert_eq!(harness.queue.pending(), 1);
    assert_eq!(committed_receipt.applied_revision, Some(resumed.revision));
    assert!(committed_receipt.applied_at.is_some());
}

#[tokio::test]
async fn resuming_requires_an_active_debug_suspension() {
    // Arrange
    let harness = harness();
    let view = persisted_view(&harness, WorkflowStatus::Paused, &["start"]);

    // Act
    let error = harness
        .engine
        .resume_from_breakpoint(
            &context(),
            &view.execution,
            "start",
            BreakpointResumeMode::Node,
            "inspect failure".into(),
        )
        .await
        .expect_err("non-debug suspension must be rejected");

    // Assert
    assert!(matches!(
        error,
        CoreError::InvalidCommand { reason: message }
            if message.contains("debug breakpoint")
    ));
}

#[tokio::test]
async fn rerunning_an_unknown_node_returns_a_descriptive_error() {
    // Arrange
    let harness = harness();
    let view = persisted_view(&harness, WorkflowStatus::Succeeded, &["start"]);

    // Act
    let error = harness
        .engine
        .rerun(&context(), &view.execution, "missing")
        .await
        .expect_err("unknown node");

    // Assert
    assert!(matches!(error, CoreError::Message { message } if message.contains("missing")));
}

#[tokio::test]
async fn claiming_a_current_job_returns_the_reloaded_execution_view() {
    // Arrange
    let harness = harness();
    let (view, job) = current_start_job(&harness);

    // Act
    let result = harness.engine.claim(&context(), &job).await.expect("claim");

    // Assert
    let claimed = result.expect("claimed view");
    let stored = harness
        .store
        .load(&context(), &view.execution)
        .await
        .expect("load")
        .expect("stored view");
    assert_eq!(claimed.execution, view.execution);
    assert_eq!(claimed.revision, stored.revision);
    assert!(
        stored
            .state
            .get(STATE_CLAIMS)
            .and_then(Value::as_object)
            .is_some_and(|claims| !claims.is_empty())
    );
}

fn current_start_job(harness: &Harness) -> (ExecutionView, Job) {
    let mut view = persisted_view(harness, WorkflowStatus::Running, &["start"]);
    view.nodes_mut().get_mut("start").unwrap().status = NodeStatus::Running;
    view.state
        .insert(STATE_STATUSES.into(), json!({"start": "running"}));
    view.pending_invocations
        .insert("start".into(), "start-invocation".into());
    harness
        .store
        .restore_view(view.clone())
        .expect("restore current job");
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: view.execution.clone(),
        invocation_id: InvocationId::new("start-invocation").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("run:start-invocation").expect("transition id"),
        node: JobNodeRef::named("start").expect("node id"),
        kind: JobKind::Run,
    };
    (view, job)
}

#[tokio::test]
async fn claiming_from_a_current_preloaded_view_makes_no_store_load() {
    // Arrange
    let harness = harness();
    let (view, job) = current_start_job(&harness);
    let loads_before = harness.store.load_calls();

    // Act
    let result = harness
        .engine
        .claim_from(&context(), &job, Some(view.clone()))
        .await
        .expect("claim");

    // Assert
    let claimed = result.expect("claimed view");
    assert_eq!(harness.store.load_calls(), loads_before);
    assert_eq!(claimed.execution, view.execution);
    assert_eq!(claimed.revision, view.revision);
}

#[tokio::test]
async fn claiming_from_a_stale_preloaded_view_reloads_the_stored_view() {
    // Arrange
    let harness = harness();
    let (view, job) = current_start_job(&harness);
    let mut stale = view.clone();
    stale.revision -= 1;
    let loads_before = harness.store.load_calls();

    // Act
    let result = harness
        .engine
        .claim_from(&context(), &job, Some(stale))
        .await
        .expect("claim");

    // Assert
    let claimed = result.expect("claimed view");
    assert_eq!(harness.store.load_calls(), loads_before + 1);
    assert_eq!(claimed.revision, view.revision);
}

#[tokio::test]
async fn listing_human_tasks_without_an_adapter_is_rejected() {
    // Arrange
    let harness = harness();
    let ports = RuntimePorts::default();
    let engine = Engine::new(Options {
        store: harness.store.clone(),
        queue: harness.queue.clone(),
        registry: registry(),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "lifecycle-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");

    // Act
    let error = engine
        .list_human_tasks(&context(), &execution())
        .await
        .expect_err("missing human task adapter");

    // Assert
    assert!(
        matches!(error, CoreError::AdapterNotConfigured { adapter: name } if name == "human_tasks")
    );
}

#[tokio::test]
async fn completing_rejecting_and_cancelling_human_tasks_return_receipts_and_views() {
    // Arrange
    let harness = harness();
    persisted_view(&harness, WorkflowStatus::Running, &["review"]);
    let task_context = context().with_execution(&execution(), "", &ExecutionContext::default());
    let spec = HumanTaskSpec {
        task_id: "review-task".into(),
        title: "Review".into(),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        ..Default::default()
    };
    harness
        .human_tasks
        .create_task(&task_context, execution(), "review", &spec)
        .await
        .expect("create task");

    // Act
    let listed = harness
        .engine
        .list_human_tasks(&task_context, &execution())
        .await
        .expect("list tasks");

    // Assert
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].state, "awaiting");

    // Act
    let (receipt, _) = harness
        .engine
        .complete_human_task(
            &task_context,
            &execution(),
            "review-task",
            HumanTaskCompletion {
                input: json!({"approved": true}),
                ..Default::default()
            },
        )
        .await
        .expect("complete task");

    // Assert
    assert_eq!(receipt.state, "succeeded");

    // Arrange
    let reject_spec = HumanTaskSpec {
        task_id: "reject-task".into(),
        title: "Reject".into(),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        ..Default::default()
    };
    harness
        .human_tasks
        .create_task(&task_context, execution(), "reject", &reject_spec)
        .await
        .expect("create reject task");

    // Act
    let (receipt, _) = harness
        .engine
        .reject_human_task(
            &task_context,
            &execution(),
            "reject-task",
            HumanTaskCompletion {
                input: json!({"approved": false}),
                reason: Some("not approved".into()),
                ..Default::default()
            },
        )
        .await
        .expect("reject task");

    // Assert
    assert_eq!(receipt.state, "rejected");

    // Arrange
    let cancel_spec = HumanTaskSpec {
        task_id: "cancel-task".into(),
        title: "Cancel".into(),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        ..Default::default()
    };
    harness
        .human_tasks
        .create_task(&task_context, execution(), "cancel", &cancel_spec)
        .await
        .expect("create cancel task");

    // Act
    let (receipt, _) = harness
        .engine
        .cancel_human_task(&task_context, &execution(), "cancel-task", "superseded")
        .await
        .expect("cancel task");

    // Assert
    assert_eq!(receipt.state, "cancelled");
}

#[tokio::test]
async fn retrying_a_completed_human_task_recovers_a_missed_durable_wake() {
    let harness = harness();
    let mut document = definition(&["review"]);
    document.nodes[0].operation = Operation::HumanTask;
    document.nodes[0].input = json!({
        "task_id": "review-task",
        "title": "Review",
        "form": [{"name": "approved", "type": "boolean"}]
    })
    .as_object()
    .expect("human task input")
    .clone();
    let mut view = view_with(
        WorkflowStatus::Running,
        document,
        BTreeMap::from([node("review", NodeStatus::Waiting)]),
    );
    view.pending_invocations
        .insert("review".into(), "review-invocation".into());
    let mut subscriptions = Subscriptions::default();
    subscriptions.register(EventSubscription {
        node: "review".into(),
        invocation_id: "review-invocation".into(),
        kind: SubscriptionKind::HumanTask {
            task_id: "review-task".into(),
        },
        registered_at: Utc::now(),
        expires_at: None,
        state: SubscriptionState::Pending,
        registration: json!({"kind": "human_task", "taskId": "review-task"}),
        requested_wake: None,
    });
    view.state.insert(
        STATE_SUBSCRIPTIONS.into(),
        serde_json::to_value(subscriptions).expect("subscriptions"),
    );
    harness
        .store
        .restore_view(view.clone())
        .expect("restore waiting execution");

    let task_context = context().with_execution(
        &view.execution,
        "review-invocation",
        &ExecutionContext::default(),
    );
    let spec = HumanTaskSpec {
        task_id: "review-task".into(),
        title: "Review".into(),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        ..Default::default()
    };
    harness
        .human_tasks
        .create_task(&task_context, view.execution.clone(), "review", &spec)
        .await
        .expect("create task");

    let completion = HumanTaskCompletion {
        input: json!({"approved": true}),
        ..Default::default()
    };
    harness
        .human_tasks
        .complete_task(
            &task_context,
            &view.execution,
            "review-task",
            completion.clone(),
        )
        .await
        .expect("persist completed task before the engine wake retry");
    let (receipt, _) = harness
        .engine
        .complete_human_task(&task_context, &view.execution, "review-task", completion)
        .await
        .expect("complete task and request wake");

    assert_eq!(receipt.state, "succeeded");
    assert!(receipt.duplicate);
    let jobs = harness
        .queue
        .receive_batch(&task_context, 1)
        .await
        .expect("receive human task wake");
    assert_eq!(jobs.len(), 1);
    assert!(matches!(
        jobs[0].job.kind,
        JobKind::Wake {
            reason: WakeReason::HumanTask,
            ..
        }
    ));
    assert_eq!(
        jobs[0].job.kind.clone(),
        JobKind::Wake {
            reason: WakeReason::HumanTask,
            payload: WakePayload {
                event: JsonMap::from_iter([
                    ("taskId".into(), json!("review-task")),
                    ("state".into(), json!("succeeded")),
                    ("completionDigest".into(), json!(receipt.digest)),
                    ("input".into(), json!({"approved": true})),
                ]),
                ..WakePayload::default()
            },
        }
    );
}

#[tokio::test]
async fn sweeping_without_blob_store_is_a_noop() {
    // Arrange
    let harness = harness();
    let engine = Engine::new(Options {
        store: harness.store.clone(),
        queue: harness.queue.clone(),
        registry: registry(),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "lifecycle-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");

    // Act
    let removed = engine
        .sweep_unreferenced_blobs(&context(), &BTreeSet::new(), Duration::ZERO)
        .await
        .expect("sweep");

    // Assert
    assert_eq!(removed, 0);
}

#[tokio::test]
async fn sweeping_blobs_removes_orphans_and_keeps_live_hashes() {
    // Arrange
    let harness = harness();
    let live = harness
        .blobs
        .put_if_absent(&context(), BlobInput::json(br#"{"live":true}"#.to_vec()))
        .await
        .expect("live blob");
    let orphan = harness
        .blobs
        .put_if_absent(&context(), BlobInput::json(br#"{"orphan":true}"#.to_vec()))
        .await
        .expect("orphan blob");

    // Act
    let removed = harness
        .engine
        .sweep_unreferenced_blobs(
            &context(),
            &BTreeSet::from([live.hash.clone()]),
            Duration::ZERO,
        )
        .await
        .expect("sweep");

    // Assert
    assert_eq!(removed, 1);
    assert!(harness.blobs.contains_hash(&live.hash));
    assert!(!harness.blobs.contains_hash(&orphan.hash));
}

#[test]
fn paused_control_without_pause_permission_finishes_the_workflow() {
    // Arrange
    let mut state = view_with(WorkflowStatus::Paused, definition(&[]), BTreeMap::new());
    let now = Utc::now();

    // Act
    push_control_terminal(
        &mut state,
        WorkflowStatus::Paused,
        "maintenance",
        now,
        false,
    );

    // Assert
    assert_eq!(state.finished_at, Some(now));
    assert_eq!(
        state.timeline.last().unwrap().kind,
        EventKind::WorkflowFinished
    );
    assert_eq!(state.timeline.last().unwrap().terminal_status, "paused");
}

#[tokio::test]
async fn expired_results_are_reported_as_unretained_without_hydrating_outputs() {
    // Arrange
    let harness = harness();
    let mut with_output = node("with-output", NodeStatus::Succeeded).1;
    Arc::make_mut(&mut with_output.output).insert("value".into(), json!(42));
    let boundary = view_with(
        WorkflowStatus::Succeeded,
        definition(&["with-output", "without-output"]),
        BTreeMap::from([
            ("with-output".into(), with_output),
            node("without-output", NodeStatus::Succeeded),
        ]),
    );
    let mut original = boundary.clone();
    original.retention = Some(RetentionMarks {
        result_expires_at: Some(Utc::now() - ChronoDuration::seconds(1)),
        ..RetentionMarks::default()
    });

    // Act
    let unretained = harness
        .engine
        .unretained_outputs(&context(), &original, &boundary, Utc::now())
        .await
        .expect("unretained outputs");

    // Assert
    assert_eq!(unretained, BTreeSet::from(["with-output".to_owned()]));
}

#[test]
fn cancellation_uses_the_matching_hook_and_keeps_execution_running() {
    // Arrange
    let harness = harness();
    let mut document = definition(&["start"]);
    document.hooks = LifecycleHooks {
        cancelled: Some(Box::new(NodeDefinition {
            id: "cancel-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let current = view_with(
        WorkflowStatus::Running,
        document,
        BTreeMap::from([node("start", NodeStatus::Running)]),
    );
    let mut next = current.clone();

    // Act
    let jobs = harness
        .engine
        .apply_control_terminal(
            &current,
            &mut next,
            WorkflowStatus::Cancelled,
            "cancelled by user",
            Utc::now(),
        )
        .expect("control terminal jobs");

    // Assert
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].node.id, "cancel-hook");
    assert!(matches!(
        &jobs[0].kind,
        JobKind::Hook {
            moment: HookMoment::Cancelled
        }
    ));
    assert_eq!(next.status, WorkflowStatus::Running);
    assert!(next.finished_at.is_none());
    assert_eq!(next.pending_invocations.len(), 1);
}

#[test]
fn termination_falls_back_to_the_exit_hook_when_failure_hook_is_missing() {
    // Arrange
    let harness = harness();
    let mut document = definition(&["start"]);
    document.hooks = LifecycleHooks {
        exit: Some(Box::new(NodeDefinition {
            id: "exit-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let current = view_with(
        WorkflowStatus::Running,
        document,
        BTreeMap::from([node("start", NodeStatus::Running)]),
    );
    let mut next = current.clone();

    // Act
    let jobs = harness
        .engine
        .apply_control_terminal(
            &current,
            &mut next,
            WorkflowStatus::Failed,
            "failed",
            Utc::now(),
        )
        .expect("control terminal jobs");

    // Assert
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].node.id, "exit-hook");
    assert!(matches!(
        &jobs[0].kind,
        JobKind::Hook {
            moment: HookMoment::Exit
        }
    ));
    assert_eq!(next.status, WorkflowStatus::Running);
    assert!(next.termination_error.is_none());
}

#[test]
fn termination_records_lifecycle_keys_when_no_terminal_hook_exists() {
    // Arrange
    let harness = harness();
    let mut document = definition(&["start"]);
    document.hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let current = view_with(
        WorkflowStatus::Running,
        document,
        BTreeMap::from([node("start", NodeStatus::Running)]),
    );
    let mut next = current.clone();
    let now = Utc::now();

    // Act
    let jobs = harness
        .engine
        .apply_control_terminal(&current, &mut next, WorkflowStatus::Failed, "failed", now)
        .expect("control terminal jobs");

    // Assert
    assert!(jobs.is_empty());
    assert_eq!(next.status, WorkflowStatus::Failed);
    assert_eq!(next.finished_at, Some(now));
    assert_eq!(next.state[STATE_LIFECYCLE_TERMINAL_STATUS], "failed");
    assert_eq!(
        next.timeline.last().unwrap().kind,
        EventKind::ExecutionTerminated
    );
}

#[tokio::test]
async fn pausing_a_terminal_execution_is_a_persist_free_noop() {
    // Arrange
    let harness = harness();
    let initial = seed_terminal_execution(&harness).await;

    // Act
    let result = harness
        .engine
        .pause(&context(), &execution(), "maintenance")
        .await
        .expect("pause");

    // Assert
    assert_eq!(result.status, initial.status);
    assert_eq!(result.revision, initial.revision);
    assert_eq!(result.timeline.len(), initial.timeline.len());
}

#[tokio::test]
async fn claiming_a_stale_job_returns_none_without_creating_a_claim() {
    // Arrange
    let harness = harness();
    let view = persisted_view(&harness, WorkflowStatus::Running, &["start"]);
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: view.execution.clone(),
        invocation_id: InvocationId::new("stale-invocation").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("run:stale-invocation").expect("transition id"),
        node: JobNodeRef::named("start").expect("node id"),
        kind: JobKind::Run,
    };

    // Act
    let result = harness.engine.claim(&context(), &job).await.expect("claim");

    // Assert
    assert!(result.is_none());
    assert_eq!(harness.store.load_calls(), 1);
}

#[tokio::test]
async fn an_event_wake_stays_queued_until_its_step_is_suspended() {
    // Arrange
    let harness = harness();
    let (mut view, mut job) = current_start_job(&harness);
    job.kind = JobKind::Wake {
        reason: WakeReason::Event,
        payload: WakePayload::default(),
    };
    let mut other = job.clone();
    other.invocation_id = InvocationId::new("other-invocation").expect("invocation id");

    // Act
    let while_running = harness.engine.claim(&context(), &job).await;
    let of_another_invocation = harness.engine.claim(&context(), &other).await;
    view.nodes_mut().get_mut("start").unwrap().status = NodeStatus::Waiting;
    harness
        .store
        .restore_view(view.clone())
        .expect("suspend the step");
    let while_waiting = harness.engine.claim(&context(), &job).await;
    view.nodes_mut().get_mut("start").unwrap().status = NodeStatus::Succeeded;
    harness.store.restore_view(view).expect("finish the step");
    let after_the_end = harness.engine.claim(&context(), &job).await;

    // Assert
    assert!(matches!(while_running, Err(CoreError::ExecutionConflict)));
    assert!(of_another_invocation.expect("claim").is_none());
    assert!(while_waiting.expect("claim").is_some());
    assert!(after_the_end.expect("claim").is_none());
}

#[tokio::test]
async fn waking_a_non_waiting_node_is_rejected_even_with_a_pending_invocation() {
    // Arrange
    let harness = harness();
    let mut view = waiting_view(&harness, false);
    view.nodes_mut().get_mut("wait").unwrap().status = NodeStatus::Pending;
    view.state
        .insert(STATE_STATUSES.into(), json!({"wait": "pending"}));
    harness
        .store
        .restore_view(view.clone())
        .expect("restore view");

    // Act
    let error = harness
        .engine
        .wake_wait(
            &context(),
            &view.execution,
            "wait",
            WakeReason::Event,
            JsonMap::new(),
        )
        .await
        .expect_err("pending node must not wake");

    // Assert
    assert!(matches!(error, CoreError::Message { message } if message == "node is not waiting"));
    assert_eq!(harness.queue.pending(), 0);
}

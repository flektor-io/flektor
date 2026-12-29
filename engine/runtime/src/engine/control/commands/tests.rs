use crate::domain::context::{
    DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, TransitionId,
};
use crate::domain::state::{
    FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, NodeState, STATE_STATUSES,
};
use crate::domain::utils::JsonMap;
use crate::engine::control::commands::{
    ControlStepCtx, ControlStepJobInput, CoreError, EventKind, ExecutionView, Job, JobKind,
    NORMALIZED_SCHEMA_VERSION, NodeContext, NodeStatus, PersistControlStepInput, RunOutcome,
    StateMapExt, StepEffects, SuspendRequest, TryCompensationState, TryRunState, TryStepState,
    TryStepStatus, Value, WakePayload, WakeReason, WorkflowStatus, control_node_for,
    control_node_with_wake, control_step_job, control_step_outcome_error, control_step_output,
    control_wake_for, parse_control_node, prepare_cancelled_try_job, resume_job,
};
use tokio::time::timeout as TimeTimeout;

use crate::application::operators::BuiltinOperators;
use crate::contracts::ports::ExecutionJournalStore;
use crate::contracts::ports::RuntimePorts;
use crate::contracts::ports::{JobConsumer, JobQueue};
use crate::domain::error::ErrorCode;
use crate::domain::node::{ContinueAsNew, ControlRequest, NodeDefinition, Operation, Output};
use crate::domain::state::root_cause_chain;
use crate::domain::state::{ControlStepPhase, ControlWake, JobNodeRef};
use crate::domain::utils::Version;
use crate::domain::workflow::{Workflow, WorkflowDocument};
use crate::engine::core::RuntimeJobExt;
use crate::engine::{Engine, Options, StartOptions};
use crate::local::volatile::{
    VolatileExecutionStore, VolatileJobQueue, VolatileRegistry, VolatileScheduler,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

fn engine() -> Engine {
    let queue = VolatileJobQueue::new(4);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let registry = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    Engine::new(Options {
        store,
        queue,
        registry: VolatileRegistry::new(Some(registry), HashMap::new()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "control-tests".into(),
        planner: Default::default(),
    })
    .expect("engine")
}

fn engine_with_store() -> (Engine, Arc<VolatileExecutionStore>, Arc<VolatileJobQueue>) {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let registry = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: VolatileRegistry::new(Some(registry), HashMap::new()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "control-helper-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    (engine, store, queue)
}

fn view() -> ExecutionView {
    let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": {
            "executionId": "control-tests",
            "runId": "run-0"
        },
        "definition": {
            "api_version": "1.0.0",
            "workflow": {
                "id": "control-tests",
                "event_schema": {
                    "type": "object"
                }
            },
            "nodes": []
        },
        "event": {},
        "context": {},
        "state": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": {
            "now": "2026-01-02T03:04:05Z",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot")
        },
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {},
        "workflow": {}
    }))
    .expect("view");
    view.definition = Arc::new(WorkflowDocument {
        nodes: vec![NodeDefinition {
            id: "parent".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
        ..WorkflowDocument::default()
    });
    view
}

fn job() -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("control-tests", "run-0").expect("execution"),
        invocation_id: InvocationId::new("invocation-0").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition-0").expect("transition id"),
        node: JobNodeRef::named("parent").expect("node id"),
        kind: JobKind::Run,
    }
}

fn state() -> TryRunState {
    TryRunState {
        control_id: "try-0".into(),
        parent_node: "parent".into(),
        body_descriptors: vec![
            json!({
                "id": "first",
                "operation": "MAPPING"
            }),
            json!({
                "id": "second",
                "operation": "MAPPING"
            }),
        ],
        compensation_descriptors: vec![
            json!({"for": "first", "with": {"id": "undo", "operation": "MAPPING"}}),
        ],
        body: vec![TryStepState::default(), TryStepState::default()],
        ..TryRunState::default()
    }
}

fn state_with_finally() -> TryRunState {
    TryRunState {
        finally_descriptors: vec![json!({
            "id": "cleanup",
            "operation": "MAPPING"
        })],
        finally: vec![TryStepState::default()],
        ..state()
    }
}

fn ctx<'a>(
    current: &'a ExecutionView,
    job: &'a Job,
    index: usize,
    output: &'a Option<Value>,
    error: &'a Option<String>,
) -> ControlStepCtx<'a> {
    ControlStepCtx {
        current,
        control_id: "try-0",
        parent_node: "parent",
        job,
        index,
        attempts: 2,
        output,
        error,
    }
}

#[test]
fn control_step_outcomes_expose_errors_and_outputs_by_variant() {
    // Arrange
    let output = Output {
        values: JsonMap::from_iter([("value".into(), json!(7))]),
        ..Output::default()
    };
    let continue_as_new = ContinueAsNew {
        next_run_id: "run-1".into(),
        event: json!({}),
        context: json!({}),
        variables: json!({}),
        metadata: json!({}),
    };

    // Act
    let (complete, _) = control_step_output(RunOutcome::Complete(output));
    let (suspended, _) = control_step_output(RunOutcome::Suspend(SuspendRequest::Timer {
        duration: Duration::from_secs(1),
    }));
    let continue_error = control_step_outcome_error(&RunOutcome::ContinueAsNew(continue_as_new));
    let control_error =
        control_step_outcome_error(&RunOutcome::Control(ControlRequest::StartTry {
            control_id: "try".into(),
            parent_node: "parent".into(),
            body: Vec::new(),
            compensate: Vec::new(),
            finally: Vec::new(),
        }));

    // Assert
    assert_eq!(complete, Some(json!({"value": 7})));
    assert_eq!(suspended, None);
    assert_eq!(
        continue_error.as_deref(),
        Some("control step cannot continue_as_new")
    );
    assert_eq!(
        control_error.as_deref(),
        Some("nested durable control is not supported")
    );
}

#[test]
fn control_node_wake_is_serialized_into_the_node_input() {
    // Arrange
    let node = NodeDefinition {
        id: "step".into(),
        ..NodeDefinition::default()
    };
    let wake = ControlWake {
        control_id: "try-1".into(),
        parent_node: "parent".into(),
        phase: ControlStepPhase::Body,
        index: 2,
    };

    // Act
    let node = control_node_with_wake(node, &wake);

    // Assert
    assert_eq!(node.input["__flektor_control_wake"], json!(wake));
}

#[test]
fn control_node_parsing_accepts_valid_steps_and_rejects_malformed_steps() {
    // Arrange
    let valid = json!({
        "id": "step",
        "operation": "MAPPING"
    });
    let invalid = json!({
        "name": 7,
        "operation": "MAPPING"
    });

    // Act
    let parsed = parse_control_node(&valid).expect("valid control node");
    let error = parse_control_node(&invalid).expect_err("invalid control node");

    // Assert
    assert_eq!(parsed.id, "step");
    assert!(error.to_string().contains("<redacted>"));
}

#[test]
fn control_wake_prefers_payload_and_falls_back_to_job_input() {
    // Arrange
    let wake = ControlWake {
        control_id: "try-1".into(),
        parent_node: "parent".into(),
        phase: ControlStepPhase::Resume,
        index: 0,
    };
    let mut job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("execution", "run").expect("execution"),
        invocation_id: InvocationId::new("invocation").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition").expect("transition id"),
        node: JobNodeRef::named("parent").expect("node id"),
        kind: JobKind::Run,
    };
    job.node.input.insert(
        "__flektor_control_wake".into(),
        serde_json::to_value(&wake).expect("wake"),
    );

    // Act
    let from_input = control_wake_for(&job, &WakePayload::default());
    let from_payload = control_wake_for(
        &job,
        &WakePayload {
            control: Some(wake.clone()),
            ..WakePayload::default()
        },
    );

    // Assert
    assert_eq!(from_input, Some(wake.clone()));
    assert_eq!(from_payload, Some(wake));
    job.node
        .input
        .insert("__flektor_control_wake".into(), json!({"invalid": true}));
    assert_eq!(control_wake_for(&job, &WakePayload::default()), None);
}

#[test]
fn control_body_success_enqueues_next_step_and_finishes_on_last_step() {
    // Arrange
    let engine = engine();
    let current = view();
    let job = job();
    let output = Some(json!({"ok": true}));
    let no_error = None;

    // Act
    let (next_jobs, next_state) = engine
        .apply_control_body_step(&ctx(&current, &job, 0, &output, &no_error), state())
        .expect("next body step");
    let (finished_jobs, finished_state) = engine
        .apply_control_body_step(&ctx(&current, &job, 1, &output, &no_error), state())
        .expect("resume step");

    // Assert
    assert_eq!(next_jobs.len(), 1);
    assert_eq!(next_jobs[0].node.id, "second");
    assert_eq!(next_state.body[0].status, TryStepStatus::Completed);
    assert_eq!(next_state.completion_order, vec![0]);
    assert!(finished_state.finished);
    assert!(matches!(
        finished_jobs[0].kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Resume,
            ref parent_node,
            ..
        } if parent_node == "parent"
    ));
}

#[test]
fn control_body_failure_collects_reverse_compensations_or_resumes_without_them() {
    // Arrange
    let engine = engine();
    let current = view();
    let job = job();
    let output = Some(json!({"ok": true}));
    let error = Some("body failed".into());
    let mut with_compensation = state();
    with_compensation.completion_order = vec![0];
    let without_compensation = TryRunState {
        body_descriptors: vec![json!({
            "id": "first",
            "operation": "MAPPING"
        })],
        body: vec![TryStepState::default()],
        ..state()
    };

    // Act
    let (compensation_jobs, compensated_state) = engine
        .apply_control_body_step(&ctx(&current, &job, 1, &output, &error), with_compensation)
        .expect("compensation");
    let (resume_jobs, failed_state) = engine
        .apply_control_body_step(
            &ctx(&current, &job, 0, &output, &error),
            without_compensation,
        )
        .expect("failed try");

    // Assert
    assert_eq!(compensation_jobs[0].node.id, "undo");
    assert_eq!(
        compensated_state.original_error.as_deref(),
        Some("body failed")
    );
    assert_eq!(compensated_state.compensations[0].for_index, 0);
    assert!(failed_state.finished);
    assert!(matches!(
        resume_jobs[0].kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Resume,
            ref parent_node,
            ..
        } if parent_node == "parent"
    ));
}

#[test]
fn control_compensation_updates_status_and_enqueues_next_or_resume() {
    // Arrange
    let engine = engine();
    let current = view();
    let job = job();
    let output = Some(json!({"ok": true}));
    let no_error = None;
    let error = Some("undo failed".into());
    let mut state = state();
    state.compensations = vec![
        TryCompensationState {
            for_index: 0,
            node: serde_json::to_string(&json!({
                "id": "undo",
                "operation": "MAPPING"
            }))
            .expect("node"),
            ..TryCompensationState::default()
        },
        TryCompensationState {
            for_index: 1,
            node: serde_json::to_string(&json!({
                "id": "undo-second",
                "operation": "MAPPING"
            }))
            .expect("node"),
            ..TryCompensationState::default()
        },
    ];

    // Act
    let (next_jobs, next_state) = engine
        .apply_control_compensation_step(&ctx(&current, &job, 0, &output, &no_error), state.clone())
        .expect("next compensation");
    let (resume_jobs, failed_state) = engine
        .apply_control_compensation_step(&ctx(&current, &job, 0, &output, &error), state)
        .expect("failed compensation");

    // Assert
    assert_eq!(next_jobs[0].node.id, "undo-second");
    assert_eq!(next_state.compensations[0].status, TryStepStatus::Completed);
    assert!(failed_state.finished);
    assert_eq!(
        failed_state.compensation_error.as_deref(),
        Some("undo failed")
    );
    assert!(matches!(
        resume_jobs[0].kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Resume,
            ref parent_node,
            ..
        } if parent_node == "parent"
    ));
}

#[test]
fn finally_runs_after_body_and_compensation_paths() {
    let engine = engine();
    let current = view();
    let job = job();
    let output = Some(json!({"ok": true}));
    let error = Some("body failed".into());
    let mut initial = state_with_finally();
    initial.completion_order = vec![0];

    let (compensation_jobs, after_body) = engine
        .apply_control_body_step(&ctx(&current, &job, 1, &output, &error), initial)
        .expect("body failure");
    let (finally_jobs, after_compensation) = engine
        .apply_control_compensation_step(&ctx(&current, &job, 0, &output, &None), after_body)
        .expect("compensation completion");
    let (resume_jobs, finished) = engine
        .apply_control_finally_step(&ctx(&current, &job, 0, &output, &None), after_compensation)
        .expect("finally completion");

    assert!(matches!(
        compensation_jobs[0].kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Compensation,
            index: 0,
            ..
        }
    ));
    assert!(matches!(
        finally_jobs[0].kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Finally,
            index: 0,
            ..
        }
    ));
    assert_eq!(finished.finally[0].status, TryStepStatus::Completed);
    assert!(finished.finished);
    assert!(matches!(
        resume_jobs[0].kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Resume,
            ..
        }
    ));
}

#[test]
fn finally_failure_after_success_is_a_root_failure() {
    let engine = engine();
    let current = view();
    let job = job();
    let output = Some(json!({"ok": true}));
    let error = Some("cleanup failed".into());
    let mut state = state_with_finally();
    state.completion_order = vec![0, 1];

    let (jobs, state) = engine
        .apply_control_finally_step(&ctx(&current, &job, 0, &output, &error), state)
        .expect("finally failure");

    assert!(state.finished);
    assert_eq!(state.finally_error.as_deref(), Some("cleanup failed"));
    assert_eq!(state.finally_error_index, Some(0));
    assert!(matches!(
        jobs[0].kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Resume,
            ..
        }
    ));
}

#[test]
fn finally_error_payload_links_cancelled_or_failed_control_errors() {
    let engine = engine();
    let mut state = state_with_finally();
    state.original_error = Some("body failed".into());
    state.original_error_index = Some(1);
    state.compensation_error = Some("undo failed".into());
    state.compensation_error_index = Some(0);
    state.compensations = vec![TryCompensationState {
        for_index: 0,
        node: serde_json::to_string(&json!({
            "id": "undo",
            "operation": "MAPPING"
        }))
        .expect("compensation"),
        ..TryCompensationState::default()
    }];
    state.finally_error = Some("cleanup failed".into());
    state.finally_error_index = Some(0);

    let first = engine.control_failures(&view(), &state);
    let second = engine.control_failures(&view(), &state);

    assert_eq!(first, second);
    assert_eq!(first.len(), 3);
    assert_eq!(
        first[2].attribution.parent_error_id.as_deref(),
        Some(first[0].attribution.id.as_str())
    );

    let mut cancelled = state_with_finally();
    cancelled.cancel_requested = true;
    cancelled.original_error = Some("cancelled by operator".into());
    cancelled.finally_error = Some("cleanup failed".into());
    cancelled.finally_error_index = Some(0);
    let cancelled_failures = engine.control_failures(&view(), &cancelled);
    assert_eq!(cancelled_failures.len(), 2);
    assert_eq!(cancelled_failures[0].failure.code, ErrorCode::Cancelled);
    assert_eq!(
        cancelled_failures[1].attribution.parent_error_id.as_deref(),
        Some(cancelled_failures[0].attribution.id.as_str())
    );
}

#[tokio::test]
async fn finally_failure_is_persisted_with_the_original_failure_chain() {
    // Arrange
    let (engine, store, queue) = engine_with_store();
    let mut snapshot = view();
    let mut definition = (*snapshot.definition).clone();
    definition.workflow.entry = vec!["parent".into()];
    definition.workflow.event_schema = Some(json!({"type": "object"}).as_object().unwrap().clone());
    snapshot.definition = Arc::new(definition);
    snapshot
        .pending_invocations
        .insert("parent".into(), "invocation-0".into());
    snapshot.nodes_mut().insert(
        "parent".into(),
        NodeState {
            name: "parent".into(),
            status: NodeStatus::Waiting,
            ..NodeState::default()
        },
    );
    snapshot.control.try_runs.insert(
        "try-chain".into(),
        TryRunState {
            control_id: "try-chain".into(),
            parent_node: "parent".into(),
            body_descriptors: vec![json!({"id": "work", "operation": "MAPPING"})],
            finally_descriptors: vec![json!({
                "id": "cleanup",
                "operation": "MAPPING"
            })],
            original_error: Some("body failed".into()),
            original_error_index: Some(0),
            finally_error: Some("cleanup failed".into()),
            finally_error_index: Some(0),
            body: vec![TryStepState {
                status: TryStepStatus::Failed,
                ..TryStepState::default()
            }],
            finally: vec![TryStepState {
                status: TryStepStatus::Failed,
                ..TryStepState::default()
            }],
            finished: true,
            ..TryRunState::default()
        },
    );
    store.restore_view(snapshot.clone()).expect("restore view");
    let resume = Job {
        kind: JobKind::ControlStep {
            control_id: "try-chain".into(),
            parent_node: "parent".into(),
            phase: ControlStepPhase::Resume,
            index: 0,
        },
        ..job()
    };

    // Act
    engine
        .enqueue_control_resume(
            &NodeContext::new(),
            &resume,
            &snapshot,
            "try-chain",
            "parent",
        )
        .await
        .expect("enqueue failed control wake");
    let wake = queue.receive(&NodeContext::new()).await.expect("wake job");
    let payload = match wake.job.kind.clone() {
        JobKind::Wake { payload, .. } => payload,
        other => panic!("unexpected job: {other:?}"),
    };
    engine
        .handle_wake(&NodeContext::new(), wake.job, WakeReason::Timer, payload)
        .await
        .expect("persist failed control wake");
    let result = store
        .load(&NodeContext::new(), &snapshot.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Failed);
    let original = result
        .timeline
        .iter()
        .find(|entry| entry.kind == EventKind::NodeFinished && entry.node_id == "work")
        .and_then(|entry| entry.attribution.as_ref())
        .expect("original attribution");
    let finally = result
        .timeline
        .iter()
        .find(|entry| entry.kind == EventKind::NodeFinished && entry.node_id == "cleanup")
        .and_then(|entry| entry.attribution.as_ref())
        .expect("finally attribution");
    let parent = result
        .timeline
        .iter()
        .find(|entry| entry.kind == EventKind::NodeFinished && entry.node_id == "parent")
        .and_then(|entry| entry.attribution.as_ref())
        .expect("parent attribution");
    assert_eq!(
        finally.parent_error_id.as_deref(),
        Some(original.id.as_str())
    );
    assert_eq!(parent.parent_error_id.as_deref(), Some(finally.id.as_str()));
    let chain = root_cause_chain(&result.timeline, &parent.id).expect("root cause chain");
    assert_eq!(chain.len(), 3);
    assert_eq!(chain[0].id, original.id);
    assert_eq!(chain[1].id, finally.id);
    assert_eq!(chain[2].id, parent.id);
}

#[test]
fn cancellation_runs_compensation_before_finally() {
    let engine = engine();
    let current = view();
    let mut state = state_with_finally();
    state.parent_invocation_id = "invocation-0".into();
    state.completion_order = vec![0];

    let first = prepare_cancelled_try_job(
        &current,
        &mut state,
        "cancelled by operator",
        current.metadata.now.expect("timestamp"),
    )
    .expect("cancel cleanup")
    .expect("compensation job");
    let output = Some(json!({"ok": true}));
    let (next_jobs, state) = engine
        .apply_control_compensation_step(&ctx(&current, &first, 0, &output, &None), state)
        .expect("compensation");

    assert!(state.cancel_requested);
    assert_eq!(
        state.original_error.as_deref(),
        Some("cancelled by operator")
    );
    assert!(matches!(
        first.kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Compensation,
            ..
        }
    ));
    assert!(matches!(
        next_jobs[0].kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Finally,
            index: 0,
            ..
        }
    ));
}

#[test]
fn finally_state_round_trip_preserves_phase_progress() {
    let mut state = state_with_finally();
    state.finally[0].status = TryStepStatus::Failed;
    state.finally_error = Some("cleanup failed".into());
    state.finally_error_index = Some(0);
    state.finished = true;

    let encoded = serde_json::to_value(&state).expect("encode state");
    let decoded: TryRunState = serde_json::from_value(encoded).expect("decode state");

    assert_eq!(decoded, state);
}

#[test]
fn control_step_indices_out_of_range_are_rejected() {
    // Arrange
    let engine = engine();
    let current = view();
    let job = job();
    let output = Some(json!({"ok": true}));
    let error = None;
    let state = state();

    // Act
    let body_error =
        engine.apply_control_body_step(&ctx(&current, &job, 9, &output, &error), state.clone());
    let compensation_error =
        engine.apply_control_compensation_step(&ctx(&current, &job, 9, &output, &error), state);

    // Assert
    assert!(
        matches!(body_error, Err(CoreError::InvalidCommand { reason: message }) if message.contains("body step"))
    );
    assert!(
        matches!(compensation_error, Err(CoreError::InvalidCommand { reason: message }) if message.contains("compensation"))
    );
}

#[test]
fn control_node_resolution_covers_body_compensation_and_resume_phases() {
    // Arrange
    let current = view();
    let mut state = state();
    state.compensations = vec![TryCompensationState {
        for_index: 0,
        node: serde_json::to_string(&json!({
            "id": "undo",
            "operation": "MAPPING"
        }))
        .expect("compensation"),
        ..TryCompensationState::default()
    }];
    let body_wake = ControlWake {
        control_id: "try-0".into(),
        parent_node: "parent".into(),
        phase: ControlStepPhase::Body,
        index: 0,
    };
    let compensation_wake = ControlWake {
        phase: ControlStepPhase::Compensation,
        ..body_wake.clone()
    };
    let resume_wake = ControlWake {
        phase: ControlStepPhase::Resume,
        ..body_wake.clone()
    };

    // Act
    let body = control_node_for(&current, &state, &body_wake).expect("body");
    let compensation =
        control_node_for(&current, &state, &compensation_wake).expect("compensation");
    let resume = control_node_for(&current, &state, &resume_wake).expect("resume");
    let missing_body = control_node_for(
        &current,
        &state,
        &ControlWake {
            index: 9,
            ..body_wake
        },
    );
    let missing_compensation = control_node_for(
        &current,
        &state,
        &ControlWake {
            index: 9,
            ..compensation_wake
        },
    );

    // Assert
    assert_eq!(body.id, "first");
    assert_eq!(compensation.id, "undo");
    assert_eq!(resume.id, "parent");
    assert!(
        matches!(missing_body, Err(CoreError::InvalidCommand { reason: message }) if message.contains("body"))
    );
    assert!(
        matches!(missing_compensation, Err(CoreError::InvalidCommand { reason: message }) if message.contains("compensation"))
    );
}

#[test]
fn control_jobs_preserve_execution_metadata_and_phase_identity() {
    // Arrange
    let current = view();
    let now = chrono::Utc::now();
    let node = NodeDefinition {
        id: "step".into(),
        ..NodeDefinition::default()
    };
    let state = state();

    // Act
    let job = control_step_job(ControlStepJobInput {
        current: &current,
        control_id: "try-0",
        parent_node: "parent",
        parent_invocation: "invocation-0",
        phase: ControlStepPhase::Body,
        index: 2,
        node,
        now,
    })
    .expect("control step job");
    let resumed = resume_job(&current, &state, "invocation-0", now).expect("resume job");

    // Assert
    assert_eq!(job.execution, current.execution);
    assert_eq!(job.node.id, "step");
    assert_eq!(job.generation, current.generation);
    assert!(matches!(
        job.kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Body,
            index: 2,
            ..
        }
    ));
    assert!(matches!(
        resumed.kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Resume,
            index: 0,
            ..
        }
    ));
}

#[tokio::test]
async fn control_handlers_reject_wrong_job_kinds_and_malformed_control_steps() {
    // Arrange
    let engine = engine();
    let context = NodeContext::default();
    let mut ordinary_job = job();
    ordinary_job.kind = JobKind::Run;
    let malformed = ControlRequest::StartTry {
        control_id: "try-0".into(),
        parent_node: "parent".into(),
        body: vec![json!({"name": 7})],
        compensate: Vec::new(),
        finally: Vec::new(),
    };

    // Act
    let control_error = engine
        .handle_control_step(&context, ordinary_job.clone())
        .await;
    let start_error = engine
        .persist_control_start(&context, &ordinary_job, malformed)
        .await;

    // Assert
    assert!(
        matches!(control_error, Err(CoreError::InvalidCommand { reason: message }) if message.contains("non-control"))
    );
    assert!(
        matches!(start_error, Err(CoreError::Message { message }) if message.contains("invalid body step"))
    );
}

#[tokio::test]
async fn starting_a_control_try_persists_waiting_state_and_enqueues_its_first_step() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = {
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        Engine::new(Options {
            store,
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
            ports: RuntimePorts::default(),
            claim_lease: Duration::from_secs(30),
            owner_id: "control-start-tests".into(),
            planner: Default::default(),
        })
        .expect("engine")
    };
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "control-start".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["parent".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "parent".into(),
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
    let mut deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("parent job");
    let job = deliveries.remove(0).job;

    // Act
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
        .expect("claim parent")
        .expect("parent claim");
    engine
        .persist_control_start(
            &claim_context,
            &job,
            ControlRequest::StartTry {
                control_id: "try-1".into(),
                parent_node: "parent".into(),
                body: vec![json!({
                    "id": "step",
                    "operation": "MAPPING"
                })],
                compensate: Vec::new(),
                finally: vec![json!({
                    "id": "cleanup",
                    "operation": "MAPPING"
                })],
            },
        )
        .await
        .expect("control start");
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load result")
        .expect("result view");
    let control_job = queue
        .receive(&NodeContext::new())
        .await
        .expect("control job");

    // Assert
    assert_eq!(result.nodes["parent"].status, NodeStatus::Waiting);
    assert!(result.control.try_runs.contains_key("try-1"));
    assert!(matches!(
        control_job.job.kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Body,
            index: 0,
            ..
        }
    ));
}

#[tokio::test]
async fn control_try_body_resume_and_wake_complete_the_parent_node() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let registry = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let engine = Engine::new(Options {
        store,
        queue: queue.clone(),
        registry: VolatileRegistry::new(Some(registry), HashMap::new()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "control-cycle-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "control-cycle".into(),
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            entry: vec!["parent".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "parent".into(),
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
    let mut parent_delivery = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("parent job");
    let parent_job = parent_delivery.remove(0).job;
    let context = NodeContext::new().with_execution(
        &parent_job.execution,
        &parent_job.invocation_id,
        &ExecutionContext {
            execution: parent_job.execution.clone(),
            invocation_id: parent_job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    engine
        .claim(&context, &parent_job)
        .await
        .expect("claim parent")
        .expect("parent claim");
    engine
        .persist_control_start(
            &context,
            &parent_job,
            ControlRequest::StartTry {
                control_id: "try-cycle".into(),
                parent_node: "parent".into(),
                body: vec![json!({
                    "id": "step",
                    "operation": "MAPPING"
                })],
                compensate: Vec::new(),
                finally: vec![json!({
                    "id": "cleanup",
                    "operation": "MAPPING"
                })],
            },
        )
        .await
        .expect("control start");
    let control_job = TimeTimeout(Duration::from_secs(1), queue.receive(&context))
        .await
        .expect("control body job timeout")
        .expect("control body job");
    // Act
    engine
        .handle_control_step(&context, control_job.job)
        .await
        .expect("control body");
    assert_eq!(queue.pending(), 1);
    let finally_job = TimeTimeout(Duration::from_secs(1), queue.receive(&context))
        .await
        .expect("finally job timeout")
        .expect("finally job");
    assert!(matches!(
        finally_job.job.kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Finally,
            index: 0,
            ..
        }
    ));
    engine
        .handle_control_step(&context, finally_job.job)
        .await
        .expect("control finally");
    let resume_job = TimeTimeout(Duration::from_secs(1), queue.receive(&context))
        .await
        .expect("resume job timeout")
        .expect("resume job");
    engine
        .handle_control_step(&context, resume_job.job)
        .await
        .expect("control resume");
    let wake_job = TimeTimeout(Duration::from_secs(1), queue.receive(&context))
        .await
        .expect("control wake timeout")
        .expect("control wake");
    let payload = match wake_job.job.kind.clone() {
        JobKind::Wake { payload, .. } => payload,
        other => panic!("unexpected wake job: {other:?}"),
    };
    engine
        .handle_wake(&context, wake_job.job, WakeReason::Timer, payload)
        .await
        .expect("parent wake");
    let result = engine
        .load(&context, &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.nodes["parent"].status, NodeStatus::Succeeded);
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert!(result.control.try_runs["try-cycle"].finished);
    assert_eq!(
        result.control.try_runs["try-cycle"].finally[0].status,
        TryStepStatus::Completed
    );
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::WaitWoken)
    );
}

#[tokio::test]
async fn current_control_step_executes_body_and_enqueues_resume_wake() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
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
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "control-current-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let mut snapshot = view();
    snapshot
        .pending_invocations
        .insert("step".into(), "invocation-0".into());
    snapshot.control.try_runs.insert(
        "try-current".into(),
        TryRunState {
            control_id: "try-current".into(),
            parent_node: "parent".into(),
            body_descriptors: vec![json!({
                "id": "step",
                "operation": "MAPPING"
            })],
            body: vec![TryStepState::default()],
            ..TryRunState::default()
        },
    );
    store.restore_view(snapshot).expect("restore view");
    let mut body_job = job();
    body_job.node = NodeDefinition {
        id: "step".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }
    .try_into()
    .expect("step node");
    body_job.kind = JobKind::ControlStep {
        control_id: "try-current".into(),
        parent_node: "parent".into(),
        phase: ControlStepPhase::Body,
        index: 0,
    };
    let context = NodeContext::new().with_execution(
        &body_job.execution,
        &body_job.invocation_id,
        &ExecutionContext {
            execution: body_job.execution.clone(),
            invocation_id: body_job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    queue
        .enqueue(&context, body_job)
        .await
        .expect("enqueue body");
    let body_delivery = queue.receive(&context).await.expect("body job");
    engine
        .claim(&context, &body_delivery.job)
        .await
        .expect("claim body")
        .expect("body claim");

    // Act
    engine
        .persist_control_step(PersistControlStepInput {
            context: &context,
            job: &body_delivery.job,
            control_id: "try-current",
            parent_node: "parent",
            phase: ControlStepPhase::Body,
            index: 0,
            output: Some(json!({"ok": true})),
            error: None,
            attempts: 1,
            effects: StepEffects::default(),
            settles_wait: false,
        })
        .await
        .expect("body step");
    let resume_delivery = queue.receive(&context).await.expect("resume job");
    let resumed_view = store
        .load(
            &context,
            &ExecutionRef::new("control-tests", "run-0").expect("execution"),
        )
        .await
        .expect("load claimed view")
        .expect("claimed view");
    engine
        .enqueue_control_resume(
            &context,
            &resume_delivery.job,
            &resumed_view,
            "try-current",
            "parent",
        )
        .await
        .expect("resume step");
    let wake = queue.receive(&context).await.expect("wake job");
    let result = store
        .load(
            &context,
            &ExecutionRef::new("control-tests", "run-0").expect("execution"),
        )
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert!(result.control.try_runs["try-current"].finished);
    assert!(matches!(wake.job.kind, JobKind::Wake { .. }));
}

#[tokio::test]
async fn control_step_suspend_persists_running_step_and_subscription() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let ports = RuntimePorts {
        scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
        ..RuntimePorts::default()
    };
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
        owner_id: "control-suspend-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let mut snapshot = view();
    snapshot
        .pending_invocations
        .insert("step".into(), "invocation-0".into());
    snapshot.control.try_runs.insert(
        "try-suspend".into(),
        TryRunState {
            control_id: "try-suspend".into(),
            parent_node: "parent".into(),
            body_descriptors: vec![json!({
                "id": "step",
                "operation": "MAPPING"
            })],
            body: vec![TryStepState::default()],
            ..TryRunState::default()
        },
    );
    store.restore_view(snapshot).expect("restore view");
    let mut body_job = job();
    body_job.node = NodeDefinition {
        id: "step".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }
    .try_into()
    .expect("step node");
    body_job.kind = JobKind::ControlStep {
        control_id: "try-suspend".into(),
        parent_node: "parent".into(),
        phase: ControlStepPhase::Body,
        index: 0,
    };
    let context = NodeContext::new().with_execution(
        &body_job.execution,
        &body_job.invocation_id,
        &ExecutionContext {
            execution: body_job.execution.clone(),
            invocation_id: body_job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    queue
        .enqueue(&context, body_job.clone())
        .await
        .expect("enqueue body");
    let delivery = queue.receive(&context).await.expect("body job");
    engine
        .claim(&context, &delivery.job)
        .await
        .expect("claim body")
        .expect("body claim");
    let claimed = store
        .load(&context, &body_job.execution)
        .await
        .expect("load claimed view")
        .expect("claimed view");

    // Act
    engine
        .persist_control_step_suspend(
            &context,
            &delivery.job,
            &claimed,
            ControlWake {
                control_id: "try-suspend".into(),
                parent_node: "parent".into(),
                phase: ControlStepPhase::Body,
                index: 0,
            },
            SuspendRequest::Timer {
                duration: Duration::from_secs(60),
            },
        )
        .await
        .expect("suspend control step");
    let result = store
        .load(&context, &body_job.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(
        result.control.try_runs["try-suspend"].body[0].status,
        TryStepStatus::Running
    );
    assert_eq!(
        result
            .state
            .subscriptions()
            .entries()
            .iter()
            .filter(|subscription| subscription.node == "parent")
            .count(),
        1
    );
}

#[tokio::test]
async fn a_lock_wake_runs_the_waiting_body_step_again() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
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
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "control-wake-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let mut snapshot = view();
    snapshot
        .pending_invocations
        .insert("parent".into(), "invocation-0".into());
    snapshot.nodes_mut().insert(
        "parent".into(),
        NodeState {
            name: "parent".into(),
            status: NodeStatus::Waiting,
            ..NodeState::default()
        },
    );
    snapshot.control.try_runs.insert(
        "try-wake".into(),
        TryRunState {
            control_id: "try-wake".into(),
            parent_node: "parent".into(),
            body_descriptors: vec![json!({
                "id": "step",
                "operation": "MAPPING"
            })],
            body: vec![TryStepState::default()],
            ..TryRunState::default()
        },
    );
    store.restore_view(snapshot).expect("restore view");
    let mut wake_job = job();
    wake_job.kind = JobKind::Wake {
        reason: WakeReason::Lock,
        payload: WakePayload::default(),
    };
    let context = NodeContext::new().with_execution(
        &wake_job.execution,
        &wake_job.invocation_id,
        &ExecutionContext {
            execution: wake_job.execution.clone(),
            invocation_id: wake_job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    let claimed = engine
        .claim(&context, &wake_job)
        .await
        .expect("claim wake")
        .expect("wake claim");

    // Act
    engine
        .handle_control_wake(
            &context,
            wake_job,
            &claimed,
            ControlWake {
                control_id: "try-wake".into(),
                parent_node: "parent".into(),
                phase: ControlStepPhase::Body,
                index: 0,
            },
            WakeReason::Lock,
            WakePayload::default(),
        )
        .await
        .expect("control wake");
    let result = store
        .load(
            &context,
            &ExecutionRef::new("control-tests", "run-0").expect("execution"),
        )
        .await
        .expect("load result")
        .expect("result view");
    let next = queue.receive(&context).await.expect("next control job");

    // Assert
    assert_eq!(
        result.control.try_runs["try-wake"].body[0].status,
        TryStepStatus::Running
    );
    assert!(matches!(
        next.job.kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Body,
            index: 0,
            ..
        }
    ));
}

#[test]
fn control_helpers_cover_malformed_followups_and_optional_compensations() {
    let engine = engine();
    let current = view();
    let job = job();
    let output = Some(json!({"ok": true}));
    let error = Some("body failed".into());

    let mut compensation_state = state();
    compensation_state.body_descriptors = vec![
        json!({"id": "first", "operation": "MAPPING"}),
        json!({"id": "second", "operation": "MAPPING"}),
    ];
    compensation_state.completion_order = vec![0, 1, 9];
    compensation_state.compensation_descriptors = vec![
        json!({"for": "first", "with": {"id": "undo", "operation": "MAPPING"}}),
        json!({"for": "second"}),
    ];
    let (jobs, updated) = engine
        .apply_control_body_step(&ctx(&current, &job, 1, &output, &error), compensation_state)
        .expect("compensation collection");
    assert_eq!(jobs[0].node.id, "undo");
    assert_eq!(updated.compensations.len(), 1);

    let mut malformed = state();
    malformed.body_descriptors = vec![
        json!({"id": "first", "operation": "MAPPING"}),
        json!({"id": "second", "operation": 7}),
    ];
    let parse_error =
        engine.apply_control_body_step(&ctx(&current, &job, 0, &output, &None), malformed);
    assert!(parse_error.is_err());
}

#[tokio::test]
async fn control_transactions_cover_empty_starts_stale_jobs_and_noop_states() {
    let (engine, store, queue) = engine_with_store();
    let mut snapshot = view();
    snapshot
        .pending_invocations
        .insert("parent".into(), "invocation-0".into());
    snapshot
        .state
        .insert(STATE_STATUSES.into(), json!({"parent": "running"}));
    snapshot.nodes_mut().insert(
        "parent".into(),
        NodeState {
            name: "parent".into(),
            status: NodeStatus::Running,
            ..NodeState::default()
        },
    );
    store.restore_view(snapshot.clone()).unwrap();
    let parent_job = job();
    let context = NodeContext::new().with_execution(
        &parent_job.execution,
        &parent_job.invocation_id,
        &ExecutionContext {
            execution: parent_job.execution.clone(),
            invocation_id: parent_job.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    engine.claim(&context, &parent_job).await.unwrap().unwrap();
    engine
        .persist_control_start(
            &context,
            &parent_job,
            ControlRequest::StartTry {
                control_id: "empty".into(),
                parent_node: String::new(),
                body: Vec::new(),
                compensate: Vec::new(),
                finally: Vec::new(),
            },
        )
        .await
        .unwrap();
    let resume = queue.receive(&context).await.unwrap();
    assert!(matches!(
        resume.job.kind,
        JobKind::ControlStep {
            phase: ControlStepPhase::Resume,
            ..
        }
    ));

    engine
        .persist_control_start(
            &context,
            &parent_job,
            ControlRequest::StartTry {
                control_id: "stale".into(),
                parent_node: String::new(),
                body: Vec::new(),
                compensate: Vec::new(),
                finally: Vec::new(),
            },
        )
        .await
        .unwrap();

    let (noop_engine, noop_store, _) = engine_with_store();
    noop_store.restore_view(view()).unwrap();
    let missing = noop_engine
        .persist_control_step(PersistControlStepInput {
            context: &NodeContext::new(),
            job: &job(),
            control_id: "missing",
            parent_node: "parent",
            phase: ControlStepPhase::Body,
            index: 0,
            output: None,
            error: None,
            attempts: 1,
            effects: StepEffects::default(),
            settles_wait: false,
        })
        .await;
    assert!(missing.is_ok());

    let mut finished = view();
    finished.control.try_runs.insert(
        "finished".into(),
        TryRunState {
            control_id: "finished".into(),
            finished: true,
            ..TryRunState::default()
        },
    );
    noop_store.restore_view(finished).unwrap();
    noop_engine
        .persist_control_step(PersistControlStepInput {
            context: &NodeContext::new(),
            job: &job(),
            control_id: "finished",
            parent_node: "parent",
            phase: ControlStepPhase::Body,
            index: 0,
            output: None,
            error: None,
            attempts: 1,
            effects: StepEffects::default(),
            settles_wait: false,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn control_handlers_cover_unsupported_steps_and_missing_control_wakes() {
    let (engine, store, queue) = engine_with_store();
    let mut snapshot = view();
    snapshot.control.try_runs.insert(
        "unsupported".into(),
        TryRunState {
            control_id: "unsupported".into(),
            parent_node: "parent".into(),
            body_descriptors: vec![json!({"id": "unknown", "operation": "VENDOR.UNKNOWN:RUN"})],
            body: vec![TryStepState::default()],
            ..TryRunState::default()
        },
    );
    store.restore_view(snapshot).unwrap();
    let mut unsupported = job();
    unsupported.node = NodeDefinition {
        id: "unknown".into(),
        operation: Operation::Custom("VENDOR.UNKNOWN:RUN".into()),
        ..NodeDefinition::default()
    }
    .try_into()
    .expect("unknown node");
    unsupported.kind = JobKind::ControlStep {
        control_id: "unsupported".into(),
        parent_node: "parent".into(),
        phase: ControlStepPhase::Body,
        index: 0,
    };
    let context = NodeContext::new().with_execution(
        &unsupported.execution,
        &unsupported.invocation_id,
        &ExecutionContext {
            execution: unsupported.execution.clone(),
            invocation_id: unsupported.invocation_id.to_string(),
            ..ExecutionContext::default()
        },
    );
    engine
        .handle_control_step(&context, unsupported)
        .await
        .unwrap();
    assert!(queue.pending() > 0);

    let (noop_engine, noop_store, _) = engine_with_store();
    let mut finished = view();
    finished.control.try_runs.insert(
        "finished".into(),
        TryRunState {
            control_id: "finished".into(),
            finished: true,
            ..TryRunState::default()
        },
    );
    noop_store.restore_view(finished).unwrap();
    let missing = noop_engine
        .handle_control_wake(
            &NodeContext::new(),
            job(),
            &view(),
            ControlWake {
                control_id: "missing".into(),
                parent_node: "parent".into(),
                phase: ControlStepPhase::Body,
                index: 0,
            },
            WakeReason::Lock,
            WakePayload::default(),
        )
        .await;
    assert!(missing.is_ok());
    let finished_result = noop_engine
        .handle_control_wake(
            &NodeContext::new(),
            job(),
            &view(),
            ControlWake {
                control_id: "finished".into(),
                parent_node: "parent".into(),
                phase: ControlStepPhase::Body,
                index: 0,
            },
            WakeReason::Lock,
            WakePayload::default(),
        )
        .await;
    assert!(finished_result.is_ok());
}

/// Two completed effects with distinct undo handlers and a third, not yet finished, step. The
/// handlers are declared in execution order, so declaration order differs from undo order.
fn state_with_two_completed_effects() -> TryRunState {
    let completed = TryStepState {
        status: TryStepStatus::Completed,
        ..TryStepState::default()
    };
    TryRunState {
        control_id: "try-0".into(),
        parent_node: "parent".into(),
        parent_invocation_id: "invocation-0".into(),
        body_descriptors: vec![
            json!({"id": "reserve", "operation": "MAPPING"}),
            json!({"id": "charge", "operation": "MAPPING"}),
            json!({"id": "ship", "operation": "MAPPING"}),
        ],
        compensation_descriptors: vec![
            json!({"for": "reserve", "with": {"id": "release", "operation": "MAPPING"}}),
            json!({"for": "charge", "with": {"id": "refund", "operation": "MAPPING"}}),
        ],
        body: vec![completed.clone(), completed, TryStepState::default()],
        completion_order: vec![0, 1],
        finally_descriptors: vec![json!({"id": "cleanup", "operation": "MAPPING"})],
        finally: vec![TryStepState::default()],
        ..TryRunState::default()
    }
}

fn selected_undo(for_index: usize, id: &str, status: &str, attempts: u32) -> Value {
    let node = serde_json::to_string(&json!({"id": id, "operation": "MAPPING"})).expect("node");
    json!({
        "forIndex": for_index,
        "node": node,
        "status": status,
        "attempts": attempts,
        "error": null
    })
}

fn serialized_compensations(state: &TryRunState) -> Value {
    serde_json::to_value(&state.compensations).expect("compensations")
}

fn restored(state: &TryRunState) -> TryRunState {
    serde_json::from_value(serde_json::to_value(state).expect("serialize")).expect("restore")
}

fn fail_third_step(engine: &Engine, current: &ExecutionView) -> (Vec<Job>, TryRunState) {
    engine
        .apply_control_body_step(
            &ctx(current, &job(), 2, &None, &Some("ship failed".into())),
            state_with_two_completed_effects(),
        )
        .expect("failed third step")
}

fn cancel(current: &ExecutionView, state: &mut TryRunState) -> Job {
    prepare_cancelled_try_job(
        current,
        state,
        "cancelled by operator",
        current.metadata.now.expect("timestamp"),
    )
    .expect("cancel cleanup")
    .expect("cleanup job")
}

fn complete_undo(
    engine: &Engine,
    current: &ExecutionView,
    index: usize,
    state: TryRunState,
) -> (Vec<Job>, TryRunState) {
    engine
        .apply_control_compensation_step(&ctx(current, &job(), index, &None, &None), state)
        .expect("undo completion")
}

#[test]
fn body_failure_undoes_completed_effects_in_reverse_completion_order() {
    // Arrange
    let engine = engine();
    let current = view();

    // Act
    let (first_jobs, selected) = fail_third_step(&engine, &current);
    let selection = serialized_compensations(&selected);
    let (second_jobs, remaining) = complete_undo(&engine, &current, 0, selected);

    // Assert
    assert_eq!(first_jobs[0].node.id, "refund");
    assert_eq!(
        selection,
        json!([
            selected_undo(1, "refund", "pending", 0),
            selected_undo(0, "release", "pending", 0),
        ])
    );
    assert_eq!(second_jobs[0].node.id, "release");
    assert_eq!(
        serialized_compensations(&remaining),
        json!([
            selected_undo(1, "refund", "completed", 2),
            selected_undo(0, "release", "pending", 0),
        ])
    );
}

#[test]
fn cancellation_undoes_completed_effects_in_reverse_completion_order() {
    // Arrange
    let engine = engine();
    let current = view();
    let mut state = state_with_two_completed_effects();

    // Act
    let first = cancel(&current, &mut state);
    let selection = serialized_compensations(&state);
    let (second_jobs, remaining) = complete_undo(&engine, &current, 0, state);

    // Assert
    assert_eq!(first.node.id, "refund");
    assert_eq!(
        selection,
        json!([
            selected_undo(1, "refund", "pending", 0),
            selected_undo(0, "release", "pending", 0),
        ])
    );
    assert_eq!(second_jobs[0].node.id, "release");
    assert_eq!(
        serialized_compensations(&remaining),
        json!([
            selected_undo(1, "refund", "completed", 2),
            selected_undo(0, "release", "pending", 0),
        ])
    );
}

/// Completed steps without a matching handler, a handler without `with`, and completion indices
/// outside the body are skipped by both paths.
#[test]
fn both_paths_skip_missing_handlers_and_invalid_completion_indices() {
    // Arrange
    let engine = engine();
    let current = view();
    let mut fixture = state_with_two_completed_effects();
    fixture.completion_order = vec![0, 9, 1];
    let mut no_matching_handler = fixture.clone();
    no_matching_handler.compensation_descriptors = vec![
        json!({"for": "reserve", "with": {"id": "release", "operation": "MAPPING"}}),
        json!({"for": "unknown", "with": {"id": "refund", "operation": "MAPPING"}}),
    ];
    let mut handler_without_with = fixture;
    handler_without_with.compensation_descriptors[1] = json!({"for": "charge"});

    for state in [no_matching_handler, handler_without_with] {
        let mut cancelled = state.clone();

        // Act
        let (_, failed) = engine
            .apply_control_body_step(
                &ctx(&current, &job(), 2, &None, &Some("ship failed".into())),
                state,
            )
            .expect("failed third step");
        cancel(&current, &mut cancelled);

        // Assert
        let expected = json!([selected_undo(0, "release", "pending", 0)]);
        assert_eq!(serialized_compensations(&failed), expected);
        assert_eq!(serialized_compensations(&cancelled), expected);
    }
}

#[test]
fn restored_partial_compensation_continues_without_repeating_an_undo() {
    // Arrange
    let engine = engine();
    let mut current = view();
    let (first_jobs, selected) = fail_third_step(&engine, &current);
    let (second_jobs, partial) = complete_undo(&engine, &current, 0, selected);

    // Act
    let restored = restored(&partial);
    current
        .control
        .try_runs
        .insert("try-0".into(), restored.clone());
    let repeats_first = first_jobs[0].is_current_in(&current);
    let runs_second = second_jobs[0].is_current_in(&current);
    let (finally_jobs, finished) = complete_undo(&engine, &current, 1, restored);

    // Assert
    assert!(!repeats_first);
    assert!(runs_second);
    assert_eq!(finally_jobs[0].node.id, "cleanup");
    assert_eq!(
        serialized_compensations(&finished),
        json!([
            selected_undo(1, "refund", "completed", 2),
            selected_undo(0, "release", "completed", 2),
        ])
    );
}

#[test]
fn cancelling_a_restored_partial_compensation_does_not_repeat_an_undo() {
    // Arrange
    let engine = engine();
    let mut current = view();
    let (first_jobs, selected) = fail_third_step(&engine, &current);
    let (_, partial) = complete_undo(&engine, &current, 0, selected);
    let mut state = restored(&partial);

    // Act
    let next = cancel(&current, &mut state);
    current
        .control
        .try_runs
        .insert("try-0".into(), state.clone());

    // Assert
    assert_eq!(next.node.id, "release");
    assert!(next.is_current_in(&current));
    assert!(!first_jobs[0].is_current_in(&current));
    assert!(state.cancel_requested);
    assert_eq!(
        serialized_compensations(&state),
        json!([
            selected_undo(1, "refund", "completed", 2),
            selected_undo(0, "release", "pending", 0),
        ])
    );
}

#[test]
fn cancelling_after_a_failed_undo_moves_to_finally_without_retrying_it() {
    // Arrange
    let engine = engine();
    let current = view();
    let (_, selected) = fail_third_step(&engine, &current);
    let (_, failed_undo) = engine
        .apply_control_compensation_step(
            &ctx(&current, &job(), 0, &None, &Some("refund failed".into())),
            selected,
        )
        .expect("failed undo");
    let mut state = restored(&failed_undo);

    // Act
    let next = cancel(&current, &mut state);

    // Assert
    assert_eq!(next.node.id, "cleanup");
    assert_eq!(state.compensations, failed_undo.compensations);
    assert_eq!(state.compensation_error.as_deref(), Some("refund failed"));
    assert_eq!(state.compensation_error_index, Some(0));
}

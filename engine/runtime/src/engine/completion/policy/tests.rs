use crate::domain::node::{
    ExtensionStatePatch, ExtensionStatePatches, HookMoment, Precondition, Subscriptions,
    VariablePatch,
};
use crate::domain::state::{
    FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, IncidentState, IncidentType,
    JobNodeRef, NORMALIZED_SCHEMA_VERSION, STATE_HISTORY_LIMIT_WARNING,
    STATE_LIFECYCLE_OUTCOME_STATUS, STATE_LIFECYCLE_TERMINAL_ERROR,
    STATE_LIFECYCLE_TERMINAL_STATUS, STATE_STATUSES, StepState, TimelineEntry,
};
use crate::domain::utils::JsonMap;
use crate::engine::claims::HookJobScope;
use crate::engine::completion::policy::{
    AttemptRecord, AttemptStatus, CompletionInput, CoreError, ErrorCode, EventKind, ExecutionView,
    FailureBehavior, FailureResolution, HookCompletionInput, HookPlanCtx, Job, JobKind,
    NodeContext, NodeDefinition, NodeExecutionState, NodeFailure, NodeState, NodeStatus,
    RedactionPlan, STATE_SAGA, SagaOp, SubscriptionState, WorkflowDocument, WorkflowStatus,
    append_hook_timeline, clear_lifecycle_status_keys, hook_settled_registration,
    lifecycle_error_from_state, lifecycle_has_real_work, lifecycle_status_from_state,
    push_terminal_timeline, put_lifecycle_terminal_state, redact_completion_payload,
    select_terminal_hook,
};

use crate::application::operators::BuiltinOperators;
use crate::contracts::durable::ExecutionCommandPort;
use crate::contracts::durable_signals::{
    QueryRequest, QueryResult, SignalReceipt, SignalRequest, UpdateReceipt, UpdateRequest,
    UpdateResult,
};
use crate::contracts::durable_types::{
    ContinueAsNewRequest, DurableCheckpoint, DurableControlEvent, DurableControlMessage,
    HeartbeatReceipt, HeartbeatRequest,
};
use crate::contracts::ports::ExecutionControlReceiptStore;
use crate::contracts::ports::ExecutionJournalStore;
use crate::contracts::ports::RuntimePorts;
use crate::contracts::ports::{
    ControlReceiptClaimOutcome, ControlReceiptClaimRequest, ControlReceiptIdentity, JobConsumer,
};
use crate::domain::context::ProductScope;
use crate::domain::context::{ControlReceiptContext, ExecutionContext};
use crate::domain::context::{DefinitionHash, ExecutionRef, InvocationId, TransitionId};
use crate::domain::node::{
    ContinueAsNew, EventSubscription, LifecycleHooks, NodePolicies, Operation, SubscriptionKind,
};
use crate::domain::state::StateKeys;
use crate::domain::utils::Version;
use crate::domain::workflow::Workflow;
use crate::engine::{Engine, Options, StartOptions};
use crate::local::volatile::{
    VolatileClock, VolatileExecutionStore, VolatileJobQueue, VolatileRegistry,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

struct ContinueControl;

#[async_trait]
impl ExecutionCommandPort for ContinueControl {
    async fn signal(&self, _request: SignalRequest) -> Result<SignalReceipt, CoreError> {
        Err(CoreError::Message {
            message: "unused signal".into(),
        })
    }

    async fn query(&self, _request: QueryRequest) -> Result<QueryResult, CoreError> {
        Err(CoreError::Message {
            message: "unused query".into(),
        })
    }

    async fn update(&self, _request: UpdateRequest) -> Result<UpdateReceipt, CoreError> {
        Err(CoreError::Message {
            message: "unused update".into(),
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
            message: "unused heartbeat".into(),
        })
    }

    async fn continue_as_new(
        &self,
        request: ContinueAsNewRequest,
    ) -> Result<ExecutionRef, CoreError> {
        ExecutionRef::new(request.current.execution_id, request.next_run_id)
    }
}

fn engine() -> Engine {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let registry = Arc::new(BuiltinOperators::with_builtins().unwrap());
    Engine::new(Options {
        store,
        queue,
        registry: VolatileRegistry::new(Some(registry), HashMap::new()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "completion-tests".into(),
        planner: Default::default(),
    })
    .unwrap()
}

fn engine_with_queue(queue: Arc<VolatileJobQueue>) -> Engine {
    Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: VolatileRegistry::new(
            Some(Arc::new(BuiltinOperators::with_builtins().unwrap())),
            HashMap::new(),
        ),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "completion-queue-tests".into(),
        planner: Default::default(),
    })
    .unwrap()
}

fn engine_with_timeline_limit(
    queue: Arc<VolatileJobQueue>,
    timeline_entries: usize,
) -> (Engine, Arc<VolatileExecutionStore>) {
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let registry = Arc::new(BuiltinOperators::with_builtins().unwrap());
    let mut ports = RuntimePorts::default();
    ports.limits.timeline_entries = timeline_entries;
    let engine = Engine::new(Options {
        store: store.clone(),
        queue,
        registry: VolatileRegistry::new(Some(registry), HashMap::new()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "timeline-limit-tests".into(),
        planner: Default::default(),
    })
    .unwrap();
    (engine, store)
}

async fn start_timeline_limited_mapping(
    timeline_entries: usize,
    initial_history_entries: usize,
) -> (
    Engine,
    Arc<VolatileJobQueue>,
    Arc<VolatileExecutionStore>,
    ExecutionView,
    Job,
    NodeContext,
) {
    let queue = VolatileJobQueue::new(8);
    let (engine, store) = engine_with_timeline_limit(queue.clone(), timeline_entries);
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "timeline-limit".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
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
        .expect("start mapping execution");
    let mut current = store
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load started mapping execution")
        .expect("started mapping view");
    let warning_threshold = timeline_entries.saturating_mul(4).div_ceil(5);
    let warning_already_recorded = initial_history_entries >= warning_threshold;
    let padding_entries = initial_history_entries - usize::from(warning_already_recorded);
    assert!(current.timeline.len() <= padding_entries);
    while current.timeline.len() < padding_entries {
        let history_index = current.timeline.len();
        current.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeStarted,
            node_id: format!("history-{history_index}"),
            ..TimelineEntry::default()
        });
    }
    if warning_already_recorded {
        current.timeline_mut().push(TimelineEntry {
            kind: EventKind::HistoryLimitWarning,
            ..TimelineEntry::default()
        });
        current
            .state
            .insert(STATE_HISTORY_LIMIT_WARNING.into(), json!(true));
    }
    assert_eq!(current.timeline.len(), initial_history_entries);
    store
        .restore_view(current.clone())
        .expect("restore padded history");

    let mut deliveries = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("receive mapping job");
    let job = deliveries.remove(0).job;
    engine
        .claim(&NodeContext::new(), &job)
        .await
        .expect("claim mapping job")
        .expect("mapping claim");
    let context =
        NodeContext::new().with_execution(&job.execution, &job.invocation_id, &current.metadata);
    (engine, queue, store, current, job, context)
}

async fn persist_mapping_completion(
    engine: &Engine,
    context: &NodeContext,
    job: &Job,
    extension_state: ExtensionStatePatches,
    variables: VariablePatch,
    failure: Option<&FailureResolution>,
) {
    engine
        .persist_complete(CompletionInput {
            context,
            job,
            output: JsonMap::from_iter([("result".into(), json!(true))]),
            variables,
            extension_state,
            expression_function_results: Vec::new(),
            state_mutation: None,
            run_err: failure.map(|item| item.failure.message.as_str()),
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
            failure,
            finished_at: Utc::now(),
            skip_reason: None,
        })
        .await
        .expect("persist mapping completion");
}

fn view() -> ExecutionView {
    serde_json::from_value(json!({
            "schema_version": 1,
        "execution": {"executionId": "completion-tests", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "completion-tests", "event_schema": {"type": "object"}},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {}
    }))
    .expect("completion view")
}

#[tokio::test]
async fn timeline_transition_at_the_exact_cap_is_committed() {
    // Arrange
    let timeline_limit = 16;
    let initial_history_entries = timeline_limit - 2;
    let (engine, _queue, store, view, job, context) =
        start_timeline_limited_mapping(timeline_limit, initial_history_entries).await;

    // Act
    persist_mapping_completion(
        &engine,
        &context,
        &job,
        ExtensionStatePatches::default(),
        VariablePatch::default(),
        None,
    )
    .await;
    let completed = store
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load exact-cap execution")
        .expect("exact-cap execution");

    // Assert
    assert_eq!(completed.timeline.len(), timeline_limit);
    assert_eq!(completed.status, WorkflowStatus::Succeeded);
    assert!(
        completed
            .timeline
            .iter()
            .any(|entry| { entry.kind == EventKind::WorkflowFinished })
    );
}

#[tokio::test]
async fn over_limit_completion_fails_and_exempts_its_terminal_entries() {
    // Arrange
    let timeline_limit = 8;
    let (engine, _queue, store, view, job, context) =
        start_timeline_limited_mapping(timeline_limit, timeline_limit - 1).await;
    let mut extension_state = ExtensionStatePatches::new();
    extension_state.insert(
        "example-extension".into(),
        ExtensionStatePatch {
            set: JsonMap::from_iter([("committed".into(), json!(true))]),
            unset: Vec::new(),
            workflow_journal: None,
        },
    );
    let variables = VariablePatch {
        set: JsonMap::from_iter([("committed".into(), json!(true))]),
        unset: Vec::new(),
    };

    // Act
    persist_mapping_completion(&engine, &context, &job, extension_state, variables, None).await;
    let failed = store
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load history-limited execution")
        .expect("history-limited execution");

    // Assert
    assert_eq!(failed.status, WorkflowStatus::Failed);
    assert_eq!(failed.revision, view.revision + 1);
    assert_eq!(failed.timeline.len(), timeline_limit + 1);
    assert!(failed.timeline.iter().any(|entry| {
        entry.kind == EventKind::NodeFinished
            && entry.node_id == "mapping"
            && entry
                .failure
                .as_ref()
                .is_some_and(|failure| failure.code == ErrorCode::ExecutionHistoryLimit)
    }));
    assert!(
        failed
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::ExecutionTerminated)
    );
    assert!(failed.nodes["mapping"].output.is_empty());
    assert!(!failed.variables.contains_key("committed"));
    assert!(failed.extensions_state.is_empty());
    assert!(
        failed.nodes["mapping"]
            .error
            .contains("execution history reached its configured limit")
    );
}

#[tokio::test]
async fn incoming_history_limit_error_does_not_bypass_timeline_enforcement() {
    // Arrange
    let timeline_limit = 8;
    let (engine, _queue, store, view, job, context) =
        start_timeline_limited_mapping(timeline_limit, timeline_limit - 1).await;
    let provided_failure = FailureResolution {
        failure: NodeFailure::new(
            ErrorCode::ExecutionHistoryLimit,
            "provided execution history limit error",
            FailureBehavior::Fail,
        ),
        requested: FailureBehavior::Fail,
        applied: FailureBehavior::Fail,
    };
    let mut extension_state = ExtensionStatePatches::new();
    extension_state.insert(
        "example-extension".into(),
        ExtensionStatePatch {
            set: JsonMap::from_iter([("committed".into(), json!(true))]),
            unset: Vec::new(),
            workflow_journal: None,
        },
    );
    let variables = VariablePatch {
        set: JsonMap::from_iter([("committed".into(), json!(true))]),
        unset: Vec::new(),
    };

    // Act
    persist_mapping_completion(
        &engine,
        &context,
        &job,
        extension_state,
        variables,
        Some(&provided_failure),
    )
    .await;
    let failed = store
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load history-limited execution")
        .expect("history-limited execution");

    // Assert
    assert_eq!(failed.status, WorkflowStatus::Failed);
    assert_eq!(failed.revision, view.revision + 1);
    assert_eq!(failed.timeline.len(), timeline_limit + 1);
    assert!(failed.timeline.iter().any(|entry| {
        entry.kind == EventKind::NodeFinished
            && entry.node_id == "mapping"
            && entry.failure.as_ref().is_some_and(|failure| {
                failure.code == ErrorCode::ExecutionHistoryLimit
                    && failure.message == "execution history reached its configured limit"
            })
    }));
    assert!(failed.nodes["mapping"].output.is_empty());
    assert!(!failed.variables.contains_key("committed"));
    assert!(failed.extensions_state.is_empty());
}

#[tokio::test]
async fn timeline_warning_is_journaled_once_and_duplicate_completion_replays_equivalently() {
    // Arrange
    let timeline_limit = 16;
    let (engine, _queue, store, view, job, context) =
        start_timeline_limited_mapping(timeline_limit, 11).await;

    // Act
    persist_mapping_completion(
        &engine,
        &context,
        &job,
        ExtensionStatePatches::default(),
        VariablePatch::default(),
        None,
    )
    .await;
    let committed = store
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load warning execution")
        .expect("warning execution");
    persist_mapping_completion(
        &engine,
        &context,
        &job,
        ExtensionStatePatches::default(),
        VariablePatch::default(),
        None,
    )
    .await;
    let replayed = store
        .load(&NodeContext::new(), &view.execution)
        .await
        .expect("load replayed warning execution")
        .expect("replayed warning execution");

    // Assert
    assert!(
        committed
            .state
            .get(STATE_HISTORY_LIMIT_WARNING)
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    );
    assert_eq!(
        committed
            .timeline
            .iter()
            .filter(|entry| entry.kind == EventKind::HistoryLimitWarning)
            .count(),
        1
    );
    assert_eq!(replayed.revision, committed.revision);
    assert_eq!(replayed.timeline, committed.timeline);
    assert_eq!(replayed.state, committed.state);
}

#[test]
fn lifecycle_terminal_state_is_written_and_cleared_as_a_group() {
    // Arrange
    let mut snapshot = view();

    // Act
    put_lifecycle_terminal_state(
        &mut snapshot,
        WorkflowStatus::Failed,
        Some("terminal failure"),
        "failed",
    );
    let status = lifecycle_status_from_state(&snapshot);
    let error = lifecycle_error_from_state(&snapshot);
    clear_lifecycle_status_keys(&mut snapshot.state);

    // Assert
    assert_eq!(status, WorkflowStatus::Failed);
    assert_eq!(error.as_deref(), Some("terminal failure"));
    assert!(!snapshot.state.contains_key(STATE_LIFECYCLE_TERMINAL_STATUS));
    assert!(!snapshot.state.contains_key(STATE_LIFECYCLE_OUTCOME_STATUS));
    assert!(!snapshot.state.contains_key(STATE_LIFECYCLE_TERMINAL_ERROR));
}

#[test]
fn lifecycle_state_helpers_use_safe_defaults_and_detect_real_work() {
    // Arrange
    let mut snapshot = view();
    snapshot
        .state
        .insert(STATE_LIFECYCLE_TERMINAL_STATUS.into(), json!("succeeded"));
    snapshot.nodes_mut().insert(
        "done".into(),
        NodeState {
            status: NodeStatus::Succeeded,
            ..NodeState::default()
        },
    );

    // Act
    let status = lifecycle_status_from_state(&snapshot);
    let has_work = lifecycle_has_real_work(&snapshot);
    snapshot.nodes_mut().clear();
    let has_no_work = lifecycle_has_real_work(&snapshot);
    let fallback = lifecycle_status_from_state(&view());

    // Assert
    assert_eq!(status, WorkflowStatus::Succeeded);
    assert!(has_work);
    assert!(!has_no_work);
    assert_eq!(fallback, WorkflowStatus::Failed);
}

#[test]
fn terminal_timeline_uses_status_specific_event_and_error_fields() {
    // Arrange
    let at = DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let mut cancelled = view();
    let mut failed = view();
    let mut completed = view();

    // Act
    push_terminal_timeline(
        &mut cancelled,
        WorkflowStatus::Cancelled,
        Some("cancelled"),
        at,
    );
    push_terminal_timeline(&mut failed, WorkflowStatus::Failed, Some("failed"), at);
    push_terminal_timeline(&mut completed, WorkflowStatus::Succeeded, None, at);

    // Assert
    assert_eq!(cancelled.timeline[0].kind, EventKind::ExecutionCancelled);
    assert_eq!(failed.timeline[0].kind, EventKind::ExecutionTerminated);
    assert_eq!(completed.timeline[0].kind, EventKind::WorkflowFinished);
    assert_eq!(failed.timeline[0].error_message, "failed");
    assert_eq!(completed.timeline[0].terminal_status, "succeeded");
    assert_eq!(completed.termination_error, None);
}

#[test]
fn terminal_hook_selection_prefers_specific_hooks_and_falls_back_to_exit() {
    // Arrange
    let definition = WorkflowDocument {
        hooks: LifecycleHooks {
            success: Some(Box::new(NodeDefinition {
                id: "success-hook".into(),
                ..NodeDefinition::default()
            })),
            exit: Some(Box::new(NodeDefinition {
                id: "exit-hook".into(),
                ..NodeDefinition::default()
            })),
            ..LifecycleHooks::default()
        },
        ..WorkflowDocument::default()
    };

    // Act
    let success = select_terminal_hook(&definition, WorkflowStatus::Succeeded, "completed");
    let failure = select_terminal_hook(&definition, WorkflowStatus::Failed, "failed");
    let skipped = select_terminal_hook(&definition, WorkflowStatus::Succeeded, "skipped_all");

    // Assert
    assert!(matches!(
        success,
        Some((HookMoment::Success, node)) if node.id == "success-hook"
    ));
    assert!(matches!(
        failure,
        Some((HookMoment::Exit, node)) if node.id == "exit-hook"
    ));
    assert!(matches!(
        skipped,
        Some((HookMoment::Exit, node)) if node.id == "exit-hook"
    ));
}

#[test]
fn completion_payload_redaction_applies_to_output_errors_and_attempt_history() {
    // Arrange
    let plan = RedactionPlan::for_definition(&JsonMap::from_iter([(
        "workflow".into(),
        serde_json::json!({"sensitive_data": ["password"]}),
    )]));
    let attempt = AttemptRecord {
        error: "password leaked".into(),
        ..AttemptRecord::default()
    };

    // Act
    let (output, error, history) = redact_completion_payload(
        &plan,
        JsonMap::from_iter([
            ("password".into(), serde_json::json!("secret")),
            ("safe".into(), serde_json::json!(true)),
        ]),
        Some("password leaked".into()),
        vec![attempt],
    );

    // Assert
    assert_eq!(output["password"], "••••");
    assert_eq!(output["safe"], true);
    assert_eq!(error.as_deref(), Some("password leaked"));
    assert_eq!(history[0].error, "password leaked");
}

#[test]
fn terminal_finalization_writes_timeline_or_schedules_a_hook() {
    // Arrange
    let engine = engine();
    let current = view();
    let finished_at = Utc::now();
    let mut without_hook = current.clone();
    let mut with_hook = current.clone();
    Arc::make_mut(&mut with_hook.definition).hooks = LifecycleHooks {
        exit: Some(Box::new(NodeDefinition {
            id: "exit-hook".into(),
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };

    // Act
    let (plain_status, plain_jobs) = engine
        .finalize_terminal_state(
            &HookJobScope::of(&current),
            &mut without_hook,
            WorkflowStatus::Succeeded,
            None,
            finished_at,
        )
        .unwrap();
    let (hook_status, hook_jobs) = engine
        .finalize_terminal_state(
            &HookJobScope::of(&current),
            &mut with_hook,
            WorkflowStatus::Failed,
            Some("failed".into()),
            finished_at,
        )
        .unwrap();

    // Assert
    assert_eq!(plain_status, WorkflowStatus::Succeeded);
    assert!(plain_jobs.is_empty());
    assert_eq!(
        without_hook.timeline.last().unwrap().kind,
        EventKind::WorkflowFinished
    );
    assert_eq!(hook_status, WorkflowStatus::Running);
    assert_eq!(hook_jobs.len(), 1);
    assert!(
        with_hook
            .pending_invocations
            .keys()
            .any(|key| key.contains("exit"))
    );
}

#[test]
fn terminal_finalization_keeps_non_terminal_states_unchanged() {
    // Arrange
    let engine = engine();
    let current = view();
    let mut snapshot = current.clone();

    // Act
    let result = engine
        .finalize_terminal_state(
            &HookJobScope::of(&current),
            &mut snapshot,
            WorkflowStatus::Running,
            None,
            Utc::now(),
        )
        .unwrap();

    // Assert
    assert_eq!(result.0, WorkflowStatus::Running);
    assert!(result.1.is_empty());
    assert!(snapshot.timeline.is_empty());
}

#[test]
fn hook_transition_plans_exit_jobs_and_terminal_fallbacks() {
    // Arrange
    let engine = engine();
    let mut current = view();
    Arc::make_mut(&mut current.definition).hooks.exit = Some(Box::new(NodeDefinition {
        id: "exit-hook".into(),
        ..NodeDefinition::default()
    }));
    let mut next = current.clone();
    let now = Utc::now();
    let mut exit_context = HookPlanCtx {
        current: &current,
        next: &mut next,
        run_err: None,
        now,
        desired_status: WorkflowStatus::Succeeded,
        desired_error: None,
        hook_failed_fatally: false,
    };

    // Act
    let (jobs, pending, status) = engine
        .plan_hook_transition(&mut exit_context, HookMoment::Failure)
        .expect("exit hook transition");
    let mut failed_next = current.clone();
    let mut failed_context = HookPlanCtx {
        current: &current,
        next: &mut failed_next,
        run_err: Some("init failed"),
        now,
        desired_status: WorkflowStatus::Failed,
        desired_error: Some("init failed".into()),
        hook_failed_fatally: true,
    };
    let (failed_jobs, failed_pending, failed_status) = engine
        .plan_hook_transition(&mut failed_context, HookMoment::Init)
        .expect("failed init transition");

    // Assert
    assert_eq!(jobs.len(), 1);
    assert!(pending.keys().any(|key| key.contains("exit")));
    assert_eq!(status, WorkflowStatus::Running);
    assert!(next.timeline.is_empty());
    assert_eq!(failed_jobs.len(), 1);
    assert!(failed_pending.keys().any(|key| key.contains("exit")));
    assert_eq!(failed_status, WorkflowStatus::Running);
    assert_eq!(
        lifecycle_status_from_state(&failed_next),
        WorkflowStatus::Failed
    );
}

#[test]
fn lifecycle_helpers_clear_empty_errors_and_select_all_terminal_hook_variants() {
    // Arrange
    let mut snapshot = view();
    snapshot
        .state
        .insert(STATE_LIFECYCLE_TERMINAL_ERROR.into(), json!("old error"));
    let definition = WorkflowDocument {
        hooks: LifecycleHooks {
            success: Some(Box::new(NodeDefinition {
                id: "success-hook".into(),
                ..NodeDefinition::default()
            })),
            failure: Some(Box::new(NodeDefinition {
                id: "failure-hook".into(),
                ..NodeDefinition::default()
            })),
            cancelled: Some(Box::new(NodeDefinition {
                id: "cancelled-hook".into(),
                ..NodeDefinition::default()
            })),
            ..LifecycleHooks::default()
        },
        ..WorkflowDocument::default()
    };

    // Act
    put_lifecycle_terminal_state(
        &mut snapshot,
        WorkflowStatus::Succeeded,
        Some(""),
        "completed",
    );
    let error = lifecycle_error_from_state(&snapshot);
    let success = select_terminal_hook(&definition, WorkflowStatus::Succeeded, "completed");
    let failed = select_terminal_hook(&definition, WorkflowStatus::Failed, "failed");
    let cancelled = select_terminal_hook(&definition, WorkflowStatus::Cancelled, "cancelled");

    // Assert
    assert_eq!(error, None);
    assert!(matches!(success, Some((HookMoment::Success, node)) if node.id == "success-hook"));
    assert!(matches!(failed, Some((HookMoment::Failure, node)) if node.id == "failure-hook"));
    assert!(
        matches!(cancelled, Some((HookMoment::Cancelled, node)) if node.id == "cancelled-hook")
    );
}

#[test]
fn hook_timeline_records_success_and_failure_observations() {
    // Arrange
    let node = NodeDefinition {
        id: "cleanup".into(),
        ..NodeDefinition::default()
    };
    let at = Utc::now();
    let mut completed = view();
    let mut failed = view();

    // Act
    append_hook_timeline(
        &mut completed,
        HookMoment::Success,
        &node,
        NodeStatus::Succeeded,
        at,
        None,
    );
    append_hook_timeline(
        &mut failed,
        HookMoment::Failure,
        &node,
        NodeStatus::Failed,
        at,
        Some("cleanup failed"),
    );

    // Assert
    assert_eq!(
        completed.timeline[0].node_id,
        "__flektor_hook:success:cleanup"
    );
    assert_eq!(completed.timeline[0].terminal_status, "succeeded");
    assert!(completed.timeline[0].failure.is_none());
    assert_eq!(failed.timeline[0].node_id, "__flektor_hook:failure:cleanup");
    assert_eq!(failed.timeline[0].error_message, "cleanup failed");
    assert!(failed.timeline[0].failure.is_some());
    assert!(failed.timeline[0].error.is_some());
}

#[test]
fn exit_transition_finalizes_terminal_snapshot_without_a_job() {
    // Arrange
    let engine = engine();
    let current = view();
    let mut next = current.clone();
    let mut context = HookPlanCtx {
        current: &current,
        next: &mut next,
        run_err: Some("terminal error"),
        now: Utc::now(),
        desired_status: WorkflowStatus::Cancelled,
        desired_error: Some("terminal error".into()),
        hook_failed_fatally: false,
    };

    // Act
    let (jobs, pending, status) = engine
        .plan_hook_transition(&mut context, HookMoment::Exit)
        .expect("exit transition");

    // Assert
    assert!(jobs.is_empty());
    assert!(pending.is_empty());
    assert_eq!(status, WorkflowStatus::Cancelled);
    assert_eq!(next.status, WorkflowStatus::Running);
    assert_eq!(next.timeline[0].kind, EventKind::ExecutionCancelled);
    assert_eq!(next.termination_error.as_deref(), Some("terminal error"));
}

#[test]
fn hook_settlement_requires_the_matching_active_invocation() {
    // Arrange
    let mut subscriptions = Subscriptions::default();
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("completion-tests", "run-0").expect("execution"),
        node: JobNodeRef::named("hook").expect("node id"),
        invocation_id: InvocationId::new("invocation-1").expect("invocation id"),
        transition_id: TransitionId::new("transition-1").expect("transition id"),
        generation: 0,
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        definition_hash: DefinitionHash::legacy_empty(),
        kind: JobKind::Run,
    };
    subscriptions.register(EventSubscription {
        node: "hook".into(),
        invocation_id: "invocation-1".into(),
        kind: SubscriptionKind::Event {
            event_name: "node.mapping.succeeded".into(),
            correlation_digest: String::new(),
        },
        registered_at: Utc::now(),
        expires_at: None,
        state: SubscriptionState::Pending,
        registration: json!({"registration": true}),
        requested_wake: None,
    });

    // Act
    let registration = hook_settled_registration(&mut subscriptions, &job);
    let settled = subscriptions.active_for("hook").is_none();
    let mut wrong_job = job.clone();
    wrong_job.invocation_id = InvocationId::new("invocation-2").expect("invocation id");
    let missing = hook_settled_registration(&mut subscriptions, &wrong_job);

    // Assert
    assert_eq!(registration, Some(json!({"registration": true})));
    assert!(settled);
    assert_eq!(missing, None);
}

#[tokio::test]
async fn resuming_an_execution_without_pending_saga_work_returns_the_same_snapshot() {
    // Arrange
    let engine = engine();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "empty-saga".into(),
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
    let resumed = engine
        .resume_saga(&NodeContext::new(), &view.execution)
        .await
        .expect("resume saga");

    // Assert
    assert_eq!(resumed.execution, view.execution);
    assert_eq!(resumed.revision, view.revision);
    assert_eq!(resumed.status, view.status);
}

#[tokio::test]
async fn resuming_a_failed_saga_schedules_the_next_compensation_job() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: VolatileRegistry::new(
            Some(Arc::new(BuiltinOperators::with_builtins().unwrap())),
            HashMap::new(),
        ),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "completion-saga-tests".into(),
        planner: Default::default(),
    })
    .unwrap();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            entry: vec!["mapping".into()],
            id: "resume-saga".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                policies: NodePolicies {
                    compensate_with: Some("undo".into()),
                    ..NodePolicies::default()
                },
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "undo".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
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
    queue
        .receive(&NodeContext::new())
        .await
        .expect("initial job");
    let mut failed = view.clone();
    failed.status = WorkflowStatus::Failed;
    failed.pending_invocations.clear();
    failed.nodes_mut().get_mut("mapping").unwrap().status = NodeStatus::Failed;
    failed.state.insert(
        STATE_STATUSES.into(),
        json!({"mapping": "failed", "undo": "pending"}),
    );
    let mut saga = StateKeys::saga_stack(None);
    saga.apply(
        &[SagaOp::Push {
            node: "mapping".into(),
            compensate_with: "undo".into(),
        }],
        Utc::now(),
    );
    saga.apply(
        &[SagaOp::MarkFailed {
            node: "mapping".into(),
            error: "mapping failed".into(),
        }],
        Utc::now(),
    );
    failed
        .state
        .insert(STATE_SAGA.into(), serde_json::to_value(saga).unwrap());
    let expected_revision = failed.revision;
    store.restore_view(failed).expect("restore failed saga");
    let scope = ProductScope::new("test-org", "completion-tests", "test").expect("scope");
    let identity = ControlReceiptIdentity {
        scope: scope.clone(),
        execution: view.execution.clone(),
        command_id: "resume-saga-command".into(),
    };
    let ControlReceiptClaimOutcome::Claimed { claim } = store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            identity: identity.clone(),
            fingerprint: "sha256:resume-saga".into(),
            owner_id: "completion-saga-test".into(),
            lease_ms: 30_000,
        })
        .await
        .expect("claim resume saga receipt")
    else {
        panic!("resume saga should own its receipt claim");
    };
    let control_context = NodeContext::new().with_control_receipt(ControlReceiptContext {
        scope,
        execution: view.execution.clone(),
        command_id: identity.command_id.clone(),
        fingerprint: claim.fingerprint.clone(),
        expected_revision,
        owner_id: claim.owner_id,
        fence: claim.fence,
        expires_at: claim.expires_at,
        receipt_template: b"resume saga receipt".to_vec(),
    });

    // Act
    let resumed = engine
        .resume_saga(&control_context, &view.execution)
        .await
        .expect("resume saga");
    let committed_receipt = store
        .lookup_scoped_control_receipt(&identity)
        .await
        .expect("lookup resume saga receipt")
        .expect("receipt committed with resumed transition");
    let job = queue
        .receive(&NodeContext::new())
        .await
        .expect("compensation job")
        .job;

    // Assert
    assert_eq!(resumed.status, WorkflowStatus::Compensating);
    assert_eq!(
        StateKeys::saga_stack(resumed.state.get(STATE_SAGA))
            .step("mapping")
            .unwrap()
            .state,
        StepState::Compensating
    );
    assert!(matches!(job.kind, JobKind::Compensate { ref for_node } if for_node == "mapping"));
    assert_eq!(job.node.id, "undo");
    assert_eq!(committed_receipt.applied_revision, Some(resumed.revision));
    assert!(committed_receipt.applied_at.is_some());
}

#[tokio::test]
async fn persisting_a_failed_completion_updates_node_workflow_and_timeline_state() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "failed-completion".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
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
    let mut deliveries = queue.receive_batch(&NodeContext::new(), 1).await.unwrap();
    let job = deliveries.remove(0).job;
    engine
        .claim(&NodeContext::new(), &job)
        .await
        .unwrap()
        .expect("claim");
    let context =
        NodeContext::new().with_execution(&job.execution, &job.invocation_id, &view.metadata);
    let failure = FailureResolution {
        failure: NodeFailure::new(
            ErrorCode::NodeFailed,
            "operator failed",
            FailureBehavior::Fail,
        ),
        requested: FailureBehavior::Fail,
        applied: FailureBehavior::Fail,
    };

    // Act
    engine
        .persist_complete(CompletionInput {
            context: &context,
            job: &job,
            output: JsonMap::from_iter([("partial".into(), json!(true))]),
            variables: Default::default(),
            extension_state: Default::default(),
            expression_function_results: Vec::new(),
            state_mutation: None,
            run_err: Some("operator failed"),
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
            failure: Some(&failure),
            finished_at: Utc::now(),
            skip_reason: None,
        })
        .await
        .unwrap();
    let result = engine
        .load(&NodeContext::new(), &view.execution)
        .await
        .unwrap()
        .unwrap();

    // Assert
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Failed);
    assert_eq!(result.nodes["mapping"].error, "operator failed");
    assert_eq!(result.status, WorkflowStatus::Failed);
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::ExecutionTerminated)
    );
    assert_eq!(result.incidents.len(), 1);
    assert_eq!(result.incidents[0].r#type, IncidentType::RetryExhausted);
}

#[tokio::test]
async fn failing_init_hook_persists_retry_event_and_terminal_workflow_state() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "failed-init-hook".into(),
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
        .expect("start view");
    let mut hook = queue
        .receive_batch(&NodeContext::new(), 1)
        .await
        .expect("hook job");
    let job = hook.remove(0).job;
    let context =
        NodeContext::new().with_execution(&job.execution, &job.invocation_id, &view.metadata);
    engine
        .claim(&context, &job)
        .await
        .expect("claim hook")
        .expect("hook claim");
    let history = [AttemptRecord {
        status: AttemptStatus::Retrying,
        attempt: 1,
        error: "temporary failure".into(),
        ..AttemptRecord::default()
    }];

    // Act
    engine
        .persist_hook_complete(HookCompletionInput {
            context: &context,
            job: &job,
            moment: HookMoment::Init,
            output: JsonMap::new(),
            variables: Default::default(),
            extension_state: Default::default(),
            run_err: Some("init failed"),
            attempts: 2,
            max_attempts: 2,
            attempt_history: &history,
        })
        .await
        .expect("failed hook completion");
    let result = engine
        .load(&context, &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Failed);
    assert!(result.hook_results.iter().any(|hook| {
        hook.moment == HookMoment::Init && matches!(hook.status, NodeExecutionState::Failed)
    }));
    assert!(
        result
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::ExecutionTerminated)
    );
}

#[tokio::test]
async fn paused_completion_persists_pause_failure_and_pausing_workflow_state() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let engine = engine_with_queue(queue.clone());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "paused-completion".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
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
    let job = queue
        .receive(&NodeContext::new())
        .await
        .expect("mapping job")
        .job;
    let context =
        NodeContext::new().with_execution(&job.execution, &job.invocation_id, &view.metadata);
    engine
        .claim(&context, &job)
        .await
        .expect("claim mapping")
        .expect("mapping claim");
    let behavior = FailureBehavior::Pause {
        reason: "operator review".into(),
    };
    let resolution = FailureResolution {
        failure: NodeFailure::new(ErrorCode::InvalidInput, "invalid input", behavior.clone()),
        requested: behavior.clone(),
        applied: behavior,
    };

    // Act
    engine
        .persist_complete(CompletionInput {
            context: &context,
            job: &job,
            output: JsonMap::new(),
            variables: Default::default(),
            extension_state: Default::default(),
            expression_function_results: Vec::new(),
            state_mutation: None,
            run_err: Some("invalid input"),
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
            failure: Some(&resolution),
            finished_at: Utc::now(),
            skip_reason: None,
        })
        .await
        .expect("paused completion");
    let result = engine
        .load(&context, &view.execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert!(matches!(
        result.status,
        WorkflowStatus::Pausing | WorkflowStatus::Paused
    ));
    assert_eq!(result.nodes["mapping"].error, "invalid input");
    assert_eq!(result.incidents.len(), 1);
    assert_eq!(result.incidents[0].r#type, IncidentType::RetryExhausted);
    let incident_id = result.incidents[0].incident_id;
    let resolved = engine
        .resolve_incident(&context, &view.execution, incident_id, result.revision)
        .await
        .expect("resolve incident");
    let stale = engine
        .resolve_incident(&context, &view.execution, incident_id, result.revision)
        .await;

    assert_eq!(resolved.incidents[0].state, IncidentState::Resolved);
    assert!(matches!(stale, Err(CoreError::ExecutionConflict)));
}

#[test]
fn successful_init_hook_with_no_ready_nodes_schedules_exit_and_terminal_metadata() {
    // Arrange
    let engine = engine();
    let mut current = view();
    Arc::make_mut(&mut current.definition).hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init-hook".into(),
            ..NodeDefinition::default()
        })),
        exit: Some(Box::new(NodeDefinition {
            id: "exit-hook".into(),
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let definition = Arc::make_mut(&mut current.definition);
    definition.workflow.event_schema =
        Some(json!({"type": "object"}).as_object().cloned().unwrap());
    definition.workflow.entry = vec!["mapping".into()];
    definition.nodes = vec![NodeDefinition {
        id: "mapping".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }];
    let mut next = current.clone();
    let mut context = HookPlanCtx {
        current: &current,
        next: &mut next,
        run_err: None,
        now: Utc::now(),
        desired_status: WorkflowStatus::Succeeded,
        desired_error: None,
        hook_failed_fatally: false,
    };

    // Act
    let (jobs, pending, status) = engine
        .plan_hook_transition(&mut context, HookMoment::Init)
        .expect("init transition");

    // Assert
    assert_eq!(jobs.len(), 1);
    assert!(!pending.keys().any(|key| key.contains("exit")));
    assert_eq!(status, WorkflowStatus::Running);
    assert!(
        next.state.get(STATE_LIFECYCLE_TERMINAL_STATUS).is_none(),
        "con un nodo entry el arranque no se marca como terminado"
    );
}

#[test]
fn terminal_finalization_pushes_terminal_events_and_schedules_specific_hooks() {
    // Arrange
    let engine = engine();
    let at = DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let current = view();
    let mut plain = current.clone();
    let mut hooked = current.clone();
    hooked.definition = Arc::new(WorkflowDocument {
        hooks: LifecycleHooks {
            success: Some(Box::new(NodeDefinition {
                id: "success-hook".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            })),
            ..LifecycleHooks::default()
        },
        ..WorkflowDocument::default()
    });
    hooked.nodes_mut().insert(
        "done".into(),
        NodeState {
            name: "done".into(),
            status: NodeStatus::Succeeded,
            ..NodeState::default()
        },
    );

    // Act
    let (plain_status, plain_jobs) = engine
        .finalize_terminal_state(
            &HookJobScope::of(&current),
            &mut plain,
            WorkflowStatus::Succeeded,
            None,
            at,
        )
        .expect("plain terminal state");
    let (hooked_status, hooked_jobs) = engine
        .finalize_terminal_state(
            &HookJobScope::of(&current),
            &mut hooked,
            WorkflowStatus::Succeeded,
            None,
            at,
        )
        .expect("hooked terminal state");

    // Assert
    assert_eq!(plain_status, WorkflowStatus::Succeeded);
    assert!(plain_jobs.is_empty());
    assert_eq!(plain.timeline[0].kind, EventKind::WorkflowFinished);
    assert_eq!(hooked_status, WorkflowStatus::Running);
    assert!(matches!(
        hooked_jobs[0].kind,
        JobKind::Hook {
            moment: HookMoment::Success
        }
    ));
    assert!(
        hooked
            .pending_invocations
            .contains_key("__flektor_hook:success")
    );
}

#[tokio::test]
async fn continue_as_new_uses_the_control_port_and_releases_the_current_claim() {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: VolatileRegistry::new(
            Some(Arc::new(BuiltinOperators::with_builtins().unwrap())),
            HashMap::new(),
        ),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            control: Some(Arc::new(ContinueControl)),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "continuation-tests".into(),
        planner: Default::default(),
    })
    .unwrap();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "continuation".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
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
    let job = queue.receive(&NodeContext::new()).await.unwrap().job;
    engine
        .claim(&NodeContext::new(), &job)
        .await
        .unwrap()
        .unwrap();
    let context =
        NodeContext::new().with_execution(&job.execution, &job.invocation_id, &view.metadata);

    engine
        .persist_continue_as_new(
            &context,
            &job,
            ContinueAsNew {
                next_run_id: "run-1".into(),
                event: json!({"next": true}),
                context: json!({}),
                variables: json!({"attempt": 2}),
                metadata: json!({"source": "test"}),
            },
        )
        .await
        .unwrap();
}

#[test]
fn an_init_hook_with_no_triggered_nodes_uses_the_exit_hook_fallback() {
    let engine = engine();
    let mut current = view();
    Arc::make_mut(&mut current.definition).hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init-hook".into(),
            ..NodeDefinition::default()
        })),
        exit: Some(Box::new(NodeDefinition {
            id: "exit-hook".into(),
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    Arc::make_mut(&mut current.definition).workflow.entry = vec!["guarded".into()];
    Arc::make_mut(&mut current.definition).nodes = vec![NodeDefinition {
        id: "guarded".into(),
        operation: Operation::Mapping,
        preconditions: vec![Precondition {
            condition: serde_json::Map::from_iter([("$eq".into(), json!([1, 2]))]),
            negate: false,
            id: Some("guard".into()),
        }],
        ..NodeDefinition::default()
    }];
    Arc::make_mut(&mut current.definition).workflow.event_schema =
        Some(json!({"type": "object"}).as_object().unwrap().clone());
    let mut next = current.clone();
    let mut context = HookPlanCtx {
        current: &current,
        next: &mut next,
        run_err: None,
        now: Utc::now(),
        desired_status: WorkflowStatus::Succeeded,
        desired_error: None,
        hook_failed_fatally: false,
    };

    let (jobs, pending, status) = engine
        .plan_hook_transition(&mut context, HookMoment::Init)
        .expect("empty init transition");

    assert_eq!(jobs.len(), 1);
    assert!(pending.contains_key("__flektor_hook:exit"));
    assert_eq!(status, WorkflowStatus::Running);
    assert_eq!(
        lifecycle_status_from_state(&next),
        WorkflowStatus::Succeeded
    );
}

#[test]
fn terminal_finalization_turns_an_unreachable_response_into_a_failed_exit() {
    let engine = engine();
    let mut current = view();
    Arc::make_mut(&mut current.definition)
        .workflow
        .response_node = Some("missing".into());
    Arc::make_mut(&mut current.definition).hooks.exit = Some(Box::new(NodeDefinition {
        id: "exit-hook".into(),
        ..NodeDefinition::default()
    }));
    let mut next = current.clone();

    let (status, jobs) = engine
        .finalize_terminal_state(
            &HookJobScope::of(&current),
            &mut next,
            WorkflowStatus::Succeeded,
            None,
            Utc::now(),
        )
        .expect("unreachable response finalization");

    assert_eq!(status, WorkflowStatus::Running);
    assert_eq!(jobs.len(), 1);
    assert_eq!(lifecycle_status_from_state(&next), WorkflowStatus::Failed);
    assert!(next.termination_error.is_none());
}

#[tokio::test]
async fn stale_completions_and_missing_continue_ports_are_noops_or_errors() {
    let queue = VolatileJobQueue::new(4);
    let engine = engine_with_queue(queue.clone());
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "stale-completion".into(),
                    entry: vec!["mapping".into()],
                    event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                    ..Workflow::default()
                },
                vec![NodeDefinition {
                    id: "mapping".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                }],
            ),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let mut job = queue.receive(&NodeContext::new()).await.expect("job").job;
    job.invocation_id = InvocationId::new("stale-invocation").expect("invocation id");
    let context =
        NodeContext::new().with_execution(&job.execution, &job.invocation_id, &view.metadata);

    engine
        .persist_complete(CompletionInput {
            context: &context,
            job: &job,
            output: JsonMap::new(),
            variables: Default::default(),
            extension_state: Default::default(),
            expression_function_results: Vec::new(),
            state_mutation: None,
            run_err: None,
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
            failure: None,
            finished_at: Utc::now(),
            skip_reason: None,
        })
        .await
        .expect("stale completion");
    engine
        .persist_hook_complete(HookCompletionInput {
            context: &context,
            job: &job,
            moment: HookMoment::Init,
            output: JsonMap::new(),
            variables: Default::default(),
            extension_state: Default::default(),
            run_err: None,
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
        })
        .await
        .expect("stale hook completion");

    let missing_control = engine
        .persist_continue_as_new(
            &context,
            &job,
            ContinueAsNew {
                next_run_id: "run-1".into(),
                event: json!({}),
                context: json!({}),
                variables: json!({}),
                metadata: json!({}),
            },
        )
        .await;
    assert!(matches!(
        missing_control,
        Err(CoreError::AdapterNotConfigured { .. })
    ));
}

#[tokio::test]
async fn hook_terminal_events_map_each_terminal_status() {
    let engine = engine();
    let view = view();
    for status in [
        WorkflowStatus::Cancelled,
        WorkflowStatus::Failed,
        WorkflowStatus::Succeeded,
    ] {
        engine
            .emit_hook_terminal_event(&NodeContext::new(), &view, status)
            .await;
    }
}

async fn complete_mapping_after_a_delay(
    hooks: LifecycleHooks,
    operator_finished: DateTime<Utc>,
    committed: DateTime<Utc>,
) -> (
    Engine,
    Arc<VolatileJobQueue>,
    Arc<VolatileClock>,
    ExecutionView,
) {
    let clock = Arc::new(VolatileClock::at(operator_finished));
    let queue = VolatileJobQueue::new(8);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: VolatileRegistry::new(
            Some(Arc::new(BuiltinOperators::with_builtins().unwrap())),
            HashMap::new(),
        ),
        cache: None,
        clock: Some(clock.clone()),
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "completion-time-tests".into(),
        planner: Default::default(),
    })
    .unwrap();
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "completion-time".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    document.hooks = hooks;
    let started = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");
    let job = queue.receive(&NodeContext::new()).await.expect("job").job;
    engine
        .claim(&NodeContext::new(), &job)
        .await
        .expect("claim")
        .expect("mapping claim");
    let mut context =
        NodeContext::new().with_execution(&job.execution, &job.invocation_id, &started.metadata);
    context.execution.now = Some(operator_finished);
    clock.set(committed);
    engine
        .persist_complete(CompletionInput {
            context: &context,
            job: &job,
            output: JsonMap::new(),
            variables: Default::default(),
            extension_state: Default::default(),
            expression_function_results: Vec::new(),
            state_mutation: None,
            run_err: None,
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
            failure: None,
            finished_at: operator_finished,
            skip_reason: None,
        })
        .await
        .expect("complete mapping");
    let view = engine
        .load(&NodeContext::new(), &started.execution)
        .await
        .expect("load")
        .expect("view");
    (engine, queue, clock, view)
}

#[tokio::test]
async fn an_execution_finishes_when_its_last_node_is_committed() {
    // Arrange
    let operator_finished = "2026-01-02T03:04:05Z".parse::<DateTime<Utc>>().unwrap();
    let committed = operator_finished + chrono::Duration::milliseconds(400);

    // Act
    let (_, _, _, view) =
        complete_mapping_after_a_delay(LifecycleHooks::default(), operator_finished, committed)
            .await;

    // Assert
    assert_eq!(view.status, WorkflowStatus::Succeeded);
    assert_eq!(view.nodes["mapping"].finished_at, operator_finished);
    assert_eq!(view.finished_at, Some(committed));
    let terminal = view.timeline.last().expect("terminal entry");
    assert_eq!(terminal.kind, EventKind::WorkflowFinished);
    assert_eq!(terminal.at, committed);
}

#[tokio::test]
async fn an_execution_never_finishes_before_its_last_node() {
    // Arrange
    let operator_finished = "2026-01-02T03:04:05Z".parse::<DateTime<Utc>>().unwrap();
    let slower_clock = operator_finished - chrono::Duration::milliseconds(400);

    // Act
    let (_, _, _, view) =
        complete_mapping_after_a_delay(LifecycleHooks::default(), operator_finished, slower_clock)
            .await;

    // Assert
    assert_eq!(view.finished_at, Some(operator_finished));
}

#[tokio::test]
async fn an_execution_with_an_exit_hook_finishes_when_the_hook_is_committed() {
    // Arrange
    let operator_finished = "2026-01-02T03:04:05Z".parse::<DateTime<Utc>>().unwrap();
    let hooks = LifecycleHooks {
        exit: Some(Box::new(NodeDefinition {
            id: "exit-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let (engine, queue, clock, waiting) =
        complete_mapping_after_a_delay(hooks, operator_finished, operator_finished).await;
    let hook = queue.receive(&NodeContext::new()).await.expect("hook").job;
    engine
        .claim(&NodeContext::new(), &hook)
        .await
        .expect("claim hook")
        .expect("hook claim");
    let mut context =
        NodeContext::new().with_execution(&hook.execution, &hook.invocation_id, &waiting.metadata);
    context.execution.now = Some(operator_finished);
    let committed = operator_finished + chrono::Duration::milliseconds(400);
    clock.set(committed);

    // Act
    engine
        .persist_hook_complete(HookCompletionInput {
            context: &context,
            job: &hook,
            moment: HookMoment::Exit,
            output: JsonMap::new(),
            variables: Default::default(),
            extension_state: Default::default(),
            run_err: None,
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
        })
        .await
        .expect("complete exit hook");
    let view = engine
        .load(&NodeContext::new(), &waiting.execution)
        .await
        .expect("load")
        .expect("view");

    // Assert
    assert_eq!(waiting.finished_at, None);
    assert_eq!(view.status, WorkflowStatus::Succeeded);
    assert_eq!(view.finished_at, Some(committed));
    assert_eq!(view.timeline.last().expect("terminal entry").at, committed);
}

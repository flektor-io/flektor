use crate::application::plan::{InlineEligibility, MAX_INLINE_CHAIN};
use crate::contracts::durable_types::ContinueAsNewRequest;
use crate::contracts::platform::MonotonicInstant;
use crate::contracts::ports::ExpressionFunctionConnectorKey;
use crate::contracts::ports::{Effects, OutboxMessage, PublishEventIntent};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::{CoreError, ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::expressions::{DEFAULT_MAX_FUNCTION_ROUNDS, FunctionCall};
use crate::domain::node::{
    ContinueAsNew, ExtensionStatePatches, HookMoment, HookResult, NodeDefinition,
    NodeExecutionState, SubscriptionState, Subscriptions, VariablePatch,
};
use crate::domain::node::{HookFailurePolicy, Operation};
use crate::domain::state::{
    AttemptRecord, ErrorAttribution, ErrorEvent, ExecutionView, ExpressionFunctionMemoEntry, Job,
    JobKind, STATE_HISTORY_LIMIT_WARNING, STATE_LIFECYCLE_FAILED_NODE,
    STATE_LIFECYCLE_OUTCOME_STATUS, STATE_LIFECYCLE_TERMINAL_ERROR,
    STATE_LIFECYCLE_TERMINAL_STATUS, STATE_SAGA, STATE_SUBSCRIPTIONS, StateKeys, StateMutation,
    TimelineEntry,
};
use crate::domain::state::{NodeState, SagaOp};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{AttemptStatus, WorkflowDocument};
use crate::domain::workflow::{EventKind, NodeStatus, SkipReason, WorkflowStatus};
use crate::engine::chain::{ChainState, DeferredCompletion};
use crate::engine::claims::{HookJobBase, HookJobScope};
use crate::engine::core::{
    RuntimeJobExt, append_node_starts, apply_node_statuses, hook_node_id, hook_pending_key,
    next_batch_index,
};
use crate::engine::events::attempt_history_value;
use crate::engine::transition::{
    completion_batch_index, enqueue_compensation_jobs, evaluate_terminal_state,
};
use crate::engine::{Arc, CompiledRedaction, Engine, OnceLock, put_subscriptions};
use crate::engine_api::WorkflowOwnerKey;
use crate::execute::FunctionMemoResolver;
use crate::execute::retry::FailureResolution;
use crate::kernel::saga;
use crate::kernel::{TxnMutation, TxnOutcome, WriteMode};
use crate::policy::redaction::RedactionPlan;
use crate::telemetry::Metrics;
use crate::telemetry::emit_activity_attempt_span;
use crate::telemetry::{record_node_completion, record_node_skipped, record_workflow_completion};
use crate::transition::ExecutionState as RuntimeExecutionState;
use crate::transition::{Command, CompletionCommand, reduce_with_pure};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::slice::from_ref as SliceFromRef;

pub(crate) struct HookCompletionInput<'a> {
    pub(crate) context: &'a NodeContext,
    pub(crate) job: &'a Job,
    pub(crate) moment: HookMoment,
    pub(crate) output: JsonMap,
    pub(crate) variables: VariablePatch,
    pub(crate) extension_state: ExtensionStatePatches,
    pub(crate) run_err: Option<&'a str>,
    pub(crate) attempts: i32,
    pub(crate) max_attempts: i32,
    pub(crate) attempt_history: &'a [AttemptRecord],
}

#[derive(Clone)]
pub(crate) struct CompletionInput<'a> {
    pub(crate) context: &'a NodeContext,
    pub(crate) job: &'a Job,
    pub(crate) output: JsonMap,
    pub(crate) variables: VariablePatch,
    pub(crate) extension_state: ExtensionStatePatches,
    pub(crate) expression_function_results: Vec<ExpressionFunctionMemoEntry>,
    pub(crate) state_mutation: Option<StateMutation>,
    pub(crate) run_err: Option<&'a str>,
    pub(crate) attempts: i32,
    pub(crate) max_attempts: i32,
    pub(crate) attempt_history: &'a [AttemptRecord],
    pub(crate) failure: Option<&'a FailureResolution>,
    pub(crate) finished_at: DateTime<Utc>,
    pub(crate) skip_reason: Option<SkipReason>,
}

fn lifecycle_status_from_state(snapshot: &ExecutionView) -> WorkflowStatus {
    snapshot
        .state
        .get(STATE_LIFECYCLE_TERMINAL_STATUS)
        .and_then(serde_json::Value::as_str)
        .and_then(|value| value.parse().ok())
        .unwrap_or(WorkflowStatus::Failed)
}

fn publish_event_outbox(
    job: &Job,
    output: &JsonMap,
    finished_at: DateTime<Utc>,
) -> Result<Vec<OutboxMessage>, CoreError> {
    if !matches!(job.node.operation, Operation::PublishEvent) {
        return Ok(Vec::new());
    }
    let destination = output
        .get("destination")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: "PUBLISH_EVENT output has no destination".into(),
        })?;
    let event_type = output
        .get("type")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: "PUBLISH_EVENT output has no type".into(),
        })?;
    let event_id = output
        .get("id")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: "PUBLISH_EVENT output has no id".into(),
        })?;
    let effect_key = output
        .get("effect_key")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: "PUBLISH_EVENT output has no effect key".into(),
        })?;
    let headers = output
        .get("headers")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_error| CoreError::InvalidCommand {
            reason: format!(
                "invalid PUBLISH_EVENT headers: {error}",
                error = "<redacted>"
            ),
        })?
        .unwrap_or_default();
    let event = PublishEventIntent {
        destination: destination.to_owned(),
        event_type: event_type.to_owned(),
        payload: output.get("payload").cloned().unwrap_or(Value::Null),
        key: output.get("key").cloned().filter(|value| !value.is_null()),
        headers,
        event_id: event_id.to_owned(),
        effect_key: effect_key.to_owned(),
        expires_at: finished_at + chrono::Duration::hours(72),
    };
    Ok(vec![OutboxMessage::publish_event(job.clone(), event)?])
}

fn lifecycle_error_from_state(snapshot: &ExecutionView) -> Option<String> {
    snapshot
        .state
        .get(STATE_LIFECYCLE_TERMINAL_ERROR)
        .and_then(Value::as_str)
        .map(str::to_string)
        .filter(|value| !value.is_empty())
}

fn lifecycle_has_real_work(snapshot: &ExecutionView) -> bool {
    snapshot.nodes.values().any(|node| {
        matches!(
            node.status,
            NodeStatus::Succeeded | NodeStatus::Failed | NodeStatus::Compensated
        )
    })
}

fn put_lifecycle_terminal_state(
    snapshot: &mut ExecutionView,
    status: WorkflowStatus,
    error: Option<&str>,
    outcome_status: &str,
) {
    snapshot.state.insert(
        STATE_LIFECYCLE_TERMINAL_STATUS.into(),
        Value::String(status.to_string()),
    );
    snapshot.state.insert(
        STATE_LIFECYCLE_OUTCOME_STATUS.into(),
        Value::String(outcome_status.into()),
    );
    if let Some(error) = error.filter(|value| !value.is_empty()) {
        snapshot.state.insert(
            STATE_LIFECYCLE_TERMINAL_ERROR.into(),
            Value::String(error.into()),
        );
    } else {
        snapshot.state.remove(STATE_LIFECYCLE_TERMINAL_ERROR);
    }
}

fn clear_lifecycle_status_keys(state: &mut JsonMap) {
    state.remove(STATE_LIFECYCLE_TERMINAL_STATUS);
    state.remove(STATE_LIFECYCLE_TERMINAL_ERROR);
    state.remove(STATE_LIFECYCLE_OUTCOME_STATUS);
    state.remove(STATE_LIFECYCLE_FAILED_NODE);
}

fn push_terminal_timeline(
    snapshot: &mut ExecutionView,
    next_status: WorkflowStatus,
    desired_error: Option<&str>,
    at: chrono::DateTime<chrono::Utc>,
) {
    snapshot.finished_at = Some(at);
    snapshot.termination_error = desired_error.map(str::to_string);
    snapshot.timeline.push(TimelineEntry {
        kind: match next_status {
            WorkflowStatus::Cancelled => EventKind::ExecutionCancelled,
            WorkflowStatus::Failed => EventKind::ExecutionTerminated,
            _ => EventKind::WorkflowFinished,
        },
        at,
        terminal_status: next_status.to_string(),
        error_message: desired_error.unwrap_or_default().to_string(),
        ..TimelineEntry::default()
    });
}

fn hook_settled_registration(subscriptions: &mut Subscriptions, job: &Job) -> Option<Value> {
    let settle_hook = subscriptions
        .active_for(&job.node.id)
        .is_some_and(|entry| entry.invocation_id == job.invocation_id.as_ref());
    settle_hook
        .then(|| subscriptions.settle(&job.node.id, SubscriptionState::Resolved))
        .flatten()
        .map(|entry| entry.registration)
}

struct HookPlanCtx<'a> {
    current: &'a ExecutionView,
    next: &'a mut ExecutionView,
    run_err: Option<&'a str>,
    now: chrono::DateTime<chrono::Utc>,
    desired_status: WorkflowStatus,
    desired_error: Option<String>,
    hook_failed_fatally: bool,
}

type HookPlanResult = Result<(Vec<Job>, BTreeMap<String, String>, WorkflowStatus), CoreError>;

/// Values a completion reads from its base view after moving that view into the next snapshot.
///
/// Capturing them first lets the completion apply its delta to the owned base view instead of
/// cloning the whole view only to keep these few fields readable.
struct CompletionBase {
    revision: i64,
    terminal_cancelled: bool,
    try_run_cancel_pending: bool,
    history_warning: bool,
    hook: HookJobBase,
}

impl CompletionBase {
    fn of(view: &ExecutionView) -> Self {
        Self {
            revision: view.revision,
            terminal_cancelled: view
                .state
                .get(STATE_LIFECYCLE_TERMINAL_STATUS)
                .and_then(Value::as_str)
                == Some(WorkflowStatus::Cancelled.as_str()),
            try_run_cancel_pending: view
                .control
                .try_runs
                .values()
                .any(|run| run.cancel_requested && !run.finished),
            history_warning: view
                .state
                .get(STATE_HISTORY_LIMIT_WARNING)
                .and_then(Value::as_bool)
                .unwrap_or(false),
            hook: HookJobBase::of(view),
        }
    }
}

fn redact_completion_payload(
    plan: &RedactionPlan,
    output: JsonMap,
    run_err: Option<String>,
    attempt_history: Vec<AttemptRecord>,
) -> (JsonMap, Option<String>, Vec<AttemptRecord>) {
    let output = plan
        .redact(&Value::Object(output))
        .as_object()
        .cloned()
        .unwrap_or_default();
    let run_err = run_err.map(|error| {
        plan.redact(&Value::String(error))
            .as_str()
            .unwrap_or_default()
            .to_string()
    });
    let attempt_history = attempt_history
        .into_iter()
        .map(|mut record| {
            record.error = plan
                .redact(&Value::String(record.error))
                .as_str()
                .unwrap_or_default()
                .to_string();
            record
        })
        .collect();
    (output, run_err, attempt_history)
}

fn select_terminal_hook<'a>(
    definition: &'a WorkflowDocument,
    status: WorkflowStatus,
    outcome_status: &str,
) -> Option<(HookMoment, &'a NodeDefinition)> {
    let specific = match status {
        WorkflowStatus::Cancelled => definition.hooks.cancelled.as_deref(),
        WorkflowStatus::Failed => definition.hooks.failure.as_deref(),
        WorkflowStatus::Succeeded | WorkflowStatus::Compensated
            if outcome_status != "skipped_all" =>
        {
            definition.hooks.success.as_deref()
        }
        _ => None,
    };
    let moment = match status {
        WorkflowStatus::Cancelled => HookMoment::Cancelled,
        WorkflowStatus::Failed => HookMoment::Failure,
        WorkflowStatus::Succeeded | WorkflowStatus::Compensated => HookMoment::Success,
        _ => HookMoment::Exit,
    };
    specific.map(|node| (moment, node)).or_else(|| {
        definition
            .hooks
            .exit
            .as_deref()
            .map(|node| (HookMoment::Exit, node))
    })
}

fn append_hook_timeline(
    snapshot: &mut ExecutionView,
    moment: HookMoment,
    node: &NodeDefinition,
    status: NodeStatus,
    at: chrono::DateTime<chrono::Utc>,
    error: Option<&str>,
) {
    let failure = error.map(|message| {
        NodeFailure::new(
            ErrorCode::LifecycleHookFailed,
            format!("lifecycle hook failed: {message}"),
            FailureBehavior::Fail,
        )
    });
    let attribution = failure.as_ref().map(|failure| {
        ErrorAttribution::from_failure(
            &format!("hook:{moment:?}:{}:{}", node.id, snapshot.timeline.len()),
            &node.operation.to_string(),
            &hook_node_id(moment, &node.id),
            failure,
            snapshot
                .timeline
                .iter()
                .rev()
                .find_map(|entry| entry.attribution.as_ref().map(|item| item.id.clone())),
        )
    });
    snapshot.timeline.push(TimelineEntry {
        kind: EventKind::NodeFinished,
        node_id: hook_node_id(moment, &node.id),
        at,
        terminal_status: status.to_string(),
        error_message: error.unwrap_or_default().to_string(),
        failure: failure.clone(),
        error: failure
            .as_ref()
            .map(|failure| ErrorEvent::from_failure(failure, 1)),
        attribution,
        ..TimelineEntry::default()
    });
}

impl Engine {
    fn plan_hook_transition(
        &self,
        ctx: &mut HookPlanCtx<'_>,
        moment: HookMoment,
    ) -> HookPlanResult {
        let mut jobs = Vec::new();
        let mut pending = ctx.next.pending_invocations.clone();
        let mut next_status = WorkflowStatus::Running;
        match moment {
            HookMoment::Init if !ctx.hook_failed_fatally => {
                return self.plan_init_hook_success(ctx);
            }
            HookMoment::Init => {
                self.plan_failed_init(ctx, &mut jobs, &mut pending, &mut next_status)?;
            }
            HookMoment::Success | HookMoment::Failure | HookMoment::Cancelled => {
                self.plan_outcome_exit(ctx, &mut jobs, &mut pending, &mut next_status)?;
            }
            HookMoment::Exit => {
                self.plan_exit_terminal(ctx, &mut next_status);
            }
        }
        Ok((jobs, pending, next_status))
    }

    fn plan_init_hook_success(&self, ctx: &mut HookPlanCtx<'_>) -> HookPlanResult {
        let mut planner = self.new_planner_for_view(ctx.current)?;
        planner.restore_with_variables(
            &StateKeys::status_map(&ctx.current.nodes),
            ctx.current.node_outputs(),
            (*ctx.next.variables).clone(),
        );
        let initial = planner.plan_initial_after_hook();
        let initial_skips = planner.take_skipped_events();
        if let Some(error) = planner.last_error() {
            return Err(CoreError::Message {
                message: error.to_string(),
            });
        }
        let (mut jobs, mut pending) = self.jobs_for(
            &ctx.current.execution,
            ctx.current.generation,
            &planner,
            &initial,
            &ctx.current.metadata.namespace,
            &ctx.current.metadata.environment,
        )?;
        let (statuses, _) = planner.snapshot();
        ctx.next.state = StateKeys::state_map_preserving(&ctx.next.state, &statuses).into();
        apply_node_statuses(ctx.next, &statuses);
        for skipped in initial_skips {
            ctx.next.nodes.insert(
                skipped.name.clone(),
                NodeState {
                    name: skipped.name.clone(),
                    status: NodeStatus::Skipped,
                    skip_reason: Some(skipped.reason.clone()),
                    ..NodeState::default()
                },
            );
            ctx.next.timeline.push(TimelineEntry {
                kind: EventKind::NodeSkipped,
                node_id: skipped.name,
                at: ctx.now,
                terminal_status: NodeStatus::Skipped.to_string(),
                ..TimelineEntry::default()
            });
        }
        let batch_index = next_batch_index(&ctx.next.timeline);
        append_node_starts(&mut ctx.next.timeline, &initial, ctx.now, batch_index);
        clear_lifecycle_status_keys(&mut ctx.next.state);
        let mut next_status = WorkflowStatus::Running;
        if jobs.is_empty() {
            put_lifecycle_terminal_state(ctx.next, WorkflowStatus::Succeeded, None, "skipped_all");
            self.push_exit_job(
                ctx,
                &mut jobs,
                &mut pending,
                &mut next_status,
                WorkflowStatus::Succeeded,
            )?;
        }
        Ok((jobs, pending, next_status))
    }

    fn push_exit_job(
        &self,
        ctx: &HookPlanCtx<'_>,
        jobs: &mut Vec<Job>,
        pending: &mut BTreeMap<String, String>,
        next_status: &mut WorkflowStatus,
        fallback: WorkflowStatus,
    ) -> Result<(), CoreError> {
        if let Some(exit) = ctx.current.definition.hooks.exit.as_deref() {
            let (job, invocation_id) =
                self.hook_job_for(&HookJobScope::of(ctx.current), HookMoment::Exit, exit)?;
            jobs.push(job);
            pending.insert(hook_pending_key(HookMoment::Exit), invocation_id);
        } else {
            *next_status = fallback;
        }
        Ok(())
    }

    fn plan_failed_init(
        &self,
        ctx: &mut HookPlanCtx<'_>,
        jobs: &mut Vec<Job>,
        pending: &mut BTreeMap<String, String>,
        next_status: &mut WorkflowStatus,
    ) -> Result<(), CoreError> {
        put_lifecycle_terminal_state(ctx.next, WorkflowStatus::Failed, ctx.run_err, "failed");
        self.push_exit_job(ctx, jobs, pending, next_status, WorkflowStatus::Failed)
    }

    fn plan_outcome_exit(
        &self,
        ctx: &mut HookPlanCtx<'_>,
        jobs: &mut Vec<Job>,
        pending: &mut BTreeMap<String, String>,
        next_status: &mut WorkflowStatus,
    ) -> Result<(), CoreError> {
        self.push_exit_job(ctx, jobs, pending, next_status, ctx.desired_status)
    }

    fn plan_exit_terminal(&self, ctx: &mut HookPlanCtx<'_>, next_status: &mut WorkflowStatus) {
        *next_status = ctx.desired_status;
        push_terminal_timeline(
            ctx.next,
            ctx.desired_status,
            ctx.desired_error.as_deref(),
            ctx.now,
        );
    }

    pub(crate) async fn persist_hook_complete(
        &self,
        input: HookCompletionInput<'_>,
    ) -> Result<(), CoreError> {
        let HookCompletionInput {
            context,
            job,
            moment,
            output,
            variables,
            extension_state,
            run_err,
            attempts,
            max_attempts,
            attempt_history,
        } = input;
        let job = job.clone();
        let output = output.clone();
        let variables = variables.clone();
        let extension_state = extension_state.clone();
        let run_err = run_err.map(str::to_string);
        let attempt_history = attempt_history.to_vec();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job.clone();
                let output = output.clone();
                let variables = variables.clone();
                let extension_state = extension_state.clone();
                let run_err = run_err.clone();
                let attempt_history = attempt_history.clone();
                async move {
                    let key = hook_pending_key(moment);
                    if !job.is_current_in(&current) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (
                                NodeStatus::default(),
                                WorkflowStatus::Running,
                                None::<Value>,
                            ),
                        });
                    }
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let node = job.node_spec(&current);
                    let hook_status = if run_err.is_some() {
                        NodeStatus::Failed
                    } else {
                        NodeStatus::Succeeded
                    };
                    let mut next = current.clone();
                    next.pending_invocations.remove(&key);
                    next.hook_results.push(HookResult {
                        moment,
                        status: NodeExecutionState::from(hook_status),
                    });
                    append_hook_timeline(
                        &mut next,
                        moment,
                        &node,
                        hook_status,
                        now,
                        run_err.as_deref(),
                    );
                    variables.apply_to(&mut next.variables);
                    StateKeys::apply_extension_state_patches(&mut next, &extension_state)?;
                    let mut subscriptions =
                        StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    let settled_registration = hook_settled_registration(&mut subscriptions, &job);
                    put_subscriptions(&mut next.state, &subscriptions);
                    let policy = node
                        .policies
                        .hook_failure
                        .unwrap_or_else(|| moment.default_failure_policy());
                    let hook_failed_fatally =
                        run_err.is_some() && policy == HookFailurePolicy::Fail;
                    let mut desired_status = lifecycle_status_from_state(&current);
                    let mut desired_error = lifecycle_error_from_state(&current);
                    if hook_failed_fatally {
                        desired_status = WorkflowStatus::Failed;
                        desired_error.clone_from(&run_err);
                    }
                    let mut ctx = HookPlanCtx {
                        current: &current,
                        next: &mut next,
                        run_err: run_err.as_deref(),
                        now,
                        desired_status,
                        desired_error: desired_error.clone(),
                        hook_failed_fatally,
                    };
                    let (jobs, pending, next_status) =
                        self.plan_hook_transition(&mut ctx, moment)?;
                    if next_status.is_terminal() && next.finished_at.is_none() {
                        push_terminal_timeline(
                            &mut next,
                            next_status,
                            desired_error.as_deref(),
                            now,
                        );
                    }
                    next.pending_invocations = pending;
                    next.status = next_status;
                    next.revision = current.revision + 1;
                    if next_status.is_terminal() {
                        clear_lifecycle_status_keys(&mut next.state);
                    }
                    let _ = (output, attempts, max_attempts, attempt_history);
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs,
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: (hook_status, next_status, settled_registration),
                    }))
                }
            })
            .await?;
        if !result.committed {
            self.release_job_claim(context, &job).await?;
            return Ok(());
        }
        let (hook_status, status, settled_registration) = result.value;
        if moment == HookMoment::Init {
            for node in result
                .snapshot
                .nodes
                .values()
                .filter(|node| node.status == NodeStatus::Skipped)
            {
                if let Some(definition) = result.snapshot.definition.node(&node.name) {
                    record_node_skipped(&definition.operation, self.registry.as_ref());
                    self.workflow_metrics.record(
                        &result.snapshot,
                        &node.name,
                        node,
                        &[],
                        self.ports.node_metrics_observer.as_deref(),
                        &self.ports.workflow_metrics,
                    );
                }
            }
        }
        if let Some(record) = attempt_history.last() {
            let started_at = result
                .snapshot
                .nodes
                .get(job.node.id.as_ref())
                .map(|node| node.started_at)
                .unwrap_or(record.at);
            emit_activity_attempt_span(
                &self.ports,
                &self.sampling,
                context,
                &hook_node_id(moment, &job.node.id),
                record,
                started_at,
            )
            .await;
        }
        if let Some(registration) = settled_registration {
            self.cancel_suspend(context, &registration).await?;
        }
        let mut finished_attributes = node_finished_attributes(
            &hook_status.to_string(),
            result.snapshot.nodes.get(job.node.id.as_ref()),
            &attempt_history,
        );
        finished_attributes.insert(
            "hook".into(),
            Value::String(format!("{moment:?}").to_ascii_lowercase()),
        );
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&hook_node_id(moment, &job.node.id)),
            EventKind::NodeFinished,
            finished_attributes,
        )
        .await;
        self.emit_hook_retry_events(context, &job, &result.snapshot, moment, &attempt_history)
            .await;
        self.emit_hook_terminal_event(context, &result.snapshot, status)
            .await;
        self.release_job_claim(context, &job).await
    }

    async fn emit_hook_retry_events(
        &self,
        context: &NodeContext,
        job: &Job,
        view: &ExecutionView,
        moment: HookMoment,
        attempt_history: &[AttemptRecord],
    ) {
        for attempt in attempt_history {
            if attempt.status == AttemptStatus::Retrying {
                self.emit_event_for_view(
                    context,
                    view,
                    Some(&hook_node_id(moment, &job.node.id)),
                    EventKind::NodeRetrying,
                    JsonMap::from_iter([
                        (
                            "hook".into(),
                            Value::String(format!("{moment:?}").to_ascii_lowercase()),
                        ),
                        ("attempt".into(), Value::Number(attempt.attempt.into())),
                        ("error".into(), Value::String(attempt.error.clone())),
                    ]),
                )
                .await;
            }
        }
    }

    async fn emit_hook_terminal_event(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
        status: WorkflowStatus,
    ) {
        if status.is_terminal() {
            self.emit_event_for_view(
                context,
                view,
                None,
                match status {
                    WorkflowStatus::Cancelled => EventKind::ExecutionCancelled,
                    WorkflowStatus::Failed => EventKind::ExecutionTerminated,
                    _ => EventKind::WorkflowFinished,
                },
                JsonMap::from_iter([("status".into(), Value::String(status.to_string()))]),
            )
            .await;
        }
    }
}

#[cfg(test)]
mod tests;

struct PostCommitStage(MonotonicInstant);

impl Drop for PostCommitStage {
    fn drop(&mut self) {
        Metrics::post_commit_observed(self.0.elapsed());
    }
}

impl Engine {
    pub(crate) async fn persist_continue_as_new(
        &self,
        context: &NodeContext,
        job: &Job,
        request: ContinueAsNew,
    ) -> Result<(), CoreError> {
        let control =
            self.durable_ports()?
                .control()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "ExecutionCommandPort for CONTINUE_AS_NEW".into(),
                })?;
        let next = control
            .continue_as_new(ContinueAsNewRequest {
                current: context.execution.execution_ref()?,
                next_run_id: request.next_run_id,
                event: request.event,
                context: request.context,
                variables: request.variables,
                feature_decision_catalog_digest: context
                    .execution
                    .feature_decision_catalog_digest
                    .clone(),
                feature_decision_snapshot: context
                    .execution
                    .feature_decision_snapshot
                    .as_ref()
                    .clone(),
                metadata: request.metadata,
            })
            .await?;
        if let Some(deadline) = context.execution.workflow_timeout_at {
            let mut metadata = context.execution.clone();
            metadata.execution = next.clone();
            let next_context = context.with_execution(&next, "", &metadata);
            self.schedule_workflow_timeout(&next_context, &next, deadline)
                .await?;
        }
        self.emit_event(
            context,
            &job.execution,
            0,
            Some(&job.node.id),
            EventKind::NodeFinished,
            JsonMap::from_iter([("status".into(), Value::String("continued_as_new".into()))]),
        )
        .await;
        self.emit_event(
            context,
            &job.execution,
            0,
            None,
            EventKind::WorkflowFinished,
            JsonMap::from_iter([(
                "continuedTo".into(),
                serde_json::to_value(next).unwrap_or(Value::Null),
            )]),
        )
        .await;
        self.release_job_claim(context, job).await
    }

    fn finalize_terminal_state(
        &self,
        scope: &HookJobScope<'_>,
        final_snapshot: &mut ExecutionView,
        mut status: WorkflowStatus,
        run_err: Option<String>,
        finished_at: DateTime<Utc>,
    ) -> Result<(WorkflowStatus, Vec<Job>), CoreError> {
        let mut termination_error = run_err;
        let mut new_jobs = Vec::new();
        if status.is_terminal() && !final_snapshot.definition.hooks.is_empty() {
            if let Err(unreachable) = final_snapshot
                .definition
                .check_response_node(&final_snapshot.nodes)
            {
                status = WorkflowStatus::Failed;
                final_snapshot.status = status;
                termination_error = Some(unreachable.to_string());
            }
            let outcome_status = if matches!(
                status,
                WorkflowStatus::Succeeded | WorkflowStatus::Compensated
            ) && !lifecycle_has_real_work(final_snapshot)
            {
                "skipped_all"
            } else {
                status.as_str()
            };
            put_lifecycle_terminal_state(
                final_snapshot,
                status,
                termination_error.as_deref(),
                outcome_status,
            );
            if let Some((moment, node)) =
                select_terminal_hook(&final_snapshot.definition, status, outcome_status)
            {
                let (hook_job, invocation_id) = self.hook_job_for(scope, moment, node)?;
                final_snapshot
                    .pending_invocations
                    .insert(hook_pending_key(moment), invocation_id);
                new_jobs.push(hook_job);
                status = WorkflowStatus::Running;
                final_snapshot.status = status;
                final_snapshot.finished_at = None;
                final_snapshot.termination_error = None;
            } else {
                push_terminal_timeline(
                    final_snapshot,
                    status,
                    termination_error.as_deref(),
                    finished_at,
                );
            }
        } else if status.is_terminal() {
            push_terminal_timeline(
                final_snapshot,
                status,
                termination_error.as_deref(),
                finished_at,
            );
        }
        Ok((status, new_jobs))
    }

    pub(crate) fn persist_complete<'a>(
        &'a self,
        mut input: CompletionInput<'a>,
    ) -> impl Future<Output = Result<(), CoreError>> + 'a {
        input.skip_reason = None;
        self.persist_complete_with_skip(input)
    }

    pub(crate) async fn persist_flow_control_skip(
        &self,
        context: &NodeContext,
        job: &Job,
        reason: SkipReason,
    ) -> Result<(), CoreError> {
        self.persist_complete_with_skip(CompletionInput {
            context,
            job,
            output: JsonMap::new(),
            variables: VariablePatch::default(),
            extension_state: ExtensionStatePatches::default(),
            expression_function_results: Vec::new(),
            state_mutation: None,
            run_err: None,
            attempts: 0,
            max_attempts: 1,
            attempt_history: &[],
            failure: None,
            finished_at: context.now(),
            skip_reason: Some(reason),
        })
        .await
    }

    fn persist_complete_with_skip<'a>(
        &'a self,
        input: CompletionInput<'a>,
    ) -> impl Future<Output = Result<(), CoreError>> + 'a {
        Box::pin(self.persist_complete_dispatch(input))
    }

    async fn persist_complete_dispatch(&self, input: CompletionInput<'_>) -> Result<(), CoreError> {
        let limit = self.ports.inline_chain_limit.min(MAX_INLINE_CHAIN + 1);
        if limit <= 1
            || ChainState::collecting()
            || input.skip_reason.is_some()
            || !matches!(input.job.kind, JobKind::Run)
            || !self.store.supports_delta_chain()
        {
            return Box::pin(self.persist_complete_plain(input)).await;
        }
        let retry = input.clone();
        if Box::pin(self.persist_complete_chained(input, limit)).await? {
            return Ok(());
        }
        Box::pin(self.persist_complete_plain(retry)).await
    }

    async fn persist_complete_chained(
        &self,
        input: CompletionInput<'_>,
        limit: usize,
    ) -> Result<bool, CoreError> {
        let context = input.context;
        let job = input.job;
        let key = (
            job.execution.execution_id.to_string(),
            job.invocation_id.to_string(),
        );
        let claim = self
            .active_claims
            .with(&key, |claims| claims.get(&key).cloned())
            .ok()
            .flatten();
        let Some(claim) = claim else {
            return Ok(false);
        };
        let lane = self
            .lane_registry
            .acquire(&job.execution.execution_id)
            .await?;
        let state = ChainState::new(job.invocation_id.to_string(), claim);
        let collected = Box::pin(state.scope(async {
            Box::pin(self.persist_complete_plain(input)).await?;
            let mut frontier = VecDeque::<(usize, Job)>::new();
            ChainState::with(|state| {
                if let Some(step) = state.steps.last() {
                    frontier.extend(step.effects.jobs.iter().cloned().map(|job| (0, job)));
                }
            });
            let mut steps = ChainState::with(|state| state.steps.len()).unwrap_or(0);
            while steps < limit {
                let Some((index, next)) = frontier.front().cloned() else {
                    break;
                };
                let Some(view) = ChainState::with(|state| state.current.clone()).flatten() else {
                    break;
                };
                if !matches!(next.kind, JobKind::Run)
                    || view.control.cancellation_requested
                    || view.control.pause_requested
                    || view
                        .program
                        .as_ref()
                        .is_some_and(|program| program.owner_key != WorkflowOwnerKey::GRAPH)
                    || !InlineEligibility::admits(&next.node_spec(&view))
                {
                    break;
                }
                frontier.pop_front();
                ChainState::with(|state| {
                    state.steps[index]
                        .effects
                        .jobs
                        .retain(|queued| queued.invocation_id != next.invocation_id);
                });
                if !Box::pin(self.run_inline(context, next, view)).await? {
                    return Err(CoreError::ExecutionConflict);
                }
                let now_steps = ChainState::with(|state| state.steps.len()).unwrap_or(0);
                if now_steps <= steps {
                    return Err(CoreError::ExecutionConflict);
                }
                steps = now_steps;
                ChainState::with(|state| {
                    if let Some(step) = state.steps.last() {
                        frontier.extend(
                            step.effects
                                .jobs
                                .iter()
                                .cloned()
                                .map(|job| (steps - 1, job)),
                        );
                    }
                });
            }
            Ok::<_, CoreError>(ChainState::take_all())
        }))
        .await;
        let Ok(Some(state)) = collected else {
            drop(lane);
            return Ok(false);
        };
        let ChainState {
            steps, deferred, ..
        } = state;
        if steps.is_empty() {
            drop(lane);
            for item in deferred {
                self.finish_completion(item).await?;
            }
            return Ok(true);
        }
        let releases = steps
            .iter()
            .flat_map(|step| step.effects.flow_control_releases.clone())
            .collect::<Vec<_>>();
        let result = self.store.commit_delta_chain(context, steps).await;
        drop(lane);
        let commits = match result {
            Ok(commits) => commits,
            Err(CoreError::ExecutionConflict) => return Ok(false),
            Err(error) => return Err(error),
        };
        if let Some(last) = commits.last() {
            self.promote_artifact_refs(context, &job.execution, &last.view)
                .await?;
            if last.view.status.is_terminal() {
                self.record_workflow_circuit_breaker(context, &last.view);
                Box::pin(self.schedule_defers(context, &last.view)).await?;
                if let Some(flow_control) = self.ports.flow_control.as_deref() {
                    for release in &releases {
                        self.apply_flow_control_release(context, flow_control, release, &last.view)
                            .await;
                    }
                }
            }
        }
        for item in deferred {
            self.finish_completion(item).await?;
        }
        Ok(true)
    }

    async fn persist_complete_plain(&self, input: CompletionInput<'_>) -> Result<(), CoreError> {
        let CompletionInput {
            context,
            job,
            output,
            variables,
            extension_state,
            expression_function_results,
            state_mutation,
            run_err,
            attempts,
            max_attempts,
            attempt_history,
            failure,
            finished_at,
            skip_reason,
        } = input;
        let setup_started = self.execution_platform.monotonic_now();
        let job = job.clone();
        let output = output.clone();
        let variables = variables.clone();
        let extension_state = extension_state.clone();
        let expression_function_results = expression_function_results.clone();
        let state_mutation = state_mutation.clone();
        let run_err = run_err.map(str::to_string);
        let attempt_history = attempt_history.to_vec();
        let failure = failure.map(FailureResolution::persisted_failure);
        let publication_outbox = publish_event_outbox(&job, &output, finished_at)?;
        Metrics::persist_setup_observed(setup_started.elapsed());
        let function_port = self
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .ok();
        let function_resolver = Arc::new(OnceLock::new());
        let mut resolution_round = 0;
        let result = loop {
            let resolver_slot = Arc::clone(&function_resolver);
            let function_port = function_port.clone();
            let resolver_base = Arc::clone(&self.planner.function_resolver);
            let result = self
                .commit_with_lane(context, &job.execution, |current| {
                    let output = output.clone();
                    let variables = variables.clone();
                    let mut extension_state = extension_state.clone();
                    let expression_function_results = expression_function_results.clone();
                    let mut state_mutation = state_mutation.clone();
                    let run_err = run_err.clone();
                    let attempt_history = attempt_history.clone();
                    let failure = failure.clone();
                    let publication_outbox = publication_outbox.clone();
                    let skip_reason = skip_reason.clone();
                    let job = job.clone();
                    let resolver_slot = Arc::clone(&resolver_slot);
                    let function_port = function_port.clone();
                    let resolver_base = Arc::clone(&resolver_base);
                    async move {
                        let redaction_started = MonotonicInstant::now();
                        let plan = CompiledRedaction::for_view(&current);
                        let (output, mut run_err, attempt_history) =
                            redact_completion_payload(&plan, output, run_err, attempt_history);
                        Metrics::redaction_observed(redaction_started.elapsed());
                        let current_statuses = StateKeys::status_map(&current.nodes);
                        if !job.is_current_in(&current)
                            || current_statuses.get(job.node.id.as_ref())
                                != Some(&NodeStatus::Running)
                        {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: (
                                    Vec::<(String, String)>::new(),
                                    NodeStatus::default(),
                                    WorkflowStatus::Running,
                                    false,
                                    None::<Vec<FunctionCall>>,
                                    Vec::<String>::new(),
                                ),
                            });
                        }
                        let current = self
                            .materialize_owned_view_outputs(context, current)
                            .await?;
                        let resolver = Arc::clone(resolver_slot.get_or_init(|| {
                            Arc::new(FunctionMemoResolver::new(
                                Arc::clone(&resolver_base),
                                current.definition.functions.clone(),
                                function_port.clone(),
                                &expression_function_results,
                                false,
                            ))
                        }));
                        let compiled = self.compiled_workflow_for_view(&current)?;
                        let (batch, trigger_rule_index, matched_trigger) =
                            completion_batch_index(&current, &job.node.id);
                        let mut pending = current.pending_invocations.clone();
                        pending.remove(job.node.id.as_ref());
                        let mut planner_options = self.planner.clone();
                        planner_options.function_resolver = resolver.clone();
                        let reducer_state =
                            RuntimeExecutionState::new(current, compiled, planner_options)
                                .with_limits(self.ports.limits.clone());
                        let reduced = match reduce_with_pure(
                            &reducer_state,
                            Command::Complete(CompletionCommand {
                                job: job.clone(),
                                output: output.clone(),
                                expression_function_results,
                                error: run_err.clone(),
                                scheduling_batch_index: batch,
                                matched_trigger_rule_index: trigger_rule_index,
                                matched_trigger,
                                finished_at,
                                pause_requested: failure.as_ref().is_some_and(|item| {
                                    matches!(item.behavior, FailureBehavior::Pause { .. })
                                }),
                                terminate_requested: failure.as_ref().is_some_and(|item| {
                                    matches!(item.behavior, FailureBehavior::Terminate { .. })
                                }),
                                variables: variables.clone(),
                                skip_reason: skip_reason.clone(),
                                pending: pending.clone(),
                                attempts,
                                max_attempts,
                                attempt_history: attempt_history.clone(),
                                failure: failure.clone(),
                                history_limit_generated: false,
                                transition_id: job.transition_id.to_string(),
                                invocation_id: Some(job.invocation_id.to_string()),
                                fencing_token: None,
                                state_mutation: state_mutation.clone(),
                                effects: Effects {
                                    outbox: publication_outbox,
                                    ..Effects::default()
                                },
                            }),
                        ) {
                            Ok(reduced) => reduced,
                            Err(error) => {
                                let calls = resolver.pending_calls();
                                if !calls.is_empty() {
                                    return Ok(TxnOutcome::Noop {
                                        snapshot: Box::new(reducer_state.view),
                                        value: (
                                            Vec::<(String, String)>::new(),
                                            NodeStatus::default(),
                                            WorkflowStatus::Running,
                                            false,
                                            Some(calls),
                                            Vec::<String>::new(),
                                        ),
                                    });
                                }
                                return Err(error);
                            }
                        };
                        let current = reducer_state.view;
                        if reduced.history_limit_rejected {
                            extension_state = ExtensionStatePatches::default();
                            state_mutation = None;
                            run_err = Some(
                                CoreError::ExecutionHistoryLimit {
                                    limit: self.ports.limits.timeline_entries,
                                }
                                .to_string(),
                            );
                        }
                        let pure = reduced.pure;
                        let skipped = pure
                            .transition
                            .timeline_delta
                            .iter()
                            .filter(|entry| entry.kind == EventKind::NodeSkipped)
                            .map(|entry| entry.node_id.clone())
                            .collect::<Vec<_>>();
                        let publication_jobs = reduced
                            .effects
                            .outbox
                            .into_iter()
                            .map(OutboxMessage::into_job)
                            .collect::<Result<Vec<_>, _>>()?;
                        let node_status = pure.transition.node_status;
                        let kernel = pure.kernel;
                        let ready = pure.ready;
                        let mut status = pure.status;
                        let compensating = pure.compensating;
                        let (mut new_jobs, ready_pending) = self.jobs_for(
                            &current.execution,
                            current.generation,
                            kernel.planner(),
                            &ready,
                            &current.metadata.namespace,
                            &current.metadata.environment,
                        )?;
                        enqueue_compensation_jobs(
                            &mut new_jobs,
                            compensating.as_deref(),
                            &current.execution.execution_id,
                            compensating.as_deref().unwrap_or_default(),
                        );
                        new_jobs.extend(publication_jobs);
                        for (name, invocation_id) in &ready_pending {
                            pending.insert(name.clone(), invocation_id.clone());
                        }
                        let base = CompletionBase::of(&current);
                        let mut final_snapshot = reduced.delta.materialize_owned(current)?;
                        StateKeys::apply_extension_state_patches(
                            &mut final_snapshot,
                            &extension_state,
                        )?;
                        evaluate_terminal_state(&final_snapshot, &mut status);
                        if status == WorkflowStatus::Compensated && base.terminal_cancelled {
                            status = if base.try_run_cancel_pending {
                                WorkflowStatus::Compensating
                            } else {
                                WorkflowStatus::Cancelled
                            };
                        }
                        final_snapshot.status = status;
                        let history_warning = final_snapshot
                            .state
                            .get(STATE_HISTORY_LIMIT_WARNING)
                            .and_then(Value::as_bool)
                            .unwrap_or(false)
                            && !base.history_warning;

                        let (status, terminal_jobs) = self.finalize_terminal_state(
                            &base.hook.scope(),
                            &mut final_snapshot,
                            status,
                            run_err.clone(),
                            finished_at,
                        )?;
                        new_jobs.extend(terminal_jobs);
                        Ok(TxnOutcome::commit(TxnMutation {
                            expected_revision: base.revision,
                            snapshot: final_snapshot,
                            jobs: new_jobs,
                            write: WriteMode::SaveAndEnqueue,
                            state_mutation,
                            value: (
                                ready_pending.into_iter().collect::<Vec<(String, String)>>(),
                                node_status,
                                status,
                                history_warning,
                                None,
                                skipped,
                            ),
                        }))
                    }
                })
                .await?;
            if let Some(calls) = result.value.4.clone() {
                if resolution_round == DEFAULT_MAX_FUNCTION_ROUNDS {
                    return Err(CoreError::Message {
                        message: "FLEKTOR.EXPR.FUNCTION_ROUNDS_EXCEEDED".into(),
                    });
                }
                let resolver = function_resolver.get().ok_or_else(|| CoreError::Message {
                    message: "FLEKTOR.EXPR.FUNCTION_UNREGISTERED".into(),
                })?;
                resolver.resolve_pending(context, &calls).await?;
                resolution_round += 1;
                continue;
            }
            break result;
        };

        let _post_commit_stage = PostCommitStage(self.execution_platform.monotonic_now());
        if !result.committed {
            self.release_job_claim(context, &job).await?;
            return Ok(());
        }
        let (ready_pending, node_status, status, history_warning, _, skipped) = result.value;
        let deferred = DeferredCompletion {
            context: context.clone(),
            job,
            attempt_history,
            snapshot: result.snapshot,
            ready_pending,
            node_status,
            status,
            history_warning,
            skipped,
        };
        if ChainState::collecting() {
            ChainState::push_deferred(deferred);
            return Ok(());
        }
        self.finish_completion(deferred).await
    }

    pub(crate) async fn finish_completion(
        &self,
        deferred: DeferredCompletion,
    ) -> Result<(), CoreError> {
        let DeferredCompletion {
            context,
            job,
            attempt_history,
            snapshot,
            ready_pending,
            node_status,
            status,
            history_warning,
            skipped,
        } = deferred;
        let context = &context;
        for id in skipped {
            if let Some(node) = snapshot.definition.node(&id) {
                record_node_skipped(&node.operation, self.registry.as_ref());
            }
            if let Some(state) = snapshot.nodes.get(&id) {
                self.workflow_metrics.record(
                    &snapshot,
                    &id,
                    state,
                    &[],
                    self.ports.node_metrics_observer.as_deref(),
                    &self.ports.workflow_metrics,
                );
            }
        }
        if history_warning {
            Metrics::execution_history_limit_warning();
        }

        if let Some(record) = attempt_history.last() {
            let started_at = snapshot
                .nodes
                .get(job.node.id.as_ref())
                .map(|node| node.started_at)
                .unwrap_or(record.at);
            emit_activity_attempt_span(
                &self.ports,
                &self.sampling,
                context,
                &job.node.id,
                record,
                started_at,
            )
            .await;
        }

        let record = snapshot.nodes.get(job.node.id.as_ref());
        let node_seconds = record.map_or(0.0, |node| {
            self.workflow_metrics.record(
                &snapshot,
                &job.node.id,
                node,
                &attempt_history,
                self.ports.node_metrics_observer.as_deref(),
                &self.ports.workflow_metrics,
            );
            record_node_completion(
                &job.node_spec_ref(&snapshot).operation,
                self.registry.as_ref(),
                node,
                &attempt_history,
            )
        });
        if let JobKind::Compensate { .. } = &job.kind {
            Metrics::saga_step_finished(
                &snapshot.metadata.workflow_id,
                node_status.as_str(),
                node_seconds,
            );
        }
        if status.is_terminal()
            && let (Some(started), Some(finished)) = (snapshot.started_at, snapshot.finished_at)
        {
            record_workflow_completion(
                &snapshot.metadata.workflow_id,
                status.as_str(),
                started,
                finished,
            );
        }

        for (node_id, invocation_id) in ready_pending {
            let node_context =
                context.with_execution(&job.execution, &invocation_id, &snapshot.metadata);
            self.emit_event_for_view(
                &node_context,
                &snapshot,
                Some(&node_id),
                EventKind::NodeStarted,
                JsonMap::new(),
            )
            .await;
        }
        for attempt in &attempt_history {
            if attempt.status == AttemptStatus::Retrying {
                self.emit_event_for_view(
                    context,
                    &snapshot,
                    Some(&job.node.id),
                    EventKind::NodeRetrying,
                    JsonMap::from_iter([
                        ("attempt".into(), Value::Number(attempt.attempt.into())),
                        ("error".into(), Value::String(attempt.error.clone())),
                    ]),
                )
                .await;
            }
        }
        self.emit_event_for_view(
            context,
            &snapshot,
            Some(&job.node.id),
            EventKind::NodeFinished,
            node_finished_attributes(
                node_status.as_str(),
                snapshot.nodes.get(job.node.id.as_ref()),
                &attempt_history,
            ),
        )
        .await;
        if status.is_terminal() {
            self.emit_event_for_view(
                context,
                &snapshot,
                None,
                match status {
                    WorkflowStatus::Cancelled => EventKind::ExecutionCancelled,
                    WorkflowStatus::Failed => EventKind::ExecutionTerminated,
                    _ => EventKind::WorkflowFinished,
                },
                JsonMap::from_iter([("status".into(), Value::String(status.to_string()))]),
            )
            .await;
        }
        self.release_job_claim(context, &job).await
    }

    pub async fn resume_saga(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ExecutionView, CoreError> {
        let transition_context = self.context_at_transition(context);
        let result = self
            .commit_with_lane(&transition_context, execution, |current| async move {
                let mut saga = StateKeys::saga_stack(current.state.get(STATE_SAGA));
                if !saga.resume() {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: Vec::<(String, String)>::new(),
                    });
                }

                let current = self
                    .materialize_owned_view_outputs(context, current)
                    .await?;
                let current_statuses = StateKeys::status_map(&current.nodes);
                let mut planner = self.new_planner_for_view(&current)?;
                planner.restore_with_variables(
                    &current_statuses,
                    current.node_outputs(),
                    (*current.variables).clone(),
                );

                let Some(step) = saga.next_pending().map(|step| step.node.clone()) else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: Vec::new(),
                    });
                };
                let Some(scheduled) = planner.schedule_compensation(&step) else {
                    return Err(CoreError::Message {
                        message: format!(
                            "compensation node for \"{step}\" is missing from the definition"
                        ),
                    });
                };
                let saga_now =
                    current
                        .metadata
                        .now
                        .ok_or_else(|| CoreError::MissingTransitionTimestamp {
                            node: step.clone(),
                            field: "now".into(),
                        })?;
                saga.apply(&[SagaOp::MarkCompensating { node: step.clone() }], saga_now);

                let (mut jobs, ready_pending) = self.jobs_for(
                    &current.execution,
                    current.generation,
                    &planner,
                    SliceFromRef(&scheduled),
                    &current.metadata.namespace,
                    &current.metadata.environment,
                )?;
                if let Some(job) = jobs.last_mut() {
                    job.kind = JobKind::Compensate {
                        for_node: step.clone(),
                    };
                    job.node.input = saga::with_idempotency_key(
                        &job.node.input,
                        &current.execution.execution_id,
                        &step,
                    );
                }

                let at = saga_now;
                let mut next = current.clone();
                let (statuses, _) = planner.snapshot();
                next.state = StateKeys::state_map_preserving(&current.state, &statuses).into();
                apply_node_statuses(&mut next, &statuses);
                next.state.insert(
                    STATE_SAGA.into(),
                    serde_json::to_value(&saga).unwrap_or(Value::Array(Vec::new())),
                );
                next.status = WorkflowStatus::Compensating;
                next.finished_at = None;
                next.termination_error = None;
                next.revision = current.revision + 1;
                for (name, invocation_id) in &ready_pending {
                    next.pending_invocations
                        .insert(name.clone(), invocation_id.clone());
                }
                next.timeline.push(TimelineEntry {
                    kind: EventKind::NodeCompensating,
                    node_id: step,
                    at,
                    ..TimelineEntry::default()
                });
                append_node_starts(
                    &mut next.timeline,
                    SliceFromRef(&scheduled),
                    at,
                    next_batch_index(&current.timeline),
                );

                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs,
                    write: WriteMode::Lifecycle,
                    state_mutation: None,
                    value: ready_pending.into_iter().collect::<Vec<(String, String)>>(),
                }))
            })
            .await?;

        for (node_id, invocation_id) in result.value {
            let execution = result.snapshot.execution.clone();
            let node_context =
                context.with_execution(&execution, &invocation_id, &result.snapshot.metadata);
            self.emit_event_for_view(
                &node_context,
                &result.snapshot,
                Some(&node_id),
                EventKind::NodeStarted,
                JsonMap::new(),
            )
            .await;
        }
        Ok(result.snapshot)
    }
}

fn node_finished_attributes(
    status: &str,
    node: Option<&NodeState>,
    attempt_history: &[AttemptRecord],
) -> JsonMap {
    let attempts = node
        .map(|node| node.attempts.max(0))
        .or_else(|| attempt_history.last().map(|attempt| attempt.attempt.max(0)))
        .unwrap_or_default();
    let mut attributes = JsonMap::from_iter([
        ("status".into(), Value::String(status.to_owned())),
        ("attempts".into(), Value::from(attempts)),
        (
            "attempt_history".into(),
            attempt_history_value(attempt_history),
        ),
    ]);
    if let Some(node) = node {
        attributes.insert(
            "ready_at".into(),
            Value::String(node.started_at.to_rfc3339()),
        );
        attributes.insert(
            "finished_at".into(),
            Value::String(node.finished_at.to_rfc3339()),
        );
    }
    attributes
}

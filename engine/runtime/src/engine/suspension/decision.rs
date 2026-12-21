use crate::domain::node::{PromiseRef, WaitTimeout};
use crate::engine::core::{
    RuntimeJobExt, apply_node_statuses, clear_claim, hook_node_id, node_start_time,
    same_registration,
};
use crate::engine::{Engine, ExecutionView, WorkflowStatus, put_subscriptions, subscription_from};
use crate::execute as node_exec;
use crate::execute::retry::AttemptResult;
use std::mem::take as MemTake;

mod causes;
mod support;
#[cfg(test)]
#[path = "decision_tests.rs"]
mod tests;

use crate::domain::error::{FailureBehavior, NodeFailure};
use crate::domain::node::PromiseCombinator;
use crate::domain::node::{ExtensionStatePatches, VariablePatch};
use crate::domain::state::{AttemptRecord, ErrorEvent, TimelineBoundary};
use crate::domain::state::{RepeatState, StateMutation};
use crate::domain::utils::redact_text;

use crate::engine::{
    CoreError, Duration, EventKind, EventWaitRequest, Job, JobKind, JsonMap, NodeContext,
    NodeState, NodeStatus, STATE_CLAIMS, STATE_SUBSCRIPTIONS, ScheduleRequest, StateKeys,
    SuspendRequest, TimelineEntry, TxnMutation, TxnOutcome, Value, WriteMode, json,
};
use crate::engine::{redact_for_persistence, redaction_plan_for};
use crate::telemetry::emit_activity_attempt_span;
use std::sync::Arc;

use causes::from_metadata as suspension_cause;
use support::{EventWaitKey, cancel_budget as cancel_budget_on_suspension};

fn redact_debug_string(value: &str, definition: &JsonMap) -> String {
    let redacted = redact_text(value);
    redact_for_persistence(&Value::String(redacted), definition)
        .as_str()
        .unwrap_or_default()
        .to_string()
}

fn redact_debug_failure(mut failure: NodeFailure, definition: &JsonMap) -> NodeFailure {
    failure.message = redact_debug_string(&failure.message, definition);
    failure.details = redact_for_persistence(&Value::Object(failure.details), definition)
        .as_object()
        .cloned()
        .unwrap_or_default();
    failure.behavior = match failure.behavior {
        FailureBehavior::Retry { next_delay_ms } => FailureBehavior::Retry { next_delay_ms },
        FailureBehavior::Pause { reason } => FailureBehavior::Pause {
            reason: redact_debug_string(&reason, definition),
        },
        FailureBehavior::Fail => FailureBehavior::Fail,
        FailureBehavior::Terminate { reason } => FailureBehavior::Terminate {
            reason: redact_debug_string(&reason, definition),
        },
    };
    failure
}

fn redact_debug_history(
    history: impl IntoIterator<Item = AttemptRecord>,
    definition: &JsonMap,
) -> Vec<AttemptRecord> {
    history
        .into_iter()
        .map(|mut record| {
            record.error = redact_debug_string(&record.error, definition);
            record.failure = record
                .failure
                .map(|failure| redact_debug_failure(failure, definition));
            record
        })
        .collect()
}

fn redact_debug_map(value: JsonMap, definition: &JsonMap) -> JsonMap {
    redact_for_persistence(&Value::Object(value), definition)
        .as_object()
        .cloned()
        .unwrap_or_default()
}

fn redact_debug_error(mut error: ErrorEvent, definition: &JsonMap) -> ErrorEvent {
    error.message = redact_debug_string(&error.message, definition);
    error.details = redact_debug_map(error.details, definition);
    error.behavior = error.behavior.map(|behavior| {
        redact_debug_failure(
            NodeFailure::new(error.code, error.message.clone(), behavior)
                .with_details(error.details.clone()),
            definition,
        )
        .behavior
    });
    error
}

fn redact_debug_snapshot(snapshot: &mut ExecutionView, definition: &JsonMap) {
    snapshot.event =
        redact_debug_map(MemTake(Arc::make_mut(&mut snapshot.event)), definition).into();
    snapshot.context =
        redact_debug_map(MemTake(Arc::make_mut(&mut snapshot.context)), definition).into();
    snapshot.config =
        redact_debug_map(MemTake(Arc::make_mut(&mut snapshot.config)), definition).into();
    snapshot.variables = redact_debug_map(MemTake(&mut snapshot.variables), definition).into();
    snapshot.state = redact_debug_map(MemTake(&mut snapshot.state), definition).into();
    snapshot.termination_error = snapshot
        .termination_error
        .take()
        .map(|error| redact_debug_string(&error, definition));
    for value in snapshot.extensions_state.values_mut() {
        *value = redact_debug_map(MemTake(value), definition);
    }
    for node in snapshot.nodes.values_mut() {
        node.output = redact_debug_map(MemTake(Arc::make_mut(&mut node.output)), definition).into();
        node.error = redact_debug_string(&node.error, definition);
        node.attempt_history = redact_debug_history(MemTake(&mut node.attempt_history), definition);
    }
    let timeline = MemTake(&mut snapshot.timeline);
    snapshot.timeline = timeline
        .iter()
        .cloned()
        .map(|mut entry| {
            entry.error_message = redact_debug_string(&entry.error_message, definition);
            entry.matched_trigger =
                redact_debug_map(entry.matched_trigger.into_inner(), definition).into();
            entry.failure = entry
                .failure
                .map(|failure| redact_debug_failure(failure, definition));
            entry.error = entry
                .error
                .map(|error| redact_debug_error(error, definition));
            entry
        })
        .collect();
    if snapshot.timeline_boundary.is_some() {
        snapshot.timeline_boundary = Some(TimelineBoundary::from_timeline(&snapshot.timeline));
    }
}

fn debug_metadata(job: &Job, attempt: &AttemptResult) -> Value {
    json!({
        "kind": "debug",
        "node": job.node.id,
        "attempt": attempt.attempt.max(0),
        "resumed": false,
    })
}

pub(crate) struct PersistSuspendInput<'a> {
    pub(crate) context: &'a NodeContext,
    pub(crate) job: &'a Job,
    pub(crate) request: SuspendRequest,
    pub(crate) timeout_ms: i32,
    pub(crate) extension_state: ExtensionStatePatches,
    pub(crate) output: JsonMap,
    pub(crate) variables: VariablePatch,
    pub(crate) state_mutation: Option<StateMutation>,
    pub(crate) attempt: Option<&'a AttemptRecord>,
}

impl Engine {
    pub(crate) async fn persist_hook_suspend(
        &self,
        context: &NodeContext,
        job: &Job,
        request: SuspendRequest,
        timeout_ms: i32,
        extension_state: ExtensionStatePatches,
        variables: VariablePatch,
    ) -> Result<(), CoreError> {
        let initial = self
            .store
            .load(context, &job.execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if !job.is_current_in(&initial) {
            return Ok(());
        }
        let schedule_meta = self
            .schedule_suspend(context, job, &request, timeout_ms)
            .await?;
        let job_for_update = job.clone();
        let schedule_for_update = schedule_meta.clone();
        let extension_state_for_update = extension_state.clone();
        let variables_for_update = variables.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job_for_update.clone();
                let schedule_meta = schedule_for_update.clone();
                let extension_state = extension_state_for_update.clone();
                let variables = variables_for_update.clone();
                async move {
                    if !job.is_current_in(&current) {
                        let subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                        let registered = subs
                            .active_for(&job.node.id)
                            .map(|entry| entry.registration.clone());
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: !same_registration(
                                registered.as_ref(),
                                &schedule_meta,
                                &job.registration_key(),
                            ),
                        });
                    }
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let mut next = current.clone();
                    variables.apply_to(&mut next.variables);
                    StateKeys::apply_extension_state_patches(&mut next, &extension_state)?;
                    cancel_budget_on_suspension(&mut next, now);
                    let mut subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    subs.register(subscription_from(&job, &schedule_meta, now));
                    put_subscriptions(&mut next.state, &subs);
                    next.state.insert(
                        STATE_CLAIMS.into(),
                        clear_claim(current.state.get(STATE_CLAIMS), &job.invocation_id),
                    );
                    next.timeline.push(TimelineEntry {
                        kind: EventKind::ExecutionSuspended,
                        node_id: hook_node_id(
                            match &job.kind {
                                JobKind::Hook { moment } => *moment,
                                _ => unreachable!("hook suspension requires a hook job"),
                            },
                            &job.node.id,
                        ),
                        at: now,
                        cause: suspension_cause(&schedule_meta),
                        ..TimelineEntry::default()
                    });
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: true,
                    }))
                }
            })
            .await;
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                let _ = self.cancel_suspend(context, &schedule_meta).await;
                return Err(error);
            }
        };
        if !result.committed {
            if result.value {
                let _ = self.cancel_suspend(context, &schedule_meta).await;
            }
            self.release_job_claim(context, job).await?;
            return Ok(());
        }
        let hook_name = match &job.kind {
            JobKind::Hook { moment } => hook_node_id(*moment, &job.node.id),
            _ => job.node.id.to_string(),
        };
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&hook_name),
            EventKind::NodeWaiting,
            JsonMap::new(),
        )
        .await;
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&hook_name),
            EventKind::ExecutionSuspended,
            JsonMap::from_iter([(
                "cause".into(),
                suspension_cause(&schedule_meta).map_or(Value::Null, |cause| {
                    serde_json::to_value(cause).unwrap_or(Value::Null)
                }),
            )]),
        )
        .await;
        self.release_job_claim(context, job).await
    }

    pub(crate) async fn persist_suspend(
        &self,
        input: PersistSuspendInput<'_>,
    ) -> Result<(), CoreError> {
        let PersistSuspendInput {
            context,
            job,
            request,
            timeout_ms,
            extension_state,
            output,
            variables,
            state_mutation,
            attempt,
        } = input;
        let initial = self
            .store
            .load(context, &job.execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if !job.is_current_in(&initial) {
            return Ok(());
        }
        let schedule_meta = self
            .schedule_suspend(context, job, &request, timeout_ms)
            .await?;
        let job_for_update = job.clone();
        let schedule_for_update = schedule_meta.clone();
        let extension_state_for_update = extension_state.clone();
        let output_for_update = output.clone();
        let variables_for_update = variables.clone();
        let state_mutation_for_update = state_mutation.clone();
        let repeat_state = match &request {
            SuspendRequest::Repeat {
                iteration,
                next_at,
                duration,
            } => Some(RepeatState {
                iteration: *iteration,
                next_at: *next_at,
                last_interval_ms: duration.as_millis().min(u64::MAX as u128) as u64,
            }),
            SuspendRequest::Timer { .. }
            | SuspendRequest::WorkflowCallPoll { .. }
            | SuspendRequest::Retry { .. }
            | SuspendRequest::Event { .. }
            | SuspendRequest::ExternalSignal { .. }
            | SuspendRequest::Promise { .. }
            | SuspendRequest::PromiseComposition { .. }
            | SuspendRequest::Lock { .. }
            | SuspendRequest::Control { .. }
            | SuspendRequest::HumanTask { .. } => None,
        };
        let repeat_state_for_update = repeat_state.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job_for_update.clone();
                let schedule_meta = schedule_for_update.clone();
                let extension_state = extension_state_for_update.clone();
                let output = output_for_update.clone();
                let variables = variables_for_update.clone();
                let state_mutation = state_mutation_for_update.clone();
                let repeat_state = repeat_state_for_update.clone();
                async move {
                    if !job.is_current_in(&current) {
                        let subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                        let registered = subs
                            .active_for(&job.node.id)
                            .map(|entry| entry.registration.clone());
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: !same_registration(
                                registered.as_ref(),
                                &schedule_meta,
                                &job.registration_key(),
                            ),
                        });
                    }
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let current_statuses = StateKeys::status_map(&current.nodes);
                    let mut current_planner = self.new_planner_for_view(&current)?;
                    current_planner.restore_with_variables(
                        &current_statuses,
                        current.node_outputs(),
                        (*current.variables).clone(),
                    );
                    current_planner.apply_variables(&variables);
                    current_planner.mark_waiting(&job.node.id)?;
                    let (new_statuses, _) = current_planner.snapshot();
                    let mut final_snapshot = current.clone();
                    final_snapshot.variables = current_planner.variables().into();
                    StateKeys::apply_extension_state_patches(
                        &mut final_snapshot,
                        &extension_state,
                    )?;
                    final_snapshot.state =
                        StateKeys::state_map_preserving(&current.state, &new_statuses).into();
                    apply_node_statuses(&mut final_snapshot, &new_statuses);
                    StateKeys::put_extensions_state(
                        &mut final_snapshot.state,
                        &final_snapshot.extensions_state,
                    );
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    cancel_budget_on_suspension(&mut final_snapshot, now);
                    let mut subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    subs.register(subscription_from(&job, &schedule_meta, now));
                    put_subscriptions(&mut final_snapshot.state, &subs);
                    final_snapshot.state.insert(
                        "claims".into(),
                        clear_claim(current.state.get(STATE_CLAIMS), &job.invocation_id),
                    );
                    final_snapshot.status = current_planner.workflow_status_public();
                    final_snapshot.revision = current.revision + 1;
                    let finished_at = now;
                    final_snapshot.nodes.insert(
                        job.node.id.to_string(),
                        NodeState {
                            name: job.node.id.to_string(),
                            status: NodeStatus::Waiting,
                            output: output.clone().into(),
                            attempts: current
                                .nodes
                                .get(job.node.id.as_ref())
                                .map_or(1, |item| item.attempts),
                            max_attempts: current
                                .nodes
                                .get(job.node.id.as_ref())
                                .map_or(1, |item| item.max_attempts),
                            repeat_state: repeat_state.clone(),
                            started_at: node_start_time(&current, &job.node.id)
                                .unwrap_or_else(|| current.started_at.unwrap_or(finished_at)),
                            finished_at,
                            ..NodeState::default()
                        },
                    );
                    final_snapshot.timeline.push(TimelineEntry {
                        kind: EventKind::ExecutionSuspended,
                        node_id: job.node.id.to_string(),
                        at: finished_at,
                        cause: suspension_cause(&schedule_meta),
                        ..TimelineEntry::default()
                    });
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: final_snapshot,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation,
                        value: true,
                    }))
                }
            })
            .await;
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                let _ = self.cancel_suspend(context, &schedule_meta).await;
                return Err(error);
            }
        };
        if !result.committed {
            if result.value {
                let _ = self.cancel_suspend(context, &schedule_meta).await;
            }
            self.release_job_claim(context, job).await?;
            return Ok(());
        }
        if let SuspendRequest::WorkflowCallPoll {
            child_execution: Some(child),
            ..
        } = &request
            && let Some(workflow) = self.ports.workflow.as_ref()
        {
            // Commit the parent's Waiting state before registering the callback, so a child that
            // finishes during this handoff cannot enqueue the parent ahead of its suspension.
            let _ = workflow
                .register_completion_waiter(context, &job.execution, &job.node.id, child)
                .await;
        }
        if let Some(record) = attempt {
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
                &job.node.id,
                record,
                started_at,
            )
            .await;
        }
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::NodeWaiting,
            JsonMap::new(),
        )
        .await;
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::ExecutionSuspended,
            JsonMap::from_iter([(
                "cause".into(),
                suspension_cause(&schedule_meta).map_or(Value::Null, |cause| {
                    serde_json::to_value(cause).unwrap_or(Value::Null)
                }),
            )]),
        )
        .await;
        self.release_job_claim(context, job).await
    }

    pub(crate) async fn persist_retry_suspend(
        &self,
        context: &NodeContext,
        job: &Job,
        request: SuspendRequest,
        attempt: &AttemptResult,
    ) -> Result<(), CoreError> {
        let initial = self
            .store
            .load(context, &job.execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if !job.is_current_in(&initial) {
            return Ok(());
        }
        let schedule_meta = self.schedule_suspend(context, job, &request, 0).await?;
        let job_for_update = job.clone();
        let schedule_for_update = schedule_meta.clone();
        let attempt_for_update = attempt.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job_for_update.clone();
                let schedule_meta = schedule_for_update.clone();
                let attempt = attempt_for_update.clone();
                async move {
                    if !job.is_current_in(&current) {
                        let subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                        let registered = subs
                            .active_for(&job.node.id)
                            .map(|entry| entry.registration.clone());
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: !same_registration(
                                registered.as_ref(),
                                &schedule_meta,
                                &job.registration_key(),
                            ),
                        });
                    }
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let statuses = StateKeys::status_map(&current.nodes);
                    if statuses.get(job.node.id.as_ref()) != Some(&NodeStatus::Running) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: false,
                        });
                    }
                    let mut planner = self.new_planner_for_view(&current)?;
                    planner.restore_with_variables(
                        &statuses,
                        current.node_outputs(),
                        (*current.variables).clone(),
                    );
                    planner.mark_waiting(&job.node.id)?;
                    let (next_statuses, _) = planner.snapshot();
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let mut next = current.clone();
                    next.variables = planner.variables().into();
                    next.state =
                        StateKeys::state_map_preserving(&current.state, &next_statuses).into();
                    apply_node_statuses(&mut next, &next_statuses);
                    cancel_budget_on_suspension(&mut next, now);
                    let mut subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    subs.register(subscription_from(&job, &schedule_meta, now));
                    put_subscriptions(&mut next.state, &subs);
                    next.state.insert(
                        STATE_CLAIMS.into(),
                        clear_claim(current.state.get(STATE_CLAIMS), &job.invocation_id),
                    );
                    next.status = planner.workflow_status_public();
                    next.nodes.insert(
                        job.node.id.to_string(),
                        NodeState {
                            name: job.node.id.to_string(),
                            status: NodeStatus::Waiting,
                            output: JsonMap::new().into(),
                            error: attempt
                                .history
                                .last()
                                .map(|record| record.error.clone())
                                .unwrap_or_default(),
                            attempts: attempt.attempt,
                            max_attempts: attempt.max_attempts,
                            attempt_history: attempt.history.clone(),
                            retry_deadline_at: attempt.retry_deadline_at,
                            repeat_state: current.repeat_state(&job.node.id).cloned(),
                            started_at: node_start_time(&current, &job.node.id)
                                .unwrap_or_else(|| current.started_at.unwrap_or(now)),
                            finished_at: now,
                            ..NodeState::default()
                        },
                    );
                    next.timeline.push(TimelineEntry {
                        kind: EventKind::ExecutionSuspended,
                        node_id: job.node.id.to_string(),
                        at: now,
                        cause: suspension_cause(&schedule_meta),
                        ..TimelineEntry::default()
                    });
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: true,
                    }))
                }
            })
            .await;
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                let _ = self.cancel_suspend(context, &schedule_meta).await;
                return Err(error);
            }
        };
        if !result.committed {
            if result.value {
                let _ = self.cancel_suspend(context, &schedule_meta).await;
            }
            self.release_job_claim(context, job).await?;
            return Ok(());
        }
        if let Some(record) = attempt.history.last() {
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
                &job.node.id,
                record,
                started_at,
            )
            .await;
        }
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::NodeWaiting,
            JsonMap::new(),
        )
        .await;
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::ExecutionSuspended,
            JsonMap::from_iter([(
                "cause".into(),
                suspension_cause(&schedule_meta).map_or(Value::Null, |cause| {
                    serde_json::to_value(cause).unwrap_or(Value::Null)
                }),
            )]),
        )
        .await;
        self.release_job_claim(context, job).await
    }

    pub(crate) async fn persist_debug_suspend(
        &self,
        context: &NodeContext,
        job: &Job,
        attempt: &AttemptResult,
    ) -> Result<(), CoreError> {
        let initial = self
            .store
            .load(context, &job.execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if !job.is_current_in(&initial) {
            return Ok(());
        }
        let job_for_update = job.clone();
        let attempt_for_update = attempt.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job_for_update.clone();
                let attempt = attempt_for_update.clone();
                async move {
                    let statuses = StateKeys::status_map(&current.nodes);
                    if !job.is_current_in(&current)
                        || statuses.get(job.node.id.as_ref()) != Some(&NodeStatus::Running)
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: false,
                        });
                    }
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let definition = redaction_plan_for(&current);
                    let history = redact_debug_history(attempt.history.clone(), &definition);
                    let error = history
                        .last()
                        .map(|record| record.error.clone())
                        .unwrap_or_default();
                    let failure = attempt.failure.clone().map(|resolution| {
                        redact_debug_failure(resolution.persisted_failure(), &definition)
                    });
                    let mut planner = self.new_planner_for_view(&current)?;
                    planner.restore_with_variables(
                        &statuses,
                        current.node_outputs(),
                        (*current.variables).clone(),
                    );
                    planner.mark_waiting(&job.node.id)?;
                    let (next_statuses, _) = planner.snapshot();
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let metadata = debug_metadata(&job, &attempt);
                    let cause = suspension_cause(&metadata);
                    let mut next = current.clone();
                    next.state =
                        StateKeys::state_map_preserving(&current.state, &next_statuses).into();
                    apply_node_statuses(&mut next, &next_statuses);
                    cancel_budget_on_suspension(&mut next, now);
                    next.state.insert(
                        STATE_CLAIMS.into(),
                        clear_claim(current.state.get(STATE_CLAIMS), &job.invocation_id),
                    );
                    next.status = WorkflowStatus::Paused;
                    next.finished_at = None;
                    next.termination_error = None;
                    next.nodes.insert(
                        job.node.id.to_string(),
                        NodeState {
                            name: job.node.id.to_string(),
                            status: NodeStatus::Waiting,
                            output: JsonMap::new().into(),
                            error,
                            attempts: attempt.attempt,
                            max_attempts: attempt.max_attempts,
                            attempt_history: history,
                            retry_deadline_at: None,
                            repeat_state: current.repeat_state(&job.node.id).cloned(),
                            started_at: node_start_time(&current, &job.node.id)
                                .unwrap_or_else(|| current.started_at.unwrap_or(now)),
                            finished_at: now,
                            ..NodeState::default()
                        },
                    );
                    next.timeline.push(TimelineEntry {
                        kind: EventKind::ExecutionSuspended,
                        node_id: job.node.id.to_string(),
                        at: now,
                        error_message: next
                            .nodes
                            .get(job.node.id.as_ref())
                            .map(|node| node.error.clone())
                            .unwrap_or_default(),
                        failure,
                        cause,
                        ..TimelineEntry::default()
                    });
                    redact_debug_snapshot(&mut next, &definition);
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: true,
                    }))
                }
            })
            .await?;
        if !result.committed {
            self.release_job_claim(context, job).await?;
            return Ok(());
        }
        if let Some(record) = attempt.history.last() {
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
                &job.node.id,
                record,
                started_at,
            )
            .await;
        }
        let execution_context =
            context.with_execution(&result.snapshot.execution, "", &result.snapshot.metadata);
        let metadata = debug_metadata(job, attempt);
        self.emit_event_for_view(
            &execution_context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::NodeWaiting,
            JsonMap::new(),
        )
        .await;
        self.emit_event_for_view(
            &execution_context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::ExecutionSuspended,
            JsonMap::from_iter([(
                "cause".into(),
                suspension_cause(&metadata).map_or(Value::Null, |cause| {
                    serde_json::to_value(cause).unwrap_or(Value::Null)
                }),
            )]),
        )
        .await;
        self.release_job_claim(context, job).await
    }

    pub(crate) async fn schedule_suspend(
        &self,
        context: &NodeContext,
        job: &Job,
        request: &SuspendRequest,
        timeout_ms: i32,
    ) -> Result<Value, CoreError> {
        let resource = node_exec::node_resource(&job.node.input)?;
        match request {
            SuspendRequest::Timer { duration }
            | SuspendRequest::WorkflowCallPoll { duration, .. }
            | SuspendRequest::Retry { duration, .. }
            | SuspendRequest::Repeat { duration, .. } => {
                self.schedule_timer_or_repeat(
                    context,
                    job,
                    request,
                    timeout_ms,
                    resource.as_deref(),
                    duration,
                )
                .await
            }
            SuspendRequest::Event {
                event_name,
                correlation_key,
                timeout,
                ..
            }
            | SuspendRequest::ExternalSignal {
                topic: event_name,
                correlation_key,
                timeout,
                ..
            } => {
                self.schedule_event_wait(
                    context,
                    job,
                    request,
                    timeout_ms,
                    EventWaitKey {
                        resource: resource.as_deref(),
                        event_name,
                        correlation_key,
                    },
                    *timeout,
                )
                .await
            }
            SuspendRequest::Promise { promise, timeout } => {
                self.schedule_promise_wait(context, job, promise, *timeout)
                    .await
            }
            SuspendRequest::PromiseComposition {
                composition,
                timeout,
            } => {
                self.schedule_promise_composition(context, job, composition, *timeout)
                    .await
            }
            SuspendRequest::Lock {
                lock_key,
                wait_id,
                timeout,
            } => {
                self.schedule_lock_wait(
                    context,
                    job,
                    resource.as_deref(),
                    lock_key,
                    wait_id,
                    *timeout,
                )
                .await
            }
            SuspendRequest::Control {
                control_id,
                parent_node,
            } => Ok(json!({
                "kind": "control",
                "registrationKey": job.registration_key(),
                "controlId": control_id,
                "parentNode": parent_node,
            })),
            SuspendRequest::HumanTask {
                task_id,
                form_fingerprint,
                deadline,
            } => {
                self.schedule_human_task(
                    context,
                    job,
                    resource.as_deref(),
                    task_id,
                    form_fingerprint,
                    *deadline,
                )
                .await
            }
        }
    }

    async fn schedule_timer_or_repeat(
        &self,
        context: &NodeContext,
        job: &Job,
        request: &SuspendRequest,
        timeout_ms: i32,
        resource: Option<&str>,
        duration: &Duration,
    ) -> Result<Value, CoreError> {
        let suspension = self.suspension_ports()?;
        let scheduler = suspension.scheduler().ok_or_else(|| CoreError::Message {
            message: "SchedulerAdapter is required for durable DELAY/timer suspend".into(),
        })?;
        let node_timeout = Duration::from_millis(timeout_ms.max(1) as u64);
        let timed_out =
            !matches!(request, SuspendRequest::Retry { .. }) && node_timeout < *duration;
        let wake_duration = if timed_out { node_timeout } else { *duration };
        let wake_at = context.now()
            + chrono::Duration::from_std(wake_duration).unwrap_or_else(|_| {
                chrono::Duration::milliseconds(wake_duration.as_millis() as i64)
            });
        let schedule_id = scheduler
            .schedule(
                context,
                resource,
                ScheduleRequest {
                    execution: job.execution.clone(),
                    invocation_id: job.invocation_id.to_string(),
                    node_id: job.node.id.to_string(),
                    node: job.node.as_node_def(),
                    wake_at,
                    payload: {
                        let mut payload = JsonMap::new();
                        if matches!(request, SuspendRequest::Repeat { .. }) {
                            payload.insert("repeat".into(), Value::Bool(true));
                        }
                        if matches!(request, SuspendRequest::WorkflowCallPoll { .. }) {
                            payload.insert("workflowCallPoll".into(), Value::Bool(true));
                        }
                        if let SuspendRequest::Retry { deadline_at, .. } = request {
                            payload.insert("retry".into(), Value::Bool(true));
                            if let Some(deadline_at) = deadline_at {
                                payload.insert(
                                    "retryDeadlineAt".into(),
                                    Value::String(deadline_at.to_rfc3339()),
                                );
                            }
                        }
                        if timed_out {
                            payload.insert("nodeTimeout".into(), Value::Bool(true));
                        }
                        payload
                    },
                },
            )
            .await?;
        let repeat = matches!(request, SuspendRequest::Repeat { .. });
        let retry = matches!(request, SuspendRequest::Retry { .. });
        let workflow_call_poll = matches!(request, SuspendRequest::WorkflowCallPoll { .. });
        let mut metadata = json!({
            "kind": if retry {
                "retry"
            } else if repeat {
                "awaiting_repeat"
            } else if workflow_call_poll {
                "workflow_call_poll"
            } else {
                "timer"
            },
            "registrationKey": job.registration_key(),
            "scheduleId": schedule_id,
            "resource": resource,
            "wakeAt": wake_at.to_rfc3339(),
        });
        if let SuspendRequest::Repeat {
            iteration, next_at, ..
        } = request
        {
            metadata["node"] = Value::String(job.node.id.to_string());
            metadata["iteration"] = Value::Number((*iteration).into());
            metadata["nextAt"] = Value::String(next_at.to_rfc3339());
        }
        if let SuspendRequest::Retry { deadline_at, .. } = request {
            metadata["retryDeadlineAt"] =
                deadline_at.map_or(Value::Null, |value| Value::String(value.to_rfc3339()));
        }
        Ok(metadata)
    }

    async fn schedule_event_wait(
        &self,
        context: &NodeContext,
        job: &Job,
        request: &SuspendRequest,
        timeout_ms: i32,
        key: EventWaitKey<'_>,
        timeout: Duration,
    ) -> Result<Value, CoreError> {
        let EventWaitKey {
            resource,
            event_name,
            correlation_key,
        } = key;
        let suspension = self.suspension_ports()?;
        let events = suspension.events().ok_or_else(|| CoreError::Message {
            message: "EventPort is required for durable WAIT_EVENT suspend".into(),
        })?;
        let scheduler = suspension.scheduler().ok_or_else(|| CoreError::Message {
            message: "SchedulerAdapter is required for durable WAIT_EVENT timeout".into(),
        })?;
        let node_timeout = Duration::from_millis(timeout_ms.max(1) as u64);
        let effective_timeout = if timeout.is_zero() {
            node_timeout
        } else {
            timeout.min(node_timeout)
        };
        let wait_id = events
            .register_wait(
                context,
                resource,
                EventWaitRequest {
                    execution: job.execution.clone(),
                    invocation_id: job.invocation_id.to_string(),
                    node_id: job.node.id.to_string(),
                    node: job.node.as_node_def(),
                    event_name: event_name.to_string(),
                    correlation_key: correlation_key.to_string(),
                    timeout: effective_timeout,
                    match_expression: match request {
                        SuspendRequest::Event {
                            match_expression, ..
                        }
                        | SuspendRequest::ExternalSignal {
                            match_expression, ..
                        } => match_expression.clone(),
                        _ => None,
                    },
                    payload: JsonMap::new(),
                },
            )
            .await?;
        let expires_at = (!effective_timeout.is_zero()).then(|| {
            context.now()
                + chrono::Duration::from_std(effective_timeout).unwrap_or_else(|_| {
                    chrono::Duration::milliseconds(effective_timeout.as_millis() as i64)
                })
        });
        let expires_at = expires_at.ok_or_else(|| CoreError::Message {
            message: "WAIT_EVENT timeout must have an expiration".into(),
        })?;
        let schedule_id = match scheduler
            .schedule(
                context,
                resource,
                ScheduleRequest {
                    execution: job.execution.clone(),
                    invocation_id: job.invocation_id.to_string(),
                    node_id: job.node.id.to_string(),
                    node: job.node.as_node_def(),
                    wake_at: expires_at,
                    payload: JsonMap::from_iter([("eventTimeout".into(), Value::Bool(true))]),
                },
            )
            .await
        {
            Ok(schedule_id) => schedule_id,
            Err(error) => {
                let _ = events.cancel_wait(context, resource, &wait_id).await;
                return Err(error);
            }
        };
        let kind = if matches!(request, SuspendRequest::ExternalSignal { .. }) {
            "external_signal"
        } else {
            "event"
        };
        let (match_expression, on_timeout) = match request {
            SuspendRequest::Event {
                match_expression,
                on_timeout,
                ..
            }
            | SuspendRequest::ExternalSignal {
                match_expression,
                on_timeout,
                ..
            } => (match_expression.clone(), *on_timeout),
            _ => (None, WaitTimeout::Fail),
        };
        Ok(json!({
            "kind": kind,
            "registrationKey": job.registration_key(),
            "waitId": wait_id,
            "scheduleId": schedule_id,
            "resource": resource,
            "eventName": event_name,
            "correlationKey": correlation_key,
            "match": match_expression,
            "onTimeout": on_timeout,
            "expiresAt": expires_at.to_rfc3339(),
        }))
    }

    async fn schedule_promise_wait(
        &self,
        context: &NodeContext,
        job: &Job,
        promise: &PromiseRef,
        timeout: Option<Duration>,
    ) -> Result<Value, CoreError> {
        let suspension = self.suspension_ports()?;
        let promises = suspension.promises().ok_or_else(|| CoreError::Message {
            message: "DurablePromisePort is required for kernel PROMISE suspend".into(),
        })?;
        promises.await_promise(context, promise, timeout).await?;
        let expires_at = promises
            .peek(context, promise)
            .await?
            .and_then(|view| view.expires_at)
            .or_else(|| {
                timeout.map(|timeout| {
                    context.now()
                        + chrono::Duration::from_std(timeout).unwrap_or_else(|_| {
                            chrono::Duration::milliseconds(timeout.as_millis() as i64)
                        })
                })
            });
        Ok(json!({
            "kind": "promise",
            "registrationKey": job.registration_key(),
            "promiseRef": promise,
            "expiresAt": expires_at.map(|at| at.to_rfc3339()),
        }))
    }

    async fn schedule_promise_composition(
        &self,
        context: &NodeContext,
        job: &Job,
        composition: &PromiseCombinator,
        timeout: Option<Duration>,
    ) -> Result<Value, CoreError> {
        let suspension = self.suspension_ports()?;
        let promises = suspension.promises().ok_or_else(|| CoreError::Message {
            message: "DurablePromisePort is required for kernel PROMISE composition suspend".into(),
        })?;
        promises
            .await_composition(context, composition.clone())
            .await?;
        let digest = PromiseCombinator::composition_digest(composition);
        let expires_at = timeout.map(|timeout| {
            context.now()
                + chrono::Duration::from_std(timeout)
                    .unwrap_or_else(|_| chrono::Duration::milliseconds(timeout.as_millis() as i64))
        });
        Ok(json!({
            "kind": "promise_composition",
            "registrationKey": job.registration_key(),
            "compositionDigest": digest,
            "expiresAt": expires_at.map(|at| at.to_rfc3339()),
        }))
    }

    async fn schedule_lock_wait(
        &self,
        context: &NodeContext,
        job: &Job,
        resource: Option<&str>,
        lock_key: &str,
        wait_id: &str,
        timeout: Duration,
    ) -> Result<Value, CoreError> {
        let expires_at = (!timeout.is_zero()).then(|| {
            context.now()
                + chrono::Duration::from_std(timeout)
                    .unwrap_or_else(|_| chrono::Duration::milliseconds(timeout.as_millis() as i64))
        });
        let mut registration = json!({
            "kind": "lock",
            "registrationKey": job.registration_key(),
            "lockKey": lock_key,
            "waitId": wait_id,
            "expiresAt": expires_at.map(|at| at.to_rfc3339()),
        });
        if let Some(expires_at) = expires_at {
            let suspension = self.suspension_ports()?;
            let scheduler = suspension.scheduler().ok_or_else(|| CoreError::Message {
                message: "SchedulerAdapter is required for lock wait timeouts".into(),
            })?;
            let schedule_id = scheduler
                .schedule(
                    context,
                    resource,
                    ScheduleRequest {
                        execution: job.execution.clone(),
                        invocation_id: job.invocation_id.to_string(),
                        node_id: job.node.id.to_string(),
                        node: job.node.as_node_def(),
                        wake_at: expires_at,
                        payload: JsonMap::from_iter([("lockTimeout".into(), Value::Bool(true))]),
                    },
                )
                .await?;
            registration["scheduleId"] = Value::String(schedule_id);
        }
        Ok(registration)
    }

    async fn schedule_human_task(
        &self,
        context: &NodeContext,
        job: &Job,
        resource: Option<&str>,
        task_id: &str,
        form_fingerprint: &str,
        deadline: Option<Duration>,
    ) -> Result<Value, CoreError> {
        let deadline_at = deadline.map(|deadline| {
            context.now()
                + chrono::Duration::from_std(deadline)
                    .unwrap_or_else(|_| chrono::Duration::milliseconds(deadline.as_millis() as i64))
        });
        let mut registration = json!({
            "kind": "human_task",
            "registrationKey": job.registration_key(),
            "taskId": task_id,
            "formFingerprint": form_fingerprint,
            "resource": resource,
            "expiresAt": deadline_at.map(|at| at.to_rfc3339()),
        });
        if let Some(deadline_at) = deadline_at {
            let suspension = self.suspension_ports()?;
            let scheduler = suspension.scheduler().ok_or_else(|| CoreError::Message {
                message: "SchedulerAdapter is required for human task deadlines".into(),
            })?;
            let schedule_id = scheduler
                .schedule(
                    context,
                    resource,
                    ScheduleRequest {
                        execution: job.execution.clone(),
                        invocation_id: job.invocation_id.to_string(),
                        node_id: job.node.id.to_string(),
                        node: job.node.as_node_def(),
                        wake_at: deadline_at,
                        payload: JsonMap::from_iter([(
                            "humanTaskDeadline".into(),
                            Value::Bool(true),
                        )]),
                    },
                )
                .await?;
            registration["scheduleId"] = Value::String(schedule_id);
        }
        Ok(registration)
    }

    pub(crate) async fn cancel_suspend(
        &self,
        context: &NodeContext,
        metadata: &Value,
    ) -> Result<(), CoreError> {
        let Some(kind) = metadata.get("kind").and_then(Value::as_str) else {
            return Ok(());
        };
        let suspension = self.suspension_ports()?;
        match kind {
            "timer" | "awaiting_repeat" | "retry" => {
                if let Some(id) = metadata.get("scheduleId").and_then(Value::as_str)
                    && let Some(scheduler) = suspension.scheduler()
                {
                    let resource = metadata.get("resource").and_then(Value::as_str);
                    scheduler.cancel(context, resource, id).await?;
                }
            }
            "event" | "external_signal" => {
                if let Some(id) = metadata.get("waitId").and_then(Value::as_str)
                    && let Some(events) = suspension.events()
                {
                    let resource = metadata.get("resource").and_then(Value::as_str);
                    events.cancel_wait(context, resource, id).await?;
                }
                if let Some(id) = metadata.get("scheduleId").and_then(Value::as_str)
                    && let Some(scheduler) = suspension.scheduler()
                {
                    let resource = metadata.get("resource").and_then(Value::as_str);
                    scheduler.cancel(context, resource, id).await?;
                }
            }
            "promise" | "promise_composition" => {}
            "lock" => {
                if let Some(id) = metadata.get("waitId").and_then(Value::as_str)
                    && let Some(locks) = suspension.lock()
                {
                    locks.cancel_wait(context, id).await?;
                }
                if let Some(id) = metadata.get("scheduleId").and_then(Value::as_str)
                    && let Some(scheduler) = suspension.scheduler()
                {
                    scheduler.cancel(context, None, id).await?;
                }
            }
            "human_task" => {
                if let Some(id) = metadata.get("scheduleId").and_then(Value::as_str)
                    && let Some(scheduler) = suspension.scheduler()
                {
                    let resource = metadata.get("resource").and_then(Value::as_str);
                    scheduler.cancel(context, resource, id).await?;
                }
            }
            "control" => {}
            _ => {}
        }
        Ok(())
    }
}

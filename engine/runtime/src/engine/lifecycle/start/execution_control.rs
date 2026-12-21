//! Lifecycle controls that pause, resume, cancel, and resolve executions.

use crate::domain::context::{InvocationId, TransitionId};
use crate::domain::error::{ErrorPhase, FlektorError};
use crate::domain::state::ErrorEvent;
use crate::domain::state::{JobNodeRef, STATE_LIFECYCLE_TERMINAL_STATUS, SagaOp, StreamRunPhase};
use crate::engine::control::prepare_cancelled_try_job;
use crate::engine::core::{append_node_starts, apply_node_statuses, next_batch_index};
use crate::engine::lifecycle::start::put_control_lifecycle_keys;
use crate::engine::{
    CoreError, Engine, EventKind, ExecutionRef, ExecutionView, Job, JobKind, JsonMap, JsonOps,
    NORMALIZED_SCHEMA_VERSION, NodeContext, STATE_CLAIMS, STATE_SAGA, STATE_SUBSCRIPTIONS,
    StateKeys, TimelineEntry, TxnMutation, TxnOutcome, Value, WakePayload, WorkflowStatus,
    WriteMode, put_subscriptions,
};
use crate::kernel::saga;
use std::slice::from_ref as SliceFromRef;

impl Engine {
    pub(super) async fn require_view(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ExecutionView, CoreError> {
        self.store
            .load(context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)
    }

    pub(super) async fn control_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        status: WorkflowStatus,
        reason: String,
        schedule_workflow_call_cancellation: bool,
    ) -> Result<ExecutionView, CoreError> {
        let transition_context = self.context_at_transition(context);
        let result = self
            .commit_with_lane(&transition_context, execution, |current| {
                let reason = reason.clone();
                async move {
                    if current.status.is_terminal()
                        || (current.control.cancellation_requested
                            && current
                                .state
                                .get(STATE_LIFECYCLE_TERMINAL_STATUS)
                                .and_then(Value::as_str)
                                == Some(WorkflowStatus::Cancelled.as_str()))
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (Vec::<Value>::new(), Vec::<String>::new()),
                        });
                    }
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let mut planner = self.new_planner_for_view(&current)?;
                    planner.restore_with_variables(
                        &StateKeys::status_map(&current.nodes),
                        current.node_outputs(),
                        (*current.variables).clone(),
                    );
                    planner.force_terminate();
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: "execution".into(),
                            field: "now".into(),
                        }
                    })?;
                    let mut subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    let waits: Vec<Value> = subs
                        .cancel_all()
                        .into_iter()
                        .map(|entry| entry.registration)
                        .collect();
                    let claims: Vec<String> = JsonOps::object_map(current.state.get(STATE_CLAIMS))
                        .keys()
                        .cloned()
                        .collect();
                    let mut next = current.clone();
                    for stream_run in next.control.stream_runs.values_mut() {
                        if status == WorkflowStatus::Cancelled {
                            stream_run.cancel_requested = true;
                            stream_run.phase = StreamRunPhase::Cancelled;
                            stream_run.pause_requested = true;
                        } else if status == WorkflowStatus::Failed {
                            stream_run.cancel_requested = true;
                            stream_run.phase = StreamRunPhase::Failed;
                            stream_run.pause_requested = true;
                        }
                    }
                    next.state
                        .insert(STATE_CLAIMS.into(), Value::Object(JsonMap::new()));
                    put_subscriptions(&mut next.state, &subs);
                    next.pending_invocations.clear();
                    next.control.cancellation_requested = status == WorkflowStatus::Cancelled;
                    next.control.cancellation_reason = reason.clone();
                    next.revision = current.revision + 1;
                    let mut jobs = Vec::new();
                    let mut try_cleanup_started = false;
                    if status == WorkflowStatus::Cancelled {
                        let try_ids = next.control.try_runs.keys().cloned().collect::<Vec<_>>();
                        for try_id in try_ids {
                            let Some(try_run) = next.control.try_runs.get_mut(&try_id) else {
                                continue;
                            };
                            if let Some(job) =
                                prepare_cancelled_try_job(&current, try_run, &reason, now)?
                            {
                                jobs.push(job);
                                try_cleanup_started = true;
                            }
                        }
                        for try_run in next.control.try_runs.values() {
                            if try_run.cancel_requested && !try_run.parent_invocation_id.is_empty()
                            {
                                next.pending_invocations.insert(
                                    try_run.parent_node.clone(),
                                    try_run.parent_invocation_id.clone(),
                                );
                            }
                        }
                    }
                    let mut compensation_started = false;
                    let mut saga_stack = StateKeys::saga_stack(current.state.get(STATE_SAGA));
                    if status == WorkflowStatus::Cancelled
                        && let Some(node) = saga_stack.next_pending().map(|step| step.node.clone())
                        && let Some(scheduled) = planner.schedule_compensation(&node)
                    {
                        saga_stack.apply(&[SagaOp::MarkCompensating { node: node.clone() }], now);
                        let (mut compensation_jobs, ready_pending) = self.jobs_for(
                            &current.execution,
                            current.generation,
                            &planner,
                            SliceFromRef(&scheduled),
                            &current.metadata.namespace,
                            &current.metadata.environment,
                        )?;
                        if let Some(job) = compensation_jobs.last_mut() {
                            job.kind = JobKind::Compensate {
                                for_node: node.clone(),
                            };
                            job.node.input = saga::with_idempotency_key(
                                &job.node.input,
                                &current.execution.execution_id,
                                &node,
                            );
                        }
                        for (name, invocation_id) in ready_pending {
                            next.pending_invocations.insert(name, invocation_id);
                        }
                        let (statuses, _) = planner.snapshot();
                        next.state =
                            StateKeys::state_map_preserving(&current.state, &statuses).into();
                        apply_node_statuses(&mut next, &statuses);
                        next.state.insert(
                            STATE_SAGA.into(),
                            serde_json::to_value(&saga_stack).unwrap_or(Value::Array(Vec::new())),
                        );
                        put_control_lifecycle_keys(&mut next.state, status, &reason);
                        next.status = WorkflowStatus::Compensating;
                        next.finished_at = None;
                        next.termination_error = None;
                        next.timeline.push(TimelineEntry {
                            kind: EventKind::NodeCompensating,
                            node_id: node,
                            at: now,
                            ..TimelineEntry::default()
                        });
                        append_node_starts(
                            &mut next.timeline,
                            SliceFromRef(&scheduled),
                            now,
                            next_batch_index(&current.timeline),
                        );
                        jobs.append(&mut compensation_jobs);
                        compensation_started = true;
                    }
                    if !compensation_started && !try_cleanup_started {
                        let (statuses, _) = planner.snapshot();
                        next.state =
                            StateKeys::state_map_preserving(&current.state, &statuses).into();
                        apply_node_statuses(&mut next, &statuses);
                        next.state.insert(
                            STATE_SAGA.into(),
                            serde_json::to_value(&saga_stack).unwrap_or(Value::Array(Vec::new())),
                        );
                        jobs =
                            self.apply_control_terminal(&current, &mut next, status, &reason, now)?;
                    } else if try_cleanup_started && !compensation_started {
                        let (statuses, _) = planner.snapshot();
                        next.state =
                            StateKeys::state_map_preserving(&current.state, &statuses).into();
                        apply_node_statuses(&mut next, &statuses);
                        put_control_lifecycle_keys(&mut next.state, status, &reason);
                        next.status = WorkflowStatus::Compensating;
                        next.finished_at = None;
                        next.termination_error = None;
                    }
                    if status == WorkflowStatus::Cancelled && schedule_workflow_call_cancellation {
                        let invocation_id = ExecutionView::invocation_id(
                            &current.execution.execution_id,
                            current.generation,
                            "__flektor_workflow_call_cancellation",
                        );
                        jobs.push(Job {
                            schema_version: NORMALIZED_SCHEMA_VERSION,
                            execution: current.execution.clone(),
                            invocation_id: InvocationId::new(&invocation_id)?,
                            namespace: current.metadata.namespace.clone(),
                            environment: current.metadata.environment.clone(),
                            enqueued_at: Some(now),
                            generation: current.generation,
                            definition_hash: current.definition_hash.clone(),
                            transition_id: TransitionId::new(ExecutionView::transition_id(
                                &current.execution.execution_id,
                                current.generation,
                                &invocation_id,
                                "workflow_call_cancellation",
                            ))?,
                            node: JobNodeRef::named("__flektor_workflow_call_cancellation")?,
                            kind: JobKind::WorkflowCallCancellation,
                        });
                    }
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs,
                        write: WriteMode::Lifecycle,
                        state_mutation: None,
                        value: (waits, claims),
                    }))
                }
            })
            .await?;
        if !result.committed {
            return self
                .pause_stream_sources_for_execution(context, &result.snapshot)
                .await;
        }
        let (waits, claims) = result.value;
        let mut snapshot = result.snapshot;
        let execution = snapshot.execution.clone();
        let execution_context = context.with_execution(&execution, "", &snapshot.metadata);
        self.cancel_active_execution(&execution.execution_id);
        for wait in waits {
            self.cancel_suspend(&execution_context, &wait).await?;
        }
        for invocation_id in claims {
            self.release_claim_id(&execution_context, &execution, &invocation_id)
                .await?;
        }
        snapshot = self
            .pause_stream_sources_for_execution(&execution_context, &snapshot)
            .await?;
        let execution_context = context.with_execution(&execution, "", &snapshot.metadata);
        if snapshot.status.is_terminal() {
            self.emit_event_for_view(
                &execution_context,
                &snapshot,
                None,
                match status {
                    WorkflowStatus::Cancelled => EventKind::ExecutionCancelled,
                    WorkflowStatus::Failed => EventKind::ExecutionTerminated,
                    WorkflowStatus::Paused => EventKind::ExecutionPaused,
                    _ => EventKind::WorkflowFinished,
                },
                JsonMap::from_iter([
                    ("status".into(), Value::String(status.to_string())),
                    ("reason".into(), Value::String(reason)),
                ]),
            )
            .await;
        }
        Ok(snapshot)
    }

    pub async fn pause(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        reason: impl Into<String>,
    ) -> Result<ExecutionView, CoreError> {
        self.pause_with_error_event(context, execution, reason.into(), None)
            .await
    }

    pub(crate) async fn pause_for_dependency_error(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        error: &CoreError,
    ) -> Result<ExecutionView, CoreError> {
        let envelope = FlektorError::from_core(error, ErrorPhase::Dispatch);
        let error_event = ErrorEvent {
            code: envelope.code,
            phase: envelope.phase,
            message: envelope.message.clone(),
            attempt: 1,
            behavior: None,
            next_attempt_at: None,
            details: envelope.details,
        };
        self.pause_with_error_event(context, execution, envelope.message, Some(error_event))
            .await
    }

    async fn pause_with_error_event(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        reason: String,
        error: Option<ErrorEvent>,
    ) -> Result<ExecutionView, CoreError> {
        let transition_context = self.context_at_transition(context);
        let result = self
            .commit_with_lane(&transition_context, execution, |current| {
                let reason = reason.clone();
                let error = error.clone();
                async move {
                    if current.status.is_terminal() {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    let mut next = current.clone();
                    next.control.pause_requested = true;
                    next.control.pause_reason = reason.clone();
                    for stream_run in next.control.stream_runs.values_mut() {
                        if matches!(
                            stream_run.phase,
                            StreamRunPhase::Active
                                | StreamRunPhase::Draining
                                | StreamRunPhase::Finishing
                        ) {
                            stream_run.pause_requested = true;
                        }
                    }
                    next.status = if JsonOps::object_map(current.state.get(STATE_CLAIMS)).is_empty()
                    {
                        WorkflowStatus::Paused
                    } else {
                        WorkflowStatus::Pausing
                    };
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: "execution".into(),
                            field: "now".into(),
                        }
                    })?;
                    next.timeline.push(TimelineEntry {
                        kind: EventKind::WorkflowPaused,
                        at: now,
                        error_message: reason,
                        error,
                        ..TimelineEntry::default()
                    });
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::Lifecycle,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        if !result.committed {
            return self
                .pause_stream_sources_for_execution(context, &result.snapshot)
                .await;
        }
        let snapshot = self
            .pause_stream_sources_for_execution(context, &result.snapshot)
            .await?;
        let execution = snapshot.execution.clone();
        let execution_context = context.with_execution(&execution, "", &snapshot.metadata);
        self.emit_event_for_view(
            &execution_context,
            &snapshot,
            None,
            EventKind::WorkflowPaused,
            JsonMap::from_iter([("reason".into(), Value::String(reason))]),
        )
        .await;
        Ok(snapshot)
    }

    pub async fn resolve_incident(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        incident_id: u64,
        expected_revision: i64,
    ) -> Result<ExecutionView, CoreError> {
        let transition_context = self.context_at_transition(context);
        let result = self
            .commit_with_lane(&transition_context, execution, |current| async move {
                if current.revision != expected_revision {
                    return Err(CoreError::ExecutionConflict);
                }
                let Some(index) = current
                    .incidents
                    .iter()
                    .position(|incident| incident.incident_id == incident_id)
                else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                let now =
                    current
                        .metadata
                        .now
                        .ok_or_else(|| CoreError::MissingTransitionTimestamp {
                            node: "execution".into(),
                            field: "now".into(),
                        })?;
                let mut next = current.clone();
                if !next.incidents[index].resolve(now) {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                next.revision = current.revision + 1;
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs: Vec::new(),
                    write: WriteMode::Lifecycle,
                    state_mutation: None,
                    value: (),
                }))
            })
            .await?;
        Ok(result.snapshot)
    }

    pub async fn resume(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ExecutionView, CoreError> {
        let transition_context = self.context_at_transition(context);
        let result = self
            .commit_with_lane(&transition_context, execution, |current| async move {
                if current.status.is_terminal() {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: Vec::new(),
                    });
                }
                if Self::debug_breakpoint_node(&current).is_some() {
                    return Err(CoreError::InvalidCommand {
                        reason: "debug breakpoints require resume_from_breakpoint".into(),
                    });
                }
                let current = self
                    .materialize_owned_view_outputs(context, current)
                    .await?;
                let mut planner = self.new_planner_for_view(&current)?;
                planner.restore_with_variables(
                    &StateKeys::status_map(&current.nodes),
                    current.node_outputs(),
                    (*current.variables).clone(),
                );
                let ready = planner.plan_pending();
                let (mut jobs, ready_pending) = self.jobs_for(
                    execution,
                    current.generation,
                    &planner,
                    &ready,
                    &current.metadata.namespace,
                    &current.metadata.environment,
                )?;
                let (statuses, _) = planner.snapshot();
                let mut pending = current.pending_invocations.clone();
                for (name, invocation_id) in &ready_pending {
                    pending.insert(name.clone(), invocation_id.clone());
                }
                let mut subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                let now =
                    current
                        .metadata
                        .now
                        .ok_or_else(|| CoreError::MissingTransitionTimestamp {
                            node: "execution".into(),
                            field: "now".into(),
                        })?;
                let wakes: Vec<_> = subs
                    .pending_wakes()
                    .map(|(node, invocation, wake)| {
                        (node.to_string(), invocation.to_string(), wake.clone())
                    })
                    .collect();
                for (node_id, invocation_id, wake) in wakes {
                    if pending.get(&node_id).map(String::as_str) != Some(invocation_id.as_str()) {
                        continue;
                    }
                    let spec = planner
                        .nodes()
                        .iter()
                        .find(|node| node.spec.id == node_id)
                        .map(|node| node.spec.clone())
                        .ok_or_else(|| CoreError::Message {
                            message: "node not found".into(),
                        })?;
                    jobs.push(Job {
                        schema_version: NORMALIZED_SCHEMA_VERSION,
                        execution: execution.clone(),
                        invocation_id: InvocationId::new(&invocation_id)?,
                        namespace: current.metadata.namespace.clone(),
                        environment: current.metadata.environment.clone(),
                        enqueued_at: Some(now),
                        generation: current.generation,
                        definition_hash: current.definition_hash.clone(),
                        transition_id: TransitionId::new(ExecutionView::transition_id(
                            &execution.execution_id,
                            current.generation,
                            &invocation_id,
                            "wake",
                        ))?,
                        node: JobNodeRef::try_from(spec.as_ref())?,
                        kind: JobKind::Wake {
                            reason: wake.reason.clone(),
                            payload: WakePayload {
                                event_name: None,
                                correlation_digest: None,
                                event: wake.payload.clone(),
                                promise_value: None,
                                promise_error: None,
                                ..WakePayload::default()
                            },
                        },
                    });
                    subs.enqueue(&node_id);
                }
                let mut next = current.clone();
                append_node_starts(
                    &mut next.timeline,
                    &ready,
                    now,
                    next_batch_index(&current.timeline),
                );
                next.state = StateKeys::state_map_preserving(&current.state, &statuses).into();
                apply_node_statuses(&mut next, &statuses);
                put_subscriptions(&mut next.state, &subs);
                next.control.pause_requested = false;
                next.control.pause_reason.clear();
                jobs.extend(self.resume_stream_jobs(&mut next, now)?);
                next.status = planner.workflow_status_public();
                next.timeline.push(TimelineEntry {
                    kind: EventKind::WorkflowResumed,
                    at: now,
                    ..TimelineEntry::default()
                });
                next.pending_invocations = pending;
                next.revision = current.revision + 1;
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs,
                    write: WriteMode::Lifecycle,
                    state_mutation: None,
                    value: ready_pending.into_iter().collect(),
                }))
            })
            .await?;
        if !result.committed {
            return Ok(result.snapshot);
        }
        let execution = result.snapshot.execution.clone();
        let execution_context = context.with_execution(&execution, "", &result.snapshot.metadata);
        for (node_id, invocation_id) in result.value {
            let node_context = execution_context.with_execution(
                &execution,
                &invocation_id,
                &result.snapshot.metadata,
            );
            self.emit_event_for_view(
                &node_context,
                &result.snapshot,
                Some(&node_id),
                EventKind::NodeStarted,
                JsonMap::new(),
            )
            .await;
        }
        self.emit_event_for_view(
            &execution_context,
            &result.snapshot,
            None,
            EventKind::WorkflowResumed,
            JsonMap::new(),
        )
        .await;
        Ok(result.snapshot)
    }
}

//! Rerun, breakpoint-resume, and delayed wake operations.

use crate::application::plan::{Planner, ScheduledNode};
use crate::control::BreakpointResumeMode;
use crate::domain::context::{InvocationId, TransitionId};
use crate::domain::node::RequestedWake;
use crate::domain::state::JobNodeRef;
use crate::engine::core::{append_node_starts, apply_node_statuses, next_batch_index};
use crate::engine::{
    CoreError, Engine, EventKind, ExecutionRef, ExecutionView, Job, JobKind, JsonMap, JsonOps,
    NORMALIZED_SCHEMA_VERSION, NodeContext, NodeStatus, STATE_CLAIMS, STATE_SUBSCRIPTIONS,
    StateKeys, TimelineEntry, TxnMutation, TxnOutcome, Value, WakePayload, WakeReason,
    WorkflowStatus, WriteMode, put_subscriptions,
};

impl Engine {
    pub async fn rerun(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        from_node: &str,
    ) -> Result<ExecutionView, CoreError> {
        self.rerun_internal(context, execution, from_node, None, String::new())
            .await
    }

    pub async fn validate_rerun_from(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        from_node: &str,
    ) -> Result<(), CoreError> {
        let current = self
            .store
            .load(context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        let current = self
            .materialize_owned_view_outputs(context, current)
            .await?;
        self.prepare_rerun(&current, from_node).map(|_| ())
    }

    fn prepare_rerun(
        &self,
        current: &ExecutionView,
        from_node: &str,
    ) -> Result<(Planner, Vec<ScheduledNode>), CoreError> {
        let mut planner = self.new_planner_for_view(current)?;
        planner.restore_with_variables(
            &StateKeys::status_map(&current.nodes),
            current.node_outputs(),
            (*current.variables).clone(),
        );
        let ready = planner.rerun_from_node(from_node)?;
        Ok((planner, ready))
    }

    pub async fn resume_from_breakpoint(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        from_node: &str,
        mode: BreakpointResumeMode,
        reason: String,
    ) -> Result<ExecutionView, CoreError> {
        self.rerun_internal(context, execution, from_node, Some(mode), reason)
            .await
    }

    pub(super) async fn rerun_internal(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        from_node: &str,
        breakpoint_mode: Option<BreakpointResumeMode>,
        _reason: String,
    ) -> Result<ExecutionView, CoreError> {
        let from_node = from_node.to_string();
        let transition_context = self.context_at_transition(context);
        let result = self
            .commit_with_lane(&transition_context, execution, |current| {
                let from_node = from_node.clone();
                async move {
                    if breakpoint_mode.is_some() {
                        Self::validate_debug_breakpoint(&current, &from_node)?;
                    }
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let (planner, ready) = match breakpoint_mode {
                        Some(BreakpointResumeMode::Prefix) => {
                            let mut planner = self.new_planner_for_view(&current)?;
                            planner.restore_with_variables(
                                &StateKeys::status_map(&current.nodes),
                                current.node_outputs(),
                                (*current.variables).clone(),
                            );
                            let ready = planner.rerun_from_prefix(
                                &from_node,
                                &Self::debug_prefix_nodes(&current, &from_node),
                            )?;
                            (planner, ready)
                        }
                        Some(BreakpointResumeMode::Node) | None => {
                            self.prepare_rerun(&current, &from_node)?
                        }
                    };
                    let next_generation = current.generation + 1;
                    let (jobs, pending) = self.jobs_for(
                        execution,
                        next_generation,
                        &planner,
                        &ready,
                        &current.metadata.namespace,
                        &current.metadata.environment,
                    )?;
                    let (statuses, _) = planner.snapshot();
                    let previous_statuses = StateKeys::status_map(&current.nodes);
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
                    next.state = StateKeys::state_map_preserving(&current.state, &statuses).into();
                    apply_node_statuses(&mut next, &statuses);
                    for (node_id, status) in &statuses {
                        let is_restarted =
                            matches!(status, NodeStatus::Pending | NodeStatus::Running)
                                && previous_statuses.get(node_id) != Some(status);
                        if !is_restarted {
                            continue;
                        }
                        if let Some(node) = next.nodes.get_mut(node_id) {
                            node.status = *status;
                            node.output = JsonMap::new().into();
                            node.held_output = None;
                            node.error.clear();
                            node.attempts = 0;
                            node.attempt_history.clear();
                            node.retry_deadline_at = None;
                            node.skip_reason = None;
                            node.repeat_state = None;
                            node.provenance = None;
                        }
                    }
                    next.state
                        .insert(STATE_CLAIMS.into(), Value::Object(JsonMap::new()));
                    put_subscriptions(&mut next.state, &subs);
                    next.status = WorkflowStatus::Running;
                    next.generation = next_generation;
                    next.pending_invocations = pending.clone();
                    next.finished_at = None;
                    next.termination_error = None;
                    next.control = Default::default();
                    next.revision = current.revision + 1;
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: "execution".into(),
                            field: "now".into(),
                        }
                    })?;
                    append_node_starts(
                        &mut next.timeline,
                        &ready,
                        now,
                        next_batch_index(&current.timeline),
                    );
                    next.timeline.push(TimelineEntry {
                        kind: EventKind::WorkflowRerun,
                        node_id: from_node,
                        at: now,
                        ..TimelineEntry::default()
                    });
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs,
                        write: WriteMode::Lifecycle,
                        state_mutation: None,
                        value: (
                            waits,
                            claims,
                            pending.into_iter().collect::<Vec<(String, String)>>(),
                        ),
                    }))
                }
            })
            .await?;
        if !result.committed {
            return Ok(result.snapshot);
        }
        let (waits, claims, ready_pending): (Vec<Value>, Vec<String>, Vec<(String, String)>) =
            result.value;
        let execution = result.snapshot.execution.clone();
        let execution_context = context.with_execution(&execution, "", &result.snapshot.metadata);
        for wait in waits {
            self.cancel_suspend(&execution_context, &wait).await?;
        }
        for invocation_id in claims {
            self.release_claim_id(&execution_context, &execution, &invocation_id)
                .await?;
        }
        for (node_id, invocation_id) in ready_pending {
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
            Some(&from_node),
            EventKind::WorkflowRerun,
            JsonMap::new(),
        )
        .await;
        Ok(result.snapshot)
    }

    pub async fn wake_wait(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        node_id: &str,
        reason: WakeReason,
        payload: JsonMap,
    ) -> Result<ExecutionView, CoreError> {
        let node_id = node_id.to_string();
        let transition_context = self.context_at_transition(context);
        let result = self
            .commit_with_lane(&transition_context, execution, |current| {
                let node_id = node_id.clone();
                let reason = reason.clone();
                let payload = payload.clone();
                async move {
                    if Self::debug_breakpoint_node(&current) == Some(node_id.as_str()) {
                        return Err(CoreError::InvalidCommand {
                            reason: "debug breakpoints require resume_from_breakpoint".into(),
                        });
                    }
                    let invocation_id = current
                        .pending_invocations
                        .get(&node_id)
                        .cloned()
                        .ok_or_else(|| CoreError::Message {
                            message: "node is not waiting".into(),
                        })?;
                    let statuses = StateKeys::status_map(&current.nodes);
                    if statuses.get(&node_id) != Some(&NodeStatus::Waiting) {
                        return Err(CoreError::Message {
                            message: "node is not waiting".into(),
                        });
                    }
                    let mut subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    if subs.active_for(&node_id).is_some_and(|entry| {
                        entry.requested_wake.is_some() && entry.invocation_id == invocation_id
                    }) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: invocation_id,
                        });
                    }
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: "execution".into(),
                            field: "now".into(),
                        }
                    })?;
                    let mut planner = self.new_planner_for_view(&current)?;
                    planner.restore_with_variables(
                        &StateKeys::status_map(&current.nodes),
                        current.node_outputs(),
                        (*current.variables).clone(),
                    );
                    let spec = planner
                        .nodes()
                        .iter()
                        .find(|node| node.spec.id == node_id)
                        .map(|node| node.spec.clone())
                        .ok_or_else(|| CoreError::Message {
                            message: "node not found".into(),
                        })?;
                    let job = Job {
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
                            reason: reason.clone(),
                            payload: WakePayload {
                                event_name: None,
                                correlation_digest: None,
                                event: payload.clone(),
                                promise_value: None,
                                promise_error: None,
                                ..WakePayload::default()
                            },
                        },
                    };
                    let paused = current.control.pause_requested;
                    subs.request_wake(
                        &node_id,
                        RequestedWake {
                            reason: reason.clone(),
                            payload: payload.clone(),
                        },
                        !paused,
                    );
                    let mut next = current.clone();
                    put_subscriptions(&mut next.state, &subs);
                    next.timeline.push(TimelineEntry {
                        kind: EventKind::WaitWakeRequested,
                        node_id,
                        at: now,
                        ..TimelineEntry::default()
                    });
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: if current.control.pause_requested {
                            Vec::new()
                        } else {
                            vec![job]
                        },
                        write: WriteMode::Lifecycle,
                        state_mutation: None,
                        value: invocation_id,
                    }))
                }
            })
            .await?;
        if !result.committed {
            return Ok(result.snapshot);
        }
        let invocation_id = result.value;
        let execution = result.snapshot.execution.clone();
        let event_context =
            context.with_execution(&execution, &invocation_id, &result.snapshot.metadata);
        self.emit_event_for_view(
            &event_context,
            &result.snapshot,
            Some(&node_id),
            EventKind::WaitWakeRequested,
            JsonMap::new(),
        )
        .await;
        Ok(result.snapshot)
    }
}

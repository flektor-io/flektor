//! Requeues repeat and retry work after a node attempt.

use crate::domain::context::{NodeContext, TransitionId};
use crate::domain::error::CoreError;
use crate::domain::node::SubscriptionState;
use crate::domain::state::{
    ExecutionView, Job, JobKind, NodeState, STATE_CLAIMS, STATE_SUBSCRIPTIONS, StateKeys,
    TimelineEntry,
};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{EventKind, NodeStatus, SuspensionCause, WorkflowStatus};
use crate::engine::core::{
    RuntimeJobExt, apply_node_statuses, clear_claim, next_batch_index,
    recorded_expression_function_results,
};
use crate::engine::{Engine, put_subscriptions};
use crate::kernel::{TxnMutation, TxnOutcome, WriteMode};
use serde_json::Value;

impl Engine {
    pub(super) async fn requeue_repeat_iteration(
        &self,
        context: &NodeContext,
        job: Job,
        _claimed: ExecutionView,
    ) -> Result<(), CoreError> {
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job.clone();
                async move {
                    if !job.is_current_in(&current) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: None::<Value>,
                        });
                    }
                    let Some(repeat_state) = current.repeat_state(&job.node.id).cloned() else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: None::<Value>,
                        });
                    };
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let transition_now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let statuses = StateKeys::status_map(&current.nodes);
                    if statuses.get(job.node.id.as_ref()) != Some(&NodeStatus::Waiting) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: None::<Value>,
                        });
                    }
                    let mut next_statuses = statuses;
                    next_statuses.insert(job.node.id.to_string(), NodeStatus::Running);
                    let mut next = current.clone();
                    next.metadata.now = Some(transition_now);
                    next.state =
                        StateKeys::state_map_preserving(&current.state, &next_statuses).into();
                    apply_node_statuses(&mut next, &next_statuses);
                    next.state.insert(
                        STATE_CLAIMS.into(),
                        clear_claim(current.state.get(STATE_CLAIMS), &job.invocation_id),
                    );
                    let mut subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    let registration = subs
                        .active_for(&job.node.id)
                        .map(|entry| entry.registration.clone());
                    subs.settle(&job.node.id, SubscriptionState::Resolved);
                    put_subscriptions(&mut next.state, &subs);
                    let at = transition_now;
                    next.timeline_mut().push(TimelineEntry {
                        kind: EventKind::WaitWoken,
                        node_id: job.node.id.to_string(),
                        at,
                        cause: Some(SuspensionCause::AwaitingRepeat {
                            node: job.node.id.to_string(),
                            iteration: repeat_state.iteration,
                            next_at: repeat_state.next_at,
                        }),
                        ..TimelineEntry::default()
                    });
                    next.timeline_mut().push(TimelineEntry {
                        kind: EventKind::NodeStarted,
                        node_id: job.node.id.to_string(),
                        at,
                        scheduling_batch_index: next_batch_index(&current.timeline),
                        ..TimelineEntry::default()
                    });
                    next.nodes_mut()
                        .entry(job.node.id.to_string())
                        .and_modify(|node| {
                            node.status = NodeStatus::Running;
                        })
                        .or_insert_with(|| NodeState {
                            name: job.node.id.to_string(),
                            status: NodeStatus::Running,
                            repeat_state: Some(repeat_state),
                            started_at: at,
                            finished_at: at,
                            ..NodeState::default()
                        });
                    next.status = WorkflowStatus::Running;
                    next.revision = current.revision + 1;
                    let run_job = Job {
                        kind: JobKind::Run,
                        definition_hash: current.definition_hash.clone(),
                        transition_id: TransitionId::new(ExecutionView::transition_id(
                            &current.execution.execution_id,
                            current.generation,
                            &job.invocation_id,
                            "repeat",
                        ))?,
                        ..job
                    };
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: vec![run_job],
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: registration,
                    }))
                }
            })
            .await?;
        if !result.committed {
            self.release_job_claim(context, &job).await?;
            return Ok(());
        }
        if let Some(registration) = result.value {
            self.cancel_suspend(context, &registration).await?;
        }
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::WaitWoken,
            JsonMap::new(),
        )
        .await;
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::NodeStarted,
            JsonMap::new(),
        )
        .await;
        self.release_job_claim(context, &job).await
    }

    pub(super) async fn requeue_retry(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        self.requeue_retry_with_attempt_reset(context, job, false)
            .await
    }

    pub(super) async fn requeue_workflow_call_poll(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        self.requeue_retry_with_attempt_reset(context, job, true)
            .await
    }

    async fn requeue_retry_with_attempt_reset(
        &self,
        context: &NodeContext,
        job: Job,
        reset_attempt: bool,
    ) -> Result<(), CoreError> {
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job.clone();
                async move {
                    if !job.is_current_in(&current) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: None::<Value>,
                        });
                    }
                    let current = self
                        .materialize_owned_view_outputs(context, current)
                        .await?;
                    let transition_now = context.now();
                    let statuses = StateKeys::status_map(&current.nodes);
                    if statuses.get(job.node.id.as_ref()) != Some(&NodeStatus::Waiting) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: None::<Value>,
                        });
                    }
                    let mut next_statuses = statuses;
                    next_statuses.insert(job.node.id.to_string(), NodeStatus::Running);
                    let mut next = current.clone();
                    next.metadata.now = Some(transition_now);
                    next.state =
                        StateKeys::state_map_preserving(&current.state, &next_statuses).into();
                    apply_node_statuses(&mut next, &next_statuses);
                    next.state.insert(
                        STATE_CLAIMS.into(),
                        clear_claim(current.state.get(STATE_CLAIMS), &job.invocation_id),
                    );
                    let mut subs = StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    let registration = subs
                        .active_for(&job.node.id)
                        .map(|entry| entry.registration.clone());
                    subs.settle(&job.node.id, SubscriptionState::Resolved);
                    put_subscriptions(&mut next.state, &subs);
                    next.timeline_mut().push(TimelineEntry {
                        kind: EventKind::WaitWoken,
                        node_id: job.node.id.to_string(),
                        at: transition_now,
                        cause: None,
                        ..TimelineEntry::default()
                    });
                    let expression_function_results =
                        recorded_expression_function_results(&current.timeline, &job.node.id);
                    next.timeline_mut().push(TimelineEntry {
                        kind: EventKind::NodeStarted,
                        node_id: job.node.id.to_string(),
                        at: transition_now,
                        scheduling_batch_index: next_batch_index(&current.timeline),
                        expression_function_results,
                        ..TimelineEntry::default()
                    });
                    if let Some(node) = next.nodes_mut().get_mut(job.node.id.as_ref()) {
                        node.status = NodeStatus::Running;
                        node.finished_at = transition_now;
                        if reset_attempt {
                            node.attempts = 0;
                            node.attempt_history.clear();
                            node.retry_deadline_at = None;
                            node.error.clear();
                        }
                    }
                    next.status = WorkflowStatus::Running;
                    next.revision = current.revision + 1;
                    let run_job = Job {
                        kind: JobKind::Run,
                        namespace: current.metadata.namespace.clone(),
                        environment: current.metadata.environment.clone(),
                        generation: current.generation,
                        definition_hash: current.definition_hash.clone(),
                        transition_id: TransitionId::new(ExecutionView::transition_id(
                            &current.execution.execution_id,
                            current.generation,
                            &job.invocation_id,
                            if reset_attempt {
                                "workflow_call_poll"
                            } else {
                                "retry"
                            },
                        ))?,
                        ..job
                    };
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: vec![run_job],
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: registration,
                    }))
                }
            })
            .await?;
        if !result.committed {
            self.release_job_claim(context, &job).await?;
            return Ok(());
        }
        if let Some(registration) = result.value {
            self.cancel_suspend(context, &registration).await?;
        }
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::WaitWoken,
            JsonMap::new(),
        )
        .await;
        self.emit_event_for_view(
            context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::NodeStarted,
            JsonMap::new(),
        )
        .await;
        self.release_job_claim(context, &job).await
    }
}

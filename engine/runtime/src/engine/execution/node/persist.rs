//! Persists outcomes and suspension transitions produced by node execution.

use crate::application::plan::{Planner, RepeatDecision};
use crate::contracts::platform::MonotonicInstant;
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, ErrorCode, NodeFailure};
use crate::domain::node::{NodeDefinition, OnRepeatLimit, RunOutcome, SuspendRequest};
use crate::domain::state::{ExecutionView, ExpressionFunctionMemoEntry, Job, TimelineEntry};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{EventKind, NodeStatus};
use crate::engine::boxed::boxed;
use crate::engine::completion::CompletionInput;
use crate::engine::core::{RuntimeJobExt, RuntimeTimelineExt};
use crate::engine::execution::node::{
    RepeatSuspendInput, RunAttempt, RunJob, RunPayload, repeat_limit_failure_behavior,
    run_outcome_parts,
};
use crate::engine::suspension::{PersistSuspendInput, suspension_limit_ms};
use crate::engine::{Engine, TxnMutation, TxnOutcome, WriteMode};
use crate::execute::retry::{AttemptResult, FailureResolution};
use crate::telemetry::Metrics;
use futures::future::BoxFuture;
use std::time::Duration;

impl Engine {
    pub(super) async fn persist_expression_function_results(
        &self,
        context: &NodeContext,
        job: &Job,
        results: &[ExpressionFunctionMemoEntry],
    ) -> Result<(), CoreError> {
        if results.is_empty() {
            return Ok(());
        }
        let results = results.to_vec();
        let limit = self.ports.limits.retained_payload_bytes;
        let timeline_entry_limit = self.ports.limits.timeline_entry_bytes;
        let txn = self
            .commit_with_lane(context, &job.execution, |current| {
                let results = results.clone();
                let job = job.clone();
                async move {
                    if !job.is_current_in(&current)
                        || current
                            .nodes
                            .get(job.node.id.as_ref())
                            .is_none_or(|node| node.status != NodeStatus::Running)
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: false,
                        });
                    }
                    let node_id = job.node.id.as_ref();
                    let Some(started_at) = current
                        .timeline
                        .iter()
                        .rev()
                        .find(|entry| {
                            entry.kind == EventKind::NodeStarted && entry.node_id == node_id
                        })
                        .map(|entry| entry.at)
                    else {
                        return Err(CoreError::Message {
                            message: "FLEKTOR.EXPR.FUNCTION_REPLAY_DIVERGED".into(),
                        });
                    };
                    let recorded = current
                        .timeline
                        .recorded_expression_function_results(node_id);
                    if !recorded.is_empty() {
                        if recorded == results {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: true,
                            });
                        }
                        return Err(CoreError::ExecutionConflict);
                    }
                    let entry = TimelineEntry {
                        kind: EventKind::ExpressionFunctionResultsRecorded,
                        node_id: node_id.to_owned(),
                        at: started_at,
                        expression_function_results: results,
                        ..TimelineEntry::default()
                    };
                    let entry_bytes =
                        serde_json::to_vec(&entry).map_or(usize::MAX, |bytes| bytes.len());
                    if entry_bytes > timeline_entry_limit {
                        return Err(CoreError::Message {
                            message: "FLEKTOR.EXPR.FUNCTION_JOURNAL_LIMIT_EXCEEDED".into(),
                        });
                    }
                    let memo_bytes = current
                        .timeline
                        .iter()
                        .chain([&entry])
                        .map(|entry| {
                            serde_json::to_vec(&entry.expression_function_results)
                                .map_or(usize::MAX, |bytes| bytes.len())
                        })
                        .fold(0usize, usize::saturating_add);
                    if limit.is_some_and(|limit| memo_bytes > limit) {
                        return Err(CoreError::Message {
                            message: "FLEKTOR.EXPR.FUNCTION_JOURNAL_LIMIT_EXCEEDED".into(),
                        });
                    }
                    let mut next = current.clone();
                    next.timeline_mut().push(entry);
                    next.revision = current.revision.saturating_add(1);
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::CompareAndSwap,
                        state_mutation: None,
                        value: true,
                    }))
                }
            })
            .await?;
        if !txn.value {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(())
    }

    pub(super) async fn persist_run_outcome(
        &self,
        run_job: RunJob<'_>,
        node: &NodeDefinition,
        planner: &Planner,
        claimed: &ExecutionView,
        outcome: RunOutcome,
        run_attempt: RunAttempt<'_>,
    ) -> Result<(), CoreError> {
        let RunAttempt {
            run_err,
            attempt,
            expression_function_results,
        } = run_attempt;
        if attempt.debug_suspension && run_err.is_some() {
            return self
                .persist_debug_suspend(run_job.context, run_job.job, &attempt)
                .await;
        }
        match outcome {
            RunOutcome::Suspend(request @ SuspendRequest::Retry { .. }) if run_err.is_none() => {
                self.persist_retry_suspend(run_job.context, run_job.job, request, &attempt)
                    .await
            }
            RunOutcome::Suspend(request) if run_err.is_none() => {
                let limit_ms = suspension_limit_ms(node, &request);
                self.persist_suspend_with_span(
                    run_job.context,
                    run_job.job,
                    request,
                    limit_ms,
                    &attempt,
                    RunPayload {
                        output: JsonMap::new(),
                        variables: Default::default(),
                        extension_state: Default::default(),
                        expression_function_results: Vec::new(),
                        state_mutation: None,
                    },
                )
                .await
            }
            RunOutcome::Control(request) if run_err.is_none() => {
                self.persist_control_start(run_job.context, run_job.job, request)
                    .await
            }
            RunOutcome::Control(_) => Err(CoreError::InvalidCommand {
                reason: "durable control outcome cannot be committed after a failed attempt".into(),
            }),
            RunOutcome::SuspendWithExtensionState {
                request,
                state_patch,
            } if run_err.is_none() => {
                let limit_ms = suspension_limit_ms(node, &request);
                self.persist_suspend_with_span(
                    run_job.context,
                    run_job.job,
                    request,
                    limit_ms,
                    &attempt,
                    RunPayload {
                        output: JsonMap::new(),
                        variables: Default::default(),
                        extension_state: state_patch,
                        expression_function_results: Vec::new(),
                        state_mutation: None,
                    },
                )
                .await
            }
            RunOutcome::ContinueAsNew(_) => Err(CoreError::InvalidCommand {
                reason: "continue_as_new could not be committed because the node failed".into(),
            }),
            RunOutcome::Suspend(_)
            | RunOutcome::SuspendWithExtensionState { .. }
            | RunOutcome::Complete(_)
            | RunOutcome::CompleteWithState { .. } => {
                self.persist_ordinary_completion(
                    run_job,
                    node,
                    planner,
                    claimed,
                    outcome,
                    RunAttempt {
                        run_err,
                        attempt,
                        expression_function_results,
                    },
                )?
                .await
            }
        }
    }

    pub(super) async fn persist_suspend_with_span(
        &self,
        node_context: &NodeContext,
        job: &Job,
        request: SuspendRequest,
        timeout_ms: i32,
        attempt: &AttemptResult,
        payload: RunPayload,
    ) -> Result<(), CoreError> {
        let persist = self.persist_suspend(PersistSuspendInput {
            context: node_context,
            job,
            request,
            timeout_ms,
            extension_state: payload.extension_state,
            output: payload.output,
            variables: payload.variables,
            state_mutation: payload.state_mutation,
            attempt: attempt.history.last(),
        });
        persist.await
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Keep the borrowed RunJob context together in the returned async future"
    )]
    pub(super) fn persist_ordinary_completion<'a>(
        &'a self,
        run_job: RunJob<'a>,
        node: &'a NodeDefinition,
        planner: &'a Planner,
        claimed: &'a ExecutionView,
        outcome: RunOutcome,
        run_attempt: RunAttempt<'a>,
    ) -> Result<BoxFuture<'a, Result<(), CoreError>>, CoreError> {
        let RunAttempt {
            run_err,
            attempt,
            expression_function_results,
        } = run_attempt;
        let mut payload = run_outcome_parts(outcome);
        payload.expression_function_results = expression_function_results;
        let decision = if run_err.is_none() {
            let repeat_started = MonotonicInstant::now();
            let decision = planner.evaluate_repeat(
                node,
                &payload.output,
                claimed
                    .repeat_state(&node.id)
                    .map(|state| state.iteration)
                    .unwrap_or_default(),
            )?;
            Metrics::repeat_eval_observed(repeat_started.elapsed());
            Some(decision)
        } else {
            None
        };
        // Each branch has its own future, so the frame of one does not keep room for the others.
        Ok(match decision {
            Some(RepeatDecision::Repeat {
                iteration,
                interval_ms,
            }) => boxed(|| async move {
                self.persist_repeat_suspend(RepeatSuspendInput {
                    node_context: run_job.context,
                    job: run_job.job,
                    node,
                    payload,
                    iteration,
                    interval_ms,
                    attempt: &attempt,
                })
                .await
            }),
            Some(RepeatDecision::Limit(on_limit)) => boxed(|| async move {
                self.persist_repeat_limit(run_job.context, run_job.job, payload, on_limit, &attempt)
                    .await
            }),
            Some(RepeatDecision::Stop) | None => boxed(|| async move {
                self.persist_complete(completion_input(
                    run_job.context,
                    run_job.job,
                    payload,
                    run_err,
                    &attempt,
                    attempt.failure.as_ref(),
                ))
                .await
            }),
        })
    }

    pub(super) async fn persist_repeat_suspend(
        &self,
        input: RepeatSuspendInput<'_>,
    ) -> Result<(), CoreError> {
        let RepeatSuspendInput {
            node_context,
            job,
            node,
            payload,
            iteration,
            interval_ms,
            attempt,
        } = input;
        let duration = Duration::from_millis(interval_ms);
        let next_at = node_context.now()
            + chrono::Duration::from_std(duration)
                .unwrap_or_else(|_| chrono::Duration::milliseconds(interval_ms as i64));
        boxed(|| {
            self.persist_suspend(PersistSuspendInput {
                context: node_context,
                job,
                request: SuspendRequest::Repeat {
                    duration,
                    iteration,
                    next_at,
                },
                timeout_ms: node.effective_timeout_ms(),
                extension_state: payload.extension_state,
                output: payload.output,
                variables: payload.variables,
                state_mutation: payload.state_mutation,
                attempt: attempt.history.last(),
            })
        })
        .await
    }

    pub(super) async fn persist_repeat_limit(
        &self,
        node_context: &NodeContext,
        job: &Job,
        payload: RunPayload,
        on_limit: OnRepeatLimit,
        attempt: &AttemptResult,
    ) -> Result<(), CoreError> {
        match on_limit {
            OnRepeatLimit::Complete => {
                self.persist_attempt_complete(node_context, job, payload, None, attempt)
                    .await
            }
            OnRepeatLimit::Fail | OnRepeatLimit::Pause => {
                let behavior = repeat_limit_failure_behavior(on_limit);
                let failure = NodeFailure::new(
                    ErrorCode::RepeatLimitExhausted,
                    "repeat limit exhausted before the condition was satisfied",
                    behavior.clone(),
                );
                let resolution = FailureResolution {
                    failure,
                    requested: behavior.clone(),
                    applied: behavior,
                };
                self.persist_attempt_complete_with_failure(
                    node_context,
                    job,
                    payload,
                    Some("repeat limit exhausted"),
                    attempt,
                    Some(&resolution),
                )
                .await
            }
        }
    }

    pub(super) async fn persist_attempt_complete(
        &self,
        node_context: &NodeContext,
        job: &Job,
        payload: RunPayload,
        run_err: Option<&str>,
        attempt: &AttemptResult,
    ) -> Result<(), CoreError> {
        self.persist_attempt_complete_with_failure(
            node_context,
            job,
            payload,
            run_err,
            attempt,
            attempt.failure.as_ref(),
        )
        .await
    }

    pub(super) async fn persist_attempt_complete_with_failure(
        &self,
        node_context: &NodeContext,
        job: &Job,
        payload: RunPayload,
        run_err: Option<&str>,
        attempt: &AttemptResult,
        failure: Option<&FailureResolution>,
    ) -> Result<(), CoreError> {
        boxed(|| {
            self.persist_complete(completion_input(
                node_context,
                job,
                payload,
                run_err,
                attempt,
                failure,
            ))
        })
        .await
    }
}

fn completion_input<'a>(
    context: &'a NodeContext,
    job: &'a Job,
    payload: RunPayload,
    run_err: Option<&'a str>,
    attempt: &'a AttemptResult,
    failure: Option<&'a FailureResolution>,
) -> CompletionInput<'a> {
    let finished_at = attempt
        .finished_at
        .or_else(|| attempt.history.last().map(|record| record.at))
        .unwrap_or_else(|| context.now());
    CompletionInput {
        context,
        job,
        output: payload.output,
        variables: payload.variables,
        extension_state: payload.extension_state,
        expression_function_results: payload.expression_function_results,
        state_mutation: payload.state_mutation,
        run_err,
        attempts: attempt.attempt,
        max_attempts: attempt.max_attempts,
        attempt_history: &attempt.history,
        failure,
        finished_at,
        skip_reason: None,
    }
}

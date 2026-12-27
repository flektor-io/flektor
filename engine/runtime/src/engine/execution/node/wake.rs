//! Applies durable wake events to suspended node executions.

use crate::application::plan::{NodeCompletion, ScheduledNode, TransitionInput, TransitionKernel};
use crate::contracts::ports::ExpressionFunctionConnectorKey;
use crate::domain::context::{ExecutionContext, NodeContext, TransitionId};
use crate::domain::error::{CoreError, ErrorCode};
use crate::domain::expressions::DEFAULT_MAX_FUNCTION_ROUNDS;
use crate::domain::node::{Operation, SubscriptionState, Subscriptions, WakeReason};
use crate::domain::state::{
    CancelPolicy, ControlFailure, ExecutionView, ExpirePolicy, ExtensionWakePayload, Job, JobKind,
    NodeState, NodeStatesExt, RejectPolicy, STATE_CLAIMS, SagaOp, SagaStack, StateMapExt,
    TimelineEntry, WakePayload,
};
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::{EventKind, NodeStatus, SkipReason, WorkflowStatus};
use crate::engine::claims::HookJobBase;
use crate::engine::control::control_wake_for;
use crate::engine::core::{RuntimeJobExt, RuntimeTimelineExt, RuntimeViewExt};
use crate::engine::execution::node::{
    WakeCommitValue, WakeTransitionInput, append_control_failures, append_wake_failure,
    event_wake_matches, human_task_event_kind, normalize_timer_wake_reason, post_gate_config,
    release_held_output, wake_error, wake_output,
};
use crate::engine::transition::{advance_saga, enqueue_compensation_jobs};
use crate::engine::{Arc, CompiledRedaction, Engine, put_subscriptions};
use crate::engine_api::WorkflowOwnerKey;
use crate::execute::FunctionMemoResolver;
use crate::kernel::{TxnMutation, TxnOutcome, WriteMode};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

struct PreparedWakeTransition<'a> {
    current: ExecutionView,
    job: &'a Job,
    output: JsonMap,
    run_err: Option<String>,
    error_code: ErrorCode,
    control_failures: Vec<ControlFailure>,
    human_task_event: Option<EventKind>,
    function_resolver: Option<Arc<FunctionMemoResolver>>,
    skip: bool,
    timed_out: bool,
    finished_at: DateTime<Utc>,
}

enum PostGateRejection {
    Skip { step: String },
    Compensate { step: String },
}

struct WakeTransitionPlan {
    current: ExecutionView,
    output: JsonMap,
    run_err: Option<String>,
    error_code: ErrorCode,
    control_failures: Vec<ControlFailure>,
    human_task_event: Option<EventKind>,
    timed_out: bool,
    finished_at: DateTime<Utc>,
    rejection: Option<PostGateRejection>,
    timeline_delta: Vec<TimelineEntry>,
    node_status: NodeStatus,
    ready: Vec<ScheduledNode>,
    statuses: HashMap<String, NodeStatus>,
    saga_stack: SagaStack,
    status: WorkflowStatus,
    new_jobs: Vec<Job>,
    ready_pending: BTreeMap<String, String>,
    pending: BTreeMap<String, String>,
    subscriptions: Subscriptions,
    settled: Option<Value>,
    skip_reason: Option<SkipReason>,
}

fn apply_post_gate(
    current: &mut ExecutionView,
    job: &Job,
    output: &JsonMap,
    run_err: &mut Option<String>,
    timed_out: bool,
) -> Result<Option<PostGateRejection>, CoreError> {
    let post_gate = post_gate_config(&job.node_spec(current));
    let mut rejection = None;
    if let Some(config) = post_gate {
        match output.get("state").and_then(Value::as_str) {
            Some("completed") | Some("succeeded") => {
                release_held_output(current, &config.step)?;
            }
            Some("rejected") => match config.on_reject {
                RejectPolicy::Compensate => {
                    release_held_output(current, &config.step)?;
                    rejection = Some(PostGateRejection::Compensate { step: config.step });
                }
                RejectPolicy::Skip => {
                    let node = current.nodes_mut().get_mut(&config.step).ok_or_else(|| {
                        CoreError::InvalidCommand {
                            reason: format!("held post-gate step {:?} is missing", config.step),
                        }
                    })?;
                    node.held_output = None;
                    node.output = JsonMap::new().into();
                    rejection = Some(PostGateRejection::Skip { step: config.step });
                }
            },
            Some("expired") if !timed_out && config.on_expire == ExpirePolicy::Fail => {
                *run_err = Some("post human task expired".into());
            }
            Some("cancelled") if config.on_cancel == CancelPolicy::Fail => {
                *run_err = Some("post human task was cancelled".into());
            }
            _ => {}
        }
    }
    Ok(rejection)
}

impl Engine {
    pub(crate) async fn handle_wake(
        &self,
        context: &NodeContext,
        job: Job,
        reason: WakeReason,
        payload: WakePayload,
    ) -> Result<(), CoreError> {
        let reason = normalize_timer_wake_reason(reason, &payload);
        let claim_metadata = ExecutionContext {
            execution: job.execution.clone(),
            invocation_id: job.invocation_id.to_string(),
            namespace: job.namespace.clone(),
            environment: job.environment.clone(),
            ..Default::default()
        };
        let claim_context =
            context.with_execution(&job.execution, &job.invocation_id, &claim_metadata);
        let Some(claimed) = self.claim(&claim_context, &job).await? else {
            return Ok(());
        };
        if claimed.control.pause_requested
            || matches!(
                claimed.status,
                WorkflowStatus::Paused | WorkflowStatus::Pausing
            )
        {
            self.release_claim(context, &claimed, &job.invocation_id)
                .await?;
            self.wake_wait(
                context,
                &job.execution,
                &job.node.id,
                reason,
                payload.event.clone(),
            )
            .await?;
            return Ok(());
        }
        let mut wake_metadata = claimed.metadata.clone();
        wake_metadata.now = Some(self.clock.now());
        let wake_context =
            context.with_execution(&job.execution, &job.invocation_id, &wake_metadata);
        if let Some(program) = claimed
            .program
            .as_ref()
            .filter(|program| program.owner_key != WorkflowOwnerKey::GRAPH)
        {
            let owner_key = program.owner_key.clone();
            let extension_version = wake_metadata.version.parse::<Version>().map_err(|error| {
                CoreError::PolicyRejected {
                    reason: error.to_string(),
                }
            })?;
            let payload_value =
                serde_json::to_value(&payload).map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
            let extension_payload = ExtensionWakePayload {
                signal_topic: serde_json::to_value(&reason)
                    .ok()
                    .and_then(|value| value.as_str().map(str::to_owned))
                    .unwrap_or_else(|| "wake".into()),
                correlation_digest: payload.correlation_digest.clone().unwrap_or_default(),
                payload: payload_value.as_object().cloned().unwrap_or_default(),
            };
            return self
                .requeue_workflow_extension_wake(
                    &wake_context,
                    job,
                    claimed,
                    owner_key,
                    extension_version,
                    reason,
                    extension_payload,
                )
                .await;
        }
        if reason == WakeReason::Timer
            && payload
                .event
                .get("workflowCallPoll")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        {
            return self.requeue_workflow_call_poll(&wake_context, job).await;
        }
        if reason == WakeReason::Timer
            && payload
                .event
                .get("retry")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        {
            return self.requeue_retry(&wake_context, job).await;
        }
        if reason == WakeReason::Event && !event_wake_matches(&job, &payload)? {
            self.release_claim(context, &claimed, &job.invocation_id)
                .await?;
            return Ok(());
        }
        if let Some(control_id) = payload
            .stream_delivery
            .as_ref()
            .map(|delivery| delivery.control_id.as_str())
            .or_else(|| payload.event.get("streamControlId").and_then(Value::as_str))
        {
            return self
                .handle_stream_wake(&wake_context, job, &claimed, control_id, &payload)
                .await;
        }
        if let Some(control_wake) = control_wake_for(&job, &payload) {
            return self
                .handle_control_wake(&wake_context, job, control_wake)
                .await;
        }
        if reason == WakeReason::Repeat {
            return self
                .requeue_repeat_iteration(&wake_context, job, claimed)
                .await;
        }
        if reason == WakeReason::Lock {
            return self.requeue_lock_wake(&wake_context, job).await;
        }

        self.apply_node_wake(&wake_context, job, reason, payload, claimed)
            .await
    }

    pub(super) async fn apply_node_wake(
        &self,
        wake_context: &NodeContext,
        job: Job,
        reason: WakeReason,
        payload: WakePayload,
        claimed: ExecutionView,
    ) -> Result<(), CoreError> {
        let human_task_expired = job.node.operation == Operation::HumanTask
            && reason == WakeReason::HumanTask
            && payload.event.get("state").and_then(Value::as_str) == Some("expired");
        let timed_out = human_task_expired
            || (reason == WakeReason::Timeout
                && matches!(
                    job.node.operation,
                    Operation::WaitEvent
                        | Operation::WaitCallback
                        | Operation::HumanTask
                        | Operation::Promise
                ));
        let output = if timed_out && job.node.operation == Operation::WaitEvent {
            JsonMap::from_iter([
                ("matched".into(), Value::Bool(false)),
                ("reason".into(), Value::String("timeout".into())),
                ("timedOut".into(), Value::Bool(true)),
            ])
        } else if timed_out {
            let mut output = wake_output(&reason, &payload);
            output.insert("timedOut".into(), Value::Bool(true));
            output
        } else {
            wake_output(&reason, &payload)
        };
        let output = CompiledRedaction::for_view(&claimed)
            .redact(&Value::Object(output))
            .as_object()
            .cloned()
            .unwrap_or_default();
        let human_task_event = human_task_event_kind(&reason, &output);
        let node_timeout = reason == WakeReason::Timeout && !timed_out;
        let run_err = (!timed_out)
            .then(|| wake_error(&reason, &payload))
            .flatten();
        let control_failures = payload.control_failures.clone();
        let expression_function_port = self
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .ok();
        let function_resolver = Arc::new(FunctionMemoResolver::new(
            Arc::clone(&self.planner.function_resolver),
            claimed.definition.functions.clone(),
            expression_function_port,
            &[],
            false,
        ));

        let job_for_update = job.clone();
        let output_for_update = output.clone();
        let run_err_for_update = run_err.clone();
        let materialize_context = wake_context.clone();
        let mut resolution_round = 0;
        let result = loop {
            let function_resolver = Arc::clone(&function_resolver);
            let attempted = self
                .commit_with_lane(wake_context, &job.execution, |current| {
                    let job = job_for_update.clone();
                    let output = output_for_update.clone();
                    let run_err = run_err_for_update.clone();
                    let control_failures = control_failures.clone();
                    let materialize_context = materialize_context.clone();
                    let function_resolver = Arc::clone(&function_resolver);
                    async move {
                        self.build_wake_transition(WakeTransitionInput {
                            materialize_context: &materialize_context,
                            current,
                            job: &job,
                            output,
                            run_err,
                            error_code: if node_timeout {
                                ErrorCode::NodeTimeout
                            } else {
                                ErrorCode::NodeFailed
                            },
                            control_failures,
                            human_task_event,
                            function_resolver: Some(function_resolver),
                            skip: false,
                            timed_out,
                        })
                        .await
                    }
                })
                .await;
            match attempted {
                Ok(result) => break result,
                Err(error) => {
                    let calls = function_resolver.pending_calls();
                    if calls.is_empty() {
                        return Err(error);
                    }
                    if resolution_round == DEFAULT_MAX_FUNCTION_ROUNDS {
                        return Err(CoreError::Message {
                            message: "FLEKTOR.EXPR.FUNCTION_ROUNDS_EXCEEDED".into(),
                        });
                    }
                    function_resolver
                        .resolve_pending(wake_context, &calls)
                        .await?;
                    resolution_round += 1;
                }
            }
        };
        self.finish_wake(wake_context, &job, result).await
    }

    pub(super) async fn build_wake_transition(
        &self,
        input: WakeTransitionInput<'_>,
    ) -> Result<TxnOutcome<WakeCommitValue>, CoreError> {
        let WakeTransitionInput {
            materialize_context,
            current,
            job,
            output,
            run_err,
            error_code,
            control_failures,
            human_task_event,
            function_resolver,
            skip,
            timed_out,
        } = input;
        let plan = CompiledRedaction::for_view(&current);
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
        if !job.is_current_in(&current) {
            return Ok(TxnOutcome::Noop {
                snapshot: Box::new(current),
                value: (None, Vec::<(String, String)>::new(), false),
            });
        }
        let current = self
            .materialize_owned_view_outputs(materialize_context, current)
            .await?;
        let finished_at =
            current
                .metadata
                .now
                .ok_or_else(|| CoreError::MissingTransitionTimestamp {
                    node: job.node.id.to_string(),
                    field: "now".into(),
                })?;
        let prepared = PreparedWakeTransition {
            current,
            job,
            output,
            run_err,
            error_code,
            control_failures,
            human_task_event,
            function_resolver,
            skip,
            timed_out,
            finished_at,
        };
        let plan = self.plan_wake_transition(prepared)?;
        let hook = HookJobBase::of(&plan.current);
        let transitions = plan.timeline_delta.clone();
        let mut mutation = Self::finish_wake_transition(plan, job);
        if mutation
            .snapshot
            .store_unstarted_failures(&job.node.id, &transitions)
        {
            let status = mutation.snapshot.status;
            let (status, jobs) = self.finalize_terminal_state(
                &hook.scope(),
                &mut mutation.snapshot,
                status,
                None,
                finished_at,
            )?;
            mutation.snapshot.status = status;
            mutation.jobs.extend(jobs);
        }
        Ok(TxnOutcome::commit(mutation))
    }

    fn plan_wake_transition(
        &self,
        prepared: PreparedWakeTransition<'_>,
    ) -> Result<WakeTransitionPlan, CoreError> {
        let PreparedWakeTransition {
            mut current,
            job,
            output,
            mut run_err,
            error_code,
            control_failures,
            human_task_event,
            function_resolver,
            skip,
            timed_out,
            finished_at,
        } = prepared;
        let rejection = apply_post_gate(&mut current, job, &output, &mut run_err, timed_out)?;
        let mut current_planner = self.new_planner_for_view(&current)?;
        if let Some(function_resolver) = &function_resolver {
            current_planner.set_function_resolver(function_resolver.clone());
        }
        current_planner.restore_sharing_outputs(&current.nodes, (*current.variables).clone());
        if let Some(PostGateRejection::Skip { step }) = &rejection {
            current_planner.skip_succeeded(step, SkipReason::PostApprovalRejected)?;
        }
        let mut kernel = TransitionKernel::new(current_planner)
            .with_changed_outputs_only()
            .without_statuses();
        let completion = NodeCompletion {
            node_id: job.node.id.to_string(),
            output: output.clone(),
            error: run_err.clone(),
            scheduling_batch_index: current.node_batch_index(&job.node.id),
            matched_trigger_rule_index: current.node_trigger_rule_index(&job.node.id),
            matched_trigger: current.node_trigger(&job.node.id),
            finished_at,
            variables: Default::default(),
        };
        let mut transition = if skip {
            kernel.apply_waiting_skip(
                TransitionInput::at_completion(completion),
                SkipReason::Timeout,
            )?
        } else {
            kernel.apply_waiting(TransitionInput::at_completion(completion))?
        };
        if let Some(function_resolver) = &function_resolver {
            if !function_resolver.pending_calls().is_empty() {
                return Err(CoreError::Message {
                    message: "FLEKTOR.EXPR.FUNCTION_PENDING".into(),
                });
            }
            let results = function_resolver.recorded_results();
            if !results.is_empty()
                && let Some(entry) = transition.timeline_delta.iter_mut().rev().find(|entry| {
                    entry.kind == EventKind::NodeFinished && entry.node_id == job.node.id.as_ref()
                })
            {
                entry.expression_function_results = results;
            }
        }
        let mut ready = transition.ready;
        let mut saga_stack = current.state.saga_stack();
        if let Some(PostGateRejection::Skip { step }) = &rejection {
            saga_stack.discard(step);
        }
        let mut status = transition.terminal_status;
        if let Some(PostGateRejection::Compensate { step }) = &rejection {
            let compensator = kernel
                .planner_mut()
                .schedule_compensation(step)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: format!("post-gate step {:?} has no compensation scope", step),
                })?;
            let downstream_ready = ready.clone();
            kernel
                .planner_mut()
                .reset_running_to_pending(&downstream_ready);
            ready.clear();
            ready.push(compensator);
            saga_stack.apply(
                &[SagaOp::MarkCompensating { node: step.clone() }],
                finished_at,
            );
            status = WorkflowStatus::Compensating;
        }
        let mut compensating = None;
        if rejection.is_none()
            && transition
                .timeline_delta
                .iter()
                .any(|entry| entry.failure.is_some() && entry.node_id != job.node.id.as_ref())
        {
            (status, compensating) = advance_saga(
                &mut saga_stack,
                &mut kernel,
                &mut ready,
                status,
                transition.blocked_by_failure,
                false,
                finished_at,
            );
        }
        let statuses = kernel.planner().statuses();
        let (mut new_jobs, ready_pending) = self.jobs_for(
            &current.execution,
            current.generation,
            kernel.planner(),
            &ready,
            &current.metadata.namespace,
            &current.metadata.environment,
        )?;
        if let Some(PostGateRejection::Compensate { step }) = &rejection {
            enqueue_compensation_jobs(
                &mut new_jobs,
                Some(step),
                &current.execution.execution_id,
                step,
            );
        }
        enqueue_compensation_jobs(
            &mut new_jobs,
            compensating.as_deref(),
            &current.execution.execution_id,
            compensating.as_deref().unwrap_or_default(),
        );
        let mut pending = current.pending_invocations.clone();
        pending.remove(job.node.id.as_ref());
        for (name, invocation_id) in &ready_pending {
            pending.insert(name.clone(), invocation_id.clone());
        }
        let mut subscriptions = current.state.subscriptions();
        let settled = subscriptions
            .settle(&job.node.id, SubscriptionState::Resolved)
            .map(|entry| entry.registration);
        let skip_reason = kernel.planner().skip_reason(&job.node.id).cloned();
        Ok(WakeTransitionPlan {
            current,
            output,
            run_err,
            error_code,
            control_failures,
            human_task_event,
            timed_out,
            finished_at,
            rejection,
            timeline_delta: transition.timeline_delta,
            node_status: transition.node_status,
            ready,
            statuses,
            saga_stack,
            status,
            new_jobs,
            ready_pending,
            pending,
            subscriptions,
            settled,
            skip_reason,
        })
    }

    fn finish_wake_transition(plan: WakeTransitionPlan, job: &Job) -> TxnMutation<WakeCommitValue> {
        let WakeTransitionPlan {
            current,
            output,
            run_err,
            error_code,
            control_failures,
            human_task_event,
            timed_out,
            finished_at,
            rejection,
            timeline_delta,
            node_status,
            ready,
            statuses,
            saga_stack,
            status,
            new_jobs,
            ready_pending,
            pending,
            subscriptions,
            settled,
            skip_reason,
        } = plan;
        let mut final_snapshot = current.clone();
        final_snapshot.timeline_mut().push(TimelineEntry {
            kind: EventKind::WaitWoken,
            node_id: job.node.id.to_string(),
            at: finished_at,
            ..TimelineEntry::default()
        });
        if let Some(kind) = human_task_event {
            final_snapshot.timeline_mut().push(TimelineEntry {
                kind,
                node_id: job.node.id.to_string(),
                at: finished_at,
                ..TimelineEntry::default()
            });
        }
        final_snapshot.timeline_mut().extend(timeline_delta);
        append_control_failures(&mut final_snapshot, &control_failures, finished_at);
        append_wake_failure(
            &mut final_snapshot,
            job,
            run_err.as_deref(),
            error_code,
            finished_at,
        );
        final_snapshot.timeline_mut().append_node_starts(
            &ready,
            finished_at,
            current.timeline.next_scheduling_batch_index(),
        );
        final_snapshot.state = current.state.with_statuses(&statuses).into();
        final_snapshot.apply_node_statuses(&statuses);
        final_snapshot.state.insert(
            "saga".into(),
            serde_json::to_value(&saga_stack).unwrap_or(Value::Array(Vec::new())),
        );
        put_subscriptions(&mut final_snapshot.state, &subscriptions);
        final_snapshot
            .state
            .insert("claims".into(), current.claims_without(&job.invocation_id));
        final_snapshot.nodes_mut().insert(
            job.node.id.to_string(),
            NodeState {
                name: job.node.id.to_string(),
                status: node_status,
                output: output.into(),
                held_output: None,
                error: run_err.clone().unwrap_or_default(),
                attempts: current
                    .nodes
                    .get(job.node.id.as_ref())
                    .map_or(1, |item| item.attempts),
                max_attempts: current
                    .nodes
                    .get(job.node.id.as_ref())
                    .map_or(1, |item| item.max_attempts),
                attempt_history: current
                    .nodes
                    .get(job.node.id.as_ref())
                    .map(|item| item.attempt_history.clone())
                    .unwrap_or_default(),
                retry_deadline_at: None,
                skip_reason,
                repeat_state: current.repeat_state(&job.node.id).cloned(),
                provenance: None,
                started_at: current.node_start_time(&job.node.id).unwrap_or(finished_at),
                finished_at,
            },
        );
        if let Some(PostGateRejection::Skip { step }) = &rejection
            && let Some(node) = final_snapshot.nodes_mut().get_mut(step)
        {
            node.status = NodeStatus::Skipped;
            node.output = JsonMap::new().into();
            node.held_output = None;
            node.skip_reason = Some(SkipReason::PostApprovalRejected);
            node.finished_at = finished_at;
        }
        if let Some(PostGateRejection::Compensate { step }) = &rejection
            && let Some(node) = final_snapshot.nodes_mut().get_mut(step)
        {
            node.status = NodeStatus::Compensating;
            node.held_output = None;
            node.finished_at = finished_at;
        }
        for scheduled in &ready {
            let name = scheduled.spec.id.clone();
            let node = final_snapshot
                .nodes_mut()
                .entry(name.clone())
                .or_insert_with(|| NodeState {
                    name,
                    ..NodeState::default()
                });
            node.status = NodeStatus::Running;
            node.finished_at = finished_at;
        }
        final_snapshot.status = status;
        final_snapshot.pending_invocations = pending;
        final_snapshot.revision = current.revision + 1;
        TxnMutation {
            expected_revision: current.revision,
            snapshot: final_snapshot,
            jobs: new_jobs,
            write: WriteMode::SaveAndEnqueue,
            state_mutation: None,
            value: (
                settled,
                ready_pending.into_iter().collect::<Vec<(String, String)>>(),
                timed_out,
            ),
        }
    }

    pub(super) async fn requeue_lock_wake(
        &self,
        wake_context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        self.release_job_claim(wake_context, &job).await?;
        let mut retry = job;
        retry.kind = JobKind::ExtensionWake {
            extension_id: "flektor.lock".into(),
            extension_version: Version::new(1, 0, 0),
            reason: WakeReason::Lock,
            payload: ExtensionWakePayload {
                signal_topic: "lock".into(),
                correlation_digest: String::new(),
                payload: JsonMap::new(),
            },
        };
        self.queue.enqueue(wake_context, retry).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn requeue_workflow_extension_wake(
        &self,
        context: &NodeContext,
        job: Job,
        _claimed: ExecutionView,
        owner_key: String,
        extension_version: Version,
        reason: WakeReason,
        payload: ExtensionWakePayload,
    ) -> Result<(), CoreError> {
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job.clone();
                let owner_key = owner_key.clone();
                let payload = payload.clone();
                let reason = reason.clone();
                async move {
                    if !job.is_current_in(&current) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: None::<Value>,
                        });
                    }
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let statuses = current.nodes.status_map();
                    if statuses.get(job.node.id.as_ref()) != Some(&NodeStatus::Waiting) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: None::<Value>,
                        });
                    }
                    let mut next_statuses = statuses;
                    next_statuses.insert(job.node.id.to_string(), NodeStatus::Running);
                    let mut next = current.clone();
                    next.state = current.state.with_statuses(&next_statuses).into();
                    next.apply_node_statuses(&next_statuses);
                    next.state.insert(
                        STATE_CLAIMS.into(),
                        current.claims_without(&job.invocation_id),
                    );
                    let mut subscriptions = current.state.subscriptions();
                    let registration = subscriptions
                        .active_for(&job.node.id)
                        .map(|entry| entry.registration.clone());
                    subscriptions.settle(&job.node.id, SubscriptionState::Resolved);
                    put_subscriptions(&mut next.state, &subscriptions);
                    next.nodes_mut()
                        .entry(job.node.id.to_string())
                        .and_modify(|node| {
                            node.status = NodeStatus::Running;
                            node.finished_at = now;
                        })
                        .or_insert_with(|| NodeState {
                            name: job.node.id.to_string(),
                            status: NodeStatus::Running,
                            started_at: now,
                            finished_at: now,
                            ..NodeState::default()
                        });
                    next.timeline_mut().push(TimelineEntry {
                        kind: EventKind::WaitWoken,
                        node_id: job.node.id.to_string(),
                        at: now,
                        ..TimelineEntry::default()
                    });
                    next.timeline_mut().push(TimelineEntry {
                        kind: EventKind::NodeStarted,
                        node_id: job.node.id.to_string(),
                        at: now,
                        scheduling_batch_index: current.timeline.next_scheduling_batch_index(),
                        ..TimelineEntry::default()
                    });
                    next.status = WorkflowStatus::Running;
                    next.revision = current.revision + 1;
                    let mut extension_job = Job {
                        kind: JobKind::ExtensionWake {
                            extension_id: owner_key,
                            extension_version,
                            reason,
                            payload,
                        },
                        definition_hash: current.definition_hash.clone(),
                        transition_id: TransitionId::new(ExecutionView::transition_id(
                            &current.execution.execution_id,
                            current.generation,
                            &job.invocation_id,
                            "workflow-extension-wake",
                        ))?,
                        ..job
                    };
                    extension_job.enqueued_at = Some(now);
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: vec![extension_job],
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

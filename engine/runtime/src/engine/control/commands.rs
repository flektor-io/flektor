use std::future::ready;

use serde::Deserialize;

use crate::contracts::ports::{QueueControlReceipt, QueueControlRequest};
use crate::domain::context::{InvocationId, TransitionId};
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::expressions::{Environment, ReferenceSet};
use crate::domain::node::{ControlRequest, ExtensionStatePatches, ResolvedInput, VariablePatch};
use crate::domain::runtime::invocation_effect_key;
use crate::domain::state::{ControlFailure, ErrorAttribution, ErrorEvent, TimelineEntry};
use crate::domain::state::{
    ControlStepPhase, ControlWake, TryCompensationState, TryRunState, TryStepState, TryStepStatus,
};
use crate::domain::state::{JobNodeRef, StateMutation, StepState};
use crate::domain::utils::DecodeIssue;
use crate::engine::core::{RuntimeJobExt, RuntimeViewExt};
use crate::engine::execution::{event_wake_matches, retry_inputs_for, wake_result};
use crate::engine::suspension::suspension_limit_ms;
use crate::engine::{
    Arc, CoreError, DateTime, EventKind, EventSubscription, ExecutionView, Job, JobKind, JsonMap,
    NORMALIZED_SCHEMA_VERSION, NodeContext, NodeDefinition, NodeStatesExt, NodeStatus, RunOutcome,
    STATE_CLAIMS, StateMapExt, SubscriptionKind, SubscriptionState, SuspendRequest, TxnMutation,
    TxnOutcome, Utc, Value, WakePayload, WakeReason, WorkflowStatus, WriteMode,
};
use crate::engine::{
    CompiledRedaction, Engine, node_exec, put_subscriptions, schema_mode, subscription_from,
};
use crate::execute::{
    OutputValidation, ResilienceContext, SecretDelivery, StepInput,
    execute_with_resilience_resolving_with_inputs,
};

struct ControlStepCtx<'a> {
    current: &'a ExecutionView,
    control_id: &'a str,
    parent_node: &'a str,
    job: &'a Job,
    index: usize,
    attempts: u32,
    output: &'a Option<Value>,
    error: &'a Option<String>,
}

struct PersistControlStepInput<'a> {
    context: &'a NodeContext,
    job: &'a Job,
    control_id: &'a str,
    parent_node: &'a str,
    phase: ControlStepPhase,
    index: usize,
    output: Option<Value>,
    error: Option<String>,
    attempts: u32,
    effects: StepEffects,
    /// Whether the step ends a wait whose registration must be settled.
    settles_wait: bool,
}

/// Changes that a step commits together with its output.
#[derive(Clone, Default)]
struct StepEffects {
    variables: VariablePatch,
    extension_state: ExtensionStatePatches,
    state_mutation: Option<StateMutation>,
}

struct TryControlStart {
    control_id: String,
    parent_node: String,
    body: Vec<Value>,
    compensate: Vec<Value>,
    finally: Vec<Value>,
}

impl Engine {
    pub(crate) async fn control_queue_item(
        &self,
        context: &NodeContext,
        request: QueueControlRequest,
    ) -> Result<QueueControlReceipt, CoreError> {
        self.queue.control(context, request).await
    }

    pub(crate) async fn persist_control_start(
        &self,
        context: &NodeContext,
        job: &Job,
        request: ControlRequest,
    ) -> Result<(), CoreError> {
        match request {
            ControlRequest::StartTry {
                control_id,
                parent_node,
                body,
                compensate,
                finally,
            } => {
                self.persist_try_control_start(
                    context,
                    job,
                    TryControlStart {
                        control_id,
                        parent_node,
                        body,
                        compensate,
                        finally,
                    },
                )
                .await
            }
            ControlRequest::StartStream {
                control_id,
                parent_node,
                configuration,
            } => {
                self.persist_stream_start(context, job, control_id, parent_node, configuration)
                    .await
            }
        }
    }

    async fn persist_try_control_start(
        &self,
        context: &NodeContext,
        job: &Job,
        start: TryControlStart,
    ) -> Result<(), CoreError> {
        let TryControlStart {
            control_id,
            parent_node,
            body,
            compensate,
            finally,
        } = start;
        let parent_node = if parent_node.is_empty() {
            job.node.id.to_string()
        } else {
            parent_node
        };
        let parent_invocation = job.invocation_id.clone();
        let first = body.first().map(parse_control_node).transpose()?;
        let first_finally = finally.first().map(parse_control_node).transpose()?;
        let control_id_for_update = control_id.clone();
        let parent_node_for_update = parent_node.clone();
        let body_for_update = body.clone();
        let compensate_for_update = compensate.clone();
        let finally_for_update = finally.clone();
        let job_for_update = job.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id_for_update.clone();
                let parent_node = parent_node_for_update.clone();
                let body = body_for_update.clone();
                let compensate = compensate_for_update.clone();
                let finally = finally_for_update.clone();
                let job = job_for_update.clone();
                let first = first.clone();
                let first_finally = first_finally.clone();
                let parent_invocation = parent_invocation.clone();
                async move {
                    if !job.is_current_in(&current) {
                        return Ok(TxnOutcome::noop(current, ()));
                    }
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let mut next = current.clone();
                    let mut statuses = current.nodes.status_map();
                    statuses.insert(parent_node.clone(), NodeStatus::Waiting);
                    next.state = current.state.with_statuses(&statuses).into();
                    next.apply_node_statuses(&statuses);
                    next.state.insert(
                        STATE_CLAIMS.into(),
                        current.claims_without(&job.invocation_id),
                    );
                    if let Some(node) = next.nodes_mut().get_mut(&parent_node) {
                        node.status = NodeStatus::Waiting;
                    }
                    next.control.try_runs.insert(
                        control_id.clone(),
                        TryRunState {
                            control_id: control_id.clone(),
                            parent_node: parent_node.clone(),
                            parent_invocation_id: parent_invocation.to_string(),
                            body: body.iter().map(|_| TryStepState::default()).collect(),
                            body_descriptors: body.clone(),
                            compensation_descriptors: compensate.clone(),
                            finally: finally.iter().map(|_| TryStepState::default()).collect(),
                            finally_descriptors: finally.clone(),
                            ..TryRunState::default()
                        },
                    );
                    let registration = serde_json::json!({
                        "kind": "control",
                        "controlId": control_id,
                        "registrationKey": job.registration_key(),
                    });
                    let mut subs = current.state.subscriptions();
                    subs.register(EventSubscription {
                        node: parent_node.clone(),
                        invocation_id: parent_invocation.to_string(),
                        kind: SubscriptionKind::Control {
                            control_id: control_id.clone(),
                        },
                        registered_at: now,
                        expires_at: None,
                        state: SubscriptionState::Pending,
                        registration: SubscriptionKind::cancellable_registration(&registration),
                        requested_wake: None,
                    });
                    put_subscriptions(&mut next.state, &subs);

                    let mut jobs = Vec::new();
                    let (phase, node) = if let Some(node) = first {
                        (ControlStepPhase::Body, node)
                    } else if let Some(node) = first_finally {
                        (ControlStepPhase::Finally, node)
                    } else {
                        (ControlStepPhase::Resume, {
                            current
                                .definition
                                .nodes
                                .iter()
                                .find(|node| node.id == parent_node)
                                .cloned()
                                .unwrap_or_else(|| job.node.as_node_def())
                        })
                    };
                    jobs.push(control_step_job(ControlStepJobInput {
                        current: &current,
                        control_id: &control_id,
                        parent_node: &parent_node,
                        parent_invocation: &parent_invocation,
                        phase,
                        index: 0,
                        node,
                        now,
                    })?);
                    next.status = WorkflowStatus::Running;
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::enqueue(current.revision, next, jobs))
                }
            })
            .await?;
        if result.committed {
            self.emit_event_for_view(
                context,
                &result.snapshot,
                Some(&parent_node),
                EventKind::NodeWaiting,
                JsonMap::new(),
            )
            .await;
        }
        self.release_job_claim(context, job).await
    }

    pub(crate) async fn handle_control_step(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        let JobKind::ControlStep {
            control_id,
            parent_node,
            phase,
            index,
        } = job.kind.clone()
        else {
            return Err(CoreError::InvalidCommand {
                reason: "non-control job dispatched to control runner".into(),
            });
        };
        let Some(claimed) = self.claim(context, &job).await? else {
            return Ok(());
        };
        if phase == ControlStepPhase::Resume {
            return self
                .enqueue_control_resume(context, &job, &claimed, &control_id, &parent_node)
                .await;
        }

        let node = job.node.as_node_def();
        let runtime = self
            .node_runtime_for(&claimed.definition.workflow.id)
            .with_tools(claimed.definition.tools.clone());
        let Some(factory) = node_exec::lookup_factory(self.registry.as_ref(), &node).ok() else {
            return self
                .persist_control_step(PersistControlStepInput {
                    context,
                    job: &job,
                    control_id: &control_id,
                    parent_node: &parent_node,
                    phase,
                    index,
                    output: None,
                    error: Some(format!("unsupported control step kind: {}", node.operation)),
                    attempts: 1,
                    effects: StepEffects::default(),
                    settles_wait: false,
                })
                .await;
        };
        let control_wake = ControlWake {
            control_id: control_id.clone(),
            parent_node: parent_node.clone(),
            phase: phase.clone(),
            index,
        };
        let parent_definition = claimed
            .definition
            .nodes
            .iter()
            .find(|candidate| candidate.id == parent_node)
            .cloned()
            .unwrap_or_else(|| job.node.as_node_def());
        let mut step_metadata = claimed.metadata.clone();
        step_metadata.now = Some(self.clock.now());
        step_metadata.metadata.insert(
            "__flektor_control_wake".into(),
            serde_json::to_value(&control_wake).unwrap_or_default(),
        );
        step_metadata.metadata.insert(
            "__flektor_control_node".into(),
            serde_json::to_value(control_node_with_wake(parent_definition, &control_wake))
                .unwrap_or_default(),
        );
        step_metadata
            .metadata
            .insert("__flektor_node".into(), Value::String(parent_node.clone()));
        step_metadata.idempotency_key = invocation_effect_key(
            &claimed.metadata.scope,
            &job.execution,
            &parent_node,
            &[],
            &control_id,
        )?;
        // The claim belongs to the parent invocation, so its context writes the result.
        let claim_context =
            context.with_execution(&job.execution, &job.invocation_id, &step_metadata);
        let step_context = claim_context.nested(&format!("try:{phase:?}:{index}"));
        let resolved = self
            .try_step_input(&step_context, &claimed, &control_id, &node)
            .await;
        let (outcome, attempt, error) = execute_with_resilience_resolving_with_inputs(
            &ResilienceContext::new(&step_context, &node, &runtime),
            factory,
            OutputValidation {
                output_validator: None,
                schema_mode: schema_mode(&claimed.metadata),
            },
            retry_inputs_for(&claimed, &node, false),
            |_| {
                ready(match &resolved {
                    Ok(input) => Ok(input.clone()),
                    Err(error) => Err(CoreError::Message {
                        message: error.detail(),
                    }),
                })
            },
        )
        .await;
        if error.is_none()
            && let RunOutcome::Suspend(request) = &outcome
        {
            return self
                .persist_control_step_suspend(
                    &claim_context,
                    &job,
                    &claimed,
                    control_wake,
                    request.clone(),
                )
                .await;
        }
        let outcome_error = control_step_outcome_error(&outcome);
        let (output, effects) = control_step_output(outcome);
        let error = error.or(outcome_error);
        self.persist_control_step(PersistControlStepInput {
            context: &claim_context,
            job: &job,
            control_id: &control_id,
            parent_node: &parent_node,
            phase,
            index,
            output,
            error,
            attempts: attempt.attempt.max(1) as u32,
            effects,
            settles_wait: false,
        })
        .await
    }

    /// Resolves the input of a TRY step when it runs, so that it reads the steps before it.
    async fn try_step_input(
        &self,
        context: &NodeContext,
        claimed: &ExecutionView,
        control_id: &str,
        step: &NodeDefinition,
    ) -> Result<ResolvedInput, CoreError> {
        let view = self
            .materialize_view_outputs_for_node(context, claimed, step)
            .await?;
        let planner = self.new_planner_for_view(&view)?;
        let mut snapshot = planner.execution_snapshot_for(step).as_ref().clone();
        if let Some(state) = claimed.control.try_runs.get(control_id) {
            state.add_step_results(&mut snapshot);
        }
        let references = ReferenceSet::collect_secret_refs_in_map(&step.input);
        let secrets = SecretDelivery::from_ports(&self.ports, &claimed.pins)
            .open(references, context)
            .await?;
        let source = ResolvedInput {
            snapshot: Arc::new(snapshot),
            expression_function_declarations: claimed.definition.functions.clone(),
            secret_scope: Some(Arc::new(secrets)),
            ..ResolvedInput::default()
        };
        let environment = Environment::for_input(&source, &context.execution);
        StepInput {
            step,
            source: &source,
        }
        .resolve(context, &environment.as_env(), Arc::clone(&source.snapshot))
    }

    async fn persist_control_step(
        &self,
        input: PersistControlStepInput<'_>,
    ) -> Result<(), CoreError> {
        let PersistControlStepInput {
            context,
            job,
            control_id,
            parent_node,
            phase,
            index,
            output,
            error,
            attempts,
            effects,
            settles_wait,
        } = input;
        let control_id_owned = control_id.to_owned();
        let parent_owned = parent_node.to_owned();
        let job_owned = job.clone();
        let output_owned = output.clone();
        let error_owned = error.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id_owned.clone();
                let parent_node = parent_owned.clone();
                let job = job_owned.clone();
                let output = output_owned.clone();
                let error = error_owned.clone();
                let phase = phase.clone();
                let effects = effects.clone();
                async move {
                    let Some(state) = current.control.try_runs.get(&control_id).cloned() else {
                        return Ok(TxnOutcome::noop(current, Value::Null));
                    };
                    if state.finished {
                        return Ok(TxnOutcome::noop(current, Value::Null));
                    }
                    let step_status = match phase {
                        ControlStepPhase::Body => state.body.get(index).map(|step| step.status),
                        ControlStepPhase::Compensation => {
                            state.compensations.get(index).map(|step| step.status)
                        }
                        ControlStepPhase::Finally => {
                            state.finally.get(index).map(|step| step.status)
                        }
                        ControlStepPhase::Resume => None,
                    };
                    if !step_status.is_some_and(|status| {
                        matches!(status, TryStepStatus::Pending | TryStepStatus::Running)
                    }) {
                        return Ok(TxnOutcome::noop(current, Value::Null));
                    }
                    let ctx = ControlStepCtx {
                        current: &current,
                        control_id: &control_id,
                        parent_node: &parent_node,
                        job: &job,
                        index,
                        attempts,
                        output: &output,
                        error: &error,
                    };
                    let (jobs, updated_state) = match phase {
                        ControlStepPhase::Body => self.apply_control_body_step(&ctx, state)?,
                        ControlStepPhase::Compensation => {
                            self.apply_control_compensation_step(&ctx, state)?
                        }
                        ControlStepPhase::Finally => {
                            self.apply_control_finally_step(&ctx, state)?
                        }
                        ControlStepPhase::Resume => unreachable!(),
                    };
                    let mut next = current.clone();
                    let settled = if settles_wait {
                        let mut subscriptions = current.state.subscriptions();
                        let settled =
                            subscriptions.settle(&parent_node, SubscriptionState::Resolved);
                        put_subscriptions(&mut next.state, &subscriptions);
                        settled
                    } else {
                        None
                    };
                    effects.variables.apply_to(&mut next.variables);
                    next.apply_extension_state_patches(&effects.extension_state)?;
                    next.control.try_runs.insert(control_id, updated_state);
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs,
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: effects.state_mutation,
                        value: settled.map_or(Value::Null, |entry| entry.registration),
                    }))
                }
            })
            .await?;
        if !result.committed {
            self.release_job_claim(context, job).await?;
            return Ok(());
        }
        if !result.value.is_null() {
            self.cancel_suspend(context, &result.value).await?;
        }
        self.release_job_claim(context, job).await
    }

    fn apply_control_body_step(
        &self,
        ctx: &ControlStepCtx<'_>,
        mut state: TryRunState,
    ) -> Result<(Vec<Job>, TryRunState), CoreError> {
        let successful = ctx.error.is_none();
        let mut jobs = Vec::new();
        let Some(step) = state.body.get_mut(ctx.index) else {
            return Err(CoreError::InvalidCommand {
                reason: "TRY body step index is out of range".into(),
            });
        };
        step.attempts = ctx.attempts;
        step.output.clone_from(ctx.output);
        step.error.clone_from(ctx.error);
        step.status = if successful {
            TryStepStatus::Completed
        } else {
            TryStepStatus::Failed
        };
        if successful {
            state.completion_order.push(ctx.index);
            if let Some(next_raw) = state
                .body_descriptors
                .iter()
                .enumerate()
                .skip(ctx.index + 1)
                .find(|(candidate, _)| {
                    state
                        .body
                        .get(*candidate)
                        .is_some_and(|step| step.status == TryStepStatus::Pending)
                })
                .map(|(_, raw)| raw)
            {
                let next_index = state
                    .body_descriptors
                    .iter()
                    .enumerate()
                    .skip(ctx.index + 1)
                    .find(|(candidate, _)| {
                        state
                            .body
                            .get(*candidate)
                            .is_some_and(|step| step.status == TryStepStatus::Pending)
                    })
                    .map(|(candidate, _)| candidate)
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "missing TRY body step".into(),
                    })?;
                let node = parse_control_node(next_raw)?;
                jobs.push(self.step_job(ctx, next_index, node, ControlStepPhase::Body)?);
            }
            if jobs.is_empty() {
                jobs.extend(self.finally_or_resume_jobs(ctx, &mut state)?);
            }
        } else {
            self.collect_compensations(ctx, &mut state);
            if let Some(first) = state.compensations.first() {
                let node: NodeDefinition =
                    serde_json::from_str(&first.node).map_err(|error| CoreError::Message {
                        message: DecodeIssue(&error).safe_message(),
                    })?;
                jobs.push(self.step_job(ctx, 0, node, ControlStepPhase::Compensation)?);
            } else {
                jobs.extend(self.finally_or_resume_jobs(ctx, &mut state)?);
            }
        }
        Ok((jobs, state))
    }

    fn collect_compensations(&self, ctx: &ControlStepCtx<'_>, state: &mut TryRunState) {
        state.original_error.clone_from(ctx.error);
        state.original_error_index = Some(ctx.index);
        state.compensations = select_compensations(state);
    }

    fn apply_control_compensation_step(
        &self,
        ctx: &ControlStepCtx<'_>,
        mut state: TryRunState,
    ) -> Result<(Vec<Job>, TryRunState), CoreError> {
        let successful = ctx.error.is_none();
        let mut jobs = Vec::new();
        let Some(compensation) = state.compensations.get_mut(ctx.index) else {
            return Err(CoreError::InvalidCommand {
                reason: "TRY compensation index is out of range".into(),
            });
        };
        compensation.attempts = ctx.attempts;
        compensation.error.clone_from(ctx.error);
        compensation.status = if successful {
            TryStepStatus::Completed
        } else {
            TryStepStatus::Failed
        };
        if !successful {
            state.compensation_error.clone_from(ctx.error);
            state.compensation_error_index = Some(ctx.index);
        }
        let next_index = ctx.index + 1;
        if !successful || next_index >= state.compensations.len() {
            jobs.extend(self.finally_or_resume_jobs(ctx, &mut state)?);
        } else {
            let next = &state.compensations[next_index];
            let node: NodeDefinition =
                serde_json::from_str(&next.node).map_err(|error| CoreError::Message {
                    message: DecodeIssue(&error).safe_message(),
                })?;
            jobs.push(self.step_job(ctx, next_index, node, ControlStepPhase::Compensation)?);
        }
        Ok((jobs, state))
    }

    fn apply_control_finally_step(
        &self,
        ctx: &ControlStepCtx<'_>,
        mut state: TryRunState,
    ) -> Result<(Vec<Job>, TryRunState), CoreError> {
        let successful = ctx.error.is_none();
        let Some(step) = state.finally.get_mut(ctx.index) else {
            return Err(CoreError::InvalidCommand {
                reason: "TRY finally step index is out of range".into(),
            });
        };
        step.attempts = ctx.attempts;
        step.output.clone_from(ctx.output);
        step.error.clone_from(ctx.error);
        step.status = if successful {
            TryStepStatus::Completed
        } else {
            TryStepStatus::Failed
        };
        if !successful {
            state.finally_error.clone_from(ctx.error);
            state.finally_error_index = Some(ctx.index);
        }
        let mut jobs = Vec::new();
        if successful
            && let Some((next_index, next_raw)) = state
                .finally_descriptors
                .iter()
                .enumerate()
                .skip(ctx.index + 1)
                .find(|(candidate, _)| {
                    state
                        .finally
                        .get(*candidate)
                        .is_some_and(|step| step.status == TryStepStatus::Pending)
                })
        {
            let node = parse_control_node(next_raw)?;
            jobs.push(self.step_job(ctx, next_index, node, ControlStepPhase::Finally)?);
        } else {
            state.finished = true;
            jobs.push(self.resume_step_job(ctx, &state)?);
        }
        Ok((jobs, state))
    }

    fn control_failures(
        &self,
        claimed: &ExecutionView,
        state: &TryRunState,
    ) -> Vec<ControlFailure> {
        if state.finally_error.is_none() || state.original_error.is_none() {
            return Vec::new();
        }
        let (original_node, original_activity, original_failure) =
            if let Some(original_index) = state.original_error_index {
                let Some(original_raw) = state.body_descriptors.get(original_index) else {
                    return Vec::new();
                };
                (
                    original_raw
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("try.body")
                        .to_owned(),
                    original_raw
                        .get("operation")
                        .and_then(Value::as_str)
                        .unwrap_or("TRY")
                        .to_owned(),
                    NodeFailure::new(
                        ErrorCode::NodeFailed,
                        state.original_error.clone().unwrap_or_default(),
                        FailureBehavior::Fail,
                    ),
                )
            } else if state.cancel_requested {
                (
                    format!("{}::cancelled", state.parent_node),
                    "TRY_CANCELLED".into(),
                    NodeFailure::new(
                        ErrorCode::Cancelled,
                        state.original_error.clone().unwrap_or_default(),
                        FailureBehavior::Fail,
                    ),
                )
            } else {
                return Vec::new();
            };
        let seed = format!(
            "{}:{}:{}",
            claimed.execution.execution_id, state.control_id, claimed.revision
        );
        let original_seed = state
            .original_error_index
            .map_or_else(|| "cancelled".to_owned(), |index| format!("body:{index}"));
        let original_attribution = ErrorAttribution::from_failure(
            &format!("{seed}:{original_seed}"),
            &original_activity,
            &original_node,
            &original_failure,
            None,
        );
        let mut failures = vec![ControlFailure {
            node_id: original_node,
            failure: original_failure,
            attribution: original_attribution.clone(),
        }];
        if let Some(compensation_index) = state.compensation_error_index
            && let Some(compensation) = state.compensations.get(compensation_index)
        {
            let compensation_node = serde_json::from_str::<NodeDefinition>(&compensation.node)
                .map(|node| node.id)
                .unwrap_or_else(|_| format!("try.compensation.{compensation_index}"));
            let compensation_failure = NodeFailure::new(
                ErrorCode::NodeFailed,
                state.compensation_error.clone().unwrap_or_default(),
                FailureBehavior::Fail,
            );
            let compensation_attribution = ErrorAttribution::from_failure(
                &format!("{seed}:compensation:{compensation_index}"),
                "TRY_COMPENSATION",
                &compensation_node,
                &compensation_failure,
                Some(original_attribution.id),
            );
            failures.push(ControlFailure {
                node_id: compensation_node,
                failure: compensation_failure,
                attribution: compensation_attribution,
            });
        }
        if let Some(finally_index) = state.finally_error_index
            && let Some(raw) = state.finally_descriptors.get(finally_index)
        {
            let node_id = raw
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("try.finally")
                .to_owned();
            let activity = raw
                .get("operation")
                .and_then(Value::as_str)
                .unwrap_or("TRY_FINALLY")
                .to_owned();
            let failure = NodeFailure::new(
                ErrorCode::NodeFailed,
                state.finally_error.clone().unwrap_or_default(),
                FailureBehavior::Fail,
            );
            let attribution = ErrorAttribution::from_failure(
                &format!("{seed}:finally:{finally_index}"),
                &activity,
                &node_id,
                &failure,
                failures
                    .first()
                    .map(|failure| failure.attribution.id.clone()),
            );
            failures.push(ControlFailure {
                node_id,
                failure,
                attribution,
            });
        }
        failures
    }

    fn finally_or_resume_jobs(
        &self,
        ctx: &ControlStepCtx<'_>,
        state: &mut TryRunState,
    ) -> Result<Vec<Job>, CoreError> {
        if let Some(first_raw) = state.finally_descriptors.first() {
            let node = parse_control_node(first_raw)?;
            return Ok(vec![self.step_job(
                ctx,
                0,
                node,
                ControlStepPhase::Finally,
            )?]);
        }
        state.finished = true;
        Ok(vec![self.resume_step_job(ctx, state)?])
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: transition timestamp set by commit_with_lane."
    )]
    fn step_job(
        &self,
        ctx: &ControlStepCtx<'_>,
        index: usize,
        node: NodeDefinition,
        phase: ControlStepPhase,
    ) -> Result<Job, CoreError> {
        control_step_job(ControlStepJobInput {
            current: ctx.current,
            control_id: ctx.control_id,
            parent_node: ctx.parent_node,
            parent_invocation: &ctx.job.invocation_id,
            phase,
            index,
            node,
            now: ctx
                .current
                .metadata
                .now
                .expect("transition timestamp set by commit_with_lane"),
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: transition timestamp set by commit_with_lane."
    )]
    fn resume_step_job(
        &self,
        ctx: &ControlStepCtx<'_>,
        state: &TryRunState,
    ) -> Result<Job, CoreError> {
        resume_job(
            ctx.current,
            state,
            &ctx.job.invocation_id,
            ctx.current
                .metadata
                .now
                .expect("transition timestamp set by commit_with_lane"),
        )
    }

    async fn enqueue_control_resume(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        control_id: &str,
        parent_node: &str,
    ) -> Result<(), CoreError> {
        let Some(state) = claimed.control.try_runs.get(control_id) else {
            return self.release_job_claim(context, job).await;
        };
        if state.cancel_requested {
            return self
                .finish_cancelled_control(context, job, control_id)
                .await;
        }
        let output = JsonMap::from_iter([
            ("completed".into(), state.completed_steps()),
            ("result".into(), state.last_output()),
        ]);
        let error = state
            .finally_error
            .clone()
            .or_else(|| state.compensation_error.clone())
            .or_else(|| {
                state
                    .original_error
                    .clone()
                    .map(|original| format!("TRY body failed: {original}"))
            });
        let control_failures = self.control_failures(claimed, state);
        let mut resume = job.clone();
        let resume_node = claimed
            .definition
            .nodes
            .iter()
            .find(|node| node.id == parent_node)
            .cloned()
            .unwrap_or_else(|| job.node.as_node_def());
        resume.node = JobNodeRef::try_from(resume_node)?;
        resume.kind = JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload {
                control_output: Some(output),
                control_error: error,
                control_failures,
                ..WakePayload::default()
            },
        };
        self.queue.enqueue(context, resume).await?;
        self.release_job_claim(context, job).await
    }

    async fn finish_cancelled_control(
        &self,
        context: &NodeContext,
        job: &Job,
        control_id: &str,
    ) -> Result<(), CoreError> {
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.to_owned();
                let job = job.clone();
                async move {
                    let Some(state) = current.control.try_runs.get(&control_id) else {
                        return Ok(TxnOutcome::noop(current, ()));
                    };
                    if current
                        .control
                        .try_runs
                        .values()
                        .any(|run| run.cancel_requested && !run.finished)
                    {
                        return Ok(TxnOutcome::noop(current, ()));
                    }
                    let saga = current.state.saga_stack();
                    if saga.steps().iter().any(|step| {
                        matches!(step.state, StepState::Pending | StepState::Compensating)
                    }) {
                        return Ok(TxnOutcome::noop(current, ()));
                    }
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let mut next = current.clone();
                    let failures = self.control_failures(&current, state);
                    for failure in failures {
                        next.timeline_mut().push(TimelineEntry {
                            kind: EventKind::NodeFinished,
                            node_id: failure.node_id,
                            at: now,
                            error_message: failure.failure.message.clone(),
                            failure: Some(failure.failure.clone()),
                            error: Some(ErrorEvent::from_failure(&failure.failure, 1)),
                            attribution: Some(failure.attribution),
                            ..TimelineEntry::default()
                        });
                    }
                    let reason = current.control.cancellation_reason.clone();
                    let jobs = self.apply_control_terminal(
                        &current,
                        &mut next,
                        WorkflowStatus::Cancelled,
                        &reason,
                        now,
                    )?;
                    for run in next.control.try_runs.values() {
                        if run.cancel_requested && run.finished {
                            next.pending_invocations.remove(&run.parent_node);
                        }
                    }
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs,
                        write: WriteMode::Lifecycle,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        if result.committed && result.snapshot.status.is_terminal() {
            self.emit_event_for_view(
                context,
                &result.snapshot,
                None,
                EventKind::ExecutionCancelled,
                JsonMap::from_iter([(
                    "reason".into(),
                    Value::String(result.snapshot.control.cancellation_reason.clone()),
                )]),
            )
            .await;
        }
        self.release_job_claim(context, job).await
    }

    async fn persist_control_step_suspend(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        control_wake: ControlWake,
        request: SuspendRequest,
    ) -> Result<(), CoreError> {
        let parent_node = claimed
            .definition
            .nodes
            .iter()
            .find(|node| node.id == control_wake.parent_node)
            .cloned()
            .unwrap_or_else(|| job.node.as_node_def());
        let timeout_ms = suspension_limit_ms(&parent_node, &request);
        let mut waiting_job = job.clone();
        waiting_job.node =
            JobNodeRef::try_from(control_node_with_wake(parent_node, &control_wake))?;
        let registration = self
            .schedule_suspend(context, &waiting_job, &request, timeout_ms)
            .await?;
        let registration_for_update = registration.clone();
        let waiting_job_for_update = waiting_job.clone();
        let wake_for_update = control_wake.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let registration = registration_for_update.clone();
                let waiting_job = waiting_job_for_update.clone();
                let wake = wake_for_update.clone();
                async move {
                    let Some(mut state) = current.control.try_runs.get(&wake.control_id).cloned()
                    else {
                        return Ok(TxnOutcome::noop(current, ()));
                    };
                    if state.finished {
                        return Ok(TxnOutcome::noop(current, ()));
                    }
                    match wake.phase {
                        ControlStepPhase::Body => {
                            state
                                .body
                                .get_mut(wake.index)
                                .ok_or_else(|| CoreError::InvalidCommand {
                                    reason: "TRY body step index is out of range".into(),
                                })?
                                .status = TryStepStatus::Running;
                        }
                        ControlStepPhase::Compensation => {
                            state
                                .compensations
                                .get_mut(wake.index)
                                .ok_or_else(|| CoreError::InvalidCommand {
                                    reason: "TRY compensation index is out of range".into(),
                                })?
                                .status = TryStepStatus::Running;
                        }
                        ControlStepPhase::Finally => {
                            state
                                .finally
                                .get_mut(wake.index)
                                .ok_or_else(|| CoreError::InvalidCommand {
                                    reason: "TRY finally step index is out of range".into(),
                                })?
                                .status = TryStepStatus::Running;
                        }
                        ControlStepPhase::Resume => unreachable!(),
                    }
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: waiting_job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let mut next = current.clone();
                    let mut subs = current.state.subscriptions();
                    subs.register(subscription_from(&waiting_job, &registration, now));
                    put_subscriptions(&mut next.state, &subs);
                    next.control.try_runs.insert(wake.control_id.clone(), state);
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::enqueue(current.revision, next, Vec::new()))
                }
            })
            .await?;
        if !result.committed {
            self.release_job_claim(context, job).await?;
            return Ok(());
        }
        self.release_job_claim(context, job).await
    }

    pub(crate) async fn handle_control_wake(
        &self,
        context: &NodeContext,
        job: Job,
        claimed: &ExecutionView,
        control_wake: ControlWake,
        reason: WakeReason,
        payload: WakePayload,
    ) -> Result<(), CoreError> {
        if !payload.repeats_step(&reason)
            && let Some(state) = claimed.control.try_runs.get(&control_wake.control_id)
        {
            let step = control_node_for(claimed, state, &control_wake)?;
            let operation = step.operation.clone();
            let mut step_job = job.clone();
            step_job.node = JobNodeRef::try_from(step)?;
            if reason == WakeReason::Event && !event_wake_matches(&step_job, &payload)? {
                return self.release_job_claim(context, &job).await;
            }
            let (output, error) = wake_result(&operation, &reason, &payload);
            let output = CompiledRedaction::for_view(claimed).redact(&Value::Object(output));
            return self
                .persist_control_step(PersistControlStepInput {
                    context,
                    job: &job,
                    control_id: &control_wake.control_id,
                    parent_node: &control_wake.parent_node,
                    phase: control_wake.phase,
                    index: control_wake.index,
                    output: Some(output),
                    error,
                    attempts: 1,
                    effects: StepEffects::default(),
                    settles_wait: true,
                })
                .await;
        }
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job.clone();
                let wake = control_wake.clone();
                async move {
                    let Some(mut state) = current.control.try_runs.get(&wake.control_id).cloned()
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: Value::Null,
                        });
                    };
                    if state.finished {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: Value::Null,
                        });
                    }
                    let mut next = current.clone();
                    let mut subs = current.state.subscriptions();
                    let settled = subs.settle(&wake.parent_node, SubscriptionState::Resolved);
                    put_subscriptions(&mut next.state, &subs);
                    match wake.phase {
                        ControlStepPhase::Body => {
                            state
                                .body
                                .get_mut(wake.index)
                                .ok_or_else(|| CoreError::InvalidCommand {
                                    reason: "TRY body step index is out of range".into(),
                                })?
                                .status = TryStepStatus::Running;
                        }
                        ControlStepPhase::Compensation => {
                            state
                                .compensations
                                .get_mut(wake.index)
                                .ok_or_else(|| CoreError::InvalidCommand {
                                    reason: "TRY compensation index is out of range".into(),
                                })?
                                .status = TryStepStatus::Running;
                        }
                        ControlStepPhase::Finally => {
                            state
                                .finally
                                .get_mut(wake.index)
                                .ok_or_else(|| CoreError::InvalidCommand {
                                    reason: "TRY finally step index is out of range".into(),
                                })?
                                .status = TryStepStatus::Running;
                        }
                        ControlStepPhase::Resume => unreachable!(),
                    }
                    let node = control_node_for(&current, &state, &wake)?;
                    let control_job = control_step_job(ControlStepJobInput {
                        current: &current,
                        control_id: &wake.control_id,
                        parent_node: &wake.parent_node,
                        parent_invocation: &job.invocation_id,
                        phase: wake.phase,
                        index: wake.index,
                        node,
                        now: current.metadata.now.ok_or_else(|| {
                            CoreError::MissingTransitionTimestamp {
                                node: job.node.id.to_string(),
                                field: "now".into(),
                            }
                        })?,
                    })?;
                    next.control.try_runs.insert(wake.control_id, state);
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: vec![control_job],
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: settled.map_or(Value::Null, |entry| entry.registration),
                    }))
                }
            })
            .await?;
        if !result.committed {
            self.release_job_claim(context, &job).await?;
            return Ok(());
        }
        if !result.value.is_null() {
            self.cancel_suspend(context, &result.value).await?;
        }
        self.release_job_claim(context, &job).await
    }
}

fn control_step_outcome_error(outcome: &RunOutcome) -> Option<String> {
    match outcome {
        RunOutcome::ContinueAsNew(_) => Some("control step cannot continue_as_new".into()),
        RunOutcome::Control(_) => Some("nested durable control is not supported".into()),
        _ => None,
    }
}

fn control_step_output(outcome: RunOutcome) -> (Option<Value>, StepEffects) {
    let (output, state_mutation) = match outcome {
        RunOutcome::Complete(output) => (output, None),
        RunOutcome::CompleteWithState {
            output,
            state_mutation,
        } => (output, Some(state_mutation)),
        RunOutcome::Suspend(_)
        | RunOutcome::SuspendWithExtensionState { .. }
        | RunOutcome::ContinueAsNew(_)
        | RunOutcome::Control(_) => return (None, StepEffects::default()),
    };
    (
        Some(Value::Object(output.values)),
        StepEffects {
            variables: output.variables,
            extension_state: output.extension_state,
            state_mutation,
        },
    )
}

fn control_node_with_wake(mut node: NodeDefinition, wake: &ControlWake) -> NodeDefinition {
    node.input.insert(
        "__flektor_control_wake".into(),
        serde_json::to_value(wake).unwrap_or_default(),
    );
    node
}

fn control_node_for(
    current: &ExecutionView,
    state: &TryRunState,
    wake: &ControlWake,
) -> Result<NodeDefinition, CoreError> {
    match wake.phase {
        ControlStepPhase::Body => state
            .body_descriptors
            .get(wake.index)
            .cloned()
            .map(|raw| parse_control_node(&raw))
            .transpose()?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "missing TRY body step".into(),
            }),
        ControlStepPhase::Compensation => state
            .compensations
            .get(wake.index)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "missing TRY compensation step".into(),
            })
            .and_then(|step| {
                serde_json::from_str(&step.node).map_err(|error| CoreError::Message {
                    message: DecodeIssue(&error).safe_message(),
                })
            }),
        ControlStepPhase::Finally => state
            .finally_descriptors
            .get(wake.index)
            .cloned()
            .map(|raw| parse_control_node(&raw))
            .transpose()?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "missing TRY finally step".into(),
            }),
        ControlStepPhase::Resume => Ok(current
            .definition
            .nodes
            .iter()
            .find(|node| node.id == wake.parent_node)
            .cloned()
            .unwrap_or_default()),
    }
}

pub(crate) fn control_wake_for(job: &Job, payload: &WakePayload) -> Option<ControlWake> {
    payload.control.clone().or_else(|| {
        job.node
            .input
            .get("__flektor_control_wake")
            .and_then(|value| ControlWake::deserialize(value).ok())
    })
}

/// Selects the undo steps of the completed body steps, last completed first. Completion indices
/// outside the body and steps without a usable handler are skipped.
fn select_compensations(state: &TryRunState) -> Vec<TryCompensationState> {
    state
        .completion_order
        .iter()
        .rev()
        .filter_map(|completed| {
            let name = state
                .body_descriptors
                .get(*completed)?
                .get("id")
                .and_then(Value::as_str);
            let with = state
                .compensation_descriptors
                .iter()
                .find(|candidate| candidate.get("for").and_then(Value::as_str) == name)?
                .get("with")?;
            Some(TryCompensationState {
                for_index: *completed,
                node: serde_json::to_string(with).unwrap_or_default(),
                ..TryCompensationState::default()
            })
        })
        .collect()
}

pub(crate) fn prepare_cancelled_try_job(
    current: &ExecutionView,
    state: &mut TryRunState,
    reason: &str,
    now: DateTime<Utc>,
) -> Result<Option<Job>, CoreError> {
    if state.finished || state.finally_descriptors.is_empty() || state.cancel_requested {
        return Ok(None);
    }
    state.cancel_requested = true;
    state.original_error = Some(reason.to_owned());
    state.original_error_index = None;
    for step in &mut state.body {
        if matches!(step.status, TryStepStatus::Pending | TryStepStatus::Running) {
            step.status = TryStepStatus::Failed;
            step.error = Some(reason.to_owned());
        }
    }
    let mut compensations = select_compensations(state);
    // A failed TRY can be cancelled while it compensates. Undo steps that already ran keep their
    // result so that cancellation never runs them a second time.
    for compensation in &mut compensations {
        if let Some(ran) = state.compensations.iter().find(|ran| {
            ran.for_index == compensation.for_index
                && matches!(ran.status, TryStepStatus::Completed | TryStepStatus::Failed)
        }) {
            compensation.clone_from(ran);
        }
    }
    state.compensations = compensations;
    state.finally_error = None;
    let parent_invocation = if state.parent_invocation_id.is_empty() {
        current
            .pending_invocations
            .get(&state.parent_node)
            .cloned()
            .unwrap_or_default()
    } else {
        state.parent_invocation_id.clone()
    };
    // As in the failure path, a failed undo ends compensation.
    let next_undo = if state.compensation_error_index.is_some() {
        None
    } else {
        state
            .compensations
            .iter()
            .enumerate()
            .find(|(_, step)| step.status == TryStepStatus::Pending)
    };
    if let Some((index, undo)) = next_undo {
        let node: NodeDefinition =
            serde_json::from_str(&undo.node).map_err(|error| CoreError::Message {
                message: DecodeIssue(&error).safe_message(),
            })?;
        return Ok(Some(control_step_job(ControlStepJobInput {
            current,
            control_id: &state.control_id,
            parent_node: &state.parent_node,
            parent_invocation: &parent_invocation,
            phase: ControlStepPhase::Compensation,
            index,
            node,
            now,
        })?));
    }
    let Some(first) = state.finally_descriptors.first() else {
        state.finished = true;
        return Ok(None);
    };
    let node = parse_control_node(first)?;
    Ok(Some(control_step_job(ControlStepJobInput {
        current,
        control_id: &state.control_id,
        parent_node: &state.parent_node,
        parent_invocation: &parent_invocation,
        phase: ControlStepPhase::Finally,
        index: 0,
        node,
        now,
    })?))
}

fn parse_control_node(raw: &Value) -> Result<NodeDefinition, CoreError> {
    NodeDefinition::deserialize(raw).map_err(|error| CoreError::Message {
        message: ["invalid body step: ", &DecodeIssue(&error).safe_message()].concat(),
    })
}

struct ControlStepJobInput<'a> {
    current: &'a ExecutionView,
    control_id: &'a str,
    parent_node: &'a str,
    parent_invocation: &'a str,
    phase: ControlStepPhase,
    index: usize,
    node: NodeDefinition,
    now: DateTime<Utc>,
}

fn control_step_job(input: ControlStepJobInput<'_>) -> Result<Job, CoreError> {
    let ControlStepJobInput {
        current,
        control_id,
        parent_node,
        parent_invocation,
        phase,
        index,
        node,
        now,
    } = input;
    Ok(Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: current.execution.clone(),
        invocation_id: InvocationId::new(parent_invocation)?,
        namespace: current.metadata.namespace.clone(),
        environment: current.metadata.environment.clone(),
        enqueued_at: Some(now),
        generation: current.generation,
        definition_hash: current.definition_hash.clone(),
        transition_id: TransitionId::new(ExecutionView::transition_id(
            &current.execution.execution_id,
            current.generation,
            parent_invocation,
            &format!("try:{control_id}:{phase:?}:{index}"),
        ))?,
        node: JobNodeRef::try_from(node)?,
        kind: JobKind::ControlStep {
            control_id: control_id.to_owned(),
            parent_node: parent_node.to_owned(),
            phase,
            index,
        },
    })
}

fn resume_job(
    current: &ExecutionView,
    state: &TryRunState,
    parent_invocation: &str,
    now: DateTime<Utc>,
) -> Result<Job, CoreError> {
    let node = current
        .definition
        .nodes
        .iter()
        .find(|node| node.id == state.parent_node)
        .cloned()
        .unwrap_or_default();
    control_step_job(ControlStepJobInput {
        current,
        control_id: &state.control_id,
        parent_node: &state.parent_node,
        parent_invocation,
        phase: ControlStepPhase::Resume,
        index: 0,
        node,
        now,
    })
}

#[cfg(test)]
mod tests;

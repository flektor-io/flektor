//! Runs pre- and post-execution hooks for claimed node jobs.

use crate::application::plan::Planner;
use crate::contracts::ports::{CacheControlPort, NodeFactory, NodeRuntime};
use crate::domain::context::{ExecutionContext, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::node::{HookMoment, NodeDefinition, RunOutcome};
use crate::domain::state::{ExecutionView, Job, JobKind, JobNodeRef};
use crate::engine::boxed::boxed;
use crate::engine::completion::HookCompletionInput;
use crate::engine::core::RuntimeJobExt;
use crate::engine::execution::node::{
    FinishStage, PrepareStage, lifecycle_outcome_value, retry_inputs_for,
};
use crate::engine::suspension::suspension_limit_ms;
use crate::engine::{Engine, schema_mode};
use crate::execute::retry::AttemptResult;
use crate::execute::{
    OutputValidation, ResilienceContext, SecretDelivery,
    execute_with_resilience_resolving_with_inputs, lookup_factory, resolve_input_for_attempt,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio_util::sync::CancellationToken;

struct PreparedHookRun {
    prepare_stage: PrepareStage,
    moment: HookMoment,
    job: Job,
    claimed: ExecutionView,
    node_context: NodeContext,
    node: NodeDefinition,
    planner: Arc<Planner>,
    runtime: NodeRuntime,
    factory: NodeFactory,
    delivery: SecretDelivery,
    cache_control: Option<Arc<dyn CacheControlPort>>,
}

impl Engine {
    pub(crate) async fn handle_hook_run(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        let Some(prepared) = self.prepare_hook_run(context, job).await? else {
            return Ok(());
        };
        self.run_prepared_hook(context, prepared).await
    }

    async fn prepare_hook_run(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<Option<PreparedHookRun>, CoreError> {
        let moment = match job.kind {
            JobKind::Hook { moment } => moment,
            _ => {
                return Err(CoreError::Message {
                    message: "non-hook dispatched to hook runner".into(),
                });
            }
        };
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
            return Ok(None);
        };
        let prepare_stage = PrepareStage::start();
        let node = job.node_spec(&claimed);
        let claimed = self
            .materialize_view_outputs_for_node(&claim_context, &claimed, &node)
            .await?;
        let mut hook_metadata = claimed.metadata.clone();
        let now = self.clock.now();
        hook_metadata.now = Some(now);
        hook_metadata.metadata.insert(
            "__flektor_outcome".into(),
            lifecycle_outcome_value(&claimed, now),
        );
        let node_context =
            context.with_execution(&job.execution, &job.invocation_id, &hook_metadata);
        let mut hook_view = claimed.clone();
        hook_view.metadata = hook_metadata;
        let planner = self.new_planner_for_view(&hook_view)?;
        let runtime = self
            .node_runtime_for(&claimed.definition.workflow.id)
            .with_tools(claimed.definition.tools.clone());
        if let Some(error) = self.required_ports_error(&node, &runtime)? {
            self.release_claim(context, &claimed, &job.invocation_id)
                .await?;
            return Err(error);
        }
        let factory = lookup_factory(self.registry.as_ref(), &node)?;
        let planner = Arc::new(planner);
        let delivery = SecretDelivery::from_ports(&self.ports, &claimed.pins);
        let cache_control = runtime
            .execution_ports()
            .ok()
            .and_then(|ports| ports.cache_control_arc());
        Ok(Some(PreparedHookRun {
            prepare_stage,
            moment,
            job,
            claimed,
            node_context,
            node,
            planner,
            runtime,
            factory,
            delivery,
            cache_control,
        }))
    }

    async fn run_prepared_hook(
        &self,
        context: &NodeContext,
        prepared: PreparedHookRun,
    ) -> Result<(), CoreError> {
        let PreparedHookRun {
            prepare_stage,
            moment,
            job,
            claimed,
            node_context,
            node,
            planner,
            runtime,
            factory,
            delivery,
            cache_control,
        } = prepared;
        let output_validator = planner.hook_output_validator(moment).cloned().map(Arc::new);
        let resolver_context = node_context.clone();
        let node_for_resolver = Arc::new(node.clone());
        let resolver_planner = planner.clone();
        self.register_cancellation(
            &job.execution.execution_id,
            &job.invocation_id,
            &node_context.cancellation,
        );
        let heartbeat_stop = CancellationToken::new();
        let ownership_lost = Arc::new(AtomicBool::new(false));
        let heartbeat = self.start_heartbeat(
            &node_context,
            &job,
            heartbeat_stop.clone(),
            ownership_lost.clone(),
        );
        let mut persisted_job = job.clone();
        persisted_job.node = JobNodeRef::try_from(node.clone())?;
        drop(prepare_stage);
        let resilience_context = ResilienceContext::new(&node_context, &node, &runtime);
        let (outcome, attempt, run_err) = execute_with_resilience_resolving_with_inputs(
            &resilience_context,
            factory,
            OutputValidation {
                output_validator,
                schema_mode: schema_mode(&claimed.metadata),
            },
            retry_inputs_for(&claimed, &node, false),
            move |_| {
                let planner = resolver_planner.clone();
                let node = Arc::clone(&node_for_resolver);
                let delivery = delivery.clone();
                let cache_control = cache_control.clone();
                let resolver_context = resolver_context.clone();
                async move {
                    resolve_input_for_attempt(
                        &planner,
                        &node,
                        &delivery,
                        cache_control.as_deref(),
                        &resolver_context,
                    )
                    .await
                }
            },
        )
        .await;
        let _finish_stage = FinishStage::start();
        let result = self
            .persist_hook_outcome(
                &node_context,
                &persisted_job,
                &node,
                moment,
                outcome,
                &attempt,
                run_err.as_deref(),
            )
            .await;
        heartbeat_stop.cancel();
        drop(heartbeat);
        self.unregister_cancellation(&job.execution.execution_id, &job.invocation_id);
        if ownership_lost.load(Ordering::Acquire) {
            return Ok(());
        }
        if result.is_err() {
            self.release_claim(context, &claimed, &job.invocation_id)
                .await?;
        }
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Hook persistence receives independent job, node, lifecycle, outcome, attempt, and error data."
    )]
    async fn persist_hook_outcome(
        &self,
        node_context: &NodeContext,
        job: &Job,
        node: &NodeDefinition,
        moment: HookMoment,
        outcome: RunOutcome,
        attempt: &AttemptResult,
        run_err: Option<&str>,
    ) -> Result<(), CoreError> {
        match outcome {
            RunOutcome::Complete(output) => {
                boxed(|| {
                    self.persist_hook_complete(HookCompletionInput {
                        context: node_context,
                        job,
                        moment,
                        output: output.values,
                        variables: output.variables,
                        extension_state: output.extension_state,
                        run_err,
                        attempts: attempt.attempt,
                        max_attempts: attempt.max_attempts,
                        attempt_history: &attempt.history,
                    })
                })
                .await
            }
            RunOutcome::CompleteWithState { .. } => Err(CoreError::InvalidCommand {
                reason: "STATE cannot run as a lifecycle hook".into(),
            }),
            RunOutcome::ContinueAsNew(_) => Err(CoreError::InvalidCommand {
                reason: "CONTINUE_AS_NEW cannot run as a lifecycle hook".into(),
            }),
            RunOutcome::Suspend(request) => {
                let limit_ms = suspension_limit_ms(node, &request);
                boxed(|| {
                    self.persist_hook_suspend(
                        node_context,
                        job,
                        request,
                        limit_ms,
                        Default::default(),
                        Default::default(),
                    )
                })
                .await
            }
            RunOutcome::SuspendWithExtensionState {
                request,
                state_patch,
            } => {
                let limit_ms = suspension_limit_ms(node, &request);
                boxed(|| {
                    self.persist_hook_suspend(
                        node_context,
                        job,
                        request,
                        limit_ms,
                        state_patch,
                        Default::default(),
                    )
                })
                .await
            }
            RunOutcome::Control(_) => Err(CoreError::InvalidCommand {
                reason: "control nodes are not valid lifecycle hooks".into(),
            }),
        }
    }
}

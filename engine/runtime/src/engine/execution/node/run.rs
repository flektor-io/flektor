//! Handles execution and hook-run jobs after the engine claims them.

use crate::application::plan::Planner;
use crate::contracts::platform::{MonotonicInstant, TaskHandle};
use crate::contracts::ports::{
    ActivationIntent, AwakeableTokenDeliveryKey, ConnectorKey, DurablePromisePort,
    ExpressionFunctionConnectorKey, FlowControlAdmission, FlowControlLease, FlowControlStorePort,
    NodeFactory, NodeRuntime, TenantQuotaExceeded, WorkerActivationConnectorKey,
    WorkerActivationPort, WorkerActivationResult,
};
use crate::domain::context::{
    ExecutionContext, ExecutionRef, HOST_EXECUTION_AUTHORITY_METADATA_KEY, InvocationTarget,
    MAX_WORKFLOW_CALL_DEPTH, NODE_CACHE_METADATA_KEY, NodeContext, ProductScope,
};
use crate::domain::deployment::RolloutDecision;
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FailureBehavior, NodeFailure};
use crate::domain::expressions::ReferenceSet;
use crate::domain::extension::{
    AppendOnlyHistory, WorkflowExtensionJournal, WorkflowExtensionJournalPatch,
};
use crate::domain::node::{
    ExtensionStatePatch, ExtensionStatePatches, FlowControl, NodeDefinition, Operation, Output,
    PromiseCombinator, PromiseRef, RunOutcome, SingletonMode, SuspendRequest, WakeReason,
};
use crate::domain::runtime::{Idempotency, IdempotencyKey, invocation_effect_key};
use crate::domain::state::{
    ErrorEvent, ExecutionView, ExpressionFunctionMemoEntry, Job, JobKind, JobNodeRef,
    NodeStatesExt, PromiseState, PromiseView,
};
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::{
    AttemptStatus, NodeStatus, SkipReason, TraceCaptureSelection, TraceValuePolicy,
    VersionSelector, WorkflowStatus,
};
use crate::engine::boxed::boxed;
use crate::engine::core::{RuntimeJobExt, RuntimeTimelineExt};
use crate::engine::execution::node::{
    FinishStage, JobHandlingStage, PrepareStage, RunAttempt, RunJob, retry_inputs_for,
};
use crate::engine::{CompiledRedaction, Engine, StartOptions, flow_control, schema_mode};
use crate::engine_api::service::{
    Command, CommandMessage, Failure, InvocationTarget as ServiceInvocationTarget,
    NotificationMessage, ValueOrFailure,
};
use crate::engine_api::{
    WorkflowExecutionContext, WorkflowExecutionFailure, WorkflowExecutionOutcome, WorkflowOwnerKey,
};
use crate::execute::retry::{AttemptResult, FailureResolution};
use crate::execute::{
    OutputValidation, ResilienceContext, SecretDelivery,
    execute_with_resilience_resolving_with_functions, lookup_factory,
    resolve_input_for_attempt_with_expression_functions,
};
use crate::telemetry::Metrics;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned as DeDeserializeOwned;
use serde_json::Value;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::borrow::Cow as BorrowCow;
use std::collections::BTreeMap;
use std::io;
use std::mem::take as MemTake;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

mod extension;

const TENANT_ACTIVATION_RETRY_DELAY: Duration = Duration::from_millis(100);

#[derive(Default)]
struct JsonSizeCounter(usize);

impl io::Write for JsonSizeCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn serialized_json_size(value: &impl Serialize) -> usize {
    let mut counter = JsonSizeCounter::default();
    if serde_json::to_writer(&mut counter, value).is_ok() {
        counter.0
    } else {
        usize::MAX
    }
}

/// Operator metadata that carries the log level and redaction of the workflow.
const LOG_POLICY_METADATA_KEY: &str = "flektor.logPolicy";

struct InputTraceCaptureContext<'a> {
    view: &'a ExecutionView,
    node: &'a NodeDefinition,
    configured_budget: usize,
}

fn attach_failed_attempt_inputs(
    result: &mut AttemptResult,
    mut captured: BTreeMap<i32, serde_json::Map<String, Value>>,
    context: &InputTraceCaptureContext<'_>,
) {
    let view = context.view;
    let configured_budget = context.configured_budget;
    let budget = view
        .metadata
        .trace_capture_budget_bytes
        .unwrap_or(configured_budget);
    let mut remaining = budget.saturating_sub(
        view.metadata
            .trace_capture_budget_bytes_used
            .unwrap_or_else(|| captured_input_bytes(context)),
    );
    for node in view.nodes.values() {
        for attempt in &node.attempt_history {
            if let Some(input) = attempt.input.as_ref() {
                remaining = remaining.saturating_sub(serialized_json_size(input));
            }
        }
    }
    if view.metadata.include_node_outputs {
        let plan = CompiledRedaction::for_view(view);
        for node in view.nodes.values().filter(|node| {
            node.status == NodeStatus::Succeeded
                && view
                    .metadata
                    .capture_outputs_since
                    .is_none_or(|started| node.finished_at >= started)
        }) {
            let output = plan.redact(&Value::Object(node.output.as_ref().clone()));
            remaining = remaining.saturating_sub(serialized_json_size(&output));
        }
    }

    let legacy_enabled = view.metadata.capture_failed_attempt_inputs != Some(false);
    let explicit_capture = input_trace_capture_requested(context);
    let node_policy_capture =
        input_trace_policy(context).is_some_and(|policy| policy.enabled != Some(false));
    if node_policy_capture {
        // A declared node policy may displace lower-priority workflow-wide captures. The
        // completion reducer rebalances retained inputs against the shared budget.
        remaining = budget;
    }
    for attempt in &mut result.history {
        if attempt.status == AttemptStatus::Suspended {
            continue;
        }
        let legacy_capture = legacy_enabled
            && matches!(
                attempt.status,
                AttemptStatus::Failed | AttemptStatus::Retrying
            );
        if !explicit_capture && !legacy_capture {
            if matches!(
                attempt.status,
                AttemptStatus::Failed | AttemptStatus::Retrying
            ) && attempt.input.is_none()
            {
                attempt.input_capture_status = Some("omitted_policy".into());
            }
            continue;
        }
        if attempt.input.is_some() || attempt.input_capture_status.is_some() {
            continue;
        }
        let Some(input) = captured.remove(&attempt.attempt) else {
            attempt.input_capture_status = Some("omitted_policy".into());
            continue;
        };
        let bytes = serialized_json_size(&input);
        if bytes <= remaining {
            remaining -= bytes;
            attempt.input = Some(input);
            attempt.input_capture_status = Some(if explicit_capture {
                "projected".into()
            } else {
                "captured".into()
            });
        } else {
            attempt.input_capture_status = Some("omitted_budget".into());
        }
    }
}

fn input_trace_policy<'a>(context: &InputTraceCaptureContext<'a>) -> Option<&'a TraceValuePolicy> {
    context.node.trace.as_ref()?.input.as_ref()
}

fn input_trace_capture_requested(context: &InputTraceCaptureContext<'_>) -> bool {
    let view = context.view;
    let node = context.node;
    let node_policy = node.trace.as_ref().and_then(|trace| trace.input.as_ref());
    if node_policy.is_some_and(|policy| policy.enabled == Some(false)) {
        return false;
    }
    if node_policy.is_some() {
        return true;
    }
    view.definition
        .workflow
        .trace
        .as_ref()
        .and_then(|trace| trace.capture.as_ref())
        .is_some_and(|capture| capture.inputs == TraceCaptureSelection::All)
}

fn captured_input_bytes(context: &InputTraceCaptureContext<'_>) -> usize {
    context
        .view
        .nodes
        .values()
        .flat_map(|node| node.attempt_history.iter())
        .filter_map(|attempt| attempt.input.as_ref())
        .map(serialized_json_size)
        .fold(0, usize::saturating_add)
}

struct DeploymentPinnedWorkerActivationPort<'a> {
    inner: &'a dyn WorkerActivationPort,
    deployment_pin: Option<RolloutDecision>,
}

#[async_trait::async_trait]
impl WorkerActivationPort for DeploymentPinnedWorkerActivationPort<'_> {
    async fn activate(
        &self,
        mut intent: ActivationIntent,
    ) -> Result<WorkerActivationResult, CoreError> {
        intent.deployment_pin = self.deployment_pin.clone();
        self.inner.activate(intent).await
    }
}

struct NodeRun<'engine, 'context> {
    engine: &'engine Engine,
    context: &'context NodeContext,
    job: Job,
    claimed: ExecutionView,
    node_context: NodeContext,
    node_metadata: ExecutionContext,
    node: NodeDefinition,
    planner: Planner,
    prepare_stage: PrepareStage,
}

enum FlowControlStage<'engine> {
    Continue {
        port: Option<&'engine dyn FlowControlStorePort>,
        lease: Option<FlowControlLease>,
    },
    Finished,
}

struct GraphExecution<'engine, 'context> {
    engine: &'engine Engine,
    context: &'context NodeContext,
    job: Job,
    claimed: ExecutionView,
    node_context: NodeContext,
    node: NodeDefinition,
    planner: Arc<Planner>,
    runtime: NodeRuntime,
    factory: NodeFactory,
    flow_port: Option<&'engine dyn FlowControlStorePort>,
    flow_lease: Option<FlowControlLease>,
    heartbeat_stop: CancellationToken,
    ownership_lost: Arc<AtomicBool>,
    heartbeat: Option<TaskHandle>,
    persisted_job: Job,
}

struct NodeRunAttempt {
    outcome: RunOutcome,
    attempt: AttemptResult,
    run_err: Option<String>,
    expression_function_results: Vec<ExpressionFunctionMemoEntry>,
}

impl<'engine, 'context> NodeRun<'engine, 'context> {
    async fn prepare(
        engine: &'engine Engine,
        context: &'context NodeContext,
        job: Job,
        claim_context: NodeContext,
        claimed_view: ExecutionView,
    ) -> Result<Option<Self>, CoreError> {
        let prepare_stage = PrepareStage::start();
        let node = job.node_spec(&claimed_view);
        let referenced_nodes = ReferenceSet::collect_node_output_refs_in_map(&node.input);
        let materialized = engine
            .materialize_view_outputs_for_references(
                &claim_context,
                &claimed_view,
                &referenced_nodes,
            )
            .await?;
        let claimed = match materialized {
            BorrowCow::Borrowed(_) => claimed_view,
            BorrowCow::Owned(view) => view,
        };
        let mut node_metadata = claimed.metadata.clone();
        if let Some(authority) = context
            .execution
            .metadata
            .get(HOST_EXECUTION_AUTHORITY_METADATA_KEY)
        {
            node_metadata.metadata.insert(
                HOST_EXECUTION_AUTHORITY_METADATA_KEY.into(),
                authority.clone(),
            );
        }
        node_metadata.now = Some(engine.clock.now());
        let iteration_path = claimed
            .repeat_state(&job.node.id)
            .map(|state| vec![state.iteration])
            .unwrap_or_default();
        node_metadata.idempotency_key = invocation_effect_key(
            &claimed.metadata.scope,
            &job.execution,
            &job.node.id,
            &iteration_path,
            &job.invocation_id,
        )?;
        node_metadata.metadata.insert(
            "__flektor_node".into(),
            Value::String(job.node.id.to_string()),
        );
        node_metadata.metadata.insert(
            "__flektor_workflow_digest".into(),
            Value::String(claimed.definition_hash.to_string()),
        );
        if let Some(deployment_pin) = &claimed.pins.deployment {
            node_metadata.metadata.insert(
                "__flektor_deployment_pin".into(),
                serde_json::to_value(deployment_pin).map_err(|_| CoreError::InvalidCommand {
                    reason: "encode execution deployment pin".into(),
                })?,
            );
        } else {
            node_metadata.metadata.remove("__flektor_deployment_pin");
        }
        let node_context =
            context.with_execution(&job.execution, &job.invocation_id, &node_metadata);

        let projection_started = MonotonicInstant::now();
        let statuses = claimed.nodes.status_map();
        let outputs = referenced_nodes
            .iter()
            .filter_map(|name| {
                claimed
                    .nodes
                    .get(name)
                    .map(|node| (name.clone(), node.output.as_ref().clone()))
            })
            .collect();
        Metrics::state_projection_observed(projection_started.elapsed());
        let mut planner = engine.new_planner_for_view(&claimed)?;
        let mut planner_context = node_context.execution.clone();
        let cached_nodes = claimed
            .nodes
            .iter()
            .filter_map(|(node_id, state)| {
                (state.status == NodeStatus::Succeeded)
                    .then(|| {
                        state
                            .attempt_history
                            .iter()
                            .rev()
                            .find_map(|attempt| attempt.cache.as_ref())
                            .map(|cache| (node_id.clone(), cache.expression_value()))
                    })
                    .flatten()
            })
            .collect::<serde_json::Map<_, _>>();
        if !cached_nodes.is_empty() {
            planner_context
                .metadata
                .insert(NODE_CACHE_METADATA_KEY.into(), Value::Object(cached_nodes));
        }
        planner.set_execution_context(planner_context);
        let restore_started = MonotonicInstant::now();
        planner.restore(&statuses, outputs);
        Metrics::planner_restore_observed(restore_started.elapsed());
        let expected_status = match &job.kind {
            JobKind::ExtensionWake { extension_id, .. }
                if claimed.program.as_ref().is_some_and(|program| {
                    program.owner_key != WorkflowOwnerKey::GRAPH
                        && program.owner_key == *extension_id
                }) =>
            {
                NodeStatus::Running
            }
            JobKind::ExtensionWake { .. } => NodeStatus::Waiting,
            _ => NodeStatus::Running,
        };
        if statuses.get(job.node.id.as_ref()) != Some(&expected_status) {
            engine
                .release_claim(context, &claimed, &job.invocation_id)
                .await?;
            return Ok(None);
        }

        Ok(Some(Self {
            engine,
            context,
            job,
            claimed,
            node_context,
            node_metadata,
            node,
            planner,
            prepare_stage,
        }))
    }

    async fn dispatch_extension(&self) -> Result<bool, CoreError> {
        if !self
            .claimed
            .program
            .as_ref()
            .is_some_and(|program| program.owner_key != WorkflowOwnerKey::GRAPH)
        {
            return Ok(true);
        }

        match self
            .engine
            .admit_tenant_activation(&self.node_context, &self.claimed, &self.job)
            .await
        {
            Ok(Some(_)) => {
                self.engine
                    .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                    .await?;
                self.engine
                    .queue
                    .enqueue_after(
                        self.context,
                        self.job.clone(),
                        TENANT_ACTIVATION_RETRY_DELAY,
                    )
                    .await?;
                return Ok(false);
            }
            Err(error) => {
                self.engine
                    .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                    .await?;
                return Err(error);
            }
            Ok(None) => {}
        }
        let result = self
            .engine
            .handle_workflow_extension_run(
                self.context,
                &self.node_context,
                &self.job,
                &self.node,
                &self.planner,
                &self.claimed,
            )
            .await;
        self.engine
            .release_tenant_activation(&self.node_context, &self.claimed, &self.job)
            .await?;
        result?;
        Ok(false)
    }

    async fn flow_control_stage(&mut self) -> Result<FlowControlStage<'engine>, CoreError> {
        let Some(policy) = self.node.flow_control.clone() else {
            return Ok(FlowControlStage::Continue {
                port: None,
                lease: None,
            });
        };
        let Some(port) = self.engine.durable_ports()?.flow_control() else {
            self.engine
                .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                .await?;
            return Err(CoreError::AdapterNotConfigured {
                adapter: "FlowControlStorePort is required for flowControl".into(),
            });
        };
        let admission = match self.request_flow_admission(port, &policy).await {
            Ok(Some(admission)) => admission,
            Ok(None) => {
                self.engine
                    .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                    .await?;
                return Ok(FlowControlStage::Finished);
            }
            Err(error) => {
                self.engine
                    .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                    .await?;
                return Err(error);
            }
        };
        self.apply_flow_admission(port, &policy, admission).await
    }

    async fn request_flow_admission(
        &self,
        port: &dyn FlowControlStorePort,
        policy: &FlowControl,
    ) -> Result<Option<FlowControlAdmission>, CoreError> {
        if let Some(token) = self.job.node.flow_control_token.as_deref() {
            if policy.debounce.is_none() {
                return Err(CoreError::InvalidCommand {
                    reason: "flow-control debounce token requires a debounce policy".into(),
                });
            }
            return port
                .flush_debounce(&self.node_context, token, self.engine.clock.now())
                .await;
        }
        let resolved = self.planner.resolve_input(&self.node)?;
        let request = flow_control::request(flow_control::FlowControlRequest {
            policy,
            event: &Value::Object(resolved.values.clone()),
            execution: &self.job.execution,
            metadata: &self.node_metadata,
            workflow_id: &self.claimed.definition.workflow.id,
            directive_id: &format!("node:{}", self.node.id),
            payload: Some(Value::Object(resolved.values)),
            idempotency_key: None,
            now: self.engine.clock.now(),
        })?;
        port.admit(&self.node_context, request).await.map(Some)
    }

    async fn apply_flow_admission(
        &mut self,
        port: &'engine dyn FlowControlStorePort,
        policy: &FlowControl,
        admission: FlowControlAdmission,
    ) -> Result<FlowControlStage<'engine>, CoreError> {
        match admission {
            FlowControlAdmission::Granted {
                lease,
                replaced,
                payload,
            } => {
                if let Some(payload) = payload {
                    let Some(input) = payload.as_object() else {
                        port.release(&self.node_context, lease.clone()).await?;
                        self.engine
                            .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                            .await?;
                        return Err(CoreError::InvalidCommand {
                            reason: "flow-control debounce payload must be an object".into(),
                        });
                    };
                    self.node.input.clone_from(input);
                }
                if let Some(previous) = replaced
                    && let Some(singleton) = policy.singleton.as_ref()
                    && matches!(singleton.mode, SingletonMode::Cancel)
                {
                    let previous_context =
                        self.context
                            .with_execution(&previous, "", &self.claimed.metadata);
                    self.engine.cancel_active_execution(&previous.execution_id);
                    if let Err(error) = self
                        .engine
                        .cancel(
                            &previous_context,
                            &previous,
                            singleton.reason.clone().unwrap_or_default(),
                        )
                        .await
                    {
                        port.release(&self.node_context, lease.clone()).await?;
                        self.engine
                            .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                            .await?;
                        return Err(error);
                    }
                }
                if let Err(error) = port.confirm(&self.node_context, lease.clone()).await {
                    port.release(&self.node_context, lease).await?;
                    self.engine
                        .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                        .await?;
                    return Err(error);
                }
                Ok(FlowControlStage::Continue {
                    port: Some(port),
                    lease: Some(lease),
                })
            }
            FlowControlAdmission::Rejected { retry_at, .. } => {
                let delay = retry_at
                    .and_then(|at| (at - self.engine.clock.now()).to_std().ok())
                    .unwrap_or_else(|| Duration::from_millis(1));
                let enqueue = self
                    .engine
                    .queue
                    .enqueue_after(self.context, self.job.clone(), delay)
                    .await;
                self.engine
                    .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                    .await?;
                enqueue?;
                Ok(FlowControlStage::Finished)
            }
            FlowControlAdmission::Skipped => {
                self.engine
                    .persist_flow_control_skip(
                        &self.node_context,
                        &self.job,
                        SkipReason::FlowControl {
                            policy: policy.kind()?.as_str().into(),
                        },
                    )
                    .await?;
                Ok(FlowControlStage::Finished)
            }
            FlowControlAdmission::Deferred { token, due_at, .. } => {
                let delay = (due_at - self.engine.clock.now())
                    .to_std()
                    .unwrap_or(Duration::ZERO);
                let mut deferred_job = self.job.clone();
                deferred_job.node.flow_control_token = Some(token);
                let enqueue = self
                    .engine
                    .queue
                    .enqueue_after(self.context, deferred_job, delay)
                    .await;
                self.engine
                    .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                    .await?;
                enqueue?;
                Ok(FlowControlStage::Finished)
            }
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "A flow-control lease can only be returned with its configured port."
    )]
    async fn prepare_graph_execution(
        self,
        flow_port: Option<&'engine dyn FlowControlStorePort>,
        flow_lease: Option<FlowControlLease>,
    ) -> Result<Option<Box<GraphExecution<'engine, 'context>>>, CoreError> {
        let Self {
            engine,
            context,
            job,
            claimed,
            node_context,
            node,
            planner,
            prepare_stage,
            ..
        } = self;
        let runtime = engine
            .node_runtime_for(&claimed.definition.workflow.id)
            .with_tools(claimed.definition.tools.clone());
        let required_ports = match engine.required_ports_error(&node, &runtime) {
            Ok(required_ports) => required_ports,
            Err(error) => Some(error),
        };
        if let Some(error) = required_ports {
            if let Some(lease) = &flow_lease {
                flow_port
                    .expect("flow-control port is configured")
                    .release(&node_context, lease.clone())
                    .await?;
            }
            engine
                .release_claim(context, &claimed, &job.invocation_id)
                .await?;
            return Err(error);
        }
        let factory = match lookup_factory(engine.registry.as_ref(), &node) {
            Ok(factory) => factory,
            Err(error) => {
                if let Some(lease) = &flow_lease {
                    flow_port
                        .expect("flow-control port is configured")
                        .release(&node_context, lease.clone())
                        .await?;
                }
                engine
                    .release_claim(context, &claimed, &job.invocation_id)
                    .await?;
                return Err(error);
            }
        };
        let planner = Arc::new(planner);
        engine.register_cancellation(
            &job.execution.execution_id,
            &job.invocation_id,
            &node_context.cancellation,
        );
        let heartbeat_stop = CancellationToken::new();
        let ownership_lost = Arc::new(AtomicBool::new(false));
        let heartbeat = engine.start_heartbeat(
            &node_context,
            &job,
            heartbeat_stop.clone(),
            ownership_lost.clone(),
        );
        let mut persisted_job = job.clone();
        persisted_job.node = JobNodeRef::try_from(node.clone())?;
        drop(prepare_stage);

        match engine
            .admit_tenant_activation(&node_context, &claimed, &job)
            .await
        {
            Ok(Some(_)) => {
                if let (Some(lease), Some(flow_port)) = (&flow_lease, flow_port) {
                    flow_port.release(&node_context, lease.clone()).await?;
                }
                engine
                    .release_claim(context, &claimed, &job.invocation_id)
                    .await?;
                engine
                    .queue
                    .enqueue_after(context, job.clone(), TENANT_ACTIVATION_RETRY_DELAY)
                    .await?;
                return Ok(None);
            }
            Err(error) => {
                if let (Some(lease), Some(flow_port)) = (&flow_lease, flow_port) {
                    flow_port.release(&node_context, lease.clone()).await?;
                }
                engine
                    .release_claim(context, &claimed, &job.invocation_id)
                    .await?;
                return Err(error);
            }
            Ok(None) => {}
        }

        Ok(Some(Box::new(GraphExecution {
            engine,
            context,
            job,
            claimed,
            node_context,
            node,
            planner,
            runtime,
            factory,
            flow_port,
            flow_lease,
            heartbeat_stop,
            ownership_lost,
            heartbeat: Some(heartbeat),
            persisted_job,
        })))
    }
}

impl<'engine, 'context> GraphExecution<'engine, 'context> {
    async fn execute(self: Box<Self>) -> Result<(), CoreError> {
        let attempt = boxed(|| self.execute_attempt()).await;
        boxed(|| self.complete(attempt)).await
    }

    /// Tells an operator that logs outside the engine which level the Host keeps and which
    /// fields the workflow declares as sensitive.
    fn operator_context(&self) -> BorrowCow<'_, NodeContext> {
        let logs = matches!(self.node.operation, Operation::Custom(_))
            && self
                .engine
                .telemetry_ports()
                .ok()
                .is_some_and(|ports| ports.log_sink().is_some());
        if !logs {
            return BorrowCow::Borrowed(&self.node_context);
        }
        let mut policy = CompiledRedaction::for_view(&self.claimed).log_policy();
        if let Some(level) = self.runtime.ports.minimum_log_level {
            policy["minimumLevel"] = json!(level);
        }
        let mut context = self.node_context.clone();
        context
            .execution
            .metadata
            .insert(LOG_POLICY_METADATA_KEY.into(), policy);
        BorrowCow::Owned(context)
    }

    async fn execute_attempt(&self) -> NodeRunAttempt {
        let node_for_resolver = Arc::new(self.node.clone());
        let delivery = SecretDelivery::from_ports(&self.engine.ports, &self.claimed.pins);
        let cache_control = self
            .runtime
            .execution_ports()
            .ok()
            .and_then(|ports| ports.cache_control_arc());
        let expression_function_port = self
            .engine
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .ok();
        let recorded_function_results = self
            .claimed
            .timeline
            .recorded_expression_function_results(&self.node.id);
        let function_memo_engine = self.engine;
        let function_memo_job = self.job.clone();
        let resolver_context = self.node_context.clone();
        let validator_started = MonotonicInstant::now();
        let output_validator = self
            .planner
            .output_validator(&self.node.id)
            .cloned()
            .map(Arc::new);
        Metrics::output_validator_observed(validator_started.elapsed());
        let schema_mode = schema_mode(&self.claimed.metadata);
        let resolver_planner = self.planner.clone();
        let capture_inputs = Arc::new(AsyncMutex::new(BTreeMap::new()));
        let resolver_capture_inputs = Arc::clone(&capture_inputs);
        let input_trace_capture = InputTraceCaptureContext {
            view: &self.claimed,
            node: &self.node,
            configured_budget: self.runtime.ports.limits.trace_capture_bytes,
        };
        let capture_enabled = self.claimed.metadata.capture_failed_attempt_inputs != Some(false)
            || input_trace_capture_requested(&input_trace_capture);
        let explicit_input_capture = input_trace_capture_requested(&input_trace_capture);
        let input_trace_policy = input_trace_policy(&input_trace_capture).cloned();
        let redaction_plan = CompiledRedaction::for_view(&self.claimed);
        let operator_context = self.operator_context();
        let resilience_context =
            ResilienceContext::new(&operator_context, &self.node, &self.runtime);
        let (outcome, mut attempt, run_err, expression_function_results) =
            Box::pin(execute_with_resilience_resolving_with_functions(
                &resilience_context,
                self.factory.clone(),
                OutputValidation {
                    output_validator,
                    schema_mode,
                },
                retry_inputs_for(&self.claimed, &self.node, true),
                Some(self.planner.function_resolver_arc()),
                move |attempt_number| {
                    let planner = resolver_planner.clone();
                    let node = Arc::clone(&node_for_resolver);
                    let delivery = delivery.clone();
                    let cache_control = cache_control.clone();
                    let expression_function_port = expression_function_port.clone();
                    let recorded_function_results = recorded_function_results.clone();
                    let function_memo_engine = function_memo_engine;
                    let function_memo_job = function_memo_job.clone();
                    let resolver_context = resolver_context.clone();
                    let capture_inputs = Arc::clone(&resolver_capture_inputs);
                    let redaction_plan = Arc::clone(&redaction_plan);
                    let input_trace_policy = input_trace_policy.clone();
                    let explicit_capture = explicit_input_capture;
                    async move {
                        let input = resolve_input_for_attempt_with_expression_functions(
                            &planner,
                            &node,
                            &delivery,
                            planner.execution_snapshot_for(&node),
                            cache_control.as_deref(),
                            &resolver_context,
                            expression_function_port.clone(),
                            &recorded_function_results,
                        )
                        .await?;
                        function_memo_engine
                            .persist_expression_function_results(
                                &resolver_context,
                                &function_memo_job,
                                &input.expression_function_results,
                            )
                            .await?;
                        if capture_enabled {
                            let resolved = Value::Object(input.values.clone());
                            let secret_redacted = input.secret_scope.as_ref().map_or_else(
                                || resolved.clone(),
                                |scope| scope.redact_value(&resolved),
                            );
                            let api_redacted = redaction_plan.redact(&secret_redacted);
                            let projected = if explicit_capture {
                                input_trace_policy
                                    .as_ref()
                                    .map_or(api_redacted.clone(), |policy| {
                                        policy.mask_and_project(&api_redacted)
                                    })
                            } else {
                                api_redacted
                            };
                            if let Value::Object(values) = projected {
                                capture_inputs.lock().await.insert(attempt_number, values);
                            }
                        }
                        Ok(input)
                    }
                },
            ))
            .await;
        let captured_inputs = MemTake(&mut *capture_inputs.lock().await);
        attach_failed_attempt_inputs(&mut attempt, captured_inputs, &input_trace_capture);
        NodeRunAttempt {
            outcome,
            attempt,
            run_err,
            expression_function_results,
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "A flow-control lease can only be returned with its configured port."
    )]
    async fn complete(mut self: Box<Self>, run: NodeRunAttempt) -> Result<(), CoreError> {
        let _finish_stage = FinishStage::start();
        let NodeRunAttempt {
            outcome,
            attempt,
            run_err,
            expression_function_results,
        } = run;
        if self.ownership_lost.load(Ordering::Acquire) {
            self.heartbeat_stop.cancel();
            drop(self.heartbeat.take());
            self.engine
                .unregister_cancellation(&self.job.execution.execution_id, &self.job.invocation_id);
            self.engine
                .release_tenant_activation(&self.node_context, &self.claimed, &self.job)
                .await?;
            return Ok(());
        }

        if run_err.is_none()
            && let RunOutcome::ContinueAsNew(request) = outcome
        {
            let result = self
                .engine
                .persist_continue_as_new(&self.node_context, &self.job, request)
                .await;
            self.heartbeat_stop.cancel();
            drop(self.heartbeat.take());
            if let Some(lease) = self.flow_lease.take() {
                self.flow_port
                    .expect("flow-control port is configured")
                    .release(&self.node_context, lease)
                    .await?;
            }
            self.engine
                .release_tenant_activation(&self.node_context, &self.claimed, &self.job)
                .await?;
            return result;
        }

        let persist = self.engine.persist_run_outcome(
            RunJob {
                context: &self.node_context,
                job: &self.persisted_job,
            },
            &self.node,
            &self.planner,
            &self.claimed,
            outcome,
            RunAttempt {
                run_err: run_err.as_deref(),
                attempt,
                expression_function_results,
            },
        );
        let result = Box::pin(persist).await;
        self.heartbeat_stop.cancel();
        drop(self.heartbeat.take());
        self.engine
            .unregister_cancellation(&self.job.execution.execution_id, &self.job.invocation_id);
        if self.ownership_lost.load(Ordering::Acquire) {
            return Ok(());
        }
        if result.is_err() {
            self.engine
                .release_claim(self.context, &self.claimed, &self.job.invocation_id)
                .await?;
        }
        if let Some(lease) = self.flow_lease.take() {
            let release = if result.is_err() {
                true
            } else {
                self.engine
                    .store
                    .load(self.context, &self.job.execution)
                    .await?
                    .and_then(|view| {
                        view.nodes
                            .get(self.job.node.id.as_ref())
                            .map(|node| node.status)
                    })
                    .is_some_and(NodeStatus::is_terminal)
            };
            if release {
                self.flow_port
                    .expect("flow-control port is configured")
                    .release(&self.node_context, lease)
                    .await?;
            }
        }
        self.engine
            .release_tenant_activation(&self.node_context, &self.claimed, &self.job)
            .await?;
        result
    }
}

impl Engine {
    async fn admit_tenant_activation(
        &self,
        context: &NodeContext,
        claimed: &ExecutionView,
        job: &Job,
    ) -> Result<Option<TenantQuotaExceeded>, CoreError> {
        let Some(flow_control) = self.ports.flow_control.as_deref() else {
            if self
                .ports
                .tenant_quota_defaults
                .max_concurrent_activations
                .is_some()
            {
                return Err(CoreError::AdapterNotConfigured {
                    adapter: "FlowControlStorePort.tenant_quotas".into(),
                });
            }
            return Ok(None);
        };
        flow_control
            .admit_tenant_activation(
                context,
                &claimed.metadata.scope.organization_id,
                &job.execution,
                &job.invocation_id,
                &self.ports.tenant_quota_defaults,
                self.clock.now(),
            )
            .await
    }

    async fn release_tenant_activation(
        &self,
        context: &NodeContext,
        claimed: &ExecutionView,
        job: &Job,
    ) -> Result<(), CoreError> {
        let Some(flow_control) = self.ports.flow_control.as_deref() else {
            return Ok(());
        };
        flow_control
            .release_tenant_activation(
                context,
                &claimed.metadata.scope.organization_id,
                &job.execution,
                &job.invocation_id,
                self.clock.now(),
            )
            .await
    }

    /// Runs a pure successor in process against the chain's uncommitted `view`, without a claim,
    /// queue round trip, tenant admission, or heartbeat. Returns `false` when it did not run.
    pub(crate) async fn run_inline(
        &self,
        context: &NodeContext,
        job: Job,
        view: ExecutionView,
    ) -> Result<bool, CoreError> {
        if view.nodes.get(job.node.id.as_ref()).map(|node| node.status) != Some(NodeStatus::Running)
            || !job.is_current_in(&view)
        {
            return Ok(false);
        }
        let claim_metadata = ExecutionContext {
            execution: job.execution.clone(),
            invocation_id: job.invocation_id.to_string(),
            namespace: job.namespace.clone(),
            environment: job.environment.clone(),
            ..Default::default()
        };
        let claim_context =
            context.with_execution(&job.execution, &job.invocation_id, &claim_metadata);
        let Some(run) = boxed(|| NodeRun::prepare(self, context, job, claim_context, view)).await?
        else {
            return Ok(false);
        };
        let NodeRun {
            engine,
            context,
            job,
            claimed,
            node_context,
            node,
            planner,
            ..
        } = run;
        let runtime = engine
            .node_runtime_for(&claimed.definition.workflow.id)
            .with_tools(claimed.definition.tools.clone());
        if let Some(error) = engine.required_ports_error(&node, &runtime)? {
            return Err(error);
        }
        let factory = lookup_factory(engine.registry.as_ref(), &node)?;
        let mut persisted_job = job.clone();
        persisted_job.node = JobNodeRef::try_from(node.clone())?;
        let execution = Box::new(GraphExecution {
            engine,
            context,
            job,
            claimed,
            node_context,
            node,
            planner: Arc::new(planner),
            runtime,
            factory,
            flow_port: None,
            flow_lease: None,
            heartbeat_stop: CancellationToken::new(),
            ownership_lost: Arc::new(AtomicBool::new(false)),
            heartbeat: None,
            persisted_job,
        });
        let NodeRunAttempt {
            outcome,
            attempt,
            run_err,
            expression_function_results,
        } = boxed(|| execution.execute_attempt()).await;
        let persist = engine.persist_run_outcome(
            RunJob {
                context: &execution.node_context,
                job: &execution.persisted_job,
            },
            &execution.node,
            &execution.planner,
            &execution.claimed,
            outcome,
            RunAttempt {
                run_err: run_err.as_deref(),
                attempt,
                expression_function_results,
            },
        );
        Box::pin(persist).await?;
        Ok(true)
    }

    pub(crate) async fn handle_run(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        self.handle_run_from(context, job, None).await
    }

    /// Runs `job`, letting the claim start from `preloaded`; see [`Engine::claim_from`].
    pub(crate) async fn handle_run_from(
        &self,
        context: &NodeContext,
        job: Job,
        preloaded: Option<ExecutionView>,
    ) -> Result<(), CoreError> {
        let _stage = JobHandlingStage::start();
        let claim_metadata = ExecutionContext {
            execution: job.execution.clone(),
            invocation_id: job.invocation_id.to_string(),
            namespace: job.namespace.clone(),
            environment: job.environment.clone(),
            ..Default::default()
        };
        let claim_context =
            context.with_execution(&job.execution, &job.invocation_id, &claim_metadata);
        let Some(claimed_view) = boxed(|| self.claim_from(&claim_context, &job, preloaded)).await?
        else {
            return Ok(());
        };

        if (claimed_view.control.cancellation_requested
            && !matches!(job.kind, JobKind::Compensate { .. }))
            || claimed_view.control.pause_requested
        {
            self.release_claim(context, &claimed_view, &job.invocation_id)
                .await?;
            return Ok(());
        }
        // Keep the 101 KiB preparation future off the consumer's executor stack.
        let Some(run) =
            boxed(|| NodeRun::prepare(self, context, job, claim_context, claimed_view)).await?
        else {
            return Ok(());
        };
        // The borrowed dispatch future still keeps the 100 KiB run state live in this future.
        if !boxed(|| run.dispatch_extension()).await? {
            return Ok(());
        }
        let mut run = run;
        let FlowControlStage::Continue {
            port: flow_port,
            lease: flow_lease,
        } = boxed(|| run.flow_control_stage()).await?
        else {
            return Ok(());
        };
        let Some(graph_execution) =
            boxed(|| run.prepare_graph_execution(flow_port, flow_lease)).await?
        else {
            return Ok(());
        };
        // Keep the measured 112 KiB graph-execution future on the heap while it is polled.
        boxed(|| graph_execution.execute()).await
    }
}

struct ActivationInput;

impl ActivationInput {
    fn for_job(kind: &JobKind, event: &JsonMap) -> Value {
        match kind {
            JobKind::ExtensionWake {
                reason: WakeReason::Event,
                payload,
                ..
            } if payload.payload.contains_key("__flektorMessage") => {
                Value::Object(payload.payload.clone())
            }
            _ => Value::Object(event.clone()),
        }
    }
}

fn decode_extension_value<T: DeDeserializeOwned>(
    state: &JsonMap,
    key: &str,
) -> Result<Option<T>, CoreError> {
    state
        .get(key)
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_error| CoreError::InvalidCommand {
            reason: format!(
                "invalid workflow journal state: {error}",
                error = "<redacted>"
            ),
        })
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExtensionPendingSleep {
    command_index: u32,
    completion_id: u32,
    wake_at: DateTime<Utc>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ExtensionPendingCall {
    command_index: u32,
    completion_id: u32,
    execution: ExecutionRef,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ExtensionPendingPromise {
    command_index: u32,
    completion_id: u32,
    promise: PromiseRef,
}

const AWAKEABLE_TOKEN_DELIVERY_MARKER: &str =
    "application/vnd.flektor.awakeable-token-delivery+json";

fn awakeable_token_delivery_marker(
    key: &AwakeableTokenDeliveryKey,
) -> Result<ValueOrFailure, CoreError> {
    Ok(ValueOrFailure::Value {
        bytes: serde_json::to_vec(key).map_err(|_error| CoreError::InvalidCommand {
            reason: format!(
                "awakeable delivery marker encoding failed: {error}",
                error = "<redacted>"
            ),
        })?,
        content_type: AWAKEABLE_TOKEN_DELIVERY_MARKER.into(),
    })
}

fn awakeable_token_delivery_key(
    result: &ValueOrFailure,
) -> Result<Option<AwakeableTokenDeliveryKey>, CoreError> {
    let ValueOrFailure::Value {
        bytes,
        content_type,
    } = result
    else {
        return Ok(None);
    };
    if content_type != AWAKEABLE_TOKEN_DELIVERY_MARKER {
        return Ok(None);
    }
    serde_json::from_slice(bytes)
        .map(Some)
        .map_err(|_error| CoreError::InvalidCommand {
            reason: format!("invalid awakeable marker: {error}", error = "<redacted>"),
        })
}

fn append_extension_notification(
    notifications: &mut AppendOnlyHistory<NotificationMessage>,
    notification: NotificationMessage,
) -> Result<(), CoreError> {
    if let Some(existing) = notifications
        .iter()
        .find(|existing| existing.completion_id == notification.completion_id)
    {
        if existing != &notification {
            return Err(CoreError::InvalidCommand {
                reason: "workflow notification changed during activation replay".into(),
            });
        }
        return Ok(());
    }
    notifications.append_owned(vec![notification]);
    Ok(())
}

fn append_extension_pending_call(
    pending: &mut Vec<ExtensionPendingCall>,
    call: ExtensionPendingCall,
) -> Result<(), CoreError> {
    if let Some(existing) = pending
        .iter()
        .find(|existing| existing.command_index == call.command_index)
    {
        if existing != &call {
            return Err(CoreError::InvalidCommand {
                reason: "workflow child call changed during activation replay".into(),
            });
        }
        return Ok(());
    }
    pending.push(call);
    Ok(())
}

fn append_extension_pending_promise(
    pending: &mut Vec<ExtensionPendingPromise>,
    promise: ExtensionPendingPromise,
) -> Result<(), CoreError> {
    if let Some(existing) = pending
        .iter()
        .find(|existing| existing.command_index == promise.command_index)
    {
        if existing != &promise {
            return Err(CoreError::InvalidCommand {
                reason: "workflow promise wait changed during activation replay".into(),
            });
        }
        return Ok(());
    }
    pending.push(promise);
    Ok(())
}

fn extension_promise_result(view: &PromiseView) -> Result<ValueOrFailure, CoreError> {
    match &view.state {
        PromiseState::Resolved { value, .. } => Ok(ValueOrFailure::Value {
            bytes: serde_json::to_vec(value).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?,
            content_type: "application/json".into(),
        }),
        PromiseState::Rejected { error, .. } => Ok(ValueOrFailure::Failure(Failure {
            code: error.code.to_string(),
            message: error.message.clone(),
            retryable: false,
        })),
        PromiseState::Expired { .. } => Ok(ValueOrFailure::Failure(Failure {
            code: "PROMISE_EXPIRED".into(),
            message: "durable promise expired before it was resolved".into(),
            retryable: false,
        })),
        PromiseState::Cancelled { reason, .. } => Ok(ValueOrFailure::Failure(Failure {
            code: "PROMISE_CANCELLED".into(),
            message: reason.clone(),
            retryable: false,
        })),
        PromiseState::Pending { .. } => Err(CoreError::InvalidCommand {
            reason: "pending promise has no completion result".into(),
        }),
    }
}

fn extension_suspend_request(
    pending_sleep: Option<&ExtensionPendingSleep>,
    pending_calls: &[ExtensionPendingCall],
    pending_promises: &[ExtensionPendingPromise],
    now: DateTime<Utc>,
    duration: Duration,
) -> SuspendRequest {
    if pending_promises.is_empty() {
        return SuspendRequest::Timer { duration };
    }
    if pending_promises.len() == 1 && pending_sleep.is_none() && pending_calls.is_empty() {
        return SuspendRequest::Promise {
            promise: pending_promises[0].promise.clone(),
            timeout: None,
        };
    }
    let mut members = pending_promises
        .iter()
        .map(|pending| PromiseCombinator::Promise(pending.promise.clone()))
        .collect::<Vec<_>>();
    if let Some(sleep) = pending_sleep {
        members.push(PromiseCombinator::Timer {
            wake_at: sleep.wake_at,
        });
    }
    if !pending_calls.is_empty() {
        let wake_at = now
            + chrono::Duration::from_std(duration)
                .unwrap_or_else(|_| chrono::Duration::milliseconds(duration.as_millis() as i64));
        members.push(PromiseCombinator::Timer { wake_at });
    }
    SuspendRequest::PromiseComposition {
        composition: PromiseCombinator::Any(members),
        timeout: None,
    }
}

fn pending_wake_delay(
    sleep: Option<&ExtensionPendingSleep>,
    pending_calls: &[ExtensionPendingCall],
    now: DateTime<Utc>,
) -> Duration {
    let sleep_delay = sleep
        .map(|sleep| (sleep.wake_at - now).to_std().unwrap_or_default())
        .filter(|delay| !delay.is_zero());
    match (!pending_calls.is_empty(), sleep_delay) {
        (true, Some(sleep_delay)) => sleep_delay.min(Duration::from_millis(25)),
        (true, None) => Duration::from_millis(25),
        (false, Some(sleep_delay)) => sleep_delay,
        (false, None) => Duration::from_millis(1),
    }
}

fn extension_child_result(child: &ExecutionView) -> Result<ValueOrFailure, CoreError> {
    match child.status {
        WorkflowStatus::Succeeded | WorkflowStatus::Compensated => {
            let output = child
                .definition
                .resolve_terminal_with_variables(&child.nodes, &child.variables)?
                .map_or_else(JsonMap::new, |result| result.payload);
            Ok(ValueOrFailure::Value {
                bytes: serde_json::to_vec(&Value::Object(output)).map_err(|error| {
                    CoreError::InvalidCommand {
                        reason: error.to_string(),
                    }
                })?,
                content_type: "application/json".into(),
            })
        }
        status => Ok(ValueOrFailure::Failure(Failure {
            code: format!("workflow_{}", status.as_str()),
            message: child
                .termination_error
                .clone()
                .unwrap_or_else(|| format!("child workflow ended with status {status}")),
            retryable: false,
        })),
    }
}

struct ExtensionStatePatchInput<'a> {
    owner_key: &'a str,
    commands_append: &'a Arc<Vec<CommandMessage>>,
    notifications: &'a AppendOnlyHistory<NotificationMessage>,
    notifications_before: usize,
    opaque_state: &'a [u8],
    observed_cursor: u32,
    state: &'a JsonMap,
    pending_sleep: Option<ExtensionPendingSleep>,
    pending_calls: &'a [ExtensionPendingCall],
    pending_promises: &'a [ExtensionPendingPromise],
}

fn extension_state_patch(
    input: ExtensionStatePatchInput<'_>,
) -> Result<ExtensionStatePatches, CoreError> {
    let ExtensionStatePatchInput {
        owner_key,
        commands_append,
        notifications,
        notifications_before,
        opaque_state,
        observed_cursor,
        state,
        pending_sleep,
        pending_calls,
        pending_promises,
    } = input;
    let mut set = JsonMap::new();
    set.insert("__flektor_state".into(), Value::Object(state.clone()));
    set.insert("__flektor_pending_calls".into(), json!(pending_calls));
    set.insert("__flektor_pending_promises".into(), json!(pending_promises));
    let unset = if let Some(pending_sleep) = pending_sleep {
        set.insert(
            "__flektor_pending_sleep".into(),
            serde_json::to_value(pending_sleep).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?,
        );
        Vec::new()
    } else {
        vec!["__flektor_pending_sleep".into()]
    };
    if notifications_before > notifications.len() {
        return Err(CoreError::ExecutionConflict);
    }
    let notifications_append = Arc::new(
        notifications
            .iter()
            .skip(notifications_before)
            .cloned()
            .collect(),
    );
    let mut patches = ExtensionStatePatches::new();
    patches.insert(
        owner_key.into(),
        ExtensionStatePatch {
            set,
            unset,
            workflow_journal: Some(WorkflowExtensionJournalPatch {
                commands_append: Arc::clone(commands_append),
                notifications_append,
                opaque_state: Arc::new(opaque_state.to_vec()),
                observed_cursor,
            }),
        },
    );
    Ok(patches)
}

fn extension_failure_resolution(failure: &WorkflowExecutionFailure) -> Option<FailureResolution> {
    let error_code = ErrorCode::from_wire(&failure.code);
    if !failure.pausable || !error_code.is_pausable() {
        return None;
    }
    let behavior = FailureBehavior::Pause {
        reason: failure.message.clone(),
    };
    Some(FailureResolution {
        failure: NodeFailure::new(error_code, failure.message.clone(), behavior.clone())
            .with_details(failure.details.clone()),
        requested: behavior.clone(),
        applied: behavior,
    })
}

fn extension_attempt(claimed: &ExecutionView, node_id: &str) -> AttemptResult {
    let node = claimed.nodes.get(node_id);
    AttemptResult {
        attempt: node.map_or(1, |state| state.attempts.max(1)),
        max_attempts: node.map_or(1, |state| state.max_attempts.max(1)),
        ..AttemptResult::default()
    }
}

#[cfg(test)]
mod extension_promise_tests {
    use super::*;

    fn promise(name: &str) -> PromiseRef {
        PromiseRef::new(
            ExecutionRef::new("execution", "run").expect("execution ref"),
            name,
        )
        .expect("promise ref")
    }

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).expect("timestamp")
    }

    #[test]
    fn registered_pausable_extension_failures_preserve_code_and_details() {
        let failure = WorkflowExecutionFailure {
            code: "CODE_VERSION_UNSUPPORTED".into(),
            message: "Code workflow version is outside the supported range".into(),
            retryable: false,
            terminal: true,
            pausable: true,
            details: serde_json::Map::from_iter([
                ("changeId".into(), json!("fraud-check")),
                ("journaled".into(), json!(1)),
                ("minSupported".into(), json!(2)),
                ("maxSupported".into(), json!(2)),
            ]),
        };

        let resolution = extension_failure_resolution(&failure).expect("pausable resolution");

        assert_eq!(resolution.failure.code, ErrorCode::CodeVersionUnsupported);
        assert_eq!(resolution.failure.details, failure.details);
        assert!(matches!(resolution.applied, FailureBehavior::Pause { .. }));
    }

    #[test]
    fn promise_results_use_the_shared_json_completion_contract() {
        let view = PromiseView {
            promise: promise("approval"),
            state: PromiseState::Resolved {
                value: json!({"approved": true}),
                resolved_at: at(10),
                fingerprint: "sha256:test".into(),
            },
            created_at: at(1),
            expires_at: None,
        };

        let result = extension_promise_result(&view).expect("promise result");

        assert!(matches!(
            result,
            ValueOrFailure::Value { bytes, content_type }
                if content_type == "application/json"
                    && serde_json::from_slice::<Value>(&bytes).expect("json") == json!({"approved": true})
        ));
    }

    #[test]
    fn extension_waits_use_a_single_promise_or_an_any_composition_for_mixed_wakes() {
        let pending = [ExtensionPendingPromise {
            command_index: 4,
            completion_id: 2,
            promise: promise("approval"),
        }];
        assert!(matches!(
            extension_suspend_request(None, &[], &pending, at(20), Duration::from_secs(1)),
            SuspendRequest::Promise { promise: ref waited, timeout: None }
                if waited == &promise("approval")
        ));

        let request = extension_suspend_request(
            Some(&ExtensionPendingSleep {
                command_index: 5,
                completion_id: 3,
                wake_at: at(30),
            }),
            &[],
            &pending,
            at(20),
            Duration::from_secs(10),
        );
        assert!(matches!(
            request,
            SuspendRequest::PromiseComposition {
                composition: PromiseCombinator::Any(members),
                timeout: None,
            } if members.len() == 2
        ));
    }

    #[test]
    fn extension_sleep_uses_its_deadline_and_caps_child_polling() {
        let now = at(20);
        let sleep = ExtensionPendingSleep {
            command_index: 5,
            completion_id: 3,
            wake_at: at(80),
        };
        let child = ExtensionPendingCall {
            command_index: 6,
            completion_id: 4,
            execution: ExecutionRef::new("child", "run").expect("execution ref"),
        };

        assert_eq!(
            pending_wake_delay(Some(&sleep), &[], now),
            Duration::from_secs(60)
        );
        assert_eq!(
            pending_wake_delay(Some(&sleep), &[child], now),
            Duration::from_millis(25)
        );
    }
}

#[cfg(test)]
mod activation_input_tests {
    use super::*;
    use crate::domain::state::ExtensionWakePayload;

    #[test]
    fn event_extension_wake_exposes_its_message_envelope_as_activation_input() {
        // Arrange
        let message = json!({
            "__flektorMessage": {
                "kind": "signal",
                "name": "refresh",
                "payload": {"orderId": "o-17"}
            }
        });
        let kind = JobKind::ExtensionWake {
            extension_id: "code".into(),
            extension_version: Version::new(1, 0, 0),
            reason: WakeReason::Event,
            payload: ExtensionWakePayload {
                signal_topic: "refresh".into(),
                correlation_digest: "digest".into(),
                payload: serde_json::from_value(message.clone()).expect("message payload map"),
            },
        };
        let event = JsonMap::from_iter([("original".into(), json!(true))]);

        // Act
        let input = ActivationInput::for_job(&kind, &event);

        // Assert
        assert_eq!(input, message);
    }

    #[test]
    fn other_jobs_keep_the_committed_event_as_activation_input() {
        // Arrange
        let kind = JobKind::Run;
        let event = JsonMap::from_iter([("orderId".into(), json!("o-17"))]);

        // Act
        let input = ActivationInput::for_job(&kind, &event);

        // Assert
        assert_eq!(input, json!({"orderId": "o-17"}));
    }
}

#[cfg(test)]
mod deployment_pin_tests {
    use super::*;
    use crate::contracts::ports::ActivationOutcome;
    use crate::domain::context::ProductScope;
    use crate::domain::deployment::DeploymentId;
    use crate::domain::error::CoreError;
    use std::collections::BTreeSet;
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingWorkerActivationPort {
        intent: Mutex<Option<ActivationIntent>>,
    }

    #[async_trait::async_trait]
    impl WorkerActivationPort for RecordingWorkerActivationPort {
        async fn activate(
            &self,
            intent: ActivationIntent,
        ) -> Result<WorkerActivationResult, CoreError> {
            let result = WorkerActivationResult {
                activation_id: intent.activation_id.clone(),
                delivery_attempt: 1,
                fence: 1,
                outcome: ActivationOutcome::Succeeded(Vec::new()),
            };
            *self.intent.lock().expect("activation intent lock") = Some(intent);
            Ok(result)
        }
    }

    #[tokio::test]
    async fn code_worker_activation_receives_the_durable_execution_pin() {
        // Arrange
        let deployment_pin = RolloutDecision {
            deployment: DeploymentId::new(
                ProductScope::new("orders-org", "orders", "prod").expect("scope"),
                "default",
            )
            .expect("deployment"),
            build_id: "orders-build-a".into(),
            policy_revision: 7,
            bucket: 42,
        };
        let recorded = RecordingWorkerActivationPort::default();
        let wrapper = DeploymentPinnedWorkerActivationPort {
            inner: &recorded,
            deployment_pin: Some(deployment_pin.clone()),
        };
        let intent = ActivationIntent {
            activation_id: "orders-activation".into(),
            idempotency_key: "orders-activation".into(),
            task: b"{}".to_vec(),
            queue: "default".into(),
            worker_id: None,
            deadline_ms: 0,
            correlation_id: None,
            attempt: 1,
            manifest_digest: None,
            required_capabilities: BTreeSet::new(),
            required_ports: BTreeSet::new(),
            deployment_pin: None,
        };

        // Act
        let result = wrapper.activate(intent).await.expect("worker activation");

        // Assert
        assert_eq!(result.activation_id, "orders-activation");
        assert_eq!(
            recorded
                .intent
                .lock()
                .expect("activation intent lock")
                .as_ref()
                .and_then(|intent| intent.deployment_pin.as_ref()),
            Some(&deployment_pin)
        );
    }
}

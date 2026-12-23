use crate::application::plan::SkippedNode;
use crate::domain::context::{DefinitionHash, ExecutionRef, InvocationId, TransitionId};
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::node::NodeExecutionState;
use crate::domain::state::ErrorAttribution;
use crate::domain::state::{
    ExecutionView, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, STATE_SAGA,
};
use crate::domain::utils::EVENT_SCHEMA_VERSION;
use std::pin::Pin as PinPin;

use crate::telemetry::{Metrics, WorkflowMetricsState};
use crate::telemetry::{record_node_completion, record_node_skipped, record_workflow_completion};

use crate::application::validate::WorkflowDocumentIntoValidatedExt;
use crate::contracts::platform::ExecutionPlatform;
use crate::execution_platform::default_platform;
use crate::local::{input, node_execution};
#[cfg(test)]
#[path = "tests.rs"]
mod tests;

use input::{PreparedLocalRun, prepare_local_run, schema_mode};
use node_execution::execute_node;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
pub(super) use std::sync::Arc;
pub(super) use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

pub(super) use crate::application::plan as planner;
pub(super) use crate::application::plan::CompiledWorkflow as PlannedWorkflow;
pub(super) use crate::application::plan::TransitionKernel;
pub(super) use crate::application::plan::{
    Planner, RepeatDecision, ScheduledNode, WorkflowCompiler,
};
use crate::budget::DecisionBudget;
pub(super) use crate::circuit_breaker::InMemoryCircuitBreakerStore;
pub(super) use crate::clock::{SystemClock, TestIdGen};
pub(super) use crate::contracts::ports::IdGenerator;
pub(super) use crate::contracts::ports::NodeRuntime;
pub(super) use crate::contracts::ports::Registry;
pub(super) use crate::contracts::ports::{
    CacheProvider, Effects, ExpressionFunctionConnectorKey, RuntimeEvent, RuntimePortSet,
    RuntimePorts,
};
use crate::contracts::telemetry::{GuardedSink, SinkKind};
pub(super) use crate::domain::context::Clock;
pub(super) use crate::domain::context::NodeContext;
pub(super) use crate::domain::error::CoreError;
pub(super) use crate::domain::node::HookResult;
pub(super) use crate::domain::node::{
    ExtensionStatePatches, HookFailurePolicy, HookMoment, NodeDefinition, OnBudgetExhausted,
    OnRepeatLimit, ResolvedInput, RunOutcome, VariablePatch,
};
pub(super) use crate::domain::state::ErrorEvent;
pub(super) use crate::domain::state::SagaStack;
pub(super) use crate::domain::state::{Job, NodeState, RepeatState, RunResult, TimelineEntry};
use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
pub(super) use crate::domain::utils::JsonMap;
pub(super) use crate::domain::workflow::SchemaMode;
use crate::domain::workflow::TerminalOutputKind;
pub(super) use crate::domain::workflow::WorkflowDocument;
pub(super) use crate::domain::workflow::{
    AttemptStatus, EventKind, LimitSet, NodeStatus, SuspensionCause, WorkflowStatus,
};
pub(super) use crate::execute as node_exec;
pub(super) use crate::execute::OutputValidation;
use crate::kernel::saga;
#[cfg(test)]
pub(super) use crate::local::node_execution::resolve_suspend_locally;
#[cfg(test)]
pub(super) use crate::local::volatile::VolatileRegistry;
use crate::policy::redaction::{definition_map, redact_for_persistence};
use crate::transition::{Command, CompletionCommand, ExecutionState, reduce_with_pure};

type LocalNodeFuture = PinPin<Box<dyn Future<Output = CompletedNode> + Send>>;

struct RunScope<'a> {
    context: &'a NodeContext,
    definition: &'a WorkflowDocument,
    execution_id: &'a str,
}

struct EventScratch<'a> {
    timeline: &'a mut Vec<TimelineEntry>,
    runtime_events: &'a mut Vec<(EventKind, Option<String>, String)>,
    runtime_event_revision: &'a mut i64,
    hook_results: &'a mut Vec<HookResult>,
}

struct OutcomeState<'a> {
    status: &'a mut WorkflowStatus,
    termination_error: &'a mut Option<String>,
}

struct WaveEnv<'a> {
    mode: SchemaMode,
    clock: &'a Arc<dyn Clock>,
    registry: &'a Arc<dyn Registry>,
    semaphore: Arc<Semaphore>,
}

struct BudgetScratch<'a> {
    results: &'a mut BTreeMap<String, NodeState>,
    terminal_output: &'a mut JsonMap,
}

struct CompletionInputs<'a> {
    registry: &'a dyn Registry,
    event: &'a JsonMap,
    workflow_context: &'a JsonMap,
    compiled: &'a Arc<PlannedWorkflow>,
    clock: &'a Arc<dyn Clock>,
}

struct CompletionScratch<'a> {
    kernel: &'a mut TransitionKernel,
    saga: &'a mut SagaStack,
    results: &'a mut BTreeMap<String, NodeState>,
    pending: &'a mut VecDeque<(ScheduledNode, i32, Option<chrono::DateTime<chrono::Utc>>)>,
    next_batch: &'a mut i32,
    terminal_output: &'a mut JsonMap,
}

struct RepeatScratch<'a> {
    kernel: &'a mut TransitionKernel,
    results: &'a mut BTreeMap<String, NodeState>,
    pending: &'a mut VecDeque<(ScheduledNode, i32, Option<chrono::DateTime<chrono::Utc>>)>,
    next_batch: &'a mut i32,
}

pub struct Runner {
    pub(super) registry: Option<Arc<dyn Registry>>,
    cache: Option<Arc<dyn CacheProvider>>,
    pub(super) clock: Option<Arc<dyn Clock>>,
    pub(super) id_gen: Option<Arc<dyn IdGenerator>>,
    concurrency: usize,
    ports: RuntimePorts,
    workflow_metrics: WorkflowMetricsState,
    planner: planner::Options,
    execution_platform: Arc<dyn ExecutionPlatform>,
}

impl Default for Runner {
    fn default() -> Self {
        Self {
            registry: None,
            cache: None,
            clock: None,
            id_gen: None,
            concurrency: 1,
            ports: RuntimePorts {
                circuit_breaker: Some(InMemoryCircuitBreakerStore::new()),
                ..RuntimePorts::default()
            },
            workflow_metrics: WorkflowMetricsState::new(Default::default()),
            planner: planner::Options::default(),
            execution_platform: default_platform(),
        }
    }
}

impl Runner {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_registry(mut self, registry: Arc<dyn Registry>) -> Self {
        self.registry = Some(registry);
        self
    }

    fn node_runtime_for(&self, workflow_id: &str) -> NodeRuntime {
        let mut runtime = NodeRuntime::with_workflow_id(
            self.cache.clone(),
            self.ports.clone(),
            workflow_id.to_string(),
        )
        .with_execution_platform(Arc::clone(&self.execution_platform));
        runtime.registry.clone_from(&self.registry);
        runtime
    }

    pub fn with_cache(mut self, cache: Arc<dyn CacheProvider>) -> Self {
        self.cache = Some(cache);
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    #[doc(hidden)]
    pub fn with_execution_platform(mut self, platform: Arc<dyn ExecutionPlatform>) -> Self {
        self.execution_platform = platform;
        self
    }

    pub fn with_id_gen(mut self, id_gen: Arc<dyn IdGenerator>) -> Self {
        self.id_gen = Some(id_gen);
        self
    }

    pub fn with_concurrency(mut self, value: usize) -> Self {
        if value > 0 {
            self.concurrency = value;
        }
        self
    }

    pub fn with_ports(mut self, ports: RuntimePorts) -> Self {
        self.workflow_metrics
            .apply(ports.workflow_metrics.snapshot());
        self.ports = ports;
        self
    }

    pub fn with_planner_options(mut self, options: planner::Options) -> Self {
        self.planner = options;
        self
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: local runner owns a valid RuntimePorts container."
    )]
    fn budget_context(&self, context: &NodeContext, definition: &WorkflowDocument) -> NodeContext {
        let config = self
            .ports
            .durable()
            .expect("local runner owns a valid RuntimePorts container")
            .decision_budget();
        let mut derived = context.clone();
        if derived.execution.deadline_at.is_none()
            && let Some(window_ms) = definition
                .workflow
                .decision_budget_ms
                .or(config.default_budget_ms)
            && let Some(window) = chrono::Duration::try_milliseconds(i64::from(window_ms))
        {
            derived.execution.deadline_at = Some(derived.now() + window);
        }
        if derived.execution.deadline_at.is_some() && derived.execution.budget_reserve_ms.is_none()
        {
            derived.execution.budget_reserve_ms = Some(config.reserve_ms);
        }
        derived
    }

    pub(super) fn new_planner(
        &self,
        definition: &WorkflowDocument,
        event: JsonMap,
        context: JsonMap,
    ) -> Result<Planner, CoreError> {
        let registry = self.registry.as_deref().ok_or_else(|| CoreError::Message {
            message: "local runner registry is required".into(),
        })?;
        let validated = definition
            .clone()
            .into_validated(registry.as_operator_registry())
            .map_err(|report| CoreError::Validation(Box::new(report)))?;
        let compiled = WorkflowCompiler::global()
            .get_or_compile(&validated)
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
        Planner::new_with_compiled(compiled, event, context, self.planner.clone())
    }

    pub async fn run(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        event: JsonMap,
        workflow_context: JsonMap,
    ) -> Result<RunResult, CoreError> {
        let definition = document;
        let clock = self.clock.clone().unwrap_or_else(|| Arc::new(SystemClock));
        let start_now = clock.now();
        let mut start_context = context.clone();
        start_context.execution.now = Some(start_now);
        let mut budget_context = self.budget_context(&start_context, &definition);
        budget_context.execution.now = Some(start_now);
        let context = &budget_context;
        let registry = self.registry.clone().ok_or_else(|| CoreError::Message {
            message: "local runner registry is required".into(),
        })?;
        let prepared = prepare_local_run(self, &definition, event, &workflow_context, context)?;
        let PreparedLocalRun {
            compiled,
            event,
            mode,
            clock: _prepared_clock,
            execution_id,
            mut planner,
            initial,
            initial_skips,
            has_init_hook,
        } = prepared;

        apply_init_hook_status(&mut planner, &initial, has_init_hook);

        let mut results: BTreeMap<String, NodeState> = BTreeMap::new();
        let mut timeline = vec![TimelineEntry {
            kind: EventKind::WorkflowStarted,
            at: start_now,
            ..TimelineEntry::default()
        }];
        timeline.extend(initial_skips.iter().map(|skipped| TimelineEntry {
            kind: EventKind::NodeSkipped,
            node_id: skipped.name.clone(),
            at: start_now,
            terminal_status: NodeStatus::Skipped.to_string(),
            skip_reason: Some(skipped.reason.clone()),
            ..TimelineEntry::default()
        }));
        let mut runtime_events = vec![(EventKind::WorkflowStarted, None::<String>, String::new())];
        runtime_events.extend(initial_skips.iter().map(|skipped| {
            (
                EventKind::NodeSkipped,
                Some(skipped.name.clone()),
                String::new(),
            )
        }));
        let mut runtime_event_revision = 0_i64;
        self.emit_event(
            context,
            &execution_id,
            &mut runtime_event_revision,
            None,
            "",
            (EventKind::WorkflowStarted, JsonMap::new()),
        )
        .await;
        self.emit_initial_skips(
            context,
            &execution_id,
            &mut runtime_event_revision,
            &initial_skips,
        )
        .await;
        for skipped in &initial_skips {
            if let Some(node) = definition.node(&skipped.name) {
                record_node_skipped(&node.operation, registry.as_ref());
            }
        }
        let mut kernel = TransitionKernel::new(planner).with_changed_outputs_only();
        let mut saga = SagaStack::default();
        let mut hook_results = Vec::new();
        let (init_failed, lifecycle_error, initial_after_init) = self
            .run_init_hook(
                &RunScope {
                    context,
                    definition: &definition,
                    execution_id: &execution_id,
                },
                &mut kernel,
                &mut EventScratch {
                    timeline: &mut timeline,
                    runtime_events: &mut runtime_events,
                    runtime_event_revision: &mut runtime_event_revision,
                    hook_results: &mut hook_results,
                },
            )
            .await?;
        let response_node = definition.response_node();
        let mut terminal_output = JsonMap::new();
        let mut next_batch = 1;
        let semaphore = Arc::new(Semaphore::new(self.concurrency.max(1)));
        let mut pending = initial_pending(initial, initial_after_init, has_init_hook);
        let mut in_flight = FuturesUnordered::new();

        while !pending.is_empty() || !in_flight.is_empty() {
            self.schedule_pending_wave(
                &RunScope {
                    context,
                    definition: &definition,
                    execution_id: &execution_id,
                },
                &WaveEnv {
                    mode,
                    clock: &clock,
                    registry: &registry,
                    semaphore: semaphore.clone(),
                },
                &mut kernel,
                &mut EventScratch {
                    timeline: &mut timeline,
                    runtime_events: &mut runtime_events,
                    runtime_event_revision: &mut runtime_event_revision,
                    hook_results: &mut hook_results,
                },
                &mut pending,
                &mut in_flight,
            )
            .await;

            if in_flight.is_empty()
                && !pending.is_empty()
                && await_next_wake(self.execution_platform.as_ref(), &clock, &pending).await
            {
                continue;
            }
            let Some(item) = in_flight.next().await else {
                break;
            };
            let repeat = self
                .process_completed_node(
                    &RunScope {
                        context,
                        definition: &definition,
                        execution_id: &execution_id,
                    },
                    &CompletionInputs {
                        registry: registry.as_ref(),
                        event: &event,
                        workflow_context: &workflow_context,
                        compiled: &compiled,
                        clock: &clock,
                    },
                    &mut CompletionScratch {
                        kernel: &mut kernel,
                        saga: &mut saga,
                        results: &mut results,
                        pending: &mut pending,
                        next_batch: &mut next_batch,
                        terminal_output: &mut terminal_output,
                    },
                    &mut EventScratch {
                        timeline: &mut timeline,
                        runtime_events: &mut runtime_events,
                        runtime_event_revision: &mut runtime_event_revision,
                        hook_results: &mut hook_results,
                    },
                    response_node.as_deref(),
                    item,
                )
                .await?;
            if repeat {
                continue;
            }
        }

        let planner = kernel.planner();
        let (mut status, mut termination_error) = finalize_local_status(
            planner,
            &saga,
            &mut results,
            init_failed,
            &lifecycle_error,
            &definition,
        )?;
        apply_terminal_output(&definition, &results, planner, &mut terminal_output)?;
        self.apply_budget_policy(
            &RunScope {
                context,
                definition: &definition,
                execution_id: &execution_id,
            },
            &WaveEnv {
                registry: &registry,
                clock: &clock,
                semaphore: Arc::clone(&semaphore),
                mode,
            },
            planner,
            &mut BudgetScratch {
                results: &mut results,
                terminal_output: &mut terminal_output,
            },
            &mut EventScratch {
                timeline: &mut timeline,
                runtime_events: &mut runtime_events,
                runtime_event_revision: &mut runtime_event_revision,
                hook_results: &mut hook_results,
            },
            &mut OutcomeState {
                status: &mut status,
                termination_error: &mut termination_error,
            },
        )
        .await?;
        self.run_outcome_hooks(
            &RunScope {
                context,
                definition: &definition,
                execution_id: &execution_id,
            },
            planner,
            &results,
            &mut EventScratch {
                timeline: &mut timeline,
                runtime_events: &mut runtime_events,
                runtime_event_revision: &mut runtime_event_revision,
                hook_results: &mut hook_results,
            },
            &mut OutcomeState {
                status: &mut status,
                termination_error: &mut termination_error,
            },
            init_failed,
        )
        .await?;
        self.run_exit_hook(
            &RunScope {
                context,
                definition: &definition,
                execution_id: &execution_id,
            },
            planner,
            &mut EventScratch {
                timeline: &mut timeline,
                runtime_events: &mut runtime_events,
                runtime_event_revision: &mut runtime_event_revision,
                hook_results: &mut hook_results,
            },
            &mut OutcomeState {
                status: &mut status,
                termination_error: &mut termination_error,
            },
        )
        .await?;
        let terminal_kind = terminal_event_kind(status);
        timeline.push(TimelineEntry {
            kind: terminal_kind,
            at: clock.now(),
            terminal_status: status.to_string(),
            error_message: termination_error.clone().unwrap_or_default(),
            ..TimelineEntry::default()
        });
        runtime_events.push((terminal_kind, None, String::new()));
        self.emit_event(
            context,
            &execution_id,
            &mut runtime_event_revision,
            None,
            "",
            (
                terminal_kind,
                serde_json::json!({
                    "status": status.to_string(),
                    "error": termination_error.as_deref(),
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
            ),
        )
        .await;
        record_workflow_completion(
            &definition.workflow.id,
            status.as_str(),
            start_now,
            clock.now(),
        );
        Ok(RunResult {
            execution: local_execution_ref(&execution_id, context),
            status,
            output: terminal_output,
            nodes: results,
            hook_results,
            timeline,
        })
    }

    async fn run_init_hook(
        &self,
        scope: &RunScope<'_>,
        kernel: &mut TransitionKernel,
        events: &mut EventScratch<'_>,
    ) -> Result<(bool, Option<String>, Vec<ScheduledNode>), CoreError> {
        let Some(init) = scope.definition.hooks.init.as_deref() else {
            return Ok((false, None, Vec::new()));
        };
        let outcome = execute_local_hook(&LocalHookExecutionContext {
            runner: self,
            context: scope.context,
            definition: scope.definition,
            planner: kernel.planner(),
            hook: init,
            moment: HookMoment::Init,
            outcome: LocalHookOutcome {
                status: "running",
                failed_node: None,
                error: None,
            },
        })
        .await?;
        append_local_hook_result(
            events.timeline,
            events.runtime_events,
            events.hook_results,
            &outcome,
            HookMoment::Init,
        );
        self.emit_hook_events(
            scope.context,
            scope.execution_id,
            events.runtime_event_revision,
            &outcome,
            HookMoment::Init,
        )
        .await;
        let init_fails_execution = outcome.err.is_some()
            && init
                .policies
                .hook_failure
                .unwrap_or_else(|| HookMoment::Init.default_failure_policy())
                == HookFailurePolicy::Fail;
        if init_fails_execution {
            Ok((true, outcome.err.clone(), Vec::new()))
        } else {
            Ok((false, None, kernel.planner_mut().plan_initial_after_hook()))
        }
    }

    async fn apply_budget_policy(
        &self,
        scope: &RunScope<'_>,
        env: &WaveEnv<'_>,
        planner: &Planner,
        scratch: &mut BudgetScratch<'_>,
        events: &mut EventScratch<'_>,
        outcome: &mut OutcomeState<'_>,
    ) -> Result<(), CoreError> {
        if *outcome.status != WorkflowStatus::Failed {
            return Ok(());
        }
        if budget_exhausted_node(scratch.results).is_none() {
            return Ok(());
        }
        let Some(policy) = scope.definition.workflow.on_budget_exhausted.clone() else {
            return Ok(());
        };
        let Some(budget) = DecisionBudget::from_execution(&scope.context.execution) else {
            return Ok(());
        };
        let expired_at = budget.expires_at;
        let started_at = events.timeline.first().map_or(expired_at, |entry| entry.at);
        let elapsed_ms = (env.clock.now() - started_at).num_milliseconds().max(0) as u64;
        let applied = match &policy {
            OnBudgetExhausted::Fail => {
                Metrics::decision_budget_exhausted(policy.label());
                return Ok(());
            }
            OnBudgetExhausted::Terminate { output } => {
                scratch.terminal_output.clone_from(output);
                true
            }
            OnBudgetExhausted::Degrade { node } => {
                self.run_degrade_node(scope, env, planner, scratch.results, node)
                    .await?
            }
        };
        if !applied {
            return Ok(());
        }
        *outcome.status = WorkflowStatus::Succeeded;
        *outcome.termination_error = None;
        events.timeline.push(TimelineEntry {
            kind: EventKind::ExecutionSuspended,
            at: env.clock.now(),
            terminal_status: WorkflowStatus::Succeeded.to_string(),
            cause: Some(SuspensionCause::BudgetExhausted {
                expired_at,
                elapsed_ms,
            }),
            ..TimelineEntry::default()
        });
        Metrics::decision_budget_exhausted(policy.label());
        Ok(())
    }

    async fn run_degrade_node(
        &self,
        scope: &RunScope<'_>,
        env: &WaveEnv<'_>,
        planner: &Planner,
        results: &mut BTreeMap<String, NodeState>,
        node: &str,
    ) -> Result<bool, CoreError> {
        let target = node.trim();
        let Some(node) = planner.nodes().iter().find(|node| node.spec.id == target) else {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "on_budget_exhausted DEGRADE names node \"{target}\", which does not exist"
                ),
            });
        };
        let spec = Arc::new(node.spec.clone());
        let scheduled = ScheduledNode {
            spec: Arc::clone(&spec),
            matched_trigger_rule_index: 0,
            matched_trigger: JsonMap::new(),
        };
        let mut degrade_context = scope.context.clone();
        degrade_context.execution.deadline_at = None;
        degrade_context.execution.budget_reserve_ms = None;
        let snapshot = planner.execution_snapshot_for(&spec);
        let durable = self.ports.durable()?;
        let execution = self.ports.execution()?;
        let expression_function_port = self
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .ok();
        let input = node_exec::resolve_input_for_attempt_with_expression_functions(
            planner,
            &spec,
            &node_exec::SecretDelivery::from_provider(durable.secrets_arc()),
            snapshot,
            execution.cache_control(),
            &degrade_context,
            expression_function_port.clone(),
            &[],
        )
        .await?;
        let runtime = self
            .node_runtime_for(&scope.definition.workflow.id)
            .with_tools(scope.definition.tools.clone());
        let completed = execute_node(
            &degrade_context,
            env.registry.as_ref(),
            scheduled,
            0,
            input,
            &runtime,
            OutputValidation {
                output_validator: planner.output_validator(target).cloned().map(Arc::new),
                schema_mode: env.mode,
            },
        )
        .await;
        let succeeded = completed.result.status == NodeStatus::Succeeded;
        results.insert(completed.result.name.clone(), completed.result);
        Ok(succeeded)
    }

    async fn run_outcome_hooks(
        &self,
        scope: &RunScope<'_>,
        planner: &Planner,
        results: &BTreeMap<String, NodeState>,
        events: &mut EventScratch<'_>,
        outcome: &mut OutcomeState<'_>,
        init_failed: bool,
    ) -> Result<(), CoreError> {
        if init_failed {
            return Ok(());
        }
        let real_work = results.values().any(|node| {
            matches!(
                node.status,
                NodeStatus::Succeeded | NodeStatus::Failed | NodeStatus::Compensated
            )
        });
        let outcome_status = if matches!(
            *outcome.status,
            WorkflowStatus::Succeeded | WorkflowStatus::Compensated
        ) && !real_work
        {
            "skipped_all"
        } else {
            outcome.status.as_str()
        };
        let outcome_moment = match *outcome.status {
            WorkflowStatus::Succeeded | WorkflowStatus::Compensated if real_work => {
                Some(HookMoment::Success)
            }
            WorkflowStatus::Failed => Some(HookMoment::Failure),
            WorkflowStatus::Cancelled => Some(HookMoment::Cancelled),
            _ => None,
        };
        let Some(moment) = outcome_moment else {
            return Ok(());
        };
        let Some(hook) = scope.definition.hooks.get(moment) else {
            return Ok(());
        };
        let failed_node = results
            .iter()
            .find(|(_, node)| node.status == NodeStatus::Failed)
            .map(|(name, _)| name.as_str());
        let hook_outcome = execute_local_hook(&LocalHookExecutionContext {
            runner: self,
            context: scope.context,
            definition: scope.definition,
            planner,
            hook,
            moment,
            outcome: LocalHookOutcome {
                status: outcome_status,
                failed_node,
                error: outcome.termination_error.as_deref(),
            },
        })
        .await?;
        append_local_hook_result(
            events.timeline,
            events.runtime_events,
            events.hook_results,
            &hook_outcome,
            moment,
        );
        self.emit_hook_events(
            scope.context,
            scope.execution_id,
            events.runtime_event_revision,
            &hook_outcome,
            moment,
        )
        .await;
        let policy = hook
            .policies
            .hook_failure
            .unwrap_or_else(|| moment.default_failure_policy());
        if hook_outcome.err.is_some() && policy == HookFailurePolicy::Fail {
            *outcome.status = WorkflowStatus::Failed;
            outcome.termination_error.clone_from(&hook_outcome.err);
        }
        Ok(())
    }

    async fn run_exit_hook(
        &self,
        scope: &RunScope<'_>,
        planner: &Planner,
        events: &mut EventScratch<'_>,
        outcome: &mut OutcomeState<'_>,
    ) -> Result<(), CoreError> {
        let Some(exit) = scope.definition.hooks.exit.as_deref() else {
            return Ok(());
        };
        let hook_outcome = execute_local_hook(&LocalHookExecutionContext {
            runner: self,
            context: scope.context,
            definition: scope.definition,
            planner,
            hook: exit,
            moment: HookMoment::Exit,
            outcome: LocalHookOutcome {
                status: outcome.status.as_str(),
                failed_node: None,
                error: outcome.termination_error.as_deref(),
            },
        })
        .await?;
        append_local_hook_result(
            events.timeline,
            events.runtime_events,
            events.hook_results,
            &hook_outcome,
            HookMoment::Exit,
        );
        self.emit_hook_events(
            scope.context,
            scope.execution_id,
            events.runtime_event_revision,
            &hook_outcome,
            HookMoment::Exit,
        )
        .await;
        let policy = exit
            .policies
            .hook_failure
            .unwrap_or_else(|| HookMoment::Exit.default_failure_policy());
        if hook_outcome.err.is_some() && policy == HookFailurePolicy::Fail {
            *outcome.status = WorkflowStatus::Failed;
            outcome.termination_error.clone_from(&hook_outcome.err);
        }
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: local runner owns a valid RuntimePorts container."
    )]
    async fn schedule_pending_wave(
        &self,
        scope: &RunScope<'_>,
        env: &WaveEnv<'_>,
        kernel: &mut TransitionKernel,
        events: &mut EventScratch<'_>,
        pending: &mut VecDeque<(ScheduledNode, i32, Option<chrono::DateTime<chrono::Utc>>)>,
        in_flight: &mut FuturesUnordered<LocalNodeFuture>,
    ) {
        while in_flight.len() < self.concurrency.max(1) {
            let now = env.clock.now();
            let Some(position) = pending
                .iter()
                .position(|(_, _, next_at)| next_at.is_none_or(|next_at| next_at <= now))
            else {
                break;
            };
            let Some((scheduled, batch, _)) = pending.remove(position) else {
                break;
            };
            let transition_now = now;
            let mut node_context = scope.context.clone();
            node_context.execution.now = Some(transition_now);
            let item = scheduled.clone();
            kernel.planner_mut().resume_repeat(&item.spec.id);
            let snapshot = kernel.planner().execution_snapshot_for(&item.spec);
            let durable = self
                .ports
                .durable()
                .expect("local runner owns a valid RuntimePorts container");
            let execution_ports = self
                .ports
                .execution()
                .expect("local runner owns a valid RuntimePorts container");
            let expression_function_port = self
                .ports
                .connector::<ExpressionFunctionConnectorKey>()
                .ok();
            let input = node_exec::resolve_input_for_attempt_with_expression_functions(
                kernel.planner(),
                &item.spec,
                &node_exec::SecretDelivery::from_provider(durable.secrets_arc()),
                snapshot.clone(),
                execution_ports.cache_control(),
                &node_context,
                expression_function_port.clone(),
                &[],
            )
            .await;
            let runtime = self
                .node_runtime_for(&scope.definition.workflow.id)
                .with_tools(scope.definition.tools.clone());
            if !already_started_in_batch(events.timeline, &item.spec.id, batch) {
                events.timeline.push(TimelineEntry {
                    kind: EventKind::NodeStarted,
                    node_id: item.spec.id.clone(),
                    at: transition_now,
                    scheduling_batch_index: batch,
                    matched_trigger_rule_index: item.matched_trigger_rule_index,
                    matched_trigger: item.matched_trigger.clone().into(),
                    ..TimelineEntry::default()
                });
            }
            events.runtime_events.push((
                EventKind::NodeStarted,
                Some(item.spec.id.clone()),
                invocation_id_for(scope.execution_id, &item.spec.id),
            ));
            let invocation_id = invocation_id_for(scope.execution_id, &item.spec.id);
            self.emit_event(
                &node_context,
                scope.execution_id,
                events.runtime_event_revision,
                Some(&item.spec.id),
                &invocation_id,
                (
                    EventKind::NodeStarted,
                    serde_json::json!({
                        "status": NodeStatus::Running.to_string(),
                        "attempt": 1,
                    })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                ),
            )
            .await;
            let context = node_context;
            let registry = env.registry.clone();
            let semaphore = env.semaphore.clone();
            let mode = env.mode;
            let output_validator = kernel
                .planner()
                .output_validator(&item.spec.id)
                .cloned()
                .map(Arc::new);
            in_flight.push(Box::pin(async move {
                let _permit = semaphore.acquire().await.ok();
                match input {
                    Ok(input) => {
                        execute_node(
                            &context,
                            registry.as_ref(),
                            item,
                            batch,
                            input,
                            &runtime,
                            OutputValidation {
                                output_validator,
                                schema_mode: mode,
                            },
                        )
                        .await
                    }
                    Err(error) => {
                        let at = context.now();
                        failed_result(
                            scheduled,
                            (*item.spec).clone(),
                            at,
                            at,
                            1,
                            error.to_string(),
                            batch,
                        )
                    }
                }
            }));
        }
    }

    async fn process_completed_node(
        &self,
        scope: &RunScope<'_>,
        inputs: &CompletionInputs<'_>,
        scratch: &mut CompletionScratch<'_>,
        events: &mut EventScratch<'_>,
        response_node: Option<&str>,
        mut item: CompletedNode,
    ) -> Result<bool, CoreError> {
        let definition_view = definition_map(scope.definition);
        redact_completed_item(&mut item, &definition_view);
        if let Some(cache_record) = item
            .result
            .attempt_history
            .iter()
            .rev()
            .find_map(|attempt| attempt.cache.as_ref())
        {
            scratch
                .kernel
                .planner_mut()
                .set_node_cache_record(&item.spec.id, cache_record);
        }
        scratch
            .kernel
            .planner_mut()
            .apply_extension_state_patches(&item.extension_state)?;

        let repeat_decision = if item.err.is_none() {
            scratch.kernel.planner().evaluate_repeat(
                &item.spec,
                &item.result.output,
                scratch
                    .results
                    .get(&item.spec.id)
                    .and_then(|state| state.repeat_state.as_ref())
                    .map(|state| state.iteration)
                    .unwrap_or_default(),
            )?
        } else {
            RepeatDecision::Stop
        };
        if self
            .handle_local_repeat(
                scope,
                inputs.clock,
                &mut RepeatScratch {
                    kernel: scratch.kernel,
                    results: scratch.results,
                    pending: scratch.pending,
                    next_batch: scratch.next_batch,
                },
                events,
                &mut item,
                repeat_decision,
            )
            .await?
        {
            return Ok(true);
        }
        scratch
            .results
            .insert(item.spec.id.clone(), item.result.clone());
        record_node_completion(
            &item.spec.operation,
            inputs.registry,
            &item.result,
            &item.result.attempt_history,
        );
        self.emit_retry_events(
            scope.context,
            scope.execution_id,
            events.runtime_event_revision,
            events.timeline,
            events.runtime_events,
            &item,
        )
        .await;
        events.runtime_events.push((
            EventKind::NodeFinished,
            Some(item.spec.id.clone()),
            invocation_id_for(scope.execution_id, &item.spec.id),
        ));
        let invocation_id = invocation_id_for(scope.execution_id, &item.spec.id);
        self.emit_event(
            scope.context,
            scope.execution_id,
            events.runtime_event_revision,
            Some(&item.spec.id),
            &invocation_id,
            (EventKind::NodeFinished, node_event_attributes(&item.result)),
        )
        .await;
        let produces_output = local_produces_output(response_node, &item);
        if produces_output && item.result.status == NodeStatus::Succeeded {
            scratch
                .terminal_output
                .clone_from(item.result.output.as_ref());
        }
        if let Some(cause) = item.suspension.clone() {
            events.timeline.push(TimelineEntry {
                kind: EventKind::ExecutionSuspended,
                node_id: item.spec.id.clone(),
                at: item.result.started_at,
                scheduling_batch_index: item.wave,
                cause: Some(cause),
                ..TimelineEntry::default()
            });
        }
        let reducer_state = local_reducer_state(&LocalReducerInput {
            execution_id: scope.execution_id,
            context: scope.context,
            event: inputs.event,
            workflow_context: inputs.workflow_context,
            definition: scope.definition,
            compiled: inputs.compiled,
            planner_options: &self.planner,
            planner: scratch.kernel.planner(),
            timeline: events.timeline,
            results: scratch.results,
            pending: scratch.pending,
            saga: scratch.saga,
            current: &item,
            limits: &self.ports.limits,
        });
        let reduced = reduce_with_pure(
            &reducer_state,
            Command::Complete(CompletionCommand {
                job: local_completion_job(
                    scope.execution_id,
                    &item.spec,
                    item.wave,
                    &inputs.compiled.key.definition_hash,
                )?,
                output: item.result.output.as_ref().clone(),
                expression_function_results: Vec::new(),
                error: item.err.clone(),
                scheduling_batch_index: item.wave,
                matched_trigger_rule_index: item.scheduled.matched_trigger_rule_index,
                matched_trigger: item.scheduled.matched_trigger.clone(),
                finished_at: item.result.finished_at,
                pause_requested: false,
                terminate_requested: false,
                variables: item.variables.clone(),
                skip_reason: None,
                pending: scratch
                    .pending
                    .iter()
                    .map(|(scheduled, _, _)| {
                        (
                            scheduled.spec.id.clone(),
                            invocation_id_for(scope.execution_id, &scheduled.spec.id),
                        )
                    })
                    .collect(),
                attempts: item.result.attempts,
                max_attempts: item.result.max_attempts,
                attempt_history: item.result.attempt_history.clone(),
                failure: None,
                history_limit_generated: false,
                transition_id: local_completion_job(
                    scope.execution_id,
                    &item.spec,
                    item.wave,
                    &inputs.compiled.key.definition_hash,
                )?
                .transition_id
                .to_string(),
                invocation_id: None,
                fencing_token: None,
                state_mutation: None,
                effects: Effects::default(),
            }),
        )?;
        let reduced_after = reduced.delta.materialize(&reducer_state.view)?;
        self.workflow_metrics.record(
            &reduced_after,
            &item.spec.id,
            &item.result,
            &item.result.attempt_history,
            self.ports.node_metrics_observer.as_deref(),
            &self.ports.workflow_metrics,
        );
        for skipped in reduced
            .pure
            .transition
            .timeline_delta
            .iter()
            .filter(|entry| entry.kind == EventKind::NodeSkipped)
        {
            if let Some(node) = scope.definition.node(&skipped.node_id) {
                record_node_skipped(&node.operation, inputs.registry);
            }
            if let Some(state) = reduced_after.nodes.get(&skipped.node_id) {
                self.workflow_metrics.record(
                    &reduced_after,
                    &skipped.node_id,
                    state,
                    &[],
                    self.ports.node_metrics_observer.as_deref(),
                    &self.ports.workflow_metrics,
                );
            }
        }
        let pure = reduced.pure;
        *scratch.kernel = pure.kernel;
        let mut ready = append_unique_scheduled(Vec::new(), pure.ready);
        if let Some(saga_node) = pure.compensating.as_deref()
            && let Some(scheduled) = ready.last_mut()
        {
            let spec = Arc::make_mut(&mut scheduled.spec);
            spec.input = saga::with_idempotency_key(&spec.input, scope.execution_id, saga_node);
        }
        *scratch.saga = pure.saga;
        *events.timeline = reduced_after.timeline.to_vec();
        if !ready.is_empty() {
            let batch = *scratch.next_batch;
            *scratch.next_batch += 1;
            for scheduled in &ready {
                scratch.pending.push_back((scheduled.clone(), batch, None));
            }
        }
        for (name, node) in reduced_after.nodes.iter() {
            scratch.results.insert(name.clone(), node.clone());
        }
        if scope.context.is_cancelled() {
            return Err(CoreError::Message {
                message: "context canceled".into(),
            });
        }
        Ok(false)
    }

    async fn handle_local_repeat(
        &self,
        scope: &RunScope<'_>,
        clock: &Arc<dyn Clock>,
        scratch: &mut RepeatScratch<'_>,
        events: &mut EventScratch<'_>,
        item: &mut CompletedNode,
        repeat_decision: RepeatDecision,
    ) -> Result<bool, CoreError> {
        if let RepeatDecision::Repeat {
            iteration,
            interval_ms,
        } = repeat_decision
        {
            let duration = Duration::from_millis(interval_ms);
            let next_at = clock.now()
                + chrono::Duration::from_std(duration)
                    .unwrap_or_else(|_| chrono::Duration::milliseconds(interval_ms as i64));
            scratch.kernel.planner_mut().prepare_repeat(
                &item.spec.id,
                item.result.output.as_ref().clone(),
                &item.variables,
            )?;
            item.result.status = NodeStatus::Waiting;
            item.result.repeat_state = Some(RepeatState {
                iteration,
                next_at,
                last_interval_ms: interval_ms,
            });
            scratch
                .results
                .insert(item.spec.id.clone(), item.result.clone());
            events.timeline.push(TimelineEntry {
                kind: EventKind::NodeFinished,
                node_id: item.spec.id.clone(),
                at: item.result.finished_at,
                scheduling_batch_index: item.wave,
                terminal_status: NodeStatus::Waiting.to_string(),
                ..TimelineEntry::default()
            });
            events.timeline.push(TimelineEntry {
                kind: EventKind::NodeWaiting,
                node_id: item.spec.id.clone(),
                at: item.result.finished_at,
                cause: Some(SuspensionCause::AwaitingRepeat {
                    node: item.spec.id.clone(),
                    iteration,
                    next_at,
                }),
                ..TimelineEntry::default()
            });
            events.runtime_events.push((
                EventKind::NodeFinished,
                Some(item.spec.id.clone()),
                invocation_id_for(scope.execution_id, &item.spec.id),
            ));
            let invocation_id = invocation_id_for(scope.execution_id, &item.spec.id);
            self.emit_event(
                scope.context,
                scope.execution_id,
                events.runtime_event_revision,
                Some(&item.spec.id),
                &invocation_id,
                (EventKind::NodeFinished, node_event_attributes(&item.result)),
            )
            .await;
            events.runtime_events.push((
                EventKind::NodeWaiting,
                Some(item.spec.id.clone()),
                invocation_id_for(scope.execution_id, &item.spec.id),
            ));
            self.emit_event(
                scope.context,
                scope.execution_id,
                events.runtime_event_revision,
                Some(&item.spec.id),
                &invocation_id,
                (
                    EventKind::NodeWaiting,
                    serde_json::json!({
                        "status": NodeStatus::Waiting.to_string(),
                        "iteration": iteration,
                        "nextAt": next_at,
                    })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                ),
            )
            .await;
            let batch = *scratch.next_batch;
            *scratch.next_batch += 1;
            scratch
                .pending
                .push_back((item.scheduled.clone(), batch, Some(next_at)));
            return Ok(true);
        }
        if let RepeatDecision::Limit(on_limit) = repeat_decision
            && matches!(on_limit, OnRepeatLimit::Fail | OnRepeatLimit::Pause)
        {
            let message = "repeat limit exhausted before the condition was satisfied";
            item.result.status = NodeStatus::Failed;
            item.result.error = message.into();
            item.err = Some(message.into());
        }
        if let Some(repeat_state) = scratch
            .results
            .get(&item.spec.id)
            .and_then(|state| state.repeat_state.clone())
        {
            item.result.repeat_state = Some(repeat_state);
        }
        Ok(false)
    }

    async fn emit_retry_events(
        &self,
        context: &NodeContext,
        execution_id: &str,
        runtime_event_revision: &mut i64,
        timeline: &mut Vec<TimelineEntry>,
        runtime_events: &mut Vec<(EventKind, Option<String>, String)>,
        item: &CompletedNode,
    ) {
        for attempt in &item.result.attempt_history {
            if attempt.status == AttemptStatus::Retrying {
                timeline.push(TimelineEntry {
                    kind: EventKind::NodeRetrying,
                    node_id: item.spec.id.clone(),
                    at: attempt.at,
                    scheduling_batch_index: item.wave,
                    error_message: attempt.error.clone(),
                    ..TimelineEntry::default()
                });
                runtime_events.push((
                    EventKind::NodeRetrying,
                    Some(item.spec.id.clone()),
                    invocation_id_for(execution_id, &item.spec.id),
                ));
                let invocation_id = invocation_id_for(execution_id, &item.spec.id);
                self.emit_event(
                    context,
                    execution_id,
                    runtime_event_revision,
                    Some(&item.spec.id),
                    &invocation_id,
                    (
                        EventKind::NodeRetrying,
                        serde_json::json!({
                            "status": NodeStatus::Running.to_string(),
                            "attempt": attempt.attempt,
                            "error": attempt.error,
                        })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    ),
                )
                .await;
            }
        }
    }

    async fn emit_initial_skips(
        &self,
        context: &NodeContext,
        execution_id: &str,
        runtime_event_revision: &mut i64,
        initial_skips: &[SkippedNode],
    ) {
        for skipped in initial_skips {
            self.emit_event(
                context,
                execution_id,
                runtime_event_revision,
                Some(&skipped.name),
                "",
                (
                    EventKind::NodeSkipped,
                    serde_json::json!({
                        "status": NodeStatus::Skipped.to_string(),
                        "skipReason": skipped.reason,
                    })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                ),
            )
            .await;
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: runtime event execution identity is valid."
    )]
    async fn emit_event(
        &self,
        context: &NodeContext,
        execution_id: &str,
        revision: &mut i64,
        node_id: Option<&str>,
        invocation_id: &str,
        event: (EventKind, JsonMap),
    ) {
        let (event_type, attributes) = event;
        let Some(sink) = self
            .ports
            .telemetry()
            .ok()
            .and_then(|ports| ports.event_sink())
        else {
            return;
        };
        *revision = (*revision).saturating_add(1);
        let event = RuntimeEvent {
            event_schema_version: EVENT_SCHEMA_VERSION,
            event_id: local_runtime_event_id(
                execution_id,
                *revision,
                event_type.as_str(),
                node_id,
                invocation_id,
            ),
            event_type,
            execution: ExecutionRef::new(
                execution_id,
                if context.execution.execution.run_id.is_empty() {
                    "run-0"
                } else {
                    context.execution.execution.run_id.as_str()
                },
            )
            .expect("runtime event execution identity is valid"),
            node_id: node_id.map(str::to_string),
            invocation_id: (!invocation_id.is_empty()).then(|| invocation_id.to_string()),
            occurred_at: context.now(),
            trace_id: context.execution.trace_id.clone(),
            span_id: context
                .execution
                .trace_context()
                .child(invocation_id)
                .traceparent
                .span_id(),
            attributes,
        };
        let _emitted = GuardedSink::emit(
            SinkKind::Events,
            self.ports.telemetry_sink_timeout,
            sink.emit(context, event),
        )
        .await;
    }

    async fn emit_hook_events(
        &self,
        context: &NodeContext,
        execution_id: &str,
        revision: &mut i64,
        outcome: &CompletedNode,
        moment: HookMoment,
    ) {
        let name = local_hook_name(&outcome.spec.id, moment);
        self.emit_event(
            context,
            execution_id,
            revision,
            Some(&name),
            &outcome.spec.id,
            (
                EventKind::NodeStarted,
                serde_json::json!({
                    "status": NodeStatus::Running.to_string(),
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
            ),
        )
        .await;
        self.emit_event(
            context,
            execution_id,
            revision,
            Some(&name),
            &outcome.spec.id,
            (
                EventKind::NodeFinished,
                node_event_attributes(&outcome.result),
            ),
        )
        .await;
    }
}

fn redact_completed_item(item: &mut CompletedNode, definition_view: &JsonMap) {
    item.result.output = redact_for_persistence(
        &serde_json::Value::Object(item.result.output.as_ref().clone()),
        definition_view,
    )
    .as_object()
    .cloned()
    .unwrap_or_default()
    .into();
    item.result.error = redact_for_persistence(
        &serde_json::Value::String(item.result.error.clone()),
        definition_view,
    )
    .as_str()
    .unwrap_or_default()
    .to_string();
    for attempt in &mut item.result.attempt_history {
        attempt.error = redact_for_persistence(
            &serde_json::Value::String(attempt.error.clone()),
            definition_view,
        )
        .as_str()
        .unwrap_or_default()
        .to_string();
    }
    item.err = item.err.clone().map(|error| {
        redact_for_persistence(&serde_json::Value::String(error), definition_view)
            .as_str()
            .unwrap_or_default()
            .to_string()
    });
}

fn local_produces_output(response_node: Option<&str>, item: &CompletedNode) -> bool {
    match response_node {
        Some(node) => item.spec.id == node,
        None => RuntimePortSet::effective_kind(&item.spec).eq_ignore_ascii_case("END"),
    }
}

async fn await_next_wake(
    platform: &dyn ExecutionPlatform,
    clock: &Arc<dyn Clock>,
    pending: &VecDeque<(ScheduledNode, i32, Option<chrono::DateTime<chrono::Utc>>)>,
) -> bool {
    if pending.is_empty() {
        return false;
    }
    let Some(next_at) = pending.iter().filter_map(|(_, _, next_at)| *next_at).min() else {
        return false;
    };
    let now = clock.now();
    if next_at > now {
        let delay = (next_at - now).to_std().unwrap_or_default();
        platform.sleep(delay).await;
        true
    } else {
        false
    }
}

fn apply_terminal_output(
    definition: &WorkflowDocument,
    results: &BTreeMap<String, NodeState>,
    planner: &Planner,
    terminal_output: &mut JsonMap,
) -> Result<(), CoreError> {
    if let Some(terminal) =
        definition.resolve_terminal_with_variables(results, &planner.variables())?
        && terminal.kind == TerminalOutputKind::Variables
    {
        *terminal_output = terminal.payload;
    }
    Ok(())
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: local execution identity is valid."
)]
fn local_execution_ref(execution_id: &str, context: &NodeContext) -> ExecutionRef {
    ExecutionRef::new(
        execution_id,
        if context.execution.execution.run_id.is_empty() {
            "run-0"
        } else {
            context.execution.execution.run_id.as_str()
        },
    )
    .expect("local execution identity is valid")
}

fn node_event_attributes(result: &NodeState) -> JsonMap {
    serde_json::json!({
        "status": result.status.to_string(),
        "output": result.output,
        "error": result.error,
        "attempts": result.attempts,
        "finishedAt": result.finished_at,
    })
    .as_object()
    .cloned()
    .unwrap_or_default()
}

fn budget_exhausted_node(results: &BTreeMap<String, NodeState>) -> Option<&NodeState> {
    results.values().find(|node| {
        node.status == NodeStatus::Failed && node.error == node_exec::retry::DEADLINE_EXPIRED
    })
}

fn finalize_local_status(
    planner: &Planner,
    saga: &SagaStack,
    results: &mut BTreeMap<String, NodeState>,
    init_failed: bool,
    lifecycle_error: &Option<String>,
    definition: &WorkflowDocument,
) -> Result<(WorkflowStatus, Option<String>), CoreError> {
    let mut status = saga::terminal_status(saga, planner.workflow_status_public());
    for node in planner.nodes() {
        if results.contains_key(&node.spec.id) {
            continue;
        }
        results.insert(
            node.spec.id.clone(),
            NodeState {
                name: node.spec.id.clone(),
                status: planner.status(&node.spec.id).unwrap_or_default(),
                output: planner
                    .outputs()
                    .get(&node.spec.id)
                    .cloned()
                    .unwrap_or_default()
                    .into(),
                skip_reason: planner.skip_reason(&node.spec.id).cloned(),
                ..NodeState::default()
            },
        );
    }
    let mut termination_error = None;
    if init_failed {
        status = WorkflowStatus::Failed;
        termination_error.clone_from(lifecycle_error);
    } else if let Err(unreachable) = definition.check_response_node(results) {
        status = WorkflowStatus::Failed;
        termination_error = Some(unreachable.to_string());
    }
    Ok((status, termination_error))
}

fn local_hook_name(node: &str, moment: HookMoment) -> String {
    format!("__flektor_hook:{moment:?}:{node}").to_ascii_lowercase()
}

#[derive(Clone)]
pub(super) struct CompletedNode {
    pub(super) scheduled: ScheduledNode,
    pub(super) spec: NodeDefinition,
    pub(super) result: NodeState,
    pub(super) err: Option<String>,
    pub(super) wave: i32,
    pub(super) variables: VariablePatch,
    pub(super) extension_state: ExtensionStatePatches,
    pub(super) suspension: Option<SuspensionCause>,
}

#[derive(Clone, Copy)]
struct LocalHookOutcome<'a> {
    status: &'a str,
    failed_node: Option<&'a str>,
    error: Option<&'a str>,
}

#[derive(Clone, Copy)]
struct LocalHookExecutionContext<'a> {
    runner: &'a Runner,
    context: &'a NodeContext,
    definition: &'a WorkflowDocument,
    planner: &'a Planner,
    hook: &'a NodeDefinition,
    moment: HookMoment,
    outcome: LocalHookOutcome<'a>,
}

fn apply_init_hook_status(planner: &mut Planner, initial: &[ScheduledNode], has_init_hook: bool) {
    if !has_init_hook {
        return;
    }
    let (mut statuses, outputs) = planner.snapshot();
    for scheduled in initial {
        statuses.insert(scheduled.spec.id.clone(), NodeStatus::Pending);
    }
    planner.restore_with_variables(&statuses, outputs, planner.variables());
}

fn initial_pending(
    initial: Vec<ScheduledNode>,
    initial_after_init: Vec<ScheduledNode>,
    has_init_hook: bool,
) -> VecDeque<(ScheduledNode, i32, Option<chrono::DateTime<chrono::Utc>>)> {
    if has_init_hook {
        initial_after_init
            .into_iter()
            .map(|item| (item, 0, None))
            .collect()
    } else {
        initial.into_iter().map(|item| (item, 0, None)).collect()
    }
}

async fn execute_local_hook(
    execution: &LocalHookExecutionContext<'_>,
) -> Result<CompletedNode, CoreError> {
    let LocalHookExecutionContext {
        runner,
        context,
        definition,
        planner,
        hook,
        moment,
        outcome,
    } = *execution;
    let Some(registry) = runner.registry.as_deref() else {
        return Err(CoreError::Message {
            message: "local runner registry is required".into(),
        });
    };
    let snapshot = planner.execution_snapshot();
    let mut hook_context = context.clone();
    hook_context.execution.metadata.insert(
        "__flektor_outcome".into(),
        serde_json::json!({
            "status": outcome.status,
            "failed_node": outcome.failed_node,
            "error": outcome.error,
            "duration_ms": 0,
        }),
    );
    let mut options = runner.planner.clone();
    options.variables = planner.variables();
    options.config = snapshot.config.clone();
    options.extensions_state = snapshot.extensions_state.clone();
    options.execution = hook_context.execution.clone();
    let validated = definition
        .clone()
        .into_validated(registry.as_operator_registry())
        .map_err(|report| CoreError::Validation(Box::new(report)))?;
    let output_validator = validated
        .hook_output_validator(moment)
        .cloned()
        .map(Arc::new);
    let mut hook_planner = Planner::new_with_options(
        &validated,
        snapshot.event.as_ref().clone(),
        snapshot.context.as_ref().clone(),
        options,
    )?;
    hook_planner.restore_with_variables(
        &planner.statuses(),
        planner.outputs(),
        planner.variables(),
    );
    let input = node_exec::resolve_input_for_attempt(
        &hook_planner,
        &Arc::new(hook.clone()),
        &node_exec::SecretDelivery::from_provider(runner.ports.secrets.clone()),
        runner.ports.cache_control.as_deref(),
        &hook_context,
    )
    .await;
    let runtime = runner
        .node_runtime_for(&definition.workflow.id)
        .with_tools(definition.tools.clone());
    let scheduled = ScheduledNode {
        spec: hook.clone().into(),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let result = match input {
        Ok(input) => {
            execute_node(
                &hook_context,
                registry,
                scheduled,
                0,
                input,
                &runtime,
                OutputValidation {
                    output_validator,
                    schema_mode: schema_mode(&hook_context.execution.metadata),
                },
            )
            .await
        }
        Err(error) => {
            let at = context.now();
            failed_result(scheduled, hook.clone(), at, at, 1, error.to_string(), 0)
        }
    };
    let _ = moment;
    Ok(result)
}

fn append_local_hook_result(
    timeline: &mut Vec<TimelineEntry>,
    runtime_events: &mut Vec<(EventKind, Option<String>, String)>,
    hook_results: &mut Vec<HookResult>,
    outcome: &CompletedNode,
    moment: HookMoment,
) {
    let name = format!("__flektor_hook:{moment:?}:{}", outcome.spec.id).to_ascii_lowercase();
    let invocation_id = format!("hook:{moment:?}:{}", outcome.spec.id).to_ascii_lowercase();
    let failure = (outcome.result.status == NodeStatus::Failed).then(|| {
        NodeFailure::new(
            ErrorCode::LifecycleHookFailed,
            format!("lifecycle hook failed: {}", outcome.result.error),
            FailureBehavior::Fail,
        )
    });
    let attribution = failure.as_ref().map(|failure| {
        ErrorAttribution::from_failure(
            &format!("local-hook:{moment:?}:{}", timeline.len()),
            &name,
            &name,
            failure,
            timeline
                .iter()
                .rev()
                .find_map(|entry| entry.attribution.as_ref().map(|item| item.id.clone())),
        )
    });
    timeline.push(TimelineEntry {
        kind: EventKind::NodeStarted,
        node_id: name.clone(),
        at: outcome.result.started_at,
        ..TimelineEntry::default()
    });
    timeline.push(TimelineEntry {
        kind: EventKind::NodeFinished,
        node_id: name.clone(),
        at: outcome.result.finished_at,
        terminal_status: outcome.result.status.to_string(),
        error_message: outcome.result.error.clone(),
        failure: failure.clone(),
        error: failure
            .as_ref()
            .map(|failure| ErrorEvent::from_failure(failure, 1)),
        attribution,
        ..TimelineEntry::default()
    });
    runtime_events.push((
        EventKind::NodeStarted,
        Some(name.clone()),
        invocation_id.clone(),
    ));
    runtime_events.push((EventKind::NodeFinished, Some(name), invocation_id));
    hook_results.push(HookResult {
        moment,
        status: NodeExecutionState::from(outcome.result.status),
    });
}

fn terminal_event_kind(status: WorkflowStatus) -> EventKind {
    match status {
        WorkflowStatus::Failed => EventKind::ExecutionTerminated,
        _ => EventKind::WorkflowFinished,
    }
}

fn already_started_in_batch(timeline: &[TimelineEntry], node: &str, batch: i32) -> bool {
    timeline.iter().any(|entry| {
        entry.kind == EventKind::NodeStarted
            && entry.node_id == node
            && entry.scheduling_batch_index == batch
    })
}

fn failed_result(
    scheduled: ScheduledNode,
    spec: NodeDefinition,
    started: chrono::DateTime<chrono::Utc>,
    finished: chrono::DateTime<chrono::Utc>,
    attempts: i32,
    err: String,
    wave: i32,
) -> CompletedNode {
    CompletedNode {
        scheduled,
        spec: spec.clone(),
        result: NodeState {
            name: spec.id,
            status: NodeStatus::Failed,
            attempts,
            started_at: started,
            finished_at: finished,
            error: err.clone(),
            ..NodeState::default()
        },
        err: Some(err),
        wave,
        variables: Default::default(),
        extension_state: Default::default(),
        suspension: None,
    }
}

fn append_unique_scheduled(
    mut current: Vec<ScheduledNode>,
    additions: Vec<ScheduledNode>,
) -> Vec<ScheduledNode> {
    let mut seen: HashSet<String> = current.iter().map(|item| item.spec.id.clone()).collect();
    for scheduled in additions {
        if seen.insert(scheduled.spec.id.clone()) {
            current.push(scheduled);
        }
    }
    current
}

struct LocalReducerInput<'a> {
    execution_id: &'a str,
    context: &'a NodeContext,
    event: &'a JsonMap,
    workflow_context: &'a JsonMap,
    definition: &'a WorkflowDocument,
    compiled: &'a Arc<PlannedWorkflow>,
    planner_options: &'a planner::Options,
    planner: &'a planner::Planner,
    limits: &'a LimitSet,
    timeline: &'a [TimelineEntry],
    results: &'a BTreeMap<String, NodeState>,
    pending: &'a VecDeque<(ScheduledNode, i32, Option<chrono::DateTime<chrono::Utc>>)>,
    saga: &'a SagaStack,
    current: &'a CompletedNode,
}

fn local_reducer_nodes(
    results: &BTreeMap<String, NodeState>,
    statuses: &HashMap<String, NodeStatus>,
) -> BTreeMap<String, NodeState> {
    let mut nodes = results.clone();
    for (name, status) in statuses {
        match nodes.get_mut(name) {
            Some(node) => node.status = *status,
            None if *status != NodeStatus::Pending => {
                nodes.insert(
                    name.clone(),
                    NodeState {
                        name: name.clone(),
                        status: *status,
                        ..NodeState::default()
                    },
                );
            }
            None => {}
        }
    }
    nodes
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: local execution identity."
)]
fn local_reducer_state(input: &LocalReducerInput<'_>) -> ExecutionState {
    let LocalReducerInput {
        execution_id,
        context,
        event,
        workflow_context,
        definition,
        compiled,
        planner_options,
        planner,
        limits,
        timeline,
        results,
        pending,
        saga,
        current,
    } = input;
    let (statuses, outputs) = planner.snapshot();
    let mut state = JsonMap::new();
    state.insert(
        "statuses".into(),
        serde_json::to_value(
            statuses
                .iter()
                .map(|(name, status)| (name.clone(), status.to_string()))
                .collect::<BTreeMap<_, _>>(),
        )
        .unwrap_or_default(),
    );
    state.insert(
        "outputs".into(),
        serde_json::to_value(outputs).unwrap_or_default(),
    );
    state.insert(
        STATE_SAGA.into(),
        serde_json::to_value(saga).unwrap_or_default(),
    );
    let run_id = if context.execution.execution.run_id.is_empty() {
        "run-0"
    } else {
        context.execution.execution.run_id.as_str()
    };
    let execution = ExecutionRef::new(execution_id, run_id).expect("local execution identity");
    let mut metadata = context.execution.clone();
    metadata.execution = execution.clone();
    metadata.now = Some(current.result.finished_at);
    let mut pending_invocations = pending
        .iter()
        .map(|(scheduled, _, _)| {
            (
                scheduled.spec.id.clone(),
                invocation_id_for(execution_id, &scheduled.spec.id),
            )
        })
        .collect::<BTreeMap<_, _>>();
    pending_invocations.insert(
        current.spec.id.clone(),
        invocation_id_for(execution_id, &current.spec.id),
    );
    ExecutionState::new(
        ExecutionView {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            engine_semantics: ENGINE_SEMANTICS_VERSION,
            pinned_protocol: None,
            program: None,
            random_seed: None,
            generation: 0,
            execution,
            target: Default::default(),
            definition: Arc::new((*definition).clone()),
            definition_hash: DefinitionHash::new(&compiled.key.definition_hash)
                .expect("compiled definition hash"),
            event: (*event).clone().into(),
            context: (*workflow_context).clone().into(),
            config: planner_options.config.clone().into(),
            runtime_config_revision: None,
            runtime_config_fingerprint: None,
            feature_decision_catalog_digest: metadata.feature_decision_catalog_digest.clone(),
            feature_decision_snapshot: (*metadata.feature_decision_snapshot).clone(),
            extensions_state: planner.extensions_state().clone(),
            workflow_extension_state: BTreeMap::new(),
            workflow_circuit_admission: None,
            workflow_extension_journal_changes: BTreeMap::new(),
            extension_versions: BTreeMap::new(),
            variables: planner.variables().into(),
            state: state.into(),
            kv_state: BTreeMap::new(),
            status: planner.workflow_status_public(),
            revision: 0,
            pending_invocations,
            metadata,
            started_at: timeline.first().map(|entry| entry.at),
            finished_at: None,
            termination_error: None,
            retention: None,
            timeline: Arc::new(timeline.to_vec().into()),
            timeline_boundary: None,
            incidents: Vec::new(),
            nodes: local_reducer_nodes(results, &statuses).into(),
            hook_results: Vec::new(),
            control: Default::default(),
            pins: Default::default(),
        },
        Arc::clone(compiled),
        (*planner_options).clone(),
    )
    .with_limits((*limits).clone())
}

fn local_completion_job(
    execution_id: &str,
    node: &NodeDefinition,
    batch: i32,
    definition_hash: &str,
) -> Result<Job, CoreError> {
    let invocation_id = invocation_id_for(execution_id, &node.id);
    Ok(Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new(execution_id, "run-0")?,
        invocation_id: InvocationId::new(&invocation_id)?,
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: if definition_hash.is_empty() {
            DefinitionHash::legacy_empty()
        } else {
            DefinitionHash::new(definition_hash)?
        },
        transition_id: TransitionId::new(ExecutionView::transition_id(
            execution_id,
            0,
            &invocation_id,
            &format!("local-complete:{batch}"),
        ))?,
        node: JobNodeRef::try_from(node.clone())?,
        kind: JobKind::Run,
    })
}

fn invocation_id_for(execution_id: &str, node_id: &str) -> String {
    ExecutionView::invocation_id(execution_id, 0, node_id)
}

fn local_runtime_event_id(
    execution_id: &str,
    revision: i64,
    event_type: &str,
    node_id: Option<&str>,
    invocation_id: &str,
) -> String {
    let mut hasher = Sha256::new();
    for (index, part) in [
        execution_id,
        &revision.to_string(),
        event_type,
        node_id.unwrap_or_default(),
        invocation_id,
    ]
    .iter()
    .enumerate()
    {
        if index > 0 {
            hasher.update([0]);
        }
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

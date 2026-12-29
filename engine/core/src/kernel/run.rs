use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::application::operators::{Assert, End, Mapping, Set};
use crate::application::plan::{
    NodeCompletion, Planner, PlannerResolutionError, ScheduledNode, TransitionInput,
    TransitionKernel,
};
use crate::expressions::{
    ExprError, FunctionAnswer, FunctionCall, FunctionRegistry, FunctionResolver,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{ExecutionContext, ExecutionRef, NodeContext};
use flektor_contracts::domain::node::{Operation, ResolvedInput, RunOutcome, VariablePatch};
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::domain::workflow::{NodeStatus, WorkflowFunction, WorkflowStatus};
use flektor_contracts::ports::{Error as OperatorError, NodeOperator, NodeRuntime};
use futures::executor::block_on;
use futures::future::{AbortHandle, AbortRegistration, Abortable, join_all};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::kernel::KernelError;
use crate::kernel::profile::{KernelDefinition, MAX_EXPRESSION_OUTPUT_BYTES, is_pure_operation};

use crate::application::plan::Options as PlannerOptions;

/// Enforced limits for one workflow definition and run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KernelLimits {
    /// Maximum number of completed node transitions.
    pub max_steps: usize,
    /// Maximum cumulative serialized node output bytes.
    pub max_output_bytes: usize,
    /// Maximum number of outstanding external operations.
    pub max_pending_calls: usize,
    /// Maximum serialized event input size.
    pub max_input_bytes: usize,
    /// Maximum retained inspection and pending-call data size.
    pub max_retained_bytes: usize,
}

impl Default for KernelLimits {
    fn default() -> Self {
        Self {
            max_steps: 1_000,
            max_output_bytes: 16 * 1024 * 1024,
            max_pending_calls: 64,
            max_input_bytes: 4 * 1024 * 1024,
            max_retained_bytes: 16 * 1024 * 1024,
        }
    }
}

impl KernelLimits {
    fn validate(self) -> Result<Self, KernelError> {
        if self.max_steps == 0 {
            return Err(KernelError::InvalidLimit("maxSteps"));
        }
        if self.max_output_bytes == 0 {
            return Err(KernelError::InvalidLimit("maxOutputBytes"));
        }
        if self.max_pending_calls == 0 {
            return Err(KernelError::InvalidLimit("maxPendingCalls"));
        }
        if self.max_input_bytes == 0 {
            return Err(KernelError::InvalidLimit("maxInputBytes"));
        }
        if self.max_retained_bytes == 0 {
            return Err(KernelError::InvalidLimit("maxRetainedBytes"));
        }
        Ok(self)
    }
}

/// Caller-controlled identity, context, variables, time, and resource limits.
#[derive(Clone, Debug)]
pub struct RunOptions {
    /// Stable execution identifier supplied by the application.
    pub execution_id: String,
    /// Initial logical time supplied by the application.
    pub now: DateTime<Utc>,
    /// Application context exposed to workflow expressions.
    pub context: JsonMap,
    /// Initial workflow variables.
    pub variables: JsonMap,
    /// Resource limits for this run.
    pub limits: KernelLimits,
}

/// Limits concurrent application handlers in the convenience runner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KernelRunnerOptions {
    /// Maximum number of handler futures polled concurrently.
    pub max_concurrency: usize,
}

impl Default for KernelRunnerOptions {
    fn default() -> Self {
        Self { max_concurrency: 8 }
    }
}

/// Cancellation signal shared with a convenience-runner caller and its handlers.
#[derive(Clone)]
pub struct KernelCancellation {
    cancelled: Arc<AtomicBool>,
    abort_handle: AbortHandle,
    registration: Arc<Mutex<Option<AbortRegistration>>>,
}

impl Default for KernelCancellation {
    fn default() -> Self {
        let (abort_handle, registration) = AbortHandle::new_pair();
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            abort_handle,
            registration: Arc::new(Mutex::new(Some(registration))),
        }
    }
}

impl KernelCancellation {
    /// Creates a cancellation signal for one convenience-runner invocation.
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests cancellation and drops any active handler futures.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.abort_handle.abort();
    }

    /// Reports whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn take_registration(&self) -> Result<AbortRegistration, KernelError> {
        self.registration
            .lock()
            .map_err(|_| KernelError::InvalidTransition)?
            .take()
            .ok_or(KernelError::InvalidTransition)
    }
}

/// Async application handler for one kernel operation kind.
#[async_trait]
pub trait OperationHandler: Send + Sync {
    /// Executes one external operation and returns a typed result.
    async fn handle(&self, call: PendingCall, cancellation: KernelCancellation) -> CallResult;
}

/// Application-owned operation registry used by [`run_to_completion`].
#[derive(Default)]
pub struct HandlerRegistry {
    handlers: BTreeMap<String, Arc<dyn OperationHandler>>,
}

impl HandlerRegistry {
    /// Registers one handler under its operation kind.
    pub fn register(
        &mut self,
        kind: impl AsRef<str>,
        handler: impl OperationHandler + 'static,
    ) -> Result<(), KernelError> {
        let kind = kind.as_ref().trim().to_ascii_uppercase();
        if kind.is_empty() || self.handlers.contains_key(&kind) {
            return Err(KernelError::CatalogInvalid);
        }
        self.handlers.insert(kind, Arc::new(handler));
        Ok(())
    }

    fn get(&self, kind: &str) -> Option<Arc<dyn OperationHandler>> {
        self.handlers.get(&kind.to_ascii_uppercase()).cloned()
    }
}

/// Runs a compiled definition with application-owned async operation handlers.
pub async fn run_to_completion(
    definition: &KernelDefinition,
    input: Value,
    options: RunOptions,
    handlers: &HandlerRegistry,
    runner: KernelRunnerOptions,
) -> Result<KernelStep, KernelError> {
    run_to_completion_with_cancellation(
        definition,
        input,
        options,
        handlers,
        runner,
        KernelCancellation::new(),
    )
    .await
}

/// Runs a definition with a caller-controlled cancellation signal.
pub async fn run_to_completion_with_cancellation(
    definition: &KernelDefinition,
    input: Value,
    options: RunOptions,
    handlers: &HandlerRegistry,
    runner: KernelRunnerOptions,
    cancellation: KernelCancellation,
) -> Result<KernelStep, KernelError> {
    let registration = cancellation.take_registration()?;
    let future =
        run_to_completion_inner(definition, input, options, handlers, runner, cancellation);
    match Abortable::new(future, registration).await {
        Ok(result) => result,
        Err(_) => Ok(KernelStep::Cancelled),
    }
}

async fn run_to_completion_inner(
    definition: &KernelDefinition,
    input: Value,
    options: RunOptions,
    handlers: &HandlerRegistry,
    runner: KernelRunnerOptions,
    cancellation: KernelCancellation,
) -> Result<KernelStep, KernelError> {
    if runner.max_concurrency == 0 {
        return Err(KernelError::InvalidLimit("maxConcurrency"));
    }
    for operation in definition.required_operations() {
        if handlers.get(&operation).is_none() {
            return Err(KernelError::MissingHandler);
        }
    }
    let observed_at = options.now;
    let mut run = KernelRun::start(definition, input, options)?;
    loop {
        match run.next()? {
            KernelStep::Pending { calls } if calls.is_empty() => {
                return Err(KernelError::InvalidTransition);
            }
            KernelStep::Pending { calls } => {
                for chunk in calls.chunks(runner.max_concurrency) {
                    let pending = chunk
                        .iter()
                        .filter_map(|call| {
                            handlers
                                .get(&call.operation)
                                .map(|handler| (call.clone(), handler))
                        })
                        .collect::<Vec<_>>();
                    let results = join_all(pending.iter().map(|(call, handler)| {
                        let call = call.clone();
                        let handler = Arc::clone(handler);
                        let cancellation = cancellation.clone();
                        async move {
                            let result = handler.handle(call.clone(), cancellation).await;
                            (call, result)
                        }
                    }))
                    .await;
                    if cancellation.is_cancelled() {
                        return Ok(KernelStep::Cancelled);
                    }
                    for (call, result) in results {
                        run.complete(&call.call_id, result, observed_at)?;
                    }
                }
            }
            terminal => return Ok(terminal),
        }
    }
}

impl RunOptions {
    /// Creates run options with the required execution ID and initial time.
    pub fn new(execution_id: impl Into<String>, now: DateTime<Utc>) -> Self {
        Self {
            execution_id: execution_id.into(),
            now,
            context: JsonMap::new(),
            variables: JsonMap::new(),
            limits: KernelLimits::default(),
        }
    }
}

/// Identity and resolved input of one operation delegated to the application.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingCall {
    /// Stable identifier accepted by [`KernelRun::complete`].
    pub call_id: String,
    /// Execution identifier assigned by the caller.
    pub execution_id: String,
    /// Workflow node identifier.
    pub node_id: String,
    /// Catalog operation name.
    pub operation: String,
    /// Resolved operation input.
    pub input: Value,
    /// Attempt number. `kernel.v1` does not retry and therefore uses one.
    pub attempt: u32,
}

#[derive(Clone)]
struct PendingRecord {
    call: PendingCall,
    input_size: usize,
}

/// Typed external operation result supplied by the application.
#[derive(Clone, Debug, PartialEq)]
pub enum CallResult {
    /// Successful JSON object returned by the operation handler.
    Success(Value),
    /// Stable handler failure classification and code.
    Failure(KernelFailure),
}

/// Workflow failure with a stable code, a classification, and the message of the handler.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KernelFailure {
    /// Stable Flektor or application error code.
    pub code: String,
    /// Whether the handler classifies this failure as retryable.
    pub retryable: bool,
    /// Explanation given by the operation handler.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl KernelFailure {
    /// Creates a failure record from a stable code.
    pub fn new(code: impl Into<String>, retryable: bool) -> Self {
        Self {
            code: code.into(),
            retryable,
            message: None,
        }
    }

    /// Adds the explanation given by the operation handler.
    pub fn with_message(mut self, message: impl Into<String>) -> Self {
        self.message = Some(message.into());
        self
    }
}

/// Synchronous next-step result from a kernel run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum KernelStep {
    /// Application work is required before the run can proceed.
    Pending {
        /// Stable snapshot of outstanding calls.
        calls: Vec<PendingCall>,
    },
    /// All required workflow work completed.
    Completed {
        /// Terminal workflow status.
        status: WorkflowStatus,
        /// Resolved workflow response.
        output: Value,
    },
    /// The workflow reached a terminal failure.
    Failed {
        /// Stable failure code, classification, and message.
        error: KernelFailure,
    },
    /// The caller cancelled the run.
    Cancelled,
}

/// Safe execution summary without input or output payloads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KernelInspection {
    /// Caller-supplied execution identifier.
    pub execution_id: String,
    /// Current workflow lifecycle state.
    pub status: WorkflowStatus,
    /// Per-node lifecycle states.
    pub nodes: BTreeMap<String, NodeStatus>,
    /// Number of operation calls still held by the kernel.
    pub pending_calls: usize,
    /// Number of completed planner transitions.
    pub steps: usize,
    /// Number of synchronous application-function invocations by function name.
    pub function_calls: BTreeMap<String, usize>,
}

#[derive(Clone)]
struct KernelFunctionResolver {
    registry: FunctionRegistry,
    counts: Arc<Mutex<BTreeMap<String, usize>>>,
}

impl KernelFunctionResolver {
    fn new(registry: FunctionRegistry) -> Self {
        Self {
            registry,
            counts: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }
}

impl FunctionResolver for KernelFunctionResolver {
    fn resolve(&self, call: &FunctionCall) -> FunctionAnswer {
        if let Ok(mut counts) = self.counts.lock() {
            let count = counts.entry(call.name.clone()).or_default();
            *count = count.saturating_add(1);
        }
        self.registry.resolve(call)
    }

    fn supports(&self, function: &WorkflowFunction) -> bool {
        self.registry.supports(function)
    }
}

/// One mutable, deterministic in-memory workflow run.
pub struct KernelRun {
    definition: KernelDefinition,
    transition: TransitionKernel,
    ready: VecDeque<ScheduledNode>,
    outstanding: BTreeMap<String, PendingRecord>,
    outstanding_order: VecDeque<String>,
    outstanding_input_bytes: usize,
    pending_nodes: BTreeMap<String, ScheduledNode>,
    completed_calls: BTreeSet<String>,
    invalidated_calls: BTreeSet<String>,
    execution: ExecutionContext,
    now: DateTime<Utc>,
    limits: KernelLimits,
    steps: usize,
    output_bytes: usize,
    base_retained_bytes: usize,
    terminal_failure: Option<KernelFailure>,
    cancelled: bool,
    function_call_counts: Arc<Mutex<BTreeMap<String, usize>>>,
}

impl KernelRun {
    /// Starts a run after validating the supplied event and execution identity.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn start(
        definition: &KernelDefinition,
        input: Value,
        options: RunOptions,
    ) -> Result<Self, KernelError> {
        let limits = options.limits.validate()?;
        let input_bytes = serialized_size(&input)?;
        if input_bytes > limits.max_input_bytes {
            return Err(KernelError::LimitExceeded("inputBytes"));
        }
        let context_bytes = serialized_size(&Value::Object(options.context.clone()))?;
        let variables_bytes = serialized_size(&Value::Object(options.variables.clone()))?;
        let base_retained_bytes = input_bytes
            .checked_add(context_bytes)
            .and_then(|total| total.checked_add(variables_bytes))
            .ok_or(KernelError::LimitExceeded("retainedBytes"))?;
        if base_retained_bytes > limits.max_retained_bytes {
            return Err(KernelError::LimitExceeded("retainedBytes"));
        }
        let event = input
            .as_object()
            .cloned()
            .ok_or(KernelError::InvalidInput)?;
        if let Some(validator) = definition.validated.input_validator() {
            validator
                .validate(&input)
                .map_err(|_| KernelError::InvalidInput)?;
        }
        if let Some(validator) = definition.event_schema.as_ref() {
            validator
                .validate(&input)
                .map_err(|_| KernelError::InvalidInput)?;
        }
        let run_id = format!("{}:run", options.execution_id);
        let execution_ref = ExecutionRef::new(&options.execution_id, run_id)
            .map_err(|_| KernelError::InvalidExecutionId)?;
        let mut execution = ExecutionContext {
            execution: execution_ref,
            workflow_id: definition.validated.workflow.id.clone(),
            started_at: Some(options.now),
            now: Some(options.now),
            ..ExecutionContext::default()
        };
        let function_resolver = KernelFunctionResolver::new(definition.function_resolver.clone());
        let planner_options = PlannerOptions {
            execution: execution.clone(),
            variables: options.variables,
            function_resolver: Arc::new(function_resolver.clone()),
            ..PlannerOptions::default()
        };
        let planner = Planner::new_with_options(
            &definition.validated,
            event,
            options.context,
            planner_options,
        )
        .map_err(|_| KernelError::InvalidDefinition)?;
        let mut transition = TransitionKernel::new(planner).with_changed_outputs_only();
        let ready = transition.planner_mut().initial_scheduled().into();
        execution.attempt = 1;
        Ok(Self {
            definition: definition.clone(),
            transition,
            ready,
            outstanding: BTreeMap::new(),
            outstanding_order: VecDeque::new(),
            outstanding_input_bytes: 0,
            pending_nodes: BTreeMap::new(),
            completed_calls: BTreeSet::new(),
            invalidated_calls: BTreeSet::new(),
            execution,
            now: options.now,
            limits,
            steps: 0,
            output_bytes: 0,
            base_retained_bytes,
            terminal_failure: None,
            cancelled: false,
            function_call_counts: function_resolver.counts,
        })
    }

    /// Advances pure work and returns a stable snapshot of outstanding calls or terminal state.
    #[expect(
        clippy::should_implement_trait,
        reason = "The kernel.v1 step protocol names this fallible operation `next`; it is not an iterator."
    )]
    pub fn next(&mut self) -> Result<KernelStep, KernelError> {
        if self.cancelled {
            return Ok(KernelStep::Cancelled);
        }
        if self.status().is_terminal() {
            return Ok(self.terminal_step());
        }
        if self.ready.is_empty() {
            let newly_ready = self.planner_mut().plan_pending();
            self.ready.extend(newly_ready);
        }
        while let Some(scheduled) = self.ready.pop_front() {
            let kind = scheduled
                .spec
                .operation
                .execution_kind()
                .to_ascii_uppercase();
            let input = self
                .planner()
                .resolve_input_with_functions(&scheduled.spec)
                .map_err(kernel_resolution_error)?;
            let input_value = Value::Object(input.values.clone());
            let input_size = serialized_size(&input_value)?;
            if input_size > MAX_EXPRESSION_OUTPUT_BYTES {
                return Err(KernelError::LimitExceeded("expressionOutputBytes"));
            }
            self.ensure_retained_capacity(input_size)?;
            if is_pure_operation(&kind) {
                let (output, variables, error_code) = if kind == "MATCH" {
                    (JsonMap::new(), VariablePatch::default(), None)
                } else {
                    self.execute_pure(&scheduled, input)?
                };
                self.complete_node(scheduled, output, variables, error_code, self.now, None)?;
            } else {
                self.validate_operation_input(&kind, &input_value)?;
                if self.outstanding.len() >= self.limits.max_pending_calls {
                    return Err(KernelError::LimitExceeded("pendingCalls"));
                }
                let call_id = format!(
                    "{}:{}:1",
                    self.execution.execution.execution_id, scheduled.spec.id
                );
                let call = PendingCall {
                    call_id: call_id.clone(),
                    execution_id: self.execution.execution.execution_id.to_string(),
                    node_id: scheduled.spec.id.clone(),
                    operation: scheduled.spec.operation.kind().to_owned(),
                    input: input_value,
                    attempt: 1,
                };
                let next_pending_input_bytes = self
                    .outstanding_input_bytes
                    .checked_add(input_size)
                    .ok_or(KernelError::LimitExceeded("retainedBytes"))?;
                self.pending_nodes.insert(call_id.clone(), scheduled);
                self.outstanding_order.push_back(call_id.clone());
                self.outstanding
                    .insert(call_id, PendingRecord { call, input_size });
                self.outstanding_input_bytes = next_pending_input_bytes;
            }
            if self.status().is_terminal() {
                self.invalidate_outstanding();
                return Ok(self.terminal_step());
            }
        }
        if self.status().is_terminal() {
            self.invalidate_outstanding();
            return Ok(self.terminal_step());
        }
        if !self.outstanding.is_empty() {
            return Ok(KernelStep::Pending {
                calls: self
                    .outstanding_order
                    .iter()
                    .filter_map(|call_id| {
                        self.outstanding
                            .get(call_id)
                            .map(|record| record.call.clone())
                    })
                    .collect(),
            });
        }
        Err(KernelError::InvalidTransition)
    }

    /// Applies exactly one result for an outstanding call ID.
    pub fn complete(
        &mut self,
        call_id: &str,
        result: CallResult,
        observed_at: DateTime<Utc>,
    ) -> Result<(), KernelError> {
        if self.completed_calls.contains(call_id) {
            return Err(KernelError::DuplicateCompletion);
        }
        if self.invalidated_calls.contains(call_id) {
            return Err(KernelError::LateCompletion);
        }
        if self.cancelled || self.status().is_terminal() {
            return Err(KernelError::LateCompletion);
        }
        if observed_at < self.now {
            return Err(KernelError::NonMonotonicTime);
        }
        let record = self
            .outstanding
            .get(call_id)
            .cloned()
            .ok_or(KernelError::UnknownCall)?;
        let call = record.call;
        if let CallResult::Success(output) = &result {
            if !output.is_object() {
                return Err(KernelError::InvalidOutput);
            }
            self.validate_operation_output(&call.operation.to_ascii_uppercase(), output)?;
            self.validate_node_output(&call.node_id, output)?;
            self.ensure_output_capacity(output)?;
        }
        if let CallResult::Failure(failure) = &result
            && !is_stable_code(&failure.code)
        {
            return Err(KernelError::InvalidOutput);
        }
        if self.steps >= self.limits.max_steps {
            return Err(KernelError::LimitExceeded("steps"));
        }
        let completion_size = match &result {
            CallResult::Success(output) => serialized_size(output)?,
            CallResult::Failure(failure) => {
                serialized_size(&Value::from(failure.message.as_deref().unwrap_or_default()))?
            }
        };
        self.ensure_retained_capacity(completion_size)?;
        let remaining_pending_input_bytes = self
            .outstanding_input_bytes
            .checked_sub(record.input_size)
            .ok_or(KernelError::LimitExceeded("retainedBytes"))?;
        self.outstanding.remove(call_id);
        self.outstanding_input_bytes = remaining_pending_input_bytes;
        if let Some(position) = self
            .outstanding_order
            .iter()
            .position(|pending_id| pending_id == call_id)
        {
            self.outstanding_order.remove(position);
        }
        self.completed_calls.insert(call_id.to_owned());
        let scheduled = self
            .pending_nodes
            .remove(call_id)
            .ok_or(KernelError::UnknownCall)?;
        self.now = observed_at;
        self.execution.now = Some(observed_at);
        let execution = self.execution.clone();
        self.planner_mut().set_execution_context(execution);
        match result {
            CallResult::Success(output) => {
                let values = output
                    .as_object()
                    .cloned()
                    .ok_or(KernelError::InvalidOutput)?;
                self.complete_node(
                    scheduled,
                    values,
                    VariablePatch::default(),
                    None,
                    observed_at,
                    Some(completion_size),
                )?;
            }
            CallResult::Failure(failure) => {
                self.complete_node(
                    scheduled,
                    JsonMap::new(),
                    VariablePatch::default(),
                    Some(failure.code.clone()),
                    observed_at,
                    Some(completion_size),
                )?;
                self.terminal_failure = Some(failure);
            }
        }
        if self.status().is_terminal() {
            self.invalidate_outstanding();
        }
        Ok(())
    }

    /// Advances expression time without consulting a wall clock.
    pub fn advance_time(&mut self, now: DateTime<Utc>) -> Result<(), KernelError> {
        if self.cancelled || self.status().is_terminal() {
            return Err(KernelError::RunTerminal);
        }
        if now < self.now {
            return Err(KernelError::NonMonotonicTime);
        }
        self.now = now;
        self.execution.now = Some(now);
        let execution = self.execution.clone();
        self.planner_mut().set_execution_context(execution);
        Ok(())
    }

    /// Cancels the run and invalidates every operation call already handed to the application.
    pub fn cancel(&mut self) -> Result<(), KernelError> {
        if !self.cancelled && !self.status().is_terminal() {
            self.cancelled = true;
            self.invalidate_outstanding();
        }
        Ok(())
    }

    /// Returns execution identity and statuses without exposing input or output payloads.
    pub fn inspect(&self) -> KernelInspection {
        let planner = self.planner();
        KernelInspection {
            execution_id: self.execution.execution.execution_id.to_string(),
            status: if self.cancelled {
                WorkflowStatus::Cancelled
            } else {
                planner.workflow_status_public()
            },
            nodes: planner.statuses().into_iter().collect(),
            pending_calls: self.outstanding.len(),
            steps: self.steps,
            function_calls: self
                .function_call_counts
                .lock()
                .map(|counts| counts.clone())
                .unwrap_or_default(),
        }
    }

    fn execute_pure(
        &self,
        scheduled: &ScheduledNode,
        input: ResolvedInput,
    ) -> Result<(JsonMap, VariablePatch, Option<String>), KernelError> {
        let kind = scheduled
            .spec
            .operation
            .execution_kind()
            .to_ascii_uppercase();
        let operation: Box<dyn NodeOperator> = match kind.as_str() {
            "MAPPING" => Box::new(Mapping::new(Some(scheduled.spec.input.clone()))),
            "SET" => Box::new(Set::new(Some(scheduled.spec.input.clone()))),
            "ASSERT" => Box::new(Assert::new(Some(scheduled.spec.input.clone()))),
            "END" => Box::new(End::new(Some(scheduled.spec.input.clone()))),
            _ => {
                return Err(KernelError::unsupported(
                    "operation",
                    "pure executor is unavailable",
                ));
            }
        };
        let context = NodeContext::new().with_execution(
            &self.execution.execution,
            format!(
                "{}:{}:1",
                self.execution.execution.execution_id, scheduled.spec.id
            ),
            &self.execution,
        );
        let outcome = block_on(operation.run(&context, input, &NodeRuntime::default()));
        match outcome {
            Ok(RunOutcome::Complete(output)) | Ok(RunOutcome::CompleteWithState { output, .. }) => {
                self.ensure_output_capacity(&Value::Object(output.values.clone()))?;
                Ok((output.values, output.variables, None))
            }
            Ok(_) => Err(KernelError::unsupported(
                "operation",
                "a pure operation returned a non-completion outcome",
            )),
            Err(error) => Ok((
                JsonMap::new(),
                VariablePatch::default(),
                Some(operator_error_code(error)),
            )),
        }
    }

    fn complete_node(
        &mut self,
        scheduled: ScheduledNode,
        output: JsonMap,
        variables: VariablePatch,
        error_code: Option<String>,
        finished_at: DateTime<Utc>,
        measured_output_size: Option<usize>,
    ) -> Result<(), KernelError> {
        let output_value = Value::Object(output.clone());
        self.ensure_output_capacity(&output_value)?;
        if error_code.is_none() {
            self.validate_node_output(&scheduled.spec.id, &output_value)?;
        }
        let output_size = match measured_output_size {
            Some(size) => size,
            None => serialized_size(&output_value)?,
        };
        self.ensure_retained_capacity(output_size)?;
        if self.steps >= self.limits.max_steps {
            return Err(KernelError::LimitExceeded("steps"));
        }
        let completion = NodeCompletion {
            node_id: scheduled.spec.id.clone(),
            output,
            error: error_code,
            scheduling_batch_index: 0,
            matched_trigger_rule_index: scheduled.matched_trigger_rule_index,
            matched_trigger: scheduled.matched_trigger,
            finished_at,
            variables,
        };
        let transition = self
            .transition
            .apply(TransitionInput::at_completion(completion))
            .map_err(|_| KernelError::InvalidTransition)?;
        self.steps += 1;
        self.output_bytes = self.output_bytes.saturating_add(output_size);
        self.ready.extend(transition.ready);
        Ok(())
    }

    fn validate_operation_input(&self, kind: &str, input: &Value) -> Result<(), KernelError> {
        if let Some(schema) = self
            .definition
            .operation_schemas
            .get(kind)
            .and_then(|schema| schema.input.as_ref())
        {
            schema
                .validate(input)
                .map_err(|_| KernelError::InvalidInput)?;
        }
        Ok(())
    }

    fn validate_operation_output(&self, kind: &str, output: &Value) -> Result<(), KernelError> {
        if let Some(schema) = self
            .definition
            .operation_schemas
            .get(kind)
            .and_then(|schema| schema.output.as_ref())
        {
            schema
                .validate(output)
                .map_err(|_| KernelError::InvalidOutput)?;
        }
        Ok(())
    }

    fn validate_node_output(&self, node_id: &str, output: &Value) -> Result<(), KernelError> {
        if let Some(schema) = self.planner().output_validator(node_id) {
            schema
                .validate(output)
                .map_err(|_| KernelError::InvalidOutput)?;
        }
        Ok(())
    }

    fn ensure_output_capacity(&self, output: &Value) -> Result<(), KernelError> {
        let next = self
            .output_bytes
            .checked_add(serialized_size(output)?)
            .ok_or(KernelError::LimitExceeded("outputBytes"))?;
        if next > self.limits.max_output_bytes {
            return Err(KernelError::LimitExceeded("outputBytes"));
        }
        Ok(())
    }

    fn ensure_retained_capacity(&self, additional: usize) -> Result<(), KernelError> {
        let retained = self
            .base_retained_bytes
            .checked_add(self.output_bytes)
            .and_then(|total| total.checked_add(self.outstanding_input_bytes))
            .and_then(|total| total.checked_add(additional))
            .ok_or(KernelError::LimitExceeded("retainedBytes"))?;
        if retained > self.limits.max_retained_bytes {
            return Err(KernelError::LimitExceeded("retainedBytes"));
        }
        Ok(())
    }

    fn terminal_step(&self) -> KernelStep {
        let status = self.status();
        if status == WorkflowStatus::Cancelled || self.cancelled {
            return KernelStep::Cancelled;
        }
        if status == WorkflowStatus::Failed {
            return KernelStep::Failed {
                error: self
                    .terminal_failure
                    .clone()
                    .unwrap_or_else(|| KernelFailure::new("FLEKTOR.KERNEL.WORKFLOW_FAILED", false)),
            };
        }
        let output = self.workflow_output();
        if self
            .definition
            .workflow_output_schema
            .as_ref()
            .is_some_and(|schema| schema.validate(&output).is_err())
        {
            return KernelStep::Failed {
                error: KernelFailure::new("FLEKTOR.KERNEL.INVALID_OUTPUT", false),
            };
        }
        KernelStep::Completed { status, output }
    }

    fn workflow_output(&self) -> Value {
        let planner = self.planner();
        let outputs = planner.outputs();
        if let Some(node) = self.definition.validated.workflow.response_node.as_ref()
            && let Some(output) = outputs.get(node)
        {
            return Value::Object(output.clone());
        }
        let document = &self.definition.validated;
        let result = if document.declares_end_node() {
            document
                .nodes
                .iter()
                .rev()
                .filter(|node| node.operation == Operation::End)
                .find_map(|node| outputs.get(&node.id))
        } else {
            document
                .final_nodes(|node| outputs.contains_key(node))
                .first()
                .and_then(|node| outputs.get(*node))
        };
        Value::Object(result.cloned().unwrap_or_default())
    }

    fn invalidate_outstanding(&mut self) {
        self.invalidated_calls
            .extend(self.outstanding.keys().cloned());
        self.outstanding.clear();
        self.outstanding_order.clear();
        self.outstanding_input_bytes = 0;
        self.pending_nodes.clear();
    }

    fn status(&self) -> WorkflowStatus {
        if self.cancelled {
            WorkflowStatus::Cancelled
        } else {
            self.planner().workflow_status_public()
        }
    }

    fn planner(&self) -> &Planner {
        self.transition.planner()
    }

    fn planner_mut(&mut self) -> &mut Planner {
        self.transition.planner_mut()
    }
}

fn kernel_resolution_error(error: PlannerResolutionError) -> KernelError {
    match error {
        PlannerResolutionError::Expression(ExprError::FunctionFailed { code }) => {
            KernelError::FunctionFailed { code }
        }
        PlannerResolutionError::Expression(ExprError::FunctionArity) => KernelError::FunctionArity,
        PlannerResolutionError::FunctionsPending(_) => KernelError::InvalidTransition,
        PlannerResolutionError::Core(_) | PlannerResolutionError::Expression(_) => {
            KernelError::InvalidInput
        }
    }
}

fn serialized_size(value: &Value) -> Result<usize, KernelError> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| KernelError::InvalidOutput)
}

#[allow(unreachable_patterns)]
fn operator_error_code(error: OperatorError) -> String {
    match error {
        OperatorError::Classified(failure) => failure.code.to_string(),
        OperatorError::Failed(message) => message
            .split_once(':')
            .map(|(code, _)| code.trim().to_owned())
            .filter(|code| is_stable_code(code))
            .unwrap_or_else(|| "FLEKTOR.KERNEL.NODE_FAILED".into()),
        OperatorError::Message(_) | OperatorError::InternalPanic(_) => {
            "FLEKTOR.KERNEL.NODE_FAILED".into()
        }
        _ => "FLEKTOR.KERNEL.NODE_FAILED".into(),
    }
}

fn is_stable_code(code: &str) -> bool {
    code.bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_uppercase())
        && code.bytes().all(|byte| {
            byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'.'
        })
}

#[cfg(test)]
mod tests {
    use super::{
        CallResult, HandlerRegistry, KernelCancellation, KernelError, KernelLimits, KernelRun,
        KernelRunnerOptions, KernelStep, OperationHandler, PendingCall, RunOptions,
        run_to_completion, run_to_completion_with_cancellation, serialized_size,
    };
    use crate::kernel::{KernelDefinition, KernelFailure, KernelProfile};
    use async_trait::async_trait;
    use chrono::{DateTime, Duration, Utc};
    use flektor_contracts::domain::workflow::WorkflowStatus;
    use flektor_contracts::ports::{EffectClass, EffectDeclaration, OperatorDescriptor};
    use futures::executor::block_on;
    use serde_json::{Value, json};

    fn now() -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(1_798_761_600, 0).expect("timestamp")
    }

    fn compile(document: &Value, profile: &KernelProfile) -> KernelDefinition {
        KernelDefinition::compile(
            serde_json::to_string(&document)
                .expect("encode definition")
                .as_bytes(),
            profile,
        )
        .expect("compile kernel definition")
    }

    fn external_profile(output_schema: &Value) -> KernelProfile {
        let mut descriptor = OperatorDescriptor {
            kind: "app.lookup".into(),
            schema_version: 1,
            config_schema: json!({"type": "object"})
                .as_object()
                .cloned()
                .expect("schema"),
            graph_rules: json!({
                "role": "task",
                "inputs": {"min": 1, "max": 256},
                "outputs": {"succeeded": {"max": 256}, "failed": {"max": 256}},
                "allowedSources": ["*"],
                "allowedTargets": ["*"],
                "allowedEdgeKinds": ["trigger"],
                "canBeStart": true,
                "canBeTerminal": true
            })
            .as_object()
            .cloned()
            .expect("graph rules"),
            output_schema: output_schema.as_object().cloned().unwrap_or_default(),
            effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
            ..OperatorDescriptor::default()
        };
        descriptor.label = "Application lookup".into();
        KernelProfile::v1().with_operation(descriptor)
    }

    fn external_definition() -> Value {
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": "lookup", "entry": ["lookup"], "response_node": "lookup"},
            "nodes": [{"id": "lookup", "operation": "app.lookup", "input": {"key": "@event.key"}}]
        })
    }

    fn assert_pending_input_bytes_match_records(run: &KernelRun) {
        let measured = run
            .outstanding
            .values()
            .map(|record| serialized_size(&record.call.input).expect("serialize pending input"))
            .sum::<usize>();
        assert_eq!(run.outstanding_input_bytes, measured);
    }

    #[test]
    fn pure_mapping_runs_to_completion_through_the_shared_planner() {
        let definition = compile(
            &json!({
                "api_version": "1.0.0",
                "workflow": {"id": "mapping", "entry": ["map"], "response_node": "map"},
                "nodes": [{"id": "map", "operation": "mapping", "input": {"answer": 42}}]
            }),
            &KernelProfile::v1(),
        );
        let mut run = KernelRun::start(
            &definition,
            json!({"request": "demo"}),
            RunOptions::new("exec-mapping", now()),
        )
        .expect("start run");

        assert_eq!(
            run.next().expect("next"),
            KernelStep::Completed {
                status: WorkflowStatus::Succeeded,
                output: json!({"answer": 42}),
            }
        );
        assert_eq!(run.inspect().steps, 1);
    }

    #[test]
    fn external_call_is_stable_and_duplicate_results_are_rejected() {
        let profile = external_profile(&Value::Null);
        let definition = compile(&external_definition(), &profile);
        let mut run = KernelRun::start(
            &definition,
            json!({"key": "customer"}),
            RunOptions::new("exec-lookup", now()),
        )
        .expect("start run");
        let KernelStep::Pending { calls } = run.next().expect("pending") else {
            panic!("expected pending call");
        };
        let call = calls.first().expect("one call");
        assert_eq!(call.input, json!({"key": "customer"}));
        assert_eq!(
            run.next().expect("repeat pending"),
            KernelStep::Pending {
                calls: calls.clone()
            }
        );

        run.complete(
            &call.call_id,
            CallResult::Success(json!({"value": "found"})),
            now() + Duration::seconds(1),
        )
        .expect("complete call");
        assert!(matches!(
            run.complete(
                &call.call_id,
                CallResult::Success(json!({"value": "duplicate"})),
                now() + Duration::seconds(2),
            ),
            Err(KernelError::DuplicateCompletion)
        ));
        assert_pending_input_bytes_match_records(&run);
        assert_eq!(
            run.next().expect("completed"),
            KernelStep::Completed {
                status: WorkflowStatus::Succeeded,
                output: json!({"value": "found"}),
            }
        );
    }

    #[test]
    fn invalid_output_does_not_consume_the_pending_call() {
        let profile = external_profile(&json!({"type": "object", "required": ["value"]}));
        let definition = compile(&external_definition(), &profile);
        let mut run = KernelRun::start(
            &definition,
            json!({"key": "customer"}),
            RunOptions::new("exec-schema", now()),
        )
        .expect("start run");
        let KernelStep::Pending { calls } = run.next().expect("pending") else {
            panic!("expected pending call");
        };
        let call_id = calls[0].call_id.clone();

        assert_eq!(
            run.complete(
                &call_id,
                CallResult::Success(json!({"missing": true})),
                now(),
            ),
            Err(KernelError::InvalidOutput)
        );
        assert_eq!(run.inspect().pending_calls, 1);
        assert_pending_input_bytes_match_records(&run);
        run.complete(&call_id, CallResult::Success(json!({"value": true})), now())
            .expect("valid retry of completion");
        assert_pending_input_bytes_match_records(&run);
    }

    #[test]
    fn unsupported_workflow_policies_are_rejected_at_compile_time() {
        let profile = KernelProfile::v1();
        let invalid = json!({
            "api_version": "1.0.0",
            "workflow": {"id": "retry", "entry": ["map"], "response_node": "map"},
                "nodes": [{"id": "map", "operation": "mapping", "policies": {"retries": {"max_attempts": 2, "backoff_ms": 0}}}]
        });

        let error = match KernelDefinition::compile(
            serde_json::to_string(&invalid)
                .expect("encode definition")
                .as_bytes(),
            &profile,
        ) {
            Ok(_) => panic!("retries are unsupported"),
            Err(error) => error,
        };

        assert_eq!(error.code(), "FLEKTOR.KERNEL.UNSUPPORTED_FEATURE");
    }

    #[test]
    fn workflow_lifecycle_references_are_rejected_at_compile_time() {
        let definition = json!({
            "api_version": "1.0.0",
            "workflow": {"id": "secret", "entry": ["map"], "response_node": "map"},
            "nodes": [{"id": "map", "operation": "mapping", "input": {"value": "@secret.apiKey"}}]
        });

        let error = match KernelDefinition::compile(
            serde_json::to_string(&definition)
                .expect("encode definition")
                .as_bytes(),
            &KernelProfile::v1(),
        ) {
            Ok(_) => panic!("secret references are unsupported"),
            Err(error) => error,
        };

        assert_eq!(error.code(), "FLEKTOR.KERNEL.UNSUPPORTED_FEATURE");
    }

    #[test]
    fn run_rejects_input_and_retained_state_over_limits() {
        let definition = compile(
            &json!({
                "api_version": "1.0.0",
                "workflow": {"id": "mapping", "entry": ["map"], "response_node": "map"},
                "nodes": [{"id": "map", "operation": "mapping", "input": {"answer": 42}}]
            }),
            &KernelProfile::v1(),
        );
        let mut input_limited = RunOptions::new("exec-input-limit", now());
        input_limited.limits.max_input_bytes = 2;
        assert!(matches!(
            KernelRun::start(&definition, json!({"answer": 42}), input_limited),
            Err(KernelError::LimitExceeded("inputBytes"))
        ));

        let mut retained_limited = RunOptions::new("exec-retained-limit", now());
        retained_limited.limits.max_retained_bytes = 1;
        assert!(matches!(
            KernelRun::start(&definition, json!({}), retained_limited),
            Err(KernelError::LimitExceeded("retainedBytes"))
        ));
    }

    #[test]
    fn run_rejects_zero_limits_before_execution() {
        let definition = compile(&external_definition(), &external_profile(&Value::Null));
        let mut options = RunOptions::new("exec-invalid-limit", now());
        options.limits = KernelLimits {
            max_steps: 0,
            ..KernelLimits::default()
        };

        assert!(matches!(
            KernelRun::start(&definition, json!({"key": "customer"}), options),
            Err(KernelError::InvalidLimit("maxSteps"))
        ));
    }

    #[test]
    fn run_rejects_unknown_and_non_monotonic_completions_without_consuming_the_call() {
        let definition = compile(&external_definition(), &external_profile(&Value::Null));
        let mut run = KernelRun::start(
            &definition,
            json!({"key": "customer"}),
            RunOptions::new("exec-time", now()),
        )
        .expect("start run");
        let KernelStep::Pending { calls } = run.next().expect("pending") else {
            panic!("expected pending call");
        };
        let call_id = calls[0].call_id.clone();

        assert_eq!(
            run.complete(
                "unknown-call",
                CallResult::Success(json!({"value": "found"})),
                now(),
            ),
            Err(KernelError::UnknownCall)
        );
        assert_eq!(
            run.complete(
                &call_id,
                CallResult::Success(json!({"value": "found"})),
                now() - Duration::seconds(1),
            ),
            Err(KernelError::NonMonotonicTime)
        );
        assert_eq!(run.inspect().pending_calls, 1);
    }

    #[test]
    fn run_enforces_pending_call_limit() {
        let definition = compile(
            &json!({
                "api_version": "1.0.0",
                "workflow": {"id": "lookup", "entry": ["lookup-a", "lookup-b"]},
                "nodes": [
                    {"id": "lookup-a", "operation": "app.lookup", "input": {"key": "a"}},
                    {"id": "lookup-b", "operation": "app.lookup", "input": {"key": "b"}}
                ]
            }),
            &external_profile(&Value::Null),
        );
        let mut options = RunOptions::new("exec-pending-limit", now());
        options.limits.max_pending_calls = 1;
        let mut run = KernelRun::start(&definition, json!({}), options).expect("start run");

        assert!(matches!(
            run.next(),
            Err(KernelError::LimitExceeded("pendingCalls"))
        ));
        assert_eq!(run.inspect().pending_calls, 1);
    }

    #[test]
    fn pending_calls_keep_the_planner_ready_order() {
        let definition = compile(
            &json!({
                "api_version": "1.0.0",
                "workflow": {
                    "id": "parallel-lookup",
                    "entry": ["lookup-b", "lookup-a"],
                    "response_node": "lookup-a"
                },
                "nodes": [
                    {"id": "lookup-b", "operation": "app.lookup", "input": {"key": "b"}},
                    {"id": "lookup-a", "operation": "app.lookup", "input": {"key": "a"}}
                ]
            }),
            &external_profile(&Value::Null),
        );
        let mut run =
            KernelRun::start(&definition, json!({}), RunOptions::new("exec-order", now()))
                .expect("start run");
        let KernelStep::Pending { calls } = run.next().expect("pending") else {
            panic!("expected pending calls");
        };

        assert_eq!(
            calls
                .iter()
                .map(|call| call.node_id.as_str())
                .collect::<Vec<_>>(),
            ["lookup-b", "lookup-a"]
        );
    }

    #[test]
    fn pending_input_byte_cache_tracks_permuted_completions_and_invalid_results() {
        let profile = external_profile(&json!({"type": "object", "required": ["value"]}));
        let definition = compile(
            &json!({
                "api_version": "1.0.0",
                "workflow": {
                    "id": "parallel-lookup",
                    "entry": ["lookup-a", "lookup-b", "lookup-c"]
                },
                "nodes": [
                    {"id": "lookup-a", "operation": "app.lookup", "input": {"key": "@event.a"}},
                    {"id": "lookup-b", "operation": "app.lookup", "input": {"key": "@event.b"}},
                    {"id": "lookup-c", "operation": "app.lookup", "input": {"key": "@event.c"}}
                ]
            }),
            &profile,
        );
        let orders = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];

        for (order_index, order) in orders.into_iter().enumerate() {
            let mut run = KernelRun::start(
                &definition,
                json!({"a": "short", "b": "medium-value", "c": "longer-pending-value"}),
                RunOptions::new(format!("exec-pending-accounting-{order_index}"), now()),
            )
            .expect("start run");
            let KernelStep::Pending { calls } = run.next().expect("pending") else {
                panic!("expected pending calls");
            };
            assert_eq!(calls.len(), 3);
            assert_pending_input_bytes_match_records(&run);

            assert_eq!(
                run.complete(
                    &calls[order[0]].call_id,
                    CallResult::Success(json!({"missing": true})),
                    now(),
                ),
                Err(KernelError::InvalidOutput)
            );
            assert_pending_input_bytes_match_records(&run);

            for index in order {
                run.complete(
                    &calls[index].call_id,
                    CallResult::Success(json!({"value": index})),
                    now(),
                )
                .expect("complete call");
                assert_pending_input_bytes_match_records(&run);
            }
            assert_eq!(run.outstanding_input_bytes, 0);
        }
    }

    #[test]
    fn pending_input_byte_cache_covers_wide_batches_through_the_default_limit() {
        for width in [1, 8, 32, 64] {
            let node_ids = (0..width)
                .map(|index| format!("lookup-{index}"))
                .collect::<Vec<_>>();
            let definition = compile(
                &json!({
                    "api_version": "1.0.0",
                    "workflow": {"id": "wide-lookup", "entry": node_ids},
                    "nodes": (0..width)
                        .map(|index| json!({
                            "id": format!("lookup-{index}"),
                            "operation": "app.lookup",
                            "input": {"key": format!("key-{index:04}")}
                        }))
                        .collect::<Vec<_>>()
                }),
                &external_profile(&Value::Null),
            );
            let mut run = KernelRun::start(
                &definition,
                json!({}),
                RunOptions::new(format!("exec-wide-pending-{width}"), now()),
            )
            .expect("start run");
            let KernelStep::Pending { calls } = run.next().expect("pending") else {
                panic!("expected pending calls");
            };
            assert_eq!(calls.len(), width);
            assert_pending_input_bytes_match_records(&run);

            for call in calls.iter().rev() {
                run.complete(
                    &call.call_id,
                    CallResult::Success(json!({"value": "found"})),
                    now(),
                )
                .expect("complete call");
                assert_pending_input_bytes_match_records(&run);
            }
            assert_eq!(run.outstanding_input_bytes, 0);
        }
    }

    #[test]
    fn pending_input_byte_cache_tracks_new_work_after_partial_completion() {
        let definition = compile(
            &json!({
                "api_version": "1.0.0",
                "workflow": {
                    "id": "chained-lookup",
                    "entry": ["lookup-a", "lookup-b"],
                    "completion_policy": "all_completed",
                    "response_node": "lookup-c"
                },
                "edges": [{"from": "lookup-a", "to": "lookup-c"}],
                "nodes": [
                    {"id": "lookup-a", "operation": "app.lookup", "input": {"key": "@event.a"}},
                    {"id": "lookup-b", "operation": "app.lookup", "input": {"key": "@event.b"}},
                    {"id": "lookup-c", "operation": "app.lookup", "input": {"key": "@node.lookup-a.output.value"}}
                ]
            }),
            &external_profile(&Value::Null),
        );
        let mut run = KernelRun::start(
            &definition,
            json!({"a": "initial", "b": "still-pending"}),
            RunOptions::new("exec-new-pending-work", now()),
        )
        .expect("start run");
        let KernelStep::Pending { calls } = run.next().expect("initial pending") else {
            panic!("expected initial pending calls");
        };
        let lookup_a = calls
            .iter()
            .find(|call| call.node_id == "lookup-a")
            .expect("lookup a");
        let lookup_b_id = calls
            .iter()
            .find(|call| call.node_id == "lookup-b")
            .expect("lookup b")
            .call_id
            .clone();
        assert_eq!(calls.len(), 2);
        assert_pending_input_bytes_match_records(&run);

        run.complete(
            &lookup_a.call_id,
            CallResult::Success(json!({"value": "resolved"})),
            now(),
        )
        .expect("complete lookup a");
        assert_pending_input_bytes_match_records(&run);
        let KernelStep::Pending { calls } = run.next().expect("new dependent pending call") else {
            panic!("expected pending calls after scheduling dependent work");
        };
        let lookup_c = calls
            .iter()
            .find(|call| call.node_id == "lookup-c")
            .expect("lookup c was scheduled");
        assert_eq!(calls.len(), 2);
        assert!(calls.iter().any(|call| call.call_id == lookup_b_id));
        assert_eq!(lookup_c.input, json!({"key": "resolved"}));
        assert_pending_input_bytes_match_records(&run);

        run.complete(
            &lookup_b_id,
            CallResult::Success(json!({"value": "b"})),
            now(),
        )
        .expect("complete lookup b");
        assert_pending_input_bytes_match_records(&run);
        run.complete(
            &lookup_c.call_id,
            CallResult::Success(json!({"value": "c"})),
            now(),
        )
        .expect("complete lookup c");
        assert_eq!(run.outstanding_input_bytes, 0);
        assert_pending_input_bytes_match_records(&run);
    }

    #[test]
    fn pending_input_byte_cache_preserves_simultaneous_completion_limits() {
        let definition = compile(&external_definition(), &external_profile(&Value::Null));
        let input = json!({"key": "customer"});
        let output = json!({"value": "found"});
        let mut measuring_run = KernelRun::start(
            &definition,
            input.clone(),
            RunOptions::new("exec-measure-retained", now()),
        )
        .expect("start measuring run");
        let base_retained_bytes = measuring_run.base_retained_bytes;
        let pending_bytes = serialized_size(&json!({"key": "customer"})).expect("input size");
        let completion_bytes = serialized_size(&output).expect("output size");
        let exact_limit = base_retained_bytes + pending_bytes + completion_bytes;
        let KernelStep::Pending { calls } = measuring_run.next().expect("pending") else {
            panic!("expected pending call");
        };
        assert_eq!(measuring_run.outstanding_input_bytes, pending_bytes);
        measuring_run
            .complete(
                &calls[0].call_id,
                CallResult::Success(output.clone()),
                now(),
            )
            .expect("exact retained limit fits");

        let mut over_limit_options = RunOptions::new("exec-over-retained-limit", now());
        over_limit_options.limits.max_retained_bytes = exact_limit - 1;
        let mut over_limit_run =
            KernelRun::start(&definition, input, over_limit_options).expect("start run");
        let KernelStep::Pending { calls } = over_limit_run.next().expect("pending") else {
            panic!("expected pending call");
        };
        assert_eq!(
            over_limit_run.complete(&calls[0].call_id, CallResult::Success(output), now(),),
            Err(KernelError::LimitExceeded("retainedBytes"))
        );
        assert_eq!(over_limit_run.outstanding_input_bytes, pending_bytes);
        assert_pending_input_bytes_match_records(&over_limit_run);
    }

    #[test]
    fn pending_input_byte_cache_tracks_mixed_failures_and_cancellation() {
        let definition = compile(
            &json!({
                "api_version": "1.0.0",
                "workflow": {
                    "id": "parallel-lookup",
                    "entry": ["lookup-a", "lookup-b", "lookup-c"],
                    "response_node": "lookup-a"
                },
                "nodes": [
                    {"id": "lookup-a", "operation": "app.lookup", "input": {"key": "a"}},
                    {"id": "lookup-b", "operation": "app.lookup", "input": {"key": "b"}},
                    {"id": "lookup-c", "operation": "app.lookup", "input": {"key": "c"}}
                ]
            }),
            &external_profile(&Value::Null),
        );
        let mut run = KernelRun::start(
            &definition,
            json!({}),
            RunOptions::new("exec-failed-pending-accounting", now()),
        )
        .expect("start run");
        let KernelStep::Pending { calls } = run.next().expect("pending") else {
            panic!("expected pending calls");
        };
        let call_id = calls[0].call_id.clone();
        let invalidated_call_id = calls[2].call_id.clone();
        assert_pending_input_bytes_match_records(&run);

        run.complete(
            &call_id,
            CallResult::Failure(KernelFailure::new("APP.LOOKUP.FAILED", false)),
            now(),
        )
        .expect("complete with a handler failure");
        assert_pending_input_bytes_match_records(&run);
        assert_eq!(run.outstanding.len(), 2);
        run.complete(
            &calls[1].call_id,
            CallResult::Success(json!({"value": "ok"})),
            now(),
        )
        .expect("complete one successful call");
        assert_pending_input_bytes_match_records(&run);
        run.cancel().expect("cancel remaining calls");
        assert_eq!(run.outstanding_input_bytes, 0);
        assert_pending_input_bytes_match_records(&run);
        assert_eq!(
            run.complete(
                &invalidated_call_id,
                CallResult::Success(json!({"value": "late"})),
                now(),
            ),
            Err(KernelError::LateCompletion)
        );
    }

    #[test]
    fn workflow_expressions_enforce_profile_depth_and_output_limits() {
        let mut nested = Value::Bool(true);
        for _ in 0..65 {
            nested = json!({"nested": nested});
        }
        let deep_document = json!({
            "api_version": "1.0.0",
            "workflow": {"id": "deep", "entry": ["map"], "response_node": "map"},
            "nodes": [{"id": "map", "operation": "mapping", "input": {"value": nested}}]
        });
        assert!(matches!(
            KernelDefinition::compile(
                serde_json::to_string(&deep_document)
                    .expect("encode definition")
                    .as_bytes(),
                &KernelProfile::v1(),
            ),
            Err(KernelError::LimitExceeded("expressionDepth"))
        ));

        let definition = compile(
            &json!({
                "api_version": "1.0.0",
                "workflow": {"id": "large-expression", "entry": ["map"], "response_node": "map"},
                "nodes": [{"id": "map", "operation": "mapping", "input": {"value": "x".repeat(1_048_576)}}]
            }),
            &KernelProfile::v1(),
        );
        let mut run = KernelRun::start(
            &definition,
            json!({}),
            RunOptions::new("exec-expression-size", now()),
        )
        .expect("start run");

        assert!(matches!(
            run.next(),
            Err(KernelError::LimitExceeded("expressionOutputBytes"))
        ));
    }

    #[test]
    fn cancellation_invalidates_outstanding_results_idempotently() {
        let profile = external_profile(&Value::Null);
        let definition = compile(&external_definition(), &profile);
        let mut run = KernelRun::start(
            &definition,
            json!({"key": "customer"}),
            RunOptions::new("exec-cancel", now()),
        )
        .expect("start run");
        let KernelStep::Pending { calls } = run.next().expect("pending") else {
            panic!("expected pending call");
        };
        run.cancel().expect("cancel");
        run.cancel().expect("cancel twice");
        assert_eq!(run.outstanding_input_bytes, 0);
        assert_pending_input_bytes_match_records(&run);
        assert_eq!(run.next().expect("cancelled"), KernelStep::Cancelled);
        assert_eq!(
            run.complete(
                &calls[0].call_id,
                CallResult::Failure(KernelFailure::new("APP.LOOKUP.FAILED", false)),
                now(),
            ),
            Err(KernelError::LateCompletion)
        );
    }

    struct LookupHandler;

    #[async_trait]
    impl OperationHandler for LookupHandler {
        async fn handle(&self, call: PendingCall, _cancellation: KernelCancellation) -> CallResult {
            CallResult::Success(json!({"value": call.input["key"]}))
        }
    }

    struct FailingHandler;

    #[async_trait]
    impl OperationHandler for FailingHandler {
        async fn handle(
            &self,
            _call: PendingCall,
            _cancellation: KernelCancellation,
        ) -> CallResult {
            CallResult::Failure(KernelFailure::new("APP.LOOKUP.UNAVAILABLE", true))
        }
    }

    struct CancellingHandler;

    #[async_trait]
    impl OperationHandler for CancellingHandler {
        async fn handle(&self, _call: PendingCall, cancellation: KernelCancellation) -> CallResult {
            cancellation.cancel();
            assert!(cancellation.is_cancelled());
            CallResult::Failure(KernelFailure::new("APP.LOOKUP.CANCELLED", false))
        }
    }

    #[test]
    fn convenience_runner_requires_and_executes_registered_handlers() {
        let profile = external_profile(&Value::Null);
        let definition = compile(&external_definition(), &profile);
        let missing = HandlerRegistry::default();
        let missing_result = block_on(run_to_completion(
            &definition,
            json!({"key": "customer"}),
            RunOptions::new("exec-lookup", now()),
            &missing,
            KernelRunnerOptions::default(),
        ));
        assert!(matches!(missing_result, Err(KernelError::MissingHandler)));

        let mut handlers = HandlerRegistry::default();
        handlers
            .register("app.lookup", LookupHandler)
            .expect("register lookup handler");
        let result = block_on(run_to_completion(
            &definition,
            json!({"key": "customer"}),
            RunOptions::new("exec-lookup", now()),
            &handlers,
            KernelRunnerOptions::default(),
        ))
        .expect("run to completion");
        assert_eq!(
            result,
            KernelStep::Completed {
                status: WorkflowStatus::Succeeded,
                output: json!({"value": "customer"}),
            }
        );
    }

    #[test]
    fn convenience_runner_preserves_a_typed_handler_failure() {
        let profile = external_profile(&Value::Null);
        let definition = compile(&external_definition(), &profile);
        let mut handlers = HandlerRegistry::default();
        handlers
            .register("app.lookup", FailingHandler)
            .expect("register lookup handler");

        let result = block_on(run_to_completion(
            &definition,
            json!({"key": "customer"}),
            RunOptions::new("exec-lookup-failed", now()),
            &handlers,
            KernelRunnerOptions::default(),
        ))
        .expect("typed failure is a workflow result");
        assert_eq!(
            result,
            KernelStep::Failed {
                error: KernelFailure::new("APP.LOOKUP.UNAVAILABLE", true),
            }
        );
    }

    #[test]
    fn convenience_runner_cancellation_drops_active_handler_work() {
        let profile = external_profile(&Value::Null);
        let definition = compile(&external_definition(), &profile);
        let mut handlers = HandlerRegistry::default();
        handlers
            .register("app.lookup", CancellingHandler)
            .expect("register lookup handler");

        let result = block_on(run_to_completion_with_cancellation(
            &definition,
            json!({"key": "customer"}),
            RunOptions::new("exec-lookup-cancelled", now()),
            &handlers,
            KernelRunnerOptions::default(),
            KernelCancellation::new(),
        ))
        .expect("cancellation is a workflow result");
        assert_eq!(result, KernelStep::Cancelled);
    }
}

use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use crate::Workflow;
use crate::authoring::Diagnostic;
#[cfg(feature = "code")]
use crate::code::CodeWorkflowManifest;
#[cfg(feature = "code")]
use crate::code::host::{
    CodeWorkerError, CodeWorkerRegistry, CodeWorkflowDefinition, workflow_extension,
};
use crate::expressions::{FunctionFailure, FunctionRegistry};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use flektor_contracts::domain::context::{
    Clock, ExecutionContext, ExecutionRef, NodeContext, ProductScope,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::node::{
    NodeDefinition, Operation, Output, ResolvedInput, RunOutcome,
};
use flektor_contracts::domain::runtime::{Idempotency, IdempotencyKey, SecretError, SecretString};
use flektor_contracts::domain::state::{
    ExecutionTrace, ExecutionView, HumanTaskCompletion, NodeTrace,
};
use flektor_contracts::domain::utils::{DecodeIssue, JsonMap, Version};
use flektor_contracts::domain::workflow::{
    ReceiptOutcome, VersionSelector, WorkflowFunction, WorkflowProgram, WorkflowStatus,
};
use flektor_contracts::domain::{
    workflow::WorkflowRegistration,
    workflow::WorkflowRegistryRecord,
    workflow::{DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance},
};
use flektor_contracts::platform::{ExecutionPlatform, MonotonicInstant, TaskHandle};
use flektor_contracts::ports::{
    BuiltinRegistry, EffectClass, EffectDeclaration, Error as NodeError,
    ExecutionWorkflowRegistryStore, InvocationOutcome, JobConsumer, NodeOperator, NodeRuntime,
    OperatorDescriptor, OperatorRegistration, Registry, RuntimePorts, SecretProvider,
    WorkerActivationConnectorKey, WorkerActivationPort, WorkflowCallPort, WorkflowCallRequest,
    WorkflowCallResponse,
};
use flektor_core::application::operators::BuiltinOperators;
use flektor_core::application::plan::Options as PlannerOptions;
use flektor_core::application::semantic::{AuthoringConverter, AuthoringDiagnostic};
use flektor_core::application::validate::ValidatedDocumentCache;
use flektor_runtime::execution::{
    DurableOptions, ExecutionKernel, KernelContext, KernelError, Signal, StartOptions,
};
use flektor_runtime::local::fault_injection::{FaultBarrier, FaultInjector};
use flektor_runtime::local::volatile::{
    VolatileBlobStore, VolatileCache, VolatileEventBus, VolatileExecutionStore,
    VolatileHumanTaskStore, VolatileJobQueue, VolatileLockPort, VolatilePromiseStore,
    VolatileScheduler, VolatileStateStore,
};
use futures::channel::oneshot;
use futures::future::{AbortHandle, Abortable, BoxFuture};
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, watch};

#[cfg(feature = "code")]
use flektor_core::engine_api::WorkflowExtensionRegistry;

/// Failure reported by the engine-backed workflow test harness.
///
/// The harness runs inside the test process of the workflow author, so the text of a failure
/// carries the complete cause.
#[derive(Debug)]
#[non_exhaustive]
#[allow(missing_docs)]
pub enum TestkitError {
    InvalidDocument(String),
    CaseError(String),
    OperatorUnavailable(String),
    Runtime(String),
    ExecutionNotTerminal,
    NoPendingTimer,
}

impl TestkitError {
    /// Returns the stable error code associated with this testkit failure.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::OperatorUnavailable(_) => "OPERATOR_UNAVAILABLE",
            Self::InvalidDocument(_) => "INVALID_WORKFLOW",
            Self::CaseError(_) | Self::NoPendingTimer => "INVALID_INPUT",
            Self::Runtime(_) => "INTERNAL",
            Self::ExecutionNotTerminal => "EXECUTION_RESULT_UNAVAILABLE",
        }
    }

    fn invalid(error: impl Into<CoreError>) -> Self {
        Self::InvalidDocument(error.into().detail())
    }

    fn invalid_authoring(diagnostics: Vec<AuthoringDiagnostic>) -> Self {
        let lines: Vec<String> = diagnostics
            .into_iter()
            .map(|diagnostic| Diagnostic::from(diagnostic).to_string())
            .collect();
        Self::InvalidDocument(lines.join("\n"))
    }

    #[cfg(feature = "code")]
    fn invalid_code(error: &CodeWorkerError) -> Self {
        Self::InvalidDocument(error.detail())
    }

    fn runtime(error: impl Into<CoreError>) -> Self {
        Self::Runtime(error.into().detail())
    }

    fn kernel(error: &KernelError) -> Self {
        Self::Runtime(error.detail())
    }
}

impl Display for TestkitError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        let (problem, cause) = match self {
            Self::InvalidDocument(cause) => ("invalid workflow: ", cause.as_str()),
            Self::CaseError(cause) => ("test case error: ", cause.as_str()),
            Self::OperatorUnavailable(kind) => ("operator is unavailable: ", kind.as_str()),
            Self::Runtime(cause) => ("test runtime failed: ", cause.as_str()),
            Self::ExecutionNotTerminal => (
                "execution is not terminal; if it waits for a timer, call clock().advance_to_next_timer()",
                "",
            ),
            Self::NoPendingTimer => ("no test timer is pending", ""),
        };
        formatter.write_str(problem)?;
        formatter.write_str(cause)
    }
}

impl Error for TestkitError {}

#[derive(Clone, Debug)]
struct ManualTimeSnapshot {
    now: DateTime<Utc>,
    elapsed: Duration,
}

type ExpressionFunctionHandler =
    Box<dyn Fn(&[Value]) -> Result<Value, FunctionFailure> + Send + Sync>;

struct ExpressionFunctionRegistration {
    declaration: WorkflowFunction,
    handler: ExpressionFunctionHandler,
}

/// Clock and scheduler shared by an engine-backed test session.
struct ManualClock {
    state: Arc<Mutex<ManualTimeSnapshot>>,
    updates: watch::Sender<Duration>,
    monotonic_origin: MonotonicInstant,
}

impl ManualClock {
    fn new() -> Self {
        let now = Utc
            .timestamp_opt(1_700_000_000, 0)
            .single()
            .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
        let (updates, _) = watch::channel(Duration::ZERO);
        Self {
            state: Arc::new(Mutex::new(ManualTimeSnapshot {
                now,
                elapsed: Duration::ZERO,
            })),
            updates,
            monotonic_origin: MonotonicInstant::now(),
        }
    }

    fn now(&self) -> DateTime<Utc> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .now
    }

    fn advance_by(&self, duration: Duration) -> Result<DateTime<Utc>, TestkitError> {
        let chrono_duration = ChronoDuration::from_std(duration)
            .map_err(|_| TestkitError::CaseError("test clock duration is out of range".into()))?;
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let now = state
            .now
            .checked_add_signed(chrono_duration)
            .ok_or_else(|| TestkitError::CaseError("test clock overflow".into()))?;
        let elapsed = state
            .elapsed
            .checked_add(duration)
            .ok_or_else(|| TestkitError::CaseError("test clock overflow".into()))?;
        state.now = now;
        state.elapsed = elapsed;
        drop(state);
        self.updates.send_replace(elapsed);
        Ok(now)
    }

    fn advance_to(&self, target: DateTime<Utc>) -> Result<DateTime<Utc>, TestkitError> {
        let now = self.now();
        if target <= now {
            return Ok(now);
        }
        let duration = (target - now)
            .to_std()
            .map_err(|_| TestkitError::CaseError("test clock target is out of range".into()))?;
        self.advance_by(duration)
    }
}

impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        self.now()
    }
}

impl ExecutionPlatform for ManualClock {
    fn spawn(&self, task: BoxFuture<'static, ()>) -> TaskHandle {
        let (abort, registration) = AbortHandle::new_pair();
        let (completion, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let _ = Abortable::new(task, registration).await;
            let _ = completion.send(());
        });
        TaskHandle::new(abort, receiver)
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        let deadline = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .elapsed
            .checked_add(duration)
            .unwrap_or(Duration::MAX);
        let mut updates = self.updates.subscribe();
        Box::pin(async move {
            loop {
                if *updates.borrow_and_update() >= deadline {
                    return;
                }
                if updates.changed().await.is_err() {
                    return;
                }
            }
        })
    }

    fn monotonic_now(&self) -> MonotonicInstant {
        let elapsed = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .elapsed;
        self.monotonic_origin
            .checked_add(elapsed)
            .unwrap_or(self.monotonic_origin)
    }
}

#[derive(Clone)]
enum HandlerReply {
    Output(JsonMap),
    Failure(String),
}

/// A sequence of deterministic replies for a mocked operator kind.
#[derive(Clone)]
#[non_exhaustive]
/// Reply sequence and observed deliveries for a test operator handler.
pub struct Handler {
    replies: Arc<Mutex<VecDeque<HandlerReply>>>,
    deliveries: Arc<Mutex<Vec<TestHandlerDelivery>>>,
}

/// One result produced by a mock operator during a real engine activation.
#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
#[allow(missing_docs)]
pub struct TestHandlerDelivery {
    pub node_id: String,
    pub execution: ExecutionRef,
    pub input: JsonMap,
    pub invocation_id: String,
    pub idempotency_key: String,
    pub attempt: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}

impl Handler {
    /// Concatenates the pending replies from multiple handlers into one sequence.
    pub fn sequence(handlers: impl IntoIterator<Item = Handler>) -> Self {
        let replies = handlers
            .into_iter()
            .flat_map(|handler| {
                handler
                    .replies
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .drain(..)
                    .collect::<Vec<_>>()
            })
            .collect();
        Self {
            replies: Arc::new(Mutex::new(replies)),
            deliveries: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Creates a handler that returns one JSON object as its output.
    pub fn output(value: impl Into<Value>) -> Self {
        let reply = match value.into() {
            Value::Object(output) => HandlerReply::Output(output),
            _ => HandlerReply::Failure("test handler output must be a JSON object".into()),
        };
        Self::from_reply(reply)
    }

    /// Creates a handler that fails with the supplied stable error code.
    pub fn fail(code: impl Into<String>) -> Self {
        Self::from_reply(HandlerReply::Failure(code.into()))
    }

    /// Returns the resolved operation deliveries observed by this handler.
    pub fn deliveries(&self) -> Vec<TestHandlerDelivery> {
        self.deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn from_reply(reply: HandlerReply) -> Self {
        Self {
            replies: Arc::new(Mutex::new(VecDeque::from([reply]))),
            deliveries: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn next(&self) -> HandlerReply {
        self.replies
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .unwrap_or_else(|| HandlerReply::Failure("test handler sequence is exhausted".into()))
    }

    fn record(&self, delivery: TestHandlerDelivery) {
        self.deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(delivery);
    }

    fn deliveries_for(&self, execution: &ExecutionRef, node_id: &str) -> Vec<TestHandlerDelivery> {
        self.deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|delivery| &delivery.execution == execution && delivery.node_id == node_id)
            .cloned()
            .collect()
    }
}

struct HandlerOperator {
    spec: NodeDefinition,
    handler: Handler,
}

impl HandlerOperator {
    fn new(kind: String, handler: Handler) -> Self {
        Self {
            spec: NodeDefinition {
                operation: Operation::Custom(kind),
                type_declared: true,
                ..NodeDefinition::default()
            },
            handler,
        }
    }
}

#[async_trait]
impl NodeOperator for HandlerOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, NodeError> {
        let reply = self.handler.next();
        let node_id = node_id_from_invocation(&context.execution.invocation_id);
        let delivery = match &reply {
            HandlerReply::Output(values) => TestHandlerDelivery {
                node_id,
                execution: context.execution.execution.clone(),
                input: input.values,
                invocation_id: context.execution.invocation_id.clone(),
                idempotency_key: context.execution.idempotency_key.clone(),
                attempt: context.execution.attempt,
                output: Some(values.clone()),
                error_code: None,
            },
            HandlerReply::Failure(code) => TestHandlerDelivery {
                node_id,
                execution: context.execution.execution.clone(),
                input: input.values,
                invocation_id: context.execution.invocation_id.clone(),
                idempotency_key: context.execution.idempotency_key.clone(),
                attempt: context.execution.attempt,
                output: None,
                error_code: Some(code.clone()),
            },
        };
        self.handler.record(delivery);
        match reply {
            HandlerReply::Output(values) => Ok(Output {
                values,
                ..Output::default()
            }
            .into_outcome()),
            HandlerReply::Failure(code) => Err(NodeError::Failed(code)),
        }
    }
}

fn node_id_from_invocation(invocation_id: &str) -> String {
    invocation_id
        .splitn(3, ':')
        .nth(2)
        .unwrap_or_default()
        .to_owned()
}

fn test_scope() -> Result<ProductScope, TestkitError> {
    ProductScope::new("local", "default", "default").map_err(TestkitError::runtime)
}

struct InMemoryTestSecrets {
    values: BTreeMap<String, SecretString>,
}

#[async_trait]
impl SecretProvider for InMemoryTestSecrets {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        self.values
            .get(name)
            .map(|value| SecretString::new(value.expose()))
            .ok_or_else(|| SecretError::NotFound(name.to_owned()))
    }
}

struct TestWorkflowCallPort {
    store: Arc<VolatileExecutionStore>,
    kernel: Arc<Mutex<Option<Weak<ExecutionKernel>>>>,
}

#[async_trait]
impl WorkflowCallPort for TestWorkflowCallPort {
    async fn call(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        request: WorkflowCallRequest,
    ) -> Result<WorkflowCallResponse, CoreError> {
        let parent = context.execution.execution_ref()?;
        if parent != request.parent {
            return Err(CoreError::InvalidCommand {
                reason: "workflow call parent does not match the current execution".into(),
            });
        }
        let scope = context.execution.scope.clone();
        let selector = match (request.version.trim(), request.version_tag.as_deref()) {
            (version, None) if !version.is_empty() => {
                VersionSelector::Version(version.parse().map_err(|error| {
                    CoreError::InvalidCommand {
                        reason: format!("{error}"),
                    }
                })?)
            }
            ("", Some(tag)) if !tag.trim().is_empty() => VersionSelector::Tag(tag.into()),
            (version, Some(_)) if !version.is_empty() => {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow call must specify either version or versionTag".into(),
                });
            }
            _ => {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow call requires version or versionTag".into(),
                });
            }
        };
        let registration = self
            .store
            .lookup_workflow_for_start(&scope, &request.workflow_id, selector)
            .await?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: format!(
                    "workflow {} is not registered in scope {}",
                    request.workflow_id,
                    scope.canonical_key()
                ),
            })?
            .registration;
        let idempotency_key = IdempotencyKey::new(format!(
            "workflow-call/{}/{}/{}/{}",
            parent.execution_id,
            parent.run_id,
            context.execution.invocation_id,
            resource.unwrap_or("workflow_call")
        ))
        .map_err(|error| CoreError::InvalidCommand {
            reason: error.to_string(),
        })?;
        let mut metadata = context.execution.clone();
        metadata.execution = ExecutionRef::unassigned();
        metadata.invocation_id = format!("workflow-call:{}", context.execution.invocation_id);
        metadata.workflow_id = registration.definition_id.clone();
        metadata.version = registration.version.to_string();
        metadata.scope = registration.scope.clone();
        metadata.namespace = registration.scope.project_id.clone();
        metadata.environment = registration.scope.environment.clone();
        metadata.root_execution = metadata
            .root_execution
            .clone()
            .or_else(|| Some(parent.clone()));
        metadata.parent_execution = Some(parent);
        metadata.workflow_call_depth = metadata.workflow_call_depth.saturating_add(1);
        metadata.principal = request.principal;
        metadata.baggage = request.baggage;
        metadata.propagated_headers = request.headers;
        metadata.idempotency_key = idempotency_key.as_str().into();
        let options = StartOptions {
            include_node_outputs: true,
            metadata,
            idempotency: Idempotency::Key(idempotency_key),
            variables: request.variables,
            ..StartOptions::default()
        };
        let kernel = self
            .kernel
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "test session kernel".into(),
            })?;
        let receipt = kernel
            .start_registered_workflow(
                context,
                registration.clone(),
                request.event,
                request.context,
                options,
            )
            .await
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
        let output = if receipt.view.status.is_terminal() {
            if receipt
                .view
                .program
                .as_ref()
                .is_some_and(|program| program.owner_key != "graph")
            {
                receipt
                    .view
                    .nodes
                    .get("__flektor_workflow_extension")
                    .map(|node| node.output.as_ref().clone())
                    .unwrap_or_default()
            } else {
                receipt
                    .view
                    .definition
                    .resolve_terminal_with_variables(&receipt.view.nodes, &receipt.view.variables)?
                    .map_or_else(JsonMap::new, |result| result.payload)
            }
        } else {
            JsonMap::new()
        };
        let receipt_outcome = match receipt.outcome {
            InvocationOutcome::Created => ReceiptOutcome::Created,
            InvocationOutcome::Deduplicated => ReceiptOutcome::Deduplicated,
            InvocationOutcome::Conflict { .. } => ReceiptOutcome::Conflict,
        };
        Ok(WorkflowCallResponse {
            workflow_id: registration.definition_id,
            execution: receipt.execution,
            version: registration.version.to_string(),
            workflow_status: receipt.view.status.as_str().into(),
            output,
            variables: receipt.view.variables.into_inner(),
            receipt_outcome,
            started: true,
            reason: None,
        })
    }
}

struct TestSessionInner {
    context: NodeContext,
    clock: Arc<ManualClock>,
    queue: Arc<VolatileJobQueue>,
    store: Arc<VolatileExecutionStore>,
    events: Arc<VolatileEventBus>,
    kernel: Arc<ExecutionKernel>,
    registry: Arc<BuiltinRegistry>,
    handlers: BTreeMap<String, Handler>,
    #[cfg(feature = "code")]
    code_registrations: BTreeMap<(String, String), WorkflowRegistration>,
    redelivery_requests: Mutex<Vec<(ExecutionRef, String)>>,
    execution_counter: AtomicU64,
    drain_lock: AsyncMutex<()>,
}

/// Engine-backed test environment using Flektor's durable runtime with volatile stores.
#[non_exhaustive]
pub struct TestSession {
    inner: Arc<TestSessionInner>,
}

/// Builder for an isolated engine-backed test session.
#[derive(Default)]
#[non_exhaustive]
pub struct TestSessionBuilder {
    handlers: BTreeMap<String, Handler>,
    expression_functions: Vec<ExpressionFunctionRegistration>,
    secrets: BTreeMap<String, String>,
    seed: u64,
    #[cfg(feature = "code")]
    code_workflows: Vec<CodeWorkflowDefinition>,
    worker_activation_port: Option<AssertUnwindSafe<Arc<dyn WorkerActivationPort>>>,
}

/// Reference to a workflow validated by a test session.
#[derive(Clone)]
#[non_exhaustive]
#[allow(missing_docs)]
pub struct TestWorkflowRegistration {
    pub workflow_id: String,
    pub workflow_version: String,
    registration: WorkflowRegistration,
}

impl TestWorkflowRegistration {
    /// Returns the digest of the registered workflow artifact.
    pub fn digest(&self) -> &str {
        self.registration.artifact.digest.as_str()
    }
}

/// Handle to one execution driven by a test session.
#[derive(Clone)]
#[non_exhaustive]
pub struct TestExecution {
    inner: Arc<TestSessionInner>,
    execution: ExecutionRef,
}

/// Standard engine status and trace captured from a completed test execution.
#[derive(Clone, Debug)]
#[non_exhaustive]
#[allow(missing_docs)]
pub struct TestExecutionResult {
    pub execution: ExecutionRef,
    pub workflow_id: String,
    pub workflow_version: String,
    pub status: WorkflowStatus,
    pub request_id: String,
    pub idempotency_key: String,
    pub revision: i64,
    pub output: Option<Value>,
    pub trace: ExecutionTrace,
}

impl TestExecutionResult {
    /// Returns the recorded node trace for the requested node identifier.
    pub fn node(&self, node_id: &str) -> Option<&NodeTrace> {
        self.trace.nodes.iter().find(|node| node.node_id == node_id)
    }
}

/// Controls test time and drains runtime work when time advances.
#[non_exhaustive]
pub struct TestClock {
    inner: Arc<TestSessionInner>,
}

impl TestSession {
    /// Creates a builder for a volatile, engine-backed test session.
    pub fn builder() -> TestSessionBuilder {
        TestSessionBuilder::default()
    }

    /// Validates and registers a graph workflow for execution in this session.
    pub async fn register(
        &self,
        workflow: Workflow,
    ) -> Result<TestWorkflowRegistration, TestkitError> {
        let definition = AuthoringConverter::convert(workflow.workflow())
            .map_err(TestkitError::invalid_authoring)?;
        let registry = self.inner.registry.as_operator_registry();
        for node in &definition.nodes {
            let kind = node.operation.execution_kind().into_owned();
            if registry.descriptor_for(&kind).is_none() {
                return Err(TestkitError::OperatorUnavailable(kind));
            }
        }
        ValidatedDocumentCache::global()
            .get_or_validate_with_decimal_policy(&definition, registry, false)
            .map_err(|report| TestkitError::invalid(CoreError::Validation(Box::new(report))))?;
        let workflow_version = "1.0.0".to_owned();
        let scope = test_scope()?;
        let registration = WorkflowRegistration {
            scope,
            definition_id: definition.workflow.id.clone(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &definition,
                DefinitionProvenance::local(),
            ),
            lifecycle: DefinitionLifecycle::Validated,
            program: WorkflowProgram::Graph {
                document: definition,
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        };
        self.inner
            .store
            .register_workflow_immediate(WorkflowRegistryRecord::new(registration.clone()))
            .map_err(TestkitError::invalid)?;
        Ok(TestWorkflowRegistration {
            workflow_id: registration.definition_id.clone(),
            workflow_version,
            registration,
        })
    }

    #[cfg(feature = "code")]
    #[cfg_attr(docsrs, doc(cfg(feature = "code")))]
    /// Registers a previously added Code workflow by identifier and version.
    pub async fn register_code(
        &self,
        workflow_id: &str,
        workflow_version: &str,
    ) -> Result<TestWorkflowRegistration, TestkitError> {
        let registration = self
            .inner
            .code_registrations
            .get(&(workflow_id.into(), workflow_version.into()))
            .cloned()
            .ok_or_else(|| TestkitError::CaseError("Code workflow is unavailable".into()))?;
        self.inner
            .store
            .register_workflow_immediate(WorkflowRegistryRecord::new(registration.clone()))
            .map_err(TestkitError::invalid)?;
        Ok(TestWorkflowRegistration {
            workflow_id: registration.definition_id.clone(),
            workflow_version: registration.version.to_string(),
            registration,
        })
    }

    /// Registers a TypeScript Code manifest for execution by a worker attached to this session.
    /// Validates and registers a TypeScript Code manifest for an attached worker.
    #[cfg(feature = "code")]
    #[cfg_attr(docsrs, doc(cfg(feature = "code")))]
    pub async fn register_code_manifest(
        &self,
        workflow_id: &str,
        workflow_version: &str,
        manifest: Value,
    ) -> Result<TestWorkflowRegistration, TestkitError> {
        let manifest: CodeWorkflowManifest = serde_json::from_value(manifest)
            .map_err(|error| TestkitError::InvalidDocument(DecodeIssue(&error).safe_message()))?;
        manifest.validate().map_err(TestkitError::invalid)?;
        if workflow_id.trim().is_empty()
            || workflow_id.trim() != workflow_id
            || manifest.sdk.language != "typescript"
            || manifest.code_version != workflow_version
        {
            return Err(TestkitError::InvalidDocument(
                "the manifest needs a workflow id without surrounding spaces, the \"typescript\" \
                 language and the same version as its registration"
                    .into(),
            ));
        }
        let version = workflow_version
            .parse::<Version>()
            .map_err(|error| TestkitError::InvalidDocument(error.to_string()))?;
        let canonical_bytes = serde_json::to_vec(&manifest)
            .map_err(|error| TestkitError::InvalidDocument(DecodeIssue(&error).safe_message()))?;
        let registration = WorkflowRegistration {
            scope: test_scope()?,
            definition_id: workflow_id.to_owned(),
            version,
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::stage(canonical_bytes, DefinitionProvenance::local()),
            lifecycle: DefinitionLifecycle::Validated,
            program: WorkflowProgram::Extension {
                owner_key: "code".into(),
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        };
        self.inner
            .store
            .register_workflow_immediate(WorkflowRegistryRecord::new(registration.clone()))
            .map_err(TestkitError::invalid)?;
        Ok(TestWorkflowRegistration {
            workflow_id: registration.definition_id.clone(),
            workflow_version: registration.version.to_string(),
            registration,
        })
    }

    /// Starts a registered workflow with the supplied JSON object input.
    pub async fn start(
        &self,
        registration: &TestWorkflowRegistration,
        input: JsonMap,
    ) -> Result<TestExecution, TestkitError> {
        let ordinal = self.inner.execution_counter.fetch_add(1, Ordering::Relaxed) + 1;
        let execution =
            ExecutionRef::new(format!("test-{ordinal}"), "run-0").map_err(TestkitError::runtime)?;
        let idempotency_key = format!("test-idempotency-{ordinal}");
        let now = self.inner.clock.now();
        let mut metadata = ExecutionContext {
            workflow_id: registration.workflow_id.clone(),
            version: registration.workflow_version.clone(),
            scope: registration.registration.scope.clone(),
            namespace: registration.registration.scope.project_id.clone(),
            environment: registration.registration.scope.environment.clone(),
            invocation_id: format!("test-request-{ordinal}"),
            random_seed: Some(self.inner.context.execution.random_seed.unwrap_or_default()),
            now: None,
            started_at: Some(now),
            idempotency_key: idempotency_key.clone(),
            ..ExecutionContext::default()
        };
        metadata.execution = execution.clone();
        let options = StartOptions {
            include_node_outputs: true,
            execution: Some(execution.clone()),
            metadata,
            ..StartOptions::default()
        };
        self.inner
            .kernel
            .start_registered_workflow(
                &self.inner.context,
                registration.registration.clone(),
                input,
                JsonMap::new(),
                options,
            )
            .await
            .map_err(|error| TestkitError::kernel(&error))?;
        Ok(TestExecution {
            inner: Arc::clone(&self.inner),
            execution,
        })
    }

    /// Drives queued workflow work until the session has no immediately runnable jobs.
    pub async fn run_until_idle(&self) -> Result<(), TestkitError> {
        let _drain = self.inner.drain_lock.lock().await;
        loop {
            let deliveries = self
                .inner
                .queue
                .receive_batch(&self.inner.context, 128)
                .await
                .map_err(TestkitError::runtime)?;
            if deliveries.is_empty() {
                return Ok(());
            }
            for delivery in deliveries {
                let job = delivery.job;
                let drop_result_once = {
                    let mut requests = self
                        .inner
                        .redelivery_requests
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    requests
                        .iter()
                        .position(|(execution, node)| {
                            execution == &job.execution && node == job.node.id.as_ref()
                        })
                        .map(|position| requests.remove(position))
                        .is_some()
                };
                if drop_result_once {
                    let injector = FaultInjector::default();
                    injector.arm_once(FaultBarrier::BeforeCommitDelta);
                    self.inner.store.set_fault_injector(injector);
                }
                let result = self
                    .inner
                    .kernel
                    .apply(KernelContext::new(
                        &self.inner.context,
                        job.execution.clone(),
                        Signal::Run { job },
                    ))
                    .await;
                match result {
                    Ok(_) => {
                        delivery
                            .control
                            .ack(&self.inner.context)
                            .await
                            .map_err(TestkitError::runtime)?;
                    }
                    Err(_) if drop_result_once => {
                        let injected = CoreError::Store {
                            reason: "test result dropped before commit".into(),
                        };
                        delivery
                            .control
                            .retry(&self.inner.context, &injected, Duration::ZERO)
                            .await
                            .map_err(TestkitError::runtime)?;
                    }
                    Err(error) => return Err(TestkitError::kernel(&error)),
                }
            }
        }
    }

    /// Returns a handle for advancing the session's deterministic clock.
    pub fn clock(&self) -> TestClock {
        TestClock {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Delivers an event to a waiting workflow and drains the resulting work.
    pub async fn publish_event(
        &self,
        execution: &TestExecution,
        name: &str,
        correlation_id: &str,
        payload: JsonMap,
    ) -> Result<(), TestkitError> {
        execution.ensure_session(&self.inner)?;
        self.inner
            .events
            .deliver(&self.inner.context, name, correlation_id, payload)
            .await
            .map_err(TestkitError::runtime)?;
        self.run_until_idle().await
    }

    /// Delivers a workflow signal using the event correlation contract.
    pub async fn signal(
        &self,
        execution: &TestExecution,
        name: &str,
        correlation_id: &str,
        payload: JsonMap,
    ) -> Result<(), TestkitError> {
        self.publish_event(execution, name, correlation_id, payload)
            .await
    }

    /// Completes a human task and drains the resulting workflow work.
    pub async fn complete_human_task(
        &self,
        execution: &TestExecution,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<(), TestkitError> {
        execution.ensure_session(&self.inner)?;
        self.inner
            .kernel
            .complete_human_task(
                &self.inner.context,
                &execution.execution,
                task_id,
                completion,
            )
            .await
            .map_err(|error| TestkitError::kernel(&error))?;
        self.run_until_idle().await
    }

    /// Delivers one real activation twice and returns both handler results.
    pub async fn deliver_twice(
        &self,
        execution: &TestExecution,
        node_id: &str,
    ) -> Result<[TestHandlerDelivery; 2], TestkitError> {
        execution.ensure_session(&self.inner)?;
        let handler = self.handler_for_node(execution, node_id).await?;
        let previous = handler.deliveries_for(&execution.execution, node_id).len();
        self.request_result_drop(execution, node_id);
        let drive = self.run_until_idle().await;
        self.clear_redelivery_request(execution, node_id);
        drive?;
        let deliveries = handler.deliveries_for(&execution.execution, node_id);
        let deliveries = deliveries.get(previous..).unwrap_or_default();
        let [first, second, ..] = deliveries else {
            return Err(TestkitError::CaseError(
                "redelivery did not produce two handler results".into(),
            ));
        };
        if first.idempotency_key != second.idempotency_key {
            return Err(TestkitError::CaseError(
                "redelivery changed the idempotency key".into(),
            ));
        }
        Ok([first.clone(), second.clone()])
    }

    /// Drops one completed result before commit so the real runtime redelivers the activation.
    pub async fn drop_result_once(
        &self,
        execution: &TestExecution,
        node_id: &str,
    ) -> Result<(), TestkitError> {
        execution.ensure_session(&self.inner)?;
        let handler = self.handler_for_node(execution, node_id).await?;
        let previous = handler.deliveries_for(&execution.execution, node_id).len();
        self.request_result_drop(execution, node_id);
        let drive = self.run_until_idle().await;
        self.clear_redelivery_request(execution, node_id);
        drive?;
        let deliveries = handler.deliveries_for(&execution.execution, node_id);
        if deliveries.len().saturating_sub(previous) < 2 {
            return Err(TestkitError::CaseError(
                "redelivery did not produce two handler results".into(),
            ));
        }
        Ok(())
    }

    async fn handler_for_node(
        &self,
        execution: &TestExecution,
        node_id: &str,
    ) -> Result<Handler, TestkitError> {
        let snapshot = execution.snapshot().await?;
        let node = snapshot
            .definition
            .node(node_id)
            .ok_or_else(|| TestkitError::CaseError("test node is unavailable".into()))?;
        let kind = node.operation.execution_kind().into_owned();
        self.inner
            .handlers
            .get(&kind)
            .cloned()
            .ok_or(TestkitError::OperatorUnavailable(kind))
    }

    fn request_result_drop(&self, execution: &TestExecution, node_id: &str) {
        self.inner
            .redelivery_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((execution.execution.clone(), node_id.into()));
    }

    fn clear_redelivery_request(&self, execution: &TestExecution, node_id: &str) {
        let mut requests = self
            .inner
            .redelivery_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(position) = requests
            .iter()
            .position(|(request_execution, request_node)| {
                request_execution == &execution.execution && request_node == node_id
            })
        {
            requests.remove(position);
        }
    }

    /// Requests cancellation of the session's background work.
    pub fn close(&self) {
        self.inner.context.cancellation.cancel();
    }
}

impl TestSessionBuilder {
    /// Installs a deterministic mock handler for an operator kind.
    pub fn handler(mut self, kind: impl Into<String>, handler: Handler) -> Self {
        self.handlers.insert(kind.into(), handler);
        self
    }

    /// Registers a synchronous application function for workflow expressions in this session.
    pub fn expression_function(
        mut self,
        name: impl Into<String>,
        version: impl Into<String>,
        args: u8,
        handler: impl Fn(&[Value]) -> Result<Value, FunctionFailure> + Send + Sync + 'static,
    ) -> Self {
        self.expression_functions
            .push(ExpressionFunctionRegistration {
                declaration: WorkflowFunction {
                    name: name.into(),
                    version: version.into(),
                    args,
                    args_schema: None,
                    result_schema: None,
                },
                handler: Box::new(handler),
            });
        self
    }

    /// Adds a named secret visible to workflows in this session.
    pub fn secret(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.secrets.insert(name.into(), value.into());
        self
    }

    /// Sets the deterministic random seed used by workflow executions.
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    /// Installs a worker activation port for callbacks implemented outside Rust.
    pub fn worker_activation_port(mut self, port: Arc<dyn WorkerActivationPort>) -> Self {
        self.worker_activation_port = Some(AssertUnwindSafe(port));
        self
    }

    #[cfg(feature = "code")]
    #[cfg_attr(docsrs, doc(cfg(feature = "code")))]
    /// Adds a Code workflow definition to the session.
    pub fn code_workflow(mut self, workflow: CodeWorkflowDefinition) -> Self {
        self.code_workflows.push(workflow);
        self
    }

    /// Builds the volatile engine runtime and registers its configured handlers and workflows.
    pub async fn build(self) -> Result<TestSession, TestkitError> {
        let registry = Arc::new(BuiltinOperators::with_builtins().map_err(TestkitError::runtime)?);
        let mut handler_handles = BTreeMap::new();
        for (kind, handler) in self.handlers {
            let kind = OperatorDescriptor::normalize_kind(&kind).into_owned();
            handler_handles.insert(kind.clone(), handler.clone());
            let descriptor = OperatorDescriptor {
                kind: kind.clone(),
                schema_version: 1,
                label: kind.clone(),
                graph_rules: json!({
                    "role": "task",
                    "inputs": {"min": 1, "max": 50},
                    "outputs": {"succeeded": {"max": 50}, "failed": {"max": 50}},
                    "allowedSources": ["*"],
                    "allowedTargets": ["*"],
                    "allowedEdgeKinds": ["trigger"],
                    "canBeStart": false,
                    "canBeTerminal": false
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
                effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
                ..OperatorDescriptor::default()
            };
            let handler_kind = kind.clone();
            let factory = Arc::new(move || {
                Box::new(HandlerOperator::new(handler_kind.clone(), handler.clone()))
                    as Box<dyn NodeOperator>
            });
            registry
                .register_task(OperatorRegistration {
                    descriptor,
                    factory,
                })
                .map_err(|_| TestkitError::OperatorUnavailable(kind))?;
        }

        let clock = Arc::new(ManualClock::new());
        let queue = VolatileJobQueue::new_with_manual_time(512);
        let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
        let state = VolatileStateStore::new();
        store.attach_state_store(Arc::clone(&state));
        let cache = VolatileCache::new(None);
        let events = VolatileEventBus::new(Arc::clone(&queue));
        let promises = VolatilePromiseStore::new_with_claim_store_and_queue(
            Arc::clone(&store),
            Arc::clone(&queue),
            Some(Arc::clone(&clock) as Arc<dyn Clock>),
        );
        let human_tasks = VolatileHumanTaskStore::new_with_queue(
            Arc::clone(&queue),
            Some(Arc::clone(&clock) as Arc<dyn Clock>),
        );
        let workflow_call_kernel = Arc::new(Mutex::new(None));
        let workflow_call = Arc::new(TestWorkflowCallPort {
            store: Arc::clone(&store),
            kernel: Arc::clone(&workflow_call_kernel),
        });
        let locks = VolatileLockPort::new(Arc::clone(&queue));
        let scheduler = VolatileScheduler::new(
            Arc::clone(&queue),
            Some(Arc::clone(&clock) as Arc<dyn Clock>),
        );
        let blobs = VolatileBlobStore::new();
        let secrets: Arc<dyn SecretProvider> = Arc::new(InMemoryTestSecrets {
            values: self
                .secrets
                .into_iter()
                .map(|(name, value)| (name, SecretString::new(value)))
                .collect(),
        });
        let worker_activation_port = self.worker_activation_port;
        let mut ports = RuntimePorts {
            cache: Some(cache.clone()),
            lock: Some(locks),
            workflow: Some(workflow_call),
            scheduler: Some(scheduler),
            state: Some(state),
            events: Some(events.clone()),
            promises: Some(promises),
            human_tasks: Some(human_tasks),
            blob_store: Some(blobs),
            secrets: Some(secrets),
            clock: Some(Arc::clone(&clock) as Arc<dyn Clock>),
            ..RuntimePorts::default()
        };
        if let Some(worker_activation_port) = worker_activation_port {
            ports.insert_connector::<WorkerActivationConnectorKey>(worker_activation_port.0);
        }
        let options = DurableOptions {
            store: store.clone(),
            queue: queue.clone(),
            registry: registry.clone(),
            cache: Some(cache),
            clock: Some(Arc::clone(&clock) as Arc<dyn Clock>),
            id_generator: None,
            ports,
            claim_lease: Duration::from_secs(30),
            owner_id: "test-session".into(),
            planner: {
                let mut planner = PlannerOptions::default();
                let mut functions = FunctionRegistry::default();
                for registration in self.expression_functions {
                    functions
                        .register(registration.declaration, registration.handler)
                        .map_err(|reason| TestkitError::Runtime(reason.into()))?;
                }
                planner.function_resolver = Arc::new(functions);
                planner
            },
        };
        let platform: Arc<dyn ExecutionPlatform> = clock.clone();
        #[cfg(feature = "code")]
        let (kernel, code_registrations) = {
            let mut workers = CodeWorkerRegistry::default();
            let scope = test_scope()?;
            let mut registrations = BTreeMap::new();
            for workflow in self.code_workflows {
                let descriptor = workflow.clone().into_descriptor();
                let registration = descriptor
                    .registration(scope.clone())
                    .map_err(|error| TestkitError::invalid_code(&error))?;
                workers
                    .register_workflow(workflow)
                    .map_err(|error| TestkitError::invalid_code(&error))?;
                registrations.insert(
                    (
                        registration.definition_id.clone(),
                        registration.version.to_string(),
                    ),
                    registration.clone(),
                );
                store
                    .register_workflow_immediate(WorkflowRegistryRecord::new(registration))
                    .map_err(TestkitError::invalid)?;
            }
            let extension = workflow_extension(Arc::new(workers)).map_err(TestkitError::runtime)?;
            let mut extensions = WorkflowExtensionRegistry::default();
            extensions.mount(extension).map_err(TestkitError::runtime)?;
            let kernel = ExecutionKernel::durable_with_workflow_extensions_and_execution_platform(
                options, extensions, platform,
            )
            .map_err(|error| TestkitError::kernel(&error))?;
            (kernel, registrations)
        };
        #[cfg(not(feature = "code"))]
        let kernel = ExecutionKernel::durable_with_execution_platform(options, platform)
            .map_err(|error| TestkitError::kernel(&error))?;
        let kernel = Arc::new(kernel);
        *workflow_call_kernel
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::downgrade(&kernel));
        let mut context = NodeContext::new();
        context.clock = Arc::clone(&clock) as Arc<dyn Clock>;
        context.execution.random_seed = Some(self.seed);
        Ok(TestSession {
            inner: Arc::new(TestSessionInner {
                context,
                clock,
                queue,
                store,
                events,
                kernel,
                registry,
                handlers: handler_handles,
                #[cfg(feature = "code")]
                code_registrations,
                redelivery_requests: Mutex::new(Vec::new()),
                execution_counter: AtomicU64::new(0),
                drain_lock: AsyncMutex::new(()),
            }),
        })
    }
}

impl TestClock {
    /// Returns the current deterministic wall-clock time.
    pub fn now(&self) -> DateTime<Utc> {
        self.inner.clock.now()
    }

    /// Returns how many timers are currently pending.
    pub fn pending_timers(&self) -> usize {
        self.inner.queue.scheduled_count()
    }

    /// Advances logical time by a duration, then drains newly runnable work.
    pub async fn advance(&self, duration: Duration) -> Result<(), TestkitError> {
        self.inner.clock.advance_by(duration)?;
        TestSession {
            inner: Arc::clone(&self.inner),
        }
        .run_until_idle()
        .await
    }

    /// Advances to the next pending timer and drains the resulting work.
    pub async fn advance_to_next_timer(&self) -> Result<(), TestkitError> {
        let due_at = self
            .inner
            .queue
            .next_due_at()
            .ok_or(TestkitError::NoPendingTimer)?;
        self.inner.clock.advance_to(due_at)?;
        TestSession {
            inner: Arc::clone(&self.inner),
        }
        .run_until_idle()
        .await
    }
}

impl TestExecution {
    fn ensure_session(&self, session: &Arc<TestSessionInner>) -> Result<(), TestkitError> {
        if Arc::ptr_eq(&self.inner, session) {
            Ok(())
        } else {
            Err(TestkitError::CaseError(
                "execution belongs to a different test session".into(),
            ))
        }
    }

    /// Returns the stable execution reference for this test run.
    pub fn execution(&self) -> &ExecutionRef {
        &self.execution
    }

    /// Loads the current durable execution snapshot.
    pub async fn snapshot(&self) -> Result<ExecutionView, TestkitError> {
        self.inner
            .kernel
            .load(&self.inner.context, &self.execution)
            .await
            .map_err(|error| TestkitError::kernel(&error))?
            .ok_or_else(|| TestkitError::Runtime("the execution does not exist".into()))
    }

    /// Returns the completed execution result and trace, if the execution is terminal.
    pub async fn result(&self) -> Result<TestExecutionResult, TestkitError> {
        let view = self.snapshot().await?;
        if !view.status.is_terminal() {
            return Err(TestkitError::ExecutionNotTerminal);
        }
        let output = view
            .definition
            .resolve_terminal_with_variables(&view.nodes, &view.variables)
            .map_err(TestkitError::runtime)?
            .map(|terminal| Value::Object(terminal.payload));
        let trace = ExecutionTrace::from_view(&view);
        Ok(TestExecutionResult {
            execution: self.execution.clone(),
            workflow_id: view.definition.workflow.id.clone(),
            workflow_version: view.metadata.version.clone(),
            status: view.status,
            request_id: view.metadata.invocation_id.clone(),
            idempotency_key: view.metadata.idempotency_key.clone(),
            revision: view.revision,
            output,
            trace,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Handler, HumanTaskCompletion, ManualClock, TestSession, TestkitError, WorkflowStatus,
    };
    use crate::RetryPolicy;
    use crate::{ValueExpr, Workflow};
    use chrono::Duration as ChronoDuration;
    use flektor_contracts::domain::utils::JsonMap;
    use flektor_contracts::platform::ExecutionPlatform;
    use flektor_runtime::composition::internal::OnMaxAttempts;
    use serde_json::{Value, json};
    use std::mem::size_of_val;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;
    use tokio::runtime::Builder as RuntimeBuilder;
    use tokio::task::yield_now as TaskYieldNow;

    #[cfg(feature = "code")]
    use crate::WorkflowRef;
    #[cfg(feature = "code")]
    use crate::code::host::{CodeEntrypointFuture, CodeWorkflowDefinition};
    #[cfg(feature = "code")]
    use crate::code::runtime::{CodeContext, CodeError, ResolveError, ValueOrFailure};

    #[tokio::test]
    async fn test_session_matches_the_shared_native_bridge_workflow_fixture() {
        // Arrange
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../sdk/metadata/conformance/native-bridge-conformance.json"
        ))
        .expect("shared native bridge fixture");
        let workflow_json =
            serde_json::to_string(&fixture["workflow"]["document"]).expect("fixture workflow JSON");
        let workflow = Workflow::from_json(&workflow_json).expect("valid fixture workflow");
        let session = TestSession::builder().build().await.expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");

        // Act
        session.run_until_idle().await.expect("engine is idle");
        let result = execution.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.workflow_id, "bridge-conformance");
        assert_eq!(
            result.status.as_str(),
            fixture["workflow"]["expectedStatus"]
                .as_str()
                .expect("expected status")
        );
        assert_eq!(
            result.output,
            Some(fixture["workflow"]["expectedOutput"].clone())
        );
    }

    #[tokio::test]
    async fn testing_profile_rejects_decimal_expressions() {
        let session = TestSession::builder().build().await.expect("test session");
        let workflow = Workflow::from_json(
            r#"{"apiVersion":"1.0.0","workflow":{"id":"runtime-decimal","entry":["finish"]},"nodes":[{"id":"finish","operation":"core.end","input":{"amount":{"$decimal":{"formula":"1 + 2"}}}}]}"#,
        )
        .expect("workflow document");

        let registration = session.register(workflow).await;

        assert!(matches!(
            registration,
            Err(TestkitError::InvalidDocument(_))
        ));
        session.close();
    }

    #[test]
    fn test_session_build_and_run_fit_a_four_mib_current_thread_runtime() {
        let thread = thread::Builder::new()
            .name("flektor-test-session-small-stack".into())
            .stack_size(4 * 1024 * 1024)
            .spawn(|| {
                let runtime = RuntimeBuilder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("current-thread runtime");
                runtime.block_on(async {
                    let build = TestSession::builder().build();
                    let build_bytes = size_of_val(&build);
                    let session = build.await.expect("build test session");
                    let workflow = Workflow::from_json(
                        r#"{"apiVersion":"1.0.0","workflow":{"id":"small-stack","entry":["finish"]},"nodes":[{"id":"finish","operation":"core.end","input":{"answer":42}}]}"#,
                    )
                    .expect("workflow document");
                    let registration = session.register(workflow).await.expect("registration");
                    let start = session.start(&registration, JsonMap::new());
                    let start_bytes = size_of_val(&start);
                    let execution = start.await.expect("start workflow");
                    let run = session.run_until_idle();
                    let run_bytes = size_of_val(&run);

                    println!("TestSessionBuilder::build future: {build_bytes} bytes");
                    println!("TestSession::start future: {start_bytes} bytes");
                    println!("TestSession::run_until_idle future: {run_bytes} bytes");
                    run.await.expect("drain test session");
                    let result = execution.result().await.expect("execution result");
                    assert_eq!(result.status, WorkflowStatus::Succeeded);
                    assert_eq!(result.output, Some(json!({"answer": 42})));
                });
            })
            .expect("spawn four-MiB thread");
        thread.join().expect("test session fits four-MiB stack");
    }

    #[test]
    fn test_session_build_and_start_fit_a_two_mib_current_thread_runtime() {
        let thread = thread::Builder::new()
            .name("flektor-test-session-small-stack-start".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let runtime = RuntimeBuilder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("current-thread runtime");
                runtime.block_on(async {
                    let session = TestSession::builder().build().await.expect("build test session");
                    let workflow = Workflow::from_json(
                        r#"{"apiVersion":"1.0.0","workflow":{"id":"small-stack-start","entry":["finish"]},"nodes":[{"id":"finish","operation":"core.end","input":{"answer":42}}]}"#,
                    )
                    .expect("workflow document");
                    let registration = session.register(workflow).await.expect("registration");
                    let execution = session
                        .start(&registration, JsonMap::new())
                        .await
                        .expect("start workflow");
                    assert_eq!(
                        execution.snapshot().await.expect("execution snapshot").status,
                        WorkflowStatus::Running
                    );
                });
            })
            .expect("spawn two-MiB thread");
        thread
            .join()
            .expect("test session build and start fit two-MiB stack");
    }

    #[tokio::test]
    async fn manual_clock_drives_platform_sleeps_without_wall_time() {
        // Arrange
        let clock = Arc::new(ManualClock::new());
        let sleeping_clock = Arc::clone(&clock);
        let sleep = tokio::spawn(async move {
            sleeping_clock.sleep(Duration::from_secs(10)).await;
        });
        TaskYieldNow().await;

        // Act and assert
        assert!(!sleep.is_finished());
        clock
            .advance_by(Duration::from_secs(9))
            .expect("manual clock advances");
        TaskYieldNow().await;
        assert!(!sleep.is_finished());
        clock
            .advance_by(Duration::from_secs(1))
            .expect("manual clock reaches deadline");
        sleep.await.expect("manual sleep completes");
    }

    #[cfg(feature = "code")]
    fn timed_code_workflow(context: &mut CodeContext, input: Value) -> CodeEntrypointFuture<'_> {
        Box::pin(async move {
            let duration = input
                .get("durationMs")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            let timer = context
                .sleep(duration, Some("test-delay"))
                .map_err(CodeError::Vm)?;
            match context.resolve(&timer) {
                Ok(_) => Ok(json!({"finishedAt": context.now().to_rfc3339()})),
                Err(ResolveError::Pending) => Ok(Value::Null),
                Err(error) => Err(CodeError::Resolve(error)),
            }
        })
    }

    #[cfg(feature = "code")]
    #[tokio::test]
    async fn mounted_code_workflow_uses_the_session_manual_clock() {
        // Arrange
        let definition = CodeWorkflowDefinition::builder("timed-code", "1.0.0")
            .entrypoint("run", timed_code_workflow)
            .expect("valid Code definition");
        let session = TestSession::builder()
            .code_workflow(definition)
            .build()
            .await
            .expect("session");
        let registration = session
            .register_code("timed-code", "1.0.0")
            .await
            .expect("Code registration");
        let execution = session
            .start(
                &registration,
                json!({"durationMs": 5_000})
                    .as_object()
                    .cloned()
                    .expect("Code input object"),
            )
            .await
            .expect("execution");

        // Act
        session
            .run_until_idle()
            .await
            .expect("Code suspends at timer");
        assert_eq!(session.clock().pending_timers(), 1);
        session
            .clock()
            .advance_to_next_timer()
            .await
            .expect("manual clock resumes Code");
        let result = execution.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.status, WorkflowStatus::Succeeded);
        assert_eq!(
            result.output,
            Some(json!({"finishedAt": "2023-11-14T22:13:25+00:00"}))
        );
        session.close();
    }

    #[cfg(feature = "code")]
    fn awakeable_code(context: &mut CodeContext, _input: Value) -> CodeEntrypointFuture<'_> {
        Box::pin(async move {
            let future = context
                .promise_create_awakeable("test-ready".into(), Some(60_000))
                .map_err(CodeError::Vm)?;
            match context.resolve(&future) {
                Ok(_) => Ok(json!({"created": true})),
                Err(ResolveError::Pending) => Ok(Value::Null),
                Err(error) => Err(CodeError::Resolve(error)),
            }
        })
    }

    #[cfg(feature = "code")]
    #[tokio::test]
    async fn mounted_code_workflow_creates_and_recovers_an_awakeable() {
        // Arrange
        let definition = CodeWorkflowDefinition::builder("awakeable-code", "1.0.0")
            .entrypoint("run", awakeable_code)
            .expect("valid Code definition");
        let session = TestSession::builder()
            .code_workflow(definition)
            .build()
            .await
            .expect("session");
        let registration = session
            .register_code("awakeable-code", "1.0.0")
            .await
            .expect("Code registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");

        // Act
        session
            .run_until_idle()
            .await
            .expect("awakeable token reaches Code replay");
        if !execution
            .snapshot()
            .await
            .expect("execution snapshot")
            .status
            .is_terminal()
        {
            session
                .clock()
                .advance_to_next_timer()
                .await
                .expect("awakeable delivery wakes Code");
        }
        let result = execution.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.status, WorkflowStatus::Succeeded);
        assert_eq!(result.output, Some(json!({"created": true})));
        session.close();
    }

    #[cfg(feature = "code")]
    fn code_calls_graph(context: &mut CodeContext, input: Value) -> CodeEntrypointFuture<'_> {
        Box::pin(async move {
            let payload = serde_json::to_vec(&input).expect("JSON input is serializable");
            let future = context
                .workflow_ref(WorkflowRef::new("graph-child", "1.0.0"))
                .run(payload, "application/json")
                .map_err(CodeError::Vm)?;
            let values = context.resolve(&future)?;
            let [ValueOrFailure::Value { bytes, .. }] = values.as_slice() else {
                return Ok(Value::Null);
            };
            Ok(serde_json::from_slice(bytes).expect("Graph workflow returns JSON"))
        })
    }

    #[cfg(feature = "code")]
    fn echo_code(_context: &mut CodeContext, input: Value) -> CodeEntrypointFuture<'_> {
        Box::pin(async move { Ok(input) })
    }

    #[cfg(feature = "code")]
    #[tokio::test]
    async fn graph_to_code_workflow_call_runs_through_the_same_session() {
        // Arrange
        let definition = CodeWorkflowDefinition::builder("code-child", "1.0.0")
            .entrypoint("run", echo_code)
            .expect("valid Code definition");
        let mut parent = Workflow::create("graph-parent");
        parent.event("test.started", json!({"type": "object"}));
        let call = parent.workflow_call("call", "code-child", Some("1.0.0"), Some(parent.input()));
        let finish = parent.node_named("finish", "core.end").input([(
            "value",
            call.output().field("value").expect("Code output field"),
        )]);
        parent.entry([call.clone()]);
        parent.edge(call.succeeded(), finish);
        let session = TestSession::builder()
            .code_workflow(definition)
            .build()
            .await
            .expect("session");
        let registration = session
            .register(parent.build().expect("Graph parent"))
            .await
            .expect("Graph registration");
        let execution = session
            .start(
                &registration,
                json!({"value": 42})
                    .as_object()
                    .cloned()
                    .expect("Graph input object"),
            )
            .await
            .expect("execution");

        // Act
        session
            .run_until_idle()
            .await
            .expect("Graph and Code work drains");
        if !execution
            .snapshot()
            .await
            .expect("execution snapshot")
            .status
            .is_terminal()
        {
            session
                .clock()
                .advance_to_next_timer()
                .await
                .expect("Graph poll wakes after Code child completes");
        }
        let result = execution.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.status, WorkflowStatus::Succeeded);
        assert_eq!(result.output, Some(json!({"value": 42})));
        session.close();
    }

    #[cfg(feature = "code")]
    #[tokio::test]
    async fn graph_to_code_matches_the_shared_conformance_fixture() {
        // Arrange
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../sdk/metadata/conformance/native-bridge-conformance.json"
        ))
        .expect("shared native bridge fixture");
        let code = &fixture["codeWorkflow"];
        assert_eq!(code["child"]["id"], "bridge-code-child");
        assert_eq!(code["child"]["version"], "1.0.0");
        let definition = CodeWorkflowDefinition::builder("bridge-code-child", "1.0.0")
            .entrypoint("run", echo_code)
            .expect("Code workflow definition");
        let workflow_json =
            serde_json::to_string(&code["document"]).expect("Code conformance workflow JSON");
        let workflow = Workflow::from_json(&workflow_json).expect("valid Code parent workflow");
        let session = TestSession::builder()
            .code_workflow(definition)
            .build()
            .await
            .expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let input = code["input"]
            .as_object()
            .cloned()
            .expect("Code conformance input object");
        let execution = session
            .start(&registration, input)
            .await
            .expect("execution");

        // Act
        session
            .run_until_idle()
            .await
            .expect("Graph and Code work drains");
        if !execution
            .snapshot()
            .await
            .expect("execution snapshot")
            .status
            .is_terminal()
        {
            session
                .clock()
                .advance_to_next_timer()
                .await
                .expect("Graph poll wakes after Code child completes");
        }
        let result = execution.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.status, WorkflowStatus::Succeeded);
        assert_eq!(result.output, Some(code["expectedOutput"].clone()));
        assert!(result.node("call").is_some());
        session.close();
    }

    #[cfg(feature = "code")]
    #[tokio::test]
    async fn code_to_graph_workflow_call_runs_through_the_same_session() {
        // Arrange
        let mut child = Workflow::create("graph-child");
        child.event("test.started", json!({"type": "object"}));
        let finish = child
            .node_named("finish", "core.end")
            .input([("value", ValueExpr::Literal(json!(42)))]);
        child.entry([finish]);
        let definition = CodeWorkflowDefinition::builder("code-parent", "1.0.0")
            .entrypoint("run", code_calls_graph)
            .expect("valid Code definition");
        let session = TestSession::builder()
            .code_workflow(definition)
            .build()
            .await
            .expect("session");
        session
            .register(child.build().expect("graph child"))
            .await
            .expect("Graph registration");
        let registration = session
            .register_code("code-parent", "1.0.0")
            .await
            .expect("Code registration");
        let execution = session
            .start(
                &registration,
                json!({"value": 42})
                    .as_object()
                    .cloned()
                    .expect("Code input object"),
            )
            .await
            .expect("execution");

        // Act
        session
            .run_until_idle()
            .await
            .expect("Graph and Code work drains");
        if !execution
            .snapshot()
            .await
            .expect("execution snapshot")
            .status
            .is_terminal()
        {
            session
                .clock()
                .advance_to_next_timer()
                .await
                .expect("Code call boundary wakes");
        }
        let result = execution.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.status, WorkflowStatus::Succeeded);
        assert_eq!(result.output, Some(json!({"value": 42})));
        session.close();
    }

    #[tokio::test]
    async fn engine_backed_session_runs_builtin_and_mocked_nodes() {
        // Arrange
        let mut builder = Workflow::create("engine-test");
        builder.event("test.started", json!({"type": "object"}));
        let fetch = builder.node_named("fetch", "acme.http:request").handle();
        builder.entry([fetch]);
        let workflow = builder.build().expect("valid workflow");
        let session = TestSession::builder()
            .handler("acme.http:request", Handler::output(json!({"ok": true})))
            .build()
            .await
            .expect("session");

        // Act
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");
        session.run_until_idle().await.expect("initial drive");
        let result = execution.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.status, WorkflowStatus::Succeeded);
        assert_eq!(result.node("fetch").expect("mock node").attempts.len(), 1);
    }

    #[tokio::test]
    async fn deliver_twice_redelivers_the_real_activation_with_the_same_identity() {
        // Arrange
        let mut builder = Workflow::create("redelivery-test");
        builder.event("test.started", json!({"type": "object"}));
        let fetch = builder.node_named("fetch", "acme.http:request").handle();
        builder.entry([fetch]);
        let workflow = builder.build().expect("workflow builds");
        let session = TestSession::builder()
            .handler(
                "acme.http:request",
                Handler::sequence([
                    Handler::output(json!({"attempt": 1})),
                    Handler::output(json!({"attempt": 2})),
                ]),
            )
            .build()
            .await
            .expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");

        // Act
        let deliveries = session
            .deliver_twice(&execution, "fetch")
            .await
            .expect("activation redelivered");

        // Assert
        assert_eq!(deliveries[0].node_id, "fetch");
        assert_eq!(deliveries[1].node_id, "fetch");
        assert_eq!(deliveries[0].invocation_id, deliveries[1].invocation_id);
        assert_eq!(deliveries[0].idempotency_key, deliveries[1].idempotency_key);
        assert!(deliveries[0].idempotency_key.starts_with("fx:v1:"));
        assert_eq!(
            deliveries[0].output.as_ref().expect("first result")["attempt"],
            1
        );
        assert_eq!(
            deliveries[1].output.as_ref().expect("second result")["attempt"],
            2
        );
    }

    #[tokio::test]
    async fn drop_result_once_retries_before_the_engine_commits_node_state() {
        // Arrange
        let mut builder = Workflow::create("drop-result-test");
        builder.event("test.started", json!({"type": "object"}));
        let fetch = builder.node_named("fetch", "acme.http:request").handle();
        builder.entry([fetch]);
        let workflow = builder.build().expect("workflow builds");
        let session = TestSession::builder()
            .handler(
                "acme.http:request",
                Handler::sequence([
                    Handler::output(json!({"attempt": 1})),
                    Handler::output(json!({"attempt": 2})),
                ]),
            )
            .build()
            .await
            .expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");

        // Act
        session
            .drop_result_once(&execution, "fetch")
            .await
            .expect("runtime redelivers the activation");
        let result = execution.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.status, WorkflowStatus::Succeeded);
    }

    #[tokio::test]
    async fn registration_reports_operator_unavailable_with_the_engine_code() {
        // Arrange
        let mut builder = Workflow::create("missing-operator-test");
        builder.event("test.started", json!({"type": "object"}));
        let missing = builder.node_named("missing", "acme.unknown:run").handle();
        builder.entry([missing]);
        let workflow = builder.build().expect("valid structure");
        let session = TestSession::builder().build().await.expect("session");

        // Act
        let error = session
            .register(workflow)
            .await
            .err()
            .expect("missing operator is rejected");

        // Assert
        assert_eq!(error.code(), "OPERATOR_UNAVAILABLE");
        assert!(matches!(error, TestkitError::OperatorUnavailable(_)));
    }

    #[tokio::test]
    async fn session_clock_advances_delay_without_wall_time() {
        // Arrange
        let mut builder = Workflow::create("manual-delay-test");
        builder.event("test.started", json!({"type": "object"}));
        let delay = builder.delay("delay", 5_000);
        builder.entry([delay]);
        let workflow = builder.build().expect("valid workflow");
        let session = TestSession::builder().build().await.expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");

        // Act
        session.run_until_idle().await.expect("initial drive");

        // Assert
        assert_eq!(
            execution.snapshot().await.expect("snapshot").status,
            WorkflowStatus::Running
        );
        assert_eq!(session.clock().pending_timers(), 1);
        session
            .clock()
            .advance_to_next_timer()
            .await
            .expect("timer advance");
        assert_eq!(
            execution.result().await.expect("terminal result").status,
            WorkflowStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn session_clock_advances_parallel_delays_in_deadline_order() {
        // Arrange
        let mut builder = Workflow::create("parallel-manual-delays");
        builder.event("test.started", json!({"type": "object"}));
        let short = builder.delay("short", 1_000);
        let long = builder.delay("long", 2_000);
        builder.entry([short, long]);
        let workflow = builder.build().expect("valid workflow");
        let session = TestSession::builder().build().await.expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");
        let start = session.clock().now();
        session
            .run_until_idle()
            .await
            .expect("both timers are armed");

        // Act
        session
            .clock()
            .advance_to_next_timer()
            .await
            .expect("short timer");

        // Assert
        assert_eq!(session.clock().now(), start + ChronoDuration::seconds(1));
        assert_eq!(session.clock().pending_timers(), 1);
        assert_eq!(
            execution.snapshot().await.expect("snapshot").status,
            WorkflowStatus::Running
        );

        // Act and assert
        session
            .clock()
            .advance_to_next_timer()
            .await
            .expect("long timer");
        assert_eq!(session.clock().now(), start + ChronoDuration::seconds(2));
        assert_eq!(
            execution.result().await.expect("terminal result").status,
            WorkflowStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn event_timeout_wakes_before_a_longer_parallel_delay() {
        // Arrange
        let mut builder = Workflow::create("manual-timeout-before-delay");
        builder.event("order.approved", json!({"type": "object"}));
        let wait = builder.wait_for("wait", "order.approved", "order-42", 1_000);
        let delay = builder.delay("long-delay", 5_000);
        builder.entry([wait, delay]);
        let workflow = builder.build().expect("valid workflow");
        let session = TestSession::builder().build().await.expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");
        let start = session.clock().now();
        session
            .run_until_idle()
            .await
            .expect("wait and delay are armed");

        // Act
        session
            .clock()
            .advance_to_next_timer()
            .await
            .expect("short event timeout");
        let snapshot = execution.snapshot().await.expect("execution snapshot");

        // Assert
        assert_eq!(session.clock().now(), start + ChronoDuration::seconds(1));
        assert_eq!(snapshot.status, WorkflowStatus::Running);
        assert_eq!(session.clock().pending_timers(), 1);
        let wait = snapshot.nodes.get("wait").expect("wait node");
        assert_eq!(wait.status.as_str(), "succeeded");
        assert_eq!(wait.output["timedOut"], true);
    }

    #[tokio::test]
    async fn session_publishes_events_to_the_real_wait_operator() {
        // Arrange
        let mut builder = Workflow::create("manual-event-test");
        builder.event("order.approved", json!({"type": "object"}));
        let wait = builder.wait_for("wait", "order.approved", "order-42", 5_000);
        builder.entry([wait]);
        let workflow = builder.build().expect("valid workflow");
        let session = TestSession::builder().build().await.expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");

        // Act
        session.run_until_idle().await.expect("wait is armed");
        session
            .publish_event(&execution, "order.approved", "order-42", JsonMap::new())
            .await
            .expect("event wakes the workflow");

        // Assert
        assert_eq!(
            execution.result().await.expect("terminal result").status,
            WorkflowStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn session_completes_human_tasks_through_the_runtime_store() {
        // Arrange
        let mut builder = Workflow::create("human-task-test");
        builder.event("test.started", json!({"type": "object"}));
        let review = builder.node_named("review", "human_task").input([
            ("taskId", ValueExpr::Literal(json!("approve-order"))),
            ("title", ValueExpr::Literal(json!("Approve order"))),
            (
                "form",
                ValueExpr::Literal(json!([{"name": "approved", "type": "boolean"}])),
            ),
        ]);
        builder.entry([review]);
        let workflow = builder.build().expect("valid workflow");
        let session = TestSession::builder().build().await.expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");

        // Act
        session.run_until_idle().await.expect("task is created");
        session
            .complete_human_task(
                &execution,
                "approve-order",
                HumanTaskCompletion {
                    input: json!({"approved": true}),
                    ..HumanTaskCompletion::default()
                },
            )
            .await
            .expect("task completion wakes the workflow");

        // Assert
        assert_eq!(
            execution.result().await.expect("terminal result").status,
            WorkflowStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn session_clock_drives_real_retry_backoff_and_trace_attempts() {
        // Arrange
        let mut builder = Workflow::create("manual-retry-test");
        builder.event("test.started", json!({"type": "object"}));
        let fetch = builder
            .node_named("fetch", "acme.http:request")
            .retries(RetryPolicy {
                max_attempts: 2,
                backoff_ms: 1_000,
                max_backoff_ms: None,
                backoff_multiplier: None,
                retry_on: None,
                on_max_attempts: OnMaxAttempts::Fail,
                max_next_delay_ms: None,
                expiration_ms: None,
                non_retryable: None,
                retry_if: None,
            })
            .acknowledge_duplicate_effects()
            .handle();
        builder.entry([fetch]);
        let workflow = builder.build().expect("valid workflow");
        let session = TestSession::builder()
            .handler(
                "acme.http:request",
                Handler::sequence([
                    Handler::fail("HTTP_503"),
                    Handler::output(json!({"ok": true})),
                ]),
            )
            .build()
            .await
            .expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, JsonMap::new())
            .await
            .expect("execution");

        // Act
        session.run_until_idle().await.expect("first attempt");

        // Assert
        assert_eq!(session.clock().pending_timers(), 1);
        session
            .clock()
            .advance_to_next_timer()
            .await
            .expect("retry delay");
        let result = execution.result().await.expect("terminal result");
        assert_eq!(result.status, WorkflowStatus::Succeeded);
        assert_eq!(result.node("fetch").expect("fetch trace").attempts.len(), 2);
    }
}

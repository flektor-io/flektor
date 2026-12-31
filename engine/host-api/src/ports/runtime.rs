//! Runtime-facing ports, event ingress, telemetry, and capability composition.
//!
//! These contracts describe required behavior while leaving transport and
//! provider choices to adapter implementations.

use crate::domain::context::{Baggage, ExecutionRef, NodeContext, Principal};
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, PromiseCombinator, PromiseRef};
use crate::domain::state::{
    DurablePromise, ErrorEvent, FencingToken, HumanTaskCompletion, HumanTaskReceipt, HumanTaskRef,
    HumanTaskSpec, HumanTaskView, NodeClaim, PromiseComposition, PromiseReceipt, PromiseToken,
    PromiseView,
};
use crate::domain::utils::EVENT_SCHEMA_VERSION;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{EventKind, ObserveFilter, ReceiptOutcome, WorkflowFunction};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::any::Any;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

mod cache;
mod ingress;
mod port_set;
pub use cache::*;
pub use ingress::*;
pub use port_set::*;

use crate::durable_signals::SignalReceipt;
use crate::ports::execution::{
    EventIngressReceipt, EventIngressRequest, PublishEventIntent, SignalIngressRequest,
};
use crate::telemetry::TelemetrySpan;

pub use crate::domain::workflow::{SourceBinding, SourceBindingRef, SourceBindingTarget};
pub use crate::domain::workflow::{
    WorkflowCircuitBreakerAdmission, WorkflowCircuitBreakerMode, WorkflowCircuitBreakerSnapshot,
    WorkflowCircuitBreakerState, WorkflowCircuitBreakerTransition,
};
pub trait ConnectorKey: 'static {
    type Port: ?Sized + Send + Sync + 'static;

    const NAME: &'static str;
}

pub const REMOTE_OPERATOR_CONNECTOR_NAME: &str = "remote_operator";

#[derive(Clone, Debug)]
/// Request sent to a remote operator worker for one node invocation.
pub struct RemoteOperatorRequest {
    /// Network endpoint of the remote worker.
    pub endpoint: String,
    /// Operator kind to execute.
    pub kind: String,
    /// Version of the operator protocol.
    pub version: u32,
    /// Optional bearer token used to authenticate the request.
    pub token: Option<String>,
    /// Identifier of the current execution.
    pub execution_id: String,
    /// Identifier of the current execution run.
    pub run_id: String,
    /// Identifier of the current node invocation.
    pub invocation_id: String,
    /// Identifier of the workflow node being executed.
    pub node_id: String,
    /// One-based attempt number for the node invocation.
    pub attempt: i64,
    /// Idempotency key associated with the invocation.
    pub idempotency_key: String,
    /// Resolved JSON input passed to the operator.
    pub input: JsonMap,
    /// Execution context passed to the operator.
    pub context: Value,
}

#[async_trait]
/// Transport-neutral execution port for remote operator workers.
pub trait RemoteOperatorPort: Send + Sync {
    /// Executes a remote operator request and returns its JSON output.
    async fn execute(
        &self,
        context: &NodeContext,
        request: RemoteOperatorRequest,
    ) -> Result<JsonMap, CoreError>;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// One missing expression function call sent to an application Host.
pub struct ExpressionFunctionInvocation {
    /// SHA-256 identity of the function name, version, and canonical arguments.
    pub call_key: String,
    /// Qualified application function name.
    pub name: String,
    /// Application-selected function implementation version.
    pub version: String,
    /// Positional JSON arguments.
    pub args: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Result for one expression function invocation.
pub struct ExpressionFunctionResult {
    /// SHA-256 identity of the call being answered.
    pub call_key: String,
    /// JSON result, absent when the function failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    /// Stable application error code, absent when the function succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}

#[async_trait]
/// Asynchronous Host port for batched expression function calls.
pub trait ExpressionFunctionPort: Send + Sync {
    /// Resolves all missing calls from one evaluation round.
    async fn resolve_batch(
        &self,
        context: &NodeContext,
        calls: &[ExpressionFunctionInvocation],
    ) -> Result<Vec<ExpressionFunctionResult>, CoreError>;

    /// Reports whether a Host application registered a matching declaration.
    fn supports(&self, _function: &WorkflowFunction) -> bool {
        false
    }
}

/// Typed connector key for Host-provided expression function execution.
pub struct ExpressionFunctionConnectorKey;

impl ConnectorKey for ExpressionFunctionConnectorKey {
    type Port = dyn ExpressionFunctionPort;

    const NAME: &'static str = "expression_functions";
}

pub struct RemoteOperatorConnectorKey;

impl ConnectorKey for RemoteOperatorConnectorKey {
    type Port = dyn RemoteOperatorPort;

    const NAME: &'static str = REMOTE_OPERATOR_CONNECTOR_NAME;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectorLookupError {
    Missing {
        name: String,
        expected: &'static str,
    },
    TypeMismatch {
        name: String,
        expected: &'static str,
        actual: String,
    },
}

impl fmt::Display for ConnectorLookupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing { name, expected } => write!(
                f,
                "connector \"{name}\" is not registered (expected {expected})"
            ),
            Self::TypeMismatch {
                name,
                expected,
                actual,
            } => write!(
                f,
                "connector \"{name}\" has type {actual}, expected {expected}"
            ),
        }
    }
}

impl Error for ConnectorLookupError {}

pub struct ConnectorEntry {
    value: Arc<dyn Any + Send + Sync>,
    type_name: &'static str,
}

impl Clone for ConnectorEntry {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            type_name: self.type_name,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceHealth {
    Healthy,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceHealthReport {
    pub resource: String,
    pub health: ResourceHealth,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub const DEFAULT_RESOURCE: &str = "resource";

/// Lifecycle hooks for Host-managed resources and their readiness state.
#[async_trait]
pub trait ResourceLifecycle: Send + Sync {
    /// Starts the resource after Host admission succeeds.
    ///
    /// Resources without background work can keep the default implementation.
    fn start(&self) -> Result<(), CoreError> {
        Ok(())
    }

    /// Returns the stable resource name used in Host status reports.
    fn name(&self) -> &str {
        DEFAULT_RESOURCE
    }

    /// Stops accepting new work while allowing in-flight work to drain.
    fn quiesce(&self);

    /// Checks whether the resource is ready to serve work.
    async fn health(&self) -> Result<(), CoreError> {
        Ok(())
    }

    /// Identifies a profile capability for readiness reporting.
    fn profile_capability(&self) -> Option<&'static str> {
        None
    }

    /// Identifies the capability whose health must be checked before a workflow start.
    fn profile_admission_capability(
        &self,
        _required_ports: &RuntimePortSet,
    ) -> Option<&'static str> {
        None
    }

    /// Shuts down the resource, respecting the supplied deadline.
    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        let _ = deadline;
        Ok(())
    }
}

#[async_trait]
pub trait ConfigProvider: Send + Sync {
    async fn load(&self, context: &NodeContext, workflow_id: &str) -> Result<JsonMap, CoreError>;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeEvent {
    #[serde(default = "default_event_schema_version")]
    pub event_schema_version: i32,
    pub event_id: String,
    pub event_type: EventKind,
    pub execution: ExecutionRef,
    pub node_id: Option<String>,
    pub invocation_id: Option<String>,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub trace_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub span_id: String,
    #[serde(default)]
    pub attributes: serde_json::Map<String, Value>,
}

impl Default for RuntimeEvent {
    fn default() -> Self {
        Self {
            event_schema_version: default_event_schema_version(),
            event_id: Default::default(),
            event_type: Default::default(),
            execution: ExecutionRef::unassigned(),
            node_id: Default::default(),
            invocation_id: Default::default(),
            occurred_at: Default::default(),
            trace_id: Default::default(),
            span_id: Default::default(),
            attributes: Default::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

#[derive(Clone, Debug)]
pub struct EmitLogRequest {
    pub level: LogLevel,
    pub message: String,
    pub fields: JsonMap,
    pub node_id: Option<String>,
    pub on_replay: bool,
    pub replaying: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogRecord {
    pub level: LogLevel,
    pub message: String,
    #[serde(default)]
    pub fields: JsonMap,
    pub execution: ExecutionRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<String>,
    pub attempt: u32,
    pub trace_id: String,
    pub occurred_at: DateTime<Utc>,
    pub emitted_during_replay: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricRecord {
    pub name: String,
    pub value: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub replay: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(default)]
    pub fields: JsonMap,
}

#[async_trait]
pub trait MetricsSink: Send + Sync {
    async fn emit(&self, context: &NodeContext, record: MetricRecord) -> Result<(), CoreError>;
}

#[async_trait]
pub trait LogSink: Send + Sync {
    async fn emit(&self, context: &NodeContext, record: LogRecord) -> Result<(), CoreError>;
}

fn default_event_schema_version() -> i32 {
    EVENT_SCHEMA_VERSION
}

#[async_trait]
pub trait RuntimeEventSink: Send + Sync {
    async fn emit(&self, context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError>;
}

#[async_trait]
pub trait PublicationSink: Send + Sync {
    async fn publish(
        &self,
        context: &NodeContext,
        intent: PublishEventIntent,
    ) -> Result<(), CoreError>;
}

#[async_trait]
pub trait TelemetrySpanSink: Send + Sync {
    async fn emit(&self, span: TelemetrySpan) -> Result<(), CoreError>;
}

pub struct FilteringEventSink {
    inner: Arc<dyn RuntimeEventSink>,
    filter: ObserveFilter,
}

impl FilteringEventSink {
    pub fn new(inner: Arc<dyn RuntimeEventSink>, filter: ObserveFilter) -> Arc<Self> {
        Arc::new(Self { inner, filter })
    }
}

#[async_trait]
impl RuntimeEventSink for FilteringEventSink {
    async fn emit(&self, context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        if self
            .filter
            .allows(event.node_id.as_deref(), event.event_type)
        {
            self.inner.emit(context, event).await
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LockAcquireRequest {
    pub execution: ExecutionRef,
    pub invocation_id: String,
    pub node: NodeDefinition,
    pub lock_key: String,
    pub owner_token: String,
    #[serde(with = "duration_millis_option")]
    pub ttl: Option<Duration>,
    #[serde(with = "duration_millis_option")]
    pub wait: Option<Duration>,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum LockAcquireResult {
    Acquired {
        fencing_token: FencingToken,
        revision: i64,
        #[serde(default)]
        expires_at: Option<DateTime<Utc>>,
    },
    Waiting {
        wait_id: String,
        #[serde(default)]
        expires_at: Option<DateTime<Utc>>,
    },
}

#[async_trait]
pub trait LockPort: Send + Sync {
    async fn acquire_or_wait(
        &self,
        context: &NodeContext,
        request: LockAcquireRequest,
    ) -> Result<LockAcquireResult, CoreError>;

    async fn release(
        &self,
        context: &NodeContext,
        lock_key: &str,
        owner_token: &str,
        fencing_token: &FencingToken,
    ) -> Result<(), CoreError>;

    async fn release_owner(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<usize, CoreError>;

    async fn cancel_wait(&self, context: &NodeContext, wait_id: &str) -> Result<(), CoreError>;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowCallRequest {
    pub parent: ExecutionRef,
    pub workflow_id: String,
    pub version: String,
    #[serde(default)]
    pub version_tag: Option<String>,
    pub context: JsonMap,
    pub event: JsonMap,
    #[serde(default)]
    pub variables: JsonMap,
    pub async_: bool,
    /// Whether failure to admit the child is reported as a successful no-op to the caller.
    #[serde(default)]
    pub detached: bool,
    #[serde(default)]
    pub principal: Principal,
    #[serde(default)]
    pub baggage: Baggage,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

impl Default for WorkflowCallRequest {
    fn default() -> Self {
        Self {
            parent: ExecutionRef::unassigned(),
            workflow_id: Default::default(),
            version: Default::default(),
            version_tag: Default::default(),
            context: Default::default(),
            event: Default::default(),
            variables: Default::default(),
            async_: Default::default(),
            detached: Default::default(),
            principal: Default::default(),
            baggage: Default::default(),
            headers: Default::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowCallResponse {
    pub workflow_id: String,
    pub execution: ExecutionRef,
    pub version: String,
    pub workflow_status: String,
    pub output: JsonMap,
    #[serde(default)]
    pub variables: JsonMap,
    #[serde(default)]
    pub receipt_outcome: ReceiptOutcome,
    /// Whether the child execution was started.
    #[serde(default = "workflow_call_started_by_default")]
    pub started: bool,
    /// Stable reason for a detached call that was not started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

fn workflow_call_started_by_default() -> bool {
    true
}

impl Default for WorkflowCallResponse {
    fn default() -> Self {
        Self {
            workflow_id: Default::default(),
            execution: ExecutionRef::unassigned(),
            version: Default::default(),
            workflow_status: Default::default(),
            output: Default::default(),
            variables: Default::default(),
            receipt_outcome: Default::default(),
            started: true,
            reason: None,
        }
    }
}

#[async_trait]
pub trait WorkflowCallPort: Send + Sync {
    async fn call(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        request: WorkflowCallRequest,
    ) -> Result<WorkflowCallResponse, CoreError>;

    /// Returns the durable polling fallback for child completions that cannot use a local wake.
    fn fallback_poll_interval(&self) -> Duration {
        Duration::from_millis(250)
    }

    /// Registers a best-effort one-shot notification for an in-Host child completion.
    /// Returning `false` keeps the persisted polling timer as the fallback.
    async fn register_completion_waiter(
        &self,
        _context: &NodeContext,
        _parent: &ExecutionRef,
        _node_id: &str,
        _child: &ExecutionRef,
    ) -> Result<bool, CoreError> {
        Ok(false)
    }
}

#[async_trait]
pub trait TimerPort: Send + Sync {
    async fn wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        duration: Duration,
    ) -> Result<(), CoreError>;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleRequest {
    pub execution: ExecutionRef,
    pub invocation_id: String,
    pub node_id: String,
    pub node: NodeDefinition,
    pub wake_at: chrono::DateTime<chrono::Utc>,
    pub payload: JsonMap,
}

#[async_trait]
pub trait SchedulerAdapter: Send + Sync {
    async fn schedule(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        request: ScheduleRequest,
    ) -> Result<String, CoreError>;

    async fn cancel(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        schedule_id: &str,
    ) -> Result<(), CoreError>;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventWaitRequest {
    pub execution: ExecutionRef,
    pub invocation_id: String,
    pub node_id: String,
    pub node: NodeDefinition,
    pub event_name: String,
    pub correlation_key: String,
    #[serde(with = "duration_millis")]
    pub timeout: Duration,
    #[serde(default, rename = "match")]
    pub match_expression: Option<JsonMap>,
    pub payload: JsonMap,
}

#[async_trait]
pub trait EventPort: Send + Sync {
    async fn wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        name: &str,
        correlation_id: &str,
        timeout: Duration,
    ) -> Result<JsonMap, CoreError>;

    async fn register_wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        request: EventWaitRequest,
    ) -> Result<String, CoreError>;

    async fn cancel_wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        wait_id: &str,
    ) -> Result<(), CoreError>;
}

#[async_trait]
pub trait EventIngressPort: Send + Sync {
    async fn publish(
        &self,
        context: &NodeContext,
        request: EventIngressRequest,
    ) -> Result<EventIngressReceipt, CoreError>;

    /// Persists a durable signal and its targeted event wake as one admission operation.
    async fn publish_signal(
        &self,
        context: &NodeContext,
        request: SignalIngressRequest,
    ) -> Result<SignalReceipt, CoreError> {
        let _ = (context, request);
        Err(CoreError::AdapterNotConfigured {
            adapter: "durable signal ingress".into(),
        })
    }

    async fn recover(&self, context: &NodeContext) -> Result<usize, CoreError>;
}

/// Stable identity for one Code `CreateAwakeable` command and its protected bearer escrow.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AwakeableTokenDeliveryKey {
    /// Execution that owns the awakeable token.
    pub execution: ExecutionRef,
    /// Invocation that created the token.
    pub invocation_id: String,
    /// Durable command index used to derive the delivery identity.
    pub command_index: u32,
}

/// Durable persistence and settlement operations for workflow promises.
#[async_trait]
pub trait DurablePromisePort: Send + Sync {
    /// Creates a promise and returns its optional bearer token.
    async fn create(
        &self,
        context: &NodeContext,
        promise: PromiseRef,
        expires_in: Option<Duration>,
    ) -> Result<(DurablePromise, Option<PromiseToken>), CoreError>;

    /// Suspends the current invocation until the promise settles or times out.
    async fn await_promise(
        &self,
        context: &NodeContext,
        promise: &PromiseRef,
        timeout: Option<Duration>,
    ) -> Result<(), CoreError>;

    /// Resolves a promise with a value using its bearer token.
    async fn resolve(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError>;

    /// Rejects a promise with an error using its bearer token.
    async fn reject(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError>;

    /// Settles a promise owned by the current workflow execution without exposing its bearer.
    /// Implementations must atomically verify that `claim` is still the active execution claim,
    /// reject references outside `context.execution.execution`, and make identical settlement
    /// retries idempotent while preserving conflicts for different values.
    async fn resolve_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise: &PromiseRef,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError>;

    /// Rejects a promise owned by the current workflow execution with retry-safe semantics.
    /// The implementation must atomically validate the active execution claim before settlement.
    async fn reject_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise: &PromiseRef,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError>;

    /// Atomically creates an awakeable and stores its bearer in a separately encrypted escrow.
    /// The key is idempotent by execution, invocation, and command index; duplicate calls must
    /// recover the same promise/token pair and conflicts must not overwrite the first record.
    async fn create_awakeable_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        key: &AwakeableTokenDeliveryKey,
        promise: PromiseRef,
        expires_in: Option<Duration>,
    ) -> Result<(), CoreError>;

    /// Recovers the bearer only for an authenticated current claim so deterministic replay can
    /// rebuild the future result. Implementations must not return it to logs or durable records.
    async fn recover_awakeable_token_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        key: &AwakeableTokenDeliveryKey,
    ) -> Result<PromiseToken, CoreError>;

    /// Records the Worker's acknowledgment after its activation batch has committed. This is
    /// idempotent. Encrypted replay recovery remains available to the owning execution after the
    /// promise settles or expires, because the replay that reads the outcome also reads the token.
    async fn acknowledge_awakeable_delivery(
        &self,
        context: &NodeContext,
        key: &AwakeableTokenDeliveryKey,
    ) -> Result<(), CoreError>;

    /// Resolves a promise using an externally supplied bearer token.
    async fn resolve_external(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        self.resolve(context, token, value).await
    }

    /// Rejects a promise using an externally supplied bearer token.
    async fn reject_external(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        self.reject(context, token, error).await
    }

    /// Settles an externally delivered value with a durable callback identity.
    async fn resolve_external_idempotent(
        &self,
        _context: &NodeContext,
        _token: &PromiseToken,
        _idempotency_key: &str,
        _content_digest: &str,
        _value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        Err(CoreError::DurableAuthorityRequired)
    }

    /// Settles an externally delivered failure with a durable callback identity.
    async fn reject_external_idempotent(
        &self,
        _context: &NodeContext,
        _token: &PromiseToken,
        _idempotency_key: &str,
        _content_digest: &str,
        _error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        Err(CoreError::DurableAuthorityRequired)
    }

    /// Returns the current promise view without suspending.
    async fn peek(
        &self,
        context: &NodeContext,
        promise: &PromiseRef,
    ) -> Result<Option<PromiseView>, CoreError>;

    /// Cancels a pending promise with a reason.
    async fn cancel(
        &self,
        context: &NodeContext,
        promise: &PromiseRef,
        reason: &str,
    ) -> Result<bool, CoreError>;

    /// Suspends until the requested promise composition is satisfied.
    async fn await_composition(
        &self,
        context: &NodeContext,
        composition: PromiseCombinator,
    ) -> Result<(), CoreError>;

    /// Returns the current state of a promise composition without suspending.
    async fn peek_composition(
        &self,
        context: &NodeContext,
        composition: &PromiseCombinator,
    ) -> Result<Option<PromiseComposition>, CoreError>;
}

#[async_trait]
pub trait HumanTaskPort: Send + Sync {
    async fn create_task(
        &self,
        context: &NodeContext,
        execution: ExecutionRef,
        node_id: &str,
        spec: &HumanTaskSpec,
    ) -> Result<HumanTaskRef, CoreError>;

    async fn await_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<(), CoreError>;

    async fn complete_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError>;

    async fn reject_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError>;

    async fn expire_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<HumanTaskReceipt, CoreError>;

    async fn cancel_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        reason: &str,
    ) -> Result<HumanTaskReceipt, CoreError>;

    async fn peek_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<Option<HumanTaskView>, CoreError>;

    async fn list_tasks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, CoreError>;
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::domain::context::{InvocationTarget, NodeContext};
    use crate::domain::node::{
        CircuitBreakerPolicy, ConcurrencyControl, FlowControl, NodeDefinition, NodePolicies,
        Operation,
    };
    use crate::domain::workflow::LimitSet;
    use crate::domain::workflow::{
        BatchControl, InvocationTrigger, TriggerSource, ValueExpression, Workflow, WorkflowDocument,
    };
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::domain::error::CoreError;
    use crate::domain::utils::JsonMap;
    use crate::ports::OperatorDescriptor;
    use crate::ports::runtime::LockAcquireRequest;
    use crate::ports::runtime::{
        CacheControlPort, ConnectorKey, ConnectorLookupError, EVENT_SCHEMA_VERSION, EmitLogRequest,
        LogLevel, LogRecord, LogSink, ResourceHealth, ResourceHealthReport, ResourceLifecycle,
        RuntimeEvent, RuntimePort, RuntimePortSet, RuntimePorts,
    };
    use crate::telemetry::DecisionTraceLevel;
    use async_trait::async_trait;
    use serde_json::{Value, json};
    use std::error::Error;
    use std::sync::Arc;
    use std::time::Duration;

    struct AcmeGraphKey;

    impl ConnectorKey for AcmeGraphKey {
        type Port = u32;

        const NAME: &'static str = "acme.graph";
    }

    struct AcmeGraphStringKey;

    impl ConnectorKey for AcmeGraphStringKey {
        type Port = String;

        const NAME: &'static str = "acme.graph";
    }

    struct HttpTestKey;

    impl ConnectorKey for HttpTestKey {
        type Port = u32;

        const NAME: &'static str = "http";
    }

    struct Noop;

    impl CacheControlPort for Noop {}

    struct Resource {
        quiesced: AtomicBool,
        shutdown: AtomicBool,
    }

    struct RecordingLogSink {
        records: Mutex<Vec<LogRecord>>,
        fail: bool,
    }

    #[async_trait]
    impl LogSink for RecordingLogSink {
        async fn emit(&self, _context: &NodeContext, record: LogRecord) -> Result<(), CoreError> {
            self.records.lock().expect("log records lock").push(record);
            if self.fail {
                Err(CoreError::Message {
                    message: "sink failed".into(),
                })
            } else {
                Ok(())
            }
        }
    }

    #[async_trait]
    impl ResourceLifecycle for Resource {
        fn quiesce(&self) {
            self.quiesced.store(true, Ordering::Release);
        }

        async fn shutdown(&self, _deadline: Duration) -> Result<(), CoreError> {
            self.shutdown.store(true, Ordering::Release);
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_default_cache_control_neither_disables_nor_misses() {
        // Arrange
        let context = NodeContext::new();
        let port: Arc<dyn CacheControlPort> = Arc::new(Noop);

        // Act
        let generation = port
            .generation(&context, "users")
            .await
            .expect("generation");
        let disabled = port
            .is_disabled(&context, "WriteCache")
            .await
            .expect("disabled");
        let soft_miss = port
            .is_soft_miss(&context, "demo:user:1")
            .await
            .expect("soft miss");

        // Assert
        assert_eq!(generation, 0);
        assert!(!disabled);
        assert!(!soft_miss);
    }

    #[tokio::test]
    async fn a_log_sink_suppresses_replay_records_unless_they_are_allowed() {
        // Arrange
        let sink = Arc::new(RecordingLogSink {
            records: Mutex::new(Vec::new()),
            fail: false,
        });
        let ports = RuntimePorts {
            log_sink: Some(sink.clone()),
            ..RuntimePorts::default()
        };
        let context = NodeContext::new();
        let mut fields = JsonMap::new();
        fields.insert("order".into(), Value::String("42".into()));

        // Act
        ports
            .emit_log(
                &context,
                EmitLogRequest {
                    level: LogLevel::Info,
                    message: "suppressed".into(),
                    fields: fields.clone(),
                    node_id: Some("charge".into()),
                    on_replay: false,
                    replaying: true,
                },
            )
            .await;
        let after_suppressed = sink.records.lock().expect("log records lock").len();
        ports
            .emit_log(
                &context,
                EmitLogRequest {
                    level: LogLevel::Warn,
                    message: "replay diagnostic".into(),
                    fields,
                    node_id: Some("charge".into()),
                    on_replay: true,
                    replaying: true,
                },
            )
            .await;
        let records = sink.records.lock().expect("log records lock");

        // Assert
        assert_eq!(after_suppressed, 0);
        assert_eq!(records.len(), 1);
        assert!(records[0].emitted_during_replay);
        assert_eq!(records[0].message, "replay diagnostic");
        assert_eq!(records[0].fields["order"], "42");
    }

    #[tokio::test]
    async fn a_failing_log_sink_never_breaks_the_execution() {
        // Arrange
        let sink = Arc::new(RecordingLogSink {
            records: Mutex::new(Vec::new()),
            fail: true,
        });
        let ports = RuntimePorts {
            log_sink: Some(sink.clone()),
            ..RuntimePorts::default()
        };

        // Act
        ports
            .emit_log(
                &NodeContext::new(),
                EmitLogRequest {
                    level: LogLevel::Error,
                    message: "does not fail execution".into(),
                    fields: JsonMap::new(),
                    node_id: None,
                    on_replay: false,
                    replaying: false,
                },
            )
            .await;
        let recorded = sink.records.lock().expect("log records lock").len();

        // Assert
        assert_eq!(recorded, 1);
    }

    #[tokio::test]
    async fn a_missing_log_sink_discards_workflow_logs() {
        let ports = RuntimePorts::default();
        assert!(
            ports
                .telemetry()
                .expect("telemetry ports")
                .log_sink()
                .is_none()
        );

        ports
            .emit_log(
                &NodeContext::new(),
                EmitLogRequest {
                    level: LogLevel::Info,
                    message: "discarded without a sink".into(),
                    fields: JsonMap::new(),
                    node_id: None,
                    on_replay: false,
                    replaying: false,
                },
            )
            .await;
    }

    #[test]
    fn a_duration_is_carried_as_milliseconds_on_the_wire() {
        // Arrange
        let lock = LockAcquireRequest {
            execution: ExecutionRef::new("exec-1", "run-0").expect("execution"),
            invocation_id: "inv-1".into(),
            node: NodeDefinition::default(),
            lock_key: "orders".into(),
            owner_token: "token".into(),
            ttl: Some(Duration::from_millis(750)),
            wait: None,
            expected_revision: None,
        };

        // Act
        let lock_wire = serde_json::to_value(&lock).expect("serializes");
        let decoded_lock: LockAcquireRequest =
            serde_json::from_value(lock_wire.clone()).expect("decodes");

        // Assert
        assert_eq!(lock_wire["ttl"], 750);
        assert_eq!(lock_wire["wait"], serde_json::Value::Null);
        assert_eq!(decoded_lock.ttl, Some(Duration::from_millis(750)));
        assert_eq!(decoded_lock.wait, None);
    }

    #[test]
    fn a_connector_entry_is_cloned_with_its_type_name() {
        // Arrange
        let mut ports = RuntimePorts::default();
        ports.insert_named_connector("http", Arc::new(7_u32));

        // Act
        let cloned = ports.clone();
        let erased_before = cloned.has("erased");
        let mut with_erased = cloned.clone();
        with_erased.insert_named_connector_erased("erased", Arc::new(1_u8));

        // Assert
        assert!(cloned.has("http"));
        assert!(!erased_before);
        assert!(with_erased.has("erased"));
        assert!(with_erased.has_port(&RuntimePort::Extension("erased".into())));
    }

    #[test]
    fn a_missing_connector_is_reported_with_the_expected_type() {
        // Arrange
        let ports = RuntimePorts::default();

        // Act
        let missing = ports.connector::<HttpTestKey>();

        // Assert
        assert!(matches!(
            missing,
            Err(ConnectorLookupError::Missing { ref name, .. }) if name == "http"
        ));
    }

    #[test]
    fn the_limits_of_a_runtime_are_normalized_when_they_are_set() {
        // Arrange
        let ports = RuntimePorts::default();
        let limits = LimitSet::default();

        // Act
        let configured = ports.with_limits(limits).expect("limits");

        // Assert
        assert!(configured.limits.max_depth > 0);
    }

    #[test]
    fn only_a_vendor_name_is_accepted_as_an_available_extension() {
        // Arrange
        let ports = RuntimePorts::default();

        // Act
        let registered = ports
            .clone()
            .with_extensions(["vendor.telemetry", "vendor.metrics"])
            .expect("extensions");
        let builtin = ports.clone().with_extensions(["control"]);
        let blank = ports.with_extensions(["  "]);

        // Assert
        assert!(registered.has_port(&RuntimePort::Extension("vendor.telemetry".into())));
        assert!(registered.has_port(&RuntimePort::Extension("vendor.metrics".into())));
        assert!(builtin.is_err());
        assert!(blank.is_err());
    }

    #[test]
    fn the_available_port_set_lists_the_extensions_that_were_registered() {
        // Arrange
        let ports = RuntimePorts::default()
            .with_extensions(["vendor.telemetry"])
            .expect("extensions");

        // Act
        let available = ports.available_port_set();
        let names = available.wire_names().collect::<Vec<_>>();

        // Assert
        assert_eq!(names, vec!["vendor.telemetry".to_string()]);
    }

    #[test]
    fn every_view_that_requires_a_missing_port_is_refused() {
        // Arrange
        let ports = RuntimePorts::default();
        let required = RuntimePortSet::parse(&["control".into()]).expect("port set");

        // Act
        let durable = ports.durable_for(&required);
        let suspension = ports.suspension_for(&required);
        let telemetry = ports.telemetry_for(&required);
        let execution = ports.execution_for(&required);

        // Assert
        assert!(matches!(
            durable,
            Err(CoreError::AdapterNotConfigured { .. })
        ));
        assert!(matches!(
            suspension,
            Err(CoreError::AdapterNotConfigured { .. })
        ));
        assert!(matches!(
            telemetry,
            Err(CoreError::AdapterNotConfigured { .. })
        ));
        assert!(matches!(
            execution,
            Err(CoreError::AdapterNotConfigured { .. })
        ));
    }

    #[test]
    fn a_view_whose_requirements_are_met_is_built() {
        // Arrange
        let mut ports = RuntimePorts::default();
        ports
            .register_extension("vendor.telemetry")
            .expect("registers");
        let required = RuntimePortSet::parse(&["vendor.telemetry".into()]).expect("port set");

        // Act
        let durable = ports.durable_for(&required);
        let suspension = ports.suspension_for(&required);
        let telemetry = ports.telemetry_for(&required);
        let execution = ports.execution_for(&required);

        // Assert
        assert!(durable.is_ok());
        assert!(suspension.is_ok());
        assert!(telemetry.is_ok());
        assert!(execution.is_ok());
    }

    #[test]
    fn the_required_ports_of_a_document_are_reported_by_their_wire_names() {
        // Arrange
        let document = WorkflowDocument {
            nodes: vec![NodeDefinition {
                operation: Operation::Custom("VENDOR.OP".into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let descriptor = OperatorDescriptor {
            kind: "VENDOR.OP".into(),
            required_ports: vec!["http".into()],
            ..Default::default()
        };

        // Act
        let names = RuntimePortSet::required_runtime_ports(&document, &[descriptor]);

        // Assert
        assert_eq!(names, vec!["http".to_string()]);
    }

    #[test]
    fn every_accessor_of_the_durable_view_reports_an_unwired_runtime() {
        // Arrange
        let ports = RuntimePorts::default();
        let view = ports.durable().expect("view");

        // Act
        let wired = [
            view.control().is_some(),
            view.invocations().is_some(),
            view.lock().is_some(),
            view.workflow().is_some(),
            view.timer().is_some(),
            view.scheduler().is_some(),
            view.state().is_some(),
            view.events().is_some(),
            view.promises().is_some(),
            view.human_tasks().is_some(),
            view.secrets().is_some(),
            view.secrets_arc().is_some(),
            view.secret_store().is_some(),
            view.runtime_profiles().is_some(),
            view.blob_store().is_some(),
            view.artifact_store().is_some(),
            view.cache_control().is_some(),
            view.config().is_some(),
            view.schema_registry().is_some(),
            view.asset_registry().is_some(),
            view.entity_store().is_some(),
            view.entity_inbox().is_some(),
            view.entity_command_outbox().is_some(),
            view.entity_handler().is_some(),
        ];
        let limits = view.limits();
        let blob_offload = view.blob_offload();
        let retention = view.retention();
        let event_delivery = view.event_delivery();
        let decision_budget = view.decision_budget();

        // Assert
        assert_eq!(wired, [false; 24]);
        assert!(limits.max_depth > 0);
        assert!(!blob_offload.enabled);
        let _ = retention;
        let _ = event_delivery;
        assert!(decision_budget.reserve_ms > 0);
    }

    #[test]
    fn every_accessor_of_the_suspension_view_reports_an_unwired_runtime() {
        // Arrange
        let ports = RuntimePorts::default();
        let view = ports.suspension().expect("view");

        // Act
        let wired = [
            view.lock().is_some(),
            view.control().is_some(),
            view.timer().is_some(),
            view.scheduler().is_some(),
            view.events().is_some(),
            view.promises().is_some(),
            view.human_tasks().is_some(),
        ];

        // Assert
        assert_eq!(wired, [false; 7]);
    }

    #[test]
    fn every_accessor_of_the_telemetry_view_reports_an_unwired_runtime() {
        // Arrange
        let ports = RuntimePorts::default();
        let view = ports.telemetry().expect("view");

        // Act
        let wired = [
            view.event_sink().is_some(),
            view.log_sink().is_some(),
            view.decision_trace().is_some(),
        ];
        let decision_trace_level = view.decision_trace_level();
        let decision_trace_limits = view.decision_trace_limits();

        // Assert
        assert_eq!(wired, [false; 3]);
        assert_eq!(decision_trace_level, DecisionTraceLevel::default());
        let _ = decision_trace_limits;
    }

    #[test]
    fn every_accessor_of_the_execution_view_reports_an_unwired_runtime() {
        // Arrange
        let ports = RuntimePorts::default();
        let view = ports.execution().expect("view");

        // Act
        let wired = [
            view.cache().is_some(),
            view.circuit_breaker().is_some(),
            view.workflow().is_some(),
            view.state().is_some(),
            view.blob_store().is_some(),
            view.artifact_store().is_some(),
            view.cache_control().is_some(),
            view.cache_control_arc().is_some(),
        ];
        let limits = view.limits();
        let event_delivery = view.event_delivery();
        let decision_budget = view.decision_budget();

        // Assert
        assert_eq!(wired, [false; 8]);
        assert!(limits.max_depth > 0);
        let _ = event_delivery;
        assert!(decision_budget.reserve_ms > 0);
    }

    #[test]
    fn every_wire_name_of_a_runtime_port_round_trips() {
        // Arrange
        let names = [
            "control",
            "invocations",
            "lock",
            "cache",
            "cache_control",
            "circuit_breaker",
            "workflow_circuit_breaker",
            "workflow",
            "timer",
            "scheduler",
            "state",
            "events",
            "event_ingress",
            "event_source",
            "source_bindings",
            "promises",
            "human_tasks",
            "quarantine",
            "secrets",
            "runtime_profile",
            "secret_store",
            "blob_store",
            "artifact_store",
            "event_sink",
            "log_sink",
            "config",
            "schema_registry",
            "asset_registry",
            "entity_store",
            "entity_inbox",
            "entity_command_outbox",
            "entity_handler",
            "engine_membership",
        ];
        let aliases = [
            ("runtime_profiles", "runtime_profile"),
            ("artifact", "artifact_store"),
            ("schemas", "schema_registry"),
            ("assets", "asset_registry"),
        ];

        // Act
        let round_tripped =
            names.map(|name| RuntimePort::parse(name).expect("port").as_str().to_string());
        let resolved_aliases = aliases.map(|(alias, canonical)| {
            (
                RuntimePort::parse(alias)
                    .expect("port")
                    .as_str()
                    .to_string(),
                canonical.to_string(),
            )
        });
        let extension = RuntimePort::parse("  vendor.telemetry  ").expect("port");
        let blank = RuntimePort::parse("   ");

        // Assert
        assert_eq!(round_tripped, names.map(String::from));
        assert!(
            resolved_aliases
                .iter()
                .all(|(actual, canonical)| actual == canonical)
        );
        assert_eq!(extension.as_str(), "vendor.telemetry");
        assert!(blank.is_err());
    }

    #[test]
    fn a_port_set_reports_what_it_holds() {
        // Arrange
        let mut set = RuntimePortSet::parse(&["control".into(), "timer".into()]).expect("set");

        // Act
        let empty_before = RuntimePortSet::default().is_empty();
        set.insert(RuntimePort::Extension("vendor.telemetry".into()));
        let holds = set.contains(&RuntimePort::Control);
        let missing = set.contains(&RuntimePort::Cache);
        let names = set.wire_names().collect::<Vec<_>>();

        // Assert
        assert!(empty_before);
        assert!(!set.is_empty());
        assert!(holds);
        assert!(!missing);
        assert_eq!(names.len(), 3);
        assert!(names.contains(&"vendor.telemetry".to_string()));
    }

    #[test]
    fn a_connector_lookup_error_names_the_connector_and_the_expected_type() {
        // Arrange
        let missing = ConnectorLookupError::Missing {
            name: "acme.graph".into(),
            expected: "u32",
        };
        let mismatch = ConnectorLookupError::TypeMismatch {
            name: "acme.graph".into(),
            expected: "u32",
            actual: "String".into(),
        };

        // Act
        let missing_message = missing.to_string();
        let mismatch_message = mismatch.to_string();
        let source = Error::source(&missing);

        // Assert
        assert!(missing_message.contains("acme.graph"));
        assert!(missing_message.contains("is not registered"));
        assert!(mismatch_message.contains("has type String"));
        assert!(source.is_none());
    }

    #[test]
    fn a_resource_health_report_keeps_its_camel_case_wire() {
        // Arrange
        let report = ResourceHealthReport {
            resource: "store".into(),
            health: ResourceHealth::Unavailable,
            latency_ms: 12,
            error: Some("timeout".into()),
        };
        let healthy = ResourceHealthReport {
            resource: "store".into(),
            health: ResourceHealth::Healthy,
            latency_ms: 1,
            error: None,
        };

        // Act
        let encoded = serde_json::to_value(&report).expect("serializes");
        let healthy_wire = serde_json::to_value(&healthy).expect("serializes");
        let decoded: ResourceHealthReport =
            serde_json::from_value(encoded.clone()).expect("decodes");

        // Assert
        assert_eq!(encoded["latencyMs"], 12);
        assert_eq!(encoded["health"], "unavailable");
        assert!(healthy_wire.get("error").is_none());
        assert_eq!(decoded.error.as_deref(), Some("timeout"));
    }

    #[test]
    fn an_event_without_a_declared_schema_version_falls_back_to_the_current_one() {
        // Arrange
        let wire = json!({
            "eventId": "event-1",
            "eventType": "node_started",
            "execution": {"executionId": "exec-1", "runId": "run-0"},
            "nodeId": null,
            "invocationId": null,
            "occurredAt": "1970-01-01T00:00:00Z"
        });

        // Act
        let event: RuntimeEvent = serde_json::from_value(wire).expect("decodes");

        // Assert
        assert_eq!(event.event_schema_version, EVENT_SCHEMA_VERSION);
        assert!(event.attributes.is_empty());
    }

    #[test]
    fn the_port_set_reports_whether_cache_control_is_wired() {
        // Arrange
        let mut ports = RuntimePorts::default();

        // Act
        let without = ports.has("cache_control");
        ports.cache_control = Some(Arc::new(Noop) as Arc<dyn CacheControlPort>);
        let with = ports.has("cache_control");
        let debug = format!("{ports:?}");

        // Assert
        assert!(!without);
        assert!(with);
        assert!(debug.contains("<CacheControlPort>"));
    }

    #[test]
    fn a_required_port_that_is_not_wired_is_reported_as_missing() {
        // Arrange
        let mut ports = RuntimePorts::default();
        ports.insert_named_connector("http", Arc::new(42_u32));
        let required = vec!["http".into(), "future_port".into()];

        // Act
        let missing = ports.missing_required(&required);

        // Assert
        assert_eq!(missing, vec!["future_port"]);
    }

    #[test]
    fn an_extension_port_resolves_only_once_it_is_registered() {
        // Arrange
        let extension = RuntimePort::Extension("vendor.telemetry".into());
        let required = RuntimePortSet::parse(&["vendor.telemetry".into()]).expect("port set");
        let mut ports = RuntimePorts::default();

        // Act
        let before = ports.has_port(&extension);
        let missing_before = ports.missing_required_ports(&required);
        ports
            .register_extension("vendor.telemetry")
            .expect("registers");
        let after = ports.has_port(&extension);
        let available = ports.available_port_set().contains(&extension);
        let missing_after = ports.missing_required_ports(&required);

        // Assert
        assert!(!before);
        assert_eq!(missing_before, vec!["vendor.telemetry"]);
        assert!(after);
        assert!(available);
        assert!(missing_after.is_empty());
    }

    #[test]
    fn a_third_party_connector_is_type_safe_and_namespaced() {
        // Arrange
        let mut ports = RuntimePorts::default();
        ports.insert_connector::<AcmeGraphKey>(Arc::new(42_u32));

        // Act
        let resolved = ports.connector::<AcmeGraphKey>().expect("connector");
        let named = ports.has("acme.graph");
        let as_port = ports.has_port(&RuntimePort::Extension("acme.graph".into()));
        let mismatched = ports.connector::<AcmeGraphStringKey>();

        // Assert
        assert_eq!(*resolved, 42);
        assert!(named);
        assert!(as_port);
        assert!(matches!(
            mismatched,
            Err(ConnectorLookupError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn a_typed_port_and_its_wire_name_report_the_same_gaps() {
        // Arrange
        let mut ports = RuntimePorts::default();
        ports.insert_connector::<HttpTestKey>(Arc::new(42_u32));
        let required = RuntimePortSet::parse(&["http".into(), "future_port".into()]).expect("set");

        // Act
        let typed = ports.has_port(&RuntimePort::Extension("http".into()));
        let missing_typed = ports.missing_required_ports(&required);
        let missing_named = ports.missing_required(&["http".into(), "future_port".into()]);

        // Assert
        assert!(typed);
        assert_eq!(missing_typed, vec!["future_port"]);
        assert_eq!(missing_named, missing_typed);
    }

    #[test]
    fn a_blank_runtime_port_name_is_rejected() {
        // Arrange
        let names = [" ".to_string()];

        // Act
        let error = RuntimePortSet::parse(&names).expect_err("empty ports are invalid");

        // Assert
        assert!(
            matches!(&error, CoreError::Message { message } if message.contains("must not be empty"))
        );
        assert_eq!(error.to_string(), "<redacted>");
    }

    #[test]
    fn the_required_port_set_is_typed_and_deduplicated() {
        // Arrange
        let document = WorkflowDocument {
            workflow: Workflow {
                invocation_triggers: vec![InvocationTrigger {
                    id: "orders".into(),
                    source: TriggerSource::Event {
                        name: "order.created".into(),
                        predicate: None,
                    },
                    target: InvocationTarget::default(),
                    key: None,
                    input: ValueExpression::Literal(Value::Null),
                    idempotency: ValueExpression::Literal(Value::Null),
                    cancel_on: None,
                    cancel_previous: None,
                    flow_control: None,
                    batch: Some(BatchControl {
                        max_size: 2,
                        timeout_ms: 1_000,
                        key: None,
                        predicate: None,
                    }),
                }],
                ..Default::default()
            },
            nodes: vec![NodeDefinition {
                operation: Operation::Custom("VENDOR.OP".into()),
                flow_control: Some(FlowControl {
                    concurrency: Some(ConcurrencyControl {
                        key: json!("global"),
                        limit: 2,
                        scope: Default::default(),
                    }),
                    ..FlowControl::default()
                }),
                policies: NodePolicies {
                    circuit_breaker: Some(CircuitBreakerPolicy {
                        group: "test".into(),
                        threshold: 1,
                        open_for_ms: 1,
                        key: None,
                    }),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        let descriptor = OperatorDescriptor {
            kind: "VENDOR.OP".into(),
            required_ports: vec!["http".into(), "http".into()],
            ..Default::default()
        };

        // Act
        let required =
            RuntimePortSet::required_runtime_port_set(&document, &[descriptor]).expect("port set");

        // Assert
        assert!(required.contains(&RuntimePort::Extension("http".into())));
        assert!(required.contains(&RuntimePort::FlowControl));
        assert!(required.contains(&RuntimePort::CircuitBreaker));
        assert!(required.contains(&RuntimePort::BatchBuffer));
        assert_eq!(required.iter().count(), 4);
    }

    #[test]
    fn a_port_view_fails_early_when_a_requirement_is_missing() {
        // Arrange
        let ports = RuntimePorts::default();
        let required = RuntimePortSet::parse(&["scheduler".into()]).expect("valid port set");

        // Act
        let error = ports
            .suspension_for(&required)
            .expect_err("missing scheduler must fail view construction");
        let view = ports.execution().expect("optional execution view");

        // Assert
        assert!(
            matches!(&error, CoreError::AdapterNotConfigured { adapter: message } if message.contains("scheduler"))
        );
        assert_eq!(
            error.to_string(),
            "required adapter is not configured: <redacted>"
        );
        assert!(view.cache().is_none());
        assert_eq!(view.limits(), &ports.limits);
    }

    #[tokio::test]
    async fn a_lifecycle_resource_is_quiesced_before_it_is_shut_down() {
        // Arrange
        let resource = Arc::new(Resource {
            quiesced: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
        });
        let ports = RuntimePorts {
            resources: vec![resource.clone()],
            ..RuntimePorts::default()
        };

        // Act
        ports.quiesce_resources();
        let quiesced = resource.quiesced.load(Ordering::Acquire);
        ports
            .shutdown_resources(Duration::from_millis(10))
            .await
            .expect("shutdown");
        let shutdown = resource.shutdown.load(Ordering::Acquire);

        // Assert
        assert!(quiesced);
        assert!(shutdown);
    }

    struct UnavailableResource;

    #[async_trait]
    impl ResourceLifecycle for UnavailableResource {
        fn name(&self) -> &str {
            "remote-reference"
        }

        fn quiesce(&self) {}

        async fn health(&self) -> Result<(), CoreError> {
            Err(CoreError::Message {
                message: "transport unavailable".into(),
            })
        }
    }

    #[tokio::test]
    async fn resource_health_reports_a_remote_failure_next_to_a_healthy_one() {
        // Arrange
        let ports = RuntimePorts {
            resources: vec![
                Arc::new(Resource {
                    quiesced: AtomicBool::new(false),
                    shutdown: AtomicBool::new(false),
                }) as Arc<dyn ResourceLifecycle>,
                Arc::new(UnavailableResource) as Arc<dyn ResourceLifecycle>,
            ],
            ..RuntimePorts::default()
        };

        // Act
        let reports = ports.resource_health().await;

        // Assert
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].health, ResourceHealth::Healthy);
        assert_eq!(reports[1].resource, "remote-reference");
        assert_eq!(reports[1].health, ResourceHealth::Unavailable);
        assert_eq!(reports[1].error.as_deref(), Some("<redacted>"));
    }
}

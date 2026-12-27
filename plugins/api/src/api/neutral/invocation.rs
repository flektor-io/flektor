//! Operator invocation data, host services, and cancellation contracts.

use crate::plugins::api::neutral::capability::*;
use crate::plugins::api::neutral::payload::*;
use crate::plugins::api::neutral::{IdentifierOnly, Redacted, Truncated};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::future::poll_fn;
use std::mem::take as MemTake;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll as TaskPoll;
use std::task::Waker;
use std::time::{Duration, Instant};
use thiserror::Error;

/// Shared, monotonic cancellation signal for one plugin invocation.
///
/// Clones observe the same cancellation state. Once cancelled, the context cannot be reset.
/// Awaiters registered with [`CancellationContext::cancelled`] are woken when cancellation is
/// requested, allowing hosts to bridge this transport-neutral signal to their own cancellation
/// primitive without polling.
#[derive(Debug, Default)]
pub struct CancellationContext {
    cancelled: Arc<AtomicBool>,
    waiters: Arc<Mutex<Vec<Waker>>>,
}

impl CancellationContext {
    /// Requests cancellation and wakes all current asynchronous waiters.
    pub fn cancel(&self) {
        if self.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        let waiters = MemTake(
            &mut *self
                .waiters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        for waiter in waiters {
            waiter.wake();
        }
    }

    /// Returns whether cancellation has already been requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Waits until this context is cancelled.
    ///
    /// The wait is race-safe: cancellation between the initial check and waiter registration is
    /// observed before this future returns `Pending`.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() {
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// use flektor_plugin_sdk::CancellationContext;
    ///
    /// let cancellation = CancellationContext::default();
    /// let observer = cancellation.clone();
    /// cancellation.cancel();
    /// observer.cancelled().await;
    /// # });
    /// # }
    /// ```
    pub async fn cancelled(&self) {
        poll_fn(|context| {
            if self.is_cancelled() {
                return TaskPoll::Ready(());
            }
            let mut waiters = self
                .waiters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !waiters
                .iter()
                .any(|waiter| waiter.will_wake(context.waker()))
            {
                waiters.push(context.waker().clone());
            }
            if self.is_cancelled() {
                TaskPoll::Ready(())
            } else {
                TaskPoll::Pending
            }
        })
        .await
    }
}

impl Clone for CancellationContext {
    fn clone(&self) -> Self {
        Self {
            cancelled: Arc::clone(&self.cancelled),
            waiters: Arc::clone(&self.waiters),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
/// Per-invocation limits requested by the Host for connector execution.
pub struct ResourceLimits {
    /// Maximum in-memory or inline payload size in bytes.
    pub max_payload_bytes: usize,
    /// Maximum memory available to the connector process, in bytes.
    pub max_memory_bytes: usize,
    /// Maximum CPU time available to the invocation, in milliseconds.
    pub max_cpu_millis: u64,
    /// Maximum wall-clock duration for the invocation.
    pub max_duration: Duration,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_payload_bytes: 8 * 1024 * 1024,
            max_memory_bytes: 64 * 1024 * 1024,
            max_cpu_millis: 30_000,
            max_duration: Duration::from_secs(30),
        }
    }
}

/// Resolves opaque secret handles for a connector invocation.
pub trait SecretHandleResolver: Send + Sync {
    /// Resolves a handle configured for the Host.
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError>;

    /// Resolves a handle for an execution belonging to `organization`.
    ///
    /// Implementations that do not enforce organization-specific policy fail closed. Host setup
    /// code may still use [`Self::resolve`] for explicitly configured Host credentials.
    fn resolve_for_organization(
        &self,
        _organization: &str,
        _handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::capability_unauthorized("secret handle"))
    }
}

/// Binds a secret resolver to one organization's policy for the lifetime of a borrow.
pub struct OrganizationScopedSecretResolver<'a> {
    organization: &'a str,
    resolver: &'a dyn SecretHandleResolver,
}

impl<'a> OrganizationScopedSecretResolver<'a> {
    /// Restricts secret resolution to `organization` for the lifetime of this resolver.
    pub fn new(organization: &'a str, resolver: &'a dyn SecretHandleResolver) -> Self {
        Self {
            organization,
            resolver,
        }
    }
}

impl SecretHandleResolver for OrganizationScopedSecretResolver<'_> {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        self.resolver
            .resolve_for_organization(self.organization, handle)
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization != self.organization {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        self.resolve(handle)
    }
}

/// Resolves named host resources for connector invocations.
pub trait ResourceResolver: Send + Sync {
    /// Resolves a resource reference to its JSON value.
    fn resolve(&self, resource: &str) -> Result<Value, OperatorError>;
}

/// Receives transport-neutral telemetry events from connector code.
pub trait TelemetrySink: Send + Sync {
    /// Emits an event with structured JSON fields.
    fn emit(&self, name: &str, fields: &Map<String, Value>);
}

#[async_trait]
/// Invokes host capabilities declared by connectors.
pub trait CapabilityInvoker: Any + Send + Sync {
    /// Invokes `capability` with its JSON input.
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError>;

    /// Reports whether this invoker can serve the exact capability identifier.
    ///
    /// Workflow hosts use this during admission for capabilities declared by an artifact, so a
    /// missing provider can be rejected before the workflow starts any effects. The default
    /// trusts only explicit catalog metadata; registries that own their bindings should override
    /// this method and check the exact registered identifier.
    fn has_capability(&self, capability: &str) -> bool {
        self.capability_descriptor(capability)
            .is_some_and(|descriptor| descriptor.name == capability)
    }

    /// Returns the descriptor for the exact capability when this invoker has catalog metadata.
    ///
    /// Hosts use [`CapabilityDescriptor::egress`] as the authoritative network classification.
    /// The default keeps existing invokers source-compatible; hosts may apply their documented
    /// exact-identifier fallback when this returns `None`. Implementations must return `Some`
    /// only when [`CapabilityDescriptor::name`] equals `capability`; hosts fail closed when a
    /// descriptor is inconsistent. Returning `Some` is an explicit classification, including
    /// `Some` with `egress == false`.
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_plugin_sdk::{CapabilityDescriptor, CapabilityInvoker};
    ///
    /// fn requires_egress(invoker: &dyn CapabilityInvoker, name: &str) -> bool {
    ///     invoker
    ///         .capability_descriptor(name)
    ///         .is_some_and(|descriptor: &CapabilityDescriptor| descriptor.egress)
    /// }
    /// ```
    fn capability_descriptor(&self, _capability: &str) -> Option<&CapabilityDescriptor> {
        None
    }

    /// Returns a conservative concurrency ceiling for a capability when the provider knows it.
    /// Hosts use one concurrent call when the provider does not declare a ceiling.
    fn max_in_flight(&self, _capability: &str) -> Option<usize> {
        None
    }

    /// Invokes the capability and forwards request-scoped metadata when supported.
    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.invoke(&request.capability, request.input).await
    }

    /// Validates the declared requirement before invoking its exact capability.
    async fn invoke_required(
        &self,
        requirement: &CapabilityRequirement,
        input: Value,
    ) -> Result<Value, OperatorError> {
        requirement
            .validate()
            .map_err(|error| OperatorError::new(CAPABILITY_INVALID, error.to_string()))?;
        requirement.validate_catalog_digest()?;
        self.invoke(&requirement.name, input).await
    }

    /// Validates and applies a declared requirement to a request before invoking it.
    async fn invoke_required_with_context(
        &self,
        requirement: &CapabilityRequirement,
        mut request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        requirement
            .validate()
            .map_err(|error| OperatorError::new(CAPABILITY_INVALID, error.to_string()))?;
        requirement.validate_catalog_digest()?;
        request.capability = requirement.name.clone();
        request.request_schema_digest = requirement.request_schema_digest.clone();
        request.response_schema_digest = requirement.response_schema_digest.clone();
        self.invoke_with_context(request).await
    }
}

#[async_trait]
/// Lease held while a connector performs a potentially concurrent side effect.
pub trait InvocationReservation: Send {
    /// Releases the reservation after an invocation finishes safely.
    async fn release(self: Box<Self>) -> Result<(), OperatorError>;

    /// Leaves the underlying lease held when an external effect has an uncertain outcome.
    ///
    /// Implementations must disarm any drop-based release so reconciliation can resolve the
    /// retained lease later.
    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), OperatorError>;
}

#[async_trait]
/// Acquires connector reservations that enforce a concurrency bound for a resource scope.
pub trait InvocationReservationProvider: Send + Sync {
    /// Reserves capacity for a connector and resource scope.
    async fn acquire(
        &self,
        connector: &str,
        resource_scope: &str,
        max_concurrent: u32,
    ) -> Result<Box<dyn InvocationReservation>, OperatorError>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Claim identity and fingerprint returned by the execution journal.
pub struct InvocationJournalClaim {
    /// Journal-local identifier for the claimed invocation.
    pub claim_id: i64,
    /// Stable idempotency fingerprint associated with the claim.
    pub fingerprint: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// State observed when claiming an idempotent connector invocation.
#[non_exhaustive]
pub enum InvocationJournalOutcome {
    /// This call acquired a new claim and may execute the effect.
    Claimed {
        /// Lease that grants this call ownership of the effect.
        claim: InvocationJournalClaim,
    },
    /// Another caller currently owns the matching claim.
    InProgress {
        /// Existing lease that is still executing.
        claim: InvocationJournalClaim,
    },
    /// A previous invocation completed and stored this receipt.
    Completed {
        /// Serialized result returned by the previous invocation.
        receipt: Vec<u8>,
    },
    /// The fingerprint conflicts with a prior claim for the same identity.
    Conflict,
}

#[async_trait]
/// Durable claim and receipt operations for idempotent connector effects.
pub trait InvocationExecutionJournalProvider: Send + Sync {
    /// Claims the effect identified by `fingerprint` or returns its existing state.
    async fn claim(&self, fingerprint: &str) -> Result<InvocationJournalOutcome, OperatorError>;

    /// Stores the receipt produced by the owner of `claim`.
    async fn complete(
        &self,
        claim: InvocationJournalClaim,
        receipt: Vec<u8>,
    ) -> Result<(), OperatorError>;

    /// Releases an unfinished claim after the effect is known not to have completed.
    async fn release(&self, claim: InvocationJournalClaim) -> Result<(), OperatorError>;
}

#[derive(Clone)]
/// Invocation-scoped resource and journal providers used by a connector Host.
pub struct ConnectorHostContext {
    scope_key: String,
    reservation_provider: Option<Arc<dyn InvocationReservationProvider>>,
    journal_provider: Option<Arc<dyn InvocationExecutionJournalProvider>>,
}

impl ConnectorHostContext {
    /// Creates invocation-scoped Host context with an optional reservation provider.
    pub fn new(
        scope_key: impl Into<String>,
        reservation_provider: Option<Arc<dyn InvocationReservationProvider>>,
    ) -> Self {
        Self {
            scope_key: scope_key.into(),
            reservation_provider,
            journal_provider: None,
        }
    }

    /// Adds the journal provider used to claim and record retry-stable effects.
    pub fn with_journal_provider(
        mut self,
        provider: Option<Arc<dyn InvocationExecutionJournalProvider>>,
    ) -> Self {
        self.journal_provider = provider;
        self
    }

    /// Returns the resource scope used for concurrency reservations.
    pub fn scope_key(&self) -> &str {
        &self.scope_key
    }

    /// Returns the configured reservation provider, if any.
    pub fn reservation_provider(&self) -> Option<&Arc<dyn InvocationReservationProvider>> {
        self.reservation_provider.as_ref()
    }

    /// Returns the configured execution journal provider, if any.
    pub fn journal_provider(&self) -> Option<&Arc<dyn InvocationExecutionJournalProvider>> {
        self.journal_provider.as_ref()
    }
}

impl Debug for ConnectorHostContext {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("ConnectorHostContext")
            .field("scope_key", &IdentifierOnly::new(&self.scope_key))
            .field(
                "reservation_provider_available",
                &self.reservation_provider.is_some(),
            )
            .field(
                "journal_provider_available",
                &self.journal_provider.is_some(),
            )
            .finish()
    }
}

#[derive(Clone)]
/// Host services and limits made available to one connector invocation.
pub struct ConnectorServices {
    /// Monotonic cancellation signal shared with the Host.
    pub cancellation: Arc<CancellationContext>,
    /// Host deadline after which the connector must stop work.
    pub deadline: Option<Instant>,
    /// Resource limits applied to this invocation.
    pub limits: ResourceLimits,
    /// Host-specific extension data that remains opaque to this contract.
    pub host_context: Option<OpaqueBackend>,
    /// Resolver used to access configured secret handles.
    pub secrets: Arc<dyn SecretHandleResolver>,
    /// Resolver used to access Host resources.
    pub resources: Arc<dyn ResourceResolver>,
    /// Sink for connector telemetry events.
    pub telemetry: Arc<dyn TelemetrySink>,
    /// Store for bounded streaming artifact operations.
    pub artifacts: Arc<dyn StreamingArtifactStore>,
    /// Invoker for Host capabilities declared by the connector.
    pub capabilities: Arc<dyn CapabilityInvoker>,
}

impl Debug for ConnectorServices {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("ConnectorServices")
            .field("deadline", &self.deadline)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl Default for ConnectorServices {
    fn default() -> Self {
        Self {
            cancellation: Arc::new(CancellationContext::default()),
            deadline: None,
            limits: ResourceLimits::default(),
            host_context: None,
            secrets: Arc::new(UnavailableSecretResolver),
            resources: Arc::new(UnavailableResourceResolver),
            telemetry: Arc::new(DiscardTelemetry),
            artifacts: Arc::new(UnavailableArtifactStore),
            capabilities: Arc::new(UnavailableCapabilityInvoker),
        }
    }
}

impl ConnectorServices {
    /// Resolves a secret under this invocation's organization policy.
    pub fn resolve_secret(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization.is_empty() {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        self.secrets.resolve_for_organization(organization, handle)
    }

    /// Creates an organization-scoped secret resolver for this invocation.
    pub fn organization_scoped_secrets<'a>(
        &'a self,
        organization: &'a str,
    ) -> Result<OrganizationScopedSecretResolver<'a>, OperatorError> {
        if organization.is_empty() {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        Ok(OrganizationScopedSecretResolver::new(
            organization,
            self.secrets.as_ref(),
        ))
    }

    /// Returns cancellation or deadline errors when this invocation can no longer continue.
    pub fn check_cancelled(&self) -> Result<(), OperatorError> {
        if self.cancellation.is_cancelled() {
            return Err(OperatorError::cancelled());
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(OperatorError::deadline_exceeded());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
/// Input, identity, metadata, and Host services for one operator call.
pub struct Invocation {
    /// Namespaced operator kind to invoke.
    pub operation_kind: String,
    /// Version of the operator's input and output schema.
    pub schema_version: i32,
    /// Workflow execution identifier.
    pub execution_id: String,
    /// Unique identifier for this invocation attempt.
    pub invocation_id: String,
    /// Workflow node identifier that requested the invocation.
    pub node_id: String,
    /// One-based attempt number for this invocation.
    pub attempt: i32,
    /// Retry-stable key for this external effect.
    pub idempotency_key: String,
    /// Whether the invocation must not perform undeclared external effects.
    #[serde(default)]
    pub hermetic: bool,
    /// Opaque, Host-authorized egress policy bytes for this invocation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub egress_policy_json: Vec<u8>,
    /// W3C trace parent propagated from the workflow execution.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub traceparent: String,
    /// W3C trace state propagated from the workflow execution.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tracestate: String,
    /// W3C baggage propagated from the workflow execution.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub baggage: String,
    /// JSON input passed to the operator.
    pub input: Value,
    /// Durable operator state supplied from a prior attempt, if present.
    #[serde(default)]
    pub state: Value,
    /// Additional invocation metadata supplied by the Host.
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
    /// Opaque secret handles allowed for this invocation.
    #[serde(default)]
    pub secret_handles: Vec<String>,
    /// Host resource references available to this invocation.
    #[serde(default)]
    pub resource_refs: Vec<String>,
    /// Non-serialized Host services used to resolve capabilities and resources.
    #[serde(skip)]
    pub services: ConnectorServices,
}

impl Invocation {
    /// Returns the non-empty organization identifier from invocation metadata.
    pub fn organization_id(&self) -> Option<&str> {
        self.metadata
            .get("organizationId")
            .and_then(serde_json::Value::as_str)
            .filter(|organization| !organization.is_empty())
    }

    /// Resolves a secret handle under this invocation's organization policy.
    pub fn resolve_secret(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        let organization = self
            .organization_id()
            .ok_or_else(|| OperatorError::capability_unauthorized("secret handle"))?;
        self.services.resolve_secret(organization, handle)
    }

    /// Creates a resolver restricted to this invocation's organization.
    pub fn organization_scoped_secrets(
        &self,
    ) -> Result<OrganizationScopedSecretResolver<'_>, OperatorError> {
        let organization = self
            .organization_id()
            .ok_or_else(|| OperatorError::capability_unauthorized("secret handle"))?;
        self.services.organization_scoped_secrets(organization)
    }
}

impl Default for Invocation {
    fn default() -> Self {
        Self {
            operation_kind: String::new(),
            schema_version: 1,
            execution_id: String::new(),
            invocation_id: String::new(),
            node_id: String::new(),
            attempt: 1,
            idempotency_key: String::new(),
            hermetic: false,
            egress_policy_json: Vec::new(),
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
            input: Value::Object(Map::<String, Value>::new()),
            state: Value::Object(Map::<String, Value>::new()),
            metadata: BTreeMap::new(),
            secret_handles: Vec::new(),
            resource_refs: Vec::new(),
            services: ConnectorServices::default(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
/// Output and state changes returned by an operator invocation.
pub struct OperatorOutput {
    /// JSON result exposed to the workflow runtime.
    pub output: Value,
    /// Optional patch applied to durable operator state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_patch: Option<Value>,
    /// Optional patch applied to workflow variables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variables_patch: Option<Value>,
    /// Optional suspension request returned by the operator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspension: Option<Value>,
    /// Additional JSON metadata returned with the output.
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}

#[derive(Clone, Error, PartialEq, Serialize, Deserialize)]
#[error("{code}: <redacted>")]
/// Typed operator failure with a stable code, classification, and retry guidance.
pub struct OperatorError {
    /// Stable machine-readable error code.
    pub code: String,
    /// Diagnostic text; its contents are redacted from formatted errors.
    pub message: String,
    /// Retry and failure classification used by the Host.
    pub kind: ConnectorErrorKind,
    /// Optional delay requested before retrying, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_seconds: Option<u64>,
    /// Structured details associated with the error.
    #[serde(default)]
    pub details: BTreeMap<String, Value>,
}

impl Debug for OperatorError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("OperatorError")
            .field("code", &IdentifierOnly::new(&self.code))
            .field("message", &Truncated::<_, 64>::new(&self.message))
            .field(
                "message_bytes",
                &Redacted::with_byte_length(self.message.as_bytes()),
            )
            .field("kind", &self.kind)
            .field("retry_after_seconds", &self.retry_after_seconds)
            .field("details", &Redacted::new(&self.details))
            .finish()
    }
}

impl OperatorError {
    /// Creates an error with terminal classification and no retry delay.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            kind: ConnectorErrorKind::Terminal,
            retry_after_seconds: None,
            details: BTreeMap::new(),
        }
    }

    /// Sets the failure classification for this error.
    pub fn with_kind(mut self, kind: ConnectorErrorKind) -> Self {
        self.kind = kind;
        self
    }

    /// Sets the requested retry delay in seconds.
    pub fn with_retry_after_seconds(mut self, seconds: u64) -> Self {
        self.retry_after_seconds = Some(seconds);
        self
    }

    /// Reports whether the error classification permits an automatic retry.
    pub fn retryable(&self) -> bool {
        self.kind.retryable()
    }

    /// Creates the standard cancellation error for an invocation.
    pub fn cancelled() -> Self {
        Self::new(
            "FLEKTOR.OPERATOR.CANCELLED",
            "operator invocation was cancelled",
        )
        .with_kind(ConnectorErrorKind::Cancelled)
    }

    /// Creates the standard timeout error for an invocation deadline.
    pub fn deadline_exceeded() -> Self {
        Self::new(
            "FLEKTOR.OPERATOR.TIMEOUT",
            "operator invocation exceeded its deadline",
        )
        .with_kind(ConnectorErrorKind::Timeout)
    }

    /// Creates an invocation validation error.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new("FLEKTOR.OPERATOR.INVALID_INVOCATION", message)
            .with_kind(ConnectorErrorKind::Validation)
    }

    /// Creates an error indicating that no provider is bound to a capability.
    pub fn capability_missing(capability: impl Into<String>) -> Self {
        let capability = capability.into();
        Self::new(
            CAPABILITY_MISSING,
            format!("capability `{capability}` is not bound"),
        )
        .with_kind(ConnectorErrorKind::NotFound)
    }

    /// Creates an authorization error for a capability request.
    pub fn capability_unauthorized(capability: impl Into<String>) -> Self {
        let capability = capability.into();
        Self::new(
            CAPABILITY_UNAUTHORIZED,
            format!("capability `{capability}` is not authorized"),
        )
        .with_kind(ConnectorErrorKind::Authorization)
    }

    /// Creates an error for a capability descriptor or schema digest mismatch.
    pub fn capability_schema_incompatible(capability: impl Into<String>) -> Self {
        let capability = capability.into();
        Self::new(
            CAPABILITY_SCHEMA_INCOMPATIBLE,
            format!("capability `{capability}` schema digest does not match the catalog"),
        )
        .with_kind(ConnectorErrorKind::Validation)
    }

    /// Creates an error for a provider that failed while serving a capability.
    pub fn capability_provider_failed(message: impl Into<String>) -> Self {
        Self::new(CAPABILITY_PROVIDER_FAILED, message).with_kind(ConnectorErrorKind::Transient)
    }
}

#[async_trait]
/// Executes connector operator logic for one invocation.
pub trait OperatorHandler: Send + Sync {
    /// Processes an invocation and returns output or a classified operator error.
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError>;
}

pub(super) struct UnavailableHandler;

#[async_trait]
impl OperatorHandler for UnavailableHandler {
    async fn invoke(&self, _invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Err(OperatorError::new(
            "OPERATOR_UNAVAILABLE",
            "the operator has metadata but no executable backend",
        ))
    }
}

struct UnavailableSecretResolver;
impl SecretHandleResolver for UnavailableSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::new(
            "FLEKTOR.SECRET.UNAVAILABLE",
            format!("secret handle `{handle}` is not bound"),
        ))
    }
}

struct UnavailableResourceResolver;
impl ResourceResolver for UnavailableResourceResolver {
    fn resolve(&self, resource: &str) -> Result<Value, OperatorError> {
        Err(OperatorError::new(
            "FLEKTOR.RESOURCE.UNAVAILABLE",
            format!("resource `{resource}` is not bound"),
        ))
    }
}

struct DiscardTelemetry;
impl TelemetrySink for DiscardTelemetry {
    fn emit(&self, _name: &str, _fields: &Map<String, Value>) {}
}

struct UnavailableArtifactStore;
#[async_trait]
impl StreamingArtifactStore for UnavailableArtifactStore {
    async fn begin_upload(
        &self,
        _media_type: Option<String>,
        _size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        Err(OperatorError::new(
            "FLEKTOR.PAYLOAD.UNSUPPORTED",
            "artifact storage is not bound",
        ))
    }

    async fn write_part(
        &self,
        _session: &UploadSession,
        _chunk: &[u8],
    ) -> Result<(), OperatorError> {
        Err(OperatorError::new(
            "FLEKTOR.PAYLOAD.UNSUPPORTED",
            "artifact storage is not bound",
        ))
    }

    async fn finish_upload(
        &self,
        _session: &UploadSession,
        _expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        Err(OperatorError::new(
            "FLEKTOR.PAYLOAD.UNSUPPORTED",
            "artifact storage is not bound",
        ))
    }

    async fn abort_upload(&self, _session: &UploadSession) -> Result<(), OperatorError> {
        Ok(())
    }

    async fn open_read(&self, reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        Err(OperatorError::new(
            "FLEKTOR.PAYLOAD.UNSUPPORTED",
            format!("artifact `{reference}` is not bound"),
        ))
    }
}

struct UnavailableCapabilityInvoker;
#[async_trait]
impl CapabilityInvoker for UnavailableCapabilityInvoker {
    async fn invoke(&self, capability: &str, _input: Value) -> Result<Value, OperatorError> {
        Err(OperatorError::capability_missing(capability))
    }
}

#[cfg(test)]
#[path = "invocation_tests.rs"]
mod tests;

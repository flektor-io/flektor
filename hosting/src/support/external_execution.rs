//! Shared safety primitives for Host operations that launch work outside the process.
//!
//! These contracts provide stable invocation identity, flow-control leases, and redacted errors
//! for external-I/O providers. The Host acquires and releases capacity around each provider call;
//! connector-owned runners handle provider-specific launch, reconciliation, and cancellation.

use std::error::Error as ErrorError;
use std::fmt::{self, Debug, Display, Formatter};
use std::sync::Arc;

use async_trait::async_trait;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{
    ExecutionStore, ExternalExecutionJournalClaim, ExternalExecutionJournalClaimOutcome,
    ExternalExecutionJournalPort, ExternalExecutionJournalRequest, ExternalExecutionLease,
    ExternalExecutionReservationError, ExternalExecutionReservationPort,
    ExternalExecutionReservationRequest, FlowControlAdmission, FlowControlAdmissionRequest,
    FlowControlDirective, FlowControlLease, FlowControlStorePort,
};
use flektor_contracts::telemetry::Metrics;
use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
use serde_json::json;
use sha2::{Digest, Sha256};

const MAX_RESOURCE_SCOPE_BYTES: usize = 128;
const MAX_INVOCATION_ID_BYTES: usize = 256;

/// Identifies one provider invocation without exposing its identifiers in diagnostics.
#[derive(Clone, PartialEq, Eq)]
pub struct InvocationIdentity {
    execution: ExecutionRef,
    invocation_id: String,
    connector: ExternalConnector,
}

impl InvocationIdentity {
    /// Creates a validated identity from transport-neutral invocation identifiers.
    pub fn from_parts(
        execution_id: impl Into<String>,
        run_id: impl Into<String>,
        invocation_id: impl Into<String>,
        connector: ExternalConnector,
    ) -> Result<Self, ExternalError> {
        let execution = ExecutionRef::new(execution_id.into(), run_id.into())
            .map_err(|_| ExternalError::new(ExternalErrorKind::PolicyDenied))?;
        Self::new(execution, invocation_id, connector)
    }

    /// Creates a validated identity from the current durable execution and invocation.
    pub fn new(
        execution: ExecutionRef,
        invocation_id: impl Into<String>,
        connector: ExternalConnector,
    ) -> Result<Self, ExternalError> {
        let invocation_id = invocation_id.into();
        if execution.validate().is_err()
            || invocation_id.trim().is_empty()
            || invocation_id.len() > MAX_INVOCATION_ID_BYTES
            || invocation_id.chars().any(char::is_control)
        {
            return Err(ExternalError::new(ExternalErrorKind::PolicyDenied));
        }
        Ok(Self {
            execution,
            invocation_id,
            connector,
        })
    }

    /// Returns the stable, opaque name used to reconcile remote work across retries.
    #[must_use]
    pub fn remote_resource_name(&self) -> RemoteResourceName {
        let canonical = self.execution.canonical();
        let material = format!(
            "external-execution:v1\0{}\0{}\0{}",
            self.connector.as_str(),
            canonical.len(),
            canonical
        );
        let material = format!("{material}\0{}", self.invocation_id);
        let digest = Sha256::digest(material.as_bytes());
        RemoteResourceName(format!(
            "flektor-{}",
            RemoteResourceName::base32(&digest[..10])
        ))
    }

    fn execution(&self) -> &ExecutionRef {
        &self.execution
    }
}

impl Debug for InvocationIdentity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InvocationIdentity")
            .field("connector", &self.connector)
            .field("remote_resource_name", &self.remote_resource_name())
            .finish()
    }
}

/// A bounded connector identity used for metric labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalConnector {
    Python,
    Shell,
    Docker,
    Kubernetes,
    Ssh,
}

impl ExternalConnector {
    /// Returns the stable, low-cardinality connector label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Python => "python",
            Self::Shell => "shell",
            Self::Docker => "docker",
            Self::Kubernetes => "kubernetes",
            Self::Ssh => "ssh",
        }
    }
}

/// An opaque deterministic remote resource name derived from an invocation identity.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct RemoteResourceName(String);

impl RemoteResourceName {
    /// Returns the provider-safe name without the source execution identifiers.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn base32(bytes: &[u8]) -> String {
        const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";

        let mut encoded = String::with_capacity(bytes.len().saturating_mul(8).div_ceil(5));
        let mut accumulator = 0_u16;
        let mut bits = 0_u8;
        for byte in bytes {
            accumulator = (accumulator << 8) | u16::from(*byte);
            bits += 8;
            while bits >= 5 {
                bits -= 5;
                encoded.push(char::from(
                    ALPHABET[usize::from((accumulator >> bits) & 0x1f)],
                ));
            }
        }
        if bits > 0 {
            encoded.push(char::from(
                ALPHABET[usize::from((accumulator << (5 - bits)) & 0x1f)],
            ));
        }
        encoded
    }
}

impl Debug for RemoteResourceName {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("RemoteResourceName")
            .field(&self.0)
            .finish()
    }
}

impl Display for RemoteResourceName {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Limits applied before one external invocation starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalLimits {
    resource_scope: String,
    max_concurrent: u32,
}

impl ExternalLimits {
    /// Creates a validated resource scope and concurrency limit.
    pub fn new(
        resource_scope: impl Into<String>,
        max_concurrent: u32,
    ) -> Result<Self, ExternalError> {
        let resource_scope = resource_scope.into();
        if resource_scope.trim().is_empty()
            || resource_scope.len() > MAX_RESOURCE_SCOPE_BYTES
            || !resource_scope
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:".contains(&byte))
            || max_concurrent == 0
        {
            return Err(ExternalError::new(ExternalErrorKind::PolicyDenied));
        }
        Ok(Self {
            resource_scope,
            max_concurrent,
        })
    }
}

/// A flow-control lease held until the external invocation has a known outcome.
#[must_use = "an acquired external reservation must be released explicitly"]
pub struct ResourceReservation {
    lease: FlowControlLease,
    connector: ExternalConnector,
}

impl ResourceReservation {
    /// Acquires flow-control capacity before a provider can launch external work.
    pub async fn acquire(
        flow_control: &dyn FlowControlStorePort,
        context: &NodeContext,
        identity: &InvocationIdentity,
        limits: &ExternalLimits,
    ) -> Result<Self, ExternalExecutionError> {
        if &context.execution.execution != identity.execution() {
            return Err(ExternalError::new(ExternalErrorKind::PolicyDenied).into());
        }
        let request = FlowControlAdmissionRequest {
            namespace: context.execution.namespace.clone(),
            environment: context.execution.environment.clone(),
            workflow_id: context.execution.workflow_id.clone(),
            directive: FlowControlDirective::Concurrency {
                limit: limits.max_concurrent,
                scope: "external_invocation".into(),
            },
            key: Some(limits.resource_scope.clone()),
            execution: identity.execution().clone(),
            now: context.now(),
            payload: None,
            idempotency_key: Some(identity.remote_resource_name().to_string()),
        };
        match flow_control.admit(context, request).await {
            Ok(FlowControlAdmission::Granted { lease, .. }) => {
                Metrics::external_reservation_acquired(identity.connector.as_str());
                #[cfg(feature = "host")]
                tracing::info!(
                    event = "external_reservation_acquired",
                    connector = identity.connector.as_str(),
                    "external execution reservation acquired"
                );
                Ok(Self {
                    lease,
                    connector: identity.connector,
                })
            }
            Ok(
                FlowControlAdmission::Rejected { .. }
                | FlowControlAdmission::Skipped
                | FlowControlAdmission::Deferred { .. },
            ) => Err(ExternalError::new(ExternalErrorKind::LimitExceeded).into()),
            Err(_) => Err(ExternalExecutionError::ReservationUnavailable),
        }
    }

    /// Releases this invocation's exact flow-control lease.
    pub async fn release(
        self,
        flow_control: &dyn FlowControlStorePort,
        context: &NodeContext,
    ) -> Result<(), ExternalExecutionError> {
        match flow_control.release(context, self.lease).await {
            Ok(()) => {
                Metrics::external_reservation_released(self.connector.as_str());
                #[cfg(feature = "host")]
                tracing::info!(
                    event = "external_reservation_released",
                    connector = self.connector.as_str(),
                    "external execution reservation released"
                );
                Ok(())
            }
            Err(_) => {
                #[cfg(feature = "host")]
                tracing::warn!(
                    event = "external_reservation_release_failed",
                    connector = self.connector.as_str(),
                    "external execution reservation release failed"
                );
                Err(ExternalExecutionError::ReservationUnavailable)
            }
        }
    }
}

pub struct FlowControlExternalExecutionReservationPort {
    flow_control: Arc<dyn FlowControlStorePort>,
}

impl FlowControlExternalExecutionReservationPort {
    pub fn new(flow_control: Arc<dyn FlowControlStorePort>) -> Arc<Self> {
        Arc::new(Self { flow_control })
    }
}

#[async_trait]
impl ExternalExecutionReservationPort for FlowControlExternalExecutionReservationPort {
    async fn acquire(
        &self,
        context: &NodeContext,
        request: ExternalExecutionReservationRequest,
    ) -> Result<Box<dyn ExternalExecutionLease>, ExternalExecutionReservationError> {
        let connector = match request.connector.as_str() {
            "python" => ExternalConnector::Python,
            "shell" => ExternalConnector::Shell,
            "docker" => ExternalConnector::Docker,
            "kubernetes" => ExternalConnector::Kubernetes,
            "ssh" => ExternalConnector::Ssh,
            _ => return Err(ExternalExecutionReservationError::PolicyDenied),
        };
        let identity = InvocationIdentity::new(
            context.execution.execution.clone(),
            request.invocation_id,
            connector,
        )
        .map_err(|_| ExternalExecutionReservationError::PolicyDenied)?;
        let limits = ExternalLimits::new(request.resource_scope, request.max_concurrent)
            .map_err(|_| ExternalExecutionReservationError::PolicyDenied)?;
        let reservation =
            ResourceReservation::acquire(self.flow_control.as_ref(), context, &identity, &limits)
                .await
                .map_err(|error| Self::map_error(&error))?;
        Ok(Box::new(FlowControlExternalExecutionLease {
            reservation,
            flow_control: Arc::clone(&self.flow_control),
            context: context.clone(),
        }))
    }
}

pub struct ExecutionStoreExternalExecutionJournalPort {
    store: Arc<dyn ExecutionStore>,
}

impl ExecutionStoreExternalExecutionJournalPort {
    pub fn new(store: Arc<dyn ExecutionStore>) -> Arc<Self> {
        Arc::new(Self { store })
    }
}

#[async_trait]
impl ExternalExecutionJournalPort for ExecutionStoreExternalExecutionJournalPort {
    async fn claim(
        &self,
        context: &NodeContext,
        request: ExternalExecutionJournalRequest,
    ) -> Result<ExternalExecutionJournalClaimOutcome, CoreError> {
        self.store.claim_external_execution(context, request).await
    }

    async fn complete(
        &self,
        context: &NodeContext,
        claim: &ExternalExecutionJournalClaim,
        receipt: &[u8],
    ) -> Result<(), CoreError> {
        self.store
            .complete_external_execution(context, claim, receipt)
            .await
    }

    async fn release(
        &self,
        context: &NodeContext,
        claim: &ExternalExecutionJournalClaim,
    ) -> Result<(), CoreError> {
        self.store
            .release_external_execution_claim(context, claim)
            .await
    }
}

impl FlowControlExternalExecutionReservationPort {
    fn map_error(error: &ExternalExecutionError) -> ExternalExecutionReservationError {
        match error.operator_error().code.as_str() {
            "EXTERNAL_LIMIT_EXCEEDED" => ExternalExecutionReservationError::LimitExceeded,
            "EXTERNAL_POLICY_DENIED" => ExternalExecutionReservationError::PolicyDenied,
            _ => ExternalExecutionReservationError::Unavailable,
        }
    }
}

struct FlowControlExternalExecutionLease {
    reservation: ResourceReservation,
    flow_control: Arc<dyn FlowControlStorePort>,
    context: NodeContext,
}

#[async_trait]
impl ExternalExecutionLease for FlowControlExternalExecutionLease {
    async fn release(self: Box<Self>) -> Result<(), ExternalExecutionReservationError> {
        let Self {
            reservation,
            flow_control,
            context,
        } = *self;
        reservation
            .release(flow_control.as_ref(), &context)
            .await
            .map_err(|error| FlowControlExternalExecutionReservationPort::map_error(&error))
    }

    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), ExternalExecutionReservationError> {
        Metrics::external_outcome_uncertain(self.reservation.connector.as_str());
        #[cfg(feature = "host")]
        tracing::warn!(
            event = "external_execution_outcome_uncertain",
            connector = self.reservation.connector.as_str(),
            "external execution outcome is uncertain"
        );
        Ok(())
    }
}

/// Stable error classes for external providers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalErrorKind {
    PolicyDenied,
    AuthenticationFailed,
    HostKeyMismatch,
    SpawnFailed,
    Timeout,
    LimitExceeded,
    Cancelled,
    RemoteFailed,
    OutcomeUncertain,
    CapabilityUnavailable,
    ReservationUnavailable,
}

impl ExternalErrorKind {
    /// Returns the versioned error code for this provider failure.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::PolicyDenied => "EXTERNAL_POLICY_DENIED",
            Self::AuthenticationFailed => "EXTERNAL_AUTH_FAILED",
            Self::HostKeyMismatch => "EXTERNAL_HOST_KEY_MISMATCH",
            Self::SpawnFailed => "EXTERNAL_SPAWN_FAILED",
            Self::Timeout => "EXTERNAL_TIMEOUT",
            Self::LimitExceeded => "EXTERNAL_LIMIT_EXCEEDED",
            Self::Cancelled => "EXTERNAL_CANCELLED",
            Self::RemoteFailed => "EXTERNAL_REMOTE_FAILED",
            Self::OutcomeUncertain => "EXTERNAL_OUTCOME_UNCERTAIN",
            Self::CapabilityUnavailable => "EXTERNAL_CAPABILITY_UNAVAILABLE",
            Self::ReservationUnavailable => "EXTERNAL_RESERVATION_UNAVAILABLE",
        }
    }

    const fn connector_kind(self) -> ConnectorErrorKind {
        match self {
            Self::PolicyDenied => ConnectorErrorKind::Policy,
            Self::AuthenticationFailed => ConnectorErrorKind::Authentication,
            Self::HostKeyMismatch => ConnectorErrorKind::Integrity,
            Self::SpawnFailed | Self::OutcomeUncertain => ConnectorErrorKind::Transient,
            Self::Timeout => ConnectorErrorKind::Timeout,
            Self::LimitExceeded => ConnectorErrorKind::RateLimited,
            Self::Cancelled => ConnectorErrorKind::Cancelled,
            Self::RemoteFailed => ConnectorErrorKind::Terminal,
            Self::CapabilityUnavailable => ConnectorErrorKind::NotFound,
            Self::ReservationUnavailable => ConnectorErrorKind::Transient,
        }
    }

    const fn cause(self) -> &'static str {
        match self {
            Self::PolicyDenied => "the target or egress policy rejected the external operation",
            Self::AuthenticationFailed => "the configured external target rejected authorization",
            Self::HostKeyMismatch => "the remote host key did not match the pinned identity",
            Self::SpawnFailed => "the external process or remote resource could not be started",
            Self::Timeout => "the external operation exceeded its configured deadline",
            Self::LimitExceeded => "the external resource reservation limit was reached",
            Self::Cancelled => "the external operation was stopped after confirmed cancellation",
            Self::RemoteFailed => "the remote operation returned a terminal failure",
            Self::OutcomeUncertain => "the external operation may still have an unresolved effect",
            Self::CapabilityUnavailable => "the required Host capability is unavailable",
            Self::ReservationUnavailable => {
                "the Host could not persist or release the external resource reservation"
            }
        }
    }

    const fn recommended_action(self) -> &'static str {
        match self {
            Self::PolicyDenied => {
                "Review the allowed target, filesystem boundary, and egress policy before retrying."
            }
            Self::AuthenticationFailed => {
                "Restore the authorized daemon, cluster, or host binding before retrying."
            }
            Self::HostKeyMismatch => {
                "Verify the configured host fingerprint through a trusted channel before retrying."
            }
            Self::SpawnFailed => {
                "Inspect the configured executable or remote service availability before retrying with the same invocation identity."
            }
            Self::Timeout => {
                "Review the configured deadline and reconcile the remote resource before retrying with the same invocation identity."
            }
            Self::LimitExceeded => {
                "Retry with the same invocation identity after reserved capacity becomes available."
            }
            Self::Cancelled => {
                "Start a new invocation only when the caller intends to run the external operation again."
            }
            Self::RemoteFailed => {
                "Inspect the remote operation status and correct its execution configuration before retrying."
            }
            Self::OutcomeUncertain => {
                "Reconcile the remote resource using the supplied identity before deciding whether to retry."
            }
            Self::CapabilityUnavailable => {
                "Restore or enable the required Host capability before retrying."
            }
            Self::ReservationUnavailable => {
                "Restore the configured flow-control store and retry with the same invocation identity."
            }
        }
    }
}

/// A redacted external execution error with stable code and structured cause/action details.
#[derive(Clone, PartialEq, Eq)]
pub struct ExternalError {
    kind: ExternalErrorKind,
    reconciliation_identity: Option<RemoteResourceName>,
}

impl ExternalError {
    /// Creates an error without retaining provider text or user payloads.
    #[must_use]
    pub const fn new(kind: ExternalErrorKind) -> Self {
        Self {
            kind,
            reconciliation_identity: None,
        }
    }

    /// Creates an uncertain result tied to the deterministic remote resource name.
    #[must_use]
    pub fn outcome_uncertain(identity: &InvocationIdentity) -> Self {
        Self {
            kind: ExternalErrorKind::OutcomeUncertain,
            reconciliation_identity: Some(identity.remote_resource_name()),
        }
    }

    /// Converts this failure to the connector boundary without forwarding user data.
    #[must_use]
    pub fn operator_error(&self) -> OperatorError {
        let mut error = OperatorError::new(self.kind.code(), self.kind.cause())
            .with_kind(self.kind.connector_kind());
        error
            .details
            .insert("cause".into(), json!(self.kind.cause()));
        error.details.insert(
            "recommendedAction".into(),
            json!(self.kind.recommended_action()),
        );
        if let Some(identity) = &self.reconciliation_identity {
            error
                .details
                .insert("reconciliationIdentity".into(), json!(identity.as_str()));
        }
        error
    }
}

impl Debug for ExternalError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExternalError")
            .field("code", &self.kind.code())
            .field("reconciliation_identity", &self.reconciliation_identity)
            .finish()
    }
}

impl Display for ExternalError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.kind.code())
    }
}

impl ErrorError for ExternalError {}

/// Error raised while acquiring or releasing external execution capacity.
pub enum ExternalExecutionError {
    External(ExternalError),
    ReservationUnavailable,
}

impl ExternalExecutionError {
    /// Converts this result to the connector boundary with a stable, redacted message.
    #[must_use]
    pub fn operator_error(&self) -> OperatorError {
        match self {
            Self::External(error) => error.operator_error(),
            Self::ReservationUnavailable => {
                ExternalError::new(ExternalErrorKind::ReservationUnavailable).operator_error()
            }
        }
    }
}

impl From<ExternalError> for ExternalExecutionError {
    fn from(error: ExternalError) -> Self {
        Self::External(error)
    }
}

impl Debug for ExternalExecutionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::External(error) => formatter.debug_tuple("External").field(error).finish(),
            Self::ReservationUnavailable => formatter.write_str("ReservationUnavailable"),
        }
    }
}

impl Display for ExternalExecutionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::External(error) => Display::fmt(error, formatter),
            Self::ReservationUnavailable => {
                formatter.write_str("external reservation storage is unavailable")
            }
        }
    }
}

impl ErrorError for ExternalExecutionError {}

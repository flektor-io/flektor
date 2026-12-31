use serde::de::DeserializeOwned as DeDeserializeOwned;
use serde::de::Error as DeError;
use serde::ser::Error as SerError;
#[cfg(feature = "protocol")]
use std::collections::BTreeMap;
use std::error::Error as ErrorError;
use std::fmt::Display as FmtDisplay;
#[cfg(feature = "protocol")]
use std::fmt::{self, Formatter};
#[cfg(feature = "protocol")]
use std::io::{Error as IoError, ErrorKind as IoErrorKind};
#[cfg(feature = "protocol")]
use std::iter::successors;
#[cfg(feature = "protocol")]
use std::panic::{RefUnwindSafe, UnwindSafe};
#[cfg(feature = "protocol")]
use std::sync::Arc;
#[cfg(feature = "protocol")]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "protocol")]
use std::time::Duration;

#[cfg(feature = "runtime")]
use axum::Router;
#[cfg(feature = "runtime")]
use axum::body::Body as AxumBody;
#[cfg(feature = "runtime")]
use axum::http::Request as HttpRequest;
#[cfg(feature = "protocol")]
use base64::{Engine as _, engine::general_purpose::STANDARD};
#[cfg(feature = "protocol")]
use futures::{Stream, stream};
#[cfg(feature = "protocol")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "protocol")]
use serde_json::{Map, Value, json};
#[cfg(feature = "protocol")]
use thiserror::Error;
#[cfg(feature = "protocol")]
use tokio::time::sleep as TimeSleep;
#[cfg(feature = "runtime")]
use tower::ServiceExt;
#[cfg(feature = "protocol")]
use url::Url;
#[cfg(feature = "protocol")]
use uuid::Uuid;

#[cfg(feature = "protocol")]
use crate::WorkflowRef;
#[cfg(feature = "protocol")]
use crate::authoring::Workflow;
#[cfg(feature = "protocol")]
use crate::host::{
    AdapterDeclaration, AdapterRef, CacheCapacityOptions, CapacityProfile, CasRetryOptions,
    ConnectorBindingConfig, HostAdapterSections, HostAuditOptions, HostCompositionError,
    HostConfigError, HostDurabilityOptions, HostExecutionOptions, HostQueueOptions,
    HostWorkerOptions, LimitSet, ListenerOptions as HostListenerOptions, ObservabilityOptions,
    OperatorBinding, PortBridgeProtocol, RetentionPolicy, SecurityOptions as HostSecurityOptions,
    WorkerBindingConfig,
};
#[cfg(feature = "protocol")]
use crate::plugins::api::ConnectorProfile;
#[cfg(feature = "protocol")]
use crate::runtime::{RegistryEviction, RuntimeConfig, WorkflowRegistryLimits};
#[cfg(feature = "protocol")]
use flektor_contracts::domain::error;
#[cfg(feature = "protocol")]
use flektor_contracts::domain::error::{
    CoreError, ERROR_CONTRACT_VERSION, ErrorOrigin, ErrorPhase, FlektorError as ErrorEnvelope,
};
#[cfg(feature = "protocol")]
use flektor_contracts::domain::runtime::RuntimeConfigRejection;
#[cfg(feature = "protocol")]
use flektor_contracts::domain::state::FeatureDecisionSnapshot;
#[cfg(feature = "protocol")]
use flektor_contracts::domain::utils::{Version, redact_text};
#[cfg(all(feature = "protocol", feature = "egress"))]
#[cfg_attr(docsrs, doc(cfg(all(feature = "protocol", feature = "egress"))))]
pub use flektor_contracts::ports::TenantEgressPolicySnapshot;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use flektor_contracts::ports::{TenantOperatorAllowSet, TenantOperatorGrant};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use flektor_contracts::ports::{TenantQuotaConsumption, TenantQuotaUsage, TenantUsageWindow};
#[cfg(feature = "protocol")]
use flektor_contracts::ports::{
    TenantQuotaLimits, VisibilityCount, VisibilityFilter, VisibilityQuery, VisibilityQueryPage,
};
#[cfg(test)]
#[cfg(feature = "protocol")]
use flektor_contracts::tls;
#[cfg(feature = "protocol")]
use flektor_runtime::internal::CloseTimeout;
#[cfg(feature = "protocol")]
use flektor_runtime::operational_limits::{ServerLimitsConfig, SessionLimitsConfig};
#[cfg(feature = "protocol")]
use waits::{ResultKind, TerminalResultTask, WaitRegistry};

#[cfg(feature = "protocol")]
mod protobuf_integer {
    use std::collections::BTreeMap;

    use serde::Deserialize;
    use serde::de::{self, Deserializer};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum JsonInteger {
        Signed(i64),
        Unsigned(u64),
        Text(String),
    }

    impl JsonInteger {
        fn into_i64(self) -> Result<i64, String> {
            match self {
                Self::Signed(value) => Ok(value),
                Self::Unsigned(value) => {
                    i64::try_from(value).map_err(|_| "integer is outside the i64 range".into())
                }
                Self::Text(value) => value
                    .parse()
                    .map_err(|_| "integer string is outside the i64 range".into()),
            }
        }

        fn into_u64(self) -> Result<u64, String> {
            match self {
                Self::Signed(value) => {
                    u64::try_from(value).map_err(|_| "integer is outside the u64 range".into())
                }
                Self::Unsigned(value) => Ok(value),
                Self::Text(value) => value
                    .parse()
                    .map_err(|_| "integer string is outside the u64 range".into()),
            }
        }
    }

    pub(super) fn deserialize_u64_map<'de, D>(
        deserializer: D,
    ) -> Result<BTreeMap<String, u64>, D::Error>
    where
        D: Deserializer<'de>,
    {
        BTreeMap::<String, JsonInteger>::deserialize(deserializer)?
            .into_iter()
            .map(|(key, value)| {
                value
                    .into_u64()
                    .map(|value| (key, value))
                    .map_err(de::Error::custom)
            })
            .collect()
    }

    pub(super) fn deserialize_i64<'de, D>(deserializer: D) -> Result<i64, D::Error>
    where
        D: Deserializer<'de>,
    {
        JsonInteger::deserialize(deserializer)?
            .into_i64()
            .map_err(de::Error::custom)
    }

    pub(super) fn deserialize_u64<'de, D>(deserializer: D) -> Result<u64, D::Error>
    where
        D: Deserializer<'de>,
    {
        JsonInteger::deserialize(deserializer)?
            .into_u64()
            .map_err(de::Error::custom)
    }
}

#[cfg(feature = "protocol")]
mod admin;
#[cfg(feature = "protocol")]
mod archive;
#[cfg(feature = "protocol")]
mod artifacts;
#[cfg(feature = "runtime")]
mod builder;
#[cfg(feature = "protocol")]
#[path = "execution_status.generated.rs"]
mod execution_status;
#[cfg(feature = "protocol")]
mod families;
#[cfg(feature = "protocol")]
mod handle;
#[cfg(feature = "protocol")]
mod host_status;
#[cfg(feature = "protocol")]
mod messages;
#[cfg(feature = "protocol")]
mod migrations;
#[cfg(feature = "protocol")]
mod node_test;
#[cfg(feature = "protocol")]
mod options;
#[cfg(feature = "protocol")]
mod response_limits;
#[cfg(feature = "protocol")]
mod schedules;
#[cfg(feature = "protocol")]
mod session;
#[cfg(feature = "protocol")]
mod types;
#[cfg(feature = "protocol")]
mod visibility_wire;

pub use flektor_contracts::domain::state::HumanTaskView;
#[cfg(feature = "protocol")]
mod waits;
#[cfg(feature = "protocol")]
mod worker;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use admin::{
    DeploymentBuildPage, HostAdminClient, HostAdminClientOptions, QuarantinePage,
    QuarantinedIngressSummary, TenantUsageSnapshot, WorkerPage, WorkerSummary, WorkflowVersionPage,
    WorkflowVersionStatus, WorkflowVersionSummary,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use archive::{
    ArchiveExport, ArchiveOperations, ArchivePage, ArchivePolicy, ArchivePolicySettings,
    ArchiveQuery, ArchivedExecutionInfo, ArchivedHistory,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use artifacts::Artifacts;
#[cfg(feature = "runtime")]
#[cfg_attr(docsrs, doc(cfg(feature = "runtime")))]
pub use builder::{FlektorBuilder, Isolation, SessionTransport};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use execution_status::ExecutionStatus;
pub use families::{
    Activations, BatchOperations, Diagnostics, Events, Executions, Plugins, PromiseOperations,
    Workflows,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use flektor_contracts::domain::runtime::{
    OffboardingArchivePolicy, OffboardingRunningPolicy, TenantOffboardingCounts,
    TenantOffboardingPreview, TenantOffboardingReceipt, TenantOffboardingStage,
    TenantOffboardingStageReceipt,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use host_status::{
    HostAdmission, HostClusterStatus, HostConfigStatus, HostDrainOutcomeStatus, HostLifecycle,
    HostMembershipStatus, HostPackageStatus, HostPackageUsage, HostPanicStrategy,
    HostPluginPackageIdentity, HostPluginPackageStatus, HostPluginState, HostProfileIdentity,
    HostReadinessStatus, HostRegistryStatus, HostRetainedPayloadStatus, HostScheduleStatus,
    HostStatus, HostStatusObservation, HostStatusWithCluster, HostStatusWithExecutionAudit,
    HostStatusWithRuntimeSafety, HostWorkerStatus, HostWorkflowTag, HostWorkflowUsage,
    MembershipState, PackageState, WorkerLifecycle,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use messages::{
    ApplyBatchRequest, BatchAction, BatchCommandReceipt, BatchControlAction, BatchControlRequest,
    BatchItem, BatchItemOutcome, BatchPage, BatchPreview, BatchReceipt, BatchSelector, BatchState,
    BatchTimeRange, BatchWarning, GetBatchRequest, MessageOptions, PreviewBatchRequest,
    PromiseError, PromiseReceipt, PromiseRef, PromiseStatus, PromiseView, QueryConsistency,
    QueryOptions, QueryResult, SignalReceipt, UpdateReceipt, UpdateResult, UpdateState,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use migrations::{
    MigrationActivationSummary, MigrationApplyOptions, MigrationBlocker, MigrationPlan,
    MigrationPlanStep, MigrationReceipt, MigrationVersionDigest, MigrationWaitSummary, Migrations,
};
#[cfg(feature = "protocol")]
use node_test::{is_terminal_status, require_terminal_status};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use options::{StartOptions, WorkflowTarget};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use response_limits::ResponseLimits;
#[cfg(feature = "protocol")]
use response_limits::{BodyRead, BoundedBody};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use schedules::{
    ScheduleBackfill, ScheduleDefinition, ScheduleExpression, ScheduleOccurrenceOutcome,
    ScheduleOccurrenceResult, ScheduleOccurrenceSkipCode, ScheduleOccurrenceSkipReason,
    ScheduleOccurrencesReceipt, ScheduleOverlap, SchedulePage, ScheduleRecord, ScheduleSpec,
    ScheduleStatus, ScheduleTarget, ScheduleWriteReceipt, Schedules,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use session::{Flektor, ScopedFlektor};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use types::*;
#[cfg(feature = "protocol")]
const MAX_EVENT_FRAME_BYTES: usize = 1024 * 1024;

#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Provider that supplies a fresh bearer token for each SDK request.
pub type FlektorConnectionTokenProvider =
    Arc<dyn Fn() -> String + Send + Sync + UnwindSafe + RefUnwindSafe + 'static>;

#[cfg(feature = "protocol")]
#[derive(Clone)]
#[non_exhaustive]
/// Endpoint, credential, timeout, and product scope for a Flektor client connection.
pub struct FlektorConnection {
    /// HTTP endpoint used for Flektor requests.
    pub endpoint: String,
    /// Optional bearer token used to authenticate requests.
    pub token: Option<String>,
    /// Optional per-request timeout.
    pub timeout: Option<Duration>,
    /// Organization, project, and environment used by the client.
    pub scope: Scope,
}

#[cfg(feature = "protocol")]
impl fmt::Debug for FlektorConnection {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FlektorConnection")
            .field("endpoint", &self.endpoint)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("timeout", &self.timeout)
            .field("scope", &self.scope)
            .finish()
    }
}

#[cfg(feature = "protocol")]
impl PartialEq for FlektorConnection {
    fn eq(&self, other: &Self) -> bool {
        self.endpoint == other.endpoint
            && self.token == other.token
            && self.timeout == other.timeout
            && self.scope == other.scope
    }
}

#[cfg(feature = "protocol")]
impl Eq for FlektorConnection {}

#[cfg(feature = "protocol")]
impl FlektorConnection {
    /// Creates a connection after validating its endpoint and scope.
    pub fn new(endpoint: impl Into<String>, scope: Scope) -> Result<Self, FlektorConnectionError> {
        let endpoint = endpoint.into();
        validate_endpoint(&endpoint)?;
        let connection = Self {
            endpoint,
            token: None,
            timeout: None,
            scope,
        };
        connection.validate()?;
        Ok(connection)
    }

    /// Sets the bearer token used by the connection.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Replaces the product scope used by the connection.
    pub fn with_scope(mut self, scope: Scope) -> Self {
        self.scope = scope;
        self
    }

    /// Sets a positive request timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Result<Self, FlektorConnectionError> {
        if timeout.is_zero() {
            return Err(FlektorConnectionError::InvalidTimeout);
        }
        self.timeout = Some(timeout);
        Ok(self)
    }

    /// Validates the endpoint, product scope, and optional timeout.
    pub fn validate(&self) -> Result<(), FlektorConnectionError> {
        validate_endpoint(&self.endpoint)?;
        if !self.scope.is_valid() {
            return Err(FlektorConnectionError::InvalidScope);
        }
        if self.timeout.is_some_and(|timeout| timeout.is_zero()) {
            return Err(FlektorConnectionError::InvalidTimeout);
        }
        Ok(())
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[non_exhaustive]
/// Invalid endpoint, scope, or timeout supplied to a connection.
pub enum FlektorConnectionError {
    #[error("Flektor endpoint must not be empty")]
    /// The endpoint string is empty.
    EmptyEndpoint,
    #[error("Flektor endpoint must use http or https")]
    /// The endpoint is not a valid HTTP or HTTPS URL.
    InvalidEndpoint,
    #[error("Flektor connection timeout must be positive")]
    /// The configured timeout is zero.
    InvalidTimeout,
    #[error("Flektor scope must include a valid organization, project, and environment")]
    /// The product scope is incomplete or invalid.
    InvalidScope,
}

#[cfg(feature = "protocol")]
#[derive(Error)]
#[non_exhaustive]
#[error("Flektor request failed")]
/// Opaque transport failure; its display and debug output do not expose request details.
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub struct FlektorTransportError {
    source: Box<dyn ErrorError + Send + Sync + 'static>,
}

#[cfg(feature = "protocol")]
impl FlektorTransportError {
    fn from_reqwest(source: reqwest::Error) -> Self {
        Self {
            source: Box::new(source),
        }
    }
}

#[cfg(feature = "protocol")]
impl fmt::Debug for FlektorTransportError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FlektorTransportError")
            .field("source", &"<redacted>")
            .finish()
    }
}

#[cfg(feature = "protocol")]
#[derive(Debug, Error)]
#[non_exhaustive]
/// Transport, Host, decoding, and structured API failures from a Flektor operation.
#[allow(missing_docs)]
pub enum FlektorError {
    #[error(fmt = Self::fmt_structured)]
    Structured {
        error: Box<error::FlektorError>,
        transport_status: Option<u16>,
    },
    #[error(fmt = Self::fmt_host)]
    Host(String),
    #[error(transparent)]
    Composition(#[from] HostCompositionError),
    #[error(transparent)]
    Transport(#[from] FlektorTransportError),
    #[error("Flektor request failed")]
    ContextualTransport {
        source: FlektorTransportError,
        error: Box<error::FlektorError>,
    },
    #[error("Flektor response could not be decoded")]
    Json(#[from] serde_json::Error),
    #[error("Flektor response could not be decoded")]
    ContextualJson {
        #[source]
        source: serde_json::Error,
        error: Box<error::FlektorError>,
    },
    #[error("Flektor request returned HTTP {status}")]
    HttpStatus { status: u16, body: String },
    #[error("Flektor response omitted the expected {0}")]
    MissingResponse(&'static str),
    #[error(fmt = Self::fmt_invalid_definition)]
    InvalidWorkflowDefinition(String),
}

#[cfg(feature = "protocol")]
impl From<error::FlektorError> for FlektorError {
    fn from(error: error::FlektorError) -> Self {
        Self::Structured {
            error: Box::new(error),
            transport_status: None,
        }
    }
}

#[cfg(feature = "protocol")]
impl From<CoreError> for FlektorError {
    fn from(error: CoreError) -> Self {
        Self::from(ErrorEnvelope::from_core(&error, ErrorPhase::Planning))
    }
}

#[cfg(feature = "protocol")]
impl FlektorError {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "thiserror passes every field by reference"
    )]
    fn fmt_structured(
        envelope: &error::FlektorError,
        _transport_status: &Option<u16>,
        formatter: &mut Formatter<'_>,
    ) -> fmt::Result {
        FmtDisplay::fmt(envelope, formatter)
    }

    fn fmt_host(detail: &str, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("Flektor Host operation failed: ")?;
        formatter.write_str(&redact_text(detail))
    }

    fn fmt_invalid_definition(detail: &str, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("Flektor workflow definition is invalid: ")?;
        formatter.write_str(&redact_text(detail))
    }

    fn worker_closed() -> Self {
        Self::Host("Worker is closed".into())
    }

    fn contract_incompatible() -> Self {
        Self::Structured {
            error: Box::new(ErrorEnvelope::scoped(
                "sdk",
                "CONTRACT_INCOMPATIBLE",
                ErrorPhase::Dispatch,
                "Required engine capability is unavailable",
            )),
            transport_status: None,
        }
    }

    fn execution_id_missing() -> Self {
        Self::Structured {
            error: Box::new(ErrorEnvelope::scoped(
                "sdk",
                "EXECUTION_ID_MISSING",
                ErrorPhase::Dispatch,
                "Engine response omitted the execution identity",
            )),
            transport_status: None,
        }
    }

    fn execution_result_decode_failed() -> Self {
        Self::Structured {
            error: Box::new(ErrorEnvelope::scoped(
                "sdk",
                "EXECUTION_RESULT_DECODE_FAILED",
                ErrorPhase::Dispatch,
                "Engine returned an invalid execution result",
            )),
            transport_status: None,
        }
    }

    /// Returns the structured semantic envelope when the operation received one.
    pub fn envelope(&self) -> Option<&error::FlektorError> {
        match self {
            Self::Structured { error, .. }
            | Self::ContextualTransport { error, .. }
            | Self::ContextualJson { error, .. } => Some(error.as_ref()),
            _ => None,
        }
    }

    /// Returns the stable error code projected for this SDK error.
    pub fn code(&self) -> String {
        self.to_envelope().code_str().to_owned()
    }

    /// Returns the catalog category projected for this SDK error.
    pub fn category(&self) -> String {
        self.to_envelope().category
    }

    /// Returns whether the error catalog marks this error as retryable.
    pub fn retryable(&self) -> bool {
        self.to_envelope().retryable
    }

    /// Returns whether the error catalog marks this error as terminal.
    pub fn terminal(&self) -> bool {
        self.to_envelope().terminal
    }

    /// Returns whether the error catalog marks this error as pausable.
    pub fn pausable(&self) -> bool {
        self.to_envelope().pausable
    }

    /// Returns the safe structured details projected for this SDK error.
    pub fn details(&self) -> Map<String, Value> {
        self.to_envelope().details
    }

    /// Returns the catalog description for this error code when available.
    pub fn description(&self) -> Option<&'static str> {
        match self.envelope() {
            Some(envelope) => envelope.description(),
            None => self.to_envelope().description(),
        }
    }

    /// Returns the catalog recommended action for this error code when available.
    pub fn recommended_action(&self) -> Option<&'static str> {
        match self.envelope() {
            Some(envelope) => envelope.recommended_action(),
            None => self.to_envelope().recommended_action(),
        }
    }

    /// Returns the HTTP/Connect transport status without folding it into semantic classification.
    pub fn transport_status(&self) -> Option<u16> {
        match self {
            Self::Structured {
                transport_status, ..
            } => *transport_status,
            Self::HttpStatus { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// Projects local SDK variants and remote semantic errors into the common safe envelope.
    pub fn to_envelope(&self) -> error::FlektorError {
        match self {
            Self::Structured { error, .. }
            | Self::ContextualTransport { error, .. }
            | Self::ContextualJson { error, .. } => return error.as_ref().clone(),
            _ => {}
        }
        let code = match self {
            Self::Host(_) => "INTERNAL",
            Self::Transport(_) => "TRANSPORT_UNAVAILABLE",
            Self::ContextualTransport { .. } => "TRANSPORT_UNAVAILABLE",
            Self::Json(_) => "RESPONSE_DECODE_FAILED",
            Self::ContextualJson { .. } => "RESPONSE_DECODE_FAILED",
            Self::HttpStatus { .. } => "TRANSPORT_ERROR",
            Self::MissingResponse(_) => "ENGINE_INVALID_RESPONSE",
            Self::InvalidWorkflowDefinition(_) => "INVALID_WORKFLOW",
            Self::Composition(_) => "INVALID_HOST_COMPOSITION",
            Self::Structured { .. } => unreachable!(),
        };
        error::FlektorError::scoped("sdk", code, error::ErrorPhase::Dispatch, self.to_string())
    }
}

#[cfg(feature = "protocol")]
fn recovery_identifiers(request: &Value) -> Map<String, Value> {
    let Some(request) = request.as_object() else {
        return Map::new();
    };
    [
        ("requestId", "request_id"),
        ("idempotencyKey", "idempotency_key"),
        ("commandId", "command_id"),
        ("eventId", "event_id"),
        ("executionId", "execution_id"),
        ("runId", "run_id"),
    ]
    .into_iter()
    .filter_map(|(camel, snake)| {
        request
            .get(camel)
            .or_else(|| request.get(snake))
            .and_then(Value::as_str)
            .map(|value| (camel.to_owned(), Value::String(value.to_owned())))
    })
    .collect()
}

#[cfg(feature = "protocol")]
fn sdk_boundary_envelope(
    code: &str,
    message: &str,
    request: &Value,
    delivery_state: Option<&str>,
    cause: impl FmtDisplay,
) -> error::FlektorError {
    let mut details = recovery_identifiers(request);
    if let Some(delivery_state) = delivery_state {
        details.insert(
            "deliveryState".into(),
            Value::String(delivery_state.to_owned()),
        );
    }
    error::FlektorError::scoped("sdk", code, error::ErrorPhase::Dispatch, message)
        .with_details_object(Value::Object(details))
        .with_cause(cause)
}

#[cfg(feature = "protocol")]
fn contextual_transport_error(source: reqwest::Error, request: &Value) -> FlektorError {
    let delivery_state = if source.is_builder() || source.is_connect() {
        "not_sent"
    } else {
        "outcome_unknown"
    };
    let error = sdk_boundary_envelope(
        "TRANSPORT_UNAVAILABLE",
        "Flektor could not obtain a complete response",
        request,
        Some(delivery_state),
        &source,
    );
    FlektorError::ContextualTransport {
        source: FlektorTransportError::from_reqwest(source),
        error: Box::new(error),
    }
}

#[cfg(feature = "protocol")]
fn contextual_json_error(source: serde_json::Error, request: &Value) -> FlektorError {
    let error = sdk_boundary_envelope(
        "RESPONSE_DECODE_FAILED",
        "Flektor could not decode the response",
        request,
        Some("outcome_unknown"),
        &source,
    );
    FlektorError::ContextualJson {
        source,
        error: Box::new(error),
    }
}

#[cfg(feature = "protocol")]
fn http_semantic_error(response: &reqwest::Response) -> Option<FlektorError> {
    if response.status().is_success() {
        return None;
    }
    let header = response.headers().get("flektor-error-bin")?.to_str().ok()?;
    if header.len() > 88 * 1024 {
        return None;
    }
    let bytes = STANDARD.decode(header).ok()?;
    if bytes.len() > 64 * 1024 {
        return None;
    }
    let mut envelope: error::FlektorError = serde_json::from_slice(&bytes).ok()?;
    envelope.sanitize_for_boundary();
    Some(FlektorError::Structured {
        error: Box::new(envelope),
        transport_status: Some(response.status().as_u16()),
    })
}

#[cfg(feature = "protocol")]
fn http_status_error(status: u16, body: impl Into<BodyRead>) -> FlektorError {
    let (bytes, truncated) = body.into().into_status_parts();
    let body = String::from_utf8_lossy(&bytes);
    if !truncated && let Ok(envelope) = serde_json::from_str::<error::FlektorError>(&body) {
        return FlektorError::Structured {
            error: Box::new(envelope),
            transport_status: Some(status),
        };
    }
    if !truncated && let Some(envelope) = project_http_semantic_error(&body) {
        return FlektorError::Structured {
            error: Box::new(envelope),
            transport_status: Some(status),
        };
    }
    let diagnostic = if truncated {
        "<redacted> [truncated]".to_owned()
    } else {
        "<redacted>".to_owned()
    };
    FlektorError::HttpStatus {
        status,
        body: diagnostic,
    }
}

#[cfg(feature = "protocol")]
fn project_http_semantic_error(body: &str) -> Option<error::FlektorError> {
    let value: Value = serde_json::from_str(body).ok()?;
    let scope = value.get("scope")?.as_str()?;
    if !matches!(scope, "engine" | "sdk") {
        return Some(error::FlektorError::scoped(
            "sdk",
            "ENGINE_INVALID_RESPONSE",
            error::ErrorPhase::Dispatch,
            "remote error envelope has an unsupported scope",
        ));
    }
    let code = value.get("code")?.as_str()?;
    let contract_version = Version::parse(value.get("contractVersion")?.as_str()?).ok()?;
    let phase = value
        .get("phase")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or(error::ErrorPhase::Dispatch);
    let message = value
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("remote operation failed");
    let mut error = error::FlektorError::scoped(scope, code, phase, message);
    if contract_version != ERROR_CONTRACT_VERSION {
        error = error.with_unknown_code(code);
    }
    error = error.with_contract_version(contract_version);
    if let Some(details) = value.get("details") {
        error = error.with_details_object(details.clone());
    }
    if let Some(node) = value.get("node").and_then(Value::as_str) {
        error = error.with_node(node);
    }
    if let Some(correlation_id) = value.get("correlationId").and_then(Value::as_str) {
        error = error.with_correlation_id(correlation_id);
    }
    if let Some(origin) = value
        .get("origin")
        .cloned()
        .and_then(|value| serde_json::from_value::<ErrorOrigin>(value).ok())
    {
        error = error.with_origin(origin);
    }
    Some(error)
}

#[cfg(feature = "protocol")]
fn invalid_engine_response(message: &str) -> FlektorError {
    FlektorError::Structured {
        error: Box::new(error::FlektorError::scoped(
            "sdk",
            "ENGINE_INVALID_RESPONSE",
            error::ErrorPhase::Dispatch,
            message,
        )),
        transport_status: None,
    }
}

#[cfg(feature = "protocol")]
fn parse_terminal_trace(value: Option<&Value>) -> Result<Option<Value>, FlektorError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(Value::String(encoded)) => serde_json::from_str::<Value>(encoded)
            .map(Some)
            .map_err(|_| invalid_engine_response("engine returned an invalid execution trace")),
        Some(_) => Err(invalid_engine_response(
            "engine returned an invalid execution trace",
        )),
    }
}

#[cfg(feature = "protocol")]
fn valid_terminal_error_envelope(value: &Value) -> bool {
    let Some(envelope) = value.as_object() else {
        return false;
    };
    if !matches!(
        envelope.get("scope").and_then(Value::as_str),
        Some("engine" | "sdk")
    ) || envelope
        .get("code")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
        || !matches!(
            envelope.get("category").and_then(Value::as_str),
            Some(
                "validation"
                    | "unavailable"
                    | "conflict"
                    | "timeout"
                    | "retry"
                    | "cancelled"
                    | "internal"
                    | "unknown"
            )
        )
        || ["retryable", "terminal", "pausable"]
            .iter()
            .any(|field| !envelope.get(*field).is_some_and(Value::is_boolean))
        || !envelope.get("message").is_some_and(Value::is_string)
        || envelope
            .get("contractVersion")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return false;
    }
    if envelope
        .get("details")
        .is_some_and(|value| !value.is_object())
    {
        return false;
    }
    if let Some(origin) = envelope.get("origin")
        && (!origin.is_object()
            || !origin.get("namespace").is_some_and(Value::is_string)
            || !origin.get("code").is_some_and(Value::is_string))
    {
        return false;
    }
    true
}

#[cfg(feature = "protocol")]
fn parse_terminal_error_envelope(
    envelope: Option<&Value>,
    encoded_envelope: Option<&Value>,
) -> Result<Option<error::FlektorError>, FlektorError> {
    let parsed_from_base64;
    let raw = match encoded_envelope {
        Some(Value::String(encoded)) if !encoded.is_empty() => {
            let bytes = STANDARD.decode(encoded).map_err(|_| {
                invalid_engine_response("engine returned a malformed error envelope")
            })?;
            parsed_from_base64 = serde_json::from_slice::<Value>(&bytes).map_err(|_| {
                invalid_engine_response("engine returned a malformed error envelope")
            })?;
            Some(&parsed_from_base64)
        }
        Some(Value::String(_)) | Some(Value::Null) | None => {
            envelope.filter(|value| !value.is_null())
        }
        Some(_) => {
            return Err(invalid_engine_response(
                "engine returned a malformed error envelope",
            ));
        }
    };
    let Some(value) = raw else {
        return Ok(None);
    };
    if !valid_terminal_error_envelope(value) {
        return Err(invalid_engine_response(
            "engine returned a malformed error envelope",
        ));
    }
    let projected = project_http_semantic_error(&value.to_string())
        .ok_or_else(|| invalid_engine_response("engine returned a malformed error envelope"))?;
    Ok(Some(projected))
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StartRequest {
    pub workflow: String,
    pub input: Value,
    pub scope: Scope,
    pub request_id: String,
    pub idempotency_key: String,
    pub execution_id: String,
    pub run_id: String,
    pub profile: Option<RuntimeProfileSelector>,
    pub feature_decision_snapshot: Option<FeatureDecisionSnapshot>,
    pub timeout_ms: Option<u64>,
}

#[cfg(feature = "protocol")]
impl Default for StartRequest {
    fn default() -> Self {
        Self {
            workflow: String::new(),
            input: Value::Null,
            scope: Scope::new(String::new(), String::new(), String::new()),
            request_id: String::new(),
            idempotency_key: String::new(),
            execution_id: String::new(),
            run_id: String::new(),
            profile: None,
            feature_decision_snapshot: None,
            timeout_ms: None,
        }
    }
}

#[cfg(feature = "protocol")]
fn start_execution_payload(
    request: &StartRequest,
    workflow_ref: Option<&WorkflowRef>,
    workflow_id: &str,
    scope: &Scope,
    execution_id: &str,
    run_id: &str,
    include_node_outputs: bool,
) -> Result<Value, FlektorError> {
    let mut body = json!({
        "scope": scope,
        "requestId": request.request_id,
        "registeredWorkflowId": workflow_id,
        "inputJson": STANDARD.encode(serde_json::to_vec(&request.input)?),
        "executionId": execution_id,
        "runId": run_id,
        "collectResult": true,
    });
    let object = body
        .as_object_mut()
        .ok_or(FlektorError::MissingResponse("start request"))?;
    if let Some(workflow_ref) = workflow_ref {
        if let Some(version) = &workflow_ref.version {
            object.insert("registeredWorkflowVersion".into(), json!(version));
        }
        if let Some(version_tag) = &workflow_ref.version_tag {
            object.insert("registeredWorkflowVersionTag".into(), json!(version_tag));
        }
    }
    if let Some(profile) = &request.profile {
        object.insert("profile".into(), serde_json::to_value(profile)?);
    }
    if let Some(snapshot) = &request.feature_decision_snapshot {
        object.insert(
            "featureDecisionSnapshotJson".into(),
            json!(STANDARD.encode(serde_json::to_vec(snapshot)?)),
        );
    }
    if include_node_outputs {
        object.insert("includeNodeOutputs".into(), json!(true));
    }
    if let Some(timeout_ms) = request.timeout_ms {
        object.insert("timeoutMs".into(), json!(timeout_ms));
    }
    if !request.idempotency_key.is_empty() {
        object.insert("idempotencyKey".into(), json!(request.idempotency_key));
    }
    if !request.execution_id.is_empty() {
        object.insert("executionId".into(), json!(request.execution_id));
    }
    if !request.run_id.is_empty() {
        object.insert("runId".into(), json!(request.run_id));
    }
    Ok(body)
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Inputs used to evaluate one workflow node in an authoring draft.
pub struct NodeTestOptions {
    /// Draft containing the workflow definition.
    pub draft_id: String,
    /// Draft revision required for the test request.
    pub expected_revision: i64,
    /// Workflow node evaluated by the request.
    pub node_id: String,
    /// Event value supplied to the workflow.
    pub event: Value,
    /// Context value supplied to the workflow.
    pub context: Value,
    /// Optional configuration override applied to the test.
    pub config_override: Value,
    /// Workflow variables supplied to the test.
    pub variables: Value,
    /// Outputs from upstream nodes used by the target node.
    pub upstream_outputs: Value,
    /// Maximum evaluation duration in milliseconds.
    pub timeout_ms: u64,
    /// Whether the node's configured policy is applied during evaluation.
    pub use_node_policy: bool,
}

#[cfg(feature = "protocol")]
impl Default for NodeTestOptions {
    fn default() -> Self {
        Self {
            draft_id: String::new(),
            expected_revision: 0,
            node_id: String::new(),
            event: json!({}),
            context: json!({}),
            config_override: json!({}),
            variables: json!({}),
            upstream_outputs: json!({}),
            timeout_ms: 0,
            use_node_policy: false,
        }
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Resolved input, output, and evaluation status for a tested workflow node.
pub struct NodeTestResult {
    /// Identifier of the tested node.
    pub node_id: String,
    /// Operation evaluated by the node.
    pub operation: String,
    /// Resulting node status.
    pub status: String,
    /// Input after workflow references were resolved.
    pub resolved_input: serde_json::Map<String, Value>,
    /// Output produced by the node evaluation.
    pub output: serde_json::Map<String, Value>,
    /// Number of evaluation attempts made.
    pub attempts: u32,
    /// Total evaluation duration in milliseconds.
    pub duration_ms: u64,
    /// Structured error when evaluation failed.
    pub error: Option<error::FlektorError>,
    /// Input fields redacted before returning the result.
    pub redacted_fields: Vec<String>,
}

/// First wait after a listener refuses a connection; each later wait doubles. A burst of new
/// connections can exceed the accept queue of a healthy Host, which macOS reports as a refusal.
#[cfg(feature = "protocol")]
const CONNECT_RETRY_BASE: Duration = Duration::from_millis(5);

/// Retries after the first refused connection, about 315 ms of waiting in total.
#[cfg(feature = "protocol")]
const CONNECT_RETRIES: u32 = 6;

#[cfg(feature = "protocol")]
struct AppState {
    http: reqwest::Client,
    result_http: reqwest::Client,
    endpoint: String,
    token: Option<String>,
    token_provider: Option<FlektorConnectionTokenProvider>,
    limits: ResponseLimits,
    closed: AtomicBool,
    waits: Arc<WaitRegistry>,
    close_timeout: CloseTimeout,
    #[cfg(feature = "runtime")]
    in_memory: Option<Router>,
}

#[cfg(feature = "protocol")]
impl AppState {
    fn new(
        http: reqwest::Client,
        result_http: reqwest::Client,
        mut endpoint: String,
        token: Option<String>,
        limits: ResponseLimits,
    ) -> Self {
        endpoint.truncate(endpoint.trim_end_matches('/').len());
        Self {
            http,
            result_http,
            endpoint,
            token,
            token_provider: None,
            limits,
            closed: AtomicBool::new(false),
            waits: Arc::new(WaitRegistry::new()),
            close_timeout: CloseTimeout::default(),
            #[cfg(feature = "runtime")]
            in_memory: None,
        }
    }

    #[cfg(feature = "runtime")]
    fn with_in_memory_router(mut self, router: Router) -> Self {
        self.in_memory = Some(router);
        self
    }

    /// Whether the peer refused or reset the connection before any byte of the request was sent.
    fn is_refused_connection(error: &reqwest::Error) -> bool {
        error.is_connect()
            && successors(error.source(), |&source| source.source())
                .filter_map(|source| source.downcast_ref::<IoError>())
                .any(|source| {
                    matches!(
                        source.kind(),
                        IoErrorKind::ConnectionRefused | IoErrorKind::ConnectionReset
                    )
                })
    }

    /// Sends a built request over HTTP, or straight to the router of an in-memory Host. Both paths
    /// return a `reqwest::Response`, so status, header, and bounded-body handling stay shared.
    async fn send(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, reqwest::Error> {
        #[cfg(feature = "runtime")]
        if let Some(router) = &self.in_memory {
            let request = HttpRequest::try_from(request.build()?)?.map(AxumBody::new);
            let response = match router.clone().oneshot(request).await {
                Ok(response) => response,
                Err(never) => match never {},
            };
            return Ok(reqwest::Response::from(
                response.map(|body| reqwest::Body::wrap_stream(body.into_data_stream())),
            ));
        }
        for retry in 0..CONNECT_RETRIES {
            let Some(attempt) = request.try_clone() else {
                break;
            };
            match attempt.send().await {
                Err(error) if Self::is_refused_connection(&error) => {
                    TimeSleep(CONNECT_RETRY_BASE * 2_u32.pow(retry)).await;
                }
                outcome => return outcome,
            }
        }
        request.send().await
    }

    fn with_close_timeout(mut self, close_timeout: CloseTimeout) -> Self {
        self.close_timeout = close_timeout;
        self
    }

    fn with_token_provider(
        mut self,
        token_provider: Option<FlektorConnectionTokenProvider>,
    ) -> Self {
        self.token_provider = token_provider;
        self
    }

    fn current_token(&self) -> Option<String> {
        self.token_provider
            .as_ref()
            .map(|provider| provider())
            .or_else(|| self.token.clone())
            .filter(|token| !token.is_empty())
    }

    fn ensure_open(&self) -> Result<(), FlektorError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(FlektorError::worker_closed());
        }
        Ok(())
    }

    async fn call_result(
        &self,
        scope: &Scope,
        execution_id: &str,
        run_id: &str,
    ) -> Result<Value, FlektorError> {
        let request = json!({
            "scope": scope,
            "execution": {"executionId": execution_id, "runId": run_id},
        });
        let response = with_optional_bearer_auth(
            self.result_http.post(format!(
                "{}/flektor.control.v1.ControlService/TakeExecutionResult",
                self.endpoint
            )),
            self.current_token().as_deref(),
        )
        .header("content-type", "application/json")
        .json(&request);
        let response = self
            .send(response)
            .await
            .map_err(|source| contextual_transport_error(source, &request))?;
        if let Some(error) = http_semantic_error(&response) {
            return Err(error);
        }
        let status_code = response.status();
        let body = BoundedBody::new(self.limits)
            .read(response)
            .await
            .map_err(|error| error.into_flektor_error(&request))?;
        if !status_code.is_success() {
            return Err(http_status_error(status_code.as_u16(), body));
        }
        let bytes = body.into_bytes();
        let terminal: Value = serde_json::from_slice(&bytes)
            .map_err(|source| contextual_json_error(source, &request))?;
        let parsed_trace = parse_terminal_trace(terminal.get("traceJson"))?;
        let status = terminal
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let output = terminal.get("result").cloned();
        let error = terminal.get("errorEnvelope").cloned();
        Ok(json!({
            "__flektorStatus": status,
            "__flektorOutput": output,
            "__flektorResultJson": terminal.get("resultJson"),
            "__flektorError": error,
            "__flektorErrorEnvelopeJson": terminal.get("errorEnvelopeJson"),
            "__flektorErrorMessage": terminal.get("errorMessage"),
            "__flektorTrace": terminal.get("traceJson"),
            "__flektorParsedTrace": parsed_trace,
            "__flektorTraceId": terminal.get("traceId"),
        }))
    }
}

#[cfg(feature = "protocol")]
fn with_optional_bearer_auth(
    request: reqwest::RequestBuilder,
    token: Option<&str>,
) -> reqwest::RequestBuilder {
    match token {
        Some(token) => request.bearer_auth(token),
        None => request,
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone)]
pub(crate) struct Worker {
    state: Arc<AppState>,
    scope: Scope,
}

#[cfg(feature = "protocol")]
#[derive(Clone)]
#[non_exhaustive]
/// Handle for signaling, querying, updating, and awaiting one execution.
pub struct ExecutionHandle {
    state: Arc<AppState>,
    execution_id: String,
    run_id: String,
    workflow_id: String,
    workflow_version: String,
    request_id: String,
    idempotency_key: String,
    scope: Scope,
    result_task: TerminalResultTask,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
/// Cursor and filters applied to an execution event stream.
pub struct ExecutionEventOptions {
    /// Resume after the specified event cursor.
    pub after_cursor: Option<u64>,
    /// Return events associated with these workflow nodes.
    pub node_ids: Vec<String>,
    /// Return events with these event kinds.
    pub event_kinds: Vec<String>,
}

#[cfg(feature = "protocol")]
struct ExecutionEventStreamState {
    handle: ExecutionHandle,
    options: ExecutionEventOptions,
    cursor: u64,
    response: Option<reqwest::Response>,
    buffer: Vec<u8>,
    reconnect_attempts: u8,
    last_error: Option<FlektorError>,
    delivered: bool,
    done: bool,
}

#[cfg(feature = "protocol")]
impl ExecutionEventStreamState {
    /// The opening snapshot carries the cursor the stream starts from; anything else at or before
    /// the current cursor was already delivered.
    fn is_new_event(&self, event: &Value, cursor: u64) -> bool {
        cursor > self.cursor || (!self.delivered && event.get("snapshot").is_some())
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone)]
#[non_exhaustive]
/// Handle for fetching the result of a node test execution.
pub struct NodeTestHandle {
    worker: Worker,
    execution_id: String,
    run_id: String,
    result_task: TerminalResultTask,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Terminal execution identifiers, status, output, trace, and structured error.
pub struct ExecutionResult {
    /// Stable identifier of the execution.
    pub execution_id: String,
    /// Run identifier associated with the execution.
    pub run_id: String,
    /// Workflow identifier that produced the execution.
    pub workflow_id: String,
    /// Workflow version used by the execution.
    pub workflow_version: String,
    /// Latest durable execution revision, when returned by the server.
    pub revision: Option<i64>,
    /// Request identifier assigned by the server.
    pub request_id: String,
    /// Idempotency key used to create the execution.
    pub idempotency_key: String,
    /// Terminal or current execution status.
    pub status: ExecutionStatus,
    /// Successful workflow output, when available.
    pub output: Option<Value>,
    /// Structured execution error, when the execution failed.
    pub error: Option<error::FlektorError>,
    /// Trace data returned by the server, when requested.
    pub trace: Option<Value>,
}

#[cfg(feature = "protocol")]
#[derive(Debug)]
struct TerminalResult {
    status: String,
    output: Option<Value>,
    error: Option<Value>,
    error_envelope_json: Option<Value>,
    error_message: Option<Value>,
    trace: Option<Value>,
}

#[cfg(feature = "protocol")]
impl TerminalResult {
    fn from_response(response: &Value) -> Result<Self, FlektorError> {
        let status = require_terminal_status(
            response
                .get("status")
                .or_else(|| response.get("__flektorStatus"))
                .and_then(Value::as_str),
        )?
        .to_ascii_lowercase();
        let output = match response.get("result") {
            Some(result) => Some(result.clone()),
            None => match response.get("__flektorOutput") {
                Some(result) if !result.is_null() => Some(result.clone()),
                _ => Self::decode_result_json(
                    response
                        .get("resultJson")
                        .or_else(|| response.get("__flektorResultJson")),
                )?,
            },
        };

        let trace_json = response
            .get("traceJson")
            .or_else(|| response.get("__flektorTrace"))
            .cloned();
        let trace = match response.get("__flektorParsedTrace") {
            Some(Value::Null) => None,
            Some(trace) => Some(trace.clone()),
            None => parse_terminal_trace(trace_json.as_ref())?,
        };

        Ok(Self {
            status,
            output,
            error: response
                .get("errorEnvelope")
                .or_else(|| response.get("__flektorError"))
                .cloned(),
            error_envelope_json: response
                .get("errorEnvelopeJson")
                .or_else(|| response.get("__flektorErrorEnvelopeJson"))
                .cloned(),
            error_message: response
                .get("errorMessage")
                .or_else(|| response.get("__flektorErrorMessage"))
                .cloned(),
            trace,
        })
    }

    fn decode_result_json(value: Option<&Value>) -> Result<Option<Value>, FlektorError> {
        let encoded = match value {
            None | Some(Value::Null) => return Ok(None),
            Some(Value::String(encoded)) if encoded.is_empty() => return Ok(None),
            Some(Value::String(encoded)) => encoded,
            Some(_) => return Err(FlektorError::execution_result_decode_failed()),
        };
        let bytes = STANDARD
            .decode(encoded)
            .map_err(|_| FlektorError::execution_result_decode_failed())?;
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| FlektorError::execution_result_decode_failed())
    }
}

#[cfg(not(feature = "protocol"))]
#[non_exhaustive]
/// Client for starting, controlling, and observing Flektor workflow executions.
pub struct Flektor {
    _private: (),
}

#[cfg(feature = "protocol")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
/// Compatibility policy for workflow node-result caching.
pub enum NodeCachePolicyMode {
    #[default]
    /// Cache eligible node results according to their declared policy.
    On,
    /// Disable workflow node-result caching.
    Off,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase")]
/// SDK Host configuration grouped by listener, limits, storage, security, plugins, audit, and cache.
///
/// ```compile_fail
/// let _options = flektor_sdk::HostOptions {
///     listener: Default::default(),
/// };
/// ```
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub struct HostOptions {
    #[serde(flatten)]
    pub(crate) listener: ListenerOptions,
    #[serde(flatten)]
    pub(crate) limits: LimitOptions,
    #[serde(flatten)]
    pub(crate) storage: StorageOptions,
    #[serde(flatten)]
    pub(crate) security: SecurityOptions,
    #[serde(flatten)]
    pub(crate) plugins: PluginOptions,
    #[serde(flatten)]
    pub(crate) audit: AuditOptions,
    #[serde(flatten)]
    pub(crate) cache: CacheOptions,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Listener address and optional remote port bridge configuration.
pub struct ListenerOptions {
    #[serde(rename = "listener")]
    pub(crate) listener: HostListenerOptions,
    pub(crate) port_bridge_endpoint: Option<String>,
    pub(crate) port_bridge_token: Option<String>,
    pub(crate) port_bridge_protocol: Option<PortBridgeProtocol>,
}

#[cfg(feature = "protocol")]
#[expect(
    clippy::derivable_impls,
    reason = "Preserve the published API snapshot's explicit Self return signature."
)]
impl Default for ListenerOptions {
    fn default() -> Self {
        Self {
            listener: HostListenerOptions::default(),
            port_bridge_endpoint: None,
            port_bridge_token: None,
            port_bridge_protocol: None,
        }
    }
}

#[cfg(feature = "protocol")]
impl ListenerOptions {
    /// Creates listener options from the SDK Host listener configuration.
    pub fn new(listener: HostListenerOptions) -> Self {
        Self {
            listener,
            ..Self::default()
        }
    }

    /// Sets the optional remote port bridge endpoint, token, and protocol together.
    pub fn with_port_bridge(
        mut self,
        endpoint: Option<String>,
        token: Option<String>,
        protocol: Option<PortBridgeProtocol>,
    ) -> Self {
        self.port_bridge_endpoint = endpoint;
        self.port_bridge_token = token;
        self.port_bridge_protocol = protocol;
        self
    }

    /// Validates this group against the default values for the other Host options.
    pub fn validate(&self) -> Result<(), HostConfigError> {
        validate_options_group(|options| options.listener = self.clone())
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Tenant quotas, payload bounds, server limits, and capacity options.
pub struct LimitOptions {
    pub(crate) tenant_quotas: TenantQuotaLimits,
    pub(crate) limits: HostLimitsOptions,
    pub(crate) result_reservation_ms: Option<u64>,
    pub(crate) response_max_bytes: Option<u64>,
    pub(crate) error_response_max_bytes: Option<u64>,
    pub(crate) workflow_call_poll_interval_ms: Option<u64>,
    pub(crate) server: ServerLimitsConfig,
    pub(crate) sessions: SessionLimitsConfig,
    pub(crate) capacity: Option<CapacityProfile>,
    pub(crate) close_timeout_ms: Option<u64>,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Default)]
pub(crate) struct HostLimitsOptions {
    pub(crate) runtime_limits: Option<LimitSet>,
    pub(crate) workflow_registry_limits: Option<WorkflowRegistryLimits>,
}

#[cfg(feature = "protocol")]
impl Serialize for HostLimitsOptions {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut map = Map::new();
        if let Some(limits) = &self.runtime_limits {
            let Value::Object(values) = serde_json::to_value(limits).map_err(SerError::custom)?
            else {
                return Err(SerError::custom(
                    "Host limits did not serialize as an object",
                ));
            };
            map.extend(values);
        }
        if let Some(limits) = self.workflow_registry_limits {
            map.insert(
                "registeredWorkflowVersions".into(),
                Value::from(limits.registered_workflow_versions),
            );
            map.insert(
                "registeredDefinitionBytes".into(),
                Value::from(limits.registered_definition_bytes),
            );
            let eviction = match limits.registry_eviction {
                RegistryEviction::None => "none",
                RegistryEviction::Lru => "lru",
            };
            map.insert("registryEviction".into(), Value::String(eviction.into()));
        }
        map.serialize(serializer)
    }
}

#[cfg(feature = "protocol")]
impl<'de> Deserialize<'de> for HostLimitsOptions {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let mut values = Map::<String, Value>::deserialize(deserializer)?;
        let versions = values.remove("registeredWorkflowVersions");
        let bytes = values.remove("registeredDefinitionBytes");
        let eviction = values.remove("registryEviction");
        let registry_configured = versions.is_some() || bytes.is_some() || eviction.is_some();
        let mut registry_limits = WorkflowRegistryLimits::default();
        if let Some(value) = versions {
            registry_limits.registered_workflow_versions =
                serde_json::from_value(value).map_err(DeError::custom)?;
        }
        if let Some(value) = bytes {
            registry_limits.registered_definition_bytes =
                serde_json::from_value(value).map_err(DeError::custom)?;
        }
        if let Some(value) = eviction {
            registry_limits.registry_eviction =
                serde_json::from_value::<RegistryEviction>(value).map_err(DeError::custom)?;
        }
        let runtime_limits = if values.is_empty() {
            None
        } else {
            Some(serde_json::from_value(Value::Object(values)).map_err(DeError::custom)?)
        };
        Ok(Self {
            runtime_limits,
            workflow_registry_limits: registry_configured.then_some(registry_limits),
        })
    }
}

#[cfg(feature = "protocol")]
#[expect(
    clippy::derivable_impls,
    reason = "Preserve the published API snapshot's explicit Self return signature."
)]
impl Default for LimitOptions {
    fn default() -> Self {
        Self {
            tenant_quotas: TenantQuotaLimits::default(),
            limits: HostLimitsOptions::default(),
            result_reservation_ms: None,
            response_max_bytes: None,
            error_response_max_bytes: None,
            workflow_call_poll_interval_ms: None,
            server: ServerLimitsConfig::default(),
            sessions: SessionLimitsConfig::default(),
            capacity: None,
            close_timeout_ms: None,
        }
    }
}

#[cfg(feature = "protocol")]
impl LimitOptions {
    /// Overrides the tenant quota limits used by the Host.
    pub fn with_tenant_quotas(mut self, quotas: TenantQuotaLimits) -> Self {
        self.tenant_quotas = quotas;
        self
    }

    /// Sets workflow execution limits.
    pub fn with_limits(mut self, limits: Option<LimitSet>) -> Self {
        self.limits.runtime_limits = limits;
        self
    }

    /// Sets process-local workflow registry bounds and eviction behavior.
    pub fn with_workflow_registry_limits(mut self, limits: WorkflowRegistryLimits) -> Self {
        self.limits.workflow_registry_limits = Some(limits);
        self
    }

    /// Sets the result reservation timeout in milliseconds.
    pub fn with_result_reservation_ms(mut self, millis: Option<u64>) -> Self {
        self.result_reservation_ms = millis;
        self
    }

    /// Sets normal and error response byte ceilings.
    pub fn with_response_limits(mut self, normal: Option<u64>, error: Option<u64>) -> Self {
        self.response_max_bytes = normal;
        self.error_response_max_bytes = error;
        self
    }

    /// Sets the fallback interval for synchronous remote workflow calls in milliseconds.
    pub fn with_workflow_call_poll_interval_ms(mut self, millis: Option<u64>) -> Self {
        self.workflow_call_poll_interval_ms = millis;
        self
    }

    /// Sets server and session resource ceilings.
    pub fn with_server_limits(
        mut self,
        server: ServerLimitsConfig,
        sessions: SessionLimitsConfig,
    ) -> Self {
        self.server = server;
        self.sessions = sessions;
        self
    }

    /// Sets the optional capacity profile and graceful close timeout.
    pub fn with_capacity(
        mut self,
        capacity: Option<CapacityProfile>,
        close_timeout_ms: Option<u64>,
    ) -> Self {
        self.capacity = capacity;
        self.close_timeout_ms = close_timeout_ms;
        self
    }

    /// Validates this group against the default values for the other Host options.
    pub fn validate(&self) -> Result<(), HostConfigError> {
        if let Some(limits) = self.limits.workflow_registry_limits {
            limits
                .validate()
                .map_err(|_| HostConfigError::invalid("hostConfig.limits"))?;
        }
        validate_options_group(|options| options.limits = self.clone())
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Runtime, durability, worker, queue, and retention configuration.
pub struct StorageOptions {
    pub(crate) runtime: RuntimeConfig,
    pub(crate) durability: HostDurabilityOptions,
    #[serde(flatten)]
    pub(crate) adapter_sections: HostAdapterSections,
    pub(crate) worker: HostWorkerOptions,
    pub(crate) executions: HostExecutionOptions,
    pub(crate) queue: HostQueueOptions,
    pub(crate) cas_retry: CasRetryOptions,
    pub(crate) retention: Option<RetentionPolicy>,
    pub(crate) resources: Vec<AdapterRef>,
}

#[cfg(feature = "protocol")]
impl Default for StorageOptions {
    fn default() -> Self {
        Self {
            runtime: RuntimeConfig::development(),
            durability: HostDurabilityOptions::default(),
            adapter_sections: HostAdapterSections::default(),
            worker: HostWorkerOptions::default(),
            executions: HostExecutionOptions::default(),
            queue: HostQueueOptions::default(),
            cas_retry: CasRetryOptions::default(),
            retention: None,
            resources: Vec::new(),
        }
    }
}

#[cfg(feature = "protocol")]
impl StorageOptions {
    /// Overrides runtime behavior and durable storage policy.
    pub fn with_runtime(mut self, runtime: RuntimeConfig) -> Self {
        self.runtime = runtime;
        self
    }

    /// Sets durability and worker execution policies.
    pub fn with_durability(
        mut self,
        durability: HostDurabilityOptions,
        worker: HostWorkerOptions,
        executions: HostExecutionOptions,
    ) -> Self {
        self.durability = durability;
        self.worker = worker;
        self.executions = executions;
        self
    }

    /// Selects the adapter sections. Every section except `secrets` needs durable storage.
    pub fn with_adapter_sections(mut self, sections: HostAdapterSections) -> Self {
        self.adapter_sections = sections;
        self
    }

    /// Sets queue policy and compare-and-swap retry policy.
    pub fn with_queue(mut self, queue: HostQueueOptions, cas_retry: CasRetryOptions) -> Self {
        self.queue = queue;
        self.cas_retry = cas_retry;
        self
    }

    /// Sets retention and adapter lifecycle resources.
    pub fn with_resources(
        mut self,
        retention: Option<RetentionPolicy>,
        resources: Vec<AdapterRef>,
    ) -> Self {
        self.retention = retention;
        self.resources = resources;
        self
    }

    /// Validates this group against the default values for the other Host options.
    pub fn validate(&self) -> Result<(), HostConfigError> {
        validate_options_group(|options| options.storage = self.clone())
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Authentication, egress, and Host security configuration.
pub struct SecurityOptions {
    pub(crate) token: Option<String>,
    pub(crate) egress_origins: Vec<String>,
    pub(crate) allow_private_networks: bool,
    pub(crate) security: HostSecurityOptions,
}

#[cfg(feature = "protocol")]
#[expect(
    clippy::derivable_impls,
    reason = "Preserve the published API snapshot's explicit Self return signature."
)]
impl Default for SecurityOptions {
    fn default() -> Self {
        Self {
            token: None,
            egress_origins: Vec::new(),
            allow_private_networks: false,
            security: HostSecurityOptions::default(),
        }
    }
}

#[cfg(feature = "protocol")]
impl SecurityOptions {
    /// Sets the optional execution token.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sets allowed egress origins and whether private network targets are accepted.
    pub fn with_egress(mut self, origins: Vec<String>, allow_private_networks: bool) -> Self {
        self.egress_origins = origins;
        self.allow_private_networks = allow_private_networks;
        self
    }

    /// Sets Host-specific security policies.
    pub fn with_host_security(mut self, security: HostSecurityOptions) -> Self {
        self.security = security;
        self
    }

    /// Validates this group against the default values for the other Host options.
    pub fn validate(&self) -> Result<(), HostConfigError> {
        validate_options_group(|options| options.security = self.clone())
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Connector, operator, and worker package bindings.
pub struct PluginOptions {
    pub(crate) adapters: BTreeMap<String, AdapterDeclaration>,
    pub(crate) operators: BTreeMap<String, OperatorBinding>,
    pub(crate) connectors: Vec<ConnectorBindingConfig>,
    pub(crate) connector_profile: Option<ConnectorProfile>,
    pub(crate) workers: Vec<WorkerBindingConfig>,
}

#[cfg(feature = "protocol")]
#[expect(
    clippy::derivable_impls,
    reason = "Preserve the published API snapshot's explicit Self return signature."
)]
impl Default for PluginOptions {
    fn default() -> Self {
        Self {
            adapters: BTreeMap::new(),
            operators: BTreeMap::new(),
            connectors: Vec::new(),
            connector_profile: None,
            workers: Vec::new(),
        }
    }
}

#[cfg(feature = "protocol")]
impl PluginOptions {
    /// Sets declared adapter and operator bindings.
    pub fn with_bindings(
        mut self,
        adapters: BTreeMap<String, AdapterDeclaration>,
        operators: BTreeMap<String, OperatorBinding>,
    ) -> Self {
        self.adapters = adapters;
        self.operators = operators;
        self
    }

    /// Sets connector packages, the optional connector profile, and worker bindings.
    pub fn with_connectors(
        mut self,
        connectors: Vec<ConnectorBindingConfig>,
        connector_profile: Option<ConnectorProfile>,
        workers: Vec<WorkerBindingConfig>,
    ) -> Self {
        self.connectors = connectors;
        self.connector_profile = connector_profile;
        self.workers = workers;
        self
    }

    /// Validates this group against the default values for the other Host options.
    pub fn validate(&self) -> Result<(), HostConfigError> {
        validate_options_group(|options| options.plugins = self.clone())
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Observability and business audit policies for a composed Host.
pub struct AuditOptions {
    pub(crate) observability: ObservabilityOptions,
    pub(crate) audit: HostAuditOptions,
}

#[cfg(feature = "protocol")]
#[expect(
    clippy::derivable_impls,
    reason = "Preserve the published API snapshot's explicit Self return signature."
)]
impl Default for AuditOptions {
    fn default() -> Self {
        Self {
            observability: ObservabilityOptions::default(),
            audit: HostAuditOptions::default(),
        }
    }
}

#[cfg(feature = "protocol")]
impl AuditOptions {
    /// Sets Host observability and business audit policies.
    pub fn with_policies(
        mut self,
        observability: ObservabilityOptions,
        audit: HostAuditOptions,
    ) -> Self {
        self.observability = observability;
        self.audit = audit;
        self
    }

    /// Validates this group against the default values for the other Host options.
    pub fn validate(&self) -> Result<(), HostConfigError> {
        validate_options_group(|options| options.audit = self.clone())
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Cache capacities and workflow node-result caching policy.
pub struct CacheOptions {
    pub(crate) caches: CacheCapacityOptions,
    /// Controls the compatibility switch for workflow node-result caching.
    pub(crate) node_cache_policy: NodeCachePolicyMode,
}

#[cfg(feature = "protocol")]
impl Default for CacheOptions {
    fn default() -> Self {
        Self {
            caches: CacheCapacityOptions::default(),
            node_cache_policy: NodeCachePolicyMode::On,
        }
    }
}

#[cfg(feature = "protocol")]
impl CacheOptions {
    /// Sets cache capacity and workflow node-result cache policy.
    pub fn with_policy(
        mut self,
        caches: CacheCapacityOptions,
        node_cache_policy: NodeCachePolicyMode,
    ) -> Self {
        self.caches = caches;
        self.node_cache_policy = node_cache_policy;
        self
    }

    /// Validates this group against the default values for the other Host options.
    pub fn validate(&self) -> Result<(), HostConfigError> {
        validate_options_group(|options| options.cache = self.clone())
    }
}

#[cfg(feature = "protocol")]
#[non_exhaustive]
/// Builder for validating and composing grouped Host options.
pub struct HostOptionsBuilder {
    options: HostOptions,
}

#[cfg(feature = "protocol")]
impl HostOptionsBuilder {
    /// Replaces the listener group.
    pub fn listener(mut self, options: ListenerOptions) -> Self {
        self.options.listener = options;
        self
    }

    /// Replaces the resource-limit group.
    pub fn limits(mut self, options: LimitOptions) -> Self {
        self.options.limits = options;
        self
    }

    /// Replaces the runtime and storage group.
    pub fn storage(mut self, options: StorageOptions) -> Self {
        self.options.storage = options;
        self
    }

    /// Replaces the security group.
    pub fn security(mut self, options: SecurityOptions) -> Self {
        self.options.security = options;
        self
    }

    /// Replaces the plugin and connector group.
    pub fn plugins(mut self, options: PluginOptions) -> Self {
        self.options.plugins = options;
        self
    }

    /// Replaces the audit and observability group.
    pub fn audit(mut self, options: AuditOptions) -> Self {
        self.options.audit = options;
        self
    }

    /// Replaces the cache group.
    pub fn cache(mut self, options: CacheOptions) -> Self {
        self.options.cache = options;
        self
    }

    /// Validates and returns the completed Host options.
    pub fn build(self) -> Result<HostOptions, HostConfigError> {
        self.options.validate()?;
        Ok(self.options)
    }
}

#[cfg(feature = "protocol")]
impl HostOptions {
    /// Starts a builder for validated grouped Host options.
    pub fn builder() -> HostOptionsBuilder {
        HostOptionsBuilder {
            options: Self::default(),
        }
    }

    /// Returns the listener configuration group.
    pub fn listener_options(&self) -> &ListenerOptions {
        &self.listener
    }

    /// Returns the resource-limit configuration group.
    pub fn limit_options(&self) -> &LimitOptions {
        &self.limits
    }

    /// Returns the runtime and storage configuration group.
    pub fn storage_options(&self) -> &StorageOptions {
        &self.storage
    }

    /// Returns the security configuration group.
    pub fn security_options(&self) -> &SecurityOptions {
        &self.security
    }

    /// Returns the plugin and connector configuration group.
    pub fn plugin_options(&self) -> &PluginOptions {
        &self.plugins
    }

    /// Returns the audit and observability configuration group.
    pub fn audit_options(&self) -> &AuditOptions {
        &self.audit
    }

    /// Returns the cache configuration group.
    pub fn cache_options(&self) -> &CacheOptions {
        &self.cache
    }

    /// Validates the complete Host options configuration.
    pub fn validate(&self) -> Result<(), HostConfigError> {
        self.normalized().map(|_| ())
    }
}

#[cfg(feature = "protocol")]
fn validate_options_group(update: impl FnOnce(&mut HostOptions)) -> Result<(), HostConfigError> {
    let mut options = HostOptions::default();
    update(&mut options);
    options.validate()
}

#[cfg(feature = "protocol")]
impl fmt::Debug for HostOptions {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostOptions")
            .field("token", &self.security.token.as_ref().map(|_| "<redacted>"))
            .field(
                "port_bridge_token",
                &self
                    .listener
                    .port_bridge_token
                    .as_ref()
                    .map(|_| "<redacted>"),
            )
            .field("adapter_count", &self.plugins.adapters.len())
            .field("operator_count", &self.plugins.operators.len())
            .field("connector_count", &self.plugins.connectors.len())
            .field("worker_count", &self.plugins.workers.len())
            .field("listener", &self.listener.listener)
            .field("node_cache_policy", &self.cache.node_cache_policy)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "protocol")]
#[expect(
    clippy::derivable_impls,
    reason = "Preserve the published API snapshot's explicit Self return signature."
)]
impl Default for HostOptions {
    fn default() -> Self {
        Self {
            listener: ListenerOptions::default(),
            limits: LimitOptions::default(),
            storage: StorageOptions::default(),
            security: SecurityOptions::default(),
            plugins: PluginOptions::default(),
            audit: AuditOptions::default(),
            cache: CacheOptions::default(),
        }
    }
}

#[cfg(feature = "protocol")]
impl TryFrom<&HostOptions> for ResponseLimits {
    type Error = FlektorError;

    fn try_from(options: &HostOptions) -> Result<Self, Self::Error> {
        Self::new(
            options
                .limits
                .response_max_bytes
                .unwrap_or(ResponseLimits::DEFAULT_NORMAL as u64),
            options
                .limits
                .error_response_max_bytes
                .unwrap_or(ResponseLimits::DEFAULT_ERROR as u64),
        )
    }
}

#[cfg(feature = "runtime")]
fn random_host_token() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

#[cfg(feature = "protocol")]
fn validate_endpoint(endpoint: &str) -> Result<(), FlektorConnectionError> {
    if endpoint.trim().is_empty() {
        return Err(FlektorConnectionError::EmptyEndpoint);
    }
    let parsed = Url::parse(endpoint).map_err(|_| FlektorConnectionError::InvalidEndpoint)?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
        return Err(FlektorConnectionError::InvalidEndpoint);
    }
    Ok(())
}

#[cfg(feature = "protocol")]
fn with_scope(mut value: Value, scope: &Scope) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.entry("scope").or_insert_with(|| json!(scope));
    }
    value
}

#[cfg(feature = "protocol")]
fn publish_event_request(mut value: Value, scope: &Scope) -> Result<Value, FlektorError> {
    value = with_scope(value, scope);
    if let Some(payload) = value.get_mut("payloadJson")
        && !payload.is_null()
        && !payload.is_string()
    {
        *payload = Value::String(STANDARD.encode(serde_json::to_vec(payload)?));
    }
    Ok(value)
}

#[cfg(feature = "protocol")]
fn with_method_scope(method: &str, value: Value, scope: &Scope) -> Value {
    if method.starts_with("/flektor.engine.v1.EngineService/") {
        value
    } else {
        with_scope(value, scope)
    }
}

#[cfg(feature = "protocol")]
fn from_value<T: DeDeserializeOwned>(value: Value) -> Result<T, FlektorError> {
    serde_json::from_value(value).map_err(FlektorError::Json)
}

#[cfg(feature = "protocol")]
fn snapshot_from_value(
    raw: Value,
    execution: ExecutionRef,
) -> Result<ExecutionSnapshot, FlektorError> {
    let summary = raw
        .get("summary")
        .cloned()
        .map(from_value::<ExecutionSummary>)
        .transpose()?;
    Ok(ExecutionSnapshot {
        execution,
        workflow_id: summary
            .as_ref()
            .map(|item| item.workflow_id.clone())
            .unwrap_or_default(),
        workflow_version: summary
            .as_ref()
            .map(|item| item.workflow_version.clone())
            .unwrap_or_default(),
        status: summary
            .as_ref()
            .map(|item| item.status)
            .or_else(|| {
                raw.get("status")
                    .and_then(Value::as_str)
                    .map(ExecutionStatus::from)
            })
            .unwrap_or_default(),
        revision: summary
            .as_ref()
            .map(|item| item.revision)
            .unwrap_or_default(),
        output: raw
            .get("output")
            .cloned()
            .or_else(|| raw.get("result").cloned()),
        definition: raw
            .get("definition")
            .filter(|value| !value.is_null())
            .cloned()
            .map(from_value)
            .transpose()?,
        runtime_profile: raw
            .get("runtimeProfile")
            .filter(|value| !value.is_null())
            .cloned()
            .map(from_value)
            .transpose()?,
        raw,
    })
}

/// Builds an HTTP client for unit tests after installing the process-wide TLS provider.
#[cfg(test)]
#[cfg(feature = "protocol")]
pub(crate) fn test_http_client() -> reqwest::Client {
    tls::initialize_tls_provider().expect("install the Rustls ring provider");
    reqwest::Client::new()
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

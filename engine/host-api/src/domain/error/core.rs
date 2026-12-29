use serde::{Deserialize, Serialize};
use std::fmt::Display as FmtDisplay;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
use thiserror::Error;

use crate::domain::error::{ErrorPhase, ValidationReport, VirtualQueueError};
use crate::domain::state::FeatureDecisionError;
use crate::domain::utils::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Persistence failure classification used to decide whether an operation may be retried.
#[allow(missing_docs)]
pub enum StorageFailureKind {
    Retryable,
    Permanent,
}

impl StorageFailureKind {
    #[must_use]
    /// Returns the stable serialized spelling of this failure kind.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Retryable => "retryable",
            Self::Permanent => "permanent",
        }
    }
}

impl FmtDisplay for StorageFailureKind {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Error, PartialEq)]
#[non_exhaustive]
/// Typed failures returned by Core operations and adapters.
///
/// Variants identify the failure category; dynamic request values are omitted or redacted from
/// display messages where they may contain sensitive data.
#[allow(missing_docs)]
pub enum CoreError {
    #[error("operation was cancelled")]
    Cancelled,

    #[error("execution not found")]
    ExecutionNotFound,

    #[error("execution state is invalid")]
    ExecutionStateInvalid,

    #[error("execution history limit reached (maximum {limit} entries)")]
    ExecutionHistoryLimit { limit: usize },

    #[error("execution history is not retained for this operation")]
    HistoryNotRetained { operation: String },

    #[error("execution revision conflict")]
    ExecutionConflict,

    #[error("execution is not available for migration planning")]
    MigrationNotAvailable,

    #[error("migration plan is stale")]
    MigrationPlanStale,

    #[error("migration is blocked by the current execution state")]
    MigrationBlocked,

    #[error("migration command id conflicts with an existing receipt")]
    MigrationCommandConflict,

    #[error("migration commit was rejected by a stale fence or lease")]
    MigrationFenceStale,

    #[error("atomic state migration is not supported by this adapter")]
    MigrationUnsupported,

    #[error("schedule was not found")]
    ScheduleNotFound,

    #[error("schedule revision conflict")]
    ScheduleRevisionConflict { expected: u64, actual: u64 },

    #[error("durable schedule storage is unavailable")]
    SchedulesUnavailable,

    #[error("schedule policy is not supported")]
    SchedulePolicyUnsupported,

    #[error("schedule backfill exceeds configured bounds")]
    ScheduleBackfillTooLarge,

    #[error("schedule trigger identity conflicts with an existing request")]
    ScheduleTriggerConflict,

    #[error("schedule backfill capacity is busy")]
    ScheduleBackfillBusy,

    #[error("deployment build is not registered")]
    BuildNotRegistered,

    #[error("deployment build state transition is invalid")]
    BuildStateInvalid,

    #[error(
        "deployment build is in use: {active_leases} active leases and {active_executions} pinned executions"
    )]
    BuildInUse {
        active_leases: u64,
        active_executions: u64,
    },

    #[error("deployment build identity conflicts with its registered metadata")]
    DeploymentBuildConflict,

    #[error("rollout policy is invalid")]
    RolloutPolicyInvalid,

    #[error("no compatible worker build is currently available")]
    NoCompatibleBuild,

    #[error("deployment registry limit has been reached")]
    DeploymentLimitExceeded,

    #[error("deployment registry revision conflict: expected {expected}, actual {actual}")]
    DeploymentRevisionConflict { expected: u64, actual: u64 },

    #[error("deployment registry is unavailable")]
    DeploymentRegistryUnavailable,

    #[error("host admission is paused")]
    HostAdmissionPaused { retry_after_ms: Option<u64> },

    #[error("tenant quota is exceeded")]
    TenantQuotaExceeded {
        organization: String,
        quota: String,
        limit: u32,
        retry_after_ms: Option<u64>,
    },

    #[error("durable outbox backlog is applying admission pressure")]
    HostBacklogPressure {
        outbox: &'static str,
        oldest_pending_age_ms: u64,
        pause_admission_after_ms: u64,
    },

    #[error("stateless execution admission limit is full")]
    HostExecutionAdmissionFull { current_count: usize, limit: usize },

    #[error("host retained payload budget is applying admission pressure")]
    HostMemoryPressure {
        retained_payload_bytes: usize,
        limit: usize,
    },

    #[error("host job queue reached its configured capacity")]
    HostQueueFull {
        queue_depth: usize,
        capacity: usize,
        waited_ms: u64,
    },

    #[error("administrative revision conflict: expected {expected}, actual {actual}")]
    AdminRevisionConflict { expected: u64, actual: u64 },

    #[error("administrative command conflicts with an existing command")]
    AdminCommandConflict,

    #[error("administrative command rate limit exceeded")]
    AdminRateLimited { retry_after_ms: Option<u64> },

    #[error("administrative audit is unavailable")]
    AdminAuditUnavailable,

    #[error("administrative service is unavailable")]
    AdminUnavailable,

    #[error("pending gate cannot be applied to an already-running execution")]
    PendingGateNotAdmissible,

    #[error("restart requires a terminal execution, found {status}")]
    RestartNotTerminal { status: String },

    #[error(
        "journal prefix {requested} is below the retained range, available from {available_from}"
    )]
    JournalRangeUnavailable { requested: u64, available_from: u64 },

    #[error("journal boundary {sequence} is not a durable cut: <redacted>")]
    JournalBoundaryInvalid { sequence: u64, reason: String },

    #[error("node {node} has an unconfirmed durable effect at sequence {sequence}")]
    DanglingEffect { sequence: u64, node: String },

    #[error("definition fingerprint mismatch: expected {expected}, found {found}")]
    DefinitionFingerprintMismatch { expected: String, found: String },

    #[error("output of node {node} is no longer retained")]
    OutputNotRetained { node: String },

    #[error("capability {capability} is incompatible with the target: <redacted>")]
    CapabilityIncompatible { capability: String, reason: String },

    #[error("runtime profile {profile} has no usable version {version}")]
    ProfileVersionUnavailable { profile: String, version: String },

    #[error("runtime profile {profile} was not found in scope {scope}")]
    RuntimeProfileNotFound { profile: String, scope: String },

    #[error("runtime profile {profile} version {version} is disabled")]
    RuntimeProfileDisabled { profile: String, version: u64 },

    #[error("workflow {workflow_id} version {version} is disabled")]
    WorkflowVersionDisabled {
        workflow_id: String,
        version: String,
    },

    #[error("workflow version is still selected by a tag")]
    WorkflowVersionTagInUse,

    #[error("workflow registration conflicts with an existing catalog entry")]
    WorkflowRegistrationConflict,

    #[error("runtime profile {profile} is not readable from scope {scope}: <redacted>")]
    RuntimeProfileScopeDenied {
        profile: String,
        scope: String,
        reason: String,
    },

    #[error("runtime profile binding is inconsistent: <redacted>")]
    RuntimeProfileConflict { reason: String },

    #[error("secret reference <redacted> was not found")]
    SecretReferenceNotFound { secret: String },

    #[error("secret <redacted> version {version} is revoked")]
    SecretVersionRevoked { secret: String, version: String },

    #[error("secret provider is unavailable: <redacted>")]
    SecretProviderUnavailable { reason: String },

    #[error("secret resolution exceeds the {limit} limit: {measured} > {max}")]
    SecretResolutionLimitExceeded {
        limit: String,
        measured: usize,
        max: usize,
    },

    #[error("restart preview is no longer valid: <redacted>")]
    PreviewExpired { reason: String },

    #[error("restart identity {execution_id} already exists with a different request")]
    RestartIdentityConflict { execution_id: String },

    #[error("restart exceeds the {limit} limit: {measured} > {max}")]
    RestartLimitExceeded {
        limit: String,
        measured: usize,
        max: usize,
    },

    #[error("snapshot is invalid: <redacted>")]
    SnapshotInvalid { reason: String },
    #[error("snapshot origin mismatch: expected {expected}, found {found}")]
    SnapshotOriginMismatch { expected: String, found: String },
    #[error("snapshot schema {found} is newer than supported schema {supported}")]
    SnapshotSchemaTooNew { found: i32, supported: i32 },
    #[error("snapshot is incomplete: <redacted>")]
    SnapshotIncomplete { reason: String },

    #[error("feature decision snapshot is invalid: <redacted>")]
    FeatureDecisionInvalid { reason: String },

    #[error("feature decision snapshot is incompatible: <redacted>")]
    FeatureDecisionIncompatible { reason: String },

    #[error("feature decision snapshot conflicts with the existing request")]
    FeatureDecisionConflict,

    #[error(transparent)]
    VirtualQueue(#[from] VirtualQueueError),

    #[error("rule book is invalid: <redacted>")]
    RuleBookInvalid { reason: String },
    #[error("limit permit lease was lost: <redacted>")]
    LimitPermitLost { reason: String },
    #[error("backlog is full: <redacted> (retry_after_ms={retry_after_ms:?})")]
    BacklogFull {
        reason: String,
        retry_after_ms: Option<u64>,
    },

    #[error("invocation attach timed out")]
    AttachTimeout,

    #[error("idempotency key conflicts with an existing request")]
    IdempotencyConflict {
        execution_id: String,
        existing: String,
        received: String,
    },

    #[error("idempotency key is required for this operation")]
    IdempotencyRequired,

    #[error("retention operation is not safe for execution {execution_id}: <redacted>")]
    RetentionViolation {
        execution_id: String,
        reason: String,
    },

    #[error("invalid durable command: <redacted>")]
    InvalidCommand { reason: String },

    #[error("unsupported durable schema version: {0}")]
    UnsupportedSchema(i32),

    #[error("invalid fencing token")]
    InvalidFencing,

    #[error("policy rejected: <redacted>")]
    PolicyRejected { reason: String },

    #[error("product scope is invalid: <redacted>")]
    ScopeInvalid { reason: String },

    #[error("product scope was not found")]
    ScopeNotFound,

    #[error("authorization denied for permission {permission} (decision {decision_id})")]
    AuthorizationDenied {
        permission: String,
        decision_id: String,
    },

    #[error("authorization provider is unavailable: <redacted>")]
    AuthorizationUnavailable { reason: String },

    #[error("entity is locked by {holder}")]
    EntityLocked { holder: String },

    #[error("entity revision conflict")]
    EntityConflict,

    #[error("entity inbox is full (maximum {max} non-terminal commands)")]
    InboxFull { max: usize },

    #[error("message target was not found")]
    MessageTargetNotFound,

    #[error("message target is terminal")]
    MessageTargetTerminal,

    #[error("message payload exceeds the configured maximum of {max_bytes} bytes")]
    MessagePayloadTooLarge { max_bytes: usize },

    #[error("message in-flight limit was exceeded")]
    MessageInflightLimitExceeded { limit: u64 },

    #[error("message idempotency key conflicts with an existing request")]
    MessageIdempotencyConflict,

    #[error("update result was not found")]
    MessageUpdateNotFound,

    #[error("message handler is unavailable")]
    MessageHandlerUnavailable,

    #[error("a durable authority is required for this message")]
    DurableAuthorityRequired,

    #[error("entity command was not found: <redacted>")]
    CommandNotFound { identifier: String },

    #[error("entity command is already terminal: <redacted>")]
    CommandAlreadyTerminal { identifier: String },

    #[error(
        "state key conflict for <redacted>: expected revision {expected:?}, actual revision {actual:?}"
    )]
    StateConflict {
        key: String,
        expected: Option<i64>,
        actual: Option<i64>,
    },

    #[error("state revision {revision} is no longer available")]
    StateRevisionGone { revision: i64 },

    #[error("state key is not hydrated: <redacted>")]
    StateKeyNotHydrated { key: String },

    #[error("unsupported node kind")]
    UnsupportedNode,

    #[error("operator {kind} is unavailable")]
    OperatorUnavailable { kind: String },

    #[error("operator {kind} is not allowed for organization {organization}")]
    TenantOperatorDenied { kind: String, organization: String },

    #[error("pinned dependency {dependency} is unavailable")]
    PinnedDependencyUnavailable { dependency: String },

    #[error("pinned dependency {dependency} no longer matches its durable pin")]
    PinnedDependencyMismatch {
        dependency: String,
        operator: Option<String>,
        pinned_version: Option<String>,
        live_version: Option<String>,
    },

    #[error("capability {capability} is unavailable")]
    CapabilityUnavailable { capability: String },

    #[error("profile provider is unavailable for capability {capability}")]
    ProfileProviderUnavailable { capability: String },

    #[error("unsupported invocation target: <redacted>")]
    UnsupportedTarget { target: String },

    #[error("workflow owner extension is unavailable: {owner_key}")]
    ExtensionUnavailable { owner_key: String },

    #[error("required adapter is not configured: <redacted>")]
    AdapterNotConfigured { adapter: String },

    #[error("blob storage error: <redacted>")]
    Blob { reason: String },

    #[error("validation failed: <redacted>")]
    Validation(Box<ValidationReport>),

    #[error("queue error: <redacted>")]
    Queue { reason: String },

    #[error("store error: <redacted>")]
    Store { reason: String },

    #[error("storage operation failed ({kind})", kind = .0.as_str())]
    StorageFailure(StorageFailureKind),

    #[error("payload exceeds {limit}: {measured} bytes > {max} bytes (offloadable={offloadable})")]
    PayloadTooLarge {
        limit: String,
        measured: usize,
        max: usize,
        offloadable: bool,
    },

    #[error("payload exceeds {limit}: {measured} > {max}")]
    PayloadTooDeep {
        limit: String,
        measured: usize,
        max: usize,
    },

    #[error("workflow call depth limit exceeded: {depth} > {limit}")]
    WorkflowCallDepthExceeded { depth: u16, limit: u16 },

    #[error("promise resolution conflicts with the existing value")]
    PromiseConflict,

    #[error("promise is already settled")]
    PromiseAlreadySettled,

    #[error("promise was not found")]
    PromiseNotFound,

    #[error("promise token is not authorized")]
    PromiseUnauthorized,

    #[error("promise has expired")]
    PromiseExpired,

    #[error("promise limit exceeded (maximum {max})")]
    PromiseLimitExceeded { max: usize },

    #[error("promise composition exceeds the {max} leaf limit ({actual})")]
    CombinatorTooLarge { max: usize, actual: usize },

    #[error("promise composition exceeds the {max} depth limit")]
    CombinatorTooDeep { max: usize },

    #[error("invalid promise composition: <redacted>")]
    CombinatorInvalid { reason: String },

    #[error("human task was not found")]
    HumanTaskNotFound,

    #[error("human task already reached a different terminal completion")]
    HumanTaskAlreadyCompleted,

    #[error("human task is not awaiting a completion")]
    HumanTaskNotAwaiting,

    #[error("human task input is invalid at {pointer}: {rule}")]
    HumanTaskInputInvalid { pointer: String, rule: String },

    #[error("human task completion is not authorized")]
    HumanTaskUnauthorized,

    #[error("human task deadline has expired")]
    HumanTaskExpired,

    #[error("human task limit exceeded (maximum {max})")]
    HumanTaskLimitExceeded { max: usize },

    #[error("node {node} completed without a recorded {field}")]
    MissingTransitionTimestamp { node: String, field: String },

    #[error("<redacted>")]
    Message { message: String },

    #[error("<redacted>")]
    Structured(Box<StructuredError>),
}

#[derive(Clone, Debug, PartialEq, Error)]
#[error("<redacted>")]
/// Structured error contract with optional execution, retry, and origin metadata.
#[allow(missing_docs)]
pub struct StructuredError {
    pub code: String,
    pub message: String,
    pub phase: Option<ErrorPhase>,
    pub retryable: Option<bool>,
    pub terminal: Option<bool>,
    pub node: Option<String>,
    pub details: Vec<serde_json::Value>,
    pub correlation_id: Option<String>,
    pub contract_version: Option<Version>,
    pub origin: Option<ErrorOrigin>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Namespaced origin code attached to a structured error.
#[allow(missing_docs)]
pub struct ErrorOrigin {
    pub namespace: String,
    pub code: String,
}

impl ErrorOrigin {
    /// Reports whether both origin components use the bounded safe identifier alphabet.
    pub fn is_safe(&self) -> bool {
        is_safe_origin_component(&self.namespace) && is_safe_origin_component(&self.code)
    }
}

fn is_safe_origin_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

impl From<FeatureDecisionError> for CoreError {
    fn from(error: FeatureDecisionError) -> Self {
        match error {
            FeatureDecisionError::Invalid(reason) => Self::FeatureDecisionInvalid { reason },
            FeatureDecisionError::Incompatible(reason) => {
                Self::FeatureDecisionIncompatible { reason }
            }
            FeatureDecisionError::Conflict => Self::FeatureDecisionConflict,
        }
    }
}

impl StructuredError {
    /// Creates an error with no optional metadata or origin.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            phase: None,
            retryable: None,
            terminal: None,
            node: None,
            details: Vec::new(),
            correlation_id: None,
            contract_version: None,
            origin: None,
        }
    }

    /// Attaches a validated origin namespace and code.
    pub fn with_origin(mut self, namespace: impl Into<String>, code: impl Into<String>) -> Self {
        self.origin = Some(ErrorOrigin {
            namespace: namespace.into(),
            code: code.into(),
        });
        self
    }

    /// Converts this structured error into the Core error enum.
    pub fn into_error(self) -> CoreError {
        CoreError::Structured(Box::new(self))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Suggested way to resume an execution after a recoverable Core failure.
#[allow(missing_docs)]
pub enum RestartRemedy {
    AnotherBoundary,
    AnotherVersion,
    NewPreview,
    None,
}

const HIDDEN_DETAIL: &str = "<redacted>";

impl CoreError {
    /// Returns the message together with the reason that the display text hides.
    ///
    /// The reason can name parts of a workflow or repeat text from an operator, so it belongs to
    /// the author of the request. Use the display text for logs and for anyone else.
    pub fn detail(&self) -> String {
        let text = self.to_string();
        match self.hidden_detail() {
            Some(detail) if !detail.is_empty() => text.replacen(HIDDEN_DETAIL, &detail, 1),
            _ => text,
        }
    }

    fn hidden_detail(&self) -> Option<String> {
        Some(match self {
            Self::JournalBoundaryInvalid { reason, .. }
            | Self::CapabilityIncompatible { reason, .. }
            | Self::RuntimeProfileScopeDenied { reason, .. }
            | Self::RuntimeProfileConflict { reason }
            | Self::SecretProviderUnavailable { reason }
            | Self::PreviewExpired { reason }
            | Self::SnapshotInvalid { reason }
            | Self::SnapshotIncomplete { reason }
            | Self::FeatureDecisionInvalid { reason }
            | Self::FeatureDecisionIncompatible { reason }
            | Self::RuleBookInvalid { reason }
            | Self::LimitPermitLost { reason }
            | Self::BacklogFull { reason, .. }
            | Self::RetentionViolation { reason, .. }
            | Self::InvalidCommand { reason }
            | Self::PolicyRejected { reason }
            | Self::ScopeInvalid { reason }
            | Self::AuthorizationUnavailable { reason }
            | Self::Blob { reason }
            | Self::Queue { reason }
            | Self::Store { reason }
            | Self::CombinatorInvalid { reason } => reason.clone(),
            Self::SecretReferenceNotFound { secret }
            | Self::SecretVersionRevoked { secret, .. } => secret.clone(),
            Self::CommandNotFound { identifier } | Self::CommandAlreadyTerminal { identifier } => {
                identifier.clone()
            }
            Self::StateConflict { key, .. } | Self::StateKeyNotHydrated { key } => key.clone(),
            Self::UnsupportedTarget { target } => target.clone(),
            Self::AdapterNotConfigured { adapter } => adapter.clone(),
            Self::Validation(report) => report.to_string().trim_end().to_owned(),
            Self::Message { message } => message.clone(),
            Self::Structured(error) => error.message.clone(),
            _ => return None,
        })
    }

    /// Returns a recovery remedy for errors that support one.
    pub fn restart_remedy(&self) -> Option<RestartRemedy> {
        Some(match self {
            Self::JournalBoundaryInvalid { .. }
            | Self::DanglingEffect { .. }
            | Self::JournalRangeUnavailable { .. }
            | Self::OutputNotRetained { .. } => RestartRemedy::AnotherBoundary,
            Self::CapabilityIncompatible { .. }
            | Self::ProfileVersionUnavailable { .. }
            | Self::RuntimeProfileNotFound { .. }
            | Self::RuntimeProfileDisabled { .. } => RestartRemedy::AnotherVersion,
            Self::DefinitionFingerprintMismatch { .. } | Self::PreviewExpired { .. } => {
                RestartRemedy::NewPreview
            }
            Self::RestartNotTerminal { .. } | Self::RestartIdentityConflict { .. } => {
                RestartRemedy::None
            }
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::{CoreError, RestartRemedy};

    #[test]
    fn detail_fills_the_reason_that_the_display_text_hides() {
        // Arrange
        let errors = [
            CoreError::InvalidCommand {
                reason: "step \"render\" has no id".into(),
            },
            CoreError::AdapterNotConfigured {
                adapter: "HumanTaskPort".into(),
            },
            CoreError::Message {
                message: "no stock".into(),
            },
            CoreError::Queue {
                reason: String::new(),
            },
            CoreError::ExecutionNotFound,
        ];

        // Act
        let details = errors.each_ref().map(CoreError::detail);

        // Assert
        assert_eq!(
            details,
            [
                "invalid durable command: step \"render\" has no id",
                "required adapter is not configured: HumanTaskPort",
                "no stock",
                "queue error: <redacted>",
                "execution not found",
            ]
        );
        assert_eq!(errors[2].to_string(), "<redacted>");
    }

    #[test]
    fn restart_remedy_classifies_recoverable_failures() {
        // Arrange
        let errors = [
            CoreError::JournalBoundaryInvalid {
                sequence: 1,
                reason: "cut".into(),
            },
            CoreError::DanglingEffect {
                sequence: 2,
                node: "n".into(),
            },
            CoreError::JournalRangeUnavailable {
                requested: 1,
                available_from: 4,
            },
            CoreError::OutputNotRetained { node: "n".into() },
            CoreError::CapabilityIncompatible {
                capability: "c".into(),
                reason: "r".into(),
            },
            CoreError::ProfileVersionUnavailable {
                profile: "p".into(),
                version: "1".into(),
            },
            CoreError::RuntimeProfileNotFound {
                profile: "p".into(),
                scope: "s".into(),
            },
            CoreError::RuntimeProfileDisabled {
                profile: "p".into(),
                version: 1,
            },
            CoreError::DefinitionFingerprintMismatch {
                expected: "a".into(),
                found: "b".into(),
            },
            CoreError::PreviewExpired {
                reason: "stale".into(),
            },
            CoreError::RestartNotTerminal {
                status: "running".into(),
            },
            CoreError::RestartIdentityConflict {
                execution_id: "e".into(),
            },
            CoreError::ExecutionNotFound,
        ];

        // Act
        let remedies = errors.each_ref().map(CoreError::restart_remedy);

        // Assert
        assert_eq!(
            remedies,
            [
                Some(RestartRemedy::AnotherBoundary),
                Some(RestartRemedy::AnotherBoundary),
                Some(RestartRemedy::AnotherBoundary),
                Some(RestartRemedy::AnotherBoundary),
                Some(RestartRemedy::AnotherVersion),
                Some(RestartRemedy::AnotherVersion),
                Some(RestartRemedy::AnotherVersion),
                Some(RestartRemedy::AnotherVersion),
                Some(RestartRemedy::NewPreview),
                Some(RestartRemedy::NewPreview),
                Some(RestartRemedy::None),
                Some(RestartRemedy::None),
                None
            ]
        );
    }

    #[test]
    fn restart_remedy_serializes_as_camel_case() {
        // Arrange
        let remedy = RestartRemedy::AnotherBoundary;

        // Act
        let encoded = serde_json::to_string(&remedy).unwrap();
        let decoded = serde_json::from_str::<RestartRemedy>(&encoded).unwrap();

        // Assert
        assert_eq!(encoded, "\"anotherBoundary\"");
        assert_eq!(decoded, RestartRemedy::AnotherBoundary);
    }
}

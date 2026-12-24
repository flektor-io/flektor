use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::utils::Version;

/// Version of the stable serialized error-code contract.
pub const ERROR_CONTRACT_VERSION: Version = Version::new(1, 0, 0);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
/// Stable error identifiers serialized in uppercase snake case.
#[allow(missing_docs)]
pub enum ErrorCode {
    InvalidWorkflow,
    UnsupportedOperator,
    OperatorUnavailable,
    InvalidInput,
    OutputSchemaViolation,
    RepeatLimitExhausted,
    LifecycleHookFailed,
    ExecutionNotFound,
    ExecutionResultConsumed,
    ExecutionResultExpired,
    ExecutionResultNotOwned,
    ExecutionStateInvalid,
    ExecutionHistoryLimit,
    HistoryNotRetained,
    ExecutionConflict,
    MigrationNotAvailable,
    MigrationPlanStale,
    MigrationBlocked,
    MigrationCommandConflict,
    MigrationFenceStale,
    MigrationUnsupported,
    HostAdmissionPaused,
    TenantQuotaExceeded,
    HostBacklogPressure,
    HostMemoryPressure,
    HostQueueFull,
    SourceBindingDisabled,
    AdminRevisionConflict,
    AdminCommandConflict,
    AdminRateLimited,
    AdminAuditUnavailable,
    AdminUnavailable,
    PendingGateNotAdmissible,
    AttachTimeout,
    EntityLocked,
    EntityConflict,
    StateConflict,
    StateRevisionGone,
    StateKeyNotHydrated,
    InboxFull,
    MessageTargetNotFound,
    MessageTargetTerminal,
    MessagePayloadTooLarge,
    MessageInflightLimitExceeded,
    MessageIdempotencyConflict,
    MessageUpdateNotFound,
    MessageHandlerUnavailable,
    DurableAuthorityRequired,
    CommandNotFound,
    CommandAlreadyTerminal,
    IdempotencyConflict,
    IdempotencyRequired,
    RetentionViolation,
    RestartNotTerminal,
    JournalRangeUnavailable,
    JournalBoundaryInvalid,
    DanglingEffect,
    DefinitionFingerprintMismatch,
    OutputNotRetained,
    CapabilityIncompatible,
    CapabilityUnavailable,
    DependencySaturated,
    AuditEventInvalid,
    AuditEventConflict,
    AuditQueryInvalid,
    AuditCursorInvalid,
    AuditStorageUnavailable,
    AuditUnavailable,
    AuditRecordFailed,
    AuditConflict,
    ProfileVersionUnavailable,
    RuntimeProfileNotFound,
    RuntimeProfileDisabled,
    WorkflowVersionDisabled,
    WorkflowVersionTagInUse,
    WorkflowRegistrationConflict,
    RuntimeProfileScopeDenied,
    RuntimeProfileConflict,
    SecretReferenceNotFound,
    SecretVersionRevoked,
    SecretProviderUnavailable,
    SecretResolutionLimitExceeded,
    PreviewExpired,
    RestartIdentityConflict,
    NodeFailed,
    NodeTimeout,
    RetryExpired,
    RetryNonRetryable,
    ExtensionVersionUnavailable,
    ExtensionStateIncompatible,
    ExtensionWaitRejected,
    ExtensionStateTooLarge,
    ExtensionNotInstalled,
    ExtensionUnavailable,
    CodeVersionUnsupported,
    PluginSidecarUntrustedUnsupported,
    PluginProtocolError,
    PinnedDependencyUnavailable,
    PinnedDependencyMismatch,
    DeadlineExpired,
    Cancelled,
    NodePanic,
    AdapterNotConfigured,
    AdapterFailed,
    StoreFailed,
    QueueFailed,
    PolicyRejected,
    ScopeInvalid,
    ScopeNotFound,
    ScheduleNotFound,
    ScheduleRevisionConflict,
    SchedulesUnavailable,
    SchedulePolicyUnsupported,
    ScheduleBackfillTooLarge,
    ScheduleTriggerConflict,
    ScheduleBackfillBusy,
    BuildNotRegistered,
    BuildStateInvalid,
    BuildInUse,
    RolloutPolicyInvalid,
    NoCompatibleBuild,
    DeploymentLimitExceeded,
    DeploymentRevisionConflict,
    DeploymentRegistryUnavailable,
    AuthorizationDenied,
    AuthorizationUnavailable,
    ArtifactNotFound,
    ArtifactScopeDenied,
    ArtifactCorrupt,
    ArtifactExpired,
    ArtifactQuotaExceeded,
    ArtifactProviderUnavailable,
    ArtifactWriteCancelled,
    ArtifactAlreadyPublished,
    ArchiveAuditUnavailable,
    ArchiveCommandConflict,
    ArchiveCorrupt,
    ArchiveCursorInvalid,
    ArchiveIncompatible,
    ArchiveInvalidRequest,
    ArchiveNotFound,
    ArchivePermissionDenied,
    ArchiveQuotaExceeded,
    ArchiveUnavailable,
    PurgeBlocked,
    SchemaDriftRejected,
    QualityGateFailed,
    DestinationUnavailable,
    LoadTimeout,
    FencingTokenStale,
    FencingTokenUnknown,
    BatchKeyContentMismatch,
    BatchAlreadyCommitted,
    StagingNotFound,
    CheckpointBehindRetention,
    EpochFenced,
    PositionNotComparable,
    SourceVersionCrossed,
    ShardUnassigned,
    SourceUnavailable,
    SubscriptionLost,
    ConsumerCancelled,
    BatchLimitExceeded,
    NodePaused,
    TerminateRejected,
    PayloadTooLarge,
    PayloadTooDeep,
    WorkflowCallDepthExceeded,
    #[serde(rename = "FLEKTOR.WORKFLOW.CIRCUIT_OPEN")]
    WorkflowCircuitOpen,
    #[serde(rename = "FLEKTOR.WORKFLOW.CIRCUIT_STORE")]
    WorkflowCircuitStore,
    PromiseConflict,
    PromiseDurabilityUnavailable,
    PromiseAlreadySettled,
    PromiseNotFound,
    PromiseNotSettleable,
    PromiseRateLimited,
    PromiseUnauthorized,
    PromiseExpired,
    CombinatorTooLarge,
    CombinatorTooDeep,
    CombinatorInvalid,
    HumanTaskNotFound,
    HumanTaskAlreadyCompleted,
    HumanTaskNotAwaiting,
    HumanTaskInputInvalid,
    HumanTaskUnauthorized,
    HumanTaskExpired,
    HumanTaskLimitExceeded,
    MissingTransitionTimestamp,
    FeatureDecisionInvalid,
    FeatureDecisionIncompatible,
    FeatureDecisionConflict,
    Internal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Retry, terminal, and pause classifications associated with an error code.
#[allow(missing_docs)]
pub struct ErrorClass {
    pub retryable: bool,
    pub terminal: bool,
    pub pausable: bool,
}

const RETRY: ErrorClass = ErrorClass {
    retryable: true,
    terminal: false,
    pausable: false,
};
const RETRY_TERMINAL: ErrorClass = ErrorClass {
    retryable: true,
    terminal: true,
    pausable: false,
};
const TERMINAL: ErrorClass = ErrorClass {
    retryable: false,
    terminal: true,
    pausable: false,
};
const PAUSABLE: ErrorClass = ErrorClass {
    retryable: false,
    terminal: true,
    pausable: true,
};
const PAUSABLE_DEPENDENCY: ErrorClass = ErrorClass {
    retryable: false,
    terminal: false,
    pausable: true,
};
const INTERNAL: ErrorClass = ErrorClass {
    retryable: false,
    terminal: false,
    pausable: false,
};

impl ErrorCode {
    /// Returns the retry, terminal, and pausable classification for this code.
    pub const fn class(self) -> ErrorClass {
        match self {
            ErrorCode::ExecutionConflict
            | ErrorCode::MigrationPlanStale
            | ErrorCode::MigrationFenceStale
            | ErrorCode::AdminRevisionConflict
            | ErrorCode::ScheduleRevisionConflict
            | ErrorCode::DeploymentRevisionConflict
            | ErrorCode::PendingGateNotAdmissible
            | ErrorCode::EntityLocked
            | ErrorCode::EntityConflict
            | ErrorCode::StateConflict
            | ErrorCode::StateRevisionGone
            | ErrorCode::InboxFull
            | ErrorCode::NodeTimeout
            | ErrorCode::OutputSchemaViolation
            | ErrorCode::AdapterFailed
            | ErrorCode::StoreFailed
            | ErrorCode::QueueFailed
            | ErrorCode::ArtifactQuotaExceeded
            | ErrorCode::ArtifactProviderUnavailable
            | ErrorCode::SecretProviderUnavailable
            | ErrorCode::SourceUnavailable
            | ErrorCode::SubscriptionLost
            | ErrorCode::BatchLimitExceeded
            | ErrorCode::DestinationUnavailable
            | ErrorCode::AdminRateLimited
            | ErrorCode::AdminAuditUnavailable
            | ErrorCode::AdminUnavailable
            | ErrorCode::AuthorizationUnavailable
            | ErrorCode::NodePanic
            | ErrorCode::NodeFailed
            | ErrorCode::AuditStorageUnavailable
            | ErrorCode::AuditUnavailable
            | ErrorCode::MessageInflightLimitExceeded
            | ErrorCode::MessageHandlerUnavailable
            | ErrorCode::DurableAuthorityRequired
            | ErrorCode::PromiseDurabilityUnavailable
            | ErrorCode::PromiseRateLimited
            | ErrorCode::SchedulesUnavailable
            | ErrorCode::ScheduleBackfillBusy
            | ErrorCode::ArchiveAuditUnavailable
            | ErrorCode::ArchiveQuotaExceeded
            | ErrorCode::ArchiveUnavailable
            | ErrorCode::PurgeBlocked
            | ErrorCode::BuildInUse
            | ErrorCode::NoCompatibleBuild
            | ErrorCode::DeploymentRegistryUnavailable
            | ErrorCode::WorkflowCircuitStore
            | ErrorCode::HostAdmissionPaused
            | ErrorCode::TenantQuotaExceeded
            | ErrorCode::HostBacklogPressure
            | ErrorCode::HostMemoryPressure
            | ErrorCode::HostQueueFull => RETRY,
            ErrorCode::DependencySaturated => RETRY,
            ErrorCode::SourceBindingDisabled => TERMINAL,
            ErrorCode::RetryExpired | ErrorCode::RetryNonRetryable => TERMINAL,
            ErrorCode::LoadTimeout => RETRY_TERMINAL,
            ErrorCode::ProfileVersionUnavailable
            | ErrorCode::RuntimeProfileNotFound
            | ErrorCode::RuntimeProfileDisabled
            | ErrorCode::RuntimeProfileScopeDenied
            | ErrorCode::RuntimeProfileConflict
            | ErrorCode::SecretReferenceNotFound
            | ErrorCode::SecretVersionRevoked
            | ErrorCode::CodeVersionUnsupported => PAUSABLE,
            ErrorCode::PinnedDependencyUnavailable | ErrorCode::PinnedDependencyMismatch => {
                PAUSABLE_DEPENDENCY
            }
            ErrorCode::InvalidWorkflow
            | ErrorCode::UnsupportedOperator
            | ErrorCode::OperatorUnavailable
            | ErrorCode::CapabilityUnavailable
            | ErrorCode::InvalidInput
            | ErrorCode::RepeatLimitExhausted
            | ErrorCode::LifecycleHookFailed
            | ErrorCode::ExecutionNotFound
            | ErrorCode::ExecutionResultConsumed
            | ErrorCode::ExecutionResultExpired
            | ErrorCode::ExecutionResultNotOwned
            | ErrorCode::HistoryNotRetained
            | ErrorCode::MigrationNotAvailable
            | ErrorCode::MigrationBlocked
            | ErrorCode::MigrationUnsupported
            | ErrorCode::ScheduleNotFound
            | ErrorCode::SchedulePolicyUnsupported
            | ErrorCode::ScheduleBackfillTooLarge
            | ErrorCode::BuildNotRegistered
            | ErrorCode::BuildStateInvalid
            | ErrorCode::RolloutPolicyInvalid
            | ErrorCode::DeploymentLimitExceeded
            | ErrorCode::ScheduleTriggerConflict
            | ErrorCode::AttachTimeout
            | ErrorCode::StateKeyNotHydrated
            | ErrorCode::MessageTargetNotFound
            | ErrorCode::MessageTargetTerminal
            | ErrorCode::MessagePayloadTooLarge
            | ErrorCode::MessageIdempotencyConflict
            | ErrorCode::MessageUpdateNotFound
            | ErrorCode::CommandNotFound
            | ErrorCode::CommandAlreadyTerminal
            | ErrorCode::AdminCommandConflict
            | ErrorCode::MigrationCommandConflict
            | ErrorCode::ArchiveCommandConflict
            | ErrorCode::IdempotencyConflict
            | ErrorCode::IdempotencyRequired
            | ErrorCode::RetentionViolation
            | ErrorCode::RestartNotTerminal
            | ErrorCode::JournalRangeUnavailable
            | ErrorCode::JournalBoundaryInvalid
            | ErrorCode::DanglingEffect
            | ErrorCode::DefinitionFingerprintMismatch
            | ErrorCode::OutputNotRetained
            | ErrorCode::CapabilityIncompatible
            | ErrorCode::SecretResolutionLimitExceeded
            | ErrorCode::PreviewExpired
            | ErrorCode::RestartIdentityConflict
            | ErrorCode::ExtensionVersionUnavailable
            | ErrorCode::ExtensionStateIncompatible
            | ErrorCode::ExtensionWaitRejected
            | ErrorCode::ExtensionStateTooLarge
            | ErrorCode::ExtensionNotInstalled
            | ErrorCode::ExtensionUnavailable
            | ErrorCode::PluginSidecarUntrustedUnsupported
            | ErrorCode::PluginProtocolError
            | ErrorCode::DeadlineExpired
            | ErrorCode::Cancelled
            | ErrorCode::AdapterNotConfigured
            | ErrorCode::NodePaused
            | ErrorCode::TerminateRejected
            | ErrorCode::PayloadTooLarge
            | ErrorCode::PayloadTooDeep
            | ErrorCode::WorkflowCallDepthExceeded
            | ErrorCode::PromiseConflict
            | ErrorCode::PromiseAlreadySettled
            | ErrorCode::PromiseNotFound
            | ErrorCode::PromiseNotSettleable
            | ErrorCode::PromiseUnauthorized
            | ErrorCode::PromiseExpired
            | ErrorCode::CombinatorTooLarge
            | ErrorCode::CombinatorTooDeep
            | ErrorCode::CombinatorInvalid
            | ErrorCode::HumanTaskNotFound
            | ErrorCode::HumanTaskAlreadyCompleted
            | ErrorCode::HumanTaskNotAwaiting
            | ErrorCode::HumanTaskInputInvalid
            | ErrorCode::HumanTaskUnauthorized
            | ErrorCode::HumanTaskExpired
            | ErrorCode::HumanTaskLimitExceeded
            | ErrorCode::MissingTransitionTimestamp
            | ErrorCode::PolicyRejected
            | ErrorCode::ScopeInvalid
            | ErrorCode::ScopeNotFound
            | ErrorCode::AuthorizationDenied
            | ErrorCode::ArtifactNotFound
            | ErrorCode::ArtifactScopeDenied
            | ErrorCode::ArtifactCorrupt
            | ErrorCode::ArchiveCorrupt
            | ErrorCode::ArtifactExpired
            | ErrorCode::FencingTokenStale
            | ErrorCode::FencingTokenUnknown
            | ErrorCode::BatchKeyContentMismatch
            | ErrorCode::BatchAlreadyCommitted
            | ErrorCode::StagingNotFound
            | ErrorCode::CheckpointBehindRetention
            | ErrorCode::EpochFenced
            | ErrorCode::PositionNotComparable
            | ErrorCode::SourceVersionCrossed
            | ErrorCode::ShardUnassigned
            | ErrorCode::ConsumerCancelled
            | ErrorCode::ArtifactWriteCancelled
            | ErrorCode::ArtifactAlreadyPublished
            | ErrorCode::ArchiveCursorInvalid
            | ErrorCode::ArchiveIncompatible
            | ErrorCode::ArchiveInvalidRequest
            | ErrorCode::ArchiveNotFound
            | ErrorCode::ArchivePermissionDenied
            | ErrorCode::SchemaDriftRejected
            | ErrorCode::QualityGateFailed
            | ErrorCode::FeatureDecisionInvalid
            | ErrorCode::FeatureDecisionIncompatible
            | ErrorCode::FeatureDecisionConflict
            | ErrorCode::AuditEventConflict
            | ErrorCode::AuditEventInvalid
            | ErrorCode::AuditConflict
            | ErrorCode::AuditRecordFailed
            | ErrorCode::AuditQueryInvalid
            | ErrorCode::AuditCursorInvalid
            | ErrorCode::ExecutionStateInvalid
            | ErrorCode::WorkflowVersionDisabled
            | ErrorCode::WorkflowVersionTagInUse
            | ErrorCode::WorkflowRegistrationConflict
            | ErrorCode::WorkflowCircuitOpen => TERMINAL,
            ErrorCode::ExecutionHistoryLimit => TERMINAL,
            ErrorCode::Internal => INTERNAL,
        }
    }

    /// Reports whether this code permits automatic retry.
    pub const fn is_retryable(self) -> bool {
        self.class().retryable
    }

    /// Reports whether this code marks an execution as terminal.
    pub const fn is_terminal(self) -> bool {
        self.class().terminal
    }

    /// Reports whether this code permits an execution to pause for operator action.
    pub const fn is_pausable(self) -> bool {
        self.class().pausable
    }

    /// Returns this code's stable uppercase wire spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            ErrorCode::InvalidWorkflow => "INVALID_WORKFLOW",
            ErrorCode::UnsupportedOperator => "UNSUPPORTED_OPERATOR",
            ErrorCode::OperatorUnavailable => "OPERATOR_UNAVAILABLE",
            ErrorCode::InvalidInput => "INVALID_INPUT",
            ErrorCode::OutputSchemaViolation => "OUTPUT_SCHEMA_VIOLATION",
            ErrorCode::RepeatLimitExhausted => "REPEAT_LIMIT_EXHAUSTED",
            ErrorCode::LifecycleHookFailed => "LIFECYCLE_HOOK_FAILED",
            ErrorCode::ExecutionNotFound => "EXECUTION_NOT_FOUND",
            ErrorCode::ExecutionResultConsumed => "EXECUTION_RESULT_CONSUMED",
            ErrorCode::ExecutionResultExpired => "EXECUTION_RESULT_EXPIRED",
            ErrorCode::ExecutionResultNotOwned => "EXECUTION_RESULT_NOT_OWNED",
            ErrorCode::ExecutionStateInvalid => "EXECUTION_STATE_INVALID",
            ErrorCode::ExecutionHistoryLimit => "EXECUTION_HISTORY_LIMIT",
            ErrorCode::HistoryNotRetained => "HISTORY_NOT_RETAINED",
            ErrorCode::ExecutionConflict => "EXECUTION_CONFLICT",
            ErrorCode::MigrationNotAvailable => "MIGRATION_NOT_AVAILABLE",
            ErrorCode::MigrationPlanStale => "MIGRATION_PLAN_STALE",
            ErrorCode::MigrationBlocked => "MIGRATION_BLOCKED",
            ErrorCode::MigrationCommandConflict => "MIGRATION_COMMAND_CONFLICT",
            ErrorCode::MigrationFenceStale => "MIGRATION_FENCE_STALE",
            ErrorCode::MigrationUnsupported => "MIGRATION_UNSUPPORTED",
            ErrorCode::HostAdmissionPaused => "HOST_ADMISSION_PAUSED",
            ErrorCode::TenantQuotaExceeded => "TENANT_QUOTA_EXCEEDED",
            ErrorCode::HostBacklogPressure => "HOST_BACKLOG_PRESSURE",
            ErrorCode::HostMemoryPressure => "HOST_MEMORY_PRESSURE",
            ErrorCode::HostQueueFull => "HOST_QUEUE_FULL",
            ErrorCode::SourceBindingDisabled => "SOURCE_BINDING_DISABLED",
            ErrorCode::AdminRevisionConflict => "ADMIN_REVISION_CONFLICT",
            ErrorCode::AdminCommandConflict => "ADMIN_COMMAND_CONFLICT",
            ErrorCode::AdminRateLimited => "ADMIN_RATE_LIMITED",
            ErrorCode::AdminAuditUnavailable => "ADMIN_AUDIT_UNAVAILABLE",
            ErrorCode::AdminUnavailable => "ADMIN_UNAVAILABLE",
            ErrorCode::PendingGateNotAdmissible => "PENDING_GATE_NOT_ADMISSIBLE",
            ErrorCode::AttachTimeout => "ATTACH_TIMEOUT",
            ErrorCode::EntityLocked => "ENTITY_LOCKED",
            ErrorCode::EntityConflict => "ENTITY_CONFLICT",
            ErrorCode::StateConflict => "STATE_CONFLICT",
            ErrorCode::StateRevisionGone => "STATE_REVISION_GONE",
            ErrorCode::StateKeyNotHydrated => "STATE_KEY_NOT_HYDRATED",
            ErrorCode::InboxFull => "INBOX_FULL",
            ErrorCode::MessageTargetNotFound => "MESSAGE_TARGET_NOT_FOUND",
            ErrorCode::MessageTargetTerminal => "MESSAGE_TARGET_TERMINAL",
            ErrorCode::MessagePayloadTooLarge => "MESSAGE_PAYLOAD_TOO_LARGE",
            ErrorCode::MessageInflightLimitExceeded => "MESSAGE_INFLIGHT_LIMIT_EXCEEDED",
            ErrorCode::MessageIdempotencyConflict => "MESSAGE_IDEMPOTENCY_CONFLICT",
            ErrorCode::MessageUpdateNotFound => "MESSAGE_UPDATE_NOT_FOUND",
            ErrorCode::MessageHandlerUnavailable => "MESSAGE_HANDLER_UNAVAILABLE",
            ErrorCode::DurableAuthorityRequired => "DURABLE_AUTHORITY_REQUIRED",
            ErrorCode::CommandNotFound => "COMMAND_NOT_FOUND",
            ErrorCode::CommandAlreadyTerminal => "COMMAND_ALREADY_TERMINAL",
            ErrorCode::IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
            ErrorCode::IdempotencyRequired => "IDEMPOTENCY_REQUIRED",
            ErrorCode::RetentionViolation => "RETENTION_VIOLATION",
            ErrorCode::RestartNotTerminal => "RESTART_NOT_TERMINAL",
            ErrorCode::JournalRangeUnavailable => "JOURNAL_RANGE_UNAVAILABLE",
            ErrorCode::JournalBoundaryInvalid => "JOURNAL_BOUNDARY_INVALID",
            ErrorCode::DanglingEffect => "DANGLING_EFFECT",
            ErrorCode::DefinitionFingerprintMismatch => "DEFINITION_FINGERPRINT_MISMATCH",
            ErrorCode::OutputNotRetained => "OUTPUT_NOT_RETAINED",
            ErrorCode::CapabilityIncompatible => "CAPABILITY_INCOMPATIBLE",
            ErrorCode::CapabilityUnavailable => "CAPABILITY_UNAVAILABLE",
            ErrorCode::DependencySaturated => "DEPENDENCY_SATURATED",
            ErrorCode::AuditEventInvalid => "AUDIT_EVENT_INVALID",
            ErrorCode::AuditEventConflict => "AUDIT_EVENT_CONFLICT",
            ErrorCode::AuditQueryInvalid => "AUDIT_QUERY_INVALID",
            ErrorCode::AuditCursorInvalid => "AUDIT_CURSOR_INVALID",
            ErrorCode::AuditStorageUnavailable => "AUDIT_STORAGE_UNAVAILABLE",
            ErrorCode::AuditUnavailable => "AUDIT_UNAVAILABLE",
            ErrorCode::AuditRecordFailed => "AUDIT_RECORD_FAILED",
            ErrorCode::AuditConflict => "AUDIT_CONFLICT",
            ErrorCode::ProfileVersionUnavailable => "PROFILE_VERSION_UNAVAILABLE",
            ErrorCode::RuntimeProfileNotFound => "RUNTIME_PROFILE_NOT_FOUND",
            ErrorCode::RuntimeProfileDisabled => "RUNTIME_PROFILE_DISABLED",
            ErrorCode::WorkflowVersionDisabled => "WORKFLOW_VERSION_DISABLED",
            ErrorCode::WorkflowVersionTagInUse => "WORKFLOW_VERSION_TAG_IN_USE",
            ErrorCode::WorkflowRegistrationConflict => "WORKFLOW_REGISTRATION_CONFLICT",
            ErrorCode::RuntimeProfileScopeDenied => "RUNTIME_PROFILE_SCOPE_DENIED",
            ErrorCode::RuntimeProfileConflict => "RUNTIME_PROFILE_CONFLICT",
            ErrorCode::SecretReferenceNotFound => "SECRET_REFERENCE_NOT_FOUND",
            ErrorCode::SecretVersionRevoked => "SECRET_VERSION_REVOKED",
            ErrorCode::SecretProviderUnavailable => "SECRET_PROVIDER_UNAVAILABLE",
            ErrorCode::SecretResolutionLimitExceeded => "SECRET_RESOLUTION_LIMIT_EXCEEDED",
            ErrorCode::PreviewExpired => "PREVIEW_EXPIRED",
            ErrorCode::RestartIdentityConflict => "RESTART_IDENTITY_CONFLICT",
            ErrorCode::NodeFailed => "NODE_FAILED",
            ErrorCode::NodeTimeout => "NODE_TIMEOUT",
            ErrorCode::RetryExpired => "RETRY_EXPIRED",
            ErrorCode::RetryNonRetryable => "RETRY_NON_RETRYABLE",
            ErrorCode::ExtensionVersionUnavailable => "EXTENSION_VERSION_UNAVAILABLE",
            ErrorCode::ExtensionStateIncompatible => "EXTENSION_STATE_INCOMPATIBLE",
            ErrorCode::ExtensionWaitRejected => "EXTENSION_WAIT_REJECTED",
            ErrorCode::ExtensionStateTooLarge => "EXTENSION_STATE_TOO_LARGE",
            ErrorCode::ExtensionNotInstalled => "EXTENSION_NOT_INSTALLED",
            ErrorCode::ExtensionUnavailable => "EXTENSION_UNAVAILABLE",
            ErrorCode::CodeVersionUnsupported => "CODE_VERSION_UNSUPPORTED",
            ErrorCode::PluginSidecarUntrustedUnsupported => "PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED",
            ErrorCode::PluginProtocolError => "PLUGIN_PROTOCOL_ERROR",
            ErrorCode::PinnedDependencyUnavailable => "PINNED_DEPENDENCY_UNAVAILABLE",
            ErrorCode::PinnedDependencyMismatch => "PINNED_DEPENDENCY_MISMATCH",
            ErrorCode::DeadlineExpired => "DEADLINE_EXPIRED",
            ErrorCode::Cancelled => "CANCELLED",
            ErrorCode::NodePanic => "NODE_PANIC",
            ErrorCode::AdapterNotConfigured => "ADAPTER_NOT_CONFIGURED",
            ErrorCode::AdapterFailed => "ADAPTER_FAILED",
            ErrorCode::StoreFailed => "STORE_FAILED",
            ErrorCode::QueueFailed => "QUEUE_FAILED",
            ErrorCode::PolicyRejected => "POLICY_REJECTED",
            ErrorCode::ScopeInvalid => "SCOPE_INVALID",
            ErrorCode::ScopeNotFound => "SCOPE_NOT_FOUND",
            ErrorCode::ScheduleNotFound => "SCHEDULE_NOT_FOUND",
            ErrorCode::ScheduleRevisionConflict => "SCHEDULE_REVISION_CONFLICT",
            ErrorCode::SchedulesUnavailable => "SCHEDULES_UNAVAILABLE",
            ErrorCode::SchedulePolicyUnsupported => "SCHEDULE_POLICY_UNSUPPORTED",
            ErrorCode::ScheduleBackfillTooLarge => "SCHEDULE_BACKFILL_TOO_LARGE",
            ErrorCode::ScheduleTriggerConflict => "SCHEDULE_TRIGGER_CONFLICT",
            ErrorCode::ScheduleBackfillBusy => "SCHEDULE_BACKFILL_BUSY",
            ErrorCode::BuildNotRegistered => "BUILD_NOT_REGISTERED",
            ErrorCode::BuildStateInvalid => "BUILD_STATE_INVALID",
            ErrorCode::BuildInUse => "BUILD_IN_USE",
            ErrorCode::RolloutPolicyInvalid => "ROLLOUT_POLICY_INVALID",
            ErrorCode::NoCompatibleBuild => "NO_COMPATIBLE_BUILD",
            ErrorCode::DeploymentLimitExceeded => "DEPLOYMENT_LIMIT_EXCEEDED",
            ErrorCode::DeploymentRevisionConflict => "DEPLOYMENT_REVISION_CONFLICT",
            ErrorCode::DeploymentRegistryUnavailable => "DEPLOYMENT_REGISTRY_UNAVAILABLE",
            ErrorCode::AuthorizationDenied => "AUTHORIZATION_DENIED",
            ErrorCode::AuthorizationUnavailable => "AUTHORIZATION_UNAVAILABLE",
            ErrorCode::ArtifactNotFound => "ARTIFACT_NOT_FOUND",
            ErrorCode::ArtifactScopeDenied => "ARTIFACT_SCOPE_DENIED",
            ErrorCode::ArtifactCorrupt => "ARTIFACT_CORRUPT",
            ErrorCode::ArtifactExpired => "ARTIFACT_EXPIRED",
            ErrorCode::ArtifactQuotaExceeded => "ARTIFACT_QUOTA_EXCEEDED",
            ErrorCode::ArtifactProviderUnavailable => "ARTIFACT_PROVIDER_UNAVAILABLE",
            ErrorCode::ArtifactWriteCancelled => "ARTIFACT_WRITE_CANCELLED",
            ErrorCode::ArtifactAlreadyPublished => "ARTIFACT_ALREADY_PUBLISHED",
            ErrorCode::ArchiveAuditUnavailable => "ARCHIVE_AUDIT_UNAVAILABLE",
            ErrorCode::ArchiveCommandConflict => "ARCHIVE_COMMAND_CONFLICT",
            ErrorCode::ArchiveCorrupt => "ARCHIVE_CORRUPT",
            ErrorCode::ArchiveCursorInvalid => "ARCHIVE_CURSOR_INVALID",
            ErrorCode::ArchiveIncompatible => "ARCHIVE_INCOMPATIBLE",
            ErrorCode::ArchiveInvalidRequest => "ARCHIVE_INVALID_REQUEST",
            ErrorCode::ArchiveNotFound => "ARCHIVE_NOT_FOUND",
            ErrorCode::ArchivePermissionDenied => "ARCHIVE_PERMISSION_DENIED",
            ErrorCode::ArchiveQuotaExceeded => "ARCHIVE_QUOTA_EXCEEDED",
            ErrorCode::ArchiveUnavailable => "ARCHIVE_UNAVAILABLE",
            ErrorCode::PurgeBlocked => "PURGE_BLOCKED",
            ErrorCode::SchemaDriftRejected => "SCHEMA_DRIFT_REJECTED",
            ErrorCode::QualityGateFailed => "QUALITY_GATE_FAILED",
            ErrorCode::DestinationUnavailable => "DESTINATION_UNAVAILABLE",
            ErrorCode::LoadTimeout => "LOAD_TIMEOUT",
            ErrorCode::FencingTokenStale => "FENCING_TOKEN_STALE",
            ErrorCode::FencingTokenUnknown => "FENCING_TOKEN_UNKNOWN",
            ErrorCode::BatchKeyContentMismatch => "BATCH_KEY_CONTENT_MISMATCH",
            ErrorCode::BatchAlreadyCommitted => "BATCH_ALREADY_COMMITTED",
            ErrorCode::StagingNotFound => "STAGING_NOT_FOUND",
            ErrorCode::CheckpointBehindRetention => "CHECKPOINT_BEHIND_RETENTION",
            ErrorCode::EpochFenced => "EPOCH_FENCED",
            ErrorCode::PositionNotComparable => "POSITION_NOT_COMPARABLE",
            ErrorCode::SourceVersionCrossed => "SOURCE_VERSION_CROSSED",
            ErrorCode::ShardUnassigned => "SHARD_UNASSIGNED",
            ErrorCode::SourceUnavailable => "SOURCE_UNAVAILABLE",
            ErrorCode::SubscriptionLost => "SUBSCRIPTION_LOST",
            ErrorCode::ConsumerCancelled => "CONSUMER_CANCELLED",
            ErrorCode::BatchLimitExceeded => "BATCH_LIMIT_EXCEEDED",
            ErrorCode::NodePaused => "NODE_PAUSED",
            ErrorCode::TerminateRejected => "TERMINATE_REJECTED",
            ErrorCode::PayloadTooLarge => "PAYLOAD_TOO_LARGE",
            ErrorCode::PayloadTooDeep => "PAYLOAD_TOO_DEEP",
            ErrorCode::WorkflowCallDepthExceeded => "WORKFLOW_CALL_DEPTH_EXCEEDED",
            ErrorCode::WorkflowCircuitOpen => "FLEKTOR.WORKFLOW.CIRCUIT_OPEN",
            ErrorCode::WorkflowCircuitStore => "FLEKTOR.WORKFLOW.CIRCUIT_STORE",
            ErrorCode::PromiseConflict => "PROMISE_CONFLICT",
            ErrorCode::PromiseDurabilityUnavailable => "PROMISE_DURABILITY_UNAVAILABLE",
            ErrorCode::PromiseAlreadySettled => "PROMISE_ALREADY_SETTLED",
            ErrorCode::PromiseNotFound => "PROMISE_NOT_FOUND",
            ErrorCode::PromiseNotSettleable => "PROMISE_NOT_SETTLEABLE",
            ErrorCode::PromiseRateLimited => "PROMISE_RATE_LIMITED",
            ErrorCode::PromiseUnauthorized => "PROMISE_UNAUTHORIZED",
            ErrorCode::PromiseExpired => "PROMISE_EXPIRED",
            ErrorCode::CombinatorTooLarge => "COMBINATOR_TOO_LARGE",
            ErrorCode::CombinatorTooDeep => "COMBINATOR_TOO_DEEP",
            ErrorCode::CombinatorInvalid => "COMBINATOR_INVALID",
            ErrorCode::HumanTaskNotFound => "HUMAN_TASK_NOT_FOUND",
            ErrorCode::HumanTaskAlreadyCompleted => "HUMAN_TASK_ALREADY_COMPLETED",
            ErrorCode::HumanTaskNotAwaiting => "HUMAN_TASK_NOT_AWAITING",
            ErrorCode::HumanTaskInputInvalid => "HUMAN_TASK_INPUT_INVALID",
            ErrorCode::HumanTaskUnauthorized => "HUMAN_TASK_UNAUTHORIZED",
            ErrorCode::HumanTaskExpired => "HUMAN_TASK_EXPIRED",
            ErrorCode::HumanTaskLimitExceeded => "HUMAN_TASK_LIMIT_EXCEEDED",
            ErrorCode::MissingTransitionTimestamp => "MISSING_TRANSITION_TIMESTAMP",
            ErrorCode::FeatureDecisionInvalid => "FEATURE_DECISION_INVALID",
            ErrorCode::FeatureDecisionIncompatible => "FEATURE_DECISION_INCOMPATIBLE",
            ErrorCode::FeatureDecisionConflict => "FEATURE_DECISION_CONFLICT",
            ErrorCode::Internal => "INTERNAL",
        }
    }

    /// All stable error codes in declaration order.
    pub const ALL: [ErrorCode; 193] = [
        ErrorCode::InvalidWorkflow,
        ErrorCode::UnsupportedOperator,
        ErrorCode::OperatorUnavailable,
        ErrorCode::InvalidInput,
        ErrorCode::OutputSchemaViolation,
        ErrorCode::RepeatLimitExhausted,
        ErrorCode::LifecycleHookFailed,
        ErrorCode::ExecutionNotFound,
        ErrorCode::ExecutionResultConsumed,
        ErrorCode::ExecutionResultExpired,
        ErrorCode::ExecutionResultNotOwned,
        ErrorCode::ExecutionStateInvalid,
        ErrorCode::ExecutionHistoryLimit,
        ErrorCode::HistoryNotRetained,
        ErrorCode::ExecutionConflict,
        ErrorCode::MigrationNotAvailable,
        ErrorCode::MigrationPlanStale,
        ErrorCode::MigrationBlocked,
        ErrorCode::MigrationCommandConflict,
        ErrorCode::MigrationFenceStale,
        ErrorCode::MigrationUnsupported,
        ErrorCode::HostAdmissionPaused,
        ErrorCode::TenantQuotaExceeded,
        ErrorCode::HostBacklogPressure,
        ErrorCode::HostMemoryPressure,
        ErrorCode::HostQueueFull,
        ErrorCode::SourceBindingDisabled,
        ErrorCode::AdminRevisionConflict,
        ErrorCode::AdminCommandConflict,
        ErrorCode::AdminRateLimited,
        ErrorCode::AdminAuditUnavailable,
        ErrorCode::AdminUnavailable,
        ErrorCode::PendingGateNotAdmissible,
        ErrorCode::AttachTimeout,
        ErrorCode::EntityLocked,
        ErrorCode::EntityConflict,
        ErrorCode::StateConflict,
        ErrorCode::StateRevisionGone,
        ErrorCode::StateKeyNotHydrated,
        ErrorCode::InboxFull,
        ErrorCode::MessageTargetNotFound,
        ErrorCode::MessageTargetTerminal,
        ErrorCode::MessagePayloadTooLarge,
        ErrorCode::MessageInflightLimitExceeded,
        ErrorCode::MessageIdempotencyConflict,
        ErrorCode::MessageUpdateNotFound,
        ErrorCode::MessageHandlerUnavailable,
        ErrorCode::DurableAuthorityRequired,
        ErrorCode::CommandNotFound,
        ErrorCode::CommandAlreadyTerminal,
        ErrorCode::IdempotencyConflict,
        ErrorCode::IdempotencyRequired,
        ErrorCode::RetentionViolation,
        ErrorCode::RestartNotTerminal,
        ErrorCode::JournalRangeUnavailable,
        ErrorCode::JournalBoundaryInvalid,
        ErrorCode::DanglingEffect,
        ErrorCode::DefinitionFingerprintMismatch,
        ErrorCode::OutputNotRetained,
        ErrorCode::CapabilityIncompatible,
        ErrorCode::CapabilityUnavailable,
        ErrorCode::DependencySaturated,
        ErrorCode::AuditEventInvalid,
        ErrorCode::AuditEventConflict,
        ErrorCode::AuditQueryInvalid,
        ErrorCode::AuditCursorInvalid,
        ErrorCode::AuditStorageUnavailable,
        ErrorCode::AuditUnavailable,
        ErrorCode::AuditRecordFailed,
        ErrorCode::AuditConflict,
        ErrorCode::ProfileVersionUnavailable,
        ErrorCode::RuntimeProfileNotFound,
        ErrorCode::RuntimeProfileDisabled,
        ErrorCode::WorkflowVersionDisabled,
        ErrorCode::WorkflowVersionTagInUse,
        ErrorCode::WorkflowRegistrationConflict,
        ErrorCode::RuntimeProfileScopeDenied,
        ErrorCode::RuntimeProfileConflict,
        ErrorCode::SecretReferenceNotFound,
        ErrorCode::SecretVersionRevoked,
        ErrorCode::SecretProviderUnavailable,
        ErrorCode::SecretResolutionLimitExceeded,
        ErrorCode::PreviewExpired,
        ErrorCode::RestartIdentityConflict,
        ErrorCode::NodeFailed,
        ErrorCode::NodeTimeout,
        ErrorCode::RetryExpired,
        ErrorCode::RetryNonRetryable,
        ErrorCode::ExtensionVersionUnavailable,
        ErrorCode::ExtensionStateIncompatible,
        ErrorCode::ExtensionWaitRejected,
        ErrorCode::ExtensionStateTooLarge,
        ErrorCode::ExtensionNotInstalled,
        ErrorCode::ExtensionUnavailable,
        ErrorCode::CodeVersionUnsupported,
        ErrorCode::PluginSidecarUntrustedUnsupported,
        ErrorCode::PluginProtocolError,
        ErrorCode::PinnedDependencyUnavailable,
        ErrorCode::PinnedDependencyMismatch,
        ErrorCode::DeadlineExpired,
        ErrorCode::Cancelled,
        ErrorCode::NodePanic,
        ErrorCode::AdapterNotConfigured,
        ErrorCode::AdapterFailed,
        ErrorCode::StoreFailed,
        ErrorCode::QueueFailed,
        ErrorCode::PolicyRejected,
        ErrorCode::ScopeInvalid,
        ErrorCode::ScopeNotFound,
        ErrorCode::ScheduleNotFound,
        ErrorCode::ScheduleRevisionConflict,
        ErrorCode::SchedulesUnavailable,
        ErrorCode::SchedulePolicyUnsupported,
        ErrorCode::ScheduleBackfillTooLarge,
        ErrorCode::ScheduleTriggerConflict,
        ErrorCode::ScheduleBackfillBusy,
        ErrorCode::BuildNotRegistered,
        ErrorCode::BuildStateInvalid,
        ErrorCode::BuildInUse,
        ErrorCode::RolloutPolicyInvalid,
        ErrorCode::NoCompatibleBuild,
        ErrorCode::DeploymentLimitExceeded,
        ErrorCode::DeploymentRevisionConflict,
        ErrorCode::DeploymentRegistryUnavailable,
        ErrorCode::AuthorizationDenied,
        ErrorCode::AuthorizationUnavailable,
        ErrorCode::ArtifactNotFound,
        ErrorCode::ArtifactScopeDenied,
        ErrorCode::ArtifactCorrupt,
        ErrorCode::ArtifactExpired,
        ErrorCode::ArtifactQuotaExceeded,
        ErrorCode::ArtifactProviderUnavailable,
        ErrorCode::ArtifactWriteCancelled,
        ErrorCode::ArtifactAlreadyPublished,
        ErrorCode::ArchiveAuditUnavailable,
        ErrorCode::ArchiveCommandConflict,
        ErrorCode::ArchiveCorrupt,
        ErrorCode::ArchiveCursorInvalid,
        ErrorCode::ArchiveIncompatible,
        ErrorCode::ArchiveInvalidRequest,
        ErrorCode::ArchiveNotFound,
        ErrorCode::ArchivePermissionDenied,
        ErrorCode::ArchiveQuotaExceeded,
        ErrorCode::ArchiveUnavailable,
        ErrorCode::PurgeBlocked,
        ErrorCode::SchemaDriftRejected,
        ErrorCode::QualityGateFailed,
        ErrorCode::DestinationUnavailable,
        ErrorCode::LoadTimeout,
        ErrorCode::FencingTokenStale,
        ErrorCode::FencingTokenUnknown,
        ErrorCode::BatchKeyContentMismatch,
        ErrorCode::BatchAlreadyCommitted,
        ErrorCode::StagingNotFound,
        ErrorCode::CheckpointBehindRetention,
        ErrorCode::EpochFenced,
        ErrorCode::PositionNotComparable,
        ErrorCode::SourceVersionCrossed,
        ErrorCode::ShardUnassigned,
        ErrorCode::SourceUnavailable,
        ErrorCode::SubscriptionLost,
        ErrorCode::ConsumerCancelled,
        ErrorCode::BatchLimitExceeded,
        ErrorCode::NodePaused,
        ErrorCode::TerminateRejected,
        ErrorCode::PayloadTooLarge,
        ErrorCode::PayloadTooDeep,
        ErrorCode::WorkflowCallDepthExceeded,
        ErrorCode::WorkflowCircuitOpen,
        ErrorCode::WorkflowCircuitStore,
        ErrorCode::PromiseConflict,
        ErrorCode::PromiseDurabilityUnavailable,
        ErrorCode::PromiseAlreadySettled,
        ErrorCode::PromiseNotFound,
        ErrorCode::PromiseNotSettleable,
        ErrorCode::PromiseRateLimited,
        ErrorCode::PromiseUnauthorized,
        ErrorCode::PromiseExpired,
        ErrorCode::CombinatorTooLarge,
        ErrorCode::CombinatorTooDeep,
        ErrorCode::CombinatorInvalid,
        ErrorCode::HumanTaskNotFound,
        ErrorCode::HumanTaskAlreadyCompleted,
        ErrorCode::HumanTaskNotAwaiting,
        ErrorCode::HumanTaskInputInvalid,
        ErrorCode::HumanTaskUnauthorized,
        ErrorCode::HumanTaskExpired,
        ErrorCode::HumanTaskLimitExceeded,
        ErrorCode::MissingTransitionTimestamp,
        ErrorCode::FeatureDecisionInvalid,
        ErrorCode::FeatureDecisionIncompatible,
        ErrorCode::FeatureDecisionConflict,
        ErrorCode::Internal,
    ];

    /// Parses a wire code, mapping unknown values to [`ErrorCode::Internal`].
    pub fn from_wire(code: &str) -> Self {
        Self::ALL
            .iter()
            .copied()
            .find(|candidate| candidate.as_str() == code)
            .unwrap_or(Self::Internal)
    }

    /// Returns a broad diagnostic category for codes that have one.
    pub const fn category(self) -> Option<&'static str> {
        Some(match self {
            Self::ArtifactWriteCancelled | Self::Cancelled | Self::ConsumerCancelled => "cancelled",
            Self::ArtifactAlreadyPublished
            | Self::ArchiveCommandConflict
            | Self::AuditEventConflict
            | Self::AuditConflict
            | Self::ArtifactQuotaExceeded
            | Self::BatchAlreadyCommitted
            | Self::BatchKeyContentMismatch
            | Self::CapabilityIncompatible
            | Self::CodeVersionUnsupported
            | Self::CommandAlreadyTerminal
            | Self::DefinitionFingerprintMismatch
            | Self::EntityConflict
            | Self::EntityLocked
            | Self::EpochFenced
            | Self::ExecutionConflict
            | Self::ExecutionResultConsumed
            | Self::MigrationPlanStale
            | Self::MigrationBlocked
            | Self::MigrationFenceStale
            | Self::MigrationCommandConflict
            | Self::AdminRevisionConflict
            | Self::AdminCommandConflict
            | Self::ExtensionStateIncompatible
            | Self::FeatureDecisionConflict
            | Self::FeatureDecisionIncompatible
            | Self::FencingTokenStale
            | Self::FencingTokenUnknown
            | Self::HumanTaskAlreadyCompleted
            | Self::HumanTaskNotAwaiting
            | Self::IdempotencyConflict
            | Self::MessageIdempotencyConflict
            | Self::MessageTargetTerminal
            | Self::NodePaused
            | Self::PendingGateNotAdmissible
            | Self::PositionNotComparable
            | Self::PurgeBlocked
            | Self::PromiseAlreadySettled
            | Self::PromiseConflict
            | Self::RestartIdentityConflict
            | Self::RestartNotTerminal
            | Self::ScheduleRevisionConflict
            | Self::DeploymentRevisionConflict
            | Self::SourceBindingDisabled
            | Self::BuildInUse
            | Self::ScheduleTriggerConflict
            | Self::RuntimeProfileConflict
            | Self::SourceVersionCrossed
            | Self::StateConflict
            | Self::StateRevisionGone
            | Self::WorkflowVersionDisabled
            | Self::WorkflowVersionTagInUse
            | Self::WorkflowRegistrationConflict => "conflict",
            Self::WorkflowCircuitOpen => "rejected",
            Self::AdapterFailed
            | Self::ArtifactCorrupt
            | Self::ArchiveCorrupt
            | Self::DanglingEffect
            | Self::Internal
            | Self::LifecycleHookFailed
            | Self::NodeFailed
            | Self::NodePanic
            | Self::PluginProtocolError
            | Self::QueueFailed
            | Self::ExecutionStateInvalid
            | Self::StoreFailed => "internal",
            Self::AdminRateLimited
            | Self::TenantQuotaExceeded
            | Self::ArchiveQuotaExceeded
            | Self::PromiseRateLimited
            | Self::RetryExpired
            | Self::RetryNonRetryable => "retry",
            Self::ArtifactExpired
            | Self::AttachTimeout
            | Self::DeadlineExpired
            | Self::HumanTaskExpired
            | Self::LoadTimeout
            | Self::NodeTimeout
            | Self::PreviewExpired
            | Self::PromiseExpired => "timeout",
            Self::AdapterNotConfigured
            | Self::ArtifactNotFound
            | Self::ArtifactProviderUnavailable
            | Self::AdminAuditUnavailable
            | Self::AdminUnavailable
            | Self::ArchiveAuditUnavailable
            | Self::ArchiveNotFound
            | Self::ArchiveUnavailable
            | Self::AuditStorageUnavailable
            | Self::AuditRecordFailed
            | Self::AuditUnavailable
            | Self::AuthorizationUnavailable
            | Self::CapabilityUnavailable
            | Self::DependencySaturated
            | Self::CommandNotFound
            | Self::DestinationUnavailable
            | Self::DurableAuthorityRequired
            | Self::PromiseDurabilityUnavailable
            | Self::HostAdmissionPaused
            | Self::HostBacklogPressure
            | Self::HostMemoryPressure
            | Self::HostQueueFull
            | Self::ExecutionNotFound
            | Self::ExecutionResultExpired
            | Self::ExecutionResultNotOwned
            | Self::MigrationNotAvailable
            | Self::MigrationUnsupported
            | Self::ExtensionNotInstalled
            | Self::ExtensionUnavailable
            | Self::ExtensionVersionUnavailable
            | Self::PluginSidecarUntrustedUnsupported
            | Self::PinnedDependencyUnavailable
            | Self::PinnedDependencyMismatch
            | Self::HumanTaskNotFound
            | Self::InboxFull
            | Self::JournalRangeUnavailable
            | Self::MessageHandlerUnavailable
            | Self::MessageInflightLimitExceeded
            | Self::MessageTargetNotFound
            | Self::MessageUpdateNotFound
            | Self::HistoryNotRetained
            | Self::OperatorUnavailable
            | Self::OutputNotRetained
            | Self::ProfileVersionUnavailable
            | Self::PromiseNotFound
            | Self::RuntimeProfileDisabled
            | Self::RuntimeProfileNotFound
            | Self::ScheduleNotFound
            | Self::SchedulesUnavailable
            | Self::DeploymentRegistryUnavailable
            | Self::WorkflowCircuitStore
            | Self::BuildNotRegistered
            | Self::NoCompatibleBuild
            | Self::ScheduleBackfillBusy
            | Self::ScopeNotFound
            | Self::SecretProviderUnavailable
            | Self::SecretReferenceNotFound
            | Self::ShardUnassigned
            | Self::SourceUnavailable
            | Self::StagingNotFound
            | Self::StateKeyNotHydrated
            | Self::SubscriptionLost => "unavailable",
            Self::ArtifactScopeDenied
            | Self::ArchiveCursorInvalid
            | Self::ArchiveIncompatible
            | Self::ArchiveInvalidRequest
            | Self::ArchivePermissionDenied
            | Self::AuditCursorInvalid
            | Self::AuditEventInvalid
            | Self::AuditQueryInvalid
            | Self::AuthorizationDenied
            | Self::BatchLimitExceeded
            | Self::CheckpointBehindRetention
            | Self::CombinatorInvalid
            | Self::CombinatorTooDeep
            | Self::CombinatorTooLarge
            | Self::ExtensionStateTooLarge
            | Self::ExtensionWaitRejected
            | Self::FeatureDecisionInvalid
            | Self::HumanTaskInputInvalid
            | Self::HumanTaskLimitExceeded
            | Self::HumanTaskUnauthorized
            | Self::IdempotencyRequired
            | Self::InvalidInput
            | Self::InvalidWorkflow
            | Self::ExecutionHistoryLimit
            | Self::JournalBoundaryInvalid
            | Self::MessagePayloadTooLarge
            | Self::MissingTransitionTimestamp
            | Self::OutputSchemaViolation
            | Self::PayloadTooDeep
            | Self::PayloadTooLarge
            | Self::WorkflowCallDepthExceeded
            | Self::PolicyRejected
            | Self::RolloutPolicyInvalid
            | Self::DeploymentLimitExceeded
            | Self::BuildStateInvalid
            | Self::PromiseNotSettleable
            | Self::PromiseUnauthorized
            | Self::QualityGateFailed
            | Self::RepeatLimitExhausted
            | Self::RetentionViolation
            | Self::RuntimeProfileScopeDenied
            | Self::SchemaDriftRejected
            | Self::ScopeInvalid
            | Self::SecretResolutionLimitExceeded
            | Self::SecretVersionRevoked
            | Self::SchedulePolicyUnsupported
            | Self::ScheduleBackfillTooLarge
            | Self::TerminateRejected
            | Self::UnsupportedOperator => "validation",
        })
    }
}

impl Display for ErrorCode {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Workflow execution phase associated with an error.
#[allow(missing_docs)]
pub enum ErrorPhase {
    Validation,
    Planning,
    InputResolution,
    NodeRun,
    Persistence,
    Dispatch,
    Compensation,
}

impl ErrorPhase {
    /// Returns the stable serialized spelling of this phase.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Validation => "validation",
            Self::Planning => "planning",
            Self::InputResolution => "input_resolution",
            Self::NodeRun => "node_run",
            Self::Persistence => "persistence",
            Self::Dispatch => "dispatch",
            Self::Compensation => "compensation",
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::{ERROR_CONTRACT_VERSION, ErrorCode, ErrorPhase};
    use crate::domain::utils::Version;

    #[test]
    fn every_error_code_round_trips_through_wire() {
        // Arrange
        let codes = ErrorCode::ALL;

        // Act
        let round_tripped = codes.map(|code| ErrorCode::from_wire(code.as_str()));

        // Assert
        assert_eq!(round_tripped, codes);
    }

    #[test]
    fn unknown_wire_error_code_is_internal() {
        // Arrange
        let wire = "UNKNOWN";

        // Act
        let parsed = ErrorCode::from_wire(wire);

        // Assert
        assert_eq!(parsed, ErrorCode::Internal);
    }

    #[test]
    fn classification_predicates_use_one_classification() {
        // Arrange
        let code = ErrorCode::LoadTimeout;

        // Act
        let class = code.class();

        // Assert
        assert!(class.retryable && class.terminal && !class.pausable);
        assert_eq!(code.is_retryable(), class.retryable);
        assert_eq!(code.is_terminal(), class.terminal);
        assert_eq!(code.is_pausable(), class.pausable);
    }

    #[test]
    fn admission_pause_is_retryable_and_admin_conflicts_are_conflict_errors() {
        // Arrange
        let admission = ErrorCode::HostAdmissionPaused;
        let revision = ErrorCode::AdminRevisionConflict;

        // Act
        let admission_class = admission.class();
        let revision_class = revision.class();

        // Assert
        assert!(admission_class.retryable);
        assert!(revision_class.retryable);
        assert_eq!(admission.category(), Some("unavailable"));
        assert_eq!(revision.category(), Some("conflict"));
        assert_eq!(admission.as_str(), "HOST_ADMISSION_PAUSED");
        assert_eq!(revision.as_str(), "ADMIN_REVISION_CONFLICT");
    }

    #[test]
    fn workflow_version_lifecycle_errors_are_terminal_conflicts() {
        // Arrange
        let errors = [
            ErrorCode::WorkflowVersionDisabled,
            ErrorCode::WorkflowVersionTagInUse,
            ErrorCode::WorkflowRegistrationConflict,
        ];

        // Act
        let classifications = errors.map(|error| (error.category(), error.class()));

        // Assert
        assert!(classifications.iter().all(|(category, class)| {
            *category == Some("conflict") && !class.retryable && class.terminal && !class.pausable
        }));
    }

    #[test]
    fn workflow_circuit_errors_have_stable_namespaced_classifications() {
        assert_eq!(
            ErrorCode::from_wire("FLEKTOR.WORKFLOW.CIRCUIT_OPEN"),
            ErrorCode::WorkflowCircuitOpen
        );
        assert_eq!(
            ErrorCode::from_wire("FLEKTOR.WORKFLOW.CIRCUIT_STORE"),
            ErrorCode::WorkflowCircuitStore
        );
        assert_eq!(ErrorCode::WorkflowCircuitOpen.category(), Some("rejected"));
        assert_eq!(
            ErrorCode::WorkflowCircuitStore.category(),
            Some("unavailable")
        );
        assert!(ErrorCode::WorkflowCircuitOpen.is_terminal());
        assert!(!ErrorCode::WorkflowCircuitOpen.is_retryable());
        assert!(ErrorCode::WorkflowCircuitStore.is_retryable());
        assert_eq!(
            serde_json::to_string(&ErrorCode::WorkflowCircuitOpen).unwrap(),
            "\"FLEKTOR.WORKFLOW.CIRCUIT_OPEN\""
        );
    }

    #[test]
    fn every_error_code_has_a_class_and_wire_name() {
        // Arrange
        let codes = ErrorCode::ALL;

        // Act
        let described = codes.map(|code| {
            let class = code.class();
            (
                code.is_retryable() == class.retryable,
                code.is_terminal() == class.terminal,
                code.is_pausable() == class.pausable,
                !code.as_str().is_empty(),
                code.to_string() == code.as_str(),
            )
        });

        // Assert
        assert_eq!(codes.len(), 193);
        assert!(
            described
                .iter()
                .all(|checks| *checks == (true, true, true, true, true)),
            "{described:?}"
        );
    }

    #[test]
    fn pinned_dependency_errors_are_pausable_and_non_terminal() {
        // Arrange
        let errors = [
            ErrorCode::PinnedDependencyUnavailable,
            ErrorCode::PinnedDependencyMismatch,
        ];

        // Act
        let classes = errors.map(ErrorCode::class);

        // Assert
        assert!(
            classes
                .iter()
                .all(|class| { !class.retryable && !class.terminal && class.pausable })
        );
    }

    #[test]
    fn feature_decision_errors_match_the_versioned_error_registry() {
        // Arrange
        let contract: serde_json::Value =
            serde_json::from_str(include_str!("errors.json")).expect("error contract");
        let registry = contract["errors"].as_array().expect("error registry");

        // Act
        let decisions = [
            (ErrorCode::FeatureDecisionInvalid, "validation"),
            (ErrorCode::FeatureDecisionIncompatible, "conflict"),
            (ErrorCode::FeatureDecisionConflict, "conflict"),
        ]
        .map(|(code, category)| {
            let entry = registry
                .iter()
                .find(|entry| entry["code"] == code.as_str())
                .expect("feature decision error in registry");
            (
                entry["category"] == category,
                entry["retryable"] == false,
                entry["terminal"] == true,
                entry["pausable"] == false,
                entry["since"]["major"] == 1,
                entry["since"]["minor"] == 0,
            )
        });

        // Assert
        assert!(
            decisions
                .iter()
                .all(|metadata| *metadata == (true, true, true, true, true, true))
        );
    }

    #[test]
    fn unavailable_errors_match_the_versioned_error_registry() {
        // Arrange
        let contract: serde_json::Value =
            serde_json::from_str(include_str!("errors.json")).expect("error contract");
        let registry = contract["errors"].as_array().expect("error registry");

        // Act
        let unavailable = [
            (ErrorCode::OperatorUnavailable, "OPERATOR_UNAVAILABLE"),
            (ErrorCode::CapabilityUnavailable, "CAPABILITY_UNAVAILABLE"),
        ]
        .map(|(code, name)| {
            let entry = registry
                .iter()
                .find(|entry| entry["code"] == name)
                .expect("unavailable error in registry");
            (
                code.as_str() == name,
                entry["category"] == "unavailable",
                entry["retryable"] == false,
                entry["terminal"] == true,
                entry["pausable"] == false,
                entry["since"]["major"] == 1,
                entry["since"]["minor"] == 0,
                ERROR_CONTRACT_VERSION == Version::new(1, 0, 0),
            )
        });

        // Assert
        assert!(
            unavailable
                .iter()
                .all(|metadata| *metadata == (true, true, true, true, true, true, true, true))
        );
    }

    #[test]
    fn every_engine_error_matches_the_scoped_contract_registry() {
        // Arrange
        let contract: serde_json::Value =
            serde_json::from_str(include_str!("errors.json")).expect("error contract");
        let registry = contract["errors"].as_array().expect("error registry");

        // Act
        let engine_entries = registry
            .iter()
            .filter(|entry| entry["scope"] == "engine")
            .filter(|entry| {
                entry["code"]
                    .as_str()
                    .is_some_and(|code| !code.starts_with("FLEKTOR.KERNEL."))
            })
            .collect::<Vec<_>>();
        let checks = ErrorCode::ALL.map(|code| {
            let entry = engine_entries
                .iter()
                .find(|entry| entry["code"] == code.as_str())
                .unwrap_or_else(|| panic!("engine code {} is registered", code.as_str()));
            let class = code.class();
            (
                entry["category"] == code.category().expect("engine category"),
                entry["retryable"] == class.retryable,
                entry["terminal"] == class.terminal,
                entry["pausable"] == class.pausable,
                entry["description"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty()),
                entry["recommendedAction"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty()),
            )
        });

        // Assert
        assert_eq!(engine_entries.len(), ErrorCode::ALL.len());
        for (code, check) in ErrorCode::ALL.into_iter().zip(checks) {
            assert_eq!(
                check,
                (true, true, true, true, true, true),
                "engine error registry entry does not match {}",
                code.as_str()
            );
        }
    }

    #[test]
    fn error_code_and_phase_round_trip_through_json() {
        // Arrange
        let code = ErrorCode::InvalidWorkflow;
        let phase = ErrorPhase::Compensation;

        // Act
        let encoded_code = serde_json::to_string(&code).unwrap();
        let decoded_code = serde_json::from_str::<ErrorCode>(&encoded_code).unwrap();
        let encoded_phase = serde_json::to_string(&phase).unwrap();
        let decoded_phase = serde_json::from_str::<ErrorPhase>(&encoded_phase).unwrap();

        // Assert
        assert_eq!(encoded_code, "\"INVALID_WORKFLOW\"");
        assert_eq!(decoded_code, ErrorCode::InvalidWorkflow);
        assert_eq!(encoded_phase, "\"compensation\"");
        assert_eq!(decoded_phase, ErrorPhase::Compensation);
    }
}

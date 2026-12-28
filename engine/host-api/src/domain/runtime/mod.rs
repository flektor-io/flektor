//! Runtime-facing domain values for idempotency, protocols, secrets, and tracing.
//!
//! This module contains deterministic identity and negotiation rules without
//! implementing a concrete transport or secret provider.

mod admin;
mod admission;
mod change_class;
mod config;
mod idempotency;
mod protocol;
mod secrets;
mod trace;

pub use admin::{
    AcceptedTokenScope, AdminAuditMode, AdminCommand, AdminCommandBody, AdminCommandId,
    AdminCommandIdentity, AdminOperationKind, AdminReceipt, AdminReceiptDurability, AdminRollback,
    AdminScope, AdminSelector, AdminState, AdminStatusSnapshot, AdmissionPauseEntry,
    AdmissionSnapshot, AdmissionStateView, MAX_ADMIN_CONFIG_SNAPSHOT_BYTES,
    OffboardingArchivePolicy, OffboardingRunningPolicy, QuarantineState, RedactedAdminValue,
    SecretToken, TenantOffboardingCounts, TenantOffboardingPreview, TenantOffboardingReceipt,
    TenantOffboardingStage, TenantOffboardingStageReceipt, TenantQuotaConsumption,
    TenantQuotaLimits, TenantQuotaUsage, TenantUsageSnapshot, TenantUsageWindow,
};
pub use admission::{AdmissionPause, AdmissionSelector, AdmissionState};
pub use change_class::ChangeClass;
pub use config::RuntimeConfigRejection;

pub use idempotency::{
    Idempotency, IdempotencyError, IdempotencyKey, ProfileIdentity, RequestFingerprint,
    RequestIdentity, invocation_effect_key,
};
pub use protocol::{
    MAX_NEGOTIABLE, MIN_INFLIGHT, MIN_NEGOTIABLE, NegotiatedProtocol, PinnedProtocol,
    ProtocolCapability, ProtocolError, ProtocolVersion, ProtocolVersionRange, ResumePolicy,
    VersionRange, WireErrorCode,
};
pub use secrets::{
    PersistenceRedactor, REDACTED_PLACEHOLDER, SecretError, SecretLabels, SecretMode, SecretScope,
    SecretString, SensitiveValue,
};
pub use trace::{TraceContext, TraceError, TraceParent};

#[cfg(test)]
pub(crate) use crate::domain::context::{InvocationTarget, Scope};
#[cfg(test)]
pub(crate) use crate::domain::error::CoreError;
#[cfg(test)]
pub(crate) use std::collections::{BTreeSet, HashMap};
#[cfg(test)]
pub(crate) use std::sync::Arc;

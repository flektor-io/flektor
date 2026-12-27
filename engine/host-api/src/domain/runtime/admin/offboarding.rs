use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::error::CoreError;
use crate::domain::runtime::AdminCommandId;
use crate::domain::utils::Component;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Policy for handling executions that are still running during tenant removal.
pub enum OffboardingRunningPolicy {
    /// Cancel active executions as part of offboarding.
    Cancel,
    /// Wait for active executions to finish before continuing.
    Wait,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Policy for data archives produced during tenant removal.
pub enum OffboardingArchivePolicy {
    /// Export tenant archives before removing registrations and data.
    Export,
    /// Purge tenant archives without exporting them.
    Purge,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Counts of tenant resources included in an offboarding preview.
pub struct TenantOffboardingCounts {
    /// Number of registered workflow definitions.
    pub workflows: u64,
    /// Number of registered entities.
    pub entities: u64,
    /// Number of workflow source bindings.
    pub source_bindings: u64,
    /// Number of executions belonging to the tenant.
    pub executions: u64,
    /// Number of executions currently running.
    pub active_executions: u64,
    /// Number of schedules belonging to the tenant.
    pub schedules: u64,
    /// Whether the tenant has a quota configuration.
    pub quota_configured: bool,
    /// Whether the tenant has a secret allowlist configuration.
    #[serde(default)]
    pub secret_allowlist_configured: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Expiring summary of the tenant data and policies selected for offboarding.
pub struct TenantOffboardingPreview {
    /// Organization selected for offboarding.
    pub organization_id: String,
    /// Identifier used to refer to this preview in a later command.
    pub preview_id: String,
    /// Digest binding the preview to the summarized tenant state.
    pub digest: String,
    /// Time at which the preview was generated.
    pub generated_at: DateTime<Utc>,
    /// Time after which the preview is no longer valid.
    pub expires_at: DateTime<Utc>,
    /// Policy selected for executions that remain active.
    pub running_policy: OffboardingRunningPolicy,
    /// Policy selected for archived tenant data.
    pub archive_policy: OffboardingArchivePolicy,
    /// Resource counts included in the preview.
    pub counts: TenantOffboardingCounts,
}

impl TenantOffboardingPreview {
    /// Validates the identity, digest, expiry, and count invariants of the preview.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.organization_id, "organization_id")?;
        Component::validate(&self.preview_id, "offboarding preview id")?;
        let digest =
            self.digest
                .strip_prefix("sha256:")
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "offboarding preview digest is invalid".into(),
                })?;
        if digest.len() != 64
            || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
            || self.expires_at <= self.generated_at
            || self.counts.active_executions > self.counts.executions
        {
            return Err(CoreError::InvalidCommand {
                reason: "offboarding preview is invalid".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Ordered stages that can be reported while a tenant is being offboarded.
pub enum TenantOffboardingStage {
    /// New work admission has been paused for the tenant.
    AdmissionPaused,
    /// The selected policy for running executions has been applied.
    RunningExecutionsHandled,
    /// Tenant archives have been exported or purged.
    ArchivesHandled,
    /// Workflow, entity, and source registrations have been removed.
    RegistrationsRemoved,
    /// Tenant executions have been purged.
    ExecutionsPurged,
    /// Tenant schedules have been removed.
    SchedulesRemoved,
    /// Tenant quota and usage data have been removed.
    QuotasAndUsageRemoved,
    /// Tenant secret allowlist data has been removed.
    SecretAllowlistRemoved,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Completion evidence for one offboarding stage.
pub struct TenantOffboardingStageReceipt {
    /// Stage that completed.
    pub stage: TenantOffboardingStage,
    /// Time at which the stage completed.
    pub completed_at: DateTime<Utc>,
    /// Number of records affected by the stage.
    pub affected_records: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Final outcome and per-stage evidence for a tenant offboarding command.
pub struct TenantOffboardingReceipt {
    /// Organization that was offboarded.
    pub organization_id: String,
    /// Administrative command identifier for the operation.
    pub command_id: AdminCommandId,
    /// Preview whose policies were applied.
    pub preview_id: String,
    /// Ordered receipts for completed offboarding stages.
    pub stages: Vec<TenantOffboardingStageReceipt>,
    /// Whether every offboarding stage completed.
    pub completed: bool,
}

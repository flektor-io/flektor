use std::fmt::Result as FmtResult;
use std::{
    collections::BTreeSet,
    fmt::{Debug, Formatter},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize, Serializer, de::Deserializer};
use serde_json::Value;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::domain::context::ProductScope;
use crate::domain::deployment::{BuildState, DeploymentBuild, DeploymentId, RolloutPolicy};
use crate::domain::error::CoreError;
use crate::domain::runtime::{
    ChangeClass, OffboardingArchivePolicy, OffboardingRunningPolicy, TenantQuotaLimits,
};
use crate::domain::utils::{Component, Version};
use crate::domain::workflow::validate_version_tag;

pub const MAX_ADMIN_CONFIG_SNAPSHOT_BYTES: usize = 48 * 1024;

#[derive(Clone, PartialEq, Eq)]
pub struct SecretToken(Zeroizing<String>);

impl SecretToken {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    pub fn as_secret_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RedactedAdminValue(Value);

impl RedactedAdminValue {
    pub fn new(value: Value) -> Self {
        Self(value)
    }

    pub fn as_value(&self) -> &Value {
        &self.0
    }
}

impl Debug for RedactedAdminValue {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("[REDACTED]")
    }
}

impl Debug for SecretToken {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("[REDACTED]")
    }
}

impl Serialize for SecretToken {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&format!(
            "sha256:{}",
            hex::encode(Sha256::digest(self.as_secret_str().as_bytes()))
        ))
    }
}

impl<'de> Deserialize<'de> for SecretToken {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer).map(Self::new)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminStatusSnapshot {
    pub admission_paused: bool,
    pub admission_revision: u64,
    pub in_flight: u64,
    pub membership_active: bool,
    pub accepted_tokens_revision: u64,
    pub token_overlap_active: bool,
    pub next_token_not_after: Option<DateTime<Utc>>,
    #[serde(default)]
    pub engine_accepted_tokens_revision: u64,
    #[serde(default)]
    pub engine_token_overlap_active: bool,
    #[serde(default)]
    pub engine_next_token_not_after: Option<DateTime<Utc>>,
    #[serde(default)]
    pub session_revocations_revision: u64,
    #[serde(default)]
    pub egress_policy_revision: u64,
    #[serde(default)]
    pub tenant_egress_policy_revision: u64,
    #[serde(default)]
    pub tenant_operator_allow_set_revision: u64,
    #[serde(default)]
    pub deployment_builds: Vec<DeploymentBuild>,
}

/// Selects the independent authentication boundary whose accepted-token window changes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcceptedTokenScope {
    #[default]
    Admin,
    Engine,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminAuditMode {
    Required,
    BestEffort,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminRollback {
    None,
    ResumeAdmission,
    RecreateHost,
    RestoreWorkflowTag,
    EnableWorkflowVersion,
    DisableWorkflowVersion,
    RestoreRuntimeConfig,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminOperationKind {
    Status,
    ListWorkers,
    ListWorkflowVersions,
    PauseAdmission,
    ResumeAdmission,
    DrainHost,
    MoveWorkflowTag,
    DisableWorkflowVersion,
    EnableWorkflowVersion,
    ApplyConfig,
    RollbackConfig,
    SetAcceptedTokens,
    RevokeSession,
    ApplyEgressPolicy,
    ReprocessQuarantined,
    ListQuarantined,
    DeploymentRead,
    SetRolloutPolicy,
    SetBuildState,
    SetTenantQuota,
    TenantUsageRead,
    TenantOperatorAllowSetRead,
    TenantEgressPolicyRead,
    TenantOffboardingPreview,
    TenantOffboardingReceiptRead,
    OffboardOrganization,
    SetTenantOperatorAllowSet,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuarantineState {
    Quarantined,
    Processing,
    Reprocessed,
    Failed,
}

impl QuarantineState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Quarantined => "quarantined",
            Self::Processing => "processing",
            Self::Reprocessed => "reprocessed",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum AdminCommandBody {
    PauseAdmission {
        max_duration_ms: Option<u64>,
    },
    ResumeAdmission,
    DrainHost {
        deadline_ms: u64,
    },
    MoveWorkflowTag {
        tag: String,
        target_version: Version,
    },
    DisableWorkflowVersion {
        version: Version,
    },
    EnableWorkflowVersion {
        version: Version,
    },
    ApplyConfig {
        snapshot: Value,
    },
    RollbackConfig {
        revision: String,
    },
    SetAcceptedTokens {
        scope: AcceptedTokenScope,
        current: SecretToken,
        next: Option<SecretToken>,
        next_not_after: Option<DateTime<Utc>>,
    },
    RevokeSession {
        worker_id: String,
        session_id: String,
    },
    ApplyEgressPolicy {
        policy: RedactedAdminValue,
    },
    ReprocessQuarantined {
        quarantine_ids: Vec<String>,
        expected_state: QuarantineState,
    },
    SetRolloutPolicy {
        scope: ProductScope,
        workflow_id: String,
        policy: RolloutPolicy,
    },
    SetBuildState {
        deployment: DeploymentId,
        build_id: String,
        state: BuildState,
    },
    SetTenantQuota {
        limits: TenantQuotaLimits,
    },
    SetTenantOperatorAllowSet {
        operators: Value,
    },
    OffboardOrganization {
        preview_id: String,
        preview_digest: String,
        running_policy: OffboardingRunningPolicy,
        archive_policy: OffboardingArchivePolicy,
        wait_timeout_ms: Option<u64>,
    },
}

impl AdminCommandBody {
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::PauseAdmission {
                max_duration_ms: Some(0),
            }
            | Self::DrainHost { deadline_ms: 0 } => Err(CoreError::InvalidCommand {
                reason: "admin operation duration must be greater than zero".into(),
            }),
            Self::MoveWorkflowTag { tag, .. } => {
                validate_version_tag(tag).map_err(|_| CoreError::InvalidCommand {
                    reason: "workflow tag is invalid".into(),
                })
            }
            Self::ApplyConfig { snapshot } => {
                let bytes =
                    serde_json::to_vec(snapshot).map_err(|_| CoreError::InvalidCommand {
                        reason: "runtime config snapshot is invalid".into(),
                    })?;
                if !snapshot.is_object() || bytes.len() > MAX_ADMIN_CONFIG_SNAPSHOT_BYTES {
                    return Err(CoreError::InvalidCommand {
                        reason: "runtime config snapshot exceeds the supported request limit"
                            .into(),
                    });
                }
                Ok(())
            }
            Self::RollbackConfig { revision } => {
                if revision.trim().is_empty() || revision.len() > 128 {
                    Err(CoreError::InvalidCommand {
                        reason: "runtime config revision is invalid".into(),
                    })
                } else {
                    Ok(())
                }
            }
            Self::SetAcceptedTokens {
                scope: _,
                current,
                next,
                next_not_after,
            } => {
                if current.as_secret_str().trim().is_empty() {
                    return Err(CoreError::InvalidCommand {
                        reason: "current administrative credential is invalid".into(),
                    });
                }
                match (next, next_not_after) {
                    (Some(next), Some(_)) if !next.as_secret_str().trim().is_empty() => Ok(()),
                    (Some(_), Some(_)) => Err(CoreError::InvalidCommand {
                        reason: "next administrative credential is invalid".into(),
                    }),
                    (Some(_), None) => Err(CoreError::InvalidCommand {
                        reason: "next administrative credential requires an expiration time".into(),
                    }),
                    (None, Some(_)) => Err(CoreError::InvalidCommand {
                        reason: "credential expiration requires a next administrative credential"
                            .into(),
                    }),
                    (None, None) => Ok(()),
                }
            }
            Self::RevokeSession {
                worker_id,
                session_id,
            } => {
                if worker_id.trim().is_empty()
                    || worker_id.len() > 256
                    || session_id.trim().is_empty()
                    || session_id.len() > 256
                {
                    Err(CoreError::InvalidCommand {
                        reason: "worker session revocation request is invalid".into(),
                    })
                } else {
                    Ok(())
                }
            }
            Self::ApplyEgressPolicy { policy } => {
                let bytes = serde_json::to_vec(policy.as_value()).map_err(|_| {
                    CoreError::InvalidCommand {
                        reason: "egress policy is invalid".into(),
                    }
                })?;
                if !policy.as_value().is_object() || bytes.len() > MAX_ADMIN_CONFIG_SNAPSHOT_BYTES {
                    Err(CoreError::InvalidCommand {
                        reason: "egress policy exceeds the supported request limit".into(),
                    })
                } else {
                    Ok(())
                }
            }
            Self::ReprocessQuarantined {
                quarantine_ids,
                expected_state,
            } => {
                if quarantine_ids.is_empty()
                    || quarantine_ids.len() > 100
                    || matches!(
                        expected_state,
                        QuarantineState::Processing | QuarantineState::Reprocessed
                    )
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "quarantine reprocess request is invalid".into(),
                    });
                }
                let mut unique_ids = BTreeSet::new();
                if quarantine_ids
                    .iter()
                    .any(|id| !Component::is_valid_id(id) || !unique_ids.insert(id))
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "quarantine reprocess request is invalid".into(),
                    });
                }
                Ok(())
            }
            Self::SetRolloutPolicy {
                scope,
                workflow_id,
                policy,
            } => {
                scope.validate()?;
                Component::validate_bounded(workflow_id, "workflow id", 256)?;
                policy.validate()
            }
            Self::SetBuildState {
                deployment,
                build_id,
                state,
            } => {
                deployment.validate()?;
                Component::validate_bounded(build_id, "build id", 128)?;
                if !state.is_mutable_target() {
                    return Err(CoreError::BuildStateInvalid);
                }
                Ok(())
            }
            Self::SetTenantQuota { limits } => limits.validate(),
            Self::SetTenantOperatorAllowSet { operators } => {
                let bytes =
                    serde_json::to_vec(operators).map_err(|_| CoreError::InvalidCommand {
                        reason: "tenant operator allow-set is invalid".into(),
                    })?;
                if !operators
                    .as_array()
                    .is_some_and(|entries| entries.len() <= 512)
                    || bytes.len() > MAX_ADMIN_CONFIG_SNAPSHOT_BYTES
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "tenant operator allow-set exceeds the supported request limit"
                            .into(),
                    });
                }
                Ok(())
            }
            Self::OffboardOrganization {
                preview_id,
                preview_digest,
                running_policy,
                wait_timeout_ms,
                ..
            } => {
                Component::validate(preview_id, "offboarding preview id")?;
                let digest = preview_digest.strip_prefix("sha256:").ok_or_else(|| {
                    CoreError::InvalidCommand {
                        reason: "offboarding preview digest is invalid".into(),
                    }
                })?;
                if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                    return Err(CoreError::InvalidCommand {
                        reason: "offboarding preview digest is invalid".into(),
                    });
                }
                match (running_policy, wait_timeout_ms) {
                    (OffboardingRunningPolicy::Wait, Some(0)) => Err(CoreError::InvalidCommand {
                        reason: "offboarding wait timeout must be positive".into(),
                    }),
                    (OffboardingRunningPolicy::Cancel, Some(_)) => Err(CoreError::InvalidCommand {
                        reason: "offboarding wait timeout requires the wait policy".into(),
                    }),
                    _ => Ok(()),
                }
            }
            Self::PauseAdmission { .. }
            | Self::ResumeAdmission
            | Self::DrainHost { .. }
            | Self::DisableWorkflowVersion { .. }
            | Self::EnableWorkflowVersion { .. } => Ok(()),
        }
    }

    pub const fn kind(&self) -> AdminOperationKind {
        match self {
            Self::PauseAdmission { .. } => AdminOperationKind::PauseAdmission,
            Self::ResumeAdmission => AdminOperationKind::ResumeAdmission,
            Self::DrainHost { .. } => AdminOperationKind::DrainHost,
            Self::MoveWorkflowTag { .. } => AdminOperationKind::MoveWorkflowTag,
            Self::DisableWorkflowVersion { .. } => AdminOperationKind::DisableWorkflowVersion,
            Self::EnableWorkflowVersion { .. } => AdminOperationKind::EnableWorkflowVersion,
            Self::ApplyConfig { .. } => AdminOperationKind::ApplyConfig,
            Self::RollbackConfig { .. } => AdminOperationKind::RollbackConfig,
            Self::SetAcceptedTokens { .. } => AdminOperationKind::SetAcceptedTokens,
            Self::RevokeSession { .. } => AdminOperationKind::RevokeSession,
            Self::ApplyEgressPolicy { .. } => AdminOperationKind::ApplyEgressPolicy,
            Self::ReprocessQuarantined { .. } => AdminOperationKind::ReprocessQuarantined,
            Self::SetRolloutPolicy { .. } => AdminOperationKind::SetRolloutPolicy,
            Self::SetBuildState { .. } => AdminOperationKind::SetBuildState,
            Self::SetTenantQuota { .. } => AdminOperationKind::SetTenantQuota,
            Self::SetTenantOperatorAllowSet { .. } => AdminOperationKind::SetTenantOperatorAllowSet,
            Self::OffboardOrganization { .. } => AdminOperationKind::OffboardOrganization,
        }
    }
}

impl AdminOperationKind {
    pub const ALL: [Self; 27] = [
        Self::Status,
        Self::ListWorkers,
        Self::PauseAdmission,
        Self::ResumeAdmission,
        Self::DrainHost,
        Self::ListWorkflowVersions,
        Self::MoveWorkflowTag,
        Self::DisableWorkflowVersion,
        Self::EnableWorkflowVersion,
        Self::ApplyConfig,
        Self::RollbackConfig,
        Self::SetAcceptedTokens,
        Self::RevokeSession,
        Self::ApplyEgressPolicy,
        Self::ReprocessQuarantined,
        Self::ListQuarantined,
        Self::DeploymentRead,
        Self::SetRolloutPolicy,
        Self::SetBuildState,
        Self::SetTenantQuota,
        Self::TenantUsageRead,
        Self::TenantOperatorAllowSetRead,
        Self::TenantEgressPolicyRead,
        Self::TenantOffboardingPreview,
        Self::TenantOffboardingReceiptRead,
        Self::OffboardOrganization,
        Self::SetTenantOperatorAllowSet,
    ];

    pub const fn permission(self) -> &'static str {
        match self {
            Self::Status => "host.status.read",
            Self::ListWorkers => "host.status.read",
            Self::ListWorkflowVersions => "registry.versions.read",
            Self::PauseAdmission | Self::ResumeAdmission => "host.admission.control",
            Self::DrainHost => "host.drain",
            Self::MoveWorkflowTag => "registry.tag.move",
            Self::DisableWorkflowVersion | Self::EnableWorkflowVersion => {
                "registry.version.disable"
            }
            Self::ApplyConfig | Self::RollbackConfig => "config.apply",
            Self::SetAcceptedTokens => "credential.rotate",
            Self::RevokeSession => "credential.rotate",
            Self::ApplyEgressPolicy => "egress.control",
            Self::ReprocessQuarantined | Self::ListQuarantined => "ingress.reprocess",
            Self::DeploymentRead => "deployment.read",
            Self::SetRolloutPolicy | Self::SetBuildState => "deployment.rollout",
            Self::SetTenantQuota => "host.quota.configure",
            Self::TenantUsageRead => "host.status.read",
            Self::TenantOperatorAllowSetRead | Self::TenantEgressPolicyRead => "host.status.read",
            Self::SetTenantOperatorAllowSet => "plugin.activate",
            Self::TenantOffboardingPreview
            | Self::TenantOffboardingReceiptRead
            | Self::OffboardOrganization => "host.organization.offboard",
        }
    }

    pub const fn change_class(self) -> ChangeClass {
        match self {
            Self::Status => ChangeClass::Immediate,
            Self::ListWorkers => ChangeClass::Immediate,
            Self::ListWorkflowVersions => ChangeClass::Immediate,
            Self::PauseAdmission | Self::ResumeAdmission => ChangeClass::AfterDrain,
            Self::DrainHost => ChangeClass::Restart,
            Self::MoveWorkflowTag | Self::DisableWorkflowVersion | Self::EnableWorkflowVersion => {
                ChangeClass::Immediate
            }
            Self::ApplyConfig | Self::RollbackConfig => ChangeClass::Immediate,
            Self::SetAcceptedTokens => ChangeClass::Immediate,
            Self::RevokeSession => ChangeClass::Immediate,
            Self::ApplyEgressPolicy => ChangeClass::Immediate,
            Self::ReprocessQuarantined | Self::ListQuarantined => ChangeClass::Immediate,
            Self::DeploymentRead | Self::SetRolloutPolicy | Self::SetBuildState => {
                ChangeClass::Immediate
            }
            Self::SetTenantQuota => ChangeClass::Immediate,
            Self::SetTenantOperatorAllowSet => ChangeClass::Immediate,
            Self::TenantUsageRead => ChangeClass::Immediate,
            Self::TenantOperatorAllowSetRead | Self::TenantEgressPolicyRead => {
                ChangeClass::Immediate
            }
            Self::TenantOffboardingPreview
            | Self::TenantOffboardingReceiptRead
            | Self::OffboardOrganization => ChangeClass::Immediate,
        }
    }

    pub const fn rollback(self) -> AdminRollback {
        match self {
            Self::Status => AdminRollback::None,
            Self::ListWorkers => AdminRollback::None,
            Self::ListWorkflowVersions => AdminRollback::None,
            Self::PauseAdmission => AdminRollback::ResumeAdmission,
            Self::ResumeAdmission => AdminRollback::None,
            Self::DrainHost => AdminRollback::RecreateHost,
            Self::MoveWorkflowTag => AdminRollback::RestoreWorkflowTag,
            Self::DisableWorkflowVersion => AdminRollback::EnableWorkflowVersion,
            Self::EnableWorkflowVersion => AdminRollback::DisableWorkflowVersion,
            Self::ApplyConfig | Self::RollbackConfig => AdminRollback::RestoreRuntimeConfig,
            Self::SetAcceptedTokens => AdminRollback::None,
            Self::RevokeSession | Self::ApplyEgressPolicy => AdminRollback::None,
            Self::ReprocessQuarantined | Self::ListQuarantined => AdminRollback::None,
            Self::DeploymentRead | Self::SetRolloutPolicy | Self::SetBuildState => {
                AdminRollback::None
            }
            Self::SetTenantQuota => AdminRollback::None,
            Self::SetTenantOperatorAllowSet => AdminRollback::None,
            Self::TenantUsageRead => AdminRollback::None,
            Self::TenantOperatorAllowSetRead | Self::TenantEgressPolicyRead => AdminRollback::None,
            Self::TenantOffboardingPreview
            | Self::TenantOffboardingReceiptRead
            | Self::OffboardOrganization => AdminRollback::None,
        }
    }

    pub const fn audit_mode(self) -> AdminAuditMode {
        match self {
            Self::MoveWorkflowTag
            | Self::ApplyConfig
            | Self::RollbackConfig
            | Self::SetAcceptedTokens
            | Self::ReprocessQuarantined
            | Self::SetRolloutPolicy
            | Self::SetBuildState => AdminAuditMode::Required,
            Self::SetTenantQuota => AdminAuditMode::Required,
            Self::SetTenantOperatorAllowSet => AdminAuditMode::Required,
            Self::TenantOperatorAllowSetRead | Self::TenantEgressPolicyRead => {
                AdminAuditMode::BestEffort
            }
            Self::TenantOffboardingPreview
            | Self::TenantOffboardingReceiptRead
            | Self::OffboardOrganization => AdminAuditMode::Required,
            Self::DeploymentRead => AdminAuditMode::BestEffort,
            Self::RevokeSession | Self::ApplyEgressPolicy => AdminAuditMode::Required,
            _ => AdminAuditMode::BestEffort,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AcceptedTokenScope, AdminAuditMode, AdminCommandBody, AdminOperationKind, AdminRollback,
        MAX_ADMIN_CONFIG_SNAPSHOT_BYTES, SecretToken,
    };
    use crate::domain::context::ProductScope;
    use crate::domain::deployment::{BuildState, DeploymentId};
    use crate::domain::error::CoreError;
    use crate::domain::runtime::ChangeClass;
    use serde_json::json;

    #[test]
    fn every_initial_admin_operation_declares_permission_class_rollback_and_audit() {
        // Arrange
        let operations = AdminOperationKind::ALL;

        // Act
        let descriptors = operations.map(|operation| {
            (
                operation.permission(),
                operation.change_class(),
                operation.rollback(),
                operation.audit_mode(),
            )
        });

        // Assert
        assert_eq!(descriptors.len(), 27);
        assert_eq!(descriptors[0].0, "host.status.read");
        assert_eq!(descriptors[0].1, ChangeClass::Immediate);
        assert_eq!(descriptors[0].2, AdminRollback::None);
        assert_eq!(descriptors[0].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[1].0, "host.status.read");
        assert_eq!(descriptors[1].1, ChangeClass::Immediate);
        assert_eq!(descriptors[1].2, AdminRollback::None);
        assert_eq!(descriptors[1].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[2].0, "host.admission.control");
        assert_eq!(descriptors[2].2, AdminRollback::ResumeAdmission);
        assert_eq!(descriptors[3].2, AdminRollback::None);
        assert_eq!(descriptors[4].0, "host.drain");
        assert_eq!(descriptors[4].1, ChangeClass::Restart);
        assert_eq!(descriptors[4].2, AdminRollback::RecreateHost);
        assert_eq!(descriptors[6].3, AdminAuditMode::Required);
        assert_eq!(descriptors[7].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[8].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[9].0, "config.apply");
        assert_eq!(descriptors[9].3, AdminAuditMode::Required);
        assert_eq!(descriptors[10].3, AdminAuditMode::Required);
        assert_eq!(descriptors[11].0, "credential.rotate");
        assert_eq!(descriptors[11].3, AdminAuditMode::Required);
        assert_eq!(descriptors[12].0, "credential.rotate");
        assert_eq!(descriptors[12].3, AdminAuditMode::Required);
        assert_eq!(descriptors[13].0, "egress.control");
        assert_eq!(descriptors[13].3, AdminAuditMode::Required);
        assert_eq!(descriptors[14].0, "ingress.reprocess");
        assert_eq!(descriptors[15].0, "ingress.reprocess");
        assert_eq!(descriptors[15].1, ChangeClass::Immediate);
        assert_eq!(descriptors[15].2, AdminRollback::None);
        assert_eq!(descriptors[15].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[16].0, "deployment.read");
        assert_eq!(descriptors[16].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[17].0, "deployment.rollout");
        assert_eq!(descriptors[17].3, AdminAuditMode::Required);
        assert_eq!(descriptors[18].0, "deployment.rollout");
        assert_eq!(descriptors[18].1, ChangeClass::Immediate);
        assert_eq!(descriptors[18].2, AdminRollback::None);
        assert_eq!(descriptors[18].3, AdminAuditMode::Required);
        assert_eq!(descriptors[19].0, "host.quota.configure");
        assert_eq!(descriptors[19].1, ChangeClass::Immediate);
        assert_eq!(descriptors[19].2, AdminRollback::None);
        assert_eq!(descriptors[19].3, AdminAuditMode::Required);
        assert_eq!(descriptors[20].0, "host.status.read");
        assert_eq!(descriptors[20].1, ChangeClass::Immediate);
        assert_eq!(descriptors[20].2, AdminRollback::None);
        assert_eq!(descriptors[20].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[21].0, "host.status.read");
        assert_eq!(descriptors[21].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[22].0, "host.status.read");
        assert_eq!(descriptors[22].3, AdminAuditMode::BestEffort);
        assert_eq!(descriptors[23].0, "host.organization.offboard");
        assert_eq!(descriptors[23].3, AdminAuditMode::Required);
        assert_eq!(descriptors[24].0, "host.organization.offboard");
        assert_eq!(descriptors[24].3, AdminAuditMode::Required);
        assert_eq!(descriptors[25].0, "host.organization.offboard");
        assert_eq!(descriptors[25].3, AdminAuditMode::Required);
        assert_eq!(descriptors[26].0, "plugin.activate");
        assert_eq!(descriptors[26].3, AdminAuditMode::Required);
        assert_eq!(descriptors[14].1, ChangeClass::Immediate);
        assert_eq!(descriptors[14].2, AdminRollback::None);
        assert_eq!(descriptors[14].3, AdminAuditMode::Required);
    }

    #[test]
    fn admin_command_body_rejects_zero_duration() {
        // Arrange
        let command = AdminCommandBody::DrainHost { deadline_ms: 0 };

        // Act
        let result = command.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn build_state_admin_command_requires_a_mutable_target() {
        // Arrange
        let command = AdminCommandBody::SetBuildState {
            deployment: DeploymentId::new(ProductScope::default(), "default").expect("deployment"),
            build_id: "build-a".into(),
            state: BuildState::Registered,
        };

        // Act
        let result = command.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::BuildStateInvalid)));
    }

    #[test]
    fn accepted_token_command_debug_output_redacts_credential_values() {
        // Arrange
        let command = AdminCommandBody::SetAcceptedTokens {
            scope: AcceptedTokenScope::Admin,
            current: SecretToken::new("current-secret-sentinel"),
            next: Some(SecretToken::new("next-secret-sentinel")),
            next_not_after: None,
        };

        // Act
        let rendered = format!("{command:?}");

        // Assert
        assert!(!rendered.contains("current-secret-sentinel"));
        assert!(!rendered.contains("next-secret-sentinel"));
        assert!(rendered.contains("[REDACTED]"));
    }

    #[test]
    fn accepted_token_command_serialization_hashes_credential_values() {
        // Arrange
        let current = SecretToken::new("current-secret-sentinel");
        let next = SecretToken::new("next-secret-sentinel");

        // Act
        let current_json = serde_json::to_string(&current).expect("serialized current token");
        let next_json = serde_json::to_string(&next).expect("serialized next token");

        // Assert
        assert!(current_json.starts_with("\"sha256:"));
        assert!(next_json.starts_with("\"sha256:"));
        assert!(!current_json.contains("current-secret-sentinel"));
        assert!(!next_json.contains("next-secret-sentinel"));
        assert_ne!(current_json, next_json);
    }

    #[test]
    fn accepted_token_command_requires_a_scope() {
        // Arrange
        let body = json!({
            "operation": "set_accepted_tokens",
            "current": "legacy-current-token",
            "next": null,
            "nextTokenNotAfter": null
        });

        // Act
        let decoded = serde_json::from_value::<AdminCommandBody>(body);

        // Assert
        assert!(decoded.is_err());
    }

    #[test]
    fn apply_config_body_rejects_snapshots_over_the_request_limit() {
        // Arrange
        let command = AdminCommandBody::ApplyConfig {
            snapshot: json!({
                "values": {
                    "payload": "x".repeat(MAX_ADMIN_CONFIG_SNAPSHOT_BYTES),
                }
            }),
        };

        // Act
        let result = command.validate();

        // Assert
        assert!(result.is_err());
    }
}

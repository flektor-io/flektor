use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::domain::error::CoreError;
use crate::domain::runtime::{AdmissionPause, AdmissionSelector};

/// Host-configured limits shared by every project in one organization.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TenantQuotaLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_executions: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_starts_per_minute: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_activations: Option<u32>,
}

impl TenantQuotaLimits {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self
            .max_concurrent_executions
            .into_iter()
            .chain(self.max_starts_per_minute)
            .chain(self.max_concurrent_activations)
            .any(|limit| limit == 0)
        {
            return Err(CoreError::InvalidCommand {
                reason: "tenant quota limits must be positive when configured".into(),
            });
        }
        Ok(())
    }
}

mod command;
mod offboarding;
mod operation;
mod scope;
mod usage;

pub use command::{
    AdminCommand, AdminCommandId, AdminCommandIdentity, AdminReceipt, AdminReceiptDurability,
    AdminState,
};
pub use offboarding::{
    OffboardingArchivePolicy, OffboardingRunningPolicy, TenantOffboardingCounts,
    TenantOffboardingPreview, TenantOffboardingReceipt, TenantOffboardingStage,
    TenantOffboardingStageReceipt,
};
pub use operation::{
    AcceptedTokenScope, AdminAuditMode, AdminCommandBody, AdminOperationKind, AdminRollback,
    AdminStatusSnapshot, MAX_ADMIN_CONFIG_SNAPSHOT_BYTES, QuarantineState, RedactedAdminValue,
    SecretToken,
};
pub use scope::{AdminScope, AdminSelector};
pub use usage::{TenantQuotaConsumption, TenantQuotaUsage, TenantUsageSnapshot, TenantUsageWindow};

/// Persisted admission state with a monotonic resource revision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdmissionSnapshot {
    pub revision: u64,
    pub pauses: Vec<AdmissionPauseEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdmissionPauseEntry {
    pub selector: AdmissionSelector,
    pub pause: AdmissionPause,
}

impl AdmissionSnapshot {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.pauses.len() > 256 {
            return Err(CoreError::InvalidCommand {
                reason: "host admission selector limit reached".into(),
            });
        }
        let mut selectors = BTreeSet::new();
        for entry in &self.pauses {
            entry.selector.validate()?;
            if entry.pause.revision > self.revision || !selectors.insert(&entry.selector) {
                return Err(CoreError::InvalidCommand {
                    reason: "admission snapshot revision is inconsistent".into(),
                });
            }
        }
        Ok(())
    }

    pub fn state(&self, selector: &AdmissionSelector) -> AdmissionStateView<'_> {
        match self.pauses.iter().find(|entry| &entry.selector == selector) {
            Some(entry) => AdmissionStateView::Paused(&entry.pause),
            None => AdmissionStateView::Open {
                revision: self.revision,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionStateView<'a> {
    Open { revision: u64 },
    Paused(&'a AdmissionPause),
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::{AdmissionPauseEntry, AdmissionSnapshot};
    use crate::domain::context::ProductScope;
    use crate::domain::runtime::{AdmissionPause, AdmissionSelector};

    #[test]
    fn admission_snapshot_validates_selector_revisions() {
        // Arrange
        let scope = ProductScope::new("org", "project", "prod").expect("scope");
        let selector = AdmissionSelector::Workflow {
            scope,
            workflow_id: "checkout".into(),
        };
        let since = Utc
            .with_ymd_and_hms(2026, 10, 17, 12, 0, 0)
            .single()
            .expect("timestamp");
        let snapshot = AdmissionSnapshot {
            revision: 2,
            pauses: vec![AdmissionPauseEntry {
                selector,
                pause: AdmissionPause {
                    reason: "maintenance".into(),
                    since,
                    expires_at: None,
                    revision: 3,
                },
            }],
        };

        // Act
        let result = snapshot.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn admission_snapshot_round_trips_as_json() {
        // Arrange
        let scope = ProductScope::new("org", "project", "prod").expect("scope");
        let since = Utc
            .with_ymd_and_hms(2026, 10, 17, 12, 0, 0)
            .single()
            .expect("timestamp");
        let snapshot = AdmissionSnapshot {
            revision: 1,
            pauses: vec![
                AdmissionPauseEntry {
                    selector: AdmissionSelector::Tenant(scope),
                    pause: AdmissionPause {
                        reason: "scope maintenance".into(),
                        since,
                        expires_at: None,
                        revision: 1,
                    },
                },
                AdmissionPauseEntry {
                    selector: AdmissionSelector::Organization {
                        organization_id: "org".into(),
                    },
                    pause: AdmissionPause {
                        reason: "tenant maintenance".into(),
                        since,
                        expires_at: None,
                        revision: 1,
                    },
                },
            ],
        };

        // Act
        let encoded = serde_json::to_value(&snapshot).expect("snapshot encoded");
        let decoded: AdmissionSnapshot = serde_json::from_value(encoded).expect("snapshot decoded");

        // Assert
        assert_eq!(decoded, snapshot);
        assert!(decoded.validate().is_ok());
    }
}

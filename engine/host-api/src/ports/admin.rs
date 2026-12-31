//! Administrative authorization, audit, and durable receipt ports.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::context::{ProductScope, WorkerPage};
use crate::domain::deployment::{DeploymentBuild, DeploymentId};
use crate::domain::error::CoreError;
use crate::domain::runtime::QuarantineState;
use crate::domain::runtime::{
    AdminCommand, AdminCommandBody, AdminCommandId, AdminCommandIdentity, AdminReceipt, AdminScope,
    AdminSelector, AdminStatusSnapshot, AdmissionSnapshot, OffboardingArchivePolicy,
    OffboardingRunningPolicy, TenantOffboardingPreview, TenantOffboardingReceipt,
    TenantUsageSnapshot, TenantUsageWindow,
};
use crate::domain::workflow::{TagHistoryEntry, WorkflowVersionPage, WorkflowVersionsQuery};
use crate::ports::QuarantinePage;
#[cfg(feature = "egress-policy")]
use crate::ports::TenantEgressPolicySnapshot;
use crate::ports::deployment::DeploymentBuildPage;
use crate::ports::runtime::ConnectorKey;
use crate::ports::{AuthorizationPermission, TenantOperatorAllowSet, VerifiedIdentity};
use crate::ports::{RevocationSnapshot, RevokedSession};

mod admin_roles_generated {
    include!("admin_roles_generated.rs");
}
mod model;

pub use admin_roles_generated::{
    ADMIN_PERMISSION_NAMES, ADMIN_ROLE_NAMES, ADMIN_ROLE_PERMISSIONS, AdminRole,
    HOST_ADMIN_OPERATIONS, HostAdminOperationDescriptor,
};
pub use model::{
    AdminAuditEvent, AdminAuditEventInput, AdminAuditKind, AdminAuditPolicy, AdminCommandClaim,
    AdminCommandClaimOutcome,
};

pub const HOST_ADMIN_STORE_PORT_NAME: &str = "host_admin_store";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Records whether the latest Host drain completed before its deadline.
pub enum HostDrainDisposition {
    Completed,
    Forced,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Aggregate result of the most recent Host drain for one Host identity.
pub struct HostDrainOutcome {
    pub outcome: HostDrainDisposition,
    pub deadline_ms: u64,
    pub pending: u64,
    pub aborted: u64,
    pub finished_at: DateTime<Utc>,
}

impl AdminRole {
    /// Returns whether this role grants `permission` within the supplied scope.
    pub fn allows(
        self,
        permission: AuthorizationPermission,
        selector: &AdminSelector,
        scope: &ProductScope,
    ) -> bool {
        if !self.permissions().contains(&permission) {
            return false;
        }
        match self {
            Self::WorkflowUser => {
                matches!(selector, AdminSelector::Workflow { scope: selected, .. } if selected == scope)
            }
            Self::MigrationOperator => {
                matches!(selector, AdminSelector::Workflow { scope: selected, .. } if selected == scope)
            }
            Self::TenantOperator => match selector {
                AdminSelector::Tenant { tenant_id } => tenant_id == &scope.organization_id,
                AdminSelector::Workflow {
                    scope: selected_scope,
                    ..
                } => selected_scope == scope,
                AdminSelector::Host => false,
            },
            Self::HostAdministrator => true,
        }
    }
}

pub struct HostAdminStoreConnectorKey;

impl ConnectorKey for HostAdminStoreConnectorKey {
    type Port = dyn HostAdminStorePort;

    const NAME: &'static str = HOST_ADMIN_STORE_PORT_NAME;
}

#[async_trait]
pub trait AdminAuthorizerPort: Send + Sync {
    async fn authorize(
        &self,
        identity: &VerifiedIdentity,
        permission: AuthorizationPermission,
        selector: &AdminSelector,
    ) -> Result<(), CoreError>;
}

#[async_trait]
pub trait AdminAuditPort: Send + Sync {
    async fn record(
        &self,
        event: AdminAuditEvent,
        policy: AdminAuditPolicy,
    ) -> Result<(), CoreError>;
}

#[async_trait]
/// Host-side administrative operations with their authorization and receipt boundary.
pub trait HostAdminCommandsPort: Send + Sync {
    async fn status(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
    ) -> Result<AdminStatusSnapshot, CoreError>;

    async fn list_workers(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _page_size: u32,
        _page_token: Option<&str>,
    ) -> Result<WorkerPage, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.list_workers".into(),
        })
    }

    async fn list_quarantined(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _state: Option<QuarantineState>,
        _page_size: u32,
        _page_token: Option<&str>,
    ) -> Result<QuarantinePage, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.list_quarantined".into(),
        })
    }

    async fn list_deployments(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _scope: &ProductScope,
        _limit: usize,
        _page_token: Option<&str>,
    ) -> Result<DeploymentBuildPage, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.list_deployments".into(),
        })
    }

    async fn get_deployment(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _deployment: &DeploymentId,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.get_deployment".into(),
        })
    }

    async fn usage(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _window: TenantUsageWindow,
    ) -> Result<TenantUsageSnapshot, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.tenant_usage".into(),
        })
    }

    async fn tenant_operator_allow_set(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
    ) -> Result<TenantOperatorAllowSet, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.tenant_operator_allow_set".into(),
        })
    }

    #[cfg(feature = "egress-policy")]
    async fn tenant_egress_policy(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
    ) -> Result<TenantEgressPolicySnapshot, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.tenant_egress_policy".into(),
        })
    }

    async fn preview_organization_offboarding(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _running_policy: OffboardingRunningPolicy,
        _archive_policy: OffboardingArchivePolicy,
    ) -> Result<TenantOffboardingPreview, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.organization_offboarding_preview".into(),
        })
    }

    async fn organization_offboarding_receipt(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _preview_id: &str,
    ) -> Result<TenantOffboardingReceipt, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.organization_offboarding_receipt".into(),
        })
    }

    async fn list_workflow_versions(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.workflow_versions".into(),
        })
    }

    async fn workflow_tag_history(
        &self,
        _identity: &VerifiedIdentity,
        _selector: &AdminSelector,
        _tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminCommandsPort.workflow_tag_history".into(),
        })
    }

    async fn execute(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, CoreError>;

    async fn receipt(
        &self,
        identity: &VerifiedIdentity,
        scope: &AdminScope,
        command_id: &AdminCommandId,
    ) -> Result<AdminReceipt, CoreError>;
}

#[async_trait]
pub trait HostAdminStorePort: Send + Sync {
    async fn load_admission_snapshot(&self) -> Result<Option<AdmissionSnapshot>, CoreError>;

    async fn compare_and_set_admission_snapshot(
        &self,
        expected_revision: u64,
        snapshot: &AdmissionSnapshot,
    ) -> Result<(), CoreError>;

    async fn load_last_drain_outcome(&self) -> Result<Option<HostDrainOutcome>, CoreError> {
        Ok(None)
    }

    async fn record_last_drain_outcome(
        &self,
        _outcome: &HostDrainOutcome,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminStorePort.last_drain".into(),
        })
    }

    async fn compare_and_set_admin_admission_snapshot(
        &self,
        _expected_revision: u64,
        _snapshot: &AdmissionSnapshot,
        _claim: &AdminCommandClaim,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminStorePort.atomic_admin_admission".into(),
        })
    }

    async fn load_admin_command(
        &self,
        _scope: &AdminScope,
        _command_id: &AdminCommandId,
    ) -> Result<Option<AdminReceipt>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminStorePort.admin_commands".into(),
        })
    }

    async fn claim_admin_command(
        &self,
        _identity: AdminCommandIdentity,
        _owner_id: String,
        _lease_ms: u64,
    ) -> Result<AdminCommandClaimOutcome, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminStorePort.admin_commands".into(),
        })
    }

    async fn complete_admin_command(
        &self,
        _claim: &AdminCommandClaim,
        _receipt: &AdminReceipt,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminStorePort.admin_commands".into(),
        })
    }

    async fn load_revocation_snapshot(&self) -> Result<RevocationSnapshot, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminStorePort.session_revocations".into(),
        })
    }

    async fn record_revoked_session(
        &self,
        _entry: &RevokedSession,
        _expected_revision: u64,
    ) -> Result<u64, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "HostAdminStorePort.session_revocations".into(),
        })
    }
}

#[async_trait]
pub trait WorkerSessionRevocationPort: Send + Sync {
    async fn invalidate_session(&self, worker_id: &str, session_id: &str) -> Result<(), CoreError>;
}

#[cfg(test)]
mod tests {
    use super::{AdminRole, HOST_ADMIN_STORE_PORT_NAME, HostAdminStoreConnectorKey};
    use crate::domain::context::ProductScope;
    use crate::domain::runtime::AdminSelector;
    use crate::ports::AuthorizationPermission;
    use crate::ports::runtime::ConnectorKey;

    #[test]
    fn connector_key_has_a_stable_name() {
        // Arrange
        let expected = "host_admin_store";

        // Act
        let actual = HostAdminStoreConnectorKey::NAME;

        // Assert
        assert_eq!(actual, expected);
        assert_eq!(actual, HOST_ADMIN_STORE_PORT_NAME);
    }

    #[test]
    fn workflow_user_has_no_admin_permissions() {
        // Arrange
        let role = AdminRole::WorkflowUser;

        // Act
        let permissions = role.permissions();

        // Assert
        assert_eq!(
            permissions,
            &[
                AuthorizationPermission::WorkflowStart,
                AuthorizationPermission::WorkflowRead,
                AuthorizationPermission::WorkflowControl,
            ]
        );
        assert!(
            permissions
                .iter()
                .all(|permission| !AuthorizationPermission::ADMIN.contains(permission))
        );
    }

    #[test]
    fn tenant_operator_permissions_are_scoped_to_its_product_scope() {
        // Arrange
        let scope = ProductScope::new("tenant-a", "orders", "prod").expect("scope");
        let other_scope = ProductScope::new("tenant-b", "orders", "prod").expect("scope");
        let tenant = AdminSelector::Tenant {
            tenant_id: "tenant-a".into(),
        };
        let workflow = AdminSelector::Workflow {
            scope: scope.clone(),
            workflow_id: "checkout".into(),
        };
        let other_workflow = AdminSelector::Workflow {
            scope: other_scope,
            workflow_id: "checkout".into(),
        };

        // Act
        let own_tenant = AdminRole::TenantOperator.allows(
            AuthorizationPermission::HostAdmissionControl,
            &tenant,
            &scope,
        );
        let own_tenant_usage = AdminRole::TenantOperator.allows(
            AuthorizationPermission::HostStatusRead,
            &tenant,
            &scope,
        );
        let own_workflow = AdminRole::TenantOperator.allows(
            AuthorizationPermission::RegistryTagMove,
            &workflow,
            &scope,
        );
        let other_tenant = AdminRole::TenantOperator.allows(
            AuthorizationPermission::RegistryTagMove,
            &other_workflow,
            &scope,
        );

        // Assert
        assert!(own_tenant);
        assert!(own_tenant_usage);
        assert!(own_workflow);
        assert!(!other_tenant);
    }

    #[test]
    fn tenant_operator_matches_the_shared_role_conformance_fixture() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/tenant-admin-role-conformance.json"
        ))
        .expect("tenant role conformance fixture");
        let tenant = fixture.get("tenant").expect("tenant scope");
        let scope = ProductScope::new(
            tenant["organization"].as_str().expect("organization"),
            tenant["project"].as_str().expect("project"),
            tenant["environment"].as_str().expect("environment"),
        )
        .expect("valid product scope");
        let tenant_selector = AdminSelector::Tenant {
            tenant_id: scope.organization_id.clone(),
        };
        let workflow_selector = AdminSelector::Workflow {
            scope: scope.clone(),
            workflow_id: "checkout".into(),
        };
        let mut other_scope = scope.clone();
        other_scope.organization_id = "tenant-b".into();
        let other_workflow_selector = AdminSelector::Workflow {
            scope: other_scope,
            workflow_id: "checkout".into(),
        };
        let host_selector = AdminSelector::Host;
        let permission = |name: &str| {
            AuthorizationPermission::ADMIN
                .into_iter()
                .find(|permission| permission.as_str() == name)
                .expect("catalog permission")
        };

        for name in fixture["allowed"]["tenant"]
            .as_array()
            .expect("tenant allowed permissions")
        {
            assert!(AdminRole::TenantOperator.allows(
                permission(name.as_str().expect("permission name")),
                &tenant_selector,
                &scope,
            ));
        }
        for name in fixture["allowed"]["workflow"]
            .as_array()
            .expect("workflow allowed permissions")
        {
            let permission = permission(name.as_str().expect("permission name"));
            assert!(AdminRole::TenantOperator.allows(permission, &workflow_selector, &scope,));
            assert!(!AdminRole::TenantOperator.allows(
                permission,
                &other_workflow_selector,
                &scope,
            ));
        }
        for name in fixture["denied"]["tenant"]
            .as_array()
            .expect("tenant denied permissions")
        {
            assert!(!AdminRole::TenantOperator.allows(
                permission(name.as_str().expect("permission name")),
                &tenant_selector,
                &scope,
            ));
        }
        for name in fixture["denied"]["host"]
            .as_array()
            .expect("host denied permissions")
        {
            assert!(!AdminRole::TenantOperator.allows(
                permission(name.as_str().expect("permission name")),
                &host_selector,
                &scope,
            ));
        }
    }

    #[test]
    fn migration_operator_is_limited_to_its_workflow_scope() {
        // Arrange
        let scope = ProductScope::new("tenant-a", "orders", "prod").expect("scope");
        let other_scope = ProductScope::new("tenant-b", "orders", "prod").expect("scope");
        let workflow = AdminSelector::Workflow {
            scope: scope.clone(),
            workflow_id: "checkout".into(),
        };
        let other_workflow = AdminSelector::Workflow {
            scope: other_scope,
            workflow_id: "checkout".into(),
        };
        let host = AdminSelector::Host;

        // Act
        let own_scope = AdminRole::MigrationOperator.allows(
            AuthorizationPermission::ExecutionMigratePlan,
            &workflow,
            &scope,
        );
        let foreign_scope = AdminRole::MigrationOperator.allows(
            AuthorizationPermission::ExecutionMigratePlan,
            &other_workflow,
            &scope,
        );
        let host_scope = AdminRole::MigrationOperator.allows(
            AuthorizationPermission::ExecutionMigratePlan,
            &host,
            &scope,
        );

        // Assert
        assert!(own_scope);
        assert!(!foreign_scope);
        assert!(!host_scope);
    }
}

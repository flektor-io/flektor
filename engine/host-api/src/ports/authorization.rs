use crate::domain::context::{Principal, ProductScope};
use crate::domain::error::{CoreError, FlektorError};
use crate::domain::utils::Component;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use super::admin::AdminRole;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorizationPermission {
    WorkflowStart,
    WorkflowRead,
    WorkflowControl,
    QueueControl,
    HumanTaskControl,
    StateRead,
    StateWrite,
    DefinitionRead,
    DefinitionBind,
    HostStatusRead,
    HostAdmissionControl,
    HostQuotaConfigure,
    HostOrganizationOffboard,
    HostDrain,
    ConfigApply,
    RegistryTagMove,
    RegistryVersionDisable,
    RegistryVersionsRead,
    WorkerDrain,
    PluginActivate,
    PluginRetire,
    CredentialRotate,
    EgressControl,
    ScheduleControl,
    ScheduleBackfill,
    IngressReprocess,
    DeploymentRead,
    DeploymentRollout,
    ExecutionMigratePlan,
    ExecutionMigrateApply,
    ExecutionMigrateRead,
    ExecutionRepin,
    ExecutionBulk,
    ExecutionTerminate,
    RetentionHold,
    /// Reads business audit events. No role lists it: the audit read authorization of the Host
    /// gives it to the tenant operator and the Host administrator.
    AuditRead,
}

/// A role grant bound to an organization and optional narrower selectors.
///
/// The wildcard organization is reserved for host administrators. Project and environment
/// selectors are exact matches when present; omitting them grants the role across that
/// organization's projects or environments.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScopeGrant {
    pub organization: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    pub role: AdminRole,
}

impl ScopeGrant {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.organization == "*" {
            if self.role != AdminRole::HostAdministrator {
                return Err(CoreError::InvalidCommand {
                    reason: "wildcard organization grants require host administrator role".into(),
                });
            }
        } else {
            Component::validate(&self.organization, "grant organization")?;
        }
        if let Some(project) = self.project.as_deref() {
            Component::validate(project, "grant project")?;
        }
        if let Some(environment) = self.environment.as_deref() {
            Component::validate(environment, "grant environment")?;
        }
        Ok(())
    }

    #[must_use]
    pub fn matches(&self, scope: &ProductScope) -> bool {
        (self.organization == "*" || self.organization == scope.organization_id)
            && self
                .project
                .as_deref()
                .is_none_or(|project| project == scope.project_id)
            && self
                .environment
                .as_deref()
                .is_none_or(|environment| environment == scope.environment)
    }

    #[must_use]
    pub fn allows(&self, permission: AuthorizationPermission, scope: &ProductScope) -> bool {
        self.matches(scope) && self.role.permissions().contains(&permission)
    }
}

impl AuthorizationPermission {
    pub const ADMIN: [Self; 25] = [
        Self::HostStatusRead,
        Self::HostAdmissionControl,
        Self::HostDrain,
        Self::HostQuotaConfigure,
        Self::HostOrganizationOffboard,
        Self::ConfigApply,
        Self::RegistryTagMove,
        Self::RegistryVersionDisable,
        Self::RegistryVersionsRead,
        Self::WorkerDrain,
        Self::PluginActivate,
        Self::PluginRetire,
        Self::CredentialRotate,
        Self::EgressControl,
        Self::ScheduleControl,
        Self::ScheduleBackfill,
        Self::IngressReprocess,
        Self::DeploymentRead,
        Self::DeploymentRollout,
        Self::ExecutionMigratePlan,
        Self::ExecutionMigrateApply,
        Self::ExecutionMigrateRead,
        Self::ExecutionRepin,
        Self::ExecutionBulk,
        Self::ExecutionTerminate,
    ];

    pub const ALL: [Self; 9] = [
        Self::WorkflowStart,
        Self::WorkflowRead,
        Self::WorkflowControl,
        Self::QueueControl,
        Self::HumanTaskControl,
        Self::StateRead,
        Self::StateWrite,
        Self::DefinitionRead,
        Self::DefinitionBind,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkflowStart => "workflow.start",
            Self::WorkflowRead => "workflow.read",
            Self::WorkflowControl => "workflow.control",
            Self::QueueControl => "queue.control",
            Self::HumanTaskControl => "human_task.control",
            Self::StateRead => "state.read",
            Self::StateWrite => "state.write",
            Self::DefinitionRead => "definition.read",
            Self::DefinitionBind => "definition.bind",
            Self::HostStatusRead => "host.status.read",
            Self::HostAdmissionControl => "host.admission.control",
            Self::HostQuotaConfigure => "host.quota.configure",
            Self::HostOrganizationOffboard => "host.organization.offboard",
            Self::HostDrain => "host.drain",
            Self::ConfigApply => "config.apply",
            Self::RegistryTagMove => "registry.tag.move",
            Self::RegistryVersionDisable => "registry.version.disable",
            Self::RegistryVersionsRead => "registry.versions.read",
            Self::WorkerDrain => "worker.drain",
            Self::PluginActivate => "plugin.activate",
            Self::PluginRetire => "plugin.retire",
            Self::CredentialRotate => "credential.rotate",
            Self::ScheduleControl => "schedule.control",
            Self::ScheduleBackfill => "schedule.backfill",
            Self::EgressControl => "egress.control",
            Self::IngressReprocess => "ingress.reprocess",
            Self::DeploymentRead => "deployment.read",
            Self::DeploymentRollout => "deployment.rollout",
            Self::ExecutionMigratePlan => "execution.migrate.plan",
            Self::ExecutionMigrateApply => "execution.migrate.apply",
            Self::ExecutionMigrateRead => "execution.migrate.read",
            Self::ExecutionRepin => "execution.repin",
            Self::ExecutionBulk => "execution.bulk",
            Self::ExecutionTerminate => "execution.terminate",
            Self::RetentionHold => "retention.hold",
            Self::AuditRead => "audit.read",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationResource {
    pub kind: String,
    pub id: String,
}

impl AuthorizationResource {
    pub fn new(kind: impl Into<String>, id: impl Into<String>) -> Result<Self, CoreError> {
        let resource = Self {
            kind: kind.into(),
            id: id.into(),
        };
        resource.validate()?;
        Ok(resource)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.kind, "authorization resource kind")?;
        Component::validate(&self.id, "authorization resource id")?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationRequest {
    pub principal: Principal,
    pub scope: ProductScope,
    pub permission: AuthorizationPermission,
    pub resource: AuthorizationResource,
    pub correlation_id: String,
}

impl AuthorizationRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.principal.subject, "principal subject")?;
        self.scope.validate()?;
        self.resource.validate()?;
        Component::validate(&self.correlation_id, "correlation_id")?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorizationDenyReason {
    PermissionDenied,
    ScopeNotFound,
    Unavailable,
    InvalidRequest,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum AuthorizationDecision {
    Allow {
        decision_id: String,
        policy_revision: String,
        granting_permission: AuthorizationPermission,
    },
    Deny {
        decision_id: String,
        reason: AuthorizationDenyReason,
    },
}

impl AuthorizationDecision {
    pub fn validate_for(&self, permission: AuthorizationPermission) -> Result<(), CoreError> {
        match self {
            Self::Allow {
                decision_id,
                policy_revision,
                granting_permission,
            } => {
                Component::validate(decision_id, "authorization decision_id")?;
                Component::validate(policy_revision, "authorization policy_revision")?;
                if granting_permission != &permission {
                    return Err(CoreError::PolicyRejected {
                        reason: "authorization provider granted a different permission".into(),
                    });
                }
            }
            Self::Deny { decision_id, .. } => {
                Component::validate(decision_id, "authorization decision_id")?;
            }
        }
        Ok(())
    }
}

#[async_trait]
pub trait AuthorizationPort: Send + Sync {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError>;
}

#[derive(Clone, Default)]
pub enum AuthorizationMode {
    #[default]
    Disabled,
    Protected(Arc<dyn AuthorizationPort>),
}

impl AuthorizationMode {
    pub const fn disabled() -> Self {
        Self::Disabled
    }

    pub fn protected(provider: Option<Arc<dyn AuthorizationPort>>) -> Result<Self, CoreError> {
        provider
            .map(Self::Protected)
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "AuthorizationPort".into(),
            })
    }

    pub fn is_protected(&self) -> bool {
        matches!(self, Self::Protected(_))
    }
}

#[cfg(test)]
mod tests {
    use crate::ports::{
        AdminRole, AuthorizationDecision, AuthorizationMode, AuthorizationPermission, ProductScope,
        ScopeGrant,
    };

    #[test]
    fn a_product_scope_needs_every_component_well_formed() {
        // Arrange
        let components = [
            ("org", "project", "prod"),
            ("", "project", "prod"),
            ("org", "project", "\n"),
        ];

        // Act
        let accepted = components.map(|(org, project, environment)| {
            ProductScope::new(org, project, environment).is_ok()
        });

        // Assert
        assert_eq!(accepted, [true, false, false]);
    }

    #[test]
    fn the_protected_mode_needs_an_authorization_adapter() {
        // Arrange
        let adapter = None;

        // Act
        let protected = AuthorizationMode::protected(adapter);
        let disabled = AuthorizationMode::disabled();

        // Assert
        assert!(protected.is_err());
        assert!(!disabled.is_protected());
    }

    #[test]
    fn an_allow_decision_does_not_grant_a_different_permission() {
        // Arrange
        let decision = AuthorizationDecision::Allow {
            decision_id: "decision-1".into(),
            policy_revision: "revision-1".into(),
            granting_permission: AuthorizationPermission::WorkflowRead,
        };

        // Act
        let result = decision.validate_for(AuthorizationPermission::WorkflowStart);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn administrative_permissions_do_not_expand_execution_wildcards() {
        // Arrange
        let execution_permissions =
            AuthorizationPermission::ALL.map(AuthorizationPermission::as_str);
        let admin_permissions = AuthorizationPermission::ADMIN.map(AuthorizationPermission::as_str);

        // Act
        let contains_admin = execution_permissions
            .iter()
            .any(|permission| admin_permissions.contains(permission));

        // Assert
        assert_eq!(execution_permissions.len(), 9);
        assert_eq!(admin_permissions.len(), 25);
        assert!(!contains_admin);
        assert_eq!(admin_permissions[0], "host.status.read");
        assert!(admin_permissions.contains(&"execution.migrate.plan"));
        assert!(!execution_permissions.contains(&AuthorizationPermission::RetentionHold.as_str()));
        assert!(!admin_permissions.contains(&AuthorizationPermission::RetentionHold.as_str()));
    }

    #[test]
    fn scope_grants_match_organization_and_optional_exact_selectors() {
        let grant = ScopeGrant {
            organization: "acme".into(),
            project: Some("billing".into()),
            environment: None,
            role: AdminRole::WorkflowUser,
        };
        let billing_prod = ProductScope::new("acme", "billing", "prod").expect("scope");
        let billing_stage = ProductScope::new("acme", "billing", "stage").expect("scope");
        let other_project = ProductScope::new("acme", "orders", "prod").expect("scope");
        let other_organization = ProductScope::new("globex", "billing", "prod").expect("scope");

        assert!(grant.validate().is_ok());
        assert!(grant.allows(AuthorizationPermission::WorkflowRead, &billing_prod));
        assert!(grant.allows(AuthorizationPermission::WorkflowStart, &billing_stage));
        assert!(!grant.matches(&other_project));
        assert!(!grant.matches(&other_organization));
        assert!(!grant.allows(AuthorizationPermission::HostDrain, &billing_prod));
    }

    #[test]
    fn wildcard_organization_grants_are_reserved_for_host_administrators() {
        let tenant_grant = ScopeGrant {
            organization: "*".into(),
            project: None,
            environment: None,
            role: AdminRole::TenantOperator,
        };
        let host_grant = ScopeGrant {
            role: AdminRole::HostAdministrator,
            ..tenant_grant.clone()
        };
        let scope = ProductScope::new("acme", "billing", "prod").expect("scope");

        assert!(tenant_grant.validate().is_err());
        assert!(host_grant.validate().is_ok());
        assert!(host_grant.allows(AuthorizationPermission::HostDrain, &scope));
        assert!(!host_grant.allows(AuthorizationPermission::WorkflowStart, &scope));
    }

    #[test]
    fn tenant_operators_cannot_configure_quotas_or_offboard_organizations() {
        let permissions = AdminRole::TenantOperator.permissions();

        assert!(!permissions.contains(&AuthorizationPermission::HostQuotaConfigure));
        assert!(!permissions.contains(&AuthorizationPermission::HostOrganizationOffboard));
        assert!(
            AdminRole::HostAdministrator
                .permissions()
                .contains(&AuthorizationPermission::HostQuotaConfigure)
        );
        assert!(
            AdminRole::HostAdministrator
                .permissions()
                .contains(&AuthorizationPermission::HostOrganizationOffboard)
        );
    }
}

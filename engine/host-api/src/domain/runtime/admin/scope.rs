use serde::{Deserialize, Serialize};

use crate::domain::context::ProductScope;
use crate::domain::error::CoreError;
use crate::domain::utils::Component;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AdminScope {
    Host,
    Tenant {
        tenant_id: String,
    },
    Workflow {
        scope: ProductScope,
        workflow_id: String,
    },
}

impl AdminScope {
    pub fn tenant(tenant_id: impl Into<String>) -> Result<Self, CoreError> {
        let scope = Self::Tenant {
            tenant_id: tenant_id.into(),
        };
        scope.validate()?;
        Ok(scope)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Host => {}
            Self::Tenant { tenant_id } => Component::validate(tenant_id, "admin tenant id")?,
            Self::Workflow { scope, workflow_id } => {
                scope.validate()?;
                Component::validate(workflow_id, "admin workflow id")?;
            }
        }
        Ok(())
    }

    pub fn canonical_key(&self) -> String {
        match self {
            Self::Host => "host".into(),
            Self::Tenant { tenant_id } => format!("tenant:{tenant_id}"),
            Self::Workflow { scope, workflow_id } => {
                format!("workflow:{}:{workflow_id}", scope.canonical_key())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AdminSelector {
    Host,
    Tenant {
        tenant_id: String,
    },
    Workflow {
        scope: ProductScope,
        workflow_id: String,
    },
}

impl AdminSelector {
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Host => Ok(()),
            Self::Tenant { tenant_id } => Component::validate(tenant_id, "admin tenant id"),
            Self::Workflow { scope, workflow_id } => {
                scope.validate()?;
                Component::validate(workflow_id, "admin workflow id")
            }
        }
    }

    pub fn admin_scope(&self) -> AdminScope {
        match self {
            Self::Host => AdminScope::Host,
            Self::Tenant { tenant_id } => AdminScope::Tenant {
                tenant_id: tenant_id.clone(),
            },
            Self::Workflow { scope, workflow_id } => AdminScope::Workflow {
                scope: scope.clone(),
                workflow_id: workflow_id.clone(),
            },
        }
    }

    pub fn canonical_key(&self) -> String {
        match self {
            Self::Host => "host".into(),
            Self::Tenant { tenant_id } => format!("tenant:{tenant_id}"),
            Self::Workflow { scope, workflow_id } => {
                format!("workflow:{}:{workflow_id}", scope.canonical_key())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{AdminScope, AdminSelector};
    use crate::domain::context::ProductScope;

    #[test]
    fn admin_selector_preserves_its_resource_scope() {
        // Arrange
        let host = AdminSelector::Host;
        let tenant = AdminSelector::Tenant {
            tenant_id: "tenant-a".into(),
        };
        let workflow = AdminSelector::Workflow {
            scope: ProductScope::new("tenant-a", "orders", "prod").expect("scope"),
            workflow_id: "checkout".into(),
        };

        // Act
        let scopes = [
            host.admin_scope(),
            tenant.admin_scope(),
            workflow.admin_scope(),
        ];

        // Assert
        assert_eq!(scopes[0], AdminScope::Host);
        assert_eq!(
            scopes[1],
            AdminScope::Tenant {
                tenant_id: "tenant-a".into()
            }
        );
        assert!(matches!(scopes[2], AdminScope::Workflow { .. }));
        assert_ne!(scopes[2].canonical_key(), scopes[1].canonical_key());
        assert!(matches!(
            AdminScope::tenant("tenant-a").expect("valid tenant"),
            AdminScope::Tenant { .. }
        ));
    }

    #[test]
    fn admin_selector_rejects_malformed_scope_identifiers() {
        // Arrange
        let selector = AdminSelector::Tenant {
            tenant_id: "tenant\n-a".into(),
        };

        // Act
        let result = selector.validate();

        // Assert
        assert!(result.is_err());
    }
}

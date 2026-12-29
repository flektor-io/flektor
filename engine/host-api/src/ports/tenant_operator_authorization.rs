//! Host-owned checks for organization-specific operator activation.

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::domain::context::ProductScope;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, NodeType};
use crate::domain::state::ExecutionPins;
use crate::domain::utils::Component;
use crate::domain::workflow::{WorkflowProgram, WorkflowRegistration};
use crate::ports::{OperatorDescriptor, OperatorRegistry, RuntimePortSet};

pub const TENANT_OPERATOR_ALLOW_SET_MAX_ENTRIES: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Operator package or built-in kind allowed for one tenant.
pub struct TenantOperatorGrant {
    /// Normalized operator kind name.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional package identifier that narrows the grant.
    pub package_id: Option<String>,
}

impl TenantOperatorGrant {
    /// Validates the operator kind and optional package identifier.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.kind.trim().is_empty()
            || OperatorDescriptor::normalize_kind(&self.kind) != self.kind
            || self
                .package_id
                .as_ref()
                .is_some_and(|package| Component::validate(package, "operator package id").is_err())
        {
            return Err(CoreError::InvalidCommand {
                reason: "tenant operator allow-set entry is invalid".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Revisioned allow-set for operators an organization may activate.
pub struct TenantOperatorAllowSet {
    /// Monotonic revision used for compare-and-set updates.
    pub revision: u64,
    /// `None` inherits the configured single-organization Host registry; an empty set denies all.
    pub operators: Option<BTreeSet<TenantOperatorGrant>>,
}

impl TenantOperatorAllowSet {
    /// Validates the entry limit and every operator grant.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self
            .operators
            .as_ref()
            .is_some_and(|operators| operators.len() > TENANT_OPERATOR_ALLOW_SET_MAX_ENTRIES)
        {
            return Err(CoreError::InvalidCommand {
                reason: "tenant operator allow-set exceeds the supported entry limit".into(),
            });
        }
        if let Some(operators) = &self.operators {
            for operator in operators {
                operator.validate()?;
            }
        }
        Ok(())
    }

    /// Reports whether the allow-set grants an operator kind and package.
    pub fn allows(&self, kind: &str, package_id: Option<&str>) -> bool {
        self.operators.as_ref().is_none_or(|operators| {
            operators.iter().any(|grant| {
                grant.kind == kind
                    && grant
                        .package_id
                        .as_deref()
                        .is_none_or(|allowed| package_id == Some(allowed))
            })
        })
    }
}

#[async_trait]
/// Loads and updates tenant operator grants and authorizes registrations.
pub trait TenantOperatorAuthorizationPort: Send + Sync {
    /// Loads the current allow-set for an organization.
    async fn load_allow_set(
        &self,
        organization: &str,
    ) -> Result<Arc<TenantOperatorAllowSet>, CoreError>;

    /// Replaces the allow-set only when its current revision matches the expectation.
    async fn compare_and_set_allow_set(
        &self,
        organization: &str,
        expected_revision: u64,
        operators: BTreeSet<TenantOperatorGrant>,
    ) -> Result<TenantOperatorAllowSet, CoreError>;

    /// Checks the operators in a registration before the shared validation cache is consulted.
    async fn authorize_registration(
        &self,
        registration: &WorkflowRegistration,
        registry: &dyn OperatorRegistry,
    ) -> Result<(), CoreError> {
        let WorkflowProgram::Graph { document } = &registration.program else {
            return Ok(());
        };
        let policy = self
            .load_allow_set(&registration.scope.organization_id)
            .await?;
        policy.validate()?;
        for (_, node) in document.located_nodes() {
            self.authorize_node(
                &registration.scope.organization_id,
                &policy,
                node.as_ref(),
                registry,
            )?;
        }
        Ok(())
    }

    /// Rechecks durable pins on every delivery, including execution-pin cache hits.
    async fn authorize_execution(
        &self,
        scope: &ProductScope,
        pins: &ExecutionPins,
    ) -> Result<(), CoreError> {
        let policy = self.load_allow_set(&scope.organization_id).await?;
        policy.validate()?;
        for pin in pins.operators.values() {
            if !policy.allows(&pin.kind, pin.package_id.as_deref()) {
                return Err(CoreError::PinnedDependencyUnavailable {
                    dependency: pin.kind.clone(),
                });
            }
        }
        Ok(())
    }

    fn authorize_node(
        &self,
        organization: &str,
        policy: &TenantOperatorAllowSet,
        node: &NodeDefinition,
        registry: &dyn OperatorRegistry,
    ) -> Result<(), CoreError> {
        let effective = RuntimePortSet::effective_kind(node);
        let kind = OperatorDescriptor::normalize_kind(effective.as_ref());
        if NodeType::from_operation(&node.operation).is_control()
            || OperatorDescriptor::is_control_primitive(kind.as_ref())
        {
            return Ok(());
        }
        let package = registry
            .package_pin_for(kind.as_ref())
            .map(|pin| pin.package_id);
        if policy.allows(kind.as_ref(), package.as_deref()) {
            Ok(())
        } else {
            Err(CoreError::TenantOperatorDenied {
                kind: kind.into_owned(),
                organization: organization.into(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{TenantOperatorAllowSet, TenantOperatorGrant};

    #[test]
    fn allow_set_matches_kind_and_optional_package_identity() {
        let allow_set = TenantOperatorAllowSet {
            revision: 3,
            operators: Some(BTreeSet::from([TenantOperatorGrant {
                kind: "FLEKTOR.HTTP:REQUEST".into(),
                package_id: Some("flektor.http".into()),
            }])),
        };

        assert!(allow_set.allows("FLEKTOR.HTTP:REQUEST", Some("flektor.http")));
        assert!(!allow_set.allows("FLEKTOR.HTTP:REQUEST", Some("other.http")));
        assert!(!allow_set.allows("FLEKTOR.S3:GET", Some("flektor.s3")));
    }

    #[test]
    fn empty_allow_set_denies_and_inherited_policy_allows() {
        let deny_all = TenantOperatorAllowSet {
            revision: 0,
            operators: Some(BTreeSet::new()),
        };
        let inherit = TenantOperatorAllowSet {
            revision: 0,
            operators: None,
        };

        assert!(!deny_all.allows("FLEKTOR.HTTP:REQUEST", None));
        assert!(inherit.allows("FLEKTOR.HTTP:REQUEST", None));
    }
}

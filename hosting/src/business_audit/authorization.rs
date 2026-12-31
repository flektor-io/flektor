//! Read authorization that follows the scope grants of the Host.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLock;

use async_trait::async_trait;
use flektor_contracts::domain::context::ProductScope;
use flektor_contracts::ports::{
    AdminRole, AuditActor, AuditError, AuditQueryFilter, AuditReadAuthorizationPort, ScopeGrant,
};

/// Reports whether a role has the `audit.read` permission.
///
/// The published role catalog does not change, so the mapping lives with the audit.
fn can_read(role: AdminRole) -> bool {
    matches!(
        role,
        AdminRole::TenantOperator | AdminRole::HostAdministrator
    )
}

/// Allows a read when a grant of the actor gives `audit.read` on the scope of the tenant.
///
/// It denies every other read. An actor has only a subject, so a subject that two issuers use is
/// ambiguous and is denied.
#[derive(Default)]
pub struct AuditGrantAuthorization {
    subjects: RwLock<BTreeMap<String, SubjectGrants>>,
}

#[derive(Default)]
struct SubjectGrants {
    issuers: BTreeSet<String>,
    grants: Vec<ScopeGrant>,
}

impl SubjectGrants {
    fn allows(&self, scope: &ProductScope) -> bool {
        self.issuers.len() == 1
            && self
                .grants
                .iter()
                .any(|grant| grant.matches(scope) && can_read(grant.role))
    }
}

impl AuditGrantAuthorization {
    /// Records the grants of a verified identity.
    pub fn grant(&self, issuer: &str, subject: &str, grants: &[ScopeGrant]) {
        let mut subjects = self
            .subjects
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = subjects.entry(subject.to_owned()).or_default();
        entry.issuers.insert(issuer.to_owned());
        entry.grants.extend_from_slice(grants);
    }

    /// Returns the one scope that the subject can read, when its grants name exactly one.
    ///
    /// The external query request has no scope, so a grant with a wildcard or a missing selector
    /// cannot choose a tenant.
    pub fn readable_scope(&self, subject: &str) -> Option<ProductScope> {
        let subjects = self.subjects.read().ok()?;
        let entry = subjects.get(subject)?;
        let scopes = entry
            .grants
            .iter()
            .filter_map(|grant| {
                ProductScope::new(
                    grant.organization.clone(),
                    grant.project.clone()?,
                    grant.environment.clone()?,
                )
                .ok()
            })
            .filter(|scope| entry.allows(scope))
            .map(|scope| (scope.canonical_key(), scope))
            .collect::<BTreeMap<_, _>>();
        (scopes.len() == 1)
            .then(|| scopes.into_values().next())
            .flatten()
    }
}

#[async_trait]
impl AuditReadAuthorizationPort for AuditGrantAuthorization {
    async fn authorize(
        &self,
        actor: &AuditActor,
        tenant_id: &str,
        _filter: &AuditQueryFilter,
    ) -> Result<bool, AuditError> {
        let mut parts = tenant_id.split('/');
        let (Some(organization), Some(project), Some(environment), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Ok(false);
        };
        let Ok(scope) = ProductScope::new(organization, project, environment) else {
            return Ok(false);
        };
        let subjects = self
            .subjects
            .read()
            .map_err(|_| AuditError::AuthorizationUnavailable)?;
        Ok(subjects
            .get(&actor.id)
            .is_some_and(|entry| entry.allows(&scope)))
    }
}

#[cfg(test)]
mod tests {
    use flektor_contracts::ports::{
        AdminRole, AuditActor, AuditQueryFilter, AuditReadAuthorizationPort, ScopeGrant,
    };

    use super::AuditGrantAuthorization;

    fn grant(role: AdminRole) -> ScopeGrant {
        ScopeGrant {
            organization: "acme".into(),
            project: Some("billing".into()),
            environment: Some("prod".into()),
            role,
        }
    }

    fn actor(id: &str) -> AuditActor {
        AuditActor {
            r#type: "user".into(),
            id: id.into(),
        }
    }

    #[tokio::test]
    async fn only_the_read_permission_of_the_tenant_scope_allows_a_read() {
        // Arrange
        let authorization = AuditGrantAuthorization::default();
        authorization.grant("issuer", "operator", &[grant(AdminRole::TenantOperator)]);
        authorization.grant("issuer", "user", &[grant(AdminRole::WorkflowUser)]);
        authorization.grant("first", "shared", &[grant(AdminRole::TenantOperator)]);
        authorization.grant("second", "shared", &[grant(AdminRole::TenantOperator)]);
        let filter = AuditQueryFilter::default();
        let requests = [
            ("operator", "acme/billing/prod"),
            ("operator", "acme/billing/stage"),
            ("user", "acme/billing/prod"),
            ("shared", "acme/billing/prod"),
            ("unknown", "acme/billing/prod"),
        ];

        // Act
        let mut allowed = Vec::new();
        for (subject, tenant) in requests {
            allowed.push(
                authorization
                    .authorize(&actor(subject), tenant, &filter)
                    .await
                    .expect("decision"),
            );
        }

        // Assert
        assert_eq!(allowed, [true, false, false, false, false]);
        assert_eq!(
            authorization
                .readable_scope("operator")
                .map(|scope| scope.canonical_key()),
            Some("acme/billing/prod".into())
        );
        assert!(authorization.readable_scope("user").is_none());
    }
}

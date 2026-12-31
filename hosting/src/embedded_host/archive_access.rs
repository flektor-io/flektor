//! Who may use the execution archive of a control Host.

use std::collections::BTreeSet;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use super::ScopedControlCredential;
use crate::contracts::ports::{
    AdminRole, AuthorizationDecision, AuthorizationDenyReason, AuthorizationPermission,
    AuthorizationPort, AuthorizationRequest,
};
use crate::domain::error::FlektorError;

/// Decides the archive requests with the authorization port of the Host, or with the scope grants
/// of its credentials when it has none.
///
/// No built-in role has `retention.hold`, so the grants of a tenant operator and of a Host
/// administrator give it. The published role catalog does not change.
pub(super) struct ArchiveAccess {
    pub(super) configured: Option<Arc<dyn AuthorizationPort>>,
    pub(super) credentials: Arc<RwLock<Arc<[ScopedControlCredential]>>>,
}

impl ArchiveAccess {
    fn role_grants(role: AdminRole, permission: AuthorizationPermission) -> bool {
        if permission == AuthorizationPermission::RetentionHold {
            return matches!(
                role,
                AdminRole::TenantOperator | AdminRole::HostAdministrator
            );
        }
        role.permissions().contains(&permission)
    }

    /// A request names only a subject, so one that two issuers use is ambiguous and is denied.
    fn granted(&self, request: &AuthorizationRequest) -> bool {
        let Ok(credentials) = self.credentials.read() else {
            return false;
        };
        let matches = credentials
            .iter()
            .filter_map(|credential| credential.subject_grants(&request.principal))
            .collect::<Vec<_>>();
        let issuers = matches
            .iter()
            .map(|(issuer, _)| *issuer)
            .collect::<BTreeSet<_>>();
        issuers.len() == 1
            && matches.iter().flat_map(|(_, grants)| *grants).any(|grant| {
                grant.matches(&request.scope) && Self::role_grants(grant.role, request.permission)
            })
    }
}

#[async_trait]
impl AuthorizationPort for ArchiveAccess {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        if let Some(configured) = &self.configured {
            return configured.authorize(request).await;
        }
        let decision_id = format!("archive-{}", request.permission.as_str());
        Ok(if self.granted(&request) {
            AuthorizationDecision::Allow {
                decision_id,
                policy_revision: "scope-grants".into(),
                granting_permission: request.permission,
            }
        } else {
            AuthorizationDecision::Deny {
                decision_id,
                reason: AuthorizationDenyReason::PermissionDenied,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, RwLock};

    use super::{ArchiveAccess, ScopedControlCredential};
    use crate::contracts::ports::{
        AdminRole, AuthorizationDecision, AuthorizationPermission, AuthorizationPort,
        AuthorizationRequest, AuthorizationResource, ScopeGrant,
    };
    use crate::domain::context::{Principal, PrincipalKind, ProductScope};

    fn credential(issuer: &str, subject: &str, role: AdminRole) -> ScopedControlCredential {
        ScopedControlCredential::verified_identity(
            issuer,
            subject,
            vec![ScopeGrant {
                organization: "acme".into(),
                project: None,
                environment: None,
                role,
            }],
        )
        .expect("credential")
    }

    fn request(subject: &str, permission: AuthorizationPermission) -> AuthorizationRequest {
        AuthorizationRequest {
            principal: Principal {
                subject: subject.into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
            scope: ProductScope::new("acme", "orders", "prod").expect("scope"),
            permission,
            resource: AuthorizationResource::new("execution", "execution").expect("resource"),
            correlation_id: "correlation".into(),
        }
    }

    #[tokio::test]
    async fn holds_need_an_operator_and_an_ambiguous_subject_is_denied() {
        // Arrange
        let access = ArchiveAccess {
            configured: None,
            credentials: Arc::new(RwLock::new(Arc::from(vec![
                credential("issuer", "user", AdminRole::WorkflowUser),
                credential("issuer", "operator", AdminRole::TenantOperator),
                credential("first", "shared", AdminRole::TenantOperator),
                credential("second", "shared", AdminRole::TenantOperator),
            ]))),
        };
        let requests = [
            ("user", AuthorizationPermission::WorkflowRead),
            ("user", AuthorizationPermission::RetentionHold),
            ("operator", AuthorizationPermission::RetentionHold),
            ("shared", AuthorizationPermission::RetentionHold),
            ("unknown", AuthorizationPermission::WorkflowRead),
        ];

        // Act
        let mut allowed = Vec::new();
        for (subject, permission) in requests {
            let decision = access
                .authorize(request(subject, permission))
                .await
                .expect("decision");
            allowed.push(matches!(decision, AuthorizationDecision::Allow { .. }));
        }

        // Assert
        assert_eq!(allowed, [true, false, true, false, false]);
    }
}

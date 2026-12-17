use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use flektor_contracts::domain::context::{Principal, PrincipalKind, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::AdminSelector;
use flektor_contracts::ports::{
    AcceptedTokens, AdminAuditEvent, AdminAuditPolicy, AdminAuditPort, AdminAuthorizerPort,
    AuthorizationPermission, IdentityError, RequestIdentityVerifier, VerifiedIdentity,
};
use flektor_sdk::host::native::HostAdminServerOptions;
use flektor_sdk::host::{AdminRole, NativeAdminConfig};

const HOST_ADMIN_AUDIENCE: &str = "flektor.host-admin.v1";

pub(crate) struct NativeAdminServer {
    pub options: HostAdminServerOptions,
}

const MAX_NATIVE_ADMIN_AUDIT_EVENTS: usize = 4_096;

#[derive(Default)]
struct NativeAdminAudit {
    events: Mutex<Vec<AdminAuditEvent>>,
}

#[async_trait]
impl AdminAuditPort for NativeAdminAudit {
    async fn record(
        &self,
        event: AdminAuditEvent,
        _policy: AdminAuditPolicy,
    ) -> Result<(), CoreError> {
        let mut events = self
            .events
            .lock()
            .map_err(|_| CoreError::AdminAuditUnavailable)?;
        if events.len() >= MAX_NATIVE_ADMIN_AUDIT_EVENTS {
            return Err(CoreError::AdminAuditUnavailable);
        }
        events.push(event);
        Ok(())
    }
}

impl NativeAdminServer {
    pub(crate) fn new(
        config: NativeAdminConfig,
        execution_token: &str,
        started_at: DateTime<Utc>,
    ) -> Result<Self, String> {
        let token = config.policy.token().to_owned();
        if token == execution_token {
            return Err("admin and execution credentials must be different".into());
        }
        if config.policy.roles().get("host") == Some(&AdminRole::TenantOperator) {
            return Err("host selector requires a host administrator role".into());
        }
        let lifetime = Duration::seconds(
            i64::try_from(config.credential_lifetime_seconds)
                .map_err(|_| "admin credential lifetime is invalid")?,
        );
        let accepted_tokens = Arc::new(
            AcceptedTokens::new(token.clone()).map_err(|_| "admin credential token is invalid")?,
        );
        let verifier = Arc::new(NativeAdminVerifier {
            accepted_tokens,
            expires_at: started_at + lifetime,
        });
        let authorizer = Arc::new(NativeAdminAuthorizer {
            roles: config.policy.roles().clone(),
        });
        Ok(Self {
            options: HostAdminServerOptions::new(
                config.listen,
                token.clone(),
                verifier,
                authorizer,
            )
            .with_audit(Arc::new(NativeAdminAudit::default())),
        })
    }
}

struct NativeAdminVerifier {
    accepted_tokens: Arc<AcceptedTokens>,
    expires_at: DateTime<Utc>,
}

#[async_trait]
impl RequestIdentityVerifier for NativeAdminVerifier {
    async fn verify(
        &self,
        token: &str,
        expected_audience: &str,
        now: DateTime<Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        if expected_audience != HOST_ADMIN_AUDIENCE {
            return Err(IdentityError::AudienceMismatch {
                expected: HOST_ADMIN_AUDIENCE.into(),
                got: expected_audience.into(),
            });
        }
        if !self.accepted_tokens.accepts(token, now) {
            return Err(IdentityError::BadSignature);
        }
        if self.expires_at <= now {
            return Err(IdentityError::Expired {
                exp: self.expires_at.timestamp(),
                now: now.timestamp(),
            });
        }
        Ok(VerifiedIdentity {
            principal: Principal {
                subject: "native-host-admin".into(),
                kind: PrincipalKind::Service,
                on_behalf_of: None,
            },
            issuer: "flektor-native-host".into(),
            key_id: "native-admin-policy".into(),
            expires_at: self.expires_at,
        })
    }

    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        Some(Arc::clone(&self.accepted_tokens))
    }
}

struct NativeAdminAuthorizer {
    roles: BTreeMap<String, AdminRole>,
}

#[async_trait]
impl AdminAuthorizerPort for NativeAdminAuthorizer {
    async fn authorize(
        &self,
        identity: &VerifiedIdentity,
        permission: AuthorizationPermission,
        selector: &AdminSelector,
    ) -> Result<(), CoreError> {
        if identity.issuer != "flektor-native-host" {
            return Err(Self::denied());
        }
        let selector_key = selector.canonical_key();
        let role = self.roles.get(&selector_key).or_else(|| match selector {
            AdminSelector::Host => None,
            AdminSelector::Tenant { .. } => self.roles.get("host"),
            AdminSelector::Workflow { scope, .. } => self
                .roles
                .iter()
                .find(|(binding, _)| {
                    binding
                        .strip_prefix("tenant:")
                        .is_some_and(|tenant_id| tenant_id == scope.organization_id)
                })
                .map(|(_, role)| role)
                .or_else(|| self.roles.get("host")),
        });
        let scope = match selector {
            AdminSelector::Host => ProductScope::default(),
            AdminSelector::Tenant { tenant_id } => {
                ProductScope::new(tenant_id, "admin", "admin").map_err(|_| Self::denied())?
            }
            AdminSelector::Workflow { scope, .. } => scope.clone(),
        };
        let allowed = role.is_some_and(|role| role.allows(permission, selector, &scope));
        if allowed { Ok(()) } else { Err(Self::denied()) }
    }
}

impl NativeAdminAuthorizer {
    fn denied() -> CoreError {
        CoreError::PolicyRejected {
            reason: "administrative permission denied".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use chrono::{Duration, Utc};

    use super::{MAX_NATIVE_ADMIN_AUDIT_EVENTS, NativeAdminAudit, NativeAdminAuthorizer};
    use flektor_contracts::domain::context::{Principal, PrincipalKind, ProductScope};
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::runtime::{
        AdminCommandId, AdminScope, AdminSelector, AdminState,
    };
    use flektor_contracts::ports::{
        AdminAuditEvent, AdminAuditKind, AdminAuditPolicy, AdminAuditPort, AdminAuthorizerPort,
        AuthorizationPermission, VerifiedIdentity,
    };
    use flektor_sdk::host::AdminRole;

    fn tenant_operator_authorizer() -> NativeAdminAuthorizer {
        NativeAdminAuthorizer {
            roles: BTreeMap::from([("tenant:tenant-a".into(), AdminRole::TenantOperator)]),
        }
    }

    fn native_admin_identity() -> VerifiedIdentity {
        VerifiedIdentity {
            principal: Principal {
                subject: "tenant-operator".into(),
                kind: PrincipalKind::Service,
                on_behalf_of: None,
            },
            issuer: "flektor-native-host".into(),
            key_id: "native-admin-policy".into(),
            expires_at: Utc::now() + Duration::minutes(5),
        }
    }

    #[tokio::test]
    async fn native_audit_sink_rejects_events_after_its_limit() {
        // Arrange
        let sink = NativeAdminAudit::default();
        let event = AdminAuditEvent {
            kind: AdminAuditKind::Requested,
            scope: AdminScope::Host,
            command_id: AdminCommandId::new("admin-1").expect("valid command id"),
            actor: Principal::anonymous(),
            permission: AuthorizationPermission::ConfigApply,
            selector: AdminSelector::Host,
            expected_revision: Some(0),
            applied_revision: None,
            state: AdminState::Requested,
        };
        sink.events
            .lock()
            .expect("audit lock")
            .resize(MAX_NATIVE_ADMIN_AUDIT_EVENTS, event.clone());

        // Act
        let result = sink.record(event, AdminAuditPolicy::Required).await;

        // Assert
        assert!(matches!(result, Err(CoreError::AdminAuditUnavailable)));
    }

    #[tokio::test]
    async fn tenant_operator_cannot_pause_global_admission() {
        // Arrange
        let authorizer = tenant_operator_authorizer();

        // Act
        let result = authorizer
            .authorize(
                &native_admin_identity(),
                AuthorizationPermission::HostAdmissionControl,
                &AdminSelector::Host,
            )
            .await;

        // Assert
        assert!(matches!(result, Err(CoreError::PolicyRejected { .. })));
    }

    #[tokio::test]
    async fn tenant_operator_cannot_move_tags_of_another_tenant() {
        // Arrange
        let authorizer = tenant_operator_authorizer();
        let selector = AdminSelector::Workflow {
            scope: ProductScope::new("tenant-b", "orders", "prod").expect("scope"),
            workflow_id: "checkout".into(),
        };

        // Act
        let result = authorizer
            .authorize(
                &native_admin_identity(),
                AuthorizationPermission::RegistryTagMove,
                &selector,
            )
            .await;

        // Assert
        assert!(matches!(result, Err(CoreError::PolicyRejected { .. })));
    }

    #[tokio::test]
    async fn tenant_operator_cannot_disable_versions_of_another_tenant() {
        // Arrange
        let authorizer = tenant_operator_authorizer();
        let selector = AdminSelector::Workflow {
            scope: ProductScope::new("tenant-b", "orders", "prod").expect("scope"),
            workflow_id: "checkout".into(),
        };

        // Act
        let result = authorizer
            .authorize(
                &native_admin_identity(),
                AuthorizationPermission::RegistryVersionDisable,
                &selector,
            )
            .await;

        // Assert
        assert!(matches!(result, Err(CoreError::PolicyRejected { .. })));
    }
}

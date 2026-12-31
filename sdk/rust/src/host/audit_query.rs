//! Authenticates callers of the external audit query with the identities of the control service.

use std::sync::Arc;

use async_trait::async_trait;
use flektor_contracts::domain::context::PrincipalKind;
use flektor_contracts::ports::{
    AuditActor, AuditError, AuditExternalPrincipal, AuditExternalQueryAuthenticatorPort,
    AuditExternalQueryServicePort,
};
use flektor_host::business_audit::{
    AuditExternalQueryService, AuditGrantAuthorization, BusinessAudit,
};
use flektor_host::embedded_host::EmbeddedControlHost;

pub(crate) struct ControlAuditAuthenticator {
    control: Arc<EmbeddedControlHost>,
    authorization: Arc<AuditGrantAuthorization>,
}

#[async_trait]
impl AuditExternalQueryAuthenticatorPort for ControlAuditAuthenticator {
    async fn authenticate_bearer_token(
        &self,
        bearer_token: &str,
    ) -> Result<Option<AuditExternalPrincipal>, AuditError> {
        let identity = match self.control.scope_identity_for_token(bearer_token) {
            Some(identity) => identity,
            None => match self.control.verified_caller(bearer_token).await {
                Some(identity) => identity,
                None => return Ok(None),
            },
        };
        let scope = self
            .authorization
            .readable_scope(&identity.principal.subject)
            .ok_or(AuditError::AuthorizationDenied)?;
        let actor_type = match identity.principal.kind {
            PrincipalKind::User => "user",
            PrincipalKind::Service => "service",
            PrincipalKind::System => "system",
            PrincipalKind::Delegated => "delegated",
        };
        Ok(Some(AuditExternalPrincipal {
            tenant_id: scope.canonical_key(),
            actor: AuditActor {
                r#type: actor_type.into(),
                id: identity.principal.subject,
            },
        }))
    }
}

impl ControlAuditAuthenticator {
    /// Builds the query service that `POST /audit/v1/events/query` serves.
    pub(crate) fn service(
        control: Arc<EmbeddedControlHost>,
        audit: &BusinessAudit,
    ) -> Arc<dyn AuditExternalQueryServicePort> {
        let authenticator = Arc::new(Self {
            control,
            authorization: audit.authorization(),
        });
        Arc::new(AuditExternalQueryService::new(
            audit.store(),
            authenticator,
            audit.authorization(),
        ))
    }
}

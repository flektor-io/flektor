//! Static and issuer/subject credentials with immutable scope grants.

use crate::contracts::ports::{AuthorizationPermission, ScopeGrant, VerifiedIdentity};
use crate::domain::context::{Principal, PrincipalKind, ProductScope};
use chrono::{Duration, Utc};
use sha2::{Digest, Sha256};
use std::fmt::Debug as FmtDebug;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
use std::sync::Arc;

use flektor_plugin_sdk::ConstantTimeToken;

const STATIC_CREDENTIAL_ISSUER: &str = "flektor-scope-credential";

/// A configured bearer or verified identity mapped to an immutable set of scope grants.
#[derive(Clone)]
pub struct ScopedControlCredential {
    token: Option<ConstantTimeToken>,
    identity: Option<(String, String)>,
    credential_id: String,
    grants: Arc<[ScopeGrant]>,
}

impl ScopedControlCredential {
    /// Creates a static bearer credential without retaining a printable copy for diagnostics.
    pub fn static_token(token: impl Into<String>, grants: Vec<ScopeGrant>) -> Result<Self, String> {
        let token = token.into();
        if token.len() < 64 || token.trim().is_empty() {
            return Err("scope credential token is invalid".into());
        }
        Self::validate_grants(&grants)?;
        let digest = Sha256::digest(token.as_bytes());
        Ok(Self {
            token: Some(ConstantTimeToken::new(token)),
            identity: None,
            credential_id: hex::encode(digest),
            grants: Arc::from(grants),
        })
    }

    /// Maps an issuer and subject already verified by the Host identity verifier to grants.
    pub fn verified_identity(
        issuer: impl Into<String>,
        subject: impl Into<String>,
        grants: Vec<ScopeGrant>,
    ) -> Result<Self, String> {
        let issuer = issuer.into();
        let subject = subject.into();
        if issuer.trim().is_empty() || subject.trim().is_empty() {
            return Err("scope credential identity is invalid".into());
        }
        Self::validate_grants(&grants)?;
        Ok(Self {
            token: None,
            identity: Some((issuer, subject)),
            credential_id: String::new(),
            grants: Arc::from(grants),
        })
    }

    fn validate_grants(grants: &[ScopeGrant]) -> Result<(), String> {
        if grants.is_empty() || grants.iter().any(|grant| grant.validate().is_err()) {
            return Err("scope credential grants are invalid".into());
        }
        Ok(())
    }

    pub(crate) fn identity_for_token(&self, token: &str) -> Option<VerifiedIdentity> {
        self.token
            .as_ref()
            .filter(|expected| expected.matches(token))
            .map(|_| VerifiedIdentity {
                principal: Principal {
                    subject: self.credential_id.clone(),
                    kind: PrincipalKind::Service,
                    on_behalf_of: None,
                },
                issuer: STATIC_CREDENTIAL_ISSUER.into(),
                key_id: "static-scope-credential".into(),
                expires_at: Utc::now() + Duration::minutes(5),
            })
    }

    pub(crate) fn accepts_token(&self, token: &str) -> bool {
        self.token
            .as_ref()
            .is_some_and(|expected| expected.matches(token))
    }

    pub(crate) fn grants_for_identity(
        &self,
        identity: &VerifiedIdentity,
    ) -> Option<Arc<[ScopeGrant]>> {
        let matches = if self.token.is_some() {
            identity.issuer == STATIC_CREDENTIAL_ISSUER
                && identity.principal.subject == self.credential_id
        } else {
            self.identity.as_ref().is_some_and(|(issuer, subject)| {
                issuer == &identity.issuer && subject == &identity.principal.subject
            })
        };
        matches.then(|| Arc::clone(&self.grants))
    }

    pub(crate) fn grants_for_principal(&self, principal: &Principal) -> Option<Arc<[ScopeGrant]>> {
        // Durable batch recovery stores only Principal. Without the issuer, an OIDC subject
        // cannot be mapped back to one configured credential safely.
        let matches = self.token.is_some() && principal.subject == self.credential_id;
        matches.then(|| Arc::clone(&self.grants))
    }

    /// Returns the issuer and the grants of the credential whose subject is `principal`.
    pub(crate) fn subject_grants(&self, principal: &Principal) -> Option<(&str, &[ScopeGrant])> {
        if self.token.is_some() {
            return (principal.subject == self.credential_id)
                .then(|| (STATIC_CREDENTIAL_ISSUER, self.grants.as_ref()));
        }
        self.identity
            .as_ref()
            .filter(|(_, subject)| subject == &principal.subject)
            .map(|(issuer, _)| (issuer.as_str(), self.grants.as_ref()))
    }

    pub(crate) fn allows(
        &self,
        principal: &Principal,
        permission: AuthorizationPermission,
        scope: &ProductScope,
    ) -> bool {
        self.grants_for_principal(principal)
            .is_some_and(|grants| grants.iter().any(|grant| grant.allows(permission, scope)))
    }
}

impl FmtDebug for ScopedControlCredential {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        formatter
            .debug_struct("ScopedControlCredential")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("identity_configured", &self.identity.is_some())
            .field("grant_count", &self.grants.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::{ScopeGrant, ScopedControlCredential};
    use crate::contracts::ports::{AdminRole, AuthorizationPermission, VerifiedIdentity};
    use crate::domain::context::{Principal, PrincipalKind, ProductScope};
    use chrono::{Duration, Utc};

    #[test]
    fn issuer_subject_grants_match_verified_identity_and_not_bare_principal() {
        // Arrange
        let credential = ScopedControlCredential::verified_identity(
            "issuer-a",
            "same-subject",
            vec![ScopeGrant {
                organization: "tenant-a".into(),
                project: None,
                environment: None,
                role: AdminRole::WorkflowUser,
            }],
        )
        .expect("identity credential");
        let principal = Principal {
            subject: "same-subject".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        };
        let scope = ProductScope::new("tenant-a", "project", "production").expect("scope");
        let wrong_issuer = VerifiedIdentity {
            principal: principal.clone(),
            issuer: "issuer-b".into(),
            key_id: "key".into(),
            expires_at: Utc::now() + Duration::minutes(1),
        };
        let right_issuer = VerifiedIdentity {
            issuer: "issuer-a".into(),
            ..wrong_issuer.clone()
        };

        // Assert
        assert!(credential.grants_for_identity(&right_issuer).is_some());
        assert!(credential.grants_for_identity(&wrong_issuer).is_none());
        assert!(credential.grants_for_principal(&principal).is_none());
        assert!(!credential.allows(&principal, AuthorizationPermission::WorkflowRead, &scope));
    }

    #[test]
    fn static_token_debug_output_redacts_the_bearer() {
        // Arrange
        let token = "private-scope-token-".to_owned() + &"x".repeat(64);
        let credential = ScopedControlCredential::static_token(
            token.clone(),
            vec![ScopeGrant {
                organization: "tenant-a".into(),
                project: None,
                environment: None,
                role: AdminRole::WorkflowUser,
            }],
        )
        .expect("static credential");

        // Act
        let debug = format!("{credential:?}");

        // Assert
        assert!(!debug.contains(&token));
        assert!(debug.contains("<redacted>"));
    }
}

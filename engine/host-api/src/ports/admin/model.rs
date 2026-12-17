use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::context::Principal;
use crate::domain::error::CoreError;
use crate::domain::runtime::{
    AdminCommandId, AdminCommandIdentity, AdminReceipt, AdminScope, AdminSelector, AdminState,
};
use crate::ports::{AuthorizationPermission, VerifiedIdentity};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminAuditPolicy {
    Required,
    BestEffort,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminAuditKind {
    Requested,
    Result,
    Denied,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminAuditEvent {
    pub kind: AdminAuditKind,
    pub scope: AdminScope,
    pub command_id: AdminCommandId,
    pub actor: Principal,
    pub permission: AuthorizationPermission,
    pub selector: AdminSelector,
    pub expected_revision: Option<u64>,
    pub applied_revision: Option<u64>,
    pub state: AdminState,
}

pub struct AdminAuditEventInput {
    pub kind: AdminAuditKind,
    pub scope: AdminScope,
    pub command_id: AdminCommandId,
    pub permission: AuthorizationPermission,
    pub selector: AdminSelector,
    pub expected_revision: Option<u64>,
    pub applied_revision: Option<u64>,
    pub state: AdminState,
}

impl AdminAuditEvent {
    pub fn from_identity(
        identity: &VerifiedIdentity,
        input: AdminAuditEventInput,
    ) -> Result<Self, CoreError> {
        let event = Self {
            kind: input.kind,
            scope: input.scope,
            command_id: input.command_id,
            actor: identity.principal.clone(),
            permission: input.permission,
            selector: input.selector,
            expected_revision: input.expected_revision,
            applied_revision: input.applied_revision,
            state: input.state,
        };
        event.validate()?;
        Ok(event)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.selector.validate()?;
        if self.selector.admin_scope() != self.scope
            || self.command_id.validate().is_err()
            || self.actor.subject.trim().is_empty()
            || (self.state == AdminState::Applied && self.applied_revision.is_none())
        {
            return Err(CoreError::InvalidCommand {
                reason: "admin audit event is invalid".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminCommandClaim {
    pub identity: AdminCommandIdentity,
    pub owner_id: String,
    pub fence: u64,
    pub expires_at: DateTime<Utc>,
    pub applied_revision: Option<u64>,
}

impl AdminCommandClaim {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.identity.validate()?;
        if self.owner_id.trim().is_empty() || self.fence == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "admin command claim is invalid".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminCommandClaimOutcome {
    Claimed(AdminCommandClaim),
    Completed(AdminReceipt),
    InProgress { retry_after_ms: u64 },
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::{AdminAuditEvent, AdminAuditEventInput, AdminAuditKind, AdminCommandClaim};
    use crate::domain::context::{Principal, PrincipalKind};
    use crate::domain::runtime::{
        AdminCommandId, AdminCommandIdentity, AdminScope, AdminSelector, AdminState,
        RequestFingerprint,
    };
    use crate::ports::{AuthorizationPermission, VerifiedIdentity};

    #[test]
    fn admin_audit_event_uses_the_verified_actor_and_matching_scope() {
        // Arrange
        let identity = VerifiedIdentity {
            principal: Principal {
                subject: "operator-1".into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
            issuer: "issuer-1".into(),
            key_id: "key-1".into(),
            expires_at: Utc
                .with_ymd_and_hms(2026, 10, 18, 12, 0, 0)
                .single()
                .expect("expiry"),
        };
        let scope = AdminScope::tenant("tenant-a").expect("scope");

        // Act
        let event = AdminAuditEvent::from_identity(
            &identity,
            AdminAuditEventInput {
                kind: AdminAuditKind::Requested,
                scope,
                command_id: AdminCommandId::new("command-1").expect("command id"),
                permission: AuthorizationPermission::HostAdmissionControl,
                selector: AdminSelector::Tenant {
                    tenant_id: "tenant-a".into(),
                },
                expected_revision: Some(2),
                applied_revision: None,
                state: AdminState::Requested,
            },
        )
        .expect("event");

        // Assert
        assert_eq!(event.actor.subject, "operator-1");
        assert!(event.validate().is_ok());
    }

    #[test]
    fn admin_command_claim_requires_a_positive_fence() {
        // Arrange
        let identity = AdminCommandIdentity {
            scope: AdminScope::Host,
            command_id: AdminCommandId::new("command-1").expect("command id"),
            fingerprint: RequestFingerprint::new(format!("sha256:{}", "a".repeat(64)))
                .expect("fingerprint"),
        };
        let claim = AdminCommandClaim {
            identity,
            owner_id: "host-a".into(),
            fence: 0,
            expires_at: Utc
                .with_ymd_and_hms(2026, 10, 18, 12, 0, 0)
                .single()
                .expect("expiry"),
            applied_revision: None,
        };

        // Act
        let result = claim.validate();

        // Assert
        assert!(result.is_err());
    }
}

use serde::{Deserialize, Serialize};

use crate::domain::context::Principal;
use crate::domain::error::CoreError;
use crate::domain::runtime::{
    AdminCommandBody, AdminScope, RequestFingerprint, RuntimeConfigRejection,
};

pub const MAX_ADMIN_COMMAND_ID_BYTES: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AdminCommandId(String);

impl AdminCommandId {
    pub fn new(value: impl Into<String>) -> Result<Self, CoreError> {
        let command_id = Self(value.into());
        command_id.validate()?;
        Ok(command_id)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.0.is_empty()
            || self.0.len() > MAX_ADMIN_COMMAND_ID_BYTES
            || !self
                .0
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(CoreError::InvalidCommand {
                reason: "admin command id is invalid".into(),
            });
        }
        Ok(())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminCommand<T> {
    pub command_id: AdminCommandId,
    pub expected_revision: Option<u64>,
    pub reason: String,
    pub body: T,
}

impl<T> AdminCommand<T> {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.command_id.validate()?;
        if self.reason.trim().is_empty() || self.reason.len() > 1024 {
            return Err(CoreError::InvalidCommand {
                reason: "admin command reason is invalid".into(),
            });
        }
        Ok(())
    }
}

impl<T: Serialize> AdminCommand<T> {
    pub fn fingerprint(&self, scope: &AdminScope) -> Result<RequestFingerprint, CoreError> {
        self.validate()?;
        scope.validate()?;
        let input = serde_json::to_value(self).map_err(|_error| CoreError::InvalidCommand {
            reason: "admin command cannot be fingerprinted".into(),
        })?;
        Ok(RequestFingerprint::of(
            "host_admin",
            &scope.canonical_key(),
            &input,
        ))
    }

    pub fn identity(&self, scope: AdminScope) -> Result<AdminCommandIdentity, CoreError> {
        let fingerprint = self.fingerprint(&scope)?;
        Ok(AdminCommandIdentity {
            scope,
            command_id: self.command_id.clone(),
            fingerprint,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminCommandIdentity {
    pub scope: AdminScope,
    pub command_id: AdminCommandId,
    pub fingerprint: RequestFingerprint,
}

impl AdminCommandIdentity {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.command_id.validate()?;
        self.fingerprint
            .validate()
            .map_err(|_| CoreError::InvalidCommand {
                reason: "admin command fingerprint is invalid".into(),
            })
    }
}

impl AdminCommand<AdminCommandBody> {
    pub fn validate_mutation(&self) -> Result<(), CoreError> {
        self.validate()?;
        self.body.validate()?;
        if self.expected_revision.is_none()
            && !matches!(&self.body, AdminCommandBody::OffboardOrganization { .. })
        {
            return Err(CoreError::InvalidCommand {
                reason: "admin mutation requires an expected revision".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminState {
    Requested,
    Validated,
    Accepted,
    Applying,
    Applied,
    PendingRestart,
    Rejected,
    Failed,
    RolledBack,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminReceiptDurability {
    Volatile,
    Durable,
}

impl AdminState {
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Requested, Self::Validated | Self::Rejected)
                | (Self::Validated, Self::Accepted | Self::Rejected)
                | (Self::Accepted, Self::Applying | Self::Rejected)
                | (
                    Self::Applying,
                    Self::Applied
                        | Self::PendingRestart
                        | Self::Rejected
                        | Self::Failed
                        | Self::RolledBack
                )
                | (
                    Self::Applied | Self::PendingRestart | Self::Failed,
                    Self::RolledBack
                )
        )
    }

    pub fn transition(self, next: Self) -> Result<Self, CoreError> {
        if self.can_transition_to(next) {
            Ok(next)
        } else {
            Err(CoreError::InvalidCommand {
                reason: "admin command state transition is invalid".into(),
            })
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Applied | Self::PendingRestart | Self::Rejected | Self::RolledBack
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminReceipt {
    pub scope: AdminScope,
    pub command_id: AdminCommandId,
    pub fingerprint: RequestFingerprint,
    pub state: AdminState,
    pub expected_revision: Option<u64>,
    pub applied_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_restart_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejection: Option<RuntimeConfigRejection>,
    pub durability: AdminReceiptDurability,
    pub actor: Principal,
}

impl AdminReceipt {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.command_id.validate()?;
        if self.actor.subject.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "admin receipt actor is invalid".into(),
            });
        }
        if self.state == AdminState::Applied && self.applied_revision.is_none() {
            return Err(CoreError::InvalidCommand {
                reason: "applied admin receipt requires a revision".into(),
            });
        }
        if self.state == AdminState::PendingRestart && self.pending_restart_paths.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "pending restart admin receipt requires key paths".into(),
            });
        }
        if self.state != AdminState::PendingRestart && !self.pending_restart_paths.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "admin receipt key paths require pending restart state".into(),
            });
        }
        self.fingerprint
            .validate()
            .map_err(|_| CoreError::InvalidCommand {
                reason: "admin receipt fingerprint is invalid".into(),
            })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{AdminCommand, AdminCommandId, AdminReceiptDurability, AdminState};
    use crate::domain::context::{Principal, PrincipalKind};
    use crate::domain::runtime::{AdminCommandBody, AdminReceipt, AdminScope};
    use serde_json::json;

    #[test]
    fn admin_command_fingerprint_is_stable_for_equivalent_json_objects() {
        // Arrange
        let scope = AdminScope::tenant("tenant-a").expect("scope");
        let first = AdminCommand {
            command_id: AdminCommandId::new("command-1").expect("command id"),
            expected_revision: Some(4),
            reason: "planned maintenance".into(),
            body: json!({"enabled": true, "limits": {"worker": 2}}),
        };
        let second = AdminCommand {
            body: json!({"limits": {"worker": 2}, "enabled": true}),
            ..first.clone()
        };

        // Act
        let first_fingerprint = first.fingerprint(&scope).expect("fingerprint");
        let second_fingerprint = second.fingerprint(&scope).expect("fingerprint");

        // Assert
        assert_eq!(first_fingerprint, second_fingerprint);
    }

    #[test]
    fn admin_state_machine_rejects_skipped_and_reversed_states() {
        // Arrange
        let requested = AdminState::Requested;
        let applied = AdminState::Applied;

        // Act
        let skipped = requested.transition(AdminState::Applied);
        let reversed = applied.transition(AdminState::Applying);

        // Assert
        assert!(skipped.is_err());
        assert!(reversed.is_err());
        assert!(AdminState::Applied.is_terminal());
    }

    #[test]
    fn applied_admin_receipt_requires_the_applied_revision() {
        // Arrange
        let receipt = AdminReceipt {
            scope: AdminScope::Host,
            command_id: AdminCommandId::new("command-1").expect("command id"),
            fingerprint: AdminCommand {
                command_id: AdminCommandId::new("command-1").expect("command id"),
                expected_revision: Some(4),
                reason: "planned maintenance".into(),
                body: json!({"enabled": true}),
            }
            .fingerprint(&AdminScope::Host)
            .expect("fingerprint"),
            state: AdminState::Applied,
            expected_revision: Some(4),
            applied_revision: None,
            pending_restart_paths: Vec::new(),
            rejection: None,
            durability: AdminReceiptDurability::Volatile,
            actor: Principal {
                subject: "operator@example.test".into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
        };

        // Act
        let result = receipt.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn pending_restart_receipt_requires_and_preserves_key_paths() {
        // Arrange
        let mut receipt = AdminReceipt {
            scope: AdminScope::Host,
            command_id: AdminCommandId::new("command-1").expect("command id"),
            fingerprint: AdminCommand {
                command_id: AdminCommandId::new("command-1").expect("command id"),
                expected_revision: Some(4),
                reason: "change worker identity".into(),
                body: json!({"ownerId": "new-worker"}),
            }
            .fingerprint(&AdminScope::Host)
            .expect("fingerprint"),
            state: AdminState::PendingRestart,
            expected_revision: Some(4),
            applied_revision: Some(4),
            pending_restart_paths: Vec::new(),
            rejection: None,
            durability: AdminReceiptDurability::Volatile,
            actor: Principal {
                subject: "operator@example.test".into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
        };

        // Act
        let missing_paths = receipt.validate();
        receipt.pending_restart_paths = vec!["worker.ownerId".into()];
        let validated = receipt.validate();
        let mut previous_receipt = serde_json::to_value(&receipt).expect("serialize receipt");
        previous_receipt
            .as_object_mut()
            .expect("receipt is an object")
            .remove("pendingRestartPaths");
        let decoded: AdminReceipt =
            serde_json::from_value(previous_receipt).expect("older receipt remains readable");

        // Assert
        assert!(missing_paths.is_err());
        assert!(validated.is_ok());
        assert!(decoded.pending_restart_paths.is_empty());
    }

    #[test]
    fn admin_mutations_require_an_expected_revision() {
        // Arrange
        let command = AdminCommand {
            command_id: AdminCommandId::new("command-1").expect("command id"),
            expected_revision: None,
            reason: "maintenance".into(),
            body: AdminCommandBody::ResumeAdmission,
        };

        // Act
        let result = command.validate_mutation();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn admin_state_machine_walks_a_mutation_to_a_terminal_state() {
        // Arrange
        let states = [
            AdminState::Requested,
            AdminState::Validated,
            AdminState::Accepted,
            AdminState::Applying,
            AdminState::Applied,
        ];

        // Act
        let transitions = states
            .windows(2)
            .map(|pair| pair[0].transition(pair[1]))
            .collect::<Result<Vec<_>, _>>();

        // Assert
        assert_eq!(
            transitions.expect("legal transitions").last(),
            Some(&AdminState::Applied)
        );
    }

    #[test]
    fn applying_admin_command_can_be_rejected() {
        // Arrange
        let applying = AdminState::Applying;

        // Act
        let rejected = applying.transition(AdminState::Rejected);

        // Assert
        assert_eq!(rejected, Ok(AdminState::Rejected));
        assert!(AdminState::Rejected.is_terminal());
    }
}

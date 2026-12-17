use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::context::ExecutionRef;
use crate::domain::error::CoreError;

pub const MAX_PENDING_GATE_ID_BYTES: usize = 128;
pub const MAX_PENDING_GATE_REASON_BYTES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingGate {
    pub gate_id: String,
    pub execution: ExecutionRef,
    pub scope: PendingGateScope,
    pub state: PendingGateState,
    pub reason: String,
    pub revision: u64,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub released_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingGateScope {
    pub namespace: String,
    pub environment: String,
}

impl PendingGateScope {
    pub fn new(namespace: impl Into<String>, environment: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            environment: environment.into(),
        }
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.namespace.trim().is_empty() || self.environment.trim().is_empty() {
            return Err(CoreError::ScopeInvalid {
                reason: "pending gate namespace and environment are required".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PendingGateState {
    Held,
    Released,
}

impl PendingGate {
    pub fn held(
        gate_id: impl Into<String>,
        execution: ExecutionRef,
        scope: PendingGateScope,
        reason: impl Into<String>,
        revision: u64,
        created_at: DateTime<Utc>,
    ) -> Result<Self, CoreError> {
        let gate = Self {
            gate_id: gate_id.into(),
            execution,
            scope,
            state: PendingGateState::Held,
            reason: reason.into(),
            revision,
            created_at,
            released_at: None,
        };
        gate.validate()?;
        Ok(gate)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        self.execution.validate()?;
        self.scope.validate()?;
        if self.gate_id.trim().is_empty() || self.gate_id.len() > MAX_PENDING_GATE_ID_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "pending gate id is empty or exceeds the bounded contract".into(),
            });
        }
        if self.reason.trim().is_empty() || self.reason.len() > MAX_PENDING_GATE_REASON_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "pending gate reason is empty or exceeds the bounded contract".into(),
            });
        }
        if self.state == PendingGateState::Held && self.released_at.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "held pending gate cannot have a release timestamp".into(),
            });
        }
        if self.state == PendingGateState::Released && self.released_at.is_none() {
            return Err(CoreError::InvalidCommand {
                reason: "released pending gate requires a release timestamp".into(),
            });
        }
        Ok(())
    }

    pub fn is_held(&self) -> bool {
        self.state == PendingGateState::Held
    }

    pub fn release(&self, revision: u64, released_at: DateTime<Utc>) -> Result<Self, CoreError> {
        if !self.is_held() {
            return Err(CoreError::ExecutionConflict);
        }
        let released = Self {
            state: PendingGateState::Released,
            revision,
            released_at: Some(released_at),
            ..self.clone()
        };
        released.validate()?;
        Ok(released)
    }

    pub fn matches_scope(&self, scope: &PendingGateScope) -> bool {
        self.scope == *scope
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::domain::state::{PendingGate, PendingGateScope, PendingGateState};
    use chrono::Utc;

    fn gate() -> PendingGate {
        PendingGate::held(
            "gate-1",
            ExecutionRef::new("workflow", "run-1").expect("execution"),
            PendingGateScope::new("tenant", "test"),
            "operator maintenance",
            3,
            Utc::now(),
        )
        .expect("gate")
    }

    #[test]
    fn held_gate_releases_with_a_new_revision() {
        let current = gate();

        let released = current.release(4, Utc::now()).expect("release");

        assert_eq!(released.state, PendingGateState::Released);
        assert_eq!(released.revision, 4);
        assert!(released.released_at.is_some());
    }

    #[test]
    fn gate_validation_rejects_an_empty_scope() {
        let mut invalid = gate();
        invalid.scope = PendingGateScope::new("", "test");

        let result = invalid.validate();

        assert!(result.is_err());
    }

    #[test]
    fn gate_serialization_round_trips_the_durable_shape() {
        let current = gate();

        let encoded = serde_json::to_value(&current).expect("encode");
        let decoded: PendingGate = serde_json::from_value(encoded).expect("decode");

        assert_eq!(decoded, current);
    }
}

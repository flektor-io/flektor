use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CircuitBreakerPolicyError {
    #[error("circuit_breaker.group must not be empty")]
    EmptyGroup,
    #[error("circuit_breaker.threshold must be positive")]
    ThresholdMustBePositive,
    #[error("circuit_breaker.open_for_ms must be positive")]
    OpenDurationMustBePositive,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircuitBreakerPolicy {
    pub group: String,

    #[serde(default = "CircuitBreakerPolicy::default_threshold")]
    pub threshold: u32,

    #[serde(default = "CircuitBreakerPolicy::default_open_for_ms")]
    pub open_for_ms: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<Value>,
}

impl CircuitBreakerPolicy {
    pub const DEFAULT_THRESHOLD: u32 = 5;
    pub const DEFAULT_OPEN_FOR_MS: u64 = 30_000;

    fn default_threshold() -> u32 {
        Self::DEFAULT_THRESHOLD
    }

    fn default_open_for_ms() -> u64 {
        Self::DEFAULT_OPEN_FOR_MS
    }

    pub fn validate(&self) -> Result<(), CircuitBreakerPolicyError> {
        if self.group.trim().is_empty() {
            return Err(CircuitBreakerPolicyError::EmptyGroup);
        }
        if self.threshold == 0 {
            return Err(CircuitBreakerPolicyError::ThresholdMustBePositive);
        }
        if self.open_for_ms == 0 {
            return Err(CircuitBreakerPolicyError::OpenDurationMustBePositive);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{CircuitBreakerPolicy, CircuitBreakerPolicyError};

    fn policy() -> CircuitBreakerPolicy {
        CircuitBreakerPolicy {
            group: "payments".into(),
            threshold: CircuitBreakerPolicy::default_threshold(),
            open_for_ms: CircuitBreakerPolicy::default_open_for_ms(),
            key: None,
        }
    }

    #[test]
    fn every_unusable_circuit_breaker_setting_is_rejected() {
        // Arrange
        let blank_group = CircuitBreakerPolicy {
            group: "  ".into(),
            ..policy()
        };
        let no_threshold = CircuitBreakerPolicy {
            threshold: 0,
            ..policy()
        };
        let no_window = CircuitBreakerPolicy {
            open_for_ms: 0,
            ..policy()
        };

        // Act
        let results = [
            blank_group.validate(),
            no_threshold.validate(),
            no_window.validate(),
        ];

        // Assert
        assert!(results.iter().all(Result::is_err));
        assert_eq!(
            blank_group.validate(),
            Err(CircuitBreakerPolicyError::EmptyGroup)
        );
        assert_eq!(
            no_threshold.validate(),
            Err(CircuitBreakerPolicyError::ThresholdMustBePositive)
        );
        assert_eq!(
            no_window.validate(),
            Err(CircuitBreakerPolicyError::OpenDurationMustBePositive)
        );
        assert!(policy().validate().is_ok());
    }
}

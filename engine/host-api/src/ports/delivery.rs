use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;
use thiserror::Error;

use crate::domain::error::RetryHint as NodeRetryHint;
pub const MAX_BASE_DELIVERIES: u32 = 5;
pub const MAX_BASE_ELAPSED: Duration = Duration::from_secs(5 * 60);
pub const MAX_BASE_RETRY_DELAY: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryDurability {
    Durable,
    DevelopmentEphemeral,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelayedRequeue {
    Durable,
    DevelopmentEphemeral,
    Unsupported,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryCapabilities {
    pub durability: DeliveryDurability,
    pub delayed_requeue: DelayedRequeue,
    pub poison_replay: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryBudget {
    pub max_deliveries: u32,
    pub max_elapsed_seconds: u64,
    pub max_retry_delay_seconds: u64,
}

impl Default for DeliveryBudget {
    fn default() -> Self {
        Self {
            max_deliveries: MAX_BASE_DELIVERIES,
            max_elapsed_seconds: MAX_BASE_ELAPSED.as_secs(),
            max_retry_delay_seconds: MAX_BASE_RETRY_DELAY.as_secs(),
        }
    }
}

impl DeliveryBudget {
    pub fn validate(&self) -> Result<(), DeliveryPolicyError> {
        if self.max_deliveries == 0 || self.max_deliveries > MAX_BASE_DELIVERIES {
            return Err(DeliveryPolicyError::InvalidBudget(
                "max_deliveries must be in 1..=5".into(),
            ));
        }
        if self.max_elapsed_seconds == 0 || self.max_elapsed_seconds > MAX_BASE_ELAPSED.as_secs() {
            return Err(DeliveryPolicyError::InvalidBudget(
                "max_elapsed_seconds must be in 1..=300".into(),
            ));
        }
        if self.max_retry_delay_seconds == 0
            || self.max_retry_delay_seconds > MAX_BASE_RETRY_DELAY.as_secs()
        {
            return Err(DeliveryPolicyError::InvalidBudget(
                "max_retry_delay_seconds must be in 1..=30".into(),
            ));
        }
        Ok(())
    }

    pub fn max_retry_delay(&self) -> Duration {
        Duration::from_secs(self.max_retry_delay_seconds)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum RetryHint {
    RetryAfter { delay_ms: u64 },
    DoNotRetry,
}

impl RetryHint {
    pub fn validate(&self, budget: &DeliveryBudget) -> Result<(), DeliveryPolicyError> {
        match self {
            Self::RetryAfter { delay_ms } if *delay_ms == 0 => Err(
                DeliveryPolicyError::InvalidHint("retry_after must be positive".into()),
            ),
            Self::RetryAfter { delay_ms }
                if *delay_ms > budget.max_retry_delay().as_millis() as u64 =>
            {
                Err(DeliveryPolicyError::InvalidHint(
                    "retry_after exceeds policy".into(),
                ))
            }
            Self::RetryAfter { .. } | Self::DoNotRetry => Ok(()),
        }
    }

    pub fn delay(&self) -> Option<Duration> {
        match self {
            Self::RetryAfter { delay_ms } => Some(Duration::from_millis(*delay_ms)),
            Self::DoNotRetry => None,
        }
    }
}

impl From<&RetryHint> for NodeRetryHint {
    fn from(value: &RetryHint) -> Self {
        match value {
            RetryHint::RetryAfter { delay_ms } => Self::RetryAfter {
                delay_ms: *delay_ms,
            },
            RetryHint::DoNotRetry => Self::DoNotRetry,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    Ready,
    Claimed,
    Running,
    Committed,
    Delayed,
    Poison,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryClassification {
    Retryable,
    Permanent,
    Cancelled,
    TimedOut,
    DependencyUnavailable,
    Poison,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryState {
    pub status: DeliveryStatus,
    pub delivery_attempts: u32,
    pub execution_attempts: u32,
    pub transport_retries: u32,
    pub next_attempt_at: Option<DateTime<Utc>>,
    pub deadline_at: Option<DateTime<Utc>>,
    pub classification: Option<DeliveryClassification>,
    pub last_error: Option<ErrorEnvelope>,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoisonRecord {
    pub poison_id: String,
    pub delivery_id: String,
    pub fingerprint: String,
    pub payload_bytes: u64,
    pub reason: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorEnvelope {
    pub code: String,
    pub message: String,
    pub classification: DeliveryClassification,
    pub retry_hint: Option<RetryHint>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoisonReplayRequest {
    pub poison_id: String,
    pub actor: String,
    pub reason: String,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoisonReplayReceipt {
    pub poison_id: String,
    pub original_delivery_id: String,
    pub new_delivery_id: String,
    pub idempotency_key: String,
    pub duplicate: bool,
    pub action: String,
}

impl ErrorEnvelope {
    pub fn redacted(
        code: impl Into<String>,
        classification: DeliveryClassification,
        hint: Option<RetryHint>,
    ) -> Self {
        Self {
            code: code.into(),
            message: "delivery failure details redacted".into(),
            classification,
            retry_hint: hint,
        }
    }

    pub fn retry_hint_for_engine(&self) -> Option<NodeRetryHint> {
        self.retry_hint.as_ref().map(NodeRetryHint::from)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum DeliveryPolicyError {
    #[error("invalid delivery budget: <redacted>")]
    InvalidBudget(String),
    #[error("invalid retry hint: <redacted>")]
    InvalidHint(String),
}

impl DeliveryBudget {
    pub fn stable_idempotency_key(
        execution_id: &str,
        invocation_id: &str,
        transition_id: &str,
    ) -> String {
        let mut digest = Sha256::new();
        digest.update(b"flektor-delivery-idempotency-v1\0");
        for value in [execution_id, invocation_id, transition_id] {
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        }
        format!("sha256:{}", hex::encode(digest.finalize()))
    }

    pub fn bounded_retry_delay(
        requested: Duration,
        budget: &DeliveryBudget,
        hint: Option<&RetryHint>,
        deadline_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Option<Duration>, DeliveryPolicyError> {
        budget.validate()?;
        if let Some(hint) = hint {
            hint.validate(budget)?;
            if matches!(hint, RetryHint::DoNotRetry) {
                return Ok(None);
            }
        }
        let requested = hint.and_then(RetryHint::delay).unwrap_or(requested);
        let mut delay = requested.min(budget.max_retry_delay());
        if let Some(deadline_at) = deadline_at {
            let remaining = (deadline_at - now).to_std().unwrap_or_default();
            if remaining.is_zero() {
                return Ok(None);
            }
            delay = delay.min(remaining);
        }
        Ok(Some(delay))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error;
    use crate::ports::delivery::{
        DeliveryBudget, DeliveryClassification, Duration, ErrorEnvelope, RetryHint, Utc,
    };

    #[test]
    fn the_budget_caps_every_requested_retry_delay() {
        // Arrange
        let budget = DeliveryBudget::default();
        let now = Utc::now();

        // Act
        let accepted = budget.validate();
        let over_the_hint = RetryHint::RetryAfter { delay_ms: 30_001 }.validate(&budget);
        let capped =
            DeliveryBudget::bounded_retry_delay(Duration::from_secs(45), &budget, None, None, now)
                .expect("bounded");
        let refused = DeliveryBudget::bounded_retry_delay(
            Duration::from_secs(1),
            &budget,
            Some(&RetryHint::DoNotRetry),
            None,
            now,
        )
        .expect("bounded");

        // Assert
        assert!(accepted.is_ok());
        assert!(over_the_hint.is_err());
        assert_eq!(capped, Some(Duration::from_secs(30)));
        assert_eq!(refused, None);
    }

    #[test]
    fn the_idempotency_key_is_stable_and_carries_no_payload() {
        // Arrange
        let parts = ("execution", "invocation", "transition");

        // Act
        let first = DeliveryBudget::stable_idempotency_key(parts.0, parts.1, parts.2);
        let again = DeliveryBudget::stable_idempotency_key(parts.0, parts.1, parts.2);

        // Assert
        assert_eq!(first, again);
        assert!(first.starts_with("sha256:"));
        assert!(!first.contains("execution"));
    }

    #[test]
    fn a_redacted_envelope_hides_the_failure_details() {
        // Arrange
        let hint = Some(RetryHint::RetryAfter { delay_ms: 100 });

        // Act
        let envelope = ErrorEnvelope::redacted(
            "DEPENDENCY_UNAVAILABLE",
            DeliveryClassification::DependencyUnavailable,
            hint,
        );

        // Assert
        assert_eq!(envelope.message, "delivery failure details redacted");
    }

    #[test]
    fn an_error_envelope_exposes_its_hint_to_the_engine() {
        // Arrange
        let retry_after = ErrorEnvelope::redacted(
            "DEPENDENCY_UNAVAILABLE",
            DeliveryClassification::DependencyUnavailable,
            Some(RetryHint::RetryAfter { delay_ms: 17 }),
        );
        let do_not_retry = ErrorEnvelope::redacted(
            "INVALID_INPUT",
            DeliveryClassification::Permanent,
            Some(RetryHint::DoNotRetry),
        );

        // Act
        let retry_after_hint = retry_after.retry_hint_for_engine();
        let do_not_retry_hint = do_not_retry.retry_hint_for_engine();

        // Assert
        assert_eq!(
            retry_after_hint,
            Some(error::RetryHint::RetryAfter { delay_ms: 17 })
        );
        assert_eq!(do_not_retry_hint, Some(error::RetryHint::DoNotRetry));
    }
}

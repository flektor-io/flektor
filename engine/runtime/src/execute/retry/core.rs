use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use crate::domain::error::{NodeFailure, RetryHint as NodeRetryHint};
use crate::domain::node::BreakpointMode;
use crate::domain::node::OnMaxAttempts;
use crate::domain::state::AttemptRecord;
use crate::domain::utils::JsonMap;

#[derive(Clone, Debug)]
pub struct Policy {
    pub max_attempts: i32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub backoff_multiplier: f64,
    pub retry_on: RetryOn,
    pub retry_on_configured: bool,
    pub on_max_attempts: OnMaxAttempts,
    pub max_next_delay: Option<Duration>,
    pub allow_terminate: bool,
    pub expiration: Option<Duration>,
    pub non_retryable: Vec<String>,
    pub retry_if: Option<JsonMap>,
}

#[derive(Clone, Debug, Default)]
pub struct RetryOn {
    pub http_status: Vec<i32>,
    pub errors: Vec<String>,
    pub transport_kinds: Vec<String>,
    pub domain_codes: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ErrorClass {
    pub code: String,
    pub http_status: i32,
}

#[derive(Clone, Debug, Default)]
pub struct RetryInputs {
    pub event: Option<Arc<JsonMap>>,
    pub strict_null_comparisons: bool,
    pub node_id: String,
    pub durable: bool,
    pub initial_attempt: i32,
    pub initial_history: Vec<AttemptRecord>,
    pub retry_deadline_at: Option<chrono::DateTime<chrono::Utc>>,
    pub breakpoint: Option<BreakpointMode>,
}

pub trait RetryFailure: Display {
    fn classified_failure(&self) -> Option<NodeFailure> {
        None
    }

    fn retry_hint(&self) -> Option<NodeRetryHint> {
        self.classified_failure()
            .and_then(|failure| failure.retry_hint)
    }
}

impl RetryFailure for String {}
impl RetryFailure for &str {}

#[cfg(test)]
mod tests {
    use crate::execute::retry::core::RetryFailure;

    #[test]
    fn default_retry_failure_classification_is_empty() {
        // Arrange
        let owned = String::from("failure");
        let borrowed = "failure";

        // Act
        let owned_classification = owned.classified_failure();
        let borrowed_classification = borrowed.classified_failure();

        // Assert
        assert!(owned_classification.is_none());
        assert!(borrowed_classification.is_none());
    }
}

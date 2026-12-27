use serde::{Deserialize, Serialize};

use crate::domain::utils::JsonMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Action taken after a retry policy reaches its attempt limit.
pub enum OnMaxAttempts {
    /// Fail the node activation after the final attempt.
    Fail,
    #[default]
    /// Pause the workflow for operator intervention after the final attempt.
    Pause,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Retry limits and error selectors for a node operation.
pub struct RetryPolicy {
    /// Maximum number of attempts, including the initial attempt.
    pub max_attempts: u32,

    /// Delay before the first retry, in milliseconds.
    pub backoff_ms: u64,

    #[serde(default)]
    /// Optional ceiling for the exponential backoff delay, in milliseconds.
    pub max_backoff_ms: Option<u64>,

    #[serde(default)]
    /// Optional multiplier applied to each successive backoff delay.
    pub backoff_multiplier: Option<f64>,

    #[serde(default)]
    /// Optional set of error categories eligible for retry.
    pub retry_on: Option<RetryOn>,

    #[serde(default)]
    /// Action taken when the attempt limit is reached.
    pub on_max_attempts: OnMaxAttempts,

    #[serde(default)]
    /// Maximum delay accepted from an operation's retry request, in milliseconds.
    pub max_next_delay_ms: Option<u64>,

    #[serde(default)]
    /// Optional absolute retry window measured from the first attempt, in milliseconds.
    pub expiration_ms: Option<u64>,

    #[serde(default)]
    /// Error codes that always bypass retries.
    pub non_retryable: Option<Vec<String>>,

    #[serde(default)]
    /// Optional expression that must evaluate true for an error to be retried.
    pub retry_if: Option<JsonMap>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Error properties used to decide whether a failed attempt can be retried.
pub struct RetryOn {
    #[serde(default)]
    /// HTTP status codes that may be retried.
    pub http_statuses: Option<Vec<u16>>,

    #[serde(default)]
    /// Stable error codes that may be retried.
    pub error_codes: Option<Vec<String>>,

    #[serde(default)]
    /// Transport error kinds that may be retried.
    pub transport_kinds: Option<Vec<String>>,

    #[serde(default)]
    /// Domain error codes that may be retried.
    pub domain_codes: Option<Vec<String>>,
}

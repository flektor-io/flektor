use serde::{Deserialize, Serialize};
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::error::{ERROR_CONTRACT_VERSION, ErrorCode};
use crate::domain::utils::{JsonMap, Version};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum RetryHint {
    RetryAfter { delay_ms: u64 },
    DoNotRetry,
}

impl RetryHint {
    pub fn delay_ms(&self) -> Option<u64> {
        match self {
            Self::RetryAfter { delay_ms } => Some(*delay_ms),
            Self::DoNotRetry => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "behavior", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FailureBehavior {
    Retry {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_delay_ms: Option<u64>,
    },
    Pause {
        reason: String,
    },
    Fail,
    Terminate {
        reason: String,
    },
}

impl Default for FailureBehavior {
    fn default() -> Self {
        Self::Retry {
            next_delay_ms: None,
        }
    }
}

impl FailureBehavior {
    pub fn retry() -> Self {
        Self::Retry {
            next_delay_ms: None,
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Retry { .. } => "retry",
            Self::Pause { .. } => "pause",
            Self::Fail => "fail",
            Self::Terminate { .. } => "terminate",
        }
    }

    pub fn next_delay_ms(&self) -> Option<u64> {
        match self {
            Self::Retry { next_delay_ms } => *next_delay_ms,
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFailure {
    pub code: ErrorCode,
    pub message: String,
    pub behavior: FailureBehavior,
    #[serde(default, skip_serializing_if = "JsonMap::is_empty")]
    pub details: JsonMap,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_hint: Option<RetryHint>,
    pub contract_version: Version,
}

impl NodeFailure {
    pub fn new(code: ErrorCode, message: impl Into<String>, behavior: FailureBehavior) -> Self {
        Self {
            code,
            message: message.into(),
            behavior,
            details: JsonMap::new(),
            retry_hint: None,
            contract_version: ERROR_CONTRACT_VERSION,
        }
    }

    pub fn with_details(mut self, details: JsonMap) -> Self {
        self.details = details;
        self
    }
}

impl Display for NodeFailure {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, "[{}] <redacted>", self.code)
    }
}

impl Error for NodeFailure {}

#[cfg(test)]
mod tests {
    use super::RetryHint;
    use crate::domain::error::ErrorCode;
    use crate::domain::error::{
        ERROR_CONTRACT_VERSION, Error, FailureBehavior, JsonMap, NodeFailure,
    };

    #[test]
    fn failure_behavior_defaults_and_labels() {
        // Arrange
        let retry = FailureBehavior::retry();
        let delayed = FailureBehavior::Retry {
            next_delay_ms: Some(50),
        };
        let pause = FailureBehavior::Pause {
            reason: "wait".into(),
        };
        let terminate = FailureBehavior::Terminate {
            reason: "stop".into(),
        };

        // Act
        let encoded = serde_json::to_value(&FailureBehavior::Fail).unwrap();

        // Assert
        assert_eq!(
            FailureBehavior::default(),
            FailureBehavior::Retry {
                next_delay_ms: None
            }
        );
        assert_eq!(retry.label(), "retry");
        assert_eq!(retry.next_delay_ms(), None);
        assert_eq!(delayed.next_delay_ms(), Some(50));
        assert_eq!(pause.label(), "pause");
        assert_eq!(FailureBehavior::Fail.label(), "fail");
        assert_eq!(terminate.label(), "terminate");
        assert!(
            FailureBehavior::Fail.next_delay_ms().is_none()
                && FailureBehavior::Pause { reason: "x".into() }
                    .next_delay_ms()
                    .is_none()
        );
        assert_eq!(encoded["behavior"], "FAIL");
    }

    #[test]
    fn node_failure_builders_and_display() {
        // Arrange
        let mut details = JsonMap::new();
        details.insert("k".into(), serde_json::json!("v"));

        // Act
        let failure = NodeFailure::new(ErrorCode::NodeFailed, "boom", FailureBehavior::Fail)
            .with_details(details);
        let encoded = serde_json::to_value(NodeFailure::new(
            ErrorCode::NodeTimeout,
            "timeout",
            FailureBehavior::retry(),
        ))
        .unwrap();

        // Assert
        assert_eq!(failure.to_string(), "[NODE_FAILED] <redacted>");
        assert_eq!(failure.contract_version, ERROR_CONTRACT_VERSION);
        assert!(!failure.details.is_empty());
        assert!(Error::source(&failure).is_none());
        assert!(encoded.get("details").is_none());
    }

    #[test]
    fn retry_hints_are_part_of_the_failure_contract() {
        // Arrange
        let mut failure =
            NodeFailure::new(ErrorCode::NodeFailed, "transient", FailureBehavior::retry());
        failure.retry_hint = Some(RetryHint::RetryAfter { delay_ms: 23 });

        // Act
        let encoded = serde_json::to_value(&failure).unwrap();
        let decoded: NodeFailure = serde_json::from_value(encoded.clone()).unwrap();

        // Assert
        assert_eq!(decoded, failure);
        assert_eq!(encoded["retryHint"]["kind"], "retryAfter");
        assert_eq!(encoded["retryHint"]["delay_ms"], 23);
    }
}

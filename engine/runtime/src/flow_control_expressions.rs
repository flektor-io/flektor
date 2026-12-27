use crate::domain::error::CoreError;
use crate::domain::node::{FlowControl, FlowControlKind};
use crate::domain::utils::MAX_FLOW_CONTROL_KEY_BYTES;
use crate::expression_engine::{Environment, ExpressionResolver};

/// Evaluates an optional partition key for flow-control decisions.
pub trait FlowControlKeyEvaluation {
    /// Evaluates the key using the supplied workflow environment.
    fn evaluate_key(&self, environment: &Environment) -> Result<Option<String>, CoreError>;
}

impl FlowControlKeyEvaluation for FlowControl {
    fn evaluate_key(&self, environment: &Environment) -> Result<Option<String>, CoreError> {
        let key = match self.kind()? {
            FlowControlKind::Concurrency => {
                &self
                    .concurrency
                    .as_ref()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "flowControl concurrency policy is missing".into(),
                    })?
                    .key
            }
            FlowControlKind::Throttle => {
                &self
                    .throttle
                    .as_ref()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "flowControl throttle policy is missing".into(),
                    })?
                    .key
            }
            FlowControlKind::RateLimit => {
                &self
                    .rate_limit
                    .as_ref()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "flowControl rateLimit policy is missing".into(),
                    })?
                    .key
            }
            FlowControlKind::Debounce => return Ok(None),
            FlowControlKind::Singleton => {
                &self
                    .singleton
                    .as_ref()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "flowControl singleton policy is missing".into(),
                    })?
                    .key
            }
        };
        let value =
            ExpressionResolver::resolve_owned(key, &environment.as_env()).map_err(|error| {
                CoreError::InvalidCommand {
                    reason: error.to_string(),
                }
            })?;
        let text = value.as_str().ok_or_else(|| CoreError::InvalidCommand {
            reason: "flowControl key expression must produce a string".into(),
        })?;
        if text.is_empty() || text.len() > MAX_FLOW_CONTROL_KEY_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "flowControl key must be non-empty and bounded".into(),
            });
        }
        Ok(Some(text.to_owned()))
    }
}

use crate::domain::error::CoreError;
use crate::domain::node::{FlowControl, FlowControlKind, SingletonMode};
use crate::domain::utils::{Component, MAX_FLOW_CONTROL_KEY_BYTES};
use crate::expressions::EVENT_EXPR;
use serde_json::Value;

pub trait FlowControlExpressionValidation {
    fn validate(&self) -> Result<(), CoreError>;
}

impl FlowControlExpressionValidation for FlowControl {
    fn validate(&self) -> Result<(), CoreError> {
        FlowControlExpressionValidator::validate(self)
    }
}

struct FlowControlExpressionValidator;

impl FlowControlExpressionValidator {
    fn validate(flow_control: &FlowControl) -> Result<(), CoreError> {
        let kind = flow_control.kind()?;
        match kind {
            FlowControlKind::Concurrency => {
                let policy =
                    flow_control
                        .concurrency
                        .as_ref()
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "flowControl concurrency policy is missing".into(),
                        })?;
                Self::validate_key(&policy.key, "flowControl.concurrency.key")?;
                if policy.limit == 0 {
                    return Err(CoreError::InvalidCommand {
                        reason: "flowControl concurrency limit must be positive".into(),
                    });
                }
            }
            FlowControlKind::Throttle => {
                let policy =
                    flow_control
                        .throttle
                        .as_ref()
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "flowControl throttle policy is missing".into(),
                        })?;
                Self::validate_key(&policy.key, "flowControl.throttle.key")?;
                Self::validate_window(policy.limit, policy.period_ms, "throttle")?;
            }
            FlowControlKind::RateLimit => {
                let policy =
                    flow_control
                        .rate_limit
                        .as_ref()
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "flowControl rateLimit policy is missing".into(),
                        })?;
                Self::validate_key(&policy.key, "flowControl.rateLimit.key")?;
                Self::validate_window(policy.limit, policy.period_ms, "rateLimit")?;
            }
            FlowControlKind::Debounce => {
                let policy =
                    flow_control
                        .debounce
                        .as_ref()
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "flowControl debounce policy is missing".into(),
                        })?;
                if policy.period_ms == 0 || policy.timeout_ms == 0 {
                    return Err(CoreError::InvalidCommand {
                        reason: "flowControl debounce periodMs and timeoutMs must be positive"
                            .into(),
                    });
                }
            }
            FlowControlKind::Singleton => {
                let policy =
                    flow_control
                        .singleton
                        .as_ref()
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "flowControl singleton policy is missing".into(),
                        })?;
                Self::validate_key(&policy.key, "flowControl.singleton.key")?;
                if matches!(policy.mode, SingletonMode::Cancel)
                    && policy
                        .reason
                        .as_deref()
                        .is_none_or(|reason| reason.trim().is_empty())
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "flowControl singleton cancel requires a reason".into(),
                    });
                }
                if let Some(reason) = &policy.reason {
                    Component::validate_bounded(reason, "flowControl singleton reason", 1024)?;
                }
            }
        }
        Ok(())
    }

    fn validate_window(limit: u32, period_ms: u64, name: &str) -> Result<(), CoreError> {
        if limit == 0 || period_ms == 0 {
            return Err(CoreError::InvalidCommand {
                reason: format!("flowControl {name} limit and periodMs must be positive"),
            });
        }
        Ok(())
    }

    fn validate_key(key: &Value, path: &str) -> Result<(), CoreError> {
        if let Value::String(text) = key {
            if text.is_empty() || text.len() > MAX_FLOW_CONTROL_KEY_BYTES {
                return Err(CoreError::InvalidCommand {
                    reason: format!("{path} must be non-empty and bounded"),
                });
            }
            if text.trim_start().starts_with('@') {
                return EVENT_EXPR.check(key, path).map_err(|diagnostic| {
                    CoreError::InvalidCommand {
                        reason: diagnostic.to_string(),
                    }
                });
            }
            return Ok(());
        }
        EVENT_EXPR
            .check(key, path)
            .map_err(|diagnostic| CoreError::InvalidCommand {
                reason: diagnostic.to_string(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::FlowControlExpressionValidation;
    use crate::domain::node::{
        ConcurrencyControl, ConcurrencyScope, DebounceControl, FlowControl, FlowControlKind,
        RateLimitControl, SingletonControl, SingletonMode, ThrottleControl,
    };
    use serde_json::json;

    #[test]
    fn flow_control_validates_each_policy_and_its_exclusive_shape() {
        // Arrange
        let policies = [
            FlowControl {
                concurrency: Some(ConcurrencyControl {
                    key: json!("orders"),
                    limit: 2,
                    scope: ConcurrencyScope::Trigger,
                }),
                ..FlowControl::default()
            },
            FlowControl {
                throttle: Some(ThrottleControl {
                    limit: 2,
                    period_ms: 1000,
                    burst: 1,
                    key: json!("orders"),
                }),
                ..FlowControl::default()
            },
            FlowControl {
                rate_limit: Some(RateLimitControl {
                    limit: 2,
                    period_ms: 1000,
                    key: json!("orders"),
                }),
                ..FlowControl::default()
            },
            FlowControl {
                debounce: Some(DebounceControl {
                    period_ms: 1000,
                    timeout_ms: 2000,
                }),
                ..FlowControl::default()
            },
            FlowControl {
                singleton: Some(SingletonControl {
                    key: json!("orders"),
                    mode: SingletonMode::Skip,
                    reason: None,
                }),
                ..FlowControl::default()
            },
        ];

        // Act
        let results = policies
            .iter()
            .map(FlowControl::validate)
            .collect::<Vec<_>>();

        // Assert
        assert!(results.iter().all(Result::is_ok));
        assert_eq!(
            policies[0].kind().expect("kind"),
            FlowControlKind::Concurrency
        );
        assert_eq!(policies[3].kind().expect("kind"), FlowControlKind::Debounce);
    }

    #[test]
    fn flow_control_rejects_invalid_limits_and_requires_cancel_reasons() {
        // Arrange
        let invalid = FlowControl {
            throttle: Some(ThrottleControl {
                limit: 0,
                period_ms: 0,
                burst: 0,
                key: json!("orders"),
            }),
            singleton: Some(SingletonControl {
                key: json!("orders"),
                mode: SingletonMode::Cancel,
                reason: None,
            }),
            ..FlowControl::default()
        };

        // Act
        let result = invalid.validate();

        assert!(result.is_err());
        let cancellation = FlowControl {
            singleton: Some(SingletonControl {
                key: json!("orders"),
                mode: SingletonMode::Cancel,
                reason: None,
            }),
            ..FlowControl::default()
        };

        // Assert
        assert!(cancellation.validate().is_err());
    }
}

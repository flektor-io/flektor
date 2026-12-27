use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::error::CoreError;
use crate::domain::utils::{Component, MAX_FLOW_CONTROL_KEY_BYTES};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FlowControl {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<ConcurrencyControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throttle: Option<ThrottleControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit: Option<RateLimitControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debounce: Option<DebounceControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub singleton: Option<SingletonControl>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConcurrencyControl {
    pub key: Value,
    pub limit: u32,
    #[serde(default)]
    pub scope: ConcurrencyScope,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConcurrencyScope {
    Workflow,
    #[default]
    Trigger,
    Execution,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ThrottleControl {
    pub limit: u32,
    pub period_ms: u64,
    #[serde(default)]
    pub burst: u32,
    pub key: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RateLimitControl {
    pub limit: u32,
    pub period_ms: u64,
    pub key: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DebounceControl {
    pub period_ms: u64,
    pub timeout_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SingletonControl {
    pub key: Value,
    pub mode: SingletonMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SingletonMode {
    Skip,
    Cancel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlowControlKind {
    Concurrency,
    Throttle,
    RateLimit,
    Debounce,
    Singleton,
}

impl FlowControlKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Concurrency => "concurrency",
            Self::Throttle => "throttle",
            Self::RateLimit => "rateLimit",
            Self::Debounce => "debounce",
            Self::Singleton => "singleton",
        }
    }
}

impl FlowControl {
    pub fn kind(&self) -> Result<FlowControlKind, CoreError> {
        let kinds = [
            (self.concurrency.is_some(), FlowControlKind::Concurrency),
            (self.throttle.is_some(), FlowControlKind::Throttle),
            (self.rate_limit.is_some(), FlowControlKind::RateLimit),
            (self.debounce.is_some(), FlowControlKind::Debounce),
            (self.singleton.is_some(), FlowControlKind::Singleton),
        ];
        let mut selected = kinds
            .into_iter()
            .filter_map(|(present, kind)| present.then_some(kind));
        let Some(kind) = selected.next() else {
            return Err(CoreError::InvalidCommand {
                reason: "flowControl must declare exactly one policy".into(),
            });
        };
        if selected.next().is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "flowControl policies are mutually exclusive".into(),
            });
        }
        Ok(kind)
    }

    pub(crate) fn validate_domain(&self) -> Result<(), CoreError> {
        let kind = self.kind()?;
        match kind {
            FlowControlKind::Concurrency => {
                let policy =
                    self.concurrency
                        .as_ref()
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "flowControl concurrency policy is missing".into(),
                        })?;
                validate_key_domain(&policy.key, "flowControl.concurrency.key")?;
                if policy.limit == 0 {
                    return Err(CoreError::InvalidCommand {
                        reason: "flowControl concurrency limit must be positive".into(),
                    });
                }
            }
            FlowControlKind::Throttle => {
                let policy = self
                    .throttle
                    .as_ref()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "flowControl throttle policy is missing".into(),
                    })?;
                validate_key_domain(&policy.key, "flowControl.throttle.key")?;
                validate_window(policy.limit, policy.period_ms, "throttle")?;
            }
            FlowControlKind::RateLimit => {
                let policy = self
                    .rate_limit
                    .as_ref()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "flowControl rateLimit policy is missing".into(),
                    })?;
                validate_key_domain(&policy.key, "flowControl.rateLimit.key")?;
                validate_window(policy.limit, policy.period_ms, "rateLimit")?;
            }
            FlowControlKind::Debounce => {
                let policy = self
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
                let policy = self
                    .singleton
                    .as_ref()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "flowControl singleton policy is missing".into(),
                    })?;
                validate_key_domain(&policy.key, "flowControl.singleton.key")?;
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
}

fn validate_window(limit: u32, period_ms: u64, name: &str) -> Result<(), CoreError> {
    if limit == 0 || period_ms == 0 {
        return Err(CoreError::InvalidCommand {
            reason: format!("flowControl {name} limit and periodMs must be positive"),
        });
    }
    Ok(())
}

fn validate_key_domain(key: &Value, path: &str) -> Result<(), CoreError> {
    if let Value::String(text) = key
        && (text.is_empty() || text.len() > MAX_FLOW_CONTROL_KEY_BYTES)
    {
        return Err(CoreError::InvalidCommand {
            reason: format!("{path} must be non-empty and bounded"),
        });
    }
    Ok(())
}

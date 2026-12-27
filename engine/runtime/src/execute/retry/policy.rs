use std::time::Duration;

use serde_json::Value;

use crate::domain::node::{NodeDefinition, OnMaxAttempts};
use crate::domain::utils::JsonMap;

use crate::execute::retry::{Policy, RetryOn};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct PolicyBounds {
    pub min_attempts: i32,
    pub default_max_backoff: Duration,
    pub default_multiplier: f64,
}

impl Default for PolicyBounds {
    fn default() -> Self {
        Self {
            min_attempts: 1,
            default_max_backoff: Duration::from_secs(30),
            default_multiplier: 2.0,
        }
    }
}

pub(crate) fn normalize_attempts(value: i32, bounds: PolicyBounds) -> i32 {
    value.max(bounds.min_attempts)
}

pub(crate) fn normalize_backoff(value: Duration, bounds: PolicyBounds) -> Duration {
    if value.is_zero() {
        bounds.default_max_backoff
    } else {
        value
    }
}

pub(crate) fn normalize_multiplier(value: f64, bounds: PolicyBounds) -> f64 {
    if value < 1.0 {
        bounds.default_multiplier
    } else {
        value
    }
}

pub fn default_policy() -> Policy {
    Policy {
        max_attempts: 1,
        initial_backoff: Duration::from_millis(100),
        max_backoff: Duration::from_secs(30),
        backoff_multiplier: 2.0,
        retry_on: RetryOn::default(),
        retry_on_configured: false,
        on_max_attempts: OnMaxAttempts::Pause,
        max_next_delay: None,
        allow_terminate: false,
        expiration: None,
        non_retryable: Vec::new(),
        retry_if: None,
    }
}

pub fn policy_from_map(raw: &JsonMap) -> Policy {
    let mut policy = default_policy();
    if let Some(value) = int_value(raw.get("maxAttempts")) {
        policy.max_attempts = value;
    }
    if let Some(value) = int_value(raw.get("initialBackoffMs")) {
        policy.initial_backoff = Duration::from_millis(value as u64);
    }
    if let Some(value) = int_value(raw.get("maxBackoffMs")) {
        policy.max_backoff = Duration::from_millis(value as u64);
    }
    if let Some(value) = float_value(raw.get("backoffMultiplier")) {
        policy.backoff_multiplier = value;
    }
    if let Some(Value::String(value)) = raw.get("onMaxAttempts") {
        policy.on_max_attempts = match value.as_str() {
            "fail" => OnMaxAttempts::Fail,
            _ => OnMaxAttempts::Pause,
        };
    }
    if let Some(value) = int_value(raw.get("maxNextDelayMs")) {
        policy.max_next_delay = Some(Duration::from_millis(value.max(0) as u64));
    }
    if let Some(Value::Object(retry_on)) = raw.get("retryOn") {
        policy.retry_on_configured = true;
        policy.retry_on.http_status = int_slice(retry_on.get("httpStatus"));
        policy.retry_on.errors = string_slice(retry_on.get("errors"));
        policy.retry_on.transport_kinds = string_slice(retry_on.get("transportKinds"));
        policy.retry_on.domain_codes = string_slice(retry_on.get("domainCodes"));
    }
    policy.expiration = int_value_u64(raw.get("expirationMs")).map(Duration::from_millis);
    policy.non_retryable = string_slice(raw.get("nonRetryable"));
    policy.retry_if = raw.get("retryIf").and_then(Value::as_object).cloned();
    normalize_policy(policy)
}

pub fn policy_from_node(definition: &NodeDefinition) -> Policy {
    let Some(retries) = definition.policies.retries.as_ref() else {
        let mut policy = default_policy();
        policy.on_max_attempts = OnMaxAttempts::Fail;
        return policy;
    };
    let mut policy = default_policy();
    policy.max_attempts = retries.max_attempts as i32;
    policy.initial_backoff = Duration::from_millis(retries.backoff_ms);
    if let Some(max) = retries.max_backoff_ms {
        policy.max_backoff = Duration::from_millis(max);
    }
    if let Some(multiplier) = retries.backoff_multiplier {
        policy.backoff_multiplier = multiplier;
    }
    if let Some(retry_on) = retries.retry_on.as_ref() {
        policy.retry_on_configured = true;
        policy.retry_on.http_status = retry_on
            .http_statuses
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|status| *status as i32)
            .collect();
        policy.retry_on.errors = retry_on.error_codes.clone().unwrap_or_default();
        policy.retry_on.transport_kinds = retry_on.transport_kinds.clone().unwrap_or_default();
        policy.retry_on.domain_codes = retry_on.domain_codes.clone().unwrap_or_default();
    }
    policy.on_max_attempts = retries.on_max_attempts;
    policy.max_next_delay = retries.max_next_delay_ms.map(Duration::from_millis);
    policy.expiration = retries.expiration_ms.map(Duration::from_millis);
    policy.non_retryable = retries.non_retryable.clone().unwrap_or_default();
    policy.retry_if.clone_from(&retries.retry_if);
    normalize_policy(policy)
}

pub fn normalize_policy(mut policy: Policy) -> Policy {
    let bounds = PolicyBounds::default();
    policy.max_attempts = normalize_attempts(policy.max_attempts, bounds);
    policy.max_backoff = normalize_backoff(policy.max_backoff, bounds);
    policy.backoff_multiplier = normalize_multiplier(policy.backoff_multiplier, bounds);
    if policy.max_next_delay.is_some_and(|delay| delay.is_zero()) {
        policy.max_next_delay = None;
    }
    policy
}

fn int_value(raw: Option<&Value>) -> Option<i32> {
    match raw? {
        Value::Number(n) => n.as_i64().map(|v| v as i32).or_else(|| {
            n.as_f64().and_then(|v| {
                if (v - v.trunc()).abs() < f64::EPSILON {
                    Some(v as i32)
                } else {
                    None
                }
            })
        }),
        _ => None,
    }
}

fn int_value_u64(raw: Option<&Value>) -> Option<u64> {
    match raw? {
        Value::Number(number) => number.as_u64().or_else(|| {
            number
                .as_f64()
                .and_then(|value| (value >= 0.0 && value.fract() == 0.0).then_some(value as u64))
        }),
        _ => None,
    }
}

fn float_value(raw: Option<&Value>) -> Option<f64> {
    match raw? {
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

fn int_slice(raw: Option<&Value>) -> Vec<i32> {
    let Some(Value::Array(values)) = raw else {
        return Vec::new();
    };
    values.iter().filter_map(|v| int_value(Some(v))).collect()
}

fn string_slice(raw: Option<&Value>) -> Vec<String> {
    let Some(Value::Array(values)) = raw else {
        return Vec::new();
    };
    values
        .iter()
        .filter_map(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{RetryOn, RetryPolicy};

    use crate::execute::retry::policy::{
        Duration, JsonMap, NodeDefinition, OnMaxAttempts, PolicyBounds, Value, normalize_attempts,
        normalize_backoff, normalize_multiplier, policy_from_map, policy_from_node,
    };

    #[test]
    fn bounds_are_stable_and_non_zero() {
        let bounds = PolicyBounds::default();
        assert_eq!(normalize_attempts(0, bounds), 1);
        assert_eq!(
            normalize_backoff(Duration::ZERO, bounds),
            Duration::from_secs(30)
        );
        assert_eq!(normalize_multiplier(0.5, bounds), 2.0);
    }

    #[test]
    fn policy_wire_values_cover_numeric_fallbacks_and_retry_filters() {
        let policy = policy_from_map(&JsonMap::from_iter([
            ("maxAttempts".into(), Value::String("bad".into())),
            (
                "initialBackoffMs".into(),
                Value::Number(serde_json::Number::from(12)),
            ),
            ("maxBackoffMs".into(), Value::Bool(true)),
            (
                "backoffMultiplier".into(),
                Value::Number(serde_json::Number::from_f64(1.5).unwrap()),
            ),
            ("onMaxAttempts".into(), Value::String("unexpected".into())),
            (
                "maxNextDelayMs".into(),
                Value::Number(serde_json::Number::from(7)),
            ),
            (
                "retryOn".into(),
                serde_json::json!({"httpStatus": "not-array", "errors": [" ok ", "", 4]}),
            ),
        ]));
        assert_eq!(policy.max_attempts, 1);
        assert_eq!(policy.initial_backoff, Duration::from_millis(12));
        assert_eq!(policy.max_backoff, Duration::from_secs(30));
        assert_eq!(policy.backoff_multiplier, 1.5);
        assert_eq!(policy.max_next_delay, Some(Duration::from_millis(7)));
        assert_eq!(policy.retry_on.http_status, Vec::<i32>::new());
        assert_eq!(policy.retry_on.errors, vec!["ok"]);

        let mut node = NodeDefinition::default();
        node.policies.retries = Some(RetryPolicy {
            max_attempts: 0,
            backoff_ms: 0,
            max_backoff_ms: None,
            backoff_multiplier: Some(0.5),
            retry_on: Some(RetryOn {
                http_statuses: Some(vec![503]),
                error_codes: Some(vec!["timeout".into()]),
                transport_kinds: None,
                domain_codes: None,
            }),
            on_max_attempts: OnMaxAttempts::Fail,
            max_next_delay_ms: None,
            expiration_ms: None,
            non_retryable: None,
            retry_if: None,
        });
        let from_node = policy_from_node(&node);
        assert_eq!(from_node.max_attempts, 1);
        assert_eq!(from_node.max_backoff, Duration::from_secs(30));
        assert_eq!(from_node.backoff_multiplier, 2.0);
        assert!(from_node.retry_on_configured);
        assert_eq!(from_node.retry_on.http_status, vec![503]);
        assert_eq!(from_node.retry_on.errors, vec!["timeout"]);
    }
}

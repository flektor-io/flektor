use crate::domain::utils::JsonMap;
use serde::{Deserialize, Serialize};

use crate::domain::node::{
    CachePolicy, CircuitBreakerPolicy, HookFailurePolicy, RepeatPolicy, RetryPolicy,
    SimulationConfig,
};

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodePolicies {
    #[serde(default)]
    pub timeout: Option<u64>,

    #[serde(default)]
    pub retries: Option<RetryPolicy>,

    #[serde(default)]
    pub simulation: Option<SimulationConfig>,

    #[serde(default)]
    pub compensate_with: Option<String>,

    #[serde(default)]
    pub cache: Option<CachePolicy>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<CircuitBreakerPolicy>,

    #[serde(default)]
    pub on_failure: Option<OnFailure>,

    #[serde(default)]
    pub on_skip: Option<OnSkip>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat: Option<RepeatPolicy>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_failure: Option<HookFailurePolicy>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnFailure {
    #[default]
    Fail,
    Continue,
    Pause,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OnBudgetExhausted {
    #[default]
    Fail,
    #[serde(rename_all = "camelCase")]
    Degrade { node: String },
    #[serde(rename_all = "camelCase")]
    Terminate {
        #[serde(default)]
        output: JsonMap,
    },
}

impl OnBudgetExhausted {
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::Degrade { .. } => "degrade",
            Self::Terminate { .. } => "terminate",
        }
    }

    pub fn degrade_target(&self) -> Option<&str> {
        match self {
            Self::Fail | Self::Terminate { .. } => None,
            Self::Degrade { node } => Some(node.trim()).filter(|name| !name.is_empty()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnSkip {
    #[default]
    Propagate,
    Continue,
    MarkSuccess,
}

impl NodePolicies {
    pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;

    pub fn timeout_ms(&self) -> u64 {
        self.timeout.unwrap_or(Self::DEFAULT_TIMEOUT_MS)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{
        CircuitBreakerPolicy, JsonMap, NodePolicies, OnBudgetExhausted, OnFailure, OnSkip,
        RepeatPolicy,
    };
    use crate::domain::node::{OnRepeatLimit, RepeatMode};

    #[test]
    fn every_budget_exhaustion_policy_reports_its_label_and_target() {
        // Arrange
        let policies = [
            OnBudgetExhausted::Fail,
            OnBudgetExhausted::Degrade {
                node: "  fallback  ".into(),
            },
            OnBudgetExhausted::Terminate {
                output: JsonMap::new(),
            },
        ];

        // Act
        let labels: Vec<&str> = policies.iter().map(OnBudgetExhausted::label).collect();
        let targets: Vec<Option<&str>> = policies
            .iter()
            .map(OnBudgetExhausted::degrade_target)
            .collect();

        // Assert
        assert_eq!(labels, vec!["fail", "degrade", "terminate"]);
        assert_eq!(targets, vec![None, Some("fallback"), None]);
    }

    #[test]
    fn a_blank_degrade_target_is_reported_as_absent() {
        // Arrange
        let policy = OnBudgetExhausted::Degrade { node: "   ".into() };

        // Act
        let target = policy.degrade_target();

        // Assert
        assert!(target.is_none());
    }

    #[test]
    fn the_budget_policy_round_trips_through_its_tagged_json_form() {
        // Arrange
        let policies = [
            OnBudgetExhausted::Fail,
            OnBudgetExhausted::Degrade {
                node: "fallback".into(),
            },
            OnBudgetExhausted::Terminate {
                output: JsonMap::new(),
            },
        ];

        // Act
        let round_tripped: Vec<OnBudgetExhausted> = policies
            .iter()
            .map(|policy| {
                let encoded = serde_json::to_value(policy).expect("serialize");
                serde_json::from_value(encoded).expect("decode")
            })
            .collect();

        // Assert
        assert_eq!(round_tripped, policies.to_vec());
        assert_eq!(OnBudgetExhausted::default(), OnBudgetExhausted::Fail);
    }

    #[test]
    fn default_policies_leave_timeout_undeclared() {
        // Arrange
        let declared = NodePolicies::default();

        // Act
        let policies = declared.clone();

        // Assert
        assert_eq!(policies.timeout, None);
        assert_eq!(policies.timeout_ms(), NodePolicies::DEFAULT_TIMEOUT_MS);
        assert_eq!(policies.retries, None);
        assert_eq!(policies.simulation, None);
        assert_eq!(policies.on_failure, None);
        assert_eq!(policies.on_skip, None);
        assert_eq!(policies.repeat, None);
    }

    #[test]
    fn an_undeclared_timeout_is_distinguishable_from_a_declared_one() {
        // Arrange
        let without = "{}";
        let with = r#"{"timeout": 30000}"#;

        // Act
        let bare: NodePolicies = serde_json::from_str(without).expect("policies");
        let declared: NodePolicies = serde_json::from_str(with).expect("policies");

        // Assert
        assert_eq!(bare.timeout, None);
        assert_eq!(declared.timeout, Some(30000));
        assert_eq!(bare.timeout_ms(), declared.timeout_ms());
    }

    #[test]
    fn on_failure_round_trips() {
        // Arrange
        let wires = [
            r#"{"on_failure": "continue"}"#,
            r#"{"on_failure": "fail"}"#,
            r#"{"on_failure": "retry"}"#,
        ];

        // Act
        let decoded = wires.map(serde_json::from_str::<NodePolicies>);
        let reencoded = decoded[0]
            .as_ref()
            .map(|policies| serde_json::to_value(policies).expect("serialize"));

        // Assert
        assert_eq!(
            decoded[0].as_ref().expect("policies").on_failure,
            Some(OnFailure::Continue)
        );
        assert_eq!(
            decoded[1].as_ref().expect("policies").on_failure,
            Some(OnFailure::Fail)
        );
        assert!(decoded[2].is_err());
        assert_eq!(
            reencoded.expect("policies")["on_failure"],
            serde_json::json!("continue")
        );
    }

    #[test]
    fn on_skip_round_trips() {
        // Arrange
        let wire = r#"{"on_skip":"mark_success"}"#;

        // Act
        let policies: NodePolicies = serde_json::from_str(wire).expect("policies");
        let reencoded = serde_json::to_value(&policies).expect("serialize");

        // Assert
        assert_eq!(policies.on_skip, Some(OnSkip::MarkSuccess));
        assert_eq!(reencoded["on_skip"], serde_json::json!("mark_success"));
    }

    #[test]
    fn repeat_policy_validates_the_durable_loop_guardrails() {
        // Arrange
        let policy = RepeatPolicy {
            mode: RepeatMode::Until,
            condition: serde_json::json!({"$eq": [1, 1]})
                .as_object()
                .unwrap()
                .clone(),
            interval_ms: 100,
            backoff_multiplier: Some(1.5),
            max_interval_ms: Some(1_000),
            limit: 3,
            on_limit: OnRepeatLimit::Fail,
            jitter: Some(0.1),
        };

        // Act
        let accepted = policy.validate();
        let without_limit = RepeatPolicy {
            limit: 0,
            ..policy.clone()
        }
        .validate();
        let wide_jitter = RepeatPolicy {
            jitter: Some(1.1),
            ..policy
        }
        .validate();

        // Assert
        assert!(accepted.is_ok());
        assert!(without_limit.is_err());
        assert!(wide_jitter.is_err());
    }

    #[test]
    fn policies_round_trip() {
        // Arrange
        let json = r#"{
            "timeout": 10000,
            "retries": {
                "max_attempts": 3,
                "backoff_ms": 1000,
                "backoff_multiplier": 2.0
            },
            "simulation": {
                "force_failure": true,
                "failure_message": "Simulated error",
                "latency_ms": 500
            }
        }"#;

        // Act
        let policies: NodePolicies = serde_json::from_str(json).unwrap();

        // Assert
        assert_eq!(policies.timeout, Some(10000));
        assert!(policies.retries.is_some());
        assert!(policies.simulation.is_some());

        let serialized = serde_json::to_string(&policies).unwrap();
        let re_parsed: NodePolicies = serde_json::from_str(&serialized).unwrap();
        assert_eq!(policies, re_parsed);
    }

    #[test]
    fn timeout_defaults_when_omitted() {
        // Arrange
        let json = r#"{ "retries": { "max_attempts": 1, "backoff_ms": 0 } }"#;

        // Act
        let policies: NodePolicies = serde_json::from_str(json).unwrap();

        // Assert
        assert_eq!(policies.timeout_ms(), NodePolicies::DEFAULT_TIMEOUT_MS);
    }

    #[test]
    fn unknown_field_is_rejected() {
        // Arrange
        let json = r#"{ "timeout": 1000, "unknownField": "value" }"#;

        // Act
        let result: Result<NodePolicies, _> = serde_json::from_str(json);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn simulation_with_latency_round_trips() {
        // Arrange
        let json = r#"{
            "timeout": 5000,
            "simulation": {
                "force_failure": false,
                "latency_ms": 2000
            }
        }"#;
        let policies: NodePolicies = serde_json::from_str(json).unwrap();

        // Act
        let simulation = policies.simulation.unwrap();

        // Assert
        assert!(!simulation.force_failure);
        assert_eq!(simulation.latency_ms, Some(2000));
    }

    #[test]
    fn retry_policy_accepts_partial_payloads() {
        // Arrange
        let json = r#"{
            "retries": {
                "max_attempts": 2,
                "backoff_ms": 500
            }
        }"#;
        let policies: NodePolicies = serde_json::from_str(json).unwrap();

        // Act
        let retry = policies.retries.unwrap();

        // Assert
        assert_eq!(retry.max_attempts, 2);
        assert_eq!(retry.backoff_ms, 500);
        assert_eq!(retry.backoff_multiplier, None);
    }

    #[test]
    fn cache_policy_round_trips() {
        // Arrange
        let json = r#"{
            "cache": {
                "key": "order_{{ input.order_id }}",
                "ttl_seconds": 3600
            }
        }"#;
        let policies: NodePolicies = serde_json::from_str(json).unwrap();

        // Act
        let cache = policies.cache.unwrap();

        // Assert
        assert_eq!(cache.key, "order_{{ input.order_id }}");
        assert_eq!(cache.ttl_seconds, Some(3600));
    }

    #[test]
    fn circuit_breaker_policy_uses_dependency_defaults() {
        // Arrange
        let policies: NodePolicies =
            serde_json::from_str(r#"{"circuit_breaker":{"group":"siisa"}}"#).unwrap();

        // Act
        let breaker = policies.circuit_breaker.unwrap();

        // Assert
        assert_eq!(breaker.threshold, CircuitBreakerPolicy::DEFAULT_THRESHOLD);
        assert_eq!(
            breaker.open_for_ms,
            CircuitBreakerPolicy::DEFAULT_OPEN_FOR_MS
        );
        assert!(breaker.validate().is_ok());
    }

    #[test]
    fn circuit_breaker_policy_rejects_invalid_values() {
        // Arrange
        let policies: NodePolicies = serde_json::from_str(
            r#"{"circuit_breaker":{"group":"","threshold":0,"open_for_ms":0}}"#,
        )
        // Act
        .unwrap();

        // Assert
        assert!(policies.circuit_breaker.unwrap().validate().is_err());
    }
}

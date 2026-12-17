use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

const MIN_WINDOW_MS: u64 = 1_000;
const MAX_WINDOW_MS: u64 = 604_800_000;
const MAX_THRESHOLD: u32 = 1_000_000;

/// Workflow-level policies that apply before and after each execution.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowPolicies {
    /// Shared version-level circuit breaker policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<WorkflowCircuitBreakerPolicy>,
}

impl WorkflowPolicies {
    /// Returns whether this value has no serialized policy fields.
    pub fn is_empty(&self) -> bool {
        self.circuit_breaker.is_none()
    }
}

/// Version-level circuit-breaker configuration for a workflow.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowCircuitBreakerPolicy {
    /// Optional expression that adds a stable discriminator to the default breaker key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<Value>,
    /// Failure counter threshold, rolling window, and open duration.
    #[serde(default)]
    pub failure: WorkflowCircuitBreakerFailurePolicy,
    /// Recovery counter threshold and rolling window.
    #[serde(default)]
    pub recovery: WorkflowCircuitBreakerRecoveryPolicy,
    /// Optional expression that classifies an execution outcome as failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_when: Option<Value>,
    /// Optional result returned when admission finds the breaker open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_open: Option<WorkflowCircuitBreakerOpenPolicy>,
    /// Admission behavior when the configured store is unavailable.
    #[serde(default)]
    pub on_store_error: WorkflowCircuitBreakerStoreErrorPolicy,
}

impl WorkflowCircuitBreakerPolicy {
    /// Validates counter thresholds and windows before the runtime uses this policy.
    pub fn validate(&self) -> Result<(), WorkflowCircuitBreakerPolicyError> {
        if self.failure.threshold > MAX_THRESHOLD {
            return Err(WorkflowCircuitBreakerPolicyError::FailureThresholdOutOfRange);
        }
        if self.recovery.threshold > MAX_THRESHOLD {
            return Err(WorkflowCircuitBreakerPolicyError::RecoveryThresholdOutOfRange);
        }
        validate_window(
            self.failure.counter_window_ms,
            WorkflowCircuitBreakerPolicyError::FailureWindowOutOfRange,
        )?;
        validate_window(
            self.failure.open_for_ms,
            WorkflowCircuitBreakerPolicyError::OpenDurationOutOfRange,
        )?;
        validate_window(
            self.recovery.counter_window_ms,
            WorkflowCircuitBreakerPolicyError::RecoveryWindowOutOfRange,
        )?;
        if self.on_open.as_ref().is_some_and(|policy| {
            policy
                .output
                .as_ref()
                .is_some_and(|output| !output.is_object())
        }) {
            return Err(WorkflowCircuitBreakerPolicyError::OpenOutputMustBeObject);
        }
        Ok(())
    }
}

/// State of one workflow-version circuit breaker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowCircuitBreakerState {
    /// The workflow version admits requests and counts failures.
    Closed,
    /// The open duration elapsed; admitted requests count recovery successes.
    Recovering,
    /// The workflow version rejects requests until its open deadline or manual enablement.
    Open,
}

impl WorkflowCircuitBreakerState {
    /// Returns the stable lowercase state name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Recovering => "recovering",
            Self::Open => "open",
        }
    }
}

/// Counter selected for an execution admitted by the workflow breaker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowCircuitBreakerMode {
    /// The execution was admitted while closed and contributes failures.
    CountFailures,
    /// The execution was admitted while recovering and contributes successes.
    CountSuccesses,
    /// The execution bypassed breaker accounting.
    None,
}

/// Durable decision returned before a workflow execution begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowCircuitBreakerAdmission {
    /// Whether the execution may start.
    pub admitted: bool,
    /// Counter mode pinned for this execution.
    pub mode: WorkflowCircuitBreakerMode,
    /// State observed or established by this admission.
    pub state: WorkflowCircuitBreakerState,
    /// Open deadline, absent for closed, recovering, or manually disabled state.
    pub open_until_ms: Option<i64>,
}

/// Current workflow breaker state and its unexpired counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowCircuitBreakerSnapshot {
    /// Current state of the breaker.
    pub state: WorkflowCircuitBreakerState,
    /// Open deadline, absent for a manual disable.
    pub open_until_ms: Option<i64>,
    /// Number of failures in the current counter window.
    pub failures: u32,
    /// Number of recovery successes in the current counter window.
    pub successes: u32,
}

/// State transition made by a workflow breaker operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowCircuitBreakerTransition {
    /// State before the transition.
    pub from: WorkflowCircuitBreakerState,
    /// State after the transition.
    pub to: WorkflowCircuitBreakerState,
}

/// Replay record for a workflow circuit-breaker admission.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowCircuitAdmissionRecord {
    /// SHA-256 digest of the fully scoped logical key.
    pub key_hash: String,
    /// Decision made before entry scheduling.
    pub admission: WorkflowCircuitBreakerAdmission,
    /// Output used if an open breaker short-circuited this execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short_circuited_output: Option<Value>,
}

fn validate_window(
    value: u64,
    error: WorkflowCircuitBreakerPolicyError,
) -> Result<(), WorkflowCircuitBreakerPolicyError> {
    if !(MIN_WINDOW_MS..=MAX_WINDOW_MS).contains(&value) {
        return Err(error);
    }
    Ok(())
}

/// Failure counter configuration for the version-level breaker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowCircuitBreakerFailurePolicy {
    /// The breaker opens when failures become strictly greater than this count.
    #[serde(default = "WorkflowCircuitBreakerFailurePolicy::default_threshold")]
    pub threshold: u32,
    /// Counter expiry, refreshed after every failure.
    #[serde(default = "WorkflowCircuitBreakerFailurePolicy::default_counter_window_ms")]
    pub counter_window_ms: u64,
    /// Duration before an expired open state enters recovery.
    #[serde(default = "WorkflowCircuitBreakerFailurePolicy::default_open_for_ms")]
    pub open_for_ms: u64,
}

impl WorkflowCircuitBreakerFailurePolicy {
    const fn default_threshold() -> u32 {
        10
    }

    const fn default_counter_window_ms() -> u64 {
        60_000
    }

    const fn default_open_for_ms() -> u64 {
        300_000
    }
}

impl Default for WorkflowCircuitBreakerFailurePolicy {
    fn default() -> Self {
        Self {
            threshold: Self::default_threshold(),
            counter_window_ms: Self::default_counter_window_ms(),
            open_for_ms: Self::default_open_for_ms(),
        }
    }
}

/// Recovery counter configuration for the version-level breaker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowCircuitBreakerRecoveryPolicy {
    /// The breaker closes when successes become strictly greater than this count.
    #[serde(default = "WorkflowCircuitBreakerRecoveryPolicy::default_threshold")]
    pub threshold: u32,
    /// Counter expiry, refreshed after every recovery success.
    #[serde(default = "WorkflowCircuitBreakerRecoveryPolicy::default_counter_window_ms")]
    pub counter_window_ms: u64,
}

impl WorkflowCircuitBreakerRecoveryPolicy {
    const fn default_threshold() -> u32 {
        20
    }

    const fn default_counter_window_ms() -> u64 {
        60_000
    }
}

impl Default for WorkflowCircuitBreakerRecoveryPolicy {
    fn default() -> Self {
        Self {
            threshold: Self::default_threshold(),
            counter_window_ms: Self::default_counter_window_ms(),
        }
    }
}

/// Optional short-circuit response returned for an open breaker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowCircuitBreakerOpenPolicy {
    /// Response object used to complete the execution without running a node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
}

/// Behavior for admission when the breaker store cannot be reached.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowCircuitBreakerStoreErrorPolicy {
    /// Admit the execution and skip breaker recording.
    #[default]
    Allow,
    /// Reject the execution as if the breaker were open.
    Reject,
}

/// Validation failures for workflow-level circuit-breaker configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum WorkflowCircuitBreakerPolicyError {
    /// The failure threshold exceeds the supported bound.
    #[error("workflow circuit breaker failure threshold exceeds 1000000")]
    FailureThresholdOutOfRange,
    /// The recovery threshold exceeds the supported bound.
    #[error("workflow circuit breaker recovery threshold exceeds 1000000")]
    RecoveryThresholdOutOfRange,
    /// The failure counter window is outside the supported range.
    #[error(
        "workflow circuit breaker failure counter window must be between 1000 and 604800000 milliseconds"
    )]
    FailureWindowOutOfRange,
    /// The open duration is outside the supported range.
    #[error(
        "workflow circuit breaker open duration must be between 1000 and 604800000 milliseconds"
    )]
    OpenDurationOutOfRange,
    /// The recovery counter window is outside the supported range.
    #[error(
        "workflow circuit breaker recovery counter window must be between 1000 and 604800000 milliseconds"
    )]
    RecoveryWindowOutOfRange,
    /// A short-circuit output must be a JSON object.
    #[error("workflow circuit breaker onOpen.output must be an object")]
    OpenOutputMustBeObject,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::domain::workflow::{
        WorkflowCircuitBreakerFailurePolicy, WorkflowCircuitBreakerOpenPolicy,
        WorkflowCircuitBreakerPolicy, WorkflowCircuitBreakerPolicyError,
        WorkflowCircuitBreakerRecoveryPolicy, WorkflowCircuitBreakerStoreErrorPolicy,
        WorkflowPolicies,
    };

    #[test]
    fn defaults_match_the_documented_version_breaker() {
        let policy = WorkflowCircuitBreakerPolicy::default();

        assert_eq!(policy.failure.threshold, 10);
        assert_eq!(policy.failure.counter_window_ms, 60_000);
        assert_eq!(policy.failure.open_for_ms, 300_000);
        assert_eq!(policy.recovery.threshold, 20);
        assert_eq!(policy.recovery.counter_window_ms, 60_000);
        assert_eq!(
            policy.on_store_error,
            WorkflowCircuitBreakerStoreErrorPolicy::Allow
        );
        assert!(policy.validate().is_ok());
    }

    #[test]
    fn validates_threshold_window_and_short_circuit_output_bounds() {
        let cases = [
            (
                WorkflowCircuitBreakerPolicy {
                    failure: WorkflowCircuitBreakerFailurePolicy {
                        threshold: 1_000_001,
                        ..WorkflowCircuitBreakerFailurePolicy::default()
                    },
                    ..WorkflowCircuitBreakerPolicy::default()
                },
                WorkflowCircuitBreakerPolicyError::FailureThresholdOutOfRange,
            ),
            (
                WorkflowCircuitBreakerPolicy {
                    recovery: WorkflowCircuitBreakerRecoveryPolicy {
                        threshold: 1_000_001,
                        ..WorkflowCircuitBreakerRecoveryPolicy::default()
                    },
                    ..WorkflowCircuitBreakerPolicy::default()
                },
                WorkflowCircuitBreakerPolicyError::RecoveryThresholdOutOfRange,
            ),
            (
                WorkflowCircuitBreakerPolicy {
                    failure: WorkflowCircuitBreakerFailurePolicy {
                        counter_window_ms: 999,
                        ..WorkflowCircuitBreakerFailurePolicy::default()
                    },
                    ..WorkflowCircuitBreakerPolicy::default()
                },
                WorkflowCircuitBreakerPolicyError::FailureWindowOutOfRange,
            ),
            (
                WorkflowCircuitBreakerPolicy {
                    failure: WorkflowCircuitBreakerFailurePolicy {
                        open_for_ms: 604_800_001,
                        ..WorkflowCircuitBreakerFailurePolicy::default()
                    },
                    ..WorkflowCircuitBreakerPolicy::default()
                },
                WorkflowCircuitBreakerPolicyError::OpenDurationOutOfRange,
            ),
            (
                WorkflowCircuitBreakerPolicy {
                    on_open: Some(WorkflowCircuitBreakerOpenPolicy {
                        output: Some(json!("not an object")),
                    }),
                    ..WorkflowCircuitBreakerPolicy::default()
                },
                WorkflowCircuitBreakerPolicyError::OpenOutputMustBeObject,
            ),
        ];

        for (policy, expected) in cases {
            assert_eq!(policy.validate(), Err(expected));
        }
    }

    #[test]
    fn empty_workflow_policies_are_omitted_from_serialized_definitions() {
        let policies = WorkflowPolicies::default();
        assert!(policies.is_empty());
        assert_eq!(
            serde_json::to_value(policies).expect("policies serialize"),
            json!({})
        );
    }
}

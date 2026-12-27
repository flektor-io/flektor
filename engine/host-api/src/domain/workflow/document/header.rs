use serde::{Deserialize, Serialize};
use serde_json::Map;
use std::collections::BTreeMap as CollectionsBTreeMap;

use crate::domain::context::{ProfileSelector, WorkerSelector};
use crate::domain::node::{OnBudgetExhausted, RetryPolicy};
use crate::domain::workflow::{
    CompletionPolicy, InvocationTrigger, WorkflowPolicies, WorkflowTracePolicy,
};
use crate::telemetry::MetricsPolicy;

/// A suppression recorded in a workflow definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GuardrailSuppression {
    /// Diagnostic code suppressed by this entry.
    pub code: String,
    /// Node identifier or authoring path covered by the suppression.
    pub target: String,
    /// Human-readable reason retained with the workflow version.
    pub reason: String,
}

/// Versioned authoring guardrails selected by a workflow definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowGuardrails {
    /// Immutable rule-set identifier, such as `decision-strict/v1`.
    pub rule_set: String,
    /// Advisory diagnostic codes accepted without a reasoned suppression.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<String>,
    /// Path-scoped suppressions that carry an author-provided reason.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suppressions: Vec<GuardrailSuppression>,
}

/// The opt-in null comparison behavior pinned by a workflow definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NullComparisonMode {
    /// Reject null or missing operands for decision operators.
    Strict,
}

/// Output field and values that represent a favorable workflow decision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecisionContract {
    /// JSON path to the workflow decision value.
    pub output_path: String,
    /// Values considered favorable by authoring lints.
    pub favorable_values: Vec<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Workflow {
    pub id: String,

    #[serde(default)]
    pub name: String,

    #[serde(default)]
    pub entry: Vec<String>,

    #[serde(default)]
    pub completion_policy: CompletionPolicy,

    #[serde(default)]
    pub response_node: Option<String>,

    #[serde(default)]
    pub input_schema: Option<Map<String, serde_json::Value>>,

    #[serde(default)]
    pub output_schema: Option<Map<String, serde_json::Value>>,

    #[serde(default)]
    pub event_schema: Option<Map<String, serde_json::Value>>,

    #[serde(default)]
    pub event_mapping: Option<Map<String, serde_json::Value>>,

    #[serde(default)]
    pub sensitive_data: Vec<String>,

    #[serde(default)]
    pub output_mode: Option<String>,

    #[serde(default)]
    pub metrics_policy: Option<MetricsPolicy>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<WorkflowTracePolicy>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_policy: Option<Map<String, serde_json::Value>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_profile: Option<ProfileSelector>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<WorkerSelector>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guardrails: Option<WorkflowGuardrails>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_comparison_mode: Option<NullComparisonMode>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_contract: Option<DecisionContract>,

    #[serde(default, skip_serializing_if = "WorkflowPolicies::is_empty")]
    pub policies: WorkflowPolicies,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_budget_ms: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_budget_exhausted: Option<OnBudgetExhausted>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub invocation_triggers: Vec<InvocationTrigger>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_fan_out: Option<u32>,

    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub retry_profiles: CollectionsBTreeMap<String, RetryPolicy>,
}

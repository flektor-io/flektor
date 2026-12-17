//! Workflow-owned metric declarations and Host safety budgets.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, PoisonError, RwLock};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Built-in node metric families available to workflow authors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum BuiltInFamily {
    /// Time from readiness to completion.
    #[serde(rename = "node.duration")]
    Duration,
    /// Time waiting for the first attempt.
    #[serde(rename = "node.queueWait")]
    QueueWait,
    /// Active time per attempt.
    #[serde(rename = "node.attemptDuration")]
    AttemptDuration,
    /// Number of attempts.
    #[serde(rename = "node.attempts")]
    Attempts,
    /// Number of retries.
    #[serde(rename = "node.retries")]
    Retries,
}

/// A custom metric's aggregation kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CustomMetricKind {
    /// Adds a nonnegative observation.
    Counter,
    /// Records a numeric observation.
    Histogram,
}

/// An expression evaluated against the committed execution view.
pub type MetricSource = Value;

/// A bounded dimension of a custom metric.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Dimension {
    /// Expression producing the dimension value.
    pub from: MetricSource,
    /// Allowed values, when using a fixed set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<String>>,
    /// Increasing numeric boundaries, when using ranges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buckets: Option<Vec<f64>>,
    /// Bound for a dimension admitting new values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open: Option<OpenDimension>,
}

/// Limit on distinct values admitted by an open dimension.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenDimension {
    /// Maximum number of distinct values before overflow maps to `other`.
    pub max: usize,
}

/// Author-defined metric descriptor and sources.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CustomMetric {
    /// Aggregation kind.
    pub kind: CustomMetricKind,
    /// Unit of the observation.
    pub unit: String,
    /// Numeric observation expression, required for histograms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<MetricSource>,
    /// Increasing histogram boundaries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buckets: Option<Vec<f64>>,
    /// Bounded labels derived from workflow data.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dimensions: BTreeMap<String, Dimension>,
    /// Description supplied by the author.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Metrics declared by a workflow and available to its nodes.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct MetricsPolicy {
    /// Enables workflow-defined metrics.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Built-in families enabled for the workflow's nodes.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub built_in: BTreeMap<BuiltInFamily, bool>,
    /// Named metrics that nodes can opt into.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub metrics: BTreeMap<String, CustomMetric>,
}

/// Metrics selected or declared for a single node.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct NodeMetricsPolicy {
    /// Overrides workflow-level enablement for this node.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Author-declared label for this node.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Overrides workflow-level built-in families.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub built_in: BTreeMap<BuiltInFamily, bool>,
    /// Workflow-level metrics selected by name.
    #[serde(rename = "use", skip_serializing_if = "Vec::is_empty")]
    pub uses: Vec<String>,
    /// Metrics declared only for this node.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub metrics: BTreeMap<String, CustomMetric>,
}

/// Whether open dimensions are permitted by the Host.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpenValues {
    /// Allow bounded open dimensions.
    #[default]
    Allowed,
    /// Reject open dimensions.
    Denied,
}

/// Host behavior when a workflow exceeds a metric budget.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MetricsOnExceed {
    /// Reject admission.
    #[default]
    Reject,
    /// Admit the workflow with offending metrics disabled.
    Disable,
}

/// Generic Host safety limits for workflow-defined metrics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct WorkflowMetricsBudgets {
    /// Enables workflow-defined metrics.
    pub enabled: bool,
    /// Maximum declared built-in and custom metrics.
    pub max_metrics_per_workflow: usize,
    /// Maximum dimensions per custom metric.
    pub max_dimensions_per_metric: usize,
    /// Maximum values or numeric ranges per dimension.
    pub max_values_per_dimension: usize,
    /// Maximum distinct node aliases.
    pub max_node_labels_per_workflow: usize,
    /// Maximum boundaries per histogram or numeric dimension.
    pub max_bucket_boundaries: usize,
    /// Maximum worst-case series per workflow definition.
    pub max_series_per_workflow: usize,
    /// Whether bounded open dimensions are permitted.
    pub open_values: OpenValues,
    /// Admission behavior on budget excess.
    pub on_exceed: MetricsOnExceed,
    /// Startup-only prefix for custom metric names.
    pub custom_prefix: String,
}

impl Default for WorkflowMetricsBudgets {
    fn default() -> Self {
        Self {
            enabled: true,
            max_metrics_per_workflow: 32,
            max_dimensions_per_metric: 4,
            max_values_per_dimension: 50,
            max_node_labels_per_workflow: 32,
            max_bucket_boundaries: 32,
            max_series_per_workflow: 5_000,
            open_values: OpenValues::Allowed,
            on_exceed: MetricsOnExceed::Reject,
            custom_prefix: "flektor_wf_".into(),
        }
    }
}

impl WorkflowMetricsBudgets {
    /// Validates the generic limits and the startup metric prefix.
    pub fn valid(&self) -> bool {
        self.max_metrics_per_workflow > 0
            && self.max_metrics_per_workflow <= 1_000_000
            && self.max_dimensions_per_metric <= 1_000_000
            && self.max_values_per_dimension <= 1_000_000
            && self.max_node_labels_per_workflow <= 1_000_000
            && self.max_bucket_boundaries <= 1_000_000
            && self.max_series_per_workflow <= 1_000_000
            && self.max_dimensions_per_metric > 0
            && self.max_values_per_dimension > 0
            && self.max_node_labels_per_workflow > 0
            && self.max_bucket_boundaries > 0
            && self.max_series_per_workflow > 0
            && self.custom_prefix.starts_with("flektor_")
            && self.custom_prefix.ends_with('_')
            && self.custom_prefix.len() <= 48
            && valid_metric_name(&self.custom_prefix)
    }
}

/// Shared Host budget state, updated when runtime configuration is applied.
#[derive(Clone, Default)]
pub struct WorkflowMetricsControl(Arc<RwLock<WorkflowMetricsBudgets>>);

impl WorkflowMetricsControl {
    /// Returns the current budget snapshot.
    pub fn snapshot(&self) -> WorkflowMetricsBudgets {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Applies a validated configuration to all Host and runtime handles.
    pub fn apply(&self, budgets: WorkflowMetricsBudgets) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = budgets;
    }
}

/// Facts supplied to an optional observer after a node transition commits.
pub struct NodeMetricFacts<'a> {
    /// Workflow identifier.
    pub workflow_id: &'a str,
    /// Node identifier for the observer.
    pub node_id: &'a str,
    /// Final node status.
    pub outcome: &'a str,
    /// Readiness to completion in seconds.
    pub duration_seconds: f64,
    /// Time before the first attempt in seconds.
    pub queue_wait_seconds: Option<f64>,
    /// Active attempt durations in seconds.
    pub attempt_seconds: &'a [f64],
    /// Number of attempts.
    pub attempts: u64,
}

/// Receives committed node facts for application-owned observers.
pub trait NodeMetricsObserver: Send + Sync {
    /// Observes a newly committed node completion.
    fn node_completed(&self, facts: &NodeMetricFacts<'_>);
}

/// Checks the shared syntax and reserved names of metric names and dimensions.
#[must_use]
pub fn valid_metric_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 64
        && bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// Checks whether a dimension name can be emitted without exposing identifiers.
#[must_use]
pub fn valid_dimension_key(name: &str) -> bool {
    valid_metric_name(name)
        && !matches!(
            name,
            "execution_id"
                | "run_id"
                | "request_id"
                | "node_id"
                | "tenant"
                | "owner_id"
                | "idempotency_key"
                | "workflow_id"
                | "node"
                | "outcome"
        )
}

impl Dimension {
    /// Returns the maximum number of distinct values, including overflow.
    pub fn cardinality(&self) -> Option<usize> {
        let bounds = usize::from(self.values.is_some())
            + usize::from(self.buckets.is_some())
            + usize::from(self.open.is_some());
        if bounds != 1 {
            return None;
        }
        if let Some(values) = &self.values {
            let unique: BTreeSet<_> = values.iter().collect();
            return (!values.is_empty()
                && unique.len() == values.len()
                && values.iter().all(|v| valid_label_value(v) && v != "other"))
            .then_some(values.len().saturating_add(1));
        }
        if let Some(buckets) = &self.buckets {
            return valid_boundaries(buckets).then_some(buckets.len().saturating_add(2));
        }
        self.open
            .as_ref()
            .filter(|open| open.max > 0)
            .map(|open| open.max.saturating_add(1))
    }
}

/// Checks printable, bounded label values.
#[must_use]
pub fn valid_label_value(value: &str) -> bool {
    !value.is_empty() && value.len() <= 64 && value.bytes().all(|byte| (32..=126).contains(&byte))
}

/// Checks that numeric boundaries are finite and strictly increasing.
#[must_use]
pub fn valid_boundaries(values: &[f64]) -> bool {
    !values.is_empty()
        && values.iter().all(|value| value.is_finite())
        && values.windows(2).all(|pair| pair[0] < pair[1])
}

impl CustomMetric {
    /// Checks intrinsic descriptor and dimension invariants.
    pub fn valid(&self) -> bool {
        let unit = !self.unit.is_empty()
            && self.unit.len() <= 16
            && self
                .unit
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'/');
        let shape = match self.kind {
            CustomMetricKind::Counter => self.buckets.is_none(),
            CustomMetricKind::Histogram => {
                self.value.is_some() && self.buckets.as_ref().is_none_or(|b| valid_boundaries(b))
            }
        };
        unit && shape
            && self.dimensions.iter().all(|(key, dimension)| {
                valid_dimension_key(key) && dimension.cardinality().is_some()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::{CustomMetric, Dimension, valid_dimension_key, valid_metric_name};
    use serde_json::json;

    #[test]
    fn names_and_dimensions_are_bounded() {
        assert!(valid_metric_name("charge_amount"));
        assert!(!valid_metric_name("Charge"));
        assert!(!valid_dimension_key("execution_id"));
        let values: Dimension =
            serde_json::from_value(json!({"from": "@event.tier", "values": ["gold"]})).unwrap();
        assert_eq!(values.cardinality(), Some(2));
        let mixed: Dimension =
            serde_json::from_value(json!({"from": 1, "values": ["a"], "open": {"max": 2}}))
                .unwrap();
        assert_eq!(mixed.cardinality(), None);
        let invalid: CustomMetric =
            serde_json::from_value(json!({"kind": "histogram", "unit": "1"})).unwrap();
        assert!(!invalid.valid());
    }
}

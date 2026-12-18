//! Resolves workflow metric declarations against generic Host budgets.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::Value;

use crate::contracts::telemetry::{
    BuiltInFamily, CustomMetric, CustomMetricKind, DynamicMetricDescriptor, MetricKind,
    MetricsOnExceed, OpenValues, WorkflowMetricsBudgets, valid_label_value,
};
use crate::domain::workflow::WorkflowDocument;
use crate::expressions::{Env, Expr};

/// A value-free admission finding for a workflow metric declaration.
#[derive(Clone, Debug)]
pub struct MetricIssue {
    /// Stable diagnostic code.
    pub code: &'static str,
    /// Document path.
    pub path: String,
    /// Computed count, when a budget was exceeded.
    pub count: Option<usize>,
    /// Host limit, when applicable.
    pub limit: Option<usize>,
    /// Whether admission may proceed with the metric disabled.
    pub warning: bool,
}

/// A compiled dimension and its bounded value guard.
#[derive(Debug)]
pub struct ResolvedDimension {
    /// Label key.
    pub key: String,
    source: Expr,
    bounds: DimensionBounds,
}

#[derive(Debug)]
enum DimensionBounds {
    Values(Vec<String>),
    Buckets(Vec<f64>),
    Open {
        max: usize,
        values: Arc<Mutex<BTreeSet<String>>>,
    },
}

impl ResolvedDimension {
    /// Evaluates a source and maps invalid or excess values to `other`.
    pub fn evaluate(&self, env: &Env<'_>) -> String {
        let Ok(value) = self.source.evaluate(env) else {
            return "other".into();
        };
        match &self.bounds {
            DimensionBounds::Buckets(bounds) => {
                let Some(number) = value.as_f64().filter(|n| n.is_finite()) else {
                    return "other".into();
                };
                let index = bounds.partition_point(|bound| number >= *bound);
                let label = if index == 0 {
                    format!("lt_{}", bounds[0])
                } else if index == bounds.len() {
                    format!("ge_{}", bounds[index - 1])
                } else {
                    format!("{}_{}", bounds[index - 1], bounds[index])
                };
                if valid_label_value(&label) {
                    label
                } else {
                    "other".into()
                }
            }
            DimensionBounds::Values(values) => {
                let Some(text) = value.as_str().filter(|v| valid_label_value(v)) else {
                    return "other".into();
                };
                if values.iter().any(|v| v == text) {
                    text.into()
                } else {
                    "other".into()
                }
            }
            DimensionBounds::Open { max, values } => {
                let Some(text) = value
                    .as_str()
                    .filter(|v| valid_label_value(v) && *v != "other")
                else {
                    return "other".into();
                };
                let mut values = values.lock().unwrap_or_else(PoisonError::into_inner);
                if values.contains(text) || values.len() < *max {
                    values.insert(text.into());
                    text.into()
                } else {
                    "other".into()
                }
            }
        }
    }
}

/// A compiled custom metric for one node.
#[derive(Debug)]
pub struct ResolvedCustomMetric {
    /// Full exported name.
    pub name: String,
    /// Aggregation kind.
    pub kind: CustomMetricKind,
    /// Optional numeric value expression.
    value: Option<Expr>,
    /// Label expressions.
    pub dimensions: Vec<Arc<ResolvedDimension>>,
}

impl ResolvedCustomMetric {
    /// Evaluates the observation, ignoring missing and invalid numeric values.
    pub fn value(&self, env: &Env<'_>) -> Option<f64> {
        match &self.value {
            None => Some(1.0),
            Some(expr) => expr
                .evaluate(env)
                .ok()
                .and_then(|v| v.as_f64())
                .filter(|v| {
                    v.is_finite()
                        && (self.kind == CustomMetricKind::Histogram
                            || (*v >= 0.0 && v.fract() == 0.0))
                }),
        }
    }
}

/// Effective metrics for one node.
#[derive(Debug, Default)]
pub struct ResolvedNodeMetrics {
    /// Author-declared alias, or `other` when none is supplied.
    pub label: String,
    /// Enabled built-in families.
    pub built_in: Vec<BuiltInFamily>,
    /// Custom metrics selected by this node.
    pub custom: Vec<ResolvedCustomMetric>,
}

/// Compiled policy and descriptors for one definition and budget generation.
#[derive(Debug, Default)]
pub struct WorkflowMetricPlan {
    /// Policies keyed by node identifier.
    pub nodes: BTreeMap<String, ResolvedNodeMetrics>,
    /// Descriptors to register while the definition is admitted.
    pub descriptors: Vec<DynamicMetricDescriptor>,
    /// Admission findings.
    pub issues: Vec<MetricIssue>,
}

struct Candidate<'a> {
    descriptor: DynamicMetricDescriptor,
    nodes: Vec<(&'a str, &'a str, &'a CustomMetric)>,
    cardinality: usize,
    path: String,
}

impl WorkflowMetricPlan {
    /// Resolves declarations using the supplied Host budgets.
    pub fn resolve(document: &WorkflowDocument, budgets: &WorkflowMetricsBudgets) -> Self {
        let mut plan = Self::default();
        if !budgets.enabled
            || (document.workflow.metrics_policy.is_none()
                && !document.nodes.iter().any(|node| node.metrics.is_some()))
        {
            return plan;
        }
        let workflow = document.workflow.metrics_policy.as_ref();
        let mut candidates: BTreeMap<String, Candidate<'_>> = BTreeMap::new();
        let mut aliases = BTreeSet::new();
        let mut families: BTreeMap<BuiltInFamily, BTreeSet<&str>> = BTreeMap::new();
        for (index, node) in document.nodes.iter().enumerate() {
            let policy = node.metrics.as_ref();
            if !policy
                .and_then(|p| p.enabled)
                .or_else(|| workflow.and_then(|p| p.enabled))
                .unwrap_or(true)
            {
                continue;
            }
            let alias = policy.and_then(|p| p.label.as_deref()).unwrap_or("other");
            let mut built_in = workflow.map(|p| p.built_in.clone()).unwrap_or_default();
            if let Some(policy) = policy {
                built_in.extend(
                    policy
                        .built_in
                        .iter()
                        .map(|(family, enabled)| (*family, *enabled)),
                );
            }
            let has_metrics = built_in.values().any(|enabled| *enabled)
                || policy.is_some_and(|p| !p.uses.is_empty() || !p.metrics.is_empty());
            if !has_metrics {
                continue;
            }
            if !aliases.contains(alias) && aliases.len() >= budgets.max_node_labels_per_workflow {
                plan.issues.push(budget_issue(
                    "nodes.metrics.label",
                    aliases.len().saturating_add(1),
                    budgets.max_node_labels_per_workflow,
                    budgets,
                ));
                continue;
            }
            aliases.insert(alias);
            for (family, enabled) in built_in {
                if enabled {
                    families.entry(family).or_default().insert(alias);
                }
            }
            let Some(policy) = policy else { continue };
            let selected = policy
                .uses
                .iter()
                .filter_map(|name| {
                    workflow
                        .and_then(|p| p.metrics.get(name))
                        .map(|metric| (name, metric))
                })
                .chain(policy.metrics.iter());
            for (name, metric) in selected {
                let path = format!("nodes[{index}].metrics.metrics.{name}");
                let full_name = format!("{}{name}", budgets.custom_prefix);
                let descriptor = descriptor(full_name.clone(), metric);
                let cardinality = metric
                    .dimensions
                    .values()
                    .try_fold(1usize, |count, dimension| {
                        dimension
                            .cardinality()
                            .map(|bound| count.saturating_mul(bound))
                    })
                    .unwrap_or(usize::MAX);
                let candidate = candidates.entry(full_name).or_insert_with(|| Candidate {
                    descriptor: descriptor.clone(),
                    nodes: Vec::new(),
                    cardinality,
                    path: path.clone(),
                });
                if candidate.descriptor != descriptor {
                    plan.issues.push(MetricIssue {
                        code: "METRICS_DESCRIPTOR_CONFLICT",
                        path,
                        count: None,
                        limit: None,
                        warning: false,
                    });
                    continue;
                }
                candidate.nodes.push((&node.id, alias, metric));
            }
        }
        let mut series = 0usize;
        let mut metric_count = 0usize;
        for (family, labels) in families {
            if metric_count >= budgets.max_metrics_per_workflow {
                plan.issues.push(budget_issue(
                    "workflow.metricsPolicy.builtIn",
                    metric_count.saturating_add(1),
                    budgets.max_metrics_per_workflow,
                    budgets,
                ));
                continue;
            }
            let count = labels
                .len()
                .saturating_add(usize::from(!labels.contains("other")))
                .saturating_mul(4);
            if series.saturating_add(count) > budgets.max_series_per_workflow {
                plan.issues.push(budget_issue(
                    "workflow.metricsPolicy.builtIn",
                    series.saturating_add(count),
                    budgets.max_series_per_workflow,
                    budgets,
                ));
                continue;
            }
            series += count;
            metric_count += 1;
            for node in &document.nodes {
                let alias = node
                    .metrics
                    .as_ref()
                    .and_then(|p| p.label.as_deref())
                    .unwrap_or("other");
                let enabled = node
                    .metrics
                    .as_ref()
                    .and_then(|p| p.built_in.get(&family))
                    .copied()
                    .or_else(|| workflow.and_then(|p| p.built_in.get(&family)).copied())
                    .unwrap_or(false);
                let active = node
                    .metrics
                    .as_ref()
                    .and_then(|p| p.enabled)
                    .or_else(|| workflow.and_then(|p| p.enabled))
                    .unwrap_or(true);
                if enabled && active && labels.contains(alias) {
                    let resolved = plan.nodes.entry(node.id.clone()).or_default();
                    resolved.label = alias.into();
                    resolved.built_in.push(family);
                }
            }
        }
        for (_, candidate) in candidates {
            if metric_count >= budgets.max_metrics_per_workflow {
                plan.issues.push(budget_issue(
                    &candidate.path,
                    metric_count.saturating_add(1),
                    budgets.max_metrics_per_workflow,
                    budgets,
                ));
                continue;
            }
            let labels: BTreeSet<_> = candidate.nodes.iter().map(|(_, label, _)| *label).collect();
            let count = candidate
                .cardinality
                .saturating_mul(
                    labels
                        .len()
                        .saturating_add(usize::from(!labels.contains("other"))),
                )
                .saturating_mul(4);
            let metric = candidate.nodes[0].2;
            let limit = if metric.dimensions.len() > budgets.max_dimensions_per_metric {
                Some((metric.dimensions.len(), budgets.max_dimensions_per_metric))
            } else if let Some(dimension) = metric
                .dimensions
                .values()
                .find(|d| d.open.is_some() && budgets.open_values == OpenValues::Denied)
            {
                let _ = dimension;
                plan.issues.push(MetricIssue {
                    code: "METRICS_OPEN_VALUES_DENIED",
                    path: candidate.path,
                    count: None,
                    limit: None,
                    warning: budgets.on_exceed == MetricsOnExceed::Disable,
                });
                continue;
            } else {
                metric
                    .dimensions
                    .values()
                    .find_map(|d| {
                        let values = d
                            .values
                            .as_ref()
                            .map(Vec::len)
                            .or_else(|| d.buckets.as_ref().map(|b| b.len().saturating_add(1)))
                            .or_else(|| d.open.as_ref().map(|o| o.max))?;
                        if values > budgets.max_values_per_dimension {
                            Some((values, budgets.max_values_per_dimension))
                        } else {
                            d.buckets
                                .as_ref()
                                .filter(|b| b.len() > budgets.max_bucket_boundaries)
                                .map(|b| (b.len(), budgets.max_bucket_boundaries))
                        }
                    })
                    .or_else(|| {
                        metric
                            .buckets
                            .as_ref()
                            .filter(|b| b.len() > budgets.max_bucket_boundaries)
                            .map(|b| (b.len(), budgets.max_bucket_boundaries))
                    })
            };
            if let Some((count, limit)) = limit {
                plan.issues
                    .push(budget_issue(&candidate.path, count, limit, budgets));
                continue;
            }
            if series.saturating_add(count) > budgets.max_series_per_workflow {
                plan.issues.push(budget_issue(
                    &candidate.path,
                    series.saturating_add(count),
                    budgets.max_series_per_workflow,
                    budgets,
                ));
                continue;
            }
            series += count;
            metric_count += 1;
            let mut guards: BTreeMap<String, Arc<Mutex<BTreeSet<String>>>> = BTreeMap::new();
            for (node, alias, metric) in candidate.nodes {
                let Some(value) = compile_optional(metric.value.as_ref()) else {
                    continue;
                };
                let mut dimensions = Vec::new();
                let mut valid = true;
                for (key, dimension) in &metric.dimensions {
                    let Ok(source) = Expr::compile(&dimension.from) else {
                        valid = false;
                        break;
                    };
                    let bounds = if let Some(values) = &dimension.values {
                        DimensionBounds::Values(values.clone())
                    } else if let Some(buckets) = &dimension.buckets {
                        DimensionBounds::Buckets(buckets.clone())
                    } else if let Some(open) = &dimension.open {
                        DimensionBounds::Open {
                            max: open.max,
                            values: Arc::clone(guards.entry(key.clone()).or_default()),
                        }
                    } else {
                        valid = false;
                        break;
                    };
                    let dimension = Arc::new(ResolvedDimension {
                        key: key.clone(),
                        source,
                        bounds,
                    });
                    dimensions.push(dimension);
                }
                if !valid {
                    continue;
                }
                let resolved = plan.nodes.entry(node.into()).or_default();
                resolved.label = alias.into();
                resolved.custom.push(ResolvedCustomMetric {
                    name: candidate.descriptor.name.clone(),
                    kind: metric.kind,
                    value,
                    dimensions,
                });
            }
            plan.descriptors.push(candidate.descriptor);
        }
        plan
    }
}

fn compile_optional(value: Option<&Value>) -> Option<Option<Expr>> {
    value.map(Expr::compile).transpose().ok()
}

fn descriptor(name: String, metric: &CustomMetric) -> DynamicMetricDescriptor {
    let mut labels = vec!["workflow_id".into(), "node".into(), "outcome".into()];
    labels.extend(metric.dimensions.keys().cloned());
    labels.sort();
    DynamicMetricDescriptor {
        name,
        kind: match metric.kind {
            CustomMetricKind::Counter => MetricKind::Counter,
            CustomMetricKind::Histogram => MetricKind::Histogram,
        },
        unit: metric.unit.clone(),
        labels,
        buckets: metric.buckets.clone(),
    }
}

fn budget_issue(
    path: &str,
    count: usize,
    limit: usize,
    budgets: &WorkflowMetricsBudgets,
) -> MetricIssue {
    MetricIssue {
        code: "METRICS_BUDGET_EXCEEDED",
        path: path.into(),
        count: Some(count),
        limit: Some(limit),
        warning: budgets.on_exceed == MetricsOnExceed::Disable,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::WorkflowMetricPlan;
    use crate::contracts::telemetry::{MetricsOnExceed, OpenValues, WorkflowMetricsBudgets};
    use crate::domain::node::NodeDefinition;
    use crate::domain::workflow::WorkflowDocument;
    use crate::expressions::Env;

    fn document() -> WorkflowDocument {
        let mut document = WorkflowDocument::default();
        document.workflow.id = "billing".into();
        document.workflow.metrics_policy = Some(
            serde_json::from_value(json!({
                "builtIn": {"node.duration": true},
                "metrics": {"charges": {
                    "kind": "histogram", "unit": "By", "value": "@event.amount",
                    "buckets": [10, 100],
                    "dimensions": {"tier": {"from": "@event.tier", "open": {"max": 2}}}
                }}
            }))
            .unwrap(),
        );
        document.nodes = [("charge", "charge"), ("refund", "refund")]
            .into_iter()
            .map(|(id, label)| NodeDefinition {
                id: id.into(),
                metrics: Some(
                    serde_json::from_value(json!({"label": label, "use": ["charges"]})).unwrap(),
                ),
                ..Default::default()
            })
            .collect();
        document
    }

    #[test]
    fn plans_bound_open_values_and_share_them_across_nodes() {
        let plan = WorkflowMetricPlan::resolve(&document(), &WorkflowMetricsBudgets::default());
        assert!(plan.issues.is_empty());
        assert_eq!(plan.descriptors.len(), 1);
        let first = &plan.nodes["charge"].custom[0].dimensions[0];
        let second = &plan.nodes["refund"].custom[0].dimensions[0];
        let event = |tier: &str| json!({"tier": tier});
        for (dimension, tier, expected) in [
            (first, "gold", "gold"),
            (second, "silver", "silver"),
            (first, "bronze", "other"),
            (second, "gold", "gold"),
        ] {
            let event = event(tier);
            let env = Env {
                event: &event,
                ..Env::empty()
            };
            assert_eq!(dimension.evaluate(&env), expected);
        }
        let event: Value = json!({"amount": -3});
        assert_eq!(
            plan.nodes["charge"].custom[0].value(&Env {
                event: &event,
                ..Env::empty()
            }),
            Some(-3.0)
        );
    }

    #[test]
    fn budgets_reject_or_disable_only_the_offending_metric() {
        let mut budgets = WorkflowMetricsBudgets {
            max_dimensions_per_metric: 1,
            max_series_per_workflow: 20,
            ..Default::default()
        };
        let rejected = WorkflowMetricPlan::resolve(&document(), &budgets);
        assert!(
            rejected
                .issues
                .iter()
                .any(|issue| issue.code == "METRICS_BUDGET_EXCEEDED" && !issue.warning)
        );
        budgets.on_exceed = MetricsOnExceed::Disable;
        let disabled = WorkflowMetricPlan::resolve(&document(), &budgets);
        assert!(disabled.issues.iter().all(|issue| issue.warning));
        assert!(disabled.descriptors.is_empty());
        assert!(!disabled.nodes["charge"].built_in.is_empty());
    }

    #[test]
    fn denied_open_values_and_disabled_master_switch_are_respected() {
        let mut budgets = WorkflowMetricsBudgets {
            open_values: OpenValues::Denied,
            ..Default::default()
        };
        let plan = WorkflowMetricPlan::resolve(&document(), &budgets);
        assert!(
            plan.issues
                .iter()
                .any(|issue| issue.code == "METRICS_OPEN_VALUES_DENIED")
        );
        budgets.enabled = false;
        let plan = WorkflowMetricPlan::resolve(&document(), &budgets);
        assert!(plan.nodes.is_empty());
        assert!(plan.issues.is_empty());
    }
}

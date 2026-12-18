use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::telemetry::{MetricCatalog, MetricKind, WorkflowMetricsBudgets, valid_metric_name};

/// Maximum number of series retained by a Host metrics registry.
pub const MAX_METRIC_SERIES: usize = 10_000;

/// Host startup settings for metric filtering and aggregation.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct MetricViews {
    /// Generic safety budgets for workflow-defined metrics.
    pub workflow: WorkflowMetricsBudgets,
    /// Export interval in milliseconds.
    pub interval_ms: u64,
    /// Maximum number of retained series.
    pub max_series: usize,
    /// Additional or replacement histogram boundaries by profile name.
    pub bucket_profiles: BTreeMap<String, Vec<f64>>,
    /// Overrides by catalogued metric name.
    pub views: BTreeMap<String, MetricView>,
}

impl Default for MetricViews {
    fn default() -> Self {
        Self {
            workflow: WorkflowMetricsBudgets::default(),
            interval_ms: 15_000,
            max_series: MAX_METRIC_SERIES,
            bucket_profiles: BTreeMap::new(),
            views: BTreeMap::new(),
        }
    }
}

impl PartialEq for MetricViews {
    fn eq(&self, other: &Self) -> bool {
        self.workflow == other.workflow
            && self.interval_ms == other.interval_ms
            && self.max_series == other.max_series
            && self.views == other.views
            && self.bucket_profiles.len() == other.bucket_profiles.len()
            && self.bucket_profiles.iter().all(|(name, values)| {
                other.bucket_profiles.get(name).is_some_and(|other| {
                    values
                        .iter()
                        .map(|v| v.to_bits())
                        .eq(other.iter().map(|v| v.to_bits()))
                })
            })
    }
}

impl Eq for MetricViews {}

/// A narrowing rule for one metric.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct MetricView {
    /// Whether this metric is recorded.
    pub enabled: bool,
    /// Label keys to retain; absent retains all keys.
    pub keep_labels: Option<Vec<String>>,
    /// Histogram bucket profile name.
    pub buckets: Option<String>,
}

impl Default for MetricView {
    fn default() -> Self {
        Self {
            enabled: true,
            keep_labels: None,
            buckets: None,
        }
    }
}

/// A stable configuration finding without request values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricViewIssue {
    /// Stable classification for the finding.
    pub code: &'static str,
    /// Configuration key path.
    pub path: String,
}

impl MetricViews {
    /// Returns boundaries for a named profile, including the built in profiles.
    #[must_use]
    pub fn buckets(&self, name: &str) -> Option<&[f64]> {
        self.bucket_profiles
            .get(name)
            .map(Vec::as_slice)
            .or(match name {
                "seconds" => Some(&[
                    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
                ]),
                "milliseconds" => Some(&[
                    5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0,
                    5000.0, 7500.0, 10000.0,
                ]),
                "bytes" => Some(&[
                    64.0, 128.0, 256.0, 512.0, 1024.0, 4096.0, 16384.0, 65536.0, 262144.0,
                    1048576.0, 4194304.0, 16777216.0,
                ]),
                _ => None,
            })
    }

    /// Validates limits, profiles and catalog references.
    pub fn validate(&self) -> Result<(), MetricViewIssue> {
        let issue = |code, path: String| MetricViewIssue { code, path };
        if !self.workflow.valid() {
            return Err(issue(
                "METRICS_BUDGET_INVALID",
                "observability.metrics.workflow".into(),
            ));
        }
        if self.interval_ms == 0 || self.interval_ms > 86_400_000 {
            return Err(issue(
                "METRICS_INTERVAL_INVALID",
                "observability.metrics.intervalMs".into(),
            ));
        }
        if self.max_series == 0 || self.max_series > MAX_METRIC_SERIES {
            return Err(issue(
                "METRICS_SERIES_LIMIT_INVALID",
                "observability.metrics.maxSeries".into(),
            ));
        }
        for (name, bounds) in &self.bucket_profiles {
            if name.is_empty()
                || bounds.is_empty()
                || bounds.len() > 32
                || bounds.iter().any(|v| !v.is_finite())
                || bounds.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(issue(
                    "METRICS_BUCKET_PROFILE_INVALID",
                    format!("observability.metrics.bucketProfiles.{name}"),
                ));
            }
        }
        for (name, view) in &self.views {
            let path = format!("observability.metrics.views.{name}");
            let Some(descriptor) = MetricCatalog::get(name) else {
                if name
                    .strip_prefix(&self.workflow.custom_prefix)
                    .is_some_and(valid_metric_name)
                    && view.keep_labels.as_ref().is_none_or(|labels| {
                        let mut seen = BTreeSet::new();
                        labels
                            .iter()
                            .all(|label| valid_metric_name(label) && seen.insert(label))
                    })
                    && view
                        .buckets
                        .as_ref()
                        .is_none_or(|profile| self.buckets(profile).is_some())
                {
                    continue;
                }
                return Err(issue("METRICS_NAME_UNKNOWN", path));
            };
            if let Some(labels) = &view.keep_labels {
                let mut seen = BTreeSet::new();
                if labels.iter().any(|label| {
                    !descriptor.labels.contains(&label.as_str()) || !seen.insert(label)
                }) {
                    return Err(issue("METRICS_LABEL_UNKNOWN", format!("{path}.keepLabels")));
                }
            }
            if let Some(profile) = &view.buckets
                && (descriptor.kind != MetricKind::Histogram || self.buckets(profile).is_none())
            {
                return Err(issue("METRICS_BUCKETS_INVALID", format!("{path}.buckets")));
            }
        }
        Ok(())
    }

    /// Reports views that suppress an alert candidate or its labels.
    #[must_use]
    pub fn warnings(&self) -> Vec<MetricViewIssue> {
        self.views
            .iter()
            .filter_map(|(name, view)| {
                let descriptor = MetricCatalog::get(name)?;
                (descriptor.alert_candidate
                    && (!view.enabled
                        || view
                            .keep_labels
                            .as_ref()
                            .is_some_and(|labels| labels.len() < descriptor.labels.len())))
                .then(|| MetricViewIssue {
                    code: "METRICS_ALERT_VIEW_REDUCED",
                    path: format!("observability.metrics.views.{name}"),
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::telemetry::{MetricView, MetricViews, names};

    #[test]
    fn validates_catalog_labels_profiles_and_limits() {
        let mut views = MetricViews::default();
        views.views.insert(
            names::NODE_DURATION.into(),
            MetricView {
                keep_labels: Some(vec!["operation".into()]),
                buckets: Some("custom".into()),
                ..MetricView::default()
            },
        );
        views.bucket_profiles = BTreeMap::from([("custom".into(), vec![0.1, 1.0])]);
        assert!(views.validate().is_ok());
        views
            .bucket_profiles
            .insert("custom".into(), vec![1.0, 1.0]);
        assert_eq!(
            views.validate().expect_err("invalid buckets").code,
            "METRICS_BUCKET_PROFILE_INVALID"
        );
        views
            .bucket_profiles
            .insert("custom".into(), vec![f64::NAN]);
        assert!(views.validate().is_err());
        views
            .bucket_profiles
            .insert("custom".into(), vec![0.1, 1.0]);
        views
            .views
            .get_mut(names::NODE_DURATION)
            .expect("view")
            .keep_labels = Some(vec!["execution_id".into()]);
        assert_eq!(
            views.validate().expect_err("unknown label").code,
            "METRICS_LABEL_UNKNOWN"
        );
        views.views.clear();
        views.views.insert("unknown".into(), MetricView::default());
        assert_eq!(
            views.validate().expect_err("unknown metric").code,
            "METRICS_NAME_UNKNOWN"
        );
        views.views.clear();
        views.max_series = 0;
        assert_eq!(
            views.validate().expect_err("invalid cap").code,
            "METRICS_SERIES_LIMIT_INVALID"
        );
    }
}

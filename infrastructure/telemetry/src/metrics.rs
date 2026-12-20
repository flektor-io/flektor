use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};

use flektor_contracts::telemetry::{
    DropReason, DynamicMetricRegistration, MetricCatalog, MetricKind, MetricViewIssue, MetricViews,
    SinkKind, TelemetryDrops, WorkflowLabelGuard, names,
};

/// Applies Host metric views to any metrics backend.
pub struct ViewRecorder<R> {
    inner: R,
    views: MetricViews,
}

impl<R> ViewRecorder<R> {
    /// Creates a decorator after validating the views.
    pub fn new(inner: R, views: MetricViews) -> Result<Self, MetricViewIssue> {
        views.validate()?;
        Ok(Self { inner, views })
    }
}

fn viewed_key(views: &MetricViews, key: &Key) -> Option<Key> {
    let Some(view) = views.views.get(key.name()) else {
        return Some(key.clone());
    };
    if !view.enabled {
        return None;
    }
    let Some(labels) = &view.keep_labels else {
        return Some(key.clone());
    };
    Some(Key::from_parts(
        key.name_shared(),
        key.labels()
            .filter(|label| labels.iter().any(|keep| keep == label.key()))
            .cloned()
            .collect::<Vec<_>>(),
    ))
}

impl<R: Recorder> Recorder for ViewRecorder<R> {
    fn describe_counter(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.inner.describe_counter(key, unit, description);
    }
    fn describe_gauge(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.inner.describe_gauge(key, unit, description);
    }
    fn describe_histogram(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.inner.describe_histogram(key, unit, description);
    }
    fn register_counter(&self, key: &Key, metadata: &Metadata<'_>) -> Counter {
        viewed_key(&self.views, key).map_or_else(Counter::noop, |key| {
            self.inner.register_counter(&key, metadata)
        })
    }
    fn register_gauge(&self, key: &Key, metadata: &Metadata<'_>) -> Gauge {
        viewed_key(&self.views, key)
            .map_or_else(Gauge::noop, |key| self.inner.register_gauge(&key, metadata))
    }
    fn register_histogram(&self, key: &Key, metadata: &Metadata<'_>) -> Histogram {
        viewed_key(&self.views, key).map_or_else(Histogram::noop, |key| {
            self.inner.register_histogram(&key, metadata)
        })
    }
}

#[derive(Clone, Default)]
/// Collects only catalogued Flektor metrics into cumulative OTLP snapshots.
pub struct OtlpMetricsRecorder {
    registry: Arc<MetricRegistry>,
}

impl OtlpMetricsRecorder {
    /// Creates an empty recorder with a process-local start time.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a recorder using validated Host views.
    pub fn with_views(views: MetricViews) -> Result<Self, MetricViewIssue> {
        views.validate()?;
        Ok(Self {
            registry: Arc::new(MetricRegistry {
                views,
                ..MetricRegistry::default()
            }),
        })
    }

    /// Installs this recorder as the process-wide `metrics` recorder.
    pub fn install_global(self) -> Result<(), OtlpRecorderError> {
        metrics::set_global_recorder(self).map_err(|_| OtlpRecorderError::AlreadyInstalled)
    }

    /// Installs the recorder when the process has no recorder, reporting a conflict otherwise.
    pub fn install_global_or_report(self) {
        if self.install_global().is_err() {
            tracing::warn!("metrics recorder already installed; retaining the existing recorder");
            TelemetryDrops::record(SinkKind::Metrics, DropReason::RecorderInstalled);
        }
    }

    pub(super) fn snapshot(&self) -> Vec<MetricSnapshot> {
        self.registry.snapshot()
    }

    fn register(&self, key: &Key, kind: MetricKind) -> Option<Arc<MetricSeries>> {
        self.registry.register(key, kind)
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
/// Describes failure to install an OTLP recorder in the process-wide metrics slot.
pub enum OtlpRecorderError {
    #[error("a metrics recorder is already installed")]
    AlreadyInstalled,
}

impl Recorder for OtlpMetricsRecorder {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        self.register(key, MetricKind::Counter)
            .map(|series| Counter::from_arc(Arc::new(CounterHandle(series))))
            .unwrap_or_else(Counter::noop)
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        self.register(key, MetricKind::Gauge)
            .map(|series| Gauge::from_arc(Arc::new(GaugeHandle(series))))
            .unwrap_or_else(Gauge::noop)
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        self.register(key, MetricKind::Histogram)
            .map(|series| Histogram::from_arc(Arc::new(HistogramHandle(series))))
            .unwrap_or_else(Histogram::noop)
    }
}

struct MetricRegistry {
    series: Mutex<HashMap<SeriesKey, Arc<MetricSeries>>>,
    rejected: Mutex<HashSet<SeriesKey>>,
    dropped: AtomicU64,
    views: MetricViews,
    start_time_unix_nanos: u128,
}

impl Default for MetricRegistry {
    fn default() -> Self {
        Self {
            series: Mutex::new(HashMap::new()),
            rejected: Mutex::new(HashSet::new()),
            dropped: AtomicU64::new(0),
            views: MetricViews::default(),
            start_time_unix_nanos: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        }
    }
}

impl MetricRegistry {
    fn register(&self, key: &Key, kind: MetricKind) -> Option<Arc<MetricSeries>> {
        let key = viewed_key(&self.views, key)?;
        let identity = SeriesKey::try_from(&key).ok()?;
        let static_descriptor = MetricCatalog::get(&identity.name);
        let dynamic_descriptor = if static_descriptor.is_none() {
            DynamicMetricRegistration::get(&identity.name)
        } else {
            None
        };
        let (descriptor_kind, unit, custom_bounds) =
            match (static_descriptor, dynamic_descriptor.as_ref()) {
                (Some(descriptor), _) => (descriptor.kind, descriptor.unit, None),
                (_, Some(descriptor)) => (
                    descriptor.kind,
                    descriptor.unit.as_str(),
                    descriptor.buckets.as_deref(),
                ),
                _ => return None,
            };
        if descriptor_kind != kind {
            return None;
        }
        let mut series = self.series.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = series.get(&identity) {
            return Some(Arc::clone(existing));
        }
        if series.len() >= self.views.max_series {
            if self
                .rejected
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(identity)
            {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
            return None;
        }
        let profile = self
            .views
            .views
            .get(&identity.name)
            .and_then(|view| view.buckets.as_deref())
            .unwrap_or(match unit {
                "s" => "seconds",
                "ms" => "milliseconds",
                "By" => "bytes",
                _ => unit,
            });
        let has_view_buckets = self
            .views
            .views
            .get(&identity.name)
            .and_then(|view| view.buckets.as_ref())
            .is_some();
        let boundaries = if has_view_buckets {
            self.views.buckets(profile)
        } else {
            custom_bounds.or_else(|| self.views.buckets(profile))
        }
        .or_else(|| self.views.buckets("seconds"))
        .unwrap_or_default();
        let entry = Arc::new(MetricSeries::new(
            identity.clone(),
            unit.into(),
            kind,
            boundaries,
        ));
        series.insert(identity, Arc::clone(&entry));
        Some(entry)
    }

    fn snapshot(&self) -> Vec<MetricSnapshot> {
        let series = self.series.lock().unwrap_or_else(PoisonError::into_inner);
        let mut snapshots: Vec<_> = series
            .values()
            .map(|series| series.snapshot(self.start_time_unix_nanos))
            .collect();
        let dropped = self.dropped.load(Ordering::Relaxed);
        if dropped > 0 {
            snapshots.push(MetricSnapshot {
                name: names::TELEMETRY_DROPPED_TOTAL.into(),
                unit: "count".into(),
                labels: vec![
                    ("reason".into(), "series_limit".into()),
                    ("sink".into(), "metrics".into()),
                ],
                value: MetricValueSnapshot::Counter(dropped),
                start_time_unix_nanos: self.start_time_unix_nanos,
            });
        }
        snapshots
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct SeriesKey {
    name: String,
    labels: Vec<(String, String)>,
}

impl TryFrom<&Key> for SeriesKey {
    type Error = ();

    fn try_from(key: &Key) -> Result<Self, Self::Error> {
        let static_descriptor = MetricCatalog::get(key.name());
        let dynamic_descriptor = if static_descriptor.is_none() {
            DynamicMetricRegistration::get(key.name())
        } else {
            None
        };
        let label_count = static_descriptor
            .map(|d| d.labels.len())
            .or_else(|| dynamic_descriptor.as_ref().map(|d| d.labels.len()))
            .ok_or(())?;
        let mut labels = Vec::with_capacity(key.labels().len());
        for label in key.labels() {
            let allowed = static_descriptor.is_some_and(|d| d.labels.contains(&label.key()))
                || dynamic_descriptor
                    .as_ref()
                    .is_some_and(|d| d.labels.iter().any(|key| key == label.key()));
            if !allowed {
                return Err(());
            }
            let value = if label.key() == "workflow_id" {
                WorkflowLabelGuard::global()
                    .label(label.value())
                    .into_owned()
            } else {
                label.value().to_owned()
            };
            labels.push((label.key().to_owned(), value));
        }
        labels.sort_unstable();
        if labels.len() > label_count || labels.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(());
        }
        Ok(Self {
            name: key.name().to_owned(),
            labels,
        })
    }
}

struct MetricSeries {
    identity: SeriesKey,
    unit: String,
    value: MetricValue,
}

impl MetricSeries {
    fn new(identity: SeriesKey, unit: String, kind: MetricKind, boundaries: &[f64]) -> Self {
        let value = match kind {
            MetricKind::Counter => MetricValue::Counter(AtomicU64::new(0)),
            MetricKind::Gauge => MetricValue::Gauge(AtomicU64::new(0.0_f64.to_bits())),
            MetricKind::Histogram => MetricValue::Histogram(HistogramValue::new(boundaries)),
        };
        Self {
            identity,
            unit,
            value,
        }
    }

    fn snapshot(&self, start_time_unix_nanos: u128) -> MetricSnapshot {
        let value = match &self.value {
            MetricValue::Counter(counter) => {
                MetricValueSnapshot::Counter(counter.load(Ordering::Relaxed))
            }
            MetricValue::Gauge(gauge) => {
                MetricValueSnapshot::Gauge(f64::from_bits(gauge.load(Ordering::Relaxed)))
            }
            MetricValue::Histogram(histogram) => MetricValueSnapshot::Histogram {
                boundaries: histogram.boundaries.to_vec(),
                bucket_counts: histogram
                    .bucket_counts
                    .iter()
                    .map(|count| count.load(Ordering::Relaxed))
                    .collect(),
                count: histogram.count.load(Ordering::Relaxed),
                sum: f64::from_bits(histogram.sum.load(Ordering::Relaxed)),
            },
        };
        MetricSnapshot {
            name: self.identity.name.clone(),
            unit: self.unit.clone(),
            labels: self.identity.labels.clone(),
            value,
            start_time_unix_nanos,
        }
    }
}

enum MetricValue {
    Counter(AtomicU64),
    Gauge(AtomicU64),
    Histogram(HistogramValue),
}

struct HistogramValue {
    boundaries: Vec<f64>,
    bucket_counts: Vec<AtomicU64>,
    count: AtomicU64,
    sum: AtomicU64,
}

impl HistogramValue {
    fn new(boundaries: &[f64]) -> Self {
        Self {
            boundaries: boundaries.to_vec(),
            bucket_counts: (0..=boundaries.len()).map(|_| AtomicU64::new(0)).collect(),
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0.0_f64.to_bits()),
        }
    }

    fn record(&self, value: f64) {
        if !value.is_finite() {
            return;
        }
        let bucket = self
            .boundaries
            .partition_point(|boundary| value > *boundary);
        self.bucket_counts[bucket].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        AtomicFloat::add(&self.sum, value);
    }
}

struct AtomicFloat;

impl AtomicFloat {
    fn add(target: &AtomicU64, value: f64) {
        let mut current = target.load(Ordering::Relaxed);
        loop {
            let next = (f64::from_bits(current) + value).to_bits();
            match target.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    fn update(target: &AtomicU64, change: impl Fn(f64) -> f64) {
        let mut current = target.load(Ordering::Relaxed);
        loop {
            let next = change(f64::from_bits(current)).to_bits();
            match target.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }
}

struct CounterHandle(Arc<MetricSeries>);

impl CounterFn for CounterHandle {
    fn increment(&self, value: u64) {
        if let MetricValue::Counter(counter) = &self.0.value {
            let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(value))
            });
        }
    }

    fn absolute(&self, value: u64) {
        if let MetricValue::Counter(counter) = &self.0.value {
            counter.fetch_max(value, Ordering::Relaxed);
        }
    }
}

struct GaugeHandle(Arc<MetricSeries>);

impl GaugeFn for GaugeHandle {
    fn increment(&self, value: f64) {
        if let MetricValue::Gauge(gauge) = &self.0.value {
            AtomicFloat::update(gauge, |current| current + value);
        }
    }

    fn decrement(&self, value: f64) {
        if let MetricValue::Gauge(gauge) = &self.0.value {
            AtomicFloat::update(gauge, |current| current - value);
        }
    }

    fn set(&self, value: f64) {
        if let MetricValue::Gauge(gauge) = &self.0.value {
            gauge.store(value.to_bits(), Ordering::Relaxed);
        }
    }
}

struct HistogramHandle(Arc<MetricSeries>);

impl HistogramFn for HistogramHandle {
    fn record(&self, value: f64) {
        if let MetricValue::Histogram(histogram) = &self.0.value {
            histogram.record(value);
        }
    }
}

pub(super) struct MetricSnapshot {
    pub(super) name: String,
    pub(super) unit: String,
    pub(super) labels: Vec<(String, String)>,
    pub(super) value: MetricValueSnapshot,
    pub(super) start_time_unix_nanos: u128,
}

pub(super) enum MetricValueSnapshot {
    Counter(u64),
    Gauge(f64),
    Histogram {
        boundaries: Vec<f64>,
        bucket_counts: Vec<u64>,
        count: u64,
        sum: f64,
    },
}

#[cfg(test)]
mod tests {
    use flektor_contracts::telemetry::{DynamicMetricDescriptor, DynamicMetricRegistration};
    use metrics::{Key, Label, counter, gauge, histogram};

    use super::{MetricKind, MetricValueSnapshot, OtlpMetricsRecorder, SeriesKey, ViewRecorder};
    use flektor_contracts::telemetry::{MetricView, MetricViews, names};

    #[test]
    fn views_filter_aggregate_rebucket_and_count_rejected_series() {
        let mut views = MetricViews {
            max_series: 1,
            ..MetricViews::default()
        };
        views
            .bucket_profiles
            .insert("custom".into(), vec![0.1, 0.5]);
        views.views.insert(
            names::NODE_DURATION.into(),
            MetricView {
                keep_labels: Some(vec!["operation".into()]),
                buckets: Some("custom".into()),
                ..MetricView::default()
            },
        );
        views.views.insert(
            names::NODE_ATTEMPTS.into(),
            MetricView {
                enabled: false,
                ..MetricView::default()
            },
        );
        let recorder = OtlpMetricsRecorder::with_views(views.clone()).expect("valid views");
        metrics::with_local_recorder(&recorder, || {
            histogram!(names::NODE_DURATION, "operation" => "core.mapping", "outcome" => "succeeded").record(0.2);
            histogram!(names::NODE_DURATION, "operation" => "core.mapping", "outcome" => "failed")
                .record(0.4);
            counter!(names::NODE_ATTEMPTS, "operation" => "core.mapping", "outcome" => "succeeded")
                .increment(1);
            histogram!(names::NODE_DURATION, "operation" => "core.delay", "outcome" => "succeeded")
                .record(1.0);
            histogram!(names::NODE_DURATION, "operation" => "core.delay", "outcome" => "failed")
                .record(1.0);
        });
        let snapshots = recorder.snapshot();
        assert_eq!(snapshots.len(), 2);
        let histogram = snapshots
            .iter()
            .find(|s| s.name == names::NODE_DURATION)
            .expect("histogram");
        assert_eq!(
            histogram.labels,
            vec![("operation".into(), "core.mapping".into())]
        );
        assert!(
            matches!(&histogram.value, MetricValueSnapshot::Histogram { boundaries, count: 2, .. } if boundaries == &[0.1, 0.5])
        );
        assert!(
            snapshots
                .iter()
                .any(|s| s.name == names::TELEMETRY_DROPPED_TOTAL
                    && matches!(s.value, MetricValueSnapshot::Counter(1)))
        );

        let inner = OtlpMetricsRecorder::new();
        let decorator = ViewRecorder::new(inner.clone(), views).expect("valid decorator");
        metrics::with_local_recorder(&decorator, || {
            counter!(names::NODE_ATTEMPTS, "operation" => "core.mapping", "outcome" => "succeeded")
                .increment(1);
            histogram!(names::NODE_DURATION, "operation" => "core.mapping", "outcome" => "failed")
                .record(1.0);
        });
        let snapshots = inner.snapshot();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].labels.len(), 1);
    }
    use flektor_contracts::telemetry::metrics::names::WORKER_IN_FLIGHT;

    #[test]
    fn recorder_exports_counter_gauge_and_histogram_cumulatively() {
        // Arrange
        let recorder = OtlpMetricsRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            let workflow_total = counter!("flektor_workflow_total", "workflow_id" => "orders", "terminal_state" => "completed");
            workflow_total.increment(3);
            workflow_total.absolute(2);
            let in_flight = gauge!(WORKER_IN_FLIGHT);
            in_flight.increment(1.0);
            in_flight.decrement(0.5);
            in_flight.set(2.0);
            histogram!("flektor_workflow_duration_seconds", "workflow_id" => "orders", "terminal_state" => "completed").record(0.25);
            histogram!("flektor_workflow_duration_seconds", "workflow_id" => "orders", "terminal_state" => "completed").record(2.0);
            histogram!("flektor_workflow_duration_seconds", "workflow_id" => "orders", "terminal_state" => "completed").record(f64::NAN);
        });

        // Act
        let snapshot = recorder.snapshot();
        let second_snapshot = recorder.snapshot();

        // Assert
        assert_eq!(snapshot.len(), 3);
        assert_eq!(second_snapshot.len(), 3);
        assert!(
            snapshot
                .iter()
                .any(|point| matches!(point.value, MetricValueSnapshot::Counter(3)))
        );
        assert!(
            snapshot.iter().any(
                |point| matches!(point.value, MetricValueSnapshot::Gauge(value) if value == 2.0)
            )
        );
        assert!(
            snapshot.iter().any(|point| matches!(
                point.value,
                MetricValueSnapshot::Histogram { count: 2, .. }
            ))
        );
    }

    #[test]
    fn recorder_exports_registered_workflow_histograms_with_custom_bounds() {
        let descriptor = DynamicMetricDescriptor {
            name: "flektor_wf_test_histogram".into(),
            kind: MetricKind::Histogram,
            unit: "By".into(),
            labels: vec!["node".into(), "outcome".into(), "workflow_id".into()],
            buckets: Some(vec![1.0, 10.0]),
        };
        let _registration = DynamicMetricRegistration::register(&[descriptor]).unwrap();
        let recorder = OtlpMetricsRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            histogram!("flektor_wf_test_histogram", "workflow_id" => "billing", "node" => "charge", "outcome" => "succeeded").record(5.0);
        });
        let points = recorder.snapshot();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].unit, "By");
        assert!(
            matches!(&points[0].value, MetricValueSnapshot::Histogram { count: 1, boundaries, .. } if boundaries == &[1.0, 10.0])
        );
    }

    #[test]
    fn recorder_ignores_metrics_outside_the_stable_catalog() {
        // Arrange
        let recorder = OtlpMetricsRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            counter!("application_user_metric", "customer" => "unbounded").increment(1);
        });

        // Act
        let snapshot = recorder.snapshot();

        // Assert
        assert!(snapshot.is_empty());
    }

    #[test]
    fn metric_keys_reject_unknown_and_duplicate_labels() {
        // Arrange
        let unknown_label = Key::from_parts(
            "flektor_workflow_total",
            vec![Label::new("customer", "unbounded")],
        );
        let duplicate_label = Key::from_parts(
            "flektor_workflow_total",
            vec![
                Label::new("workflow_id", "orders"),
                Label::new("workflow_id", "payments"),
            ],
        );

        // Act
        let unknown_result = SeriesKey::try_from(&unknown_label);
        let duplicate_result = SeriesKey::try_from(&duplicate_label);
        let registration = OtlpMetricsRecorder::new().register(&unknown_label, MetricKind::Counter);

        // Assert
        assert!(unknown_result.is_err());
        assert!(duplicate_result.is_err());
        assert!(registration.is_none());
    }
}

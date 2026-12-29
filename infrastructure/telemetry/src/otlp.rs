use reqwest::redirect::Policy as RedirectPolicy;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::mem::take;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::runtime::Handle as RuntimeHandle;
use tokio::time::Instant as TimeInstant;
use tokio::time::MissedTickBehavior as TimeMissedTickBehavior;
use tokio::time::interval as TimeInterval;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flate2::Compression;
use flate2::write::GzEncoder;
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Url};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;

use super::{
    DEFAULT_EVENT_RECORD_BYTES, ExportProfile, MAX_EVENT_RECORD_BYTES, MIN_EVENT_RECORD_BYTES,
    RedactedJson, TelemetryExportError, TelemetrySinks,
    event_export::encoded_event_parts,
    metrics::{MetricSnapshot, MetricValueSnapshot, OtlpMetricsRecorder},
};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{
    LogLevel, LogRecord, LogSink, MetricRecord, MetricsSink, RuntimeEvent, RuntimeEventSink,
    TelemetrySpanSink,
};
use flektor_contracts::telemetry::MetricViews;
use flektor_contracts::telemetry::SpanLink;
use flektor_contracts::telemetry::TelemetrySpan;
use flektor_contracts::telemetry::{DropReason, SinkKind, TelemetryDrops, WorkflowLabelGuard};
use flektor_contracts::tls;

const MAX_BATCH_SIZE: usize = 512;
const MAX_QUEUE_CAPACITY: usize = 65_536;
const RETRY_ATTEMPTS: usize = 3;
const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(50);

#[derive(Clone)]
/// Owns a credential value whose formatter never exposes the stored text.
pub struct SecretString(String);

impl SecretString {
    /// Creates a secret value for an exporter header.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Exposes the secret for request-header construction.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

#[derive(Clone)]
/// Configures OTLP/HTTP JSON transport, bounded queues, and resource identity.
pub struct OtlpOptions {
    pub endpoint: String,
    pub headers: Vec<(String, SecretString)>,
    pub timeout: Duration,
    pub batch_size: usize,
    pub queue_capacity: usize,
    pub metrics_interval: Duration,
    pub metric_views: MetricViews,
    pub resource_attributes: BTreeMap<String, String>,
    pub export_profile: ExportProfile,
    pub max_event_record_bytes: usize,
    pub gzip: bool,
}

impl OtlpOptions {
    /// Creates options for a collector base URL with bounded default settings.
    #[must_use]
    pub fn new(endpoint: impl Into<String>) -> Self {
        let mut resource_attributes = BTreeMap::new();
        resource_attributes.insert("service.name".into(), "flektor".into());
        resource_attributes.insert("service.version".into(), env!("CARGO_PKG_VERSION").into());
        resource_attributes.insert("flektor.contract.version".into(), "1.0.0".into());
        Self {
            endpoint: endpoint.into(),
            headers: Vec::new(),
            timeout: Duration::from_secs(10),
            batch_size: MAX_BATCH_SIZE,
            queue_capacity: 2_048,
            metrics_interval: Duration::from_secs(15),
            metric_views: MetricViews::default(),
            resource_attributes,
            export_profile: ExportProfile::Full,
            max_event_record_bytes: DEFAULT_EVENT_RECORD_BYTES,
            gzip: false,
        }
    }

    /// Adds a request header whose value is redacted from debug output.
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: SecretString) -> Self {
        self.headers.push((name.into(), value));
        self
    }

    /// Sets the maximum number of records sent in one request.
    #[must_use]
    pub fn batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Sets the maximum number of queued records per signal.
    #[must_use]
    pub fn queue_capacity(mut self, queue_capacity: usize) -> Self {
        self.queue_capacity = queue_capacity;
        self
    }

    /// Sets the per-request timeout.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the interval used to export cumulative metrics.
    #[must_use]
    pub fn metrics_interval(mut self, interval: Duration) -> Self {
        self.metrics_interval = interval;
        self
    }

    /// Sets the Host's metric views and export interval.
    #[must_use]
    pub fn metric_views(mut self, views: MetricViews) -> Self {
        self.metrics_interval = Duration::from_millis(views.interval_ms);
        self.metric_views = views;
        self
    }

    /// Selects which runtime events the exporter writes.
    #[must_use]
    pub fn export_profile(mut self, profile: ExportProfile) -> Self {
        self.export_profile = profile;
        self
    }

    /// Sets the maximum encoded event-record size before numbered continuation records are used.
    #[must_use]
    pub fn max_event_record_bytes(mut self, bytes: usize) -> Self {
        self.max_event_record_bytes = bytes;
        self
    }

    /// Enables gzip encoding for OTLP HTTP request bodies.
    #[must_use]
    pub fn gzip(mut self, enabled: bool) -> Self {
        self.gzip = enabled;
        self
    }

    fn validate(&self) -> Result<(Url, HeaderMap), TelemetryExportError> {
        let mut endpoint =
            Url::parse(&self.endpoint).map_err(|_| TelemetryExportError::InvalidEndpoint)?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(TelemetryExportError::InvalidEndpoint);
        }
        if self.metric_views.validate().is_err()
            || self.timeout.is_zero()
            || self.batch_size == 0
            || self.batch_size > MAX_BATCH_SIZE
            || self.queue_capacity == 0
            || self.queue_capacity > MAX_QUEUE_CAPACITY
            || self.metrics_interval.is_zero()
            || !(MIN_EVENT_RECORD_BYTES..=MAX_EVENT_RECORD_BYTES)
                .contains(&self.max_event_record_bytes)
        {
            return Err(TelemetryExportError::InvalidLimits);
        }
        if !self.resource_attributes.contains_key("service.name") {
            return Err(TelemetryExportError::InvalidLimits);
        }
        if self.resource_attributes.len() > 64
            || self
                .resource_attributes
                .keys()
                .any(|name| name.is_empty() || name.len() > 128)
        {
            return Err(TelemetryExportError::InvalidLimits);
        }

        let mut headers = HeaderMap::with_capacity(self.headers.len());
        for (name, value) in &self.headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| TelemetryExportError::InvalidHeaders)?;
            let value = HeaderValue::from_str(value.expose_secret())
                .map_err(|_| TelemetryExportError::InvalidHeaders)?;
            headers.insert(name, value);
        }
        if !endpoint.path().ends_with('/') {
            let mut path = endpoint.path().to_owned();
            path.push('/');
            endpoint.set_path(&path);
        }
        Ok((endpoint, headers))
    }
}

impl fmt::Debug for OtlpOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OtlpOptions")
            .field("endpoint", &"[REDACTED]")
            .field("headers", &self.headers)
            .field("timeout", &self.timeout)
            .field("batch_size", &self.batch_size)
            .field("queue_capacity", &self.queue_capacity)
            .field("metrics_interval", &self.metrics_interval)
            .field("resource_attributes", &"[REDACTED]")
            .field("export_profile", &self.export_profile)
            .field("max_event_record_bytes", &self.max_event_record_bytes)
            .field("gzip", &self.gzip)
            .finish()
    }
}

#[derive(Clone, Copy)]
enum OtlpSignal {
    Traces,
    Metrics,
    Logs,
}

impl OtlpSignal {
    fn path(self) -> &'static str {
        match self {
            Self::Traces => "v1/traces",
            Self::Metrics => "v1/metrics",
            Self::Logs => "v1/logs",
        }
    }

    fn sink_kind(self) -> SinkKind {
        match self {
            Self::Traces => SinkKind::Spans,
            Self::Metrics => SinkKind::Metrics,
            Self::Logs => SinkKind::Logs,
        }
    }
}

struct OtlpQueue {
    sender: mpsc::Sender<Value>,
    signal: OtlpSignal,
}

impl OtlpQueue {
    fn send(&self, value: Value) {
        match self.sender.try_send(value) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                TelemetryDrops::record(self.signal.sink_kind(), DropReason::QueueFull);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                TelemetryDrops::record(self.signal.sink_kind(), DropReason::Error);
            }
        }
    }
}

#[derive(Clone)]
struct OtlpSpanSink {
    queue: Arc<OtlpQueue>,
}

#[derive(Clone)]
struct OtlpMetricsSink {
    queue: Arc<OtlpQueue>,
}

#[derive(Clone)]
struct OtlpLogSink {
    queue: Arc<OtlpQueue>,
}

#[derive(Clone)]
struct OtlpEventSink {
    queue: Arc<OtlpQueue>,
    profile: ExportProfile,
    max_record_bytes: usize,
}

#[async_trait]
impl TelemetrySpanSink for OtlpSpanSink {
    async fn emit(&self, span: TelemetrySpan) -> Result<(), CoreError> {
        if let Some(span) = OtlpEncoder::span(&span) {
            self.queue.send(span);
        } else {
            TelemetryDrops::record(SinkKind::Spans, DropReason::Error);
        }
        Ok(())
    }
}

#[async_trait]
impl MetricsSink for OtlpMetricsSink {
    async fn emit(&self, _context: &NodeContext, record: MetricRecord) -> Result<(), CoreError> {
        self.queue.send(OtlpEncoder::metric_record(&record));
        Ok(())
    }
}

#[async_trait]
impl LogSink for OtlpLogSink {
    async fn emit(&self, _context: &NodeContext, record: LogRecord) -> Result<(), CoreError> {
        self.queue.send(OtlpEncoder::log_record(&record));
        Ok(())
    }
}

#[async_trait]
impl RuntimeEventSink for OtlpEventSink {
    async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        if self.profile.includes_event(&event) {
            let event = self.profile.project_event(event);
            for record in encoded_event_parts(&event, self.max_record_bytes, |event, attrs| {
                OtlpEncoder::event(event, attrs)
            }) {
                self.queue.send(record);
            }
        }
        Ok(())
    }
}

pub(super) struct OtlpExporter;

impl OtlpExporter {
    pub(super) fn start(options: OtlpOptions) -> Result<TelemetrySinks, TelemetryExportError> {
        let (endpoint, headers) = options.validate()?;
        for warning in options.metric_views.warnings() {
            tracing::warn!(
                code = warning.code,
                "metric view reduces an alert candidate"
            );
        }
        tls::initialize_tls_provider().map_err(|_| TelemetryExportError::ClientInitialization)?;
        let client = Arc::new(
            Client::builder()
                .timeout(options.timeout)
                .redirect(RedirectPolicy::none())
                .build()
                .map_err(|_| TelemetryExportError::ClientInitialization)?,
        );
        let runtime =
            RuntimeHandle::try_current().map_err(|_| TelemetryExportError::RuntimeUnavailable)?;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (span_tx, span_rx) = mpsc::channel(options.queue_capacity);
        let (metric_tx, metric_rx) = mpsc::channel(options.queue_capacity);
        let (log_tx, log_rx) = mpsc::channel(options.queue_capacity);
        let resource = options.resource_attributes;
        let batch_size = options.batch_size;
        let gzip = options.gzip;
        let export_profile = options.export_profile;
        let max_event_record_bytes = options.max_event_record_bytes;

        let mut tasks = vec![
            runtime.spawn(
                OtlpWorker::new(
                    &client,
                    &endpoint,
                    &headers,
                    &resource,
                    OtlpSignal::Traces,
                    batch_size,
                    gzip,
                )
                .run(span_rx, shutdown_rx.clone()),
            ),
            runtime.spawn(
                OtlpWorker::new(
                    &client,
                    &endpoint,
                    &headers,
                    &resource,
                    OtlpSignal::Metrics,
                    batch_size,
                    gzip,
                )
                .run(metric_rx, shutdown_rx.clone()),
            ),
            runtime.spawn(
                OtlpWorker::new(
                    &client,
                    &endpoint,
                    &headers,
                    &resource,
                    OtlpSignal::Logs,
                    batch_size,
                    gzip,
                )
                .run(log_rx, shutdown_rx.clone()),
            ),
        ];

        let recorder = OtlpMetricsRecorder::with_views(options.metric_views.clone())
            .map_err(|_| TelemetryExportError::InvalidLimits)?;
        let interval_recorder = recorder.clone();
        let interval = options.metrics_interval;
        let metric_sender = metric_tx.clone();
        let mut metrics_shutdown = shutdown_rx;
        tasks.push(runtime.spawn(async move {
            let mut ticker = TimeInterval(interval);
            ticker.set_missed_tick_behavior(TimeMissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    changed = metrics_shutdown.changed() => {
                        if changed.is_err() || *metrics_shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        for metric in interval_recorder.snapshot() {
                            if let Err(error) = metric_sender.try_send(OtlpEncoder::metric_snapshot(metric)) {
                                let reason = match error {
                                    mpsc::error::TrySendError::Full(_) => DropReason::QueueFull,
                                    mpsc::error::TrySendError::Closed(_) => DropReason::Error,
                                };
                                TelemetryDrops::record(SinkKind::Metrics, reason);
                            }
                        }
                    }
                }
            }
        }));

        let shutdown = Arc::new(OtlpShutdown {
            signal: shutdown_tx,
            tasks: Mutex::new(take(&mut tasks)),
        });
        let span_sink = Arc::new(OtlpSpanSink {
            queue: Arc::new(OtlpQueue {
                sender: span_tx,
                signal: OtlpSignal::Traces,
            }),
        });
        let metrics_sink = Arc::new(OtlpMetricsSink {
            queue: Arc::new(OtlpQueue {
                sender: metric_tx,
                signal: OtlpSignal::Metrics,
            }),
        });
        let log_sink = Arc::new(OtlpLogSink {
            queue: Arc::new(OtlpQueue {
                sender: log_tx.clone(),
                signal: OtlpSignal::Logs,
            }),
        });
        let event_sink = Arc::new(OtlpEventSink {
            queue: Arc::new(OtlpQueue {
                sender: log_tx,
                signal: OtlpSignal::Logs,
            }),
            profile: export_profile,
            max_record_bytes: max_event_record_bytes,
        });
        Ok(TelemetrySinks::new(
            Some(log_sink),
            Some(event_sink),
            Some(span_sink),
            Some(metrics_sink),
        )
        .with_metrics_recorder(recorder)
        .with_shutdown(shutdown))
    }
}

pub(crate) struct OtlpShutdown {
    signal: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl OtlpShutdown {
    pub(crate) async fn shutdown(&self, deadline: Duration) {
        let _ = self.signal.send(true);
        let mut tasks = take(&mut *self.tasks.lock().await);
        let expires_at = Instant::now() + deadline;
        while let Some(mut task) = tasks.pop() {
            let remaining = expires_at.saturating_duration_since(Instant::now());
            if remaining.is_zero() || TimeTimeout(remaining, &mut task).await.is_err() {
                task.abort();
                for pending in tasks {
                    pending.abort();
                }
                break;
            }
        }
    }
}

struct OtlpWorker {
    client: Arc<Client>,
    endpoint: Url,
    headers: HeaderMap,
    resource: BTreeMap<String, String>,
    signal: OtlpSignal,
    batch_size: usize,
    gzip: bool,
}

#[derive(Clone, Copy)]
struct RetryPolicy {
    attempts: usize,
    initial_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            attempts: RETRY_ATTEMPTS,
            initial_delay: INITIAL_RETRY_DELAY,
        }
    }
}

impl RetryPolicy {
    fn delay_after_failure(self, attempt: usize) -> Duration {
        let factor = 1_u32.checked_shl(attempt as u32).unwrap_or(u32::MAX);
        self.initial_delay.saturating_mul(factor)
    }
}

impl OtlpWorker {
    fn new(
        client: &Arc<Client>,
        endpoint: &Url,
        headers: &HeaderMap,
        resource: &BTreeMap<String, String>,
        signal: OtlpSignal,
        batch_size: usize,
        gzip: bool,
    ) -> Self {
        Self {
            client: Arc::clone(client),
            endpoint: endpoint.clone(),
            headers: headers.clone(),
            resource: resource.clone(),
            signal,
            batch_size,
            gzip,
        }
    }

    async fn run(self, mut receiver: mpsc::Receiver<Value>, mut shutdown: watch::Receiver<bool>) {
        let Self {
            client,
            endpoint,
            headers,
            resource,
            signal,
            batch_size,
            gzip,
        } = self;
        let mut batch = Vec::with_capacity(batch_size);
        let flush_interval = Duration::from_secs(5);
        let mut flush = Box::pin(TimeSleep(flush_interval));
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        while let Ok(value) = receiver.try_recv() {
                            batch.push(value);
                            if batch.len() >= batch_size {
                                Self::flush(&client, &endpoint, &headers, &resource, signal, gzip, &mut batch).await;
                            }
                        }
                        Self::flush(&client, &endpoint, &headers, &resource, signal, gzip, &mut batch).await;
                        return;
                    }
                }
                value = receiver.recv() => {
                    match value {
                        Some(value) => {
                            batch.push(value);
                            if batch.len() >= batch_size {
                                Self::flush(&client, &endpoint, &headers, &resource, signal, gzip, &mut batch).await;
                                flush.as_mut().reset(TimeInstant::now() + flush_interval);
                            }
                        }
                        None => {
                            Self::flush(&client, &endpoint, &headers, &resource, signal, gzip, &mut batch).await;
                            return;
                        }
                    }
                }
                _ = &mut flush => {
                    Self::flush(&client, &endpoint, &headers, &resource, signal, gzip, &mut batch).await;
                    flush.as_mut().reset(TimeInstant::now() + flush_interval);
                }
            }
        }
    }

    async fn flush(
        client: &Client,
        endpoint: &Url,
        headers: &HeaderMap,
        resource: &BTreeMap<String, String>,
        signal: OtlpSignal,
        gzip: bool,
        batch: &mut Vec<Value>,
    ) {
        if batch.is_empty() {
            return;
        }
        let records = take(batch);
        let body = OtlpEncoder::batch(signal, records.iter(), resource);
        let mut url = endpoint.clone();
        if let Ok(joined) = endpoint.join(signal.path()) {
            url = joined;
        }
        let delivered =
            Self::post_with_retry(client, url, headers, &body, gzip, RetryPolicy::default()).await;
        if !delivered {
            for _ in 0..records.len() {
                TelemetryDrops::record(signal.sink_kind(), DropReason::Error);
            }
        }
        batch.reserve(
            records
                .len()
                .min(MAX_QUEUE_CAPACITY)
                .saturating_sub(batch.capacity()),
        );
    }

    async fn post_with_retry(
        client: &Client,
        url: Url,
        headers: &HeaderMap,
        body: &Value,
        gzip: bool,
        retry: RetryPolicy,
    ) -> bool {
        Self::retry(retry, || async {
            let request = client.post(url.clone()).headers(headers.clone());
            let request = if gzip {
                let Some(body) = Self::gzip_body(body) else {
                    return false;
                };
                request
                    .header(CONTENT_TYPE, "application/json")
                    .header(CONTENT_ENCODING, "gzip")
                    .body(body)
            } else {
                request.json(body)
            };
            let response = request.send().await;
            response.is_ok_and(|response| response.status().is_success())
        })
        .await
    }

    fn gzip_body(body: &Value) -> Option<Vec<u8>> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        serde_json::to_writer(&mut encoder, body).ok()?;
        encoder.finish().ok()
    }

    async fn retry<F, Fut>(retry: RetryPolicy, mut send: F) -> bool
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = bool>,
    {
        for attempt in 0..retry.attempts {
            if send().await {
                return true;
            }
            if attempt + 1 < retry.attempts {
                let delay = retry.delay_after_failure(attempt);
                if !delay.is_zero() {
                    TimeSleep(delay).await;
                }
            }
        }
        false
    }
}

struct OtlpEncoder;

impl OtlpEncoder {
    fn span(span: &TelemetrySpan) -> Option<Value> {
        Self::span_at(span, Self::now_unix_nanos())
    }

    fn span_at(span: &TelemetrySpan, end_time: u128) -> Option<Value> {
        let trace_id = Self::hex_id(&span.trace_id, 32)?;
        let span_id = Self::hex_id(&span.span_id, 16)?;
        let duration_ms = span
            .attributes
            .get("duration_ms")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        let start_time = end_time.saturating_sub(u128::from(duration_ms) * 1_000_000);
        let redacted_attributes = RedactedJson::from_value(&json!(span.attributes));
        let mut attributes = Vec::with_capacity(span.attributes.len());
        if let Value::Object(values) = redacted_attributes {
            for (name, value) in values {
                attributes.push(Self::attribute(&name, value));
            }
        }
        let links = span
            .links
            .iter()
            .filter_map(Self::span_link)
            .collect::<Vec<_>>();
        let parent_span_id = span
            .parent
            .as_ref()
            .and_then(|parent| Self::hex_id(&parent.span_id, 16));
        let mut encoded = json!({
            "traceId": trace_id,
            "spanId": span_id,
            "name": span.name,
            "kind": 1,
            "startTimeUnixNano": start_time.to_string(),
            "endTimeUnixNano": end_time.to_string(),
            "attributes": attributes,
            "links": links,
            "status": {"code": 0}
        });
        if let Some(parent) = parent_span_id {
            encoded["parentSpanId"] = json!(parent);
        }
        Some(encoded)
    }

    fn span_link(link: &SpanLink) -> Option<Value> {
        Some(json!({
            "traceId": Self::hex_id(&link.trace_id, 32)?,
            "spanId": Self::hex_id(&link.span_id, 16)?,
            "attributes": []
        }))
    }

    fn metric_record(record: &MetricRecord) -> Value {
        let mut attributes = Vec::with_capacity(2);
        if let Some(workflow_id) = record.workflow_id.as_deref() {
            let value = WorkflowLabelGuard::global().label(workflow_id);
            attributes.push(Self::attribute(
                "workflow_id",
                Value::String(value.into_owned()),
            ));
        }
        if let Some(unit) = record.unit.as_deref() {
            attributes.push(Self::attribute("unit", Value::String(unit.into())));
        }
        json!({
            "name": record.name,
            "unit": record.unit.as_deref().unwrap_or("1"),
            "gauge": {
                "dataPoints": [{
                    "attributes": attributes,
                    "timeUnixNano": Self::now_unix_nanos().to_string(),
                    "asDouble": record.value
                }]
            }
        })
    }

    fn metric_snapshot(snapshot: MetricSnapshot) -> Value {
        let attributes = snapshot
            .labels
            .iter()
            .map(|(name, value)| Self::attribute(name, Value::String(value.clone())))
            .collect::<Vec<_>>();
        let time = Self::now_unix_nanos().to_string();
        let start_time = snapshot.start_time_unix_nanos.to_string();
        match snapshot.value {
            MetricValueSnapshot::Counter(value) => json!({
                "name": snapshot.name,
                "unit": snapshot.unit,
                "sum": {
                    "aggregationTemporality": 2,
                    "isMonotonic": true,
                    "dataPoints": [{
                        "attributes": attributes,
                        "startTimeUnixNano": start_time,
                        "timeUnixNano": time,
                        "asInt": value.to_string()
                    }]
                }
            }),
            MetricValueSnapshot::Gauge(value) => json!({
                "name": snapshot.name,
                "unit": snapshot.unit,
                "gauge": {
                    "dataPoints": [{
                        "attributes": attributes,
                        "timeUnixNano": time,
                        "asDouble": value
                    }]
                }
            }),
            MetricValueSnapshot::Histogram {
                boundaries,
                bucket_counts,
                count,
                sum,
            } => json!({
                "name": snapshot.name,
                "unit": snapshot.unit,
                "histogram": {
                    "aggregationTemporality": 2,
                    "dataPoints": [{
                        "attributes": attributes,
                        "startTimeUnixNano": start_time,
                        "timeUnixNano": time,
                        "count": count.to_string(),
                        "sum": sum,
                        "explicitBounds": boundaries,
                        "bucketCounts": bucket_counts.iter().map(u64::to_string).collect::<Vec<_>>()
                    }]
                }
            }),
        }
    }

    fn log_record(record: &LogRecord) -> Value {
        let fields = RedactedJson::from_value(&Value::Object(record.fields.clone()));
        let mut attributes = Self::json_attributes(&fields);
        attributes.push(Self::attribute(
            "emitted_during_replay",
            Value::Bool(record.emitted_during_replay),
        ));
        let mut encoded = json!({
            "timeUnixNano": record.occurred_at.timestamp_millis().max(0).saturating_mul(1_000_000).to_string(),
            "severityNumber": Self::severity(record.level),
            "severityText": format!("{:?}", record.level).to_uppercase(),
            "body": {"stringValue": record.message},
            "attributes": attributes,
        });
        if let Some(trace_id) = Self::hex_id(&record.trace_id, 32) {
            encoded["traceId"] = json!(trace_id);
        }
        encoded
    }

    fn event(event: &RuntimeEvent, attributes: &serde_json::Map<String, Value>) -> Value {
        let mut encoded = json!({
            "timeUnixNano": event.occurred_at.timestamp_millis().max(0).saturating_mul(1_000_000).to_string(),
            "severityNumber": 9,
            "severityText": "INFO",
            "body": {"stringValue": event.event_type.as_str()},
            "attributes": Self::json_attributes(&RedactedJson::from_value(&Value::Object(attributes.clone()))),
        });
        if let Some(trace_id) = Self::hex_id(&event.trace_id, 32) {
            encoded["traceId"] = json!(trace_id);
        }
        if let Some(span_id) = Self::hex_id(&event.span_id, 16) {
            encoded["spanId"] = json!(span_id);
        }
        encoded
    }

    fn json_attributes(value: &Value) -> Vec<Value> {
        let Value::Object(fields) = value else {
            return Vec::new();
        };
        fields
            .iter()
            .map(|(name, value)| Self::attribute(name, value.clone()))
            .collect()
    }

    fn attribute(name: &str, value: Value) -> Value {
        let value = match value {
            Value::Null => json!({"stringValue": "null"}),
            Value::Bool(value) => json!({"boolValue": value}),
            Value::Number(value) if value.is_i64() || value.is_u64() => {
                json!({"intValue": value.to_string()})
            }
            Value::Number(value) => {
                json!({"doubleValue": value.as_f64().unwrap_or_default()})
            }
            Value::String(value) => json!({"stringValue": value}),
            Value::Array(_) | Value::Object(_) => {
                json!({"stringValue": value.to_string()})
            }
        };
        json!({"key": name, "value": value})
    }

    fn batch<'a>(
        signal: OtlpSignal,
        records: impl Iterator<Item = &'a Value>,
        resource: &BTreeMap<String, String>,
    ) -> Value {
        let resource = Self::resource(resource);
        let records = records.cloned().collect::<Vec<_>>();
        match signal {
            OtlpSignal::Traces => json!({
                "resourceSpans": [{
                    "resource": resource,
                    "scopeSpans": [{
                        "scope": {"name": "flektor-sdk", "version": env!("CARGO_PKG_VERSION")},
                        "spans": records
                    }]
                }]
            }),
            OtlpSignal::Metrics => json!({
                "resourceMetrics": [{
                    "resource": resource,
                    "scopeMetrics": [{
                        "scope": {"name": "flektor-sdk", "version": env!("CARGO_PKG_VERSION")},
                        "metrics": records
                    }]
                }]
            }),
            OtlpSignal::Logs => json!({
                "resourceLogs": [{
                    "resource": resource,
                    "scopeLogs": [{
                        "scope": {"name": "flektor-sdk", "version": env!("CARGO_PKG_VERSION")},
                        "logRecords": records
                    }]
                }]
            }),
        }
    }

    fn resource(attributes: &BTreeMap<String, String>) -> Value {
        let attributes = attributes
            .iter()
            .map(|(name, value)| Self::attribute(name, Value::String(value.clone())))
            .collect::<Vec<_>>();
        json!({"attributes": attributes})
    }

    fn hex_id(value: &str, length: usize) -> Option<String> {
        if value.len() != length || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        Some(value.to_ascii_lowercase())
    }

    fn severity(level: LogLevel) -> u8 {
        match level {
            LogLevel::Trace => 1,
            LogLevel::Debug => 5,
            LogLevel::Info => 9,
            LogLevel::Warn => 13,
            LogLevel::Error => 17,
        }
    }

    fn now_unix_nanos() -> u128 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Read as IoRead;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use chrono::Utc;
    use flate2::read::GzDecoder;
    use metrics::with_local_recorder;
    use reqwest::header::HeaderMap;
    use reqwest::{Client, Url};
    use serde_json::json;

    use super::super::metrics::{MetricSnapshot, MetricValueSnapshot, OtlpMetricsRecorder};
    use super::super::{TelemetryExportError, TelemetryProfile};
    use super::{
        OtlpEncoder, OtlpEventSink, OtlpOptions, OtlpQueue, OtlpSignal, OtlpWorker, RetryPolicy,
        SecretString,
    };
    use crate::ExportProfile;
    use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
    use flektor_contracts::domain::workflow::EventKind;
    use flektor_contracts::ports::{
        LogLevel, LogRecord, MetricRecord, RuntimeEvent, RuntimeEventSink,
    };
    use flektor_contracts::telemetry::{SpanKind, SpanLink, SpanRelation, TelemetrySpan};
    use flektor_contracts::tls;
    use tokio::sync::mpsc;
    use tokio::time::timeout;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    #[test]
    fn encoder_maps_a_span_to_valid_otlp_json_with_hex_ids_and_string_int64() {
        // Arrange
        let span = TelemetrySpan {
            kind: SpanKind::Execution,
            name: "execution".into(),
            trace_id: "00112233445566778899AABBCCDDEEFF".into(),
            span_id: "0011223344556677".into(),
            parent: Some(SpanLink {
                trace_id: "ffeeddccbbaa99887766554433221100".into(),
                span_id: "ffeeddccbbaa9988".into(),
            }),
            links: Vec::new(),
            relation: SpanRelation::Parent,
            attributes: [("duration_ms".into(), "5".into())].into(),
        };

        // Act
        let encoded = OtlpEncoder::span(&span).expect("valid span ids");
        let batch = OtlpEncoder::batch(
            OtlpSignal::Traces,
            [&encoded].iter().copied(),
            &BTreeMap::new(),
        );
        let serialized = serde_json::to_string(&batch).expect("OTLP JSON");
        let mut normalized = batch;
        let scope_version =
            normalized["resourceSpans"][0]["scopeSpans"][0]["scope"]["version"].take();
        normalized["resourceSpans"][0]["scopeSpans"][0]["scope"]["version"] = json!("<version>");
        normalized["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["startTimeUnixNano"] =
            json!("<timestamp>");
        normalized["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["endTimeUnixNano"] =
            json!("<timestamp>");
        let expected: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/otlp-traces-v1.json"))
                .expect("versioned OTLP fixture");

        // Assert
        assert_eq!(encoded["traceId"], "00112233445566778899aabbccddeeff");
        assert_eq!(encoded["parentSpanId"], "ffeeddccbbaa9988");
        assert!(encoded["startTimeUnixNano"].is_string());
        assert!(encoded["endTimeUnixNano"].is_string());
        assert!(serialized.contains("resourceSpans"));
        assert_eq!(scope_version, env!("CARGO_PKG_VERSION"));
        assert_eq!(normalized, expected);
    }

    #[test]
    fn span_times_are_derived_from_duration_ms_when_present() {
        // Arrange
        let span = TelemetrySpan {
            kind: SpanKind::Execution,
            name: "execution".into(),
            trace_id: "00112233445566778899aabbccddeeff".into(),
            span_id: "0011223344556677".into(),
            parent: None,
            links: Vec::new(),
            relation: SpanRelation::Parent,
            attributes: [("duration_ms".into(), "10".into())].into(),
        };

        // Act
        let encoded = OtlpEncoder::span_at(&span, 1_010_000_000).expect("valid span ids");

        // Assert
        assert_eq!(encoded["startTimeUnixNano"], "1000000000");
        assert_eq!(encoded["endTimeUnixNano"], "1010000000");
    }

    #[test]
    fn credentials_never_appear_in_debug_or_validation_errors() {
        // Arrange
        let secret = SecretString::new("sentinel-token-value");
        let options = OtlpOptions::new("ftp://user:secret@example.invalid")
            .header("authorization", secret)
            .timeout(Duration::from_secs(1));

        // Act
        let debug = format!("{options:?}");
        let error = options.validate().expect_err("invalid endpoint");

        // Assert
        assert!(!debug.contains("sentinel-token-value"));
        assert!(!debug.contains("secret@example.invalid"));
        assert!(!error.to_string().contains("example.invalid"));
    }

    #[test]
    fn metrics_sink_projection_omits_execution_node_and_invocation_identifiers() {
        // Arrange
        let record = MetricRecord {
            name: "flektor_workflow_total".into(),
            value: 1.0,
            workflow_id: Some("orders".into()),
            execution_id: Some("execution-secret".into()),
            node_id: Some("node-secret".into()),
            invocation_id: Some("invocation-secret".into()),
            ..Default::default()
        };

        // Act
        let metric = OtlpEncoder::metric_record(&record);
        let encoded = metric.to_string();

        // Assert
        assert!(
            metric["gauge"]["dataPoints"][0]["attributes"]
                .as_array()
                .is_some()
        );
        assert!(!encoded.contains("execution-secret"));
        assert!(!encoded.contains("node-secret"));
        assert!(!encoded.contains("invocation-secret"));
    }

    #[test]
    fn cumulative_metric_points_use_otlp_int64_strings_and_explicit_histogram_buckets() {
        // Arrange
        let counter = MetricSnapshot {
            name: "flektor_workflow_total".into(),
            unit: "count".into(),
            labels: Vec::new(),
            value: MetricValueSnapshot::Counter(8),
            start_time_unix_nanos: 123,
        };
        let histogram = MetricSnapshot {
            name: "flektor_workflow_duration_seconds".into(),
            unit: "seconds".into(),
            labels: Vec::new(),
            value: MetricValueSnapshot::Histogram {
                boundaries: vec![0.005, 0.01],
                bucket_counts: vec![2, 1, 3],
                count: 6,
                sum: 0.02,
            },
            start_time_unix_nanos: 123,
        };

        // Act
        let encoded_counter = OtlpEncoder::metric_snapshot(counter);
        let encoded_histogram = OtlpEncoder::metric_snapshot(histogram);

        // Assert
        assert_eq!(encoded_counter["sum"]["aggregationTemporality"], 2);
        assert_eq!(encoded_counter["sum"]["dataPoints"][0]["asInt"], "8");
        assert_eq!(
            encoded_counter["sum"]["dataPoints"][0]["startTimeUnixNano"],
            "123"
        );
        assert_eq!(encoded_histogram["histogram"]["aggregationTemporality"], 2);
        assert_eq!(
            encoded_histogram["histogram"]["dataPoints"][0]["bucketCounts"],
            json!(["2", "1", "3"])
        );
        assert_eq!(
            encoded_histogram["histogram"]["dataPoints"][0]["count"],
            "6"
        );
    }

    #[test]
    fn endpoint_options_reject_zero_and_unbounded_queue_limits() {
        // Arrange
        let options = OtlpOptions::new("http://127.0.0.1:4318")
            .batch_size(513)
            .queue_capacity(1_000_000);

        // Act
        let error = options.validate().expect_err("limits exceed the cap");

        // Assert
        assert_eq!(error, TelemetryExportError::InvalidLimits);
    }

    #[tokio::test]
    async fn otlp_lifecycle_profile_filters_only_the_named_events() {
        // Arrange
        let (sender, mut receiver) = mpsc::channel(4);
        let sink = OtlpEventSink {
            queue: Arc::new(OtlpQueue {
                sender,
                signal: OtlpSignal::Logs,
            }),
            profile: ExportProfile::Lifecycle,
            max_record_bytes: 512,
        };
        let context = NodeContext::new();

        // Act
        RuntimeEventSink::emit(
            &sink,
            &context,
            RuntimeEvent {
                event_type: EventKind::NodeStarted,
                ..RuntimeEvent::default()
            },
        )
        .await
        .expect("filter start event");
        RuntimeEventSink::emit(
            &sink,
            &context,
            RuntimeEvent {
                event_type: EventKind::NodeFinished,
                ..RuntimeEvent::default()
            },
        )
        .await
        .expect("export finished event");

        // Assert
        let encoded = receiver.try_recv().expect("finished event record");
        assert_eq!(encoded["body"]["stringValue"], "node_finished");
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn gzip_otlp_requests_reach_a_collector_as_compressed_json() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local collector");
        let address = listener.local_addr().expect("collector address");
        let collector = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept OTLP request");
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            let (header_end, content_length) = loop {
                let read = socket.read(&mut chunk).await.expect("read OTLP request");
                assert_ne!(read, 0, "collector received a closed request");
                request.extend_from_slice(&chunk[..read]);
                if let Some(header_end) = request.windows(4).position(|value| value == b"\r\n\r\n")
                {
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            line.strip_prefix("content-length: ")
                                .or_else(|| line.strip_prefix("Content-Length: "))
                        })
                        .and_then(|value| value.parse::<usize>().ok())
                        .expect("request content length");
                    if request.len() >= header_end + 4 + content_length {
                        break (header_end, content_length);
                    }
                }
            };
            let headers = String::from_utf8_lossy(&request[..header_end]).to_ascii_lowercase();
            assert!(headers.contains("content-encoding: gzip"));
            let compressed = &request[header_end + 4..header_end + 4 + content_length];
            let mut decoder = GzDecoder::new(compressed);
            let mut decoded = Vec::new();
            decoder
                .read_to_end(&mut decoded)
                .expect("decompress request body");
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .expect("respond to OTLP request");
            decoded
        });
        tls::initialize_tls_provider().expect("install the TLS provider");
        let client = Client::new();
        let endpoint = Url::parse(&format!("http://{address}/v1/logs")).expect("collector URL");
        let headers = HeaderMap::new();
        let body = json!({"resourceLogs": []});

        // Act
        let delivered = OtlpWorker::post_with_retry(
            &client,
            endpoint,
            &headers,
            &body,
            true,
            RetryPolicy {
                attempts: 1,
                initial_delay: Duration::ZERO,
            },
        )
        .await;
        let decoded = collector.await.expect("collector task");

        // Assert
        assert!(delivered);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&decoded).expect("decoded OTLP JSON"),
            body
        );
    }

    #[test]
    fn log_sink_maps_severity_body_trace_and_redacted_fields() {
        // Arrange
        let fields = [
            ("api_key".into(), json!("sentinel-secret")),
            ("operation".into(), json!("charge")),
        ]
        .into_iter()
        .collect();
        let record = LogRecord {
            level: LogLevel::Warn,
            message: "workflow completed".into(),
            fields,
            execution: ExecutionRef::new("execution-secret", "run-secret")
                .expect("static execution reference is valid"),
            node_id: Some("node-secret".into()),
            invocation_id: Some("invocation-secret".into()),
            attempt: 2,
            trace_id: "00112233445566778899aabbccddeeff".into(),
            occurred_at: Utc::now(),
            emitted_during_replay: true,
        };

        // Act
        let encoded = OtlpEncoder::log_record(&record);
        let serialized = encoded.to_string();

        // Assert
        assert_eq!(encoded["severityNumber"], 13);
        assert_eq!(encoded["body"]["stringValue"], "workflow completed");
        assert_eq!(encoded["traceId"], "00112233445566778899aabbccddeeff");
        assert!(serialized.contains("[REDACTED]"));
        assert!(!serialized.contains("sentinel-secret"));
        assert!(!serialized.contains("execution-secret"));
        assert!(!serialized.contains("node-secret"));
        assert!(!serialized.contains("invocation-secret"));
    }

    #[tokio::test]
    async fn full_queue_drops_the_newest_and_counts_queue_full() {
        // Arrange
        let recorder = OtlpMetricsRecorder::new();
        let (sender, mut receiver) = mpsc::channel(1);
        let queue = OtlpQueue {
            sender,
            signal: OtlpSignal::Traces,
        };

        // Act
        with_local_recorder(&recorder, || {
            queue.send(json!({"span": "first"}));
            queue.send(json!({"span": "newest"}));
        });
        let first = receiver.try_recv().expect("first record stays queued");
        let dropped = recorder
            .snapshot()
            .into_iter()
            .find(|point| {
                point.name == "flektor_telemetry_dropped_total"
                    && point
                        .labels
                        .contains(&("reason".into(), "queue_full".into()))
            })
            .expect("queue drop counter");

        // Assert
        assert_eq!(first, json!({"span": "first"}));
        assert!(matches!(dropped.value, MetricValueSnapshot::Counter(1)));
    }

    #[test]
    fn retry_policy_uses_bounded_exponential_backoff_for_three_attempts() {
        // Arrange
        let retry = RetryPolicy::default();

        // Act
        let delays = [retry.delay_after_failure(0), retry.delay_after_failure(1)];

        // Assert
        assert_eq!(retry.attempts, 3);
        assert_eq!(
            delays,
            [Duration::from_millis(50), Duration::from_millis(100)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn http_errors_retry_three_times_then_drop() {
        // Arrange
        let attempts = Arc::new(AtomicUsize::new(0));
        let request_attempts = Arc::clone(&attempts);

        // Act
        let delivered = OtlpWorker::retry(
            RetryPolicy {
                attempts: 3,
                initial_delay: Duration::ZERO,
            },
            || {
                let request_attempts = Arc::clone(&request_attempts);
                async move {
                    request_attempts.fetch_add(1, Ordering::Relaxed);
                    false
                }
            },
        )
        .await;

        // Assert
        assert!(!delivered);
        assert_eq!(attempts.load(Ordering::Relaxed), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_flushes_queued_records_within_the_deadline() {
        // Arrange
        let sinks = TelemetryProfile::otlp(OtlpOptions::new("http://127.0.0.1:4318"))
            .expect("valid local collector URL");

        // Act
        let completed = timeout(Duration::from_secs(1), sinks.shutdown()).await;

        // Assert
        assert!(completed.is_ok());
    }
}

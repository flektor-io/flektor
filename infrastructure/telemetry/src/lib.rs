//! Optional telemetry sinks for JSON output and OTLP/HTTP JSON collection.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
#[cfg(any(test, feature = "telemetry-otlp", feature = "telemetry-stdout"))]
use serde_json::Value;

use flektor_contracts::domain::error::CoreError;
#[cfg(any(test, feature = "telemetry-otlp", feature = "telemetry-stdout"))]
use flektor_contracts::domain::workflow::EventKind;
#[cfg(any(test, feature = "telemetry-otlp", feature = "telemetry-stdout"))]
use flektor_contracts::ports::RuntimeEvent;
use flektor_contracts::ports::{
    LogSink, MetricsSink, ResourceLifecycle, RuntimeEventSink, TelemetrySpanSink,
};

#[cfg(any(test, feature = "telemetry-otlp", feature = "telemetry-stdout"))]
mod event_export;
#[cfg(feature = "telemetry-otlp")]
mod metrics;
#[cfg(feature = "telemetry-otlp")]
mod otlp;
#[cfg(feature = "telemetry-stdout")]
mod stdout;

#[cfg(feature = "telemetry-otlp")]
pub use metrics::{OtlpMetricsRecorder, OtlpRecorderError, ViewRecorder};
#[cfg(feature = "telemetry-otlp")]
pub use otlp::{OtlpOptions, SecretString};
#[cfg(feature = "telemetry-stdout")]
pub use stdout::StdoutJsonSinks;

/// Selects which runtime events an optional telemetry exporter writes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ExportProfile {
    /// Writes every runtime event, preserving the current behavior.
    #[default]
    Full,
    /// Drops node-ready, retry, and wait-detail events after their facts are carried by completion.
    Lifecycle,
    /// Writes non-node-lifecycle events and a terminal node summary when runtime summary events are enabled.
    Summary,
}

impl ExportProfile {
    #[cfg(any(test, feature = "telemetry-otlp", feature = "telemetry-stdout"))]
    pub(crate) fn includes_event(self, event: &RuntimeEvent) -> bool {
        match self {
            Self::Full => true,
            Self::Lifecycle => !matches!(
                event.event_type,
                EventKind::NodeStarted | EventKind::NodeRetrying | EventKind::NodeWaiting
            ),
            Self::Summary => {
                // Hook and continuation outcomes are not represented by ordinary nodes in the
                // terminal view. Keep their completion records.
                let separate_completion = event.event_type == EventKind::NodeFinished
                    && (event.attributes.contains_key("hook")
                        || event.attributes.get("status").and_then(Value::as_str)
                            == Some("continued_as_new"));
                separate_completion
                    || !matches!(
                        event.event_type,
                        EventKind::NodeStarted
                            | EventKind::NodeRetrying
                            | EventKind::NodeWaiting
                            | EventKind::NodeFinished
                            | EventKind::NodeSkipped
                    )
            }
        }
    }

    #[cfg(any(feature = "telemetry-otlp", feature = "telemetry-stdout"))]
    pub(crate) fn project_event(self, mut event: RuntimeEvent) -> RuntimeEvent {
        if self == Self::Summary
            && event.event_type == EventKind::WaitWoken
            && event.attributes.contains_key("attempt_history")
        {
            for key in [
                "status",
                "attempts",
                "attempt_history",
                "ready_at",
                "finished_at",
            ] {
                event.attributes.remove(key);
            }
        }
        event
    }
}

/// Default upper bound for one exported runtime event record.
pub const DEFAULT_EVENT_RECORD_BYTES: usize = 64 * 1024;
/// Smallest supported event record bound, which leaves room for the OTLP/JSON envelope.
pub const MIN_EVENT_RECORD_BYTES: usize = 512;
/// Largest supported event record bound.
pub const MAX_EVENT_RECORD_BYTES: usize = 1024 * 1024;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
/// Describes configuration failures when creating a telemetry exporter.
pub enum TelemetryExportError {
    #[error("telemetry endpoint must use http or https without embedded credentials")]
    InvalidEndpoint,
    #[error("telemetry headers contain an invalid name or value")]
    InvalidHeaders,
    #[error("telemetry export limits must be positive")]
    InvalidLimits,
    #[error("telemetry HTTP client could not be initialized")]
    ClientInitialization,
    #[error("OTLP export requires an active Tokio runtime")]
    RuntimeUnavailable,
}

#[derive(Clone, Copy, Debug, Default)]
/// Creates one of Flektor's optional telemetry sink profiles.
pub struct TelemetryProfile;

impl TelemetryProfile {
    #[cfg(feature = "telemetry-stdout")]
    #[must_use]
    /// Creates newline-delimited JSON sinks backed by standard output.
    pub fn stdout_json() -> TelemetrySinks {
        stdout::StdoutJsonSinks::new().into_sinks()
    }

    #[cfg(feature = "telemetry-stdout")]
    /// Creates newline-delimited JSON sinks with an event export profile.
    pub fn stdout_json_with_profile(profile: ExportProfile) -> TelemetrySinks {
        stdout::StdoutJsonSinks::new()
            .with_profile(profile)
            .into_sinks()
    }

    #[cfg(feature = "telemetry-stdout")]
    /// Creates newline-delimited JSON sinks with a profile and encoded event-record limit.
    pub fn stdout_json_with_options(
        profile: ExportProfile,
        max_event_record_bytes: usize,
    ) -> Result<TelemetrySinks, TelemetryExportError> {
        let sinks = stdout::StdoutJsonSinks::new()
            .with_profile(profile)
            .with_max_event_record_bytes(max_event_record_bytes)?;
        Ok(sinks.into_sinks())
    }

    #[cfg(feature = "telemetry-otlp")]
    /// Creates bounded OTLP/HTTP JSON sinks using the supplied endpoint and headers.
    pub fn otlp(options: OtlpOptions) -> Result<TelemetrySinks, TelemetryExportError> {
        otlp::OtlpExporter::start(options)
    }
}

#[derive(Clone, Default)]
/// Holds the telemetry ports and shutdown lifecycle for one Host composition.
pub struct TelemetrySinks {
    logs: Option<Arc<dyn LogSink>>,
    events: Option<Arc<dyn RuntimeEventSink>>,
    spans: Option<Arc<dyn TelemetrySpanSink>>,
    metrics: Option<Arc<dyn MetricsSink>>,
    #[cfg(feature = "telemetry-otlp")]
    shutdown: Option<Arc<otlp::OtlpShutdown>>,
    #[cfg(feature = "telemetry-otlp")]
    recorder: Option<OtlpMetricsRecorder>,
}

impl TelemetrySinks {
    /// Creates a bundle from caller-provided telemetry ports.
    #[must_use]
    pub fn new(
        logs: Option<Arc<dyn LogSink>>,
        events: Option<Arc<dyn RuntimeEventSink>>,
        spans: Option<Arc<dyn TelemetrySpanSink>>,
        metrics: Option<Arc<dyn MetricsSink>>,
    ) -> Self {
        Self {
            logs,
            events,
            spans,
            metrics,
            #[cfg(feature = "telemetry-otlp")]
            shutdown: None,
            #[cfg(feature = "telemetry-otlp")]
            recorder: None,
        }
    }

    #[cfg(feature = "telemetry-otlp")]
    pub(crate) fn with_shutdown(mut self, shutdown: Arc<otlp::OtlpShutdown>) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    #[cfg(feature = "telemetry-otlp")]
    pub(crate) fn with_metrics_recorder(mut self, recorder: OtlpMetricsRecorder) -> Self {
        self.recorder = Some(recorder);
        self
    }

    /// Returns the configured log sink.
    pub fn logs(&self) -> Option<Arc<dyn LogSink>> {
        self.logs.clone()
    }

    /// Returns the configured runtime event sink.
    pub fn events(&self) -> Option<Arc<dyn RuntimeEventSink>> {
        self.events.clone()
    }

    /// Returns the configured span sink.
    pub fn spans(&self) -> Option<Arc<dyn TelemetrySpanSink>> {
        self.spans.clone()
    }

    /// Returns the configured metric sink.
    pub fn metrics(&self) -> Option<Arc<dyn MetricsSink>> {
        self.metrics.clone()
    }

    #[cfg(feature = "telemetry-otlp")]
    /// Returns a clone of the OTLP metrics recorder, when the profile provides one.
    pub fn recorder(&self) -> Option<OtlpMetricsRecorder> {
        self.recorder.clone()
    }

    /// Stops background exporters and waits up to five seconds for queued records.
    pub async fn shutdown(&self) {
        #[cfg(feature = "telemetry-otlp")]
        if let Some(shutdown) = &self.shutdown {
            shutdown.shutdown(Duration::from_secs(5)).await;
        }
    }

    async fn shutdown_with_deadline(&self, deadline: Duration) {
        #[cfg(feature = "telemetry-otlp")]
        if let Some(shutdown) = &self.shutdown {
            shutdown.shutdown(deadline).await;
        }
        #[cfg(not(feature = "telemetry-otlp"))]
        let _ = deadline;
    }
}

#[async_trait]
impl ResourceLifecycle for TelemetrySinks {
    fn name(&self) -> &str {
        "telemetry-export"
    }

    fn quiesce(&self) {}

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.shutdown_with_deadline(deadline).await;
        Ok(())
    }
}

#[cfg(any(test, feature = "telemetry-otlp", feature = "telemetry-stdout"))]
pub(crate) struct RedactedJson;

#[cfg(any(test, feature = "telemetry-otlp", feature = "telemetry-stdout"))]
impl RedactedJson {
    pub(crate) fn from_value(value: &Value) -> Value {
        match value {
            Value::Object(fields) => {
                let mut redacted = serde_json::Map::with_capacity(fields.len());
                for (name, value) in fields {
                    if Self::is_sensitive(name) {
                        redacted.insert(name.clone(), Value::String("[REDACTED]".into()));
                    } else {
                        redacted.insert(name.clone(), Self::from_value(value));
                    }
                }
                Value::Object(redacted)
            }
            Value::Array(values) => Value::Array(values.iter().map(Self::from_value).collect()),
            _ => value.clone(),
        }
    }

    fn is_sensitive(name: &str) -> bool {
        let mut normalized = String::with_capacity(name.len());
        normalized.extend(
            name.chars()
                .filter(|character| character.is_ascii_alphanumeric())
                .map(|character| character.to_ascii_lowercase()),
        );
        [
            "authorization",
            "accesstoken",
            "refreshtoken",
            "idtoken",
            "token",
            "apikey",
            "secret",
            "password",
            "credential",
            "privatekey",
        ]
        .iter()
        .any(|sensitive| normalized == *sensitive || normalized.ends_with(sensitive))
    }
}

impl fmt::Debug for TelemetrySinks {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TelemetrySinks")
            .field("logs", &self.logs.is_some())
            .field("events", &self.events.is_some())
            .field("spans", &self.spans.is_some())
            .field("metrics", &self.metrics.is_some())
            .field(
                "recorder",
                &(cfg!(feature = "telemetry-otlp") && self.recorder_present()),
            )
            .finish()
    }
}

impl TelemetrySinks {
    fn recorder_present(&self) -> bool {
        #[cfg(feature = "telemetry-otlp")]
        {
            self.recorder.is_some()
        }
        #[cfg(not(feature = "telemetry-otlp"))]
        {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ExportProfile, RedactedJson, TelemetrySinks};
    use flektor_contracts::domain::workflow::EventKind;
    use flektor_contracts::ports::ResourceLifecycle;
    use flektor_contracts::ports::RuntimeEvent;
    use serde_json::json;
    use std::time::Duration;

    #[tokio::test]
    async fn empty_sinks_expose_no_ports_and_complete_shutdown() {
        // Arrange
        let sinks = TelemetrySinks::new(None, None, None, None);

        // Act
        sinks.shutdown().await;
        let lifecycle_result = ResourceLifecycle::shutdown(&sinks, Duration::from_millis(1)).await;

        // Assert
        assert!(sinks.logs().is_none());
        assert!(sinks.events().is_none());
        assert!(sinks.spans().is_none());
        assert!(sinks.metrics().is_none());
        #[cfg(feature = "telemetry-otlp")]
        assert!(sinks.recorder().is_none());
        assert_eq!(
            format!("{sinks:?}"),
            "TelemetrySinks { logs: false, events: false, spans: false, metrics: false, recorder: false }"
        );

        assert_eq!(ResourceLifecycle::name(&sinks), "telemetry-export");
        ResourceLifecycle::quiesce(&sinks);
        lifecycle_result.expect("empty sink lifecycle should shut down");
    }

    #[test]
    fn redaction_recurses_through_arrays_and_nested_objects() {
        // Arrange
        let value = json!([
            {"access_token": "secret", "nested": [{"private-key": "hidden"}]},
            {"message": "visible"}
        ]);

        // Act
        let redacted = RedactedJson::from_value(&value);

        // Assert
        assert_eq!(
            redacted,
            json!([
                {"access_token": "[REDACTED]", "nested": [{"private-key": "[REDACTED]"}]},
                {"message": "visible"}
            ])
        );
    }

    #[test]
    fn event_profiles_only_drop_the_named_lifecycle_records() {
        // Arrange
        let omitted = [
            EventKind::NodeStarted,
            EventKind::NodeRetrying,
            EventKind::NodeWaiting,
        ];
        let retained = [
            EventKind::WorkflowStarted,
            EventKind::NodeFinished,
            EventKind::ExecutionSuspended,
            EventKind::WaitWoken,
            EventKind::WaitTimedOut,
            EventKind::ErrorRaised,
            EventKind::WorkflowFinished,
            EventKind::ExecutionTerminated,
            EventKind::ExecutionCancelled,
        ];

        // Act and assert
        for event_type in omitted {
            let event = RuntimeEvent {
                event_type,
                ..RuntimeEvent::default()
            };
            assert!(!ExportProfile::Lifecycle.includes_event(&event));
        }
        for event_type in retained {
            let event = RuntimeEvent {
                event_type,
                ..RuntimeEvent::default()
            };
            assert!(ExportProfile::Lifecycle.includes_event(&event));
        }
        assert!(ExportProfile::Summary.includes_event(&RuntimeEvent {
            event_type: EventKind::WorkflowStarted,
            ..RuntimeEvent::default()
        }));
        assert!(!ExportProfile::Summary.includes_event(&RuntimeEvent {
            event_type: EventKind::NodeFinished,
            ..RuntimeEvent::default()
        }));
        assert!(!ExportProfile::Summary.includes_event(&RuntimeEvent {
            event_type: EventKind::NodeSkipped,
            ..RuntimeEvent::default()
        }));
        for attributes in [
            json!({"hook": "before", "status": "succeeded"}),
            json!({"status": "continued_as_new"}),
        ] {
            assert!(ExportProfile::Summary.includes_event(&RuntimeEvent {
                event_type: EventKind::NodeFinished,
                attributes: attributes.as_object().unwrap().clone(),
                ..RuntimeEvent::default()
            }));
        }
        assert!(ExportProfile::Summary.includes_event(&RuntimeEvent {
            event_type: EventKind::WorkflowPaused,
            ..RuntimeEvent::default()
        }));
        assert!(ExportProfile::Full.includes_event(&RuntimeEvent {
            event_type: EventKind::NodeStarted,
            ..RuntimeEvent::default()
        }));
    }
}

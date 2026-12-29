use std::io::{Write, stdout};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use serde_json::{Value, json};

use super::{
    DEFAULT_EVENT_RECORD_BYTES, ExportProfile, MAX_EVENT_RECORD_BYTES, MIN_EVENT_RECORD_BYTES,
    RedactedJson, TelemetryExportError, TelemetrySinks, event_export::encoded_event_parts,
};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{
    LogRecord, LogSink, MetricRecord, MetricsSink, RuntimeEvent, RuntimeEventSink,
    TelemetrySpanSink,
};
use flektor_contracts::telemetry::TelemetrySpan;
use flektor_contracts::telemetry::{DropReason, SinkKind, TelemetryDrops, WorkflowLabelGuard};

#[derive(Clone)]
/// Writes one redacted JSON line for each received telemetry signal.
pub struct StdoutJsonSinks {
    writer: Arc<Mutex<Box<dyn Write + Send>>>,
    profile: ExportProfile,
    max_event_record_bytes: usize,
}

impl Default for StdoutJsonSinks {
    fn default() -> Self {
        Self::new()
    }
}

impl StdoutJsonSinks {
    /// Creates sinks that write to standard output.
    #[must_use]
    pub fn new() -> Self {
        Self::with_writer(stdout())
    }

    /// Creates sinks around a writer shared safely by concurrent emissions.
    #[must_use]
    pub fn with_writer<W>(writer: W) -> Self
    where
        W: Write + Send + 'static,
    {
        Self {
            writer: Arc::new(Mutex::new(Box::new(writer))),
            profile: ExportProfile::Full,
            max_event_record_bytes: DEFAULT_EVENT_RECORD_BYTES,
        }
    }

    /// Selects the runtime events written by this sink.
    #[must_use]
    pub fn with_profile(mut self, profile: ExportProfile) -> Self {
        self.profile = profile;
        self
    }

    /// Sets the encoded event-record limit used for numbered continuation records.
    pub fn with_max_event_record_bytes(
        mut self,
        max_event_record_bytes: usize,
    ) -> Result<Self, TelemetryExportError> {
        if !(MIN_EVENT_RECORD_BYTES..=MAX_EVENT_RECORD_BYTES).contains(&max_event_record_bytes) {
            return Err(TelemetryExportError::InvalidLimits);
        }
        self.max_event_record_bytes = max_event_record_bytes;
        Ok(self)
    }

    fn write(&self, sink: SinkKind, signal: &'static str, data: &Value) {
        self.write_value(sink, &json!({ "signal": signal, "data": data }));
    }

    fn write_value(&self, sink: SinkKind, value: &Value) {
        let mut line = Vec::with_capacity(512);
        if serde_json::to_writer(&mut line, value).is_err() {
            TelemetryDrops::record(sink, DropReason::Error);
            return;
        }
        line.push(b'\n');
        let result = self
            .writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write_all(&line);
        if result.is_err() {
            TelemetryDrops::record(sink, DropReason::Error);
        }
    }

    pub(crate) fn into_sinks(self) -> TelemetrySinks {
        let shared = Arc::new(self);
        TelemetrySinks::new(
            Some(shared.clone()),
            Some(shared.clone()),
            Some(shared.clone()),
            Some(shared),
        )
    }
}

struct StdoutJsonEncoder;

impl StdoutJsonEncoder {
    fn span(span: &TelemetrySpan) -> Value {
        RedactedJson::from_value(&serde_json::to_value(span).unwrap_or(Value::Null))
    }

    fn metric(record: &MetricRecord) -> Value {
        let workflow_id = record
            .workflow_id
            .as_deref()
            .map(|label| WorkflowLabelGuard::global().label(label).into_owned());
        json!({
            "name": record.name,
            "value": record.value,
            "unit": record.unit,
            "workflowId": workflow_id,
            "replay": record.replay,
            "errorKind": record.error_kind,
            "durationMs": record.duration_ms,
        })
    }

    fn log(record: &LogRecord) -> Value {
        let fields = RedactedJson::from_value(&Value::Object(record.fields.clone()));
        json!({
            "level": record.level,
            "message": record.message,
            "fields": fields,
            "traceId": record.trace_id,
            "attempt": record.attempt,
            "emittedDuringReplay": record.emitted_during_replay,
        })
    }

    fn event(event: &RuntimeEvent, attributes: &serde_json::Map<String, Value>) -> Value {
        let attributes = RedactedJson::from_value(&Value::Object(attributes.clone()));
        json!({
            "eventType": event.event_type.as_str(),
            "eventSchemaVersion": event.event_schema_version,
            "occurredAt": event.occurred_at,
            "traceId": event.trace_id,
            "spanId": event.span_id,
            "attributes": attributes,
        })
    }
}

#[async_trait]
impl TelemetrySpanSink for StdoutJsonSinks {
    async fn emit(&self, span: TelemetrySpan) -> Result<(), CoreError> {
        self.write(SinkKind::Spans, "span", &StdoutJsonEncoder::span(&span));
        Ok(())
    }
}

#[async_trait]
impl MetricsSink for StdoutJsonSinks {
    async fn emit(&self, _context: &NodeContext, record: MetricRecord) -> Result<(), CoreError> {
        self.write(
            SinkKind::Metrics,
            "metric",
            &StdoutJsonEncoder::metric(&record),
        );
        Ok(())
    }
}

#[async_trait]
impl LogSink for StdoutJsonSinks {
    async fn emit(&self, _context: &NodeContext, record: LogRecord) -> Result<(), CoreError> {
        self.write(SinkKind::Logs, "log", &StdoutJsonEncoder::log(&record));
        Ok(())
    }
}

#[async_trait]
impl RuntimeEventSink for StdoutJsonSinks {
    async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        if self.profile.includes_event(&event) {
            let event = self.profile.project_event(event);
            for record in
                encoded_event_parts(&event, self.max_event_record_bytes, |event, attrs| {
                    json!({
                        "signal": "event",
                        "data": StdoutJsonEncoder::event(event, attrs),
                    })
                })
            {
                self.write_value(SinkKind::Events, &record);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::str::from_utf8;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use chrono::Utc;
    use serde_json::{Map, Value, json};

    use super::StdoutJsonSinks;
    use crate::ExportProfile;
    use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
    use flektor_contracts::domain::workflow::EventKind;
    use flektor_contracts::ports::TelemetrySpanSink;
    use flektor_contracts::ports::{
        LogLevel, LogRecord, LogSink, MetricRecord, MetricsSink, RuntimeEvent, RuntimeEventSink,
    };
    use flektor_contracts::telemetry::TelemetrySpan;
    use flektor_contracts::telemetry::{SinkKind, SpanKind, SpanRelation};

    #[derive(Clone)]
    struct SharedWriter(Arc<Mutex<Vec<u8>>>);

    impl io::Write for SharedWriter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buffer);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct FailingWriter(Arc<AtomicBool>);

    impl io::Write for FailingWriter {
        fn write(&mut self, _buffer: &[u8]) -> io::Result<usize> {
            self.0.store(true, Ordering::Release);
            Err(io::Error::other("writer unavailable"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn stdout_records_failed_writes_without_panicking() {
        // Arrange
        let attempted = Arc::new(AtomicBool::new(false));
        let sink = StdoutJsonSinks::with_writer(FailingWriter(Arc::clone(&attempted)));

        // Act
        sink.write(SinkKind::Logs, "log", &json!({"message": "unavailable"}));

        // Assert
        assert!(attempted.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn stdout_sinks_write_one_json_line_per_event_under_concurrency() {
        // Arrange
        let output = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::new(StdoutJsonSinks::with_writer(SharedWriter(Arc::clone(
            &output,
        ))));
        let tasks = (0..24)
            .map(|index| {
                let sink = Arc::clone(&sink);
                tokio::spawn(async move {
                    TelemetrySpanSink::emit(
                        sink.as_ref(),
                        TelemetrySpan {
                            kind: SpanKind::Execution,
                            name: format!("span-{index}"),
                            trace_id: format!("{index:032x}"),
                            span_id: format!("{index:016x}"),
                            parent: None,
                            links: Vec::new(),
                            relation: SpanRelation::Parent,
                            attributes: Default::default(),
                        },
                    )
                    .await
                })
            })
            .collect::<Vec<_>>();

        // Act
        for task in tasks {
            task.await.expect("span task").expect("span write");
        }

        // Assert
        let output = output.lock().unwrap();
        let lines = from_utf8(&output)
            .expect("UTF-8 output")
            .lines()
            .collect::<Vec<_>>();
        assert_eq!(lines.len(), 24);
        assert!(
            lines
                .iter()
                .all(|line| serde_json::from_str::<serde_json::Value>(line).is_ok())
        );
    }

    #[tokio::test]
    async fn stdout_span_redacts_secret_attributes() {
        // Arrange
        let output = Arc::new(Mutex::new(Vec::new()));
        let sink = StdoutJsonSinks::with_writer(SharedWriter(Arc::clone(&output)));
        let span = TelemetrySpan {
            kind: SpanKind::Execution,
            name: "execution".into(),
            trace_id: "00112233445566778899aabbccddeeff".into(),
            span_id: "0011223344556677".into(),
            parent: None,
            links: Vec::new(),
            relation: SpanRelation::Parent,
            attributes: [("api_key".into(), "sentinel-secret".into())].into(),
        };

        // Act
        TelemetrySpanSink::emit(&sink, span)
            .await
            .expect("span write");

        // Assert
        let output = String::from_utf8(output.lock().unwrap().clone()).expect("UTF-8 output");
        assert!(output.contains("[REDACTED]"));
        assert!(!output.contains("sentinel-secret"));
    }

    #[tokio::test]
    async fn stdout_writes_each_signal_and_omits_execution_identifiers() {
        // Arrange
        let output = Arc::new(Mutex::new(Vec::new()));
        let sink = StdoutJsonSinks::with_writer(SharedWriter(Arc::clone(&output)));
        let context = NodeContext::new();
        let metric = MetricRecord {
            name: "workflow.completed".into(),
            value: 1.0,
            workflow_id: Some("orders".into()),
            execution_id: Some("execution-sentinel".into()),
            node_id: Some("node-sentinel".into()),
            invocation_id: Some("invocation-sentinel".into()),
            ..Default::default()
        };
        let log = LogRecord {
            level: LogLevel::Info,
            message: "completed".into(),
            fields: Map::from_iter([("api_key".into(), json!("secret-sentinel"))]),
            execution: ExecutionRef::new("execution-sentinel", "run-1").expect("execution ref"),
            node_id: Some("node-sentinel".into()),
            invocation_id: Some("invocation-sentinel".into()),
            attempt: 1,
            trace_id: "00112233445566778899aabbccddeeff".into(),
            occurred_at: Utc::now(),
            emitted_during_replay: false,
        };
        let event = RuntimeEvent {
            event_id: "event-sentinel".into(),
            execution: ExecutionRef::new("execution-sentinel", "run-1").expect("execution ref"),
            attributes: Map::from_iter([("password".into(), json!("secret-sentinel"))]),
            ..Default::default()
        };

        // Act
        TelemetrySpanSink::emit(
            &sink,
            TelemetrySpan {
                kind: SpanKind::Execution,
                name: "execution".into(),
                trace_id: "00112233445566778899aabbccddeeff".into(),
                span_id: "0011223344556677".into(),
                parent: None,
                links: Vec::new(),
                relation: SpanRelation::Parent,
                attributes: Default::default(),
            },
        )
        .await
        .expect("span write");
        MetricsSink::emit(&sink, &context, metric)
            .await
            .expect("metric write");
        LogSink::emit(&sink, &context, log)
            .await
            .expect("log write");
        RuntimeEventSink::emit(&sink, &context, event)
            .await
            .expect("event write");

        // Assert
        let output = String::from_utf8(output.lock().unwrap().clone()).expect("UTF-8 output");
        let lines = output.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 4);
        for signal in ["span", "metric", "log", "event"] {
            assert!(lines.iter().any(|line| {
                serde_json::from_str::<Value>(line).is_ok_and(|record| record["signal"] == signal)
            }));
        }
        assert!(output.contains("[REDACTED]"));
        assert!(!output.contains("secret-sentinel"));
        assert!(!output.contains("execution-sentinel"));
        assert!(!output.contains("node-sentinel"));
        assert!(!output.contains("invocation-sentinel"));
        assert!(!output.contains("event-sentinel"));
    }

    #[tokio::test]
    async fn lifecycle_profile_drops_only_named_events_and_bounds_fragments() {
        // Arrange
        let output = Arc::new(Mutex::new(Vec::new()));
        let sink = StdoutJsonSinks::with_writer(SharedWriter(Arc::clone(&output)))
            .with_profile(ExportProfile::Lifecycle)
            .with_max_event_record_bytes(512)
            .expect("valid event record limit");
        let context = NodeContext::new();
        let omitted = RuntimeEvent {
            event_type: EventKind::NodeStarted,
            ..RuntimeEvent::default()
        };
        let retained = RuntimeEvent {
            event_type: EventKind::NodeFinished,
            attributes: Map::from_iter([("detail".into(), json!("é".repeat(2_000)))]),
            ..RuntimeEvent::default()
        };

        // Act
        RuntimeEventSink::emit(&sink, &context, omitted)
            .await
            .expect("filtered event");
        RuntimeEventSink::emit(&sink, &context, retained)
            .await
            .expect("retained event");

        // Assert
        let output = output.lock().unwrap();
        let lines = from_utf8(&output)
            .expect("UTF-8 output")
            .lines()
            .collect::<Vec<_>>();
        assert!(lines.len() > 1);
        assert!(lines.iter().all(|line| line.len() <= 512));
        assert!(lines.iter().all(|line| line.contains("node_finished")));
        assert!(lines.iter().all(|line| line.contains("record_part_count")));
    }
}

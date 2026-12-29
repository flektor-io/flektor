//! Sends one span, metric, and log to a real OpenTelemetry Collector.

#![cfg(feature = "telemetry-otlp")]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::process::{Command, Output};
use std::time::{Duration, Instant};

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::ports::{LogLevel, LogRecord, MetricRecord};
use flektor_contracts::telemetry::{SpanKind, SpanRelation, TelemetrySpan};
use flektor_infrastructure_telemetry::{OtlpOptions, TelemetryProfile};
use tokio::time::sleep;

const COLLECTOR_IMAGE: &str = "otel/opentelemetry-collector-contrib:0.120.0";
const COLLECTOR_CONFIG: &str = include_str!("fixtures/otlp-collector.yaml");
const TRACE_ID: &str = "00112233445566778899aabbccddeeff";

/// A collector container that is removed when the test ends.
struct Collector {
    id: String,
}

impl Collector {
    fn start() -> Self {
        let output = Self::docker(&[
            "run",
            "--detach",
            "--publish",
            "127.0.0.1::4318",
            "--env",
            &format!("OTEL_CONFIG={COLLECTOR_CONFIG}"),
            COLLECTOR_IMAGE,
            "--config=env:OTEL_CONFIG",
        ]);
        assert!(
            output.status.success(),
            "start the collector: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Self {
            id: String::from_utf8_lossy(&output.stdout).trim().to_owned(),
        }
    }

    fn endpoint(&self) -> String {
        let output = Self::docker(&["port", &self.id, "4318/tcp"]);
        let address = String::from_utf8_lossy(&output.stdout);
        let address = address.lines().next().expect("published collector port");
        format!("http://{address}")
    }

    /// Returns everything that the collector printed, on either stream.
    fn logs(&self) -> String {
        let output = Self::docker(&["logs", &self.id]);
        [output.stdout, output.stderr]
            .iter()
            .map(|stream| String::from_utf8_lossy(stream))
            .collect()
    }

    async fn wait_for(&self, text: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !self.logs().contains(text) {
            assert!(
                Instant::now() < deadline,
                "the collector did not print {text:?}: {}",
                self.logs()
            );
            sleep(Duration::from_millis(200)).await;
        }
    }

    fn docker(arguments: &[&str]) -> Output {
        Command::new("docker")
            .args(arguments)
            .output()
            .expect("run docker")
    }
}

impl Drop for Collector {
    fn drop(&mut self) {
        Self::docker(&["rm", "--force", &self.id]);
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires Docker and the pinned OpenTelemetry Collector image"]
async fn collector_accepts_every_exported_signal() {
    // Arrange
    let collector = Collector::start();
    collector.wait_for("Everything is ready").await;
    let telemetry =
        TelemetryProfile::otlp(OtlpOptions::new(collector.endpoint())).expect("OTLP exporter");
    let execution = ExecutionRef::new("collector-execution", "run").expect("execution reference");
    let context = NodeContext::new();

    // Act
    telemetry
        .spans()
        .expect("span sink")
        .emit(TelemetrySpan {
            kind: SpanKind::Execution,
            name: "collector-span".into(),
            trace_id: TRACE_ID.into(),
            span_id: "0011223344556677".into(),
            parent: None,
            links: Vec::new(),
            relation: SpanRelation::Parent,
            attributes: [("duration_ms".into(), "5".into())].into(),
        })
        .await
        .expect("emit a span");
    telemetry
        .metrics()
        .expect("metrics sink")
        .emit(
            &context,
            MetricRecord {
                name: "flektor_workflow_total".into(),
                value: 1.0,
                workflow_id: Some("collector-workflow".into()),
                ..Default::default()
            },
        )
        .await
        .expect("emit a metric");
    telemetry
        .logs()
        .expect("log sink")
        .emit(
            &context,
            LogRecord {
                level: LogLevel::Warn,
                message: "collector-log".into(),
                fields: JsonMap::new(),
                execution,
                node_id: None,
                invocation_id: None,
                attempt: 1,
                trace_id: TRACE_ID.into(),
                occurred_at: Utc::now(),
                emitted_during_replay: false,
            },
        )
        .await
        .expect("emit a log");
    telemetry.shutdown().await;

    // Assert
    collector.wait_for("collector-span").await;
    collector.wait_for("flektor_workflow_total").await;
    collector.wait_for("collector-log").await;
}

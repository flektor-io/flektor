use crate::contracts::ports::RuntimePorts;
use crate::contracts::telemetry::{GuardedSink, SinkKind};
use crate::contracts::telemetry::{Metrics, SpanKind, SpanName, TelemetrySpan};
use crate::domain::context::NodeContext;
use crate::domain::state::AttemptRecord;
use crate::domain::workflow::AttemptStatus;
use crate::telemetry::SamplingState;
use chrono::{DateTime, Utc};

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: telemetry view construction cannot fail."
)]
pub(crate) async fn emit_activity_attempt_span(
    ports: &RuntimePorts,
    sampling: &SamplingState,
    context: &NodeContext,
    node_id: &str,
    record: &AttemptRecord,
    started_at: DateTime<Utc>,
) {
    let telemetry = ports
        .telemetry()
        .expect("telemetry view construction cannot fail");
    let Some(sink) = telemetry.span_sink() else {
        return;
    };
    if !sampling.should_sample(context) {
        return;
    }

    let mut attempt_context = context.clone();
    attempt_context.execution.attempt = i64::from(record.attempt.max(0));
    let seed = format!(
        "{}:{}:{}",
        SpanName::NodeExecute.as_str(),
        context.execution.invocation_id,
        record.attempt
    );
    let duration_ms = record
        .at
        .signed_duration_since(record.started_at.unwrap_or(started_at))
        .num_milliseconds()
        .max(0)
        .to_string();
    let result = attempt_result(record.status);
    let span = TelemetrySpan::new_with_seed(SpanKind::NodeOperator, &attempt_context, &seed);
    let span = span
        .with_attribute("workflow_id", attempt_context.execution.workflow_id.clone())
        .and_then(|span| span.with_attribute("node_id", node_id.to_owned()))
        .and_then(|span| span.with_attribute("result", result))
        .and_then(|span| span.with_attribute("duration_ms", duration_ms));
    let Ok(mut span) = span else {
        Metrics::telemetry_span_failed();
        return;
    };
    span.name = SpanName::NodeExecute.as_str().into();
    span.attributes.retain(|name, _| {
        matches!(
            name.as_str(),
            "workflow_id" | "node_id" | "result" | "duration_ms"
        )
    });
    if !GuardedSink::emit(SinkKind::Spans, telemetry.sink_timeout(), sink.emit(span)).await {
        Metrics::telemetry_span_failed();
    }
}

const fn attempt_result(status: AttemptStatus) -> &'static str {
    match status {
        AttemptStatus::Succeeded => "succeeded",
        AttemptStatus::Failed => "failed",
        AttemptStatus::Retrying => "retrying",
        AttemptStatus::Suspended => "suspended",
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{RuntimePorts, TelemetrySpanSink};
    use crate::contracts::telemetry::TelemetrySpan;
    use crate::domain::context::{ExecutionId, NodeContext};
    use crate::domain::error::CoreError;
    use crate::domain::state::AttemptRecord;
    use crate::domain::workflow::AttemptStatus;
    use crate::telemetry::spans::{SamplingState, attempt_result, emit_activity_attempt_span};
    use async_trait::async_trait;
    use chrono::{Duration, Utc};
    use std::sync::{Arc, Mutex};

    struct RecordingSink(Arc<Mutex<Vec<TelemetrySpan>>>);

    #[async_trait]
    impl TelemetrySpanSink for RecordingSink {
        async fn emit(&self, span: TelemetrySpan) -> Result<(), CoreError> {
            self.0.lock().expect("span lock").push(span);
            Ok(())
        }
    }

    struct FailingSink;

    #[async_trait]
    impl TelemetrySpanSink for FailingSink {
        async fn emit(&self, _span: TelemetrySpan) -> Result<(), CoreError> {
            Err(CoreError::Message {
                message: "span sink failed".into(),
            })
        }
    }

    #[test]
    fn attempt_statuses_have_a_bounded_result_vocabulary() {
        assert_eq!(attempt_result(AttemptStatus::Succeeded), "succeeded");
        assert_eq!(attempt_result(AttemptStatus::Failed), "failed");
        assert_eq!(attempt_result(AttemptStatus::Retrying), "retrying");
        assert_eq!(attempt_result(AttemptStatus::Suspended), "suspended");
    }

    #[test]
    fn sampling_is_deterministic_and_respects_zero_and_full_rates() {
        let context = NodeContext::default();

        let sampling = SamplingState::new(true, 4_000);

        assert!(!SamplingState::new(true, 0).should_sample(&context));
        assert!(SamplingState::new(true, 10_000).should_sample(&context));
        assert_eq!(
            sampling.should_sample(&context),
            sampling.should_sample(&context)
        );
    }

    #[tokio::test]
    async fn activity_spans_have_only_bounded_attributes_and_no_execution_id() {
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let ports = RuntimePorts {
            span_sink: Some(Arc::new(RecordingSink(Arc::clone(&recorded)))),
            span_sampling_enabled: true,
            span_sampling_rate_basis_points: 10_000,
            ..RuntimePorts::default()
        };
        let mut context = NodeContext::default();
        context.execution.workflow_id = "orders".into();
        context.execution.invocation_id = "invocation-1".into();
        context.execution.execution.execution_id =
            ExecutionId::new("execution-secret").expect("execution id");
        let finished_at = Utc::now();
        let attempt = AttemptRecord {
            attempt: 2,
            status: AttemptStatus::Succeeded,
            at: finished_at,
            ..AttemptRecord::default()
        };

        emit_activity_attempt_span(
            &ports,
            &SamplingState::new(true, 10_000),
            &context,
            "charge",
            &attempt,
            finished_at - Duration::milliseconds(7),
        )
        .await;

        let spans = recorded.lock().expect("span lock");
        let span = spans.first().expect("span");
        assert_eq!(spans.len(), 1);
        assert_eq!(span.name, "node.execute");
        assert_eq!(
            span.attributes.keys().cloned().collect::<Vec<_>>(),
            vec![
                "duration_ms".to_string(),
                "node_id".to_string(),
                "result".to_string(),
                "workflow_id".to_string()
            ]
        );
        assert!(
            !span
                .attributes
                .values()
                .any(|value| value == "execution-secret")
        );
        assert_eq!(span.attributes["duration_ms"], "7");
    }

    #[tokio::test]
    async fn a_failed_span_sink_is_ignored_after_production() {
        let ports = RuntimePorts {
            span_sink: Some(Arc::new(FailingSink)),
            span_sampling_enabled: true,
            span_sampling_rate_basis_points: 10_000,
            ..RuntimePorts::default()
        };
        let context = NodeContext::default();
        let at = Utc::now();
        let attempt = AttemptRecord {
            status: AttemptStatus::Failed,
            at,
            ..AttemptRecord::default()
        };

        emit_activity_attempt_span(
            &ports,
            &SamplingState::new(true, 10_000),
            &context,
            "charge",
            &attempt,
            at,
        )
        .await;
    }

    #[tokio::test]
    async fn disabled_sampling_does_not_call_the_span_sink() {
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let ports = RuntimePorts {
            span_sink: Some(Arc::new(RecordingSink(Arc::clone(&recorded)))),
            span_sampling_enabled: false,
            span_sampling_rate_basis_points: 10_000,
            ..RuntimePorts::default()
        };
        let context = NodeContext::default();
        let at = Utc::now();
        let attempt = AttemptRecord {
            status: AttemptStatus::Succeeded,
            at,
            ..AttemptRecord::default()
        };

        emit_activity_attempt_span(
            &ports,
            &SamplingState::new(false, 10_000),
            &context,
            "charge",
            &attempt,
            at,
        )
        .await;

        assert!(recorded.lock().expect("span lock").is_empty());
    }
}

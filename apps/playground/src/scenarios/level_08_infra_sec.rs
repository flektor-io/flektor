use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::workflow::EventKind;
use flektor_contracts::ports::{
    DecisionTracePort, LogLevel, LogRecord, LogSink, MetricRecord, MetricsSink, RuntimeEvent,
    RuntimeEventSink,
};
use flektor_contracts::telemetry::DecisionTraceEvent;
use flektor_host::host::{HostBuilder, HostMode};
use flektor_runtime::internal::facts::{
    EVENT_EXECUTION_STARTED, ExecutionFactV1, Observation, SCHEMA, event_id,
};
use flektor_runtime::internal::{redact_for_api, redact_for_log, redact_for_persistence};
use futures::{FutureExt, future::BoxFuture};
use serde_json::json;

use crate::harness::{
    adapters::InMemoryObservabilitySink,
    clock::{fixed_clock, normalized_timestamp},
};
use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, failed_case, simple_scenario, successful_case};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0801-host-readiness-pass",
            ScenarioLevel::Infrastructure,
            "Host readiness pass",
            "Build the in-memory host and replace its wall clock with the private fake clock.",
            vec![case("success", ExpectedOutcome::Succeeded, readiness_pass)],
        ),
        simple_scenario(
            "scn-0802-host-diagnose-missing-ports",
            ScenarioLevel::Infrastructure,
            "Missing host ports",
            "Observe readiness diagnostics for a production-shaped host without adapters.",
            vec![case(
                "missing-store",
                ExpectedOutcome::Failed("missing_execution_store"),
                missing_ports,
            )],
        ),
        simple_scenario(
            "scn-0803-observability-sinks",
            ScenarioLevel::Infrastructure,
            "Observability sinks",
            "Capture structured log, event, metric, and decision records without timestamps in assertions.",
            vec![
                case("success", ExpectedOutcome::Succeeded, observability),
                case("facts", ExpectedOutcome::Succeeded, facts),
            ],
        ),
        simple_scenario(
            "scn-0804-data-redaction",
            ScenarioLevel::Infrastructure,
            "Data redaction",
            "Use the runtime log/API redactor and distinguish it from expression SecretMode redaction.",
            vec![case("success", ExpectedOutcome::Succeeded, redaction)],
        ),
    ]
}

fn readiness_pass() -> Future {
    async move {
        let host = HostBuilder::in_memory().clock(fixed_clock()).build()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let readiness = host.readiness().await;
        if host.clock().is_none() || readiness.mode != HostMode::InMemory {
            return Err(ScenarioError("in-memory host was not configured".into()));
        }
        Ok(successful_case(json!({"ready": readiness.ready, "mode": readiness.mode, "lifecycle": readiness.lifecycle})))
    }.boxed()
}

fn missing_ports() -> Future {
    async move {
        let host = HostBuilder::new()
            .build()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let readiness = host.readiness().await;
        let missing_store = readiness
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code.as_str() == "missing_execution_store");
        if !missing_store {
            return Err(ScenarioError(
                "HostBuilder::new did not report the missing store".into(),
            ));
        }
        Ok(failed_case(
            "missing_execution_store",
            "execution store is not configured",
        ))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn observability() -> Future {
    async move {
        let sink = InMemoryObservabilitySink::default();
        let context = NodeContext::default();
        let execution = ExecutionRef::new("exec-1", "run-0")
            .map_err(|error| ScenarioError(error.to_string()))?;
        let now = normalized_timestamp();
        LogSink::emit(
            &sink,
            &context,
            LogRecord {
                level: LogLevel::Info,
                message: "started".into(),
                fields: Default::default(),
                execution: execution.clone(),
                node_id: None,
                invocation_id: None,
                attempt: 1,
                trace_id: "trace-1".into(),
                occurred_at: now,
                emitted_during_replay: false,
            },
        )
        .await
        .map_err(|error| ScenarioError(error.to_string()))?;
        RuntimeEventSink::emit(
            &sink,
            &context,
            RuntimeEvent {
                event_id: "event-1".into(),
                event_type: EventKind::NodeFinished,
                execution,
                occurred_at: now,
                ..RuntimeEvent::default()
            },
        )
        .await
        .map_err(|error| ScenarioError(error.to_string()))?;
        MetricsSink::emit(
            &sink,
            &context,
            MetricRecord {
                name: "duration_ms".into(),
                value: 3.0,
                duration_ms: Some(3),
                ..MetricRecord::default()
            },
        )
        .await
        .map_err(|error| ScenarioError(error.to_string()))?;
        DecisionTracePort::emit(&sink, &context, DecisionTraceEvent::summary("exec-1"))
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let counts = json!({
            "logs": sink.logs.lock().expect("log sink lock").len(),
            "events": sink.events.lock().expect("event sink lock").len(),
            "metrics": sink.metrics.lock().expect("metric sink lock").len(),
            "decisions": sink.decisions.lock().expect("decision sink lock").len(),
        });
        if counts != json!({"logs":1,"events":1,"metrics":1,"decisions":1}) {
            return Err(ScenarioError("observability capture incomplete".into()));
        }
        Ok(successful_case(json!({
            "records": counts,
            "timestamps": "normalized out of contract assertions"
        })))
    }
    .boxed()
}

fn facts() -> Future {
    async move {
        let fact = ExecutionFactV1 {
            schema: SCHEMA.into(),
            event_id: event_id("demo", "test", "exec-1", &["started"]),
            event_type: EVENT_EXECUTION_STARTED.into(),
            occurred_at: Some(normalized_timestamp()),
            namespace: "demo".into(),
            environment: "test".into(),
            execution_id: "exec-1".into(),
            workflow_id: "playground".into(),
            version: "1.0.0".into(),
            observations: vec![Observation {
                name: "items".into(),
                observation_type: "counter".into(),
                value: Some(json!(3)),
                dimensions: None,
            }],
            ..ExecutionFactV1::default()
        };
        let encoded = fact
            .to_json_bytes()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let parsed =
            ExecutionFactV1::parse(&encoded).map_err(|error| ScenarioError(error.to_string()))?;
        if parsed != fact {
            return Err(ScenarioError(
                "execution fact round trip changed data".into(),
            ));
        }
        Ok(successful_case(json!({
            "schema": parsed.schema,
            "eventType": parsed.event_type,
            "eventId": parsed.event_id,
            "observations": parsed.observations.len()
        })))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn redaction() -> Future {
    async move {
        let definition = json!({"workflow":{"sensitive_data":["token","customer.ssn"]}})
            .as_object()
            .cloned()
            .expect("object definition");
        let value = json!({"token":"plain-secret","customer":{"ssn":"123"},"visible":"ok"});
        let redacted_log = redact_for_log(&value, &definition);
        let redacted_api = redact_for_api(&value, &definition);
        let redacted_persistence = redact_for_persistence(&value, &definition);
        for (surface, redacted) in [
            ("log", &redacted_log),
            ("api", &redacted_api),
            ("persistence", &redacted_persistence),
        ] {
            if redacted["token"] != json!("••••")
                || redacted["customer"]["ssn"] != json!("••••")
                || redacted["visible"] != json!("ok")
            {
                return Err(ScenarioError(format!(
                    "{surface} redaction mismatch: {redacted}"
                )));
            }
        }
        Ok(successful_case(json!({
            "log": redacted_log,
            "api": redacted_api,
            "persistence": redacted_persistence,
            "expressionSecretMode": "*****"
        })))
    }
    .boxed()
}

use std::borrow::Cow;

use crate::contracts::ports::{EventDelivery, EventDeliveryStatus};
use crate::contracts::telemetry::{GuardedSink, SinkKind};
use crate::domain::state::AttemptRecord;
use crate::domain::utils::EVENT_SCHEMA_VERSION;
use crate::domain::workflow::SkipReason;

use crate::engine::Engine;
use crate::telemetry::Metrics;

use crate::engine::CompiledRedaction;
use crate::engine::node_records::{add_captured_values, node_log_record};
use crate::engine::{
    Digest, EventKind, ExecutionRef, ExecutionView, JsonMap, NodeContext, RuntimeEvent, Sha256,
    Value,
};
use serde_json::json;

pub(super) struct EventLocation<'a> {
    pub(super) revision: i64,
    pub(super) node_id: Option<&'a str>,
}

impl Engine {
    pub(super) async fn emit_event_for_view(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
        node_id: Option<&str>,
        event_type: EventKind,
        attributes: JsonMap,
    ) {
        self.emit_event_with_definition(
            context,
            &view.execution,
            EventLocation {
                revision: view.revision,
                node_id,
            },
            event_type,
            attributes,
            Some(view),
        )
        .await;
    }

    pub(super) async fn emit_event(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        revision: i64,
        node_id: Option<&str>,
        event_type: EventKind,
        attributes: JsonMap,
    ) {
        self.emit_event_with_definition(
            context,
            execution,
            EventLocation { revision, node_id },
            event_type,
            attributes,
            None,
        )
        .await;
    }

    pub(super) async fn emit_event_with_definition(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        location: EventLocation<'_>,
        event_type: EventKind,
        attributes: JsonMap,
        known_view: Option<&ExecutionView>,
    ) {
        if let Some(node_id) = location.node_id
            && matches!(
                event_type,
                EventKind::NodeFinished | EventKind::NodeWaiting | EventKind::WaitWoken
            )
        {
            self.emit_node_log(
                context,
                execution,
                node_id,
                event_type,
                &attributes,
                known_view,
            )
            .await;
        }
        let sink = self
            .telemetry_ports()
            .ok()
            .and_then(|ports| ports.event_sink());
        let delivers = self.store.supports_event_delivery();
        if sink.is_none() && !delivers {
            Metrics::runtime_event_delivery_failed();
            return;
        }
        let include_summary = self.ports.summary_events_enabled
            && (is_terminal_event(event_type)
                || (event_type == EventKind::WaitWoken
                    && known_view.is_some_and(|view| view.status.is_terminal())));
        let attributes = if let Some(view) = known_view {
            let attributes = with_event_facts(
                attributes,
                view,
                event_type,
                location.node_id,
                include_summary,
            );
            let mut attributes = redact_event_attributes(attributes, view);
            self.add_node_values(&mut attributes, view, location.node_id, event_type);
            attributes
        } else if include_summary || !attributes.is_empty() {
            match self.store.load(context, execution).await {
                Ok(Some(snapshot)) => {
                    let attributes = with_event_facts(
                        attributes,
                        &snapshot,
                        event_type,
                        location.node_id,
                        include_summary,
                    );
                    let mut attributes = redact_event_attributes(attributes, &snapshot);
                    self.add_node_values(&mut attributes, &snapshot, location.node_id, event_type);
                    attributes
                }
                _ => {
                    Metrics::runtime_event_delivery_failed();
                    return;
                }
            }
        } else {
            attributes
        };
        let event = RuntimeEvent {
            event_schema_version: EVENT_SCHEMA_VERSION,
            event_id: runtime_event_id(
                &execution.execution_id,
                location.revision,
                event_type.as_str(),
                location.node_id,
                context.execution.invocation_id.as_str(),
            ),
            event_type,
            execution: execution.clone(),
            node_id: location.node_id.map(str::to_string),
            invocation_id: Some(context.execution.invocation_id.clone())
                .filter(|value| !value.is_empty()),
            occurred_at: context.now(),
            trace_id: context.execution.trace_id.clone(),
            span_id: context
                .execution
                .trace_context()
                .child(&context.execution.invocation_id)
                .traceparent
                .span_id(),
            attributes,
        };
        // Only a sink can use the event after the store rejects it.
        let (queued, fallback) = match (delivers, sink) {
            (true, Some(sink)) => (Some(event.clone()), Some((sink, event))),
            (true, None) => (Some(event), None),
            (false, sink) => (None, sink.map(|sink| (sink, event))),
        };
        if let Some(event) = queued {
            let delivery = EventDelivery {
                delivery_id: event.event_id.clone(),
                event,
                status: EventDeliveryStatus::Pending,
                ..EventDelivery::default()
            };
            if self
                .store
                .enqueue_event_deliveries(context, vec![delivery])
                .await
                .is_ok()
            {
                Metrics::runtime_event_enqueued();
                return;
            }
        }
        if let Some((sink, event)) = fallback
            && GuardedSink::emit(
                SinkKind::Events,
                self.ports.telemetry_sink_timeout,
                sink.emit(context, event),
            )
            .await
        {
            return;
        }
        Metrics::runtime_event_delivery_failed();
    }

    fn add_node_values(
        &self,
        attributes: &mut JsonMap,
        view: &ExecutionView,
        node_id: Option<&str>,
        event_type: EventKind,
    ) {
        if event_type == EventKind::NodeFinished
            && let Some(node_id) = node_id
        {
            add_captured_values(
                attributes,
                view,
                node_id,
                self.ports.limits.trace_capture_bytes,
            );
        }
    }

    /// Writes the record of a built-in operator. It runs once per committed transition, so a
    /// replay adds no record.
    async fn emit_node_log(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        node_id: &str,
        event_type: EventKind,
        attributes: &JsonMap,
        known_view: Option<&ExecutionView>,
    ) {
        let has_sink = self
            .telemetry_ports()
            .ok()
            .is_some_and(|ports| ports.log_sink().is_some());
        if !has_sink {
            return;
        }
        let loaded;
        let view = if let Some(view) = known_view {
            view
        } else {
            let Ok(Some(snapshot)) = self.store.load(context, execution).await else {
                return;
            };
            loaded = snapshot;
            &loaded
        };
        if let Some(mut request) = node_log_record(view, node_id, event_type, attributes) {
            let fields = Value::Object(request.fields);
            request.fields = match CompiledRedaction::for_view(view).redact(&fields) {
                Value::Object(fields) => fields,
                _ => JsonMap::new(),
            };
            self.ports.emit_log(context, request).await;
        }
    }
}

fn is_terminal_event(event_type: EventKind) -> bool {
    matches!(
        event_type,
        EventKind::WorkflowFinished
            | EventKind::ExecutionTerminated
            | EventKind::ExecutionCancelled
    )
}

pub(super) fn attempt_history_value(attempts: &[AttemptRecord]) -> Value {
    Value::Array(
        attempts
            .iter()
            .map(|attempt| {
                let mut value = json!({
                    "attempt": attempt.attempt,
                    "status": attempt.status.as_str(),
                    "at": attempt.at.to_rfc3339(),
                    "error": attempt.error_code(),
                });
                if let Some(started_at) = attempt.started_at {
                    value["started_at"] = Value::String(started_at.to_rfc3339());
                }
                if let Some(duration_ms) = attempt.execution_duration_ms {
                    value["duration_ms"] = json!(duration_ms);
                }
                value
            })
            .collect(),
    )
}

fn skip_reason_kind(reason: &SkipReason) -> &'static str {
    match reason {
        SkipReason::Precondition { .. } => "precondition",
        SkipReason::Unreachable => "unreachable",
        SkipReason::Cancelled => "cancelled",
        SkipReason::UpstreamSkipped { .. } => "upstream_skipped",
        SkipReason::Timeout => "timeout",
        SkipReason::FlowControl { .. } => "flow_control",
        SkipReason::PostApprovalRejected => "post_approval_rejected",
    }
}

fn with_event_facts(
    mut attributes: JsonMap,
    view: &ExecutionView,
    event_type: EventKind,
    node_id: Option<&str>,
    include_summary: bool,
) -> JsonMap {
    if matches!(event_type, EventKind::NodeFinished | EventKind::WaitWoken)
        && let Some(node) = node_id.and_then(|node_id| view.nodes.get(node_id))
    {
        attributes
            .entry("status")
            .or_insert_with(|| Value::String(node.status.as_str().into()));
        attributes
            .entry("attempts")
            .or_insert_with(|| json!(node.attempts.max(0)));
        attributes
            .entry("attempt_history")
            .or_insert_with(|| attempt_history_value(&node.attempt_history));
        attributes
            .entry("ready_at")
            .or_insert_with(|| Value::String(node.started_at.to_rfc3339()));
        attributes
            .entry("finished_at")
            .or_insert_with(|| Value::String(node.finished_at.to_rfc3339()));
    }
    if include_summary {
        let nodes = view
            .nodes
            .values()
            .enumerate()
            .map(|(node_index, node)| {
                let mut summary = json!({
                    "node_index": node_index,
                    "status": node.status.as_str(),
                    "attempts": node.attempts.max(0),
                    "attempt_history": attempt_history_value(&node.attempt_history),
                    "ready_at": node.started_at.to_rfc3339(),
                    "finished_at": node.finished_at.to_rfc3339(),
                });
                if let Some(reason) = node.skip_reason.as_ref() {
                    summary["skip_reason"] = Value::String(skip_reason_kind(reason).into());
                }
                summary
            })
            .collect::<Vec<_>>();
        attributes.insert("summary".into(), Value::Array(nodes));
    }
    attributes
}

fn redact_event_attributes(attributes: JsonMap, view: &ExecutionView) -> JsonMap {
    if attributes.is_empty() {
        return attributes;
    }
    let attributes = Value::Object(attributes);
    let redacted = match CompiledRedaction::for_view(view).redact_cow(&attributes) {
        Cow::Owned(redacted) => Some(redacted),
        Cow::Borrowed(_) => None,
    };
    match redacted.unwrap_or(attributes) {
        Value::Object(attributes) => attributes,
        _ => JsonMap::new(),
    }
}
fn runtime_event_id(
    execution_id: &str,
    revision: i64,
    event_type: &str,
    node_id: Option<&str>,
    invocation_id: &str,
) -> String {
    let mut hasher = Sha256::new();
    for (index, part) in [
        execution_id,
        &revision.to_string(),
        event_type,
        node_id.unwrap_or_default(),
        invocation_id,
    ]
    .iter()
    .enumerate()
    {
        if index > 0 {
            hasher.update([0]);
        }
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};
    #[cfg(feature = "metrics")]
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use serde_json::json;
    #[cfg(feature = "metrics")]
    use tokio::runtime::Builder;

    use crate::application::operators::BuiltinOperators;
    use crate::contracts::ports::{ExecutionEventIngressStore, RuntimeEventSink, RuntimePorts};
    #[cfg(feature = "metrics")]
    use crate::contracts::telemetry::metrics::names;
    use crate::domain::context::{ExecutionContext, ExecutionRef};
    use crate::domain::error::CoreError;
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::state::{
        AttemptRecord, ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    };
    use crate::domain::utils::{JsonMap, Version};
    use crate::domain::workflow::{AttemptStatus, Workflow, WorkflowDocument};
    use crate::engine::events::EventLocation;
    use crate::engine::events::{
        EventKind, NodeContext, RuntimeEvent, attempt_history_value, runtime_event_id,
    };
    use crate::engine::{Engine, Options};
    use crate::local::volatile::{VolatileClock, VolatileExecutionStore, VolatileJobQueue};

    #[test]
    fn attempt_history_preserves_all_retries_without_exporting_inputs() {
        let at = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap();
        let attempts = (1..=10)
            .map(|attempt| AttemptRecord {
                attempt,
                status: if attempt == 10 {
                    AttemptStatus::Succeeded
                } else {
                    AttemptStatus::Retrying
                },
                started_at: (attempt != 3).then_some(at),
                execution_duration_ms: (attempt != 3).then_some(12.5),
                error: if attempt == 10 {
                    String::new()
                } else {
                    format!("retry {attempt}")
                },
                failure: None,
                input: Some(JsonMap::from_iter([(
                    "secret".into(),
                    json!("private input"),
                )])),
                input_capture_status: Some("captured".into()),
                source: None,
                cache: None,
                at,
            })
            .collect::<Vec<_>>();
        let history = attempt_history_value(&attempts);
        let entries = history.as_array().unwrap();
        assert_eq!(entries.len(), 10);
        for (entry, attempt) in entries.iter().zip(&attempts) {
            assert_eq!(entry["attempt"], attempt.attempt);
            assert_eq!(entry["status"], attempt.status.as_str());
            let code = if attempt.error.is_empty() {
                ""
            } else {
                "NODE_FAILED"
            };
            assert_eq!(entry["error"], code);
            assert!(entry.get("input").is_none());
            assert!(entry.get("input_capture_status").is_none());
            assert!(entry.get("failure").is_none());
        }
        assert!(entries[2].get("started_at").is_none());
        assert!(entries[2].get("duration_ms").is_none());
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry["status"] == "retrying")
                .count(),
            9
        );
    }

    struct CollectingSink(Mutex<Vec<RuntimeEvent>>);

    struct FailingSink(AtomicUsize);

    #[cfg(feature = "metrics")]
    type RecordedCounter = (String, Vec<(String, String)>, Arc<AtomicU64>);

    #[cfg(feature = "metrics")]
    #[derive(Default)]
    struct EventFailureRecorder {
        counters: Mutex<Vec<RecordedCounter>>,
    }

    #[cfg(feature = "metrics")]
    struct EventFailureCounter(Arc<AtomicU64>);

    #[cfg(feature = "metrics")]
    impl metrics::CounterFn for EventFailureCounter {
        fn increment(&self, value: u64) {
            self.0.fetch_add(value, Ordering::Relaxed);
        }

        fn absolute(&self, value: u64) {
            self.0.fetch_max(value, Ordering::Relaxed);
        }
    }

    #[cfg(feature = "metrics")]
    impl metrics::Recorder for EventFailureRecorder {
        fn describe_counter(
            &self,
            _key: metrics::KeyName,
            _unit: Option<metrics::Unit>,
            _description: metrics::SharedString,
        ) {
        }

        fn describe_gauge(
            &self,
            _key: metrics::KeyName,
            _unit: Option<metrics::Unit>,
            _description: metrics::SharedString,
        ) {
        }

        fn describe_histogram(
            &self,
            _key: metrics::KeyName,
            _unit: Option<metrics::Unit>,
            _description: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            key: &metrics::Key,
            _metadata: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            let counter = Arc::new(AtomicU64::new(0));
            self.counters.lock().expect("recorder lock").push((
                key.name().to_owned(),
                key.labels()
                    .map(|label| (label.key().to_owned(), label.value().to_owned()))
                    .collect(),
                Arc::clone(&counter),
            ));
            metrics::Counter::from_arc(Arc::new(EventFailureCounter(counter)))
        }

        fn register_gauge(
            &self,
            _key: &metrics::Key,
            _metadata: &metrics::Metadata<'_>,
        ) -> metrics::Gauge {
            metrics::Gauge::noop()
        }

        fn register_histogram(
            &self,
            _key: &metrics::Key,
            _metadata: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    #[cfg(feature = "metrics")]
    impl EventFailureRecorder {
        fn value(&self) -> u64 {
            self.counters
                .lock()
                .expect("recorder lock")
                .iter()
                .filter(|(name, _, _)| name == names::RUNTIME_EVENT_DELIVERY_FAILURE)
                .map(|(_, _, counter)| counter.load(Ordering::Relaxed))
                .sum()
        }

        fn labels_are_empty(&self) -> bool {
            self.counters
                .lock()
                .expect("recorder lock")
                .iter()
                .filter(|(name, _, _)| name == names::RUNTIME_EVENT_DELIVERY_FAILURE)
                .all(|(_, labels, _)| labels.is_empty())
        }
    }

    #[async_trait]
    impl RuntimeEventSink for FailingSink {
        async fn emit(
            &self,
            _context: &NodeContext,
            _event: RuntimeEvent,
        ) -> Result<(), CoreError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(CoreError::Message {
                message: "sink unavailable".into(),
            })
        }
    }

    #[async_trait]
    impl RuntimeEventSink for CollectingSink {
        async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
            self.0.lock().unwrap().push(event);
            Ok(())
        }
    }

    fn view() -> ExecutionView {
        serde_json::from_value::<ExecutionView>(json!({
            "schema_version": 1,
            "execution": {"executionId": "events", "runId": "run-0"},
            "definition": serde_json::to_value(definition()).unwrap(),
            "event": {}, "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).unwrap(),
            "metadata": serde_json::to_value(ExecutionContext::default()).unwrap(),
            "state": {}, "status": "running",
            "revision": 0, "pending_invocations": {}, "timeline": [], "nodes": {}
        }))
        .unwrap()
    }

    fn definition() -> WorkflowDocument {
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "events".into(),
                entry: vec!["node".into()],
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "node".into(),
                operation: Operation::Mapping,
                ..Default::default()
            }],
        )
    }

    fn event_engine(
        store: Arc<VolatileExecutionStore>,
        sink: Option<Arc<dyn RuntimeEventSink>>,
    ) -> Engine {
        Engine::new(Options {
            store,
            queue: VolatileJobQueue::new(8),
            registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
            cache: None,
            clock: Some(Arc::new(VolatileClock::default())),
            id_gen: None,
            ports: RuntimePorts {
                event_sink: sink,
                ..RuntimePorts::default()
            },
            claim_lease: Duration::from_secs(30),
            owner_id: "events".into(),
            planner: Default::default(),
        })
        .unwrap()
    }

    #[tokio::test]
    async fn event_emission_redacts_and_prefers_outbox_then_falls_back_to_sink() {
        let store = VolatileExecutionStore::new(None);
        let sink = Arc::new(CollectingSink(Mutex::new(Vec::new())));
        let engine = event_engine(store.clone(), Some(sink.clone()));
        let execution = ExecutionRef::new("events", "run-0").unwrap();
        let mut context = NodeContext::default();
        context.execution.execution = execution.clone();
        let mut attributes = JsonMap::new();
        attributes.insert("value".into(), json!("kept"));

        // Arrange
        engine
            .emit_event_with_definition(
                &context,
                &execution,
                EventLocation {
                    revision: 1,
                    node_id: Some("node"),
                },
                EventKind::NodeFinished,
                attributes,
                Some(&view()),
            )
            .await;

        // Act
        store.disable_event_delivery();
        engine
            .emit_event(
                &context,
                &execution,
                2,
                None,
                EventKind::WorkflowFinished,
                JsonMap::new(),
            )
            .await;
        store.fail_event_delivery();
        let mut loaded_attributes = JsonMap::new();
        loaded_attributes.insert("value".into(), json!("loaded"));
        store.restore_view(view()).unwrap();
        engine
            .emit_event_with_definition(
                &context,
                &execution,
                EventLocation {
                    revision: 3,
                    node_id: None,
                },
                EventKind::ErrorRaised,
                loaded_attributes,
                None,
            )
            .await;
        let empty_engine = event_engine(VolatileExecutionStore::new(None), None);
        empty_engine
            .emit_event(
                &context,
                &execution,
                4,
                None,
                EventKind::NodeStarted,
                JsonMap::new(),
            )
            .await;

        // Assert
        assert_eq!(store.pending_outbox(), 1);
        assert_eq!(sink.0.lock().unwrap().len(), 2);
        assert!(sink.0.lock().unwrap()[0].attributes.is_empty());
        assert_eq!(
            sink.0.lock().unwrap()[1].attributes["value"],
            json!("loaded")
        );
        assert!(sink.0.lock().unwrap()[1].invocation_id.is_none());
    }

    #[tokio::test]
    async fn missing_definition_drops_unredactable_event_without_calling_sink() {
        let store = VolatileExecutionStore::new(None);
        let sink = Arc::new(CollectingSink(Mutex::new(Vec::new())));
        let engine = event_engine(store, Some(sink.clone()));
        let execution = ExecutionRef::new("events", "redaction-load-failure").unwrap();
        let mut context = NodeContext::default();
        context.execution.execution = execution.clone();
        let mut attributes = JsonMap::new();
        attributes.insert("sensitive".into(), json!("must-not-leak"));

        engine
            .emit_event_with_definition(
                &context,
                &execution,
                EventLocation {
                    revision: 1,
                    node_id: Some("node"),
                },
                EventKind::NodeFinished,
                attributes,
                None,
            )
            .await;

        assert!(sink.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn queue_and_sink_failures_are_reported_once_without_changing_execution() {
        let store = VolatileExecutionStore::new(None);
        store.fail_event_delivery();
        let sink = Arc::new(FailingSink(AtomicUsize::new(0)));
        let engine = event_engine(store, Some(sink.clone()));
        let execution = ExecutionRef::new("events", "lost-event").unwrap();
        let mut context = NodeContext::default();
        context.execution.execution = execution.clone();

        engine
            .emit_event(
                &context,
                &execution,
                1,
                Some("node"),
                EventKind::NodeFinished,
                JsonMap::new(),
            )
            .await;

        assert_eq!(sink.0.load(Ordering::SeqCst), 1);
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn delivery_failure_metric_counts_only_final_losses_once_without_labels() {
        // Arrange
        let recorder = EventFailureRecorder::default();
        let runtime = Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("test runtime");

        // Act
        let observations = metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let execution = ExecutionRef::new("events", "metric-loss").unwrap();
                let mut context = NodeContext::default();
                context.execution.execution = execution.clone();

                let queued_store = VolatileExecutionStore::new(None);
                let queued_sink = Arc::new(FailingSink(AtomicUsize::new(0)));
                event_engine(queued_store, Some(queued_sink.clone()))
                    .emit_event(
                        &context,
                        &execution,
                        1,
                        Some("node"),
                        EventKind::NodeFinished,
                        JsonMap::new(),
                    )
                    .await;
                let after_queued = (recorder.value(), queued_sink.0.load(Ordering::SeqCst));

                let fallback_store = VolatileExecutionStore::new(None);
                fallback_store.disable_event_delivery();
                let successful_sink = Arc::new(CollectingSink(Mutex::new(Vec::new())));
                event_engine(fallback_store, Some(successful_sink.clone()))
                    .emit_event(
                        &context,
                        &execution,
                        2,
                        Some("node"),
                        EventKind::NodeFinished,
                        JsonMap::new(),
                    )
                    .await;
                let fallback_results = (successful_sink.0.lock().unwrap().len(), recorder.value());

                let failed_store = VolatileExecutionStore::new(None);
                failed_store.fail_event_delivery();
                let failing_sink = Arc::new(FailingSink(AtomicUsize::new(0)));
                event_engine(failed_store, Some(failing_sink.clone()))
                    .emit_event(
                        &context,
                        &execution,
                        3,
                        Some("node"),
                        EventKind::NodeFinished,
                        JsonMap::new(),
                    )
                    .await;
                let final_failure = (failing_sink.0.load(Ordering::SeqCst), recorder.value());

                let missing_store = VolatileExecutionStore::new(None);
                let missing_sink = Arc::new(CollectingSink(Mutex::new(Vec::new())));
                let mut attributes = JsonMap::new();
                attributes.insert("private".into(), json!("must-not-leak"));
                event_engine(missing_store, Some(missing_sink.clone()))
                    .emit_event_with_definition(
                        &context,
                        &execution,
                        EventLocation {
                            revision: 4,
                            node_id: Some("node"),
                        },
                        EventKind::NodeFinished,
                        attributes,
                        None,
                    )
                    .await;
                let redaction_failure = (
                    missing_sink.0.lock().unwrap().is_empty(),
                    recorder.value(),
                    recorder.labels_are_empty(),
                );

                let unreceived_store = VolatileExecutionStore::new(None);
                unreceived_store.disable_event_delivery();
                event_engine(unreceived_store, None)
                    .emit_event(
                        &context,
                        &execution,
                        5,
                        Some("node"),
                        EventKind::NodeFinished,
                        JsonMap::new(),
                    )
                    .await;
                let unreceived = recorder.value();

                (
                    after_queued,
                    fallback_results,
                    final_failure,
                    redaction_failure,
                    unreceived,
                )
            })
        });

        // Assert
        assert_eq!(observations.0, (0, 0));
        assert_eq!(observations.1, (1, 0));
        assert_eq!(observations.2, (1, 1));
        assert_eq!(observations.3, (true, 2, true));
        assert_eq!(observations.4, 3);
    }

    /// Every combination of a store that queues, rejects or does not support deliveries, with a sink
    /// or without one.
    #[tokio::test]
    async fn the_queue_and_the_sink_receive_the_same_redacted_event() {
        for (queue, has_sink, sink_calls) in [
            ("queues", true, 0),
            ("rejects", true, 1),
            ("unsupported", true, 1),
            ("queues", false, 0),
            ("rejects", false, 0),
            ("unsupported", false, 0),
        ] {
            // Arrange
            let store = VolatileExecutionStore::new(None);
            match queue {
                "rejects" => store.fail_event_delivery(),
                "unsupported" => store.disable_event_delivery(),
                _ => {}
            }
            let sink = Arc::new(CollectingSink(Mutex::new(Vec::new())));
            let engine = event_engine(
                store.clone(),
                has_sink.then(|| Arc::clone(&sink) as Arc<dyn RuntimeEventSink>),
            );
            let mut view = view();
            Arc::make_mut(&mut view.definition).workflow.sensitive_data =
                vec!["customer.ssn".into()];
            let mut context = NodeContext::default();
            context.execution.execution = view.execution.clone();

            for (attributes, expected) in [
                (
                    json!({"customer": {"ssn": "123", "name": "Ada"}, "count": 2}),
                    json!({"customer": {"ssn": "••••", "name": "Ada"}, "count": 2}),
                ),
                (json!({"plain": ["kept", 1]}), json!({"plain": ["kept", 1]})),
            ] {
                sink.0.lock().unwrap().clear();

                // Act
                engine
                    .emit_event_for_view(
                        &context,
                        &view,
                        None,
                        EventKind::ErrorRaised,
                        attributes.as_object().cloned().unwrap(),
                    )
                    .await;
                let leased = store
                    .lease_event_deliveries(&context, Utc::now(), Duration::from_secs(1), 8)
                    .await
                    .unwrap();

                // Assert
                let sent = sink.0.lock().unwrap().clone();
                let queued = leased
                    .into_iter()
                    .map(|delivery| {
                        assert_eq!(delivery.delivery_id, delivery.event.event_id);
                        delivery.event
                    })
                    .collect::<Vec<_>>();
                let case = format!("{queue} {has_sink}");
                assert_eq!(sent.len(), sink_calls, "{case}");
                assert_eq!(queued.len(), usize::from(queue == "queues"), "{case}");
                for event in sent.iter().chain(&queued) {
                    assert_eq!(json!(event.attributes), expected, "{case}");
                    assert_eq!(
                        event.event_id,
                        runtime_event_id("events", 0, "error_raised", None, ""),
                        "{case}"
                    );
                }
            }
        }
    }

    #[test]
    fn is_deterministic_for_identical_inputs() {
        let first = runtime_event_id("exec-1", 3, "node_finished", Some("start"), "inv-1");
        let second = runtime_event_id("exec-1", 3, "node_finished", Some("start"), "inv-1");
        assert_eq!(
            first, second,
            "the same logical transition must always hash to the same event_id, \
             so redelivery and CAS retries never desynchronize consumers"
        );
    }

    #[test]
    fn changes_on_revision_changes() {
        let a = runtime_event_id("exec-1", 3, "node_finished", Some("start"), "inv-1");
        let b = runtime_event_id("exec-1", 4, "node_finished", Some("start"), "inv-1");
        assert_ne!(a, b);
    }

    #[test]
    fn changes_on_event_type_changes() {
        let a = runtime_event_id("exec-1", 3, "node_finished", Some("start"), "inv-1");
        let b = runtime_event_id("exec-1", 3, "node_started", Some("start"), "inv-1");
        assert_ne!(a, b);
    }

    #[test]
    fn changes_on_node_name_changes() {
        let a = runtime_event_id("exec-1", 3, "node_finished", Some("start"), "inv-1");
        let b = runtime_event_id("exec-1", 3, "node_finished", Some("finish"), "inv-1");
        assert_ne!(a, b);
    }

    #[test]
    fn changes_on_invocation_id_changes() {
        let a = runtime_event_id("exec-1", 3, "node_finished", Some("start"), "inv-1");
        let b = runtime_event_id("exec-1", 3, "node_finished", Some("start"), "inv-2");
        assert_ne!(a, b);
    }
}

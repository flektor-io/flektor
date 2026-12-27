use crate::contracts::ports::Registry;
use crate::domain::node::Operation;
use crate::domain::state::{AttemptRecord, NodeState};
use crate::telemetry::Metrics;
use chrono::{DateTime, Utc};

#[cfg(any(feature = "metrics", test))]
fn operation_label(operation: &Operation, registry: &dyn Registry) -> String {
    match operation {
        Operation::Set | Operation::State => "core.set_state".into(),
        Operation::Custom(_) => {
            if registry.contains_kind(&operation.execution_kind()) {
                operation.kind().to_ascii_lowercase()
            } else {
                "other".into()
            }
        }
        _ => format!("core.{}", operation.kind()),
    }
}

pub(crate) fn record_node_skipped(operation: &Operation, registry: &dyn Registry) {
    #[cfg(feature = "metrics")]
    Metrics::node_finished_registered(&operation_label(operation, registry), "skipped", 0.0, 0);
    #[cfg(not(feature = "metrics"))]
    let _ = (operation, registry);
}

pub(crate) fn record_node_completion(
    operation: &Operation,
    registry: &dyn Registry,
    node: &NodeState,
    attempts: &[AttemptRecord],
) -> f64 {
    let seconds = (node.finished_at - node.started_at)
        .num_milliseconds()
        .max(0) as f64
        / 1000.0;
    #[cfg(feature = "metrics")]
    {
        let operation = operation_label(operation, registry);
        Metrics::node_finished_registered(
            &operation,
            node.status.as_str(),
            seconds,
            node.attempts.max(0) as u64,
        );
        if let Some(started) = attempts.iter().find_map(|attempt| attempt.started_at) {
            let wait = (started - node.started_at).num_milliseconds().max(0) as f64 / 1000.0;
            Metrics::node_queue_wait(&operation, wait);
        }
        for attempt in attempts {
            if attempt.started_at.is_some()
                && let Some(ms) = attempt.execution_duration_ms
            {
                Metrics::node_attempt_duration(
                    &operation,
                    attempt.status.as_str(),
                    ms.max(0.0) / 1000.0,
                );
            }
        }
    }
    #[cfg(not(feature = "metrics"))]
    let _ = (operation, registry, attempts);
    seconds
}

pub(crate) fn record_workflow_completion(
    workflow_id: &str,
    status: &str,
    started: DateTime<Utc>,
    finished: DateTime<Utc>,
) {
    Metrics::workflow_finished(
        workflow_id,
        status,
        (finished - started).num_milliseconds().max(0) as f64 / 1000.0,
    );
}

#[cfg(test)]
mod tests {
    use super::operation_label;
    use crate::contracts::ports::BuiltinRegistry;
    use crate::domain::node::Operation;

    #[test]
    fn operation_labels_use_core_names_and_hide_unregistered_kinds() {
        let registry = BuiltinRegistry::new();
        assert_eq!(
            operation_label(&Operation::Mapping, &registry),
            "core.mapping"
        );
        assert_eq!(
            operation_label(&Operation::WaitEvent, &registry),
            "core.wait_event"
        );
        assert_eq!(
            operation_label(&Operation::Set, &registry),
            "core.set_state"
        );
        assert_eq!(
            operation_label(&Operation::Custom("unknown:request".into()), &registry),
            "other"
        );
    }
}

#[cfg(all(test, feature = "metrics"))]
mod metric_tests {
    use std::sync::{Arc, Mutex, PoisonError};

    use chrono::{DateTime, Utc};
    use metrics::{
        Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder, SharedString,
        Unit,
    };

    use super::record_node_completion;
    use crate::contracts::ports::BuiltinRegistry;
    use crate::domain::node::Operation;
    use crate::domain::state::{AttemptRecord, NodeState};
    use crate::domain::workflow::{AttemptStatus, NodeStatus};

    #[derive(Clone, Default)]
    struct Observations(Arc<Mutex<Vec<(String, f64)>>>);

    struct Sample {
        name: String,
        observations: Observations,
    }

    impl HistogramFn for Sample {
        fn record(&self, value: f64) {
            self.observations
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((self.name.clone(), value));
        }
    }

    impl Recorder for Observations {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> Counter {
            Counter::noop()
        }

        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }

        fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::from_arc(Arc::new(Sample {
                name: key.name().into(),
                observations: self.clone(),
            }))
        }
    }

    #[test]
    fn completion_separates_queue_time_from_started_attempts() {
        let time = |millis| DateTime::<Utc>::from_timestamp_millis(millis).expect("timestamp");
        let node = NodeState {
            name: "mapping".into(),
            status: NodeStatus::Succeeded,
            output: Arc::default(),
            held_output: None,
            error: String::new(),
            attempts: 2,
            max_attempts: 3,
            started_at: time(0),
            finished_at: time(3000),
            attempt_history: Vec::new(),
            retry_deadline_at: None,
            skip_reason: None,
            repeat_state: None,
            provenance: None,
        };
        let attempts = [
            AttemptRecord {
                status: AttemptStatus::Retrying,
                started_at: Some(time(1000)),
                execution_duration_ms: Some(200.0),
                ..AttemptRecord::default()
            },
            AttemptRecord {
                started_at: Some(time(2000)),
                execution_duration_ms: Some(300.0),
                ..AttemptRecord::default()
            },
            AttemptRecord {
                execution_duration_ms: Some(900.0),
                ..AttemptRecord::default()
            },
        ];
        let observations = Observations::default();
        metrics::with_local_recorder(&observations, || {
            record_node_completion(
                &Operation::Mapping,
                &BuiltinRegistry::new(),
                &node,
                &attempts,
            );
        });
        assert_eq!(
            *observations.0.lock().expect("observations"),
            [
                ("flektor_node_duration_seconds".into(), 3.0),
                ("flektor_node_queue_wait_seconds".into(), 1.0),
                ("flektor_node_attempt_duration_seconds".into(), 0.2),
                ("flektor_node_attempt_duration_seconds".into(), 0.3),
            ]
        );
    }
}

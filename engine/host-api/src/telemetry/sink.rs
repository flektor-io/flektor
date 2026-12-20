use std::future::Future;
use std::time::Duration;
use tokio::time::timeout as TimeTimeout;

use crate::telemetry::metrics::Metrics;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SinkKind {
    Metrics,
    Logs,
    Spans,
    Events,
}

impl SinkKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Metrics => "metrics",
            Self::Logs => "logs",
            Self::Spans => "spans",
            Self::Events => "events",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    Error,
    QueueFull,
    Timeout,
    SeriesLimit,
    RecorderInstalled,
}

impl DropReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::QueueFull => "queue_full",
            Self::Timeout => "timeout",
            Self::SeriesLimit => "series_limit",
            Self::RecorderInstalled => "recorder_installed",
        }
    }
}

pub struct TelemetryDrops;

impl TelemetryDrops {
    pub fn record(sink: SinkKind, reason: DropReason) {
        Metrics::telemetry_dropped(sink, reason);
    }
}

/// Bounds one in-line telemetry call and records failures without surfacing them to workflow code.
pub struct GuardedSink;

impl GuardedSink {
    #[must_use]
    pub async fn emit<F, E>(sink: SinkKind, timeout: Duration, emit: F) -> bool
    where
        F: Future<Output = Result<(), E>>,
    {
        match TimeTimeout(timeout, emit).await {
            Ok(Ok(())) => true,
            Ok(Err(_)) => {
                TelemetryDrops::record(sink, DropReason::Error);
                false
            }
            Err(_) => {
                TelemetryDrops::record(sink, DropReason::Timeout);
                false
            }
        }
    }
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use std::future::pending;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::Duration;
    use tokio::runtime::Builder as RuntimeBuilder;
    use tokio::time::advance as TimeAdvance;

    use metrics::{
        self, Counter, CounterFn, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString,
        Unit,
    };

    use crate::telemetry::metrics::names;
    use crate::telemetry::{DropReason, GuardedSink, SinkKind};

    type CounterHandle = (String, Vec<(String, String)>, Arc<AtomicU64>);

    #[derive(Default)]
    struct CapturingRecorder {
        counters: Mutex<Vec<CounterHandle>>,
    }

    struct CapturingCounter(Arc<AtomicU64>);

    impl CounterFn for CapturingCounter {
        fn increment(&self, value: u64) {
            self.0.fetch_add(value, Ordering::Relaxed);
        }

        fn absolute(&self, value: u64) {
            self.0.fetch_max(value, Ordering::Relaxed);
        }
    }

    impl Recorder for CapturingRecorder {
        fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {
        }

        fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

        fn describe_histogram(
            &self,
            _key: KeyName,
            _unit: Option<Unit>,
            _description: SharedString,
        ) {
        }

        fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
            let counter = Arc::new(AtomicU64::new(0));
            self.counters
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|label| (label.key().to_owned(), label.value().to_owned()))
                        .collect(),
                    Arc::clone(&counter),
                ));
            Counter::from_arc(Arc::new(CapturingCounter(counter)))
        }

        fn register_gauge(&self, _key: &Key, _metadata: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }

        fn register_histogram(&self, _key: &Key, _metadata: &Metadata<'_>) -> Histogram {
            Histogram::noop()
        }
    }

    impl CapturingRecorder {
        fn dropped_count(&self, sink: &str, reason: &str) -> u64 {
            self.counters
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .filter(|(name, labels, _)| {
                    name == names::TELEMETRY_DROPPED_TOTAL
                        && labels.contains(&("sink".to_owned(), sink.to_owned()))
                        && labels.contains(&("reason".to_owned(), reason.to_owned()))
                })
                .map(|(_, _, counter)| counter.load(Ordering::Relaxed))
                .sum()
        }
    }

    #[test]
    fn failing_and_timed_out_sinks_are_counted_without_propagating_errors() {
        // Arrange
        let recorder = CapturingRecorder::default();
        let timeout = Duration::from_millis(25);
        let runtime = RuntimeBuilder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("test runtime");

        // Act
        let outcomes = metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let failed = GuardedSink::emit(SinkKind::Logs, timeout, async {
                    Err::<(), _>("sink failure")
                })
                .await;
                let hanging = GuardedSink::emit(
                    SinkKind::Spans,
                    timeout,
                    pending::<Result<(), &'static str>>(),
                );
                tokio::pin!(hanging);
                TimeAdvance(timeout).await;
                let timed_out = hanging.await;
                (failed, timed_out)
            })
        });

        // Assert
        assert_eq!(outcomes, (false, false));
        assert_eq!(
            recorder.dropped_count(SinkKind::Logs.as_str(), DropReason::Error.as_str()),
            1
        );
        assert_eq!(
            recorder.dropped_count(SinkKind::Spans.as_str(), DropReason::Timeout.as_str()),
            1
        );
    }
}

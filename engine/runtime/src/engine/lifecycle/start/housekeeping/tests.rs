//! Readiness and admission read one controlled queue observation.
//!
//! Both paths share the backlog selection and keep their own failure and resume rules.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::watch;

use crate::contracts::host::{
    HostDiagnosticCode, HostLifecycleState, HostMode, HostReadinessHandle, ReadinessReason,
};
use crate::contracts::ports::{
    BuiltinRegistry, DurableOutboxKind, DurableOutboxObservation, QueueHealth, QueueHealthStatus,
    QueueMetric, QueueObservationPort, QueueObservationSnapshot, QueueState, QueueStateObservation,
    RuntimePorts,
};
use crate::domain::context::ProductScope;
use crate::domain::workflow::LimitSet;
use crate::engine::{CoreError, Duration, Engine, NodeContext, Options};
use crate::local::volatile::{VolatileExecutionStore, VolatileJobQueue};

#[derive(Clone, Default)]
struct Observed {
    outboxes: Vec<DurableOutboxObservation>,
    states: Vec<QueueStateObservation>,
    queue_fails: bool,
    outboxes_fail: bool,
}

#[derive(Default)]
struct ControlledObservation(Mutex<Observed>);

impl ControlledObservation {
    fn lock(&self) -> MutexGuard<'_, Observed> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set(&self, observed: Observed) {
        *self.lock() = observed;
    }

    fn health() -> QueueHealth {
        QueueHealth {
            provider: "controlled".into(),
            status: QueueHealthStatus::Healthy,
            ok: true,
            latency_ms: None,
            last_success_at: None,
            reason: String::new(),
        }
    }

    fn failure() -> CoreError {
        CoreError::Message {
            message: "observer unavailable".into(),
        }
    }
}

#[async_trait]
impl QueueObservationPort for ControlledObservation {
    async fn observe_queue(
        &self,
        _context: &NodeContext,
        queue: &str,
    ) -> Result<QueueObservationSnapshot, CoreError> {
        let observed = self.lock();
        if observed.queue_fails {
            return Err(Self::failure());
        }
        Ok(QueueObservationSnapshot {
            queue: queue.into(),
            provider: "controlled".into(),
            observed_at: DateTime::<Utc>::UNIX_EPOCH,
            freshness_seconds: 0,
            states: observed.states.clone(),
            health: Self::health(),
            labels: BTreeMap::new(),
        })
    }

    async fn deep_health(
        &self,
        _context: &NodeContext,
        _queue: &str,
    ) -> Result<QueueHealth, CoreError> {
        Ok(Self::health())
    }

    async fn observe_durable_outboxes(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<DurableOutboxObservation>, CoreError> {
        let observed = self.lock();
        if observed.outboxes_fail {
            return Err(Self::failure());
        }
        Ok(observed.outboxes.clone())
    }
}

fn outbox(kind: DurableOutboxKind, pending: u64, age: Option<u64>) -> DurableOutboxObservation {
    DurableOutboxObservation {
        kind,
        pending,
        oldest_age_seconds: age,
    }
}

fn delayed(depth: u64, age: Option<u64>) -> QueueStateObservation {
    QueueStateObservation {
        state: QueueState::Delayed,
        depth,
        bytes: QueueMetric::unsupported(),
        oldest_age_seconds: age.map_or_else(QueueMetric::unsupported, QueueMetric::supported),
    }
}

/// Outbox kind and age in milliseconds reported by the admission gate while it is paused.
type Pause = Option<(&'static str, u64)>;

struct Harness {
    observation: Arc<ControlledObservation>,
    readiness: HostReadinessHandle,
    engine: Engine,
    _lifecycle: watch::Sender<HostLifecycleState>,
}

impl Harness {
    fn new(warn_after_ms: u64, pause_after_ms: u64) -> Self {
        let observation = Arc::new(ControlledObservation::default());
        let port: Arc<dyn QueueObservationPort> = observation.clone();
        Self::with_port(Some(port), observation, warn_after_ms, pause_after_ms)
    }

    fn with_port(
        port: Option<Arc<dyn QueueObservationPort>>,
        observation: Arc<ControlledObservation>,
        warn_after_ms: u64,
        pause_after_ms: u64,
    ) -> Self {
        let ports = RuntimePorts {
            queue_observation: port,
            limits: LimitSet {
                backlog_warn_after_ms: warn_after_ms,
                backlog_pause_admission_after_ms: pause_after_ms,
                ..LimitSet::default()
            },
            ..RuntimePorts::default()
        };
        let (lifecycle_sender, lifecycle) = watch::channel(HostLifecycleState::Started);
        let readiness =
            HostReadinessHandle::new(ports.clone(), HostMode::Production, lifecycle, Vec::new());
        let queue = VolatileJobQueue::new(16);
        let engine = Engine::new(Options {
            store: VolatileExecutionStore::new(Some(queue.clone())),
            queue,
            registry: Arc::new(BuiltinRegistry::new()),
            cache: None,
            clock: None,
            id_gen: None,
            ports,
            claim_lease: Duration::from_secs(30),
            owner_id: "backlog-selection".into(),
            planner: Default::default(),
        })
        .expect("engine");
        Self {
            observation,
            readiness,
            engine,
            _lifecycle: lifecycle_sender,
        }
    }

    /// Returns the readiness reasons and the selector of the backlog diagnostic.
    async fn readiness(&self) -> (Vec<ReadinessReason>, Option<String>) {
        let readiness = self.readiness.readiness().await;
        let selector = readiness
            .diagnostics
            .iter()
            .find(|diagnostic| {
                matches!(
                    diagnostic.code,
                    HostDiagnosticCode::BacklogWarning | HostDiagnosticCode::AdmissionPaused
                )
            })
            .map(|diagnostic| diagnostic.selector.clone());
        (readiness.reasons(), selector)
    }

    async fn observe(&self) -> Result<(), CoreError> {
        self.engine
            .observe_durable_backlog(&NodeContext::new())
            .await
    }

    async fn admission(&self) -> Pause {
        let scope = ProductScope::new("org", "project", "prod").expect("scope");
        match self
            .engine
            .admission_gate()
            .admit(&scope, "checkout", DateTime::<Utc>::UNIX_EPOCH)
            .await
        {
            Ok(_) => None,
            Err(CoreError::HostBacklogPressure {
                outbox,
                oldest_pending_age_ms,
                ..
            }) => Some((outbox, oldest_pending_age_ms)),
            Err(error) => panic!("unexpected rejection: {error}"),
        }
    }
}

const PAUSED: ReadinessReason = ReadinessReason::AdmissionPaused;
const WARNING: ReadinessReason = ReadinessReason::BacklogWarning;

#[tokio::test]
async fn readiness_and_admission_select_the_same_backlog() {
    use DurableOutboxKind::{EntityCommand, FlowControlRelease, Job};

    let cases = [
        (
            "release older than the delayed job",
            vec![outbox(FlowControlRelease, 1, Some(600))],
            vec![delayed(1, Some(60))],
            Some(("flow_control_release", 600_000)),
        ),
        (
            "durable sample wins over an older delayed job",
            vec![outbox(FlowControlRelease, 1, Some(60))],
            vec![delayed(1, Some(600))],
            Some(("flow_control_release", 60_000)),
        ),
        (
            "tied ages keep the last outbox",
            vec![
                outbox(Job, 1, Some(100)),
                outbox(EntityCommand, 1, Some(100)),
            ],
            Vec::new(),
            Some(("entity_command", 100_000)),
        ),
        (
            "zero pending with an old age is ignored",
            vec![outbox(FlowControlRelease, 0, Some(9_999))],
            vec![delayed(1, Some(60))],
            Some(("job", 60_000)),
        ),
        (
            "pending without an age falls back to the delayed job",
            vec![outbox(FlowControlRelease, 3, None)],
            vec![delayed(1, Some(60))],
            Some(("job", 60_000)),
        ),
        ("empty data", Vec::new(), Vec::new(), None),
        (
            "empty delayed queue",
            Vec::new(),
            vec![delayed(0, Some(600))],
            None,
        ),
        (
            "first delayed state with work is used",
            Vec::new(),
            vec![delayed(0, Some(600)), delayed(1, Some(60))],
            Some(("job", 60_000)),
        ),
        (
            "unsupported age ends the fallback",
            Vec::new(),
            vec![delayed(1, None), delayed(1, Some(600))],
            None,
        ),
        (
            "milliseconds saturate",
            vec![outbox(Job, 1, Some(u64::MAX))],
            Vec::new(),
            Some(("job", u64::MAX)),
        ),
    ];

    for (case, outboxes, states, expected) in cases {
        let harness = Harness::new(1_000, 2_000);
        harness.observation.set(Observed {
            outboxes,
            states,
            ..Observed::default()
        });

        let (reasons, selector) = harness.readiness().await;
        harness.observe().await.expect(case);

        assert_eq!(harness.admission().await, expected, "{case}");
        assert_eq!(
            selector.as_deref(),
            expected.map(|(kind, _)| kind),
            "{case}"
        );
        let expected_reasons = expected.map_or_else(Vec::new, |_| vec![PAUSED]);
        assert_eq!(reasons, expected_reasons, "{case}");
    }
}

#[tokio::test]
async fn an_absent_observer_reports_no_backlog_on_either_path() {
    let harness = Harness::with_port(None, Arc::default(), 1_000, 2_000);

    let readiness = harness.readiness().await;
    harness.observe().await.expect("nothing to observe");

    assert_eq!(readiness, (Vec::new(), None));
    assert_eq!(harness.admission().await, None);
}

#[tokio::test]
async fn an_outbox_failure_falls_back_in_readiness_and_propagates_in_runtime() {
    let harness = Harness::new(1_000, 2_000);
    harness.observation.set(Observed {
        states: vec![delayed(1, Some(600))],
        outboxes_fail: true,
        ..Observed::default()
    });

    let readiness = harness.readiness().await;
    let observed = harness.observe().await;

    assert_eq!(readiness, (vec![PAUSED], Some("job".into())));
    assert!(observed.is_err());
    assert_eq!(harness.admission().await, None);
}

#[tokio::test]
async fn a_queue_failure_adds_no_backlog_reason_and_keeps_the_gate_state() {
    let harness = Harness::new(1_000, 2_000);
    harness.observation.set(Observed {
        outboxes: vec![outbox(DurableOutboxKind::Job, 1, Some(600))],
        ..Observed::default()
    });
    harness.observe().await.expect("pause the gate");
    harness.observation.set(Observed {
        queue_fails: true,
        ..Observed::default()
    });

    let readiness = harness.readiness().await;
    let observed = harness.observe().await;

    assert_eq!(readiness, (Vec::new(), None));
    assert!(observed.is_err());
    assert_eq!(harness.admission().await, Some(("job", 600_000)));
}

/// Replays release ages through both paths with the given thresholds.
async fn replay(
    warn_after_ms: u64,
    pause_after_ms: u64,
    steps: &[(u64, &[ReadinessReason], bool)],
) {
    let harness = Harness::new(warn_after_ms, pause_after_ms);
    for &(age, reasons, paused) in steps {
        harness.observation.set(Observed {
            outboxes: vec![outbox(DurableOutboxKind::FlowControlRelease, 1, Some(age))],
            ..Observed::default()
        });

        let (observed_reasons, _) = harness.readiness().await;
        harness.observe().await.expect("observe");

        assert_eq!(observed_reasons, reasons, "readiness at {age} s");
        let pause = paused.then_some(("flow_control_release", age * 1_000));
        assert_eq!(harness.admission().await, pause, "admission at {age} s");
    }
}

#[tokio::test]
async fn admission_remembers_a_pause_that_readiness_reports_as_a_warning() {
    replay(
        300_000,
        1_800_000,
        &[
            (299, &[], false),
            (300, &[WARNING], false),
            (1_800, &[PAUSED], true),
            (600, &[WARNING], true),
            (299, &[], false),
        ],
    )
    .await;
    replay(
        10_000,
        20_000,
        &[
            (9, &[], false),
            (10, &[WARNING], false),
            (20, &[PAUSED], true),
            (15, &[WARNING], true),
            (9, &[], false),
        ],
    )
    .await;
}

#[tokio::test]
async fn pending_work_without_a_known_age_keeps_a_pause_until_it_drains() {
    use DurableOutboxKind::{BlobUpload, Job};

    let unmeasured = [
        ("outbox without an age", vec![outbox(Job, 1, None)]),
        (
            "young item beside an outbox without an age",
            vec![outbox(Job, 1, None), outbox(BlobUpload, 1, Some(0))],
        ),
    ];

    for (case, outboxes) in unmeasured {
        let harness = Harness::new(1_000, 2_000);
        harness.observation.set(Observed {
            outboxes: vec![outbox(Job, 1, Some(600))],
            ..Observed::default()
        });
        harness.observe().await.expect("pause the gate");
        harness.observation.set(Observed {
            outboxes,
            ..Observed::default()
        });

        harness.observe().await.expect(case);
        let held = harness.admission().await;
        harness.observation.set(Observed::default());
        harness.observe().await.expect("observe a drained backlog");

        assert_eq!(held, Some(("job", 600_000)), "{case}");
        assert_eq!(harness.admission().await, None, "{case}");
    }
}

#[tokio::test]
async fn a_delayed_job_without_an_age_keeps_only_a_pause_that_a_delayed_job_started() {
    let causes = [
        (
            "paused by a delayed job",
            Observed {
                states: vec![delayed(1, Some(600))],
                ..Observed::default()
            },
            Some(("job", 600_000)),
        ),
        (
            "paused by an outbox that drained",
            Observed {
                outboxes: vec![outbox(DurableOutboxKind::Job, 1, Some(600))],
                ..Observed::default()
            },
            None,
        ),
    ];

    for (case, cause, expected) in causes {
        let harness = Harness::new(1_000, 2_000);
        harness.observation.set(cause);
        harness.observe().await.expect("pause the gate");
        harness.observation.set(Observed {
            states: vec![delayed(1, None)],
            ..Observed::default()
        });

        harness.observe().await.expect(case);

        assert_eq!(harness.admission().await, expected, "{case}");
    }
}

#[cfg(feature = "metrics")]
mod gauges {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex, PoisonError};

    use metrics::{
        Counter, CounterFn, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder,
        SharedString, Unit, with_local_recorder,
    };
    use tokio::runtime::Builder;

    use super::{Harness, Observed, delayed, outbox};
    use crate::contracts::ports::DurableOutboxKind;

    #[derive(Clone, Default)]
    struct Series(Arc<Mutex<BTreeMap<String, f64>>>);

    impl Series {
        fn sample(&self, key: &Key) -> Arc<Sample> {
            let labels: Vec<String> = key
                .labels()
                .map(|label| format!("{}={}", label.key(), label.value()))
                .collect();
            Arc::new(Sample {
                name: format!("{}{{{}}}", key.name(), labels.join(",")),
                series: self.clone(),
            })
        }
    }

    struct Sample {
        name: String,
        series: Series,
    }

    impl Sample {
        fn update(&self, update: impl FnOnce(f64) -> f64) {
            let mut series = self.series.0.lock().unwrap_or_else(PoisonError::into_inner);
            let value = series.entry(self.name.clone()).or_default();
            *value = update(*value);
        }
    }

    impl GaugeFn for Sample {
        fn increment(&self, value: f64) {
            self.update(|current| current + value);
        }

        fn decrement(&self, value: f64) {
            self.update(|current| current - value);
        }

        fn set(&self, value: f64) {
            self.update(|_| value);
        }
    }

    impl CounterFn for Sample {
        fn increment(&self, value: u64) {
            self.update(|current| current + value as f64);
        }

        fn absolute(&self, value: u64) {
            self.update(|_| value as f64);
        }
    }

    impl Recorder for Series {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
            Counter::from_arc(self.sample(key))
        }

        fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::from_arc(self.sample(key))
        }

        fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::noop()
        }
    }

    fn observe(observed: Observed) -> BTreeMap<String, f64> {
        let series = Series::default();
        let runtime = Builder::new_current_thread().build().expect("test runtime");
        with_local_recorder(&series, || {
            runtime.block_on(async {
                let harness = Harness::new(300_000, 1_800_000);
                harness.observation.set(observed);
                // A failed observation is one of the recorded cases.
                let _ = harness.observe().await;
            });
        });
        let recorded = series.0.lock().unwrap_or_else(PoisonError::into_inner);
        recorded
            .iter()
            .filter(|(name, _)| !name.starts_with("flektor_host_admission"))
            .map(|(name, value)| (name.clone(), *value))
            .collect()
    }

    fn expected(series: &[(&str, f64)]) -> BTreeMap<String, f64> {
        series
            .iter()
            .map(|(name, value)| ((*name).to_owned(), *value))
            .collect()
    }

    #[test]
    fn runtime_exports_every_outbox_and_the_delayed_job() {
        let recorded = observe(Observed {
            outboxes: vec![
                outbox(DurableOutboxKind::FlowControlRelease, 2, Some(1_800)),
                outbox(DurableOutboxKind::Job, 1, None),
            ],
            states: vec![delayed(1, Some(60))],
            ..Observed::default()
        });

        assert_eq!(
            recorded,
            expected(&[
                (
                    "flektor_durable_outbox_oldest_age_seconds{outbox=flow_control_release}",
                    1_800.0
                ),
                // An unknown outbox age is exported as zero.
                ("flektor_durable_outbox_oldest_age_seconds{outbox=job}", 0.0),
                (
                    "flektor_durable_outbox_pending{outbox=flow_control_release}",
                    2.0
                ),
                ("flektor_durable_outbox_pending{outbox=job}", 1.0),
                ("flektor_host_backlog_pressure{}", 1.0),
                ("flektor_host_backlog_warn_threshold_seconds{}", 300.0),
                ("flektor_queue_delayed_oldest_age_seconds{}", 60.0),
                ("flektor_worker_queue_depth{}", 1.0),
                ("flektor_worker_queue_oldest_age_seconds{}", 60.0),
            ])
        );
    }

    #[test]
    fn a_failed_observation_is_counted() {
        let recorded = observe(Observed {
            queue_fails: true,
            ..Observed::default()
        });

        assert_eq!(
            recorded,
            expected(&[
                ("flektor_durable_backlog_observation_failures_total{}", 1.0),
                ("flektor_host_backlog_warn_threshold_seconds{}", 300.0),
            ])
        );
    }
}

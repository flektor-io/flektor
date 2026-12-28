//! Evidence for the admission backlog signals on a PostgreSQL Host.
//!
//! A flow-control release obligation stays leased, so no relay can drain it, while the Host has
//! no runtime events pending. The obligation's creation time moves it across the thresholds.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use flektor_contracts::domain::context::{NodeContext, ProductScope};
use flektor_contracts::domain::error::{CoreError, ErrorCode};
use flektor_contracts::domain::state::{FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot};
use flektor_contracts::domain::workflow::LimitSet;
use flektor_contracts::host::{HostReadinessHandle, ReadinessReason};
use flektor_contracts::ports::{
    AdminRole, DurableOutboxObservation, EngineMembershipConfig, EngineMembershipPort, QueueHealth,
    QueueHealthStatus, QueueMetric, QueueObservationPort, QueueObservationSnapshot, QueueState,
    QueueStateObservation, ScopeGrant, TimerPort,
};
use flektor_host::embedded_host::ScopedControlCredential;
use flektor_host::host::{
    AdapterBundle, FlektorRuntime, HostBuilder, PersistenceBundle, QueueBundle,
};
use flektor_host::protocol_impl::control::ControlRequestContext;
use flektor_host::protocol_impl::{ControlHost, EmbeddedControlHost, flektor_control_v1 as pb};
use flektor_host::storage_postgres_implementation::{
    PostgresJobOutbox, PostgresJobQueue, PostgresMembership, PostgresStateStore, PostgresStorage,
    PostgresTimer,
};
use flektor_runtime::internal::EngineRuntimeConfig;
use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString,
    Unit, with_local_recorder,
};
use serde_json::json;
use tokio::runtime::Builder;
use tokio::time::{sleep as TimeSleep, timeout as TimeTimeout};

use crate::postgres_terminal_wakeups::{SharedHost, connect, start_database};

/// A delayed age the observer declares it cannot measure.
const UNSUPPORTED: u64 = u64::MAX;
const WAIT: Duration = Duration::from_secs(20);
/// Longer than two sweeps of the default 500 ms maintenance interval.
const TWO_SWEEPS: Duration = Duration::from_millis(1_300);
const OUTBOX_AGE: &str = "flektor_durable_outbox_oldest_age_seconds{outbox=flow_control_release}";
const OUTBOX_PENDING: &str = "flektor_durable_outbox_pending{outbox=flow_control_release}";
const DELAYED_AGE: &str = "flektor_queue_delayed_oldest_age_seconds";
const PRESSURE: &str = "flektor_host_backlog_pressure";
const WARN_THRESHOLD: &str = "flektor_host_backlog_warn_threshold_seconds";
const FAILURES: &str = "flektor_durable_backlog_observation_failures_total";

#[derive(Clone, Default)]
struct Series(Arc<Mutex<BTreeMap<String, f64>>>);

struct SeriesHandle {
    name: String,
    series: Series,
}

impl Series {
    fn values(&self) -> MutexGuard<'_, BTreeMap<String, f64>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn get(&self, name: &str) -> Option<f64> {
        self.values().get(name).copied()
    }

    fn handle(&self, key: &Key) -> Arc<SeriesHandle> {
        let labels = key
            .labels()
            .map(|label| format!("{}={}", label.key(), label.value()))
            .collect::<Vec<_>>();
        let name = if labels.is_empty() {
            key.name().to_owned()
        } else {
            format!("{}{{{}}}", key.name(), labels.join(","))
        };
        Arc::new(SeriesHandle {
            name,
            series: self.clone(),
        })
    }

    async fn wait_for(&self, name: &str, accepts: impl Fn(f64) -> bool) -> f64 {
        TimeTimeout(WAIT, async {
            loop {
                if let Some(value) = self.get(name).filter(|value| accepts(*value)) {
                    return value;
                }
                TimeSleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{name} stayed at {:?}", self.get(name)))
    }
}

impl GaugeFn for SeriesHandle {
    fn increment(&self, value: f64) {
        *self.series.values().entry(self.name.clone()).or_default() += value;
    }

    fn decrement(&self, value: f64) {
        *self.series.values().entry(self.name.clone()).or_default() -= value;
    }

    fn set(&self, value: f64) {
        self.series.values().insert(self.name.clone(), value);
    }
}

impl CounterFn for SeriesHandle {
    fn increment(&self, value: u64) {
        *self.series.values().entry(self.name.clone()).or_default() += value as f64;
    }

    fn absolute(&self, value: u64) {
        self.series.values().insert(self.name.clone(), value as f64);
    }
}

impl Recorder for Series {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(self.handle(key))
    }

    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(self.handle(key))
    }

    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

/// An observer that a deployment injects: PostgreSQL outbox ages plus a controllable delayed job.
struct InjectedObserver {
    outbox: PostgresJobOutbox,
    delayed_age_seconds: AtomicU64,
    unavailable: AtomicBool,
}

impl InjectedObserver {
    fn health() -> QueueHealth {
        QueueHealth {
            provider: "injected".into(),
            status: QueueHealthStatus::Healthy,
            ok: true,
            latency_ms: None,
            last_success_at: None,
            reason: String::new(),
        }
    }
}

#[async_trait]
impl QueueObservationPort for InjectedObserver {
    async fn observe_queue(
        &self,
        _context: &NodeContext,
        queue: &str,
    ) -> Result<QueueObservationSnapshot, CoreError> {
        if self.unavailable.load(Ordering::Relaxed) {
            return Err(CoreError::Message {
                message: "observer unavailable".into(),
            });
        }
        let age = self.delayed_age_seconds.load(Ordering::Relaxed);
        Ok(QueueObservationSnapshot {
            queue: queue.into(),
            provider: "injected".into(),
            observed_at: Utc::now(),
            freshness_seconds: 0,
            states: vec![QueueStateObservation {
                state: QueueState::Delayed,
                depth: u64::from(age > 0),
                bytes: QueueMetric::unsupported(),
                oldest_age_seconds: if age == UNSUPPORTED {
                    QueueMetric::unsupported()
                } else {
                    QueueMetric::supported(age)
                },
            }],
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
        self.outbox.durable_backlog_stats().await
    }
}

struct RunningHost {
    control: Arc<EmbeddedControlHost>,
    readiness: HostReadinessHandle,
    token: String,
    starts: AtomicU64,
}

impl RunningHost {
    /// Composes the PostgreSQL-only profile, plus `observer` when a deployment injects one.
    async fn start(
        dsn: &str,
        observer: Option<Arc<dyn QueueObservationPort>>,
        limits: LimitSet,
    ) -> Self {
        let storage = Arc::new(connect(dsn).await);
        let queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
        let state = Arc::new(PostgresStateStore::new(storage.as_ref().clone()));
        let adapters = AdapterBundle::new()
            .persistence(PersistenceBundle::new(storage.clone()).with_state_store(state))
            .queue(QueueBundle::new(queue.clone(), queue))
            .port(
                "engine_membership",
                Arc::new(
                    PostgresMembership::new(
                        storage.as_ref().clone(),
                        EngineMembershipConfig::default(),
                    )
                    .expect("configure engine membership"),
                ) as Arc<dyn EngineMembershipPort>,
            )
            .port(
                "timer",
                Arc::new(PostgresTimer::new(storage.as_ref().clone())) as Arc<dyn TimerPort>,
            )
            .resource(Arc::new(storage.readiness_resource()));
        let mut builder = HostBuilder::new().builtins_all().limits(limits.clone());
        if let Some(observer) = observer {
            builder = builder.queue_observation(observer);
        }
        let host = builder
            .adapters(adapters)
            .expect("compose durable Host")
            .build()
            .expect("build Host");
        let readiness = host.readiness_handle();
        // The engine reads its limits from the runtime configuration and readiness from the Host
        // builder, so a deployment sets both.
        let mut runtime = FlektorRuntime::from_host_with_runtime_config(
            host,
            EngineRuntimeConfig {
                limits,
                ..EngineRuntimeConfig::host_default()
            },
        )
        .expect("build runtime");
        runtime
            .register_workflow(SharedHost::node_registration(
                "admitted",
                &json!({"operation": "mapping", "input": {"value": 1}}),
            ))
            .await
            .expect("register workflow");
        runtime.serve().expect("start worker and resources");
        let token = "b".repeat(64);
        let control =
            EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("embedded Host");
        control
            .configure_scope_credentials(vec![
                ScopedControlCredential::static_token(
                    token.clone(),
                    vec![ScopeGrant {
                        organization: SharedHost::SCOPE[0].into(),
                        project: None,
                        environment: None,
                        role: AdminRole::WorkflowUser,
                    }],
                )
                .expect("credential"),
            ])
            .expect("scope credentials");
        Self {
            control,
            readiness,
            token,
            starts: AtomicU64::new(0),
        }
    }

    async fn start_is_admitted(&self) -> bool {
        let id = format!("backlog-{}", self.starts.fetch_add(1, Ordering::Relaxed));
        let scope = ProductScope::new(
            SharedHost::SCOPE[0],
            SharedHost::SCOPE[1],
            SharedHost::SCOPE[2],
        )
        .expect("scope");
        let result = self
            .control
            .start_execution(
                ControlRequestContext {
                    authorization: Some(format!("Bearer {}", self.token)),
                },
                pb::StartExecutionRequest {
                    scope: Some(pb::Scope {
                        organization: scope.organization_id,
                        project: scope.project_id,
                        environment: scope.environment,
                    }),
                    request_id: format!("start-{id}"),
                    execution_id: id,
                    run_id: "run-0".into(),
                    input_json: b"{}".to_vec(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: serde_json::to_vec(
                        &FeatureDecisionSnapshot::empty(),
                    )
                    .expect("feature decision snapshot"),
                    registered_workflow_id: "admitted".into(),
                    registered_workflow_version: "1.0.0".into(),
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(_) => true,
            Err(error) => {
                assert!(
                    error.envelope.code == ErrorCode::HostBacklogPressure,
                    "unexpected rejection: {error:?}"
                );
                false
            }
        }
    }

    async fn reasons(&self) -> Vec<ReadinessReason> {
        self.readiness.readiness().await.reasons()
    }
}

async fn hold_release_obligation(storage: &PostgresStorage) {
    sqlx::query(
        "INSERT INTO flektor_flow_control_releases
         (execution_id, run_id, transition_id, created_at, leased_until)
         VALUES ('held-execution', 'run-0', 'terminal', clock_timestamp(),
                 clock_timestamp() + INTERVAL '1 day')",
    )
    .execute(storage.pool())
    .await
    .expect("hold a release obligation");
}

async fn age_obligation(storage: &PostgresStorage, seconds: i32) {
    sqlx::query(
        "UPDATE flektor_flow_control_releases
         SET created_at = clock_timestamp() - make_interval(secs => $1)",
    )
    .bind(f64::from(seconds))
    .execute(storage.pool())
    .await
    .expect("age the release obligation");
}

async fn drain_obligation(storage: &PostgresStorage) {
    sqlx::query("UPDATE flektor_flow_control_releases SET acknowledged_at = clock_timestamp()")
        .execute(storage.pool())
        .await
        .expect("drain the release obligation");
}

fn run_recorded<F: Future<Output = ()>>(scenario: impl FnOnce(Series) -> F) {
    let series = Series::default();
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    with_local_recorder(&series, || runtime.block_on(scenario(series.clone())));
}

#[test]
fn a_postgres_only_host_exports_no_backlog_signal_and_keeps_admitting() {
    run_recorded(|series| async move {
        // Arrange
        let Some((_container, dsn)) = start_database().await else {
            return;
        };
        let storage = connect(&dsn).await;
        hold_release_obligation(&storage).await;
        age_obligation(&storage, 1_805).await;

        // Act
        let host = RunningHost::start(&dsn, None, LimitSet::default()).await;
        TimeSleep(TWO_SWEEPS).await;

        // Assert: the signals are absent, which is different from a healthy zero.
        for name in [
            OUTBOX_AGE,
            OUTBOX_PENDING,
            DELAYED_AGE,
            PRESSURE,
            WARN_THRESHOLD,
        ] {
            assert_eq!(
                series.get(name),
                None,
                "{name} has no source without an observer"
            );
        }
        assert!(host.reasons().await.is_empty());
        assert!(host.start_is_admitted().await);
    });
}

#[test]
fn an_injected_observer_warns_pauses_and_recovers_on_a_held_release_obligation() {
    run_recorded(|series| async move {
        // Arrange
        let Some((_container, dsn)) = start_database().await else {
            return;
        };
        let storage = connect(&dsn).await;
        let observer = Arc::new(InjectedObserver {
            outbox: PostgresJobOutbox::new(connect(&dsn).await),
            delayed_age_seconds: AtomicU64::new(0),
            unavailable: AtomicBool::new(false),
        });
        let host = RunningHost::start(&dsn, Some(observer.clone()), LimitSet::default()).await;

        // Act and assert: a healthy empty queue exports zeros.
        series.wait_for(OUTBOX_PENDING, |value| value == 0.0).await;
        assert_eq!(series.get(OUTBOX_AGE), Some(0.0));
        assert_eq!(series.get(DELAYED_AGE), Some(0.0));
        assert_eq!(series.get(WARN_THRESHOLD), Some(300.0));
        assert_eq!(series.get(PRESSURE), Some(0.0));
        assert_eq!(series.get(FAILURES), None);

        // Below the warning age.
        hold_release_obligation(&storage).await;
        age_obligation(&storage, 290).await;
        series.wait_for(OUTBOX_AGE, |age| age >= 290.0).await;
        assert!(host.reasons().await.is_empty());
        assert!(host.start_is_admitted().await);

        // Past the warning age.
        age_obligation(&storage, 305).await;
        series.wait_for(OUTBOX_AGE, |age| age >= 305.0).await;
        assert_eq!(host.reasons().await, [ReadinessReason::BacklogWarning]);
        assert_eq!(series.get(PRESSURE), Some(0.0));
        assert!(host.start_is_admitted().await);

        // Past the pause age.
        age_obligation(&storage, 1_805).await;
        series.wait_for(PRESSURE, |value| value == 1.0).await;
        assert_eq!(host.reasons().await, [ReadinessReason::AdmissionPaused]);
        assert!(!host.start_is_admitted().await);

        // Draining, still above the warning age: admission stays paused and readiness only warns.
        age_obligation(&storage, 900).await;
        series.wait_for(OUTBOX_AGE, |age| age < 1_000.0).await;
        TimeSleep(TWO_SWEEPS).await;
        assert_eq!(series.get(PRESSURE), Some(1.0));
        assert_eq!(host.reasons().await, [ReadinessReason::BacklogWarning]);
        assert!(!host.start_is_admitted().await);

        // An unavailable observer is counted, and the gauges keep their last values.
        observer.unavailable.store(true, Ordering::Relaxed);
        series.wait_for(FAILURES, |count| count >= 1.0).await;
        assert_eq!(series.get(PRESSURE), Some(1.0));
        observer.unavailable.store(false, Ordering::Relaxed);

        // Drained.
        drain_obligation(&storage).await;
        series.wait_for(PRESSURE, |value| value == 0.0).await;
        assert_eq!(series.get(OUTBOX_PENDING), Some(0.0));
        assert_eq!(series.get(OUTBOX_AGE), Some(0.0));
        assert!(host.reasons().await.is_empty());
        assert!(host.start_is_admitted().await);
        assert_eq!(
            series
                .get("flektor_runtime_event_outbox_pending")
                .unwrap_or_default(),
            0.0
        );

        // The delayed-job fallback applies while no durable outbox is pending.
        observer.delayed_age_seconds.store(1_805, Ordering::Relaxed);
        series.wait_for(PRESSURE, |value| value == 1.0).await;
        assert_eq!(series.get(DELAYED_AGE), Some(1_805.0));
        assert_eq!(series.get(OUTBOX_PENDING), Some(0.0));
        assert_eq!(host.reasons().await, [ReadinessReason::AdmissionPaused]);
        assert!(!host.start_is_admitted().await);
        observer.delayed_age_seconds.store(0, Ordering::Relaxed);
        series.wait_for(PRESSURE, |value| value == 0.0).await;
        assert!(host.start_is_admitted().await);
    });
}

#[test]
fn custom_thresholds_move_the_exported_setting_readiness_and_admission() {
    run_recorded(|series| async move {
        // Arrange
        let Some((_container, dsn)) = start_database().await else {
            return;
        };
        let storage = connect(&dsn).await;
        hold_release_obligation(&storage).await;
        let observer = Arc::new(InjectedObserver {
            outbox: PostgresJobOutbox::new(connect(&dsn).await),
            delayed_age_seconds: AtomicU64::new(UNSUPPORTED),
            unavailable: AtomicBool::new(false),
        });
        let limits = LimitSet {
            backlog_warn_after_ms: 60_000,
            backlog_pause_admission_after_ms: 120_000,
            ..LimitSet::default()
        };
        let host = RunningHost::start(&dsn, Some(observer), limits).await;
        series.wait_for(WARN_THRESHOLD, |value| value == 60.0).await;

        // Act and assert: an unmeasurable delayed age stays absent instead of reading as zero.
        assert_eq!(series.get(DELAYED_AGE), None);
        age_obligation(&storage, 65).await;
        series.wait_for(OUTBOX_AGE, |age| age >= 65.0).await;
        assert_eq!(host.reasons().await, [ReadinessReason::BacklogWarning]);
        assert!(host.start_is_admitted().await);
        age_obligation(&storage, 125).await;
        series.wait_for(PRESSURE, |value| value == 1.0).await;
        assert_eq!(host.reasons().await, [ReadinessReason::AdmissionPaused]);
        assert!(!host.start_is_admitted().await);
        drain_obligation(&storage).await;
        series.wait_for(PRESSURE, |value| value == 0.0).await;
        assert!(host.start_is_admitted().await);
    });
}

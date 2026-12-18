use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock};

use tokio::sync::watch;

use super::{DiagnosticSeverity, HostDiagnosticCode, HostMode, ReadinessDiagnostic};
use super::{ListenerConnectionBudget, ListenerKind};
use crate::domain::context::NodeContext;
use crate::ports::{
    DurableOutboxKind, QueueState, ResourceHealth, ResourceHealthReport, RuntimePorts,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostLifecycleState {
    Built,
    Started,
    Draining,
    Shutdown,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostReadiness {
    pub ready: bool,
    pub lifecycle: HostLifecycleState,
    pub mode: HostMode,
    pub diagnostics: Vec<ReadinessDiagnostic>,
    pub resources: Vec<ResourceHealthReport>,
    #[serde(default)]
    pub listener_connections: BTreeMap<String, usize>,
}

impl HostReadiness {
    /// Returns the bounded categories represented by this readiness snapshot.
    pub fn reasons(&self) -> Vec<ReadinessReason> {
        let mut reasons = Vec::with_capacity(6);
        match self.lifecycle {
            HostLifecycleState::Built => reasons.push(ReadinessReason::LifecycleBuilt),
            HostLifecycleState::Started => {}
            HostLifecycleState::Draining => reasons.push(ReadinessReason::LifecycleDraining),
            HostLifecycleState::Shutdown => reasons.push(ReadinessReason::LifecycleShutdown),
        }
        let has_error =
            |diagnostic: &&ReadinessDiagnostic| diagnostic.severity == DiagnosticSeverity::Error;
        if self
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::BacklogWarning)
        {
            reasons.push(ReadinessReason::BacklogWarning);
        }
        if self
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::PanicStrategyAbort)
        {
            reasons.push(ReadinessReason::PanicStrategyAbort);
        }
        if self
            .diagnostics
            .iter()
            .filter(has_error)
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::MembershipLost)
        {
            reasons.push(ReadinessReason::MembershipLost);
        }
        if self
            .diagnostics
            .iter()
            .filter(has_error)
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::AuthorityUnreachable)
        {
            reasons.push(ReadinessReason::AuthorityUnreachable);
        }
        if self
            .diagnostics
            .iter()
            .filter(has_error)
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::UnhealthyResource)
        {
            reasons.push(ReadinessReason::ResourceUnhealthy);
        }
        if self
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::ProfileCapabilityMissing)
        {
            reasons.push(ReadinessReason::ProfileCapabilityMissing);
        }
        if self
            .diagnostics
            .iter()
            .filter(has_error)
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::ProfileVersionIncompatible)
        {
            reasons.push(ReadinessReason::ProfileVersionIncompatible);
        }
        if self.diagnostics.iter().filter(has_error).any(|diagnostic| {
            !matches!(
                diagnostic.code,
                HostDiagnosticCode::UnhealthyResource
                    | HostDiagnosticCode::MembershipLost
                    | HostDiagnosticCode::AuthorityUnreachable
                    | HostDiagnosticCode::ProfileCapabilityMissing
                    | HostDiagnosticCode::ProfileVersionIncompatible
                    | HostDiagnosticCode::AdmissionPaused
                    | HostDiagnosticCode::Maintenance
            )
        }) {
            reasons.push(ReadinessReason::AdmissionIncomplete);
        }
        if self
            .diagnostics
            .iter()
            .filter(has_error)
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::AdmissionPaused)
        {
            reasons.push(ReadinessReason::AdmissionPaused);
        }
        if self
            .diagnostics
            .iter()
            .filter(has_error)
            .any(|diagnostic| diagnostic.code == HostDiagnosticCode::Maintenance)
        {
            reasons.push(ReadinessReason::Maintenance);
        }
        reasons
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// A bounded readiness category safe to expose across health endpoints.
pub enum ReadinessReason {
    LifecycleBuilt,
    LifecycleDraining,
    LifecycleShutdown,
    MembershipLost,
    AuthorityUnreachable,
    ResourceUnhealthy,
    ProfileCapabilityMissing,
    ProfileVersionIncompatible,
    AdmissionIncomplete,
    AdmissionPaused,
    BacklogWarning,
    Maintenance,
    PanicStrategyAbort,
}

impl ReadinessReason {
    /// Returns the stable external code for this readiness category.
    pub fn code(self) -> &'static str {
        match self {
            Self::LifecycleBuilt => "lifecycle_built",
            Self::LifecycleDraining => "lifecycle_draining",
            Self::LifecycleShutdown => "lifecycle_shutdown",
            Self::MembershipLost => "membership_lost",
            Self::AuthorityUnreachable => "authority_unreachable",
            Self::ResourceUnhealthy => "resource_unhealthy",
            Self::ProfileCapabilityMissing => "profile_capability_missing",
            Self::ProfileVersionIncompatible => "profile_version_incompatible",
            Self::AdmissionIncomplete => "admission_incomplete",
            Self::AdmissionPaused => "admission_paused",
            Self::BacklogWarning => "backlog_warning",
            Self::Maintenance => "maintenance",
            Self::PanicStrategyAbort => "panic_strategy_abort",
        }
    }
}

#[derive(Clone)]
pub struct HostReadinessHandle {
    ports: RuntimePorts,
    mode: HostMode,
    lifecycle: watch::Receiver<HostLifecycleState>,
    diagnostics: Vec<ReadinessDiagnostic>,
    listener_budgets: Arc<RwLock<Vec<ListenerConnectionBudget>>>,
}

impl HostReadinessHandle {
    #[must_use]
    pub fn new(
        ports: RuntimePorts,
        mode: HostMode,
        lifecycle: watch::Receiver<HostLifecycleState>,
        diagnostics: Vec<ReadinessDiagnostic>,
    ) -> Self {
        Self {
            ports,
            mode,
            lifecycle,
            diagnostics,
            listener_budgets: Arc::new(RwLock::new(Vec::new())),
        }
    }

    #[must_use]
    pub fn with_listener_budgets(self, budgets: Vec<ListenerConnectionBudget>) -> Self {
        self.register_listener_budgets(budgets);
        self
    }

    /// Registers listener budgets in the shared Host readiness snapshot.
    pub fn register_listener_budget(&self, budget: ListenerConnectionBudget) {
        self.register_listener_budgets([budget]);
    }

    fn register_listener_budgets(
        &self,
        budgets: impl IntoIterator<Item = ListenerConnectionBudget>,
    ) {
        let mut registered = self
            .listener_budgets
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        for budget in budgets {
            if !registered
                .iter()
                .any(|existing| existing.shares_budget(&budget))
            {
                registered.push(budget);
            }
        }
    }

    /// Returns the latest lifecycle state published by the owning Host.
    pub fn lifecycle_state(&self) -> HostLifecycleState {
        *self.lifecycle.borrow()
    }

    pub async fn readiness(&self) -> HostReadiness {
        let resources = self.ports.resource_health().await;
        let mut diagnostics = self.diagnostics.clone();
        if let Some(observation) = &self.ports.queue_observation {
            match observation
                .observe_queue(&NodeContext::new(), "internal-jobs")
                .await
            {
                Ok(snapshot) => {
                    if snapshot.health.provider == "kafka" && !snapshot.health.ok {
                        diagnostics.push(ReadinessDiagnostic::error(
                            HostDiagnosticCode::UnhealthyResource,
                            "queue",
                            "internal-jobs",
                            "The internal job queue is unavailable",
                            "restore Kafka health before serving work that requires the internal queue",
                        ));
                    }
                    let durable_backlog = observation
                        .observe_durable_outboxes(&NodeContext::new())
                        .await
                        .ok()
                        .and_then(|outboxes| {
                            outboxes
                                .into_iter()
                                .filter(|outbox| outbox.pending > 0)
                                .filter_map(|outbox| {
                                    outbox.oldest_age_seconds.map(|age| (outbox.kind, age))
                                })
                                .max_by_key(|(_, age)| *age)
                        });
                    let (outbox_kind, oldest_age_ms) = durable_backlog
                        .map(|(kind, age)| (kind.as_str(), Some(age.saturating_mul(1_000))))
                        .or_else(|| {
                            snapshot
                                .states
                                .iter()
                                .find(|state| state.state == QueueState::Delayed && state.depth > 0)
                                .and_then(|state| state.oldest_age_seconds.value)
                                .map(|age| {
                                    (
                                        DurableOutboxKind::Job.as_str(),
                                        Some(age.saturating_mul(1_000)),
                                    )
                                })
                        })
                        .unwrap_or((DurableOutboxKind::Job.as_str(), None));
                    if oldest_age_ms.is_some_and(|age| {
                        age >= self.ports.limits.backlog_pause_admission_after_ms
                    }) {
                        diagnostics.push(ReadinessDiagnostic::error(
                            HostDiagnosticCode::AdmissionPaused,
                            "durable-outbox",
                            outbox_kind,
                            "New starts are paused because a durable outbox is delayed",
                            "restore the affected consumer and allow the oldest pending item to drain",
                        ));
                    } else if oldest_age_ms
                        .is_some_and(|age| age >= self.ports.limits.backlog_warn_after_ms)
                    {
                        diagnostics.push(ReadinessDiagnostic::warning(
                            HostDiagnosticCode::BacklogWarning,
                            "durable-outbox",
                            outbox_kind,
                            "The oldest durable outbox item exceeds the warning age",
                            "restore the affected consumer before admission pressure is applied",
                        ));
                    }
                }
                Err(_) => {
                    if observation
                        .deep_health(&NodeContext::new(), "internal-jobs")
                        .await
                        .is_ok_and(|health| health.provider == "kafka" && !health.ok)
                    {
                        diagnostics.push(ReadinessDiagnostic::error(
                            HostDiagnosticCode::UnhealthyResource,
                            "queue",
                            "internal-jobs",
                            "The internal job queue is unavailable",
                            "restore Kafka health before serving work that requires the internal queue",
                        ));
                    }
                }
            }
        }
        for (resource, report) in self.ports.resources.iter().zip(&resources) {
            if report.health == ResourceHealth::Unavailable {
                if let Some(capability) = resource.profile_capability() {
                    diagnostics.push(ReadinessDiagnostic::warning(
                        HostDiagnosticCode::ProfileCapabilityMissing,
                        "profile",
                        capability,
                        format!("profile provider is unavailable for capability {capability}"),
                        "restore the provider before starting workflows that depend on it",
                    ));
                } else {
                    diagnostics.push(ReadinessDiagnostic::error(
                        HostDiagnosticCode::UnhealthyResource,
                        "resource",
                        report.resource.clone(),
                        report.error.clone().unwrap_or_else(|| {
                            format!("resource \"{}\" is unhealthy", report.resource)
                        }),
                        "restore the resource health before serving durable work",
                    ));
                }
            }
        }
        let lifecycle = self.lifecycle_state();
        let ready = lifecycle == HostLifecycleState::Started
            && diagnostics
                .iter()
                .all(|diagnostic| diagnostic.severity != DiagnosticSeverity::Error);
        HostReadiness {
            ready,
            lifecycle,
            mode: self.mode,
            diagnostics,
            resources,
            listener_connections: self.listener_connections(),
        }
    }

    pub fn listener_connections(&self) -> BTreeMap<String, usize> {
        let budgets = self
            .listener_budgets
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let mut current = BTreeMap::new();
        for budget in budgets.iter() {
            let count = budget.current();
            *current
                .entry(budget.kind().as_str().to_owned())
                .or_default() += count;
            if budget.kind() == ListenerKind::Engine {
                *current
                    .entry(ListenerKind::Worker.as_str().to_owned())
                    .or_default() += count;
            }
        }
        current
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};

    use super::{
        DiagnosticSeverity, HostDiagnosticCode, HostLifecycleState, HostMode, HostReadiness,
        HostReadinessHandle, ListenerConnectionBudget, ListenerKind, ReadinessDiagnostic,
        ReadinessReason,
    };
    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::ports::{
        DurableOutboxKind, DurableOutboxObservation, QueueHealth, QueueHealthStatus,
        QueueObservationPort, QueueObservationSnapshot, ResourceHealthReport, ResourceLifecycle,
        RuntimePorts,
    };
    use tokio::sync::watch;

    struct TestBacklogObservation {
        oldest_age_seconds: AtomicU64,
    }

    impl TestBacklogObservation {
        fn queue_health() -> QueueHealth {
            QueueHealth {
                provider: "memory".into(),
                status: QueueHealthStatus::Healthy,
                ok: true,
                latency_ms: Some(0),
                last_success_at: Some(DateTime::<Utc>::UNIX_EPOCH),
                reason: String::new(),
            }
        }
    }

    #[async_trait]
    impl QueueObservationPort for TestBacklogObservation {
        async fn observe_queue(
            &self,
            _context: &NodeContext,
            queue: &str,
        ) -> Result<QueueObservationSnapshot, CoreError> {
            Ok(QueueObservationSnapshot {
                queue: queue.into(),
                provider: "memory".into(),
                observed_at: DateTime::<Utc>::UNIX_EPOCH,
                freshness_seconds: 0,
                states: Vec::new(),
                health: Self::queue_health(),
                labels: BTreeMap::new(),
            })
        }

        async fn deep_health(
            &self,
            _context: &NodeContext,
            _queue: &str,
        ) -> Result<QueueHealth, CoreError> {
            Ok(Self::queue_health())
        }

        async fn observe_durable_outboxes(
            &self,
            _context: &NodeContext,
        ) -> Result<Vec<DurableOutboxObservation>, CoreError> {
            Ok(vec![DurableOutboxObservation {
                kind: DurableOutboxKind::Job,
                pending: 1,
                oldest_age_seconds: Some(self.oldest_age_seconds.load(Ordering::Relaxed)),
            }])
        }
    }

    struct ProfileReadinessResource;

    #[async_trait]
    impl ResourceLifecycle for ProfileReadinessResource {
        fn name(&self) -> &str {
            "profile-provider"
        }

        fn quiesce(&self) {}

        async fn health(&self) -> Result<(), CoreError> {
            Err(CoreError::Message {
                message: "provider unavailable".into(),
            })
        }

        fn profile_capability(&self) -> Option<&'static str> {
            Some("durable_state")
        }
    }

    #[test]
    fn readiness_reasons_include_lifecycle_and_error_categories() {
        // Arrange
        let readiness = HostReadiness {
            ready: false,
            lifecycle: HostLifecycleState::Draining,
            mode: HostMode::Production,
            diagnostics: vec![ReadinessDiagnostic {
                severity: DiagnosticSeverity::Error,
                code: HostDiagnosticCode::UnhealthyResource,
                component: "store".into(),
                selector: "primary".into(),
                message: "unavailable".into(),
                remediation: "restore the store".into(),
                package_id: None,
                operator_kind: None,
            }],
            resources: Vec::<ResourceHealthReport>::new(),
            listener_connections: BTreeMap::new(),
        };

        // Act
        let reasons = readiness.reasons();

        // Assert
        assert_eq!(
            reasons,
            vec![
                ReadinessReason::LifecycleDraining,
                ReadinessReason::ResourceUnhealthy
            ]
        );
        assert_eq!(reasons[0].code(), "lifecycle_draining");
        assert_eq!(reasons[1].code(), "resource_unhealthy");
    }

    #[test]
    fn abort_panic_strategy_is_a_non_blocking_readiness_note() {
        let readiness = HostReadiness {
            ready: true,
            lifecycle: HostLifecycleState::Started,
            mode: HostMode::InMemory,
            diagnostics: vec![ReadinessDiagnostic::warning(
                HostDiagnosticCode::PanicStrategyAbort,
                "process",
                "panic_strategy",
                "operator panics terminate the process",
                "build with panic = unwind or isolate the Host",
            )],
            resources: Vec::new(),
            listener_connections: BTreeMap::new(),
        };

        assert!(readiness.ready);
        assert_eq!(
            readiness.reasons(),
            vec![ReadinessReason::PanicStrategyAbort]
        );
        assert_eq!(
            ReadinessReason::PanicStrategyAbort.code(),
            "panic_strategy_abort"
        );
    }

    #[test]
    fn readiness_reasons_distinguish_lost_membership_from_unreachable_authority() {
        // Arrange
        let readiness = HostReadiness {
            ready: false,
            lifecycle: HostLifecycleState::Started,
            mode: HostMode::Production,
            diagnostics: vec![
                ReadinessDiagnostic::error(
                    HostDiagnosticCode::MembershipLost,
                    "membership",
                    "engine-membership",
                    "The engine membership lease is no longer current",
                    "allow this Host to register with a current engine epoch",
                ),
                ReadinessDiagnostic::error(
                    HostDiagnosticCode::AuthorityUnreachable,
                    "membership",
                    "engine-membership",
                    "The engine membership authority is unreachable",
                    "restore connectivity to the membership authority",
                ),
            ],
            resources: Vec::<ResourceHealthReport>::new(),
            listener_connections: BTreeMap::new(),
        };

        // Act
        let reasons = readiness.reasons();

        // Assert
        assert_eq!(
            reasons,
            vec![
                ReadinessReason::MembershipLost,
                ReadinessReason::AuthorityUnreachable
            ]
        );
        assert_eq!(reasons[0].code(), "membership_lost");
        assert_eq!(reasons[1].code(), "authority_unreachable");
    }

    #[test]
    fn readiness_reasons_preserve_profile_failure_codes() {
        // Arrange
        let readiness = HostReadiness {
            ready: false,
            lifecycle: HostLifecycleState::Started,
            mode: HostMode::Production,
            diagnostics: vec![
                ReadinessDiagnostic {
                    severity: DiagnosticSeverity::Error,
                    code: HostDiagnosticCode::ProfileCapabilityMissing,
                    component: "profile".into(),
                    selector: "execution_authority".into(),
                    message: "required provider missing".into(),
                    remediation: "configure the provider".into(),
                    package_id: None,
                    operator_kind: None,
                },
                ReadinessDiagnostic {
                    severity: DiagnosticSeverity::Error,
                    code: HostDiagnosticCode::ProfileVersionIncompatible,
                    component: "profile".into(),
                    selector: "internal_queue".into(),
                    message: "provider schema version is incompatible".into(),
                    remediation: "install a compatible provider".into(),
                    package_id: None,
                    operator_kind: None,
                },
            ],
            resources: Vec::<ResourceHealthReport>::new(),
            listener_connections: BTreeMap::new(),
        };

        // Act
        let reasons = readiness.reasons();

        // Assert
        assert_eq!(
            reasons,
            vec![
                ReadinessReason::ProfileCapabilityMissing,
                ReadinessReason::ProfileVersionIncompatible,
            ]
        );
        assert_eq!(reasons[0].code(), "profile_capability_missing");
        assert_eq!(reasons[1].code(), "profile_version_incompatible");
    }

    #[test]
    fn readiness_reasons_cover_lifecycle_and_admission_failures() {
        // Arrange
        let readiness = HostReadiness {
            ready: false,
            lifecycle: HostLifecycleState::Built,
            mode: HostMode::Production,
            diagnostics: vec![ReadinessDiagnostic {
                severity: DiagnosticSeverity::Error,
                code: HostDiagnosticCode::MissingPort,
                component: "runtime".into(),
                selector: "execution_store".into(),
                message: "binding missing".into(),
                remediation: "bind the required port".into(),
                package_id: None,
                operator_kind: None,
            }],
            resources: Vec::<ResourceHealthReport>::new(),
            listener_connections: BTreeMap::new(),
        };

        // Act
        let reasons = readiness.reasons();

        // Assert
        assert_eq!(
            reasons,
            vec![
                ReadinessReason::LifecycleBuilt,
                ReadinessReason::AdmissionIncomplete
            ]
        );
        assert_eq!(reasons[0].code(), "lifecycle_built");
        assert_eq!(reasons[1].code(), "admission_incomplete");
        assert!(
            HostReadiness {
                lifecycle: HostLifecycleState::Started,
                ready: true,
                mode: HostMode::Production,
                diagnostics: Vec::new(),
                resources: Vec::new(),
                listener_connections: BTreeMap::new(),
            }
            .reasons()
            .is_empty()
        );
        assert_eq!(
            ReadinessReason::LifecycleShutdown.code(),
            "lifecycle_shutdown"
        );
    }

    #[tokio::test]
    async fn readiness_handle_tracks_the_shared_lifecycle() {
        // Arrange
        let (lifecycle_sender, lifecycle) = watch::channel(HostLifecycleState::Started);
        let handle = HostReadinessHandle::new(
            RuntimePorts::default(),
            HostMode::InMemory,
            lifecycle,
            Vec::new(),
        );

        // Act
        let started = handle.readiness().await;
        lifecycle_sender.send_replace(HostLifecycleState::Draining);
        let draining = handle.readiness().await;

        // Assert
        assert!(started.ready);
        assert_eq!(started.lifecycle, HostLifecycleState::Started);
        assert!(!draining.ready);
        assert_eq!(draining.lifecycle, HostLifecycleState::Draining);
    }

    #[tokio::test]
    async fn host_status_reports_worker_connections_on_the_shared_engine_listener() {
        // Arrange
        let (lifecycle_sender, lifecycle) = watch::channel(HostLifecycleState::Started);
        let budget = ListenerConnectionBudget::new(ListenerKind::Engine, 2);
        let permit = budget.try_acquire().expect("engine connection");
        let handle = HostReadinessHandle::new(
            RuntimePorts::default(),
            HostMode::Production,
            lifecycle,
            Vec::new(),
        )
        .with_listener_budgets(vec![budget]);

        // Act
        let readiness = handle.readiness().await;

        // Assert
        assert_eq!(readiness.listener_connections.get("engine"), Some(&1));
        assert_eq!(readiness.listener_connections.get("worker"), Some(&1));
        drop(permit);
        lifecycle_sender.send_replace(HostLifecycleState::Shutdown);
    }

    #[tokio::test]
    async fn durable_backlog_readiness_warns_pauses_and_recovers() {
        // Arrange
        let observation = Arc::new(TestBacklogObservation {
            oldest_age_seconds: AtomicU64::new(300),
        });
        let queue_observation: Arc<dyn QueueObservationPort> = observation.clone();
        let ports = RuntimePorts {
            queue_observation: Some(queue_observation),
            ..RuntimePorts::default()
        };
        let (_lifecycle_sender, lifecycle) = watch::channel(HostLifecycleState::Started);
        let handle = HostReadinessHandle::new(ports, HostMode::Production, lifecycle, Vec::new());

        // Act: warning threshold, admission-pause threshold, and recovery below warning.
        let warning = handle.readiness().await;
        observation
            .oldest_age_seconds
            .store(1_800, Ordering::Relaxed);
        let paused = handle.readiness().await;
        observation.oldest_age_seconds.store(299, Ordering::Relaxed);
        let recovered = handle.readiness().await;

        // Assert
        assert!(warning.ready);
        assert_eq!(warning.reasons(), vec![ReadinessReason::BacklogWarning]);
        assert!(!paused.ready);
        assert_eq!(paused.reasons(), vec![ReadinessReason::AdmissionPaused]);
        assert!(recovered.ready);
        assert!(recovered.diagnostics.is_empty());
    }

    #[tokio::test]
    async fn unhealthy_profile_provider_keeps_unrelated_host_readiness() {
        // Arrange
        let (lifecycle_sender, lifecycle) = watch::channel(HostLifecycleState::Started);
        let handle = HostReadinessHandle::new(
            RuntimePorts {
                resources: vec![Arc::new(ProfileReadinessResource)],
                ..RuntimePorts::default()
            },
            HostMode::Production,
            lifecycle,
            Vec::new(),
        );
        drop(lifecycle_sender);

        // Act
        let readiness = handle.readiness().await;

        // Assert
        assert!(readiness.ready);
        assert_eq!(
            readiness.diagnostics[0].code,
            HostDiagnosticCode::ProfileCapabilityMissing
        );
        assert_eq!(
            readiness.diagnostics[0].severity,
            DiagnosticSeverity::Warning
        );
        assert!(
            readiness
                .reasons()
                .contains(&ReadinessReason::ProfileCapabilityMissing)
        );
    }
}

use crate::engine_core::host::builder::EventSourceConsumer;
#[cfg(all(feature = "protocol", flektor_host_s3, not(target_arch = "wasm32")))]
use crate::host_archive::HostArchive;
use std::fmt::{Formatter, Result as FmtResult};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

pub use crate::contracts::host::{
    HostLifecycleState, HostMode, HostReadiness, HostReadinessHandle, ReadinessReason,
};
#[cfg(feature = "protocol")]
use crate::contracts::ports::AuthorizationPort;
use crate::contracts::ports::{
    AuthorizationMode, EntityHandlerPort, EntityInvocationPort, EventIngressPort, ExecutionStore,
    ExpressionFunctionConnectorKey, ExpressionFunctionPort, IdGenerator, JobConsumer, JobQueue,
    MetricRecord, MetricsSink, PlacementPort, Registry, ResourceHealthReport, RuntimeEventSource,
    RuntimePorts, SourceBindingRegistryPort, WorkflowCallPort,
};
use crate::contracts::telemetry::{GuardedSink, Metrics, SinkKind};
use crate::core_runtime::execution::TerminalCallback;
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::internal::VolatileExecutionCleanup;
use crate::core_runtime::internal::{
    EngineRuntimeConfig, Orchestrator, WorkerOptions, WorkerResources, panic_strategy_is_unwind,
};
use crate::domain::context::{Clock, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::utils::redact_text;
use crate::domain::workflow::{LimitSet, WorkflowDocument};
use crate::engine_api::WorkflowExtensionRegistry;
use crate::engine_core::host::HostDiagnosticCode;
use crate::engine_core::host::config::HostConfig;
use crate::engine_core::host::diagnostics::{
    DiagnosticSeverity, HostDiagnostic, ReadinessDiagnostic,
};
use crate::engine_core::host::state::HostState;
use crate::engine_core::internal::{
    FunctionResolver, Options as PlannerOptions, WorkflowDocumentValidationExt,
};
use flektor_plugin_sdk::ConnectorPackageManifest;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum HostError {
    #[error(fmt = Self::fmt_usage)]
    Usage(String),
    #[error(fmt = Self::fmt_admission)]
    Admission(String),
}

impl HostError {
    fn fmt_usage(reason: &str, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("host usage error: ")?;
        formatter.write_str(&redact_text(reason))
    }

    fn fmt_admission(reason: &str, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("host admission failed: ")?;
        formatter.write_str(&redact_text(reason))
    }
}

/// Owns resolved host ports and enforces the host lifecycle.
///
/// The lifecycle advances from `Built` to `Started`, then `Draining`, and
/// finally `Shutdown`. `start` performs admission checks; `quiesce` stops
/// admission and quiesces resources; `shutdown` closes resources after
/// quiescing. Worker execution is coordinated by
/// [`FlektorRuntime`](crate::engine_core::host::product::FlektorRuntime).
///
/// # Errors
///
/// Lifecycle methods return [`HostError`] or [`CoreError`] for invalid
/// transitions, failed admission, or resource shutdown failures.
///
/// # Examples
///
/// ```
/// use flektor_host::host::{HostBuilder, HostLifecycleState};
///
/// let mut host = HostBuilder::in_memory().build().unwrap();
/// host.start().unwrap();
/// assert_eq!(host.lifecycle_state(), HostLifecycleState::Started);
/// ```
pub struct Host {
    state: HostState,
    lifecycle: HostLifecycleState,
    lifecycle_tx: watch::Sender<HostLifecycleState>,
    readiness: HostReadinessHandle,
    panic_strategy_warning_emitted: bool,
}

impl Host {
    pub(crate) fn new(state: HostState) -> Self {
        let lifecycle = HostLifecycleState::Built;
        Metrics::host_lifecycle_state(0);
        Metrics::host_admission_state(true);
        let (lifecycle_tx, _) = watch::channel(lifecycle);
        let mut readiness_diagnostics = state.readiness_diagnostics();
        if !panic_strategy_is_unwind() {
            readiness_diagnostics.push(ReadinessDiagnostic::warning(
                HostDiagnosticCode::PanicStrategyAbort,
                "process",
                "panic_strategy",
                "panic strategy is abort; operator panics terminate the process",
                "build the consumer with panic = unwind or use process isolation",
            ));
        }
        let readiness = HostReadinessHandle::new(
            state.ports.clone(),
            state.mode,
            lifecycle_tx.subscribe(),
            readiness_diagnostics,
        );
        Self {
            state,
            lifecycle,
            lifecycle_tx,
            readiness,
            panic_strategy_warning_emitted: false,
        }
    }

    /// The services that installed connector packages need and this Host does not have.
    pub fn package_diagnostics(&self) -> Vec<ReadinessDiagnostic> {
        self.state.package_diagnostics()
    }

    pub fn ports(&self) -> &RuntimePorts {
        &self.state.ports
    }

    #[cfg(feature = "protocol")]
    pub(crate) fn authorization_port(&self) -> Option<&Arc<dyn AuthorizationPort>> {
        self.state.authorization.as_ref()
    }

    pub(crate) fn install_workflow_call_port(&mut self, port: Arc<dyn WorkflowCallPort>) {
        self.state.ports.workflow = Some(port);
    }

    pub(crate) fn install_event_source_port(&mut self, port: Arc<dyn RuntimeEventSource>) {
        self.state.ports.event_source = Some(port);
    }

    pub(crate) fn install_source_binding_registry(
        &mut self,
        port: Arc<dyn SourceBindingRegistryPort>,
    ) {
        self.state.ports.source_bindings = Some(port);
    }

    #[cfg(all(feature = "protocol", flektor_host_s3, not(target_arch = "wasm32")))]
    pub(crate) fn archive(&self) -> Option<&HostArchive> {
        self.state.archive.as_ref()
    }

    /// Turns the pending HTTP ingress settings into a resource that starts with the Host.
    #[cfg(feature = "ingress-http")]
    pub(crate) fn install_http_ingress(&mut self) -> Result<(), CoreError> {
        let Some(settings) = self.state.http_ingress.take() else {
            return Ok(());
        };
        let (Some(source), Some(bindings)) = (
            self.state.ports.event_source.clone(),
            self.state.ports.source_bindings.clone(),
        ) else {
            return Err(CoreError::CapabilityUnavailable {
                capability: "HTTP ingress event source".into(),
            });
        };
        let resource = settings
            .into_resource(source, bindings, &self.readiness)
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        self.state.ports.resources.push(resource);
        Ok(())
    }

    pub(crate) fn install_entity_invocation_port(&mut self, port: Arc<dyn EntityInvocationPort>) {
        self.state.ports.entity_invocation = Some(port);
    }

    pub(crate) fn install_entity_handler_port(&mut self, port: Arc<dyn EntityHandlerPort>) {
        self.state.ports.entity_handler = Some(port);
    }

    pub fn registry(&self) -> &Arc<dyn Registry> {
        &self.state.registry
    }

    pub(crate) fn expression_function_resolver(&self) -> Arc<dyn FunctionResolver> {
        Arc::clone(&self.state.expression_functions)
    }

    pub(crate) fn expression_function_port(&self) -> Option<Arc<dyn ExpressionFunctionPort>> {
        self.state
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .ok()
    }

    pub(crate) fn validate_expression_functions(
        &self,
        document: &WorkflowDocument,
    ) -> Result<(), CoreError> {
        document
            .validate_expression_functions(
                self.state.expression_functions.as_ref(),
                self.expression_function_port().as_deref(),
            )
            .map_err(|report| CoreError::Validation(Box::new(report)))
    }

    pub(crate) fn package_manifests(&self) -> &[ConnectorPackageManifest] {
        &self.state.package_manifests
    }

    pub fn jobs(&self) -> Option<&Arc<dyn JobQueue>> {
        self.state.jobs.as_ref()
    }

    pub fn consumer(&self) -> Option<&Arc<dyn JobConsumer>> {
        self.state.consumer.as_ref()
    }

    pub fn store(&self) -> Option<&Arc<dyn ExecutionStore>> {
        self.state.store.as_ref()
    }

    pub fn is_in_memory(&self) -> bool {
        self.state.mode == HostMode::InMemory
    }

    /// Returns the volatile cleanup coordinator when the Host still routes its in-memory stores.
    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    pub fn volatile_cleanup(&self) -> Option<&Arc<VolatileExecutionCleanup>> {
        self.state.volatile_cleanup.as_ref()
    }

    pub fn clock(&self) -> Option<&Arc<dyn Clock>> {
        self.state.clock.as_ref()
    }

    pub fn event_ingress(&self) -> Option<&Arc<dyn EventIngressPort>> {
        self.state.ports.event_ingress.as_ref()
    }

    /// Returns the intakes of external events that wait for the event source of the Host.
    pub(crate) fn event_consumers(&self) -> &[Arc<dyn EventSourceConsumer>] {
        &self.state.event_consumers
    }

    pub fn event_source(&self) -> Option<&Arc<dyn RuntimeEventSource>> {
        self.state.ports.event_source.as_ref()
    }

    pub fn source_bindings(&self) -> Option<&Arc<dyn SourceBindingRegistryPort>> {
        self.state.ports.source_bindings.as_ref()
    }

    pub fn placement(&self) -> Option<&Arc<dyn PlacementPort>> {
        self.state.placement.as_ref()
    }

    pub fn id_generator(&self) -> Option<&Arc<dyn IdGenerator>> {
        self.state.id_generator.as_ref()
    }

    fn worker_options(&self, config: &EngineRuntimeConfig) -> Result<WorkerOptions, CoreError> {
        let store = self
            .state
            .store
            .clone()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "ExecutionStore".into(),
            })?;
        let queue = self
            .state
            .jobs
            .clone()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "JobQueue".into(),
            })?;
        let consumer =
            self.state
                .consumer
                .clone()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "JobConsumer".into(),
                })?;
        let resources = WorkerResources {
            queue,
            consumer,
            store,
            cache: self.state.ports.cache.clone(),
            registry: self.state.registry.clone(),
            clock: self.state.clock.clone(),
            id_gen: self.state.id_generator.clone(),
            ports: self.state.ports.clone(),
            authorization: self
                .state
                .authorization
                .clone()
                .map(AuthorizationMode::Protected)
                .unwrap_or_default(),
            placement: self.state.placement.clone(),
            planner: PlannerOptions {
                function_resolver: Arc::clone(&self.state.expression_functions),
                ..PlannerOptions::default()
            },
        };
        Ok(WorkerOptions::from_config(config, resources))
    }

    pub(crate) fn durable_orchestrator_with_config_and_workflow_extensions(
        &self,
        runtime_config: &EngineRuntimeConfig,
        workflow_extensions: WorkflowExtensionRegistry,
        on_terminal: Option<TerminalCallback>,
    ) -> Result<Orchestrator, CoreError> {
        let mut options = self.worker_options(runtime_config)?;
        options.on_terminal = on_terminal;
        options
            .apply_runtime_config(runtime_config)
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
        Orchestrator::new_with_workflow_extensions_and_identity(
            options,
            workflow_extensions,
            self.state.engine_identity.clone(),
        )
    }

    pub fn lifecycle_state(&self) -> HostLifecycleState {
        self.lifecycle
    }

    pub fn readiness_handle(&self) -> HostReadinessHandle {
        self.readiness.clone()
    }

    /// Returns the limits the composer set, or `None` when the Host keeps the port default.
    pub(crate) fn declared_limits(&self) -> Option<&LimitSet> {
        self.state
            .limits_declared
            .then_some(&self.state.ports.limits)
    }

    pub fn config(&self) -> HostConfig {
        self.state.declared_config()
    }

    pub async fn resource_health(&self) -> Vec<ResourceHealthReport> {
        self.state.ports.resource_health().await
    }

    pub fn metrics(&self) -> Option<&Arc<dyn MetricsSink>> {
        self.state.metrics.as_ref()
    }

    pub async fn emit_metric(&self, context: &NodeContext, record: MetricRecord) {
        if let Some(metrics) = &self.state.metrics {
            let _emitted = GuardedSink::emit(
                SinkKind::Metrics,
                self.state.ports.telemetry_sink_timeout,
                metrics.emit(context, record),
            )
            .await;
        }
    }

    pub async fn readiness(&self) -> HostReadiness {
        self.readiness.readiness().await
    }

    pub fn check(&mut self, document: &WorkflowDocument) -> Vec<HostDiagnostic> {
        let diagnostics = self.admission(document);
        self.state.record_admission(document);
        diagnostics
    }

    pub(crate) fn admission(&self, document: &WorkflowDocument) -> Vec<HostDiagnostic> {
        self.state.admission(document)
    }

    pub fn start(&mut self) -> Result<(), HostError> {
        if self.lifecycle != HostLifecycleState::Built {
            return Err(HostError::Usage(format!(
                "host cannot start from {:?}",
                self.lifecycle
            )));
        }
        if !panic_strategy_is_unwind() && !self.panic_strategy_warning_emitted {
            tracing::warn!(
                event = "host_panic_strategy_abort",
                panic_strategy = "abort",
                "operator panics terminate the host process"
            );
            self.panic_strategy_warning_emitted = true;
        }
        // Check readiness before starting resources or changing state so a
        // failed start remains retryable from the same Built state.
        let mut diagnostics = self.state.readiness_diagnostics();
        if self.state.admitted.is_empty() {
            diagnostics.retain(|diagnostic| {
                !matches!(
                    diagnostic.code,
                    HostDiagnosticCode::MissingExecutionStore
                        | HostDiagnosticCode::MissingJobQueue
                        | HostDiagnosticCode::MissingJobConsumer
                )
            });
        }
        let failures = diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
            .map(|diagnostic| format!("{}: {}", diagnostic.code.as_str(), diagnostic.message))
            .collect::<Vec<_>>();
        if !failures.is_empty() {
            return Err(HostError::Admission(failures.join("; ")));
        }
        for (index, resource) in self.state.ports.resources.iter().enumerate() {
            if resource.start().is_err() {
                for started in self.state.ports.resources.iter().take(index + 1).rev() {
                    started.quiesce();
                }
                return Err(HostError::Admission("host resource failed to start".into()));
            }
        }
        self.set_lifecycle(HostLifecycleState::Started);
        Ok(())
    }

    pub fn quiesce(&mut self) -> Result<(), HostError> {
        if self.lifecycle == HostLifecycleState::Built {
            return Err(HostError::Usage("host must start before quiesce".into()));
        }
        if self.lifecycle == HostLifecycleState::Draining
            || self.lifecycle == HostLifecycleState::Shutdown
        {
            return Ok(());
        }
        for resource in self.state.ports.resources.iter().rev() {
            resource.quiesce();
        }
        self.set_lifecycle(HostLifecycleState::Draining);
        Ok(())
    }

    pub async fn shutdown(&mut self, deadline: Duration) -> Result<(), CoreError> {
        if self.lifecycle != HostLifecycleState::Draining {
            return Err(CoreError::Message {
                message: "host shutdown requires a prior quiesce".into(),
            });
        }
        for resource in self.state.ports.resources.iter().rev() {
            resource.shutdown(deadline).await?;
        }
        self.set_lifecycle(HostLifecycleState::Shutdown);
        Ok(())
    }

    fn set_lifecycle(&mut self, lifecycle: HostLifecycleState) {
        self.lifecycle = lifecycle;
        Metrics::host_lifecycle_state(match lifecycle {
            HostLifecycleState::Built => 0,
            HostLifecycleState::Started => 1,
            HostLifecycleState::Draining => 2,
            HostLifecycleState::Shutdown => 3,
        });
        self.lifecycle_tx.send_replace(lifecycle);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration;

    use super::{HostLifecycleState, ReadinessReason};
    use crate::contracts::ports::ResourceLifecycle;
    use crate::core_runtime::internal::{EngineIdentityOptions, EngineRuntimeConfig};
    use crate::domain::error::CoreError;
    use crate::engine_core::host::builder::HostBuilder;
    use async_trait::async_trait;

    struct LifecycleProbe {
        starts: AtomicUsize,
        quiesces: AtomicUsize,
        shutdowns: AtomicUsize,
        fail_start: bool,
    }

    impl LifecycleProbe {
        fn new(fail_start: bool) -> Self {
            Self {
                starts: AtomicUsize::new(0),
                quiesces: AtomicUsize::new(0),
                shutdowns: AtomicUsize::new(0),
                fail_start,
            }
        }
    }

    #[async_trait]
    impl ResourceLifecycle for LifecycleProbe {
        fn start(&self) -> Result<(), CoreError> {
            self.starts.fetch_add(1, Ordering::Relaxed);
            if self.fail_start {
                return Err(CoreError::Queue {
                    reason: "resource start failed".into(),
                });
            }
            Ok(())
        }

        fn quiesce(&self) {
            self.quiesces.fetch_add(1, Ordering::Relaxed);
        }

        async fn shutdown(&self, _deadline: Duration) -> Result<(), CoreError> {
            self.shutdowns.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    const SOURCE: &str = include_str!("host_state.rs");

    #[test]
    fn hosts_keep_independent_engine_identity_options() {
        let first = EngineIdentityOptions::new("cluster-a", Some("pod-a".into()), "digest-a", 20);
        let second = EngineIdentityOptions::new("cluster-b", Some("pod-b".into()), "digest-b", 30);

        let first_host = HostBuilder::in_memory()
            .engine_identity_options(first)
            .build()
            .expect("first host builds");
        let second_host = HostBuilder::in_memory()
            .engine_identity_options(second)
            .build()
            .expect("second host builds");

        assert_eq!(first_host.state.engine_identity.cluster_id(), "cluster-a");
        assert_eq!(first_host.state.engine_identity.pod_uid(), Some("pod-a"));
        assert_eq!(
            first_host.state.engine_identity.contract_digest(),
            "digest-a"
        );
        assert_eq!(
            first_host
                .state
                .engine_identity
                .membership_safety_margin_percent(),
            20
        );
        assert_eq!(second_host.state.engine_identity.cluster_id(), "cluster-b");
        assert_eq!(second_host.state.engine_identity.pod_uid(), Some("pod-b"));
        assert_eq!(
            second_host.state.engine_identity.contract_digest(),
            "digest-b"
        );
        assert_eq!(
            second_host
                .state
                .engine_identity
                .membership_safety_margin_percent(),
            30
        );
    }

    #[test]
    fn host_default_worker_options_use_the_managed_concurrency_default() {
        // Arrange
        let host = HostBuilder::in_memory().build().expect("in-memory host");

        // Act
        let options = host
            .worker_options(&EngineRuntimeConfig::host_default())
            .expect("worker options");

        // Assert
        assert_eq!(
            options.concurrency,
            EngineRuntimeConfig::host_default().worker.concurrency
        );
        assert_eq!(options.claim_lease, Duration::from_secs(30));
        assert_eq!(options.owner_id, "flektor-runtime");
        assert_eq!(options.delivery_retry_delay, Duration::from_millis(200));
        assert_eq!(options.shutdown_grace, Duration::from_secs(5));
        assert!(options.worker_descriptor.is_none());
    }

    #[test]
    fn host_state_contains_no_worker_default_literals() {
        // Arrange
        let production = SOURCE
            .split_once("#[cfg(test)]\nmod tests")
            .map_or(SOURCE, |(production, _)| production);
        let literals = [
            "concurrency: 1",
            "Duration::from_secs(30)",
            "\"flektor-runtime\"",
            "Duration::from_millis(200)",
            "Duration::from_secs(5)",
        ];

        // Act
        let found = literals
            .iter()
            .filter(|literal| production.contains(**literal))
            .collect::<Vec<_>>();

        // Assert
        assert!(found.is_empty(), "worker default literals found: {found:?}");
    }

    #[tokio::test]
    async fn readiness_handle_reflects_draining_and_shutdown_after_creation() {
        // Arrange
        let mut host = HostBuilder::in_memory().build().expect("in-memory host");
        host.start().expect("start host");
        let readiness = host.readiness_handle();

        // Act
        host.quiesce().expect("quiesce host");
        let draining = readiness.readiness().await;
        host.shutdown(Duration::ZERO).await.expect("shutdown host");
        let shutdown = readiness.readiness().await;

        // Assert
        assert_eq!(draining.lifecycle, HostLifecycleState::Draining);
        assert!(!draining.ready);
        assert_eq!(shutdown.lifecycle, HostLifecycleState::Shutdown);
        assert!(!shutdown.ready);
    }

    #[tokio::test]
    async fn ready_requires_started_lifecycle_and_no_error_diagnostics() {
        // Arrange
        let mut host = HostBuilder::in_memory().build().expect("in-memory host");
        let built = host.readiness_handle().readiness().await;

        // Act
        host.start().expect("start host");
        let started = host.readiness_handle().readiness().await;

        // Assert
        assert!(!built.ready);
        assert_eq!(built.reasons(), vec![ReadinessReason::LifecycleBuilt]);
        assert!(started.ready);
        assert!(started.reasons().is_empty());
    }

    #[tokio::test]
    async fn host_starts_quiesces_and_shuts_down_managed_resources() {
        // Arrange
        let resource = Arc::new(LifecycleProbe::new(false));
        let mut host = HostBuilder::in_memory()
            .resource(resource.clone())
            .build()
            .expect("build host");

        // Act
        host.start().expect("start host resources");
        host.quiesce().expect("quiesce host resources");
        host.shutdown(Duration::ZERO)
            .await
            .expect("shutdown host resources");

        // Assert
        assert_eq!(resource.starts.load(Ordering::Relaxed), 1);
        assert_eq!(resource.quiesces.load(Ordering::Relaxed), 1);
        assert_eq!(resource.shutdowns.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn host_quiesces_started_resources_when_a_later_start_fails() {
        // Arrange
        let first = Arc::new(LifecycleProbe::new(false));
        let failing = Arc::new(LifecycleProbe::new(true));
        let mut host = HostBuilder::in_memory()
            .resource(first.clone())
            .resource(failing.clone())
            .build()
            .expect("build host");

        // Act
        let result = host.start();

        // Assert
        assert!(result.is_err());
        assert_eq!(host.lifecycle_state(), HostLifecycleState::Built);
        assert_eq!(first.starts.load(Ordering::Relaxed), 1);
        assert_eq!(first.quiesces.load(Ordering::Relaxed), 1);
        assert_eq!(failing.starts.load(Ordering::Relaxed), 1);
        assert_eq!(failing.quiesces.load(Ordering::Relaxed), 1);
    }
}

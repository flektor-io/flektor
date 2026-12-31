//! Typed adapter bundles and installers accepted by the host builder.

use crate::CapabilityBinding;
#[cfg(feature = "audit")]
use crate::business_audit::BusinessAudit;
use crate::contracts::durable::{ExecutionCommandPort, InvocationPort};
use crate::contracts::entity::{EntityCommandOutboxPort, EntityInboxPort};
use crate::contracts::ports::ConnectorKey;
use crate::contracts::ports::{
    ArtifactStorePort, AssetResolverPort, BatchBufferPort, BlobStorePort, CacheControlPort,
    CacheProvider, CircuitBreakerStore, ConfigProvider, DurableActivationConnectorKey,
    DurableActivationPort, DurablePromisePort, EngineMembershipConnectorKey, EngineMembershipPort,
    EntityHandlerPort, EntityInvocationPort, EntityStorePort, EventIngressPort, EventPort,
    ExecutionAuditBegin, ExecutionAuditCompletion, ExecutionAuditError, ExecutionAuditPort,
    ExecutionAuditReceipt, FlowControlStorePort, HumanTaskPort, LockPort, LogSink, MetricsSink,
    PersistenceCapabilities, QuarantineStorePort, QueueObservationPort, ResourceLifecycle,
    RuntimeEventSink, RuntimeEventSource, RuntimePort, RuntimePorts, RuntimeProfilePort,
    ScheduleStoreConnectorKey, ScheduleStorePort, SchedulerAdapter, SchemaResolverPort,
    SecretProvider, SecretStorePort, SourceBindingRegistryPort, StateStorePort,
    TOOL_PROVISIONING_PORT_NAME, TimerPort, ToolProvisioningPort, WorkflowCallPort,
    WorkflowCircuitBreakerStore,
};
use crate::contracts::ports::{DURABLE_ACTIVATION_PORT_NAME, SCHEDULE_STORE_PORT_NAME};
use crate::core_runtime::internal::ExecutionAuditConfig;
use crate::domain::context::{Clock, NodeContext};
use crate::domain::error::CoreError;
use crate::engine_core::host::builder::HostBuilder;
use crate::engine_core::host::observability::ObservabilityBundle;
use crate::engine_core::host::persistence::PersistenceBundle;
use crate::engine_core::host::queue::QueueBundle;
#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
use crate::host_archive::HostArchive;
#[cfg(feature = "ingress-http")]
use crate::ingress_http::HttpIngressSettings;
#[cfg(feature = "postgres")]
use crate::storage_postgres_implementation::PostgresStorage;
use async_trait::async_trait;
use flektor_plugin_sdk::ConnectorPackage;
use std::any::Any;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::sync::SemaphorePermit as SyncSemaphorePermit;
use tokio::time::timeout;

/// Adapter that installs one named port into a Host builder.
pub trait HostPort: Any + Send + Sync + 'static {
    /// Returns the stable Host configuration name for this port.
    fn wire_name(&self) -> &str;
    /// Installs the adapter's ports into the builder.
    fn install(self: Arc<Self>, ports: &mut RuntimePorts) -> Result<(), CoreError>;
}

pub type HostBuildError = CoreError;

/// A managed intake of external events that feeds the event source of the Host.
///
/// The Host creates its event source after it installs the adapters, so it attaches the consumer
/// before it starts any resource.
pub trait EventSourceConsumer: ResourceLifecycle {
    /// Gives the consumer the ports that it delivers to.
    fn attach(
        &self,
        source: Arc<dyn RuntimeEventSource>,
        bindings: Arc<dyn SourceBindingRegistryPort>,
        quarantine: Arc<dyn QuarantineStorePort>,
    ) -> Result<(), CoreError>;
}

/// Coordinates resource closure across the Host and its runtime worker lifecycles.
pub(super) struct ManagedResourceLifecycle {
    resource: Arc<dyn ResourceLifecycle>,
    quiesced: AtomicBool,
    shutdown: AtomicBool,
}

impl ManagedResourceLifecycle {
    pub(super) fn new(resource: Arc<dyn ResourceLifecycle>) -> Self {
        Self {
            resource,
            quiesced: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
        }
    }
}

#[async_trait]
impl ResourceLifecycle for ManagedResourceLifecycle {
    fn start(&self) -> Result<(), CoreError> {
        self.quiesced.store(false, Ordering::Release);
        self.shutdown.store(false, Ordering::Release);
        self.resource.start()
    }

    fn name(&self) -> &str {
        self.resource.name()
    }

    fn quiesce(&self) {
        if !self.quiesced.swap(true, Ordering::AcqRel) {
            self.resource.quiesce();
        }
    }

    async fn health(&self) -> Result<(), CoreError> {
        self.resource.health().await
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.resource.shutdown(deadline).await
    }
}

pub(super) type PortInstaller =
    Box<dyn FnOnce(HostBuilder) -> Result<HostBuilder, CoreError> + Send + 'static>;

/// Groups adapters by the responsibility they provide to a host.
///
/// Storage, queues, and observability stay separate. Other typed runtime ports,
/// connector packages, and managed resources can be added to the same bundle.
/// Installing one family does not imply the guarantees of another; the host
/// validates each required port during [`HostBuilder::build`].
///
/// # Examples
///
/// ```
/// use flektor_host::host::{AdapterBundle, HostBuilder};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let host = HostBuilder::in_memory()
///     .adapters(AdapterBundle::new())?
///     .build()?;
/// let _host = host;
/// # Ok(())
/// # }
/// ```
#[derive(Default)]
pub struct AdapterBundle {
    pub(super) persistence: Option<PersistenceBundle>,
    pub(super) queue: Option<QueueBundle>,
    pub(super) observability: Option<ObservabilityBundle>,
    pub(super) ports: Vec<PortInstaller>,
    pub(super) port_names: Vec<String>,
    pub(super) packages: Vec<Box<dyn ConnectorPackage>>,
    pub(super) resources: Vec<Arc<dyn ResourceLifecycle>>,
    pub(super) event_consumers: Vec<Arc<dyn EventSourceConsumer>>,
    pub(super) execution_audit: Option<Arc<dyn ExecutionAuditPort>>,
    pub(super) execution_audit_config: ExecutionAuditConfig,
    capabilities: Vec<CapabilityBinding>,
    #[cfg(feature = "postgres")]
    postgres_storage: Option<PostgresStorage>,
    #[cfg(feature = "audit")]
    business_audit: Option<BusinessAudit>,
    #[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
    pub(super) archive: Option<HostArchive>,
    #[cfg(feature = "ingress-http")]
    pub(super) http_ingress: Option<HttpIngressSettings>,
}

pub(super) struct BoundedExecutionAuditPort {
    inner: Arc<dyn ExecutionAuditPort>,
    permits: Arc<Semaphore>,
    config: ExecutionAuditConfig,
}

impl BoundedExecutionAuditPort {
    pub(super) fn new(inner: Arc<dyn ExecutionAuditPort>, config: ExecutionAuditConfig) -> Self {
        Self {
            inner,
            permits: Arc::new(Semaphore::new(config.max_in_flight.max(1))),
            config,
        }
    }

    async fn acquire(
        &self,
        context: &NodeContext,
    ) -> Result<SyncSemaphorePermit<'_>, ExecutionAuditError> {
        tokio::select! {
            () = context.cancellation.cancelled() => {
                Err(ExecutionAuditError::terminal("AUDIT_CANCELLED"))
            }
            permit = self.permits.acquire() => permit.map_err(|_| {
                ExecutionAuditError::retryable("AUDIT_UNAVAILABLE")
            }),
        }
    }
}

#[async_trait]
impl ExecutionAuditPort for BoundedExecutionAuditPort {
    fn begin_enabled(&self) -> bool {
        self.config.begin
    }

    async fn begin(
        &self,
        context: &NodeContext,
        record: ExecutionAuditBegin,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        let _permit = self.acquire(context).await?;
        let mut last_error = ExecutionAuditError::retryable("AUDIT_UNAVAILABLE");
        for attempt in 0..self.config.max_attempts.max(1) {
            let result = tokio::select! {
                () = context.cancellation.cancelled() => {
                    return Err(ExecutionAuditError::terminal("AUDIT_CANCELLED"));
                }
                result = timeout(Duration::from_millis(self.config.timeout_ms), self.inner.begin(context, record.clone())) => result,
            };
            match result {
                Ok(Ok(receipt)) => return Ok(receipt),
                Ok(Err(error)) if !error.retryable => return Err(error),
                Ok(Err(error)) => last_error = error,
                Err(_) => last_error = ExecutionAuditError::retryable("AUDIT_TIMEOUT"),
            }
            if attempt + 1 == self.config.max_attempts.max(1) {
                break;
            }
        }
        Err(last_error)
    }

    async fn complete(
        &self,
        context: &NodeContext,
        record: ExecutionAuditCompletion,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        let _permit = self.acquire(context).await?;
        let mut last_error = ExecutionAuditError::retryable("AUDIT_UNAVAILABLE");
        for attempt in 0..self.config.max_attempts.max(1) {
            let result = tokio::select! {
                () = context.cancellation.cancelled() => {
                    return Err(ExecutionAuditError::terminal("AUDIT_CANCELLED"));
                }
                result = timeout(Duration::from_millis(self.config.timeout_ms), self.inner.complete(context, record.clone())) => result,
            };
            match result {
                Ok(Ok(receipt)) => return Ok(receipt),
                Ok(Err(error)) if !error.retryable => return Err(error),
                Ok(Err(error)) => last_error = error,
                Err(_) => last_error = ExecutionAuditError::retryable("AUDIT_TIMEOUT"),
            }
            if attempt + 1 == self.config.max_attempts.max(1) {
                break;
            }
        }
        Err(last_error)
    }
}

impl AdapterBundle {
    /// Creates an empty bundle of Host adapters and managed resources.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the durable persistence adapters used by this Host.
    pub fn persistence(mut self, bundle: PersistenceBundle) -> Self {
        self.persistence = Some(bundle);
        self
    }

    /// Adds queue adapters used by this Host.
    pub fn queue(mut self, bundle: QueueBundle) -> Self {
        self.queue = Some(bundle);
        self
    }

    /// Adds the Host observability adapters.
    pub fn observability(mut self, bundle: ObservabilityBundle) -> Self {
        self.observability = Some(bundle);
        self
    }

    /// Installs the host-owned execution audit adapter for stateless executions.
    pub fn execution_audit(mut self, adapter: Arc<dyn ExecutionAuditPort>) -> Self {
        self.port_names.push("execution_audit".into());
        self.execution_audit = Some(adapter);
        self
    }

    #[doc(hidden)]
    pub fn configure_execution_audit(&mut self, config: ExecutionAuditConfig) {
        self.execution_audit_config = config;
    }

    /// Adds a connector or infrastructure port adapter by its wire name.
    pub fn port<P>(mut self, kind: impl Into<String>, adapter: Arc<P>) -> Self
    where
        P: HostPort + ?Sized,
    {
        let kind = kind.into();
        self.port_names.push(kind.clone());
        self.ports
            .push(Box::new(move |builder| builder.port(&kind, adapter)));
        self
    }

    /// Adds an adapter for a port that a connector key names.
    pub fn connector_port<K: ConnectorKey>(mut self, adapter: Arc<K::Port>) -> Self {
        self.port_names.push(K::NAME.to_owned());
        self.ports.push(Box::new(move |builder| {
            Ok(builder.connector_port::<K>(adapter))
        }));
        self
    }

    #[doc(hidden)]
    pub fn profile_has_queue_bundle(&self) -> bool {
        self.queue.is_some()
    }

    #[doc(hidden)]
    pub fn profile_persistence_capabilities(&self) -> Option<PersistenceCapabilities> {
        self.persistence
            .as_ref()
            .map(|bundle| bundle.execution_store.capabilities())
    }

    #[doc(hidden)]
    pub fn profile_has_port(&self, kind: &str) -> bool {
        self.port_names.iter().any(|name| name == kind)
    }

    /// Binds a capability that a selected adapter provides.
    pub fn capability(mut self, binding: CapabilityBinding) -> Self {
        self.capabilities.push(binding);
        self
    }

    /// Removes the capability bindings, for the Host that registers them.
    #[doc(hidden)]
    pub fn take_capabilities(&mut self) -> Vec<CapabilityBinding> {
        mem::take(&mut self.capabilities)
    }

    /// Keeps the durable storage for the adapters that share its pool.
    #[cfg(feature = "postgres")]
    #[doc(hidden)]
    pub fn postgres_storage(mut self, storage: PostgresStorage) -> Self {
        self.postgres_storage = Some(storage);
        self
    }

    #[cfg(feature = "postgres")]
    #[doc(hidden)]
    pub fn configured_postgres_storage(&self) -> Option<&PostgresStorage> {
        self.postgres_storage.as_ref()
    }

    /// Records the business audit of the Host.
    #[cfg(feature = "audit")]
    #[doc(hidden)]
    pub fn business_audit(mut self, audit: BusinessAudit) -> Self {
        self.business_audit = Some(audit);
        self
    }

    /// Returns the business audit, when the Host selected it.
    #[cfg(feature = "audit")]
    pub fn configured_business_audit(&self) -> Option<&BusinessAudit> {
        self.business_audit.as_ref()
    }

    /// Records the execution archive of the Host.
    #[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
    #[doc(hidden)]
    pub fn archive(mut self, archive: HostArchive) -> Self {
        self.archive = Some(archive);
        self
    }

    /// Returns the execution archive, when the Host composed it.
    #[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
    pub fn configured_archive(&self) -> Option<&HostArchive> {
        self.archive.as_ref()
    }

    /// Adds a connector package to the Host composition.
    pub fn connector_package(mut self, package: Box<dyn ConnectorPackage>) -> Self {
        self.packages.push(package);
        self
    }

    /// Registers an intake of external events. It is also a managed resource.
    pub fn event_consumer(mut self, consumer: Arc<dyn EventSourceConsumer>) -> Self {
        self.event_consumers.push(Arc::clone(&consumer));
        self.resource(consumer)
    }

    /// Adds the HTTP ingress listener that the Host runtime opens when it starts.
    #[cfg(feature = "ingress-http")]
    pub fn http_ingress(mut self, settings: HttpIngressSettings) -> Self {
        self.http_ingress = Some(settings);
        self
    }

    /// Registers a resource that is closed during runtime shutdown.
    pub fn resource(mut self, resource: Arc<dyn ResourceLifecycle>) -> Self {
        if !self
            .resources
            .iter()
            .any(|registered| Arc::ptr_eq(registered, &resource))
        {
            self.resources.push(resource);
        }
        self
    }

    #[cfg(feature = "protocol")]
    #[doc(hidden)]
    pub fn merge_stateless_extensions(
        &mut self,
        mut extensions: AdapterBundle,
    ) -> Result<(), CoreError> {
        if extensions.has_execution_adapters() {
            return Err(CoreError::InvalidCommand {
                reason: "stateless extension bundle contains execution storage".into(),
            });
        }
        if self.observability.is_some() && extensions.observability.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "duplicate observability adapter bundle".into(),
            });
        }
        if self.execution_audit.is_some() && extensions.execution_audit.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "duplicate execution audit adapter".into(),
            });
        }
        if self.execution_audit.is_none() {
            self.execution_audit_config = extensions.execution_audit_config;
        }
        self.execution_audit = self
            .execution_audit
            .take()
            .or(extensions.execution_audit.take());
        self.observability = self
            .observability
            .take()
            .or(extensions.observability.take());
        self.event_consumers.append(&mut extensions.event_consumers);
        self.ports.append(&mut extensions.ports);
        self.capabilities.append(&mut extensions.capabilities);
        self.port_names.append(&mut extensions.port_names);
        self.packages.append(&mut extensions.packages);
        #[cfg(feature = "ingress-http")]
        {
            self.http_ingress = self.http_ingress.take().or(extensions.http_ingress.take());
        }
        for resource in extensions.resources {
            if !self
                .resources
                .iter()
                .any(|registered| Arc::ptr_eq(registered, &resource))
            {
                self.resources.push(resource);
            }
        }
        Ok(())
    }

    #[cfg(feature = "protocol")]
    #[doc(hidden)]
    pub fn has_execution_adapters(&self) -> bool {
        self.persistence.is_some() || self.queue.is_some()
    }

    #[cfg(feature = "protocol")]
    #[doc(hidden)]
    pub fn package_ids(&self) -> impl Iterator<Item = &str> {
        self.packages
            .iter()
            .map(|package| package.manifest().package_id.as_str())
    }

    #[cfg(feature = "protocol")]
    #[doc(hidden)]
    pub fn packages(&self) -> impl Iterator<Item = &dyn ConnectorPackage> {
        self.packages.iter().map(Box::as_ref)
    }
}

macro_rules! host_port {
    ($kind:ident, $field:ident, $trait:ty) => {
        impl HostPort for $trait {
            fn wire_name(&self) -> &str {
                RuntimePort::$kind.as_str()
            }

            fn install(self: Arc<Self>, ports: &mut RuntimePorts) -> Result<(), CoreError> {
                ports.$field = Some(self);
                Ok(())
            }
        }
    };
}

host_port!(Control, control, dyn ExecutionCommandPort);
host_port!(Invocations, invocations, dyn InvocationPort);
host_port!(Lock, lock, dyn LockPort);
host_port!(Cache, cache, dyn CacheProvider);
host_port!(CacheControl, cache_control, dyn CacheControlPort);
host_port!(CircuitBreaker, circuit_breaker, dyn CircuitBreakerStore);
host_port!(
    WorkflowCircuitBreaker,
    workflow_circuit_breaker,
    dyn WorkflowCircuitBreakerStore
);
host_port!(Workflow, workflow, dyn WorkflowCallPort);
host_port!(Timer, timer, dyn TimerPort);
host_port!(Scheduler, scheduler, dyn SchedulerAdapter);
host_port!(State, state, dyn StateStorePort);
host_port!(FlowControl, flow_control, dyn FlowControlStorePort);
host_port!(Events, events, dyn EventPort);
host_port!(EventIngress, event_ingress, dyn EventIngressPort);
host_port!(EventSource, event_source, dyn RuntimeEventSource);
host_port!(BatchBuffer, batch_buffer, dyn BatchBufferPort);
host_port!(
    SourceBindings,
    source_bindings,
    dyn SourceBindingRegistryPort
);
host_port!(Promises, promises, dyn DurablePromisePort);
host_port!(HumanTasks, human_tasks, dyn HumanTaskPort);
host_port!(Quarantine, quarantine, dyn QuarantineStorePort);
host_port!(Secrets, secrets, dyn SecretProvider);
host_port!(SecretStore, secret_store, dyn SecretStorePort);
host_port!(RuntimeProfile, runtime_profiles, dyn RuntimeProfilePort);
host_port!(BlobStore, blob_store, dyn BlobStorePort);
host_port!(ArtifactStore, artifact_store, dyn ArtifactStorePort);

impl HostPort for dyn ToolProvisioningPort {
    fn wire_name(&self) -> &str {
        TOOL_PROVISIONING_PORT_NAME
    }

    fn install(self: Arc<Self>, ports: &mut RuntimePorts) -> Result<(), CoreError> {
        ports.tool_provisioning = Some(self);
        Ok(())
    }
}

host_port!(EventSink, event_sink, dyn RuntimeEventSink);
host_port!(LogSink, log_sink, dyn LogSink);
host_port!(Metrics, metrics, dyn MetricsSink);
host_port!(
    QueueObservation,
    queue_observation,
    dyn QueueObservationPort
);
host_port!(Clock, clock, dyn Clock);
host_port!(Config, config, dyn ConfigProvider);
host_port!(SchemaRegistry, schema_registry, dyn SchemaResolverPort);
host_port!(AssetRegistry, asset_registry, dyn AssetResolverPort);
host_port!(EntityStore, entity_store, dyn EntityStorePort);
host_port!(EntityInbox, entity_inbox, dyn EntityInboxPort);
host_port!(
    EntityInvocation,
    entity_invocation,
    dyn EntityInvocationPort
);
host_port!(
    EntityCommandOutbox,
    entity_command_outbox,
    dyn EntityCommandOutboxPort
);
host_port!(EntityHandler, entity_handler, dyn EntityHandlerPort);

impl HostPort for dyn DurableActivationPort {
    fn wire_name(&self) -> &str {
        DURABLE_ACTIVATION_PORT_NAME
    }

    fn install(self: Arc<Self>, ports: &mut RuntimePorts) -> Result<(), CoreError> {
        ports.insert_connector::<DurableActivationConnectorKey>(self);
        Ok(())
    }
}

impl HostPort for dyn EngineMembershipPort {
    fn wire_name(&self) -> &str {
        RuntimePort::EngineMembership.as_str()
    }

    fn install(self: Arc<Self>, ports: &mut RuntimePorts) -> Result<(), CoreError> {
        ports.insert_connector::<EngineMembershipConnectorKey>(self);
        Ok(())
    }
}

impl HostPort for dyn ScheduleStorePort {
    fn wire_name(&self) -> &str {
        SCHEDULE_STORE_PORT_NAME
    }

    fn install(self: Arc<Self>, ports: &mut RuntimePorts) -> Result<(), CoreError> {
        ports.insert_connector::<ScheduleStoreConnectorKey>(self);
        Ok(())
    }
}

pub struct ConnectorAdapter {
    name: String,
    port: Arc<dyn Any + Send + Sync>,
}

impl ConnectorAdapter {
    pub fn new(name: impl Into<String>, port: Arc<dyn Any + Send + Sync>) -> Self {
        Self {
            name: name.into(),
            port,
        }
    }
}

impl HostPort for ConnectorAdapter {
    fn wire_name(&self) -> &str {
        &self.name
    }

    fn install(self: Arc<Self>, ports: &mut RuntimePorts) -> Result<(), CoreError> {
        ports.insert_named_connector_erased(&self.name, self.port.clone());
        Ok(())
    }
}

impl HostPort for dyn Any + Send + Sync {
    fn wire_name(&self) -> &str {
        ""
    }

    fn install(self: Arc<Self>, _ports: &mut RuntimePorts) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "named connector ports require ConnectorAdapter".into(),
        })
    }
}

#[cfg(test)]
mod execution_audit_tests {
    use super::{BoundedExecutionAuditPort, ExecutionAuditConfig};
    use crate::contracts::ports::{
        ExecutionAuditBegin, ExecutionAuditCompletion, ExecutionAuditError, ExecutionAuditIdentity,
        ExecutionAuditPort, ExecutionAuditReceipt, ExecutionRef, NodeContext, ProductScope,
    };
    use crate::domain::context::Principal;
    use async_trait::async_trait;
    use chrono::Utc;
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Semaphore;
    use tokio::task::yield_now as TaskYieldNow;

    struct RetryThenAcceptAudit {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl ExecutionAuditPort for RetryThenAcceptAudit {
        async fn begin(
            &self,
            _context: &NodeContext,
            _record: ExecutionAuditBegin,
        ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(ExecutionAuditError::retryable("AUDIT_UNAVAILABLE"))
            } else {
                Ok(ExecutionAuditReceipt::accepted("accepted"))
            }
        }

        async fn complete(
            &self,
            _context: &NodeContext,
            _record: ExecutionAuditCompletion,
        ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
            Ok(ExecutionAuditReceipt::accepted("accepted"))
        }
    }

    struct HangingAudit;

    #[async_trait]
    impl ExecutionAuditPort for HangingAudit {
        async fn begin(
            &self,
            _context: &NodeContext,
            _record: ExecutionAuditBegin,
        ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
            pending().await
        }

        async fn complete(
            &self,
            _context: &NodeContext,
            _record: ExecutionAuditCompletion,
        ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
            pending().await
        }
    }

    struct BlockingAudit {
        calls: AtomicUsize,
        entered: Semaphore,
        release: Semaphore,
    }

    #[async_trait]
    impl ExecutionAuditPort for BlockingAudit {
        async fn begin(
            &self,
            _context: &NodeContext,
            _record: ExecutionAuditBegin,
        ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.entered.add_permits(1);
            self.release
                .acquire()
                .await
                .expect("release semaphore remains open")
                .forget();
            Ok(ExecutionAuditReceipt::accepted("accepted"))
        }

        async fn complete(
            &self,
            _context: &NodeContext,
            _record: ExecutionAuditCompletion,
        ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
            Ok(ExecutionAuditReceipt::accepted("accepted"))
        }
    }

    fn begin_record() -> ExecutionAuditBegin {
        ExecutionAuditBegin {
            identity: ExecutionAuditIdentity {
                scope: ProductScope::default(),
                execution: ExecutionRef::new("execution-1", "run-0").expect("valid execution ref"),
            },
            workflow_id: "audit-test".into(),
            workflow_version: "1.0.0".into(),
            definition_digest: "sha256:definition".into(),
            request_id: None,
            idempotency_key: None,
            principal: Principal::default(),
            started_at: Utc::now(),
            input_digest: "sha256:input".into(),
            host_build_identity: "test".into(),
        }
    }

    #[tokio::test]
    async fn bounded_execution_audit_retries_retryable_errors_within_the_attempt_limit() {
        let inner = Arc::new(RetryThenAcceptAudit {
            calls: AtomicUsize::new(0),
        });
        let audit = BoundedExecutionAuditPort::new(
            inner.clone(),
            ExecutionAuditConfig {
                max_attempts: 2,
                ..ExecutionAuditConfig::default()
            },
        );

        let receipt = audit
            .begin(&NodeContext::new(), begin_record())
            .await
            .expect("second attempt is accepted");

        assert_eq!(receipt.receipt_id, "accepted");
        assert_eq!(inner.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn bounded_execution_audit_limits_concurrent_calls() {
        let inner = Arc::new(BlockingAudit {
            calls: AtomicUsize::new(0),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        let audit = Arc::new(BoundedExecutionAuditPort::new(
            inner.clone(),
            ExecutionAuditConfig {
                max_in_flight: 1,
                ..ExecutionAuditConfig::default()
            },
        ));
        let first_audit = Arc::clone(&audit);
        let first =
            tokio::spawn(
                async move { first_audit.begin(&NodeContext::new(), begin_record()).await },
            );
        inner
            .entered
            .acquire()
            .await
            .expect("first audit entered")
            .forget();

        let second_audit = Arc::clone(&audit);
        let second = tokio::spawn(async move {
            second_audit
                .begin(&NodeContext::new(), begin_record())
                .await
        });
        TaskYieldNow().await;
        assert_eq!(inner.calls.load(Ordering::SeqCst), 1);

        inner.release.add_permits(1);
        first
            .await
            .expect("first task")
            .expect("first audit accepted");
        inner
            .entered
            .acquire()
            .await
            .expect("second audit entered")
            .forget();
        assert_eq!(inner.calls.load(Ordering::SeqCst), 2);
        inner.release.add_permits(1);
        second
            .await
            .expect("second task")
            .expect("second audit accepted");
    }

    #[tokio::test]
    async fn bounded_execution_audit_turns_elapsed_deadline_into_retryable_timeout() {
        let audit = BoundedExecutionAuditPort::new(
            Arc::new(HangingAudit),
            ExecutionAuditConfig {
                timeout_ms: 10,
                max_attempts: 1,
                ..ExecutionAuditConfig::default()
            },
        );

        let error = audit
            .begin(&NodeContext::new(), begin_record())
            .await
            .expect_err("the adapter deadline is enforced");

        assert_eq!(error.code, "AUDIT_TIMEOUT");
        assert!(error.retryable);
    }
}

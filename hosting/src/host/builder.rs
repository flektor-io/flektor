pub use crate::adapters::remote::RemotePortBridgeConfig;
use crate::adapters::remote::{RemotePortBridgeLifecycle, RemotePortBundle};
use crate::application::operators::Mapping;
use crate::contracts::configuration::DecisionBudgetConfig;
use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    AuthorizationPort, BlobOffloadConfig, BuiltinRegistry, ConnectorKey, DecisionTracePort,
    EngineMembershipConnectorKey, EngineMembershipPort, EventDeliveryPolicy, EventIngressPort,
    ExecutionStore, ExpressionFunctionConnectorKey, ExpressionFunctionPort, IdGenerator,
    JobConsumer, JobQueue, LogSink, NodeFactory, PlacementPort, PublicationSink,
    QueueObservationPort, Registry, RemoteOperatorConnectorKey, RemoteOperatorPort,
    ResourceLifecycle, RuntimeEventSink, RuntimeEventSource, RuntimePort, RuntimePorts,
    SecretProvider, SourceBindingRegistryPort, TelemetrySpanSink, TenantQuotaLimits,
};
use crate::contracts::telemetry::{
    DecisionTraceLevel, DecisionTraceLimits, NodeMetricsObserver, WorkflowMetricsBudgets,
};
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::event_ingress::DurableEventBroker;
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::execution::{SystemClock, TestIdGen};
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::internal::{
    DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES, DEFAULT_QUEUE_CAPACITY,
};
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::internal::{
    InMemoryEntityInbox, InMemoryEntityStore, InMemoryScheduler, VolatileExecutionCleanup,
};
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::local::volatile::{
    VolatileExecutionStore, VolatileJobQueue, VolatilePromiseStore, VolatileStateStore,
};
use crate::domain::context::{Clock, Locality};
use crate::domain::error::CoreError;
use crate::domain::state::RetentionPolicy;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{DefinitionTrustRootPort, LimitSet, WorkflowDocument};
use crate::engine_core::core_package;
use crate::engine_core::host::HostDiagnosticCode;
use crate::engine_core::host::config::{
    AdapterRef, BuiltinsConfig, HostConfig, OperationBindingConfig,
};
use crate::engine_core::host::diagnostics::{HostDiagnostic, ReadinessDiagnostic};
use crate::engine_core::host::observability::ObservabilityBundle;
use crate::engine_core::host::persistence::PersistenceBundle;
use crate::engine_core::host::queue::QueueBundle;
use crate::engine_core::host::state::{
    Bindings, HostMode, HostState, LaneBinding, OperationBinding, OperationKind, ProfileBinding,
    WorkerBinding,
};
use crate::engine_core::internal::{FunctionResolver, UnregisteredFunctionResolver};
use crate::host::EngineIdentityOptions;
#[cfg(feature = "secret-env")]
use crate::secrets::env::EnvSecretProvider;
#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
use crate::secrets::file::FileSecretProvider;
#[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
use flektor_host::plugin_manager::VerifiedInstalledPlugin;
use flektor_plugin_sdk::ConnectorPackage;
use std::any::Any;
use std::collections::BTreeSet;
#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration as TimeDuration;
use std::time::Duration;

mod materialize;
#[cfg(feature = "postgres-promises")]
mod promises;
mod remote_operation;

mod adapters;
use adapters::ManagedResourceLifecycle;
pub use adapters::{
    AdapterBundle, ConnectorAdapter, EventSourceConsumer, HostBuildError, HostPort,
};
mod install;

/// Collects configuration and ports, then validates and builds a Host.
///
/// The builder is the composition boundary for host mode, persistence,
/// connectors, runtime ports, and observability. It reports missing or
/// incompatible capabilities before returning a host.
///
/// # Invariants
///
/// - The returned host is built from one consistent set of port bindings.
/// - Required adapter and persistence capabilities are checked during build.
/// - No partially built host is returned after a configuration error.
/// - A successful build does not imply that the host lifecycle has started.
///
/// # Errors
///
/// [`HostBuilder::build`] returns [`CoreError`] when configuration is invalid,
/// required ports are missing, or capabilities conflict.
///
/// # Examples
///
/// ```
/// use flektor_host::host::HostBuilder;
///
/// let host = HostBuilder::in_memory().build().unwrap();
/// let _composed_host = host;
/// ```
pub struct HostBuilder {
    state: HostState,
    builtins: Option<BuiltinsConfig>,
    packages: Vec<Box<dyn ConnectorPackage>>,
    #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
    verified_plugin_packages: Vec<VerifiedInstalledPlugin>,
    #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
    verified_plugin_connectors: Vec<(VerifiedInstalledPlugin, Box<dyn ConnectorPackage>)>,
    missing_adapters: BTreeSet<String>,
}

impl Default for HostBuilder {
    fn default() -> Self {
        Self {
            state: HostState {
                #[cfg(feature = "ingress-http")]
                http_ingress: None,
                #[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
                archive: None,
                mode: HostMode::Production,
                engine_identity: EngineIdentityOptions::default(),
                ports: RuntimePorts::default(),
                event_consumers: Vec::new(),
                limits_declared: false,
                metrics: None,
                registry: Arc::new(BuiltinRegistry::new()),
                expression_functions: Arc::new(UnregisteredFunctionResolver),
                jobs: None,
                consumer: None,
                store: None,
                clock: None,
                id_generator: None,
                authorization: None,
                placement: None,
                secrets: None,
                trust_roots: Vec::new(),
                bindings: Bindings::default(),
                declared_adapters: BTreeSet::new(),
                admitted: Vec::new(),
                metric_registrations: Default::default(),
                builtins: None,
                config_ports: BTreeSet::new(),
                remote_ports: Vec::new(),
                package_manifests: Vec::new(),
                unavailable_optional_capabilities: Default::default(),
                #[cfg(any(test, feature = "testing", feature = "protocol"))]
                volatile_cleanup: None,
            },
            builtins: None,
            packages: vec![Box::new(core_package())],
            #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
            verified_plugin_packages: Vec::new(),
            #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
            verified_plugin_connectors: Vec::new(),
            missing_adapters: BTreeSet::new(),
        }
    }
}

impl HostBuilder {
    /// Creates a builder with the Core package and default host settings.
    pub fn new() -> Self {
        Self::default()
    }

    #[doc(hidden)]
    pub fn engine_identity_options(mut self, options: EngineIdentityOptions) -> Self {
        self.state.engine_identity = options;
        self
    }

    /// Installs the synchronous resolver used by application expression functions.
    #[doc(hidden)]
    pub fn expression_functions(mut self, resolver: Arc<dyn FunctionResolver>) -> Self {
        self.state.expression_functions = resolver;
        self
    }

    /// Installs the asynchronous application expression function bridge.
    #[doc(hidden)]
    pub fn expression_function_port(mut self, port: Arc<dyn ExpressionFunctionPort>) -> Self {
        self.state
            .ports
            .insert_connector::<ExpressionFunctionConnectorKey>(port);
        self
    }

    #[doc(hidden)]
    pub fn node_cache_policy_disabled(mut self, disabled: bool) -> Self {
        self.state.ports.node_cache_policy_disabled = disabled;
        self
    }

    #[cfg(any(test, feature = "testing"))]
    /// Creates a Host using volatile stores and an in-memory queue.
    pub fn in_memory() -> Self {
        Self::in_memory_profile()
    }

    #[cfg(all(feature = "protocol", not(any(test, feature = "testing"))))]
    #[doc(hidden)]
    /// Creates a Host using volatile stores and an in-memory queue.
    pub fn in_memory() -> Self {
        Self::in_memory_profile()
    }

    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    fn in_memory_profile() -> Self {
        let queue = VolatileJobQueue::new(DEFAULT_QUEUE_CAPACITY);
        queue.set_retained_payload_limit(Some(DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES));
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        Self::in_memory_with(queue, store)
    }

    /// Composes the volatile profile around a caller-owned queue and execution store.
    ///
    /// The returned builder carries a `VolatileExecutionCleanup` bound to the store and to the
    /// state, promise, and scheduler ports it creates. Overriding any of those ports later drops
    /// the coordinator at build time, so cleanup never targets a store the runtime does not use.
    #[cfg(any(test, feature = "testing"))]
    pub fn in_memory_with(
        queue: Arc<VolatileJobQueue>,
        store: Arc<VolatileExecutionStore>,
    ) -> Self {
        Self::in_memory_with_profile(queue, store)
    }

    #[cfg(all(feature = "protocol", not(any(test, feature = "testing"))))]
    pub(crate) fn in_memory_with(
        queue: Arc<VolatileJobQueue>,
        store: Arc<VolatileExecutionStore>,
    ) -> Self {
        Self::in_memory_with_profile(queue, store)
    }

    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    fn in_memory_with_profile(
        queue: Arc<VolatileJobQueue>,
        store: Arc<VolatileExecutionStore>,
    ) -> Self {
        let state_store = VolatileStateStore::new();
        store.attach_state_store(Arc::clone(&state_store));
        let clock = Arc::new(SystemClock);
        let broker = DurableEventBroker::new(
            store.clone(),
            queue.clone(),
            clock.clone(),
            EventDeliveryPolicy::default(),
        );
        let scheduler = InMemoryScheduler::new(queue.clone());
        let mut builder = Self::new();
        builder.state.mode = HostMode::InMemory;
        builder = builder
            .queue(queue.clone(), queue)
            .store(store.clone())
            .clock(clock)
            .id_generator(Arc::new(TestIdGen::default()));
        let promises = VolatilePromiseStore::new_with_claim_store(Arc::clone(&store));
        builder.state.volatile_cleanup = Some(Arc::new(VolatileExecutionCleanup::new(
            store,
            Arc::clone(&state_store),
            Arc::clone(&promises),
            Arc::clone(&scheduler),
        )));
        builder.state.ports.state = Some(state_store);
        builder.state.ports.promises = Some(promises);
        builder.state.ports.scheduler = Some(scheduler);
        builder.state.ports.events = Some(broker.clone());
        builder.state.ports.event_ingress = Some(broker);
        let entity_store = InMemoryEntityStore::new();
        let entity_inbox = InMemoryEntityInbox::new(&entity_store);
        builder.state.ports.entity_store = Some(entity_store);
        builder.state.ports.entity_inbox = Some(entity_inbox.clone());
        builder.state.ports.entity_command_outbox = Some(entity_inbox);
        builder.state.declared_adapters.insert("events".into());
        builder
            .state
            .declared_adapters
            .insert("event_ingress".into());
        builder.state.declared_adapters.insert("state".into());
        builder.state.declared_adapters.insert("promises".into());
        builder.state.declared_adapters.insert("scheduler".into());
        builder
            .state
            .declared_adapters
            .insert("entity_store".into());
        builder
            .state
            .declared_adapters
            .insert("entity_inbox".into());
        builder
            .state
            .declared_adapters
            .insert("entity_command_outbox".into());
        builder
    }

    /// Loads a complete declarative Host configuration.
    pub fn load(mut self, config: HostConfig) -> Self {
        for profile in config.profiles {
            self = self.profile(
                profile.id,
                profile.version,
                profile.namespace,
                profile.config,
            );
        }
        for worker in config.workers {
            self.state
                .bindings
                .workers
                .push(WorkerBinding::from_config(worker));
        }
        for lane in config.lanes {
            self = self.lane(lane.name, lane.max_concurrent, lane.limits);
        }
        if let Some(adapter) = &config.jobs {
            self = self.require_named_adapter(adapter);
        }
        for operation in config.operations {
            self = self.operation_declared(operation);
        }
        if let Some(builtins) = config.builtins {
            self.builtins = Some(builtins);
        }
        if let Some(adapter) = &config.authorization {
            self = self.require_named_adapter(adapter);
        }
        if let Some(adapter) = &config.secrets {
            self = self.require_named_adapter(adapter);
        }
        if let Some(limits) = config.limits {
            self = self.limits(limits);
        }
        if let Some(retention) = config.retention {
            self = self.retention(retention);
        }
        if let Some(blob_offload) = config.blob_offload {
            self = self.blob_offload(blob_offload);
        }
        if let Some(event_delivery) = config.event_delivery {
            self = self.event_delivery(event_delivery);
        }
        if let Some(decision_budget) = config.decision_budget {
            self = self.decision_budget(decision_budget);
        }
        if let Some(decision_trace) = config.decision_trace {
            if let Some(adapter) = &decision_trace.adapter {
                self = self.require_named_adapter(adapter);
            }
            self = self.decision_trace(None, decision_trace.level, decision_trace.limits);
        }
        if let Some(adapter) = &config.event_sink {
            self = self.require_named_adapter(adapter);
        }
        if let Some(adapter) = &config.span_sink {
            self = self.require_named_adapter(adapter);
        }
        if let Some(adapter) = &config.log_sink {
            self = self.require_named_adapter(adapter);
        }
        for extension in config.extensions {
            self = self.extension(extension);
        }
        for connector in config.connector_ports {
            self = self.require_named_adapter(&connector.adapter);
        }
        for port in config.ports {
            self.state.config_ports.insert(port.kind.clone());
            self = self.require_named_adapter(&port.adapter);
            self = self.require_port_kind(&port.kind);
        }
        for remote_port in config.remote_ports {
            self.state.remote_ports.push(remote_port);
        }
        for adapter in config.resources {
            self = self.require_named_adapter(&adapter);
        }
        self
    }

    fn require_named_adapter(mut self, adapter: &AdapterRef) -> Self {
        let name = adapter.name.trim().to_string();
        if !self.state.named_adapter_resolves(adapter) {
            self.missing_adapters.insert(name);
        }
        self
    }

    fn require_port_kind(mut self, kind: &str) -> Self {
        if RuntimePort::parse(kind).is_err() {
            self.missing_adapters.insert(kind.to_string());
        }
        self
    }

    /// Binds runtime profile configuration used by workflow placement.
    pub fn profile(
        mut self,
        id: impl Into<String>,
        version: Option<u64>,
        namespace: Option<String>,
        config: JsonMap,
    ) -> Self {
        self.state.bindings.profiles.push(ProfileBinding {
            id: Some(id.into()),
            version,
            namespace,
            config,
        });
        self
    }

    /// Adds a worker binding with labels, capabilities, and optional locality.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn worker(
        mut self,
        labels: JsonMap,
        capabilities: impl IntoIterator<Item = impl Into<String>>,
        locality: Option<Locality>,
    ) -> Self {
        self.state.bindings.workers.push(WorkerBinding::from_parts(
            &labels,
            capabilities,
            locality,
        ));
        self
    }

    /// Adds a named lane with optional concurrency and execution limits.
    pub fn lane(
        mut self,
        name: impl Into<String>,
        max_concurrent: Option<usize>,
        limits: Option<LimitSet>,
    ) -> Self {
        self.state.bindings.lanes.push(LaneBinding {
            name: Some(name.into()),
            max_concurrent,
            limits,
        });
        self
    }

    /// Installs the queue adapter used for workflow jobs.
    pub fn jobs(mut self, adapter: Arc<dyn JobQueue>) -> Self {
        self.state.jobs = Some(adapter);
        self.state.declared_adapters.insert("jobs".into());
        self
    }

    /// Registers an in-process handler for a named workflow operation.
    pub fn operation_handler(mut self, name: impl Into<String>, handler: NodeFactory) -> Self {
        self.state.bindings.operations.push(OperationBinding {
            name: Some(name.into()),
            kind: OperationKind::Handler(handler),
            token: None,
            version: 1,
        });
        self
    }

    /// Registers a named operation served by a remote endpoint.
    pub fn operation_endpoint(
        mut self,
        name: impl Into<String>,
        endpoint: impl Into<String>,
    ) -> Self {
        self.state.bindings.operations.push(OperationBinding {
            name: Some(name.into()),
            kind: OperationKind::Endpoint(endpoint.into()),
            token: None,
            version: 1,
        });
        self
    }

    /// Registers a remote operation endpoint with an optional token and schema version.
    pub fn operation_endpoint_with_options(
        mut self,
        name: impl Into<String>,
        endpoint: impl Into<String>,
        token: Option<String>,
        version: u32,
    ) -> Self {
        self.state.bindings.operations.push(OperationBinding {
            name: Some(name.into()),
            kind: OperationKind::Endpoint(endpoint.into()),
            token,
            version: version.max(1),
        });
        self
    }

    fn operation_declared(mut self, config: OperationBindingConfig) -> Self {
        let kind = match config.endpoint {
            Some(endpoint) => OperationKind::Endpoint(endpoint),
            None => OperationKind::Handler(Arc::new(|| Box::new(Mapping::new(None)))),
        };
        self.state.bindings.operations.push(OperationBinding {
            name: Some(config.name),
            kind,
            token: config.token,
            version: config.version.max(1),
        });
        self
    }

    /// Selects the built-in operation kinds available to workflows.
    pub fn builtins(mut self, builtins: BuiltinsConfig) -> Self {
        self.builtins = Some(builtins);
        self
    }

    /// Enables all built-in operation kinds.
    pub fn builtins_all(self) -> Self {
        self.builtins(BuiltinsConfig {
            all: true,
            kinds: Vec::new(),
        })
    }

    /// Installs the authorization adapter used for runtime decisions.
    pub fn authorization(mut self, port: Arc<dyn AuthorizationPort>) -> Self {
        self.state.authorization = Some(port);
        self.state.declared_adapters.insert("authorization".into());
        self
    }

    /// Installs a provider for resolving workflow secrets.
    pub fn secrets(mut self, provider: Arc<dyn SecretProvider>) -> Self {
        self.state.secrets = Some(provider.clone());
        self.state.ports.secrets = Some(provider);
        self.state.declared_adapters.insert("secrets".into());
        self
    }

    #[cfg(feature = "secret-env")]
    /// Uses the process environment as the Host secret provider.
    pub fn env_secrets(self) -> Self {
        self.secrets(Arc::new(EnvSecretProvider::default()))
    }

    #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
    /// Uses files below `root` as the Host secret provider.
    pub fn file_secrets(self, root: impl Into<PathBuf>) -> Self {
        self.secrets(Arc::new(FileSecretProvider::new(root)))
    }

    /// Adds a trust-root provider used to verify workflow definitions.
    pub fn trust_root(mut self, port: Arc<dyn DefinitionTrustRootPort>) -> Self {
        self.state.trust_roots.push(port);
        self
    }

    /// Sets execution and workflow limits for the Host.
    ///
    /// A runtime created without an explicit engine configuration executes with these limits.
    /// An explicit engine configuration replaces them.
    pub fn limits(mut self, limits: LimitSet) -> Self {
        self.state.ports.limits = limits;
        self.state.limits_declared = true;
        self
    }

    /// Sets how many transitions of one execution a completion may commit as one atomic chain.
    ///
    /// The value counts the completing node. `0` and `1` keep every node as its own activation
    /// (the default). A larger value lets a completion run its ready pure successors in process and
    /// commit them with it when the store supports delta chains.
    pub fn inline_chain_limit(mut self, limit: usize) -> Self {
        self.state.ports.inline_chain_limit = limit;
        self
    }

    /// Names the organization that can use every installed operator and the Host egress policy.
    ///
    /// Any other organization starts without grants. The default is `local`.
    pub fn tenant_default_organization(mut self, organization: impl Into<String>) -> Self {
        self.state.ports.tenant_default_organization = Some(organization.into());
        self
    }

    /// Sets default per-tenant execution quotas.
    pub fn tenant_quota_defaults(mut self, limits: TenantQuotaLimits) -> Self {
        self.state.ports.tenant_quota_defaults = limits;
        self
    }

    /// Sets workflow state and history retention behavior.
    pub fn retention(mut self, policy: RetentionPolicy) -> Self {
        self.state.ports.retention = policy;
        self
    }

    /// Configures offloading large state and payload values to blob storage.
    pub fn blob_offload(mut self, config: BlobOffloadConfig) -> Self {
        self.state.ports.blob_offload = config;
        self
    }

    /// Sets retry, expiration, and delivery rules for workflow events.
    pub fn event_delivery(mut self, policy: EventDeliveryPolicy) -> Self {
        self.state.ports.event_delivery = policy;
        self
    }

    /// Sets limits on deterministic workflow decision processing.
    pub fn decision_budget(mut self, budget: DecisionBudgetConfig) -> Self {
        self.state.ports.decision_budget = budget;
        self
    }

    /// Configures decision-trace storage, verbosity, and size limits.
    pub fn decision_trace(
        mut self,
        adapter: Option<Arc<dyn DecisionTracePort>>,
        level: Option<DecisionTraceLevel>,
        limits: Option<DecisionTraceLimits>,
    ) -> Self {
        if let Some(adapter) = adapter {
            self.state.ports.decision_trace = Some(adapter);
            self.state.declared_adapters.insert("decision_trace".into());
        }
        if let Some(level) = level {
            self.state.ports.decision_trace_level = level;
        }
        if let Some(limits) = limits {
            self.state.ports.decision_trace_limits = limits;
        }
        self
    }

    /// Installs the runtime event sink.
    pub fn event_sink(mut self, adapter: Arc<dyn RuntimeEventSink>) -> Self {
        self.state.ports.event_sink = Some(adapter);
        self.state.declared_adapters.insert("event_sink".into());
        self
    }

    /// Installs the workflow publication sink.
    pub fn publication_sink(mut self, adapter: Arc<dyn PublicationSink>) -> Self {
        self.state.ports.publication_sink = Some(adapter);
        self.state
            .declared_adapters
            .insert("publication_sink".into());
        self
    }

    /// Installs the telemetry span sink.
    pub fn span_sink(mut self, adapter: Arc<dyn TelemetrySpanSink>) -> Self {
        self.state.ports.span_sink = Some(adapter);
        self.state.declared_adapters.insert("span_sink".into());
        self
    }

    /// Installs the ingress adapter for externally produced workflow events.
    pub fn event_ingress(mut self, adapter: Arc<dyn EventIngressPort>) -> Self {
        self.state.ports.event_ingress = Some(adapter);
        self.state.declared_adapters.insert("event_ingress".into());
        self
    }

    /// Installs the source used to receive runtime events.
    pub fn event_source(mut self, adapter: Arc<dyn RuntimeEventSource>) -> Self {
        self.state.ports.event_source = Some(adapter);
        self.state.declared_adapters.insert("event_source".into());
        self
    }

    /// Installs the registry for event and trigger source bindings.
    pub fn source_bindings(mut self, adapter: Arc<dyn SourceBindingRegistryPort>) -> Self {
        self.state.ports.source_bindings = Some(adapter);
        self.state
            .declared_adapters
            .insert("source_bindings".into());
        self
    }

    /// Installs the structured log sink.
    pub fn log_sink(mut self, adapter: Arc<dyn LogSink>) -> Self {
        self.state.ports.log_sink = Some(adapter);
        self.state.declared_adapters.insert("log_sink".into());
        self
    }

    /// Installs the configured logging, tracing, event, decision, and metrics adapters.
    pub fn observability(mut self, bundle: ObservabilityBundle) -> Self {
        if let Some(logs) = bundle.logs {
            self.state.ports.log_sink = Some(logs);
            self.state.declared_adapters.insert("log_sink".into());
        }
        if let Some(spans) = bundle.spans {
            self.state.ports.span_sink = Some(spans);
            self.state.declared_adapters.insert("span_sink".into());
        }
        if let Some(events) = bundle.events {
            self.state.ports.event_sink = Some(events);
            self.state.declared_adapters.insert("event_sink".into());
        }
        if let Some(decisions) = bundle.decisions {
            self.state.ports.decision_trace = Some(decisions);
            self.state.declared_adapters.insert("decision_trace".into());
        }
        if let Some(metrics) = bundle.metrics {
            self.state.metrics = Some(metrics.clone());
            self.state.ports.metrics = Some(metrics);
            self.state.declared_adapters.insert("metrics".into());
        }
        self
    }

    /// Declares an extension capability required by workflows.
    pub fn extension(mut self, name: impl Into<String>) -> Self {
        let name = name.into();
        if let Err(error) = self.state.ports.register_extension(&name) {
            self.missing_adapters.insert(name);
            let _ = error;
        } else {
            self.state.declared_adapters.insert(name);
        }
        self
    }

    /// Installs a connector port using its typed connector key.
    pub fn connector_port<K: ConnectorKey>(mut self, adapter: Arc<K::Port>) -> Self {
        self.state.ports.insert_connector::<K>(adapter);
        self.state.declared_adapters.insert(K::NAME.to_owned());
        self
    }

    /// Installs the remote operator connector port.
    pub fn remote_operator_port(self, adapter: Arc<dyn RemoteOperatorPort>) -> Self {
        self.connector_port::<RemoteOperatorConnectorKey>(adapter)
    }

    /// Installs a connector port under an explicit name and concrete type.
    pub fn connector_port_named<T: Any + Send + Sync>(
        mut self,
        name: impl Into<String>,
        adapter: Arc<T>,
    ) -> Self {
        let name = name.into();
        self.state
            .ports
            .insert_named_connector(name.clone(), adapter);
        self.state.declared_adapters.insert(name);
        self
    }

    /// Installs the engine membership connector port.
    pub fn engine_membership_port(self, adapter: Arc<dyn EngineMembershipPort>) -> Self {
        self.connector_port::<EngineMembershipConnectorKey>(adapter)
    }

    /// Installs a typed Host port after validating its runtime-port name.
    pub fn port<P: HostPort + ?Sized>(
        mut self,
        kind: &str,
        adapter: Arc<P>,
    ) -> Result<Self, CoreError> {
        let port = RuntimePort::parse(kind)?;
        match &port {
            RuntimePort::Extension(name) => {
                let wire = adapter.wire_name();
                if !wire.is_empty() && wire != name {
                    return Err(CoreError::Message {
                        message: format!(
                            "connector \"{wire}\" does not match the declared port \"{name}\""
                        ),
                    });
                }
                adapter.install(&mut self.state.ports)?;
                self.state.declared_adapters.insert(name.clone());
            }
            other => {
                if adapter.wire_name() != other.as_str() {
                    return Err(CoreError::Message {
                        message: format!(
                            "adapter type does not implement port \"{}\"",
                            other.as_str()
                        ),
                    });
                }
                adapter.install(&mut self.state.ports)?;
                self.state
                    .declared_adapters
                    .insert(other.as_str().to_string());
            }
        }
        Ok(self)
    }

    /// Adds a managed resource to the Host startup and shutdown lifecycle.
    pub fn resource(mut self, lifecycle: Arc<dyn ResourceLifecycle>) -> Self {
        self.state
            .ports
            .resources
            .push(Arc::new(ManagedResourceLifecycle::new(lifecycle)));
        self.state.declared_adapters.insert("resource".into());
        self
    }

    /// Installs execution and optional workflow state persistence adapters.
    pub fn persistence(mut self, bundle: PersistenceBundle) -> Self {
        self.state.store = Some(bundle.execution_store);
        if let Some(state_store) = bundle.state_store {
            self.state.ports.state = Some(state_store);
            self.state.declared_adapters.insert("state".into());
        }
        self.state.declared_adapters.insert("store".into());
        self
    }

    /// Installs a job queue, its consumer, and any queue lifecycle resource.
    pub fn queue_bundle(mut self, bundle: QueueBundle) -> Self {
        let lifecycle = bundle.job_queue.lifecycle_resource();
        self.state.jobs = Some(bundle.job_queue);
        self.state.consumer = Some(bundle.job_consumer);
        self.state.declared_adapters.insert("queue".into());
        if let Some(lifecycle) = lifecycle {
            self = self.resource(lifecycle);
        }
        self
    }

    /// Configures the retained serialized-payload budget for a queue that supports accounting.
    pub fn retained_payload_limit(self, limit: Option<usize>) -> Self {
        if let Some(queue) = self.state.jobs.as_ref() {
            queue.set_retained_payload_limit(limit);
        }
        self
    }

    /// Configures the age bound for execution-aware queues when their provider supports it.
    pub fn max_job_wait(self, max_wait: Duration) -> Self {
        if let Some(queue) = self.state.jobs.as_ref() {
            queue.set_max_job_wait(max_wait);
        }
        self
    }

    /// Configures the Host adapters and lifecycle around a remote port bridge.
    pub fn remote_port_bridge(self, config: RemotePortBridgeConfig) -> Self {
        self.remote_port_bridge_with_engine_membership(config, true)
    }

    #[doc(hidden)]
    /// Configures a remote port bridge with optional engine membership support.
    pub fn remote_port_bridge_with_engine_membership(
        mut self,
        config: RemotePortBridgeConfig,
        include_engine_membership: bool,
    ) -> Self {
        if let Some(transport) = config.transport {
            self.state.mode = HostMode::Production;
            self.state.ports.resources.push(Arc::new(
                RemotePortBridgeLifecycle::new(
                    transport.clone(),
                    include_engine_membership,
                    config.durable_activation_required,
                )
                .with_deployment_registry_required(config.deployment_registry_enabled),
            ));
            self.state.declared_adapters.insert("port_bridge".into());
            let bundle = RemotePortBundle::with_clock_refresh_and_blob_transfer(
                transport,
                TimeDuration::from_millis(config.clock_refresh_ms.max(100)),
                config.blob_transfer,
            );
            self.state.store = Some(bundle.execution_store.clone());
            self.state.jobs = Some(bundle.jobs.clone());
            self.state.consumer = Some(bundle.jobs.clone());
            self.state.clock = Some(bundle.clock.clone());
            self.state.secrets = Some(bundle.secrets.clone());
            self.state.placement = Some(bundle.placement.clone());
            self.state.metrics = Some(bundle.metrics.clone());
            bundle.install_runtime_ports_with_options(
                &mut self.state.ports,
                include_engine_membership,
                config.durable_activation_required,
                config.deployment_registry_enabled,
            );
            self.state.declared_adapters.extend([
                "store".into(),
                "queue".into(),
                "consumer".into(),
                "job_control".into(),
                "state".into(),
                "events".into(),
                "event_ingress".into(),
                "secrets".into(),
                "clock".into(),
                "placement".into(),
                "log_sink".into(),
                "metrics".into(),
                "event_sink".into(),
                "queue_observation".into(),
            ]);
            if include_engine_membership {
                self.state
                    .declared_adapters
                    .insert("engine_membership".into());
            }
        } else {
            self.state.mode = HostMode::Production;
            self.state.store = None;
            self.state.jobs = None;
            self.state.consumer = None;
            self.state.ports.state = None;
            self.state.clock = None;
            self.state.ports.clock = None;
            for adapter in ["store", "queue", "consumer", "state", "clock"] {
                self.state.declared_adapters.remove(adapter);
            }
        }
        self
    }

    /// Configures a remote port bridge using an injected transport.
    pub fn remote_port_bridge_transport(self, transport: Arc<dyn PortBridgeTransport>) -> Self {
        self.remote_port_bridge(
            RemotePortBridgeConfig::new("injected", 10_000).with_transport(transport),
        )
    }

    /// Installs the durable execution store.
    pub fn store(mut self, store: Arc<dyn ExecutionStore>) -> Self {
        self.state.store = Some(store);
        self.state.declared_adapters.insert("store".into());
        self
    }

    /// Installs the queue and consumer used to execute workflow jobs.
    pub fn queue(self, queue: Arc<dyn JobQueue>, consumer: Arc<dyn JobConsumer>) -> Self {
        self.queue_bundle(QueueBundle::new(queue, consumer))
    }

    /// Installs the wall-clock provider used by runtime ports.
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.state.clock = Some(clock.clone());
        self.state.ports.clock = Some(clock);
        self.state.declared_adapters.insert("clock".into());
        self
    }

    /// Installs queue observation and health reporting.
    pub fn queue_observation(mut self, observation: Arc<dyn QueueObservationPort>) -> Self {
        self.state.ports.queue_observation = Some(observation);
        self.state
            .declared_adapters
            .insert("queue_observation".into());
        self
    }

    /// Installs the identifier generator used by runtime operations.
    pub fn id_generator(mut self, generator: Arc<dyn IdGenerator>) -> Self {
        self.state.id_generator = Some(generator);
        self
    }

    /// Installs the worker placement provider.
    pub fn placement_port(mut self, port: Arc<dyn PlacementPort>) -> Self {
        self.state.placement = Some(port);
        self.state.declared_adapters.insert("placement".into());
        self
    }

    /// Replaces the operator registry used by the Host.
    pub fn registry(mut self, registry: Arc<dyn Registry>) -> Self {
        self.state.registry = registry;
        self
    }

    #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
    #[doc(hidden)]
    pub fn verified_plugin_package(mut self, package: VerifiedInstalledPlugin) -> Self {
        self.verified_plugin_packages.push(package);
        self
    }

    #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
    #[doc(hidden)]
    pub fn verified_plugin_connector(
        mut self,
        package: VerifiedInstalledPlugin,
        connector: Box<dyn ConnectorPackage>,
    ) -> Self {
        self.verified_plugin_connectors.push((package, connector));
        self
    }

    #[doc(hidden)]
    pub fn optional_capability_provider_unavailable(
        mut self,
        capability: impl Into<String>,
        operation_kinds: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        let operations = self
            .state
            .unavailable_optional_capabilities
            .entry(capability.into())
            .or_default();
        operations.extend(
            operation_kinds
                .into_iter()
                .map(|operation| operation.into().trim().to_ascii_uppercase()),
        );
        self
    }

    /// Installs an observer for committed node metric facts.
    pub fn node_metrics_observer(mut self, observer: Arc<dyn NodeMetricsObserver>) -> Self {
        self.state.ports.node_metrics_observer = Some(observer);
        self
    }

    /// Configures workflow metric budgets for a directly composed Host.
    pub fn workflow_metrics(self, budgets: WorkflowMetricsBudgets) -> Self {
        self.state.ports.workflow_metrics.apply(budgets);
        self
    }

    /// Checks one workflow document against currently configured Host capabilities.
    pub fn check(mut self, document: &WorkflowDocument) -> Vec<HostDiagnostic> {
        if let Some(builtins) = &self.builtins {
            self.state.builtins = Some(builtins.clone());
        }
        let diagnostics = self.state.admission(document);
        if diagnostics.is_empty() {
            self.state.record_admission(document);
        }
        diagnostics
    }

    /// Reports readiness diagnostics for a set of workflow documents.
    pub fn diagnose(&mut self, documents: &[WorkflowDocument]) -> Vec<ReadinessDiagnostic> {
        if let Some(builtins) = &self.builtins {
            self.state.builtins = Some(builtins.clone());
        } else if self.packages.iter().any(|package| package.is_core()) {
            self.state.builtins = Some(BuiltinsConfig {
                all: true,
                kinds: Vec::new(),
            });
        }
        self.state.package_manifests = self
            .packages
            .iter()
            .map(|package| package.manifest().clone())
            .collect();
        for document in documents {
            self.state.record_admission(document);
        }
        let mut diagnostics = self.state.readiness_diagnostics();
        for package in &self.packages {
            if let Err(error) = package.validate() {
                let manifest = package.manifest();
                let mut diagnostic = ReadinessDiagnostic::error(
                    HostDiagnosticCode::PackageDescriptorConflict,
                    "plugin-package",
                    manifest.package_id.clone(),
                    error.to_string(),
                    "fix the package manifest and descriptor contract",
                );
                diagnostic.package_id = Some(manifest.package_id.clone());
                diagnostics.push(diagnostic);
            }
        }
        diagnostics
    }
}

#[cfg(test)]
mod tests {
    use crate::adapters::plugin;
    use crate::application::operators::BuiltinOperators;
    #[cfg(feature = "protocol")]
    use crate::application::operators::OperatorCatalog;
    use crate::contracts::ports::{
        TOOL_PROVISIONING_PORT_NAME, ToolEnvironment, ToolProvisioningPort,
    };
    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::utils::Version;
    use crate::domain::workflow::WorkflowDocument;
    use crate::domain::workflow::{ToolPin, Workflow};
    use crate::engine_core;
    use crate::engine_core::host::builder::HostBuilder;
    use crate::engine_core::host::config::{HostConfig, OperationBindingConfig};
    use crate::engine_core::host::state::OperationKind;
    use async_trait::async_trait;
    use flektor_plugin_sdk::StaticConnectorPackage;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    struct ToolProvider;

    #[async_trait]
    impl ToolProvisioningPort for ToolProvider {
        async fn provision(
            &self,
            _context: &NodeContext,
            _pins: &BTreeMap<String, ToolPin>,
        ) -> Result<ToolEnvironment, CoreError> {
            Ok(ToolEnvironment::default())
        }
    }

    #[test]
    fn config_declared_handler_factories_are_constructible() {
        let builder = HostBuilder::new().load(HostConfig {
            operations: vec![OperationBindingConfig {
                name: "configured".into(),
                endpoint: None,
                ..OperationBindingConfig::default()
            }],
            ..HostConfig::default()
        });
        let OperationKind::Handler(factory) = &builder.state.bindings.operations[0].kind else {
            panic!("expected a configured handler");
        };
        let _operator = factory();
    }

    #[cfg(all(feature = "secret-env", feature = "secret-file"))]
    #[test]
    fn secret_provider_shortcuts_wire_the_host_secret_port() {
        let env_builder = HostBuilder::new().env_secrets();
        let file_builder = HostBuilder::new().file_secrets("/run/secrets");

        assert!(env_builder.state.secrets.is_some());
        assert!(env_builder.state.ports.secrets.is_some());
        assert!(file_builder.state.secrets.is_some());
        assert!(file_builder.state.ports.secrets.is_some());
    }

    #[test]
    fn tool_provisioning_can_be_host_injected_as_a_private_extension_port() {
        let provider: Arc<dyn ToolProvisioningPort> = Arc::new(ToolProvider);

        let builder = HostBuilder::new()
            .port(TOOL_PROVISIONING_PORT_NAME, provider)
            .expect("tool provider");

        assert!(builder.state.ports.tool_provisioning.is_some());
    }

    #[test]
    fn an_admitted_document_with_missing_ports_rejects_the_build() {
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "missing-port".into(),
                entry: vec!["delay".into()],
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "delay".into(),
                operation: Operation::Delay,
                ..Default::default()
            }],
        );
        let mut builder = HostBuilder::new();
        builder.state.record_admission(&document);
        let error = builder.build().err().expect("scheduler is required");
        assert!(error.to_string().contains("<redacted>"));
    }

    #[test]
    fn an_installed_catalog_contributes_its_required_ports_to_the_build() {
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "missing-state".into(),
                entry: vec!["state".into()],
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "state".into(),
                operation: Operation::State,
                ..Default::default()
            }],
        );
        let mut builder = HostBuilder::new().builtins_all();
        builder.state.record_admission(&document);
        let error = builder.build().err().expect("state port is required");
        assert!(error.to_string().contains("<redacted>"));
    }

    #[test]
    fn connector_packages_install_through_the_facade_and_core_install_is_idempotent() {
        // Arrange
        let mut registration = BuiltinOperators::definitions()
            .into_iter()
            .next()
            .expect("core registration");
        registration.descriptor.kind = "ACME.TEST:RUN".into();
        let package = StaticConnectorPackage::from_registrations(
            "acme.test",
            "acme.test",
            "1.0.0",
            vec![plugin::connector_registration(registration)],
        );

        // Act
        let host = HostBuilder::new()
            .install(engine_core::core_package())
            .install(package)
            .build()
            .expect("installed packages");

        // Assert
        assert!(host.registry().lookup("MAPPING").is_some());
        assert!(host.registry().lookup("ACME.TEST:RUN").is_some());
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn endpoint_operations_are_installed_as_versioned_registry_entries() {
        let host = HostBuilder::in_memory()
            .operation_endpoint_with_options(
                "acme.test:remote",
                "http://127.0.0.1:1",
                Some("token".into()),
                2,
            )
            .build()
            .expect("endpoint operator host");

        assert!(host.registry().lookup("ACME.TEST:REMOTE").is_some());
        let catalog = OperatorCatalog::new(host.registry().as_operator_registry());
        assert_eq!(
            catalog
                .descriptors()
                .into_iter()
                .find(|descriptor| descriptor.kind == "ACME.TEST:REMOTE")
                .expect("endpoint descriptor")
                .schema_version,
            2
        );
    }
}

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::env::{self, VarError};
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use flektor_sdk::plugins::api::{
    CapabilityProvider, ConnectorPackage, ConnectorProfile, StreamingArtifactStore,
};

use crate::RemoteOperatorPort;
use crate::adapters::plugin::{CapabilityConnectorKey, EgressAuthorizerConnectorKey};
#[cfg(feature = "protocol")]
use crate::adapters::remote::RemoteExpressionFunctionPort;
use crate::authoring::WorkflowFunction;
use crate::expressions::{FunctionFailure, FunctionRegistry};
use crate::host::connector_limits::ConnectorLimitPolicy;
use crate::host::internal::EgressAuthorizer;
#[cfg(feature = "protocol")]
use flektor_contracts::port_bridge::PortBridgeTransport;
use flektor_contracts::ports::{
    ArtifactStorePort, AssetResolverPort, CacheControlPort, CacheProvider, CircuitBreakerStore,
    EngineMembershipConfig, ExpressionFunctionPort, HumanTaskPort, LockPort, ResourceLifecycle,
    SchemaResolverPort, TenantQuotaLimits, WorkflowCircuitBreakerStore,
};
use flektor_contracts::ports::{
    AuthorizationPort, DURABLE_ACTIVATION_PORT_NAME, WorkerActivationConnectorKey,
    WorkerActivationPort,
};
use flektor_host::CapabilityBinding;
#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
use flektor_host::host::plugin_status::{
    HostPluginIdentity, HostPluginPackageStatus, HostPluginState, HostPluginStatusProvider,
    HostPluginStatusSnapshot,
};
use flektor_host::host::{
    AdapterBundle, ConnectorAdapter, DefinitionLoader, ObservabilityBundle, WorkflowRegistryLimits,
};
use flektor_host::host::{HostBuilder, StderrLogSink};
#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
use flektor_host::plugin_host::{
    ActivatedPluginSet, PluginInstanceIdentity, PluginLifecycleStatus, PluginProcessSupervisor,
};
#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
use flektor_host::plugin_manager::VerifiedInstalledPlugin;
use flektor_runtime::composition::internal::{
    CoreError, EngineIdentityOptions, EngineRuntimeConfig, GraphNodeActivationConnectorKey,
    GraphNodeActivationPort,
};
use flektor_runtime::internal::{ConfigOrigin, ConfigValueSources, RuntimeConfigManager};
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use flektor_runtime::local::volatile::VolatileCache;

use flektor_host::host::{FlektorRuntime, RemotePortBridgeConfig, RuntimeConfig};

#[cfg(feature = "protocol")]
mod auxiliary_ports;
mod capability_registry;

#[cfg(feature = "protocol")]
use self::auxiliary_ports::AuxiliaryPortBridge;
#[cfg(feature = "protocol")]
pub use self::auxiliary_ports::RemoteAuxiliaryPort;

type ExpressionFunctionHandler =
    Box<dyn Fn(&[serde_json::Value]) -> Result<serde_json::Value, FunctionFailure> + Send + Sync>;

struct ExpressionFunctionRegistration {
    declaration: WorkflowFunction,
    handler: ExpressionFunctionHandler,
}

#[expect(
    clippy::disallowed_methods,
    reason = "The SDK runtime composition root resolves engine identity environment once."
)]
fn engine_identity_options_from_environment(
    membership_enabled: bool,
) -> Result<EngineIdentityOptions, CoreError> {
    let defaults = EngineIdentityOptions::default();
    let cluster_id =
        env::var("FLEKTOR_ENGINE_CLUSTER_ID").unwrap_or_else(|_| defaults.cluster_id().to_owned());
    let pod_uid = env::var("FLEKTOR_ENGINE_POD_UID").ok();
    let contract_digest = env::var("FLEKTOR_ENGINE_CONTRACT_DIGEST")
        .unwrap_or_else(|_| defaults.contract_digest().to_owned());
    let membership_safety_margin_percent = if membership_enabled {
        match env::var("FLEKTOR_ENGINE_MEMBERSHIP_SAFETY_MARGIN_PERCENT") {
            Ok(value) => value
                .parse::<u8>()
                .ok()
                .filter(|percent| (1..=80).contains(percent))
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "engine membership safety margin must be between 1 and 80 percent"
                        .into(),
                })?,
            Err(VarError::NotPresent) => defaults.membership_safety_margin_percent(),
            Err(VarError::NotUnicode(_)) => {
                return Err(CoreError::InvalidCommand {
                    reason: "engine membership safety margin must be valid UTF-8".into(),
                });
            }
        }
    } else {
        defaults.membership_safety_margin_percent()
    };
    Ok(EngineIdentityOptions::new(
        cluster_id,
        pod_uid,
        contract_digest,
        membership_safety_margin_percent,
    ))
}

use self::capability_registry::CapabilityRegistry;
use crate::adapters::engine_membership::InMemoryEngineMembership;
use crate::host::connector_profile;
use flektor_contracts::port_bridge;
#[cfg(feature = "protocol")]
use flektor_host::protocol_impl::RemoteOperatorClient;
use flektor_runtime::execution::SystemClock;

/// Services that the Host resolves from its own ports.
#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
const HOST_OWNED_SERVICES: [&str; 4] = ["secrets", "artifacts", "telemetry", "state_store"];
#[non_exhaustive]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Builder for composing a Rust Host runtime with adapters and connector capabilities.
pub struct RuntimeBuilder {
    config: RuntimeConfig,
    remote_port_bridge: Option<RemotePortBridgeConfig>,
    #[cfg(feature = "protocol")]
    auxiliary_port_bridge: Option<AuxiliaryPortBridge>,
    in_process_adapters: Option<AdapterBundle>,
    stateless_extensions: Option<AdapterBundle>,
    remote_engine_membership: bool,
    engine_identity_options: Option<EngineIdentityOptions>,
    packages: Vec<Box<dyn ConnectorPackage>>,
    expression_functions: Vec<ExpressionFunctionRegistration>,
    expression_function_timeout: Duration,
    #[cfg(all(
        feature = "protocol",
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    verified_plugin_connectors: Vec<(VerifiedInstalledPlugin, Box<dyn ConnectorPackage>)>,
    #[cfg(all(
        feature = "protocol",
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    activated_providers: Vec<Arc<dyn CapabilityProvider>>,
    #[cfg(all(
        feature = "protocol",
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    sidecar_providers: Vec<Arc<dyn CapabilityProvider>>,
    #[cfg(all(
        feature = "protocol",
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    plugin_status_provider: Option<Arc<dyn HostPluginStatusProvider>>,
    connector_profile: Option<ConnectorProfile>,
    decimal_expressions_enabled: bool,
    engine_config: EngineRuntimeConfig,
    engine_config_explicit: bool,
    engine_config_origin: ConfigOrigin,
    tenant_quota_defaults: TenantQuotaLimits,
    tenant_default_organization: Option<String>,
    config_origin_overrides: Vec<(&'static str, ConfigOrigin)>,
    connector_providers: Vec<Arc<dyn CapabilityProvider>>,
    capabilities: Vec<CapabilityBinding>,
    unavailable_optional_capabilities: BTreeMap<String, BTreeSet<String>>,
    extensions: Vec<String>,
    egress_authorizer: Option<Arc<dyn EgressAuthorizer>>,
    graph_node_activation_port: Option<Arc<dyn GraphNodeActivationPort>>,
    worker_activation_port: Option<Arc<dyn WorkerActivationPort>>,
    remote_operator_port: Option<Arc<dyn RemoteOperatorPort>>,
    worker_concurrency: Option<usize>,
    inline_chain_limit: Option<usize>,
    worker_concurrency_environment: Option<usize>,
    cache_provider: Option<Arc<dyn CacheProvider>>,
    node_cache_policy_enabled: bool,
    cache_control: Option<Arc<dyn CacheControlPort>>,
    circuit_breaker: Option<Arc<dyn CircuitBreakerStore>>,
    workflow_circuit_breaker: Option<Arc<dyn WorkflowCircuitBreakerStore>>,
    artifact_store: Option<Arc<dyn ArtifactStorePort>>,
    streaming_artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    schema_registry: Option<Arc<dyn SchemaResolverPort>>,
    asset_registry: Option<Arc<dyn AssetResolverPort>>,
    expression_function_port: Option<Arc<dyn ExpressionFunctionPort>>,
    lock_port: Option<Arc<dyn LockPort>>,
    human_tasks: Option<Arc<dyn HumanTaskPort>>,
    authorization: Option<Arc<dyn AuthorizationPort>>,
    observability: Option<ObservabilityBundle>,
    connector_services: Vec<(String, Arc<dyn Any + Send + Sync>)>,
    resources: Vec<Arc<dyn ResourceLifecycle>>,
    workflow_registry_limits: WorkflowRegistryLimits,
    definition_loader: Option<Arc<dyn DefinitionLoader>>,
}

impl RuntimeBuilder {
    /// Creates a builder with development configuration and protocol defaults.
    pub fn new() -> Self {
        #[cfg(feature = "protocol")]
        let remote_operator_port: Option<Arc<dyn RemoteOperatorPort>> =
            Some(Arc::new(RemoteOperatorClient::default()));
        #[cfg(not(feature = "protocol"))]
        let remote_operator_port = None;
        Self {
            config: RuntimeConfig::development(),
            remote_port_bridge: None,
            #[cfg(feature = "protocol")]
            auxiliary_port_bridge: None,
            in_process_adapters: None,
            stateless_extensions: None,
            remote_engine_membership: true,
            engine_identity_options: None,
            packages: Vec::new(),
            expression_functions: Vec::new(),
            expression_function_timeout: Duration::from_millis(100),
            #[cfg(all(
                feature = "protocol",
                feature = "plugin-host",
                feature = "plugin-manager",
                not(target_arch = "wasm32")
            ))]
            verified_plugin_connectors: Vec::new(),
            #[cfg(all(
                feature = "protocol",
                feature = "plugin-host",
                feature = "plugin-manager",
                not(target_arch = "wasm32")
            ))]
            activated_providers: Vec::new(),
            #[cfg(all(
                feature = "protocol",
                feature = "plugin-host",
                feature = "plugin-manager",
                not(target_arch = "wasm32")
            ))]
            sidecar_providers: Vec::new(),
            #[cfg(all(
                feature = "protocol",
                feature = "plugin-host",
                feature = "plugin-manager",
                not(target_arch = "wasm32")
            ))]
            plugin_status_provider: None,
            connector_profile: None,
            decimal_expressions_enabled: true,
            engine_config: EngineRuntimeConfig::default(),
            engine_config_explicit: false,
            engine_config_origin: ConfigOrigin::Option,
            tenant_quota_defaults: TenantQuotaLimits::default(),
            tenant_default_organization: None,
            config_origin_overrides: Vec::new(),
            connector_providers: Vec::new(),
            capabilities: Vec::new(),
            unavailable_optional_capabilities: BTreeMap::new(),
            extensions: Vec::new(),
            egress_authorizer: None,
            graph_node_activation_port: None,
            worker_activation_port: None,
            remote_operator_port,
            worker_concurrency: None,
            inline_chain_limit: None,
            worker_concurrency_environment: None,
            cache_provider: None,
            node_cache_policy_enabled: true,
            cache_control: None,
            circuit_breaker: None,
            workflow_circuit_breaker: None,
            artifact_store: None,
            streaming_artifacts: None,
            schema_registry: None,
            asset_registry: None,
            expression_function_port: None,
            lock_port: None,
            human_tasks: None,
            authorization: None,
            observability: None,
            connector_services: Vec::new(),
            resources: Vec::new(),
            workflow_registry_limits: WorkflowRegistryLimits::default(),
            definition_loader: None,
        }
    }

    /// Sets the base runtime configuration used to construct the Host.
    pub fn with_config(mut self, config: RuntimeConfig) -> Self {
        self.config = config;
        self
    }

    /// Registers a synchronous, pure function available to workflow expressions.
    pub fn expression_function(
        mut self,
        name: impl Into<String>,
        version: impl Into<String>,
        args: u8,
        handler: impl Fn(&[serde_json::Value]) -> Result<serde_json::Value, FunctionFailure>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.expression_functions
            .push(ExpressionFunctionRegistration {
                declaration: WorkflowFunction {
                    name: name.into(),
                    version: version.into(),
                    args,
                    args_schema: None,
                    result_schema: None,
                },
                handler: Box::new(handler),
            });
        self
    }

    /// Sets the maximum duration accepted for one expression function call.
    pub fn expression_function_timeout(mut self, timeout: Duration) -> Self {
        self.expression_function_timeout = timeout;
        self
    }

    /// Connects the Host to durable ports through a remote PortBridge.
    pub fn with_remote_ports(mut self, config: RemotePortBridgeConfig) -> Self {
        self.remote_port_bridge = Some(config);
        self
    }

    /// Installs durable adapters directly in the Rust Host process.
    ///
    /// This is an explicit durable composition. It cannot be combined with a remote
    /// PortBridge, and it never falls back to the in-memory stateless profile.
    pub fn with_in_process_adapters(mut self, adapters: AdapterBundle) -> Self {
        self.in_process_adapters = Some(adapters);
        self
    }

    /// Installs the Host authorization policy used by scoped control operations.
    #[must_use]
    pub fn with_authorization(mut self, authorization: Arc<dyn AuthorizationPort>) -> Self {
        self.authorization = Some(authorization);
        self
    }

    /// Installs the logging, tracing, event, decision, and metrics sinks used by the Host.
    #[must_use]
    pub fn with_observability(mut self, bundle: ObservabilityBundle) -> Self {
        self.observability = Some(bundle);
        self
    }

    /// Installs a named connector service, such as the `http` service a first-party package needs.
    ///
    /// An adapter bundle that declares the same port keeps precedence over this service.
    #[must_use]
    pub fn with_connector_service(
        mut self,
        name: impl Into<String>,
        port: Arc<dyn Any + Send + Sync>,
    ) -> Self {
        self.connector_services.push((name.into(), port));
        self
    }

    /// Registers a resource whose quiesce and shutdown the Host drives with its own lifecycle.
    #[must_use]
    pub fn with_resource(mut self, resource: Arc<dyn ResourceLifecycle>) -> Self {
        self.resources.push(resource);
        self
    }

    /// Installs the circuit-breaker store used by connector retry policies.
    #[must_use]
    pub fn with_circuit_breaker(mut self, store: Arc<dyn CircuitBreakerStore>) -> Self {
        self.circuit_breaker = Some(store);
        self
    }

    /// Installs the shared workflow circuit-breaker store used for workflow admission and control.
    #[must_use]
    pub fn with_workflow_circuit_breaker(
        mut self,
        store: Arc<dyn WorkflowCircuitBreakerStore>,
    ) -> Self {
        self.workflow_circuit_breaker = Some(store);
        self
    }

    /// Installs the human-task port used by approval and form nodes.
    #[must_use]
    pub fn with_human_tasks(mut self, port: Arc<dyn HumanTaskPort>) -> Self {
        self.human_tasks = Some(port);
        self
    }

    /// Installs the packages that a component project started and the providers that the Host
    /// offers them. The runtime owns their processes from here on.
    #[cfg(all(
        feature = "protocol",
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    #[must_use]
    pub fn with_activated_plugins(
        mut self,
        plugins: ActivatedPluginSet,
        providers: Vec<Arc<dyn CapabilityProvider>>,
    ) -> Self {
        self.sidecar_providers
            .extend(plugins.capability_providers().iter().cloned());
        let (packages, supervisor) = plugins.into_parts();
        self.verified_plugin_connectors.extend(
            packages
                .into_iter()
                .map(|(installed, package)| (installed, Box::new(package) as _)),
        );
        self.activated_providers.extend(providers);
        self.plugin_status_provider = Some(Arc::new(SupervisorPluginStatusProvider {
            identities: supervisor.instance_identities(),
            supervisor: Arc::clone(&supervisor),
        }));
        self.resources
            .push(Arc::new(PluginSupervisorResource { supervisor }));
        self
    }

    /// Binds the capabilities of the activated packages and resolves their external services.
    ///
    /// A sidecar reaches such a service only through its declared capabilities, so the service is
    /// available exactly when a provider offers all of them. A provider of the application takes
    /// precedence over the provider that a sidecar serves itself.
    #[cfg(all(
        feature = "protocol",
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    fn bind_activated_services(
        &mut self,
        runtime_config: &Arc<RuntimeConfigManager>,
    ) -> Result<(), CoreError> {
        let mut provided = self
            .capabilities
            .iter()
            .map(|binding| binding.capability().to_owned())
            .collect::<BTreeSet<_>>();
        let limits = ConnectorLimitPolicy::new(Arc::clone(runtime_config));
        let providers = self
            .activated_providers
            .iter()
            .chain(&self.connector_providers)
            .chain(&self.sidecar_providers)
            .cloned()
            .collect::<Vec<_>>();
        for (_, package) in &self.verified_plugin_connectors {
            for requirement in &package.manifest().capability_requirements {
                if provided.contains(&requirement.name) {
                    continue;
                }
                let binding = connector_profile::bind_requirement(
                    requirement,
                    &providers,
                    self.egress_authorizer.is_some(),
                    &limits,
                )
                .map_err(connector_profile::startup_error)?;
                if let Some(binding) = binding {
                    provided.insert(requirement.name.clone());
                    self.capabilities.push(binding);
                }
            }
        }
        let mut services = BTreeSet::new();
        for (_, package) in &self.verified_plugin_connectors {
            let manifest = package.manifest();
            if manifest.capability_requirements.is_empty() {
                continue;
            }
            let missing = manifest
                .capability_requirements
                .iter()
                .map(|requirement| requirement.name.as_str())
                .filter(|name| !provided.contains(*name))
                .collect::<Vec<_>>();
            for service in &manifest.required_services {
                if HOST_OWNED_SERVICES.contains(&service.as_str())
                    || self
                        .connector_services
                        .iter()
                        .any(|(name, _)| name == service)
                {
                    continue;
                }
                if !missing.is_empty() {
                    return Err(CoreError::CapabilityUnavailable {
                        capability: format!(
                            "{} (needed by package {} and not provided by this Host)",
                            missing.join(", "),
                            manifest.package_id
                        ),
                    });
                }
                services.insert(service.clone());
            }
        }
        self.connector_services.extend(
            services
                .into_iter()
                .map(|name| (name, Arc::new(()) as Arc<dyn Any + Send + Sync>)),
        );
        Ok(())
    }

    #[cfg(feature = "runtime")]
    pub(crate) fn with_stateless_extensions(mut self, extensions: AdapterBundle) -> Self {
        self.stateless_extensions = Some(extensions);
        self
    }

    /// Controls whether a remote bridge supplies the host's engine membership port.
    pub fn with_remote_engine_membership(mut self, enabled: bool) -> Self {
        self.remote_engine_membership = enabled;
        self
    }

    /// Sets engine identity values used for membership registration.
    pub fn with_engine_identity_options(mut self, options: EngineIdentityOptions) -> Self {
        self.engine_identity_options = Some(options);
        self
    }

    /// Installs a connector package for runtime invocation.
    pub fn install_connector<P>(mut self, package: P) -> Self
    where
        P: ConnectorPackage + 'static,
    {
        self.packages.push(Box::new(package));
        self
    }

    #[cfg(feature = "runtime")]
    pub(crate) fn install_boxed_connector(mut self, package: Box<dyn ConnectorPackage>) -> Self {
        self.packages.push(package);
        self
    }

    /// Binds a connector capability to its provider implementation.
    pub fn provide_capability(mut self, binding: CapabilityBinding) -> Self {
        self.capabilities.push(binding);
        self
    }

    /// Sets the validated connector profile used during Host startup.
    pub fn with_connector_profile(mut self, profile: ConnectorProfile) -> Self {
        self.connector_profile = Some(profile);
        self
    }

    /// Selects whether `$decimal` expressions are available to workflows in this runtime.
    ///
    /// This is enabled by default for compatibility. Compositions that select a profile without
    /// service capabilities should disable it so workflow registration, cached validation, and
    /// execution all enforce the same profile policy.
    pub fn with_decimal_expressions(mut self, enabled: bool) -> Self {
        self.decimal_expressions_enabled = enabled;
        self
    }

    /// Seeds the live runtime configuration shared by the Host and the connector ceilings.
    pub fn with_engine_config(mut self, config: EngineRuntimeConfig) -> Self {
        self.engine_config = config;
        self.engine_config_explicit = true;
        self
    }

    /// Names the organization that can use every installed operator and the Host egress policy.
    ///
    /// Any other organization starts without grants. The default is `local`.
    pub fn with_default_organization(mut self, organization: impl Into<String>) -> Self {
        self.tenant_default_organization = Some(organization.into());
        self
    }

    /// Sets default tenant quota limits for the runtime.
    pub fn with_tenant_quota_defaults(mut self, limits: TenantQuotaLimits) -> Self {
        self.tenant_quota_defaults = limits;
        self
    }

    /// Sets count, canonical byte, and eviction limits for process-local definitions.
    pub fn with_workflow_registry_limits(mut self, limits: WorkflowRegistryLimits) -> Self {
        self.workflow_registry_limits = limits;
        self
    }

    /// Installs an application-owned loader for workflow definitions missing from the Host.
    pub fn with_definition_loader(mut self, loader: Arc<dyn DefinitionLoader>) -> Self {
        self.definition_loader = Some(loader);
        self
    }

    /// Installs the engine configuration normalized from public HostOptions.
    pub fn with_host_options_engine_config(
        mut self,
        config: EngineRuntimeConfig,
        host_option_paths: &[&'static str],
        default_derived_config_paths: &[&'static str],
        worker_concurrency: Option<usize>,
        environment_concurrency: Option<usize>,
    ) -> Self {
        self.engine_config = config;
        self.engine_config_explicit = false;
        self.engine_config_origin = ConfigOrigin::Default;
        self.config_origin_overrides = host_option_paths
            .iter()
            .map(|path| (*path, ConfigOrigin::HostOptions))
            .collect();
        self.config_origin_overrides.extend(
            default_derived_config_paths
                .iter()
                .map(|path| (*path, ConfigOrigin::DefaultDerived)),
        );
        if worker_concurrency.is_none() && environment_concurrency.is_none() {
            self.config_origin_overrides
                .push(("worker.concurrency", ConfigOrigin::DefaultDerived));
        }
        self.worker_concurrency = worker_concurrency;
        self.worker_concurrency_environment = environment_concurrency;
        self
    }

    /// Registers a provider that resolves capabilities declared by connector packages.
    pub fn register_connector_provider(mut self, provider: Arc<dyn CapabilityProvider>) -> Self {
        self.connector_providers.push(provider);
        self
    }

    /// Enables a named runtime extension.
    pub fn extension(mut self, name: impl Into<String>) -> Self {
        self.extensions.push(name.into());
        self
    }

    /// Lets a completion commit its ready pure successors with it as one atomic chain.
    ///
    /// `limit` counts the completing node; `0` and `1` keep every node as its own activation, which
    /// is the default. The chain applies only when the execution store supports delta chains
    /// (PostgreSQL); other stores run separate activations.
    pub fn inline_chain_limit(mut self, limit: usize) -> Self {
        self.inline_chain_limit = Some(limit);
        self
    }

    /// Sets the policy used to authorize outbound connector requests.
    pub fn egress_authorizer(mut self, authorizer: Arc<dyn EgressAuthorizer>) -> Self {
        self.egress_authorizer = Some(authorizer);
        self
    }

    /// Sets the port used to dispatch graph-node activations.
    pub fn graph_node_activation_port(mut self, port: Arc<dyn GraphNodeActivationPort>) -> Self {
        self.graph_node_activation_port = Some(port);
        self
    }

    /// Install the common Worker-stream dispatcher used by external workflow extensions.
    pub fn worker_activation_port(mut self, port: Arc<dyn WorkerActivationPort>) -> Self {
        self.worker_activation_port = Some(port);
        self
    }

    /// Sets the remote operator port used for connector calls.
    pub fn remote_operator_port(mut self, port: Arc<dyn RemoteOperatorPort>) -> Self {
        self.remote_operator_port = Some(port);
        self
    }

    /// Sets the maximum worker concurrency for this runtime.
    pub fn worker_concurrency(mut self, concurrency: usize) -> Self {
        self.worker_concurrency = Some(concurrency);
        self
    }

    /// Sets worker concurrency resolved from the process environment.
    pub fn worker_concurrency_from_environment(mut self, concurrency: usize) -> Self {
        self.worker_concurrency_environment = Some(concurrency);
        self
    }

    /// Install the host-owned cache port required by cache connector nodes.
    pub fn with_cache_provider(mut self, provider: Arc<dyn CacheProvider>) -> Self {
        self.cache_provider = Some(provider);
        self
    }

    /// Enables or disables node result caching according to runtime policy.
    pub fn with_node_cache_policy_enabled(mut self, enabled: bool) -> Self {
        self.node_cache_policy_enabled = enabled;
        self
    }

    /// Install the host-owned cache policy/control port required by node cache policies.
    pub fn with_cache_control(mut self, control: Arc<dyn CacheControlPort>) -> Self {
        self.cache_control = Some(control);
        self
    }

    /// Install the host-owned artifact store used to persist artifact references in execution
    /// snapshots and terminal results.
    pub fn with_artifact_store(mut self, store: Arc<dyn ArtifactStorePort>) -> Self {
        self.artifact_store = Some(store);
        self
    }

    /// Install streaming artifact access for providers that return bounded query artifacts.
    pub fn with_streaming_artifacts(mut self, store: Arc<dyn StreamingArtifactStore>) -> Self {
        self.streaming_artifacts = Some(store);
        self
    }

    /// Install the host-owned schema registry required by validation connector nodes.
    pub fn with_schema_registry(mut self, registry: Arc<dyn SchemaResolverPort>) -> Self {
        self.schema_registry = Some(registry);
        self
    }

    /// Installs a remote asset resolver and manages its bridge health and shutdown.
    #[cfg(feature = "protocol")]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub fn with_remote_asset_registry(self, transport: Arc<dyn PortBridgeTransport>) -> Self {
        self.with_remote_auxiliary_ports(transport, vec![RemoteAuxiliaryPort::AssetResolver])
    }

    /// Uses only these ports of a remote bridge and manages its health and shutdown.
    ///
    /// The Host keeps the persistence and queues that it already has, in memory or durable. A
    /// second call replaces the first one.
    #[cfg(feature = "protocol")]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub fn with_remote_auxiliary_ports(
        mut self,
        transport: Arc<dyn PortBridgeTransport>,
        ports: Vec<RemoteAuxiliaryPort>,
    ) -> Self {
        self.auxiliary_port_bridge = Some(AuxiliaryPortBridge::new(transport, ports));
        self
    }

    /// Resolves application expression functions through a remote PortBridge without durable ports.
    #[cfg(feature = "protocol")]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub fn with_remote_expression_functions(
        mut self,
        transport: Arc<dyn PortBridgeTransport>,
    ) -> Self {
        self.expression_function_port =
            Some(Arc::new(RemoteExpressionFunctionPort::new(transport)));
        self
    }

    /// Install the host-owned asset registry required by decision-table connector nodes.
    pub fn with_asset_registry(mut self, registry: Arc<dyn AssetResolverPort>) -> Self {
        self.asset_registry = Some(registry);
        self
    }

    /// Install the host-owned lock port used by durable lock control nodes.
    pub fn with_lock_port(mut self, port: Arc<dyn LockPort>) -> Self {
        self.lock_port = Some(port);
        self
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: remote transport checked above."
    )]
    /// Validates the composition, starts managed resources, and builds the runtime.
    pub async fn build(mut self) -> Result<FlektorRuntime, CoreError> {
        if self.in_process_adapters.is_some() && self.stateless_extensions.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "durable adapters and stateless extensions cannot be combined".into(),
            });
        }
        let mut engine_config = mem::take(&mut self.engine_config);
        let configured_concurrency = self.worker_concurrency.or_else(|| {
            self.engine_config_explicit
                .then_some(engine_config.worker.concurrency)
        });
        let sources = ConfigValueSources::new(engine_config.worker.concurrency);
        let sources = if let Some(value) = configured_concurrency {
            sources.with_host_options(value)
        } else {
            sources
        };
        let concurrency = if let Some(value) = self.worker_concurrency_environment {
            sources.with_environment(value).resolve()
        } else {
            sources.resolve()
        };
        engine_config.worker.concurrency = concurrency.value;
        if let Some(adapters) = self.in_process_adapters.as_mut() {
            adapters.configure_execution_audit(engine_config.audit);
        }
        if let Some(extensions) = self.stateless_extensions.as_mut() {
            extensions.configure_execution_audit(engine_config.audit);
        }
        let mut origin_overrides = mem::take(&mut self.config_origin_overrides);
        if self.worker_concurrency.is_some() || self.worker_concurrency_environment.is_some() {
            origin_overrides.push(("worker.concurrency", concurrency.origin));
        }
        let runtime_config = RuntimeConfigManager::from_config_with_origins(
            engine_config,
            self.engine_config_origin,
            &origin_overrides,
        )?;
        if let Some(profile) = &self.connector_profile {
            let connector_limits = ConnectorLimitPolicy::new(Arc::clone(&runtime_config));
            if !self.capabilities.is_empty() {
                return Err(CoreError::InvalidCommand { reason: "connector profiles require explicit provider bindings; legacy capability bindings cannot be combined".into() });
            }
            let profile_bindings = connector_profile::bind_profile(
                profile,
                &mut self.packages,
                &self.connector_providers,
                self.egress_authorizer.is_some(),
                Some(&connector_limits),
            )
            .await
            .map_err(connector_profile::startup_error)?;
            self.capabilities = profile_bindings.capabilities;
            self.unavailable_optional_capabilities = profile_bindings.unavailable_optional;
        }
        if let Some(adapters) = self.in_process_adapters.as_mut() {
            self.capabilities.extend(adapters.take_capabilities());
        }
        #[cfg(all(
            feature = "protocol",
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        ))]
        self.bind_activated_services(&runtime_config)?;
        if self.worker_activation_port.is_some()
            && self
                .in_process_adapters
                .as_ref()
                .is_some_and(|adapters| !adapters.profile_has_port(DURABLE_ACTIVATION_PORT_NAME))
        {
            return Err(CoreError::CapabilityUnavailable {
                capability: "durable activations for remote workers: the PostgreSQL schema needs \
                             the `cluster` module"
                    .into(),
            });
        }
        if self.remote_port_bridge.is_some() && self.in_process_adapters.is_some() {
            return Err(CoreError::InvalidCommand {
                reason:
                    "remote PortBridge and in-process durable adapters cannot be selected together"
                        .into(),
            });
        }
        if self
            .remote_port_bridge
            .as_ref()
            .is_some_and(|config| config.transport.is_none())
        {
            return Err(CoreError::InvalidCommand {
                reason: "remote port bridge transport is required when remote ports are configured"
                    .into(),
            });
        }
        if let Some(config) = self.remote_port_bridge.as_ref() {
            let require_durable_activation =
                config.durable_activation_required || self.worker_activation_port.is_some();
            let transport = config
                .transport
                .as_deref()
                .expect("remote transport checked above");
            port_bridge::validate_durable_port_bridge_with_activation(
                transport,
                self.remote_engine_membership,
                require_durable_activation,
            )
            .await?;
            if require_durable_activation && let Some(config) = self.remote_port_bridge.as_mut() {
                config.durable_activation_required = true;
            }
        }
        #[cfg(feature = "protocol")]
        if let Some(bridge) = self.auxiliary_port_bridge.as_ref() {
            bridge.health().await?;
        }
        self.build_composition(runtime_config)
    }

    fn build_composition(
        mut self,
        runtime_config: Arc<RuntimeConfigManager>,
    ) -> Result<FlektorRuntime, CoreError> {
        let decimal_expressions_enabled = self.decimal_expressions_enabled;
        let workflow_registry_limits = self.workflow_registry_limits;
        let definition_loader = self.definition_loader.clone();
        let mut expression_functions =
            FunctionRegistry::default().with_call_timeout(self.expression_function_timeout);
        for registration in self.expression_functions.drain(..) {
            expression_functions
                .register(registration.declaration, registration.handler)
                .map_err(|reason| CoreError::InvalidCommand {
                    reason: format!("expression function registry is invalid: {reason}"),
                })?;
        }
        let expression_functions = Arc::new(expression_functions);
        let in_memory_composition = self.in_process_adapters.is_none();
        #[cfg(any(test, feature = "testing", feature = "protocol"))]
        if in_memory_composition && self.node_cache_policy_enabled && self.cache_provider.is_none()
        {
            self.cache_provider = Some(VolatileCache::new(None));
        }
        let declares_port = |adapters: &Option<AdapterBundle>, name: &str| {
            adapters
                .as_ref()
                .is_some_and(|adapters| adapters.profile_has_port(name))
        };
        let in_process_adapters = &self.in_process_adapters;
        let stateless_extensions = &self.stateless_extensions;
        self.connector_services.retain(|(name, _)| {
            !declares_port(in_process_adapters, name) && !declares_port(stateless_extensions, name)
        });
        let configured_engine_membership = self
            .in_process_adapters
            .as_ref()
            .is_some_and(|adapters| adapters.profile_has_port("engine_membership"))
            || self
                .stateless_extensions
                .as_ref()
                .is_some_and(|adapters| adapters.profile_has_port("engine_membership"));
        let engine_membership_enabled =
            configured_engine_membership || self.remote_port_bridge.is_some();
        let engine_identity = match self.engine_identity_options.take() {
            Some(options) => options,
            None => engine_identity_options_from_environment(engine_membership_enabled)?,
        };
        let mut host = if let Some(adapters) = self.in_process_adapters.take() {
            HostBuilder::new()
                .load(self.config.host.clone())
                .builtins_all()
                .adapters(adapters)?
        } else {
            #[cfg(any(feature = "testing", feature = "protocol"))]
            {
                HostBuilder::in_memory()
                    .load(self.config.host.clone())
                    .builtins_all()
            }
            #[cfg(not(any(feature = "testing", feature = "protocol")))]
            {
                return Err(CoreError::InvalidCommand {
                    reason: "in-memory runtime creation requires the `testing` feature".into(),
                });
            }
        };
        host = host
            .engine_identity_options(engine_identity)
            .expression_functions(expression_functions);
        host = host.node_cache_policy_disabled(!self.node_cache_policy_enabled);
        if let Some(max_job_wait_ms) = runtime_config.try_integer_at("worker.maxJobWaitMs") {
            host = host.max_job_wait(Duration::from_millis(max_job_wait_ms));
        }
        host = host.tenant_quota_defaults(self.tenant_quota_defaults.clone());
        if let Some(organization) = self.tenant_default_organization.take() {
            host = host.tenant_default_organization(organization);
        }
        if in_memory_composition && self.config.host.log_sink.is_none() {
            host = host.log_sink(Arc::new(StderrLogSink));
        }
        if let Some(extensions) = self.stateless_extensions.take() {
            host = host.adapters(extensions)?;
        }
        for (name, port) in mem::take(&mut self.connector_services) {
            host = host.port(&name, Arc::new(ConnectorAdapter::new(name.clone(), port)))?;
        }
        if let Some(bundle) = self.observability.take() {
            host = host.observability(bundle);
        }
        for resource in self.resources.drain(..) {
            host = host.resource(resource);
        }
        for (capability, operations) in mem::take(&mut self.unavailable_optional_capabilities) {
            host = host.optional_capability_provider_unavailable(capability, operations);
        }
        if let Some(remote_port_bridge) = self.remote_port_bridge.take() {
            host = host.remote_port_bridge_with_engine_membership(
                remote_port_bridge,
                self.remote_engine_membership,
            );
        }
        if !self.remote_engine_membership && !configured_engine_membership {
            // A managed Host owns one process, so its membership lease can stay local.
            let membership = InMemoryEngineMembership::new(
                Arc::new(SystemClock),
                EngineMembershipConfig::default(),
            )
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
            host = host.engine_membership_port(Arc::new(membership));
        }
        if let Some(provider) = self.cache_provider.take() {
            host = host.port("cache", provider)?;
        }
        if let Some(control) = self.cache_control.take() {
            host = host.port("cache_control", control)?;
        }
        if let Some(circuit_breaker) = self.circuit_breaker.take() {
            host = host.port("circuit_breaker", circuit_breaker)?;
        }
        if let Some(workflow_circuit_breaker) = self.workflow_circuit_breaker.take() {
            host = host.port("workflow_circuit_breaker", workflow_circuit_breaker)?;
        }
        if let Some(store) = self.artifact_store.take() {
            host = host.port("artifact_store", store)?;
        }
        if let Some(registry) = self.schema_registry.take() {
            host = host.port("schema_registry", registry)?;
        }
        if let Some(registry) = self.asset_registry.take() {
            host = host.port("asset_registry", registry)?;
        }
        if let Some(port) = self.expression_function_port.take() {
            host = host.expression_function_port(port);
        }
        if let Some(port) = self.lock_port.take() {
            host = host.port("lock", port)?;
        }
        if let Some(human_tasks) = self.human_tasks.take() {
            host = host.port("human_tasks", human_tasks)?;
        }
        if let Some(authorization) = self.authorization.take() {
            host = host.authorization(authorization);
        }
        #[cfg(feature = "protocol")]
        if let Some(bridge) = self.auxiliary_port_bridge.take() {
            host = bridge.install(host)?;
        }
        #[cfg(all(
            feature = "protocol",
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        ))]
        let plugin_status_provider = self.plugin_status_provider.clone();
        #[cfg(not(all(
            feature = "protocol",
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        )))]
        let plugin_status_provider = None;
        let retained_payload_limit = runtime_config
            .try_integer_at("limits.retainedPayloadBytes")
            .and_then(|limit| usize::try_from(limit).ok());
        let mut host = self.configure_host(host, Arc::clone(&runtime_config))?;
        if retained_payload_limit.is_some() {
            host = host.retained_payload_limit(retained_payload_limit);
        }
        let host = host.build()?;
        let mut runtime =
            FlektorRuntime::from_host_with_runtime_manager_and_plugin_status_and_decimal_policy(
                host,
                runtime_config,
                plugin_status_provider,
                decimal_expressions_enabled,
            )?;
        runtime.set_workflow_registry_limits(workflow_registry_limits)?;
        if let Some(loader) = definition_loader {
            runtime.set_definition_loader(loader)?;
        }
        Ok(runtime)
    }

    fn configure_host(
        self,
        mut host: HostBuilder,
        runtime_config: Arc<RuntimeConfigManager>,
    ) -> Result<HostBuilder, CoreError> {
        for package in self.packages {
            host = host.install_boxed(package);
        }
        #[cfg(all(
            feature = "protocol",
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        ))]
        for (installed, package) in self.verified_plugin_connectors {
            host = host.verified_plugin_connector(installed, package);
        }
        for extension in self.extensions {
            host = host.extension(extension);
        }
        if !self.capabilities.is_empty() {
            let registry = CapabilityRegistry::new(self.capabilities, runtime_config)?;
            host = host.connector_port::<CapabilityConnectorKey>(Arc::new(registry));
        } else {
            runtime_config.register_dependency_capacities(BTreeMap::new())?;
        }
        if let Some(authorizer) = self.egress_authorizer {
            host = host.connector_port::<EgressAuthorizerConnectorKey>(authorizer);
        }
        if let Some(port) = self.graph_node_activation_port {
            host = host.connector_port::<GraphNodeActivationConnectorKey>(port);
        }
        if let Some(port) = self.worker_activation_port {
            host = host.connector_port::<WorkerActivationConnectorKey>(port);
        }
        if let Some(port) = self.remote_operator_port {
            host = host.remote_operator_port(port);
        }
        if let Some(limit) = self.inline_chain_limit {
            host = host.inline_chain_limit(limit);
        }
        Ok(host)
    }
}

#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
struct PluginSupervisorResource {
    supervisor: Arc<PluginProcessSupervisor>,
}

#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
struct SupervisorPluginStatusProvider {
    identities: Vec<PluginInstanceIdentity>,
    supervisor: Arc<PluginProcessSupervisor>,
}

#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
#[async_trait::async_trait]
impl HostPluginStatusProvider for SupervisorPluginStatusProvider {
    async fn snapshot(&self, limit: usize) -> HostPluginStatusSnapshot {
        let mut packages = Vec::with_capacity(self.identities.len().min(limit));
        for identity in self.identities.iter().take(limit) {
            let applied_identity = HostPluginIdentity {
                package_id: identity.package_id.clone(),
                version: identity.package_version.clone(),
                target_triple: identity.target_triple.clone(),
                artifact_sha256: identity.artifact_sha256.clone(),
            };
            let state = match self.supervisor.status(identity.instance_id()).await.state {
                PluginLifecycleStatus::Prepared | PluginLifecycleStatus::Starting => {
                    HostPluginState::Starting
                }
                PluginLifecycleStatus::Healthy => HostPluginState::Active,
                PluginLifecycleStatus::Draining => HostPluginState::Draining,
                PluginLifecycleStatus::Stopped => HostPluginState::Stopped,
                PluginLifecycleStatus::Failed => HostPluginState::Failed,
            };
            packages.push(HostPluginPackageStatus {
                desired_identity: Some(applied_identity.clone()),
                applied_identity: Some(applied_identity),
                state,
                installed: true,
                verified: true,
                active: matches!(state, HostPluginState::Active | HostPluginState::Draining),
                failed: state == HostPluginState::Failed,
                ..HostPluginPackageStatus::default()
            });
        }
        HostPluginStatusSnapshot {
            packages,
            truncated: self.identities.len() > limit,
        }
    }
}

#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
#[async_trait::async_trait]
impl ResourceLifecycle for PluginSupervisorResource {
    fn name(&self) -> &str {
        "plugin_process_supervisor"
    }

    fn quiesce(&self) {}

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.supervisor
            .stop(deadline)
            .await
            .map_err(|_| CoreError::InvalidCommand {
                reason: "plugin process supervisor shutdown failed".into(),
            })
    }
}

impl Default for RuntimeBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;

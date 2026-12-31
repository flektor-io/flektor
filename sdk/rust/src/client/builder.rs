use std::env::{self, VarError};
use std::ffi::OsString;
#[cfg(not(feature = "egress"))]
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
#[cfg(all(
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
use tokio::time::Instant as TimeInstant;

#[cfg(all(feature = "plugin-manager", not(target_arch = "wasm32")))]
use crate::adapters::remote::{PortBridgeAdapterService, PortBridgeRouter};
#[cfg(feature = "plugin-manager")]
use crate::host::HostProfileSelection;
use crate::host::internal::{HostServer, HostServerOptions, ManagedHost};
use crate::host::{
    AdapterBundle, CapabilityBinding, CapacityFinding, ConnectorProviderContext,
    ConnectorProviderFactory, HostComposition, HostCompositionError, HostCompositionParts,
    HostConfigError, HostProfile, NormalizedHostConfig, PortBridgeEndpoint, PortBridgeProtocol,
    SecurityOptions, StorageMode, connector_profile_startup_error,
};
use crate::plugins::api::{
    CapabilityProvider, ConnectorPackage, ConnectorProfile, OperatorRegistration,
    SecretHandleResolver, StaticConnectorPackage,
};
use crate::runtime::{FlektorRuntime, RemoteAuxiliaryPort, RemotePortBridgeConfig, RuntimeBuilder};
use crate::{
    Flektor, FlektorError, HostOptions, NodeCachePolicyMode, ResponseLimits, Scope,
    SwappableEgressAuthorizer,
};
use flektor_contracts::domain::error::{CoreError, ErrorPhase, FlektorError as ErrorEnvelope};
use flektor_contracts::port_bridge::PortBridgeTransport;
use flektor_contracts::ports::{
    AdminRole, EgressAuthorizer, EgressPolicyControlPort, RequestIdentityVerifier, ScopeGrant,
};
#[cfg(not(feature = "egress"))]
use flektor_contracts::ports::{EgressError, EgressResolver};
use flektor_host::embedded_host::{
    EmbeddedControlOptions, ResultReservationWindow, ScopedControlCredential,
};
use flektor_host::managed_host_process::ManagedHostProcess;
use flektor_host::protocol_impl::ServerTransportLimits;
use flektor_host::protocol_impl::engine_service::port_bridge::{
    ConnectPortBridgeClient, JsonPortBridgeClient,
};
#[cfg(feature = "egress")]
use flektor_host::remote_definition::SystemEgressResolver;
use flektor_host::secrets::composite::SecretRefreshResource;
use flektor_runtime::internal::CloseTimeout;

use super::Worker;
use super::random_host_token;
#[cfg(all(
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
use flektor_host::plugin_host::{ActivatedPluginSet, PluginProcessSupervisor};
#[cfg(all(feature = "plugin-manager", not(target_arch = "wasm32")))]
use flektor_host::plugin_manager::ComponentHostProfileId;
#[cfg(feature = "plugin-manager")]
use flektor_host::plugin_manager::{ComponentBootstrapOptions, ComponentProject};

#[cfg(not(feature = "egress"))]
struct DisabledEgressResolver;

#[cfg(not(feature = "egress"))]
#[async_trait::async_trait]
impl EgressResolver for DisabledEgressResolver {
    async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        Err(EgressError::Resolution {
            host: "<redacted>".into(),
            message: "egress support is not enabled".into(),
        })
    }
}

struct FlektorBuildEnvironment {
    worker_concurrency: Option<usize>,
    secrets_directory: Option<OsString>,
    engine_host_binary: Option<OsString>,
}

impl FlektorBuildEnvironment {
    #[expect(
        clippy::disallowed_methods,
        reason = "FlektorBuilder is the SDK composition root for managed Host environment inputs."
    )]
    fn from_environment(
        options: &HostOptions,
        isolation: Isolation,
    ) -> Result<Self, HostConfigError> {
        let worker_concurrency = if options.storage.worker.concurrency.is_some() {
            None
        } else {
            match env::var("FLEKTOR_WORKER_CONCURRENCY") {
                Ok(value) => Some(
                    value
                        .parse::<usize>()
                        .map_err(|_| HostConfigError::invalid("FLEKTOR_WORKER_CONCURRENCY"))?,
                ),
                Err(VarError::NotPresent) => None,
                Err(VarError::NotUnicode(_)) => {
                    return Err(HostConfigError::invalid("FLEKTOR_WORKER_CONCURRENCY"));
                }
            }
        };
        Ok(Self {
            worker_concurrency,
            secrets_directory: (isolation == Isolation::InProcess)
                .then(|| env::var_os("FLEKTOR_SECRETS_DIR"))
                .flatten(),
            engine_host_binary: (isolation == Isolation::Process)
                .then(|| env::var_os("FLEKTOR_ENGINE_HOST_BIN"))
                .flatten(),
        })
    }
}

/// Builds a managed Host from one explicit storage and extension composition.
#[must_use]
#[non_exhaustive]
pub struct FlektorBuilder {
    scope: Scope,
    options: HostOptions,
    composition: HostComposition,
    operators: Vec<OperatorRegistration>,
    composition_was_set: bool,
    isolation: Isolation,
    transport: SessionTransport,
    secret_handle_resolver: Option<Arc<dyn SecretHandleResolver>>,
    identity_verifier: Option<Arc<dyn RequestIdentityVerifier>>,
    #[cfg(feature = "plugin-manager")]
    bootstrap: ComponentBootstrapOptions,
}

struct ManagedRuntimeBuild {
    scope: Scope,
    options: HostOptions,
    composition: HostComposition,
    secret_handle_resolver: Option<Arc<dyn SecretHandleResolver>>,
    identity_verifier: Option<Arc<dyn RequestIdentityVerifier>>,
    transport: SessionTransport,
    normalized: NormalizedHostConfig,
    scope_credentials: Vec<ScopedControlCredential>,
    composed_profile: Option<HostProfile>,
    caller_identities: bool,
    #[cfg(feature = "plugin-manager")]
    bootstrap: ComponentBootstrapOptions,
    #[cfg(feature = "plugin-manager")]
    normalized_project: Option<ComponentProject>,
    #[cfg(feature = "plugin-manager")]
    managed_project_adapters: bool,
    #[cfg(all(
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    component_activation_deadline: TimeInstant,
}

struct ManagedSessionReady {
    runtime: FlektorRuntime,
    scope: Scope,
    token: String,
    scope_credentials: Vec<ScopedControlCredential>,
    caller_identities: bool,
    identity_verifier: Option<Arc<dyn RequestIdentityVerifier>>,
    transport: SessionTransport,
    response_limits: ResponseLimits,
    close_timeout: CloseTimeout,
    control_options: EmbeddedControlOptions,
    profile_identity: Option<(String, u32)>,
    server_options: HostServerOptions,
    transport_limits: ServerTransportLimits,
    egress_control: Arc<dyn EgressPolicyControlPort>,
    plugin_processes: PluginProcesses,
}

/// Extensions and connectors that one managed runtime installs before it is built.
struct RuntimeAdapters {
    storage: StorageMode,
    extensions: Option<AdapterBundle>,
    connector_profile: Option<ConnectorProfile>,
    packages: Vec<Box<dyn ConnectorPackage>>,
    capabilities: Vec<CapabilityBinding>,
}

impl RuntimeAdapters {
    fn install_into(self, mut builder: RuntimeBuilder) -> RuntimeBuilder {
        match self.storage {
            StorageMode::Stateless => {
                if let Some(extensions) = self.extensions {
                    builder = builder.with_stateless_extensions(extensions);
                }
            }
            StorageMode::Durable(adapters) => {
                builder = builder.with_in_process_adapters(*adapters);
            }
        }
        if let Some(profile) = self.connector_profile {
            builder = builder.with_connector_profile(profile);
        }
        for package in self.packages {
            builder = builder.install_boxed_connector(package);
        }
        for binding in self.capabilities {
            builder = builder.provide_capability(binding);
        }
        builder
    }
}

impl PortBridgeEndpoint {
    fn install_into(
        self,
        builder: RuntimeBuilder,
        max_body_bytes: u64,
        auxiliary_ports: Vec<RemoteAuxiliaryPort>,
    ) -> Result<RuntimeBuilder, FlektorError> {
        let Self {
            endpoint,
            token,
            protocol,
        } = self;
        let transport: Arc<dyn PortBridgeTransport> = match protocol {
            PortBridgeProtocol::Json => Arc::new(
                JsonPortBridgeClient::connect(endpoint.clone())
                    .map_err(|error| FlektorError::Host(error.to_string()))?
                    .with_max_body_bytes(max_body_bytes)
                    .with_optional_authorization(token.clone()),
            ),
            PortBridgeProtocol::Connect => Arc::new(
                ConnectPortBridgeClient::connect(endpoint.clone())
                    .map_err(|error| FlektorError::Host(error.to_string()))?
                    .with_optional_authorization(token.clone()),
            ),
        };
        if !auxiliary_ports.is_empty() {
            return Ok(builder.with_remote_auxiliary_ports(transport, auxiliary_ports));
        }
        let config = RemotePortBridgeConfig::new(endpoint, 10_000)
            .with_optional_authorization(token)
            .with_transport(transport);
        Ok(builder.with_remote_ports(config))
    }
}

/// The plugin processes that a managed session starts. A startup step that fails stops them.
#[derive(Default)]
struct PluginProcesses {
    #[cfg(all(
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    supervisor: Option<Arc<PluginProcessSupervisor>>,
}

impl PluginProcesses {
    async fn stop(&self) {
        #[cfg(all(
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        ))]
        if let Some(supervisor) = &self.supervisor {
            let _ = supervisor.stop(Duration::from_secs(5)).await;
        }
    }

    async fn stop_on_error<T>(&self, outcome: Result<T, FlektorError>) -> Result<T, FlektorError> {
        if outcome.is_err() {
            self.stop().await;
        }
        outcome
    }
}

impl Scope {
    /// Grants the credential that a managed session uses for its own organization.
    fn managed_credential(
        &self,
        host_token: String,
    ) -> Result<ScopedControlCredential, FlektorError> {
        let grant = |role| ScopeGrant {
            organization: self.organization.clone(),
            project: None,
            environment: None,
            role,
        };
        ScopedControlCredential::static_token(
            host_token,
            vec![
                grant(AdminRole::WorkflowUser),
                grant(AdminRole::HostAdministrator),
            ],
        )
        .map_err(FlektorError::Host)
    }
}

impl SecurityOptions {
    fn resolve_credentials(
        &self,
        resolver: Option<&dyn SecretHandleResolver>,
    ) -> Result<Vec<ScopedControlCredential>, FlektorError> {
        let mut credentials = Vec::with_capacity(self.credentials.len());
        for configured in &self.credentials {
            configured.validate().map_err(|_| {
                FlektorError::Host("scope credential configuration is invalid".into())
            })?;
            if let Some(token) = configured.token.as_ref() {
                let resolver = resolver.ok_or_else(|| {
                    FlektorError::Host("scope credential secret resolver is not configured".into())
                })?;
                let resolved = resolver.resolve(&token.reference).map_err(|_| {
                    FlektorError::Host("scope credential secret is unavailable".into())
                })?;
                let resolved = String::from_utf8(resolved)
                    .map_err(|_| FlektorError::Host("scope credential secret is invalid".into()))?;
                credentials.push(
                    ScopedControlCredential::static_token(resolved, configured.grants.clone())
                        .map_err(FlektorError::Host)?,
                );
            } else if let Some(identity) = configured.identity.as_ref() {
                credentials.push(
                    ScopedControlCredential::verified_identity(
                        identity.issuer.clone(),
                        identity.subject.clone(),
                        configured.grants.clone(),
                    )
                    .map_err(FlektorError::Host)?,
                );
            }
        }
        Ok(credentials)
    }
}

/// Selects where the managed Host runs relative to the application.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Isolation {
    #[default]
    /// Runs the managed Host in the current application process.
    InProcess,
    /// Runs the managed Host through an isolated engine process.
    Process,
}

/// Selects how an in-process managed session reaches its Host.
///
/// Process isolation always connects through the child process's loopback listener and ignores
/// this choice.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionTransport {
    #[default]
    /// Calls the Host's services in memory and binds no listener. The session's `endpoint`,
    /// `token`, and `connection` return `None`, so external workers and tools cannot attach.
    InMemory,
    /// Binds the Host's loopback engine and control listeners, which external workers and tools
    /// reach through the session's `connection`.
    Loopback,
}

impl FlektorBuilder {
    pub(crate) fn new(scope: Scope) -> Self {
        Self {
            scope,
            options: HostOptions::default(),
            composition: HostComposition::stateless(),
            operators: Vec::new(),
            composition_was_set: false,
            isolation: Isolation::InProcess,
            transport: SessionTransport::InMemory,
            secret_handle_resolver: None,
            identity_verifier: None,
            #[cfg(feature = "plugin-manager")]
            bootstrap: ComponentBootstrapOptions::default(),
        }
    }

    /// Replaces the Host listener, runtime, security, and connector-profile options.
    pub fn options(mut self, options: HostOptions) -> Self {
        self.options = options;
        self
    }

    /// Adds operations of the application that workflows can call.
    pub fn operators(mut self, operators: impl IntoIterator<Item = OperatorRegistration>) -> Self {
        self.operators.extend(operators);
        self
    }

    /// Replaces the storage and extension composition used to create the Host.
    pub fn composition(mut self, composition: HostComposition) -> Self {
        self.composition = composition;
        self.composition_was_set = true;
        self
    }

    /// Selects the managed Host isolation boundary. Process mode requires the
    /// `flektor-engine-host` executable for the current target.
    pub fn isolation(mut self, isolation: Isolation) -> Self {
        self.isolation = isolation;
        self
    }

    /// Selects how an in-process session reaches its Host. The default serves it in memory; choose
    /// [`SessionTransport::Loopback`] when external workers or tools need the Host's listeners.
    pub fn transport(mut self, transport: SessionTransport) -> Self {
        self.transport = transport;
        self
    }

    /// Sets the Host-owned resolver used by connector profiles and PostgreSQL durability.
    pub fn secret_handle_resolver(mut self, resolver: Arc<dyn SecretHandleResolver>) -> Self {
        self.secret_handle_resolver = Some(resolver);
        self
    }

    /// Sets the verifier for issuer/subject credentials in Host security options.
    pub fn identity_verifier(mut self, verifier: Arc<dyn RequestIdentityVerifier>) -> Self {
        self.identity_verifier = Some(verifier);
        self
    }

    /// Sets the component project, content cache, and offline policy independently of HostOptions.
    #[cfg(feature = "plugin-manager")]
    #[cfg_attr(docsrs, doc(cfg(feature = "plugin-manager")))]
    pub fn bootstrap(mut self, options: ComponentBootstrapOptions) -> Self {
        self.bootstrap = options;
        self
    }

    /// Validates and starts a managed Flektor session.
    pub async fn build(self) -> Result<Flektor, FlektorError> {
        if !self.scope.is_valid() {
            return Err(FlektorError::Host("session scope is invalid".into()));
        }
        let environment = FlektorBuildEnvironment::from_environment(&self.options, self.isolation)
            .map_err(|error| {
                FlektorError::from(ErrorEnvelope::from_core(
                    &error.to_core_error(),
                    ErrorPhase::Planning,
                ))
            })?;
        if self.isolation == Isolation::Process {
            return self.build_process(environment).await;
        }
        #[cfg(all(
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        ))]
        let component_activation_deadline = TimeInstant::now() + Duration::from_secs(60);
        let Self {
            scope,
            options,
            composition,
            operators,
            mut secret_handle_resolver,
            mut identity_verifier,
            transport,
            #[cfg(feature = "plugin-manager")]
            bootstrap,
            ..
        } = self;
        let mut composition = StaticConnectorPackage::group_by_namespace(operators)
            .into_iter()
            .fold(composition, HostComposition::install_connector);
        #[cfg(feature = "plugin-manager")]
        let normalized_project = bootstrap
            .normalize_project()
            .map_err(|error| FlektorError::Host(error.to_string()))?;
        #[cfg(feature = "plugin-manager")]
        let project_profile_selection = normalized_project
            .as_ref()
            .and_then(|project| project.host_profile.as_ref())
            .map(HostProfileSelection::try_from)
            .transpose()
            .map_err(|error| FlektorError::Host(error.to_string()))?;
        #[cfg(feature = "plugin-manager")]
        let managed_project_adapters = normalized_project.as_ref().is_some_and(|project| {
            !project.adapters.is_empty()
                && project
                    .adapters
                    .iter()
                    .all(|adapter| adapter.endpoint.is_some())
        });
        #[cfg(all(feature = "plugin-manager", target_arch = "wasm32"))]
        if normalized_project
            .as_ref()
            .is_some_and(|project| !project.adapters.is_empty())
        {
            return Err(FlektorError::Host(
                "component project adapters are unavailable on this target".into(),
            ));
        }
        #[cfg(all(feature = "plugin-manager", not(feature = "plugin-host")))]
        if normalized_project
            .as_ref()
            .is_some_and(|project| !project.packages.is_empty())
        {
            return Err(FlektorError::Host(
                "component activation requires the `plugin-host` SDK feature".into(),
            ));
        }
        #[cfg(all(feature = "plugin-manager", target_arch = "wasm32"))]
        if normalized_project
            .as_ref()
            .is_some_and(|project| !project.packages.is_empty())
        {
            return Err(FlektorError::Host(
                "native component activation is unavailable on this target".into(),
            ));
        }
        let normalized = options
            .normalized_with_environment(environment.worker_concurrency)
            .map_err(|error| {
                FlektorError::from(ErrorEnvelope::from_core(
                    &error.to_core_error(),
                    ErrorPhase::Planning,
                ))
            })?;
        let mut scope_credentials = normalized
            .security
            .resolve_credentials(secret_handle_resolver.as_deref())?;
        if normalized.sections.identity.is_some() && identity_verifier.is_some() {
            return Err(FlektorError::Host(
                "the identity section cannot be used with a caller identity verifier".into(),
            ));
        }
        let configured_identity =
            normalized
                .configured_caller_identity()
                .await
                .map_err(|error| {
                    FlektorError::from(ErrorEnvelope::from_core(&error, ErrorPhase::Planning))
                })?;
        // A Host with its own identity section gives its token to no caller, only to its parts.
        let caller_identities = configured_identity.is_some();
        if let Some(identity) = configured_identity {
            identity_verifier = Some(identity.verifier);
            scope_credentials.extend(identity.credentials);
        }
        if normalized
            .security
            .credentials
            .iter()
            .any(|credential| credential.identity.is_some())
            && identity_verifier.is_none()
        {
            return Err(FlektorError::Host(
                "scope identity credentials require a Host identity verifier".into(),
            ));
        }
        let planning_error = |error: CoreError| {
            FlektorError::from(ErrorEnvelope::from_core(&error, ErrorPhase::Planning))
        };
        if secret_handle_resolver.is_some() && normalized.sections.secrets.is_some() {
            return Err(FlektorError::Host(
                "the secrets section cannot be used with a caller secret resolver".into(),
            ));
        }
        if !normalized.durability.is_stateless() || normalized.sections.secrets.is_some() {
            let mut refresh = None;
            let own_resolver = if secret_handle_resolver.is_none() {
                let resolver = normalized
                    .configured_secret_resolver_with_directory(
                        environment.secrets_directory.as_deref(),
                    )
                    .await
                    .map_err(planning_error)?;
                refresh = SecretRefreshResource::for_resolver(&resolver);
                Some(resolver)
            } else {
                None
            };
            // Operator adapters see the Host resolver only when the options select its sources.
            if normalized.sections.secrets.is_some()
                && let Some(resolver) = &own_resolver
            {
                secret_handle_resolver = Some(resolver.clone());
            }
            let secrets: Option<Arc<dyn SecretHandleResolver>> = match &own_resolver {
                Some(resolver) => Some(resolver.clone()),
                None => secret_handle_resolver.clone(),
            };
            if let Some(secrets) = secrets.filter(|_| !normalized.durability.is_stateless()) {
                let mut adapters = normalized
                    .configured_host_adapters(secrets)
                    .await
                    .map_err(planning_error)?
                    .ok_or_else(|| {
                        FlektorError::Host("durability adapter configuration is missing".into())
                    })?;
                if let Some(refresh) = refresh {
                    adapters = adapters.resource(Arc::new(refresh));
                }
                composition = composition.with_configured_durability(adapters)?;
            } else if let Some(refresh) = refresh {
                composition = composition.with_resource(Arc::new(refresh));
            }
        }
        composition.validate()?;
        #[cfg(feature = "plugin-manager")]
        let composed_profile = composition.validate_profile_selection_with_managed_adapters(
            project_profile_selection,
            managed_project_adapters,
        )?;
        #[cfg(not(feature = "plugin-manager"))]
        let composed_profile =
            composition.validate_profile_selection_with_managed_adapters(None, false)?;
        ManagedRuntimeBuild {
            scope,
            options,
            composition,
            secret_handle_resolver,
            identity_verifier,
            transport,
            normalized,
            scope_credentials,
            composed_profile,
            caller_identities,
            #[cfg(feature = "plugin-manager")]
            bootstrap,
            #[cfg(feature = "plugin-manager")]
            normalized_project,
            #[cfg(feature = "plugin-manager")]
            managed_project_adapters,
            #[cfg(all(
                feature = "plugin-host",
                feature = "plugin-manager",
                not(target_arch = "wasm32")
            ))]
            component_activation_deadline,
        }
        .build_runtime()
        .await?
        .start()
        .await
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn build_process(
        mut self,
        environment: FlektorBuildEnvironment,
    ) -> Result<Flektor, FlektorError> {
        if self.composition_was_set
            || !self.operators.is_empty()
            || self.secret_handle_resolver.is_some()
            || self.identity_verifier.is_some()
        {
            return Err(FlektorError::Host(
                "process isolation cannot transfer caller-owned operations, Host composition, or resolvers"
                    .into(),
            ));
        }
        self.options
            .normalized_with_environment(environment.worker_concurrency)
            .map_err(|error| {
                FlektorError::from(ErrorEnvelope::from_core(
                    &error.to_core_error(),
                    ErrorPhase::Planning,
                ))
            })?;
        #[cfg(feature = "plugin-manager")]
        if self.bootstrap != ComponentBootstrapOptions::default() {
            return Err(FlektorError::Host(
                "process isolation does not support in-process component bootstrap state".into(),
            ));
        }
        let executable =
            ManagedHostProcess::locate_engine_host(environment.engine_host_binary.as_deref())
                .map_err(|error| FlektorError::Host(error.to_string()))?;
        let token = self
            .options
            .security
            .token
            .clone()
            .unwrap_or_else(random_host_token);
        self.options.security.token = Some(token.clone());
        let response_limits = ResponseLimits::try_from(&self.options)?;
        let close_timeout =
            CloseTimeout::from_optional_millis(self.options.limits.close_timeout_ms)
                .map_err(|error| FlektorError::Host(error.to_string()))?;
        let bootstrap = serde_json::json!({
            "protocol": "flektor.managed-host.v1",
            "version": "1",
            "scope": self.scope,
            "options": self.options,
        });
        let process = ManagedHostProcess::spawn_json(
            &executable,
            &["__managed-sdk-host"],
            &bootstrap,
            "flektor.managed-host.v1",
            "1",
            Duration::from_secs(30),
        )
        .await
        .map_err(|error| FlektorError::Host(error.to_string()))?;
        let readiness = process.readiness();
        let endpoint = readiness.endpoint.clone();
        let child_token = readiness.token.clone().unwrap_or(token);
        let worker = match Worker::connect(
            endpoint,
            Some(child_token),
            None,
            self.scope,
            response_limits,
            close_timeout,
        )
        .await
        {
            Ok(worker) => worker,
            Err(error) => {
                let _ = process.shutdown(Duration::from_secs(5)).await;
                return Err(error);
            }
        };
        Ok(Flektor::managed_process(
            worker,
            process,
            close_timeout.duration(),
        ))
    }

    #[cfg(target_arch = "wasm32")]
    async fn build_process(self) -> Result<Flektor, FlektorError> {
        Err(FlektorError::Host(
            "process isolation is unsupported on wasm32 targets".into(),
        ))
    }

    /// Runs every connector provider factory once and checks that the profile settings were read.
    fn build_connector_providers(
        factories: Vec<ConnectorProviderFactory>,
        context: &ConnectorProviderContext,
    ) -> Result<Vec<Arc<dyn CapabilityProvider>>, FlektorError> {
        let mut providers = Vec::with_capacity(factories.len());
        for factory in factories {
            let provider = factory(context).map_err(|error| {
                FlektorError::from(ErrorEnvelope::from_core(
                    &connector_profile_startup_error(error),
                    ErrorPhase::Planning,
                ))
            })?;
            providers.push(provider);
        }
        context.ensure_provider_settings_consumed()?;
        Ok(providers)
    }

    #[cfg(all(feature = "plugin-manager", not(target_arch = "wasm32")))]
    async fn remote_project_adapter_router(
        project: Option<&ComponentProject>,
        secret_handle_resolver: Option<&Arc<dyn SecretHandleResolver>>,
    ) -> Result<Option<Arc<dyn PortBridgeTransport>>, FlektorError> {
        Self::remote_project_adapter_router_with(project, secret_handle_resolver, |url, token| {
            let client = ConnectPortBridgeClient::connect(url.to_owned())
                .map_err(|_| {
                    FlektorError::Host("component project adapter endpoint is invalid".into())
                })?
                .with_authorization(token);
            Ok(Arc::new(client))
        })
        .await
    }

    #[cfg(all(feature = "plugin-manager", not(target_arch = "wasm32")))]
    async fn remote_project_adapter_router_with<F>(
        project: Option<&ComponentProject>,
        secret_handle_resolver: Option<&Arc<dyn SecretHandleResolver>>,
        mut transport_factory: F,
    ) -> Result<Option<Arc<dyn PortBridgeTransport>>, FlektorError>
    where
        F: FnMut(&str, String) -> Result<Arc<dyn PortBridgeTransport>, FlektorError>,
    {
        let Some(project) = project.filter(|project| !project.adapters.is_empty()) else {
            return Ok(None);
        };
        if project
            .adapters
            .iter()
            .any(|adapter| adapter.package.is_some())
        {
            return Err(FlektorError::Host(
                "local adapter package services require a Host adapter service manager".into(),
            ));
        }
        let host_profile = project.host_profile.as_ref().ok_or_else(|| {
            FlektorError::Host("component project adapters require a Host profile".into())
        })?;
        if host_profile.id == ComponentHostProfileId::Stateless {
            return Err(FlektorError::Host(
                "remote project adapters require a storage Host profile".into(),
            ));
        }

        let secrets = secret_handle_resolver.cloned().ok_or_else(|| {
            FlektorError::Host(
                "component project adapter authentication requires a secret resolver".into(),
            )
        })?;

        let mut services = Vec::with_capacity(project.adapters.len());
        for adapter in &project.adapters {
            let endpoint = adapter.endpoint.as_ref().ok_or_else(|| {
                FlektorError::Host("component project adapter source is invalid".into())
            })?;
            let handle = endpoint
                .auth_ref
                .strip_prefix("secret:")
                .or_else(|| endpoint.auth_ref.strip_prefix("@secret."))
                .ok_or_else(|| {
                    FlektorError::Host(
                        "component project adapter authentication reference is invalid".into(),
                    )
                })?;
            let token_bytes = secrets.resolve(handle).map_err(|_| {
                FlektorError::Host(
                    "component project adapter authentication secret could not be resolved".into(),
                )
            })?;
            let token = String::from_utf8(token_bytes).map_err(|_| {
                FlektorError::Host(
                    "component project adapter authentication secret is invalid".into(),
                )
            })?;
            if token.trim().is_empty()
                || !token
                    .bytes()
                    .all(|byte| byte.is_ascii() && !byte.is_ascii_control())
            {
                return Err(FlektorError::Host(
                    "component project adapter authentication secret is invalid".into(),
                ));
            }
            let transport = transport_factory(&endpoint.url, token)?;
            let service = PortBridgeAdapterService::discover(
                adapter.instance.clone(),
                endpoint.expected_identity.clone(),
                endpoint.contract_version,
                endpoint.schema_version,
                adapter.bindings.iter().map(|authority| authority.as_str()),
                transport,
            )
            .await
            .map_err(|_error| {
                let instance = &adapter.instance;
                FlektorError::Host(format!(
                    "component project adapter `{instance}` failed contract discovery"
                ))
            })?;
            services.push(service);
        }
        let router = PortBridgeRouter::new(services)
            .map_err(|error| FlektorError::Host(error.to_string()))?;
        Ok(Some(Arc::new(router)))
    }

    #[cfg(all(
        feature = "plugin-host",
        feature = "plugin-manager",
        not(target_arch = "wasm32")
    ))]
    async fn activate_components(
        bootstrap: &ComponentBootstrapOptions,
        project: Option<&ComponentProject>,
        deadline: TimeInstant,
    ) -> Result<Option<ActivatedPluginSet>, FlektorError> {
        if !project.is_some_and(|project| !project.packages.is_empty()) {
            return Ok(None);
        }
        ActivatedPluginSet::start_components(bootstrap, deadline)
            .await
            .map_err(|error| FlektorError::Host(error.to_string()))
    }
}

impl ManagedRuntimeBuild {
    async fn build_runtime(self) -> Result<ManagedSessionReady, FlektorError> {
        let Self {
            scope,
            options,
            composition,
            secret_handle_resolver,
            identity_verifier,
            transport,
            normalized,
            scope_credentials,
            composed_profile,
            caller_identities,
            #[cfg(feature = "plugin-manager")]
            bootstrap,
            #[cfg(feature = "plugin-manager")]
            normalized_project,
            #[cfg(feature = "plugin-manager")]
            managed_project_adapters,
            #[cfg(all(
                feature = "plugin-host",
                feature = "plugin-manager",
                not(target_arch = "wasm32")
            ))]
            component_activation_deadline,
        } = self;
        #[cfg(not(all(
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        )))]
        let _ = bootstrap;
        let HostCompositionParts {
            #[cfg(feature = "metrics")]
            telemetry,
            storage,
            extensions,
            packages,
            capabilities,
            connector_providers,
            workflow_extensions,
            profile,
            profile_providers,
            inline_chain_limit,
        } = composition.into_parts();
        if let Some(profile) = profile {
            profile
                .preflight_providers(&profile_providers)
                .await
                .map_err(HostCompositionError::from)?;
        }
        let response_limits = ResponseLimits::try_from(&options)?;
        let capacity_findings = normalized
            .capacity_findings
            .iter()
            .map(CapacityFinding::as_json)
            .collect();
        let server_options = normalized.listener;
        let close_timeout = CloseTimeout::from_optional_millis(options.limits.close_timeout_ms)
            .map_err(|error| {
                FlektorError::from(ErrorEnvelope::from_core(
                    &CoreError::InvalidCommand {
                        reason: error.to_string(),
                    },
                    ErrorPhase::Planning,
                ))
            })?;
        let server_limits = normalized.server;
        let session_limits = normalized.sessions;
        let engine_config = normalized.engine_runtime;
        let workflow_registry_limits = normalized.workflow_registry_limits;
        let tenant_quota_defaults = normalized.tenant_quota_defaults;
        let host_options_paths = normalized.host_options_paths;
        let default_derived_config_paths = normalized.default_derived_config_paths;
        let worker_concurrency_host_option = normalized.worker_concurrency_host_option;
        let worker_concurrency_environment = normalized.worker_concurrency_environment;
        let transport_limits = normalized.transport_limits;
        let result_reservation =
            ResultReservationWindow::from_optional_millis(options.limits.result_reservation_ms)
                .map_err(|error| {
                    FlektorError::from(ErrorEnvelope::from_core(&error, ErrorPhase::Planning))
                })?;
        let runtime_config = normalized.runtime;
        let node_cache_policy_enabled = options.cache.node_cache_policy == NodeCachePolicyMode::On;
        let remote_bridge = normalized.port_bridge;
        let auxiliary_ports = RemoteAuxiliaryPort::from_wire_names(
            options.plugins.adapters.keys().map(String::as_str),
        )
        .unwrap_or_default();
        let has_durable_bridge = remote_bridge.is_some() && auxiliary_ports.is_empty();
        let managed_project_adapters = {
            #[cfg(feature = "plugin-manager")]
            {
                managed_project_adapters
            }
            #[cfg(not(feature = "plugin-manager"))]
            {
                false
            }
        };
        storage.validate_port_bridge(has_durable_bridge || managed_project_adapters)?;
        if remote_bridge.is_some() && managed_project_adapters {
            return Err(FlektorError::Host(
                "HostOptions and component project cannot both configure a remote PortBridge"
                    .into(),
            ));
        }
        #[cfg(all(feature = "plugin-manager", not(target_arch = "wasm32")))]
        let project_adapter_router = FlektorBuilder::remote_project_adapter_router(
            normalized_project.as_ref(),
            secret_handle_resolver.as_ref(),
        )
        .await?;
        if normalized.connector_profile.is_some() && !capabilities.is_empty() {
            return Err(HostCompositionError::CapabilityBindingsWithConnectorProfile.into());
        }
        let connector_profile = normalized.connector_profile;
        let has_connector_profile = connector_profile.is_some();
        // The profile moves into the runtime builder before providers are built, so the context
        // owns a copy of the settings map; it is read once at startup.
        let provider_settings = connector_profile
            .as_ref()
            .map(|profile| profile.provider_settings.clone())
            .unwrap_or_default();
        #[cfg(all(
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        ))]
        let starts_components = normalized_project
            .as_ref()
            .is_some_and(|project| !project.packages.is_empty());
        #[cfg(not(all(
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        )))]
        let starts_components = false;
        if !has_connector_profile && !starts_components && !connector_providers.is_empty() {
            return Err(HostCompositionError::ConnectorProvidersWithoutProfile.into());
        }
        let egress_policy = normalized.egress;

        let durable_has_packages = matches!(
            &storage,
            StorageMode::Durable(adapters) if adapters.package_ids().next().is_some()
        );
        let has_custom_packages = !packages.is_empty()
            || durable_has_packages
            || extensions
                .as_ref()
                .is_some_and(|bundle| bundle.package_ids().next().is_some());
        let mut builder = RuntimeBuilder::new()
            .with_config(runtime_config)
            .with_node_cache_policy_enabled(node_cache_policy_enabled)
            .with_tenant_quota_defaults(tenant_quota_defaults)
            .with_default_organization(scope.organization.clone())
            .with_remote_engine_membership(has_durable_bridge)
            .with_host_options_engine_config(
                engine_config,
                &host_options_paths,
                &default_derived_config_paths,
                worker_concurrency_host_option,
                worker_concurrency_environment,
            )
            .with_workflow_registry_limits(workflow_registry_limits);
        #[cfg(feature = "metrics")]
        if let Some((bundle, install_recorder)) = telemetry {
            install_recorder();
            builder = builder.with_observability(bundle);
        }
        builder = RuntimeAdapters {
            storage,
            extensions,
            connector_profile,
            packages,
            capabilities,
        }
        .install_into(builder);
        if let Some(bridge) = remote_bridge {
            builder =
                bridge.install_into(builder, server_limits.max_request_bytes, auxiliary_ports)?;
        }
        #[cfg(all(feature = "plugin-manager", not(target_arch = "wasm32")))]
        if let Some(router) = project_adapter_router {
            builder = builder
                .with_remote_engine_membership(
                    composed_profile == Some(HostProfile::DurableProduction),
                )
                .with_remote_ports(
                    RemotePortBridgeConfig::new("component-project-adapters", 10_000)
                        .with_transport(router),
                );
        }
        #[cfg(feature = "egress")]
        let egress_resolver = SystemEgressResolver;
        #[cfg(not(feature = "egress"))]
        let egress_resolver = DisabledEgressResolver;
        let egress_control = Arc::new(SwappableEgressAuthorizer::new(
            egress_policy,
            egress_resolver,
        ));
        let egress_authorizer: Arc<dyn EgressAuthorizer> = egress_control.clone();
        #[cfg_attr(
            not(all(
                feature = "plugin-host",
                feature = "plugin-manager",
                not(target_arch = "wasm32")
            )),
            expect(unused_mut, reason = "only plugin builds start processes")
        )]
        let mut plugin_processes = PluginProcesses::default();
        #[cfg(all(
            feature = "plugin-host",
            feature = "plugin-manager",
            not(target_arch = "wasm32")
        ))]
        if let Some(activated) = FlektorBuilder::activate_components(
            &bootstrap,
            normalized_project.as_ref(),
            component_activation_deadline,
        )
        .await?
        {
            plugin_processes.supervisor = Some(Arc::clone(activated.supervisor()));
            builder = builder.with_activated_plugins(activated, Vec::new());
        }
        let provider_context =
            ConnectorProviderContext::new(Arc::clone(&egress_authorizer), provider_settings);
        let providers = plugin_processes
            .stop_on_error(FlektorBuilder::build_connector_providers(
                connector_providers,
                &provider_context,
            ))
            .await?;
        for provider in providers {
            builder = builder.register_connector_provider(provider);
        }
        if let Some(limit) = inline_chain_limit {
            builder = builder.inline_chain_limit(limit);
        }
        let runtime = builder.egress_authorizer(egress_authorizer).build().await;
        let mut runtime = match runtime {
            Ok(runtime) => runtime,
            Err(error) => {
                plugin_processes.stop().await;
                return Err(if has_connector_profile {
                    FlektorError::from(ErrorEnvelope::from_core(&error, ErrorPhase::Planning))
                } else {
                    FlektorError::from(error)
                });
            }
        };
        for extension in workflow_extensions {
            let mounted = runtime
                .mount_workflow_extension(extension)
                .map_err(FlektorError::from);
            plugin_processes.stop_on_error(mounted).await?;
        }

        let token = options
            .security
            .token
            .clone()
            .unwrap_or_else(random_host_token);
        let mut scope_credentials = scope_credentials;
        scope_credentials.push(scope.managed_credential(token.clone())?);
        let profile_identity =
            composed_profile.map(|profile| (profile.id().to_owned(), profile.version()));
        let control_options = EmbeddedControlOptions {
            require_graph_admission: has_connector_profile || has_custom_packages,
            disable_failed_attempt_input_capture: options
                .audit
                .observability
                .capture_failed_attempt_inputs
                == Some(false),
            result_reservation,
            server: server_limits,
            sessions: session_limits,
            capacity_findings,
        };
        Ok(ManagedSessionReady {
            runtime,
            scope,
            token,
            scope_credentials,
            caller_identities,
            identity_verifier,
            transport,
            response_limits,
            close_timeout,
            control_options,
            profile_identity,
            server_options,
            transport_limits,
            egress_control,
            plugin_processes,
        })
    }
}

impl ManagedSessionReady {
    async fn start(self) -> Result<Flektor, FlektorError> {
        let Self {
            runtime,
            scope,
            token,
            scope_credentials,
            identity_verifier,
            caller_identities,
            transport,
            response_limits,
            close_timeout,
            control_options,
            profile_identity,
            server_options,
            transport_limits,
            egress_control,
            plugin_processes,
        } = self;
        let server = HostServer::new_with_control_options_and_profile(
            runtime,
            token.clone(),
            control_options,
            profile_identity,
        );
        let server = match server {
            Ok(server) => server.with_scope_credentials(scope_credentials),
            Err(error) => Err(error),
        };
        let server = match server {
            Ok(server) => server,
            Err(error) => {
                plugin_processes.stop().await;
                return Err(FlektorError::Host(error.to_string()));
            }
        };
        let server = if let Some(verifier) = identity_verifier {
            server
                .with_control_identity_verifier(verifier)
                .map_err(|error| FlektorError::Host(error.to_string()))?
        } else {
            server
        };
        let server = if caller_identities {
            server.with_caller_identities()
        } else {
            server
        };
        let server = server
            .with_egress_control(egress_control)
            .with_options(server_options)
            .with_transport_limits(transport_limits);
        let started = match transport {
            SessionTransport::InMemory => server.start_in_memory().await.map(ManagedHost::InMemory),
            SessionTransport::Loopback => server.start().await.map(ManagedHost::Listening),
        };
        let started = match started {
            Ok(started) => started,
            Err(error) => {
                plugin_processes.stop().await;
                return Err(FlektorError::Host(error.to_string()));
            }
        };
        let worker = match &started {
            ManagedHost::Listening(server) => {
                Worker::connect(
                    server.connect_endpoint(),
                    Some(token),
                    None,
                    scope,
                    response_limits,
                    close_timeout,
                )
                .await
            }
            ManagedHost::InMemory(host) => {
                Worker::connect_in_memory(host, scope, response_limits, close_timeout).await
            }
        };
        let worker = match worker {
            Ok(worker) => worker,
            Err(error) => {
                let _ = started.stop().await;
                plugin_processes.stop().await;
                return Err(error);
            }
        };
        Ok(Flektor::managed(worker, started))
    }
}

#[cfg(all(test, feature = "plugin-manager"))]
mod tests {
    use super::FlektorBuilder;
    use crate::client::Scope;
    use flektor_host::plugin_manager::ComponentBootstrapOptions;
    use std::path::PathBuf;

    #[test]
    fn builder_keeps_component_bootstrap_separate_from_host_options() {
        // Arrange
        let options = ComponentBootstrapOptions {
            project: Some(PathBuf::from("flektor.json")),
            component_cache: Some(PathBuf::from(".flektor/components")),
            offline: true,
            ..ComponentBootstrapOptions::default()
        };

        // Act
        let builder = FlektorBuilder::new(Scope::new("acme", "project", "development"))
            .bootstrap(options.clone());

        // Assert
        assert_eq!(builder.bootstrap, options);
    }

    #[cfg(not(target_arch = "wasm32"))]
    mod remote_adapters {
        use super::FlektorBuilder;
        use crate::adapters::remote::RemotePortBridgeLifecycle;
        use crate::plugins::api::{OperatorError, SecretHandleResolver};
        use async_trait::async_trait;
        use flektor_contracts::domain::error::CoreError;
        use flektor_contracts::port_bridge::{
            PortBridgeHealth, PortBridgeRequest, PortBridgeTransport,
        };
        use flektor_contracts::ports::ResourceLifecycle;
        use flektor_host::plugin_manager::ComponentProject;
        use serde_json::Value;
        use std::sync::{Arc, Mutex};

        struct FixtureSecrets;

        impl SecretHandleResolver for FixtureSecrets {
            fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
                if handle == "ADAPTER_TOKEN" {
                    Ok(b"remote-token".to_vec())
                } else {
                    Err(OperatorError::capability_unauthorized("adapter secret"))
                }
            }
        }

        struct FixtureTransport {
            capabilities: Vec<String>,
        }

        #[async_trait]
        impl PortBridgeTransport for FixtureTransport {
            async fn invoke(&self, _request: PortBridgeRequest) -> Result<Value, CoreError> {
                Err(CoreError::Message {
                    message: "fixture operation is unused".into(),
                })
            }

            async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
                Ok(self.capabilities.clone())
            }

            async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
                Ok(PortBridgeHealth {
                    ok: true,
                    status: "ready".into(),
                    reason: None,
                })
            }
        }

        #[tokio::test]
        async fn resolves_project_endpoint_secrets_and_checks_remote_adapter_contract() {
            // Arrange
            let project = ComponentProject::parse_json(
                r#"{"schemaVersion":1,"runtime":{"version":"1.0.0","profile":"runtime"},"packages":[],"executionPolicy":"trusted-native","permissions":{},"hostProfile":{"id":"durable-production","version":1},"adapters":[{"instance":"persistence","bindings":["ExecutionAuthority","InternalQueue"],"endpoint":{"url":"https://adapter.example.test/bridge","expectedIdentity":"postgresql","contractVersion":1,"schemaVersion":1,"authRef":"secret:ADAPTER_TOKEN"}}]}"#,
            )
            .expect("valid remote adapter project");
            let resolver: Arc<dyn SecretHandleResolver> = Arc::new(FixtureSecrets);
            let resolved_token = Arc::new(Mutex::new(None));
            let captured_token = Arc::clone(&resolved_token);
            let capabilities = vec![
                "adapter.provider_id=postgresql".into(),
                "adapter.contract_version=1".into(),
                "adapter.schema_version=1".into(),
                "adapter.authority=ExecutionAuthority".into(),
                "adapter.authority=InternalQueue".into(),
                "executionStore".into(),
                "stateStore".into(),
                "jobQueue".into(),
                "jobConsumer".into(),
                "executionStore.atomic_commit.v1".into(),
                "executionStore.idempotent_commit.v1".into(),
                "executionStore.replay.v1".into(),
                "executionStore.leases.v1".into(),
                "executionStore.outbox.v1".into(),
                "jobQueue.durable_delivery.v1".into(),
                "jobConsumer.redelivery.v1".into(),
                "jobConsumer.fenced_acknowledgement.v1".into(),
                "executionStore.control_receipts.scoped.v1".into(),
                "executionStore.control_receipts.fingerprint.v1".into(),
                "executionStore.control_receipts.fencing.v1".into(),
                "executionStore.control_receipts.lease_renewal.v1".into(),
                "executionStore.control_receipts.atomic_journal_commit.v1".into(),
            ];

            // Act
            let router = FlektorBuilder::remote_project_adapter_router_with(
                Some(&project),
                Some(&resolver),
                move |url, token| {
                    assert_eq!(url, "https://adapter.example.test/bridge");
                    *captured_token.lock().expect("captured token mutex") = Some(token);
                    Ok(Arc::new(FixtureTransport {
                        capabilities: capabilities.clone(),
                    }) as Arc<dyn PortBridgeTransport>)
                },
            )
            .await;

            // Assert
            let router = router
                .expect("adapter router construction succeeds")
                .expect("adapter router is configured");
            assert_eq!(
                *resolved_token.lock().expect("captured token mutex"),
                Some("remote-token".into())
            );
            let lifecycle = RemotePortBridgeLifecycle::new(router, false, false);
            lifecycle
                .health()
                .await
                .expect("Host readiness accepts the declared durable adapter service");
        }
    }
}

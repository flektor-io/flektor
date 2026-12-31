use std::collections::{BTreeMap, BTreeSet};
use std::io::Error as IoError;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::task::spawn_blocking as TaskSpawnBlocking;
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep as TimeSleep;
use tokio::time::sleep_until as TimeSleepUntil;
use tokio::time::timeout_at as TimeTimeoutAt;

use crate::plugin_manager::{
    COMPONENT_RUNNER_PACKAGE_ID, ComponentBootstrapOptions, ComponentEnvironmentRequirements,
    ComponentOperatingSystem, PluginArtifactLane, PluginError, PluginPackageManifest,
    PreparedComponent, VerifiedInstalledPlugin,
};
#[cfg(feature = "protocol")]
use crate::transport_impl::RemoteCapabilityInvoker;
use async_trait::async_trait;
#[cfg(feature = "protocol")]
use flektor_plugin_sdk::CapabilityInvokerProvider;
use flektor_plugin_sdk::{
    BackendDescriptor, CAPABILITY_INVALID, CAPABILITY_MISSING, CAPABILITY_PROVIDER_FAILED,
    CAPABILITY_SCHEMA_INCOMPATIBLE, CAPABILITY_UNAUTHORIZED, CapabilityInvocationContext,
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityProvider, CapabilityRequirement,
    ComponentExecutionPolicy, ConnectorError, ConnectorErrorKind, ConnectorOperatorDefinition,
    ConnectorPackage, ConnectorPackageManifest, ConnectorServices, EGRESS_DENIED,
    EGRESS_UNAVAILABLE, ExecutionMode, Invocation, OperatorDescriptor, OperatorError,
    OperatorHandler, OperatorOutput, StaticConnectorPackage, VerifiedPluginInstall,
    capability_schema_digests,
};
use serde_json::Value;
use thiserror::Error;
use tokio::time::timeout;

use crate::plugin_host::grpc::{CapabilityError, CapabilityInvocation, CapabilityResult};
#[cfg(feature = "protocol")]
use crate::plugin_host::protocol::CAPABILITY_PROVIDER_FEATURE;
use crate::plugin_host::protocol::UNIX_TRANSPORT_V1;
use crate::plugin_host::{
    DescribeRequest, ExecuteNodeRequest, ExecuteNodeResponse, ExtensionExecutionMode,
    HandshakeRequest, HostCapabilityProvider, HostSecretProvider, LoopbackPluginTransport,
    LoopbackTransportError, PROTOCOL_NAME, PluginConfig, PluginInstanceIdentity,
    PluginLifecycleStatus, PluginProcessSupervisor, PluginSecurityMode, SidecarTrust,
    SupervisorConfig, SupervisorError,
};

/// Failures that the Host itself reports to a connector through the capability callback.
const HOST_CAPABILITY_ERROR_CODES: [&str; 7] = [
    CAPABILITY_INVALID,
    CAPABILITY_MISSING,
    CAPABILITY_PROVIDER_FAILED,
    CAPABILITY_SCHEMA_INCOMPATIBLE,
    CAPABILITY_UNAUTHORIZED,
    EGRESS_DENIED,
    EGRESS_UNAVAILABLE,
];

#[derive(Debug, Error)]
pub enum PluginActivationError {
    #[error("external connector activation configuration is invalid")]
    InvalidConfiguration,
    #[error("external connector activation deadline exceeded")]
    DeadlineExceeded,
    #[error("external connector process failed")]
    Supervisor(#[from] SupervisorError),
    #[error("external connector transport failed")]
    Transport(#[from] LoopbackTransportError),
    #[error("external connector package metadata is invalid")]
    Package(#[from] ConnectorError),
    #[error("component is not supported on the host operating system")]
    UnsupportedOperatingSystem {
        package_id: String,
        operating_system: ComponentOperatingSystem,
    },
    #[error("external connector metadata could not be decoded")]
    DescriptorEncoding(#[from] serde_json::Error),
    #[error("external connector endpoint could not be allocated")]
    Endpoint(#[from] IoError),
    #[error("external connector capability provider is invalid")]
    CapabilityProvider,
}

/// Describes a verified connector selected for one Host startup.
pub struct PluginActivationSpec {
    config: PluginConfig,
    installed: VerifiedInstalledPlugin,
    manifest: PluginPackageManifest,
    execution_mode: ExecutionMode,
    component_path: Option<PathBuf>,
}

impl PluginActivationSpec {
    pub fn verified_native(
        installed: VerifiedInstalledPlugin,
        executable: PathBuf,
        receipt: VerifiedPluginInstall,
        manifest: PluginPackageManifest,
    ) -> Result<Self, PluginActivationError> {
        Self::validate_operating_system(
            &manifest.package_id,
            &manifest.environment_requirements,
            ComponentOperatingSystem::current(),
        )?;
        let identity = receipt
            .package_identity()
            .ok_or(PluginActivationError::InvalidConfiguration)?;
        if manifest.lane != PluginArtifactLane::Native
            || manifest.executable.trim().is_empty()
            || installed.manifest().package_id != manifest.package_id
            || installed.manifest().version != manifest.version
            || installed.manifest().target_triple != manifest.target_triple
            || installed.manifest().operators != manifest.operators
            || installed.manifest().execution_profile != manifest.execution_profile
            || identity.package_id() != installed.package().package_id
            || identity.version() != installed.package().version
            || identity.target_triple() != installed.package().target_triple
            || identity.artifact_sha256() != installed.artifact_digest()
            || receipt.executable_sha256() != installed.executable_digest()
            || receipt.descriptors_sha256() != Some(installed.descriptor_digest())
            || installed.descriptor_digest().trim().is_empty()
        {
            return Err(PluginActivationError::InvalidConfiguration);
        }
        let endpoint = Self::loopback_endpoint()?;
        let mut config = PluginConfig::new(manifest.package_id.clone(), executable)
            .with_verified_install(receipt)?
            .with_execution_policy(manifest.execution_profile);
        config.endpoint = Some(endpoint.to_string());
        config.capabilities = manifest.capabilities.iter().cloned().collect();
        config.secret_permissions = manifest.permissions.secrets.iter().cloned().collect();
        Ok(Self {
            config,
            installed,
            manifest,
            execution_mode: ExecutionMode::Grpc,
            component_path: None,
        })
    }

    pub fn verified_wasm(
        installed: VerifiedInstalledPlugin,
        component_path: PathBuf,
        component_receipt: VerifiedPluginInstall,
        runner: PathBuf,
        runner_receipt: VerifiedPluginInstall,
        runner_metadata_json: String,
        manifest: PluginPackageManifest,
    ) -> Result<Self, PluginActivationError> {
        Self::validate_operating_system(
            &manifest.package_id,
            &manifest.environment_requirements,
            ComponentOperatingSystem::current(),
        )?;
        let component_identity = component_receipt
            .package_identity()
            .ok_or(PluginActivationError::InvalidConfiguration)?;
        let runner_identity = runner_receipt
            .package_identity()
            .ok_or(PluginActivationError::InvalidConfiguration)?;
        if manifest.lane != PluginArtifactLane::Wasm
            || manifest.execution_profile != ComponentExecutionPolicy::Isolated
            || manifest.executable.trim().is_empty()
            || installed.manifest().package_id != manifest.package_id
            || installed.manifest().version != manifest.version
            || installed.manifest().target_triple != manifest.target_triple
            || installed.manifest().operators != manifest.operators
            || installed.manifest().execution_profile != manifest.execution_profile
            || component_identity.package_id() != installed.package().package_id
            || component_identity.version() != installed.package().version
            || component_identity.target_triple() != installed.package().target_triple
            || component_identity.artifact_sha256() != installed.artifact_digest()
            || component_receipt.executable_sha256() != installed.executable_digest()
            || component_receipt.descriptors_sha256() != Some(installed.descriptor_digest())
            || installed.descriptor_digest().trim().is_empty()
            || !component_receipt.binds_executable(&component_path)
            || runner_identity.package_id() != COMPONENT_RUNNER_PACKAGE_ID
            || !runner_receipt.binds_executable(&runner)
            || runner_receipt.descriptors_sha256().is_none()
            || runner_metadata_json.len() > 1024 * 1024
        {
            return Err(PluginActivationError::InvalidConfiguration);
        }
        let endpoint = Self::loopback_endpoint()?;
        let mut config = PluginConfig::new(manifest.package_id.clone(), runner)
            .with_verified_wasm_runner(
                runner_receipt,
                component_receipt,
                &component_path,
                runner_metadata_json,
            )?;
        config.endpoint = Some(endpoint.to_string());
        config.capabilities = manifest.capabilities.iter().cloned().collect();
        config.secret_permissions = manifest.permissions.secrets.iter().cloned().collect();
        Ok(Self {
            config,
            installed,
            manifest,
            execution_mode: ExecutionMode::Wasm,
            component_path: Some(component_path),
        })
    }

    fn loopback_endpoint() -> Result<SocketAddr, IoError> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.local_addr()
    }

    fn validate_operating_system(
        package_id: &str,
        requirements: &ComponentEnvironmentRequirements,
        operating_system: ComponentOperatingSystem,
    ) -> Result<(), PluginActivationError> {
        if requirements.supports(operating_system) {
            Ok(())
        } else {
            Err(PluginActivationError::UnsupportedOperatingSystem {
                package_id: package_id.to_owned(),
                operating_system,
            })
        }
    }
}

pub struct ActivatedPluginSet {
    supervisor: Arc<PluginProcessSupervisor>,
    packages: Vec<(VerifiedInstalledPlugin, StaticConnectorPackage)>,
    providers: Vec<Arc<dyn CapabilityProvider>>,
}

#[derive(Default)]
struct StagedPlugins {
    packages: Vec<(VerifiedInstalledPlugin, StaticConnectorPackage)>,
    providers: Vec<Arc<dyn CapabilityProvider>>,
}

/// Failure to start the components of a project.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ComponentActivationError {
    #[error(transparent)]
    Preparation(#[from] PluginError),
    #[error(transparent)]
    Activation(#[from] PluginActivationError),
    #[error("component activation startup deadline exceeded")]
    DeadlineExceeded,
    #[error("component preparation task failed")]
    Interrupted,
}

impl TryFrom<PreparedComponent> for PluginActivationSpec {
    type Error = PluginActivationError;

    fn try_from(component: PreparedComponent) -> Result<Self, Self::Error> {
        match component {
            PreparedComponent::Native(component) => {
                let (installed, executable, receipt) = (*component).into_parts();
                let manifest = installed.manifest().clone();
                Self::verified_native(installed, executable, receipt, manifest)
            }
            PreparedComponent::Wasm(component) => {
                let (
                    installed,
                    component_path,
                    component_receipt,
                    runner,
                    runner_receipt,
                    runner_metadata_json,
                ) = (*component).into_parts();
                let manifest = installed.manifest().clone();
                Self::verified_wasm(
                    installed,
                    component_path,
                    component_receipt,
                    runner,
                    runner_receipt,
                    runner_metadata_json,
                    manifest,
                )
            }
        }
    }
}

impl ActivatedPluginSet {
    /// Verifies and starts the locked packages of a component project.
    ///
    /// Returns `None` when the options name no project or the project selects no package.
    pub async fn start_components(
        options: &ComponentBootstrapOptions,
        deadline: TimeInstant,
    ) -> Result<Option<Self>, ComponentActivationError> {
        let preparation_deadline = deadline.into_std();
        let options = options.clone();
        let preparation =
            TaskSpawnBlocking(move || options.prepare_components_until(preparation_deadline));
        let prepared = TimeTimeoutAt(deadline, preparation)
            .await
            .map_err(|_| ComponentActivationError::DeadlineExceeded)?
            .map_err(|_| ComponentActivationError::Interrupted)??;
        if prepared.is_empty() {
            return Ok(None);
        }
        let specs = prepared
            .into_iter()
            .map(PluginActivationSpec::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(
            PluginActivation::start_until(specs, PluginSecurityMode::EnforceSha256, deadline)
                .await?,
        ))
    }

    /// The verified connector packages, in activation order.
    pub fn packages(&self) -> impl Iterator<Item = &ConnectorPackageManifest> {
        self.packages.iter().map(|(_, package)| package.manifest())
    }

    /// The capability providers that the started packages serve themselves.
    pub fn capability_providers(&self) -> &[Arc<dyn CapabilityProvider>] {
        &self.providers
    }

    /// The owner of the started processes.
    pub fn supervisor(&self) -> &Arc<PluginProcessSupervisor> {
        &self.supervisor
    }

    /// Returns all validated connector factories and the supervisor that owns their processes.
    pub fn into_parts(
        self,
    ) -> (
        Vec<(VerifiedInstalledPlugin, StaticConnectorPackage)>,
        Arc<PluginProcessSupervisor>,
    ) {
        (self.packages, self.supervisor)
    }
}

pub struct PluginActivation;

impl PluginActivation {
    /// Starts, verifies, and stages every native package before exposing any factory.
    pub async fn start(
        specs: Vec<PluginActivationSpec>,
        security_mode: PluginSecurityMode,
        startup_deadline: Duration,
    ) -> Result<ActivatedPluginSet, PluginActivationError> {
        Self::start_until(specs, security_mode, TimeInstant::now() + startup_deadline).await
    }

    #[doc(hidden)]
    pub async fn start_until(
        specs: Vec<PluginActivationSpec>,
        security_mode: PluginSecurityMode,
        deadline: TimeInstant,
    ) -> Result<ActivatedPluginSet, PluginActivationError> {
        if TimeInstant::now() >= deadline {
            return Err(PluginActivationError::DeadlineExceeded);
        }
        Self::validate_specs(&specs)?;
        let allowlist = specs
            .iter()
            .map(|spec| spec.config.executable.clone())
            .collect::<BTreeSet<_>>();
        let supervisor = Arc::new(PluginProcessSupervisor::new_with_security_mode(
            SupervisorConfig {
                plugins: specs.iter().map(|spec| spec.config.clone()).collect(),
            },
            allowlist,
            security_mode,
        )?);
        let contexts = Arc::new(InvocationContextRegistry::default());
        supervisor
            .set_secret_provider(Arc::new(ActivationSecretProvider {
                contexts: Arc::clone(&contexts),
            }))
            .await;
        supervisor
            .set_capability_provider(Arc::new(ActivationCapabilityProvider {
                contexts: Arc::clone(&contexts),
            }))
            .await;

        match TimeTimeoutAt(
            deadline,
            Self::start_inner(&supervisor, contexts, specs, deadline),
        )
        .await
        {
            Ok(Ok(staged)) => Ok(ActivatedPluginSet {
                supervisor,
                packages: staged.packages,
                providers: staged.providers,
            }),
            Ok(Err(error)) => {
                let _ = supervisor.stop(Duration::ZERO).await;
                Err(error)
            }
            Err(_) => {
                let _ = supervisor.stop(Duration::ZERO).await;
                Err(PluginActivationError::DeadlineExceeded)
            }
        }
    }

    async fn start_inner(
        supervisor: &Arc<PluginProcessSupervisor>,
        contexts: Arc<InvocationContextRegistry>,
        specs: Vec<PluginActivationSpec>,
        deadline: TimeInstant,
    ) -> Result<StagedPlugins, PluginActivationError> {
        supervisor.start().await?;
        let mut staged = StagedPlugins::default();
        for spec in specs {
            let identity = supervisor.instance_identity(&spec.config.id)?;
            let selector = identity.instance_id().to_owned();
            let token = supervisor.launch_token(&selector).await.ok_or_else(|| {
                SupervisorError::NotRunning {
                    id: selector.clone(),
                }
            })?;
            let endpoint = supervisor
                .plugin_endpoint(&selector)
                .await
                .ok_or(PluginActivationError::InvalidConfiguration)?;
            let transport = Arc::new(
                Self::connect_until_ready(
                    supervisor,
                    &selector,
                    &endpoint,
                    token.clone(),
                    deadline,
                )
                .await?,
            );
            let nonce = uuid::Uuid::new_v4().to_string();
            let handshake = supervisor
                .handshake(
                    &selector,
                    transport.as_ref(),
                    HandshakeRequest {
                        protocol: PROTOCOL_NAME.into(),
                        host_version: env!("CARGO_PKG_VERSION").into(),
                        package_id: identity.package_id.clone(),
                        package_version: identity.package_version.clone(),
                        nonce,
                        required_features: vec!["describe".into(), "execute".into()],
                    },
                )
                .await?;
            if endpoint.starts_with("unix:")
                && !handshake
                    .supported_transports
                    .iter()
                    .any(|transport| transport == UNIX_TRANSPORT_V1)
            {
                return Err(PluginActivationError::Supervisor(
                    SupervisorError::CapabilityUnavailable(
                        "isolated plugin does not declare Unix transport support".into(),
                    ),
                ));
            }
            if handshake.execution_mode != Self::execution_mode_name(spec.execution_mode) {
                return Err(PluginActivationError::InvalidConfiguration);
            }
            let response = supervisor
                .describe(
                    &selector,
                    transport.as_ref(),
                    DescribeRequest {
                        package_id: identity.package_id.clone(),
                        package_version: identity.package_version.clone(),
                    },
                )
                .await?;
            let descriptors = serde_json::from_slice::<Vec<OperatorDescriptor>>(
                &response.operator_descriptors_json,
            )?;
            Self::validate_descriptors(&spec, &descriptors)?;
            supervisor.mark_capabilities_verified(&selector).await?;
            supervisor.mark_ready(&selector).await?;
            let health = supervisor.health(&selector, transport.as_ref()).await?;
            if !health.ready
                || supervisor.status(&selector).await.state != PluginLifecycleStatus::Healthy
            {
                return Err(PluginActivationError::InvalidConfiguration);
            }
            let package = Self::stage_package(
                &identity,
                &selector,
                &transport,
                &spec.manifest,
                spec.installed.manifest().operators.clone(),
                spec.execution_mode,
                spec.component_path.as_deref(),
                supervisor,
                &contexts,
            )?;
            #[cfg(feature = "protocol")]
            if handshake
                .capabilities
                .iter()
                .any(|capability| capability == CAPABILITY_PROVIDER_FEATURE)
                && !endpoint.starts_with("unix:")
            {
                staged
                    .providers
                    .push(Self::sidecar_provider(&endpoint, &token, package.manifest()).await?);
            }
            staged.packages.push((spec.installed, package));
        }
        Self::validate_staged(&staged.packages)?;
        Ok(staged)
    }

    /// Connects to the provider of a sidecar that may only serve what its own package requires.
    ///
    /// An isolated sidecar has no network, so the Host does not use its provider.
    #[cfg(feature = "protocol")]
    async fn sidecar_provider(
        endpoint: &str,
        token: &str,
        manifest: &ConnectorPackageManifest,
    ) -> Result<Arc<dyn CapabilityProvider>, PluginActivationError> {
        let invoker =
            RemoteCapabilityInvoker::connect(format!("http://{endpoint}"), Some(token), "")
                .await
                .map_err(|_| PluginActivationError::CapabilityProvider)?;
        let catalog = invoker.catalog().clone();
        let owns_every_capability = catalog.capabilities.iter().all(|descriptor| {
            manifest
                .capability_requirements
                .iter()
                .any(|requirement| requirement.name == descriptor.name)
        });
        if !owns_every_capability {
            return Err(PluginActivationError::CapabilityProvider);
        }
        Ok(Arc::new(CapabilityInvokerProvider::new(
            catalog,
            Arc::new(invoker),
        )?))
    }

    async fn connect_until_ready(
        supervisor: &PluginProcessSupervisor,
        selector: &str,
        endpoint: &str,
        token: String,
        deadline: TimeInstant,
    ) -> Result<LoopbackPluginTransport, PluginActivationError> {
        let endpoint = if endpoint.starts_with("unix:") {
            endpoint.to_owned()
        } else {
            format!("http://{endpoint}")
        };
        loop {
            let remaining = deadline.saturating_duration_since(TimeInstant::now());
            if remaining.is_zero() {
                return Err(PluginActivationError::DeadlineExceeded);
            }
            match timeout(
                remaining,
                LoopbackPluginTransport::connect(&endpoint, token.clone()),
            )
            .await
            {
                Ok(Ok(transport)) => return Ok(transport),
                Ok(Err(LoopbackTransportError::Connect(_))) => {
                    if supervisor.status(selector).await.state == PluginLifecycleStatus::Failed {
                        if endpoint.starts_with("unix:") {
                            return Err(PluginActivationError::Supervisor(
                                SupervisorError::CapabilityUnavailable(
                                    "isolated plugin Unix transport could not be established"
                                        .into(),
                                ),
                            ));
                        }
                        return Err(PluginActivationError::Supervisor(
                            SupervisorError::NotRunning {
                                id: selector.to_owned(),
                            },
                        ));
                    }
                    let delay = Duration::from_millis(10).min(remaining);
                    TimeSleep(delay).await;
                }
                Ok(Err(error)) => return Err(PluginActivationError::Transport(error)),
                Err(_) => return Err(PluginActivationError::DeadlineExceeded),
            }
        }
    }

    fn validate_specs(specs: &[PluginActivationSpec]) -> Result<(), PluginActivationError> {
        let mut package_ids = BTreeSet::new();
        let mut operator_kinds = BTreeSet::new();
        for spec in specs {
            if spec.config.trust() != SidecarTrust::VerifiedConsented
                || spec.config.id != spec.manifest.package_id
                || spec.config.execution_mode != ExtensionExecutionMode::Grpc
                || spec.execution_mode == ExecutionMode::InProcess
                || (spec.execution_mode == ExecutionMode::Wasm && spec.component_path.is_none())
                || (spec.execution_mode != ExecutionMode::Wasm && spec.component_path.is_some())
                || !package_ids.insert(spec.manifest.package_id.as_str())
                || spec.manifest.operators.is_empty()
            {
                return Err(PluginActivationError::InvalidConfiguration);
            }
            for descriptor in &spec.manifest.operators {
                if !operator_kinds.insert(OperatorDescriptor::normalize_kind(&descriptor.kind)) {
                    return Err(PluginActivationError::InvalidConfiguration);
                }
            }
        }
        Ok(())
    }

    fn execution_mode_name(mode: ExecutionMode) -> &'static str {
        match mode {
            ExecutionMode::InProcess => "in_process",
            ExecutionMode::Grpc => "grpc",
            ExecutionMode::Wasm => "wasm",
            _ => "unsupported",
        }
    }

    fn validate_descriptors(
        spec: &PluginActivationSpec,
        descriptors: &[OperatorDescriptor],
    ) -> Result<(), PluginActivationError> {
        let mut described = descriptors.to_vec();
        let mut expected = spec.manifest.operators.clone();
        described.sort_by(|left, right| left.kind.cmp(&right.kind));
        expected.sort_by(|left, right| left.kind.cmp(&right.kind));
        if described.is_empty() || described != expected {
            return Err(PluginActivationError::InvalidConfiguration);
        }
        for descriptor in &described {
            descriptor.validate_descriptor_contract()?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_package(
        identity: &PluginInstanceIdentity,
        selector: &str,
        transport: &Arc<LoopbackPluginTransport>,
        plugin_manifest: &PluginPackageManifest,
        descriptors: Vec<OperatorDescriptor>,
        execution_mode: ExecutionMode,
        component_path: Option<&Path>,
        supervisor: &Arc<PluginProcessSupervisor>,
        contexts: &Arc<InvocationContextRegistry>,
    ) -> Result<StaticConnectorPackage, PluginActivationError> {
        if (execution_mode == ExecutionMode::Wasm && component_path.is_none())
            || (execution_mode != ExecutionMode::Wasm && component_path.is_some())
        {
            return Err(PluginActivationError::InvalidConfiguration);
        }
        let namespace = descriptors
            .first()
            .and_then(|descriptor| descriptor.kind.split_once(':'))
            .map(|(namespace, _)| namespace.to_ascii_lowercase())
            .ok_or(PluginActivationError::InvalidConfiguration)?;
        if descriptors.iter().any(|descriptor| {
            descriptor
                .kind
                .split_once(':')
                .is_none_or(|(candidate, _)| !candidate.eq_ignore_ascii_case(&namespace))
        }) {
            return Err(PluginActivationError::InvalidConfiguration);
        }
        let mut manifest = ConnectorPackageManifest::new(
            identity.package_id.clone(),
            namespace,
            identity.package_version.clone(),
        );
        manifest
            .capabilities
            .clone_from(&plugin_manifest.capabilities);
        manifest.permissions = Self::connector_permissions(plugin_manifest);
        manifest.execution_modes = match execution_mode {
            ExecutionMode::Grpc => BTreeSet::from([ExecutionMode::Grpc, ExecutionMode::InProcess]),
            ExecutionMode::Wasm => BTreeSet::from([ExecutionMode::Wasm]),
            _ => return Err(PluginActivationError::InvalidConfiguration),
        };
        manifest.required_services = descriptors
            .iter()
            .flat_map(|descriptor| descriptor.required_ports.iter().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        manifest.error_codes = descriptors
            .iter()
            .flat_map(|descriptor| descriptor.error_codes.iter().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        manifest.capability_requirements = Self::capability_requirements(&descriptors);
        let operators = descriptors
            .into_iter()
            .map(|descriptor| -> Result<_, PluginActivationError> {
                let handler = RemoteOperatorHandler {
                    supervisor: Arc::clone(supervisor),
                    contexts: Arc::clone(contexts),
                    transport: Arc::clone(transport),
                    selector: selector.to_owned(),
                    package_id: identity.package_id.clone(),
                    package_version: identity.package_version.clone(),
                    descriptor: descriptor.clone(),
                };
                let backends = match execution_mode {
                    ExecutionMode::Grpc => vec![
                        BackendDescriptor::InProcess,
                        BackendDescriptor::Grpc {
                            artifact: format!(
                                "{}@{}",
                                identity.package_id, identity.package_version
                            ),
                        },
                    ],
                    ExecutionMode::Wasm => vec![BackendDescriptor::Wasm {
                        component: component_path
                            .ok_or(PluginActivationError::InvalidConfiguration)?
                            .display()
                            .to_string(),
                    }],
                    _ => {
                        return Err(PluginActivationError::InvalidConfiguration);
                    }
                };
                Ok(ConnectorOperatorDefinition::new(
                    descriptor,
                    Arc::new(|_| Ok(())),
                    Some(Arc::new(handler)),
                    backends,
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let package = StaticConnectorPackage::new(manifest, operators);
        package.validate()?;
        Ok(package)
    }

    fn connector_permissions(manifest: &PluginPackageManifest) -> BTreeSet<String> {
        let permissions = &manifest.permissions;
        permissions
            .network
            .iter()
            .map(|value| format!("network:{value}"))
            .chain(
                permissions
                    .filesystem_read
                    .iter()
                    .map(|value| format!("filesystem.read:{value}")),
            )
            .chain(
                permissions
                    .filesystem_write
                    .iter()
                    .map(|value| format!("filesystem.write:{value}")),
            )
            .chain(
                permissions
                    .environment
                    .iter()
                    .map(|value| format!("environment:{value}")),
            )
            .chain(
                permissions
                    .secrets
                    .iter()
                    .map(|value| format!("secret:{value}")),
            )
            .chain(permissions.subprocess.then_some("subprocess".into()))
            .collect()
    }

    fn capability_requirements(descriptors: &[OperatorDescriptor]) -> Vec<CapabilityRequirement> {
        let mut requirements = Vec::new();
        for requirement in descriptors
            .iter()
            .flat_map(|descriptor| descriptor.capability_requirements.iter())
        {
            if !requirements.contains(requirement) {
                requirements.push(requirement.clone());
            }
        }
        requirements
    }

    fn validate_staged(
        packages: &[(VerifiedInstalledPlugin, StaticConnectorPackage)],
    ) -> Result<(), PluginActivationError> {
        let mut package_ids = BTreeSet::new();
        let mut operator_kinds = BTreeSet::new();
        for (_, package) in packages {
            package.validate()?;
            if !package_ids.insert(package.manifest().package_id.as_str()) {
                return Err(PluginActivationError::InvalidConfiguration);
            }
            for definition in package.operators() {
                if !operator_kinds.insert(OperatorDescriptor::normalize_kind(
                    &definition.descriptor.kind,
                )) {
                    return Err(PluginActivationError::InvalidConfiguration);
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct InvocationContextRegistry {
    entries: Mutex<BTreeMap<(String, String), ActiveInvocationContext>>,
}

#[derive(Clone)]
struct ActiveInvocationContext {
    services: ConnectorServices,
    organization_id: Option<String>,
}

impl InvocationContextRegistry {
    fn register(
        self: &Arc<Self>,
        plugin_id: &str,
        invocation_id: &str,
        services: &ConnectorServices,
        organization_id: Option<String>,
    ) -> Result<InvocationContextGuard, OperatorError> {
        let key = (plugin_id.to_owned(), invocation_id.to_owned());
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if entries.contains_key(&key) {
            return Err(OperatorError::new(
                "FLEKTOR.OPERATOR.INVOCATION_CONFLICT",
                "an invocation with this identity is already active",
            )
            .with_kind(ConnectorErrorKind::Conflict));
        }
        entries.insert(
            key.clone(),
            ActiveInvocationContext {
                services: services.clone(),
                organization_id,
            },
        );
        Ok(InvocationContextGuard {
            registry: Arc::clone(self),
            key,
        })
    }

    fn get(&self, plugin_id: &str, invocation_id: &str) -> Option<ActiveInvocationContext> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&(plugin_id.to_owned(), invocation_id.to_owned()))
            .cloned()
    }
}

struct InvocationContextGuard {
    registry: Arc<InvocationContextRegistry>,
    key: (String, String),
}

impl Drop for InvocationContextGuard {
    fn drop(&mut self) {
        self.registry
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.key);
    }
}

struct ActivationSecretProvider {
    contexts: Arc<InvocationContextRegistry>,
}

#[async_trait]
impl HostSecretProvider for ActivationSecretProvider {
    async fn resolve(&self, _handle: &str) -> Result<Vec<u8>, SupervisorError> {
        Err(SupervisorError::CapabilityUnavailable(
            "secret resolution requires an active invocation".into(),
        ))
    }

    async fn resolve_for(
        &self,
        plugin_id: &str,
        invocation_id: &str,
        handle: &str,
    ) -> Result<Vec<u8>, SupervisorError> {
        let context = self.contexts.get(plugin_id, invocation_id).ok_or_else(|| {
            SupervisorError::CapabilityUnavailable(
                "secret resolution requires an active invocation".into(),
            )
        })?;
        let organization_id = context
            .organization_id
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                SupervisorError::CapabilityUnavailable("secret resolution failed".into())
            })?;
        context
            .services
            .resolve_secret(organization_id, handle)
            .map_err(|_| SupervisorError::CapabilityUnavailable("secret resolution failed".into()))
    }
}

struct ActivationCapabilityProvider {
    contexts: Arc<InvocationContextRegistry>,
}

impl ActivationCapabilityProvider {
    /// Resolves the operation and digests that the provider declares for a capability.
    ///
    /// The operation of a callback names the transport action, so it only identifies the provider
    /// operation when the provider publishes no descriptor.
    fn capability_contract(
        invoker: &dyn CapabilityInvoker,
        capability: &str,
        transport_operation: &str,
    ) -> Result<(String, String, String, String), tonic::Status> {
        if let Some(descriptor) = invoker
            .capability_descriptor(capability)
            .filter(|descriptor| descriptor.name == capability)
        {
            descriptor.validate().map_err(|_| {
                tonic::Status::failed_precondition("capability descriptor is invalid")
            })?;
            return Ok((
                descriptor.operation.clone(),
                descriptor.request_schema_digest.clone(),
                descriptor.response_schema_digest.clone(),
                descriptor.digest.clone(),
            ));
        }
        let (request_digest, response_digest) =
            capability_schema_digests(capability).ok_or_else(|| {
                tonic::Status::failed_precondition("capability schema digest is unavailable")
            })?;
        Ok((
            transport_operation.to_owned(),
            request_digest.to_owned(),
            response_digest.to_owned(),
            String::new(),
        ))
    }
}

#[async_trait]
impl HostCapabilityProvider for ActivationCapabilityProvider {
    async fn invoke(
        &self,
        request: CapabilityInvocation,
    ) -> Result<CapabilityResult, tonic::Status> {
        let context = self
            .contexts
            .get(&request.plugin_id, &request.invocation_id)
            .ok_or_else(|| tonic::Status::permission_denied("capability access denied"))?;
        let services = &context.services;
        let input = serde_json::from_slice(&request.payload)
            .map_err(|_| tonic::Status::invalid_argument("capability input is invalid"))?;
        let (operation, request_schema_digest, response_schema_digest, descriptor_digest) =
            Self::capability_contract(
                services.capabilities.as_ref(),
                &request.capability,
                &request.operation,
            )?;
        let metadata = context
            .organization_id
            .as_ref()
            .map(|organization| {
                BTreeMap::from([("organizationId".into(), Value::String(organization.clone()))])
            })
            .unwrap_or_default();
        let deadline_unix_ms = if request.deadline_ms == 0 {
            None
        } else {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()
                .and_then(|now| {
                    u64::try_from(
                        now.as_millis()
                            .saturating_add(u128::from(request.deadline_ms)),
                    )
                    .ok()
                })
        };
        let capability_request = CapabilityInvocationRequest {
            capability: request.capability,
            operation,
            descriptor_digest,
            request_schema_digest,
            response_schema_digest,
            input,
            context: CapabilityInvocationContext {
                request_id: format!("{}:{}", request.invocation_id, request.operation),
                invocation_id: request.invocation_id,
                attempt: 1,
                deadline_unix_ms,
                idempotency_key: request.idempotency_key,
                traceparent: request.traceparent,
                tracestate: request.tracestate,
                baggage: request.baggage,
                hermetic: request.hermetic,
                egress_policy_json: request.egress_policy_json,
                metadata,
                ..CapabilityInvocationContext::default()
            },
        };
        match services
            .capabilities
            .invoke_with_context(capability_request)
            .await
        {
            Ok(output) => {
                let payload = serde_json::to_vec(&output)
                    .map_err(|_| tonic::Status::internal("capability output is invalid"))?;
                Ok(CapabilityResult {
                    content_type: "application/json".into(),
                    payload,
                    error: None,
                })
            }
            Err(error) => Ok(CapabilityResult {
                content_type: "application/json".into(),
                payload: Vec::new(),
                error: {
                    let retryable = error.retryable();
                    Some(CapabilityError {
                        code: error.code,
                        message: "host capability failed".into(),
                        retryable,
                        terminal: !retryable,
                    })
                },
            }),
        }
    }
}

struct RemoteOperatorHandler {
    supervisor: Arc<PluginProcessSupervisor>,
    contexts: Arc<InvocationContextRegistry>,
    transport: Arc<LoopbackPluginTransport>,
    selector: String,
    package_id: String,
    package_version: String,
    descriptor: OperatorDescriptor,
}

#[async_trait]
impl OperatorHandler for RemoteOperatorHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let services = invocation.services.clone();
        let organization_id = invocation.organization_id().map(ToOwned::to_owned);
        let _context = self.contexts.register(
            &self.package_id,
            &invocation.invocation_id,
            &services,
            organization_id,
        )?;
        let request = Self::request(
            &self.package_id,
            &self.package_version,
            &self.descriptor,
            invocation,
        )?;
        let response = match services.deadline {
            Some(deadline) => {
                tokio::select! {
                    result = self.supervisor.execute(&self.selector, self.transport.as_ref(), request) => {
                        result.map_err(|error| Self::map_supervisor_error(&error))?
                    }
                    _ = services.cancellation.cancelled() => return Err(OperatorError::cancelled()),
                    _ = TimeSleepUntil(TimeInstant::from_std(deadline)) => {
                        return Err(OperatorError::deadline_exceeded());
                    }
                }
            }
            None => {
                tokio::select! {
                    result = self.supervisor.execute(&self.selector, self.transport.as_ref(), request) => {
                        result.map_err(|error| Self::map_supervisor_error(&error))?
                    }
                    _ = services.cancellation.cancelled() => return Err(OperatorError::cancelled()),
                }
            }
        };
        Self::output(response, &self.descriptor)
    }
}

impl RemoteOperatorHandler {
    fn request(
        package_id: &str,
        package_version: &str,
        descriptor: &OperatorDescriptor,
        invocation: Invocation,
    ) -> Result<ExecuteNodeRequest, OperatorError> {
        let deadline_ms = invocation
            .services
            .deadline
            .map(|deadline| {
                deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
            })
            .map_or(0, |millis| u64::try_from(millis).unwrap_or(u64::MAX));
        let capabilities = descriptor
            .capabilities
            .iter()
            .cloned()
            .chain(
                descriptor
                    .capability_requirements
                    .iter()
                    .map(|requirement| requirement.name.clone()),
            )
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Ok(ExecuteNodeRequest {
            execution_id: invocation.execution_id,
            invocation_id: invocation.invocation_id,
            invocation_token: String::new(),
            node_id: invocation.node_id,
            extension_id: package_id.into(),
            extension_version: package_version.into(),
            attempt: invocation.attempt,
            deadline_ms,
            idempotency_key: invocation.idempotency_key,
            hermetic: invocation.hermetic,
            egress_policy_json: invocation.egress_policy_json,
            resolved_input: serde_json::to_vec(&invocation.input)
                .map_err(|_| OperatorError::invalid("operator input could not be encoded"))?,
            extension_state: serde_json::to_vec(&invocation.state)
                .map_err(|_| OperatorError::invalid("operator state could not be encoded"))?,
            resume_signal: Default::default(),
            capabilities,
            redacted_context: serde_json::to_vec(&invocation.metadata)
                .map_err(|_| OperatorError::invalid("operator metadata could not be encoded"))?,
            secret_handles: invocation.secret_handles,
            operator_kind: descriptor.kind.clone(),
            schema_version: descriptor.schema_version,
            traceparent: invocation.traceparent,
            tracestate: invocation.tracestate,
            baggage: invocation.baggage,
        })
    }

    fn output(
        response: ExecuteNodeResponse,
        descriptor: &OperatorDescriptor,
    ) -> Result<OperatorOutput, OperatorError> {
        if let Some(payload) = response.complete {
            return serde_json::from_slice::<Value>(&payload)
                .map(|output| OperatorOutput {
                    output,
                    ..OperatorOutput::default()
                })
                .map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.OPERATOR.INVALID_RESPONSE",
                        "external connector returned invalid output",
                    )
                });
        }
        if let Some(payload) = response.suspend {
            return serde_json::from_slice::<Value>(&payload)
                .map(|suspension| OperatorOutput {
                    output: Value::Null,
                    suspension: Some(suspension),
                    ..OperatorOutput::default()
                })
                .map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.OPERATOR.INVALID_RESPONSE",
                        "external connector returned invalid suspension",
                    )
                });
        }
        if let Some(payload) = response.fail
            && let Ok(error) = serde_json::from_slice::<OperatorError>(&payload)
            && (descriptor.error_codes.contains(&error.code)
                || HOST_CAPABILITY_ERROR_CODES.contains(&error.code.as_str()))
            && !error.code.trim().is_empty()
        {
            let mut sanitized =
                OperatorError::new(error.code, "external connector invocation failed")
                    .with_kind(error.kind);
            if let Some(retry_after) = error.retry_after_seconds {
                sanitized = sanitized.with_retry_after_seconds(retry_after);
            }
            return Err(sanitized);
        }
        Err(OperatorError::new(
            "FLEKTOR.OPERATOR.REMOTE_FAILED",
            "external connector invocation failed",
        ))
    }

    fn map_supervisor_error(error: &SupervisorError) -> OperatorError {
        match error {
            SupervisorError::Timeout => OperatorError::deadline_exceeded(),
            SupervisorError::Transport(_) | SupervisorError::NotRunning { .. } => {
                OperatorError::new(
                    "FLEKTOR.OPERATOR.REMOTE_UNAVAILABLE",
                    "external connector is unavailable",
                )
                .with_kind(ConnectorErrorKind::Transient)
            }
            SupervisorError::Process(_) => OperatorError::new(
                "FLEKTOR.OPERATOR.REMOTE_UNAVAILABLE",
                "external connector is unavailable",
            )
            .with_kind(ConnectorErrorKind::Transient),
            _ => OperatorError::new(
                "FLEKTOR.OPERATOR.REMOTE_FAILED",
                "external connector invocation failed",
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ActivationCapabilityProvider, PluginActivation, PluginActivationError,
        PluginActivationSpec, RemoteOperatorHandler,
    };
    use crate::plugin_host::{ExecuteNodeResponse, PluginSecurityMode};
    use crate::plugin_manager::{ComponentEnvironmentRequirements, ComponentOperatingSystem};
    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CapabilityDescriptor, CapabilityInvoker, CapabilitySecretMode, ConnectorErrorKind,
        EGRESS_DENIED, OperatorDescriptor, OperatorError,
    };
    use serde_json::Value;
    use std::collections::BTreeSet;
    use std::time::Duration;
    use tokio::time::Instant as TimeInstant;

    struct CustomCapabilityInvoker(CapabilityDescriptor);

    #[test]
    fn activation_rejects_a_component_that_excludes_the_host_operating_system() {
        // Arrange
        let requirements = ComponentEnvironmentRequirements {
            services: Vec::new(),
            supported_operating_systems: BTreeSet::from([ComponentOperatingSystem::Linux]),
        };

        // Act
        let result = PluginActivationSpec::validate_operating_system(
            "flektor-test",
            &requirements,
            ComponentOperatingSystem::Windows,
        );

        // Assert
        assert!(matches!(
            result,
            Err(PluginActivationError::UnsupportedOperatingSystem {
                package_id,
                operating_system: ComponentOperatingSystem::Windows,
            }) if package_id == "flektor-test"
        ));
    }

    #[async_trait]
    impl CapabilityInvoker for CustomCapabilityInvoker {
        async fn invoke(&self, _capability: &str, input: Value) -> Result<Value, OperatorError> {
            Ok(input)
        }

        fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
            (self.0.name == capability).then_some(&self.0)
        }
    }

    #[test]
    fn custom_capability_uses_its_declared_operation_and_schema_digests() {
        // Arrange
        let descriptor = CapabilityDescriptor {
            name: "flektor.custom.action.v1".into(),
            operation: "custom.action".into(),
            descriptor_version: "1.0.0".into(),
            label: "Custom action".into(),
            description: "Test capability".into(),
            owner: "test".into(),
            package_id: "test.provider".into(),
            request_schema: "{}".into(),
            response_schema: "{}".into(),
            request_schema_digest: format!("sha256:{}", "a".repeat(64)),
            response_schema_digest: format!("sha256:{}", "b".repeat(64)),
            secrets: CapabilitySecretMode::None,
            egress: false,
            awaits_external: false,
            retryable: false,
            cancellable: true,
            max_payload_bytes: 1024,
            digest: format!("sha256:{}", "c".repeat(64)),
            permissions: Default::default(),
            idempotency: "none".into(),
            redaction: "none".into(),
            persistence: "none".into(),
        };
        let invoker = CustomCapabilityInvoker(descriptor.clone());

        // Act
        let (operation, request_digest, response_digest, descriptor_digest) =
            ActivationCapabilityProvider::capability_contract(
                &invoker,
                "flektor.custom.action.v1",
                "invoke",
            )
            .expect("custom capability contract");

        // Assert
        assert_eq!(operation, descriptor.operation);
        assert_eq!(request_digest, descriptor.request_schema_digest);
        assert_eq!(response_digest, descriptor.response_schema_digest);
        assert_eq!(descriptor_digest, descriptor.digest);
    }

    #[tokio::test]
    async fn activation_rejects_an_expired_global_deadline() {
        // Arrange
        let deadline = TimeInstant::now() - Duration::from_secs(1);

        // Act
        let result =
            PluginActivation::start_until(Vec::new(), PluginSecurityMode::EnforceSha256, deadline)
                .await;

        // Assert
        assert!(matches!(
            result,
            Err(PluginActivationError::DeadlineExceeded)
        ));
    }

    #[test]
    fn remote_operator_preserves_declared_failure_classification_and_redacts_message() {
        // Arrange
        let descriptor = OperatorDescriptor {
            error_codes: vec!["ACME.CONNECTOR.RETRY".into()],
            ..OperatorDescriptor::default()
        };
        let response = ExecuteNodeResponse {
            fail: Some(
                serde_json::to_vec(
                    &OperatorError::new("ACME.CONNECTOR.RETRY", "secret endpoint")
                        .with_kind(ConnectorErrorKind::Transient)
                        .with_retry_after_seconds(3),
                )
                .expect("failure should encode"),
            ),
            ..ExecuteNodeResponse::default()
        };

        // Act
        let error = RemoteOperatorHandler::output(response, &descriptor)
            .expect_err("remote fail event should remain an operator error");

        // Assert
        assert_eq!(error.code, "ACME.CONNECTOR.RETRY");
        assert_eq!(error.kind, ConnectorErrorKind::Transient);
        assert_eq!(error.retry_after_seconds, Some(3));
        assert_eq!(error.message, "external connector invocation failed");
        assert!(!error.to_string().contains("secret endpoint"));
    }

    #[test]
    fn remote_operator_keeps_the_code_of_a_failure_reported_by_the_host() {
        // Arrange
        let response = ExecuteNodeResponse {
            fail: Some(
                serde_json::to_vec(&OperatorError::new(EGRESS_DENIED, "secret endpoint"))
                    .expect("failure should encode"),
            ),
            ..ExecuteNodeResponse::default()
        };

        // Act
        let error = RemoteOperatorHandler::output(response, &OperatorDescriptor::default())
            .expect_err("remote fail event should remain an operator error");

        // Assert
        assert_eq!(error.code, EGRESS_DENIED);
        assert_eq!(error.message, "external connector invocation failed");
    }
}

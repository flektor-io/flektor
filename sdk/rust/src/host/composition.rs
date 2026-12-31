use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use thiserror::Error;

use crate::client::FlektorError;
use crate::host::HostProfileSelection;
#[cfg(feature = "metrics")]
use crate::host::ObservabilityBundle;
use crate::host::host_profile::{HostProfile, ProfileAdapters, ProfileError, ProfileProvider};
use crate::plugins::api::{CapabilityProvider, ConnectorError, ConnectorPackage, OperatorError};
use flektor_contracts::ports::{EgressAuthorizer, ResourceLifecycle};
#[cfg(feature = "metrics")]
use flektor_contracts::telemetry::{DropReason, SinkKind, TelemetryDrops};
use flektor_core::engine_api::WorkflowExtension;
use flektor_host::CapabilityBinding;
use flektor_host::host::AdapterBundle;
use serde_json::Value;

/// Describes a valid storage profile and the extensions owned by one managed Host.
#[must_use]
#[non_exhaustive]
pub struct HostComposition {
    #[cfg(feature = "metrics")]
    telemetry: Option<(ObservabilityBundle, Box<dyn FnOnce() + Send>)>,
    storage: StorageMode,
    extensions: Option<AdapterBundle>,
    packages: Vec<Box<dyn ConnectorPackage>>,
    capabilities: Vec<CapabilityBinding>,
    connector_providers: Vec<ConnectorProviderFactory>,
    workflow_extensions: Vec<WorkflowExtension>,
    profile: Option<HostProfile>,
    profile_providers: Vec<ProfileProvider>,
    inline_chain_limit: Option<usize>,
}

pub(crate) type ConnectorProviderFactory = Box<
    dyn FnOnce(&ConnectorProviderContext) -> Result<Arc<dyn CapabilityProvider>, OperatorError>
        + Send,
>;

/// Host-owned services available to a connector provider while the Host is being built.
#[non_exhaustive]
pub struct ConnectorProviderContext {
    egress_authorizer: Arc<dyn EgressAuthorizer>,
    provider_settings: BTreeMap<String, ProviderSettingsEntry>,
}

/// Connector profile settings for one package and whether a provider factory has read them.
struct ProviderSettingsEntry {
    settings: Value,
    consumed: AtomicBool,
}

impl ConnectorProviderContext {
    #[cfg_attr(not(feature = "runtime"), allow(dead_code))]
    pub(crate) fn new(
        egress_authorizer: Arc<dyn EgressAuthorizer>,
        provider_settings: BTreeMap<String, Value>,
    ) -> Self {
        let provider_settings = provider_settings
            .into_iter()
            .map(|(package_id, settings)| {
                let entry = ProviderSettingsEntry {
                    settings,
                    consumed: AtomicBool::new(false),
                };
                (package_id, entry)
            })
            .collect();
        Self {
            egress_authorizer,
            provider_settings,
        }
    }

    /// Returns the Host's egress authorizer, which applies the configured egress policy.
    pub fn egress_authorizer(&self) -> Arc<dyn EgressAuthorizer> {
        Arc::clone(&self.egress_authorizer)
    }

    /// Returns the connector profile `providerSettings` for one connector package.
    ///
    /// Reading the settings marks them as applied. The Host build fails when the profile carries
    /// settings for a package that no registered connector provider reads.
    pub fn provider_settings(&self, package_id: &str) -> Option<&Value> {
        let entry = self.provider_settings.get(package_id)?;
        entry.consumed.store(true, Ordering::Relaxed);
        Some(&entry.settings)
    }

    #[cfg_attr(not(feature = "runtime"), allow(dead_code))]
    pub(crate) fn ensure_provider_settings_consumed(&self) -> Result<(), HostCompositionError> {
        if self
            .provider_settings
            .values()
            .all(|entry| entry.consumed.load(Ordering::Relaxed))
        {
            Ok(())
        } else {
            Err(HostCompositionError::UnconsumedProviderSettings)
        }
    }
}

pub(crate) enum StorageMode {
    Stateless,
    Durable(Box<AdapterBundle>),
}

impl StorageMode {
    pub(crate) fn validate_port_bridge(
        &self,
        has_durable_bridge: bool,
    ) -> Result<(), FlektorError> {
        if matches!(self, Self::Durable(_)) && has_durable_bridge {
            return Err(HostCompositionError::DurableWithRemotePortBridge.into());
        }
        Ok(())
    }
}

pub(crate) struct HostCompositionParts {
    #[cfg(feature = "metrics")]
    pub(crate) telemetry: Option<(ObservabilityBundle, Box<dyn FnOnce() + Send>)>,
    pub(crate) storage: StorageMode,
    pub(crate) extensions: Option<AdapterBundle>,
    pub(crate) packages: Vec<Box<dyn ConnectorPackage>>,
    pub(crate) capabilities: Vec<CapabilityBinding>,
    pub(crate) connector_providers: Vec<ConnectorProviderFactory>,
    pub(crate) workflow_extensions: Vec<WorkflowExtension>,
    pub(crate) profile: Option<HostProfile>,
    pub(crate) profile_providers: Vec<ProfileProvider>,
    pub(crate) inline_chain_limit: Option<usize>,
}

/// Classifies invalid Host composition before runtime construction begins.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
/// Invalid combinations of Host adapters, extensions, packages, and profiles.
pub enum HostCompositionError {
    /// A stateless extension bundle cannot be applied to durable storage.
    #[error("stateless extensions cannot be applied to a durable Host")]
    DurableWithStatelessExtensions,
    /// An extension attempted to replace execution persistence or queue adapters.
    #[error("stateless extensions cannot replace execution persistence or queue adapters")]
    ExtensionReplacesExecutionStorage,
    /// A stateless extension bundle was configured more than once.
    #[error("stateless extensions have already been configured")]
    DuplicateExtensionBundle,
    /// A connector package was installed more than once.
    #[error("a connector package is installed more than once")]
    DuplicateConnectorPackage,
    /// A capability binding was configured more than once.
    #[error("a capability is bound more than once")]
    DuplicateCapabilityBinding,
    /// A workflow extension owner was mounted more than once.
    #[error("a workflow extension owner is mounted more than once")]
    DuplicateWorkflowExtension,
    /// A connector package failed validation.
    #[error(transparent)]
    InvalidConnectorPackage(ConnectorError),
    /// Durable in-process adapters conflict with a remote PortBridge.
    #[error("durable in-process adapters cannot be combined with a remote PortBridge")]
    DurableWithRemotePortBridge,
    /// Explicit capability bindings conflict with a connector profile.
    #[error("manual capability bindings cannot be combined with a connector profile")]
    CapabilityBindingsWithConnectorProfile,
    /// Connector providers were registered for a Host that has no connector to use them.
    #[error("connector providers require a connector profile or a component project with packages")]
    ConnectorProvidersWithoutProfile,
    /// The connector profile carries provider settings that no registered provider reads.
    #[error(
        "connector profile provider settings are not read by any registered connector provider"
    )]
    UnconsumedProviderSettings,
    /// The selected Host profile could not be validated or configured.
    #[error(transparent)]
    Profile(#[from] ProfileError),
}

impl HostComposition {
    /// Creates the volatile, process-local storage profile.
    pub fn stateless() -> Self {
        Self {
            #[cfg(feature = "metrics")]
            telemetry: None,
            storage: StorageMode::Stateless,
            extensions: None,
            packages: Vec::new(),
            capabilities: Vec::new(),
            connector_providers: Vec::new(),
            workflow_extensions: Vec::new(),
            inline_chain_limit: None,
            profile: None,
            profile_providers: Vec::new(),
        }
    }

    /// Creates an explicit durable profile from caller-owned storage and queue adapters.
    pub fn durable(adapters: AdapterBundle) -> Self {
        Self {
            #[cfg(feature = "metrics")]
            telemetry: None,
            storage: StorageMode::Durable(Box::new(adapters)),
            extensions: None,
            packages: Vec::new(),
            capabilities: Vec::new(),
            connector_providers: Vec::new(),
            workflow_extensions: Vec::new(),
            inline_chain_limit: None,
            profile: None,
            profile_providers: Vec::new(),
        }
    }

    /// Adds telemetry sinks and opts into installing a process-wide metrics recorder at startup.
    /// An existing recorder is retained if the process has already installed one.
    #[cfg(feature = "metrics")]
    pub fn telemetry<R>(mut self, bundle: ObservabilityBundle, recorder: R) -> Self
    where
        R: metrics::Recorder + Send + Sync + 'static,
    {
        self.telemetry = Some((
            bundle,
            Box::new(move || {
                if metrics::set_global_recorder(recorder).is_err() {
                    tracing::warn!(
                        "metrics recorder already installed; retaining the existing recorder"
                    );
                    TelemetryDrops::record(SinkKind::Metrics, DropReason::RecorderInstalled);
                }
            }),
        ));
        self
    }

    pub(crate) fn with_configured_durability(
        mut self,
        mut adapters: AdapterBundle,
    ) -> Result<Self, FlektorError> {
        if matches!(&self.storage, StorageMode::Durable(_)) {
            return Err(FlektorError::Host(
                "durable adapters are already configured by HostComposition".into(),
            ));
        }
        if let Some(extensions) = self.extensions.take() {
            adapters
                .merge_stateless_extensions(extensions)
                .map_err(|_| HostCompositionError::DuplicateExtensionBundle)?;
        }
        self.storage = StorageMode::Durable(Box::new(adapters));
        Ok(self)
    }

    /// Creates a versioned Host profile from explicitly supplied adapters.
    pub fn profile(profile: HostProfile, adapters: ProfileAdapters) -> Result<Self, FlektorError> {
        adapters
            .validate(profile)
            .map_err(HostCompositionError::from)?;
        let (bundle, profile_providers) = adapters.into_parts();
        let (storage, extensions) = if profile == HostProfile::Stateless {
            if bundle.has_execution_adapters() {
                return Err(HostCompositionError::ExtensionReplacesExecutionStorage.into());
            }
            (StorageMode::Stateless, Some(bundle))
        } else {
            (StorageMode::Durable(Box::new(bundle)), None)
        };
        Ok(Self {
            #[cfg(feature = "metrics")]
            telemetry: None,
            storage,
            extensions,
            packages: Vec::new(),
            capabilities: Vec::new(),
            connector_providers: Vec::new(),
            workflow_extensions: Vec::new(),
            inline_chain_limit: None,
            profile: Some(profile),
            profile_providers,
        })
    }

    pub(crate) fn validate_profile_selection_with_managed_adapters(
        &self,
        selection: Option<HostProfileSelection>,
        managed_adapters: bool,
    ) -> Result<Option<HostProfile>, HostCompositionError> {
        let selected = selection.map(HostProfileSelection::validate).transpose()?;
        let composed = self.profile.or({
            if matches!(&self.storage, StorageMode::Stateless) {
                if managed_adapters {
                    selected
                } else {
                    Some(HostProfile::Stateless)
                }
            } else {
                None
            }
        });
        if let Some(selected) = selected
            && Some(selected) != composed
        {
            return Err(ProfileError::HostProfileCompositionMismatch { selected, composed }.into());
        }
        Ok(composed)
    }

    /// Adds a resource that the Host manages for its own options.
    pub(crate) fn with_resource(mut self, resource: Arc<dyn ResourceLifecycle>) -> Self {
        let extensions = self.extensions.take().unwrap_or_default();
        self.extensions = Some(extensions.resource(resource));
        self
    }

    /// Adds ports, observability, packages, and resources to a stateless Host.
    pub fn with_extensions(mut self, extensions: AdapterBundle) -> Result<Self, FlektorError> {
        if !matches!(self.storage, StorageMode::Stateless) {
            return Err(HostCompositionError::DurableWithStatelessExtensions.into());
        }
        if extensions.has_execution_adapters() {
            return Err(HostCompositionError::ExtensionReplacesExecutionStorage.into());
        }
        if self.extensions.is_some() {
            return Err(HostCompositionError::DuplicateExtensionBundle.into());
        }
        self.extensions = Some(extensions);
        Ok(self)
    }

    /// Adds a heterogeneous connector package to the Host-owned package registry.
    pub fn install_connector<P>(mut self, package: P) -> Self
    where
        P: ConnectorPackage + 'static,
    {
        self.packages.push(Box::new(package));
        self
    }

    /// Lets a completion commit its ready pure successors with it as one atomic chain.
    ///
    /// `limit` counts the completing node; `0` and `1` keep every node as its own activation,
    /// which is the default. The chain applies only when the execution store supports delta chains
    /// (PostgreSQL); other stores run separate activations.
    pub fn inline_chain_limit(mut self, limit: usize) -> Self {
        self.inline_chain_limit = Some(limit);
        self
    }

    /// Binds a capability provider to a declared capability requirement.
    pub fn provide_capability(mut self, binding: CapabilityBinding) -> Self {
        self.capabilities.push(binding);
        self
    }

    /// Registers a provider for capabilities that the connector profile binds or that the packages
    /// of the component project require.
    ///
    /// The Host calls `factory` once while it is built, after its egress policy exists, so the
    /// provider can apply that policy. A Host with providers requires a connector profile or a
    /// component project with packages. The factory reads the profile's `providerSettings` through
    /// [`ConnectorProviderContext::provider_settings`]; settings that no factory reads fail the
    /// build, because the Host does not build first-party providers from them.
    pub fn register_connector_provider<F>(mut self, factory: F) -> Self
    where
        F: FnOnce(&ConnectorProviderContext) -> Result<Arc<dyn CapabilityProvider>, OperatorError>
            + Send
            + 'static,
    {
        self.connector_providers.push(Box::new(factory));
        self
    }

    /// Mounts a registrar and executor pair owned by a workflow extension.
    pub fn mount_workflow_extension(mut self, extension: WorkflowExtension) -> Self {
        self.workflow_extensions.push(extension);
        self
    }

    pub(crate) fn validate(&self) -> Result<(), HostCompositionError> {
        let mut package_ids = BTreeSet::new();
        let durable_adapters = match &self.storage {
            StorageMode::Stateless => None,
            StorageMode::Durable(adapters) => Some(adapters.as_ref()),
        };
        for adapters in [durable_adapters, self.extensions.as_ref()]
            .into_iter()
            .flatten()
        {
            for package in adapters.packages() {
                package
                    .validate()
                    .map_err(HostCompositionError::InvalidConnectorPackage)?;
                if !package_ids.insert(package.manifest().package_id.as_str()) {
                    return Err(HostCompositionError::DuplicateConnectorPackage);
                }
            }
        }
        for package in &self.packages {
            package
                .validate()
                .map_err(HostCompositionError::InvalidConnectorPackage)?;
            if !package_ids.insert(package.manifest().package_id.as_str()) {
                return Err(HostCompositionError::DuplicateConnectorPackage);
            }
        }

        let mut capabilities = BTreeSet::new();
        if self
            .capabilities
            .iter()
            .any(|binding| !capabilities.insert(binding.capability()))
        {
            return Err(HostCompositionError::DuplicateCapabilityBinding);
        }

        let mut workflow_owners = BTreeSet::new();
        if self
            .workflow_extensions
            .iter()
            .any(|extension| !workflow_owners.insert(extension.owner_key().as_str()))
        {
            return Err(HostCompositionError::DuplicateWorkflowExtension);
        }
        Ok(())
    }

    pub(crate) fn into_parts(self) -> HostCompositionParts {
        HostCompositionParts {
            #[cfg(feature = "metrics")]
            telemetry: self.telemetry,
            storage: self.storage,
            extensions: self.extensions,
            packages: self.packages,
            capabilities: self.capabilities,
            connector_providers: self.connector_providers,
            workflow_extensions: self.workflow_extensions,
            profile: self.profile,
            profile_providers: self.profile_providers,
            inline_chain_limit: self.inline_chain_limit,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use async_trait::async_trait;
    use serde_json::{Value, json};
    use url::Url;

    use crate::client::FlektorError;
    use crate::host::host_profile::{
        HostProfile, HostProfileSelection, ProfileAdapters, ProfileError,
    };
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::workflow::WorkflowRegistration;
    use flektor_contracts::ports::{
        AuthorizedUrl, EgressAuthorizer, EgressError, EgressRequest, ExecutionStore, JobConsumer,
        JobQueue, WorkerActivationPort,
    };
    use flektor_core::engine_api::{
        WorkflowArtifactRef, WorkflowCommandBatch, WorkflowExecutionContext, WorkflowExecutor,
        WorkflowExtension, WorkflowOwnerKey, WorkflowRegistrer,
    };
    use flektor_host::host::{AdapterBundle, PersistenceBundle, QueueBundle};
    use flektor_runtime::local::volatile::{VolatileExecutionStore, VolatileJobQueue};

    use super::{ConnectorProviderContext, HostComposition, HostCompositionError, StorageMode};

    struct DenyEgress;

    #[async_trait]
    impl EgressAuthorizer for DenyEgress {
        async fn authorize(&self, _request: EgressRequest) -> Result<AuthorizedUrl, EgressError> {
            Err(EgressError::RedirectNotAuthorized)
        }

        async fn authorize_redirect(
            &self,
            _from: &AuthorizedUrl,
            _to: Url,
        ) -> Result<AuthorizedUrl, EgressError> {
            Err(EgressError::RedirectNotAuthorized)
        }
    }

    fn provider_context(settings: &[(&str, Value)]) -> ConnectorProviderContext {
        let settings = settings
            .iter()
            .map(|(package_id, value)| ((*package_id).to_owned(), value.clone()))
            .collect::<BTreeMap<_, _>>();
        ConnectorProviderContext::new(Arc::new(DenyEgress), settings)
    }

    #[test]
    fn provider_context_without_settings_has_nothing_to_consume() {
        // Arrange
        let context = provider_context(&[]);

        // Act
        let settings = context.provider_settings("flektor-http");
        let consumed = context.ensure_provider_settings_consumed();

        // Assert
        assert!(settings.is_none());
        assert_eq!(consumed, Ok(()));
    }

    #[test]
    fn provider_context_returns_settings_and_accepts_them_once_read() {
        // Arrange
        let expected = json!({"destination": {"maxConcurrent": 64}});
        let context = provider_context(&[("flektor-http", expected.clone())]);

        // Act
        let settings = context.provider_settings("flektor-http").cloned();
        let consumed = context.ensure_provider_settings_consumed();

        // Assert
        assert_eq!(settings, Some(expected));
        assert_eq!(consumed, Ok(()));
    }

    #[test]
    fn provider_context_rejects_settings_that_no_provider_reads() {
        // Arrange
        let context = provider_context(&[
            (
                "flektor-http",
                json!({"destination": {"maxConcurrent": 64}}),
            ),
            ("flektor-cache", json!({"url": "@secret.REDIS_URL"})),
        ]);
        let _ = context.provider_settings("flektor-http");

        // Act
        let consumed = context.ensure_provider_settings_consumed();

        // Assert
        assert_eq!(
            consumed,
            Err(HostCompositionError::UnconsumedProviderSettings)
        );
    }

    #[test]
    fn stateless_profile_keeps_the_stateless_storage_mode() {
        // Arrange
        let adapters = ProfileAdapters::new(AdapterBundle::new());

        // Act
        let composition = HostComposition::profile(HostProfile::Stateless, adapters)
            .expect("empty stateless profile is valid");
        let parts = composition.into_parts();

        // Assert
        assert!(matches!(parts.storage, StorageMode::Stateless));
    }

    #[test]
    fn host_profile_selection_matches_the_composition_without_changing_defaults() {
        // Arrange
        let stateless = HostComposition::stateless();
        let selection = HostProfileSelection::new(HostProfile::Stateless);
        let mismatched = HostProfileSelection::new(HostProfile::DurableProduction);

        // Act
        let selected_stateless =
            stateless.validate_profile_selection_with_managed_adapters(Some(selection), false);
        let selected_local =
            stateless.validate_profile_selection_with_managed_adapters(Some(mismatched), false);
        let unprofiled_durable = HostComposition::durable(AdapterBundle::new())
            .validate_profile_selection_with_managed_adapters(None, false);

        // Assert
        assert_eq!(selected_stateless, Ok(Some(HostProfile::Stateless)));
        assert_eq!(
            selected_local,
            Err(HostCompositionError::Profile(
                ProfileError::HostProfileCompositionMismatch {
                    selected: HostProfile::DurableProduction,
                    composed: Some(HostProfile::Stateless),
                }
            ))
        );
        assert_eq!(unprofiled_durable, Ok(None));
    }

    #[test]
    fn managed_project_adapters_supply_the_selected_profile_to_stateless_composition() {
        // Arrange
        let composition = HostComposition::stateless();
        let selection = HostProfileSelection::new(HostProfile::DurableProduction);

        // Act
        let result =
            composition.validate_profile_selection_with_managed_adapters(Some(selection), true);

        // Assert
        assert_eq!(result, Ok(Some(HostProfile::DurableProduction)));
    }

    #[test]
    fn stateless_extensions_reject_an_execution_store() {
        // Arrange
        let store: Arc<dyn ExecutionStore> = VolatileExecutionStore::new(None);
        let persistence = PersistenceBundle::new(store);
        let extensions = AdapterBundle::new().persistence(persistence);

        // Act
        let error = match HostComposition::stateless().with_extensions(extensions) {
            Ok(_) => panic!("stateless extensions cannot replace execution persistence"),
            Err(error) => error,
        };

        // Assert
        assert!(matches!(
            error,
            FlektorError::Composition(HostCompositionError::ExtensionReplacesExecutionStorage)
        ));
    }

    #[test]
    fn stateless_extensions_reject_a_queue() {
        // Arrange
        let queue = VolatileJobQueue::new(8);
        let producer = Arc::clone(&queue);
        let producer: Arc<dyn JobQueue> = producer;
        let consumer: Arc<dyn JobConsumer> = queue;
        let queue_bundle = QueueBundle::new(producer, consumer);
        let extensions = AdapterBundle::new().queue(queue_bundle);

        // Act
        let error = match HostComposition::stateless().with_extensions(extensions) {
            Ok(_) => panic!("stateless extensions cannot replace the queue"),
            Err(error) => error,
        };

        // Assert
        assert!(matches!(
            error,
            FlektorError::Composition(HostCompositionError::ExtensionReplacesExecutionStorage)
        ));
    }

    #[test]
    fn durable_composition_rejects_stateless_extensions() {
        // Arrange
        let composition = HostComposition::durable(AdapterBundle::new());

        // Act
        let error = match composition.with_extensions(AdapterBundle::new()) {
            Ok(_) => panic!("durable storage does not accept stateless extensions"),
            Err(error) => error,
        };

        // Assert
        assert!(matches!(
            error,
            FlektorError::Composition(HostCompositionError::DurableWithStatelessExtensions)
        ));
    }

    struct WorkflowFixture;

    impl WorkflowFixture {
        fn create() -> WorkflowExtension {
            let owner = WorkflowOwnerKey::new("duplicate-owner").expect("valid owner key");
            WorkflowExtension::new(
                Arc::new(WorkflowRegistrar(owner.clone())),
                Arc::new(WorkflowExecutorFixture(owner)),
            )
            .expect("registrar and executor share an owner key")
        }
    }

    struct WorkflowRegistrar(WorkflowOwnerKey);

    impl WorkflowRegistrer for WorkflowRegistrar {
        fn owner_key(&self) -> &WorkflowOwnerKey {
            &self.0
        }

        fn validate_registration(
            &self,
            _registration: &WorkflowRegistration,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    struct WorkflowExecutorFixture(WorkflowOwnerKey);

    #[async_trait]
    impl WorkflowExecutor for WorkflowExecutorFixture {
        fn owner_key(&self) -> &WorkflowOwnerKey {
            &self.0
        }

        async fn execute(
            &self,
            _artifact: WorkflowArtifactRef,
            _context: WorkflowExecutionContext,
            _worker_activation: Option<&dyn WorkerActivationPort>,
        ) -> Result<WorkflowCommandBatch, CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "test executor is not invoked".into(),
            })
        }
    }

    #[test]
    fn composition_rejects_duplicate_workflow_extensions() {
        // Arrange
        let composition = HostComposition::stateless()
            .mount_workflow_extension(WorkflowFixture::create())
            .mount_workflow_extension(WorkflowFixture::create());

        // Act
        let error = match composition.validate() {
            Ok(()) => panic!("duplicate workflow owner keys are rejected"),
            Err(error) => error,
        };

        // Assert
        assert_eq!(error, HostCompositionError::DuplicateWorkflowExtension);
    }
}

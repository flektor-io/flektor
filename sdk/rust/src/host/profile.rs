use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::host::ResourceLifecycle;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{PersistenceCapabilities, RuntimePort, RuntimePortSet};
use flektor_host::host::AdapterBundle;
#[cfg(feature = "plugin-manager")]
use flektor_host::plugin_manager::{ComponentHostProfileId, ComponentHostProfileSelection};

/// Versioned Host profile supported by the Rust composition API.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum HostProfile {
    /// In-memory profile that does not require durable provider families.
    Stateless,
    /// Production profile requiring durable execution and recovery providers.
    DurableProduction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Versioned selection of a supported Host profile.
pub struct HostProfileSelection {
    /// Profile identifier to compose.
    pub id: HostProfile,
    /// Contract version required by the selection.
    pub version: u32,
}

impl HostProfileSelection {
    /// Selects the current version of the supplied profile.
    pub const fn new(id: HostProfile) -> Self {
        Self {
            id,
            version: id.version(),
        }
    }

    /// Validates the selected version and returns its profile identifier.
    pub fn validate(self) -> Result<HostProfile, ProfileError> {
        if self.version != self.id.version() {
            return Err(ProfileError::HostProfileVersionIncompatible {
                profile: self.id,
                expected: self.id.version(),
                actual: self.version,
            });
        }
        Ok(self.id)
    }
}

#[cfg(feature = "plugin-manager")]
impl TryFrom<&ComponentHostProfileSelection> for HostProfileSelection {
    type Error = ProfileError;

    fn try_from(selection: &ComponentHostProfileSelection) -> Result<Self, Self::Error> {
        let profile = match selection.id {
            ComponentHostProfileId::Stateless => HostProfile::Stateless,
            ComponentHostProfileId::DurableProduction => HostProfile::DurableProduction,
        };
        let host_selection = Self {
            id: profile,
            version: selection.version,
        };
        host_selection.validate()?;
        Ok(Self::new(profile))
    }
}

impl HostProfile {
    /// Returns the stable kebab-case profile identifier.
    pub const fn id(self) -> &'static str {
        match self {
            Self::Stateless => "stateless",
            Self::DurableProduction => "durable-production",
        }
    }

    /// Returns the contract version implemented by this profile.
    pub const fn version(self) -> u32 {
        1
    }

    /// Returns provider and persistence guarantees required by this profile.
    pub const fn requirements(self) -> &'static [FamilyRequirement] {
        match self {
            Self::Stateless => &[],
            Self::DurableProduction => DURABLE_PRODUCTION_REQUIREMENTS,
        }
    }

    /// Returns provider families that may be omitted from this profile.
    pub const fn optional_families(self) -> &'static [PortFamily] {
        match self {
            Self::Stateless => ALL_OPTIONAL_FAMILIES,
            Self::DurableProduction => DURABLE_PRODUCTION_OPTIONAL_FAMILIES,
        }
    }

    /// Validates provider health, identity, version, guarantees, and conformance evidence.
    pub async fn preflight(self, adapters: &ProfileAdapters) -> Result<(), ProfileError> {
        self.preflight_providers(&adapters.providers).await
    }

    /// Validates a raw provider list without composing an adapter bundle.
    pub async fn preflight_providers(
        self,
        providers: &[ProfileProvider],
    ) -> Result<(), ProfileError> {
        for requirement in self.requirements() {
            let provider = providers
                .iter()
                .find(|provider| provider.family == requirement.family)
                .ok_or(ProfileError::CapabilityMissing(requirement.family))?;
            if provider.schema_version != requirement.schema_version {
                return Err(ProfileError::VersionIncompatible {
                    family: requirement.family,
                    expected: requirement.schema_version,
                    actual: provider.schema_version,
                });
            }
            if provider.provider_id.as_deref() != Some(requirement.provider_id) {
                return Err(ProfileError::ProviderIdentityIncompatible {
                    family: requirement.family,
                    expected: requirement.provider_id,
                });
            }
            if requirement.family == PortFamily::ExecutionAuthority {
                let missing = provider
                    .persistence_capabilities
                    .map(PersistenceCapabilities::missing)
                    .unwrap_or_else(|| vec!["persistence_capabilities"]);
                if !missing.is_empty() {
                    return Err(ProfileError::GuaranteeInsufficient {
                        family: requirement.family,
                        missing,
                    });
                }
            }
            let Some(evidence) = provider.conformance_evidence.as_ref() else {
                return Err(ProfileError::ConformanceEvidenceMissing(requirement.family));
            };
            if !evidence.is_valid_for(provider.provider_id.as_deref()) {
                return Err(ProfileError::ConformanceEvidenceInvalid(requirement.family));
            }
            let missing_scenarios = evidence.missing_scenarios();
            if !missing_scenarios.is_empty() {
                return Err(ProfileError::ConformanceEvidenceIncomplete(
                    requirement.family,
                    missing_scenarios,
                ));
            }
            if provider.health.health().await.is_err() {
                return Err(ProfileError::Unhealthy(requirement.family));
            }
        }
        Ok(())
    }
}

const DURABLE_PRODUCTION_REQUIREMENTS: &[FamilyRequirement] = &[
    FamilyRequirement {
        family: PortFamily::ExecutionAuthority,
        schema_version: 1,
        provider_id: "postgresql",
        minimum_persistence_capabilities: &[
            "atomic_commit",
            "idempotent_commit",
            "replay",
            "leases",
            "outbox",
        ],
    },
    FamilyRequirement {
        family: PortFamily::InternalQueue,
        schema_version: 1,
        provider_id: "kafka",
        minimum_persistence_capabilities: &[],
    },
    FamilyRequirement {
        family: PortFamily::DistributedControl,
        schema_version: 1,
        provider_id: "redis",
        minimum_persistence_capabilities: &[],
    },
    FamilyRequirement {
        family: PortFamily::Objects,
        schema_version: 1,
        provider_id: "s3",
        minimum_persistence_capabilities: &[],
    },
    FamilyRequirement {
        family: PortFamily::Catalogs,
        schema_version: 1,
        provider_id: "postgresql-s3",
        minimum_persistence_capabilities: &[],
    },
];

/// A port family whose provider is required by a Host profile.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum PortFamily {
    /// Durable workflow execution and state transition authority.
    ExecutionAuthority,
    /// Durable state, timer, event, promise, and scheduler storage ports.
    DurableState,
    /// Durable internal work queue.
    InternalQueue,
    /// Distributed cache, locking, flow control, and membership ports.
    DistributedControl,
    /// Entity state and command ports.
    Entities,
    /// Blob and artifact storage ports.
    Objects,
    /// Secret retrieval and storage ports.
    Secrets,
    /// Authentication and identity providers.
    Identity,
    /// Telemetry providers.
    Telemetry,
    /// Runtime profile, configuration, schema, and asset catalogs.
    Catalogs,
    /// Local process services such as clocks.
    LocalHostServices,
    /// Workflow extension connector ports.
    Connectors,
    /// Host lifecycle and shutdown integration ports.
    HostLifecycle,
}

impl PortFamily {
    /// Returns the stable snake-case identifier for this provider family.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExecutionAuthority => "execution_authority",
            Self::DurableState => "durable_state",
            Self::InternalQueue => "internal_queue",
            Self::DistributedControl => "distributed_control",
            Self::Entities => "entities",
            Self::Objects => "objects",
            Self::Secrets => "secrets",
            Self::Identity => "identity",
            Self::Telemetry => "telemetry",
            Self::Catalogs => "catalogs",
            Self::LocalHostServices => "local_host_services",
            Self::Connectors => "connectors",
            Self::HostLifecycle => "host_lifecycle",
        }
    }

    const fn applies_to_every_start(self) -> bool {
        matches!(self, Self::ExecutionAuthority | Self::InternalQueue)
    }

    fn supports_runtime_port(self, port: &RuntimePort) -> bool {
        match self {
            Self::DurableState => matches!(
                port,
                RuntimePort::Control
                    | RuntimePort::Invocations
                    | RuntimePort::Lock
                    | RuntimePort::Workflow
                    | RuntimePort::Timer
                    | RuntimePort::Scheduler
                    | RuntimePort::State
                    | RuntimePort::Events
                    | RuntimePort::EventIngress
                    | RuntimePort::EventSource
                    | RuntimePort::BatchBuffer
                    | RuntimePort::SourceBindings
                    | RuntimePort::Promises
            ),
            Self::DistributedControl => matches!(
                port,
                RuntimePort::Cache
                    | RuntimePort::CacheControl
                    | RuntimePort::CircuitBreaker
                    | RuntimePort::FlowControl
                    | RuntimePort::EngineMembership
            ),
            Self::Entities => matches!(
                port,
                RuntimePort::HumanTasks
                    | RuntimePort::Quarantine
                    | RuntimePort::EntityStore
                    | RuntimePort::EntityInbox
                    | RuntimePort::EntityInvocation
                    | RuntimePort::EntityCommandOutbox
            ),
            Self::Objects => {
                matches!(port, RuntimePort::BlobStore | RuntimePort::ArtifactStore)
            }
            Self::Secrets => matches!(port, RuntimePort::Secrets | RuntimePort::SecretStore),
            Self::Catalogs => matches!(
                port,
                RuntimePort::RuntimeProfile
                    | RuntimePort::Config
                    | RuntimePort::SchemaRegistry
                    | RuntimePort::AssetRegistry
            ),
            Self::LocalHostServices => matches!(port, RuntimePort::Clock),
            Self::Connectors => matches!(port, RuntimePort::Extension(_)),
            Self::ExecutionAuthority
            | Self::InternalQueue
            | Self::Identity
            | Self::Telemetry
            | Self::HostLifecycle => false,
        }
    }
}

/// Minimum schema version expected from a provider family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct FamilyRequirement {
    /// Provider family required by the profile.
    pub family: PortFamily,
    /// Minimum schema version accepted from the provider.
    pub schema_version: u32,
    /// Required stable provider identifier.
    pub provider_id: &'static str,
    /// Persistence guarantees required from the provider.
    pub minimum_persistence_capabilities: &'static [&'static str],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
/// Failure scenario covered by provider adapter conformance evidence.
pub enum AdapterConformanceScenario {
    /// Provider startup failure is handled safely.
    StartupFailure,
    /// Cancellation reaches active provider operations.
    Cancellation,
    /// Provider operations respect deadlines.
    Deadline,
    /// Provider backpressure remains bounded.
    Backpressure,
    /// Provider shutdown completes within the lifecycle contract.
    Shutdown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Evidence that a provider passed the required adapter conformance scenarios.
pub struct AdapterConformanceEvidence {
    suite: String,
    provider_id: String,
    run_reference: String,
    passed_scenarios: BTreeSet<AdapterConformanceScenario>,
}

impl AdapterConformanceEvidence {
    /// Creates provider evidence from a suite identifier, run reference, and passed scenarios.
    pub fn new(
        suite: impl Into<String>,
        provider_id: impl Into<String>,
        run_reference: impl Into<String>,
        passed_scenarios: impl IntoIterator<Item = AdapterConformanceScenario>,
    ) -> Self {
        Self {
            suite: suite.into(),
            provider_id: provider_id.into(),
            run_reference: run_reference.into(),
            passed_scenarios: passed_scenarios.into_iter().collect(),
        }
    }

    fn is_valid_for(&self, provider_id: Option<&str>) -> bool {
        self.suite == "adapter-conformance-adapter-conformance"
            && self.provider_id == provider_id.unwrap_or_default()
            && !self.run_reference.trim().is_empty()
    }

    fn missing_scenarios(&self) -> Vec<AdapterConformanceScenario> {
        [
            AdapterConformanceScenario::StartupFailure,
            AdapterConformanceScenario::Cancellation,
            AdapterConformanceScenario::Deadline,
            AdapterConformanceScenario::Backpressure,
            AdapterConformanceScenario::Shutdown,
        ]
        .into_iter()
        .filter(|scenario| !self.passed_scenarios.contains(scenario))
        .collect()
    }
}

const ALL_OPTIONAL_FAMILIES: &[PortFamily] = &[
    PortFamily::ExecutionAuthority,
    PortFamily::DurableState,
    PortFamily::InternalQueue,
    PortFamily::DistributedControl,
    PortFamily::Entities,
    PortFamily::Objects,
    PortFamily::Secrets,
    PortFamily::Identity,
    PortFamily::Telemetry,
    PortFamily::Catalogs,
    PortFamily::LocalHostServices,
    PortFamily::Connectors,
    PortFamily::HostLifecycle,
];

const DURABLE_PRODUCTION_OPTIONAL_FAMILIES: &[PortFamily] = &[
    PortFamily::DurableState,
    PortFamily::Entities,
    PortFamily::Secrets,
    PortFamily::Identity,
    PortFamily::Telemetry,
    PortFamily::LocalHostServices,
    PortFamily::Connectors,
    PortFamily::HostLifecycle,
];

/// Health and conformance metadata for one concrete provider in a profile.
#[non_exhaustive]
pub struct ProfileProvider {
    family: PortFamily,
    provider_id: Option<String>,
    schema_version: u32,
    persistence_capabilities: Option<PersistenceCapabilities>,
    conformance_evidence: Option<AdapterConformanceEvidence>,
    health: Arc<dyn ResourceLifecycle>,
}

struct ProfileProviderLifecycle {
    family: PortFamily,
    health: Arc<dyn ResourceLifecycle>,
}

#[async_trait]
impl ResourceLifecycle for ProfileProviderLifecycle {
    fn name(&self) -> &str {
        self.health.name()
    }

    fn quiesce(&self) {
        self.health.quiesce();
    }

    async fn health(&self) -> Result<(), CoreError> {
        self.health.health().await
    }

    fn profile_capability(&self) -> Option<&'static str> {
        Some(self.family.as_str())
    }

    fn profile_admission_capability(
        &self,
        required_ports: &RuntimePortSet,
    ) -> Option<&'static str> {
        (self.family.applies_to_every_start()
            || required_ports
                .iter()
                .any(|port| self.family.supports_runtime_port(port)))
        .then(|| self.family.as_str())
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.health.shutdown(deadline).await
    }
}

impl ProfileProvider {
    /// Declares a provider family, schema version, and lifecycle health check.
    pub fn new(
        family: PortFamily,
        schema_version: u32,
        health: Arc<dyn ResourceLifecycle>,
    ) -> Self {
        Self {
            family,
            provider_id: None,
            schema_version,
            persistence_capabilities: None,
            conformance_evidence: None,
            health,
        }
    }

    /// Associates a stable identity with this provider.
    pub fn with_provider_id(mut self, provider_id: impl Into<String>) -> Self {
        self.provider_id = Some(provider_id.into());
        self
    }

    /// Associates conformance evidence required by profiles.
    pub fn with_conformance_evidence(mut self, evidence: AdapterConformanceEvidence) -> Self {
        self.conformance_evidence = Some(evidence);
        self
    }

    /// Returns the family implemented by this provider.
    pub const fn family(&self) -> PortFamily {
        self.family
    }
}

/// Adapter bundle and provider declarations supplied to a versioned profile.
#[must_use]
#[non_exhaustive]
pub struct ProfileAdapters {
    adapters: AdapterBundle,
    providers: Vec<ProfileProvider>,
}

impl ProfileAdapters {
    /// Creates profile adapter input from a concrete adapter bundle.
    pub fn new(adapters: AdapterBundle) -> Self {
        Self {
            adapters,
            providers: Vec::new(),
        }
    }

    /// Adds a provider declaration and registers its lifecycle with the bundle.
    pub fn provider(self, mut provider: ProfileProvider) -> Self {
        if provider.family == PortFamily::ExecutionAuthority {
            provider.persistence_capabilities = self.adapters.profile_persistence_capabilities();
        }
        let Self {
            adapters,
            mut providers,
        } = self;
        let adapters = adapters.resource(Arc::new(ProfileProviderLifecycle {
            family: provider.family,
            health: Arc::clone(&provider.health),
        }));
        providers.push(provider);
        Self {
            adapters,
            providers,
        }
    }

    pub(crate) fn into_parts(self) -> (AdapterBundle, Vec<ProfileProvider>) {
        (self.adapters, self.providers)
    }

    pub(crate) fn validate(&self, profile: HostProfile) -> Result<(), ProfileError> {
        for (index, provider) in self.providers.iter().enumerate() {
            if self.providers[..index]
                .iter()
                .any(|existing| existing.family == provider.family)
            {
                return Err(ProfileError::DuplicateProvider(provider.family));
            }
        }
        for requirement in profile.requirements() {
            let Some(provider) = self
                .providers
                .iter()
                .find(|provider| provider.family == requirement.family)
            else {
                return Err(ProfileError::CapabilityMissing(requirement.family));
            };
            if provider.provider_id.as_deref() != Some(requirement.provider_id) {
                return Err(ProfileError::ProviderIdentityIncompatible {
                    family: requirement.family,
                    expected: requirement.provider_id,
                });
            }
            let Some(evidence) = provider.conformance_evidence.as_ref() else {
                return Err(ProfileError::ConformanceEvidenceMissing(requirement.family));
            };
            if !evidence.is_valid_for(provider.provider_id.as_deref()) {
                return Err(ProfileError::ConformanceEvidenceInvalid(requirement.family));
            }
            let missing_scenarios = evidence.missing_scenarios();
            if !missing_scenarios.is_empty() {
                return Err(ProfileError::ConformanceEvidenceIncomplete(
                    requirement.family,
                    missing_scenarios,
                ));
            }
            let bundle_covers_family = match requirement.family {
                PortFamily::ExecutionAuthority => {
                    self.adapters.profile_persistence_capabilities().is_some()
                }
                PortFamily::InternalQueue => self.adapters.profile_has_queue_bundle(),
                PortFamily::DistributedControl => [
                    "flow_control",
                    "cache",
                    "cache_control",
                    "circuit_breaker",
                    "engine_membership",
                ]
                .into_iter()
                .all(|kind| self.adapters.profile_has_port(kind)),
                PortFamily::Objects => ["blob_store", "artifact_store"]
                    .into_iter()
                    .all(|kind| self.adapters.profile_has_port(kind)),
                PortFamily::Catalogs => [
                    "runtime_profiles",
                    "config",
                    "schema_registry",
                    "asset_registry",
                ]
                .into_iter()
                .all(|kind| self.adapters.profile_has_port(kind)),
                PortFamily::DurableState
                | PortFamily::Entities
                | PortFamily::Secrets
                | PortFamily::Identity
                | PortFamily::Telemetry
                | PortFamily::LocalHostServices
                | PortFamily::Connectors
                | PortFamily::HostLifecycle => true,
            };
            if !bundle_covers_family {
                return Err(ProfileError::CapabilityMissing(requirement.family));
            }
            if requirement.family == PortFamily::ExecutionAuthority
                && provider.persistence_capabilities.is_none()
            {
                return Err(ProfileError::GuaranteeInsufficient {
                    family: requirement.family,
                    missing: vec!["persistence_capabilities"],
                });
            }
        }
        Ok(())
    }
}

/// Typed profile validation and preflight failures.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
#[allow(missing_docs)]
pub enum ProfileError {
    #[error("Host profile version is incompatible for {profile:?}")]
    /// The selected profile version differs from the version implemented by the SDK.
    HostProfileVersionIncompatible {
        profile: HostProfile,
        expected: u32,
        actual: u32,
    },
    #[error("selected Host profile is incompatible with the composed adapters")]
    /// The selected profile differs from the profile used to compose the adapters.
    HostProfileCompositionMismatch {
        selected: HostProfile,
        composed: Option<HostProfile>,
    },
    #[error("required profile capability is missing: {}", .0.as_str())]
    /// No provider was declared for a required port family.
    CapabilityMissing(PortFamily),
    #[error("profile provider schema version is incompatible for {}", family.as_str())]
    /// Provider schema version differs from the profile requirement.
    VersionIncompatible {
        family: PortFamily,
        expected: u32,
        actual: u32,
    },
    #[error("profile provider identity is incompatible for {}", family.as_str())]
    /// Provider identifier differs from the configured profile requirement.
    ProviderIdentityIncompatible {
        family: PortFamily,
        expected: &'static str,
    },
    #[error("profile provider guarantees are insufficient for {}", family.as_str())]
    /// Provider does not advertise every required persistence guarantee.
    GuaranteeInsufficient {
        family: PortFamily,
        missing: Vec<&'static str>,
    },
    #[error("profile provider is unhealthy: {}", .0.as_str())]
    /// Provider lifecycle health check failed.
    Unhealthy(PortFamily),
    #[error("profile provider has no adapter conformance evidence: {}", .0.as_str())]
    /// Provider did not supply adapter conformance evidence.
    ConformanceEvidenceMissing(PortFamily),
    #[error("profile provider adapter conformance evidence is invalid: {}", .0.as_str())]
    /// Provider evidence does not identify the configured provider or a valid run.
    ConformanceEvidenceInvalid(PortFamily),
    #[error("profile provider has incomplete adapter conformance evidence: {}", .0.as_str())]
    /// Provider evidence omits one or more required scenarios.
    ConformanceEvidenceIncomplete(PortFamily, Vec<AdapterConformanceScenario>),
    #[error("profile declares more than one provider for {}", .0.as_str())]
    /// Multiple providers were declared for the same family.
    DuplicateProvider(PortFamily),
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;

    use crate::adapters::engine_membership::InMemoryEngineMembership;
    use crate::host::{HostComposition, HostCompositionError, HostPort, ResourceLifecycle};
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::ports::PersistenceCapabilities;
    use flektor_contracts::ports::{
        EngineMembershipConfig, EngineMembershipPort, ExecutionStore, JobConsumer, JobQueue,
        RuntimePort, RuntimePortSet, RuntimePorts,
    };
    use flektor_host::host::{AdapterBundle, PersistenceBundle, QueueBundle};
    #[cfg(feature = "plugin-manager")]
    use flektor_host::plugin_manager::{ComponentHostProfileId, ComponentHostProfileSelection};
    use flektor_runtime::execution::SystemClock;
    use flektor_runtime::local::volatile::{VolatileExecutionStore, VolatileJobQueue};

    use super::{
        AdapterConformanceEvidence, AdapterConformanceScenario, HostProfile, HostProfileSelection,
        PortFamily, ProfileAdapters, ProfileError, ProfileProvider, ProfileProviderLifecycle,
    };
    use crate::FlektorError;

    struct TestHealth {
        healthy: bool,
    }

    struct ProfilePort(&'static str);

    struct CountingHealth {
        calls: Arc<AtomicUsize>,
    }

    impl HostPort for ProfilePort {
        fn wire_name(&self) -> &str {
            self.0
        }

        fn install(self: Arc<Self>, _ports: &mut RuntimePorts) -> Result<(), CoreError> {
            Ok(())
        }
    }

    #[async_trait]
    impl ResourceLifecycle for TestHealth {
        fn name(&self) -> &str {
            "profile-test-provider"
        }

        fn quiesce(&self) {}

        async fn health(&self) -> Result<(), CoreError> {
            if self.healthy {
                Ok(())
            } else {
                Err(CoreError::Message {
                    message: "unhealthy".into(),
                })
            }
        }
    }

    #[async_trait]
    impl ResourceLifecycle for CountingHealth {
        fn name(&self) -> &str {
            "profile-counting-provider"
        }

        fn quiesce(&self) {}

        async fn health(&self) -> Result<(), CoreError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Err(CoreError::Message {
                message: "unhealthy".into(),
            })
        }
    }

    fn provider(family: PortFamily) -> ProfileProvider {
        let provider_id = match family {
            PortFamily::ExecutionAuthority => "postgresql",
            PortFamily::InternalQueue => "kafka",
            PortFamily::DistributedControl => "redis",
            PortFamily::Objects => "s3",
            PortFamily::Catalogs => "postgresql-s3",
            _ => "test",
        };
        provider_with_id(family, provider_id)
    }

    #[test]
    fn host_profile_selection_requires_the_supported_profile_version() {
        // Arrange
        let supported = HostProfileSelection::new(HostProfile::DurableProduction);
        let unsupported = HostProfileSelection {
            id: HostProfile::DurableProduction,
            version: 2,
        };

        // Act
        let supported_result = supported.validate();
        let unsupported_result = unsupported.validate();

        // Assert
        assert_eq!(supported_result, Ok(HostProfile::DurableProduction));
        assert_eq!(
            unsupported_result,
            Err(ProfileError::HostProfileVersionIncompatible {
                profile: HostProfile::DurableProduction,
                expected: 1,
                actual: 2,
            })
        );
    }

    #[cfg(feature = "plugin-manager")]
    #[test]
    fn component_project_host_profiles_map_to_the_typed_rust_profiles() {
        // Arrange
        let selections = [
            (ComponentHostProfileId::Stateless, HostProfile::Stateless),
            (
                ComponentHostProfileId::DurableProduction,
                HostProfile::DurableProduction,
            ),
        ];

        // Act
        let mapped = selections.map(|(id, profile)| {
            let selection = ComponentHostProfileSelection { id, version: 1 };
            (HostProfileSelection::try_from(&selection), profile)
        });

        // Assert
        for (result, expected) in mapped {
            assert_eq!(result, Ok(HostProfileSelection::new(expected)));
        }
    }

    #[cfg(feature = "plugin-manager")]
    #[test]
    fn component_project_host_profile_mapping_rejects_incompatible_versions() {
        // Arrange
        let selection = ComponentHostProfileSelection {
            id: ComponentHostProfileId::DurableProduction,
            version: 2,
        };

        // Act
        let result = HostProfileSelection::try_from(&selection);

        // Assert
        assert_eq!(
            result,
            Err(ProfileError::HostProfileVersionIncompatible {
                profile: HostProfile::DurableProduction,
                expected: 1,
                actual: 2,
            })
        );
    }

    fn provider_with_id(family: PortFamily, provider_id: &str) -> ProfileProvider {
        ProfileProvider::new(family, 1, Arc::new(TestHealth { healthy: true }))
            .with_provider_id(provider_id)
            .with_conformance_evidence(conformance_evidence(provider_id))
    }

    fn conformance_evidence(provider_id: &str) -> AdapterConformanceEvidence {
        AdapterConformanceEvidence::new(
            "adapter-conformance-adapter-conformance",
            provider_id,
            "tests/adapters/adapter-conformance-/results.json",
            [
                AdapterConformanceScenario::StartupFailure,
                AdapterConformanceScenario::Cancellation,
                AdapterConformanceScenario::Deadline,
                AdapterConformanceScenario::Backpressure,
                AdapterConformanceScenario::Shutdown,
            ],
        )
    }

    fn adapter_bundle(capabilities: PersistenceCapabilities) -> AdapterBundle {
        let store = VolatileExecutionStore::new(None);
        store.set_capabilities(capabilities);
        let execution_store: Arc<dyn ExecutionStore> = store;
        let queue = VolatileJobQueue::new(8);
        let producer = Arc::clone(&queue);
        let job_queue: Arc<dyn JobQueue> = producer;
        let job_consumer: Arc<dyn JobConsumer> = queue;
        let membership =
            InMemoryEngineMembership::new(Arc::new(SystemClock), EngineMembershipConfig::default())
                .expect("engine membership");
        let membership: Arc<dyn EngineMembershipPort> = Arc::new(membership);
        AdapterBundle::new()
            .persistence(PersistenceBundle::new(execution_store))
            .queue(QueueBundle::new(job_queue, job_consumer))
            .port("engine_membership", membership)
    }

    fn durable_adapters() -> ProfileAdapters {
        durable_adapters_with_ids("s3", "postgresql-s3", true, true)
    }

    fn durable_adapters_with_ids(
        objects_provider: &str,
        catalogs_provider: &str,
        include_objects: bool,
        include_catalogs: bool,
    ) -> ProfileAdapters {
        let mut bundle = adapter_bundle(PersistenceCapabilities::durable());
        bundle = bundle
            .port("flow_control", Arc::new(ProfilePort("flow_control")))
            .port("cache", Arc::new(ProfilePort("cache")))
            .port("cache_control", Arc::new(ProfilePort("cache_control")))
            .port("circuit_breaker", Arc::new(ProfilePort("circuit_breaker")));
        if include_objects {
            bundle = bundle
                .port("blob_store", Arc::new(ProfilePort("blob_store")))
                .port("artifact_store", Arc::new(ProfilePort("artifact_store")));
        }
        if include_catalogs {
            bundle = bundle
                .port(
                    "runtime_profiles",
                    Arc::new(ProfilePort("runtime_profiles")),
                )
                .port("config", Arc::new(ProfilePort("config")))
                .port("schema_registry", Arc::new(ProfilePort("schema_registry")))
                .port("asset_registry", Arc::new(ProfilePort("asset_registry")));
        }
        ProfileAdapters::new(bundle)
            .provider(provider_with_id(
                PortFamily::ExecutionAuthority,
                "postgresql",
            ))
            .provider(provider_with_id(PortFamily::InternalQueue, "kafka"))
            .provider(provider_with_id(PortFamily::DistributedControl, "redis"))
            .provider(provider_with_id(PortFamily::Objects, objects_provider))
            .provider(provider_with_id(PortFamily::Catalogs, catalogs_provider))
    }

    #[test]
    fn incomplete_profile_fails_composition_without_filling_ports_with_memory() {
        // Arrange
        let adapters = ProfileAdapters::new(AdapterBundle::new());

        // Act
        let result = adapters.validate(HostProfile::DurableProduction);

        // Assert
        assert_eq!(
            result,
            Err(ProfileError::CapabilityMissing(
                PortFamily::ExecutionAuthority
            ))
        );
    }

    #[test]
    fn durable_profile_declares_provider_identity_guarantees_and_optional_families() {
        // Arrange
        let required = HostProfile::DurableProduction.requirements();
        let optional = HostProfile::DurableProduction.optional_families();

        // Act
        let authority = required
            .iter()
            .find(|requirement| requirement.family == PortFamily::ExecutionAuthority)
            .expect("execution authority");

        // Assert
        assert_eq!(authority.provider_id, "postgresql");
        assert_eq!(authority.schema_version, 1);
        assert_eq!(
            authority.minimum_persistence_capabilities,
            [
                "atomic_commit",
                "idempotent_commit",
                "replay",
                "leases",
                "outbox"
            ]
        );
        assert!(!optional.contains(&PortFamily::Objects));
        assert!(optional.contains(&PortFamily::Secrets));
        assert!(!optional.contains(&PortFamily::Catalogs));
        assert!(!optional.contains(&PortFamily::ExecutionAuthority));
        assert!(!optional.contains(&PortFamily::DistributedControl));
    }

    #[tokio::test]
    async fn preflight_rejects_incompatible_schema_version() {
        // Arrange
        let adapters = ProfileAdapters::new(adapter_bundle(PersistenceCapabilities::durable()))
            .provider(
                ProfileProvider::new(
                    PortFamily::ExecutionAuthority,
                    2,
                    Arc::new(TestHealth { healthy: true }),
                )
                .with_provider_id("postgresql"),
            )
            .provider(provider(PortFamily::InternalQueue));

        // Act
        let result = HostProfile::DurableProduction.preflight(&adapters).await;

        // Assert
        assert_eq!(
            result,
            Err(ProfileError::VersionIncompatible {
                family: PortFamily::ExecutionAuthority,
                expected: 1,
                actual: 2,
            })
        );
    }

    #[tokio::test]
    async fn preflight_rejects_insufficient_persistence_guarantees() {
        // Arrange
        let adapters = ProfileAdapters::new(adapter_bundle(PersistenceCapabilities {
            atomic_commit: false,
            ..PersistenceCapabilities::durable()
        }))
        .provider(provider(PortFamily::ExecutionAuthority))
        .provider(provider(PortFamily::InternalQueue));

        // Act
        let result = HostProfile::DurableProduction.preflight(&adapters).await;

        // Assert
        assert_eq!(
            result,
            Err(ProfileError::GuaranteeInsufficient {
                family: PortFamily::ExecutionAuthority,
                missing: vec!["atomic_commit"],
            })
        );
    }

    #[tokio::test]
    async fn preflight_rejects_unhealthy_provider() {
        // Arrange
        let adapters = ProfileAdapters::new(adapter_bundle(PersistenceCapabilities::durable()))
            .provider(
                ProfileProvider::new(
                    PortFamily::ExecutionAuthority,
                    1,
                    Arc::new(TestHealth { healthy: false }),
                )
                .with_provider_id("postgresql")
                .with_conformance_evidence(conformance_evidence("postgresql")),
            )
            .provider(provider(PortFamily::InternalQueue));

        // Act
        let result = HostProfile::DurableProduction.preflight(&adapters).await;

        // Assert
        assert_eq!(
            result,
            Err(ProfileError::Unhealthy(PortFamily::ExecutionAuthority))
        );
    }

    #[tokio::test]
    async fn preflight_rejects_a_provider_without_conformance_evidence() {
        // Arrange
        let adapters = ProfileAdapters::new(adapter_bundle(PersistenceCapabilities::durable()))
            .provider(
                ProfileProvider::new(
                    PortFamily::ExecutionAuthority,
                    1,
                    Arc::new(TestHealth { healthy: true }),
                )
                .with_provider_id("postgresql"),
            )
            .provider(provider(PortFamily::InternalQueue));

        // Act
        let result = HostProfile::DurableProduction.preflight(&adapters).await;

        // Assert
        assert_eq!(
            result,
            Err(ProfileError::ConformanceEvidenceMissing(
                PortFamily::ExecutionAuthority
            ))
        );
    }

    #[tokio::test]
    async fn preflight_rejects_incomplete_adapter_conformance_evidence() {
        // Arrange
        let adapters = ProfileAdapters::new(adapter_bundle(PersistenceCapabilities::durable()))
            .provider(
                ProfileProvider::new(
                    PortFamily::ExecutionAuthority,
                    1,
                    Arc::new(TestHealth { healthy: true }),
                )
                .with_provider_id("postgresql")
                .with_conformance_evidence(AdapterConformanceEvidence::new(
                    "adapter-conformance-adapter-conformance",
                    "postgresql",
                    "tests/adapters/adapter-conformance-/results.json",
                    [AdapterConformanceScenario::StartupFailure],
                )),
            )
            .provider(provider(PortFamily::InternalQueue));

        // Act
        let result = HostProfile::DurableProduction.preflight(&adapters).await;

        // Assert
        assert_eq!(
            result,
            Err(ProfileError::ConformanceEvidenceIncomplete(
                PortFamily::ExecutionAuthority,
                vec![
                    AdapterConformanceScenario::Cancellation,
                    AdapterConformanceScenario::Deadline,
                    AdapterConformanceScenario::Backpressure,
                    AdapterConformanceScenario::Shutdown,
                ],
            ))
        );
    }

    #[tokio::test]
    async fn durable_production_requires_execution_queue_control_objects_and_catalogs() {
        // Arrange
        let adapters = durable_adapters();

        // Act
        let composition = adapters.validate(HostProfile::DurableProduction);
        let result = HostProfile::DurableProduction.preflight(&adapters).await;

        // Assert
        assert_eq!(composition, Ok(()));
        assert_eq!(result, Ok(()));
    }

    #[tokio::test]
    async fn durable_preflight_requires_healthy_redis_and_stateless_skips_it() {
        // Arrange
        let mut durable = durable_adapters();
        let redis = durable
            .providers
            .iter_mut()
            .find(|provider| provider.family == PortFamily::DistributedControl)
            .expect("Redis provider");
        redis.health = Arc::new(TestHealth { healthy: false });
        let calls = Arc::new(AtomicUsize::new(0));
        let stateless_provider = ProfileProvider::new(
            PortFamily::DistributedControl,
            1,
            Arc::new(CountingHealth {
                calls: Arc::clone(&calls),
            }),
        )
        .with_provider_id("redis")
        .with_conformance_evidence(conformance_evidence("redis"));

        // Act
        let durable_result = HostProfile::DurableProduction.preflight(&durable).await;
        let stateless_result = HostProfile::Stateless
            .preflight_providers(&[stateless_provider])
            .await;

        // Assert
        assert_eq!(
            durable_result,
            Err(ProfileError::Unhealthy(PortFamily::DistributedControl))
        );
        assert_eq!(stateless_result, Ok(()));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn distributed_control_health_gates_dependent_routes_only() {
        // Arrange
        let provider = ProfileProviderLifecycle {
            family: PortFamily::DistributedControl,
            health: Arc::new(TestHealth { healthy: false }),
        };
        let mut dependent = RuntimePortSet::default();
        dependent.insert(RuntimePort::Cache);
        let mut independent = RuntimePortSet::default();
        independent.insert(RuntimePort::Timer);

        // Act
        let dependent_capability = provider.profile_admission_capability(&dependent);
        let independent_capability = provider.profile_admission_capability(&independent);

        // Assert
        assert_eq!(dependent_capability, Some("distributed_control"));
        assert_eq!(independent_capability, None);
    }

    #[test]
    fn durable_production_rejects_filesystem_object_and_catalog_providers() {
        // Arrange
        let filesystem_objects =
            durable_adapters_with_ids("filesystem", "postgresql-s3", true, true);
        let filesystem_catalogs = durable_adapters_with_ids("s3", "filesystem", true, true);

        // Act
        let objects_result = filesystem_objects.validate(HostProfile::DurableProduction);
        let catalogs_result = filesystem_catalogs.validate(HostProfile::DurableProduction);

        // Assert
        assert_eq!(
            objects_result,
            Err(ProfileError::ProviderIdentityIncompatible {
                family: PortFamily::Objects,
                expected: "s3",
            })
        );
        assert_eq!(
            catalogs_result,
            Err(ProfileError::ProviderIdentityIncompatible {
                family: PortFamily::Catalogs,
                expected: "postgresql-s3",
            })
        );
    }

    #[test]
    fn durable_host_composition_rejects_filesystem_object_providers() {
        // Arrange
        let adapters = durable_adapters_with_ids("filesystem", "postgresql-s3", true, true);

        // Act
        let result = HostComposition::profile(HostProfile::DurableProduction, adapters);

        // Assert
        assert!(matches!(
            result,
            Err(FlektorError::Composition(HostCompositionError::Profile(
                ProfileError::ProviderIdentityIncompatible {
                    family: PortFamily::Objects,
                    expected: "s3",
                }
            )))
        ));
    }

    #[test]
    fn durable_production_requires_all_object_and_catalog_ports() {
        // Arrange
        let missing_objects = durable_adapters_with_ids("s3", "postgresql-s3", false, true);
        let missing_catalogs = durable_adapters_with_ids("s3", "postgresql-s3", true, false);

        // Act
        let objects_result = missing_objects.validate(HostProfile::DurableProduction);
        let catalogs_result = missing_catalogs.validate(HostProfile::DurableProduction);

        // Assert
        assert_eq!(
            objects_result,
            Err(ProfileError::CapabilityMissing(PortFamily::Objects))
        );
        assert_eq!(
            catalogs_result,
            Err(ProfileError::CapabilityMissing(PortFamily::Catalogs))
        );
    }

    #[test]
    fn profile_rejects_a_provider_identity_from_another_backend() {
        // Arrange
        let adapters = ProfileAdapters::new(adapter_bundle(PersistenceCapabilities::durable()))
            .provider(
                ProfileProvider::new(
                    PortFamily::ExecutionAuthority,
                    1,
                    Arc::new(TestHealth { healthy: true }),
                )
                .with_provider_id("memory")
                .with_conformance_evidence(conformance_evidence("memory")),
            );

        // Act
        let result = adapters.validate(HostProfile::DurableProduction);

        // Assert
        assert_eq!(
            result,
            Err(ProfileError::ProviderIdentityIncompatible {
                family: PortFamily::ExecutionAuthority,
                expected: "postgresql",
            })
        );
    }
}

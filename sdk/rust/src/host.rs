//! Rust Host adapter composition for managed or embedded Flektor hosts.

/// Domain and Host ports that applications can implement when extending a Host.
pub mod ports {
    pub use flektor_contracts::domain::context::EntityAccess;
    pub use flektor_contracts::domain::error::CoreError;
    pub use flektor_contracts::ports::IdGenerator;
}

#[cfg(feature = "protocol")]
#[cfg_attr(not(feature = "runtime"), allow(dead_code))]
mod adapters;
#[cfg(all(feature = "audit", feature = "protocol", not(target_arch = "wasm32")))]
mod audit_query;
#[cfg(feature = "protocol")]
mod capacity;
#[cfg(feature = "protocol")]
#[cfg_attr(not(feature = "runtime"), allow(dead_code))]
mod composition;
#[cfg(feature = "protocol")]
mod config;
mod deployment_options;
#[cfg(feature = "protocol")]
mod durability;
#[cfg(feature = "protocol")]
#[path = "host/profile.rs"]
mod host_profile;
#[cfg(all(feature = "protocol", feature = "postgres"))]
mod secret_resolution;
#[cfg(feature = "protocol")]
mod sections;
#[cfg(feature = "protocol")]
mod storage_admin;
mod visibility_options;

#[cfg(feature = "runtime")]
#[cfg_attr(docsrs, doc(cfg(feature = "runtime")))]
pub use crate::client::FlektorBuilder;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use crate::host::internal::HostServerOptions as ListenerOptions;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use capacity::{
    CapacityEnforcement, CapacityFinding, CapacityFindingSeverity, CapacityProfile,
    CapacityServiceKind,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use composition::{ConnectorProviderContext, HostComposition, HostCompositionError};
#[cfg(feature = "runtime")]
pub(crate) use composition::{ConnectorProviderFactory, HostCompositionParts, StorageMode};
#[cfg(feature = "runtime")]
pub(crate) use config::PortBridgeEndpoint;
pub use config::{
    AdapterDeclaration, AdapterFailurePolicy, CacheCapacityOptions, CasRetryOptions,
    CredentialIdentity, HostAuditOptions, HostConfigEnvelope, HostConfigError, HostConfigInputs,
    HostConfigNormalizer, HostDurabilityOptions, HostExecutionOptions, HostOtlpOptions,
    HostQueueOptions, HostStorageBase, HostStorageModule, HostWorkerOptions, NativeAdminConfig,
    NormalizedHostConfig, ObservabilityOptions, OperatorBinding, OperatorVersion,
    OtlpExportProfile, OtlpSignalKind, PortBridgeProtocol, RemoteAdapterConfig,
    ScopeCredentialOptions, SecurityOptions, TelemetrySpansOptions,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use deployment_options::HostDeploymentsOptions;
pub use flektor_contracts::domain::state::RetentionPolicy;
pub use flektor_contracts::domain::workflow::LimitSet;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use flektor_contracts::ports::RequestIdentityVerifier;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use flektor_contracts::ports::ResourceLifecycle;
pub use flektor_contracts::ports::WorkerActivationPort;
pub use flektor_contracts::ports::{
    ADMIN_PERMISSION_NAMES, ADMIN_ROLE_NAMES, ADMIN_ROLE_PERMISSIONS, AdminRole,
    HOST_ADMIN_OPERATIONS, HostAdminOperationDescriptor,
};
pub use flektor_core::engine_api::{
    WorkflowArtifactRef, WorkflowCommandBatch, WorkflowExecutionContext, WorkflowExecutionFailure,
    WorkflowExecutionOutcome, WorkflowExecutor, WorkflowExtension, WorkflowOwnerKey,
    WorkflowRegistrer,
};
pub use flektor_host::CapabilityBinding;
pub use flektor_host::host::config::{AdapterRef, ConnectorBindingConfig, WorkerBindingConfig};
pub use flektor_host::host::{
    AdapterBundle, HostBuilder, HostPort, PersistenceBundle, QueueBundle,
};
#[cfg(feature = "secret-env")]
pub use flektor_host::secrets::env::{EnvSecretHandles, EnvSecretProvider, EnvironmentSource};
#[cfg(feature = "secret-file")]
pub use flektor_host::secrets::file::{
    DEFAULT_SECRET_FILE_MAX_BYTES, FileSecretProvider, MAX_CONFIGURED_SECRET_FILE_BYTES,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use host_profile::{
    AdapterConformanceEvidence, AdapterConformanceScenario, FamilyRequirement, HostProfile,
    HostProfileSelection, PortFamily, ProfileAdapters, ProfileError, ProfileProvider,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use sections::{
    HostAdapterSections, HostAuditProducerOptions, HostAuditQueryOptions, HostBusinessAuditOptions,
    HostCallerOptions, HostCoordinationComponent, HostCoordinationOptions, HostEventSourceOptions,
    HostEventSourceScope, HostGitHubEvent, HostGitHubIdentity, HostGitHubInstallation,
    HostHttpIngressLimits, HostHttpIngressOptions, HostHttpIngressProfile, HostHttpIngressRoute,
    HostHttpIngressScope, HostHttpIngressSecret, HostHttpIngressSecrets, HostIdentityOptions,
    HostJobQueueOptions, HostKafkaFlowControl, HostKafkaSaslMechanism, HostKafkaSecurity,
    HostKafkaTopology, HostObjectStorageComponent, HostObjectStorageOptions, HostS3Addressing,
    HostS3Encryption, HostS3ObjectStorageOptions, HostSecretsOptions, HostVaultAuthentication,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use storage_admin::{
    HostStorage, HostStorageBackend, HostStorageError, HostStorageMigrationReport,
    HostStorageMigrationStatus, HostStorageModuleVersion,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use visibility_options::{HostVisibilityOptions, HostVisibilityScope};

pub(crate) mod internal;

pub use flektor_contracts::telemetry::{MetricView, MetricViewIssue, MetricViews};
#[cfg(any(feature = "host", feature = "protocol"))]
pub use flektor_host::host::ObservabilityBundle;

/// Native listener and administration server support for in-process Host deployments.
///
/// These types are intended for applications that assemble a local Flektor Host. Most SDK users
/// should prefer [`crate::client::Flektor`] and the managed Host APIs.
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub mod native {
    pub use crate::host::adapters::CallerIdentity;
    pub use crate::host::internal::{
        HostAdminServerOptions, HostServer, HostServerError, HostServerOptions, StartedHostServer,
        configured_durability_adapters,
    };
    pub use flektor_host::secrets::composite::{
        CompositeSecretResolver, SecretRefreshResource, SecretScheme,
    };
}

pub(crate) mod connector_profile;
pub use connector_profile::startup_error as connector_profile_startup_error;

pub(crate) mod connector_limits;

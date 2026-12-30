//! Trust verification, consent planning, installation, and recovery for plugin packages.
//!
//! The manager accepts bytes acquired by a caller, verifies signed indexes through
//! [`PluginTrustStore`], and requires a [`VerifiedPluginIndex`] before constructing a registry
//! service. [`PluginInstaller`] validates archive paths, sizes, manifest digests, and file
//! inventory before staging and atomically activating a package. Downloading and invoking plugins
//! are outside this module's responsibility.

pub(crate) mod manager;

mod bootstrap;
mod cache;
mod installation;
mod project;
mod resolver;
mod state;
mod verification;

pub use bootstrap::{
    ComponentBootstrap, PreparedComponent, PreparedNativeComponent, PreparedWasmComponent,
};
pub use cache::{
    CachedComponentArtifact, CachedRegistryIndex, ComponentArtifactIdentity, ComponentCache,
    ComponentCacheError,
};
pub use project::{
    ComponentAdapterAuthority, ComponentAdapterDeclaration, ComponentAdapterEndpoint,
    ComponentAdapterPackage, ComponentBootstrapOptions, ComponentExecutionPolicy,
    ComponentHostProfileId, ComponentHostProfileSelection, ComponentLock, ComponentLockPackage,
    ComponentLockRuntime, ComponentPackageRequest, ComponentProject, ComponentProjectPermissions,
    ComponentRegistry, ComponentRegistrySourcePolicy, ComponentRuntime, ComponentRuntimeProfile,
    ComponentSignedMetadata, ComponentTrustKey, LockedArtifactMode,
};
pub use resolver::{
    ComponentConsentRequest, ComponentResolution, ComponentResolveError, ComponentResolver,
};
pub use state::{PackagePinIdentity, PinUsageError, PinUsageQuery, PluginPins, PluginSignature};

pub use manager::{
    COMPONENT_RUNNER_PACKAGE_ID, ComponentEnvironmentRequirements, ComponentOperatingSystem,
    ConfirmedInstall, ConsentDisclosure, ConsentDisposition, ConsentPlatform,
    ExternalServiceRequirement, InstallPlan, InstallRequest, InstalledPlugin,
    NativePluginPackageInput, NormalizedPluginPermissions, OperatorDescriptor, PackageSelector,
    PluginAdapterServiceDescriptor, PluginArtifact, PluginArtifactLane, PluginArtifactMode,
    PluginConsent, PluginConsentKey, PluginConsentStore, PluginDependency, PluginError,
    PluginIndex, PluginIndexEntry, PluginInstallAdmission, PluginInstallPlatformTier,
    PluginInstallRecovery, PluginInstaller, PluginPackageManifest, PluginPackageMetadata,
    PluginPackageType, PluginPermissions, PluginPin, PluginProvenance, PluginRegistryService,
    PluginState, PluginTransition, PluginTransitionLedger, PluginTransitionState, PluginTrustStore,
    PluginVersionRef, RegistryMode, RootStatus, TrustRoot, VerifiedInstalledPlugin,
    VerifiedPluginIndex, WasmPluginPackageInput,
};

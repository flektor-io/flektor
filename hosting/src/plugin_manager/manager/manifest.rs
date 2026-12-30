//! Package manifests, normalized permissions, and manager value objects.

use crate::plugin_manager::manager::{PluginArtifactLane, PluginError, PluginIndexEntry};
use chrono::{DateTime, Utc};
use flektor_plugin_sdk::{ComponentExecutionPolicy, OperatorDescriptor};
use semver::{Version, VersionReq};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::env::var;
use std::fs;
use std::io::Cursor;
use std::path::{Component, Path, PathBuf};
use tar::{Builder as TarBuilder, Header as TarHeader};
use zstd::stream::encode_all as ZstdEncodeAll;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginPermissions {
    pub network: Vec<String>,
    pub filesystem_read: Vec<String>,
    pub filesystem_write: Vec<String>,
    pub environment: Vec<String>,
    pub subprocess: bool,
    pub secrets: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NormalizedPluginPermissions {
    pub network: Vec<String>,
    pub filesystem_read: Vec<String>,
    pub filesystem_write: Vec<String>,
    pub environment: Vec<String>,
    pub subprocess: bool,
    pub secrets: Vec<String>,
}

impl PluginPermissions {
    pub fn normalized(&self) -> Result<NormalizedPluginPermissions, PluginError> {
        Ok(NormalizedPluginPermissions {
            network: normalize_permission_list("network", &self.network)?,
            filesystem_read: normalize_permission_list("filesystem_read", &self.filesystem_read)?,
            filesystem_write: normalize_permission_list(
                "filesystem_write",
                &self.filesystem_write,
            )?,
            environment: normalize_environment_permissions(&self.environment)?,
            subprocess: self.subprocess,
            secrets: normalize_permission_list("secrets", &self.secrets)?,
        })
    }

    pub fn normalized_hash(&self) -> Result<String, PluginError> {
        let bytes = serde_json::to_vec(&self.normalized()?)?;
        Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
    }
}

impl NormalizedPluginPermissions {
    /// Returns the permissions of this set that `granted` does not have.
    pub(crate) fn missing_from(&self, granted: &Self) -> Option<PluginPermissions> {
        let absent = |required: &[String], granted: &[String]| {
            required
                .iter()
                .filter(|value| !granted.contains(value))
                .cloned()
                .collect::<Vec<_>>()
        };
        let missing = PluginPermissions {
            network: absent(&self.network, &granted.network),
            filesystem_read: absent(&self.filesystem_read, &granted.filesystem_read),
            filesystem_write: absent(&self.filesystem_write, &granted.filesystem_write),
            environment: absent(&self.environment, &granted.environment),
            subprocess: self.subprocess && !granted.subprocess,
            secrets: absent(&self.secrets, &granted.secrets),
        };
        let complete = !missing.subprocess
            && [
                &missing.network,
                &missing.filesystem_read,
                &missing.filesystem_write,
                &missing.environment,
                &missing.secrets,
            ]
            .into_iter()
            .all(Vec::is_empty);
        (!complete).then_some(missing)
    }
}

fn normalize_permission_list(field: &str, values: &[String]) -> Result<Vec<String>, PluginError> {
    let mut normalized = BTreeSet::new();
    for value in values {
        let value = value.trim();
        if value.is_empty() {
            return Err(PluginError::Invalid(format!(
                "{field} permissions cannot contain empty values"
            )));
        }
        normalized.insert(value.to_owned());
    }
    Ok(normalized.into_iter().collect())
}

fn normalize_environment_permissions(values: &[String]) -> Result<Vec<String>, PluginError> {
    let normalized = normalize_permission_list("environment", values)?;
    if normalized.iter().any(|value| value == "*") {
        return Err(PluginError::Invalid(
            "environment permissions require an explicit allowlist".into(),
        ));
    }
    Ok(normalized)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginConsentKey {
    pub package_id: String,
    pub package_major: u64,
    pub normalized_permissions_sha256: String,
}

impl PluginConsentKey {
    pub fn for_index(entry: &PluginIndexEntry) -> Result<Self, PluginError> {
        Self::new(
            entry.package_id.clone(),
            package_major(&entry.version)?,
            entry.permissions_hash.clone(),
        )
    }

    pub fn for_manifest(manifest: &PluginPackageManifest) -> Result<Self, PluginError> {
        Self::new(
            manifest.package_id.clone(),
            package_major(&manifest.version)?,
            manifest.permissions_hash()?,
        )
    }

    pub fn new(
        package_id: impl Into<String>,
        package_major: u64,
        normalized_permissions_sha256: impl Into<String>,
    ) -> Result<Self, PluginError> {
        let package_id = package_id.into();
        let normalized_permissions_sha256 = normalized_permissions_sha256.into();
        validate_path_component(&package_id, "package_id")?;
        validate_sha256_digest(&normalized_permissions_sha256, "permissions hash")?;
        Ok(Self {
            package_id,
            package_major,
            normalized_permissions_sha256,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginConsent {
    pub key: PluginConsentKey,
    #[serde(default = "PluginConsent::local_registry")]
    pub registry: String,
    pub approved_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disclosure: Option<ConsentDisclosure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub component_grants_sha256: Option<String>,
    #[serde(default = "PluginConsent::unknown_actor")]
    pub actor: String,
    #[serde(default = "ConsentPlatform::current")]
    pub platform: ConsentPlatform,
}

impl PluginConsent {
    fn local_registry() -> String {
        "local_unverified".into()
    }

    fn unknown_actor() -> String {
        "unknown".into()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "Local plugin-manager audit records name the operating-system user that ran the command."
    )]
    fn local_actor() -> String {
        var("USER")
            .or_else(|_| var("USERNAME"))
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(Self::unknown_actor)
    }

    pub fn approved(key: PluginConsentKey) -> Self {
        Self::approved_with_disclosure(key, None, Self::local_registry())
    }

    /// Creates consent scoped to the registry that supplied the package.
    pub fn approved_for_registry(
        key: PluginConsentKey,
        registry: impl Into<String>,
    ) -> Result<Self, PluginError> {
        let registry = registry.into();
        if registry.trim().is_empty() {
            return Err(PluginError::Invalid("consent registry is required".into()));
        }
        Ok(Self::approved_with_disclosure(key, None, registry))
    }

    /// Approves the grants of one component for the target that will run it.
    ///
    /// The approval records the isolation disclosure of this machine when `target_triple` runs on
    /// it. The installer requires that disclosure before it activates a native package.
    pub fn approved_for_component(
        key: PluginConsentKey,
        registry: impl Into<String>,
        component_grants_sha256: impl Into<String>,
        target_triple: &str,
    ) -> Result<Self, PluginError> {
        let component_grants_sha256 = component_grants_sha256.into();
        validate_sha256_digest(&component_grants_sha256, "component grants hash")?;
        let mut consent = Self::approved_for_registry(key, registry)?;
        consent.component_grants_sha256 = Some(component_grants_sha256);
        consent.disclosure = ConsentDisclosure::for_this_host(target_triple);
        Ok(consent)
    }

    /// Narrows an approval of the whole project to the permissions of one of its packages.
    pub(crate) fn narrowed_to(self, key: PluginConsentKey) -> Self {
        Self { key, ..self }
    }

    #[deprecated(
        since = "0.1.1",
        note = "it omits the isolation disclosure that macOS and Windows require; use `approved_for_component`"
    )]
    pub fn approved_for_component_grants(
        key: PluginConsentKey,
        registry: impl Into<String>,
        component_grants_sha256: impl Into<String>,
    ) -> Result<Self, PluginError> {
        let component_grants_sha256 = component_grants_sha256.into();
        validate_sha256_digest(&component_grants_sha256, "component grants hash")?;
        let mut consent = Self::approved_for_registry(key, registry)?;
        consent.component_grants_sha256 = Some(component_grants_sha256);
        Ok(consent)
    }

    pub fn approved_for_install(
        key: PluginConsentKey,
        registry: impl Into<String>,
        disclosure: Option<ConsentDisclosure>,
        actor: impl Into<String>,
        platform: ConsentPlatform,
    ) -> Result<Self, PluginError> {
        let registry = registry.into();
        let actor = actor.into();
        if registry.trim().is_empty() || actor.trim().is_empty() {
            return Err(PluginError::Invalid(
                "consent registry and actor are required".into(),
            ));
        }
        Ok(Self {
            key,
            registry,
            approved_at: Utc::now(),
            disclosure,
            component_grants_sha256: None,
            actor,
            platform,
        })
    }

    pub fn approved_for_current_install(
        key: PluginConsentKey,
        registry: impl Into<String>,
        disclosure: Option<ConsentDisclosure>,
    ) -> Result<Self, PluginError> {
        Self::approved_for_install(
            key,
            registry,
            disclosure,
            Self::local_actor(),
            ConsentPlatform::current(),
        )
    }

    pub(crate) fn approved_with_disclosure(
        key: PluginConsentKey,
        disclosure: Option<ConsentDisclosure>,
        registry: impl Into<String>,
    ) -> Self {
        Self {
            key,
            registry: registry.into(),
            approved_at: Utc::now(),
            disclosure,
            component_grants_sha256: None,
            actor: Self::local_actor(),
            platform: ConsentPlatform::current(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsentPlatform {
    Linux,
    Macos,
    Windows,
    Other,
}

impl ConsentPlatform {
    #[must_use]
    pub const fn current() -> Self {
        #[cfg(target_os = "linux")]
        {
            Self::Linux
        }
        #[cfg(target_os = "macos")]
        {
            Self::Macos
        }
        #[cfg(target_os = "windows")]
        {
            Self::Windows
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            Self::Other
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ConsentDisclosure {
    NoResourceAndFilesystemIsolation { platform: ConsentPlatform },
}

impl ConsentDisclosure {
    pub fn for_target(target_triple: &str) -> Option<Self> {
        if target_triple.starts_with("wasm") || target_triple.contains("linux") {
            return None;
        }
        let platform = if target_triple.contains("apple-darwin") {
            ConsentPlatform::Macos
        } else if target_triple.contains("windows") {
            ConsentPlatform::Windows
        } else {
            ConsentPlatform::Other
        };
        Some(Self::NoResourceAndFilesystemIsolation { platform })
    }

    /// The disclosure of a target that this machine can run, or none for the target of another
    /// platform. That machine records its own approval.
    #[must_use]
    pub fn for_this_host(target_triple: &str) -> Option<Self> {
        Self::for_target(target_triple).filter(|disclosure| {
            let Self::NoResourceAndFilesystemIsolation { platform } = disclosure;
            *platform == ConsentPlatform::current()
        })
    }

    pub const fn statement(self) -> &'static str {
        match self {
            Self::NoResourceAndFilesystemIsolation {
                platform: ConsentPlatform::Macos,
            } => {
                "This macOS host provides no resource or filesystem isolation for native sidecars."
            }
            Self::NoResourceAndFilesystemIsolation {
                platform: ConsentPlatform::Windows,
            } => {
                "This Windows host provides no resource or filesystem isolation for native sidecars."
            }
            Self::NoResourceAndFilesystemIsolation {
                platform: ConsentPlatform::Linux,
            } => "This Linux host provides resource and filesystem isolation for native sidecars.",
            Self::NoResourceAndFilesystemIsolation {
                platform: ConsentPlatform::Other,
            } => "This host provides no resource or filesystem isolation for native sidecars.",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginVersionRef {
    pub package_id: String,
    pub version: String,
    pub target_triple: String,
}

impl PluginVersionRef {
    pub fn new(
        package_id: impl Into<String>,
        version: impl Into<String>,
        target_triple: impl Into<String>,
    ) -> Result<Self, PluginError> {
        let package_id = package_id.into();
        let version = version.into();
        let target_triple = target_triple.into();
        validate_path_component(&package_id, "package_id")?;
        validate_path_component(&target_triple, "target_triple")?;
        Version::parse(&version).map_err(|_error| {
            PluginError::Invalid(format!(
                "package version is not semantic: {error}",
                error = "<redacted>"
            ))
        })?;
        Ok(Self {
            package_id,
            version,
            target_triple,
        })
    }

    pub fn package_major(&self) -> Result<u64, PluginError> {
        package_major(&self.version)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginState {
    Installed,
    Verified,
    Prepared,
    Starting,
    Described,
    Healthy,
    Active,
    Draining,
    Retired,
    Failed,
    Quarantined,
    Rejected,
}

impl PluginState {
    pub const fn as_storage(self) -> &'static str {
        match self {
            Self::Installed => "installed",
            Self::Verified => "verified",
            Self::Prepared => "prepared",
            Self::Starting => "starting",
            Self::Described => "described",
            Self::Healthy => "healthy",
            Self::Active => "active",
            Self::Draining => "draining",
            Self::Retired => "retired",
            Self::Failed => "failed",
            Self::Quarantined => "quarantined",
            Self::Rejected => "rejected",
        }
    }

    pub fn from_storage(value: &str) -> Result<Self, PluginError> {
        match value {
            "installed" => Ok(Self::Installed),
            "verified" | "healthy" => Ok(Self::Verified),
            "prepared" => Ok(Self::Prepared),
            "starting" => Ok(Self::Starting),
            "described" => Ok(Self::Described),
            "active" => Ok(Self::Active),
            "draining" => Ok(Self::Draining),
            "retired" => Ok(Self::Retired),
            "failed" | "unhealthy" => Ok(Self::Failed),
            "quarantined" => Ok(Self::Quarantined),
            "rejected" => Ok(Self::Rejected),
            _ => Err(PluginError::Invalid(format!(
                "unknown plugin state in local registry: {value}",
                value = "<redacted>"
            ))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstalledPlugin {
    #[serde(flatten)]
    pub package: PluginVersionRef,
    pub state: PluginState,
    pub active: bool,

    #[serde(default)]
    pub pinned: bool,
    pub installed_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct VerifiedInstalledPlugin {
    pub(super) package: PluginVersionRef,
    pub(super) manifest: PluginPackageManifest,
    pub(super) artifact_digest: String,
    pub(super) executable_digest: String,
    pub(super) descriptor_digest: String,
    pub(super) permissions_hash: String,
    pub(super) registry_id: String,
    pub(super) source_revision: String,
}

impl VerifiedInstalledPlugin {
    #[must_use]
    pub fn package(&self) -> &PluginVersionRef {
        &self.package
    }

    #[must_use]
    pub fn manifest(&self) -> &PluginPackageManifest {
        &self.manifest
    }

    #[must_use]
    pub fn artifact_digest(&self) -> &str {
        &self.artifact_digest
    }

    #[must_use]
    pub fn executable_digest(&self) -> &str {
        &self.executable_digest
    }

    #[must_use]
    pub fn descriptor_digest(&self) -> &str {
        &self.descriptor_digest
    }

    #[must_use]
    pub fn permissions_hash(&self) -> &str {
        &self.permissions_hash
    }

    #[must_use]
    pub fn registry_id(&self) -> &str {
        &self.registry_id
    }

    #[must_use]
    pub fn source_revision(&self) -> &str {
        &self.source_revision
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginPin {
    #[serde(flatten)]
    pub package: PluginVersionRef,
    pub owner: String,
}

impl PluginPin {
    pub fn new(package: PluginVersionRef, owner: impl Into<String>) -> Result<Self, PluginError> {
        let owner = owner.into();
        if owner.trim().is_empty() {
            return Err(PluginError::Invalid("plugin pin owner is required".into()));
        }
        Ok(Self { package, owner })
    }
}

pub(super) fn package_major(version: &str) -> Result<u64, PluginError> {
    let version = version.strip_prefix('v').unwrap_or(version);
    let core = version
        .split(['-', '+'])
        .next()
        .ok_or_else(|| PluginError::Invalid("package version is required".into()))?;
    let mut components = core.split('.');
    let Some(major) = components.next() else {
        return Err(PluginError::Invalid("package version is required".into()));
    };
    let Some(minor) = components.next() else {
        return Err(PluginError::Invalid(
            "package version must use semantic versioning".into(),
        ));
    };
    let Some(patch) = components.next() else {
        return Err(PluginError::Invalid(
            "package version must use semantic versioning".into(),
        ));
    };
    if components.next().is_some()
        || [major, minor, patch].iter().any(|component| {
            component.is_empty() || !component.bytes().all(|byte| byte.is_ascii_digit())
        })
    {
        return Err(PluginError::Invalid(
            "package version must use semantic versioning".into(),
        ));
    }
    major.parse::<u64>().map_err(|_| {
        PluginError::Invalid(
            "package version major component is outside the supported range".into(),
        )
    })
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginProvenance {
    pub source_revision: String,
    pub repository: String,
    pub builder: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ComponentOperatingSystem {
    Linux,
    Macos,
    Windows,
    Other,
}

impl ComponentOperatingSystem {
    #[must_use]
    pub const fn current() -> Self {
        #[cfg(target_os = "linux")]
        {
            Self::Linux
        }
        #[cfg(target_os = "macos")]
        {
            Self::Macos
        }
        #[cfg(target_os = "windows")]
        {
            Self::Windows
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            Self::Other
        }
    }

    fn for_target_triple(target_triple: &str) -> Self {
        if target_triple.contains("linux") {
            Self::Linux
        } else if target_triple.contains("apple-darwin") {
            Self::Macos
        } else if target_triple.contains("windows") {
            Self::Windows
        } else {
            Self::Other
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalServiceRequirement {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum_version: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComponentEnvironmentRequirements {
    #[serde(default)]
    pub services: Vec<ExternalServiceRequirement>,
    #[serde(default)]
    pub supported_operating_systems: BTreeSet<ComponentOperatingSystem>,
}

impl ComponentEnvironmentRequirements {
    #[must_use]
    pub fn for_native_target(target_triple: &str) -> Self {
        Self {
            services: Vec::new(),
            supported_operating_systems: BTreeSet::from([
                ComponentOperatingSystem::for_target_triple(target_triple),
            ]),
        }
    }

    #[must_use]
    pub fn portable() -> Self {
        Self {
            services: Vec::new(),
            supported_operating_systems: BTreeSet::from([
                ComponentOperatingSystem::Linux,
                ComponentOperatingSystem::Macos,
                ComponentOperatingSystem::Windows,
                ComponentOperatingSystem::Other,
            ]),
        }
    }

    #[must_use]
    pub fn supports(&self, operating_system: ComponentOperatingSystem) -> bool {
        self.supported_operating_systems.is_empty()
            || self.supported_operating_systems.contains(&operating_system)
    }

    fn is_unrestricted(&self) -> bool {
        self.services.is_empty() && self.supported_operating_systems.is_empty()
    }

    pub fn validate(&self) -> Result<(), PluginError> {
        let mut services = BTreeSet::new();
        for service in &self.services {
            if service.name.is_empty()
                || !service.name.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'-' | b'.' | b'_')
                })
                || !services.insert(&service.name)
                || service.minimum_version.as_ref().is_none_or(|version| {
                    version.trim().is_empty()
                        || version.len() > 64
                        || version.bytes().any(|byte| byte.is_ascii_control())
                })
            {
                return Err(PluginError::Invalid(
                    "component environment requirements are invalid".into(),
                ));
            }
        }
        Ok(())
    }
}

impl PluginProvenance {
    pub fn new(
        source_revision: impl Into<String>,
        repository: impl Into<String>,
        builder: impl Into<String>,
    ) -> Result<Self, PluginError> {
        let provenance = Self {
            source_revision: source_revision.into(),
            repository: repository.into(),
            builder: builder.into(),
        };
        provenance.validate()?;
        Ok(provenance)
    }

    pub(crate) fn validate(&self) -> Result<(), PluginError> {
        if self.source_revision.trim().is_empty()
            || self.repository.trim().is_empty()
            || self.builder.trim().is_empty()
        {
            return Err(PluginError::Invalid(
                "package provenance requires source revision, repository, and builder".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginPackageManifest {
    pub schema: String,
    pub package_id: String,
    pub version: String,
    pub target_triple: String,

    pub lane: PluginArtifactLane,
    pub execution_profile: ComponentExecutionPolicy,
    pub executable: String,
    pub engine_compatibility: String,
    pub protocol_compatibility: String,
    pub permissions: PluginPermissions,
    pub capabilities: BTreeSet<String>,
    pub operators: Vec<OperatorDescriptor>,
    pub files: BTreeMap<String, String>,
    pub provenance: PluginProvenance,
    #[serde(
        default,
        skip_serializing_if = "ComponentEnvironmentRequirements::is_unrestricted"
    )]
    pub environment_requirements: ComponentEnvironmentRequirements,
}

pub struct NativePluginPackageInput {
    pub package_id: String,
    pub version: String,
    pub target_triple: String,
    pub executable: String,
    pub executable_path: PathBuf,
    pub execution_profile: ComponentExecutionPolicy,
    pub engine_compatibility: String,
    pub protocol_compatibility: String,
    pub permissions: PluginPermissions,
    pub capabilities: BTreeSet<String>,
    pub operators: Vec<OperatorDescriptor>,
    pub provenance: PluginProvenance,
}

pub struct WasmPluginPackageInput {
    pub package_id: String,
    pub version: String,
    pub component: String,
    pub component_path: PathBuf,
    pub execution_profile: ComponentExecutionPolicy,
    pub engine_compatibility: String,
    pub protocol_compatibility: String,
    pub permissions: PluginPermissions,
    pub capabilities: BTreeSet<String>,
    pub operators: Vec<OperatorDescriptor>,
    pub provenance: PluginProvenance,
}

impl PluginPackageManifest {
    pub fn native_from_executable(
        input: NativePluginPackageInput,
    ) -> Result<(Self, BTreeMap<String, Vec<u8>>), PluginError> {
        let environment_requirements =
            ComponentEnvironmentRequirements::for_native_target(&input.target_triple);
        let NativePluginPackageInput {
            package_id,
            version,
            target_triple,
            executable,
            executable_path,
            execution_profile,
            engine_compatibility,
            protocol_compatibility,
            permissions,
            capabilities,
            operators,
            provenance,
        } = input;
        validate_relative_path(&executable)?;
        let bytes = fs::read(executable_path)?;
        if bytes.is_empty() {
            return Err(PluginError::Invalid(
                "plugin executable must not be empty".into(),
            ));
        }
        let files = BTreeMap::from([(executable.clone(), bytes)]);
        let manifest = Self {
            schema: "flektor.plugin-package/v1".into(),
            package_id,
            version,
            target_triple,
            lane: PluginArtifactLane::Native,
            execution_profile,
            executable,
            engine_compatibility,
            protocol_compatibility,
            permissions,
            capabilities,
            operators,
            files: files
                .iter()
                .map(|(path, bytes)| {
                    (
                        path.clone(),
                        format!("sha256:{}", hex::encode(Sha256::digest(bytes))),
                    )
                })
                .collect(),
            provenance,
            environment_requirements,
        };
        manifest.validate()?;
        Ok((manifest, files))
    }

    pub fn wasm_from_component(
        input: WasmPluginPackageInput,
    ) -> Result<(Self, BTreeMap<String, Vec<u8>>), PluginError> {
        let WasmPluginPackageInput {
            package_id,
            version,
            component,
            component_path,
            execution_profile,
            engine_compatibility,
            protocol_compatibility,
            permissions,
            capabilities,
            operators,
            provenance,
        } = input;
        validate_relative_path(&component)?;
        let bytes = fs::read(component_path)?;
        if bytes.is_empty() {
            return Err(PluginError::Invalid(
                "WASM component must not be empty".into(),
            ));
        }
        let files = BTreeMap::from([(component.clone(), bytes)]);
        let manifest = Self {
            schema: "flektor.plugin-package/v1".into(),
            package_id,
            version,
            target_triple: String::new(),
            lane: PluginArtifactLane::Wasm,
            execution_profile,
            executable: component,
            engine_compatibility,
            protocol_compatibility,
            permissions,
            capabilities,
            operators,
            files: files
                .iter()
                .map(|(path, bytes)| {
                    (
                        path.clone(),
                        format!("sha256:{}", hex::encode(Sha256::digest(bytes))),
                    )
                })
                .collect(),
            provenance,
            environment_requirements: ComponentEnvironmentRequirements::portable(),
        };
        manifest.validate()?;
        Ok((manifest, files))
    }

    /// Encodes the package archive that [`super::PluginInstaller`] reads.
    ///
    /// Equal inputs produce equal bytes: entries are sorted and carry no time or owner.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Invalid`] when the manifest is invalid or does not describe `files`.
    pub fn encode_tar_zst(
        &self,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<Vec<u8>, PluginError> {
        self.validate()?;
        let described = files.len() == self.files.len()
            && files.iter().all(|(path, bytes)| {
                self.files.get(path).is_some_and(|digest| {
                    *digest == format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
                })
            });
        if !described {
            return Err(PluginError::Invalid(
                "package files do not match the manifest".into(),
            ));
        }
        let mut archive = TarBuilder::new(Vec::new());
        append_archive_file(
            &mut archive,
            "manifest.json",
            &serde_json::to_vec(self)?,
            0o644,
        )?;
        for (path, bytes) in files {
            let mode = if *path == self.executable {
                0o755
            } else {
                0o644
            };
            append_archive_file(&mut archive, path, bytes, mode)?;
        }
        Ok(ZstdEncodeAll(Cursor::new(archive.into_inner()?), 0)?)
    }

    pub fn permissions_hash(&self) -> Result<String, PluginError> {
        self.permissions.normalized_hash()
    }

    pub fn validate(&self) -> Result<(), PluginError> {
        self.validate_manifest_header()?;
        self.environment_requirements.validate()?;
        let mut operators = BTreeSet::new();
        for operator in &self.operators {
            validate_manifest_operator(self, operator, &mut operators)?;
        }
        if self.lane == PluginArtifactLane::Native && self.target_triple.is_empty() {
            return Err(PluginError::Invalid(
                "native packages require target_triple".into(),
            ));
        }
        if self.lane == PluginArtifactLane::Native
            && !self
                .environment_requirements
                .supports(ComponentOperatingSystem::for_target_triple(
                    &self.target_triple,
                ))
        {
            return Err(PluginError::Invalid(
                "component operating-system requirements exclude its native target".into(),
            ));
        }
        if self.lane == PluginArtifactLane::Wasm
            && self.execution_profile != ComponentExecutionPolicy::Isolated
        {
            return Err(PluginError::Invalid(
                "Wasm packages require the isolated execution profile".into(),
            ));
        }
        if self
            .capabilities
            .iter()
            .any(|capability| capability.trim().is_empty())
        {
            return Err(PluginError::Invalid(
                "package capabilities must not contain empty values".into(),
            ));
        }
        Ok(())
    }

    fn validate_manifest_header(&self) -> Result<(), PluginError> {
        if self.schema != "flektor.plugin-package/v1" {
            return Err(PluginError::Invalid("unsupported package schema".into()));
        }
        if self.package_id.trim().is_empty() || self.version.trim().is_empty() {
            return Err(PluginError::Invalid(
                "package_id and version are required".into(),
            ));
        }
        validate_path_component(&self.package_id, "package_id")?;
        validate_path_component(&self.version, "version")?;
        Version::parse(&self.version).map_err(|_error| {
            PluginError::Invalid(format!(
                "package version is not semantic: {error}",
                error = "<redacted>"
            ))
        })?;
        VersionReq::parse(&self.engine_compatibility).map_err(|_error| {
            PluginError::Invalid(format!(
                "engine compatibility is invalid: {error}",
                error = "<redacted>"
            ))
        })?;
        VersionReq::parse(&self.protocol_compatibility).map_err(|_error| {
            PluginError::Invalid(format!(
                "protocol compatibility is invalid: {error}",
                error = "<redacted>"
            ))
        })?;
        if !(self.lane == PluginArtifactLane::Wasm && self.target_triple.is_empty()) {
            validate_path_component(&self.target_triple, "target_triple")?;
        }
        validate_relative_path(&self.executable)?;
        if self.executable == "manifest.json" {
            return Err(PluginError::Invalid(
                "the executable cannot replace manifest.json".into(),
            ));
        }
        if !self.files.contains_key(&self.executable) {
            return Err(PluginError::Invalid(
                "manifest executable is absent from the file table".into(),
            ));
        }
        if self
            .files
            .keys()
            .any(|path| validate_relative_path(path).is_err())
        {
            return Err(PluginError::Invalid(
                "manifest contains an unsafe path".into(),
            ));
        }
        if self.files.contains_key("manifest.json") {
            return Err(PluginError::Invalid(
                "manifest file must be generated by the installer".into(),
            ));
        }
        self.provenance.validate()?;
        Ok(())
    }
}

fn append_archive_file(
    archive: &mut TarBuilder<Vec<u8>>,
    path: &str,
    bytes: &[u8],
    mode: u32,
) -> Result<(), PluginError> {
    let mut header = TarHeader::new_gnu();
    header.set_size(bytes.len() as u64);
    header.set_mode(mode);
    header.set_mtime(0);
    header.set_uid(0);
    header.set_gid(0);
    archive.append_data(&mut header, path, bytes)?;
    Ok(())
}

fn validate_manifest_operator<'a>(
    manifest: &PluginPackageManifest,
    operator: &'a OperatorDescriptor,
    operators: &mut BTreeSet<&'a str>,
) -> Result<(), PluginError> {
    if !is_namespaced_operator_id(&operator.kind) {
        return Err(PluginError::Invalid(format!(
            "operator id `{}` must use an uppercase namespace and operator segment",
            operator.kind
        )));
    }
    validate_identity_separation(&manifest.package_id, operator)?;
    if operator.schema_version <= 0 || !operators.insert(&operator.kind) {
        return Err(PluginError::Invalid(
            "manifest contains duplicate or invalid operator descriptors".into(),
        ));
    }
    if operator
        .required_ports
        .iter()
        .any(|port| port.trim().is_empty())
    {
        return Err(PluginError::Invalid(
            "manifest required ports cannot contain empty values".into(),
        ));
    }
    Ok(())
}

fn validate_identity_separation(
    package_id: &str,
    operator: &OperatorDescriptor,
) -> Result<(), PluginError> {
    if operator.kind.eq_ignore_ascii_case(package_id) {
        return Err(PluginError::Invalid(
            "package_id must not equal operator kind".into(),
        ));
    }
    if let Some((namespace, _)) = operator.kind.split_once(':')
        && namespace.eq_ignore_ascii_case(package_id)
    {
        return Err(PluginError::Invalid(
            "package_id must not equal operator namespace".into(),
        ));
    }
    Ok(())
}

fn is_namespaced_operator_id(value: &str) -> bool {
    let Some((namespace, operator)) = value.trim().split_once(':') else {
        return false;
    };
    !operator.is_empty()
        && namespace.split('.').count() >= 2
        && namespace.split('.').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        })
        && operator
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

pub(super) fn validate_path_component(value: &str, field: &str) -> Result<(), PluginError> {
    if value.is_empty() || value.contains(['/', '\\']) || value == "." || value == ".." {
        return Err(PluginError::Invalid(format!(
            "{field} must be a single safe path component"
        )));
    }
    let mut components = Path::new(value).components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        return Err(PluginError::Invalid(format!(
            "{field} must be a single safe path component"
        )));
    }
    Ok(())
}

pub(super) fn validate_relative_path(value: &str) -> Result<(), PluginError> {
    let path = Path::new(value);
    if value.is_empty()
        || path.is_absolute()
        || value.contains('\\')
        || value
            .split('/')
            .any(|component| component.is_empty() || component == ".")
    {
        return Err(PluginError::Invalid(format!(
            "unsafe package path: {value}",
            value = "<redacted>"
        )));
    }
    if path.components().any(|component| {
        matches!(
            component,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        )
    }) || value
        .split('/')
        .any(|component| !PackagePathComponent::new(component).is_portable())
    {
        return Err(PluginError::Invalid(format!(
            "unsafe package path: {value}",
            value = "<redacted>"
        )));
    }
    Ok(())
}

/// One segment of a package path that every supported platform stores under its own name.
///
/// Packages are unpacked on Linux, macOS, and Windows, so a segment is accepted only when no
/// platform reinterprets it: drive prefixes and NTFS stream separators (`:`), trailing dots or
/// spaces that Windows strips, and the Windows device names (`CON`, `PRN`, `AUX`, `NUL`,
/// `COM1`-`COM9`, `LPT1`-`LPT9`, with or without an extension).
struct PackagePathComponent<'a>(&'a str);

impl<'a> PackagePathComponent<'a> {
    const DEVICE_NAMES: [&'static str; 4] = ["CON", "PRN", "AUX", "NUL"];

    fn new(value: &'a str) -> Self {
        Self(value)
    }

    fn is_portable(&self) -> bool {
        !self.0.contains(':') && !self.0.ends_with(['.', ' ']) && !self.is_windows_device()
    }

    fn is_windows_device(&self) -> bool {
        let stem = self
            .0
            .split('.')
            .next()
            .unwrap_or_default()
            .trim_end_matches(' ');
        Self::DEVICE_NAMES
            .iter()
            .any(|device| stem.eq_ignore_ascii_case(device))
            || Self::is_numbered_device(stem.as_bytes())
    }

    fn is_numbered_device(stem: &[u8]) -> bool {
        matches!(stem, [a, b, c, b'1'..=b'9']
            if [*b"COM", *b"LPT"]
                .iter()
                .any(|prefix| [*a, *b, *c].eq_ignore_ascii_case(prefix)))
    }
}

pub(super) fn validate_sha256_digest(value: &str, field: &str) -> Result<(), PluginError> {
    let Some(hex) = value.strip_prefix("sha256:") else {
        return Err(PluginError::Invalid(format!(
            "{field} must use a sha256: digest"
        )));
    };
    if hex.len() != 64 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(PluginError::Invalid(format!(
            "{field} is not a SHA-256 digest"
        )));
    }
    Ok(())
}

use std::collections::{BTreeMap, BTreeSet};
use std::env::consts::ARCH as EnvConstsARCH;
use std::env::consts::OS as EnvConstsOS;
use std::env::var_os;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Instant;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use flektor_plugin_sdk::{OperatorDescriptor, VerifiedPluginInstall};
use semver::{Version, VersionReq};
use serde::Serialize;

use super::cache::{ComponentCache, ComponentCacheError};
use super::manager::{
    COMPONENT_RUNNER_PACKAGE_ID, PluginArtifact, PluginArtifactLane, PluginArtifactMode,
    PluginConsentKey, PluginConsentStore, PluginDependency, PluginError, PluginIndexEntry,
    PluginInstaller, PluginPackageManifest, PluginPackageType, PluginPermissions, PluginTrustStore,
    PluginVersionRef, RootStatus, TrustRoot, VerifiedInstalledPlugin, VerifiedPluginIndex,
};
use super::project::{
    ComponentBootstrapOptions, ComponentLock, ComponentLockPackage, ComponentProject,
    ComponentTrustKey, LockedArtifactMode,
};

pub struct PreparedNativeComponent {
    installed: VerifiedInstalledPlugin,
    executable: PathBuf,
    receipt: VerifiedPluginInstall,
}

pub enum PreparedComponent {
    Native(Box<PreparedNativeComponent>),
    Wasm(Box<PreparedWasmComponent>),
}

pub struct PreparedWasmComponent {
    installed: VerifiedInstalledPlugin,
    component: PathBuf,
    component_receipt: VerifiedPluginInstall,
    runner: PathBuf,
    runner_receipt: VerifiedPluginInstall,
    runner_metadata_json: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WasmRunnerMetadata<'a> {
    package_id: &'a str,
    package_version: &'a str,
    component_path: String,
    component_sha256: &'a str,
    descriptor_sha256: &'a str,
    descriptors: &'a [OperatorDescriptor],
    capabilities: &'a BTreeSet<String>,
    permissions: BTreeSet<String>,
}

struct ComponentInstallContext<'a> {
    project: &'a ComponentProject,
    lock: &'a ComponentLock,
    indexes: &'a BTreeMap<String, VerifiedPluginIndex>,
    cache: &'a ComponentCache,
    consent_store: &'a PluginConsentStore,
    installer: &'a PluginInstaller,
    deadline: Option<Instant>,
}

impl PreparedNativeComponent {
    #[must_use]
    pub fn installed(&self) -> &VerifiedInstalledPlugin {
        &self.installed
    }

    #[must_use]
    pub fn manifest(&self) -> &PluginPackageManifest {
        self.installed.manifest()
    }

    #[must_use]
    pub fn executable(&self) -> &Path {
        &self.executable
    }

    pub fn into_parts(self) -> (VerifiedInstalledPlugin, PathBuf, VerifiedPluginInstall) {
        (self.installed, self.executable, self.receipt)
    }
}

impl PreparedWasmComponent {
    #[must_use]
    pub fn installed(&self) -> &VerifiedInstalledPlugin {
        &self.installed
    }

    #[must_use]
    pub fn component(&self) -> &Path {
        &self.component
    }

    #[must_use]
    pub fn runner(&self) -> &Path {
        &self.runner
    }

    pub fn into_parts(
        self,
    ) -> (
        VerifiedInstalledPlugin,
        PathBuf,
        VerifiedPluginInstall,
        PathBuf,
        VerifiedPluginInstall,
        String,
    ) {
        (
            self.installed,
            self.component,
            self.component_receipt,
            self.runner,
            self.runner_receipt,
            self.runner_metadata_json,
        )
    }
}

pub struct ComponentBootstrap;

impl ComponentBootstrap {
    pub fn prepare_components(
        options: &ComponentBootstrapOptions,
    ) -> Result<Vec<PreparedComponent>, PluginError> {
        Self::prepare_components_inner(options, None)
    }

    pub fn prepare_components_until(
        options: &ComponentBootstrapOptions,
        deadline: Instant,
    ) -> Result<Vec<PreparedComponent>, PluginError> {
        Self::prepare_components_inner(options, Some(deadline))
    }

    fn prepare_components_inner(
        options: &ComponentBootstrapOptions,
        deadline: Option<Instant>,
    ) -> Result<Vec<PreparedComponent>, PluginError> {
        Self::check_deadline(deadline)?;
        let Some(project_path) = options.project.as_deref() else {
            return Ok(Vec::new());
        };
        options.validate()?;
        let project = ComponentProject::read_from_path(project_path)?;
        if project.packages.is_empty()
            && project
                .adapters
                .iter()
                .all(|adapter| adapter.package.is_none())
        {
            return Ok(Vec::new());
        }
        let lock_path = options.component_lock.clone().unwrap_or_else(|| {
            project_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join("flektor.lock")
        });
        let lock = ComponentLock::read_from_path(&lock_path)?;
        let cache_root = options
            .component_cache
            .clone()
            .unwrap_or_else(Self::default_cache_path);
        let consent_root = options
            .consent_store
            .clone()
            .unwrap_or_else(Self::default_consent_path);
        let install_root = options
            .install_root
            .clone()
            .unwrap_or_else(|| cache_root.join("installed"));
        let target = match options.target.clone() {
            Some(target) => target,
            None => Self::host_target()?,
        };
        lock.validate_against(&project, &PluginConsentStore::new(consent_root.clone()))?;
        if !lock.targets.iter().any(|locked| locked == &target) {
            return Err(PluginError::Invalid(
                "component lock does not contain this runtime target".into(),
            ));
        }
        let cache = ComponentCache::new(&cache_root).map_err(Self::cache_error)?;
        let consent_store = PluginConsentStore::new(consent_root);
        let indexes = Self::verified_indexes(&project, &lock, &cache, options.offline, deadline)?;
        let installer = PluginInstaller::new(&install_root);
        let install_context = ComponentInstallContext {
            project: &project,
            lock: &lock,
            indexes: &indexes,
            cache: &cache,
            consent_store: &consent_store,
            installer: &installer,
            deadline,
        };
        let mut prepared = Vec::new();
        for package in lock
            .packages
            .iter()
            .filter(|package| package.target == target)
        {
            Self::check_deadline(deadline)?;
            let index = indexes
                .get(&package.signed_metadata.payload_digest)
                .ok_or_else(|| PluginError::Invalid("component index is missing".into()))?;
            let (entry, _) = Self::validate_locked_artifact(&project, &lock, package, index)?;
            if entry.metadata.package_type == PluginPackageType::Runner {
                if package.mode != LockedArtifactMode::Native {
                    return Err(PluginError::Invalid(
                        "component runner dependencies must use native artifacts".into(),
                    ));
                }
                continue;
            }
            if entry.metadata.package_type == PluginPackageType::Adapter {
                if package.mode != LockedArtifactMode::Native {
                    return Err(PluginError::Invalid(
                        "adapter services must use native artifacts".into(),
                    ));
                }
                Self::install_locked_package(&install_context, package)?;
                continue;
            }
            match package.mode {
                LockedArtifactMode::Native => {
                    let installed = Self::install_locked_package(&install_context, package)?;
                    let package_ref = installed.package().clone();
                    let (installed, receipt) =
                        installer.verified_installed_native_with_receipt(&package_ref)?;
                    prepared.push(PreparedComponent::Native(Box::new(
                        PreparedNativeComponent {
                            executable: installer.verified_executable_path(&package_ref)?,
                            installed,
                            receipt,
                        },
                    )));
                }
                LockedArtifactMode::Wasm => {
                    if entry.metadata.package_type != PluginPackageType::Connector {
                        return Err(PluginError::Invalid(
                            "only connector packages can use Wasm component artifacts".into(),
                        ));
                    }
                    let installed = Self::install_locked_package(&install_context, package)?;
                    let package_ref = installed.package().clone();
                    let (installed, component, component_receipt) =
                        installer.verified_installed_wasm_component_with_receipt(&package_ref)?;
                    let runner_package = Self::runner_dependency(
                        &lock,
                        package,
                        &entry.metadata.dependencies,
                        &indexes,
                    )?;
                    let runner_installed =
                        Self::install_locked_package(&install_context, runner_package)?;
                    let runner_ref = runner_installed.package().clone();
                    let (runner_installed, runner_receipt) =
                        installer.verified_installed_native_with_receipt(&runner_ref)?;
                    if runner_installed.manifest().package_id != COMPONENT_RUNNER_PACKAGE_ID {
                        return Err(PluginError::Invalid(
                            "installed Wasm runner identity does not match its signed dependency"
                                .into(),
                        ));
                    }
                    let runner = installer.verified_executable_path(&runner_ref)?;
                    let runner_metadata_json = Self::runner_metadata(&installed, &component)?;
                    prepared.push(PreparedComponent::Wasm(Box::new(PreparedWasmComponent {
                        installed,
                        component,
                        component_receipt,
                        runner,
                        runner_receipt,
                        runner_metadata_json,
                    })));
                }
            }
        }
        Ok(prepared)
    }

    fn install_locked_package(
        context: &ComponentInstallContext<'_>,
        package: &ComponentLockPackage,
    ) -> Result<VerifiedInstalledPlugin, PluginError> {
        Self::check_deadline(context.deadline)?;
        let index = context
            .indexes
            .get(&package.signed_metadata.payload_digest)
            .ok_or_else(|| PluginError::Invalid("component index is missing".into()))?;
        let (entry, artifact) =
            Self::validate_locked_artifact(context.project, context.lock, package, index)?;
        let cached = context
            .cache
            .load_artifact(&package.archive_sha256, package.bytes)
            .map_err(Self::cache_error)?;
        let manifest = context.installer.verify_indexed_tar_zst(
            index,
            &artifact.asset_name,
            cached.bytes(),
        )?;
        Self::check_deadline(context.deadline)?;
        // The user approves the permissions of the whole project. `validate_locked_artifact` already
        // checked that this package stays inside them.
        let package_key = PluginConsentKey::for_index(entry)?;
        let project_key = PluginConsentKey::new(
            package_key.package_id.clone(),
            package_key.package_major,
            context
                .project
                .permissions
                .as_plugin_permissions()
                .normalized_hash()?,
        )?;
        let consent = context
            .consent_store
            .find_component(
                &package.registry,
                &project_key,
                &package.grants_digest,
                &package.target,
            )?
            .ok_or_else(|| PluginError::Invalid("component consent is missing".into()))?
            .narrowed_to(package_key);
        context
            .installer
            .install_verified_indexed_tar_zst_with_trust(
                index,
                &artifact.asset_name,
                cached.bytes(),
                &consent,
            )?;
        Self::check_deadline(context.deadline)?;
        let target = match package.mode {
            LockedArtifactMode::Native => package.target.clone(),
            LockedArtifactMode::Wasm => "wasm32-wasi".into(),
        };
        let package_ref =
            PluginVersionRef::new(package.id.clone(), package.version.clone(), target)?;
        let installed = context.installer.verified_installed_package(&package_ref)?;
        if installed.manifest().operators != manifest.operators
            || installed.descriptor_digest() != package.descriptor_digest
            || installed.manifest().lane != artifact.lane
        {
            return Err(PluginError::Invalid(
                "installed component descriptor identity changed".into(),
            ));
        }
        Ok(installed)
    }

    fn runner_dependency<'a>(
        lock: &'a ComponentLock,
        package: &ComponentLockPackage,
        dependencies: &[PluginDependency],
        indexes: &BTreeMap<String, VerifiedPluginIndex>,
    ) -> Result<&'a ComponentLockPackage, PluginError> {
        let mut runner = None;
        for dependency in dependencies {
            let candidate = lock.packages.iter().find(|candidate| {
                candidate.id == dependency.package_id
                    && candidate.target == package.target
                    && candidate.registry == package.registry
            });
            let Some(candidate) = candidate else {
                continue;
            };
            let index = indexes
                .get(&candidate.signed_metadata.payload_digest)
                .ok_or_else(|| PluginError::Invalid("component runner index is missing".into()))?;
            let entry = index
                .index()
                .packages
                .iter()
                .find(|entry| {
                    entry.package_id == candidate.id && entry.version == candidate.version
                })
                .ok_or_else(|| {
                    PluginError::Invalid("component runner is absent from its index".into())
                })?;
            if entry.metadata.package_type == PluginPackageType::Runner {
                if candidate.id != COMPONENT_RUNNER_PACKAGE_ID {
                    return Err(PluginError::Invalid(
                        "the Wasm dependency must be the official component runner package".into(),
                    ));
                }
                if candidate.mode != LockedArtifactMode::Native {
                    return Err(PluginError::Invalid(
                        "component runner dependency must use a native artifact".into(),
                    ));
                }
                if runner.replace(candidate).is_some() {
                    return Err(PluginError::Invalid(
                        "Wasm component package must resolve exactly one runner dependency".into(),
                    ));
                }
            }
        }
        runner.ok_or_else(|| {
            PluginError::Invalid(
                "Wasm component package must resolve exactly one runner dependency".into(),
            )
        })
    }

    fn runner_metadata(
        installed: &VerifiedInstalledPlugin,
        component: &Path,
    ) -> Result<String, PluginError> {
        let manifest = installed.manifest();
        let component_sha256 = manifest
            .files
            .get(&manifest.executable)
            .ok_or_else(|| PluginError::Invalid("Wasm component digest is missing".into()))?;
        let mut permissions = manifest.capabilities.clone();
        permissions.extend(
            manifest
                .permissions
                .network
                .iter()
                .map(|value| format!("network:{value}")),
        );
        permissions.extend(
            manifest
                .permissions
                .filesystem_read
                .iter()
                .map(|value| format!("filesystem-read:{value}")),
        );
        permissions.extend(
            manifest
                .permissions
                .filesystem_write
                .iter()
                .map(|value| format!("filesystem-write:{value}")),
        );
        permissions.extend(
            manifest
                .permissions
                .environment
                .iter()
                .map(|value| format!("environment:{value}")),
        );
        permissions.extend(
            manifest
                .permissions
                .secrets
                .iter()
                .map(|value| format!("secret:{value}")),
        );
        if manifest.permissions.subprocess {
            permissions.insert("subprocess".into());
        }
        let metadata = WasmRunnerMetadata {
            package_id: &manifest.package_id,
            package_version: &manifest.version,
            component_path: component.to_string_lossy().into_owned(),
            component_sha256,
            descriptor_sha256: installed.descriptor_digest(),
            descriptors: &manifest.operators,
            capabilities: &manifest.capabilities,
            permissions,
        };
        let encoded = serde_json::to_string(&metadata)?;
        if encoded.len() > 1024 * 1024 {
            return Err(PluginError::Invalid(
                "Wasm runner metadata exceeds its configured limit".into(),
            ));
        }
        Ok(encoded)
    }

    fn verified_indexes(
        project: &ComponentProject,
        lock: &ComponentLock,
        cache: &ComponentCache,
        offline: bool,
        deadline: Option<Instant>,
    ) -> Result<BTreeMap<String, VerifiedPluginIndex>, PluginError> {
        let mut indexes = BTreeMap::new();
        let mut registry_digests = BTreeMap::new();
        for package in &lock.packages {
            if registry_digests
                .insert(
                    package.registry.as_str(),
                    package.signed_metadata.payload_digest.as_str(),
                )
                .is_some_and(|digest| digest != package.signed_metadata.payload_digest)
            {
                return Err(PluginError::Invalid(
                    "component lock selects multiple indexes for one registry".into(),
                ));
            }
        }
        for (registry_id, digest) in registry_digests {
            Self::check_deadline(deadline)?;
            let record = cache
                .load_registry_index(digest)
                .map_err(Self::cache_error)?;
            if record.registry_id != registry_id {
                return Err(PluginError::Invalid(
                    "cached component index registry does not match lock".into(),
                ));
            }
            let roots = Self::trust_roots(project, registry_id)?;
            let mut trust = PluginTrustStore::with_sequence_ledger_and_known_revocations(
                roots,
                cache.trust_ledger_path(registry_id),
                [ComponentCache::trust_ledger_path_at(
                    Self::default_cache_path(),
                    registry_id,
                )],
            )?;
            let verified = if offline {
                trust.verify_index_for_offline_reuse(
                    registry_id,
                    &record.bytes,
                    &record.signature,
                    record.accepted_at,
                )?
            } else {
                trust.verify_index(registry_id, &record.bytes, &record.signature)?
            };
            if verified.payload_digest() != digest
                || verified.signed_by() != record.signed_by
                || verified.index().sequence != record.sequence
            {
                return Err(PluginError::Invalid(
                    "cached component index trust record does not match lock".into(),
                ));
            }
            indexes.insert(digest.to_owned(), verified);
        }
        Ok(indexes)
    }

    fn check_deadline(deadline: Option<Instant>) -> Result<(), PluginError> {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(PluginError::Invalid(
                "component activation startup deadline exceeded".into(),
            ));
        }
        Ok(())
    }

    fn trust_roots(
        project: &ComponentProject,
        registry_id: &str,
    ) -> Result<Vec<TrustRoot>, PluginError> {
        if registry_id == "official" {
            return TrustRoot::first_party_roots();
        }
        project
            .registries
            .iter()
            .find(|registry| registry.id == registry_id)
            .ok_or_else(|| PluginError::Invalid("component registry is not declared".into()))?
            .trust_keys
            .iter()
            .map(|key: &ComponentTrustKey| {
                let public_key = STANDARD.decode(&key.public_key).map_err(|_| {
                    PluginError::Invalid("component registry trust key is invalid".into())
                })?;
                Ok(TrustRoot {
                    id: key.key_id.clone(),
                    public_key,
                    status: RootStatus::Active,
                    not_after: None,
                })
            })
            .collect()
    }

    fn validate_locked_artifact<'index>(
        project: &ComponentProject,
        lock: &ComponentLock,
        package: &ComponentLockPackage,
        index: &'index VerifiedPluginIndex,
    ) -> Result<(&'index PluginIndexEntry, &'index PluginArtifact), PluginError> {
        let metadata = &package.signed_metadata;
        if index.registry_id() != package.registry
            || index.signed_by() != metadata.key_id
            || index.index().sequence != package.sequence
            || index.payload_digest() != metadata.payload_digest
            || STANDARD.encode(index.signature_bytes()) != metadata.signature
        {
            return Err(PluginError::Invalid(
                "signed component index does not match lock".into(),
            ));
        }
        let entry = index
            .index()
            .packages
            .iter()
            .find(|entry| entry.package_id == package.id && entry.version == package.version)
            .ok_or_else(|| PluginError::Invalid("locked component is absent from index".into()))?;
        let artifact = entry
            .artifacts
            .iter()
            .find(|artifact| {
                let (lane, mode, target_matches) = match package.mode {
                    LockedArtifactMode::Native => (
                        PluginArtifactLane::Native,
                        PluginArtifactMode::Sidecar,
                        artifact.target_triple.as_deref() == Some(package.target.as_str()),
                    ),
                    LockedArtifactMode::Wasm => (
                        PluginArtifactLane::Wasm,
                        PluginArtifactMode::WasmComponent,
                        artifact.target_triple.is_none(),
                    ),
                };
                artifact.profile == project.execution_policy
                    && artifact.lane == lane
                    && artifact.mode == mode
                    && target_matches
                    && artifact.download_url == package.url
                    && artifact.compressed_size == package.bytes
                    && artifact.sha256 == package.archive_sha256
                    && artifact.executable_path == package.entrypoint
                    && artifact.executable_sha256 == package.entrypoint_sha256
                    && artifact.operator_descriptors_digest == package.descriptor_digest
                    && entry.metadata.adapter_descriptor.as_ref().map_or_else(
                        || artifact.capabilities == package.provider_authorities,
                        |descriptor| descriptor.authorities == package.provider_authorities,
                    )
                    && entry.metadata.adapter_descriptor == package.adapter_descriptor
            })
            .ok_or_else(|| {
                PluginError::Invalid("locked component artifact does not match index".into())
            })?;
        Self::validate_permissions(project, &artifact.permissions)?;
        Self::validate_dependencies(lock, package, entry)?;
        Ok((entry, artifact))
    }

    fn validate_permissions(
        project: &ComponentProject,
        required: &PluginPermissions,
    ) -> Result<(), PluginError> {
        let granted = project.permissions.as_plugin_permissions().normalized()?;
        let required = required.normalized()?;
        if !required
            .network
            .iter()
            .all(|value| granted.network.contains(value))
            || !required
                .filesystem_read
                .iter()
                .all(|value| granted.filesystem_read.contains(value))
            || !required
                .filesystem_write
                .iter()
                .all(|value| granted.filesystem_write.contains(value))
            || !required
                .environment
                .iter()
                .all(|value| granted.environment.contains(value))
            || !required
                .secrets
                .iter()
                .all(|value| granted.secrets.contains(value))
            || required.subprocess && !granted.subprocess
        {
            return Err(PluginError::Invalid(
                "component package permissions exceed project grants".into(),
            ));
        }
        Ok(())
    }

    fn validate_dependencies(
        lock: &ComponentLock,
        package: &ComponentLockPackage,
        entry: &PluginIndexEntry,
    ) -> Result<(), PluginError> {
        let mut expected = Vec::with_capacity(entry.metadata.dependencies.len());
        for dependency in &entry.metadata.dependencies {
            let requirement =
                VersionReq::parse(&dependency.version_compatibility).map_err(|_| {
                    PluginError::Invalid("component dependency range is invalid".into())
                })?;
            let locked = lock
                .packages
                .iter()
                .find(|candidate| {
                    candidate.id == dependency.package_id
                        && candidate.target == package.target
                        && candidate.registry == package.registry
                })
                .ok_or_else(|| PluginError::Invalid("component dependency is not locked".into()))?;
            if !requirement.matches(
                &Version::parse(&locked.version)
                    .map_err(|_| PluginError::Invalid("locked version is invalid".into()))?,
            ) {
                return Err(PluginError::Invalid(
                    "locked component dependency is incompatible".into(),
                ));
            }
            expected.push(format!(
                "{}@{}#{}",
                locked.id, locked.version, locked.target
            ));
        }
        expected.sort();
        let mut actual = package.dependencies.clone();
        actual.sort();
        if expected != actual {
            return Err(PluginError::Invalid(
                "locked component dependencies do not match index".into(),
            ));
        }
        Ok(())
    }

    fn cache_error(error: ComponentCacheError) -> PluginError {
        match error {
            ComponentCacheError::Plugin(error) => error,
            _ => PluginError::Invalid("component cache is unavailable or invalid".into()),
        }
    }

    fn user_directory(
        variable: impl Fn(&'static str) -> Option<OsString>,
        configured: &'static str,
        default: &str,
    ) -> PathBuf {
        variable(configured)
            .map(PathBuf::from)
            .or_else(|| {
                variable("HOME")
                    .or_else(|| variable("USERPROFILE"))
                    .map(|home| PathBuf::from(home).join(default))
            })
            .unwrap_or_else(|| PathBuf::from(".flektor"))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The plugin manager resolves its per-user cache and consent paths from the XDG base directories."
    )]
    fn default_cache_path() -> PathBuf {
        Self::user_directory(var_os, "XDG_CACHE_HOME", ".cache")
            .join("flektor")
            .join("components")
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The plugin manager resolves its per-user cache and consent paths from the XDG base directories."
    )]
    fn default_consent_path() -> PathBuf {
        Self::user_directory(var_os, "XDG_STATE_HOME", ".local/state")
            .join("flektor")
            .join("component-consent")
    }

    /// Returns the target triple of native packages that this process can start.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Invalid`] when native packages do not support this platform.
    pub fn host_target() -> Result<String, PluginError> {
        let target = match (EnvConstsARCH, EnvConstsOS) {
            ("x86_64", "linux") if cfg!(target_env = "musl") => "x86_64-unknown-linux-musl",
            ("aarch64", "linux") if cfg!(target_env = "musl") => "aarch64-unknown-linux-musl",
            ("x86_64", "linux") => "x86_64-unknown-linux-gnu",
            ("aarch64", "linux") => "aarch64-unknown-linux-gnu",
            ("x86_64", "macos") => "x86_64-apple-darwin",
            ("aarch64", "macos") => "aarch64-apple-darwin",
            ("x86_64", "windows") if cfg!(target_env = "gnu") => "x86_64-pc-windows-gnu",
            ("x86_64", "windows") => "x86_64-pc-windows-msvc",
            ("aarch64", "windows") => "aarch64-pc-windows-msvc",
            _ => {
                return Err(PluginError::Invalid(
                    "this runtime target is not supported by native component activation".into(),
                ));
            }
        };
        Ok(target.into())
    }
}

#[cfg(test)]
mod tests {
    use super::ComponentBootstrap;
    use crate::plugin_manager::manager::{
        COMPONENT_RUNNER_PACKAGE_ID, PluginArtifact, PluginArtifactLane, PluginArtifactMode,
        PluginDependency, PluginIndex, PluginIndexEntry, PluginPackageMetadata, PluginPackageType,
        PluginPermissions, PluginProvenance, VerifiedPluginIndex,
    };
    use crate::plugin_manager::project::{
        ComponentBootstrapOptions, ComponentLock, ComponentLockPackage, ComponentLockRuntime,
        ComponentRuntimeProfile, ComponentSignedMetadata, LockedArtifactMode,
    };
    use chrono::{Duration as ChronoDuration, Utc};
    use flektor_plugin_sdk::ComponentExecutionPolicy;
    use std::collections::BTreeMap;
    use std::ffi::OsString;
    use std::fs;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};
    use tempfile::tempdir;

    #[test]
    fn user_directory_uses_the_windows_profile_without_a_home_variable() {
        // Arrange
        let variable = |name| (name == "USERPROFILE").then(|| OsString::from("profile"));

        // Act
        let directory = ComponentBootstrap::user_directory(variable, "XDG_CACHE_HOME", ".cache");

        // Assert
        assert_eq!(directory, PathBuf::from("profile").join(".cache"));
    }

    #[test]
    fn user_directory_prefers_the_configured_directory_and_then_home() {
        // Arrange
        let all = |name| Some(OsString::from(name));
        let without_configured = |name| (name != "XDG_CACHE_HOME").then(|| OsString::from(name));

        // Act
        let configured = ComponentBootstrap::user_directory(all, "XDG_CACHE_HOME", ".cache");
        let home =
            ComponentBootstrap::user_directory(without_configured, "XDG_CACHE_HOME", ".cache");

        // Assert
        assert_eq!(configured, PathBuf::from("XDG_CACHE_HOME"));
        assert_eq!(home, PathBuf::from("HOME").join(".cache"));
    }

    #[test]
    fn remote_adapter_declarations_do_not_require_component_lock_preparation() {
        // Arrange
        let directory = tempdir().expect("temporary project directory");
        let project_path = directory.path().join("flektor.json");
        fs::write(
            &project_path,
            r#"{"schemaVersion":1,"runtime":{"version":"1.0.0","profile":"runtime"},"packages":[],"executionPolicy":"trusted-native","permissions":{},"hostProfile":{"id":"stateless","version":1},"adapters":[{"instance":"adapter","bindings":["ExecutionAuthority"],"endpoint":{"url":"https://adapter.example.test","expectedIdentity":"adapter-postgres","contractVersion":1,"schemaVersion":1,"authRef":"secret:ADAPTER_TOKEN"}}]}"#,
        )
        .expect("write project");
        let options = ComponentBootstrapOptions {
            project: Some(PathBuf::from(&project_path)),
            ..ComponentBootstrapOptions::default()
        };

        // Act
        let result = ComponentBootstrap::prepare_components(&options);

        // Assert
        assert!(
            result
                .expect("remote adapter has no package artifact")
                .is_empty()
        );
    }

    fn runner_lock_package(package_id: &str, digest: &str) -> ComponentLockPackage {
        ComponentLockPackage {
            id: package_id.into(),
            registry: "official".into(),
            version: "1.0.0".into(),
            target: "x86_64-unknown-linux-gnu".into(),
            mode: LockedArtifactMode::Native,
            url: "https://example.invalid/component-runner.tar.zst".into(),
            bytes: 128,
            archive_sha256: digest.into(),
            entrypoint: "bin/component-runner".into(),
            entrypoint_sha256: digest.into(),
            descriptor_digest: digest.into(),
            dependencies: Vec::new(),
            signed_metadata: ComponentSignedMetadata {
                key_id: "first-party-root".into(),
                payload_digest: "sha256:index".into(),
                signature: "signature".into(),
            },
            sequence: 1,
            grants_digest: digest.into(),
            consent_ref: "consent".into(),
            provider_authorities: Vec::new(),
            adapter_descriptor: None,
        }
    }

    fn runner_index(package_id: &str) -> VerifiedPluginIndex {
        let digest = format!("sha256:{}", "d".repeat(64));
        let permissions = PluginPermissions::default();
        let entry = PluginIndexEntry {
            package_id: package_id.into(),
            namespace: "flektor.component_runner".into(),
            version: "1.0.0".into(),
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1.0.0".into(),
            metadata: PluginPackageMetadata {
                package_type: PluginPackageType::Runner,
                license: "MIT".into(),
                provenance: PluginProvenance::new(
                    "test-revision",
                    "https://github.com/flektor-io/flektor",
                    "test-runner/1",
                )
                .expect("runner provenance"),
                contract_compatibility: "^1.0.0".into(),
                abi_compatibility: "^1.0.0".into(),
                dependencies: Vec::new(),
                adapter_descriptor: None,
            },
            artifacts: vec![PluginArtifact {
                lane: PluginArtifactLane::Native,
                profile: ComponentExecutionPolicy::TrustedNative,
                mode: PluginArtifactMode::Sidecar,
                target_triple: Some("x86_64-unknown-linux-gnu".into()),
                executable_path: "bin/component-runner".into(),
                executable_sha256: digest.clone(),
                asset_name: "component-runner.tar.zst".into(),
                download_url: "https://example.invalid/component-runner.tar.zst".into(),
                mirror_urls: Vec::new(),
                sha256: digest.clone(),
                compressed_size: 128,
                unpacked_size: 256,
                capabilities: Vec::new(),
                permissions: permissions.clone(),
                operator_descriptors_digest: digest.clone(),
            }],
            permissions_hash: permissions.normalized_hash().expect("permissions hash"),
            operator_descriptors_digest: digest,
            operator_kinds: Vec::new(),
        };
        let index = PluginIndex::first_party(
            "1.0.0",
            "test-revision",
            Utc::now(),
            Utc::now() + ChronoDuration::hours(1),
            vec![entry],
        )
        .expect("runner index");
        VerifiedPluginIndex::from_test_index(index)
    }

    #[test]
    fn component_bootstrap_rejects_an_expired_startup_deadline() {
        // Arrange
        let deadline = Instant::now() - Duration::from_secs(1);

        // Act
        let result = ComponentBootstrap::check_deadline(Some(deadline));

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn wasm_components_resolve_exactly_one_native_official_runner_dependency() {
        // Arrange
        let digest = format!("sha256:{}", "a".repeat(64));
        let guest = runner_lock_package("acme.wasm-connector", &digest);
        let mut runner = runner_lock_package(COMPONENT_RUNNER_PACKAGE_ID, &digest);
        runner.signed_metadata.payload_digest = "sha256:runner-index".into();
        let lock = ComponentLock {
            schema_version: 1,
            resolver_version: "1".into(),
            runtime: ComponentLockRuntime {
                version: "1.0.0".into(),
                profile: ComponentRuntimeProfile::Runtime,
                abi: "1.0.0".into(),
                contract: "1.0.0".into(),
            },
            targets: vec!["x86_64-unknown-linux-gnu".into()],
            project_digest: digest,
            packages: vec![guest, runner],
        };
        let dependencies = vec![PluginDependency {
            package_id: COMPONENT_RUNNER_PACKAGE_ID.into(),
            version_compatibility: "^1.0.0".into(),
        }];
        let indexes = BTreeMap::from([(
            "sha256:runner-index".into(),
            runner_index(COMPONENT_RUNNER_PACKAGE_ID),
        )]);

        // Act
        let result = ComponentBootstrap::runner_dependency(
            &lock,
            &lock.packages[0],
            &dependencies,
            &indexes,
        );

        // Assert
        assert_eq!(
            result.expect("official runner dependency").id,
            COMPONENT_RUNNER_PACKAGE_ID
        );
    }
}

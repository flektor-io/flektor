use base64::{Engine as _, engine::general_purpose::STANDARD};
use semver::{Version, VersionReq};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use thiserror::Error;

use crate::plugin_manager::project::{
    ComponentLock, ComponentLockPackage, ComponentLockRuntime, ComponentProject,
    ComponentSignedMetadata, LockedArtifactMode,
};
use crate::plugin_manager::{
    ConsentDisclosure, NormalizedPluginPermissions, PluginArtifact, PluginArtifactLane,
    PluginConsent, PluginConsentKey, PluginConsentStore, PluginError, PluginIndexEntry,
    PluginPackageType, PluginPermissions, VerifiedPluginIndex,
};

/// Why the components of a project could not be resolved.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ComponentResolveError {
    /// The signed package needs permissions that the project does not grant.
    #[error("component {package_id} requires grants absent from target {target}")]
    MissingPermissions {
        package_id: String,
        target: String,
        missing: Box<PluginPermissions>,
    },
    #[error(transparent)]
    Plugin(#[from] PluginError),
}

impl From<ComponentResolveError> for PluginError {
    fn from(error: ComponentResolveError) -> Self {
        match error {
            ComponentResolveError::Plugin(error) => error,
            missing @ ComponentResolveError::MissingPermissions { .. } => {
                Self::Invalid(missing.to_string())
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct ComponentConsentRequest {
    pub registry: String,
    pub key: PluginConsentKey,
    pub grants_digest: String,
    pub consent_ref: String,
    pub package_id: String,
    pub version: String,
    pub target: String,
    pub permissions: PluginPermissions,
}

impl ComponentConsentRequest {
    /// The isolation that this machine does not give the component. The user must accept it
    /// interactively, because the grants hash does not cover it.
    #[must_use]
    pub fn disclosure(&self) -> Option<ConsentDisclosure> {
        ConsentDisclosure::for_this_host(&self.target)
    }

    /// Records that the user accepted the permissions and the disclosure of this request.
    pub fn approve(&self) -> Result<PluginConsent, PluginError> {
        PluginConsent::approved_for_component(
            self.key.clone(),
            self.registry.clone(),
            self.grants_digest.clone(),
            &self.target,
        )
    }
}

#[derive(Clone, Debug)]
pub struct ComponentResolution {
    pub lock: ComponentLock,
    pub consent_requests: Vec<ComponentConsentRequest>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ComponentResolver;

#[derive(Clone)]
struct SelectedPackage<'index> {
    registry: &'index str,
    index: &'index VerifiedPluginIndex,
    entry: &'index PluginIndexEntry,
    artifact: &'index PluginArtifact,
}

#[derive(Clone)]
struct PendingPackage {
    package_id: String,
    requirement: VersionReq,
    registry: String,
    required_type: Option<PluginPackageType>,
}

#[derive(Clone)]
enum ResolutionStep {
    Package(PendingPackage),
    Complete(String),
}

struct ResolverContext<'index> {
    project: &'index ComponentProject,
    target: &'index str,
    indexes: &'index [VerifiedPluginIndex],
    by_package: Vec<HashMap<&'index str, Vec<&'index PluginIndexEntry>>>,
    engine_version: &'index Version,
    protocol_version: &'index Version,
    grants: &'index NormalizedPluginPermissions,
}

struct ResolverState<'index> {
    pending: Vec<ResolutionStep>,
    selected: BTreeMap<String, SelectedPackage<'index>>,
    active: BTreeSet<String>,
}

impl ComponentResolver {
    pub fn resolve(
        project: &ComponentProject,
        targets: &[String],
        indexes: &[VerifiedPluginIndex],
        consent_store: &PluginConsentStore,
        engine_version: &str,
        protocol_version: &str,
    ) -> Result<ComponentResolution, PluginError> {
        Self::try_resolve(
            project,
            targets,
            indexes,
            consent_store,
            engine_version,
            protocol_version,
        )
        .map_err(PluginError::from)
    }

    /// Resolves the project like [`Self::resolve`], and reports the permissions that it lacks.
    ///
    /// # Errors
    ///
    /// Returns [`ComponentResolveError::MissingPermissions`] when a selected package needs a
    /// permission that the project does not grant, and the plugin error of every other failure.
    pub fn try_resolve(
        project: &ComponentProject,
        targets: &[String],
        indexes: &[VerifiedPluginIndex],
        consent_store: &PluginConsentStore,
        engine_version: &str,
        protocol_version: &str,
    ) -> Result<ComponentResolution, ComponentResolveError> {
        project.validate()?;
        let has_local_packages = !project.packages.is_empty()
            || project
                .adapters
                .iter()
                .any(|adapter| adapter.package.is_some());
        if targets.is_empty() || indexes.is_empty() || !has_local_packages {
            return Err(PluginError::Invalid(
                "component resolution requires packages, targets, and verified registries".into(),
            )
            .into());
        }
        let engine = Version::parse(engine_version)
            .map_err(|_| PluginError::Invalid("engine version is invalid".into()))?;
        let protocol = Version::parse(protocol_version)
            .map_err(|_| PluginError::Invalid("protocol version is invalid".into()))?;
        let mut unique_targets = BTreeSet::new();
        if targets.iter().any(|target| {
            ComponentProject::validate_identifier(target, "component target").is_err()
                || !unique_targets.insert(target.as_str())
        }) {
            return Err(PluginError::Invalid(
                "component targets must be unique valid identifiers".into(),
            )
            .into());
        }
        let mut unique_registries = BTreeSet::new();
        if indexes
            .iter()
            .any(|index| !unique_registries.insert(index.registry_id()))
        {
            return Err(PluginError::Invalid(
                "component resolution received duplicate registries".into(),
            )
            .into());
        }

        let granted_permissions = project.permissions.as_plugin_permissions().normalized()?;
        let project_permission_digest = project
            .permissions
            .as_plugin_permissions()
            .normalized_hash()?;
        let mut lock_packages = Vec::new();
        let mut consent_requests = Vec::new();

        for target in targets {
            let selected = Self::select_for_target(
                project,
                target,
                indexes,
                &engine,
                &protocol,
                &granted_permissions,
            )?;
            Self::validate_adapter_packages(project, &selected)?;
            for package in selected.values() {
                let version = Version::parse(&package.entry.version).map_err(|_| {
                    PluginError::Invalid("registry package version is invalid".into())
                })?;
                let grants_digest = project.grants_digest(&package.entry.package_id, target)?;
                let consent_ref = ComponentLock::consent_reference(
                    package.registry,
                    &package.entry.package_id,
                    version.major,
                    &project_permission_digest,
                    target,
                    project.runtime.profile,
                    &grants_digest,
                );
                let key = PluginConsentKey::new(
                    package.entry.package_id.as_str(),
                    version.major,
                    project_permission_digest.as_str(),
                )?;
                let has_consent = consent_store
                    .find_component(package.registry, &key, &grants_digest, target)?
                    .is_some();
                if !has_consent {
                    consent_requests.push(ComponentConsentRequest {
                        registry: package.registry.to_owned(),
                        key,
                        grants_digest: grants_digest.clone(),
                        consent_ref: consent_ref.clone(),
                        package_id: package.entry.package_id.clone(),
                        version: package.entry.version.clone(),
                        target: target.clone(),
                        permissions: package.artifact.permissions.clone(),
                    });
                }
                let dependencies = package
                    .entry
                    .metadata
                    .dependencies
                    .iter()
                    .map(|dependency| {
                        selected
                            .get(&dependency.package_id)
                            .map(|selected| {
                                format!(
                                    "{}@{}#{}",
                                    selected.entry.package_id, selected.entry.version, target
                                )
                            })
                            .ok_or_else(|| PluginError::PackageUnavailable {
                                package_id: dependency.package_id.clone(),
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let signed_metadata = ComponentSignedMetadata {
                    key_id: package.index.signed_by().to_owned(),
                    payload_digest: package.index.payload_digest().to_owned(),
                    signature: STANDARD.encode(package.index.signature_bytes()),
                };
                lock_packages.push(ComponentLockPackage {
                    id: package.entry.package_id.clone(),
                    registry: package.registry.to_owned(),
                    version: package.entry.version.clone(),
                    target: target.clone(),
                    mode: match package.artifact.lane {
                        PluginArtifactLane::Native => LockedArtifactMode::Native,
                        PluginArtifactLane::Wasm => LockedArtifactMode::Wasm,
                    },
                    url: package.artifact.download_url.clone(),
                    bytes: package.artifact.compressed_size,
                    archive_sha256: package.artifact.sha256.clone(),
                    entrypoint: package.artifact.executable_path.clone(),
                    entrypoint_sha256: package.artifact.executable_sha256.clone(),
                    descriptor_digest: package.artifact.operator_descriptors_digest.clone(),
                    dependencies,
                    signed_metadata,
                    sequence: package.index.index().sequence,
                    grants_digest,
                    consent_ref,
                    provider_authorities: package
                        .entry
                        .metadata
                        .adapter_descriptor
                        .as_ref()
                        .map_or_else(
                            || package.artifact.capabilities.clone(),
                            |descriptor| descriptor.authorities.clone(),
                        ),
                    adapter_descriptor: package.entry.metadata.adapter_descriptor.clone(),
                });
            }
        }

        let lock = ComponentLock {
            schema_version: 1,
            resolver_version: env!("CARGO_PKG_VERSION").into(),
            project_digest: project.digest()?,
            runtime: ComponentLockRuntime {
                version: project.runtime.version.clone(),
                profile: project.runtime.profile,
                abi: project.runtime.version.clone(),
                contract: project.runtime.version.clone(),
            },
            targets: targets.to_vec(),
            packages: lock_packages,
        };
        lock.validate()?;
        consent_requests.sort_by(|left, right| {
            left.target
                .cmp(&right.target)
                .then_with(|| left.package_id.cmp(&right.package_id))
        });
        Ok(ComponentResolution {
            lock,
            consent_requests,
        })
    }

    fn select_for_target<'index>(
        project: &'index ComponentProject,
        target: &'index str,
        indexes: &'index [VerifiedPluginIndex],
        engine_version: &'index Version,
        protocol_version: &'index Version,
        grants: &'index NormalizedPluginPermissions,
    ) -> Result<BTreeMap<String, SelectedPackage<'index>>, ComponentResolveError> {
        let mut pending = project
            .packages
            .iter()
            .map(|request| {
                Ok(PendingPackage {
                    package_id: request.id.clone(),
                    requirement: VersionReq::parse(&request.version).map_err(|_| {
                        PluginError::Invalid("component version requirement is invalid".into())
                    })?,
                    registry: request.registry.as_deref().unwrap_or("official").to_owned(),
                    required_type: None,
                })
            })
            .collect::<Result<Vec<_>, PluginError>>()?;
        pending.extend(
            project
                .adapters
                .iter()
                .filter_map(|adapter| {
                    adapter.package.as_ref().map(|request| {
                        Ok(PendingPackage {
                            package_id: request.id.clone(),
                            requirement: VersionReq::parse(&request.version).map_err(|_| {
                                PluginError::Invalid(
                                    "component version requirement is invalid".into(),
                                )
                            })?,
                            registry: request.registry.as_deref().unwrap_or("official").to_owned(),
                            required_type: Some(PluginPackageType::Adapter),
                        })
                    })
                })
                .collect::<Result<Vec<_>, PluginError>>()?,
        );
        let mut pending = pending
            .into_iter()
            .map(ResolutionStep::Package)
            .collect::<Vec<_>>();
        pending.reverse();
        let mut by_package = Vec::with_capacity(indexes.len());
        for index in indexes {
            let mut packages = HashMap::with_capacity(index.index().packages.len());
            for entry in &index.index().packages {
                packages
                    .entry(entry.package_id.as_str())
                    .or_insert_with(Vec::new)
                    .push(entry);
            }
            by_package.push(packages);
        }
        let context = ResolverContext {
            project,
            target,
            indexes,
            by_package,
            engine_version,
            protocol_version,
            grants,
        };
        Self::resolve_pending(
            &context,
            ResolverState {
                pending,
                selected: BTreeMap::new(),
                active: BTreeSet::new(),
            },
        )
    }

    fn resolve_pending<'index>(
        context: &ResolverContext<'index>,
        mut state: ResolverState<'index>,
    ) -> Result<BTreeMap<String, SelectedPackage<'index>>, ComponentResolveError> {
        let Some(step) = state.pending.pop() else {
            return Ok(state.selected);
        };
        let request = match step {
            ResolutionStep::Complete(package_id) => {
                state.active.remove(&package_id);
                return Self::resolve_pending(context, state);
            }
            ResolutionStep::Package(request) => request,
        };
        if let Some(existing) = state.selected.get(&request.package_id) {
            let version = Version::parse(&existing.entry.version)
                .map_err(|_| PluginError::Invalid("registry package version is invalid".into()))?;
            if existing.registry != request.registry || !request.requirement.matches(&version) {
                return Err(PluginError::Invalid(
                    "component dependency version or registry requirements conflict".into(),
                )
                .into());
            }
            if request
                .required_type
                .is_some_and(|required| existing.entry.metadata.package_type != required)
            {
                return Err(PluginError::Invalid(
                    "adapter package must have adapter package type".into(),
                )
                .into());
            }
            if state.active.contains(&request.package_id) {
                return Err(
                    PluginError::Invalid("component dependencies contain a cycle".into()).into(),
                );
            }
            return Self::resolve_pending(context, state);
        }

        let candidates = Self::select_candidates(&request, context)?;
        let mut last_error = None;
        for candidate in candidates {
            let package_id = candidate.entry.package_id.clone();
            let mut candidate_pending = state.pending.clone();
            candidate_pending.push(ResolutionStep::Complete(package_id.clone()));
            for dependency in candidate.entry.metadata.dependencies.iter().rev() {
                let requirement =
                    VersionReq::parse(&dependency.version_compatibility).map_err(|_| {
                        PluginError::Invalid(
                            "component dependency version requirement is invalid".into(),
                        )
                    })?;
                candidate_pending.push(ResolutionStep::Package(PendingPackage {
                    package_id: dependency.package_id.clone(),
                    requirement,
                    registry: candidate.registry.to_owned(),
                    required_type: None,
                }));
            }
            let mut candidate_selected = state.selected.clone();
            candidate_selected.insert(package_id.clone(), candidate);
            let mut candidate_active = state.active.clone();
            candidate_active.insert(package_id);
            match Self::resolve_pending(
                context,
                ResolverState {
                    pending: candidate_pending,
                    selected: candidate_selected,
                    active: candidate_active,
                },
            ) {
                Ok(resolved) => return Ok(resolved),
                Err(error) => last_error = Some(error),
            }
        }
        Err(match last_error {
            Some(error) => error,
            None => PluginError::PackageUnavailable {
                package_id: request.package_id,
            }
            .into(),
        })
    }

    fn select_candidates<'index>(
        request: &PendingPackage,
        context: &ResolverContext<'index>,
    ) -> Result<Vec<SelectedPackage<'index>>, ComponentResolveError> {
        let mut candidates = Vec::new();
        for (index, packages) in context.indexes.iter().zip(&context.by_package) {
            if index.registry_id() != request.registry {
                continue;
            }
            let Some(entries) = packages.get(request.package_id.as_str()) else {
                continue;
            };
            for &entry in entries {
                let version = Version::parse(&entry.version).map_err(|_| {
                    PluginError::Invalid("registry package version is invalid".into())
                })?;
                if !request.requirement.matches(&version)
                    || request
                        .required_type
                        .is_some_and(|required| entry.metadata.package_type != required)
                    || !Self::compatible(&entry.engine_compatibility, context.engine_version)?
                    || !Self::compatible(&entry.protocol_compatibility, context.protocol_version)?
                    || !Self::compatible(&entry.metadata.abi_compatibility, context.engine_version)?
                    || !Self::compatible(
                        &entry.metadata.contract_compatibility,
                        context.protocol_version,
                    )?
                {
                    continue;
                }
                let mut artifacts = entry.artifacts.iter().filter(|artifact| {
                    (artifact.target_triple.as_deref() == Some(context.target)
                        || (artifact.lane == PluginArtifactLane::Wasm
                            && artifact.target_triple.is_none()))
                        && artifact.profile == context.project.execution_policy
                });
                let Some(artifact) = artifacts.next() else {
                    continue;
                };
                if artifacts.next().is_some() {
                    return Err(PluginError::AmbiguousArtifact {
                        package_id: entry.package_id.clone(),
                    }
                    .into());
                }
                Self::validate_permissions(
                    &entry.package_id,
                    context.target,
                    &artifact.permissions,
                    context.grants,
                )?;
                candidates.push((version, index, entry, artifact));
            }
        }
        candidates.sort_by(|left, right| right.0.cmp(&left.0));
        if candidates.is_empty() {
            return Err(PluginError::PackageUnavailable {
                package_id: request.package_id.clone(),
            }
            .into());
        }
        Ok(candidates
            .into_iter()
            .map(|(_, index, entry, artifact)| SelectedPackage {
                registry: index.registry_id(),
                index,
                entry,
                artifact,
            })
            .collect())
    }

    fn validate_adapter_packages(
        project: &ComponentProject,
        selected: &BTreeMap<String, SelectedPackage<'_>>,
    ) -> Result<(), PluginError> {
        for adapter in &project.adapters {
            let Some(request) = &adapter.package else {
                continue;
            };
            let package =
                selected
                    .get(&request.id)
                    .ok_or_else(|| PluginError::PackageUnavailable {
                        package_id: request.id.clone(),
                    })?;
            if package.entry.metadata.package_type != PluginPackageType::Adapter
                || package
                    .entry
                    .metadata
                    .adapter_descriptor
                    .as_ref()
                    .is_none_or(|descriptor| {
                        adapter.bindings.iter().any(|binding| {
                            !descriptor
                                .authorities
                                .iter()
                                .any(|authority| authority == binding.as_str())
                        })
                    })
            {
                return Err(PluginError::Invalid(
                    "adapter package does not declare its bound authorities".into(),
                ));
            }
        }
        Ok(())
    }

    fn compatible(requirement: &str, version: &Version) -> Result<bool, PluginError> {
        VersionReq::parse(requirement)
            .map(|requirement| requirement.matches(version))
            .map_err(|_| PluginError::Invalid("registry compatibility range is invalid".into()))
    }

    fn validate_permissions(
        package_id: &str,
        target: &str,
        required: &PluginPermissions,
        grants: &NormalizedPluginPermissions,
    ) -> Result<(), ComponentResolveError> {
        match required.normalized()?.missing_from(grants) {
            Some(missing) => Err(ComponentResolveError::MissingPermissions {
                package_id: package_id.to_owned(),
                target: target.to_owned(),
                missing: Box::new(missing),
            }),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "resolver/reference.rs"]
mod reference;

#[cfg(test)]
mod tests;

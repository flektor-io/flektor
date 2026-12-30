use ring::signature::ED25519 as SignatureED25519;
use ring::signature::UnparsedPublicKey as SignatureUnparsedPublicKey;
use std::io::Error as IoError;
use std::io::Result as IoResult;
mod consent;
mod installer;
mod manifest;
mod transitions;
pub use consent::PluginConsentStore;
pub use installer::*;
pub use manifest::*;
pub use transitions::{PluginTransition, PluginTransitionLedger, PluginTransitionState};

pub const COMPONENT_RUNNER_PACKAGE_ID: &str = "flektor.component-runner";

use crate::plugins::api::VerifiedPluginInstall;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat, Utc};
use flektor_plugin_sdk::ComponentExecutionPolicy;
pub use flektor_plugin_sdk::OperatorDescriptor;
use semver::{Version, VersionReq};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use thiserror::Error;
use url::Url;

#[derive(Debug, Error)]
pub enum PluginError {
    #[error("invalid plugin package: <redacted>")]
    Invalid(String),
    #[error("signature verification failed")]
    Signature,
    #[error("the plugin index belongs to another registry")]
    RegistryMismatch,
    #[error("the signing root has been revoked")]
    RootRevoked,
    #[error("the signing root has expired")]
    RootExpired,
    #[error(
        "index is expired; run `flektorctl components prepare --update` to use the current one, or start the prepared project in offline mode"
    )]
    Expired,
    #[error(
        "index sequence {received} is older than accepted sequence {accepted}; run `flektorctl components prepare --update` to use the current one, or start the prepared project in offline mode"
    )]
    Rollback { received: u64, accepted: u64 },
    #[error("index sequence {sequence} was already accepted with different signed bytes")]
    SequenceConflict { sequence: u64 },
    #[error("plugin package {package_id} has more than one compatible artifact")]
    AmbiguousArtifact { package_id: String },
    #[error(
        "plugin permissions require explicit consent for {package_id} major {package_major} ({permissions_hash})"
    )]
    ConsentRequired {
        package_id: String,
        package_major: u64,
        permissions_hash: String,
    },
    #[error("no compatible plugin package is available for {package_id}")]
    PackageUnavailable { package_id: String },
    #[error("plugin {package_id} is installed from <redacted> and requested from {requested_from}")]
    RegistryConflict {
        package_id: String,
        installed_from: String,
        requested_from: String,
    },
    #[error("plugin package identity {package_id}@{version}@{target_triple} is immutable")]
    ImmutablePackageIdentity {
        package_id: String,
        version: String,
        target_triple: String,
    },
    #[error(
        "plugin package {package_id}@{version} is pinned by {active_executions} active executions"
    )]
    PackagePinned {
        package_id: String,
        version: String,
        active_executions: usize,
    },
    #[error("plugin uninstallation cannot verify active execution pins without a Host query")]
    PinUsageUnavailable,
    #[error("first-party plugin trust material is not configured")]
    FirstPartyTrustUnavailable,
    #[error("installed plugin package is missing its artifact digest metadata")]
    InstalledArtifactDigestUnavailable,
    #[error("no verified active plugin provides operator {kind}")]
    OperatorUnavailable { kind: String },
    #[error(
        "PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED: native sidecars without a verified index are not admitted on {platform:?}"
    )]
    UntrustedSidecarUnsupported { platform: PluginInstallPlatformTier },
    #[error("plugin package {package_id} has no artifact for target {target_triple}")]
    UnsupportedTarget {
        package_id: String,
        target_triple: String,
    },
    #[error("safe mode disables plugin package installation")]
    SafeMode,
    #[error("plugin I/O: <redacted>")]
    Io(#[from] IoError),
    #[error("plugin serialization: <redacted>")]
    Serialization(#[from] serde_json::Error),
}

impl PluginError {
    #[must_use]
    pub const fn code(&self) -> Option<&'static str> {
        match self {
            Self::UntrustedSidecarUnsupported { .. } => {
                Some("PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED")
            }
            Self::FirstPartyTrustUnavailable => Some("PLUGIN_TRUST_UNAVAILABLE"),
            _ => None,
        }
    }

    #[must_use]
    pub const fn classification(&self) -> Option<&'static str> {
        match self {
            Self::UntrustedSidecarUnsupported { .. } => Some("unavailable"),
            Self::FirstPartyTrustUnavailable => Some("unavailable"),
            _ => None,
        }
    }

    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::UntrustedSidecarUnsupported { .. } | Self::FirstPartyTrustUnavailable
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PluginInstallPlatformTier {
    Full,
    TrustedOnly,
}

impl PluginInstallPlatformTier {
    #[must_use]
    pub const fn current() -> Self {
        #[cfg(target_os = "linux")]
        {
            Self::Full
        }
        #[cfg(not(target_os = "linux"))]
        {
            Self::TrustedOnly
        }
    }

    #[must_use]
    pub fn for_target(target_triple: &str) -> Self {
        if target_triple.contains("linux") {
            Self::Full
        } else {
            Self::TrustedOnly
        }
    }
}

/// Applies native sidecar trust requirements before an installation plan is accepted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PluginInstallAdmission {
    platform: PluginInstallPlatformTier,
}

impl PluginInstallAdmission {
    #[must_use]
    pub const fn new(platform: PluginInstallPlatformTier) -> Self {
        Self { platform }
    }

    #[must_use]
    pub const fn current() -> Self {
        Self::new(PluginInstallPlatformTier::current())
    }

    #[must_use]
    pub fn for_target(target_triple: &str) -> Self {
        Self::new(PluginInstallPlatformTier::for_target(target_triple))
    }

    pub fn plan_install(
        &self,
        lane: PluginArtifactLane,
        verified_index: bool,
    ) -> Result<(), PluginError> {
        if self.platform == PluginInstallPlatformTier::TrustedOnly
            && lane == PluginArtifactLane::Native
            && !verified_index
        {
            return Err(PluginError::UntrustedSidecarUnsupported {
                platform: self.platform,
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// A signed plugin catalog bound to one registry and a set of verified packages.
pub struct PluginIndex {
    pub schema: String,
    pub registry: String,
    pub sequence: u64,
    pub generated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub release: String,
    pub source_revision: String,
    #[serde(default)]
    pub revoked_roots: Vec<String>,
    #[serde(default)]
    pub next_roots: Vec<String>,
    pub packages: Vec<PluginIndexEntry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// A package entry whose namespace and operator kinds are unique in its registry.
pub struct PluginIndexEntry {
    pub package_id: String,
    pub namespace: String,
    pub version: String,
    pub engine_compatibility: String,
    pub protocol_compatibility: String,
    pub metadata: PluginPackageMetadata,
    pub artifacts: Vec<PluginArtifact>,
    pub permissions_hash: String,
    pub operator_descriptors_digest: String,
    pub operator_kinds: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginArtifact {
    #[serde(default)]
    pub lane: PluginArtifactLane,
    pub profile: ComponentExecutionPolicy,
    pub mode: PluginArtifactMode,
    #[serde(default)]
    pub target_triple: Option<String>,
    pub executable_path: String,
    pub executable_sha256: String,
    pub asset_name: String,
    pub download_url: String,
    #[serde(default)]
    pub mirror_urls: Vec<String>,
    pub sha256: String,
    pub compressed_size: u64,
    pub unpacked_size: u64,
    pub capabilities: Vec<String>,
    pub permissions: PluginPermissions,
    pub operator_descriptors_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginPackageMetadata {
    pub package_type: PluginPackageType,
    pub license: String,
    pub provenance: PluginProvenance,
    pub contract_compatibility: String,
    pub abi_compatibility: String,
    pub dependencies: Vec<PluginDependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter_descriptor: Option<PluginAdapterServiceDescriptor>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginAdapterServiceDescriptor {
    pub ports: Vec<String>,
    pub authorities: Vec<String>,
    #[serde(default)]
    pub atomic_groups: Vec<Vec<String>>,
    pub contract_version: u32,
    pub schema_version: u32,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub limits: BTreeMap<String, u64>,
    #[serde(default)]
    pub dependencies: Vec<String>,
}

impl PluginAdapterServiceDescriptor {
    pub(crate) fn validate(&self, package_id: &str) -> Result<(), PluginError> {
        let ports = self.ports.iter().collect::<BTreeSet<_>>();
        let authorities = self.authorities.iter().collect::<BTreeSet<_>>();
        let capabilities = self.capabilities.iter().collect::<BTreeSet<_>>();
        let dependencies = self.dependencies.iter().collect::<BTreeSet<_>>();
        if self.ports.is_empty()
            || self.ports.len() > 64
            || ports.len() != self.ports.len()
            || self.authorities.is_empty()
            || self.authorities.len() > 64
            || authorities.len() != self.authorities.len()
            || self.atomic_groups.len() > 64
            || self.contract_version == 0
            || self.schema_version == 0
            || self.capabilities.len() > 256
            || capabilities.len() != self.capabilities.len()
            || self.limits.len() > 128
            || self.limits.values().any(|limit| *limit == 0)
            || self.dependencies.len() > 64
            || dependencies.len() != self.dependencies.len()
            || dependencies
                .iter()
                .any(|dependency| dependency.as_str() == package_id)
            || self
                .ports
                .iter()
                .chain(self.authorities.iter())
                .chain(self.capabilities.iter())
                .chain(self.limits.keys())
                .chain(self.dependencies.iter())
                .any(|value| !Self::valid_atom(value))
        {
            return Err(PluginError::Invalid(
                "adapter service descriptor is invalid".into(),
            ));
        }
        let mut atomic_groups = BTreeSet::new();
        for group in &self.atomic_groups {
            let members = group.iter().collect::<BTreeSet<_>>();
            if group.len() < 2
                || group.len() > self.ports.len()
                || members.len() != group.len()
                || group.iter().any(|port| !ports.contains(port))
                || !atomic_groups.insert(members)
            {
                return Err(PluginError::Invalid(
                    "adapter service descriptor atomic groups are invalid".into(),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn normalize(&mut self) {
        self.ports.sort();
        self.authorities.sort();
        self.capabilities.sort();
        self.dependencies.sort();
        for group in &mut self.atomic_groups {
            group.sort();
        }
        self.atomic_groups.sort();
    }

    fn valid_atom(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':')
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginPackageType {
    Connector,
    Adapter,
    Runtime,
    Runner,
    Tool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginDependency {
    pub package_id: String,
    pub version_compatibility: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginArtifactMode {
    Sidecar,
    WasmComponent,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginArtifactLane {
    #[default]
    Native,
    Wasm,
}

impl PluginIndex {
    pub fn first_party(
        release: impl Into<String>,
        source_revision: impl Into<String>,
        generated_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
        packages: Vec<PluginIndexEntry>,
    ) -> Result<Self, PluginError> {
        Self::for_registry(
            "first-party",
            release,
            source_revision,
            generated_at,
            expires_at,
            packages,
        )
    }

    pub fn for_registry(
        registry: impl Into<String>,
        release: impl Into<String>,
        source_revision: impl Into<String>,
        generated_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
        packages: Vec<PluginIndexEntry>,
    ) -> Result<Self, PluginError> {
        Self::for_registry_at_sequence(
            registry,
            1,
            release,
            source_revision,
            generated_at,
            expires_at,
            packages,
        )
    }

    pub fn for_registry_at_sequence(
        registry: impl Into<String>,
        sequence: u64,
        release: impl Into<String>,
        source_revision: impl Into<String>,
        generated_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
        packages: Vec<PluginIndexEntry>,
    ) -> Result<Self, PluginError> {
        let index = Self {
            schema: "flektor.plugin-index/v1".into(),
            registry: registry.into(),
            sequence,
            generated_at,
            expires_at,
            release: release.into(),
            source_revision: source_revision.into(),
            revoked_roots: Vec::new(),
            next_roots: Vec::new(),
            packages,
        };
        index.validate()?;
        Ok(index)
    }

    pub fn validate(&self) -> Result<(), PluginError> {
        if self.schema != "flektor.plugin-index/v1" {
            return Err(PluginError::Invalid("unsupported index schema".into()));
        }
        if self.registry.trim().is_empty() {
            return Err(PluginError::Invalid("index registry is required".into()));
        }
        if self.release.trim().is_empty() {
            return Err(PluginError::Invalid("index release is required".into()));
        }
        if self.source_revision.trim().is_empty() {
            return Err(PluginError::Invalid(
                "index source revision is required".into(),
            ));
        }
        if self.sequence == 0 {
            return Err(PluginError::Invalid(
                "index sequence must be greater than zero".into(),
            ));
        }
        if self.generated_at >= self.expires_at {
            return Err(PluginError::Invalid(
                "index expiration must be later than generation".into(),
            ));
        }
        let mut packages = BTreeSet::new();
        let mut operator_kinds = BTreeMap::new();
        let mut asset_names = BTreeSet::new();
        for entry in &self.packages {
            validate_index_entry(entry, &mut packages, &mut operator_kinds)?;
            for artifact in &entry.artifacts {
                if !asset_names.insert(&artifact.asset_name) {
                    return Err(PluginError::Invalid(
                        "index contains a duplicate artifact asset name".into(),
                    ));
                }
            }
        }
        validate_index_dependencies(&self.packages)?;
        let mut revoked_roots = BTreeSet::new();
        for root in &self.revoked_roots {
            if root.trim().is_empty() || !revoked_roots.insert(root) {
                return Err(PluginError::Invalid(
                    "index contains an invalid or duplicate revoked root".into(),
                ));
            }
        }
        let mut next_roots = BTreeSet::new();
        for root in &self.next_roots {
            if root.trim().is_empty() || !next_roots.insert(root) {
                return Err(PluginError::Invalid(
                    "index contains an invalid or duplicate next root".into(),
                ));
            }
            if revoked_roots.contains(root) {
                return Err(PluginError::Invalid(
                    "index cannot both revoke and nominate a root".into(),
                ));
            }
        }
        Ok(())
    }
}

/// An index whose exact source bytes passed the configured signature and freshness checks.
///
/// Values are created only by [`PluginTrustStore::verify_index`]. The registry service accepts
/// this wrapper so that a parsed but unsigned [`PluginIndex`] cannot be represented as trusted.
#[derive(Clone, Debug)]
pub struct VerifiedPluginIndex {
    index: PluginIndex,
    registry_id: String,
    signed_by: String,
    payload_digest: String,
    signature: Vec<u8>,
}

impl VerifiedPluginIndex {
    /// Returns the parsed index that was authenticated by the trust store.
    pub fn index(&self) -> &PluginIndex {
        &self.index
    }

    /// Returns the registry identity whose rollback sequence was checked.
    pub fn registry_id(&self) -> &str {
        &self.registry_id
    }

    /// Returns the trust-root identifier that verified the signed index bytes.
    pub fn signed_by(&self) -> &str {
        &self.signed_by
    }

    /// Returns the SHA-256 digest of the exact index bytes authenticated by the trust store.
    pub fn payload_digest(&self) -> &str {
        &self.payload_digest
    }

    /// Returns the detached signature bytes authenticated with the index payload.
    pub fn signature_bytes(&self) -> &[u8] {
        &self.signature
    }

    pub(crate) fn from_trusted_verification(
        index: PluginIndex,
        registry_id: impl Into<String>,
        signed_by: impl Into<String>,
        payload_digest: impl Into<String>,
        signature: Vec<u8>,
    ) -> Self {
        Self {
            index,
            registry_id: registry_id.into(),
            signed_by: signed_by.into(),
            payload_digest: payload_digest.into(),
            signature,
        }
    }

    pub(crate) fn into_index(self) -> PluginIndex {
        self.index
    }

    #[cfg(test)]
    pub(crate) fn from_test_index(index: PluginIndex) -> Self {
        let registry_id = index.registry.clone();
        Self::from_trusted_verification(index, registry_id, "unit-test-root", "", Vec::new())
    }
}

fn validate_index_entry<'a>(
    entry: &'a PluginIndexEntry,
    packages: &mut BTreeSet<(&'a str, &'a str)>,
    operator_kinds: &mut BTreeMap<&'a str, &'a str>,
) -> Result<(), PluginError> {
    validate_path_component(&entry.package_id, "package_id")?;
    validate_path_component(&entry.namespace, "namespace")?;
    validate_path_component(&entry.version, "version")?;
    Version::parse(&entry.version).map_err(|_error| {
        PluginError::Invalid(format!(
            "index package version is not semantic: {error}",
            error = "<redacted>"
        ))
    })?;
    VersionReq::parse(&entry.engine_compatibility).map_err(|_error| {
        PluginError::Invalid(format!(
            "engine compatibility is invalid: {error}",
            error = "<redacted>"
        ))
    })?;
    VersionReq::parse(&entry.protocol_compatibility).map_err(|_error| {
        PluginError::Invalid(format!(
            "protocol compatibility is invalid: {error}",
            error = "<redacted>"
        ))
    })?;
    validate_package_metadata(&entry.metadata)?;
    if let Some(descriptor) = &entry.metadata.adapter_descriptor {
        descriptor.validate(&entry.package_id)?;
    }
    if !packages.insert((&entry.package_id, &entry.version)) {
        return Err(PluginError::Invalid(
            "index contains a duplicate package version".into(),
        ));
    }
    let mut entry_operator_kinds = BTreeSet::new();
    for kind in &entry.operator_kinds {
        let namespace_matches = kind.split_once(':').is_some_and(|(namespace, operator)| {
            !operator.is_empty() && namespace.eq_ignore_ascii_case(&entry.namespace)
        });
        if kind.trim().is_empty()
            || !entry_operator_kinds.insert(kind)
            || !namespace_matches
            || operator_kinds
                .insert(kind, &entry.package_id)
                .is_some_and(|package_id| package_id != entry.package_id)
        {
            return Err(PluginError::Invalid(
                "index contains an invalid or duplicate operator kind".into(),
            ));
        }
    }
    validate_sha256_digest(&entry.permissions_hash, "permissions hash")?;
    validate_sha256_digest(
        &entry.operator_descriptors_digest,
        "operator descriptors digest",
    )?;
    if entry.artifacts.is_empty() {
        return Err(PluginError::Invalid(
            "index package must contain at least one artifact".into(),
        ));
    }
    let mut targets = BTreeSet::new();
    for artifact in &entry.artifacts {
        validate_index_artifact(entry, artifact, &mut targets)?;
    }
    Ok(())
}

fn validate_index_artifact<'a>(
    entry: &PluginIndexEntry,
    artifact: &'a PluginArtifact,
    targets: &mut BTreeSet<(PluginArtifactLane, &'a str)>,
) -> Result<(), PluginError> {
    if let Some(target_triple) = &artifact.target_triple {
        validate_path_component(target_triple, "target_triple")?;
    } else if artifact.lane == PluginArtifactLane::Native {
        return Err(PluginError::Invalid(
            "native artifacts require target_triple".into(),
        ));
    }
    if !matches!(
        (artifact.lane, artifact.mode),
        (PluginArtifactLane::Native, PluginArtifactMode::Sidecar)
            | (PluginArtifactLane::Wasm, PluginArtifactMode::WasmComponent)
    ) {
        return Err(PluginError::Invalid(
            "artifact lane and execution mode do not match".into(),
        ));
    }
    validate_relative_path(&artifact.executable_path)?;
    if artifact.executable_path == "manifest.json" {
        return Err(PluginError::Invalid(
            "artifact executable cannot replace manifest.json".into(),
        ));
    }
    validate_sha256_digest(&artifact.executable_sha256, "executable digest")?;
    validate_path_component(&artifact.asset_name, "asset_name")?;
    validate_https_url(&artifact.download_url, "artifact download URL")?;
    let mut mirrors = BTreeSet::new();
    for mirror in &artifact.mirror_urls {
        validate_https_url(mirror, "artifact mirror URL")?;
        if mirror == &artifact.download_url || !mirrors.insert(mirror) {
            return Err(PluginError::Invalid(
                "artifact mirrors must be unique and distinct from the primary URL".into(),
            ));
        }
    }
    if artifact.compressed_size == 0 || artifact.unpacked_size == 0 {
        return Err(PluginError::Invalid(
            "artifact sizes must be greater than zero".into(),
        ));
    }
    validate_sha256_digest(&artifact.sha256, "artifact digest")?;
    validate_sha256_digest(
        &artifact.operator_descriptors_digest,
        "artifact operator descriptors digest",
    )?;
    if artifact.operator_descriptors_digest != entry.operator_descriptors_digest {
        return Err(PluginError::Invalid(
            "artifact descriptor digest does not match the package entry".into(),
        ));
    }
    if artifact.permissions.normalized_hash()? != entry.permissions_hash {
        return Err(PluginError::Invalid(
            "artifact permissions do not match the package entry".into(),
        ));
    }
    let mut capabilities = BTreeSet::new();
    if artifact
        .capabilities
        .iter()
        .any(|capability| capability.trim().is_empty() || !capabilities.insert(capability))
    {
        return Err(PluginError::Invalid(
            "artifact capabilities contain an empty or duplicate value".into(),
        ));
    }
    let target_key = artifact.target_triple.as_deref().unwrap_or("wasm");
    if !targets.insert((artifact.lane, target_key)) {
        return Err(PluginError::Invalid(
            "index contains duplicate artifacts for a target".into(),
        ));
    }
    Ok(())
}

fn validate_package_metadata(metadata: &PluginPackageMetadata) -> Result<(), PluginError> {
    if metadata.license.trim().is_empty()
        || metadata.license.contains('\n')
        || metadata.license.contains('\r')
    {
        return Err(PluginError::Invalid("package license is invalid".into()));
    }
    metadata.provenance.validate()?;
    VersionReq::parse(&metadata.contract_compatibility)
        .map_err(|_| PluginError::Invalid("contract compatibility is invalid".into()))?;
    VersionReq::parse(&metadata.abi_compatibility)
        .map_err(|_| PluginError::Invalid("ABI compatibility is invalid".into()))?;
    match (metadata.package_type, metadata.adapter_descriptor.as_ref()) {
        (PluginPackageType::Adapter, None) => {
            return Err(PluginError::Invalid(
                "adapter packages must declare an adapter service descriptor".into(),
            ));
        }
        (package_type, Some(_)) if package_type != PluginPackageType::Adapter => {
            return Err(PluginError::Invalid(
                "only adapter packages can declare an adapter service descriptor".into(),
            ));
        }
        _ => {}
    }
    let mut dependencies = BTreeSet::new();
    for dependency in &metadata.dependencies {
        validate_path_component(&dependency.package_id, "dependency package_id")?;
        VersionReq::parse(&dependency.version_compatibility)
            .map_err(|_| PluginError::Invalid("dependency version range is invalid".into()))?;
        if !dependencies.insert(&dependency.package_id) {
            return Err(PluginError::Invalid(
                "package contains a duplicate dependency".into(),
            ));
        }
    }
    Ok(())
}

fn validate_index_dependencies(packages: &[PluginIndexEntry]) -> Result<(), PluginError> {
    for package in packages {
        for dependency in &package.metadata.dependencies {
            let version = packages
                .iter()
                .filter(|candidate| candidate.package_id == dependency.package_id)
                .map(|candidate| Version::parse(&candidate.version))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| PluginError::Invalid("dependency version is invalid".into()))?;
            let requirement = VersionReq::parse(&dependency.version_compatibility)
                .map_err(|_| PluginError::Invalid("dependency version range is invalid".into()))?;
            if !version
                .iter()
                .any(|candidate| requirement.matches(candidate))
            {
                return Err(PluginError::Invalid(
                    "package dependency is missing a compatible indexed version".into(),
                ));
            }
        }
    }
    Ok(())
}

fn validate_https_url(value: &str, field: &str) -> Result<(), PluginError> {
    let parsed = Url::parse(value)
        .map_err(|_| PluginError::Invalid(format!("{field} must be an HTTPS URL")))?;
    if parsed.scheme() != "https"
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(PluginError::Invalid(format!(
            "{field} must be an HTTPS URL without credentials or fragment"
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Admission state applied to a configured plugin-index trust root.
pub enum RootStatus {
    #[default]
    Active,
    Revoked,
}

#[derive(Clone, Debug)]
/// Ed25519 trust material and its validity state for plugin-index verification.
pub struct TrustRoot {
    pub id: String,
    pub public_key: Vec<u8>,
    pub status: RootStatus,
    pub not_after: Option<DateTime<Utc>>,
}

impl TrustRoot {
    /// Loads the first-party trust bundle embedded in this SDK build.
    pub fn first_party_roots() -> Result<Vec<Self>, PluginError> {
        Self::configured_first_party_roots(include_str!("../../trust-roots/first-party.json"))
    }

    fn configured_first_party_roots(value: &str) -> Result<Vec<Self>, PluginError> {
        let roots = Self::from_first_party_document(value)?;
        if roots.is_empty() {
            return Err(PluginError::FirstPartyTrustUnavailable);
        }
        Ok(roots)
    }

    fn from_first_party_document(value: &str) -> Result<Vec<Self>, PluginError> {
        let document: FirstPartyRoots = serde_json::from_str(value)?;
        let mut roots = Vec::with_capacity(document.roots.len() + document.release_keys.len());
        let mut root_ids = BTreeSet::new();
        for root in document.roots {
            let public_key = Self::decode_first_party_key(&root.public_key, "root")?;
            if root.id.trim().is_empty() || !root_ids.insert(root.id.clone()) {
                return Err(PluginError::Invalid(
                    "first-party trust root IDs must be non-empty and unique".into(),
                ));
            }
            roots.push(Self {
                id: root.id,
                public_key,
                status: root.status,
                not_after: root.not_after,
            });
        }

        let root_count = roots.len();
        for release_key in document.release_keys {
            let public_key = Self::decode_first_party_key(&release_key.public_key, "release")?;
            if release_key.id.trim().is_empty() || !root_ids.insert(release_key.id.clone()) {
                return Err(PluginError::Invalid(
                    "first-party signing key IDs must be non-empty and unique".into(),
                ));
            }
            let issuer = roots[..root_count]
                .iter()
                .find(|root| root.id == release_key.root_id)
                .ok_or_else(|| {
                    PluginError::Invalid(
                        "first-party release key references an unknown trust root".into(),
                    )
                })?;
            let signature = STANDARD.decode(release_key.signature).map_err(|_| {
                PluginError::Invalid("first-party release key certificate is invalid".into())
            })?;
            let payload = Self::release_key_certificate_payload(
                &issuer.id,
                &release_key.id,
                &public_key,
                &release_key.not_after,
            );
            SignatureUnparsedPublicKey::new(&SignatureED25519, &issuer.public_key)
                .verify(&payload, &signature)
                .map_err(|_| {
                    PluginError::Invalid("first-party release key certificate is invalid".into())
                })?;
            let status = if issuer.status == RootStatus::Revoked
                || release_key.status == RootStatus::Revoked
            {
                RootStatus::Revoked
            } else {
                RootStatus::Active
            };
            let not_after = match &issuer.not_after {
                Some(root_expiry) => Some((*root_expiry).min(release_key.not_after)),
                None => Some(release_key.not_after),
            };
            roots.push(Self {
                id: release_key.id,
                public_key,
                status,
                not_after,
            });
        }
        Ok(roots)
    }

    fn decode_first_party_key(value: &str, kind: &str) -> Result<Vec<u8>, PluginError> {
        let public_key = STANDARD.decode(value).map_err(|_| {
            PluginError::Invalid(format!(
                "first-party {kind} Ed25519 key is invalid: <redacted>"
            ))
        })?;
        if public_key.len() != 32 {
            return Err(PluginError::Invalid(format!(
                "first-party {kind} Ed25519 keys must contain 32 bytes"
            )));
        }
        Ok(public_key)
    }

    fn release_key_certificate_payload(
        root_id: &str,
        key_id: &str,
        public_key: &[u8],
        not_after: &DateTime<Utc>,
    ) -> Vec<u8> {
        let expiry = not_after.to_rfc3339_opts(SecondsFormat::Secs, true);
        format!(
            "flektor.plugin-release-key/v1\n{root_id}\n{key_id}\n{}\n{expiry}",
            STANDARD.encode(public_key)
        )
        .into_bytes()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FirstPartyRoots {
    roots: Vec<FirstPartyRoot>,
    #[serde(default)]
    release_keys: Vec<FirstPartyReleaseKey>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FirstPartyRoot {
    id: String,
    public_key: String,
    #[serde(default)]
    status: RootStatus,
    not_after: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FirstPartyReleaseKey {
    id: String,
    public_key: String,
    root_id: String,
    signature: String,
    #[serde(default)]
    status: RootStatus,
    not_after: DateTime<Utc>,
}

#[derive(Clone, Debug, Default)]
pub struct PluginTrustStore {
    pub(crate) roots: Vec<TrustRoot>,
    pub(crate) ledger: TrustLedger,
    pub(crate) ledger_path: Option<PathBuf>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TrustLedger {
    pub(crate) schema: String,
    pub(crate) sequences: BTreeMap<String, u64>,
    pub(crate) sequence_digests: BTreeMap<String, String>,
    pub(crate) revoked_roots: BTreeSet<String>,
}

impl TrustLedger {
    const SCHEMA: &'static str = "flektor.plugin-trust-ledger/v1";

    fn empty() -> Self {
        Self {
            schema: Self::SCHEMA.into(),
            sequences: BTreeMap::new(),
            sequence_digests: BTreeMap::new(),
            revoked_roots: BTreeSet::new(),
        }
    }

    pub(crate) fn load(path: &Path) -> Result<Self, PluginError> {
        let bytes = fs::read(path)?;
        let ledger = serde_json::from_slice::<Self>(&bytes)?;
        if ledger.schema != Self::SCHEMA {
            Err(PluginError::Invalid(
                "unsupported plugin trust ledger schema".into(),
            ))
        } else {
            Ok(ledger)
        }
    }

    /// Stores this ledger together with what other Hosts accepted since it was loaded.
    pub(crate) fn persist(&mut self, path: &Path) -> Result<(), PluginError> {
        self.persist_with_rename(path, |source, destination| fs::rename(source, destination))
    }

    pub(crate) fn persist_with_rename<F>(
        &mut self,
        path: &Path,
        rename: F,
    ) -> Result<(), PluginError>
    where
        F: FnOnce(&Path, &Path) -> IoResult<()>,
    {
        let _lock = InterprocessLock::acquire(&path.with_extension("lock"))?;
        if path.exists() {
            self.merge(Self::load(path)?)?;
        }
        let bytes = serde_json::to_vec(self)?;
        let temporary = path.with_extension("tmp");
        let mut file = fs::File::create(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        rename(&temporary, path)?;
        #[cfg(unix)]
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            #[cfg(unix)]
            fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }

    fn merge(&mut self, stored: Self) -> Result<(), PluginError> {
        for (registry_id, sequence) in stored.sequences {
            let stored_digest = stored.sequence_digests.get(&registry_id);
            let own_sequence = self.sequences.get(&registry_id).copied();
            if own_sequence.is_some_and(|own| own > sequence) {
                continue;
            }
            if own_sequence == Some(sequence)
                && let Some(own_digest) = self.sequence_digests.get(&registry_id)
                && stored_digest.is_some_and(|digest| digest != own_digest)
            {
                return Err(PluginError::SequenceConflict { sequence });
            }
            if let Some(digest) = stored_digest {
                self.sequence_digests
                    .insert(registry_id.clone(), digest.clone());
            } else if own_sequence != Some(sequence) {
                self.sequence_digests.remove(&registry_id);
            }
            self.sequences.insert(registry_id, sequence);
        }
        self.revoked_roots.extend(stored.revoked_roots);
        Ok(())
    }
}

/// An exclusive lock between processes, released when it is dropped.
#[derive(Debug)]
pub(crate) struct InterprocessLock {
    _file: fs::File,
}

impl InterprocessLock {
    pub(crate) fn acquire(path: &Path) -> Result<Self, PluginError> {
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.lock()?;
        Ok(Self { _file: file })
    }
}

impl Default for TrustLedger {
    fn default() -> Self {
        Self::empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PackageSelector {
    pub package_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

impl PackageSelector {
    pub fn parse(value: &str) -> Result<Self, PluginError> {
        let (package_id, version) = match value.split_once('@') {
            Some((package_id, version)) => (package_id, Some(version)),
            None => (value, None),
        };
        validate_path_component(package_id, "package_id")?;
        let version = match version {
            Some(version) if !version.is_empty() => {
                Version::parse(version).map_err(|_error| {
                    PluginError::Invalid(format!(
                        "selected package version is not semantic: {error}",
                        error = "<redacted>"
                    ))
                })?;
                Some(version.to_owned())
            }
            Some(_) | None => None,
        };
        if value.matches('@').count() > 1 || (value.contains('@') && version.is_none()) {
            return Err(PluginError::Invalid(
                "package selector must use package_id or package_id@version".into(),
            ));
        }
        Ok(Self {
            package_id: package_id.to_owned(),
            version,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RegistryMode {
    #[default]
    Online,
    Offline,
    Private,
    Mirror,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstallRequest {
    pub package: PackageSelector,
    #[serde(default)]
    pub mode: RegistryMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_permissions_hash: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ConsentDisposition {
    Reused,
    AcceptedByHash,
    RequiresInteractiveConfirmation,
}

#[derive(Clone, Debug)]
pub struct InstallPlan {
    pub package: PluginIndexEntry,
    pub artifact: PluginArtifact,
    pub mode: RegistryMode,
    pub consent_key: PluginConsentKey,
    pub registry_id: String,
    pub consent: ConsentDisposition,
    pub consent_disclosure: Option<ConsentDisclosure>,
}

impl InstallPlan {
    pub fn confirm(self) -> Result<ConfirmedInstall, PluginError> {
        match self.consent {
            ConsentDisposition::Reused => {
                let consent_for_install = PluginConsent::approved_with_disclosure(
                    self.consent_key.clone(),
                    self.consent_disclosure,
                    self.registry_id.clone(),
                );
                Ok(ConfirmedInstall {
                    plan: self,
                    consent_for_install,
                    consent_to_persist: None,
                })
            }
            ConsentDisposition::AcceptedByHash => {
                let consent_for_install = PluginConsent::approved_with_disclosure(
                    self.consent_key.clone(),
                    self.consent_disclosure,
                    self.registry_id.clone(),
                );
                Ok(ConfirmedInstall {
                    plan: self,
                    consent_to_persist: Some(consent_for_install.clone()),
                    consent_for_install,
                })
            }
            ConsentDisposition::RequiresInteractiveConfirmation => {
                Err(PluginError::ConsentRequired {
                    package_id: self.consent_key.package_id.clone(),
                    package_major: self.consent_key.package_major,
                    permissions_hash: self.consent_key.normalized_permissions_sha256,
                })
            }
        }
    }

    pub fn confirm_interactively(self) -> ConfirmedInstall {
        let consent_for_install = PluginConsent::approved_with_disclosure(
            self.consent_key.clone(),
            self.consent_disclosure,
            self.registry_id.clone(),
        );
        let consent_to_persist = match self.consent {
            ConsentDisposition::Reused => None,
            ConsentDisposition::AcceptedByHash
            | ConsentDisposition::RequiresInteractiveConfirmation => {
                Some(consent_for_install.clone())
            }
        };
        ConfirmedInstall {
            plan: self,
            consent_for_install,
            consent_to_persist,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ConfirmedInstall {
    plan: InstallPlan,
    consent_for_install: PluginConsent,
    consent_to_persist: Option<PluginConsent>,
}

impl ConfirmedInstall {
    pub fn package(&self) -> &PluginIndexEntry {
        &self.plan.package
    }

    pub fn artifact(&self) -> &PluginArtifact {
        &self.plan.artifact
    }

    pub fn consent_to_persist(&self) -> Option<&PluginConsent> {
        self.consent_to_persist.as_ref()
    }

    pub fn version_ref(&self) -> Result<PluginVersionRef, PluginError> {
        PluginVersionRef::new(
            self.plan.package.package_id.clone(),
            self.plan.package.version.clone(),
            self.plan
                .artifact
                .target_triple
                .clone()
                .unwrap_or_else(|| "wasm32-wasi".into()),
        )
    }

    pub fn install(
        &self,
        installer: &PluginInstaller,
        archive: &[u8],
    ) -> Result<PathBuf, PluginError> {
        installer.install_indexed_tar_zst_with_consent_from_registry(
            &self.plan.package,
            &self.plan.artifact,
            archive,
            Some(&self.consent_for_install),
            &self.plan.registry_id,
        )
    }

    pub fn install_with_trust(
        &self,
        installer: &PluginInstaller,
        archive: &[u8],
    ) -> Result<(PathBuf, VerifiedPluginInstall), PluginError> {
        installer.install_indexed_tar_zst_with_consent_and_trust(
            &self.plan.package,
            &self.plan.artifact,
            archive,
            Some(&self.consent_for_install),
            &self.plan.registry_id,
        )
    }
}

#[derive(Clone, Debug)]
pub struct PluginRegistryService {
    index: PluginIndex,
    registry_id: String,
    target_triple: String,
    engine_version: Version,
    protocol_version: Version,
    consented: BTreeMap<(String, PluginConsentKey), PluginConsent>,
    safe_mode: bool,
}

impl PluginRegistryService {
    /// Creates a registry only from an index authenticated by [`PluginTrustStore`].
    ///
    /// The verified wrapper is produced by [`PluginTrustStore::verify_index`], which binds the
    /// index to the signature bytes, expiration check, and registry sequence ledger. The service
    /// then validates target and version requirements before planning package selection or
    /// permission consent.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Invalid`] when target, engine, or protocol versions are malformed.
    ///
    /// # Panics
    ///
    /// This method does not panic for invalid version strings.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use crate::plugin_manager::{
    ///     PluginError, PluginRegistryService, VerifiedPluginIndex,
    /// };
    ///
    /// fn build_registry(index: VerifiedPluginIndex) -> Result<PluginRegistryService, PluginError> {
    ///     PluginRegistryService::from_verified_index(
    ///         index,
    ///         "x86_64-unknown-linux-gnu",
    ///         "1.0.0",
    ///         "1.0.0",
    ///     )
    /// }
    /// ```
    pub fn from_verified_index(
        index: VerifiedPluginIndex,
        target_triple: impl Into<String>,
        engine_version: &str,
        protocol_version: &str,
    ) -> Result<Self, PluginError> {
        let registry_id = index.registry_id().to_owned();
        let index = index.into_index();
        let target_triple = target_triple.into();
        validate_path_component(&target_triple, "target_triple")?;
        let engine_version = Version::parse(engine_version).map_err(|_error| {
            PluginError::Invalid(format!(
                "engine version is not semantic: {error}",
                error = "<redacted>"
            ))
        })?;
        let protocol_version = Version::parse(protocol_version).map_err(|_error| {
            PluginError::Invalid(format!(
                "protocol version is not semantic: {error}",
                error = "<redacted>"
            ))
        })?;
        Ok(Self {
            index,
            registry_id,
            target_triple,
            engine_version,
            protocol_version,
            consented: BTreeMap::new(),
            safe_mode: false,
        })
    }

    pub fn with_safe_mode(mut self, safe_mode: bool) -> Self {
        self.safe_mode = safe_mode;
        self
    }

    pub fn replace_consents(&mut self, consents: impl IntoIterator<Item = PluginConsent>) {
        self.consented = consents
            .into_iter()
            .map(|consent| ((consent.registry.clone(), consent.key.clone()), consent))
            .collect();
    }

    pub fn consent_key_for(
        &self,
        selector: &PackageSelector,
    ) -> Result<PluginConsentKey, PluginError> {
        let requested_version = selector
            .version
            .as_deref()
            .map(Version::parse)
            .transpose()
            .map_err(|_error| {
                PluginError::Invalid(format!(
                    "selected package version is not semantic: {error}",
                    error = "<redacted>"
                ))
            })?;
        let mut candidates = Vec::new();
        for entry in &self.index.packages {
            if entry.package_id != selector.package_id {
                continue;
            }
            let version = Version::parse(&entry.version).map_err(|_error| {
                PluginError::Invalid(format!(
                    "index package version is not semantic: {error}",
                    error = "<redacted>"
                ))
            })?;
            if requested_version
                .as_ref()
                .is_some_and(|wanted| wanted != &version)
            {
                continue;
            }
            let engine = VersionReq::parse(&entry.engine_compatibility).map_err(|_error| {
                PluginError::Invalid(format!(
                    "engine compatibility is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
            let protocol = VersionReq::parse(&entry.protocol_compatibility).map_err(|_error| {
                PluginError::Invalid(format!(
                    "protocol compatibility is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
            if engine.matches(&self.engine_version) && protocol.matches(&self.protocol_version) {
                candidates.push((version, entry));
            }
        }
        candidates.sort_by(|left, right| left.0.cmp(&right.0));
        let Some((_, package)) = candidates.pop() else {
            return Err(PluginError::PackageUnavailable {
                package_id: selector.package_id.clone(),
            });
        };
        PluginConsentKey::for_index(package)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn plan_install(&self, request: InstallRequest) -> Result<InstallPlan, PluginError> {
        if self.safe_mode {
            return Err(PluginError::SafeMode);
        }
        if self.index.expires_at <= Utc::now() {
            return Err(PluginError::Expired);
        }
        let requested_version = request
            .package
            .version
            .as_deref()
            .map(Version::parse)
            .transpose()
            .map_err(|_error| {
                PluginError::Invalid(format!(
                    "selected package version is not semantic: {error}",
                    error = "<redacted>"
                ))
            })?;
        let package =
            self.select_index_package(&request.package.package_id, requested_version.as_ref())?;
        let mut matching_artifacts = package.artifacts.iter().filter(|artifact| {
            artifact.target_triple.as_deref() == Some(self.target_triple.as_str())
                || (artifact.lane == PluginArtifactLane::Wasm && artifact.target_triple.is_none())
        });
        let Some(artifact) = matching_artifacts.next() else {
            return Err(PluginError::UnsupportedTarget {
                package_id: package.package_id.clone(),
                target_triple: self.target_triple.clone(),
            });
        };
        if matching_artifacts.next().is_some() {
            return Err(PluginError::AmbiguousArtifact {
                package_id: package.package_id.clone(),
            });
        }
        let artifact = artifact.clone();
        PluginInstallAdmission::for_target(&self.target_triple)
            .plan_install(artifact.lane, true)?;
        let consent_key = PluginConsentKey::for_index(package)?;
        let consent_disclosure = ConsentDisclosure::for_target(&self.target_triple);
        let consent_is_reusable = self.consented.iter().any(|((registry_id, key), consent)| {
            registry_id == &self.registry_id
                && key == &consent_key
                && consent.disclosure == consent_disclosure
        });
        let consent = if consent_is_reusable {
            ConsentDisposition::Reused
        } else if let Some(accepted) = request.accepted_permissions_hash.as_deref() {
            if accepted != consent_key.normalized_permissions_sha256 {
                return Err(PluginError::Invalid(
                    "accepted permissions hash does not match the selected package".into(),
                ));
            }
            if consent_disclosure.is_some() {
                ConsentDisposition::RequiresInteractiveConfirmation
            } else {
                ConsentDisposition::AcceptedByHash
            }
        } else {
            ConsentDisposition::RequiresInteractiveConfirmation
        };
        Ok(InstallPlan {
            package: package.clone(),
            artifact,
            mode: request.mode,
            consent_key,
            registry_id: self.registry_id.clone(),
            consent,
            consent_disclosure,
        })
    }

    fn select_index_package(
        &self,
        package_id: &str,
        requested_version: Option<&Version>,
    ) -> Result<&PluginIndexEntry, PluginError> {
        let mut candidates = Vec::new();
        for entry in &self.index.packages {
            if entry.package_id != package_id {
                continue;
            }
            let version = Version::parse(&entry.version).map_err(|_error| {
                PluginError::Invalid(format!(
                    "index package version is not semantic: {error}",
                    error = "<redacted>"
                ))
            })?;
            if requested_version.is_some_and(|wanted| wanted != &version) {
                continue;
            }
            let engine = VersionReq::parse(&entry.engine_compatibility).map_err(|_error| {
                PluginError::Invalid(format!(
                    "engine compatibility is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
            let protocol = VersionReq::parse(&entry.protocol_compatibility).map_err(|_error| {
                PluginError::Invalid(format!(
                    "protocol compatibility is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
            if engine.matches(&self.engine_version) && protocol.matches(&self.protocol_version) {
                candidates.push((version, entry));
            }
        }
        candidates.sort_by(|left, right| left.0.cmp(&right.0));
        let Some((_, package)) = candidates.pop() else {
            return Err(PluginError::PackageUnavailable {
                package_id: package_id.to_owned(),
            });
        };
        Ok(package)
    }
}

#[cfg(test)]
mod tests;

//! Strict project and lock contracts for reproducible component selection.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semver::{Version, VersionReq};
use serde::{Deserialize, Serialize};
use serde_json::{Value, from_str, json, to_value, to_vec};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process;
use std::str;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use url::Url;

use super::bootstrap::{ComponentBootstrap, PreparedComponent};
use crate::plugin_manager::manager::{
    PluginAdapterServiceDescriptor, PluginConsentKey, PluginConsentStore, PluginError,
    PluginPermissions,
};
pub use crate::plugins::api::ComponentExecutionPolicy;

const MAX_PROJECT_BYTES: u64 = 1_048_576;
const MAX_LOCK_BYTES: u64 = 8_388_608;
static LOCK_TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentBootstrapOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub component_cache: Option<PathBuf>,
    #[serde(default)]
    pub offline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub component_lock: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consent_store: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_root: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

impl ComponentBootstrapOptions {
    pub fn validate(&self) -> Result<(), PluginError> {
        if self
            .project
            .as_ref()
            .is_some_and(|path| path.as_os_str().to_string_lossy().trim().is_empty())
            || self
                .component_cache
                .as_ref()
                .is_some_and(|path| path.as_os_str().to_string_lossy().trim().is_empty())
            || self
                .component_lock
                .as_ref()
                .is_some_and(|path| path.as_os_str().to_string_lossy().trim().is_empty())
            || self
                .consent_store
                .as_ref()
                .is_some_and(|path| path.as_os_str().to_string_lossy().trim().is_empty())
            || self
                .install_root
                .as_ref()
                .is_some_and(|path| path.as_os_str().to_string_lossy().trim().is_empty())
            || self
                .target
                .as_deref()
                .is_some_and(|target| target.trim().is_empty())
        {
            return Err(PluginError::Invalid(
                "bootstrap paths must not be empty".into(),
            ));
        }
        Ok(())
    }

    pub fn normalize_project(&self) -> Result<Option<ComponentProject>, PluginError> {
        self.validate()?;
        self.project
            .as_deref()
            .map(ComponentProject::read_from_path)
            .transpose()
    }

    pub fn prepare_components(&self) -> Result<Vec<PreparedComponent>, PluginError> {
        ComponentBootstrap::prepare_components(self)
    }

    pub fn prepare_components_until(
        &self,
        deadline: Instant,
    ) -> Result<Vec<PreparedComponent>, PluginError> {
        ComponentBootstrap::prepare_components_until(self, deadline)
    }
}

/// Selects a versioned Host capability profile for a component project.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentProject {
    pub schema_version: u32,
    pub runtime: ComponentRuntime,
    pub packages: Vec<ComponentPackageRequest>,
    pub execution_policy: ComponentExecutionPolicy,
    pub permissions: ComponentProjectPermissions,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub registries: Vec<ComponentRegistry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_profile: Option<ComponentHostProfileSelection>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub adapters: Vec<ComponentAdapterDeclaration>,
}

impl ComponentProject {
    pub fn parse_json(input: &str) -> Result<Self, PluginError> {
        if input.len() as u64 > MAX_PROJECT_BYTES {
            return Err(PluginError::Invalid(
                "component project exceeds its size limit".into(),
            ));
        }
        let mut project: Self = from_str(input)
            .map_err(|_| PluginError::Invalid("component project is invalid".into()))?;
        project.validate()?;
        project.normalize()?;
        Ok(project)
    }

    pub fn read_from_path(path: &Path) -> Result<Self, PluginError> {
        let metadata = fs::metadata(path)
            .map_err(|_| PluginError::Invalid("component project could not be read".into()))?;
        if !metadata.is_file() || metadata.len() > MAX_PROJECT_BYTES {
            return Err(PluginError::Invalid(
                "component project exceeds its size limit".into(),
            ));
        }
        let bytes = fs::read(path)
            .map_err(|_| PluginError::Invalid("component project could not be read".into()))?;
        let input = str::from_utf8(&bytes)
            .map_err(|_| PluginError::Invalid("component project is invalid".into()))?;
        Self::parse_json(input)
    }

    pub fn validate(&self) -> Result<(), PluginError> {
        if self.schema_version != 1 {
            return Err(PluginError::Invalid(
                "unsupported component project schema version".into(),
            ));
        }
        self.runtime.validate()?;
        self.permissions.validate()?;
        let mut package_ids = BTreeSet::new();
        for package in &self.packages {
            package.validate()?;
            if !package_ids.insert(package.id.as_str()) {
                return Err(PluginError::Invalid(
                    "component project contains duplicate package ids".into(),
                ));
            }
        }
        let mut registry_ids = BTreeSet::new();
        for registry in &self.registries {
            registry.validate()?;
            if !registry_ids.insert(registry.id.as_str()) {
                return Err(PluginError::Invalid(
                    "component project contains duplicate registry ids".into(),
                ));
            }
        }
        for package in &self.packages {
            if let Some(registry) = package.registry.as_deref()
                && registry != "official"
                && !registry_ids.contains(registry)
            {
                return Err(PluginError::Invalid(
                    "component package references an undeclared registry".into(),
                ));
            }
        }
        if let Some(host_profile) = &self.host_profile {
            host_profile.validate()?;
        }
        if !self.adapters.is_empty() && self.host_profile.is_none() {
            return Err(PluginError::Invalid(
                "adapter declarations require an explicit Host profile".into(),
            ));
        }
        let mut adapter_instances = BTreeSet::new();
        let mut adapter_bindings = BTreeSet::new();
        for adapter in &self.adapters {
            adapter.validate()?;
            if adapter
                .package
                .as_ref()
                .is_some_and(|package| package_ids.contains(package.id.as_str()))
            {
                return Err(PluginError::Invalid(
                    "adapter package id conflicts with a workflow package".into(),
                ));
            }
            if let Some(registry) = adapter
                .package
                .as_ref()
                .and_then(|package| package.registry.as_deref())
                && registry != "official"
                && !registry_ids.contains(registry)
            {
                return Err(PluginError::Invalid(
                    "adapter package references an undeclared registry".into(),
                ));
            }
            if !adapter_instances.insert(adapter.instance.as_str()) {
                return Err(PluginError::Invalid(
                    "component project contains duplicate adapter instances".into(),
                ));
            }
            for binding in &adapter.bindings {
                if !adapter_bindings.insert(*binding) {
                    return Err(PluginError::Invalid(
                        "component authority is bound by multiple adapters".into(),
                    ));
                }
            }
        }
        if let Some(host_profile) = &self.host_profile {
            let required = host_profile.id.required_adapter_authorities();
            if !required.is_subset(&adapter_bindings) {
                return Err(PluginError::Invalid(
                    "adapter declarations do not cover the selected Host profile".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn canonical_json(&self) -> Result<Vec<u8>, PluginError> {
        let mut normalized = self.clone();
        normalized.validate()?;
        normalized.normalize()?;
        let value = to_value(normalized)
            .map_err(|_| PluginError::Invalid("component project cannot be encoded".into()))?;
        to_vec(&value)
            .map_err(|_| PluginError::Invalid("component project cannot be encoded".into()))
    }

    pub fn digest(&self) -> Result<String, PluginError> {
        Ok(Self::sha256_digest(&self.canonical_json()?))
    }

    fn normalize(&mut self) -> Result<(), PluginError> {
        self.runtime.version = Version::parse(&self.runtime.version)
            .map_err(|_| PluginError::Invalid("runtime version must be exact SemVer".into()))?
            .to_string();
        for package in &mut self.packages {
            package.version =
                ComponentPackageRequest::normalize_version_requirement(&package.version)?;
        }
        self.packages.sort_by(|left, right| left.id.cmp(&right.id));
        self.registries
            .sort_by(|left, right| left.id.cmp(&right.id));
        self.adapters
            .sort_by(|left, right| left.instance.cmp(&right.instance));
        for adapter in &mut self.adapters {
            adapter.normalize()?;
        }
        for registry in &mut self.registries {
            registry
                .trust_keys
                .sort_by(|left, right| left.key_id.cmp(&right.key_id));
            registry.mirrors.sort();
        }
        self.permissions = self.permissions.normalized()?;
        Ok(())
    }
}

/// Selects a versioned Host profile for project composition.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentHostProfileSelection {
    pub id: ComponentHostProfileId,
    pub version: u32,
}

impl ComponentHostProfileSelection {
    fn validate(&self) -> Result<(), PluginError> {
        if self.version != self.id.version() {
            return Err(PluginError::Invalid(
                "host profile version is incompatible".into(),
            ));
        }
        Ok(())
    }
}

/// Names a Host profile version supported by the component project contract.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ComponentHostProfileId {
    Stateless,
    DurableProduction,
}

impl ComponentHostProfileId {
    const fn version(self) -> u32 {
        1
    }

    fn required_adapter_authorities(self) -> BTreeSet<ComponentAdapterAuthority> {
        match self {
            Self::Stateless => BTreeSet::new(),
            Self::DurableProduction => BTreeSet::from([
                ComponentAdapterAuthority::ExecutionAuthority,
                ComponentAdapterAuthority::InternalQueue,
            ]),
        }
    }
}

/// Selects an adapter service package prepared for the current target.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentAdapterDeclaration {
    pub instance: String,
    pub bindings: Vec<ComponentAdapterAuthority>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package: Option<ComponentAdapterPackage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<ComponentAdapterEndpoint>,
    #[serde(default)]
    pub config: BTreeMap<String, Value>,
    #[serde(default)]
    pub secret_refs: BTreeMap<String, String>,
}

impl ComponentAdapterDeclaration {
    fn validate(&self) -> Result<(), PluginError> {
        ComponentProject::validate_identifier(&self.instance, "adapter instance")?;
        if self.bindings.is_empty() || self.bindings.len() > 64 {
            return Err(PluginError::Invalid(
                "adapter bindings must contain between 1 and 64 authorities".into(),
            ));
        }
        let mut bindings = BTreeSet::new();
        for binding in &self.bindings {
            if !bindings.insert(*binding) {
                return Err(PluginError::Invalid(
                    "adapter contains duplicate authority bindings".into(),
                ));
            }
        }
        match (&self.package, &self.endpoint) {
            (Some(package), None) => package.validate()?,
            (None, Some(endpoint)) => endpoint.validate()?,
            _ => {
                return Err(PluginError::Invalid(
                    "adapter must select exactly one local package or remote endpoint".into(),
                ));
            }
        }
        for (name, value) in &self.config {
            if ComponentPackageRequest::looks_sensitive(name) {
                return Err(PluginError::Invalid(
                    "adapter config must use secretRefs for secret material".into(),
                ));
            }
            ComponentPackageRequest::validate_non_secret_config(value)?;
        }
        if self
            .secret_refs
            .values()
            .any(|reference| reference.trim().is_empty())
        {
            return Err(PluginError::Invalid(
                "adapter secret references must not be empty".into(),
            ));
        }
        Ok(())
    }

    fn normalize(&mut self) -> Result<(), PluginError> {
        self.bindings.sort();
        if let Some(package) = &mut self.package {
            package.normalize()?;
        }
        Ok(())
    }
}

/// Names one provider authority from the reviewed port-profile inventory.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub enum ComponentAdapterAuthority {
    ExecutionAuthority,
    InternalQueue,
    DistributedControl,
    Objects,
    Catalogs,
}

impl ComponentAdapterAuthority {
    /// Returns the canonical family name from the port-profile inventory.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExecutionAuthority => "ExecutionAuthority",
            Self::InternalQueue => "InternalQueue",
            Self::DistributedControl => "DistributedControl",
            Self::Objects => "Objects",
            Self::Catalogs => "Catalogs",
        }
    }
}

/// Identifies an already-operated remote service and its authenticated contract.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentAdapterPackage {
    pub id: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry: Option<String>,
}

impl ComponentAdapterPackage {
    fn validate(&self) -> Result<(), PluginError> {
        ComponentProject::validate_identifier(&self.id, "adapter package id")?;
        ComponentPackageRequest::normalize_version_requirement(&self.version)?;
        if self.registry.as_deref().is_some_and(|registry| {
            registry != "official" && !ComponentProject::is_valid_identifier(registry)
        }) {
            return Err(PluginError::Invalid(
                "adapter registry id is invalid".into(),
            ));
        }
        Ok(())
    }

    fn normalize(&mut self) -> Result<(), PluginError> {
        self.version = ComponentPackageRequest::normalize_version_requirement(&self.version)?;
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentAdapterEndpoint {
    pub url: String,
    pub expected_identity: String,
    pub contract_version: u32,
    pub schema_version: u32,
    pub auth_ref: String,
}

impl ComponentAdapterEndpoint {
    fn validate(&self) -> Result<(), PluginError> {
        ComponentProject::validate_https_url(&self.url, "adapter endpoint")?;
        ComponentProject::validate_identifier(&self.expected_identity, "adapter identity")?;
        if self.contract_version == 0 || self.schema_version == 0 {
            return Err(PluginError::Invalid(
                "adapter contract and schema versions must be positive".into(),
            ));
        }
        let auth_reference = self
            .auth_ref
            .strip_prefix("secret:")
            .or_else(|| self.auth_ref.strip_prefix("@secret."));
        if auth_reference.is_none_or(str::is_empty)
            || self
                .auth_ref
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        {
            return Err(PluginError::Invalid(
                "adapter endpoint authentication must use a secret reference".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentRuntime {
    pub version: String,
    pub profile: ComponentRuntimeProfile,
}

impl ComponentRuntime {
    fn validate(&self) -> Result<(), PluginError> {
        Version::parse(&self.version)
            .map(|_| ())
            .map_err(|_| PluginError::Invalid("runtime version must be exact SemVer".into()))
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComponentRuntimeProfile {
    Runtime,
    Service,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentProjectPermissions {
    #[serde(default)]
    pub network: Vec<String>,
    #[serde(default)]
    pub filesystem_read: Vec<String>,
    #[serde(default)]
    pub filesystem_write: Vec<String>,
    #[serde(default)]
    pub environment: Vec<String>,
    #[serde(default)]
    pub subprocess: bool,
    #[serde(default)]
    pub secrets: Vec<String>,
}

impl ComponentProjectPermissions {
    fn validate(&self) -> Result<(), PluginError> {
        self.as_plugin_permissions().normalized().map(|_| ())
    }

    fn normalized(&self) -> Result<Self, PluginError> {
        let normalized = self.as_plugin_permissions().normalized()?;
        Ok(Self {
            network: normalized.network,
            filesystem_read: normalized.filesystem_read,
            filesystem_write: normalized.filesystem_write,
            environment: normalized.environment,
            subprocess: normalized.subprocess,
            secrets: normalized.secrets,
        })
    }

    pub(super) fn as_plugin_permissions(&self) -> PluginPermissions {
        PluginPermissions {
            network: self.network.clone(),
            filesystem_read: self.filesystem_read.clone(),
            filesystem_write: self.filesystem_write.clone(),
            environment: self.environment.clone(),
            subprocess: self.subprocess,
            secrets: self.secrets.clone(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentPackageRequest {
    pub id: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry: Option<String>,
    #[serde(default)]
    pub config: BTreeMap<String, Value>,
    #[serde(default)]
    pub secret_refs: BTreeMap<String, String>,
}

impl ComponentPackageRequest {
    fn validate(&self) -> Result<(), PluginError> {
        ComponentProject::validate_identifier(&self.id, "component package id")?;
        Self::normalize_version_requirement(&self.version)?;
        if self.registry.as_deref().is_some_and(|registry| {
            registry != "official" && !ComponentProject::is_valid_identifier(registry)
        }) {
            return Err(PluginError::Invalid(
                "component registry id is invalid".into(),
            ));
        }
        for (name, value) in &self.config {
            if Self::looks_sensitive(name) {
                return Err(PluginError::Invalid(
                    "component config must use secretRefs for secret material".into(),
                ));
            }
            Self::validate_non_secret_config(value)?;
        }
        if self
            .secret_refs
            .values()
            .any(|reference| reference.trim().is_empty())
        {
            return Err(PluginError::Invalid(
                "component secret references must not be empty".into(),
            ));
        }
        Ok(())
    }

    fn validate_non_secret_config(value: &Value) -> Result<(), PluginError> {
        match value {
            Value::Object(entries) => {
                for (name, value) in entries {
                    if Self::looks_sensitive(name) {
                        return Err(PluginError::Invalid(
                            "component config must use secretRefs for secret material".into(),
                        ));
                    }
                    Self::validate_non_secret_config(value)?;
                }
            }
            Value::Array(values) => {
                for value in values {
                    Self::validate_non_secret_config(value)?;
                }
            }
            Value::String(value) if Self::looks_like_secret_reference(value) => {
                return Err(PluginError::Invalid(
                    "component config must use secretRefs for secret references".into(),
                ));
            }
            _ => {}
        }
        Ok(())
    }

    fn looks_sensitive(name: &str) -> bool {
        let name = name.to_ascii_lowercase();
        [
            "secret",
            "token",
            "password",
            "credential",
            "authorization",
            "api_key",
            "apikey",
        ]
        .iter()
        .any(|needle| name.contains(needle))
    }

    fn looks_like_secret_reference(value: &str) -> bool {
        let value = value.trim_start();
        value.starts_with("secret:") || value.starts_with("@secret.")
    }

    fn normalize_version_requirement(value: &str) -> Result<String, PluginError> {
        if let Ok(version) = Version::parse(value) {
            return Ok(version.to_string());
        }
        VersionReq::parse(value)
            .map(|requirement| requirement.to_string())
            .map_err(|_| PluginError::Invalid("component package version must be SemVer".into()))
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentRegistry {
    pub id: String,
    pub url: String,
    pub trust_keys: Vec<ComponentTrustKey>,
    pub source_policy: ComponentRegistrySourcePolicy,
    #[serde(default)]
    pub mirrors: Vec<String>,
}

impl ComponentRegistry {
    fn validate(&self) -> Result<(), PluginError> {
        ComponentProject::validate_identifier(&self.id, "component registry id")?;
        ComponentProject::validate_https_url(&self.url, "component registry URL")?;
        if self.trust_keys.is_empty() {
            return Err(PluginError::Invalid(
                "component registry requires explicit trust keys".into(),
            ));
        }
        let mut key_ids = BTreeSet::new();
        for key in &self.trust_keys {
            key.validate()?;
            if !key_ids.insert(key.key_id.as_str()) {
                return Err(PluginError::Invalid(
                    "component registry contains duplicate trust key ids".into(),
                ));
            }
        }
        for mirror in &self.mirrors {
            ComponentProject::validate_https_url(mirror, "component registry mirror")?;
        }
        if !self.mirrors.is_empty()
            && self.source_policy != ComponentRegistrySourcePolicy::RegistryOrMirrors
        {
            return Err(PluginError::Invalid(
                "component registry mirrors require an explicit mirror policy".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentTrustKey {
    pub key_id: String,
    pub public_key: String,
}

impl ComponentTrustKey {
    fn validate(&self) -> Result<(), PluginError> {
        ComponentProject::validate_identifier(&self.key_id, "component trust key id")?;
        let key = STANDARD
            .decode(&self.public_key)
            .map_err(|_| PluginError::Invalid("component trust key is invalid".into()))?;
        if key.len() != 32 {
            return Err(PluginError::Invalid(
                "component trust key is invalid".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ComponentRegistrySourcePolicy {
    RegistryOnly,
    RegistryOrMirrors,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentLock {
    pub schema_version: u32,
    pub resolver_version: String,
    pub project_digest: String,
    pub runtime: ComponentLockRuntime,
    pub targets: Vec<String>,
    pub packages: Vec<ComponentLockPackage>,
}

impl ComponentLock {
    pub fn parse_json(input: &str) -> Result<Self, PluginError> {
        if input.len() as u64 > MAX_LOCK_BYTES {
            return Err(PluginError::Invalid(
                "component lock exceeds its size limit".into(),
            ));
        }
        let mut lock: Self = from_str(input)
            .map_err(|_| PluginError::Invalid("component lock is invalid".into()))?;
        lock.validate()?;
        lock.normalize()?;
        lock.validate()?;
        Ok(lock)
    }

    pub fn read_from_path(path: &Path) -> Result<Self, PluginError> {
        let metadata = fs::metadata(path)
            .map_err(|_| PluginError::Invalid("component lock could not be read".into()))?;
        if !metadata.is_file() || metadata.len() > MAX_LOCK_BYTES {
            return Err(PluginError::Invalid(
                "component lock exceeds its size limit".into(),
            ));
        }
        let bytes = fs::read(path)
            .map_err(|_| PluginError::Invalid("component lock could not be read".into()))?;
        let input = str::from_utf8(&bytes)
            .map_err(|_| PluginError::Invalid("component lock is invalid".into()))?;
        Self::parse_json(input)
    }

    pub fn validate(&self) -> Result<(), PluginError> {
        if self.schema_version != 1 {
            return Err(PluginError::Invalid(
                "unsupported component lock schema version".into(),
            ));
        }
        Version::parse(&self.resolver_version)
            .map_err(|_| PluginError::Invalid("resolver version must be exact SemVer".into()))?;
        ComponentProject::validate_digest(&self.project_digest, "project digest")?;
        self.runtime.validate()?;
        if self.targets.is_empty() {
            return Err(PluginError::Invalid(
                "component lock requires explicit targets".into(),
            ));
        }
        let targets = self.targets.iter().collect::<BTreeSet<_>>();
        if targets.len() != self.targets.len()
            || self.targets.iter().any(|target| target.trim().is_empty())
        {
            return Err(PluginError::Invalid(
                "component lock targets are invalid".into(),
            ));
        }
        if self.packages.is_empty() {
            return Err(PluginError::Invalid(
                "component lock requires package entries".into(),
            ));
        }
        let mut identities = BTreeSet::new();
        let mut identity_set = BTreeSet::new();
        let mut authorities = BTreeSet::new();
        for package in &self.packages {
            package.validate(&targets)?;
            let identity = package.identity();
            if !identities.insert((package.id.as_str(), package.target.as_str())) {
                return Err(PluginError::Invalid(
                    "component lock contains duplicate package targets".into(),
                ));
            }
            identity_set.insert(identity);
            for authority in &package.provider_authorities {
                if !authorities.insert((package.target.as_str(), authority.as_str())) {
                    return Err(PluginError::Invalid(
                        "component providers conflict for the same authority".into(),
                    ));
                }
            }
        }
        self.validate_dependency_graph(&identity_set)
    }

    pub fn validate_against(
        &self,
        project: &ComponentProject,
        consent_store: &PluginConsentStore,
    ) -> Result<(), PluginError> {
        self.validate()?;
        project.validate()?;
        if self.project_digest != project.digest()? {
            return Err(PluginError::Invalid(
                "component lock is stale for this project".into(),
            ));
        }
        if self.runtime.version != project.runtime.version
            || self.runtime.profile != project.runtime.profile
        {
            return Err(PluginError::Invalid(
                "component lock runtime does not match project".into(),
            ));
        }
        let mut requests = BTreeMap::<&str, Vec<(&str, Option<&str>)>>::new();
        for package in &project.packages {
            requests
                .entry(package.id.as_str())
                .or_default()
                .push((&package.version, package.registry.as_deref()));
        }
        for adapter in &project.adapters {
            if let Some(package) = &adapter.package {
                requests
                    .entry(package.id.as_str())
                    .or_default()
                    .push((&package.version, package.registry.as_deref()));
            }
        }
        let packages_by_identity = self
            .packages
            .iter()
            .map(|package| (package.identity(), package))
            .collect::<BTreeMap<_, _>>();
        let mut reachable = BTreeSet::new();
        for request_id in requests.keys() {
            for target in &self.targets {
                if let Some(root) = self
                    .packages
                    .iter()
                    .find(|package| package.id == *request_id && package.target == *target)
                {
                    let mut pending = vec![root.identity()];
                    while let Some(identity) = pending.pop() {
                        if !reachable.insert(identity.clone()) {
                            continue;
                        }
                        if let Some(package) = packages_by_identity.get(&identity) {
                            pending.extend(package.dependencies.iter().cloned());
                        }
                    }
                }
            }
        }
        let declared_registries = project
            .registries
            .iter()
            .map(|registry| registry.id.as_str())
            .collect::<BTreeSet<_>>();
        let permission_digest = project
            .permissions
            .as_plugin_permissions()
            .normalized_hash()?;
        for package in &self.packages {
            if !reachable.contains(&package.identity()) {
                return Err(PluginError::Invalid(
                    "component lock contains a package outside requested dependencies".into(),
                ));
            }
            let locked_version = Version::parse(&package.version).map_err(|_| {
                PluginError::Invalid("locked component version must be exact SemVer".into())
            })?;
            if let Some(package_requests) = requests.get(package.id.as_str()) {
                let mut matches_request = false;
                for (version_requirement, registry) in package_requests {
                    let version_matches = match Version::parse(version_requirement) {
                        Ok(exact) => exact == locked_version,
                        Err(_) => VersionReq::parse(version_requirement)
                            .map_err(|_| {
                                PluginError::Invalid(
                                    "component package version range is invalid".into(),
                                )
                            })?
                            .matches(&locked_version),
                    };
                    if version_matches && package.registry == registry.unwrap_or("official") {
                        matches_request = true;
                        break;
                    }
                }
                if !matches_request {
                    return Err(PluginError::Invalid(
                        "locked component version or registry does not match project".into(),
                    ));
                }
            }
            for adapter in &project.adapters {
                if adapter
                    .package
                    .as_ref()
                    .is_some_and(|request| request.id == package.id)
                {
                    if package.adapter_descriptor.is_none() {
                        return Err(PluginError::Invalid(
                            "locked adapter package has no signed service descriptor".into(),
                        ));
                    }
                    if adapter.bindings.iter().any(|binding| {
                        !package
                            .provider_authorities
                            .iter()
                            .any(|authority| authority == binding.as_str())
                    }) {
                        return Err(PluginError::Invalid(
                            "locked adapter package does not declare its bound authorities".into(),
                        ));
                    }
                }
            }
            if package.registry != "official"
                && !declared_registries.contains(package.registry.as_str())
            {
                return Err(PluginError::Invalid(
                    "locked component registry is not trusted by project".into(),
                ));
            }
            let grants_digest = project.grants_digest(&package.id, &package.target)?;
            if package.grants_digest != grants_digest {
                return Err(PluginError::Invalid(
                    "component lock grants do not match project".into(),
                ));
            }
            let package_major = locked_version.major;
            let consent_ref = Self::consent_reference(
                &package.registry,
                &package.id,
                package_major,
                &permission_digest,
                &package.target,
                self.runtime.profile,
                &grants_digest,
            );
            let consent_key = PluginConsentKey::new(
                package.id.as_str(),
                package_major,
                permission_digest.as_str(),
            )?;
            let local_consent = consent_store.find_component(
                &package.registry,
                &consent_key,
                &grants_digest,
                &package.target,
            )?;
            if package.consent_ref != consent_ref || local_consent.is_none() {
                return Err(PluginError::Invalid(
                    "component lock consent is not present in the trusted local store".into(),
                ));
            }
        }
        for request_id in requests.keys() {
            for target in &self.targets {
                if !self
                    .packages
                    .iter()
                    .any(|package| package.id == *request_id && package.target == *target)
                {
                    return Err(PluginError::Invalid(
                        "component lock omits a requested package target".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn canonical_json(&self) -> Result<Vec<u8>, PluginError> {
        self.validate()?;
        let mut normalized = self.clone();
        normalized.normalize()?;
        normalized.validate()?;
        let value = to_value(normalized)
            .map_err(|_| PluginError::Invalid("component lock cannot be encoded".into()))?;
        to_vec(&value).map_err(|_| PluginError::Invalid("component lock cannot be encoded".into()))
    }

    fn normalize(&mut self) -> Result<(), PluginError> {
        self.resolver_version = Version::parse(&self.resolver_version)
            .map_err(|_| PluginError::Invalid("resolver version must be exact SemVer".into()))?
            .to_string();
        self.runtime.normalize()?;
        let mut normalized_identities = BTreeMap::new();
        for package in &self.packages {
            let normalized_version = Version::parse(&package.version)
                .map_err(|_| {
                    PluginError::Invalid("locked component version must be exact SemVer".into())
                })?
                .to_string();
            normalized_identities.insert(
                package.identity(),
                format!("{}@{}#{}", package.id, normalized_version, package.target),
            );
        }
        for package in &mut self.packages {
            package.version = Version::parse(&package.version)
                .map_err(|_| {
                    PluginError::Invalid("locked component version must be exact SemVer".into())
                })?
                .to_string();
            package.dependencies = package
                .dependencies
                .iter()
                .map(|dependency| {
                    normalized_identities
                        .get(dependency)
                        .cloned()
                        .ok_or_else(|| PluginError::Invalid("locked dependency is missing".into()))
                })
                .collect::<Result<_, _>>()?;
        }
        self.targets.sort();
        self.packages.sort_by(|left, right| {
            left.id
                .cmp(&right.id)
                .then_with(|| left.target.cmp(&right.target))
                .then_with(|| left.version.cmp(&right.version))
        });
        for package in &mut self.packages {
            package.dependencies.sort();
            package.provider_authorities.sort();
            if let Some(descriptor) = &mut package.adapter_descriptor {
                descriptor.normalize();
            }
        }
        Ok(())
    }

    pub fn validate_dependency_graph(
        &self,
        identities: &BTreeSet<String>,
    ) -> Result<(), PluginError> {
        let mut graph = BTreeMap::<String, &[String]>::new();
        for package in &self.packages {
            let identity = package.identity();
            graph.insert(identity, &package.dependencies);
        }
        let mut visiting = BTreeSet::new();
        let mut visited = BTreeSet::new();
        for identity in identities {
            Self::visit_dependency(identity, &graph, &mut visiting, &mut visited)?;
        }
        Ok(())
    }

    pub fn write_atomic(&self, path: &Path) -> Result<(), PluginError> {
        let bytes = self.canonical_json()?;
        if bytes.len() as u64 > MAX_LOCK_BYTES {
            return Err(PluginError::Invalid(
                "component lock exceeds its size limit".into(),
            ));
        }
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let name = path
            .file_name()
            .ok_or_else(|| PluginError::Invalid("component lock path is invalid".into()))?;
        let name = name.to_string_lossy();
        let (temporary_path, mut file) = Self::create_temporary_lock(parent, &name)?;
        let write_result = file.write_all(&bytes).and_then(|()| file.sync_all());
        drop(file);
        if write_result.is_err() || fs::rename(&temporary_path, path).is_err() {
            let _ = fs::remove_file(&temporary_path);
            return Err(PluginError::Invalid(
                "component lock could not be written atomically".into(),
            ));
        }
        #[cfg(unix)]
        OpenOptions::new()
            .read(true)
            .open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| PluginError::Invalid("component lock could not be synchronized".into()))?;
        Ok(())
    }

    pub(super) fn consent_reference(
        registry: &str,
        package_id: &str,
        major: u64,
        permissions_digest: &str,
        target: &str,
        profile: ComponentRuntimeProfile,
        grants_digest: &str,
    ) -> String {
        let profile = match profile {
            ComponentRuntimeProfile::Runtime => "runtime",
            ComponentRuntimeProfile::Service => "service",
        };
        format!(
            "{registry}:{package_id}@{major}:{permissions_digest}:{target}:{profile}:{grants_digest}"
        )
    }

    fn visit_dependency(
        identity: &str,
        graph: &BTreeMap<String, &[String]>,
        visiting: &mut BTreeSet<String>,
        visited: &mut BTreeSet<String>,
    ) -> Result<(), PluginError> {
        if visited.contains(identity) {
            return Ok(());
        }
        if !visiting.insert(identity.to_owned()) {
            return Err(PluginError::Invalid(
                "component lock contains a dependency cycle".into(),
            ));
        }
        let dependencies = graph
            .get(identity)
            .ok_or_else(|| PluginError::Invalid("locked dependency is missing".into()))?;
        for dependency in *dependencies {
            if !graph.contains_key(dependency) {
                return Err(PluginError::Invalid("locked dependency is missing".into()));
            }
            Self::visit_dependency(dependency, graph, visiting, visited)?;
        }
        visiting.remove(identity);
        visited.insert(identity.to_owned());
        Ok(())
    }

    fn create_temporary_lock(
        parent: &Path,
        name: &str,
    ) -> Result<(PathBuf, fs::File), PluginError> {
        for _ in 0..8 {
            let sequence = LOCK_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let temporary = parent.join(format!(".{name}.{}.{}.tmp", process::id(), sequence));
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)
            {
                Ok(file) => return Ok((temporary, file)),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(_) => break,
            }
        }
        Err(PluginError::Invalid(
            "component lock temporary file could not be created".into(),
        ))
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentLockRuntime {
    pub version: String,
    pub profile: ComponentRuntimeProfile,
    pub abi: String,
    pub contract: String,
}

impl ComponentLockRuntime {
    fn validate(&self) -> Result<(), PluginError> {
        Version::parse(&self.version).map_err(|_| {
            PluginError::Invalid("locked runtime version must be exact SemVer".into())
        })?;
        Version::parse(&self.abi)
            .map_err(|_| PluginError::Invalid("locked ABI version must be exact SemVer".into()))?;
        Version::parse(&self.contract).map_err(|_| {
            PluginError::Invalid("locked contract version must be exact SemVer".into())
        })?;
        Ok(())
    }

    fn normalize(&mut self) -> Result<(), PluginError> {
        self.version = Version::parse(&self.version)
            .map_err(|_| {
                PluginError::Invalid("locked runtime version must be exact SemVer".into())
            })?
            .to_string();
        self.abi = Version::parse(&self.abi)
            .map_err(|_| PluginError::Invalid("locked ABI version must be exact SemVer".into()))?
            .to_string();
        self.contract = Version::parse(&self.contract)
            .map_err(|_| {
                PluginError::Invalid("locked contract version must be exact SemVer".into())
            })?
            .to_string();
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentLockPackage {
    pub id: String,
    pub registry: String,
    pub version: String,
    pub target: String,
    pub mode: LockedArtifactMode,
    pub url: String,
    pub bytes: u64,
    pub archive_sha256: String,
    pub entrypoint: String,
    pub entrypoint_sha256: String,
    pub descriptor_digest: String,
    pub dependencies: Vec<String>,
    pub signed_metadata: ComponentSignedMetadata,
    pub sequence: u64,
    pub grants_digest: String,
    pub consent_ref: String,
    #[serde(default)]
    pub provider_authorities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter_descriptor: Option<PluginAdapterServiceDescriptor>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentSignedMetadata {
    pub key_id: String,
    pub payload_digest: String,
    pub signature: String,
}

impl ComponentSignedMetadata {
    fn validate(&self) -> Result<(), PluginError> {
        ComponentProject::validate_identifier(&self.key_id, "signed metadata key id")?;
        ComponentProject::validate_digest(&self.payload_digest, "signed metadata digest")?;
        let signature = STANDARD
            .decode(&self.signature)
            .map_err(|_| PluginError::Invalid("signed component metadata is invalid".into()))?;
        if signature.len() != 64 {
            return Err(PluginError::Invalid(
                "signed component metadata is invalid".into(),
            ));
        }
        Ok(())
    }
}

impl ComponentLockPackage {
    fn validate(&self, targets: &BTreeSet<&String>) -> Result<(), PluginError> {
        ComponentProject::validate_identifier(&self.id, "locked component id")?;
        ComponentProject::validate_identifier(&self.registry, "locked registry id")?;
        Version::parse(&self.version).map_err(|_| {
            PluginError::Invalid("locked component version must be exact SemVer".into())
        })?;
        if self.target.trim().is_empty() || !targets.contains(&self.target) {
            return Err(PluginError::Invalid(
                "locked component target is not declared".into(),
            ));
        }
        ComponentProject::validate_https_url(&self.url, "locked artifact URL")?;
        if self.bytes == 0 || self.sequence == 0 {
            return Err(PluginError::Invalid(
                "locked artifact size or sequence is invalid".into(),
            ));
        }
        ComponentProject::validate_digest(&self.archive_sha256, "archive digest")?;
        ComponentProject::validate_digest(&self.entrypoint_sha256, "entrypoint digest")?;
        ComponentProject::validate_digest(&self.descriptor_digest, "descriptor digest")?;
        ComponentProject::validate_digest(&self.grants_digest, "grants digest")?;
        Self::validate_relative_entrypoint(&self.entrypoint)?;
        self.signed_metadata.validate()?;
        if self.consent_ref.trim().is_empty() {
            return Err(PluginError::Invalid(
                "locked consent reference is required".into(),
            ));
        }
        if let Some(descriptor) = &self.adapter_descriptor {
            descriptor.validate(&self.id)?;
            let descriptor_authorities = descriptor.authorities.iter().collect::<BTreeSet<_>>();
            let locked_authorities = self.provider_authorities.iter().collect::<BTreeSet<_>>();
            if descriptor_authorities != locked_authorities {
                return Err(PluginError::Invalid(
                    "locked adapter authorities do not match its signed descriptor".into(),
                ));
            }
        }
        let mut authorities = BTreeSet::new();
        if self.provider_authorities.iter().any(|authority| {
            !ComponentProject::is_valid_identifier(authority)
                || !authorities.insert(authority.as_str())
        }) {
            return Err(PluginError::Invalid(
                "locked provider authorities are invalid".into(),
            ));
        }
        let mut dependencies = BTreeSet::new();
        if self.dependencies.iter().any(|dependency| {
            dependency.trim().is_empty() || !dependencies.insert(dependency.as_str())
        }) {
            return Err(PluginError::Invalid(
                "locked dependencies are invalid".into(),
            ));
        }
        Ok(())
    }

    fn identity(&self) -> String {
        format!("{}@{}#{}", self.id, self.version, self.target)
    }

    fn validate_relative_entrypoint(value: &str) -> Result<(), PluginError> {
        let path = Path::new(value);
        if value.is_empty()
            || path.is_absolute()
            || value.split(['/', '\\']).any(|part| {
                part.is_empty()
                    || part == "."
                    || part == ".."
                    || part.contains(':')
                    || part.ends_with(['.', ' '])
            })
            || value.contains('\0')
        {
            return Err(PluginError::Invalid(
                "locked entrypoint must be a relative package path".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum LockedArtifactMode {
    Native,
    Wasm,
}

impl ComponentProject {
    pub(super) fn grants_digest(
        &self,
        package_id: &str,
        target: &str,
    ) -> Result<String, PluginError> {
        let value = json!({
            "executionPolicy": self.execution_policy,
            "packageId": package_id,
            "permissions": self.permissions.normalized()?,
            "target": target,
        });
        let bytes = to_vec(&value)
            .map_err(|_| PluginError::Invalid("component grants cannot be encoded".into()))?;
        Ok(Self::sha256_digest(&bytes))
    }

    pub(super) fn validate_identifier(value: &str, field: &str) -> Result<(), PluginError> {
        if Self::is_valid_identifier(value) {
            Ok(())
        } else {
            Err(PluginError::Invalid(format!("{field} is invalid")))
        }
    }

    fn is_valid_identifier(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b':')
            })
            && value.as_bytes()[0].is_ascii_alphanumeric()
    }

    fn validate_https_url(value: &str, field: &str) -> Result<(), PluginError> {
        let url =
            Url::parse(value).map_err(|_| PluginError::Invalid(format!("{field} is invalid")))?;
        if !value.starts_with("https://")
            || url.scheme() != "https"
            || url.host_str().is_none_or(str::is_empty)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(PluginError::Invalid(format!(
                "{field} must use HTTPS without credentials"
            )));
        }
        Ok(())
    }

    fn validate_digest(value: &str, field: &str) -> Result<(), PluginError> {
        let Some(hex) = value.strip_prefix("sha256:") else {
            return Err(PluginError::Invalid(format!(
                "{field} must use a SHA-256 digest"
            )));
        };
        if hex.len() != 64
            || !hex
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(PluginError::Invalid(format!(
                "{field} must use a SHA-256 digest"
            )));
        }
        Ok(())
    }

    fn sha256_digest(bytes: &[u8]) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
    }
}

#[cfg(test)]
mod tests {
    use super::ComponentRuntimeProfile;
    use super::{
        ComponentAdapterAuthority, ComponentBootstrapOptions, ComponentHostProfileId,
        ComponentLock, ComponentProject,
    };
    use crate::plugin_manager::manager::{
        PluginAdapterServiceDescriptor, PluginConsent, PluginConsentKey, PluginConsentStore,
    };
    use semver::Version;
    use serde_json::{Value, from_str, json};
    use std::collections::BTreeSet as CollectionsBTreeSet;
    use std::fs;
    use std::path::Path;
    use tempfile::tempdir;

    #[test]
    fn project_fixture_normalizes_order_and_calculates_one_digest() {
        // Arrange
        let first = ComponentProject::parse_json(include_str!(
            "../../../contracts/1.0.0/fixtures/component-project-valid.json"
        ))
        .expect("valid project fixture");
        let mut reordered_document: Value = serde_json::from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-project-valid.json"
        ))
        .expect("project fixture JSON");
        reordered_document["packages"]
            .as_array_mut()
            .expect("packages")
            .reverse();
        reordered_document["adapters"]
            .as_array_mut()
            .expect("adapters")
            .reverse();
        reordered_document["permissions"]["network"]
            .as_array_mut()
            .expect("network permissions")
            .reverse();
        let reordered = ComponentProject::parse_json(
            &serde_json::to_string(&reordered_document).expect("serialize reordered project"),
        )
        .expect("reordered project");

        // Act
        let first_digest = first.digest().expect("project digest");
        let reordered_digest = reordered.digest().expect("reordered digest");

        // Assert
        assert_eq!(first_digest, reordered_digest);
        assert_eq!(
            first.canonical_json().unwrap(),
            reordered.canonical_json().unwrap()
        );
    }

    #[test]
    fn project_parser_rejects_unknown_fields_and_duplicate_package_ids() {
        // Arrange
        let unknown =
            include_str!("../../../contracts/1.0.0/fixtures/component-project-unknown-field.json");
        let secret_config =
            include_str!("../../../contracts/1.0.0/fixtures/component-project-secret-config.json");
        let duplicate = r#"{"schemaVersion":1,"runtime":{"version":"1.0.0","profile":"runtime"},"packages":[{"id":"same","version":"1.0.0"},{"id":"same","version":"2.0.0"}],"executionPolicy":"isolated","permissions":{}}"#;

        // Act
        let unknown_result = ComponentProject::parse_json(unknown);
        let secret_config_result = ComponentProject::parse_json(secret_config);
        let duplicate_result = ComponentProject::parse_json(duplicate);

        // Assert
        assert!(unknown_result.is_err());
        assert!(secret_config_result.is_err());
        assert!(duplicate_result.is_err());
    }

    #[test]
    fn project_parser_preserves_the_service_runtime_profile() {
        let fixture =
            include_str!("../../../contracts/1.0.0/fixtures/component-project-valid.json");
        let service = fixture.replace(r#""profile": "runtime""#, r#""profile": "service""#);
        let project = ComponentProject::parse_json(&service).expect("valid service project");
        assert_eq!(project.runtime.profile, ComponentRuntimeProfile::Service);
    }

    #[test]
    fn project_parser_rejects_legacy_runtime_profiles() {
        // Arrange
        let project = |profile| {
            json!({
                "schemaVersion": 1,
                "runtime": {"version": "1.0.0", "profile": profile},
                "packages": [],
                "executionPolicy": "trusted-native",
                "permissions": {}
            })
            .to_string()
        };

        // Act
        let graph = ComponentProject::parse_json(&project("graph"));
        let code = ComponentProject::parse_json(&project("code"));
        let local_sqlite = ComponentProject::parse_json(
            r#"{"schemaVersion":1,"runtime":{"version":"1.0.0","profile":"runtime"},"packages":[],"executionPolicy":"trusted-native","permissions":{},"hostProfile":{"id":"local-sqlite","version":1}}"#,
        );

        // Assert
        assert!(graph.is_err());
        assert!(code.is_err());
        assert!(local_sqlite.is_err());
    }

    #[test]
    fn project_adapter_fixture_parses_and_normalizes_authority_bindings() {
        // Arrange
        let input = include_str!("../../../contracts/1.0.0/fixtures/component-project-valid.json");

        // Act
        let project = ComponentProject::parse_json(input).expect("valid adapter project");

        // Assert
        assert_eq!(
            project.host_profile.as_ref().map(|profile| profile.id),
            Some(ComponentHostProfileId::DurableProduction)
        );
        assert_eq!(project.adapters.len(), 1);
        assert_eq!(
            project.adapters[0].bindings,
            [
                ComponentAdapterAuthority::ExecutionAuthority,
                ComponentAdapterAuthority::InternalQueue
            ]
        );
        assert_eq!(
            project.adapters[0]
                .package
                .as_ref()
                .map(|package| package.id.as_str()),
            Some("flektor-adapter-postgres")
        );
    }

    #[test]
    fn project_adapter_requires_exactly_one_service_source() {
        // Arrange
        let shared = json!({
            "instance": "persistence",
            "bindings": ["ExecutionAuthority"],
            "package": {"id": "adapter-postgres", "version": "1.0.0"},
            "endpoint": {
                "url": "https://adapter.example.test",
                "expectedIdentity": "adapter-postgres",
                "contractVersion": 1,
                "schemaVersion": 1,
                "authRef": "secret:adapter-token"
            }
        });
        let neither = json!({
            "instance": "persistence",
            "bindings": ["ExecutionAuthority"]
        });
        let project = |adapter| {
            json!({
                "schemaVersion": 1,
                "runtime": {"version": "1.0.0", "profile": "runtime"},
                "packages": [],
                "executionPolicy": "trusted-native",
                "permissions": {},
                "adapters": [adapter]
            })
        };

        // Act
        let both_sources = ComponentProject::parse_json(&project(shared).to_string());
        let no_source = ComponentProject::parse_json(&project(neither).to_string());

        // Assert
        assert!(both_sources.is_err());
        assert!(no_source.is_err());
    }

    #[test]
    fn project_adapter_rejects_duplicate_authority_owners() {
        // Arrange
        let project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "adapters": [
                {
                    "instance": "primary",
                    "bindings": ["ExecutionAuthority"],
                    "package": {"id": "adapter-postgres", "version": "1.0.0"}
                },
                {
                    "instance": "secondary",
                    "bindings": ["ExecutionAuthority"],
                    "package": {"id": "adapter-postgres", "version": "1.0.0"}
                }
            ]
        });

        // Act
        let result = ComponentProject::parse_json(&project.to_string());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn project_adapter_requires_an_explicit_host_profile() {
        // Arrange
        let project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "adapters": [{
                "instance": "persistence",
                "bindings": ["ExecutionAuthority"],
                "package": {"id": "adapter-postgres", "version": "1.0.0"}
            }]
        });

        // Act
        let result = ComponentProject::parse_json(&project.to_string());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn project_rejects_using_one_package_as_workflow_and_adapter() {
        // Arrange
        let project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [{"id": "shared-package", "version": "1.0.0"}],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "hostProfile": {"id": "stateless", "version": 1},
            "adapters": [{
                "instance": "persistence",
                "bindings": ["ExecutionAuthority", "InternalQueue"],
                "package": {"id": "shared-package", "version": "1.0.0"}
            }]
        });

        // Act
        let result = ComponentProject::parse_json(&project.to_string());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn project_adapter_rejects_incomplete_profile_coverage() {
        // Arrange
        let project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "hostProfile": {"id": "durable-production", "version": 1},
            "adapters": [{
                "instance": "persistence",
                "bindings": ["ExecutionAuthority"],
                "package": {"id": "flektor-adapter-postgres", "version": "1.0.0"}
            }]
        });

        // Act
        let result = ComponentProject::parse_json(&project.to_string());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn project_adapter_authorities_match_the_reviewed_profile_inventory() {
        // Arrange
        let inventory: serde_json::Value = serde_json::from_str(include_str!(
            "../../../engine/host-api/port-profile-inventory.json"
        ))
        .expect("port profile inventory");
        let expected = inventory["profileAuthorities"]
            .as_array()
            .expect("profile authority inventory")
            .iter()
            .map(|authority| authority["family"].as_str().expect("family name"))
            .collect::<CollectionsBTreeSet<_>>();
        let actual = [
            ComponentAdapterAuthority::ExecutionAuthority,
            ComponentAdapterAuthority::InternalQueue,
            ComponentAdapterAuthority::DistributedControl,
            ComponentAdapterAuthority::Objects,
            ComponentAdapterAuthority::Catalogs,
        ]
        .map(ComponentAdapterAuthority::as_str)
        .into_iter()
        .collect::<CollectionsBTreeSet<_>>();

        // Act
        let matches_inventory = actual == expected;

        // Assert
        assert!(matches_inventory);
    }

    #[test]
    fn project_adapter_rejects_insecure_endpoints() {
        // Arrange
        let project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "hostProfile": {"id": "stateless", "version": 1},
            "adapters": [{
                "instance": "persistence",
                "bindings": ["ExecutionAuthority"],
                "endpoint": {
                    "url": "http://adapter.example.test",
                    "expectedIdentity": "adapter-postgres",
                    "contractVersion": 1,
                    "schemaVersion": 1,
                    "authRef": "secret:adapter-token"
                }
            }]
        });

        // Act
        let result = ComponentProject::parse_json(&project.to_string());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn project_adapter_rejects_credentials_embedded_in_endpoint_urls() {
        // Arrange
        let project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "hostProfile": {"id": "stateless", "version": 1},
            "adapters": [{
                "instance": "persistence",
                "bindings": ["ExecutionAuthority"],
                "endpoint": {
                    "url": "https://user:password@adapter.example.test",
                    "expectedIdentity": "adapter-postgres",
                    "contractVersion": 1,
                    "schemaVersion": 1,
                    "authRef": "secret:adapter-token"
                }
            }]
        });

        // Act
        let result = ComponentProject::parse_json(&project.to_string());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn project_adapter_authentication_requires_a_secret_reference() {
        // Arrange
        let project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "hostProfile": {"id": "stateless", "version": 1},
            "adapters": [{
                "instance": "persistence",
                "bindings": ["ExecutionAuthority"],
                "endpoint": {
                    "url": "https://adapter.example.test",
                    "expectedIdentity": "adapter-postgres",
                    "contractVersion": 1,
                    "schemaVersion": 1,
                    "authRef": "bearer-token-value"
                }
            }]
        });

        // Act
        let result = ComponentProject::parse_json(&project.to_string());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn project_adapter_config_rejects_inline_secrets() {
        // Arrange
        let project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "hostProfile": {"id": "stateless", "version": 1},
            "adapters": [{
                "instance": "persistence",
                "bindings": ["ExecutionAuthority"],
                "package": {"id": "adapter-postgres", "version": "1.0.0"},
                "config": {"password": "plain-text"}
            }]
        });

        // Act
        let result = ComponentProject::parse_json(&project.to_string());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn project_config_rejects_secret_fields_and_references_recursively() {
        // Arrange
        let sensitive_configs = [
            json!({"apiKey": "private-value"}),
            json!({"connection": {"accessToken": "private-value"}}),
            json!({"endpoint": "secret:provider-token"}),
            json!({"values": ["@secret.provider-token"]}),
        ];
        let projects = sensitive_configs.map(|config| {
            json!({
                "schemaVersion": 1,
                "runtime": {"version": "1.0.0", "profile": "runtime"},
                "packages": [{
                    "id": "flektor-http",
                    "version": "1.0.0",
                    "config": config,
                    "secretRefs": {"token": "env:FLEKTOR_HTTP_TOKEN"}
                }],
                "executionPolicy": "trusted-native",
                "permissions": {}
            })
        });
        let safe_config = json!({"region": "us-east-1", "maxRetries": 3});
        let safe_project = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [{
                "id": "flektor-http",
                "version": "1.0.0",
                "config": safe_config,
                "secretRefs": {"token": "env:FLEKTOR_HTTP_TOKEN"}
            }],
            "executionPolicy": "trusted-native",
            "permissions": {}
        });

        // Act
        let rejected = projects
            .iter()
            .map(|project| ComponentProject::parse_json(&project.to_string()))
            .collect::<Vec<_>>();
        let accepted = ComponentProject::parse_json(&safe_project.to_string());

        // Assert
        assert!(rejected.iter().all(Result::is_err));
        assert!(accepted.is_ok());
    }

    #[test]
    fn project_registry_requires_explicit_https_trust_roots() {
        // Arrange
        let mut value = json!({
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "isolated",
            "permissions": {},
            "registries": [{"id": "private", "url": "http://registry.example", "trustKeys": [{"keyId":"root","publicKey":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}], "sourcePolicy":"registry-only", "mirrors": []}]
        });

        // Act
        let result = ComponentProject::parse_json(&value.to_string());
        value["registries"][0]["url"] = json!("https://registry.example");
        value["registries"][0]["trustKeys"] = json!([]);
        let missing_root = ComponentProject::parse_json(&value.to_string());
        value["registries"][0]["url"] = json!("https://user:secret@registry.example");
        value["registries"][0]["trustKeys"] =
            json!([{"keyId":"root","publicKey":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}]);
        let embedded_credentials = ComponentProject::parse_json(&value.to_string());

        // Assert
        assert!(result.is_err());
        assert!(missing_root.is_err());
        assert!(embedded_credentials.is_err());
    }

    #[test]
    fn lock_fixture_supports_explicit_multiple_targets() {
        // Arrange
        let fixture =
            include_str!("../../../contracts/1.0.0/fixtures/component-lock-multitarget.json");

        // Act
        let lock = ComponentLock::parse_json(fixture).expect("multi-target lock");
        let canonical = lock.canonical_json().expect("canonical lock");
        let mut reordered = lock.clone();
        reordered.targets.reverse();
        reordered.packages.reverse();
        for package in &mut reordered.packages {
            package.dependencies.reverse();
            package.provider_authorities.reverse();
        }

        // Assert
        assert_eq!(lock.targets.len(), 2);
        assert_eq!(lock.packages.len(), 4);
        assert!(
            String::from_utf8(canonical)
                .expect("utf-8 lock")
                .contains("aarch64-unknown-linux-gnu")
        );
        assert_eq!(
            lock.canonical_json().unwrap(),
            reordered.canonical_json().unwrap()
        );
    }

    #[test]
    fn lock_parser_rejects_legacy_runtime_profiles() {
        // Arrange
        let fixture =
            include_str!("../../../contracts/1.0.0/fixtures/component-lock-multitarget.json");
        let mut lock: Value = from_str(fixture).expect("valid lock fixture");

        // Act
        let graph = {
            lock["runtime"]["profile"] = json!("graph");
            ComponentLock::parse_json(&lock.to_string())
        };
        lock["runtime"]["profile"] = json!("code");
        let code = ComponentLock::parse_json(&lock.to_string());

        // Assert
        assert!(graph.is_err());
        assert!(code.is_err());
    }

    #[test]
    fn lock_adapter_descriptor_authorities_match_the_locked_owner() {
        // Arrange
        let mut lock: ComponentLock = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-multitarget.json"
        ))
        .expect("lock fixture");
        let package = &mut lock.packages[0];
        package.provider_authorities = vec!["ExecutionAuthority".into()];
        package.adapter_descriptor = Some(PluginAdapterServiceDescriptor {
            ports: vec!["executionStore".into(), "stateStore".into()],
            authorities: vec!["ExecutionAuthority".into()],
            atomic_groups: vec![vec!["executionStore".into(), "stateStore".into()]],
            contract_version: 1,
            schema_version: 1,
            capabilities: Vec::new(),
            limits: Default::default(),
            dependencies: Vec::new(),
        });

        // Act
        let descriptor_authorities_match = lock.validate();
        lock.packages[0].provider_authorities = vec!["InternalQueue".into()];
        let descriptor_authorities_mismatch = lock.validate();

        // Assert
        assert!(descriptor_authorities_match.is_ok());
        assert!(descriptor_authorities_mismatch.is_err());
    }

    #[test]
    fn lock_rejects_cycles_missing_dependencies_and_authority_conflicts() {
        // Arrange
        let mut lock: ComponentLock = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-multitarget.json"
        ))
        .expect("lock fixture");
        let first = lock.packages[0].identity();
        let second = lock.packages[1].identity();
        lock.packages[0].dependencies = vec![second];
        lock.packages[1].dependencies = vec![first];

        // Act
        let cycle = lock.validate();
        lock.packages[0].dependencies.clear();
        lock.packages[1].dependencies = vec!["missing@1.0.0#x86_64-unknown-linux-gnu".into()];
        let missing = lock.validate();
        lock.packages[1].dependencies.clear();
        lock.packages[1].provider_authorities = vec!["http.request".into()];
        lock.packages[2].provider_authorities = vec!["http.request".into()];
        let conflict = lock.validate();
        let fixture_cycle = ComponentLock::parse_json(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-cycle.json"
        ));

        // Assert
        assert!(cycle.is_err());
        assert!(missing.is_err());
        assert!(conflict.is_err());
        assert!(fixture_cycle.is_err());
    }

    #[test]
    fn lock_rejects_cross_platform_drive_entrypoints() {
        // Arrange
        let mut lock: ComponentLock = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-multitarget.json"
        ))
        .expect("lock fixture");
        lock.packages[0].entrypoint = r"C:\\plugins\\component.exe".into();

        // Act
        let result = lock.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn lock_rejects_noncanonical_uppercase_digests() {
        // Arrange
        let mut lock: ComponentLock = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-multitarget.json"
        ))
        .expect("lock fixture");
        lock.packages[0].archive_sha256 = format!("sha256:{}", "A".repeat(64));

        // Act
        let result = lock.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn lock_rejects_tampered_grants_and_stale_project_hashes() {
        // Arrange
        let project = ComponentProject::parse_json(include_str!(
            "../../../contracts/1.0.0/fixtures/component-project-valid.json"
        ))
        .expect("valid project");
        let mut lock: ComponentLock = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-tampered-grants.json"
        ))
        .expect("tampered lock fixture");
        lock.project_digest = project.digest().expect("project digest");
        let mut incompatible_version = lock.clone();
        incompatible_version.packages[0].version = "2.0.0".into();
        incompatible_version.packages[0].grants_digest = project
            .grants_digest(
                &incompatible_version.packages[0].id,
                &incompatible_version.packages[0].target,
            )
            .expect("grant digest");
        let consent_directory = tempdir().expect("consent directory");
        let consent_store = PluginConsentStore::new(consent_directory.path());
        let stale_project = ComponentProject::parse_json(include_str!(
            "../../../contracts/1.0.0/fixtures/component-project-stale.json"
        ))
        .expect("stale project fixture");

        // Act
        let tampered = lock.validate_against(&project, &consent_store);
        let version_mismatch = incompatible_version.validate_against(&project, &consent_store);
        let stale_fixture = lock.validate_against(&stale_project, &consent_store);
        lock.project_digest = format!("sha256:{}", "0".repeat(64));
        let stale = lock.validate_against(&project, &consent_store);

        // Assert
        assert!(tampered.is_err());
        assert!(version_mismatch.is_err());
        assert!(stale_fixture.is_err());
        assert!(stale.is_err());
    }

    #[test]
    fn lock_rejects_packages_not_requested_by_project() {
        // Arrange
        let project = ComponentProject::parse_json(include_str!(
            "../../../contracts/1.0.0/fixtures/component-project-valid.json"
        ))
        .expect("valid project");
        let mut lock: ComponentLock = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-multitarget.json"
        ))
        .expect("lock fixture");
        lock.project_digest = project.digest().expect("project digest");
        let mut unrequested = lock.packages[0].clone();
        unrequested.id = "unrequested-component".into();
        unrequested.provider_authorities.clear();
        unrequested.grants_digest = project
            .grants_digest(&unrequested.id, &unrequested.target)
            .expect("grant digest");
        lock.packages.push(unrequested);
        let consent_directory = tempdir().expect("consent directory");
        let consent_store = PluginConsentStore::new(consent_directory.path());

        // Act
        let result = lock.validate_against(&project, &consent_store);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn lock_requires_consent_from_the_trusted_local_store() {
        // Arrange
        let mut project = ComponentProject::parse_json(include_str!(
            "../../../contracts/1.0.0/fixtures/component-project-valid.json"
        ))
        .expect("valid project");
        project.adapters.clear();
        project.host_profile = None;
        let mut lock: ComponentLock = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-multitarget.json"
        ))
        .expect("lock fixture");
        lock.project_digest = project.digest().expect("project digest");
        let permission_digest = project
            .permissions
            .as_plugin_permissions()
            .normalized_hash()
            .expect("permissions digest");
        for package in &mut lock.packages {
            package.grants_digest = project
                .grants_digest(&package.id, &package.target)
                .expect("grant digest");
            let major = Version::parse(&package.version).expect("version").major;
            package.consent_ref = ComponentLock::consent_reference(
                "official",
                &package.id,
                major,
                &permission_digest,
                &package.target,
                lock.runtime.profile,
                &package.grants_digest,
            );
        }
        let approved_directory = tempdir().expect("approved consent directory");
        let approved_store = PluginConsentStore::new(approved_directory.path());
        for package in &lock.packages {
            let major = Version::parse(&package.version).expect("version").major;
            let consent = PluginConsent::approved_for_component(
                PluginConsentKey::new(package.id.clone(), major, permission_digest.clone())
                    .expect("consent key"),
                package.registry.clone(),
                package.grants_digest.clone(),
                &package.target,
            )
            .expect("local consent");
            approved_store
                .save(&consent)
                .expect("persist local consent");
        }
        let wrong_directory = tempdir().expect("wrong scope consent directory");
        let wrong_store = PluginConsentStore::new(wrong_directory.path());
        let wrong_scope = PluginConsent::approved_for_component(
            PluginConsentKey::new(
                lock.packages[0].id.clone(),
                Version::parse(&lock.packages[0].version)
                    .expect("version")
                    .major,
                permission_digest,
            )
            .expect("consent key"),
            lock.packages[0].registry.clone(),
            format!("sha256:{}", "0".repeat(64)),
            &lock.packages[0].target,
        )
        .expect("consent for another grant scope");
        wrong_store
            .save(&wrong_scope)
            .expect("persist wrong scope consent");

        // Act
        let empty_directory = tempdir().expect("empty consent directory");
        let empty_store = PluginConsentStore::new(empty_directory.path());
        let without_local_consents = lock.validate_against(&project, &empty_store);
        let with_local_consents = lock.validate_against(&project, &approved_store);
        let with_wrong_scope = lock.validate_against(&project, &wrong_store);

        // Assert
        assert!(without_local_consents.is_err());
        assert!(with_local_consents.is_ok());
        assert!(with_wrong_scope.is_err());
    }

    #[test]
    fn lock_writer_atomically_replaces_a_complete_lock() {
        // Arrange
        let mut lock: ComponentLock = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-lock-multitarget.json"
        ))
        .expect("lock fixture");
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("flektor.lock");

        // Act
        lock.resolver_version = "1.0.1".into();
        lock.write_atomic(&path).expect("atomic lock write");
        lock.resolver_version = "1.0.2".into();
        lock.write_atomic(&path).expect("atomic lock replacement");
        let written = ComponentLock::read_from_path(&path).expect("written lock");
        let remaining_files = fs::read_dir(directory.path())
            .expect("directory entries")
            .count();

        // Assert
        assert_eq!(
            written.canonical_json().unwrap(),
            lock.canonical_json().unwrap()
        );
        assert_eq!(remaining_files, 1);
    }

    #[test]
    fn bootstrap_only_reads_an_explicit_project_path() {
        // Arrange
        let fixture: ComponentBootstrapOptions = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/component-bootstrap-options.json"
        ))
        .expect("bootstrap fixture");
        let options = ComponentBootstrapOptions::default();

        // Act
        let project = options.normalize_project().expect("default bootstrap");

        // Assert
        assert!(project.is_none());
        assert!(ComponentLock::read_from_path(Path::new("../flektor.lock")).is_err());
        assert_eq!(fixture.project.as_deref(), Some(Path::new("flektor.json")));
        assert_eq!(
            fixture.component_cache.as_deref(),
            Some(Path::new(".flektor/components"))
        );
        assert!(fixture.offline);
    }
}

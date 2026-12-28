use crate::plugins::api::neutral::{
    CAPABILITY_INVALID, CapabilityDescriptor, CapabilityProviderIdentity, CapabilityRequirement,
    ConnectorErrorKind, ConnectorPackage, OperatorDescriptor, OperatorError, is_sha256_digest,
};
use serde::{Deserialize, Deserializer, Serialize, de::Error};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Current version for a persisted connector profile contract.
pub const CONNECTOR_PROFILE_VERSION: &str = "1.0.0";
const CONNECTOR_PROFILE_SETTINGS_VERSION: &str = "1.1.0";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Versioned set of connector package pins and provider bindings for a Host.
pub struct ConnectorProfile {
    /// Connector profile contract version used when decoding and validating this value.
    #[serde(default = "profile_version")]
    pub contract_version: String,
    /// Packages whose identity and descriptor digests the Host must verify.
    #[serde(default)]
    pub packages: Vec<ConnectorPackagePin>,
    /// Capability providers selected for this profile.
    #[serde(default)]
    pub bindings: Vec<ConnectorProviderBinding>,
    /// Permissions granted to the pinned connectors.
    #[serde(default, deserialize_with = "unique_strings")]
    pub permissions: BTreeSet<String>,
    /// Whether connectors in this profile may request outbound network access.
    #[serde(default)]
    pub allow_egress: bool,
    /// Provider-specific settings keyed by the id of a pinned connector package.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub provider_settings: BTreeMap<String, Value>,
}

fn profile_version() -> String {
    CONNECTOR_PROFILE_VERSION.into()
}

impl Default for ConnectorProfile {
    fn default() -> Self {
        Self {
            contract_version: profile_version(),
            packages: Vec::new(),
            bindings: Vec::new(),
            permissions: BTreeSet::new(),
            allow_egress: false,
            provider_settings: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Identity and descriptor pin for a connector package enabled in a profile.
pub struct ConnectorPackagePin {
    /// Stable package identifier.
    pub package_id: String,
    /// Namespace that owns the package's operator kinds.
    pub namespace: String,
    /// Semantic version of the package.
    pub version: String,
    /// Digest of the package's canonical operator descriptor catalog.
    pub descriptor_digest: String,
    /// Operator kinds declared by the pinned package.
    #[serde(deserialize_with = "unique_strings")]
    pub kinds: BTreeSet<String>,
}

impl ConnectorPackagePin {
    /// Captures the manifest identity, catalog digest, and kinds declared by `package`.
    pub fn from_package(package: &dyn ConnectorPackage) -> Self {
        let manifest = package.manifest();
        Self {
            package_id: manifest.package_id.clone(),
            namespace: manifest.namespace.clone(),
            version: manifest.version.clone(),
            descriptor_digest: package.catalog_fingerprint(),
            kinds: package
                .operators()
                .iter()
                .map(|operator| operator.descriptor.kind.clone())
                .collect(),
        }
    }

    /// Validates `package` and rejects any mismatch with this pin.
    pub fn verify(&self, package: &dyn ConnectorPackage) -> Result<(), OperatorError> {
        package
            .validate()
            .map_err(|_| invalid_profile("package contract is invalid"))?;
        if self != &Self::from_package(package) {
            return Err(invalid_profile(
                "package identity, kinds or descriptor digest is incompatible",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Provider identity and schema digests bound to a capability in a connector profile.
pub struct ConnectorProviderBinding {
    /// Versioned capability name served by the provider.
    pub capability: String,
    /// Stable provider id and version.
    pub provider: CapabilityProviderIdentity,
    /// Digest of the complete capability descriptor.
    pub descriptor_digest: String,
    /// Digest of the request schema accepted by the provider.
    pub request_schema_digest: String,
    /// Digest of the response schema returned by the provider.
    pub response_schema_digest: String,
}

impl ConnectorProviderBinding {
    /// Captures a binding from a provider identity and its declared descriptor.
    pub fn from_descriptor(
        provider: CapabilityProviderIdentity,
        descriptor: &CapabilityDescriptor,
    ) -> Self {
        Self {
            capability: descriptor.name.clone(),
            provider,
            descriptor_digest: descriptor.digest.clone(),
            request_schema_digest: descriptor.request_schema_digest.clone(),
            response_schema_digest: descriptor.response_schema_digest.clone(),
        }
    }

    /// Produces the capability requirement implied by this binding's schema digests.
    pub fn requirement(&self) -> CapabilityRequirement {
        CapabilityRequirement::new(
            &self.capability,
            &self.request_schema_digest,
            &self.response_schema_digest,
        )
    }

    /// Checks that `descriptor` still matches the capability and all pinned digests.
    pub fn verify(&self, descriptor: &CapabilityDescriptor) -> Result<(), OperatorError> {
        if self.capability != descriptor.name
            || self.descriptor_digest != descriptor.digest
            || self.request_schema_digest != descriptor.request_schema_digest
            || self.response_schema_digest != descriptor.response_schema_digest
        {
            return Err(OperatorError::capability_schema_incompatible(
                &self.capability,
            ));
        }
        Ok(())
    }
}

impl ConnectorProfile {
    /// Validates versions, unique package and capability identities, digests, and settings scope.
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.contract_version != CONNECTOR_PROFILE_VERSION
            && self.contract_version != CONNECTOR_PROFILE_SETTINGS_VERSION
        {
            return Err(invalid_profile("connector profile version is unsupported"));
        }
        let mut packages = BTreeSet::new();
        let mut kinds = BTreeSet::new();
        for package in &self.packages {
            if package.package_id.trim().is_empty()
                || package.namespace.trim().is_empty()
                || semver::Version::parse(&package.version).is_err()
                || !is_sha256_digest(&package.descriptor_digest)
                || package.kinds.is_empty()
                || !packages.insert(package.package_id.as_str())
            {
                return Err(invalid_profile("package pin is invalid or duplicated"));
            }
            for kind in &package.kinds {
                if !OperatorDescriptor::is_namespaced_kind(kind) || !kinds.insert(kind) {
                    return Err(invalid_profile("operator kind is invalid or duplicated"));
                }
            }
        }
        let mut bindings = BTreeSet::new();
        for binding in &self.bindings {
            binding
                .requirement()
                .validate()
                .map_err(|_| invalid_profile("capability requirement is invalid"))?;
            if binding.provider.id.trim().is_empty()
                || semver::Version::parse(&binding.provider.version).is_err()
                || !is_sha256_digest(&binding.descriptor_digest)
                || !bindings.insert(&binding.capability)
            {
                return Err(invalid_profile("provider binding is invalid or duplicated"));
            }
        }
        if self
            .permissions
            .iter()
            .any(|permission| permission.trim().is_empty())
        {
            return Err(invalid_profile("permission must not be empty"));
        }
        if !self.provider_settings.is_empty()
            && self.contract_version != CONNECTOR_PROFILE_SETTINGS_VERSION
        {
            return Err(invalid_profile(
                "provider settings require connector profile version 1.1.0",
            ));
        }
        if self.provider_settings.keys().any(|package_id| {
            package_id.trim().is_empty() || !packages.contains(package_id.as_str())
        }) {
            return Err(invalid_profile(
                "provider settings must identify a pinned connector package",
            ));
        }
        Ok(())
    }
}

fn invalid_profile(message: &str) -> OperatorError {
    OperatorError::new(CAPABILITY_INVALID, message).with_kind(ConnectorErrorKind::Configuration)
}

fn unique_strings<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeSet<String>, D::Error> {
    let values = Vec::<String>::deserialize(deserializer)?;
    let mut unique = BTreeSet::new();
    for value in values {
        if !unique.insert(value) {
            return Err(D::Error::custom("duplicate connector profile entry"));
        }
    }
    Ok(unique)
}

#[cfg(test)]
#[path = "profile_tests.rs"]
mod tests;

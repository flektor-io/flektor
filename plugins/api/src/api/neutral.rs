use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::sync::Arc;
use thiserror::Error;

mod capability;
mod credential;
mod data_provider_support;
mod error_message;
mod invocation;
mod package;
mod payload;
mod profile;
mod request_signing;
mod typed;

pub use capability::*;
pub use credential::*;
pub use data_provider_support::*;
pub(crate) use error_message::{IdentifierOnly, Redacted, Truncated};
pub use invocation::*;
pub use package::*;
pub use payload::*;
pub use profile::*;
pub use request_signing::*;
pub use typed::*;

#[derive(Clone, Debug, PartialEq, Eq)]
/// SHA-256 identity for a canonical sequence of connector descriptors.
pub struct DescriptorDigest(String);

impl DescriptorDigest {
    /// Canonicalizes and hashes `descriptors` into a `sha256:`-prefixed digest.
    pub fn from_descriptors<T: Serialize>(descriptors: &[T]) -> Result<Self, serde_json::Error> {
        let bytes = Self::canonical_json(descriptors)?;
        Ok(Self(format!(
            "sha256:{}",
            hex::encode(Sha256::digest(bytes))
        )))
    }

    #[must_use]
    /// Returns the digest as its stable textual representation.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Serializes descriptors as deterministic JSON with object keys and descriptor order normalized.
    pub fn canonical_json<T: Serialize>(descriptors: &[T]) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&canonicalize_json(canonical_descriptors(descriptors)?))
    }
}

fn canonical_descriptors<T: Serialize>(descriptors: &[T]) -> Result<Value, serde_json::Error> {
    let mut descriptors = serde_json::to_value(descriptors)?;
    if let Value::Array(values) = &mut descriptors {
        values.sort_by(|left, right| {
            descriptor_identity(left)
                .cmp(descriptor_identity(right))
                .then_with(|| canonical_json_bytes(left).cmp(&canonical_json_bytes(right)))
        });
    }
    Ok(descriptors)
}

fn descriptor_identity(value: &Value) -> &str {
    value
        .get("kind")
        .or_else(|| value.get("name"))
        .or_else(|| value.get("id"))
        .and_then(Value::as_str)
        .unwrap_or_default()
}

fn canonical_json_bytes<T: Serialize>(value: &T) -> Vec<u8> {
    let value = serde_json::to_value(value).unwrap_or(Value::Null);
    serde_json::to_vec(&canonicalize_json(value)).unwrap_or_default()
}

fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .into_iter()
                .map(|(key, value)| (key, canonicalize_json(value)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize_json).collect()),
        scalar => scalar,
    }
}

/// In-memory connector package backed by a fixed manifest and operator list.
pub struct StaticConnectorPackage {
    manifest: ConnectorPackageManifest,
    operators: Vec<ConnectorOperatorDefinition>,
}

impl StaticConnectorPackage {
    /// Creates a package from an explicit manifest and operator definitions.
    pub fn new(
        manifest: ConnectorPackageManifest,
        operators: Vec<ConnectorOperatorDefinition>,
    ) -> Self {
        Self {
            manifest,
            operators,
        }
    }

    /// Groups operations into one package for each namespace.
    ///
    /// The namespace is the part of the operation kind before the colon, so
    /// `APP.PAYMENT:CHARGE` belongs to `app.payment`.
    pub fn group_by_namespace(
        registrations: impl IntoIterator<Item = OperatorRegistration>,
    ) -> Vec<Self> {
        let mut namespaces = BTreeMap::<String, Vec<OperatorRegistration>>::new();
        for registration in registrations {
            let kind = &registration.descriptor.kind;
            let namespace = kind
                .split_once(':')
                .map_or(kind.as_str(), |(namespace, _)| namespace)
                .to_ascii_lowercase();
            namespaces.entry(namespace).or_default().push(registration);
        }
        namespaces
            .into_iter()
            .map(|(namespace, operators)| {
                Self::from_registrations(namespace.clone(), namespace, "1.0.0", operators)
            })
            .collect()
    }

    /// Builds a package manifest from registrations using a no-op config validator.
    pub fn from_registrations(
        package_id: impl Into<String>,
        namespace: impl Into<String>,
        version: impl Into<String>,
        registrations: Vec<OperatorRegistration>,
    ) -> Self {
        Self::from_registrations_with_manifest(
            ConnectorPackageManifest::new(package_id, namespace, version),
            registrations,
            Arc::new(|_| Ok(())),
        )
    }

    /// Builds a package from registrations and applies the supplied config validator to each one.
    pub fn from_registrations_with_manifest(
        mut manifest: ConnectorPackageManifest,
        registrations: Vec<OperatorRegistration>,
        validator: ConfigValidator,
    ) -> Self {
        for registration in &registrations {
            manifest
                .capabilities
                .extend(registration.descriptor.capabilities.iter().cloned());
            manifest
                .required_services
                .extend(registration.descriptor.required_ports.iter().cloned());
            manifest.capability_requirements.extend(
                registration
                    .descriptor
                    .capability_requirements
                    .iter()
                    .cloned(),
            );
        }
        manifest.required_services.sort();
        manifest.required_services.dedup();
        manifest
            .capability_requirements
            .sort_by(|left, right| left.name.cmp(&right.name));
        manifest.capability_requirements.dedup();
        manifest.error_codes.extend(
            registrations
                .iter()
                .flat_map(|registration| registration.descriptor.error_codes.iter().cloned()),
        );
        manifest.error_codes.sort();
        manifest.error_codes.dedup();
        let operators = registrations
            .into_iter()
            .map(|registration| {
                ConnectorOperatorDefinition::in_process(
                    registration.with_validator(validator.clone()),
                )
            })
            .collect();
        Self::new(manifest, operators)
    }
}

impl ConnectorPackage for StaticConnectorPackage {
    fn manifest(&self) -> &ConnectorPackageManifest {
        &self.manifest
    }

    fn operators(&self) -> &[ConnectorOperatorDefinition] {
        &self.operators
    }
}

#[derive(Error, PartialEq, Eq)]
/// Safe, stable failure categories for neutral connector package operations.
///
/// Declaration problems name the operator and the rule it breaks. Text from a host service is
/// redacted because it can contain request data.
#[non_exhaustive]
pub enum ConnectorError {
    #[error(fmt = Self::fmt_manifest)]
    /// The package manifest failed validation.
    InvalidManifest(String),
    #[error(fmt = Self::fmt_operator)]
    /// An operator descriptor or registration failed validation.
    InvalidOperator(String),
    #[error("connector operator `{kind}` is outside namespace `{namespace}`")]
    /// The operator kind is outside the package's declared namespace.
    OperatorOutsideNamespace {
        /// Operator kind that did not belong to the package namespace.
        kind: String,
        /// Namespace declared by the package manifest.
        namespace: String,
    },
    #[error(fmt = Self::fmt_duplicate)]
    /// Multiple registrations declare the same operator identity.
    DuplicateOperator(String),
    #[error("connector service failed: <redacted>")]
    /// A host service required by a connector operation failed.
    Service(String),
}

impl ConnectorError {
    fn fmt_manifest(problem: &str, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("invalid connector package manifest: ")?;
        formatter.write_str(problem)
    }

    fn fmt_operator(problem: &str, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("invalid connector operator: ")?;
        formatter.write_str(problem)
    }

    fn fmt_duplicate(kind: &str, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("connector operator is declared more than once: ")?;
        formatter.write_str(kind)
    }
}

impl Debug for ConnectorError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::InvalidManifest(value) => formatter
                .debug_tuple("InvalidManifest")
                .field(value)
                .finish(),
            Self::InvalidOperator(value) => formatter
                .debug_tuple("InvalidOperator")
                .field(value)
                .finish(),
            Self::OperatorOutsideNamespace { kind, namespace } => formatter
                .debug_struct("OperatorOutsideNamespace")
                .field("kind", &IdentifierOnly::new(kind))
                .field("namespace", &IdentifierOnly::new(namespace))
                .finish(),
            Self::DuplicateOperator(value) => formatter
                .debug_tuple("DuplicateOperator")
                .field(value)
                .finish(),
            Self::Service(value) => formatter
                .debug_tuple("Service")
                .field(&Redacted::new(value))
                .finish(),
        }
    }
}

fn is_sha256_digest(value: &str) -> bool {
    value.len() == 71
        && value.starts_with("sha256:")
        && value[7..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn is_versioned_capability_name(value: &str) -> bool {
    let mut segments = value.split('.');
    let Some(first) = segments.next() else {
        return false;
    };
    if first != "flektor" {
        return false;
    }
    let rest = segments.collect::<Vec<_>>();
    rest.len() >= 2
        && rest[..rest.len() - 1].iter().all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        })
        && rest.last().is_some_and(|segment| {
            segment.len() >= 2
                && segment.starts_with('v')
                && segment[1..].bytes().all(|byte| byte.is_ascii_digit())
        })
}

fn base32_no_pad(hex_value: &str) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let bytes = hex::decode(hex_value).unwrap_or_default();
    let mut output = String::new();
    let mut buffer = 0u16;
    let mut bits = 0u8;
    for byte in bytes {
        buffer = (buffer << 8) | u16::from(byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            output.push(ALPHABET[((buffer >> bits) & 0x1f) as usize] as char);
        }
    }
    if bits > 0 {
        output.push(ALPHABET[((buffer << (5 - bits)) & 0x1f) as usize] as char);
    }
    output
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "neutral/canonical_tests.rs"]
mod canonical_tests;

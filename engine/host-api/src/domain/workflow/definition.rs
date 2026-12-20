use async_trait::async_trait;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::str::FromStr;
use thiserror::Error;

use crate::domain::context::ProductScope;
use crate::domain::utils::{Component, Version};
use crate::domain::workflow::{DocumentHash, WorkflowDocument};

pub const DEFINITION_ARTIFACT_SCHEMA_VERSION: u16 = 1;
const DIGEST_PREFIX: &str = "sha256:";
const SIGNATURE_DOMAIN: &[u8] = b"flektor-definition-signature-v1\0";

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd)]
/// SHA-256 digest identifying a canonical workflow definition artifact.
pub struct DefinitionDigest(String);

impl DefinitionDigest {
    /// Computes the canonical `sha256:` digest from serialized definition bytes.
    pub fn from_canonical_bytes(bytes: &[u8]) -> Self {
        Self(format!(
            "{DIGEST_PREFIX}{}",
            hex::encode(Sha256::digest(bytes))
        ))
    }

    /// Returns the digest in its canonical textual form.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for DefinitionDigest {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for DefinitionDigest {
    type Err = DefinitionError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let hex_value = value
            .strip_prefix(DIGEST_PREFIX)
            .ok_or_else(|| DefinitionError::InvalidDigest(value.into()))?;
        if hex_value.len() != 64
            || !hex_value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        {
            return Err(DefinitionError::InvalidDigest(value.into()));
        }
        Ok(Self(value.into()))
    }
}

impl Serialize for DefinitionDigest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for DefinitionDigest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(DeError::custom)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Provenance recorded for a workflow definition and its source revision.
pub struct DefinitionProvenance {
    /// Source kind or location that produced the definition.
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional reference supplied by the source system.
    pub source_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Immutable source reference used to resolve this definition.
    pub immutable_reference: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Revision resolved from the source reference.
    pub resolved_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Entrypoint selected within the source artifact.
    pub entrypoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Resolver implementation that loaded the source.
    pub resolver: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Importing workflow or artifact, when this definition was imported.
    pub imported_by: Option<String>,
}

impl DefinitionProvenance {
    /// Creates provenance for a definition authored locally.
    pub fn local() -> Self {
        Self {
            source: "local".into(),
            ..Self::default()
        }
    }

    fn validate(&self) -> Result<(), DefinitionError> {
        if self.source.trim().is_empty() {
            return Err(DefinitionError::InvalidProvenance(
                "source is required".into(),
            ));
        }
        if self
            .immutable_reference
            .as_ref()
            .is_some_and(|value| value.trim().is_empty())
            || self
                .source_ref
                .as_ref()
                .is_some_and(|value| value.trim().is_empty())
            || self
                .resolved_revision
                .as_ref()
                .is_some_and(|value| value.trim().is_empty())
            || self
                .imported_by
                .as_ref()
                .is_some_and(|value| value.trim().is_empty())
        {
            return Err(DefinitionError::InvalidProvenance(
                "provenance values must not be blank".into(),
            ));
        }
        if self
            .entrypoint
            .as_ref()
            .is_some_and(|value| value.trim().is_empty())
            || self
                .resolver
                .as_ref()
                .is_some_and(|value| value.trim().is_empty())
        {
            return Err(DefinitionError::InvalidProvenance(
                "provenance values must not be blank".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DefinitionSignature {
    pub key_id: String,
    pub signature: Vec<u8>,
}

impl DefinitionSignature {
    fn validate(&self) -> Result<(), DefinitionError> {
        if self.key_id.trim().is_empty() || self.signature.is_empty() {
            return Err(DefinitionError::InvalidSignature);
        }
        Ok(())
    }
}

/// Staged canonical bytes and their integrity metadata for a workflow definition.
///
/// An artifact is first staged from canonical bytes, then validated locally,
/// and optionally verified against a trust policy. [`DefinitionArtifact::validate`]
/// checks integrity; [`DefinitionArtifact::verify_trust`] additionally checks
/// the configured signing authority.
///
/// # Invariants
///
/// The digest is the SHA-256 digest of `canonical_bytes` with the `sha256:`
/// prefix. The artifact schema version, provenance, and optional signature must
/// be valid before registration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DefinitionArtifact {
    pub schema_version: u16,
    pub canonical_bytes: Vec<u8>,
    pub digest: DefinitionDigest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<DefinitionSignature>,
    #[serde(default)]
    pub provenance: DefinitionProvenance,
}

impl DefinitionArtifact {
    pub fn stage(canonical_bytes: Vec<u8>, provenance: DefinitionProvenance) -> Self {
        let digest = DefinitionDigest::from_canonical_bytes(&canonical_bytes);
        Self {
            schema_version: DEFINITION_ARTIFACT_SCHEMA_VERSION,
            canonical_bytes,
            digest,
            signature: None,
            provenance,
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: documents are serializable."
    )]
    pub fn from_workflow_document(
        document: &WorkflowDocument,
        provenance: DefinitionProvenance,
    ) -> Self {
        let bytes =
            DocumentHash::canonical_definition_bytes(document).expect("documents are serializable");
        Self::stage(bytes, provenance)
    }

    /// Validates local artifact integrity without consulting a trust root.
    ///
    /// # Errors
    ///
    /// Returns [`DefinitionError`] if the schema version, canonical bytes,
    /// provenance, digest, or signature shape is invalid.
    ///
    /// # Panics
    ///
    /// This method does not panic. All malformed artifact input is returned as
    /// a typed error.
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_contracts::domain::workflow::{
    ///     DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance,
    /// };
    ///
    /// let artifact = DefinitionArtifact::stage(
    ///     br#"{"apiVersion":"1.0.0"}"#.to_vec(),
    ///     DefinitionProvenance::local(),
    /// );
    ///
    /// assert_eq!(
    ///     artifact.validate().expect("artifact is valid"),
    ///     DefinitionLifecycle::Validated
    /// );
    /// ```
    pub fn validate(&self) -> Result<DefinitionLifecycle, DefinitionError> {
        if self.schema_version != DEFINITION_ARTIFACT_SCHEMA_VERSION {
            return Err(DefinitionError::UnsupportedSchema(self.schema_version));
        }
        if self.canonical_bytes.is_empty() {
            return Err(DefinitionError::EmptyArtifact);
        }
        self.provenance.validate()?;
        let actual = DefinitionDigest::from_canonical_bytes(&self.canonical_bytes);
        if actual != self.digest {
            return Err(DefinitionError::DigestMismatch {
                expected: self.digest.clone(),
                actual,
            });
        }
        if let Some(signature) = &self.signature {
            signature.validate()?;
        }
        Ok(DefinitionLifecycle::Validated)
    }

    pub async fn verify_trust(
        &self,
        scope: &ProductScope,
        policy: DefinitionTrustPolicy,
        roots: Option<&dyn DefinitionTrustRootPort>,
    ) -> Result<DefinitionLifecycle, DefinitionError> {
        self.validate()?;
        scope
            .validate()
            .map_err(|error| DefinitionError::InvalidScope(error.to_string()))?;
        let Some(signature) = &self.signature else {
            return match policy {
                DefinitionTrustPolicy::Optional => Ok(DefinitionLifecycle::Validated),
                DefinitionTrustPolicy::Required => Err(DefinitionError::SignatureRequired),
            };
        };
        verify_definition_signature(self, scope, signature, roots).await?;
        Ok(DefinitionLifecycle::Trusted)
    }

    pub fn signature_payload(&self, scope: &ProductScope) -> Vec<u8> {
        let mut payload = Vec::with_capacity(192);
        payload.extend_from_slice(SIGNATURE_DOMAIN);
        payload.extend_from_slice(self.digest.as_str().as_bytes());
        payload.push(0);
        payload.extend_from_slice(scope.canonical_key().as_bytes());
        payload.push(0);
        payload.extend_from_slice(self.schema_version.to_string().as_bytes());
        payload
    }
}

async fn verify_definition_signature(
    artifact: &DefinitionArtifact,
    scope: &ProductScope,
    signature: &DefinitionSignature,
    roots: Option<&dyn DefinitionTrustRootPort>,
) -> Result<(), DefinitionError> {
    let roots = roots.ok_or(DefinitionError::TrustRootUnavailable)?;
    let public_key = roots.ed25519_public_key(&signature.key_id).await?;
    let public_key = public_key.ok_or_else(|| DefinitionError::UnknownTrustRoot {
        key_id: signature.key_id.clone(),
    })?;
    UnparsedPublicKey::new(&ED25519, public_key)
        .verify(&artifact.signature_payload(scope), &signature.signature)
        .map_err(|_| DefinitionError::InvalidSignature)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DefinitionLifecycle {
    #[default]
    Staged,
    Validated,
    Trusted,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DefinitionTrustPolicy {
    #[default]
    Optional,
    Required,
}

#[async_trait]
pub trait DefinitionTrustRootPort: Send + Sync {
    async fn ed25519_public_key(&self, key_id: &str) -> Result<Option<Vec<u8>>, DefinitionError>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionBinding {
    pub scope: ProductScope,
    pub definition_id: String,
    pub version: Version,
    pub digest: DefinitionDigest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_tag: Option<String>,
}

impl ExecutionBinding {
    pub fn new(
        scope: ProductScope,
        definition_id: impl Into<String>,
        version: Version,
        digest: DefinitionDigest,
    ) -> Result<Self, DefinitionError> {
        let definition_id = definition_id.into();
        scope
            .validate()
            .map_err(|error| DefinitionError::InvalidScope(error.to_string()))?;
        Component::validate(&definition_id, "definition_id")
            .map_err(|error| DefinitionError::InvalidBinding(error.to_string()))?;
        let version_tag = None;
        Ok(Self {
            scope,
            definition_id,
            version,
            digest,
            version_tag,
        })
    }

    pub fn with_version_tag(
        mut self,
        version_tag: impl Into<String>,
    ) -> Result<Self, DefinitionError> {
        let version_tag = version_tag.into();
        validate_version_tag(&version_tag)?;
        self.version_tag = Some(version_tag);
        Ok(self)
    }

    pub fn registry_key(&self) -> String {
        format!(
            "{}/{}@{}",
            self.scope.canonical_key(),
            self.definition_id,
            self.version
        )
    }
}

pub fn validate_version_tag(value: &str) -> Result<(), DefinitionError> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(DefinitionError::InvalidBinding(
            "invalid version_tag".into(),
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DefinitionError {
    #[error("definition digest must be sha256:<64 lower-case hex>: <redacted>")]
    InvalidDigest(String),
    #[error("definition artifact uses unsupported schema version {0}")]
    UnsupportedSchema(u16),
    #[error("definition artifact canonical bytes are empty")]
    EmptyArtifact,
    #[error("definition canonical encoding failed: <redacted>")]
    CanonicalEncoding(String),
    #[error("definition digest mismatch: expected {expected}, actual {actual}")]
    DigestMismatch {
        expected: DefinitionDigest,
        actual: DefinitionDigest,
    },
    #[error("definition provenance is invalid: <redacted>")]
    InvalidProvenance(String),
    #[error("definition signature is invalid")]
    InvalidSignature,
    #[error("definition signature is required by trust policy")]
    SignatureRequired,
    #[error("definition trust root provider is unavailable")]
    TrustRootUnavailable,
    #[error("definition trust root is unknown: {key_id}")]
    UnknownTrustRoot { key_id: String },
    #[error("definition scope is invalid: <redacted>")]
    InvalidScope(String),
    #[error("execution binding is invalid: <redacted>")]
    InvalidBinding(String),
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionDigest, DefinitionError, DefinitionLifecycle,
        DefinitionProvenance, DefinitionSignature, DefinitionTrustPolicy, DefinitionTrustRootPort,
        DocumentHash, ExecutionBinding, ProductScope, Version, WorkflowDocument,
    };
    use async_trait::async_trait;
    use std::collections::BTreeMap;

    use ring::rand::SystemRandom;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    struct Roots(BTreeMap<String, Vec<u8>>);

    #[async_trait]
    impl DefinitionTrustRootPort for Roots {
        async fn ed25519_public_key(
            &self,
            key_id: &str,
        ) -> Result<Option<Vec<u8>>, DefinitionError> {
            Ok(self.0.get(key_id).cloned())
        }
    }

    fn scope() -> ProductScope {
        ProductScope::new("org", "project", "prod").expect("scope")
    }

    #[test]
    fn a_provenance_with_a_blank_source_or_blank_values_is_rejected() {
        // Arrange
        let blank_source = DefinitionProvenance {
            source: "  ".into(),
            ..DefinitionProvenance::default()
        };
        let blank_reference = DefinitionProvenance {
            immutable_reference: Some("  ".into()),
            ..DefinitionProvenance::local()
        };
        let blank_revision = DefinitionProvenance {
            resolved_revision: Some("  ".into()),
            ..DefinitionProvenance::local()
        };
        let blank_importer = DefinitionProvenance {
            imported_by: Some("  ".into()),
            ..DefinitionProvenance::local()
        };

        // Act
        let results = [
            DefinitionArtifact::stage(b"bytes".to_vec(), blank_source).validate(),
            DefinitionArtifact::stage(b"bytes".to_vec(), blank_reference).validate(),
            DefinitionArtifact::stage(b"bytes".to_vec(), blank_revision).validate(),
            DefinitionArtifact::stage(b"bytes".to_vec(), blank_importer).validate(),
        ];

        // Assert
        assert!(
            results
                .iter()
                .all(|result| matches!(result, Err(DefinitionError::InvalidProvenance(_))))
        );
    }

    #[test]
    fn an_artifact_rejects_an_unsupported_schema_empty_bytes_and_a_digest_mismatch() {
        // Arrange
        let mut wrong_schema =
            DefinitionArtifact::stage(b"bytes".to_vec(), DefinitionProvenance::local());
        wrong_schema.schema_version = 99;
        let empty = DefinitionArtifact::stage(Vec::new(), DefinitionProvenance::local());
        let mut mismatched =
            DefinitionArtifact::stage(b"bytes".to_vec(), DefinitionProvenance::local());
        mismatched.canonical_bytes = b"other".to_vec();

        // Act
        let schema_result = wrong_schema.validate();
        let empty_result = empty.validate();
        let digest_result = mismatched.validate();

        // Assert
        assert_eq!(schema_result, Err(DefinitionError::UnsupportedSchema(99)));
        assert_eq!(empty_result, Err(DefinitionError::EmptyArtifact));
        assert!(matches!(
            digest_result,
            Err(DefinitionError::DigestMismatch { .. })
        ));
    }

    #[test]
    fn a_signature_with_a_blank_key_or_no_bytes_is_rejected() {
        // Arrange
        let mut blank_key =
            DefinitionArtifact::stage(b"bytes".to_vec(), DefinitionProvenance::local());
        blank_key.signature = Some(DefinitionSignature {
            key_id: "  ".into(),
            signature: vec![1],
        });
        let mut empty_signature =
            DefinitionArtifact::stage(b"bytes".to_vec(), DefinitionProvenance::local());
        empty_signature.signature = Some(DefinitionSignature {
            key_id: "root".into(),
            signature: Vec::new(),
        });

        // Act
        let key_result = blank_key.validate();
        let signature_result = empty_signature.validate();

        // Assert
        assert_eq!(key_result, Err(DefinitionError::InvalidSignature));
        assert_eq!(signature_result, Err(DefinitionError::InvalidSignature));
    }

    #[test]
    fn a_staged_artifact_validates_and_reports_it_is_only_validated() {
        // Arrange
        let artifact = DefinitionArtifact::stage(b"bytes".to_vec(), DefinitionProvenance::local());

        // Act
        let lifecycle = artifact.validate().expect("validates");

        // Assert
        assert_eq!(lifecycle, DefinitionLifecycle::Validated);
        assert_eq!(DefinitionLifecycle::default(), DefinitionLifecycle::Staged);
        assert_eq!(
            DefinitionTrustPolicy::default(),
            DefinitionTrustPolicy::Optional
        );
    }

    #[test]
    fn an_execution_binding_rejects_an_invalid_scope_or_definition_id() {
        // Arrange
        let digest = DefinitionDigest::from_canonical_bytes(b"bytes");
        let bad_scope = ProductScope {
            organization_id: "  ".into(),
            project_id: "p".into(),
            environment: "e".into(),
        };

        // Act
        let scope_result =
            ExecutionBinding::new(bad_scope, "orders", Version::init(), digest.clone());
        let id_result = ExecutionBinding::new(scope(), "  ", Version::init(), digest);

        // Assert
        assert!(matches!(
            scope_result,
            Err(DefinitionError::InvalidScope(_))
        ));
        assert!(matches!(id_result, Err(DefinitionError::InvalidBinding(_))));
    }

    #[test]
    fn every_definition_error_renders_a_message() {
        // Arrange
        let errors = [
            DefinitionError::InvalidDigest("d".into()),
            DefinitionError::UnsupportedSchema(2),
            DefinitionError::EmptyArtifact,
            DefinitionError::CanonicalEncoding("boom".into()),
            DefinitionError::DigestMismatch {
                expected: DefinitionDigest::from_canonical_bytes(b"a"),
                actual: DefinitionDigest::from_canonical_bytes(b"b"),
            },
            DefinitionError::InvalidProvenance("p".into()),
            DefinitionError::InvalidSignature,
            DefinitionError::SignatureRequired,
            DefinitionError::TrustRootUnavailable,
            DefinitionError::UnknownTrustRoot {
                key_id: "root".into(),
            },
            DefinitionError::InvalidScope("s".into()),
            DefinitionError::InvalidBinding("b".into()),
        ];

        // Act
        let rendered: Vec<String> = errors.iter().map(ToString::to_string).collect();

        // Assert
        assert!(rendered.iter().all(|message| !message.is_empty()));
    }

    #[tokio::test]
    async fn verifying_trust_without_a_root_provider_is_reported() {
        // Arrange
        let mut artifact =
            DefinitionArtifact::stage(b"bytes".to_vec(), DefinitionProvenance::local());
        artifact.signature = Some(DefinitionSignature {
            key_id: "root".into(),
            signature: vec![1],
        });

        // Act
        let result = artifact
            .verify_trust(&scope(), DefinitionTrustPolicy::Required, None)
            .await;

        // Assert
        assert_eq!(result, Err(DefinitionError::TrustRootUnavailable));
    }

    #[tokio::test]
    async fn verifying_trust_against_an_unknown_root_is_reported() {
        // Arrange
        let mut artifact =
            DefinitionArtifact::stage(b"bytes".to_vec(), DefinitionProvenance::local());
        artifact.signature = Some(DefinitionSignature {
            key_id: "missing".into(),
            signature: vec![1],
        });
        let roots = Roots(BTreeMap::new());

        // Act
        let result = artifact
            .verify_trust(&scope(), DefinitionTrustPolicy::Required, Some(&roots))
            .await;

        // Assert
        assert!(matches!(
            result,
            Err(DefinitionError::UnknownTrustRoot { .. })
        ));
    }

    #[tokio::test]
    async fn verifying_trust_with_an_invalid_scope_is_reported() {
        // Arrange
        let artifact = DefinitionArtifact::stage(b"bytes".to_vec(), DefinitionProvenance::local());
        let bad_scope = ProductScope {
            organization_id: "  ".into(),
            project_id: "p".into(),
            environment: "e".into(),
        };

        // Act
        let result = artifact
            .verify_trust(&bad_scope, DefinitionTrustPolicy::Optional, None)
            .await;

        // Assert
        assert!(matches!(result, Err(DefinitionError::InvalidScope(_))));
    }

    #[test]
    fn digest_is_strict_and_uses_existing_canonical_bytes() {
        // Arrange
        let document = WorkflowDocument::from_json_str(
            r#"{"api_version":"1.0.0","workflow":{"id":"definition"},"nodes":[]}"#,
        )
        .expect("document");
        let artifact =
            // Act
            DefinitionArtifact::from_workflow_document(&document, DefinitionProvenance::local());

        // Assert
        assert_eq!(
            artifact.digest.as_str(),
            format!(
                "sha256:{}",
                DocumentHash::definition_hash(&document).expect("hash")
            )
        );
        assert!("sha256:ABCDEF".parse::<DefinitionDigest>().is_err());
        assert!(
            "md5:00000000000000000000000000000000"
                .parse::<DefinitionDigest>()
                .is_err()
        );
    }

    #[tokio::test]
    async fn signature_is_bound_to_digest_scope_and_schema() {
        let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).expect("key");
        let key = Ed25519KeyPair::from_pkcs8(key.as_ref()).expect("key pair");
        let mut artifact = DefinitionArtifact::stage(
            b"canonical definition".to_vec(),
            DefinitionProvenance::local(),
        );
        artifact.signature = Some(DefinitionSignature {
            key_id: "root-a".into(),
            signature: key
                .sign(&artifact.signature_payload(&scope()))
                .as_ref()
                .to_vec(),
        });
        let roots = Roots(BTreeMap::from([(
            "root-a".into(),
            key.public_key().as_ref().to_vec(),
        )]));
        assert_eq!(
            artifact
                .verify_trust(&scope(), DefinitionTrustPolicy::Required, Some(&roots))
                .await
                .expect("trusted"),
            DefinitionLifecycle::Trusted
        );
        assert_eq!(
            artifact
                .verify_trust(
                    &ProductScope::new("org", "other", "prod").expect("scope"),
                    DefinitionTrustPolicy::Required,
                    Some(&roots),
                )
                .await,
            Err(DefinitionError::InvalidSignature)
        );
    }

    #[tokio::test]
    async fn unsigned_is_only_allowed_by_optional_policy() {
        let artifact = DefinitionArtifact::stage(
            b"canonical definition".to_vec(),
            DefinitionProvenance::local(),
        );
        assert_eq!(
            artifact
                .verify_trust(&scope(), DefinitionTrustPolicy::Optional, None)
                .await,
            Ok(DefinitionLifecycle::Validated)
        );
        assert_eq!(
            artifact
                .verify_trust(&scope(), DefinitionTrustPolicy::Required, None)
                .await,
            Err(DefinitionError::SignatureRequired)
        );
    }

    #[test]
    fn binding_is_immutable_identity() {
        // Arrange
        let artifact = DefinitionArtifact::stage(
            b"canonical definition".to_vec(),
            DefinitionProvenance::local(),
        );
        let binding =
            ExecutionBinding::new(scope(), "invoice", Version::new(1, 2, 3), artifact.digest)
                // Act
                .expect("binding");

        // Assert
        assert_eq!(binding.registry_key(), "org/project/prod/invoice@1.2.3");
    }

    #[test]
    fn version_tag_is_metadata_and_validated_without_changing_registry_key_or_digest() {
        // Arrange
        let artifact = DefinitionArtifact::stage(
            b"canonical definition".to_vec(),
            DefinitionProvenance::local(),
        );
        let binding =
            ExecutionBinding::new(scope(), "invoice", Version::new(1, 2, 3), artifact.digest)
                .expect("binding");

        // Act
        let tagged = binding.clone().with_version_tag("production").expect("tag");
        let invalid = tagged.clone().with_version_tag("bad tag");

        // Assert
        assert_eq!(tagged.digest, binding.digest);
        assert_eq!(tagged.registry_key(), binding.registry_key());
        assert_eq!(
            invalid,
            Err(DefinitionError::InvalidBinding(
                "invalid version_tag".into()
            ))
        );
    }
}

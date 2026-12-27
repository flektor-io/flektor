use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::AssetRef;
use crate::domain::utils::CanonicalJson;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ports::BlobRef;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResolvedAsset {
    pub reference: AssetRef,
    pub payload: Value,
}

impl ResolvedAsset {
    pub fn verify(&self, requested: &AssetRef) -> Result<(), CoreError> {
        requested.validate()?;
        self.reference.validate()?;
        if self.reference.id != requested.id || self.reference.version != requested.version {
            return Err(CoreError::InvalidCommand {
                reason: "resolved asset identity differs from pin".into(),
            });
        }
        if let Some(digest) = &requested.digest {
            let actual = Self::payload_digest(&self.payload)?;
            if self.reference.digest.as_deref() != Some(digest) || actual != *digest {
                return Err(CoreError::InvalidCommand {
                    reason: "resolved asset digest does not match pin".into(),
                });
            }
        }
        Ok(())
    }

    pub fn payload_digest(payload: &Value) -> Result<String, CoreError> {
        let canonical = CanonicalJson::canonicalize(payload);
        let bytes = serde_json::to_vec(&canonical).map_err(|_error| CoreError::InvalidCommand {
            reason: format!(
                "cannot canonicalize asset payload: {error}",
                error = "<redacted>"
            ),
        })?;
        Ok(BlobRef::content_hash(&bytes))
    }
}

#[async_trait]
pub trait AssetResolverPort: Send + Sync {
    async fn resolve(
        &self,
        context: &NodeContext,
        reference: &AssetRef,
    ) -> Result<ResolvedAsset, CoreError>;
}

#[cfg(test)]
mod tests {
    use crate::ports::asset::{AssetRef, ResolvedAsset, Value};
    use serde_json::json;

    fn asset(payload: Value) -> ResolvedAsset {
        let digest = ResolvedAsset::payload_digest(&payload).expect("digest");
        ResolvedAsset {
            reference: AssetRef {
                id: "pricing".into(),
                version: 1,
                digest: Some(digest),
            },
            payload,
        }
    }

    #[test]
    fn an_opaque_asset_verifies_identity_and_canonical_payload_digest() {
        // Arrange
        let resolved = asset(json!({"b": 2, "a": 1}));
        let requested = resolved.reference.clone();

        // Act
        let verified = resolved.verify(&requested);

        // Assert
        assert!(verified.is_ok());
        assert_eq!(
            ResolvedAsset::payload_digest(&json!({"a": 1, "b": 2})).expect("digest"),
            requested.digest.expect("pin")
        );
    }

    #[test]
    fn asset_verification_rejects_identity_and_digest_mismatches() {
        // Arrange
        let resolved = asset(json!({"value": true}));
        let wrong_identity = AssetRef {
            id: "other".into(),
            ..resolved.reference.clone()
        };
        let wrong_digest = AssetRef {
            digest: Some(format!("sha256:{}", "a".repeat(64))),
            ..resolved.reference.clone()
        };

        // Act
        let identity_error = resolved.verify(&wrong_identity);
        let digest_error = resolved.verify(&wrong_digest);

        // Assert
        assert!(identity_error.is_err());
        assert!(digest_error.is_err());
    }
}

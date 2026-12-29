use serde::{Deserialize, Serialize};

use crate::domain::error::CoreError;
pub const ASSET_MAX_ID_BYTES: usize = 128;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AssetRef {
    pub id: String,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

impl AssetRef {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.id.trim().is_empty() || self.id.len() > ASSET_MAX_ID_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "asset id must be non-empty and at most 128 bytes".into(),
            });
        }
        if self.version == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "asset version must be positive".into(),
            });
        }
        let digest = self
            .digest
            .as_deref()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "asset digest is required for an executable asset pin".into(),
            })?;
        if !digest.starts_with("sha256:")
            || digest.len() != "sha256:".len() + 64
            || digest["sha256:".len()..]
                .bytes()
                .any(|byte| !byte.is_ascii_hexdigit() || byte.is_ascii_uppercase())
        {
            return Err(CoreError::InvalidCommand {
                reason: "asset digest must be a lowercase SHA-256 hex digest".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::state::{ASSET_MAX_ID_BYTES, AssetRef};
    use serde_json::json;

    fn asset() -> AssetRef {
        AssetRef {
            id: "asset".into(),
            version: 1,
            digest: Some(format!("sha256:{}", "a".repeat(64))),
        }
    }

    #[test]
    fn mutant_killer_asset_id_of_exactly_the_maximum_length_validates() {
        // Arrange
        let pin = AssetRef {
            id: "x".repeat(ASSET_MAX_ID_BYTES),
            ..asset()
        };

        // Act
        let result = pin.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn a_complete_asset_pin_validates() {
        // Arrange
        let pin = asset();

        // Act
        let result = pin.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn an_empty_or_oversized_id_is_rejected() {
        // Arrange
        let empty = AssetRef {
            id: "   ".into(),
            ..asset()
        };
        let oversized = AssetRef {
            id: "x".repeat(ASSET_MAX_ID_BYTES + 1),
            ..asset()
        };

        // Act
        let empty_result = empty.validate();
        let oversized_result = oversized.validate();

        // Assert
        assert!(empty_result.is_err());
        assert!(oversized_result.is_err());
    }

    #[test]
    fn a_zero_version_is_rejected() {
        // Arrange
        let pin = AssetRef {
            version: 0,
            ..asset()
        };

        // Act
        let result = pin.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_missing_digest_is_rejected() {
        // Arrange
        let pin = AssetRef {
            digest: None,
            ..asset()
        };

        // Act
        let result = pin.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_digest_that_is_not_lowercase_sha256_hex_is_rejected() {
        // Arrange
        let wrong_prefix = AssetRef {
            digest: Some(format!("sha1:{}", "a".repeat(64))),
            ..asset()
        };
        let wrong_length = AssetRef {
            digest: Some("sha256:abc".into()),
            ..asset()
        };
        let uppercase = AssetRef {
            digest: Some(format!("sha256:{}", "A".repeat(64))),
            ..asset()
        };
        let non_hex = AssetRef {
            digest: Some(format!("sha256:{}", "z".repeat(64))),
            ..asset()
        };

        // Act
        let results = [
            wrong_prefix.validate(),
            wrong_length.validate(),
            uppercase.validate(),
            non_hex.validate(),
        ];

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn the_pin_round_trips_through_json_and_rejects_unknown_fields() {
        // Arrange
        let pin = asset();

        // Act
        let encoded = serde_json::to_value(&pin).expect("serialize");
        let decoded: AssetRef = serde_json::from_value(encoded.clone()).expect("deserialize");
        let unknown = serde_json::from_value::<AssetRef>(json!({
            "id": "asset",
            "version": 1,
            "extra": true
        }));

        // Assert
        assert_eq!(decoded, pin);
        assert_eq!(encoded["version"], json!(1));
        assert!(unknown.is_err());
    }

    #[test]
    fn the_default_pin_omits_the_digest_when_serialized() {
        // Arrange
        let pin = AssetRef::default();

        // Act
        let encoded = serde_json::to_value(&pin).expect("serialize");

        // Assert
        assert!(encoded.get("digest").is_none());
        assert_eq!(encoded["version"], json!(0));
    }
}

use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::utils::{CanonicalJson, JsonMap};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::ports::BlobRef;
pub const SCHEMA_MAX_ID_BYTES: usize = 128;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchemaRef {
    pub id: String,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

impl SchemaRef {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.id.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "schema reference id is required".into(),
            });
        }
        if self.id.len() > SCHEMA_MAX_ID_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "schema reference id exceeds 128 bytes".into(),
            });
        }
        if self.version == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "schema reference version must be greater than zero".into(),
            });
        }
        let digest = self
            .digest
            .as_deref()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "schema digest is required for an executable schemaRef".into(),
            })?;
        SchemaRef::validate_digest(digest)?;
        Ok(())
    }

    pub fn parse_wire(value: &serde_json::Value) -> Result<Self, CoreError> {
        let reference: Self = match value {
            serde_json::Value::Object(_) => {
                serde_json::from_value(value.clone()).map_err(|_error| {
                    CoreError::InvalidCommand {
                        reason: format!("invalid schemaRef: {error}", error = "<redacted>"),
                    }
                })?
            }
            _ => {
                return Err(CoreError::InvalidCommand {
                    reason: "schemaRef must be a pinned object with id, version and digest".into(),
                });
            }
        };
        reference.validate()?;
        Ok(reference)
    }

    pub fn wire_key(&self) -> String {
        format!("{}@{}", self.id, self.version)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSchema {
    pub reference: SchemaRef,
    pub schema: JsonMap,
}

impl ResolvedSchema {
    pub fn verify(&self, requested: &SchemaRef) -> Result<JsonMap, CoreError> {
        requested.validate()?;
        self.reference.validate()?;
        if self.reference.id != requested.id || self.reference.version != requested.version {
            return Err(CoreError::InvalidCommand {
                reason: "resolved schema identity does not match schemaRef".into(),
            });
        }
        if let Some(requested_digest) = &requested.digest
            && self.reference.digest.as_ref() != Some(requested_digest)
        {
            return Err(CoreError::InvalidCommand {
                reason: "resolved schema digest does not match schemaRef".into(),
            });
        }
        let canonical =
            CanonicalJson::canonicalize(&serde_json::Value::Object(self.schema.clone()));
        let bytes = serde_json::to_vec(&canonical).map_err(|_error| CoreError::Message {
            message: format!("encode resolved schema: {error}", error = "<redacted>"),
        })?;
        let actual = BlobRef::content_hash(&bytes);
        if self.reference.digest.as_deref() != Some(actual.as_str()) {
            return Err(CoreError::InvalidCommand {
                reason: "resolved schema content digest is invalid".into(),
            });
        }
        Ok(self.schema.clone())
    }
}

#[async_trait]
pub trait SchemaResolverPort: Send + Sync {
    async fn resolve(
        &self,
        context: &NodeContext,
        reference: &SchemaRef,
    ) -> Result<ResolvedSchema, CoreError>;
}

impl SchemaRef {
    fn validate_digest(value: &str) -> Result<(), CoreError> {
        if !value.starts_with("sha256:")
            || value.len() != "sha256:".len() + 64
            || !value["sha256:".len()..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(CoreError::InvalidCommand {
                reason: "schema digest must be sha256:<64 lowercase hex chars>".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::domain::utils::CanonicalJson;
    use crate::ports::schema::{BlobRef, JsonMap, ResolvedSchema, SCHEMA_MAX_ID_BYTES, SchemaRef};

    fn schema() -> JsonMap {
        json!({"type": "object", "properties": {"id": {"type": "string"}}})
            .as_object()
            .cloned()
            .expect("object")
    }

    fn digest_of(schema: &JsonMap) -> String {
        let canonical = CanonicalJson::canonicalize(&serde_json::Value::Object(schema.clone()));
        let bytes = serde_json::to_vec(&canonical).expect("serializes");
        BlobRef::content_hash(&bytes)
    }

    fn reference() -> SchemaRef {
        SchemaRef {
            id: "order".into(),
            version: 2,
            digest: Some(digest_of(&schema())),
        }
    }

    #[test]
    fn a_reference_needs_an_id_a_version_and_a_pinned_digest() {
        // Arrange
        let cases = [
            SchemaRef {
                id: "  ".into(),
                ..reference()
            },
            SchemaRef {
                id: "x".repeat(SCHEMA_MAX_ID_BYTES + 1),
                ..reference()
            },
            SchemaRef {
                version: 0,
                ..reference()
            },
            SchemaRef {
                digest: None,
                ..reference()
            },
            SchemaRef {
                digest: Some("md5:abc".into()),
                ..reference()
            },
            SchemaRef {
                digest: Some(format!("sha256:{}", "a".repeat(63))),
                ..reference()
            },
            SchemaRef {
                digest: Some(format!("sha256:{}", "A".repeat(64))),
                ..reference()
            },
        ];

        // Act
        let accepted = reference().validate();
        let rejected = cases.each_ref().map(|case| case.validate().is_err());

        // Assert
        assert!(accepted.is_ok());
        assert_eq!(rejected, [true; 7]);
    }

    #[test]
    fn the_wire_form_is_parsed_only_as_a_pinned_object() {
        // Arrange
        let pinned = serde_json::to_value(reference()).expect("serializes");
        let bare = json!("order@2");
        let unpinned = json!({"id": "order", "version": 2});

        // Act
        let parsed = SchemaRef::parse_wire(&pinned).expect("reference");
        let not_an_object = SchemaRef::parse_wire(&bare);
        let without_digest = SchemaRef::parse_wire(&unpinned);
        let unknown_field = SchemaRef::parse_wire(&json!({"id": "order", "extra": 1}));

        // Assert
        assert_eq!(parsed, reference());
        assert!(not_an_object.is_err());
        assert!(without_digest.is_err());
        assert!(unknown_field.is_err());
    }

    #[test]
    fn the_wire_key_joins_the_id_and_the_version() {
        // Arrange
        let reference = reference();

        // Act
        let key = reference.wire_key();

        // Assert
        assert_eq!(key, "order@2");
    }

    #[test]
    fn a_resolved_schema_must_match_the_identity_the_digest_and_the_content() {
        // Arrange
        let resolved = ResolvedSchema {
            reference: reference(),
            schema: schema(),
        };
        let other_id = ResolvedSchema {
            reference: SchemaRef {
                id: "other".into(),
                ..reference()
            },
            schema: schema(),
        };
        let other_digest = ResolvedSchema {
            reference: SchemaRef {
                digest: Some(format!("sha256:{}", "b".repeat(64))),
                ..reference()
            },
            schema: schema(),
        };
        let other_content = ResolvedSchema {
            reference: reference(),
            schema: json!({"type": "string"})
                .as_object()
                .cloned()
                .expect("object"),
        };

        // Act
        let accepted = resolved.verify(&reference());
        let mismatched_id = other_id.verify(&reference());
        let mismatched_digest = other_digest.verify(&reference());
        let mismatched_content = other_content.verify(&reference());
        let invalid_request = resolved.verify(&SchemaRef::default());

        // Assert
        assert_eq!(accepted.expect("schema"), schema());
        assert!(mismatched_id.is_err());
        assert!(mismatched_digest.is_err());
        assert!(mismatched_content.is_err());
        assert!(invalid_request.is_err());
    }

    #[test]
    fn a_resolved_schema_is_verified_even_when_the_request_only_pins_the_identity() {
        // Arrange
        let schema = schema();
        let resolved = ResolvedSchema {
            reference: reference(),
            schema: schema.clone(),
        };
        let requested = SchemaRef {
            digest: Some(digest_of(&schema)),
            ..reference()
        };

        // Act
        let verified = resolved.verify(&requested).expect("schema");

        // Assert
        assert_eq!(verified, schema);
    }
}

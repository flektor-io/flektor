use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::domain::error::CoreError;
use crate::domain::utils::{CanonicalJson, CanonicalJsonError, FINGERPRINT_PREFIX};

impl From<CanonicalJsonError> for CoreError {
    fn from(_error: CanonicalJsonError) -> Self {
        Self::InvalidCommand {
            reason: "component fingerprint input is not canonicalizable".into(),
        }
    }
}

/// Shared validation and fingerprint helpers for domain identifiers.
pub struct Component;

impl Component {
    /// Computes the shared component fingerprint format.
    ///
    /// Callers must treat the canonical serialized bytes and the prefix as a
    /// compatibility contract. Values that cannot be represented by the shared
    /// JSON profile return an error and are never fingerprinted as empty bytes.
    pub fn fingerprint<T: Serialize>(value: &T) -> Result<String, CanonicalJsonError> {
        let encoded = CanonicalJson::serialize(value)?;
        Ok(format!(
            "{FINGERPRINT_PREFIX}{}",
            hex::encode(Sha256::digest(encoded))
        ))
    }

    /// Validates a non-empty component identifier within the standard byte limit.
    pub fn validate(value: &str, label: &str) -> Result<(), CoreError> {
        if value.trim().is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
            return Err(CoreError::InvalidCommand {
                reason: format!("invalid {label}"),
            });
        }
        Ok(())
    }

    /// Reports whether a durable component identifier uses an accepted ASCII token or digest.
    pub fn is_valid_id(value: &str) -> bool {
        let token = !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'));
        let digest = value.strip_prefix("sha256:").is_some_and(|digest| {
            digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        });
        token || digest
    }

    /// Validates a non-empty component identifier with a caller-supplied byte limit.
    pub fn validate_bounded(value: &str, label: &str, max_len: usize) -> Result<(), CoreError> {
        if value.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: format!("{label} must not be empty"),
            });
        }
        if value.len() > max_len {
            return Err(CoreError::InvalidCommand {
                reason: format!("{label} exceeds the {max_len} byte limit"),
            });
        }
        if value.chars().any(char::is_control) {
            return Err(CoreError::InvalidCommand {
                reason: format!("{label} must not contain control characters"),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::CanonicalJsonError;
    use crate::domain::utils::{Component, FINGERPRINT_PREFIX};
    use serde::Serialize;
    use serde::ser::Error as SerError;

    #[test]
    fn fingerprint_is_stable_for_the_same_value() {
        // Arrange
        let value = serde_json::json!({"a": 1});

        // Act
        let first = Component::fingerprint(&value).expect("serializable JSON");
        let second = Component::fingerprint(&value).expect("serializable JSON");

        // Assert
        assert_eq!(first, second);
        assert!(first.starts_with(FINGERPRINT_PREFIX));
    }

    #[test]
    fn fingerprint_returns_an_error_when_serialization_fails() {
        // Arrange
        struct Fail;
        impl Serialize for Fail {
            fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
                Err(SerError::custom("nope"))
            }
        }

        // Act
        let error = Component::fingerprint(&Fail).expect_err("serialization must fail");

        // Assert
        assert_eq!(error, CanonicalJsonError::Serialization);
    }

    #[test]
    fn fingerprint_canonicalizes_objects_and_rejects_unsafe_integers() {
        let first = serde_json::json!({"z": 1.0, "a": -0.0});
        let second: serde_json::Value =
            serde_json::from_str(r#"{"a":0.0,"z":1}"#).expect("valid JSON");

        assert_eq!(
            Component::fingerprint(&first).expect("canonical fingerprint"),
            Component::fingerprint(&second).expect("canonical fingerprint")
        );
        assert_eq!(
            Component::fingerprint(&serde_json::json!(9_007_199_254_740_992_u64)),
            Err(CanonicalJsonError::UnsafeInteger)
        );
    }

    #[test]
    fn durable_ids_accept_digest_fingerprints_and_reject_other_punctuation() {
        // Arrange
        let fingerprint = format!("sha256:{}", "a".repeat(64));

        // Act
        let valid_digest = Component::is_valid_id(&fingerprint);
        let valid_token = Component::is_valid_id("quarantine-1");
        let invalid = Component::is_valid_id("quarantine:1");

        // Assert
        assert!(valid_digest);
        assert!(valid_token);
        assert!(!invalid);
    }

    #[test]
    fn component_validation_rejects_empty_control_and_oversize() {
        // Arrange
        let oversized = "x".repeat(257);

        // Act
        let unbounded = ["ok", "   ", "bad\n", oversized.as_str()]
            .map(|value| Component::validate(value, "label").is_ok());
        let bounded = [("ok", 8), ("  ", 8), ("too-long", 4), ("bad\t", 8)]
            .map(|(value, max)| Component::validate_bounded(value, "name", max).is_ok());

        // Assert
        assert_eq!(unbounded, [true, false, false, false]);
        assert_eq!(bounded, [true, false, false, false]);
    }
}

use serde::Serialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

/// A JSON object whose keys are strings.
pub type JsonObject = Map<String, Value>;

/// Compatibility alias for [`JsonObject`].
pub type JsonMap = JsonObject;

/// Returns the lowercase hexadecimal SHA-256 digest of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    hex::encode(digest)
}

/// Serializes `value` as JSON and returns the lowercase hexadecimal SHA-256 digest of the bytes.
pub fn sha256_json<T: Serialize>(value: &T) -> serde_json::Result<String> {
    serde_json::to_vec(value).map(|bytes| sha256_hex(&bytes))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{sha256_hex, sha256_json};

    #[test]
    fn digest_helpers_use_sha256_and_preserve_json_serialization() {
        // Arrange
        let value = json!({"value": 1});

        // Act
        let digest = sha256_json(&value).expect("json digest");

        // Assert
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(digest, sha256_hex(br#"{"value":1}"#));
    }
}

use crate::domain::context::NodeContext;
use async_trait::async_trait;

pub use crate::domain::runtime::{
    PersistenceRedactor, REDACTED_PLACEHOLDER, SecretError, SecretLabels, SecretMode, SecretScope,
    SecretString, SensitiveValue,
};
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretRef {
    #[serde(rename = "type")]
    pub r#type: String,
    #[serde(rename = "ref")]
    pub reference: String,
}

impl SecretRef {
    pub fn new(reference: impl Into<String>) -> Self {
        Self {
            r#type: "secret_ref".into(),
            reference: reference.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RotationWindow {
    pub current: SecretRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<SecretRef>,
}

impl RotationWindow {
    pub fn new(current: SecretRef, next: Option<SecretRef>) -> Self {
        Self { current, next }
    }
}

#[async_trait]
pub trait SecretProvider: Send + Sync {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError>;

    async fn rotation(&self, _name: &str) -> Option<RotationWindow> {
        None
    }
}

#[async_trait]
pub trait SecretStorePort: Send + Sync {
    async fn put(
        &self,
        context: &NodeContext,
        idempotency_key: &str,
        secret: SecretString,
    ) -> Result<SecretRef, SecretError>;

    async fn resolve(
        &self,
        context: &NodeContext,
        secret_ref: &SecretRef,
    ) -> Result<SecretString, SecretError>;
}

#[cfg(test)]
mod tests {
    use crate::ports::secrets::{RotationWindow, SecretRef};

    #[test]
    fn secret_reference_uses_the_wire_type_and_reference() {
        // Arrange
        let reference = SecretRef::new("credentials/api");

        // Act
        let encoded = serde_json::to_value(&reference).expect("serialize");
        let decoded: SecretRef = serde_json::from_value(encoded.clone()).expect("deserialize");

        // Assert
        assert_eq!(encoded["type"], "secret_ref");
        assert_eq!(encoded["ref"], "credentials/api");
        assert_eq!(decoded, reference);
    }

    #[test]
    fn rotation_window_serializes_references_without_secret_values() {
        let window = RotationWindow::new(
            SecretRef::new("env:API_KEY"),
            Some(SecretRef::new("env:API_KEY__NEXT")),
        );

        let encoded = serde_json::to_value(&window).expect("serialize");

        assert_eq!(encoded["current"]["ref"], "env:API_KEY");
        assert_eq!(encoded["next"]["ref"], "env:API_KEY__NEXT");
        assert!(!encoded.to_string().contains("secret-value"));
    }
}

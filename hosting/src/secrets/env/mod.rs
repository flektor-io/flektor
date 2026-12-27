//! Environment-backed secret provider for local Flektor hosts.
//!
//! The provider validates environment variable names, returns non-empty values as redacting
//! [`SecretString`] values, and reports rotation through the sibling `<name>__NEXT` variable.
//! Tests and embedders can supply an [`EnvironmentSource`] instead of reading process-global
//! environment state.
//!
//! Secret values are resolved at invocation time and are never included in rotation metadata.

use std::env::var_os;
use std::sync::Arc;

use async_trait::async_trait;
use flektor_contracts::ports::{
    RotationWindow, SecretError, SecretProvider, SecretRef, SecretString,
};

mod handles;
pub use handles::EnvSecretHandles;

pub trait EnvironmentSource: Send + Sync {
    fn value(&self, name: &str) -> Result<Option<SecretString>, SecretError>;
    fn present(&self, name: &str) -> Result<bool, SecretError>;
}

struct ProcessEnvironment;

#[expect(
    clippy::disallowed_methods,
    reason = "The environment secret provider is the explicit adapter that reads process environment values."
)]
impl EnvironmentSource for ProcessEnvironment {
    fn value(&self, name: &str) -> Result<Option<SecretString>, SecretError> {
        var_os(name)
            .map(|value| {
                value.into_string().map(SecretString::new).map_err(|_| {
                    SecretError::InvalidFormat("environment value is not UTF-8".into())
                })
            })
            .transpose()
    }

    fn present(&self, name: &str) -> Result<bool, SecretError> {
        Ok(var_os(name).is_some())
    }
}

pub struct EnvSecretProvider {
    source: Arc<dyn EnvironmentSource>,
}

impl EnvSecretProvider {
    pub fn new() -> Self {
        Self::with_source(Arc::new(ProcessEnvironment))
    }

    pub fn with_source(source: Arc<dyn EnvironmentSource>) -> Self {
        Self { source }
    }
}

impl Default for EnvSecretProvider {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl SecretProvider for EnvSecretProvider {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        validate_name(name)?;
        let secret = self
            .source
            .value(name)?
            .ok_or_else(|| SecretError::NotFound(name.into()))?;
        if secret.expose().is_empty() {
            return Err(SecretError::InvalidFormat(
                "environment secret is empty".into(),
            ));
        }
        Ok(secret)
    }

    async fn rotation(&self, name: &str) -> Option<RotationWindow> {
        if validate_name(name).is_err() || !self.source.present(name).ok()? {
            return None;
        }
        let next_name = format!("{name}__NEXT");
        let next = self
            .source
            .present(&next_name)
            .ok()
            .filter(|present| *present)
            .map(|_| SecretRef::new(format!("env:{next_name}")));
        Some(RotationWindow::new(
            SecretRef::new(format!("env:{name}")),
            next,
        ))
    }
}

fn validate_name(name: &str) -> Result<(), SecretError> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(SecretError::InvalidFormat(
            "secret name must use only letters, digits, '.', '-' or '_'".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "These tests compare the provider with the real process environment."
)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::env::{var, var_os};
    use std::process;
    use std::sync::Arc;

    use flektor_contracts::ports::{
        PersistenceRedactor, SecretError, SecretProvider, SecretScope, SecretString, SensitiveValue,
    };
    use serde_json::json;

    use super::{EnvSecretProvider, EnvironmentSource};

    struct MapEnvironment {
        values: BTreeMap<String, String>,
    }

    impl EnvironmentSource for MapEnvironment {
        fn value(&self, name: &str) -> Result<Option<SecretString>, SecretError> {
            Ok(self.values.get(name).map(SecretString::new))
        }

        fn present(&self, name: &str) -> Result<bool, SecretError> {
            Ok(self.values.contains_key(name))
        }
    }

    fn provider() -> EnvSecretProvider {
        EnvSecretProvider::with_source(Arc::new(MapEnvironment {
            values: BTreeMap::from([
                ("API_KEY".into(), "current-value".into()),
                ("API_KEY__NEXT".into(), "next-value".into()),
            ]),
        }))
    }

    fn missing_environment_name() -> String {
        (0..)
            .map(|suffix| format!("FLEKTOR_TEST_SECRET_MISSING_{}_{suffix}", process::id()))
            .find(|name| var_os(name).is_none())
            .expect("an unused environment name")
    }

    #[tokio::test]
    async fn process_environment_reads_existing_and_missing_values() {
        // Arrange
        let provider = EnvSecretProvider::default();
        let path = var("PATH").expect("test process PATH");
        let missing_name = missing_environment_name();

        // Act
        let resolved = provider.resolve("PATH").await;
        let rotation = provider.rotation("PATH").await;
        let missing = provider.resolve(&missing_name).await;
        let missing_rotation = provider.rotation(&missing_name).await;

        // Assert
        assert_eq!(resolved.expect("PATH secret").expose(), path);
        assert_eq!(
            rotation.expect("PATH rotation").current.reference,
            "env:PATH"
        );
        assert!(matches!(missing, Err(SecretError::NotFound(_))));
        assert!(missing_rotation.is_none());
    }

    #[tokio::test]
    async fn resolves_environment_secret_and_reports_missing_or_invalid_names() {
        // Arrange
        let provider = provider();

        // Act
        let resolved = provider.resolve("API_KEY").await.expect("secret");
        let missing = provider.resolve("MISSING").await;
        let invalid = provider.resolve("../secret").await;

        // Assert
        assert_eq!(resolved.expose(), "current-value");
        assert!(matches!(missing, Err(SecretError::NotFound(_))));
        assert!(matches!(invalid, Err(SecretError::InvalidFormat(_))));
    }

    #[tokio::test]
    async fn rotation_exposes_references_without_values() {
        // Arrange
        let provider = provider();

        // Act
        let rotation = provider.rotation("API_KEY").await.expect("rotation");
        let encoded = serde_json::to_value(&rotation).expect("rotation serialization");

        // Assert
        assert_eq!(rotation.current.reference, "env:API_KEY");
        assert_eq!(rotation.next.expect("next").reference, "env:API_KEY__NEXT");
        assert!(!encoded.to_string().contains("current-value"));
        assert!(!encoded.to_string().contains("next-value"));
    }

    #[tokio::test]
    async fn secret_serialization_uses_the_existing_redaction_contract() {
        // Arrange
        let provider = provider();
        let secret = provider.resolve("API_KEY").await.expect("secret");

        // Act
        let rendered = serde_json::to_value(&secret).expect("secret serialization");
        let scope = SecretScope::new(HashMap::from([(
            "api".into(),
            SecretString::new("current-value"),
        )]))
        .with_redaction_id("api", "api");
        let redacted = scope.redact_for_persistence(SensitiveValue::Public(json!({
            "value": secret.expose(),
        })));

        // Assert
        assert_eq!(rendered, json!("*****"));
        assert_eq!(redacted["value"], "[redacted:api]");
    }

    #[tokio::test]
    async fn empty_environment_values_are_rejected() {
        // Arrange
        let provider = EnvSecretProvider::with_source(Arc::new(MapEnvironment {
            values: BTreeMap::from([("EMPTY".into(), String::new())]),
        }));

        // Act
        let result = provider.resolve("EMPTY").await;

        // Assert
        assert!(matches!(result, Err(SecretError::InvalidFormat(_))));
    }

    #[tokio::test]
    async fn rotation_omits_a_missing_next_value() {
        // Arrange
        let provider = EnvSecretProvider::with_source(Arc::new(MapEnvironment {
            values: BTreeMap::from([("API_KEY".into(), "current-value".into())]),
        }));

        // Act
        let rotation = provider.rotation("API_KEY").await;

        // Assert
        assert_eq!(rotation.expect("current secret").next, None,);
    }
}

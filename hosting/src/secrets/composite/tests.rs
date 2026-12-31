use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use flektor_contracts::ports::{SecretError, SecretProvider, SecretString};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};

use super::{CompositeSecretResolver, SecretScheme};

struct Environment;

impl SecretHandleResolver for Environment {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        Ok(format!("environment {handle}").into_bytes())
    }
}

#[derive(Default)]
struct Versioned(AtomicUsize);

#[async_trait]
impl SecretProvider for Versioned {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        let version = self.0.fetch_add(1, Ordering::SeqCst);
        if name == "missing" {
            return Err(SecretError::NotFound(name.into()));
        }
        Ok(SecretString::new(format!("{name} {version}")))
    }
}

#[tokio::test]
async fn a_prepared_reference_is_served_and_refreshed() {
    // Arrange
    let resolver = CompositeSecretResolver::new()
        .with_provider(SecretScheme::Vault, Arc::new(Versioned::default()));

    // Act
    let before = SecretHandleResolver::resolve(&resolver, "vault:database#url");
    resolver
        .prepare(["vault:database#url"])
        .await
        .expect("prepare");
    let prepared = SecretHandleResolver::resolve(&resolver, "vault:database#url").expect("value");
    resolver.refresh().await.expect("refresh");
    let refreshed = SecretHandleResolver::resolve(&resolver, "vault:database#url").expect("value");

    // Assert
    assert!(before.is_err());
    assert_eq!(prepared, b"database#url 0");
    assert_eq!(refreshed, b"database#url 1");
}

#[tokio::test]
async fn environment_references_and_bare_names_use_the_environment() {
    // Arrange
    let resolver = CompositeSecretResolver::new().with_environment(Arc::new(Environment));

    // Act
    let scheme = SecretHandleResolver::resolve(&resolver, "env:TOKEN").expect("value");
    let bare = SecretProvider::resolve(&resolver, "TOKEN")
        .await
        .expect("value");

    // Assert
    assert_eq!(scheme, b"environment env:TOKEN");
    assert_eq!(bare.expose(), "environment TOKEN");
}

#[tokio::test]
async fn a_scheme_without_a_source_fails_closed_without_naming_the_target() {
    // Arrange
    let resolver = CompositeSecretResolver::new().with_environment(Arc::new(Environment));

    // Act
    let error = resolver
        .prepare(["vault:private/path#field"])
        .await
        .expect_err("no vault source");

    // Assert
    assert!(!resolver.serves("vault:private/path#field"));
    assert!(!error.to_string().contains("private"));
}

#[tokio::test]
async fn organization_policy_never_reads_an_asynchronous_reference() {
    // Arrange
    let resolver = CompositeSecretResolver::new()
        .with_provider(SecretScheme::File, Arc::new(Versioned::default()));
    resolver.prepare(["file:token"]).await.expect("prepare");

    // Act
    let result = resolver.resolve_for_organization("acme", "file:token");

    // Assert
    assert!(result.is_err());
}

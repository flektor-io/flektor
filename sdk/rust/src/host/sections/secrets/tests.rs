use serde_json::{Value, json};

use super::HostSecretsOptions;

fn section(authentication: &Value) -> Value {
    json!({
        "backend": "vault",
        "address": "https://vault.internal:8200",
        "authentication": authentication,
    })
}

#[test]
fn every_authentication_method_is_read_with_its_default_mount() {
    // Arrange
    let credential = |name: &str| json!({ "type": "secret_ref", "ref": name });
    let methods = [
        json!({ "method": "token", "token": credential("env:VAULT_TOKEN") }),
        json!({
            "method": "appRole",
            "roleId": credential("env:ROLE_ID"),
            "secretId": credential("file:secret-id"),
        }),
        json!({ "method": "kubernetes", "role": "payments", "jwt": credential("file:sa-token") }),
    ];

    for method in methods {
        // Act
        let options = serde_json::from_value::<HostSecretsOptions>(section(&method));

        // Assert
        assert!(options.is_ok(), "{options:?}");
    }
}

#[test]
fn unknown_fields_and_methods_are_rejected() {
    // Arrange
    let literal = section(&json!({ "method": "token", "token": "literal" }));
    let unknown = section(&json!({ "method": "userpass" }));

    // Act
    let literal = serde_json::from_value::<HostSecretsOptions>(literal);
    let unknown = serde_json::from_value::<HostSecretsOptions>(unknown);

    // Assert
    assert!(literal.is_err());
    assert!(unknown.is_err());
}

#[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
mod vault {
    use std::sync::Arc;

    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::ports::SecretRef;
    use flektor_host::host::AdapterBundle;
    use flektor_host::secrets::composite::CompositeSecretResolver;

    use crate::host::{HostSecretsOptions, HostVaultAuthentication};

    fn token(reference: &str) -> HostVaultAuthentication {
        HostVaultAuthentication::Token {
            token: SecretRef::new(reference),
        }
    }

    fn compose(options: &HostSecretsOptions) -> Result<AdapterBundle, CoreError> {
        options.compose(
            AdapterBundle::new(),
            Arc::new(CompositeSecretResolver::new()),
        )
    }

    #[test]
    fn the_section_registers_the_provider_and_the_store() {
        // Arrange
        let options =
            HostSecretsOptions::vault("https://vault.internal:8200", token("env:VAULT_TOKEN"));

        // Act
        let adapters = compose(&options).expect("compose");

        // Assert
        assert!(adapters.profile_has_port("secrets"));
        assert!(adapters.profile_has_port("secret_store"));
    }

    #[test]
    fn remote_plain_http_and_credentials_from_vault_are_rejected() {
        // Arrange
        let plain = HostSecretsOptions::vault("http://vault.internal:8200", token("env:TOKEN"));
        let circular =
            HostSecretsOptions::vault("https://vault.internal:8200", token("vault:a/b#c"));

        // Act
        let plain = compose(&plain);
        let circular = compose(&circular);

        // Assert
        assert!(plain.is_err());
        assert!(circular.is_err());
    }

    #[tokio::test]
    async fn an_unreachable_server_fails_the_startup() {
        // Arrange
        let options = HostSecretsOptions::vault("http://127.0.0.1:1", token("env:TOKEN"));

        // Act
        let provider = options
            .connect(Arc::new(CompositeSecretResolver::new()))
            .await;

        // Assert
        assert!(provider.is_err());
    }
}

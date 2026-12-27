use std::sync::Arc;

use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{
    ResourceLifecycle, RotationWindow, SecretError, SecretProvider, SecretRef, SecretString,
};

use crate::options::{VaultConfigurationError, VaultOptions};
use crate::vault_client::VaultClient;

pub struct VaultSecretProvider {
    pub(crate) client: Arc<VaultClient>,
}

impl VaultSecretProvider {
    pub fn new(
        options: VaultOptions,
        credential_provider: Arc<dyn SecretProvider>,
    ) -> Result<Self, VaultConfigurationError> {
        Ok(Self {
            client: Arc::new(VaultClient::new(options, credential_provider)?),
        })
    }
}

#[async_trait]
impl SecretProvider for VaultSecretProvider {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        self.client.read_named(name).await
    }

    async fn rotation(&self, name: &str) -> Option<RotationWindow> {
        let (path, field) = self.client.parse_secret_name(name).ok()?;
        let (current_version, next_version) = self.client.rotation_versions(&path).await.ok()??;
        let current = SecretRef::new(self.client.versioned_reference(
            &path,
            &field,
            current_version,
        ));
        let next = next_version
            .map(|version| SecretRef::new(self.client.versioned_reference(&path, &field, version)));
        Some(RotationWindow::new(current, next))
    }
}

#[async_trait]
impl ResourceLifecycle for VaultSecretProvider {
    fn name(&self) -> &str {
        "vault-secret-provider"
    }

    fn quiesce(&self) {}

    async fn health(&self) -> Result<(), CoreError> {
        self.client
            .ready()
            .await
            .map_err(|_| CoreError::SecretProviderUnavailable {
                reason: "Vault authentication is unavailable".into(),
            })
    }
}

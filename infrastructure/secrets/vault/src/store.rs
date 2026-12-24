use std::sync::Arc;

use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::ports::{SecretError, SecretRef, SecretStorePort, SecretString};
use sha2::{Digest, Sha256};

use crate::provider::VaultSecretProvider;
use crate::vault_client::VaultClient;

pub struct VaultSecretStore {
    client: Arc<VaultClient>,
}

impl VaultSecretStore {
    pub fn new(provider: &Arc<VaultSecretProvider>) -> Self {
        Self {
            client: Arc::clone(&provider.client),
        }
    }

    pub fn from_provider(provider: &VaultSecretProvider) -> Self {
        Self {
            client: Arc::clone(&provider.client),
        }
    }

    fn path(&self, context: &NodeContext, idempotency_key: &str) -> Result<String, SecretError> {
        if idempotency_key.is_empty()
            || idempotency_key.len() > 512
            || idempotency_key.chars().any(char::is_control)
        {
            return Err(SecretError::InvalidFormat(
                "Vault idempotency key is invalid".into(),
            ));
        }
        let scope_digest = hex::encode(Sha256::digest(
            context.execution.scope.canonical_key().as_bytes(),
        ));
        let key_digest = hex::encode(Sha256::digest(idempotency_key.as_bytes()));
        Ok(format!("flektor/idempotency/{scope_digest}/{key_digest}"))
    }

    fn reference(&self, path: &str) -> SecretRef {
        SecretRef::new(self.client.reference(path, "value"))
    }
}

#[async_trait]
impl SecretStorePort for VaultSecretStore {
    async fn put(
        &self,
        context: &NodeContext,
        idempotency_key: &str,
        secret: SecretString,
    ) -> Result<SecretRef, SecretError> {
        let path = self.path(context, idempotency_key)?;
        let reference = self.reference(&path);
        match self
            .client
            .write_cas_zero(&path, "value", secret.expose())
            .await
        {
            Ok(()) => Ok(reference),
            Err(write_error) => match self.client.read(&path, "value").await {
                Ok(existing) if existing.expose() == secret.expose() => Ok(reference),
                Ok(_) => Err(SecretError::Provider(
                    "Vault idempotency key conflicts with an existing value".into(),
                )),
                Err(_) => Err(write_error),
            },
        }
    }

    async fn resolve(
        &self,
        _context: &NodeContext,
        secret_ref: &SecretRef,
    ) -> Result<SecretString, SecretError> {
        if secret_ref.r#type != "secret_ref" {
            return Err(SecretError::InvalidFormat(
                "Vault secret reference type is invalid".into(),
            ));
        }
        let reference = self.client.parse_reference(&secret_ref.reference)?;
        if reference.field != "value" || !reference.path.starts_with("flektor/idempotency/") {
            return Err(SecretError::InvalidFormat(
                "Vault secret reference is invalid".into(),
            ));
        }
        self.client
            .read_version(&reference.path, &reference.field, reference.version)
            .await
    }
}

use std::sync::Arc;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{SecretProvider, SecretRef};
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

#[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
use std::time::Duration;

#[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
use flektor_contracts::ports::{ResourceLifecycle, SecretStorePort};
#[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
use flektor_host::secrets::vault::{
    VaultAuthentication, VaultOptions, VaultSecretProvider, VaultSecretStore,
};
#[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
use url::Url;

/// The source of `vault:` secret references.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(
    tag = "backend",
    rename_all = "lowercase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
#[non_exhaustive]
pub enum HostSecretsOptions {
    /// HashiCorp Vault or OpenBao.
    #[non_exhaustive]
    Vault {
        /// Origin of the server. Plain HTTP is accepted only for loopback.
        address: String,
        /// KV version 2 mount that holds the secrets.
        #[serde(default = "HostSecretsOptions::default_mount")]
        mount: String,
        /// How the Host signs in.
        authentication: HostVaultAuthentication,
        /// Timeout of one request, at most 30 seconds.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_timeout_ms: Option<u64>,
        /// How long before it expires the access token is renewed, at most 300 seconds.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refresh_before_expiry_ms: Option<u64>,
        /// Retries of a failed request, at most 3.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_retries: Option<u8>,
    },
}

/// How a Host signs in to Vault or OpenBao. Credentials are `env:` or `file:` references.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(
    tag = "method",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
#[non_exhaustive]
pub enum HostVaultAuthentication {
    /// An existing token.
    Token {
        /// Reference to the token.
        token: SecretRef,
    },
    /// The AppRole method.
    AppRole {
        /// Reference to the role identifier.
        role_id: SecretRef,
        /// Reference to the secret identifier.
        secret_id: SecretRef,
        /// Mount of the method.
        #[serde(default = "HostVaultAuthentication::default_app_role_mount")]
        mount: String,
    },
    /// The Kubernetes method.
    Kubernetes {
        /// Role bound to the service account.
        role: String,
        /// Reference to the service account token.
        jwt: SecretRef,
        /// Mount of the method.
        #[serde(default = "HostVaultAuthentication::default_kubernetes_mount")]
        mount: String,
    },
}

impl HostSecretsOptions {
    fn default_mount() -> String {
        "secret".into()
    }

    /// Creates the Vault section with the default mount and limits.
    #[must_use]
    pub fn vault(address: impl Into<String>, authentication: HostVaultAuthentication) -> Self {
        Self::Vault {
            address: address.into(),
            mount: Self::default_mount(),
            authentication,
            request_timeout_ms: None,
            refresh_before_expiry_ms: None,
            max_retries: None,
        }
    }

    /// Signs in and returns the provider of the `vault:` references.
    ///
    /// `bootstrap` resolves the credentials of the provider.
    #[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
    pub(crate) async fn connect(
        &self,
        bootstrap: Arc<dyn SecretProvider>,
    ) -> Result<Arc<dyn SecretProvider>, CoreError> {
        let provider = self.vault_provider(bootstrap)?;
        provider.health().await?;
        Ok(provider)
    }

    #[cfg(not(all(feature = "vault", not(target_arch = "wasm32"))))]
    pub(crate) async fn connect(
        &self,
        _bootstrap: Arc<dyn SecretProvider>,
    ) -> Result<Arc<dyn SecretProvider>, CoreError> {
        Err(Self::unavailable())
    }

    /// Registers the provider as `secrets` and its store as `secret_store`.
    #[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
    pub(crate) fn compose(
        &self,
        adapters: AdapterBundle,
        bootstrap: Arc<dyn SecretProvider>,
    ) -> Result<AdapterBundle, CoreError> {
        let provider = self.vault_provider(bootstrap)?;
        let store: Arc<dyn SecretStorePort> = Arc::new(VaultSecretStore::new(&provider));
        let secrets: Arc<dyn SecretProvider> = provider.clone();
        Ok(adapters
            .port("secrets", secrets)
            .port("secret_store", store)
            .resource(provider))
    }

    #[cfg(not(all(feature = "vault", not(target_arch = "wasm32"))))]
    pub(crate) fn compose(
        &self,
        _adapters: AdapterBundle,
        _bootstrap: Arc<dyn SecretProvider>,
    ) -> Result<AdapterBundle, CoreError> {
        Err(Self::unavailable())
    }

    #[cfg(not(all(feature = "vault", not(target_arch = "wasm32"))))]
    fn unavailable() -> CoreError {
        CoreError::CapabilityUnavailable {
            capability: "vault secrets".into(),
        }
    }

    #[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
    fn vault_provider(
        &self,
        bootstrap: Arc<dyn SecretProvider>,
    ) -> Result<Arc<VaultSecretProvider>, CoreError> {
        let Self::Vault {
            address,
            mount,
            authentication,
            request_timeout_ms,
            refresh_before_expiry_ms,
            max_retries,
        } = self;
        let invalid = || CoreError::InvalidCommand {
            reason: "the secrets section is invalid".into(),
        };
        let address = Url::parse(address).map_err(|_| invalid())?;
        let mut options = VaultOptions::new(address, mount.clone(), authentication.adapter()?);
        if let Some(milliseconds) = request_timeout_ms {
            options.request_timeout = Duration::from_millis(*milliseconds);
        }
        if let Some(milliseconds) = refresh_before_expiry_ms {
            options.refresh_before_expiry = Duration::from_millis(*milliseconds);
        }
        if let Some(retries) = max_retries {
            options.max_retries = *retries;
        }
        VaultSecretProvider::new(options, bootstrap)
            .map(Arc::new)
            .map_err(|_| invalid())
    }
}

impl HostVaultAuthentication {
    fn default_app_role_mount() -> String {
        "approle".into()
    }

    fn default_kubernetes_mount() -> String {
        "kubernetes".into()
    }
}

#[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
impl HostVaultAuthentication {
    fn adapter(&self) -> Result<VaultAuthentication, CoreError> {
        Ok(match self {
            Self::Token { token } => VaultAuthentication::Token {
                token_handle: Self::handle(token)?,
            },
            Self::AppRole {
                role_id,
                secret_id,
                mount,
            } => VaultAuthentication::AppRole {
                role_id_handle: Self::handle(role_id)?,
                secret_id_handle: Self::handle(secret_id)?,
                mount: mount.clone(),
            },
            Self::Kubernetes { role, jwt, mount } => VaultAuthentication::Kubernetes {
                role: role.clone(),
                jwt_handle: Self::handle(jwt)?,
                mount: mount.clone(),
            },
        })
    }

    /// A credential cannot come from the server that it opens.
    fn handle(credential: &SecretRef) -> Result<String, CoreError> {
        let reference = &credential.reference;
        if credential.r#type != "secret_ref"
            || !(reference.starts_with("env:") || reference.starts_with("file:"))
        {
            return Err(CoreError::InvalidCommand {
                reason: "Vault credentials must be env: or file: secret references".into(),
            });
        }
        Ok(reference.clone())
    }
}

#[cfg(test)]
mod tests;

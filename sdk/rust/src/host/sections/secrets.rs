use std::net::IpAddr;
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
use url::Url;

use crate::host::HostConfigError;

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

    /// Sets the KV version 2 mount.
    #[must_use]
    pub fn with_mount(mut self, mount: impl Into<String>) -> Self {
        let Self::Vault { mount: current, .. } = &mut self;
        *current = mount.into();
        self
    }

    /// Sets the Vault request timeout in milliseconds.
    #[must_use]
    pub fn with_request_timeout_ms(mut self, request_timeout_ms: u64) -> Self {
        let Self::Vault {
            request_timeout_ms: current,
            ..
        } = &mut self;
        *current = Some(request_timeout_ms);
        self
    }

    /// Sets how long before expiry the Vault token is renewed.
    #[must_use]
    pub fn with_refresh_before_expiry_ms(mut self, refresh_before_expiry_ms: u64) -> Self {
        let Self::Vault {
            refresh_before_expiry_ms: current,
            ..
        } = &mut self;
        *current = Some(refresh_before_expiry_ms);
        self
    }

    /// Sets the number of retries for a failed Vault request.
    #[must_use]
    pub fn with_max_retries(mut self, max_retries: u8) -> Self {
        let Self::Vault {
            max_retries: current,
            ..
        } = &mut self;
        *current = Some(max_retries);
        self
    }

    pub(crate) fn validate(&self) -> Result<(), HostConfigError> {
        let Self::Vault {
            address,
            mount,
            authentication,
            request_timeout_ms,
            refresh_before_expiry_ms,
            max_retries,
        } = self;
        let valid_address = Url::parse(address).is_ok_and(|url| {
            let loopback_http = url.scheme() == "http"
                && url.host_str().is_some_and(|host| {
                    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
                });
            (url.scheme() == "https" || loopback_http)
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.path() == "/"
        });
        if !valid_address
            || !Self::valid_component(mount)
            || request_timeout_ms.is_some_and(|value| value == 0 || value > 30_000)
            || refresh_before_expiry_ms.is_some_and(|value| value == 0 || value > 300_000)
            || max_retries.is_some_and(|value| value > 3)
        {
            return Err(HostConfigError::invalid("hostConfig.secrets"));
        }
        authentication.validate()?;
        #[cfg(all(feature = "vault", not(target_arch = "wasm32")))]
        {
            let address = Url::parse(address)
                .map_err(|_| HostConfigError::invalid("hostConfig.secrets.address"))?;
            let authentication = authentication
                .adapter()
                .map_err(|_| HostConfigError::invalid("hostConfig.secrets.authentication"))?;
            let mut options = VaultOptions::new(address, mount.clone(), authentication);
            if let Some(milliseconds) = request_timeout_ms {
                options.request_timeout = Duration::from_millis(*milliseconds);
            }
            if let Some(milliseconds) = refresh_before_expiry_ms {
                options.refresh_before_expiry = Duration::from_millis(*milliseconds);
            }
            if let Some(retries) = max_retries {
                options.max_retries = *retries;
            }
            if options.validate().is_err() {
                return Err(HostConfigError::invalid("hostConfig.secrets"));
            }
        }
        Ok(())
    }

    fn valid_component(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
            && value != "."
            && value != ".."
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
    /// Uses an existing token secret reference to authenticate to Vault.
    pub fn token(token: SecretRef) -> Result<Self, HostConfigError> {
        let value = Self::Token { token };
        value.validate()?;
        Ok(value)
    }

    /// Uses AppRole authentication with its default mount.
    pub fn app_role(role_id: SecretRef, secret_id: SecretRef) -> Result<Self, HostConfigError> {
        let value = Self::AppRole {
            role_id,
            secret_id,
            mount: Self::default_app_role_mount(),
        };
        value.validate()?;
        Ok(value)
    }

    /// Uses Kubernetes authentication with its default mount.
    pub fn kubernetes(role: impl Into<String>, jwt: SecretRef) -> Result<Self, HostConfigError> {
        let value = Self::Kubernetes {
            role: role.into(),
            jwt,
            mount: Self::default_kubernetes_mount(),
        };
        value.validate()?;
        Ok(value)
    }

    pub(crate) fn validate(&self) -> Result<(), HostConfigError> {
        let valid_secret = |secret: &SecretRef| {
            secret.r#type == "secret_ref"
                && (secret.reference.starts_with("env:") || secret.reference.starts_with("file:"))
                && secret.reference.len() <= 512
                && !secret.reference.chars().any(char::is_control)
        };
        let valid = match self {
            Self::Token { token } => valid_secret(token),
            Self::AppRole {
                role_id,
                secret_id,
                mount,
            } => valid_secret(role_id) && valid_secret(secret_id) && Self::valid_mount(mount),
            Self::Kubernetes { role, jwt, mount } => {
                valid_secret(jwt) && Self::valid_mount(role) && Self::valid_mount(mount)
            }
        };
        if !valid {
            return Err(HostConfigError::invalid(
                "hostConfig.secrets.authentication",
            ));
        }
        Ok(())
    }

    fn valid_mount(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
            && value != "."
            && value != ".."
    }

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

use std::fmt;
use std::net::IpAddr;
use std::time::Duration;

use thiserror::Error;
use url::Url;

const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_REFRESH_BEFORE_EXPIRY: Duration = Duration::from_secs(30);
const DEFAULT_MAX_RESPONSE_BYTES: usize = 1_048_576;
const DEFAULT_MAX_SECRET_BYTES: usize = 262_144;
const DEFAULT_MAX_RETRIES: u8 = 2;

#[derive(Clone, PartialEq, Eq)]
pub enum VaultAuthentication {
    Token {
        token_handle: String,
    },
    AppRole {
        role_id_handle: String,
        secret_id_handle: String,
        mount: String,
    },
    Kubernetes {
        role: String,
        jwt_handle: String,
        mount: String,
    },
}

impl fmt::Debug for VaultAuthentication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Token { .. } => formatter.write_str("Token { credential: <handle> }"),
            Self::AppRole { mount, .. } => formatter
                .debug_struct("AppRole")
                .field("mount", mount)
                .field("credentials", &"<handles>")
                .finish(),
            Self::Kubernetes { role, mount, .. } => formatter
                .debug_struct("Kubernetes")
                .field("role", role)
                .field("mount", mount)
                .field("jwt", &"<handle>")
                .finish(),
        }
    }
}

#[derive(Clone)]
pub struct VaultOptions {
    pub address: Url,
    pub mount: String,
    pub authentication: VaultAuthentication,
    pub request_timeout: Duration,
    pub refresh_before_expiry: Duration,
    pub max_response_bytes: usize,
    pub max_secret_bytes: usize,
    pub max_retries: u8,
}

impl fmt::Debug for VaultOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VaultOptions")
            .field("address", &"<redacted>")
            .field("mount", &self.mount)
            .field("authentication", &self.authentication)
            .field("request_timeout", &self.request_timeout)
            .field("refresh_before_expiry", &self.refresh_before_expiry)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_secret_bytes", &self.max_secret_bytes)
            .field("max_retries", &self.max_retries)
            .finish()
    }
}

impl VaultOptions {
    pub fn new(
        address: Url,
        mount: impl Into<String>,
        authentication: VaultAuthentication,
    ) -> Self {
        Self {
            address,
            mount: mount.into(),
            authentication,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            refresh_before_expiry: DEFAULT_REFRESH_BEFORE_EXPIRY,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            max_secret_bytes: DEFAULT_MAX_SECRET_BYTES,
            max_retries: DEFAULT_MAX_RETRIES,
        }
    }

    pub fn validate(&self) -> Result<(), VaultConfigurationError> {
        let loopback_http = self.address.scheme() == "http" && self.is_loopback();
        if !matches!(self.address.scheme(), "https") && !loopback_http
            || self.address.host().is_none()
            || !self.address.username().is_empty()
            || self.address.password().is_some()
            || self.address.query().is_some()
            || self.address.fragment().is_some()
            || self.address.path() != "/"
            || !valid_component(&self.mount)
            || !self.valid_authentication()
            || self.request_timeout.is_zero()
            || self.request_timeout > Duration::from_secs(30)
            || self.refresh_before_expiry.is_zero()
            || self.refresh_before_expiry > Duration::from_secs(300)
            || !(1_024..=16_777_216).contains(&self.max_response_bytes)
            || !(1..=1_048_576).contains(&self.max_secret_bytes)
            || self.max_secret_bytes > self.max_response_bytes
            || self.max_retries > 3
        {
            return Err(VaultConfigurationError::Invalid);
        }
        Ok(())
    }

    fn valid_authentication(&self) -> bool {
        match &self.authentication {
            VaultAuthentication::Token { token_handle } => valid_handle(token_handle),
            VaultAuthentication::AppRole {
                role_id_handle,
                secret_id_handle,
                mount,
            } => {
                valid_handle(role_id_handle)
                    && valid_handle(secret_id_handle)
                    && valid_component(mount)
            }
            VaultAuthentication::Kubernetes {
                role,
                jwt_handle,
                mount,
            } => valid_component(role) && valid_handle(jwt_handle) && valid_component(mount),
        }
    }

    fn is_loopback(&self) -> bool {
        match self.address.host_str() {
            Some("localhost") => true,
            Some(host) => host
                .parse::<IpAddr>()
                .is_ok_and(|address| address.is_loopback()),
            None => false,
        }
    }
}

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum VaultConfigurationError {
    #[error("Vault provider configuration is invalid")]
    Invalid,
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

fn valid_handle(value: &str) -> bool {
    !value.is_empty() && value.len() <= 512 && !value.chars().any(char::is_control)
}

#[cfg(test)]
mod tests {
    use url::Url;

    use super::{VaultAuthentication, VaultOptions};

    #[test]
    fn options_reject_remote_http_and_literal_credentials_in_address() {
        // Arrange
        let remote_http = VaultOptions::new(
            Url::parse("http://vault.example").expect("URL"),
            "secret",
            VaultAuthentication::Token {
                token_handle: "env:VAULT_TOKEN".into(),
            },
        );
        let credentials = VaultOptions::new(
            Url::parse("https://user:token@vault.example").expect("URL"),
            "secret",
            VaultAuthentication::Token {
                token_handle: "env:VAULT_TOKEN".into(),
            },
        );

        // Act
        let remote_http_result = remote_http.validate();
        let credentials_result = credentials.validate();

        // Assert
        assert!(remote_http_result.is_err());
        assert!(credentials_result.is_err());
    }

    #[test]
    fn options_allow_loopback_http_for_local_vault_fixtures() {
        // Arrange
        let options = VaultOptions::new(
            Url::parse("http://127.0.0.1:8200").expect("URL"),
            "secret",
            VaultAuthentication::Token {
                token_handle: "env:VAULT_TOKEN".into(),
            },
        );

        // Act
        let result = options.validate();

        // Assert
        assert!(result.is_ok());
    }
}

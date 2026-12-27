//! Vault and OpenBao providers for production Host secrets.
//!
//! Secret values are fetched for each resolution and are never cached. Authentication credentials
//! are supplied through an existing `SecretProvider`; the adapter only retains the short-lived
//! Vault access token needed to make API requests.

mod options;
mod provider;
mod store;
mod vault_client;

pub use options::{VaultAuthentication, VaultConfigurationError, VaultOptions};
pub use provider::VaultSecretProvider;
pub use store::VaultSecretStore;

#[cfg(test)]
mod tests;

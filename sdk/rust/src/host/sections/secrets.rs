use std::sync::Arc;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::SecretProvider;
use serde::{Deserialize, Serialize};

/// The source of `vault:` secret references.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostSecretsOptions {
    /// HashiCorp Vault or OpenBao.
    #[non_exhaustive]
    Vault {},
}

impl HostSecretsOptions {
    /// Creates the provider that reads the `vault:` references.
    pub(crate) fn provider(&self) -> Result<Arc<dyn SecretProvider>, CoreError> {
        match self {
            Self::Vault {} => Err(CoreError::CapabilityUnavailable {
                capability: "vault secrets".into(),
            }),
        }
    }
}

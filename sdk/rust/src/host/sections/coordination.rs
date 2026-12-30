use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

/// The coordination backend.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostCoordinationOptions {
    /// The `redis` provider.
    #[non_exhaustive]
    Redis {},
}

impl HostCoordinationOptions {
    /// Adds the provider to the adapters of the Host.
    pub(crate) fn compose(&self, _adapters: AdapterBundle) -> Result<AdapterBundle, CoreError> {
        match self {
            Self::Redis {} => Err(CoreError::CapabilityUnavailable {
                capability: "redis coordination".into(),
            }),
        }
    }
}

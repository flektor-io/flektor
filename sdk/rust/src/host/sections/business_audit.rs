use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

/// The business audit store.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostBusinessAuditOptions {
    /// The `postgres` provider.
    #[non_exhaustive]
    Postgres {},
}

impl HostBusinessAuditOptions {
    /// Adds the provider to the adapters of the Host.
    pub(crate) fn compose(&self, _adapters: AdapterBundle) -> Result<AdapterBundle, CoreError> {
        match self {
            Self::Postgres {} => Err(CoreError::CapabilityUnavailable {
                capability: "business audit".into(),
            }),
        }
    }
}

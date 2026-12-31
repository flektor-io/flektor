use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

/// The object storage backend.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostObjectStorageOptions {
    /// The `s3` provider.
    #[non_exhaustive]
    S3 {},
}

impl HostObjectStorageOptions {
    /// Adds the provider to the adapters of the Host.
    pub(crate) fn compose(&self, _adapters: AdapterBundle) -> Result<AdapterBundle, CoreError> {
        match self {
            Self::S3 {} => Err(CoreError::CapabilityUnavailable {
                capability: "s3 object storage".into(),
            }),
        }
    }
}

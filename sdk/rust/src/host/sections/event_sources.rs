use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

/// One broker whose messages start or resume workflows.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostEventSourceOptions {
    /// The `kafka` provider.
    #[non_exhaustive]
    Kafka {},
}

impl HostEventSourceOptions {
    /// Adds the provider to the adapters of the Host.
    pub(crate) fn compose(&self, _adapters: AdapterBundle) -> Result<AdapterBundle, CoreError> {
        match self {
            Self::Kafka {} => Err(CoreError::CapabilityUnavailable {
                capability: "kafka event source".into(),
            }),
        }
    }
}

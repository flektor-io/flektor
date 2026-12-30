use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

/// The HTTP listener that receives events. Its routes come with the provider.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct HostHttpIngressOptions {}

impl HostHttpIngressOptions {
    /// Adds the listener to the adapters of the Host.
    pub(crate) fn compose(&self, _adapters: AdapterBundle) -> Result<AdapterBundle, CoreError> {
        Err(CoreError::CapabilityUnavailable {
            capability: "http ingress".into(),
        })
    }
}

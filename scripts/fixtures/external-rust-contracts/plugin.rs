use flektor_plugin_sdk::{ConnectorPackageManifest, DataProviderLimits};

pub fn plugin_contract_types() -> (Option<ConnectorPackageManifest>, DataProviderLimits) {
    (None, DataProviderLimits::DEFAULT)
}

//! Selection by name of the connectors that ship inside the native Host.

use flektor_contracts::domain::error::CoreError;
use flektor_plugin_sdk::{
    ConnectorPackage, ConnectorPackagePin, ConnectorProfile, ConnectorProviderBinding,
};
use serde::Deserialize;
use serde_json::Value;

use crate::connector_profile::{FirstPartyProviders, first_party_package};

const PROFILE_VERSION: &str = "1.1.0";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum BundledConnectorName {
    Http,
    Cache,
    DataValidation,
    DecisionTable,
}

impl BundledConnectorName {
    const fn package_id(self) -> &'static str {
        match self {
            Self::Http => "flektor-http",
            Self::Cache => "flektor-cache",
            Self::DataValidation => "flektor-data-validation",
            Self::DecisionTable => "flektor-decision-table",
        }
    }
}

/// One connector that the application turned on by name.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct BundledConnector {
    name: BundledConnectorName,
    #[serde(default)]
    settings: Option<Value>,
}

impl BundledConnector {
    /// Builds the profile that pins the selected connectors to the versions inside this Host.
    ///
    /// Naming a connector grants the permissions that it declares. Network access still needs an
    /// allowed egress origin.
    pub(crate) fn profile(selected: &[Self]) -> Result<ConnectorProfile, CoreError> {
        let mut profile = ConnectorProfile {
            contract_version: PROFILE_VERSION.into(),
            ..ConnectorProfile::default()
        };
        let providers = FirstPartyProviders::default();
        for connector in selected {
            let package_id = connector.name.package_id();
            if let Some(settings) = &connector.settings {
                profile
                    .provider_settings
                    .insert(package_id.into(), settings.clone());
            }
            let package = first_party_package(&profile, package_id)?;
            let manifest = package.manifest();
            profile
                .permissions
                .extend(manifest.permissions.iter().cloned());
            if let Some(provider) = providers.catalog(package_id)? {
                for requirement in &manifest.capability_requirements {
                    let Some(descriptor) = provider.capability(&requirement.name) else {
                        continue;
                    };
                    profile
                        .permissions
                        .extend(descriptor.permissions.iter().cloned());
                    profile.allow_egress |= descriptor.egress;
                    profile
                        .bindings
                        .push(ConnectorProviderBinding::from_descriptor(
                            provider.provider.clone(),
                            descriptor,
                        ));
                }
            }
            profile
                .packages
                .push(ConnectorPackagePin::from_package(&package));
        }
        Ok(profile)
    }
}

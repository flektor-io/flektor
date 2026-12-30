//! First-party connector profile composition for the loopback Host.
//!
//! The SDK runtime builder binds a validated profile to registered packages and providers. This
//! module selects the first-party packages and providers that the loopback `service` profile ships.

#[cfg(feature = "service")]
use std::any::Any;
use std::sync::Arc;
#[cfg(feature = "service")]
use std::time::Duration;

#[cfg(feature = "service")]
use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::EgressAuthorizer;
#[cfg(feature = "service")]
use flektor_contracts::ports::ResourceLifecycle;
#[cfg(feature = "service")]
use flektor_data_validation::DataValidationConnector;
#[cfg(feature = "service")]
use flektor_decision_table::DecisionTableConnector;
#[cfg(feature = "service")]
use flektor_host::plugin_host::ActivatedPluginSet;
#[cfg(feature = "service")]
use flektor_plugin_sdk::CapabilityProvider;
#[cfg(feature = "service")]
use flektor_plugin_sdk::EGRESS_UNAVAILABLE;
use flektor_plugin_sdk::{
    CAPABILITY_INVALID, ConnectorProfile, OperatorError, SecretHandleResolver,
};
#[cfg(feature = "service")]
use flektor_plugin_sdk::{
    CapabilityInvokerProvider, CapabilityProviderCatalog, HTTP_GRAPHQL_CAPABILITY,
    HTTP_REQUEST_CAPABILITY, StaticConnectorPackage,
};
#[cfg(feature = "service")]
use flektor_provider_cache as cache_provider;
#[cfg(feature = "service")]
use flektor_provider_cache::RedisCacheProvider;
#[cfg(feature = "service")]
use flektor_provider_http as http_provider;
#[cfg(feature = "service")]
use flektor_provider_http::HttpProvider;
use flektor_sdk::host::connector_profile_startup_error;
use flektor_sdk::runtime::RuntimeBuilder;
#[cfg(feature = "service")]
use serde_json::Value;

#[cfg(feature = "service")]
const HTTP_PACKAGE: &str = "flektor-http";
#[cfg(feature = "service")]
const CACHE_PACKAGE: &str = "flektor-cache";
#[cfg(feature = "service")]
const HTTP_PROVIDER: &str = "flektor-provider-http";
#[cfg(feature = "service")]
const HTTP_SERVICE: &str = "http";
#[cfg(feature = "service")]
const REDIS_CACHE_PROVIDER: &str = "flektor-provider-cache-redis";

pub(crate) fn requires_service_profile(profile: &ConnectorProfile) -> bool {
    !profile.packages.is_empty()
        || !profile.bindings.is_empty()
        || !profile.provider_settings.is_empty()
}

/// Installs a first-party connector profile and the resolver for its secret handles.
pub(crate) fn install(
    builder: RuntimeBuilder,
    profile: ConnectorProfile,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Option<Arc<dyn EgressAuthorizer>>,
) -> Result<RuntimeBuilder, CoreError> {
    profile
        .validate()
        .map_err(connector_profile_startup_error)?;
    let mut builder = install_packages(builder, &profile)?;
    builder = install_providers(builder, &profile, secrets, egress)?;
    Ok(builder.with_connector_profile(profile))
}

#[cfg(feature = "service")]
fn install_packages(
    mut builder: RuntimeBuilder,
    profile: &ConnectorProfile,
) -> Result<RuntimeBuilder, CoreError> {
    if profile
        .provider_settings
        .keys()
        .any(|package_id| package_id != HTTP_PACKAGE && package_id != CACHE_PACKAGE)
    {
        return Err(missing_provider_feature());
    }
    for pin in &profile.packages {
        let package = first_party_package(profile, &pin.package_id)?;
        pin.verify(&package)
            .map_err(connector_profile_startup_error)?;
        builder = builder.install_connector(package);
    }
    Ok(builder)
}

#[cfg(not(feature = "service"))]
fn install_packages(
    builder: RuntimeBuilder,
    profile: &ConnectorProfile,
) -> Result<RuntimeBuilder, CoreError> {
    if !profile.provider_settings.is_empty() {
        return Err(missing_provider_feature());
    }
    match profile.packages.first() {
        Some(pin) => Err(CoreError::OperatorUnavailable {
            kind: pin.package_id.clone(),
        }),
        None => Ok(builder),
    }
}

#[cfg(feature = "service")]
pub(crate) fn first_party_package(
    profile: &ConnectorProfile,
    package_id: &str,
) -> Result<StaticConnectorPackage, CoreError> {
    match package_id {
        HTTP_PACKAGE => Ok(http_provider::package()),
        CACHE_PACKAGE => match profile.provider_settings.get(package_id) {
            Some(settings) => RedisCacheProvider::configured_package(settings.clone())
                .map_err(connector_profile_startup_error),
            None => Ok(cache_provider::package()),
        },
        "flektor-data-validation" => Ok(DataValidationConnector::package()),
        "flektor-decision-table" => Ok(DecisionTableConnector::package()),
        _ => Err(CoreError::OperatorUnavailable {
            kind: package_id.into(),
        }),
    }
}

/// The secrets and the egress policy that this Host lends to its first-party providers.
#[cfg(feature = "service")]
#[derive(Default)]
pub(crate) struct FirstPartyProviders {
    pub(crate) secrets: Option<Arc<dyn SecretHandleResolver>>,
    pub(crate) egress: Option<Arc<dyn EgressAuthorizer>>,
}

#[cfg(feature = "service")]
impl FirstPartyProviders {
    /// The capabilities that the provider of a package offers, when the package needs one.
    pub(crate) fn catalog(
        &self,
        package_id: &str,
    ) -> Result<Option<CapabilityProviderCatalog>, CoreError> {
        match package_id {
            HTTP_PACKAGE => Ok(Some(self.http(None)?.catalog().clone())),
            CACHE_PACKAGE => RedisCacheProvider::capability_catalog()
                .map(Some)
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "Redis cache provider catalog is invalid".into(),
                }),
            _ => Ok(None),
        }
    }

    /// The providers for the packages that a component project started.
    pub(crate) fn for_activated(
        &self,
        plugins: &ActivatedPluginSet,
    ) -> Result<Vec<Arc<dyn CapabilityProvider>>, CoreError> {
        let needs_http = plugins.packages().any(|manifest| {
            manifest
                .required_services
                .iter()
                .any(|service| service == HTTP_SERVICE)
        });
        if !needs_http {
            return Ok(Vec::new());
        }
        Ok(vec![Arc::new(self.http(None)?)])
    }

    fn http(&self, settings: Option<&Value>) -> Result<CapabilityInvokerProvider, CoreError> {
        let mut provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])
            .map_err(connector_profile_startup_error)?;
        if let Some(secrets) = &self.secrets {
            provider = provider.with_secrets(Arc::clone(secrets));
        }
        if let Some(settings) = settings {
            provider = provider
                .configured(settings)
                .map_err(connector_profile_startup_error)?;
        }
        if let Some(authorizer) = &self.egress {
            provider = provider.with_egress_authorizer(Arc::clone(authorizer));
        }
        provider
            .into_capability_provider()
            .map_err(|_| CoreError::InvalidCommand {
                reason: "HTTP provider catalog is invalid".into(),
            })
    }
}

#[cfg(feature = "service")]
fn install_providers(
    mut builder: RuntimeBuilder,
    profile: &ConnectorProfile,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Option<Arc<dyn EgressAuthorizer>>,
) -> Result<RuntimeBuilder, CoreError> {
    let binds = |provider_id: &str| {
        profile
            .bindings
            .iter()
            .any(|binding| binding.provider.id == provider_id)
    };
    if binds(HTTP_PROVIDER) {
        let providers = FirstPartyProviders {
            secrets: Some(Arc::clone(&secrets)),
            egress: egress.clone(),
        };
        let provider = Arc::new(providers.http(profile.provider_settings.get(HTTP_PACKAGE))?);
        builder = builder
            .with_connector_service(
                HTTP_SERVICE,
                Arc::clone(&provider) as Arc<dyn Any + Send + Sync>,
            )
            .register_connector_provider(provider);
    }
    if binds(REDIS_CACHE_PROVIDER) {
        let settings = profile
            .provider_settings
            .get(CACHE_PACKAGE)
            .cloned()
            .ok_or_else(|| {
                connector_profile_startup_error(OperatorError::new(
                    CAPABILITY_INVALID,
                    "Redis cache provider requires flektor-cache connection settings",
                ))
            })?;
        let egress = egress.ok_or_else(|| {
            connector_profile_startup_error(OperatorError::new(
                EGRESS_UNAVAILABLE,
                "Redis cache provider requires Host egress authorization",
            ))
        })?;
        let provider = Arc::new(
            RedisCacheProvider::configured(settings, secrets, egress)
                .map_err(connector_profile_startup_error)?,
        );
        let capability_provider =
            Arc::clone(&provider)
                .into_capability_provider()
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "Redis cache provider catalog is invalid".into(),
                })?;
        builder = builder
            .with_resource(Arc::new(RedisCacheProviderLifecycle { provider }))
            .register_connector_provider(Arc::new(capability_provider));
    }
    Ok(builder)
}

#[cfg(not(feature = "service"))]
fn install_providers(
    builder: RuntimeBuilder,
    _profile: &ConnectorProfile,
    _secrets: Arc<dyn SecretHandleResolver>,
    _egress: Option<Arc<dyn EgressAuthorizer>>,
) -> Result<RuntimeBuilder, CoreError> {
    Ok(builder)
}

fn missing_provider_feature() -> CoreError {
    connector_profile_startup_error(OperatorError::new(
        CAPABILITY_INVALID,
        "connector provider settings require a configured external provider feature",
    ))
}

#[cfg(feature = "service")]
struct RedisCacheProviderLifecycle {
    provider: Arc<RedisCacheProvider>,
}

#[cfg(feature = "service")]
#[async_trait]
impl ResourceLifecycle for RedisCacheProviderLifecycle {
    fn name(&self) -> &str {
        "cache_redis_provider"
    }

    fn quiesce(&self) {
        self.provider.quiesce();
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.provider
            .shutdown(deadline)
            .await
            .map_err(|_| CoreError::InvalidCommand {
                reason: "Redis cache provider shutdown failed".into(),
            })
    }
}

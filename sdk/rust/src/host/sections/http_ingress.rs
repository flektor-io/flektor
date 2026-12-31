use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::Principal;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::SecretRef;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

use crate::plugins::api::SecretHandleResolver;

/// The HTTP listener that receives CloudEvents and GitHub webhooks.
///
/// Each route delivers its events to one source binding. The listener needs its own port, and a
/// listener outside loopback needs bearer or signature authentication on every route and external
/// TLS termination.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostHttpIngressOptions {
    /// Socket address of the listener.
    pub listen: SocketAddr,
    /// Requests processed at once across all routes. The default is 256.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_concurrency: Option<usize>,
    /// Client connections accepted at once. The default is 1024.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<usize>,
    /// The paths that the listener serves.
    pub routes: Vec<HostHttpIngressRoute>,
}

/// One HTTP path, the source binding that receives its events, and its admission policy.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostHttpIngressRoute {
    /// Path on the listener.
    pub path: String,
    /// Product scope of the source binding.
    pub scope: HostHttpIngressScope,
    /// Source binding that receives the accepted events.
    pub binding_id: String,
    /// Principal of the accepted events.
    pub principal: Principal,
    /// Payload and authentication profile.
    #[serde(default)]
    pub profile: HostHttpIngressProfile,
    /// Bearer credentials of a CloudEvents route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearer: Option<HostHttpIngressSecrets>,
    /// Request size, rate, concurrency, and deadline limits.
    #[serde(default)]
    pub limits: HostHttpIngressLimits,
    /// Client addresses that can use the route besides loopback.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_remote_ips: Vec<IpAddr>,
}

/// Organization, project, and environment of a route.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct HostHttpIngressScope {
    /// Organization of the binding.
    pub organization: String,
    /// Project of the binding.
    pub project: String,
    /// Environment of the binding.
    pub environment: String,
}

/// Payload and authentication profile of a route.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
#[non_exhaustive]
#[expect(
    clippy::large_enum_variant,
    reason = "a host keeps a handful of routes, read once at startup"
)]
pub enum HostHttpIngressProfile {
    /// CloudEvents 1.0 over HTTP.
    #[default]
    CloudEvents,
    /// GitHub webhooks, verified with their signature.
    #[serde(rename = "github")]
    #[non_exhaustive]
    GitHub {
        /// Secrets that sign the deliveries.
        secrets: HostHttpIngressSecrets,
        /// Source name of the accepted events.
        source: String,
        /// Allowlist of GitHub App installations.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        installation: Option<HostGitHubInstallation>,
        /// Accepted event names.
        events: BTreeMap<String, HostGitHubEvent>,
    },
}

/// The active secret of a route and the one that replaces it during a rotation.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct HostHttpIngressSecrets {
    /// The active secret.
    pub current: HostHttpIngressSecret,
    /// The secret that replaces it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<HostHttpIngressSecret>,
}

/// One secret reference and the interval in which it is accepted.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostHttpIngressSecret {
    /// Reference of the secret value.
    pub secret: SecretRef,
    /// Start of the interval.
    pub not_before: DateTime<Utc>,
    /// End of the interval.
    pub not_after: DateTime<Utc>,
}

/// Limits of one route. A missing value keeps the default of the listener.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostHttpIngressLimits {
    /// Largest request body.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_body_bytes: Option<usize>,
    /// Longest time to process a request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_deadline_ms: Option<u64>,
    /// Requests admitted each second.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests_per_second: Option<u32>,
    /// Requests processed at once.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<usize>,
}

/// The allowlist of GitHub App installations of a route.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostGitHubInstallation {
    /// JSON Pointer of the installation identifier in the payload.
    pub json_pointer: String,
    /// Accepted installation identifiers.
    pub allowed_ids: BTreeSet<String>,
}

/// The payload that an accepted GitHub event has, and how its repetitions are found.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct HostGitHubEvent {
    /// JSON Pointers that the payload must have.
    pub required: BTreeSet<String>,
    /// Identity used to find repeated deliveries.
    #[serde(default)]
    pub identity: HostGitHubIdentity,
}

/// Identity used to find repeated GitHub deliveries.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum HostGitHubIdentity {
    /// The digest of the signed body.
    #[default]
    PayloadDigest,
    /// The delivery GUID of GitHub.
    DeliveryGuid,
}

impl HostHttpIngressOptions {
    /// Returns every secret reference of the routes.
    pub(crate) fn secret_references(&self) -> impl Iterator<Item = &str> {
        self.routes
            .iter()
            .flat_map(|route| {
                let signing = match &route.profile {
                    HostHttpIngressProfile::CloudEvents => None,
                    HostHttpIngressProfile::GitHub { secrets, .. } => Some(secrets),
                };
                route.bearer.iter().chain(signing)
            })
            .flat_map(|secrets| [Some(&secrets.current), secrets.next.as_ref()])
            .flatten()
            .map(|window| window.secret.reference.as_str())
    }

    /// Adds the listener to the adapters of the Host.
    #[cfg(feature = "server")]
    pub(crate) fn compose(
        &self,
        adapters: AdapterBundle,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<AdapterBundle, CoreError> {
        Ok(adapters.http_ingress(self.listener_settings(secrets)?))
    }

    /// Rejects the listener in a binary that was built without it.
    #[cfg(not(feature = "server"))]
    pub(crate) fn compose(
        &self,
        _adapters: AdapterBundle,
        _secrets: &dyn SecretHandleResolver,
    ) -> Result<AdapterBundle, CoreError> {
        Err(CoreError::CapabilityUnavailable {
            capability: "HTTP ingress".into(),
        })
    }
}

#[cfg(feature = "server")]
mod listener {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use flektor_contracts::domain::context::ProductScope;
    use flektor_contracts::domain::error::CoreError;
    use flektor_host::ingress_http::{
        BearerProfile, GitHubEvent, GitHubIdentity, GitHubInstallation, GitHubProfile,
        HttpIngressConfig, HttpIngressProfileRoute, HttpIngressRoute, HttpIngressSettings,
        IngressLimits, IngressProfile, SecretWindow,
    };

    use super::{
        HostGitHubIdentity, HostHttpIngressLimits, HostHttpIngressOptions, HostHttpIngressProfile,
        HostHttpIngressSecret, HostHttpIngressSecrets,
    };
    use crate::plugins::api::{OperatorError, SecretHandleResolver};

    /// The secrets that the listener reads, copied out of the Host resolver.
    struct RouteSecrets(BTreeMap<String, Vec<u8>>);

    impl SecretHandleResolver for RouteSecrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            self.0
                .get(handle)
                .cloned()
                .ok_or_else(|| OperatorError::invalid("unknown ingress secret"))
        }
    }

    impl HostHttpIngressOptions {
        pub(super) fn listener_settings(
            &self,
            resolver: &dyn SecretHandleResolver,
        ) -> Result<HttpIngressSettings, CoreError> {
            let secrets = self
                .secret_references()
                .map(|reference| {
                    let value = resolver.resolve(reference).map_err(|_| CoreError::Store {
                        reason: "a Host secret is unavailable".into(),
                    })?;
                    Ok((reference.to_owned(), value))
                })
                .collect::<Result<BTreeMap<_, _>, CoreError>>()?;
            let mut routes = Vec::with_capacity(self.routes.len());
            let mut profiles = Vec::new();
            for route in &self.routes {
                routes.push(HttpIngressRoute {
                    path: route.path.clone(),
                    scope: ProductScope {
                        organization_id: route.scope.organization.clone(),
                        project_id: route.scope.project.clone(),
                        environment: route.scope.environment.clone(),
                    },
                    binding_id: route.binding_id.clone(),
                    principal: route.principal.clone(),
                    limits: route.limits.listener(),
                    allowed_remote_ips: route.allowed_remote_ips.clone(),
                    bearer: route.bearer.as_ref().map(HostHttpIngressSecrets::profile),
                });
                if let HostHttpIngressProfile::GitHub {
                    secrets,
                    source,
                    installation,
                    events,
                } = &route.profile
                {
                    profiles.push(HttpIngressProfileRoute {
                        path: route.path.clone(),
                        profile: IngressProfile::GitHub(GitHubProfile {
                            secrets: secrets.profile(),
                            source: source.clone(),
                            installation: installation.as_ref().map(|installation| {
                                GitHubInstallation {
                                    json_pointer: installation.json_pointer.clone(),
                                    allowed_ids: installation.allowed_ids.clone(),
                                }
                            }),
                            events: events
                                .iter()
                                .map(|(name, event)| {
                                    let identity = match event.identity {
                                        HostGitHubIdentity::PayloadDigest => {
                                            GitHubIdentity::PayloadDigest
                                        }
                                        HostGitHubIdentity::DeliveryGuid => {
                                            GitHubIdentity::DeliveryGuid
                                        }
                                    };
                                    let event = GitHubEvent::required(event.required.clone())
                                        .identity(identity);
                                    (name.clone(), event)
                                })
                                .collect(),
                        }),
                    });
                }
            }
            let mut config = HttpIngressConfig::loopback(self.listen, routes);
            if let Some(global_concurrency) = self.global_concurrency {
                config.global_concurrency = global_concurrency;
            }
            if let Some(max_connections) = self.max_connections {
                config.max_connections = max_connections;
            }
            Ok(HttpIngressSettings {
                config,
                profiles,
                secrets: Arc::new(RouteSecrets(secrets)),
            })
        }
    }

    impl HostHttpIngressLimits {
        fn listener(&self) -> IngressLimits {
            let defaults = IngressLimits::default();
            IngressLimits {
                max_body_bytes: self.max_body_bytes.unwrap_or(defaults.max_body_bytes),
                request_deadline: self
                    .request_deadline_ms
                    .map_or(defaults.request_deadline, Duration::from_millis),
                requests_per_second: self
                    .requests_per_second
                    .unwrap_or(defaults.requests_per_second),
                max_concurrency: self.max_concurrency.unwrap_or(defaults.max_concurrency),
            }
        }
    }

    impl HostHttpIngressSecrets {
        fn profile(&self) -> BearerProfile {
            let window = |secret: &HostHttpIngressSecret| SecretWindow {
                secret_handle: secret.secret.reference.clone(),
                not_before: secret.not_before,
                not_after: secret.not_after,
            };
            BearerProfile {
                current: window(&self.current),
                next: self.next.as_ref().map(window),
            }
        }
    }
}

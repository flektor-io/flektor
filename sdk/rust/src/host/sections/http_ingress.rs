use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{Principal, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::utils::Component;
use flektor_contracts::ports::SecretRef;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

use crate::host::HostConfigError;
use crate::plugins::api::SecretHandleResolver;

const MAX_INGRESS_BODY_BYTES: usize = 10 * 1024 * 1024;
const MAX_GITHUB_BODY_BYTES: usize = 25 * 1024 * 1024;
const MAX_INGRESS_CONCURRENCY: usize = 4096;
const MAX_INGRESS_CONNECTIONS: usize = 65_536;
const MAX_INGRESS_ROUTES: usize = 256;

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
    /// Creates an HTTP ingress listener with the existing connection defaults.
    pub fn new(
        listen: SocketAddr,
        routes: Vec<HostHttpIngressRoute>,
    ) -> Result<Self, HostConfigError> {
        let value = Self {
            listen,
            global_concurrency: None,
            max_connections: None,
            routes,
        };
        value.validate()?;
        Ok(value)
    }

    /// Sets the listener-wide request concurrency limit.
    #[must_use]
    pub fn with_global_concurrency(mut self, global_concurrency: usize) -> Self {
        self.global_concurrency = Some(global_concurrency);
        self
    }

    /// Sets the maximum accepted client connections.
    #[must_use]
    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = Some(max_connections);
        self
    }

    pub(crate) fn validate(&self) -> Result<(), HostConfigError> {
        let global_concurrency = self.global_concurrency.unwrap_or(256);
        let max_connections = self.max_connections.unwrap_or(1024);
        if self.routes.is_empty()
            || self.routes.len() > MAX_INGRESS_ROUTES
            || global_concurrency == 0
            || global_concurrency > MAX_INGRESS_CONCURRENCY
            || max_connections == 0
            || max_connections > MAX_INGRESS_CONNECTIONS
        {
            return Err(HostConfigError::invalid("hostConfig.httpIngress"));
        }
        let mut paths = BTreeSet::new();
        let mut bindings = BTreeSet::new();
        for route in &self.routes {
            route.validate()?;
            if !paths.insert(route.path.as_str())
                || !bindings.insert((
                    route.scope.organization.as_str(),
                    route.scope.project.as_str(),
                    route.scope.environment.as_str(),
                    route.binding_id.as_str(),
                ))
            {
                return Err(HostConfigError::invalid("hostConfig.httpIngress.routes"));
            }
            if !self.listen.ip().is_loopback()
                && route.bearer.is_none()
                && !matches!(&route.profile, HostHttpIngressProfile::GitHub { .. })
            {
                return Err(HostConfigError::invalid("hostConfig.httpIngress.routes"));
            }
        }
        let mut secret_references = BTreeSet::new();
        if self
            .secret_references()
            .any(|reference| !secret_references.insert(reference))
        {
            return Err(HostConfigError::invalid(
                "hostConfig.httpIngress.routes.secrets",
            ));
        }
        Ok(())
    }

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

impl HostHttpIngressRoute {
    /// Starts a route builder with its required delivery identity and profile.
    pub fn builder(
        path: impl Into<String>,
        scope: HostHttpIngressScope,
        binding_id: impl Into<String>,
        principal: Principal,
        profile: HostHttpIngressProfile,
    ) -> HostHttpIngressRouteBuilder {
        HostHttpIngressRouteBuilder {
            path: path.into(),
            scope,
            binding_id: binding_id.into(),
            principal,
            profile,
            bearer: None,
            limits: HostHttpIngressLimits::default(),
            allowed_remote_ips: Vec::new(),
        }
    }

    fn validate(&self) -> Result<(), HostConfigError> {
        self.scope.validate()?;
        Component::validate(&self.binding_id, "binding_id")
            .map_err(|_| HostConfigError::invalid("hostConfig.httpIngress.routes.bindingId"))?;
        if self.path.len() < 2
            || self.path.len() > 256
            || !self.path.starts_with('/')
            || self.path.contains("//")
            || self.path.contains(':')
            || self.path.contains('*')
            || self.path.bytes().any(|byte| {
                !(byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'.'))
            })
        {
            return Err(HostConfigError::invalid(
                "hostConfig.httpIngress.routes.path",
            ));
        }
        let max_body_bytes = if matches!(&self.profile, HostHttpIngressProfile::GitHub { .. }) {
            MAX_GITHUB_BODY_BYTES
        } else {
            MAX_INGRESS_BODY_BYTES
        };
        self.limits.validate(max_body_bytes)?;
        if self.allowed_remote_ips.len() > 256
            || self
                .allowed_remote_ips
                .iter()
                .enumerate()
                .any(|(index, ip)| self.allowed_remote_ips[..index].contains(ip))
        {
            return Err(HostConfigError::invalid(
                "hostConfig.httpIngress.routes.allowedRemoteIps",
            ));
        }
        if let Some(bearer) = &self.bearer {
            bearer.validate()?;
        }
        self.profile.validate()
    }
}

/// A builder for one HTTP ingress route.
#[derive(Clone, Debug)]
#[must_use]
pub struct HostHttpIngressRouteBuilder {
    path: String,
    scope: HostHttpIngressScope,
    binding_id: String,
    principal: Principal,
    profile: HostHttpIngressProfile,
    bearer: Option<HostHttpIngressSecrets>,
    limits: HostHttpIngressLimits,
    allowed_remote_ips: Vec<IpAddr>,
}

impl HostHttpIngressRouteBuilder {
    /// Sets the bearer credentials accepted by a CloudEvents route.
    pub fn with_bearer(mut self, bearer: HostHttpIngressSecrets) -> Self {
        self.bearer = Some(bearer);
        self
    }

    /// Sets the route limits.
    pub fn with_limits(mut self, limits: HostHttpIngressLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Sets the remote client addresses allowed by the route.
    pub fn with_allowed_remote_ips(mut self, allowed_remote_ips: Vec<IpAddr>) -> Self {
        self.allowed_remote_ips = allowed_remote_ips;
        self
    }

    /// Validates and builds the route.
    pub fn build(self) -> Result<HostHttpIngressRoute, HostConfigError> {
        let route = HostHttpIngressRoute {
            path: self.path,
            scope: self.scope,
            binding_id: self.binding_id,
            principal: self.principal,
            profile: self.profile,
            bearer: self.bearer,
            limits: self.limits,
            allowed_remote_ips: self.allowed_remote_ips,
        };
        route.validate()?;
        Ok(route)
    }
}

impl HostHttpIngressScope {
    /// Creates a product scope after validating all identifiers.
    pub fn new(
        organization: impl Into<String>,
        project: impl Into<String>,
        environment: impl Into<String>,
    ) -> Result<Self, HostConfigError> {
        let organization = organization.into();
        let project = project.into();
        let environment = environment.into();
        ProductScope::new(&organization, &project, &environment)
            .map_err(|_| HostConfigError::invalid("hostConfig.httpIngress.routes.scope"))?;
        Ok(Self {
            organization,
            project,
            environment,
        })
    }

    fn validate(&self) -> Result<(), HostConfigError> {
        ProductScope::new(&self.organization, &self.project, &self.environment)
            .map(|_| ())
            .map_err(|_| HostConfigError::invalid("hostConfig.httpIngress.routes.scope"))
    }
}

impl HostHttpIngressLimits {
    /// Sets the largest accepted request body.
    #[must_use]
    pub fn with_max_body_bytes(mut self, max_body_bytes: usize) -> Self {
        self.max_body_bytes = Some(max_body_bytes);
        self
    }

    /// Sets the maximum processing deadline in milliseconds.
    #[must_use]
    pub fn with_request_deadline_ms(mut self, request_deadline_ms: u64) -> Self {
        self.request_deadline_ms = Some(request_deadline_ms);
        self
    }

    /// Sets the maximum admitted requests per second.
    #[must_use]
    pub fn with_requests_per_second(mut self, requests_per_second: u32) -> Self {
        self.requests_per_second = Some(requests_per_second);
        self
    }

    /// Sets the maximum concurrent requests on this route.
    #[must_use]
    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = Some(max_concurrency);
        self
    }

    fn validate(&self, maximum_body_bytes: usize) -> Result<(), HostConfigError> {
        if self
            .max_body_bytes
            .is_some_and(|value| value == 0 || value > maximum_body_bytes)
            || self
                .request_deadline_ms
                .is_some_and(|value| value == 0 || value > 60_000)
            || self
                .requests_per_second
                .is_some_and(|value| value == 0 || value > 100_000)
            || self
                .max_concurrency
                .is_some_and(|value| value == 0 || value > MAX_INGRESS_CONCURRENCY)
        {
            return Err(HostConfigError::invalid(
                "hostConfig.httpIngress.routes.limits",
            ));
        }
        Ok(())
    }
}

impl HostHttpIngressProfile {
    /// Selects CloudEvents 1.0 over HTTP.
    #[must_use]
    pub fn cloud_events() -> Self {
        Self::CloudEvents
    }

    /// Selects GitHub webhook verification.
    pub fn github(
        secrets: HostHttpIngressSecrets,
        source: impl Into<String>,
        events: BTreeMap<String, HostGitHubEvent>,
    ) -> Result<Self, HostConfigError> {
        let value = Self::GitHub {
            secrets,
            source: source.into(),
            installation: None,
            events,
        };
        value.validate()?;
        Ok(value)
    }

    /// Sets the GitHub App installation allowlist.
    pub fn with_installation(
        mut self,
        installation: HostGitHubInstallation,
    ) -> Result<Self, HostConfigError> {
        match &mut self {
            Self::CloudEvents => {
                return Err(HostConfigError::invalid("hostConfig.httpIngress.profile"));
            }
            Self::GitHub {
                installation: current,
                ..
            } => *current = Some(installation),
        }
        self.validate()?;
        Ok(self)
    }

    fn validate(&self) -> Result<(), HostConfigError> {
        let Self::GitHub {
            secrets,
            source,
            installation,
            events,
        } = self
        else {
            return Ok(());
        };
        secrets.validate()?;
        if source.is_empty()
            || source.len() > 128
            || source.chars().any(char::is_whitespace)
            || events.is_empty()
            || events.len() > 256
        {
            return Err(HostConfigError::invalid("hostConfig.httpIngress.profile"));
        }
        for (name, event) in events {
            if name.is_empty()
                || name.len() > 128
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
            {
                return Err(HostConfigError::invalid(
                    "hostConfig.httpIngress.profile.events",
                ));
            }
            event.validate()?;
        }
        if let Some(installation) = installation {
            installation.validate()?;
        }
        Ok(())
    }
}

impl HostHttpIngressSecrets {
    /// Creates the active secret window.
    pub fn new(current: HostHttpIngressSecret) -> Result<Self, HostConfigError> {
        let value = Self {
            current,
            next: None,
        };
        value.validate()?;
        Ok(value)
    }

    /// Sets the replacement secret window used during rotation.
    #[must_use]
    pub fn with_next(mut self, next: HostHttpIngressSecret) -> Self {
        self.next = Some(next);
        self
    }

    fn validate(&self) -> Result<(), HostConfigError> {
        self.current.validate()?;
        if let Some(next) = &self.next {
            next.validate()?;
            if next.secret.reference == self.current.secret.reference
                || next.not_before >= self.current.not_after
                || next.not_after <= self.current.not_before
                || next.not_after.min(self.current.not_after)
                    - next.not_before.max(self.current.not_before)
                    > ChronoDuration::hours(24)
            {
                return Err(HostConfigError::invalid("hostConfig.httpIngress.secrets"));
            }
        }
        Ok(())
    }
}

impl HostHttpIngressSecret {
    /// Creates a secret reference accepted during a closed-open UTC time interval.
    pub fn new(
        secret: SecretRef,
        not_before: DateTime<Utc>,
        not_after: DateTime<Utc>,
    ) -> Result<Self, HostConfigError> {
        let value = Self {
            secret,
            not_before,
            not_after,
        };
        value.validate()?;
        Ok(value)
    }

    fn validate(&self) -> Result<(), HostConfigError> {
        if self.secret.r#type != "secret_ref"
            || self.secret.reference.trim().is_empty()
            || self.secret.reference.len() > 256
            || self.secret.reference.chars().any(char::is_control)
            || self.not_after <= self.not_before
        {
            return Err(HostConfigError::invalid("hostConfig.httpIngress.secrets"));
        }
        Ok(())
    }
}

impl HostGitHubInstallation {
    /// Creates an installation allowlist.
    pub fn new(
        json_pointer: impl Into<String>,
        allowed_ids: BTreeSet<String>,
    ) -> Result<Self, HostConfigError> {
        let value = Self {
            json_pointer: json_pointer.into(),
            allowed_ids,
        };
        value.validate()?;
        Ok(value)
    }

    fn validate(&self) -> Result<(), HostConfigError> {
        if !Self::valid_pointer(&self.json_pointer)
            || self.allowed_ids.is_empty()
            || self.allowed_ids.len() > 256
            || self.allowed_ids.iter().any(|id| {
                id.is_empty() || id.len() > 20 || !id.bytes().all(|byte| byte.is_ascii_digit())
            })
        {
            return Err(HostConfigError::invalid(
                "hostConfig.httpIngress.profile.installation",
            ));
        }
        Ok(())
    }
}

impl HostGitHubEvent {
    /// Creates a GitHub event shape with payload-digest identity.
    pub fn new(required: BTreeSet<String>) -> Result<Self, HostConfigError> {
        let value = Self {
            required,
            identity: HostGitHubIdentity::PayloadDigest,
        };
        value.validate()?;
        Ok(value)
    }

    /// Sets the identity used to deduplicate repeated deliveries.
    #[must_use]
    pub fn with_identity(mut self, identity: HostGitHubIdentity) -> Self {
        self.identity = identity;
        self
    }

    fn validate(&self) -> Result<(), HostConfigError> {
        if !(1..=16).contains(&self.required.len())
            || self
                .required
                .iter()
                .any(|pointer| !Self::valid_pointer(pointer))
        {
            return Err(HostConfigError::invalid(
                "hostConfig.httpIngress.profile.events",
            ));
        }
        Ok(())
    }

    fn valid_pointer(pointer: &str) -> bool {
        let bytes = pointer.as_bytes();
        !bytes.is_empty()
            && bytes.len() <= 256
            && bytes[0] == b'/'
            && bytes.iter().enumerate().all(|(index, byte)| {
                *byte != b'~'
                    || bytes
                        .get(index + 1)
                        .is_some_and(|next| matches!(next, b'0' | b'1'))
            })
    }
}

impl HostGitHubInstallation {
    fn valid_pointer(pointer: &str) -> bool {
        HostGitHubEvent::valid_pointer(pointer)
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

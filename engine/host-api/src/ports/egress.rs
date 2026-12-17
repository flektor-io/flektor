use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Mutex as SyncMutex;
use url::Url;

use crate::domain::error::CoreError;
const DEFAULT_MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 30_000;
/// Capability metadata key that carries egress-authorized DNS addresses.
pub const PINNED_ADDRESSES_METADATA_KEY: &str = "flektor.egress.pinned.v1";
const MAX_PINNED_HOSTS: usize = 16;
const MAX_PINNED_ADDRESSES_PER_HOST: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Allow-listed URL origin made of a scheme, host, and optional port.
pub struct OriginRule {
    /// URL scheme compared case-insensitively.
    pub scheme: String,
    /// Canonical hostname or IP literal.
    pub host: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Required port, or any effective port when absent.
    pub port: Option<u16>,
}

impl OriginRule {
    /// Creates an origin rule with a normalized scheme and hostname.
    pub fn new(scheme: impl Into<String>, host: impl Into<String>, port: Option<u16>) -> Self {
        Self {
            scheme: scheme.into().trim().to_ascii_lowercase(),
            host: host
                .into()
                .trim()
                .trim_end_matches('.')
                .to_ascii_lowercase(),
            port,
        }
    }

    /// Returns whether a URL matches this scheme, host, and port rule.
    pub fn matches(&self, url: &Url) -> bool {
        let Some(host) = url.host_str() else {
            return false;
        };
        let port = Self::effective_port(url);
        self.scheme == url.scheme().to_ascii_lowercase()
            && self.host == host.trim_end_matches('.').to_ascii_lowercase()
            && if url.scheme() == "ssh" {
                self.port.is_some() && self.port == port
            } else {
                self.port.is_none_or(|expected| Some(expected) == port)
            }
    }

    fn effective_port(url: &Url) -> Option<u16> {
        url.port().or_else(|| match url.scheme() {
            "http" => Some(80),
            "https" => Some(443),
            "amqp" => Some(5672),
            "amqps" => Some(5671),
            "ssh" => Some(22),
            "mysql" => Some(3306),
            "postgres" | "postgresql" => Some(5432),
            "kafka" => Some(9092),
            "rediss" => Some(6379),
            _ => None,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Outbound network policy applied before DNS resolution and each request.
pub struct EgressPolicy {
    #[serde(default)]
    /// URL origins external requests may contact.
    pub allowed_origins: BTreeSet<OriginRule>,
    #[serde(default)]
    /// Whether requests are rejected unless an origin is explicitly listed.
    pub deny_by_default: bool,
    #[serde(default)]
    /// Whether private, loopback, and special-use network addresses are allowed.
    pub allow_private_networks: bool,
    #[serde(default = "default_max_redirects")]
    /// Maximum redirect count for one request.
    pub max_redirects: u8,
    #[serde(default = "default_max_response_bytes")]
    /// Maximum response body size in bytes.
    pub max_response_bytes: usize,
    #[serde(default = "default_request_timeout")]
    #[serde(with = "duration_millis")]
    /// Maximum duration allowed for one outbound request.
    pub request_timeout: Duration,
}

fn default_max_redirects() -> u8 {
    5
}

fn default_max_response_bytes() -> usize {
    DEFAULT_MAX_RESPONSE_BYTES
}

fn default_request_timeout() -> Duration {
    Duration::from_millis(DEFAULT_REQUEST_TIMEOUT_MS)
}

impl Default for EgressPolicy {
    fn default() -> Self {
        Self {
            allowed_origins: BTreeSet::new(),
            deny_by_default: false,
            allow_private_networks: false,
            max_redirects: default_max_redirects(),
            max_response_bytes: default_max_response_bytes(),
            request_timeout: default_request_timeout(),
        }
    }
}

impl EgressPolicy {
    /// Returns whether this policy grants no more egress than another policy.
    pub fn is_subset_of(&self, other: &Self) -> bool {
        let origins_are_subset = match (self.deny_by_default, other.deny_by_default) {
            (false, false) => {
                other.allowed_origins.is_empty()
                    || (!self.allowed_origins.is_empty()
                        && self.allowed_origins.is_subset(&other.allowed_origins))
            }
            (false, true) => false,
            (true, false) => true,
            (true, true) => {
                other.allowed_origins.is_empty()
                    || self.allowed_origins.is_subset(&other.allowed_origins)
            }
        };
        origins_are_subset
            && (!self.allow_private_networks || other.allow_private_networks)
            && self.max_redirects <= other.max_redirects
            && self.max_response_bytes <= other.max_response_bytes
            && self.request_timeout <= other.request_timeout
    }

    fn explicitly_allows_origin(&self, url: &Url) -> bool {
        !self.allowed_origins.is_empty()
            && self
                .allowed_origins
                .iter()
                .any(|origin| origin.matches(url))
    }

    /// Validates a URL's scheme, credentials, host, allow-list, and literal address.
    pub fn validate_url(&self, url: &Url) -> Result<(), EgressError> {
        if !matches!(
            url.scheme(),
            "http"
                | "https"
                | "amqp"
                | "amqps"
                | "ssh"
                | "mysql"
                | "postgres"
                | "postgresql"
                | "rediss"
                | "kafka"
        ) {
            return Err(EgressError::UnsupportedScheme(url.scheme().into()));
        }
        if url.scheme() == "ssh" && url.port().is_none() {
            return Err(EgressError::MissingHost);
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(EgressError::CredentialsInUrl);
        }
        if url.host_str().is_none_or(str::is_empty) {
            return Err(EgressError::MissingHost);
        }
        let explicitly_allowed = self.explicitly_allows_origin(url);
        if !self.allow_private_networks
            && let Some(host) = url.host_str()
            && let Some(reason) = EgressPolicy::private_hostname_reason(host)
        {
            return Err(EgressError::PrivateAddress {
                host: host.into(),
                reason,
            });
        }
        if (self.deny_by_default || !self.allowed_origins.is_empty()) && !explicitly_allowed {
            return Err(EgressError::OriginNotAllowed(
                url.origin().ascii_serialization(),
            ));
        }
        if !self.allow_private_networks
            && let Some(host) = url.host_str()
            && let Ok(address) = host.trim_matches(['[', ']']).parse::<IpAddr>()
            && let Some(reason) = EgressPolicy::private_address_reason(address)
        {
            return Err(EgressError::PrivateAddress {
                host: host.into(),
                reason,
            });
        }
        Ok(())
    }

    /// Rejects resolved IP addresses that violate the private-network policy.
    pub fn validate_resolved_address(
        &self,
        host: &str,
        address: IpAddr,
    ) -> Result<(), EgressError> {
        if !self.allow_private_networks
            && let Some(reason) = EgressPolicy::private_address_reason(address)
        {
            return Err(EgressError::PrivateAddress {
                host: host.into(),
                reason,
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
/// URL and operation submitted for outbound authorization.
pub struct EgressRequest {
    /// Destination URL requested by the caller.
    pub url: Url,
    /// HTTP method or operation name associated with the request.
    pub method: String,
}

impl EgressRequest {
    /// Creates an outbound request from a URL and method.
    pub fn new(url: Url, method: impl Into<String>) -> Self {
        Self {
            url,
            method: method.into(),
        }
    }
}

#[derive(Clone, Debug)]
/// URL origin and resolved addresses approved by egress policy.
pub struct AuthorizedUrl {
    url: Url,
    origin: String,
    addresses: Vec<IpAddr>,
}

impl AuthorizedUrl {
    /// Returns the authorized URL.
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Returns the ASCII serialization of the authorized origin.
    pub fn origin(&self) -> &str {
        &self.origin
    }

    /// Returns DNS addresses checked against the egress policy.
    pub fn addresses(&self) -> &[IpAddr] {
        &self.addresses
    }
}

/// Carries the DNS addresses approved by egress policy across the capability boundary.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PinnedAddresses {
    entries: BTreeMap<String, Vec<IpAddr>>,
}

impl PinnedAddresses {
    /// Stores the addresses authorized for a URL, ignoring literal IP destinations.
    pub fn insert(&mut self, authorized: &AuthorizedUrl) -> Result<(), PinnedAddressesError> {
        let Some(host) = authorized.url().host_str() else {
            return Err(PinnedAddressesError::InvalidMetadata);
        };
        if host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok() {
            return Ok(());
        }
        let Some(port) = authorized.url().port_or_known_default() else {
            return Err(PinnedAddressesError::InvalidMetadata);
        };
        if authorized.addresses().is_empty()
            || authorized.addresses().len() > MAX_PINNED_ADDRESSES_PER_HOST
        {
            return Err(PinnedAddressesError::InvalidMetadata);
        }
        let key = Self::key(host, port);
        if !self.entries.contains_key(&key) && self.entries.len() >= MAX_PINNED_HOSTS {
            return Err(PinnedAddressesError::InvalidMetadata);
        }
        let mut addresses = authorized.addresses().to_vec();
        addresses.sort_unstable();
        addresses.dedup();
        self.entries.insert(key, addresses);
        Ok(())
    }

    /// Returns addresses for a canonicalized hostname and port.
    pub fn lookup(&self, host: &str, port: u16) -> Option<&[IpAddr]> {
        self.entries
            .get(&Self::key(host.trim_matches(['[', ']']), port))
            .map(Vec::as_slice)
    }

    /// Encodes the address map as a JSON object suitable for invocation metadata.
    pub fn to_metadata(&self) -> Value {
        let mut entries = Map::new();
        for (key, addresses) in &self.entries {
            entries.insert(
                key.clone(),
                Value::Array(
                    addresses
                        .iter()
                        .map(|address| Value::String(address.to_string()))
                        .collect(),
                ),
            );
        }
        Value::Object(entries)
    }

    /// Decodes bounded pin metadata; absent metadata produces an empty address map.
    pub fn from_metadata(metadata: &BTreeMap<String, Value>) -> Result<Self, PinnedAddressesError> {
        let Some(value) = metadata.get(PINNED_ADDRESSES_METADATA_KEY) else {
            return Ok(Self::default());
        };
        let Some(entries) = value.as_object() else {
            return Err(PinnedAddressesError::InvalidMetadata);
        };
        if entries.len() > MAX_PINNED_HOSTS {
            return Err(PinnedAddressesError::InvalidMetadata);
        }
        let mut pinned = Self::default();
        for (key, value) in entries {
            let Some((host, port)) = key.rsplit_once(':') else {
                return Err(PinnedAddressesError::InvalidMetadata);
            };
            let Ok(port) = port.parse::<u16>() else {
                return Err(PinnedAddressesError::InvalidMetadata);
            };
            let Some(addresses) = value.as_array() else {
                return Err(PinnedAddressesError::InvalidMetadata);
            };
            if host.is_empty()
                || port == 0
                || addresses.is_empty()
                || addresses.len() > MAX_PINNED_ADDRESSES_PER_HOST
            {
                return Err(PinnedAddressesError::InvalidMetadata);
            }
            let mut parsed = Vec::with_capacity(addresses.len());
            for address in addresses {
                let Some(address) = address.as_str().and_then(|value| value.parse().ok()) else {
                    return Err(PinnedAddressesError::InvalidMetadata);
                };
                parsed.push(address);
            }
            parsed.sort_unstable();
            parsed.dedup();
            if parsed.len() != addresses.len() || Self::key(host, port) != *key {
                return Err(PinnedAddressesError::InvalidMetadata);
            }
            pinned.entries.insert(key.clone(), parsed);
        }
        Ok(pinned)
    }

    fn key(host: &str, port: u16) -> String {
        format!("{}:{port}", host.trim_end_matches('.').to_ascii_lowercase())
    }
}

/// A malformed or out-of-bounds pinned-address metadata value.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum PinnedAddressesError {
    #[error("egress DNS pin metadata is invalid")]
    /// The serialized address map exceeds its bounds or has invalid entries.
    InvalidMetadata,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
/// URL authorization, DNS resolution, and redirect failures.
pub enum EgressError {
    #[error("egress URL uses unsupported scheme: <redacted>")]
    /// The URL scheme is outside the supported egress set.
    UnsupportedScheme(String),
    #[error("egress URL credentials are not allowed")]
    /// The URL contains a username or password.
    CredentialsInUrl,
    #[error("egress URL must include a host")]
    /// The URL has no host or a required port could not be determined.
    MissingHost,
    #[error("egress origin is not allowlisted: <redacted>")]
    /// The URL origin is not present in the configured allow-list.
    OriginNotAllowed(String),
    #[error("egress address for {host} is private or special: <redacted>")]
    /// DNS returned a private, loopback, or special-use address.
    PrivateAddress {
        /// Destination hostname whose address violated policy.
        host: String,
        /// Safe classification of the rejected address.
        reason: &'static str,
    },
    #[error("egress DNS resolution failed for {host}: <redacted>")]
    /// The resolver could not resolve the destination host.
    Resolution {
        /// Destination hostname that failed to resolve.
        host: String,
        /// Safe description of the resolver failure.
        message: String,
    },
    #[error("egress redirect limit exceeded")]
    /// The request exceeded the configured redirect limit.
    RedirectLimit,
    #[error("egress redirect changed origin without authorization")]
    /// The new redirect origin is not allowed by the effective policy.
    RedirectNotAuthorized,
}

#[async_trait]
/// Resolves a host and port to the addresses checked by egress policy.
pub trait EgressResolver: Send + Sync {
    /// Resolves the host and port without following redirects.
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<IpAddr>, EgressError>;
}

#[async_trait]
/// Authorizes outbound URLs and carries approved DNS addresses to the connector.
pub trait EgressAuthorizer: Send + Sync {
    /// Returns an immutable authorizer snapshot for the lifetime of one invocation.
    fn snapshot_for_invocation(&self) -> Option<Arc<dyn EgressAuthorizer>> {
        None
    }

    /// Returns a policy-specific snapshot when the implementation can share its resolver safely.
    fn for_policy(&self, _policy: &EgressPolicy) -> Option<Arc<dyn EgressAuthorizer>> {
        None
    }

    /// Returns the serialized policy selected by the Host for an invocation.
    fn policy_for_invocation(&self) -> Option<EgressPolicy> {
        None
    }

    /// Returns the policy's redirect ceiling when the implementation exposes one.
    fn max_redirects(&self) -> Option<u8> {
        None
    }

    /// Authorizes a URL and returns its resolved, policy-checked destination addresses.
    async fn authorize(&self, request: EgressRequest) -> Result<AuthorizedUrl, EgressError>;

    /// Reauthorizes a redirect target under the current origin policy.
    async fn authorize_redirect(
        &self,
        from: &AuthorizedUrl,
        to: Url,
    ) -> Result<AuthorizedUrl, EgressError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Whether an egress policy update restricted or expanded access.
pub enum EgressPolicyChange {
    /// The new policy permits a subset of the previous destinations and limits.
    Restricted,
    /// The new policy permits destinations or limits beyond the previous policy.
    Expanded,
}

#[derive(Debug, Error)]
/// Failures while validating or publishing an egress policy update.
pub enum EgressPolicyApplyError {
    #[error("egress policy expansion requires explicit origins and successful validation")]
    /// A wider policy did not have explicit, successfully resolved origins.
    ExpansionUnvalidated,
    #[error("egress policy revision conflicts with the expected revision")]
    /// The update's expected revision differs from the current revision.
    RevisionConflict {
        /// Revision requested by the update.
        expected: u64,
        /// Revision currently stored by the policy owner.
        actual: u64,
    },
    #[error("egress policy revision cannot be incremented")]
    /// The revision counter reached its maximum value.
    RevisionOverflow,
    #[error(transparent)]
    /// The new policy contains a URL or destination rejected by validation.
    Egress(#[from] EgressError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Revision and classification returned after an egress policy update.
pub struct EgressPolicyStatus {
    /// New policy revision after the update.
    pub revision: u64,
    /// Whether the update restricted or expanded access.
    pub change: EgressPolicyChange,
}

#[async_trait]
/// Administrative interface for reading and atomically replacing egress policy.
pub trait EgressPolicyControlPort: Send + Sync {
    /// Returns the current policy revision.
    fn revision(&self) -> Result<u64, CoreError>;

    /// Applies a new policy only if the expected revision is current.
    async fn apply_policy(
        &self,
        next: EgressPolicy,
        expected_revision: u64,
    ) -> Result<EgressPolicyStatus, CoreError>;

    /// Resolves and validates all allowed origins before a policy is published.
    async fn validate_policy(&self, _policy: &EgressPolicy) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "EgressPolicyControlPort.validate_policy".into(),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Tenant egress policy revision and whether it inherits the Host default.
pub struct TenantEgressPolicySnapshot {
    /// Monotonic tenant policy revision.
    pub revision: u64,
    /// Tenant override, absent when the Host default is inherited.
    pub policy: Option<EgressPolicy>,
    /// Whether outbound requests use the Host default policy.
    pub inherits_host_default: bool,
}

#[async_trait]
/// Loads and conditionally replaces per-organization egress policy.
pub trait TenantEgressPolicyPort: Send + Sync {
    /// Loads the latest policy snapshot for an organization.
    async fn load_policy(
        &self,
        organization: &str,
    ) -> Result<Arc<TenantEgressPolicySnapshot>, CoreError>;

    /// Replaces a tenant policy if its expected revision is current.
    async fn compare_and_set_policy(
        &self,
        organization: &str,
        expected_revision: u64,
        policy: EgressPolicy,
    ) -> Result<TenantEgressPolicySnapshot, CoreError>;
}

/// An authorizer whose policy can be replaced while invocations retain their original snapshot.
pub struct SwappableEgressAuthorizer<R> {
    resolver: Arc<R>,
    current: RwLock<(EgressPolicy, Arc<dyn EgressAuthorizer>, u64)>,
    update_gate: SyncMutex<()>,
}

impl<R> SwappableEgressAuthorizer<R>
where
    R: EgressResolver + 'static,
{
    /// Creates a policy authorizer with an initial revision of zero.
    pub fn new(policy: EgressPolicy, resolver: R) -> Self {
        let resolver = Arc::new(resolver);
        let authorizer = Arc::new(PolicyEgressAuthorizer::new(
            policy.clone(),
            Arc::clone(&resolver),
        ));
        Self {
            resolver,
            current: RwLock::new((policy, authorizer, 0)),
            update_gate: SyncMutex::new(()),
        }
    }

    /// Returns a clone of the currently published policy.
    pub fn policy(&self) -> EgressPolicy {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .0
            .clone()
    }

    /// Captures the authorizer used by requests that start after this call.
    pub fn snapshot(&self) -> Arc<dyn EgressAuthorizer> {
        let current = self.current.read().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&current.1)
    }

    /// Returns the current policy revision.
    pub fn revision(&self) -> u64 {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .2
    }

    /// Applies restrictive changes immediately and validates any wider policy before publication.
    pub async fn apply_policy(
        &self,
        next: EgressPolicy,
    ) -> Result<EgressPolicyChange, EgressPolicyApplyError> {
        self.apply_policy_if_revision(next, None)
            .await
            .map(|(change, _)| change)
    }

    async fn apply_policy_if_revision(
        &self,
        next: EgressPolicy,
        expected_revision: Option<u64>,
    ) -> Result<(EgressPolicyChange, u64), EgressPolicyApplyError> {
        let _update = self.update_gate.lock().await;
        let (previous, actual_revision) = {
            let current = self.current.read().unwrap_or_else(PoisonError::into_inner);
            (current.0.clone(), current.2)
        };
        if let Some(expected) = expected_revision
            && expected != actual_revision
        {
            return Err(EgressPolicyApplyError::RevisionConflict {
                expected,
                actual: actual_revision,
            });
        }
        let change = if next.is_subset_of(&previous) {
            EgressPolicyChange::Restricted
        } else {
            self.validate_policy_origins(&next).await?;
            EgressPolicyChange::Expanded
        };
        let authorizer = Arc::new(PolicyEgressAuthorizer::new(
            next.clone(),
            Arc::clone(&self.resolver),
        ));
        let revision = actual_revision
            .checked_add(1)
            .ok_or(EgressPolicyApplyError::RevisionOverflow)?;
        *self.current.write().unwrap_or_else(PoisonError::into_inner) =
            (next, authorizer, revision);
        Ok((change, revision))
    }

    async fn validate_policy_origins(
        &self,
        policy: &EgressPolicy,
    ) -> Result<(), EgressPolicyApplyError> {
        if policy.allowed_origins.is_empty() && !policy.deny_by_default {
            return Err(EgressPolicyApplyError::ExpansionUnvalidated);
        }
        for origin in &policy.allowed_origins {
            let url = origin.url()?;
            policy.validate_url(&url)?;
            let (host, port) = EgressPolicy::host_and_port(&url)?;
            let addresses = self.resolver.resolve(host, port).await?;
            if addresses.is_empty() {
                return Err(EgressPolicyApplyError::ExpansionUnvalidated);
            }
            for address in addresses {
                policy.validate_resolved_address(host, address)?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl<R> EgressPolicyControlPort for SwappableEgressAuthorizer<R>
where
    R: EgressResolver + 'static,
{
    fn revision(&self) -> Result<u64, CoreError> {
        let revision = self
            .current
            .read()
            .map_err(|_| CoreError::AdminUnavailable)?
            .2;
        Ok(revision)
    }

    async fn apply_policy(
        &self,
        next: EgressPolicy,
        expected_revision: u64,
    ) -> Result<EgressPolicyStatus, CoreError> {
        match self
            .apply_policy_if_revision(next, Some(expected_revision))
            .await
        {
            Ok((change, revision)) => Ok(EgressPolicyStatus { revision, change }),
            Err(EgressPolicyApplyError::RevisionConflict { expected, actual }) => {
                Err(CoreError::AdminRevisionConflict { expected, actual })
            }
            Err(EgressPolicyApplyError::RevisionOverflow) => Err(CoreError::AdminUnavailable),
            Err(_) => Err(CoreError::InvalidCommand {
                reason: "egress policy update was rejected".into(),
            }),
        }
    }

    async fn validate_policy(&self, policy: &EgressPolicy) -> Result<(), CoreError> {
        self.validate_policy_origins(policy)
            .await
            .map_err(|_| CoreError::InvalidCommand {
                reason: "egress policy update was rejected".into(),
            })
    }
}

impl OriginRule {
    fn url(&self) -> Result<Url, EgressError> {
        let host = if self.host.parse::<Ipv6Addr>().is_ok() {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        let authority = self
            .port
            .map_or_else(|| host.clone(), |port| format!("{host}:{port}"));
        Url::parse(&format!("{}://{authority}/", self.scheme)).map_err(|_| EgressError::MissingHost)
    }
}

#[async_trait]
impl<R> EgressAuthorizer for SwappableEgressAuthorizer<R>
where
    R: EgressResolver + 'static,
{
    fn snapshot_for_invocation(&self) -> Option<Arc<dyn EgressAuthorizer>> {
        Some(self.snapshot())
    }

    fn for_policy(&self, policy: &EgressPolicy) -> Option<Arc<dyn EgressAuthorizer>> {
        Some(Arc::new(PolicyEgressAuthorizer::new(
            policy.clone(),
            Arc::clone(&self.resolver),
        )))
    }

    fn policy_for_invocation(&self) -> Option<EgressPolicy> {
        Some(self.policy())
    }

    fn max_redirects(&self) -> Option<u8> {
        self.snapshot().max_redirects()
    }

    async fn authorize(&self, request: EgressRequest) -> Result<AuthorizedUrl, EgressError> {
        self.snapshot().authorize(request).await
    }

    async fn authorize_redirect(
        &self,
        from: &AuthorizedUrl,
        to: Url,
    ) -> Result<AuthorizedUrl, EgressError> {
        self.snapshot().authorize_redirect(from, to).await
    }
}

#[async_trait]
impl<R> EgressResolver for Arc<R>
where
    R: EgressResolver + ?Sized,
{
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<IpAddr>, EgressError> {
        (**self).resolve(host, port).await
    }
}

/// Egress authorizer that resolves and validates destinations against one policy.
pub struct PolicyEgressAuthorizer<R> {
    policy: EgressPolicy,
    resolver: R,
}

impl<R> PolicyEgressAuthorizer<R> {
    /// Creates an authorizer for the supplied policy and resolver.
    pub fn new(policy: EgressPolicy, resolver: R) -> Self {
        Self { policy, resolver }
    }

    /// Returns the policy used by this authorizer.
    pub fn policy(&self) -> &EgressPolicy {
        &self.policy
    }
}

#[async_trait]
impl<R> EgressAuthorizer for PolicyEgressAuthorizer<R>
where
    R: EgressResolver,
{
    fn max_redirects(&self) -> Option<u8> {
        Some(self.policy.max_redirects)
    }

    async fn authorize(&self, request: EgressRequest) -> Result<AuthorizedUrl, EgressError> {
        self.policy.validate_url(&request.url)?;
        let (host, port) = EgressPolicy::host_and_port(&request.url)?;
        let addresses = self.resolver.resolve(host, port).await?;
        if addresses.is_empty() {
            return Err(EgressError::Resolution {
                host: host.into(),
                message: "no addresses returned".into(),
            });
        }
        for address in &addresses {
            if !self.policy.allow_private_networks {
                self.policy.validate_resolved_address(host, *address)?;
            }
        }
        Ok(AuthorizedUrl {
            origin: request.url.origin().ascii_serialization(),
            url: request.url,
            addresses,
        })
    }

    async fn authorize_redirect(
        &self,
        from: &AuthorizedUrl,
        to: Url,
    ) -> Result<AuthorizedUrl, EgressError> {
        if from.url.origin() == to.origin() {
            return self.authorize(EgressRequest::new(to, "REDIRECT")).await;
        }
        self.authorize(EgressRequest::new(to, "REDIRECT"))
            .await
            .map_err(|error| match error {
                EgressError::OriginNotAllowed(_) => EgressError::RedirectNotAuthorized,
                other => other,
            })
    }
}

impl fmt::Display for AuthorizedUrl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Paths and query strings commonly carry identifiers or credentials. Keep diagnostics
        // useful for policy review while limiting them to the endpoint origin.
        formatter.write_str(self.url.scheme())?;
        formatter.write_str("://")?;
        formatter.write_str(self.url.host_str().unwrap_or("<missing-host>"))?;
        if let Some(port) = self.url.port() {
            write!(formatter, ":{port}")?;
        }
        Ok(())
    }
}

mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(value.as_millis() as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Duration::from_millis(u64::deserialize(deserializer)?))
    }
}

impl EgressPolicy {
    fn host_and_port(url: &Url) -> Result<(&str, u16), EgressError> {
        let host = url.host_str().ok_or(EgressError::MissingHost)?;
        let port = OriginRule::effective_port(url).ok_or(EgressError::MissingHost)?;
        Ok((host, port))
    }

    fn private_address_reason(address: IpAddr) -> Option<&'static str> {
        match address {
            IpAddr::V4(value) => EgressPolicy::private_ipv4_reason(value),
            IpAddr::V6(value) => EgressPolicy::private_ipv6_reason(value),
        }
    }

    fn private_ipv4_reason(value: Ipv4Addr) -> Option<&'static str> {
        let octets = value.octets();
        if value.is_loopback() {
            Some("loopback")
        } else if value.is_private() {
            Some("private range")
        } else if value.is_link_local() {
            Some("link-local")
        } else if value.is_unspecified() || value.is_broadcast() {
            Some("unspecified or broadcast")
        } else if value.is_multicast() {
            Some("multicast")
        } else if octets[0] == 100 && (64..128).contains(&octets[1]) {
            Some("carrier-grade NAT")
        } else if octets[0] == 192 && octets[1] == 0 && octets[2] == 0 {
            Some("IETF special-use range")
        } else if octets[0] >= 240 {
            Some("reserved range")
        } else {
            None
        }
    }

    fn private_ipv6_reason(value: Ipv6Addr) -> Option<&'static str> {
        let segments = value.segments();
        if value.is_loopback() || value.is_unspecified() {
            Some("loopback or unspecified")
        } else if value.is_multicast() {
            Some("multicast")
        } else if (segments[0] & 0xfe00) == 0xfc00 {
            Some("unique-local range")
        } else if (segments[0] & 0xffc0) == 0xfe80 {
            Some("link-local range")
        } else if (segments[0] & 0xffc0) == 0xfec0 {
            Some("deprecated site-local range")
        } else if let Some(mapped) = value.to_ipv4_mapped() {
            EgressPolicy::private_ipv4_reason(mapped)
        } else if segments[..6].iter().all(|segment| *segment == 0) {
            // Deprecated IPv4-compatible addresses still encode a destination address.
            let embedded = Ipv4Addr::new(
                (segments[6] >> 8) as u8,
                segments[6] as u8,
                (segments[7] >> 8) as u8,
                segments[7] as u8,
            );
            EgressPolicy::private_ipv4_reason(embedded)
                .or(Some("deprecated IPv4-compatible address"))
        } else if segments[0] == 0x0064
            && segments[1] == 0xff9b
            && segments[2..6].iter().all(|segment| *segment == 0)
        {
            // Well-known NAT64 prefix (64:ff9b::/96).
            Some("NAT64 translation prefix")
        } else if segments[0] == 0x0064 && segments[1] == 0xff9b && segments[2] == 1 {
            // Local-use NAT64 prefix (64:ff9b:1::/48).
            Some("local NAT64 translation prefix")
        } else if segments[0] == 0x2002 {
            Some("6to4 transition address")
        } else if segments[0] == 0x2001 && segments[1] == 0 {
            Some("Teredo transition address")
        } else if segments[0] == 0x2001 && segments[1] == 0x0db8 {
            Some("documentation range")
        } else {
            None
        }
    }

    fn private_hostname_reason(host: &str) -> Option<&'static str> {
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        const INTERNAL: &[&str] = &[
            "localhost",
            "metadata",
            "metadata.google.internal",
            "instance-data",
        ];
        if INTERNAL.contains(&host.as_str())
            || host.ends_with(".localhost")
            || host.ends_with(".internal")
            || host.ends_with(".local")
        {
            Some("well-known internal hostname")
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc as SyncArc;
    use std::sync::atomic::AtomicUsize as SyncAtomicAtomicUsize;
    use std::sync::atomic::Ordering as SyncAtomicOrdering;
    use std::time::Duration;

    use crate::ports::egress::{
        AuthorizedUrl, BTreeMap, BTreeSet, EgressAuthorizer, EgressError, EgressPolicy,
        EgressPolicyApplyError, EgressPolicyChange, EgressRequest, EgressResolver, IpAddr,
        OriginRule, PINNED_ADDRESSES_METADATA_KEY, PinnedAddresses, PinnedAddressesError,
        PolicyEgressAuthorizer, SwappableEgressAuthorizer, Url, async_trait,
    };

    struct Resolver(Vec<IpAddr>);

    #[test]
    fn ipv6_translation_and_deprecated_ranges_are_rejected() {
        let addresses = [
            "fec0::1",
            "64:ff9b::808:808",
            "64:ff9b:1::808:808",
            "2002:0808:0808::1",
            "2001:0:0808:0808::1",
            "::808:808",
            "2001:db8::1",
        ];

        for address in addresses {
            let parsed = address.parse().expect("IPv6 address");
            assert!(
                EgressPolicy::private_ipv6_reason(parsed).is_some(),
                "expected {address} to be blocked"
            );
        }
    }

    #[test]
    fn authorized_url_display_omits_path_and_query() {
        let authorized = AuthorizedUrl {
            url: Url::parse("https://api.example.test:8443/private/path?token=do-not-log")
                .expect("url"),
            origin: "https://api.example.test:8443".into(),
            addresses: vec![],
        };

        assert_eq!(authorized.to_string(), "https://api.example.test:8443");
        assert!(!authorized.to_string().contains("do-not-log"));
        assert!(!authorized.to_string().contains("/private/path"));
    }

    #[test]
    fn poisoned_egress_policy_lock_preserves_the_last_committed_snapshot() {
        // Arrange
        let policy = EgressPolicy::default();
        let authorizer = SwappableEgressAuthorizer::new(policy.clone(), Resolver(Vec::new()));
        let panic = catch_unwind(AssertUnwindSafe(|| {
            let _guard = authorizer.current.write().expect("write lock");
            panic!("poison the policy lock");
        }));

        // Act
        let recovered_policy = authorizer.policy();
        let recovered_revision = authorizer.revision();

        // Assert
        assert!(panic.is_err());
        assert_eq!(recovered_policy.allowed_origins, policy.allowed_origins);
        assert_eq!(
            recovered_policy.allow_private_networks,
            policy.allow_private_networks
        );
        assert_eq!(recovered_policy.max_redirects, policy.max_redirects);
        assert_eq!(
            recovered_policy.max_response_bytes,
            policy.max_response_bytes
        );
        assert_eq!(recovered_policy.request_timeout, policy.request_timeout);
        assert_eq!(recovered_revision, 0);
    }

    #[async_trait]
    impl EgressResolver for Resolver {
        async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
            Ok(self.0.clone())
        }
    }

    struct RedirectResolver;

    #[async_trait]
    impl EgressResolver for RedirectResolver {
        async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
            Ok(if host == "private.example.test" {
                vec!["127.0.0.1".parse().unwrap()]
            } else {
                vec!["93.184.216.34".parse().unwrap()]
            })
        }
    }

    #[test]
    fn pinned_addresses_round_trip_through_capability_metadata() {
        // Arrange
        let authorized = AuthorizedUrl {
            url: Url::parse("https://api.example.test/orders").expect("url"),
            origin: "https://api.example.test".into(),
            addresses: vec!["93.184.216.34".parse().expect("address")],
        };
        let mut pinned = PinnedAddresses::default();
        pinned.insert(&authorized).expect("pin");
        let mut metadata = BTreeMap::new();
        metadata.insert(PINNED_ADDRESSES_METADATA_KEY.into(), pinned.to_metadata());

        // Act
        let decoded = PinnedAddresses::from_metadata(&metadata).expect("decode");

        // Assert
        assert_eq!(
            decoded.lookup("api.example.test", 443),
            Some(&["93.184.216.34".parse().expect("address")][..])
        );
    }

    #[test]
    fn invalid_pinned_address_metadata_fails_closed() {
        // Arrange
        let metadata = BTreeMap::from([(
            PINNED_ADDRESSES_METADATA_KEY.into(),
            serde_json::json!({"api.example.test:443": ["not-an-ip"]}),
        )]);

        // Act
        let result = PinnedAddresses::from_metadata(&metadata);

        // Assert
        assert_eq!(result, Err(PinnedAddressesError::InvalidMetadata));
    }

    #[tokio::test]
    async fn credentials_private_addresses_and_unsupported_schemes_are_rejected() {
        // Arrange
        let policy = EgressPolicy::default();
        let urls = [
            "https://user:pass@example.test",
            "file:///etc/passwd",
            "http://127.0.0.1:8080",
            "http://metadata/latest",
        ]
        .map(|raw| Url::parse(raw).expect("url"));

        // Act
        let results = urls.each_ref().map(|url| policy.validate_url(url));

        // Assert
        assert!(matches!(results[0], Err(EgressError::CredentialsInUrl)));
        assert!(results.iter().all(Result::is_err));
    }

    #[tokio::test]
    async fn allowlisted_amqps_origins_resolve_and_authorize_the_default_port() {
        let policy = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new(
                "amqps",
                "broker.example.test",
                Some(5671),
            )]),
            ..EgressPolicy::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(
            policy,
            Resolver(vec!["93.184.216.34".parse().expect("public address")]),
        );

        let authorized = authorizer
            .authorize(EgressRequest::new(
                Url::parse("amqps://broker.example.test").expect("AMQPS URL"),
                "CONNECT",
            ))
            .await
            .expect("allowlisted AMQPS connection");

        assert_eq!(
            authorized.addresses(),
            &["93.184.216.34".parse::<IpAddr>().expect("IP")]
        );
    }

    #[tokio::test]
    async fn a_host_that_resolves_to_a_private_address_is_refused() {
        // Arrange
        let authorizer = PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            Resolver(vec![
                "93.184.216.34".parse().expect("address"),
                "127.0.0.1".parse().expect("address"),
            ]),
        );
        let request = EgressRequest::new(Url::parse("https://example.test").expect("url"), "GET");

        // Act
        let result = authorizer.authorize(request).await;

        // Assert
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn an_allowlisted_host_that_resolves_to_a_private_address_is_refused() {
        let policy = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new("https", "example.test", None)]),
            ..Default::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(
            policy,
            Resolver(vec!["127.0.0.1".parse().expect("address")]),
        );
        let request = EgressRequest::new(Url::parse("https://example.test").expect("url"), "GET");

        let result = authorizer.authorize(request).await;

        assert!(matches!(result, Err(EgressError::PrivateAddress { .. })));
    }

    #[tokio::test]
    async fn an_explicit_private_network_policy_allows_an_allowlisted_loopback() {
        let policy = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new("http", "127.0.0.1", Some(8080))]),
            allow_private_networks: true,
            ..Default::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(
            policy,
            Resolver(vec!["127.0.0.1".parse().expect("address")]),
        );

        let result = authorizer
            .authorize(EgressRequest::new(
                Url::parse("http://127.0.0.1:8080").expect("url"),
                "GET",
            ))
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn rediss_egress_accepts_tls_and_rejects_plain_redis() {
        // Arrange
        let policy = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new(
                "rediss",
                "cache.example.test",
                None,
            )]),
            ..Default::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(
            policy,
            Resolver(vec!["93.184.216.34".parse().expect("public address")]),
        );
        let tls_request = EgressRequest::new(
            Url::parse("rediss://cache.example.test").expect("TLS URL"),
            "CONNECT",
        );
        let plain_request = EgressRequest::new(
            Url::parse("redis://cache.example.test").expect("plain URL"),
            "CONNECT",
        );

        // Act
        let tls_result = authorizer.authorize(tls_request).await;
        let plain_result = authorizer.authorize(plain_request).await;

        // Assert
        assert!(tls_result.is_ok());
        assert!(matches!(
            plain_result,
            Err(EgressError::UnsupportedScheme(scheme)) if scheme == "redis"
        ));
    }

    #[tokio::test]
    async fn mysql_egress_accepts_only_an_allowlisted_database_origin() {
        let policy = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new(
                "mysql",
                "database.example.test",
                None,
            )]),
            ..Default::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(
            policy,
            Resolver(vec!["93.184.216.34".parse().expect("public address")]),
        );

        let result = authorizer
            .authorize(EgressRequest::new(
                Url::parse("mysql://database.example.test").expect("MySQL URL"),
                "CONNECT",
            ))
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn kafka_egress_requires_an_allowlisted_broker_origin() {
        // Arrange
        let policy = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new("kafka", "127.0.0.1", Some(9092))]),
            allow_private_networks: true,
            ..Default::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(
            policy,
            Resolver(vec!["127.0.0.1".parse().expect("address")]),
        );

        // Act
        let allowed = authorizer
            .authorize(EgressRequest::new(
                Url::parse("kafka://127.0.0.1:9092").expect("Kafka URL"),
                "CONNECT",
            ))
            .await;
        let denied = authorizer
            .authorize(EgressRequest::new(
                Url::parse("kafka://127.0.0.1:9093").expect("Kafka URL"),
                "CONNECT",
            ))
            .await;

        // Assert
        assert!(allowed.is_ok());
        assert!(matches!(denied, Err(EgressError::OriginNotAllowed(_))));
    }

    struct CountingResolver(SyncArc<SyncAtomicAtomicUsize>);

    #[async_trait]
    impl EgressResolver for CountingResolver {
        async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
            self.0.fetch_add(1, SyncAtomicOrdering::Relaxed);
            Ok(vec!["127.0.0.1".parse().expect("address")])
        }
    }

    #[tokio::test]
    async fn ssh_egress_requires_an_explicit_host_and_port_before_resolution() {
        // Arrange
        let resolution_count = SyncArc::new(SyncAtomicAtomicUsize::new(0));
        let resolver = CountingResolver(SyncArc::clone(&resolution_count));
        let policy = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new("ssh", "server.example", Some(2222))]),
            allow_private_networks: true,
            ..Default::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(policy, resolver);

        // Act
        let allowed = authorizer
            .authorize(EgressRequest::new(
                Url::parse("ssh://server.example:2222").expect("url"),
                "CONNECT",
            ))
            .await;
        let rejected = authorizer
            .authorize(EgressRequest::new(
                Url::parse("ssh://server.example:2223").expect("url"),
                "CONNECT",
            ))
            .await;

        // Assert
        assert!(allowed.is_ok());
        assert!(rejected.is_err());
        assert_eq!(resolution_count.load(SyncAtomicOrdering::Relaxed), 1);
    }

    #[tokio::test]
    async fn tenant_policies_do_not_inherit_each_others_origins() {
        let tenant_a = PolicyEgressAuthorizer::new(
            EgressPolicy {
                allowed_origins: BTreeSet::from([OriginRule::new("https", "a.example", None)]),
                ..Default::default()
            },
            Resolver(vec!["93.184.216.34".parse().expect("address")]),
        );
        let tenant_b = PolicyEgressAuthorizer::new(
            EgressPolicy {
                allowed_origins: BTreeSet::from([OriginRule::new("https", "b.example", None)]),
                ..Default::default()
            },
            Resolver(vec!["93.184.216.34".parse().expect("address")]),
        );

        let a_to_b = tenant_a
            .authorize(EgressRequest::new(
                Url::parse("https://b.example").expect("url"),
                "GET",
            ))
            .await;
        let b_to_a = tenant_b
            .authorize(EgressRequest::new(
                Url::parse("https://a.example").expect("url"),
                "GET",
            ))
            .await;

        assert!(matches!(a_to_b, Err(EgressError::OriginNotAllowed(_))));
        assert!(matches!(b_to_a, Err(EgressError::OriginNotAllowed(_))));
    }

    #[tokio::test]
    async fn a_redirect_outside_the_allowed_origins_is_refused() {
        // Arrange
        let policy = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new("https", "api.example.test", None)]),
            ..Default::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(
            policy,
            Resolver(vec!["93.184.216.34".parse().expect("address")]),
        );
        let first = authorizer
            .authorize(EgressRequest::new(
                Url::parse("https://api.example.test").expect("url"),
                "GET",
            ))
            .await
            .expect("allowed origin");

        // Act
        let redirected = authorizer
            .authorize_redirect(
                &first,
                Url::parse("https://other.example.test").expect("url"),
            )
            .await;

        // Assert
        assert!(matches!(
            redirected,
            Err(EgressError::RedirectNotAuthorized)
        ));
    }

    #[tokio::test]
    async fn a_redirect_revalidates_dns_and_never_accepts_url_credentials() {
        // Arrange
        let authorizer = PolicyEgressAuthorizer::new(EgressPolicy::default(), RedirectResolver);
        let first = authorizer
            .authorize(EgressRequest::new(
                Url::parse("https://example.test").expect("url"),
                "GET",
            ))
            .await
            .expect("initial public URL");

        // Act
        let private = authorizer
            .authorize_redirect(
                &first,
                Url::parse("https://private.example.test").expect("url"),
            )
            .await;
        let with_credentials = authorizer
            .authorize_redirect(
                &first,
                Url::parse("https://user:secret@public.example.test").expect("url"),
            )
            .await;

        // Assert
        assert!(matches!(private, Err(EgressError::PrivateAddress { .. })));
        assert!(matches!(
            with_credentials,
            Err(EgressError::CredentialsInUrl)
        ));
    }

    #[test]
    fn a_policy_keeps_its_streaming_limits_through_a_round_trip() {
        // Arrange
        let policy = EgressPolicy {
            max_response_bytes: 17,
            max_redirects: 2,
            ..Default::default()
        };

        // Act
        let encoded = serde_json::to_string(&policy).expect("serializes");
        let decoded: EgressPolicy = serde_json::from_str(&encoded).expect("decodes");

        // Assert
        assert_eq!(decoded.max_response_bytes, 17);
        assert_eq!(decoded.max_redirects, 2);
    }

    #[tokio::test]
    async fn deny_by_default_blocks_empty_and_unlisted_origins() {
        let policy = EgressPolicy {
            deny_by_default: true,
            ..EgressPolicy::default()
        };
        let authorizer = PolicyEgressAuthorizer::new(
            policy.clone(),
            Resolver(vec!["93.184.216.34".parse().expect("address")]),
        );
        let blocked = authorizer
            .authorize(EgressRequest::new(
                Url::parse("https://public.example.test").expect("url"),
                "GET",
            ))
            .await;
        let encoded = serde_json::to_string(&policy).expect("serialize");
        let decoded: EgressPolicy = serde_json::from_str(&encoded).expect("deserialize");

        assert!(matches!(blocked, Err(EgressError::OriginNotAllowed(_))));
        assert!(decoded.deny_by_default);
    }

    #[test]
    fn deny_by_default_policy_is_narrower_than_public_default() {
        let restricted = EgressPolicy {
            deny_by_default: true,
            ..EgressPolicy::default()
        };

        assert!(restricted.is_subset_of(&EgressPolicy::default()));
        assert!(!EgressPolicy::default().is_subset_of(&restricted));
    }

    #[test]
    fn egress_policy_subset_requires_restrictive_origins_networks_and_limits() {
        // Arrange
        let broad = EgressPolicy {
            allowed_origins: BTreeSet::from([
                OriginRule::new("https", "api.example.test", None),
                OriginRule::new("https", "events.example.test", None),
            ]),
            max_redirects: 5,
            max_response_bytes: 1_000,
            request_timeout: Duration::from_secs(30),
            ..Default::default()
        };
        let narrow = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new("https", "api.example.test", None)]),
            max_redirects: 2,
            max_response_bytes: 500,
            request_timeout: Duration::from_secs(10),
            ..Default::default()
        };
        let expanded_private = EgressPolicy {
            allow_private_networks: true,
            ..narrow.clone()
        };
        let broader_origins = EgressPolicy {
            allowed_origins: BTreeSet::new(),
            ..narrow.clone()
        };
        let broader_limits = EgressPolicy {
            max_response_bytes: 2_000,
            ..narrow.clone()
        };

        // Act
        let narrow_is_subset = narrow.is_subset_of(&broad);
        let private_is_subset = expanded_private.is_subset_of(&narrow);
        let origins_are_subset = broader_origins.is_subset_of(&narrow);
        let limits_are_subset = broader_limits.is_subset_of(&narrow);

        // Assert
        assert!(narrow_is_subset);
        assert!(!private_is_subset);
        assert!(!origins_are_subset);
        assert!(!limits_are_subset);
    }

    #[tokio::test]
    async fn egress_swap_keeps_the_invocation_snapshot_and_restricts_new_invocations() {
        // Arrange
        let original = EgressPolicy {
            allowed_origins: BTreeSet::from([
                OriginRule::new("https", "api.example.test", None),
                OriginRule::new("https", "events.example.test", None),
            ]),
            ..Default::default()
        };
        let swappable = SwappableEgressAuthorizer::new(
            original,
            Resolver(vec!["93.184.216.34".parse().expect("public address")]),
        );
        let in_flight_snapshot = swappable.snapshot();
        let restricted = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new("https", "api.example.test", None)]),
            ..Default::default()
        };

        // Act
        let change = swappable
            .apply_policy(restricted)
            .await
            .expect("restrictive policy applies");
        let old_invocation = in_flight_snapshot
            .authorize(EgressRequest::new(
                Url::parse("https://events.example.test/old").expect("url"),
                "GET",
            ))
            .await;
        let new_invocation = swappable
            .snapshot()
            .authorize(EgressRequest::new(
                Url::parse("https://events.example.test/new").expect("url"),
                "GET",
            ))
            .await;

        // Assert
        assert_eq!(change, EgressPolicyChange::Restricted);
        assert!(old_invocation.is_ok());
        assert!(matches!(
            new_invocation,
            Err(EgressError::OriginNotAllowed(_))
        ));
    }

    #[tokio::test]
    async fn egress_policy_expansion_requires_successful_origin_and_dns_validation() {
        // Arrange
        let current = EgressPolicy {
            allowed_origins: BTreeSet::from([OriginRule::new("https", "api.example.test", None)]),
            ..Default::default()
        };
        let swappable = SwappableEgressAuthorizer::new(
            current.clone(),
            Resolver(vec!["127.0.0.1".parse().expect("loopback address")]),
        );
        let expanded = EgressPolicy {
            allowed_origins: BTreeSet::from([
                OriginRule::new("https", "api.example.test", None),
                OriginRule::new("https", "new.example.test", None),
            ]),
            ..current.clone()
        };

        // Act
        let result = swappable.apply_policy(expanded).await;
        let allow_all_result = swappable.apply_policy(EgressPolicy::default()).await;
        let policy_after_rejection = swappable.policy();

        // Assert
        assert!(matches!(
            result,
            Err(EgressPolicyApplyError::Egress(
                EgressError::PrivateAddress { .. }
            ))
        ));
        assert!(matches!(
            allow_all_result,
            Err(EgressPolicyApplyError::ExpansionUnvalidated)
        ));
        assert_eq!(
            policy_after_rejection.allowed_origins,
            current.allowed_origins
        );
    }
}

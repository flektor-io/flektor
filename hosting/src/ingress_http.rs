use axum::http::header::HeaderName as HttpHeaderHeaderName;
use flektor_contracts::ports::EventEnvelope as PortsEventEnvelope;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::io::Result as IoResult;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, TcpListener as StdTcpListener};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::time::sleep as TimeSleep;

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::extract::connect_info::Connected;
use axum::extract::{ConnectInfo, State};
use axum::http::header::{
    AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, RETRY_AFTER,
};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::serve::{IncomingStream, Listener};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{NodeContext, Principal, ProductScope};
use flektor_contracts::domain::error::{CoreError, ErrorCode, ErrorPhase, StructuredError};
use flektor_contracts::domain::utils::{Component, JsonMap};
use flektor_contracts::domain::workflow::SourceBinding;
use flektor_contracts::host::{
    HostReadinessHandle, ListenerConnectionBudget, ListenerConnectionPermit, ListenerKind,
};
use flektor_contracts::ports::{
    EventEnvelope, IngestReceipt, IngressEnvelope, IngressError, ResourceLifecycle,
    RuntimeEventSource, SourceBindingRegistryPort,
};
use flektor_plugin_sdk::{ConstantTimeToken, SecretHandleResolver};
use hmac::{Hmac, KeyInit, Mac};
use metrics::{counter, histogram};
use serde::Serialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::{Instant as TokioInstant, timeout_at};
use tokio_util::sync::CancellationToken;
use zeroize::{Zeroize, Zeroizing};

const DEFAULT_MAX_BODY_BYTES: usize = 1024 * 1024;
const MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
const MAX_GITHUB_BODY_BYTES: usize = 25 * 1024 * 1024;
const DEFAULT_DEADLINE: Duration = Duration::from_secs(10);
const MAX_DEADLINE: Duration = Duration::from_secs(60);
const DEFAULT_REQUESTS_PER_SECOND: u32 = 100;
const RATE_WINDOW: Duration = Duration::from_secs(1);
const MAX_CONCURRENCY: usize = 4096;
const MAX_INGRESS_CONNECTIONS: usize = 1024;
const MAX_ALLOWED_INGRESS_CONNECTIONS: usize = 65_536;
const MAX_ROUTES: usize = 256;
const MAX_ALLOWED_REMOTE_IPS: usize = 256;
const MAX_SECRET_HANDLE_BYTES: usize = 256;
const MAX_ADDITIONAL_ATTRIBUTES: usize = 32;
const MAX_ATTRIBUTE_BYTES: usize = 8192;

/// Listener and route limits for the HTTP ingress adapter.
#[derive(Clone)]
pub struct HttpIngressConfig {
    /// Socket address where the listener accepts HTTP connections.
    pub listener: SocketAddr,
    /// Event routes served by the listener.
    pub routes: Vec<HttpIngressRoute>,
    /// Maximum number of requests processed concurrently across all routes.
    pub global_concurrency: usize,
    /// Maximum number of client connections accepted at once.
    pub max_connections: usize,
}

impl HttpIngressConfig {
    /// Creates a loopback configuration with the default concurrency limits.
    #[must_use]
    pub fn loopback(listener: SocketAddr, routes: Vec<HttpIngressRoute>) -> Self {
        Self {
            listener,
            routes,
            global_concurrency: 256,
            max_connections: MAX_INGRESS_CONNECTIONS,
        }
    }
}

/// Connects one HTTP path to a workflow event source and its admission policy.
#[derive(Clone)]
pub struct HttpIngressRoute {
    /// Path registered on the listener for this route.
    pub path: String,
    /// Product scope used to authorize the route's event source.
    pub scope: ProductScope,
    /// Identifier of the source binding that receives accepted events.
    pub binding_id: String,
    /// Principal attributed to events accepted through this route.
    pub principal: Principal,
    /// Request size, rate, concurrency, and deadline limits for the route.
    pub limits: IngressLimits,
    /// Optional client addresses allowed to access the route.
    pub allowed_remote_ips: Vec<IpAddr>,
    /// Optional bearer credentials required by non-loopback listeners.
    pub bearer: Option<BearerProfile>,
}

/// Resource limits applied to requests handled by one ingress route.
#[derive(Clone)]
pub struct IngressLimits {
    /// Maximum accepted request body size in bytes.
    pub max_body_bytes: usize,
    /// Maximum time allowed to process a request.
    pub request_deadline: Duration,
    /// Maximum request rate admitted per second.
    pub requests_per_second: u32,
    /// Maximum number of concurrent requests admitted for the route.
    pub max_concurrency: usize,
}

impl Default for IngressLimits {
    fn default() -> Self {
        Self {
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            request_deadline: DEFAULT_DEADLINE,
            requests_per_second: DEFAULT_REQUESTS_PER_SECOND,
            max_concurrency: 32,
        }
    }
}

/// Current and optional next bearer secret windows used during credential rotation.
#[derive(Clone)]
pub struct BearerProfile {
    /// Secret window accepted as the active credential.
    pub current: SecretWindow,
    /// Overlapping secret window accepted during credential rotation.
    pub next: Option<SecretWindow>,
}

/// Secret handle and validity interval for one bearer credential.
#[derive(Clone)]
pub struct SecretWindow {
    /// Handle resolved by the configured secret provider; this is not the secret value.
    pub secret_handle: String,
    /// Start of the interval in which the credential is accepted.
    pub not_before: DateTime<Utc>,
    /// End of the interval in which the credential is accepted.
    pub not_after: DateTime<Utc>,
}

#[derive(Clone)]
/// Associates an explicit ingress profile with one path from `HttpIngressConfig`.
pub struct HttpIngressProfileRoute {
    /// HTTP path whose payload profile is selected.
    pub path: String,
    /// Payload and authentication profile applied to the path.
    pub profile: IngressProfile,
}

#[derive(Clone)]
/// Selects CloudEvents or authenticated GitHub delivery handling for one route.
pub enum IngressProfile {
    /// Accepts CloudEvents-compatible webhook payloads.
    CloudEvents,
    /// Verifies and admits GitHub webhook deliveries using this profile.
    GitHub(GitHubProfile),
}

#[derive(Clone)]
/// Configures GitHub webhook verification, event admission, and delivery identity.
pub struct GitHubProfile {
    /// Secret windows used to verify webhook signatures.
    pub secrets: BearerProfile,
    /// Logical source name attached to accepted events.
    pub source: String,
    /// Optional allowlisted installation identity extraction policy.
    pub installation: Option<GitHubInstallation>,
    /// Event names and payload requirements accepted by this route.
    pub events: BTreeMap<String, GitHubEvent>,
}

/// Declares the payload shape and replay identity for one GitHub event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubEvent {
    /// JSON Pointers that must be present in the event payload.
    pub required: BTreeSet<String>,
    /// Delivery identity strategy used for deduplication and replay protection.
    pub identity: GitHubIdentity,
}

impl GitHubEvent {
    /// Creates an event that requires every listed JSON Pointer and uses payload identity.
    pub fn required<I, P>(pointers: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<String>,
    {
        Self {
            required: pointers.into_iter().map(Into::into).collect(),
            identity: GitHubIdentity::PayloadDigest,
        }
    }

    /// Selects the delivery identity used for this event.
    #[must_use]
    pub fn identity(mut self, identity: GitHubIdentity) -> Self {
        self.identity = identity;
        self
    }
}

/// Selects how repeated GitHub event bodies are identified for replay protection.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum GitHubIdentity {
    /// Deduplicates the exact signed request body during the receipt retention window.
    #[default]
    PayloadDigest,
    /// Uses GitHub's delivery GUID, allowing identical event bodies under different GUIDs.
    DeliveryGuid,
}

#[derive(Clone)]
/// Restricts installation identity extraction to one configured JSON Pointer and allowlist.
pub struct GitHubInstallation {
    /// JSON Pointer that selects the installation identifier from the payload.
    pub json_pointer: String,
    /// Installation identifiers accepted by the route.
    pub allowed_ids: BTreeSet<String>,
}

/// Configuration failures that prevent the HTTP ingress adapter from starting.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AdapterConfigError {
    /// The listener, route, or limit configuration is invalid.
    #[error("HTTP ingress configuration is invalid")]
    Invalid,
    /// A non-loopback listener has no authentication profile.
    #[error("HTTP ingress requires an authentication profile on non-loopback listeners")]
    AuthenticationRequired,
    /// A configured secret handle could not be resolved.
    #[error("HTTP ingress secret profile could not be resolved")]
    SecretUnavailable,
    /// The listener could not be bound or inspected.
    #[error("HTTP ingress listener could not be started")]
    ListenerUnavailable,
}

/// Failures encountered while stopping the HTTP ingress listener.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IngressShutdownError {
    /// The listener task failed while serving or draining requests.
    #[error("HTTP ingress listener failed")]
    ListenerFailed,
    /// The listener did not drain within the configured grace period.
    #[error("HTTP ingress drain grace expired")]
    DrainExpired,
}

struct CompiledSecret {
    token: ConstantTimeToken,
    token_digest: [u8; 32],
    not_before: DateTime<Utc>,
    not_after: DateTime<Utc>,
}

struct CompiledBearer {
    current: CompiledSecret,
    next: Option<CompiledSecret>,
}

impl CompiledBearer {
    fn compile(
        profile: BearerProfile,
        resolver: &dyn SecretHandleResolver,
        now: DateTime<Utc>,
    ) -> Result<Self, AdapterConfigError> {
        let current = Self::resolve_secret(&profile.current, resolver)?;
        if now < current.not_before || now >= current.not_after {
            return Err(AdapterConfigError::Invalid);
        }
        let next = profile
            .next
            .map(|window| Self::resolve_secret(&window, resolver))
            .transpose()?;
        if let Some(next) = &next
            && (next.not_after <= now || bool::from(current.token_digest.ct_eq(&next.token_digest)))
        {
            return Err(AdapterConfigError::Invalid);
        }
        Ok(Self { current, next })
    }

    fn resolve_secret(
        window: &SecretWindow,
        resolver: &dyn SecretHandleResolver,
    ) -> Result<CompiledSecret, AdapterConfigError> {
        if window.secret_handle.trim().is_empty()
            || window.secret_handle.len() > MAX_SECRET_HANDLE_BYTES
            || window.secret_handle.chars().any(char::is_control)
            || window.not_after <= window.not_before
        {
            return Err(AdapterConfigError::Invalid);
        }
        let mut value = resolver
            .resolve(&window.secret_handle)
            .map_err(|_| AdapterConfigError::SecretUnavailable)?;
        if !(32..=512).contains(&value.len()) || !value.is_ascii() {
            value.zeroize();
            return Err(AdapterConfigError::Invalid);
        }
        let token = match String::from_utf8(value) {
            Ok(token) => token,
            Err(error) => {
                let mut bytes = error.into_bytes();
                bytes.zeroize();
                return Err(AdapterConfigError::Invalid);
            }
        };
        let token_digest = Sha256::digest(token.as_bytes()).into();
        Ok(CompiledSecret {
            token: ConstantTimeToken::new(token),
            token_digest,
            not_before: window.not_before,
            not_after: window.not_after,
        })
    }

    fn permits(&self, headers: &HeaderMap, now: DateTime<Utc>) -> bool {
        let mut authorization = headers.get_all(AUTHORIZATION).iter();
        let Some(header) = authorization.next() else {
            return false;
        };
        if authorization.next().is_some() {
            return false;
        }
        let Ok(header) = header.to_str() else {
            return false;
        };
        let Some(presented) = header.strip_prefix("Bearer ") else {
            return false;
        };
        if presented.is_empty() {
            return false;
        }
        let current_match = self.current.token.matches(presented);
        let next_match = self
            .next
            .as_ref()
            .is_some_and(|next| next.token.matches(presented));
        let current_active = now >= self.current.not_before && now < self.current.not_after;
        let next_active = self
            .next
            .as_ref()
            .is_some_and(|next| now >= next.not_before && now < next.not_after);
        (current_match & current_active) | (next_match & next_active)
    }
}

struct CompiledHmacSecret {
    key: Zeroizing<Vec<u8>>,
    key_digest: [u8; 32],
    not_before: DateTime<Utc>,
    not_after: DateTime<Utc>,
}

struct CompiledInstallation {
    json_pointer: String,
    allowed_ids: BTreeSet<String>,
}

struct CompiledGitHubProfile {
    current: CompiledHmacSecret,
    next: Option<CompiledHmacSecret>,
    events: BTreeMap<String, CompiledGitHubEvent>,
    source: String,
    installation: Option<CompiledInstallation>,
}

struct CompiledGitHubEvent {
    required: BTreeSet<String>,
    identity: GitHubIdentity,
}

enum CompiledIngressProfile {
    CloudEvents,
    GitHub(Box<CompiledGitHubProfile>),
}

#[derive(Clone, Copy)]
enum GitHubSignatureFailure {
    Missing,
    Malformed,
    Mismatch,
    OutsideWindow,
}

impl GitHubSignatureFailure {
    const fn metric_label(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Malformed => "malformed",
            Self::Mismatch => "mismatch",
            Self::OutsideWindow => "outside_window",
        }
    }
}

enum GitHubRequestError {
    Signature(GitHubSignatureFailure),
    MissingDelivery,
    InvalidDelivery,
    MissingEvent,
    DeniedEvent,
    InvalidPayload,
    EventPayloadMismatch,
    InstallationDenied,
    UnsupportedMediaType,
}

struct GitHubDelivery {
    source: String,
    source_event_id: String,
    event: EventEnvelope,
}

struct IngressDelivery<'a> {
    binding: SourceBinding,
    source_id: &'a str,
    source_event_id: &'a str,
    event: EventEnvelope,
}

impl CompiledGitHubProfile {
    fn compile(
        profile: GitHubProfile,
        resolver: &dyn SecretHandleResolver,
        now: DateTime<Utc>,
    ) -> Result<Self, AdapterConfigError> {
        if profile.source.is_empty()
            || profile.source.len() > 128
            || !CloudEventUri::is_reference(&profile.source)
            || profile.events.is_empty()
            || profile.events.len() > 256
        {
            return Err(AdapterConfigError::Invalid);
        }
        let events = profile
            .events
            .into_iter()
            .map(|(name, event)| {
                if name.is_empty()
                    || name.len() > 128
                    || !name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
                    || !(1..=16).contains(&event.required.len())
                    || event
                        .required
                        .iter()
                        .any(|pointer| !Self::valid_pointer(pointer))
                {
                    return Err(AdapterConfigError::Invalid);
                }
                Ok((
                    name,
                    CompiledGitHubEvent {
                        required: event.required,
                        identity: event.identity,
                    },
                ))
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        let current = Self::resolve_secret(&profile.secrets.current, resolver)?;
        if now < current.not_before || now >= current.not_after {
            return Err(AdapterConfigError::Invalid);
        }
        let next = profile
            .secrets
            .next
            .as_ref()
            .map(|window| Self::resolve_secret(window, resolver))
            .transpose()?;
        if let Some(next) = &next {
            let overlap_start = next.not_before.max(current.not_before);
            let overlap_end = next.not_after.min(current.not_after);
            if next.not_after <= now
                || next.not_before >= current.not_after
                || overlap_end - overlap_start > chrono::Duration::hours(24)
                || bool::from(current.key_digest.ct_eq(&next.key_digest))
            {
                return Err(AdapterConfigError::Invalid);
            }
        }
        let installation = profile
            .installation
            .map(Self::compile_installation)
            .transpose()?;
        Ok(Self {
            current,
            next,
            events,
            source: profile.source,
            installation,
        })
    }

    fn valid_pointer(pointer: &str) -> bool {
        let pointer_bytes = pointer.as_bytes();
        !pointer_bytes.is_empty()
            && pointer_bytes.len() <= 256
            && pointer_bytes[0] == b'/'
            && pointer_bytes.iter().enumerate().all(|(index, byte)| {
                *byte != b'~'
                    || pointer_bytes
                        .get(index + 1)
                        .is_some_and(|next| matches!(next, b'0' | b'1'))
            })
    }

    fn resolve_secret(
        window: &SecretWindow,
        resolver: &dyn SecretHandleResolver,
    ) -> Result<CompiledHmacSecret, AdapterConfigError> {
        if window.secret_handle.trim().is_empty()
            || window.secret_handle.len() > MAX_SECRET_HANDLE_BYTES
            || window.secret_handle.chars().any(char::is_control)
            || window.not_after <= window.not_before
        {
            return Err(AdapterConfigError::Invalid);
        }
        let mut key = resolver
            .resolve(&window.secret_handle)
            .map_err(|_| AdapterConfigError::SecretUnavailable)?;
        if !(32..=512).contains(&key.len()) || !key.is_ascii() {
            key.zeroize();
            return Err(AdapterConfigError::Invalid);
        }
        let key_digest = Sha256::digest(&key).into();
        Ok(CompiledHmacSecret {
            key: Zeroizing::new(key),
            key_digest,
            not_before: window.not_before,
            not_after: window.not_after,
        })
    }

    fn compile_installation(
        installation: GitHubInstallation,
    ) -> Result<CompiledInstallation, AdapterConfigError> {
        let pointer_bytes = installation.json_pointer.as_bytes();
        let valid_pointer = installation.json_pointer.starts_with('/')
            && pointer_bytes.len() <= 256
            && pointer_bytes.iter().enumerate().all(|(index, byte)| {
                *byte != b'~'
                    || pointer_bytes
                        .get(index + 1)
                        .is_some_and(|next| matches!(next, b'0' | b'1'))
            });
        if !valid_pointer
            || installation.allowed_ids.is_empty()
            || installation.allowed_ids.len() > 256
            || installation.allowed_ids.iter().any(|id| {
                id.is_empty() || id.len() > 20 || !id.bytes().all(|byte| byte.is_ascii_digit())
            })
        {
            return Err(AdapterConfigError::Invalid);
        }
        Ok(CompiledInstallation {
            json_pointer: installation.json_pointer,
            allowed_ids: installation.allowed_ids,
        })
    }

    fn verify_signature(
        &self,
        headers: &HeaderMap,
        body: &[u8],
        now: DateTime<Utc>,
    ) -> Result<(), GitHubSignatureFailure> {
        let header = Self::single_header(headers, "x-hub-signature-256");
        let mut supplied = [0; 32];
        let valid_format =
            header.is_some_and(|header| Self::decode_signature(header, &mut supplied));
        let current_digest = self.current.sign(body);
        let next_digest = self.next.as_ref().unwrap_or(&self.current).sign(body);
        let current_matches = bool::from(current_digest.ct_eq(&supplied));
        let next_matches = bool::from(next_digest.ct_eq(&supplied));
        let current_active = now >= self.current.not_before && now < self.current.not_after;
        let next_active = self
            .next
            .as_ref()
            .is_some_and(|next| now >= next.not_before && now < next.not_after);
        let accepted =
            valid_format & ((current_matches & current_active) | (next_matches & next_active));
        if accepted {
            return Ok(());
        }
        let failure = match header {
            None => GitHubSignatureFailure::Missing,
            Some(_) if !valid_format => GitHubSignatureFailure::Malformed,
            Some(_) if current_matches || next_matches => GitHubSignatureFailure::OutsideWindow,
            Some(_) => GitHubSignatureFailure::Mismatch,
        };
        Err(failure)
    }

    fn decode_signature(header: &str, output: &mut [u8; 32]) -> bool {
        let Some(hex) = header.strip_prefix("sha256=") else {
            return false;
        };
        if hex.len() != 64 {
            return false;
        }
        hex::decode_to_slice(hex, output).is_ok()
    }

    fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
        let mut values = headers.get_all(name).iter();
        let value = values.next()?;
        if values.next().is_some() {
            return None;
        }
        value.to_str().ok()
    }

    fn verify_delivery(
        &self,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<GitHubDelivery, GitHubRequestError> {
        let delivery_guid = Self::single_header(headers, "x-github-delivery")
            .ok_or(GitHubRequestError::MissingDelivery)?;
        if !Self::is_guid(delivery_guid) {
            return Err(GitHubRequestError::InvalidDelivery);
        }
        let event_type = Self::single_header(headers, "x-github-event")
            .ok_or(GitHubRequestError::MissingEvent)?;
        let event_profile = self
            .events
            .get(event_type)
            .ok_or(GitHubRequestError::DeniedEvent)?;
        let content_type = Self::single_header(headers, "content-type")
            .ok_or(GitHubRequestError::UnsupportedMediaType)?;
        let is_application_json = CloudEventMediaType::parse(content_type)
            .is_ok_and(|media_type| media_type.essence.eq_ignore_ascii_case("application/json"));
        if !is_application_json {
            return Err(GitHubRequestError::UnsupportedMediaType);
        }
        if headers.get_all(CONTENT_ENCODING).iter().any(|value| {
            value
                .to_str()
                .map_or(true, |encoding| !encoding.eq_ignore_ascii_case("identity"))
        }) {
            return Err(GitHubRequestError::UnsupportedMediaType);
        }
        let payload = serde_json::from_slice::<Value>(body)
            .map_err(|_| GitHubRequestError::InvalidPayload)?;
        let installation_id = self
            .installation
            .as_ref()
            .map(|installation| {
                let id = payload
                    .pointer(&installation.json_pointer)
                    .and_then(|value| {
                        value
                            .as_u64()
                            .map(|id| id.to_string())
                            .or_else(|| value.as_str().map(str::to_owned))
                    })
                    .ok_or(GitHubRequestError::InstallationDenied)?;
                if !installation.allowed_ids.contains(&id) {
                    return Err(GitHubRequestError::InstallationDenied);
                }
                Ok(id)
            })
            .transpose()?;
        if event_profile
            .required
            .iter()
            .any(|pointer| payload.pointer(pointer).is_none_or(Value::is_null))
        {
            return Err(GitHubRequestError::EventPayloadMismatch);
        }
        let Value::Object(payload_map) = payload else {
            return Err(GitHubRequestError::InvalidPayload);
        };
        let source = if let Some(id) = installation_id {
            format!("{}:{id}", self.source)
        } else {
            self.source.clone()
        };
        let source_event_id = match event_profile.identity {
            GitHubIdentity::PayloadDigest => hex::encode(Sha256::digest(body)),
            GitHubIdentity::DeliveryGuid => delivery_guid.to_owned(),
        };
        let event = EventEnvelope::new(event_type, payload_map);
        Ok(GitHubDelivery {
            source,
            source_event_id,
            event,
        })
    }

    fn is_guid(value: &str) -> bool {
        let bytes = value.as_bytes();
        bytes.len() == 36
            && bytes.iter().enumerate().all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => *byte == b'-',
                _ => byte.is_ascii_hexdigit(),
            })
    }
}

impl CompiledHmacSecret {
    fn sign(&self, body: &[u8]) -> [u8; 32] {
        let mut mac = match Hmac::<Sha256>::new_from_slice(&self.key) {
            Ok(mac) => mac,
            Err(_) => return [0; 32],
        };
        mac.update(body);
        mac.finalize().into_bytes().into()
    }
}

struct RouteState {
    config: HttpIngressRoute,
    auth: Option<CompiledBearer>,
    profile: CompiledIngressProfile,
    secret_digests: Vec<[u8; 32]>,
    rate: Mutex<RateWindow>,
    concurrency: Arc<Semaphore>,
}

impl RouteState {
    fn compile(
        config: HttpIngressRoute,
        profile: IngressProfile,
        resolver: &dyn SecretHandleResolver,
    ) -> Result<Self, AdapterConfigError> {
        let compiled_profile = match profile {
            IngressProfile::CloudEvents => {
                config.validate(MAX_BODY_BYTES)?;
                CompiledIngressProfile::CloudEvents
            }
            IngressProfile::GitHub(profile) => {
                if config.bearer.is_some() {
                    return Err(AdapterConfigError::Invalid);
                }
                config.validate(MAX_GITHUB_BODY_BYTES)?;
                CompiledIngressProfile::GitHub(Box::new(CompiledGitHubProfile::compile(
                    profile,
                    resolver,
                    Utc::now(),
                )?))
            }
        };
        let auth = config
            .bearer
            .clone()
            .map(|profile| CompiledBearer::compile(profile, resolver, Utc::now()))
            .transpose()?;
        let mut secret_digests = Vec::with_capacity(2);
        if let Some(auth) = &auth {
            secret_digests.push(auth.current.token_digest);
            if let Some(next) = &auth.next {
                secret_digests.push(next.token_digest);
            }
        }
        if let CompiledIngressProfile::GitHub(profile) = &compiled_profile {
            secret_digests.push(profile.current.key_digest);
            if let Some(next) = &profile.next {
                secret_digests.push(next.key_digest);
            }
        }
        Ok(Self {
            concurrency: Arc::new(Semaphore::new(config.limits.max_concurrency)),
            config,
            auth,
            profile: compiled_profile,
            secret_digests,
            rate: Mutex::new(RateWindow::new(Instant::now())),
        })
    }

    fn permits_peer(&self, peer: IpAddr) -> bool {
        peer.is_loopback() || self.config.allowed_remote_ips.contains(&peer)
    }

    fn permits_auth(&self, headers: &HeaderMap) -> bool {
        self.auth
            .as_ref()
            .is_none_or(|auth| auth.permits(headers, Utc::now()))
    }

    fn max_body_bytes(&self) -> usize {
        self.config.limits.max_body_bytes
    }

    fn shares_secret_with(&self, other: &Self) -> bool {
        self.secret_digests.iter().any(|digest| {
            other
                .secret_digests
                .iter()
                .any(|other| bool::from(digest.ct_eq(other)))
        })
    }

    fn try_admit_rate(&self) -> bool {
        self.rate.lock().is_ok_and(|mut rate| {
            rate.try_admit(Instant::now(), self.config.limits.requests_per_second)
        })
    }

    fn context(&self, deadline: DateTime<Utc>) -> NodeContext {
        let mut context = NodeContext::new();
        context.execution.scope = self.config.scope.clone();
        context
            .execution
            .namespace
            .clone_from(&self.config.scope.project_id);
        context
            .execution
            .environment
            .clone_from(&self.config.scope.environment);
        context.execution.principal = self.config.principal.clone();
        context.execution.deadline_at = Some(deadline);
        context
    }
}

impl HttpIngressRoute {
    fn validate(&self, maximum_body_bytes: usize) -> Result<(), AdapterConfigError> {
        self.scope
            .validate()
            .map_err(|_| AdapterConfigError::Invalid)?;
        Component::validate(&self.binding_id, "binding_id")
            .map_err(|_| AdapterConfigError::Invalid)?;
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
            return Err(AdapterConfigError::Invalid);
        }
        let limits = &self.limits;
        if limits.max_body_bytes == 0
            || limits.max_body_bytes > maximum_body_bytes
            || limits.request_deadline < Duration::from_millis(1)
            || limits.request_deadline > MAX_DEADLINE
            || limits.requests_per_second == 0
            || limits.requests_per_second > 100_000
            || limits.max_concurrency == 0
            || limits.max_concurrency > MAX_CONCURRENCY
        {
            return Err(AdapterConfigError::Invalid);
        }
        let mut allowed = BTreeSet::new();
        if self.allowed_remote_ips.len() > MAX_ALLOWED_REMOTE_IPS
            || self
                .allowed_remote_ips
                .iter()
                .any(|ip| !allowed.insert(*ip))
        {
            return Err(AdapterConfigError::Invalid);
        }
        Ok(())
    }
}

struct RateWindow {
    started_at: Instant,
    admitted: u32,
}

impl RateWindow {
    fn new(started_at: Instant) -> Self {
        Self {
            started_at,
            admitted: 0,
        }
    }

    fn try_admit(&mut self, now: Instant, maximum: u32) -> bool {
        if now.saturating_duration_since(self.started_at) >= RATE_WINDOW {
            self.started_at = now;
            self.admitted = 0;
        }
        if self.admitted >= maximum {
            return false;
        }
        self.admitted += 1;
        true
    }
}

struct HttpIngressState {
    routes: BTreeMap<String, Arc<RouteState>>,
    source: Arc<dyn RuntimeEventSource>,
    bindings: Arc<dyn SourceBindingRegistryPort>,
    global_concurrency: Arc<Semaphore>,
    stop_accepting: CancellationToken,
    force_cancel: CancellationToken,
}

impl HttpIngressState {
    async fn handle(
        State(state): State<Arc<Self>>,
        ConnectInfo(peer): ConnectInfo<IngressPeer>,
        request: Request<Body>,
    ) -> Response {
        let started = Instant::now();
        let Some(route) = state.routes.get(request.uri().path()) else {
            return Self::rejection(StatusCode::NOT_FOUND, "ENDPOINT_NOT_FOUND", false, started);
        };
        if !route.permits_peer(peer.0.ip()) {
            return Self::rejection(
                StatusCode::FORBIDDEN,
                "NETWORK_POLICY_DENIED",
                false,
                started,
            );
        }
        if route.auth.is_some() && !route.permits_auth(request.headers()) {
            return Self::rejection(
                StatusCode::UNAUTHORIZED,
                "AUTHENTICATION_FAILED",
                false,
                started,
            );
        }
        if request.method() != Method::POST {
            return Self::rejection(
                StatusCode::METHOD_NOT_ALLOWED,
                "METHOD_NOT_ALLOWED",
                false,
                started,
            );
        }
        if state.stop_accepting.is_cancelled() {
            return Self::rejection(
                StatusCode::SERVICE_UNAVAILABLE,
                "SOURCE_UNAVAILABLE",
                true,
                started,
            );
        }
        let max_body_bytes = route.max_body_bytes();
        if Self::content_length(request.headers(), max_body_bytes).is_err() {
            return Self::rejection(
                StatusCode::PAYLOAD_TOO_LARGE,
                "PAYLOAD_TOO_LARGE",
                false,
                started,
            );
        }
        if !route.try_admit_rate() {
            return Self::rejection(StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED", true, started);
        }
        let Ok(_global_permit) = Arc::clone(&state.global_concurrency).try_acquire_owned() else {
            return Self::rejection(StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED", true, started);
        };
        let Ok(_route_permit) = Arc::clone(&route.concurrency).try_acquire_owned() else {
            return Self::rejection(StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED", true, started);
        };
        let deadline = TokioInstant::now() + route.config.limits.request_deadline;
        let deadline_at = Utc::now()
            + chrono::Duration::from_std(route.config.limits.request_deadline)
                .unwrap_or_else(|_| chrono::Duration::seconds(10));
        let context = route.context(deadline_at);
        let binding_before_body = if matches!(&route.profile, CompiledIngressProfile::CloudEvents) {
            match Self::active_binding(&state, route, &context, deadline, started).await {
                Ok(Some(binding)) => Some(binding),
                Ok(None) => {
                    return Self::rejection(
                        StatusCode::NOT_FOUND,
                        "SOURCE_NOT_FOUND",
                        false,
                        started,
                    );
                }
                Err(response) => return *response,
            }
        } else {
            None
        };
        let (parts, body) = request.into_parts();
        let body = tokio::select! {
            _ = state.stop_accepting.cancelled() => {
                return Self::rejection(StatusCode::SERVICE_UNAVAILABLE, "SOURCE_UNAVAILABLE", true, started);
            }
            _ = state.force_cancel.cancelled() => {
                return Self::rejection(StatusCode::SERVICE_UNAVAILABLE, "SOURCE_UNAVAILABLE", true, started);
            }
            result = timeout_at(deadline, to_bytes(body, max_body_bytes)) => {
                match result {
                    Err(_) => return Self::rejection(StatusCode::GATEWAY_TIMEOUT, "DEADLINE_EXCEEDED", true, started),
                    Ok(Err(_)) => return Self::rejection(StatusCode::PAYLOAD_TOO_LARGE, "PAYLOAD_TOO_LARGE", false, started),
                    Ok(Ok(body)) => body,
                }
            }
        };
        let (source_id, source_event_id, event) = match &route.profile {
            CompiledIngressProfile::CloudEvents => {
                let event = match CloudEvent::parse(&parts.headers, body.as_ref()) {
                    Ok(event) => event,
                    Err(CloudEventError::UnsupportedMediaType) => {
                        return Self::rejection(
                            StatusCode::UNSUPPORTED_MEDIA_TYPE,
                            "UNSUPPORTED_MEDIA_TYPE",
                            false,
                            started,
                        );
                    }
                    Err(_) => {
                        return Self::rejection(
                            StatusCode::BAD_REQUEST,
                            "INVALID_CLOUD_EVENT",
                            false,
                            started,
                        );
                    }
                };
                let source_id = event.source.clone();
                let source_event_id = event.id.clone();
                (
                    source_id,
                    source_event_id,
                    event.into_envelope(String::new()),
                )
            }
            CompiledIngressProfile::GitHub(profile) => {
                if let Err(failure) =
                    profile.verify_signature(&parts.headers, body.as_ref(), Utc::now())
                {
                    return Self::github_rejection(
                        &GitHubRequestError::Signature(failure),
                        started,
                    );
                }
                let delivery = match profile.verify_delivery(&parts.headers, body.as_ref()) {
                    Ok(delivery) => delivery,
                    Err(error) => return Self::github_rejection(&error, started),
                };
                let binding =
                    match Self::active_binding(&state, route, &context, deadline, started).await {
                        Ok(Some(binding)) => binding,
                        Ok(None) => {
                            return Self::rejection(
                                StatusCode::NOT_FOUND,
                                "SOURCE_NOT_FOUND",
                                false,
                                started,
                            );
                        }
                        Err(response) => return *response,
                    };
                return Self::ingest_event(
                    &state,
                    route,
                    &context,
                    deadline,
                    IngressDelivery {
                        binding,
                        source_id: &delivery.source,
                        source_event_id: &delivery.source_event_id,
                        event: delivery.event,
                    },
                    started,
                )
                .await;
            }
        };
        let binding = match binding_before_body {
            Some(binding) => binding,
            None => match Self::active_binding(&state, route, &context, deadline, started).await {
                Ok(Some(binding)) => binding,
                Ok(None) => {
                    return Self::rejection(
                        StatusCode::NOT_FOUND,
                        "SOURCE_NOT_FOUND",
                        false,
                        started,
                    );
                }
                Err(response) => return *response,
            },
        };
        Self::ingest_event(
            &state,
            route,
            &context,
            deadline,
            IngressDelivery {
                binding,
                source_id: &source_id,
                source_event_id: &source_event_id,
                event,
            },
            started,
        )
        .await
    }

    async fn ingest_event(
        state: &Self,
        route: &RouteState,
        context: &NodeContext,
        deadline: TokioInstant,
        delivery: IngressDelivery<'_>,
        started: Instant,
    ) -> Response {
        let IngressDelivery {
            binding,
            source_id,
            source_event_id,
            mut event,
        } = delivery;
        let delivery_id = Self::delivery_id(
            &route.config.scope,
            &route.config.binding_id,
            source_id,
            source_event_id,
        );
        event.event_id.clone_from(&delivery_id);
        let envelope =
            match IngressEnvelope::new(source_id, route.config.binding_id.clone(), 0, event)
                .and_then(|envelope| envelope.with_delivery_id(delivery_id))
            {
                Ok(envelope) => envelope,
                Err(_) => {
                    return Self::rejection(
                        StatusCode::BAD_REQUEST,
                        "INVALID_INGRESS_EVENT",
                        false,
                        started,
                    );
                }
            };
        if state.stop_accepting.is_cancelled() {
            return Self::rejection(
                StatusCode::SERVICE_UNAVAILABLE,
                "SOURCE_UNAVAILABLE",
                true,
                started,
            );
        }
        let result = tokio::select! {
            _ = state.force_cancel.cancelled() => {
                return Self::rejection(StatusCode::SERVICE_UNAVAILABLE, "SOURCE_UNAVAILABLE", true, started);
            }
            result = timeout_at(deadline, state.source.ingest(context, binding.reference(), envelope)) => result,
        };
        match result {
            Err(_) => Self::rejection(
                StatusCode::GATEWAY_TIMEOUT,
                "DEADLINE_EXCEEDED",
                true,
                started,
            ),
            Ok(Err(error)) => Self::ingress_error(error, started),
            Ok(Ok(receipt)) => Self::receipt(receipt, started),
        }
    }

    fn github_rejection(error: &GitHubRequestError, started: Instant) -> Response {
        let (status, code) = match error {
            GitHubRequestError::Signature(failure) => {
                counter!("flektor_http_ingress_github_signature_rejections_total", "reason" => failure.metric_label()).increment(1);
                (StatusCode::UNAUTHORIZED, "AUTHENTICATION_FAILED")
            }
            GitHubRequestError::MissingDelivery | GitHubRequestError::InvalidDelivery => {
                (StatusCode::BAD_REQUEST, "INVALID_GITHUB_DELIVERY")
            }
            GitHubRequestError::MissingEvent => (StatusCode::BAD_REQUEST, "MISSING_GITHUB_EVENT"),
            GitHubRequestError::DeniedEvent => (StatusCode::FORBIDDEN, "EVENT_NOT_ALLOWED"),
            GitHubRequestError::InvalidPayload => {
                (StatusCode::BAD_REQUEST, "INVALID_GITHUB_PAYLOAD")
            }
            GitHubRequestError::EventPayloadMismatch => {
                counter!("flektor_http_ingress_github_event_mismatch_total").increment(1);
                (StatusCode::BAD_REQUEST, "GITHUB_EVENT_PAYLOAD_MISMATCH")
            }
            GitHubRequestError::InstallationDenied => {
                (StatusCode::FORBIDDEN, "INSTALLATION_NOT_ALLOWED")
            }
            GitHubRequestError::UnsupportedMediaType => {
                (StatusCode::UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_MEDIA_TYPE")
            }
        };
        Self::rejection(status, code, false, started)
    }

    async fn active_binding(
        state: &Self,
        route: &RouteState,
        context: &NodeContext,
        deadline: TokioInstant,
        started: Instant,
    ) -> Result<Option<SourceBinding>, Box<Response>> {
        let bindings = tokio::select! {
            _ = state.stop_accepting.cancelled() => {
                return Err(Box::new(Self::rejection(StatusCode::SERVICE_UNAVAILABLE, "SOURCE_UNAVAILABLE", true, started)));
            }
            _ = state.force_cancel.cancelled() => {
                return Err(Box::new(Self::rejection(StatusCode::SERVICE_UNAVAILABLE, "SOURCE_UNAVAILABLE", true, started)));
            }
            result = timeout_at(deadline, state.bindings.active_bindings(context)) => match result {
                Err(_) => return Err(Box::new(Self::rejection(StatusCode::GATEWAY_TIMEOUT, "DEADLINE_EXCEEDED", true, started))),
                Ok(Err(_)) => return Err(Box::new(Self::rejection(StatusCode::SERVICE_UNAVAILABLE, "SOURCE_UNAVAILABLE", true, started))),
                Ok(Ok(bindings)) => bindings,
            }
        };
        Ok(bindings.into_iter().find(|binding| {
            binding.binding_id == route.config.binding_id
                && binding.scope == route.config.scope
                && binding.enabled
        }))
    }

    fn content_length(headers: &HeaderMap, maximum: usize) -> Result<(), ()> {
        let mut values = headers.get_all(CONTENT_LENGTH).iter();
        let Some(value) = values.next() else {
            return Ok(());
        };
        if values.next().is_some() {
            return Err(());
        }
        let value = value
            .to_str()
            .map_err(|_| ())?
            .parse::<usize>()
            .map_err(|_| ())?;
        if value > maximum {
            return Err(());
        }
        Ok(())
    }

    async fn fallback(State(_state): State<Arc<Self>>) -> Response {
        Self::rejection(
            StatusCode::NOT_FOUND,
            "ENDPOINT_NOT_FOUND",
            false,
            Instant::now(),
        )
    }

    fn delivery_id(scope: &ProductScope, binding_id: &str, source: &str, id: &str) -> String {
        let parts = [
            scope.organization_id.as_bytes(),
            scope.project_id.as_bytes(),
            scope.environment.as_bytes(),
            binding_id.as_bytes(),
            source.as_bytes(),
            id.as_bytes(),
        ];
        let mut digest = Sha256::new();
        for part in parts {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part);
        }
        format!("sha256:{}", hex::encode(digest.finalize()))
    }

    fn ingress_error(error: IngressError, started: Instant) -> Response {
        match error {
            IngressError::BindingNotFound | IngressError::BindingDisabled => {
                Self::rejection(StatusCode::NOT_FOUND, "SOURCE_NOT_FOUND", false, started)
            }
            IngressError::DigestConflict => Self::rejection(
                StatusCode::CONFLICT,
                "SOURCE_DIGEST_CONFLICT",
                false,
                started,
            ),
            IngressError::Invalid => Self::rejection(
                StatusCode::BAD_REQUEST,
                "INVALID_CLOUD_EVENT",
                false,
                started,
            ),
            IngressError::Unavailable | IngressError::Duplicate => Self::rejection(
                StatusCode::SERVICE_UNAVAILABLE,
                "SOURCE_UNAVAILABLE",
                true,
                started,
            ),
        }
    }

    fn receipt(receipt: IngestReceipt, started: Instant) -> Response {
        let duplicate = receipt.duplicate;
        let outcome = if duplicate { "duplicate" } else { "accepted" };
        counter!("flektor_http_ingress_deliveries_total", "outcome" => outcome).increment(1);
        histogram!("flektor_http_ingress_request_duration_seconds", "outcome" => outcome)
            .record(started.elapsed().as_secs_f64());
        let status = if duplicate {
            StatusCode::OK
        } else {
            StatusCode::ACCEPTED
        };
        (
            status,
            Json(ReceiptBody {
                contract_version: 1,
                delivery_id: receipt.delivery_id,
            }),
        )
            .into_response()
    }

    fn rejection(
        status: StatusCode,
        code: &'static str,
        retryable: bool,
        started: Instant,
    ) -> Response {
        counter!("flektor_http_ingress_rejections_total", "code" => code).increment(1);
        histogram!("flektor_http_ingress_request_duration_seconds", "outcome" => "rejected")
            .record(started.elapsed().as_secs_f64());
        let mut response = (
            status,
            Json(ErrorBody {
                contract_version: 1,
                code,
                retryable,
            }),
        )
            .into_response();
        if retryable {
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReceiptBody {
    contract_version: u32,
    delivery_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ErrorBody {
    contract_version: u32,
    code: &'static str,
    retryable: bool,
}

/// Validates and serves configured HTTP routes for workflow event ingress.
pub struct HttpIngressAdapter {
    listener: SocketAddr,
    connection_budget: ListenerConnectionBudget,
    router: Router,
    state: Arc<HttpIngressState>,
}

impl HttpIngressAdapter {
    /// Validates a legacy route configuration and creates an unbound adapter.
    pub fn new(
        config: HttpIngressConfig,
        source: Arc<dyn RuntimeEventSource>,
        bindings: Arc<dyn SourceBindingRegistryPort>,
        resolver: &dyn SecretHandleResolver,
    ) -> Result<Self, AdapterConfigError> {
        Self::new_with_profiles(config, Vec::new(), source, bindings, resolver)
    }

    /// Builds an adapter with explicit per-path profiles while preserving the legacy route shape.
    pub fn new_with_profiles(
        config: HttpIngressConfig,
        profiles: Vec<HttpIngressProfileRoute>,
        source: Arc<dyn RuntimeEventSource>,
        bindings: Arc<dyn SourceBindingRegistryPort>,
        resolver: &dyn SecretHandleResolver,
    ) -> Result<Self, AdapterConfigError> {
        if config.routes.is_empty()
            || config.routes.len() > MAX_ROUTES
            || config.global_concurrency == 0
            || config.global_concurrency > MAX_CONCURRENCY
            || config.max_connections == 0
            || config.max_connections > MAX_ALLOWED_INGRESS_CONNECTIONS
        {
            return Err(AdapterConfigError::Invalid);
        }
        let mut configured_profiles = BTreeMap::new();
        for profile in profiles {
            if configured_profiles
                .insert(profile.path, profile.profile)
                .is_some()
            {
                return Err(AdapterConfigError::Invalid);
            }
        }
        if configured_profiles
            .keys()
            .any(|path| !config.routes.iter().any(|route| &route.path == path))
        {
            return Err(AdapterConfigError::Invalid);
        }
        let mut routes = BTreeMap::new();
        for route in config.routes {
            if routes.values().any(|existing: &Arc<RouteState>| {
                existing.config.scope == route.scope
                    && existing.config.binding_id == route.binding_id
            }) {
                return Err(AdapterConfigError::Invalid);
            }
            let path = route.path.clone();
            let profile = configured_profiles
                .remove(&path)
                .unwrap_or(IngressProfile::CloudEvents);
            if !config.listener.ip().is_loopback()
                && route.bearer.is_none()
                && !matches!(&profile, IngressProfile::GitHub(_))
            {
                return Err(AdapterConfigError::AuthenticationRequired);
            }
            let route = Arc::new(RouteState::compile(route, profile, resolver)?);
            if routes
                .values()
                .any(|existing: &Arc<RouteState>| route.shares_secret_with(existing))
            {
                return Err(AdapterConfigError::Invalid);
            }
            if routes.insert(path, route).is_some() {
                return Err(AdapterConfigError::Invalid);
            }
        }
        let state = Arc::new(HttpIngressState {
            routes,
            source,
            bindings,
            global_concurrency: Arc::new(Semaphore::new(config.global_concurrency)),
            stop_accepting: CancellationToken::new(),
            force_cancel: CancellationToken::new(),
        });
        let mut router = Router::new();
        for path in state.routes.keys() {
            router = router.route(path, any(HttpIngressState::handle));
        }
        router = router.fallback(HttpIngressState::fallback);
        let connection_budget =
            ListenerConnectionBudget::new(ListenerKind::Ingress, config.max_connections);
        Ok(Self {
            listener: config.listener,
            connection_budget,
            router: router.with_state(Arc::clone(&state)),
            state,
        })
    }

    /// Returns a clone of the router for embedding in an application server.
    pub fn router(&self) -> Router {
        self.router.clone()
    }

    /// Adds this listener's live connection count to the owning Host status.
    #[must_use]
    pub fn with_host_readiness_handle(self, readiness: &HostReadinessHandle) -> Self {
        readiness.register_listener_budget(self.connection_budget.clone());
        self
    }

    /// Binds the configured listener and returns its lifecycle handle.
    pub async fn bind(self) -> Result<RunningHttpIngress, AdapterConfigError> {
        let listener = TcpListener::bind(self.listener)
            .await
            .map_err(|_| AdapterConfigError::ListenerUnavailable)?;
        self.serve(listener)
    }

    /// Serves a bound listener on the current Tokio runtime.
    fn serve(self, listener: TcpListener) -> Result<RunningHttpIngress, AdapterConfigError> {
        let local_addr = listener
            .local_addr()
            .map_err(|_| AdapterConfigError::ListenerUnavailable)?;
        let stop = self.state.stop_accepting.clone();
        let router = self.router;
        let listener = LimitedIngressListener {
            listener,
            budget: self.connection_budget,
        };
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<IngressPeer>(),
            )
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
        });
        Ok(RunningHttpIngress {
            local_addr,
            state: self.state,
            task: AsyncMutex::new(Some(task)),
        })
    }
}

struct LimitedIngressListener {
    listener: TcpListener,
    budget: ListenerConnectionBudget,
}

#[derive(Clone, Copy)]
struct IngressPeer(SocketAddr);

#[cfg(feature = "security-test-support")]
#[doc(hidden)]
pub fn attach_test_ingress_peer(request: &mut Request<Body>, address: SocketAddr) {
    request
        .extensions_mut()
        .insert(ConnectInfo(IngressPeer(address)));
}

struct LimitedIngressStream {
    stream: TcpStream,
    _permit: ListenerConnectionPermit,
}

impl Connected<IncomingStream<'_, LimitedIngressListener>> for IngressPeer {
    fn connect_info(stream: IncomingStream<'_, LimitedIngressListener>) -> Self {
        Self(*stream.remote_addr())
    }
}

impl Listener for LimitedIngressListener {
    type Io = LimitedIngressStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.listener.accept().await {
                Ok((stream, address)) => {
                    if let Some(permit) = self.budget.try_acquire() {
                        return (
                            LimitedIngressStream {
                                stream,
                                _permit: permit,
                            },
                            address,
                        );
                    }
                    drop(stream);
                }
                Err(_) => TimeSleep(Duration::from_millis(100)).await,
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

impl AsyncRead for LimitedIngressStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for LimitedIngressStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(context, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

/// Bound HTTP ingress listener and its graceful shutdown controls.
pub struct RunningHttpIngress {
    local_addr: SocketAddr,
    state: Arc<HttpIngressState>,
    task: AsyncMutex<Option<JoinHandle<IoResult<()>>>>,
}

impl RunningHttpIngress {
    /// Returns the local socket address assigned to the listener.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stops accepting requests and drains active work within `grace`.
    pub async fn shutdown(&self, grace: Duration) -> Result<(), IngressShutdownError> {
        self.state.stop_accepting.cancel();
        let deadline = TokioInstant::now() + grace;
        let mut task_slot = match timeout_at(deadline, self.task.lock()).await {
            Ok(slot) => slot,
            Err(_) => {
                self.state.force_cancel.cancel();
                return Err(IngressShutdownError::DrainExpired);
            }
        };
        let Some(task) = task_slot.as_mut() else {
            return Ok(());
        };
        let result = match timeout_at(deadline, &mut *task).await {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(_) => Err(IngressShutdownError::ListenerFailed),
            Err(_) => {
                self.state.force_cancel.cancel();
                task.abort();
                let _ = task.await;
                Err(IngressShutdownError::DrainExpired)
            }
        };
        task_slot.take();
        result
    }
}

impl Drop for RunningHttpIngress {
    fn drop(&mut self) {
        self.state.stop_accepting.cancel();
        self.state.force_cancel.cancel();
        if let Some(task) = self.task.get_mut().take() {
            task.abort();
        }
    }
}

#[async_trait]
impl ResourceLifecycle for RunningHttpIngress {
    fn name(&self) -> &str {
        "http-ingress"
    }

    fn quiesce(&self) {
        self.state.stop_accepting.cancel();
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.shutdown(deadline).await.map_err(CoreError::from)
    }
}

impl From<IngressShutdownError> for CoreError {
    fn from(error: IngressShutdownError) -> Self {
        let code = match error {
            IngressShutdownError::ListenerFailed => ErrorCode::SourceUnavailable,
            IngressShutdownError::DrainExpired => ErrorCode::DeadlineExpired,
        };
        Self::Structured(Box::new(StructuredError {
            code: code.as_str().into(),
            message: error.to_string(),
            phase: Some(ErrorPhase::Dispatch),
            retryable: Some(true),
            terminal: Some(false),
            node: None,
            details: Vec::new(),
            correlation_id: None,
            contract_version: None,
            origin: None,
        }))
    }
}

struct CloudEvent {
    id: String,
    source: String,
    event_type: String,
    occurred_at: Option<DateTime<Utc>>,
    payload: JsonMap,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CloudEventError {
    Invalid,
    UnsupportedMediaType,
}

impl CloudEvent {
    fn parse(headers: &HeaderMap, body: &[u8]) -> Result<Self, CloudEventError> {
        let content_type = Self::optional_header_value(headers, &CONTENT_TYPE)?;
        let has_ce_headers = headers.keys().any(|name| name.as_str().starts_with("ce-"));
        match content_type {
            Some(content_type) => {
                let media_type = CloudEventMediaType::parse(content_type)?;
                if media_type.is_batch() {
                    return Err(CloudEventError::Invalid);
                }
                if media_type.is_structured_json() {
                    Self::parse_structured(body)
                } else if has_ce_headers {
                    Self::parse_binary(headers, body, Some(content_type))
                } else {
                    Err(CloudEventError::UnsupportedMediaType)
                }
            }
            None if has_ce_headers => Self::parse_binary(headers, body, None),
            None => Err(CloudEventError::UnsupportedMediaType),
        }
    }

    fn parse_structured(body: &[u8]) -> Result<Self, CloudEventError> {
        let Value::Object(mut object) =
            serde_json::from_slice(body).map_err(|_| CloudEventError::Invalid)?
        else {
            return Err(CloudEventError::Invalid);
        };
        let specversion = Self::take_string(&mut object, "specversion")?;
        if specversion != "1.0" {
            return Err(CloudEventError::Invalid);
        }
        let id = Self::take_string(&mut object, "id")?;
        let source = Self::take_string(&mut object, "source")?;
        let event_type = Self::take_string(&mut object, "type")?;
        let occurred_at = Self::take_time(&mut object)?;
        let data_content_type = Self::take_optional_string(&mut object, "datacontenttype")?;
        let dataschema = Self::take_optional_string(&mut object, "dataschema")?;
        let subject = Self::take_optional_string(&mut object, "subject")?;
        let data = object.remove("data");
        let data_base64 = object
            .remove("data_base64")
            .filter(|value| !value.is_null())
            .map(|value| match value {
                Value::String(value) => Ok(value),
                _ => Err(CloudEventError::Invalid),
            })
            .transpose()?;
        if data.is_some() && data_base64.is_some() {
            return Err(CloudEventError::Invalid);
        }
        if let Some(data_base64) = data_base64.as_deref() {
            STANDARD
                .decode(data_base64)
                .map_err(|_| CloudEventError::Invalid)?;
        }
        if let Some(data) = data.as_ref() {
            let data_content_type = data_content_type.as_deref().unwrap_or("application/json");
            if !CloudEventMediaType::parse(data_content_type)?.is_json() && !data.is_string() {
                return Err(CloudEventError::Invalid);
            }
        }
        object.retain(|_, value| !value.is_null());
        Self::validate_identity(&id, &source, &event_type)?;
        Self::validate_optional_attributes(
            data_content_type.as_deref(),
            dataschema.as_deref(),
            subject.as_deref(),
        )?;
        Self::validate_extensions(&object)?;
        let data_content_type =
            data_content_type.or_else(|| data.is_some().then(|| "application/json".to_owned()));
        let mut payload = Self::payload(data, data_base64, data_content_type);
        object.insert("specversion".into(), Value::String(specversion));
        object.insert("id".into(), Value::String(id.clone()));
        object.insert("source".into(), Value::String(source.clone()));
        object.insert("type".into(), Value::String(event_type.clone()));
        if let Some(time) = occurred_at {
            object.insert("time".into(), Value::String(time.to_rfc3339()));
        }
        if let Some(dataschema) = dataschema {
            object.insert("dataschema".into(), Value::String(dataschema));
        }
        if let Some(subject) = subject {
            object.insert("subject".into(), Value::String(subject));
        }
        payload.insert("attributes".into(), Value::Object(object));
        Ok(Self {
            id,
            source,
            event_type,
            occurred_at,
            payload,
        })
    }

    fn parse_binary(
        headers: &HeaderMap,
        body: &[u8],
        content_type: Option<&str>,
    ) -> Result<Self, CloudEventError> {
        let mut attributes = Map::new();
        let mut core = BTreeMap::new();
        for name in headers
            .keys()
            .filter(|name| name.as_str().starts_with("ce-"))
        {
            let attribute = name
                .as_str()
                .strip_prefix("ce-")
                .ok_or(CloudEventError::Invalid)?;
            if Self::identity_extension(attribute) || !Self::valid_attribute_name(attribute) {
                return Err(CloudEventError::Invalid);
            }
            if attribute == "datacontenttype" {
                return Err(CloudEventError::Invalid);
            }
            let mut values = headers.get_all(name).iter();
            let value = values.next().ok_or(CloudEventError::Invalid)?;
            if values.next().is_some() {
                return Err(CloudEventError::Invalid);
            }
            let value = Self::decode_attribute_header(
                value.to_str().map_err(|_| CloudEventError::Invalid)?,
            )?;
            match attribute {
                "specversion" | "id" | "source" | "type" | "time" => {
                    core.insert(attribute.to_owned(), value);
                }
                "dataschema" | "subject" => {
                    attributes.insert(attribute.into(), Value::String(value));
                }
                _ => {
                    attributes.insert(attribute.into(), Value::String(value));
                }
            }
        }
        let specversion = core.remove("specversion").ok_or(CloudEventError::Invalid)?;
        if specversion != "1.0" {
            return Err(CloudEventError::Invalid);
        }
        let id = core.remove("id").ok_or(CloudEventError::Invalid)?;
        let source = core.remove("source").ok_or(CloudEventError::Invalid)?;
        let event_type = core.remove("type").ok_or(CloudEventError::Invalid)?;
        let occurred_at = core
            .remove("time")
            .map(|value| {
                DateTime::parse_from_rfc3339(&value)
                    .map(|time| time.with_timezone(&Utc))
                    .map_err(|_| CloudEventError::Invalid)
            })
            .transpose()?;
        Self::validate_identity(&id, &source, &event_type)?;
        Self::validate_optional_attributes(
            content_type,
            attributes.get("dataschema").and_then(Value::as_str),
            attributes.get("subject").and_then(Value::as_str),
        )?;
        Self::validate_extensions(&attributes)?;
        attributes.insert("specversion".into(), Value::String(specversion));
        attributes.insert("id".into(), Value::String(id.clone()));
        attributes.insert("source".into(), Value::String(source.clone()));
        attributes.insert("type".into(), Value::String(event_type.clone()));
        if let Some(time) = occurred_at {
            attributes.insert("time".into(), Value::String(time.to_rfc3339()));
        }
        let mut payload = Self::payload(
            None,
            Some(STANDARD.encode(body)),
            content_type.map(str::to_owned),
        );
        payload.insert("attributes".into(), Value::Object(attributes));
        Ok(Self {
            id,
            source,
            event_type,
            occurred_at,
            payload,
        })
    }

    fn payload(
        data: Option<Value>,
        data_base64: Option<String>,
        data_content_type: Option<String>,
    ) -> Map<String, Value> {
        let mut payload = Map::new();
        if let Some(data) = data {
            payload.insert("data".into(), data);
        }
        if let Some(data_base64) = data_base64 {
            payload.insert("dataBase64".into(), Value::String(data_base64));
        }
        if let Some(content_type) = data_content_type {
            payload.insert("dataContentType".into(), Value::String(content_type));
        }
        payload
    }

    fn into_envelope(self, delivery_id: String) -> EventEnvelope {
        EventEnvelope {
            event_type: self.event_type,
            payload: self.payload,
            event_id: delivery_id,
            occurred_at: self.occurred_at,
            ..PortsEventEnvelope::default()
        }
    }

    fn take_string(object: &mut Map<String, Value>, key: &str) -> Result<String, CloudEventError> {
        let Some(Value::String(value)) = object.remove(key) else {
            return Err(CloudEventError::Invalid);
        };
        if value.is_empty() || !Self::valid_attribute_string(&value) {
            return Err(CloudEventError::Invalid);
        }
        Ok(value)
    }

    fn take_optional_string(
        object: &mut Map<String, Value>,
        key: &str,
    ) -> Result<Option<String>, CloudEventError> {
        object
            .remove(key)
            .map(|value| match value {
                Value::Null => Ok(None),
                Value::String(value) if Self::valid_attribute_string(&value) => Ok(Some(value)),
                _ => Err(CloudEventError::Invalid),
            })
            .transpose()
            .map(Option::flatten)
    }

    fn take_time(
        object: &mut Map<String, Value>,
    ) -> Result<Option<DateTime<Utc>>, CloudEventError> {
        Self::take_optional_string(object, "time")?
            .map(|value| {
                DateTime::parse_from_rfc3339(&value)
                    .map(|time| time.with_timezone(&Utc))
                    .map_err(|_| CloudEventError::Invalid)
            })
            .transpose()
    }

    fn optional_header_value<'a>(
        headers: &'a HeaderMap,
        name: &HttpHeaderHeaderName,
    ) -> Result<Option<&'a str>, CloudEventError> {
        let mut values = headers.get_all(name).iter();
        let Some(value) = values.next() else {
            return Ok(None);
        };
        if values.next().is_some() {
            return Err(CloudEventError::Invalid);
        }
        value
            .to_str()
            .map(Some)
            .map_err(|_| CloudEventError::Invalid)
    }

    fn validate_identity(id: &str, source: &str, event_type: &str) -> Result<(), CloudEventError> {
        if id.is_empty()
            || source.is_empty()
            || !CloudEventUri::is_reference(source)
            || event_type.is_empty()
            || [id, source, event_type]
                .iter()
                .any(|value| !Self::valid_attribute_string(value))
        {
            return Err(CloudEventError::Invalid);
        }
        Ok(())
    }

    fn validate_extensions(attributes: &Map<String, Value>) -> Result<(), CloudEventError> {
        if attributes.len() > MAX_ADDITIONAL_ATTRIBUTES
            || serde_json::to_vec(attributes)
                .map_err(|_| CloudEventError::Invalid)?
                .len()
                > MAX_ATTRIBUTE_BYTES
        {
            return Err(CloudEventError::Invalid);
        }
        for (name, value) in attributes {
            if Self::identity_extension(name)
                || !Self::valid_attribute_name(name)
                || value
                    .as_str()
                    .is_some_and(|value| !Self::valid_attribute_string(value))
                || (!value.is_string()
                    && !value.is_boolean()
                    && !value.as_number().is_some_and(|number| {
                        number.as_i64().is_some_and(|value| {
                            i32::MIN as i64 <= value && value <= i32::MAX as i64
                        }) || number
                            .as_u64()
                            .is_some_and(|value| value <= i32::MAX as u64)
                    }))
            {
                return Err(CloudEventError::Invalid);
            }
        }
        Ok(())
    }

    fn valid_attribute_name(name: &str) -> bool {
        !name.is_empty()
            && name.len() <= 20
            && name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    }

    fn valid_attribute_string(value: &str) -> bool {
        value.len() <= 256
            && value.chars().all(|character| {
                let codepoint = u32::from(character);
                !character.is_control()
                    && !(0xfdd0..=0xfdef).contains(&codepoint)
                    && codepoint & 0xffff < 0xfffe
            })
    }

    fn validate_optional_attributes(
        content_type: Option<&str>,
        dataschema: Option<&str>,
        subject: Option<&str>,
    ) -> Result<(), CloudEventError> {
        if let Some(content_type) = content_type {
            CloudEventMediaType::parse(content_type)?;
        }
        if dataschema.is_some_and(|value| value.is_empty() || !CloudEventUri::is_absolute(value))
            || subject.is_some_and(str::is_empty)
        {
            return Err(CloudEventError::Invalid);
        }
        Ok(())
    }

    fn decode_attribute_header(value: &str) -> Result<String, CloudEventError> {
        if value.len() > 6 * 256 + 2 {
            return Err(CloudEventError::Invalid);
        }
        let unquoted = if let Some(value) = value.strip_prefix('"') {
            let value = value.strip_suffix('"').ok_or(CloudEventError::Invalid)?;
            let mut result = Vec::with_capacity(value.len());
            let mut bytes = value.bytes();
            while let Some(byte) = bytes.next() {
                match byte {
                    b'\\' => result.push(bytes.next().ok_or(CloudEventError::Invalid)?),
                    b'"' => return Err(CloudEventError::Invalid),
                    _ => result.push(byte),
                }
            }
            Cow::Owned(result)
        } else {
            if value.contains('"') {
                return Err(CloudEventError::Invalid);
            }
            Cow::Borrowed(value.as_bytes())
        };
        let mut decoded = Vec::with_capacity(unquoted.len().min(256));
        let mut bytes = unquoted.iter().copied();
        while let Some(byte) = bytes.next() {
            let byte = if byte == b'%' {
                let high = bytes
                    .next()
                    .and_then(|byte| char::from(byte).to_digit(16))
                    .ok_or(CloudEventError::Invalid)?;
                let low = bytes
                    .next()
                    .and_then(|byte| char::from(byte).to_digit(16))
                    .ok_or(CloudEventError::Invalid)?;
                (high * 16 + low) as u8
            } else {
                byte
            };
            if decoded.len() == 256 {
                return Err(CloudEventError::Invalid);
            }
            decoded.push(byte);
        }
        let decoded = String::from_utf8(decoded).map_err(|_| CloudEventError::Invalid)?;
        if !Self::valid_attribute_string(&decoded) {
            return Err(CloudEventError::Invalid);
        }
        Ok(decoded)
    }

    fn identity_extension(name: &str) -> bool {
        matches!(
            name,
            "deliveryid"
                | "binding"
                | "bindingid"
                | "tenant"
                | "tenantid"
                | "partitionkey"
                | "sequence"
                | "sourceid"
        )
    }
}

struct CloudEventUri;

impl CloudEventUri {
    fn is_reference(value: &str) -> bool {
        Self::validate(value, false)
    }

    fn is_absolute(value: &str) -> bool {
        Self::validate(value, true)
    }

    fn validate(value: &str, require_absolute: bool) -> bool {
        let (value, fragment) = value
            .split_once('#')
            .map_or((value, None), |(value, fragment)| (value, Some(fragment)));
        if fragment.is_some_and(|value| {
            require_absolute || !Self::valid_component(value, Self::is_query_byte)
        }) {
            return false;
        }
        let (hierarchy, query) = value
            .split_once('?')
            .map_or((value, None), |(value, query)| (value, Some(query)));
        if query.is_some_and(|value| !Self::valid_component(value, Self::is_query_byte)) {
            return false;
        }
        let first_segment = hierarchy.split('/').next().unwrap_or_default();
        let hierarchy = if let Some((scheme, rest)) = hierarchy.split_once(':') {
            if first_segment.contains(':') {
                if !Self::valid_scheme(scheme) {
                    return false;
                }
                rest
            } else if require_absolute {
                return false;
            } else {
                hierarchy
            }
        } else if require_absolute {
            return false;
        } else {
            hierarchy
        };
        if let Some(authority_path) = hierarchy.strip_prefix("//") {
            let (authority, path) = authority_path
                .split_once('/')
                .map_or((authority_path, ""), |(authority, path)| (authority, path));
            Self::valid_authority(authority) && Self::valid_component(path, Self::is_path_byte)
        } else {
            Self::valid_component(hierarchy, Self::is_path_byte)
        }
    }

    fn valid_scheme(value: &str) -> bool {
        let mut bytes = value.bytes();
        bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
            && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
    }

    fn valid_authority(value: &str) -> bool {
        let host_port = if let Some((userinfo, host_port)) = value.split_once('@') {
            if !Self::valid_component(userinfo, |byte| Self::is_name_byte(byte) || byte == b':') {
                return false;
            }
            host_port
        } else {
            value
        };
        if let Some(literal) = host_port.strip_prefix('[') {
            let Some((address, port)) = literal.split_once(']') else {
                return false;
            };
            let valid_address = address.parse::<Ipv6Addr>().is_ok()
                || address
                    .strip_prefix(['v', 'V'])
                    .and_then(|future| future.split_once('.'))
                    .is_some_and(|(version, address)| {
                        !version.is_empty()
                            && version.bytes().all(|byte| byte.is_ascii_hexdigit())
                            && !address.is_empty()
                            && address
                                .bytes()
                                .all(|byte| Self::is_name_byte(byte) || byte == b':')
                    });
            valid_address
                && (port.is_empty()
                    || port
                        .strip_prefix(':')
                        .is_some_and(|port| port.bytes().all(|byte| byte.is_ascii_digit())))
        } else {
            let (host, port) = host_port
                .split_once(':')
                .map_or((host_port, None), |(host, port)| (host, Some(port)));
            Self::valid_component(host, Self::is_name_byte)
                && port.is_none_or(|port| port.bytes().all(|byte| byte.is_ascii_digit()))
        }
    }

    fn valid_component(value: &str, permits: impl Fn(u8) -> bool) -> bool {
        let mut bytes = value.bytes();
        while let Some(byte) = bytes.next() {
            if byte == b'%' {
                if !bytes.next().is_some_and(|byte| byte.is_ascii_hexdigit())
                    || !bytes.next().is_some_and(|byte| byte.is_ascii_hexdigit())
                {
                    return false;
                }
            } else if !permits(byte) {
                return false;
            }
        }
        true
    }

    fn is_name_byte(byte: u8) -> bool {
        byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
            )
    }

    fn is_path_byte(byte: u8) -> bool {
        Self::is_name_byte(byte) || matches!(byte, b':' | b'@' | b'/')
    }

    fn is_query_byte(byte: u8) -> bool {
        Self::is_path_byte(byte) || byte == b'?'
    }
}

struct CloudEventMediaType<'a> {
    essence: &'a str,
}

impl<'a> CloudEventMediaType<'a> {
    fn parse(value: &'a str) -> Result<Self, CloudEventError> {
        if !CloudEvent::valid_attribute_string(value) || !value.is_ascii() {
            return Err(CloudEventError::Invalid);
        }
        let (essence, mut parameters) = value
            .split_once(';')
            .map_or((value, None), |(essence, parameters)| {
                (essence, Some(parameters))
            });
        let essence = essence.trim_matches(' ');
        let (media_type, subtype) = essence.split_once('/').ok_or(CloudEventError::Invalid)?;
        if !Self::valid_token(media_type) || !Self::valid_token(subtype) {
            return Err(CloudEventError::Invalid);
        }
        while let Some(parameter) = parameters {
            let (name, value) = parameter
                .trim_start_matches(' ')
                .split_once('=')
                .ok_or(CloudEventError::Invalid)?;
            if !Self::valid_token(name.trim_end_matches(' ')) {
                return Err(CloudEventError::Invalid);
            }
            let value = value.trim_start_matches(' ');
            parameters = if let Some(value) = value.strip_prefix('"') {
                let mut bytes = value.bytes();
                loop {
                    match bytes.next() {
                        Some(b'\\') => {
                            bytes.next().ok_or(CloudEventError::Invalid)?;
                        }
                        Some(b'"') => break,
                        Some(_) => {}
                        None => return Err(CloudEventError::Invalid),
                    }
                }
                let remainder = value[value.len() - bytes.len()..].trim_start_matches(' ');
                if remainder.is_empty() {
                    None
                } else {
                    Some(
                        remainder
                            .strip_prefix(';')
                            .ok_or(CloudEventError::Invalid)?,
                    )
                }
            } else {
                let (value, remaining) = value
                    .split_once(';')
                    .map_or((value, None), |(value, remaining)| (value, Some(remaining)));
                if !Self::valid_token(value.trim_end_matches(' ')) {
                    return Err(CloudEventError::Invalid);
                }
                remaining
            };
        }
        Ok(Self { essence })
    }

    fn valid_token(value: &str) -> bool {
        !value.is_empty()
            && value.bytes().all(|byte| {
                byte.is_ascii_graphic()
                    && !matches!(
                        byte,
                        b'(' | b')'
                            | b'<'
                            | b'>'
                            | b'@'
                            | b','
                            | b';'
                            | b':'
                            | b'\\'
                            | b'"'
                            | b'/'
                            | b'['
                            | b']'
                            | b'?'
                            | b'='
                    )
            })
    }

    fn is_structured_json(&self) -> bool {
        self.essence
            .eq_ignore_ascii_case("application/cloudevents+json")
    }

    fn is_batch(&self) -> bool {
        self.essence
            .get(.."application/cloudevents-batch".len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("application/cloudevents-batch"))
    }

    fn is_json(&self) -> bool {
        self.essence.rsplit_once('/').is_some_and(|(_, subtype)| {
            subtype.eq_ignore_ascii_case("json")
                || subtype
                    .get(subtype.len().saturating_sub(5)..)
                    .is_some_and(|suffix| suffix.eq_ignore_ascii_case("+json"))
        })
    }
}

#[cfg(test)]
#[path = "ingress_http_tests.rs"]
mod tests;

/// An HTTP ingress listener that a Host opens once it has its event source and binding registry.
///
/// Secrets are read once, when the Host is built. The listener binds when the Host starts.
pub struct HttpIngressSettings {
    /// Listener address, routes, and limits.
    pub config: HttpIngressConfig,
    /// Payload profile of each route that does not accept CloudEvents.
    pub profiles: Vec<HttpIngressProfileRoute>,
    /// Resolves the secret handles that the routes name.
    pub secrets: Arc<dyn SecretHandleResolver>,
}

impl HttpIngressSettings {
    pub(crate) fn into_resource(
        self,
        source: Arc<dyn RuntimeEventSource>,
        bindings: Arc<dyn SourceBindingRegistryPort>,
        readiness: &HostReadinessHandle,
    ) -> Result<Arc<dyn ResourceLifecycle>, AdapterConfigError> {
        let adapter = HttpIngressAdapter::new_with_profiles(
            self.config,
            self.profiles,
            source,
            bindings,
            self.secrets.as_ref(),
        )?
        .with_host_readiness_handle(readiness);
        Ok(Arc::new(HostHttpIngress {
            pending: Mutex::new(Some(adapter)),
            running: OnceLock::new(),
        }))
    }
}

/// Ties the listener to the Host lifecycle.
struct HostHttpIngress {
    pending: Mutex<Option<HttpIngressAdapter>>,
    running: OnceLock<RunningHttpIngress>,
}

impl HostHttpIngress {
    fn open(&self) -> Result<(), AdapterConfigError> {
        let unavailable = |_| AdapterConfigError::ListenerUnavailable;
        let mut pending = self
            .pending
            .lock()
            .map_err(|_| AdapterConfigError::ListenerUnavailable)?;
        let Some(adapter) = pending.as_ref() else {
            return Ok(());
        };
        Handle::try_current().map_err(|_| AdapterConfigError::ListenerUnavailable)?;
        // A failed bind keeps the adapter, so that the Host can retry its start.
        let listener = StdTcpListener::bind(adapter.listener).map_err(unavailable)?;
        listener.set_nonblocking(true).map_err(unavailable)?;
        let listener = TcpListener::from_std(listener).map_err(unavailable)?;
        if let Some(adapter) = pending.take() {
            let _ = self.running.set(adapter.serve(listener)?);
        }
        Ok(())
    }
}

#[async_trait]
impl ResourceLifecycle for HostHttpIngress {
    fn name(&self) -> &str {
        "http-ingress"
    }

    fn start(&self) -> Result<(), CoreError> {
        self.open().map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })
    }

    fn quiesce(&self) {
        if let Some(running) = self.running.get() {
            running.state.stop_accepting.cancel();
        }
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        match self.running.get() {
            Some(running) => running.shutdown(deadline).await.map_err(CoreError::from),
            None => Ok(()),
        }
    }
}

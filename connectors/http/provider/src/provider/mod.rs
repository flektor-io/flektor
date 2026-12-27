use connector::config::HttpConfig as ConfigHttpConfig;
use connector::config::PaginationConfig as ConfigPaginationConfig;
use futures::stream::try_unfold as StreamTryUnfold;
use reqwest::header::ACCEPT_ENCODING as HeaderACCEPTENCODING;
use reqwest::header::AUTHORIZATION as HeaderAUTHORIZATION;
use reqwest::header::CONTENT_RANGE as HeaderCONTENTRANGE;
use reqwest::header::HeaderName as HeaderHeaderName;
use reqwest::header::IF_RANGE as HeaderIFRANGE;
use reqwest::header::LOCATION as HeaderLOCATION;
use reqwest::header::RANGE as HeaderRANGE;
use reqwest::header::RETRY_AFTER as HeaderRETRYAFTER;
use reqwest::header::TRANSFER_ENCODING as HeaderTRANSFERENCODING;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Mutex as SyncMutex;
use tokio::sync::OwnedSemaphorePermit as SyncOwnedSemaphorePermit;
use tokio::sync::Semaphore as SyncSemaphore;
use tokio::time::{Instant as PacingInstant, sleep_until as TimeSleepUntil};

use async_trait::async_trait;
use bytes::Bytes;
use flektor_contracts::egress::{PinnedClientError, PinnedClientPool};
use flektor_contracts::ports::{AuthorizedUrl, EgressAuthorizer, EgressError, EgressRequest};
use flektor_contracts::{PinnedAddresses, PinnedAddressesError};
use flektor_plugin_sdk::{
    ArtifactReadStream, CAPABILITY_INVALID, CAPABILITY_PROVIDER_FAILED,
    CAPABILITY_SCHEMA_INCOMPATIBLE, CAPABILITY_UNAUTHORIZED, CapabilityDescriptor,
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityInvokerProvider,
    CapabilityProviderCatalog, CapabilityRequirement, ConnectorError, ConnectorErrorKind,
    HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY, OperatorError, PayloadRef,
    ProviderDescriptor, SecretHandleResolver, StreamingArtifactStore, sha256_hex,
};
use futures::StreamExt;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HeaderMap, HeaderValue};
use reqwest::multipart::{Form, Part};
use reqwest::redirect::Policy;
use reqwest::{Body, Client, Identity, Method};
use serde_json::{Map, Value, json};
use url::Url;

mod adapter;
mod auth;
mod capability;
#[cfg(test)]
mod deadline_tests;
mod settings;
#[cfg(test)]
mod tests;
mod transport;

use self::auth::{
    AuthContext, DeniedSecrets, OAuthTokenCache, RequestSigningInput, apply_auth,
    apply_query_api_key, clear_token_exchange_header, mtls_identity, sign_request,
};
use self::capability::{capability_catalog, invoke_typed};
use self::settings::HttpProviderSettings;
use self::transport::{
    apply_request_body, bounded_timeout, decode_body, header_map, parse_http_url, provider_failed,
    read_bounded_body, remaining_deadline, response_max_bytes, retry_after_error,
    scalar_query_value, validate_request_headers,
};

use crate::provider_http::connector;

struct HttpRequestMetrics<'a> {
    binding: &'a str,
    started: Instant,
}

impl<'a> HttpRequestMetrics<'a> {
    fn new(binding: &'a str) -> Self {
        Self {
            binding,
            started: Instant::now(),
        }
    }

    fn record(&self, result: &Result<Value, OperatorError>) {
        let status = match result {
            Ok(value) => value
                .get("statusCode")
                .and_then(Value::as_u64)
                .filter(|status| (100..600).contains(status))
                .map(|status| format!("{}xx", status / 100))
                .unwrap_or_else(|| "error".into()),
            Err(error) if error.code == "FLEKTOR.HTTP.RATE_LIMITED" => "4xx".into(),
            Err(error) if error.code == "FLEKTOR.HTTP.SERVICE_UNAVAILABLE" => "5xx".into(),
            Err(error) if error.kind == ConnectorErrorKind::Timeout => "timeout".into(),
            Err(_) => "error".into(),
        };
        metrics::counter!("flektor_http_requests_total", "binding" => self.binding.to_owned(), "status_class" => status.clone()).increment(1);
        metrics::histogram!("flektor_http_request_duration_seconds", "binding" => self.binding.to_owned(), "status_class" => status)
            .record(self.started.elapsed().as_secs_f64());
    }
}
pub use crate::provider_http::connector::contract;

use self::contract::{
    GraphqlRequest, HttpInfrastructure, HttpInvocationContext, HttpRequest, HttpResponse,
};
pub use adapter::{graphql_registration, package, registration};

#[doc(hidden)]
pub mod internal {
    pub use super::adapter::normalize_graphql_output;
}

const DEFAULT_RESPONSE_MAX_BYTES: usize = 512 * 1024 * 1024;
const DEFAULT_OAUTH_RESPONSE_MAX_BYTES: usize = 256 * 1024;

pub struct HttpProvider {
    pinned_clients: PinnedClientPool,
    allowed: BTreeSet<String>,
    secrets: Arc<dyn SecretHandleResolver>,
    oauth_tokens: OAuthTokenCache,
    streaming_artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    egress_authorizer: Option<Arc<dyn EgressAuthorizer>>,
    destination_limits: Mutex<HashMap<String, Arc<DestinationLimit>>>,
    destination_concurrency: usize,
    destination_interval: Duration,
    catalog: CapabilityProviderCatalog,
}

struct DestinationLimit {
    semaphore: Arc<SyncSemaphore>,
    last_slot: SyncMutex<Option<PacingInstant>>,
    minimum_interval: Duration,
}

impl DestinationLimit {
    /// Waits for the next start slot, then for a concurrency permit.
    ///
    /// Slots advance from the previous slot, not from the wakeup, so late timers do not lower the
    /// rate. A caller's slot is never earlier than its arrival, so idle time allows no burst.
    async fn acquire(&self) -> Result<SyncOwnedSemaphorePermit, OperatorError> {
        let arrived = PacingInstant::now();
        // Held across the sleep: waiters stay in order and a cancelled one takes no slot.
        let mut last_slot = self.last_slot.lock().await;
        let slot = match *last_slot {
            Some(previous) => (previous + self.minimum_interval).max(arrived),
            None => arrived,
        };
        if slot > PacingInstant::now() {
            TimeSleepUntil(slot).await;
        }
        *last_slot = Some(slot);
        drop(last_slot);
        Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .map_err(|_| {
                OperatorError::new(
                    CAPABILITY_PROVIDER_FAILED,
                    "HTTP destination limiter is unavailable",
                )
                .with_kind(ConnectorErrorKind::Transient)
            })
    }
}

struct PinnedClientSession<'a> {
    pool: &'a PinnedClientPool,
    addresses: &'a PinnedAddresses,
    binding_id: &'a str,
}

impl PinnedClientSession<'_> {
    fn client_for_url(&self, url: &Url) -> Result<Client, OperatorError> {
        self.pool
            .client_for_url(url, self.addresses)
            .map_err(|error| Self::map_pool_error_for_binding(&error, self.binding_id))
    }

    fn client_for_authorized(&self, authorized: &AuthorizedUrl) -> Result<Client, OperatorError> {
        self.pool
            .client_for_authorized(authorized)
            .map_err(|error| Self::map_pool_error_for_binding(&error, self.binding_id))
    }

    fn map_pool_error_for_binding(error: &PinnedClientError, binding_id: &str) -> OperatorError {
        if matches!(
            &error,
            PinnedClientError::MissingPin | PinnedClientError::InvalidMetadata
        ) {
            metrics::counter!(
                "flektor_http_binding_egress_pin_misses_total",
                "binding" => binding_id.to_owned()
            )
            .increment(1);
        }
        Self::map_pool_error(error)
    }

    fn map_pool_error(error: &PinnedClientError) -> OperatorError {
        match error {
            PinnedClientError::MissingPin | PinnedClientError::InvalidMetadata => {
                metrics::counter!("flektor_http_egress_pin_misses_total").increment(1);
                OperatorError::new(
                    "FLEKTOR.EGRESS.PIN_MISSING",
                    "authorized DNS addresses are missing or invalid",
                )
                .with_kind(ConnectorErrorKind::Policy)
            }
            _ => OperatorError::new(
                CAPABILITY_PROVIDER_FAILED,
                "pinned HTTP client could not be prepared",
            )
            .with_kind(ConnectorErrorKind::Transient),
        }
    }

    fn map_metadata_error(_error: PinnedAddressesError) -> OperatorError {
        OperatorError::new(
            "FLEKTOR.EGRESS.PIN_MISSING",
            "authorized DNS addresses are missing or invalid",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }
}

impl HttpProvider {
    pub fn new(
        allowed: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, OperatorError> {
        let pinned_clients = PinnedClientPool::new(Some(Duration::from_secs(30)))
            .map_err(|error| PinnedClientSession::map_pool_error(&error))?;
        let allowed = allowed.into_iter().map(Into::into).collect::<BTreeSet<_>>();
        let mut catalog = capability_catalog();
        catalog
            .capabilities
            .retain(|descriptor| allowed.contains(&descriptor.name));
        Ok(Self {
            pinned_clients,
            allowed,
            secrets: Arc::new(DeniedSecrets),
            oauth_tokens: OAuthTokenCache::default(),
            streaming_artifacts: None,
            egress_authorizer: None,
            destination_limits: Mutex::new(HashMap::new()),
            destination_concurrency: 16,
            destination_interval: Duration::from_millis(10),
            catalog,
        })
    }

    pub fn with_secrets(mut self, secrets: Arc<dyn SecretHandleResolver>) -> Self {
        self.secrets = secrets;
        self
    }

    /// Installs the host-owned store for large HTTP request and response bodies.
    pub fn with_streaming_artifacts(mut self, store: Arc<dyn StreamingArtifactStore>) -> Self {
        self.streaming_artifacts = Some(store);
        self
    }

    /// Installs the Host egress authorizer used to approve every redirect hop.
    pub fn with_egress_authorizer(mut self, authorizer: Arc<dyn EgressAuthorizer>) -> Self {
        self.egress_authorizer = Some(authorizer);
        self
    }

    /// Sets per-origin concurrency and the request start rate for this binding.
    pub fn with_destination_limits(
        mut self,
        max_concurrent: usize,
        requests_per_second: u32,
    ) -> Self {
        self.destination_concurrency = max_concurrent.clamp(1, 256);
        self.destination_interval = Self::destination_spacing(requests_per_second);
        self
    }

    /// Applies the `flektor-http` settings of a connector profile.
    ///
    /// `destination.maxConcurrent` (1–256) bounds concurrent requests per origin and
    /// `destination.requestsPerSecond` sets the pace of request starts to one origin; `0` disables
    /// pacing. `tokenCacheMaxEntries` (1–65,536) bounds the shared OAuth2 and
    /// token-exchange cache. Omitted fields keep the defaults of 16 requests, 100 starts per second,
    /// and 1,024 cached tokens.
    pub fn configured(mut self, settings: &Value) -> Result<Self, OperatorError> {
        let settings = HttpProviderSettings::parse(settings)?;
        if let Some(max_entries) = settings.token_cache_max_entries {
            self.oauth_tokens.configure_max_entries(max_entries)?;
        }
        if let Some(destination) = settings.destination {
            if let Some(max_concurrent) = destination.max_concurrent {
                self.destination_concurrency = max_concurrent;
            }
            if let Some(requests_per_second) = destination.requests_per_second {
                self.destination_interval = Self::destination_spacing(requests_per_second);
            }
        }
        Ok(self)
    }

    fn destination_spacing(requests_per_second: u32) -> Duration {
        if requests_per_second == 0 {
            Duration::ZERO
        } else {
            Duration::from_nanos(1_000_000_000 / u64::from(requests_per_second))
        }
    }

    fn destination_limit(&self, origin: &str) -> Result<Arc<DestinationLimit>, OperatorError> {
        let mut limits = self.destination_limits.lock().map_err(|_| {
            OperatorError::new(
                CAPABILITY_PROVIDER_FAILED,
                "HTTP destination limiter is unavailable",
            )
            .with_kind(ConnectorErrorKind::Transient)
        })?;
        Ok(Arc::clone(limits.entry(origin.to_owned()).or_insert_with(
            || {
                Arc::new(DestinationLimit {
                    semaphore: Arc::new(SyncSemaphore::new(self.destination_concurrency)),
                    last_slot: SyncMutex::new(None),
                    minimum_interval: self.destination_interval,
                })
            },
        )))
    }

    /// Reuses a host-managed pool for authorized destination clients.
    pub fn with_pinned_pool(mut self, pool: PinnedClientPool) -> Self {
        self.pinned_clients = pool;
        self
    }

    fn client_session<'a>(
        &'a self,
        addresses: &'a PinnedAddresses,
        binding_id: &'a str,
    ) -> PinnedClientSession<'a> {
        PinnedClientSession {
            pool: &self.pinned_clients,
            addresses,
            binding_id,
        }
    }

    fn client_with_identity(
        &self,
        url: &Url,
        pinned_addresses: &PinnedAddresses,
        authorized: Option<&AuthorizedUrl>,
        identity: Identity,
        binding_id: &str,
    ) -> Result<Client, OperatorError> {
        let host = url.host_str().ok_or_else(|| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, "HTTP URL has no host")
                .with_kind(ConnectorErrorKind::Validation)
        })?;
        let port = url.port_or_known_default().ok_or_else(|| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, "HTTP URL has no port")
                .with_kind(ConnectorErrorKind::Validation)
        })?;
        let mut builder = Client::builder()
            .redirect(Policy::none())
            .identity(identity);
        if host.trim_matches(['[', ']']).parse::<IpAddr>().is_err() {
            let addresses = authorized
                .map(AuthorizedUrl::addresses)
                .or_else(|| pinned_addresses.lookup(host, port))
                .ok_or_else(|| {
                    PinnedClientSession::map_pool_error_for_binding(
                        &PinnedClientError::MissingPin,
                        binding_id,
                    )
                })?;
            if addresses.is_empty() || addresses.len() > 32 {
                return Err(PinnedClientSession::map_pool_error_for_binding(
                    &PinnedClientError::InvalidMetadata,
                    binding_id,
                ));
            }
            let socket_addresses = addresses
                .iter()
                .map(|address| SocketAddr::new(*address, port))
                .collect::<Vec<_>>();
            builder = builder.resolve_to_addrs(host, &socket_addresses);
        }
        builder.build().map_err(|_| {
            OperatorError::new(
                CAPABILITY_PROVIDER_FAILED,
                "pinned HTTP client could not be prepared",
            )
            .with_kind(ConnectorErrorKind::Transient)
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_request(
        &self,
        mut url: Url,
        mut method: Method,
        mut headers: HeaderMap,
        body: Option<&Value>,
        mut body_encoding: Option<&str>,
        artifact_body: Option<&PayloadRef>,
        max_request_bytes: usize,
        timeout: Duration,
        follow_redirects: bool,
        configured_max_redirects: u8,
        pinned_addresses: &PinnedAddresses,
        preauthorized: Option<AuthorizedUrl>,
        clients: &PinnedClientSession<'_>,
        auth: Option<&Map<String, Value>>,
        organization: Option<&str>,
        deadline: Option<Duration>,
        binding_id: &str,
    ) -> Result<(reqwest::Response, Vec<SyncOwnedSemaphorePermit>), OperatorError> {
        if let Some(auth) = auth {
            clear_token_exchange_header(&mut headers, auth)?;
        }
        let invocation_authorizer = self.egress_authorizer.as_ref().map(|configured| {
            configured
                .snapshot_for_invocation()
                .unwrap_or_else(|| Arc::clone(configured))
        });
        let authorizer = if follow_redirects {
            Some(invocation_authorizer.clone().ok_or_else(|| {
                OperatorError::new(
                    "FLEKTOR.EGRESS.UNAVAILABLE",
                    "redirect following requires Host egress authorization",
                )
                .with_kind(ConnectorErrorKind::Policy)
            })?)
        } else {
            None
        };
        let redirect_limit = authorizer
            .as_ref()
            .and_then(|authorizer| authorizer.max_redirects())
            .map_or(configured_max_redirects, |policy_limit| {
                configured_max_redirects.min(policy_limit)
            });
        let mut authorized = if let Some(authorized) = preauthorized {
            Some(authorized)
        } else if let Some(authorizer) = &authorizer {
            Some(
                authorizer
                    .authorize(EgressRequest::new(url.clone(), method.as_str()))
                    .await
                    .map_err(redirect_denied)?,
            )
        } else {
            None
        };
        let mut request_body = body.cloned();
        let mut artifact_request_body = artifact_body.cloned();
        let mut auth_enabled = true;
        let mut oauth_cache_key = None;
        let mut redirect_count = 0u8;
        let mut permits = Vec::new();
        let mut limited_origins = BTreeSet::new();

        loop {
            if let Some(auth) = auth.filter(|_| auth_enabled) {
                apply_query_api_key(auth, &mut url, self.secrets.as_ref(), organization)?;
            }
            if url.as_str().len() > 8_192 {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.URL_TOO_LARGE",
                    "HTTP URL exceeds the configured limit",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            let auth_type = auth
                .filter(|_| auth_enabled)
                .and_then(|auth| auth.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if matches!(auth_type, "aws_sigv4" | "hmac") {
                if artifact_request_body.is_some() {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.SIGNING_BODY_UNSUPPORTED",
                        "HTTP signing does not support artifact request bodies",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
                headers.remove(HeaderAUTHORIZATION);
                headers.remove("x-amz-date");
                headers.remove("x-amz-content-sha256");
                if auth_type == "hmac"
                    && let Some(name) = auth
                        .and_then(|auth| auth.get("signatureHeader"))
                        .or_else(|| auth.and_then(|auth| auth.get("signature_header")))
                        .and_then(Value::as_str)
                    && let Ok(name) = HeaderHeaderName::from_bytes(name.as_bytes())
                {
                    headers.remove(name);
                }
                sign_request(RequestSigningInput {
                    auth: auth.ok_or_else(signing_unavailable)?,
                    method: &method,
                    url: &url,
                    body: request_body.as_ref(),
                    encoding: body_encoding,
                    max_bytes: max_request_bytes,
                    headers: &mut headers,
                    secrets: self.secrets.as_ref(),
                    organization,
                })?;
            }
            validate_request_headers(&headers)?;
            let origin = url.origin().ascii_serialization();
            if limited_origins.insert(origin.clone()) {
                let destination = self.destination_limit(&origin)?;
                permits.push(destination.acquire().await?);
            }
            let client = if auth_enabled && auth_type == "mtls" {
                let identity = mtls_identity(
                    auth.ok_or_else(signing_unavailable)?,
                    self.secrets.as_ref(),
                    organization,
                )?;
                self.client_with_identity(
                    &url,
                    pinned_addresses,
                    authorized.as_ref(),
                    identity,
                    binding_id,
                )?
            } else if let Some(authorized) = &authorized {
                clients.client_for_authorized(authorized)?
            } else {
                clients.client_for_url(&url)?
            };
            let mut builder = client
                .request(method.clone(), url.clone())
                .timeout(timeout)
                .headers(headers.clone());
            if let Some(PayloadRef::Artifact {
                reference,
                size_bytes,
                ..
            }) = &artifact_request_body
            {
                let store = self.streaming_artifacts.as_ref().ok_or_else(|| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.ARTIFACT_STORE_UNAVAILABLE",
                        "HTTP artifact request requires a streaming artifact store",
                    )
                    .with_kind(ConnectorErrorKind::Configuration)
                })?;
                let stream = store.open_read(reference).await?;
                let stream = bounded_artifact_stream(stream, *size_bytes);
                builder = builder.body(Body::wrap_stream(stream));
            } else if body_encoding == Some("multipart") {
                if headers.contains_key(CONTENT_TYPE) || headers.contains_key(CONTENT_LENGTH) {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.BODY_ENCODING",
                        "multipart content type and length are managed by the HTTP provider",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
                builder = self
                    .multipart_request_body(builder, request_body.as_ref(), max_request_bytes)
                    .await?;
            } else {
                builder = apply_request_body(
                    builder,
                    request_body.as_ref(),
                    body_encoding,
                    max_request_bytes,
                )?;
            }
            if auth_enabled && let Some(auth) = auth {
                let auth_context = AuthContext::new(
                    clients,
                    self.secrets.as_ref(),
                    organization,
                    deadline,
                    &self.oauth_tokens,
                    invocation_authorizer.as_deref(),
                );
                let (authenticated, cache_key) = apply_auth(&auth_context, builder, auth).await?;
                builder = authenticated;
                oauth_cache_key = cache_key;
            }
            let request = builder.build().map_err(|_| {
                OperatorError::new(
                    "FLEKTOR.HTTP.REQUEST_INVALID",
                    "HTTP request could not be prepared",
                )
                .with_kind(ConnectorErrorKind::Validation)
            })?;
            if request
                .headers()
                .get(CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .is_some_and(|length| length > max_request_bytes as u64)
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.REQUEST_TOO_LARGE",
                    "HTTP request body exceeds the configured byte limit",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            let request_body_bytes = request
                .headers()
                .get(CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .or_else(|| {
                    request
                        .body()
                        .and_then(Body::as_bytes)
                        .map(|bytes| bytes.len() as u64)
                })
                .or_else(|| {
                    artifact_request_body
                        .as_ref()
                        .and_then(|payload| match payload {
                            PayloadRef::Artifact { size_bytes, .. } => Some(*size_bytes),
                            _ => None,
                        })
                })
                .unwrap_or_default();
            let response = client.execute(request).await.map_err(provider_failed)?;
            let status = response.status().as_u16();
            if status == 401
                && auth_enabled
                && auth
                    .and_then(|auth| auth.get("invalidateOnUnauthorized"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                && let Some(cache_key) = oauth_cache_key.as_deref()
            {
                self.oauth_tokens.invalidate(cache_key)?;
            }
            metrics::counter!("flektor_http_request_bytes_total", "binding" => binding_id.to_owned())
                .increment(request_body_bytes);
            if status == 429 || status == 503 {
                metrics::counter!("flektor_http_retry_hints_total", "binding" => binding_id.to_owned())
                    .increment(1);
            }
            let is_redirect = matches!(status, 301 | 302 | 303 | 307 | 308);
            if !follow_redirects || !is_redirect {
                return Ok((response, permits));
            }
            let Some(location) = response
                .headers()
                .get(HeaderLOCATION)
                .and_then(|value| value.to_str().ok())
            else {
                return Ok((response, permits));
            };
            if redirect_count >= redirect_limit {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.REDIRECT_LIMIT",
                    "HTTP redirect hop limit was exceeded",
                )
                .with_kind(ConnectorErrorKind::Policy));
            }
            let next_url = url.join(location).map_err(|_| {
                OperatorError::new(
                    "FLEKTOR.HTTP.REDIRECT_INVALID",
                    "HTTP redirect target is invalid",
                )
                .with_kind(ConnectorErrorKind::Validation)
            })?;
            let next_url = parse_http_url(next_url.as_str())?;
            let authorizer = authorizer.as_ref().ok_or_else(|| {
                OperatorError::new(
                    "FLEKTOR.EGRESS.UNAVAILABLE",
                    "redirect following requires Host egress authorization",
                )
                .with_kind(ConnectorErrorKind::Policy)
            })?;
            let current_authorized = authorized.as_ref().ok_or_else(|| {
                OperatorError::new(
                    "FLEKTOR.EGRESS.UNAVAILABLE",
                    "initial redirect destination was not authorized",
                )
                .with_kind(ConnectorErrorKind::Policy)
            })?;
            let next_authorized = authorizer
                .authorize_redirect(current_authorized, next_url.clone())
                .await
                .map_err(redirect_denied)?;
            let same_origin = url.origin() == next_url.origin();
            if !same_origin {
                auth_enabled = false;
                headers.remove(HeaderAUTHORIZATION);
                headers.remove(COOKIE);
                headers.remove("proxy-authorization");
                headers.remove("x-amz-date");
                headers.remove("x-amz-content-sha256");
                if let Some(name) = auth
                    .and_then(|auth| auth.get("signatureHeader"))
                    .or_else(|| auth.and_then(|auth| auth.get("signature_header")))
                    .and_then(Value::as_str)
                    && let Ok(name) = HeaderHeaderName::from_bytes(name.as_bytes())
                {
                    headers.remove(name);
                }
            }
            if status == 303 && method != Method::HEAD
                || matches!(status, 301 | 302) && method == Method::POST
            {
                method = Method::GET;
                request_body = None;
                artifact_request_body = None;
                body_encoding = None;
                headers.remove(CONTENT_LENGTH);
                headers.remove(CONTENT_TYPE);
                headers.remove(HeaderTRANSFERENCODING);
            }
            url = next_url;
            authorized = Some(next_authorized);
            redirect_count = redirect_count.saturating_add(1);
            metrics::counter!(
                "flektor_http_redirects_total",
                "binding" => binding_id.to_owned(),
                "cross_origin" => (!same_origin).to_string()
            )
            .increment(1);
        }
    }

    async fn multipart_request_body(
        &self,
        mut builder: reqwest::RequestBuilder,
        body: Option<&Value>,
        max_bytes: usize,
    ) -> Result<reqwest::RequestBuilder, OperatorError> {
        let body = body.ok_or_else(|| {
            OperatorError::new(
                "FLEKTOR.HTTP.BODY_INVALID",
                "multipart body must be an object of named parts",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        let parts = body.as_object().ok_or_else(|| {
            OperatorError::new(
                "FLEKTOR.HTTP.BODY_INVALID",
                "multipart body must be an object of named parts",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        let mut form = Form::new();
        let mut body_size = 0usize;
        for (name, value) in parts {
            if name.is_empty()
                || name.len() > 256
                || name.chars().any(char::is_control)
                || name.contains(['"', '\\'])
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.BODY_INVALID",
                    "multipart part name is invalid",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            let values = value
                .as_array()
                .map_or_else(|| vec![value], |values| values.iter().collect());
            for value in values {
                if value.as_object().is_some_and(|value| {
                    value.get("kind").and_then(Value::as_str) == Some("artifact")
                }) {
                    let payload: PayloadRef =
                        serde_json::from_value(value.clone()).map_err(|_| {
                            OperatorError::new(
                                "FLEKTOR.HTTP.BODY_INVALID",
                                "multipart artifact metadata is invalid",
                            )
                            .with_kind(ConnectorErrorKind::Validation)
                        })?;
                    payload.validate()?;
                    let PayloadRef::Artifact {
                        reference,
                        size_bytes,
                        media_type,
                        ..
                    } = payload
                    else {
                        return Err(OperatorError::new(
                            "FLEKTOR.HTTP.BODY_INVALID",
                            "multipart parts must reference artifacts",
                        )
                        .with_kind(ConnectorErrorKind::Validation));
                    };
                    body_size = body_size
                        .checked_add(usize::try_from(size_bytes).map_err(|_| request_too_large())?)
                        .ok_or_else(request_too_large)?;
                    if body_size > max_bytes {
                        return Err(request_too_large());
                    }
                    let store = self.streaming_artifacts.as_ref().ok_or_else(|| {
                        OperatorError::new(
                            "FLEKTOR.HTTP.ARTIFACT_STORE_UNAVAILABLE",
                            "multipart artifact parts require a streaming artifact store",
                        )
                        .with_kind(ConnectorErrorKind::Configuration)
                    })?;
                    let stream = store.open_read(&reference).await?;
                    let stream = bounded_artifact_stream(stream, size_bytes);
                    let mut part = Part::stream_with_length(Body::wrap_stream(stream), size_bytes)
                        .file_name("artifact");
                    if let Some(media_type) = media_type {
                        part = part.mime_str(&media_type).map_err(|_| {
                            OperatorError::new(
                                "FLEKTOR.HTTP.BODY_INVALID",
                                "multipart artifact media type is invalid",
                            )
                            .with_kind(ConnectorErrorKind::Validation)
                        })?;
                    }
                    form = form.part(name.clone(), part);
                } else {
                    let text = scalar_query_value(value).ok_or_else(|| {
                        OperatorError::new(
                            "FLEKTOR.HTTP.BODY_INVALID",
                            "multipart inline parts must be scalar values or artifacts",
                        )
                        .with_kind(ConnectorErrorKind::Validation)
                    })?;
                    body_size = body_size
                        .checked_add(text.len())
                        .ok_or_else(request_too_large)?;
                    if body_size > max_bytes {
                        return Err(request_too_large());
                    }
                    form = form.text(name.clone(), text);
                }
            }
        }
        builder = builder.multipart(form);
        Ok(builder)
    }

    pub fn descriptor(&self) -> Result<ProviderDescriptor, ConnectorError> {
        ProviderDescriptor::from_catalog(&self.catalog)
    }

    fn authorize(&self, capability: &str) -> Result<(), OperatorError> {
        if capability != HTTP_REQUEST_CAPABILITY && capability != HTTP_GRAPHQL_CAPABILITY {
            return Err(OperatorError::capability_missing(capability));
        }
        if !self.allowed.contains(capability) {
            return Err(OperatorError::capability_unauthorized(capability));
        }
        Ok(())
    }

    async fn request(
        &self,
        input: Value,
        deadline: Option<Duration>,
        pinned_addresses: &PinnedAddresses,
        organization: Option<&str>,
    ) -> Result<Value, OperatorError> {
        let binding = input
            .get("resource")
            .and_then(Value::as_str)
            .map(|resource| sha256_hex(resource.as_bytes()))
            .unwrap_or_else(|| "default".into());
        let metrics = HttpRequestMetrics::new(&binding);
        let result = self
            .request_inner(input, deadline, pinned_addresses, organization)
            .await;
        metrics.record(&result);
        result
    }

    async fn request_inner(
        &self,
        input: Value,
        deadline: Option<Duration>,
        pinned_addresses: &PinnedAddresses,
        organization: Option<&str>,
    ) -> Result<Value, OperatorError> {
        // Keep defaults and contract limits aligned with the connector. The
        // provider still performs its own boundary checks below for policies
        // that depend on the concrete transport (redirects, TLS and egress).
        let object = input.as_object().ok_or_else(|| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, "HTTP request must be an object")
                .with_kind(ConnectorErrorKind::Validation)
        })?;
        let binding_id = object
            .get("resource")
            .and_then(Value::as_str)
            .map(|resource| sha256_hex(resource.as_bytes()))
            .unwrap_or_else(|| "default".into());
        let config = connector::parse_request_config(&input.clone()).map_err(|error| {
            let plain_auth = object
                .get("auth")
                .and_then(Value::as_object)
                .is_some_and(|auth| {
                    ["clientId", "clientSecret"]
                        .into_iter()
                        .filter_map(|field| auth.get(field).and_then(Value::as_str))
                        .any(|value| !value.is_empty() && !value.starts_with("@secret."))
                });
            let code = if plain_auth {
                CAPABILITY_SCHEMA_INCOMPATIBLE
            } else {
                CAPABILITY_UNAUTHORIZED
            };
            OperatorError::new(code, error.to_string()).with_kind(ConnectorErrorKind::Validation)
        })?;
        if object
            .get("insecureSkipTlsVerify")
            .and_then(Value::as_bool)
            .is_some_and(|value| value)
        {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.TLS_POLICY",
                "insecureSkipTlsVerify is not permitted by the HTTP provider",
            )
            .with_kind(ConnectorErrorKind::Policy));
        }
        let mut url = parse_http_url(object.get("url").and_then(Value::as_str).unwrap_or(""))?;
        if let Some(query) = object.get("query").and_then(Value::as_object) {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in query {
                match value {
                    Value::Array(values) => {
                        for value in values {
                            let value = scalar_query_value(value).ok_or_else(|| {
                                OperatorError::new(
                                    "FLEKTOR.HTTP.QUERY_VALUE_INVALID",
                                    "HTTP query values must be JSON scalars or arrays of scalars",
                                )
                                .with_kind(ConnectorErrorKind::Validation)
                            })?;
                            pairs.append_pair(key, &value);
                        }
                    }
                    value => {
                        let value = scalar_query_value(value).ok_or_else(|| {
                            OperatorError::new(
                                "FLEKTOR.HTTP.QUERY_VALUE_INVALID",
                                "HTTP query values must be JSON scalars or arrays of scalars",
                            )
                            .with_kind(ConnectorErrorKind::Validation)
                        })?;
                        pairs.append_pair(key, &value);
                    }
                }
            }
        }
        if url.as_str().len() > 8_192 {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.URL_TOO_LARGE",
                "HTTP URL exceeds the configured limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        let method = config.method.trim().to_ascii_uppercase();
        let method = Method::from_bytes(method.as_bytes()).map_err(|_| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, "HTTP method is invalid")
                .with_kind(ConnectorErrorKind::Validation)
        })?;
        let timeout_ms = if config.timeout_ms > 0 {
            config.timeout_ms as u64
        } else {
            30_000
        };
        let request_timeout = bounded_timeout(Duration::from_millis(timeout_ms), deadline)?;
        let max_request_bytes = usize::try_from(config.max_request_bytes).map_err(|_| {
            OperatorError::new(
                "FLEKTOR.HTTP.REQUEST_TOO_LARGE",
                "request maxRequestBytes cannot be represented by the host",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        let body_encoding = config.body_encoding.as_deref();
        let resume_payload = config
            .response
            .as_ref()
            .and_then(|response| response.resume_from.clone())
            .map(|value| {
                serde_json::from_value::<PayloadRef>(value).map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.RANGE_INVALID",
                        "HTTP resume artifact metadata is invalid",
                    )
                    .with_kind(ConnectorErrorKind::Validation)
                })
            })
            .transpose()?;
        if let Some(payload) = &resume_payload {
            payload.validate()?;
            if !matches!(payload, PayloadRef::Artifact { .. }) {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RANGE_INVALID",
                    "HTTP resume source must be an artifact",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
        }
        let artifact_body = object
            .get("body")
            .and_then(Value::as_object)
            .filter(|body| body.get("kind").and_then(Value::as_str) == Some("artifact"))
            .map(|_| {
                serde_json::from_value::<PayloadRef>(object["body"].clone()).map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.BODY_INVALID",
                        "HTTP artifact request metadata is invalid",
                    )
                    .with_kind(ConnectorErrorKind::Validation)
                })
            })
            .transpose()?;
        if let Some(payload) = &artifact_body {
            payload.validate()?;
            if body_encoding.is_some() {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.BODY_ENCODING",
                    "artifact request bodies do not use bodyEncoding",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            let PayloadRef::Artifact { size_bytes, .. } = payload else {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.BODY_INVALID",
                    "HTTP request body must reference an artifact",
                )
                .with_kind(ConnectorErrorKind::Validation));
            };
            if *size_bytes > config.max_request_bytes {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.REQUEST_TOO_LARGE",
                    "HTTP request body exceeds the configured byte limit",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
        }
        let mut headers = object
            .get("headers")
            .and_then(Value::as_object)
            .map(header_map)
            .transpose()?;
        if let Some(cookies) = object.get("cookies").and_then(Value::as_object) {
            if headers.is_none() {
                headers = Some(HeaderMap::new());
            }
            let mut cookie_values = Vec::with_capacity(cookies.len());
            for (name, value) in cookies {
                let Some(value) = value.as_str() else {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.COOKIE_INVALID",
                        "HTTP cookie names and values must be strings",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                };
                if name.is_empty()
                    || !name.bytes().all(is_http_token_byte)
                    || !value.bytes().all(is_cookie_value_byte)
                {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.COOKIE_INVALID",
                        "HTTP cookie names or values are invalid",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
                cookie_values.push(format!("{name}={value}"));
            }
            let headers = headers.as_mut().ok_or_else(|| {
                OperatorError::new(
                    "FLEKTOR.HTTP.COOKIE_INVALID",
                    "HTTP cookie header could not be prepared",
                )
                .with_kind(ConnectorErrorKind::Validation)
            })?;
            if !headers.contains_key(COOKIE) {
                let value = HeaderValue::from_str(&cookie_values.join("; ")).map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.COOKIE_INVALID",
                        "HTTP cookie header is invalid",
                    )
                    .with_kind(ConnectorErrorKind::Validation)
                })?;
                headers.insert(COOKIE, value);
            }
        }
        if let Some(PayloadRef::Artifact {
            media_type: Some(media_type),
            ..
        }) = &artifact_body
            && !headers
                .as_ref()
                .is_some_and(|headers| headers.contains_key(CONTENT_TYPE))
        {
            headers.get_or_insert_with(HeaderMap::new).insert(
                CONTENT_TYPE,
                HeaderValue::from_str(media_type).map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.BODY_INVALID",
                        "HTTP artifact media type is invalid",
                    )
                    .with_kind(ConnectorErrorKind::Validation)
                })?,
            );
        }
        if let Some(PayloadRef::Artifact { size_bytes, .. }) = &artifact_body {
            let expected = HeaderValue::from_str(&size_bytes.to_string()).map_err(|_| {
                OperatorError::new("FLEKTOR.HTTP.BODY_INVALID", "HTTP artifact size is invalid")
                    .with_kind(ConnectorErrorKind::Validation)
            })?;
            let headers = headers.get_or_insert_with(HeaderMap::new);
            if headers
                .get(CONTENT_LENGTH)
                .is_some_and(|value| value != expected)
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.BODY_INVALID",
                    "HTTP content-length does not match artifact metadata",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            headers.insert(CONTENT_LENGTH, expected);
        }
        if let Some(PayloadRef::Artifact { size_bytes, .. }) = &resume_payload {
            if *size_bytes
                > config
                    .response
                    .as_ref()
                    .map_or(0, |response| response.max_bytes)
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RANGE_INVALID",
                    "HTTP resume source exceeds the response byte limit",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            let range = HeaderValue::from_str(&format!("bytes={size_bytes}-")).map_err(|_| {
                OperatorError::new("FLEKTOR.HTTP.RANGE_INVALID", "HTTP resume range is invalid")
                    .with_kind(ConnectorErrorKind::Validation)
            })?;
            let headers = headers.get_or_insert_with(HeaderMap::new);
            if headers.get(HeaderRANGE).is_some_and(|value| value != range) {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RANGE_INVALID",
                    "HTTP Range header conflicts with resume metadata",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            headers.insert(HeaderRANGE, range);
            let validator = config
                .response
                .as_ref()
                .and_then(|response| response.resume_validator.as_deref())
                .ok_or_else(|| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.RANGE_INVALID",
                        "HTTP resume validator is required",
                    )
                    .with_kind(ConnectorErrorKind::Validation)
                })?;
            let validator = HeaderValue::from_str(validator).map_err(|_| {
                OperatorError::new(
                    "FLEKTOR.HTTP.RANGE_INVALID",
                    "HTTP resume validator is invalid",
                )
                .with_kind(ConnectorErrorKind::Validation)
            })?;
            headers.insert(HeaderIFRANGE, validator);
        }
        if !headers
            .as_ref()
            .is_some_and(|headers| headers.contains_key(CONTENT_TYPE))
            && let Some(content_type) = match body_encoding {
                Some("text") => Some("text/plain; charset=utf-8"),
                Some("form") => Some("application/x-www-form-urlencoded"),
                Some("base64") => Some("application/octet-stream"),
                Some("json") => Some("application/json"),
                None if artifact_body.is_none()
                    && object.get("body").is_some_and(|body| !body.is_string()) =>
                {
                    Some("application/json")
                }
                _ => None,
            }
        {
            headers
                .get_or_insert_with(HeaderMap::new)
                .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        }
        if resume_payload.is_some()
            || config.response.as_ref().is_some_and(|response| {
                response.response_as.as_deref() == Some("artifact")
                    || response.mode.as_deref() == Some("artifact")
            })
        {
            let headers = headers.get_or_insert_with(HeaderMap::new);
            let identity = HeaderValue::from_static("identity");
            if headers
                .get(HeaderACCEPTENCODING)
                .is_some_and(|value| value != identity)
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RANGE_INVALID",
                    "HTTP artifact downloads require identity content encoding",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            headers.insert(HeaderACCEPTENCODING, identity);
        }
        if let Some(headers) = &headers {
            validate_request_headers(headers)?;
        }
        let clients = self.client_session(pinned_addresses, &binding_id);
        if config
            .pagination
            .as_ref()
            .is_some_and(|pagination| !matches!(pagination.strategy.as_str(), "" | "none"))
        {
            return self
                .request_paginated(
                    url,
                    method,
                    headers.unwrap_or_default(),
                    object.get("body"),
                    body_encoding,
                    artifact_body.as_ref(),
                    max_request_bytes,
                    request_timeout,
                    &config,
                    pinned_addresses,
                    &clients,
                    object.get("auth").and_then(Value::as_object),
                    organization,
                    deadline,
                    &binding_id,
                )
                .await;
        }
        let (response, _destination_permits) = self
            .send_request(
                url,
                method,
                headers.unwrap_or_default(),
                object.get("body"),
                body_encoding,
                artifact_body.as_ref(),
                max_request_bytes,
                request_timeout,
                config.follow_redirects,
                config.max_redirects,
                pinned_addresses,
                None,
                &clients,
                object.get("auth").and_then(Value::as_object),
                organization,
                deadline,
                &binding_id,
            )
            .await?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get(HeaderRETRYAFTER)
            .and_then(|value| value.to_str().ok());
        if let Some(error) = retry_after_error(status, retry_after) {
            return Err(error);
        }
        let mut headers = BTreeMap::new();
        for (name, value) in response.headers() {
            if let Ok(value) = value.to_str() {
                headers
                    .entry(name.as_str().to_ascii_lowercase())
                    .or_insert_with(Vec::new)
                    .push(value.to_owned());
            }
        }
        let max_bytes = response_max_bytes(object)?;
        let response_config = config.response.as_ref();
        let response_as = response_config.and_then(|response| response.response_as.as_deref());
        let threshold = response_config
            .map(|response| response.artifact_threshold_bytes)
            .unwrap_or(1024 * 1024);
        let force_artifact = response_as == Some("artifact")
            || resume_payload.is_some()
            || response_config.is_some_and(|response| response.mode.as_deref() == Some("artifact"));
        let body = if status == 304 {
            Value::Null
        } else {
            self.read_response_body(
                response,
                status,
                max_bytes,
                threshold,
                response_as,
                force_artifact,
                resume_payload.as_ref(),
                &binding_id,
            )
            .await?
        };
        Ok(json!({
            "statusCode": status,
            "headers": headers,
            "body": body
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn request_paginated(
        &self,
        url: Url,
        method: Method,
        headers: HeaderMap,
        body: Option<&Value>,
        body_encoding: Option<&str>,
        artifact_body: Option<&PayloadRef>,
        max_request_bytes: usize,
        timeout: Duration,
        config: &ConfigHttpConfig,
        pinned_addresses: &PinnedAddresses,
        clients: &PinnedClientSession<'_>,
        auth: Option<&Map<String, Value>>,
        organization: Option<&str>,
        deadline: Option<Duration>,
        binding_id: &str,
    ) -> Result<Value, OperatorError> {
        let mut upload_session = None;
        let result = async {
        let pagination = config.pagination.as_ref().ok_or_else(pagination_failed)?;
        let response_policy = config.response.as_ref();
        let response_limit = response_policy
            .map(|response| response.max_bytes)
            .unwrap_or(DEFAULT_RESPONSE_MAX_BYTES as u64);
        let max_bytes = usize::try_from(pagination.max_bytes.min(response_limit))
            .map_err(|_| pagination_failed())?;
        let threshold = response_policy
            .map(|response| response.artifact_threshold_bytes)
            .unwrap_or(1024 * 1024);
        let force_artifact = response_policy.is_some_and(|response| {
            response.mode.as_deref() == Some("artifact")
                || response.response_as.as_deref() == Some("artifact")
        });
        let store = self.streaming_artifacts.as_ref();
        if force_artifact && store.is_none() {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.ARTIFACT_STORE_UNAVAILABLE",
                "HTTP pagination requires a streaming artifact store",
            )
            .with_kind(ConnectorErrorKind::Configuration));
        }
        upload_session = if force_artifact {
            Some(
                store
                    .ok_or_else(pagination_failed)?
                    .begin_upload(Some("application/json".into()), None)
                    .await?,
            )
        } else {
            None
        };
        if let (Some(store), Some(session)) = (store, upload_session.as_ref()) {
            store.write_part(session, b"[").await?;
        }

        let authorizer = self.egress_authorizer.as_ref().map(|authorizer| {
            authorizer
                .snapshot_for_invocation()
                .unwrap_or_else(|| Arc::clone(authorizer))
        });
        let initial_origin = url.origin();
        let mut current_url = url;
        let mut current_method = method;
        let mut current_body = body.cloned();
        let mut current_artifact_body = artifact_body.cloned();
        let mut current_body_encoding = body_encoding;
        let mut accumulated_items = Vec::new();
        let mut item_count = 0u64;
        let mut aggregate_size = 2usize;
        let mut response_bytes = 0usize;
        let mut page_index = 0u32;
        let mut final_status: u16;
        let mut final_headers = BTreeMap::new();

        loop {
            let preauthorized = if page_index == 0 {
                None
            } else {
                let authorizer = authorizer.as_ref().ok_or_else(|| {
                    OperatorError::new(
                        "FLEKTOR.EGRESS.UNAVAILABLE",
                        "HTTP pagination requires Host egress authorization",
                    )
                    .with_kind(ConnectorErrorKind::Policy)
                })?;
                Some(
                    authorizer
                        .authorize(EgressRequest::new(
                            current_url.clone(),
                            current_method.as_str(),
                        ))
                        .await
                        .map_err(redirect_denied)?,
                )
            };
            let (response, _destination_permits) = self
                .send_request(
                    current_url.clone(),
                    current_method.clone(),
                    headers.clone(),
                    current_body.as_ref(),
                    current_body_encoding,
                    current_artifact_body.as_ref(),
                    max_request_bytes,
                    timeout,
                    config.follow_redirects,
                    config.max_redirects,
                    pinned_addresses,
                    preauthorized,
                    clients,
                    auth,
                    organization,
                    deadline,
                    binding_id,
                )
                .await?;
            final_status = response.status().as_u16();
            let retry_after = response
                .headers()
                .get(HeaderRETRYAFTER)
                .and_then(|value| value.to_str().ok());
            if let Some(error) = retry_after_error(final_status, retry_after) {
                return Err(error);
            }
            if response_policy.is_some_and(|policy| policy.fail_on.contains(&final_status)) {
                let mut error = OperatorError::new(
                    "FLEKTOR.HTTP.STATUS",
                    "HTTP pagination returned a configured failure status",
                );
                error.kind = if final_status == 408 || final_status >= 500 {
                    ConnectorErrorKind::Transient
                } else {
                    ConnectorErrorKind::Terminal
                };
                error
                    .details
                    .insert("statusCode".into(), Value::from(final_status));
                return Err(error);
            }
            final_headers.clear();
            for (name, value) in response.headers() {
                if let Ok(value) = value.to_str() {
                    final_headers
                        .entry(name.as_str().to_ascii_lowercase())
                        .or_insert_with(Vec::new)
                        .push(value.to_owned());
                }
            }
            if final_status == 304 {
                if let (Some(store), Some(session)) = (store, upload_session.as_ref()) {
                    let _ = store.abort_upload(session).await;
                }
                return Ok(
                    json!({"statusCode": final_status, "headers": final_headers, "body": null}),
                );
            }
            let remaining = max_bytes.saturating_sub(response_bytes);
            let page_body = read_bounded_body(response, remaining).await?;
            response_bytes = response_bytes.saturating_add(page_body.len());
            if response_bytes > max_bytes {
                return Err(pagination_failed());
            }
            let page_json: Value = serde_json::from_slice(&page_body).map_err(|_| {
                OperatorError::new(
                    "FLEKTOR.HTTP.PAGINATION_JSON_INVALID",
                    "HTTP pagination response is not valid JSON",
                )
                .with_kind(ConnectorErrorKind::Validation)
            })?;
            let page_items = pagination_items(&page_json, pagination.items_pointer.as_deref())?;
            if item_count.saturating_add(page_items.len() as u64) > pagination.max_items {
                return Err(pagination_failed());
            }
            for item in page_items {
                let item_bytes = serde_json::to_vec(item).map_err(|_| pagination_failed())?;
                let next_size = aggregate_size
                    .saturating_add(usize::from(item_count > 0))
                    .saturating_add(item_bytes.len());
                if next_size > max_bytes {
                    return Err(pagination_failed());
                }
                if upload_session.is_none() && (force_artifact || next_size as u64 > threshold) {
                    let Some(store) = store else {
                        return Err(OperatorError::new(
                            "FLEKTOR.HTTP.ARTIFACT_STORE_UNAVAILABLE",
                            "large paginated HTTP response requires a streaming artifact store",
                        )
                        .with_kind(ConnectorErrorKind::Configuration));
                    };
                    let session = store
                        .begin_upload(Some("application/json".into()), None)
                        .await?;
                    store.write_part(&session, b"[").await?;
                    for (index, accumulated) in accumulated_items.iter().enumerate() {
                        if index > 0 {
                            store.write_part(&session, b",").await?;
                        }
                        let encoded =
                            serde_json::to_vec(accumulated).map_err(|_| pagination_failed())?;
                        store.write_part(&session, &encoded).await?;
                    }
                    accumulated_items.clear();
                    upload_session = Some(session);
                }
                if let (Some(store), Some(session)) = (store, upload_session.as_ref()) {
                    if item_count > 0 {
                        store.write_part(session, b",").await?;
                    }
                    store.write_part(session, &item_bytes).await?;
                } else {
                    accumulated_items.push(item.clone());
                }
                item_count = item_count.saturating_add(1);
                aggregate_size = next_size;
            }
            page_index = page_index.saturating_add(1);
            let next_url = pagination_next_url(
                pagination,
                &final_headers,
                &page_json,
                &current_url,
                page_index,
                page_items.len(),
            )?;
            let Some(next_url) = next_url else {
                break;
            };
            if page_index >= pagination.max_pages || next_url.origin() != initial_origin {
                return Err(pagination_failed());
            }
            current_url = next_url;
            current_method = Method::GET;
            current_body = None;
            current_artifact_body = None;
            current_body_encoding = None;
        }

        let body = if let (Some(store), Some(session)) = (store, upload_session.as_ref()) {
            store.write_part(session, b"]").await?;
            serde_json::to_value(store.finish_upload(session, None).await?).map_err(|_| {
                OperatorError::new(
                    CAPABILITY_PROVIDER_FAILED,
                    "HTTP pagination artifact metadata could not be serialized",
                )
                .with_kind(ConnectorErrorKind::Integrity)
            })?
        } else {
            Value::Array(accumulated_items)
        };
        metrics::counter!("flektor_http_response_bytes_total", "binding" => binding_id.to_owned())
            .increment(response_bytes as u64);
        Ok(json!({"statusCode": final_status, "headers": final_headers, "body": body}))
        }
        .await;
        if result.is_err()
            && let (Some(store), Some(session)) =
                (self.streaming_artifacts.as_ref(), upload_session.as_ref())
        {
            let _ = store.abort_upload(session).await;
        }
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Response decoding needs independent size limits, response mode, resume metadata, and binding scope."
    )]
    async fn read_response_body(
        &self,
        mut response: reqwest::Response,
        status: u16,
        max_bytes: usize,
        threshold_bytes: u64,
        response_as: Option<&str>,
        force_artifact: bool,
        resume_from: Option<&PayloadRef>,
        binding_id: &str,
    ) -> Result<Value, OperatorError> {
        let mut session = None;
        let result = async {
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let content_length = response.content_length();
        let resume_source = if status == 206 { resume_from } else { None };
        let resume_size = match resume_source {
            Some(PayloadRef::Artifact { size_bytes, .. }) => *size_bytes,
            _ => 0,
        };
        if let Some(PayloadRef::Artifact { size_bytes, .. }) = resume_source {
            let content_range = response
                .headers()
                .get(HeaderCONTENTRANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(parse_content_range);
            if content_range.is_none_or(|range| range.start != *size_bytes) {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RANGE_INVALID",
                    "HTTP partial response does not continue the requested artifact range",
                )
                .with_kind(ConnectorErrorKind::Integrity));
            }
        }
        let expected_range_bytes = if status == 206 && resume_source.is_some() {
            response
                .headers()
                .get(HeaderCONTENTRANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(parse_content_range)
                .map(|range| range.end - range.start + 1)
        } else {
            None
        };
        if expected_range_bytes.is_some_and(|expected| {
            content_length.is_some_and(|actual| actual != expected)
        }) {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.RANGE_INVALID",
                "HTTP partial response length does not match its range metadata",
            )
            .with_kind(ConnectorErrorKind::Integrity));
        }
        if resume_size > max_bytes as u64
            || content_length
                .is_some_and(|size| size.saturating_add(resume_size) > max_bytes as u64)
        {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
                "HTTP response exceeds the configured byte limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        let should_upload = force_artifact
            || (response_as.is_none()
                && content_length.is_some_and(|size| size > threshold_bytes));
        let store = self.streaming_artifacts.as_ref();
        if should_upload && store.is_none() {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.ARTIFACT_STORE_UNAVAILABLE",
                "HTTP response requires a streaming artifact store",
            )
            .with_kind(ConnectorErrorKind::Configuration));
        }
        session = if should_upload {
            Some(
                store
                    .ok_or_else(|| {
                        OperatorError::new(
                            "FLEKTOR.HTTP.ARTIFACT_STORE_UNAVAILABLE",
                            "HTTP response requires a streaming artifact store",
                        )
                    })?
                    .begin_upload(
                        content_type.clone().or_else(|| match resume_from {
                            Some(PayloadRef::Artifact { media_type, .. }) => media_type.clone(),
                            _ => None,
                        }),
                        content_length.map(|size| size.saturating_add(resume_size)),
                    )
                    .await?,
            )
        } else {
            None
        };
        let mut total = 0usize;
        if let (
            Some(PayloadRef::Artifact {
                reference,
                size_bytes,
                ..
            }),
            Some(store),
            Some(session),
        ) = (resume_source, store, session.as_ref())
        {
            if *size_bytes > max_bytes as u64 {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
                    "resumed HTTP artifact exceeds the configured byte limit",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            let mut stream = store.open_read(reference).await?;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                total = total.saturating_add(chunk.len());
                if total > max_bytes || total as u64 > *size_bytes {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.RANGE_INVALID",
                        "HTTP resume artifact size does not match its metadata",
                    )
                    .with_kind(ConnectorErrorKind::Integrity));
                }
                store.write_part(session, &chunk).await?;
            }
            if total as u64 != *size_bytes {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RANGE_INVALID",
                    "HTTP resume artifact size does not match its metadata",
                )
                .with_kind(ConnectorErrorKind::Integrity));
            }
        }
        let mut body = Vec::new();
        let mut received_range_bytes = 0u64;
        while let Some(chunk) = response.chunk().await.map_err(provider_failed)? {
            received_range_bytes = received_range_bytes.saturating_add(chunk.len() as u64);
            total = total.checked_add(chunk.len()).ok_or_else(|| {
                OperatorError::new(
                    "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
                    "HTTP response exceeds the configured byte limit",
                )
                .with_kind(ConnectorErrorKind::Validation)
            })?;
            if total > max_bytes {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
                    "HTTP response exceeds the configured byte limit",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if session.is_none() && response_as.is_none() && total as u64 > threshold_bytes {
                let Some(store) = store else {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.ARTIFACT_STORE_UNAVAILABLE",
                        "large HTTP response requires a streaming artifact store",
                    )
                    .with_kind(ConnectorErrorKind::Configuration));
                };
                let started = store
                    .begin_upload(content_type.clone(), content_length)
                    .await?;
                if !body.is_empty()
                    && let Err(error) = store.write_part(&started, &body).await
                {
                    let _ = store.abort_upload(&started).await;
                    return Err(error);
                }
                session = Some(started);
                body.clear();
            }
            if let (Some(store), Some(session)) = (store, session.as_ref()) {
                store.write_part(session, &chunk).await?;
            } else {
                body.extend_from_slice(&chunk);
            }
        }
        if expected_range_bytes.is_some_and(|expected| received_range_bytes != expected) {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.RANGE_INVALID",
                "HTTP partial response length does not match its range metadata",
            )
            .with_kind(ConnectorErrorKind::Integrity));
        }
        if let (Some(store), Some(session)) = (store, session.as_ref()) {
            let payload = store.finish_upload(session, None).await?;
            metrics::counter!("flektor_http_response_bytes_total", "binding" => binding_id.to_owned())
                .increment(total as u64);
            return serde_json::to_value(payload).map_err(|_| {
                OperatorError::new(
                    CAPABILITY_PROVIDER_FAILED,
                    "HTTP artifact metadata could not be serialized",
                )
                .with_kind(ConnectorErrorKind::Integrity)
            });
        }
        metrics::counter!("flektor_http_response_bytes_total", "binding" => binding_id.to_owned())
            .increment(total as u64);
        decode_body(&body, response_as, content_type.as_deref())
        }
        .await;
        if result.is_err()
            && let (Some(store), Some(session)) =
                (self.streaming_artifacts.as_ref(), session.as_ref())
        {
            let _ = store.abort_upload(session).await;
        }
        result
    }

    async fn graphql(
        &self,
        input: Value,
        deadline: Option<Duration>,
        pinned_addresses: &PinnedAddresses,
        organization: Option<&str>,
    ) -> Result<Value, OperatorError> {
        let object = input.as_object().ok_or_else(|| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, "GraphQL request must be an object")
                .with_kind(ConnectorErrorKind::Validation)
        })?;
        let endpoint =
            parse_http_url(object.get("endpoint").and_then(Value::as_str).unwrap_or(""))?;
        let binding_id = object
            .get("resource")
            .and_then(Value::as_str)
            .map(|resource| sha256_hex(resource.as_bytes()))
            .unwrap_or_else(|| "default".into());
        let clients = self.client_session(pinned_addresses, &binding_id);
        let client = clients.client_for_url(&endpoint)?;
        let mut payload = Map::new();
        if let Some(document) = object.get("document").and_then(Value::as_str) {
            payload.insert("query".into(), Value::String(document.to_owned()));
        }
        if let Some(name) = object.get("operationName").cloned() {
            payload.insert("operationName".into(), name);
        }
        if let Some(variables) = object.get("variables").cloned() {
            payload.insert("variables".into(), variables);
        }
        if let Some(query) = object.get("persistedQuery") {
            payload.insert("extensions".into(), json!({"persistedQuery": query}));
        }
        let mut builder = client.post(endpoint).json(&payload);
        if let Some(deadline) = deadline {
            builder = builder.timeout(deadline);
        }
        let mut oauth_cache_key = None;
        if let Some(auth) = object.get("auth").and_then(Value::as_object) {
            let egress_authorizer = self.egress_authorizer.as_ref().map(|authorizer| {
                authorizer
                    .snapshot_for_invocation()
                    .unwrap_or_else(|| Arc::clone(authorizer))
            });
            let auth_context = AuthContext::new(
                &clients,
                self.secrets.as_ref(),
                organization,
                deadline,
                &self.oauth_tokens,
                egress_authorizer.as_deref(),
            );
            let (authenticated, cache_key) = apply_auth(&auth_context, builder, auth).await?;
            builder = authenticated;
            oauth_cache_key = cache_key;
        }
        let response = builder.send().await.map_err(provider_failed)?;
        if response.status().as_u16() == 401
            && object
                .get("auth")
                .and_then(Value::as_object)
                .and_then(|auth| auth.get("invalidateOnUnauthorized"))
                .and_then(Value::as_bool)
                .unwrap_or(false)
            && let Some(cache_key) = oauth_cache_key.as_deref()
        {
            self.oauth_tokens.invalidate(cache_key)?;
        }
        let max_bytes = response_max_bytes(object)?;
        let body = serde_json::from_slice::<Value>(&read_bounded_body(response, max_bytes).await?)
            .map_err(|error| {
                OperatorError::new(CAPABILITY_PROVIDER_FAILED, error.to_string())
                    .with_kind(ConnectorErrorKind::Transient)
            })?;
        Ok(body)
    }

    async fn request_with_context(
        &self,
        context: HttpInvocationContext,
        request: HttpRequest,
        pinned_addresses: &PinnedAddresses,
        organization: Option<&str>,
    ) -> Result<HttpResponse, OperatorError> {
        if context.hermetic {
            return Err(OperatorError::new(
                "FLEKTOR.EGRESS.DENIED",
                "network egress is denied for a hermetic activity",
            )
            .with_kind(ConnectorErrorKind::Policy));
        }
        let deadline = context
            .deadline_unix_ms
            .map(remaining_deadline)
            .transpose()?;
        let output = self
            .request(
                serde_json::to_value(request).map_err(|_error| {
                    OperatorError::invalid(format!("HTTP request: {error}", error = "<redacted>"))
                })?,
                deadline,
                pinned_addresses,
                organization,
            )
            .await?;
        serde_json::from_value(output).map_err(|error| {
            OperatorError::new(
                CAPABILITY_PROVIDER_FAILED,
                format!("HTTP response: {error}"),
            )
            .with_kind(ConnectorErrorKind::Integrity)
        })
    }

    async fn graphql_with_context(
        &self,
        context: HttpInvocationContext,
        request: GraphqlRequest,
        pinned_addresses: &PinnedAddresses,
        organization: Option<&str>,
    ) -> Result<Value, OperatorError> {
        if context.hermetic {
            return Err(OperatorError::new(
                "FLEKTOR.EGRESS.DENIED",
                "network egress is denied for a hermetic activity",
            )
            .with_kind(ConnectorErrorKind::Policy));
        }
        let deadline = context
            .deadline_unix_ms
            .map(remaining_deadline)
            .transpose()?;
        self.graphql(
            serde_json::to_value(request).map_err(|_error| {
                OperatorError::invalid(format!("GraphQL request: {error}", error = "<redacted>"))
            })?,
            deadline,
            pinned_addresses,
            organization,
        )
        .await
    }
}

fn pagination_items<'a>(
    response: &'a Value,
    items_pointer: Option<&str>,
) -> Result<&'a [Value], OperatorError> {
    let items = match items_pointer {
        Some(pointer) => response.pointer(pointer).ok_or_else(|| {
            OperatorError::new(
                "FLEKTOR.HTTP.PAGINATION_ITEMS_INVALID",
                "HTTP pagination response does not contain the configured items path",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?,
        None => response,
    };
    items.as_array().map(Vec::as_slice).ok_or_else(|| {
        OperatorError::new(
            "FLEKTOR.HTTP.PAGINATION_ITEMS_INVALID",
            "HTTP pagination response items must be an array",
        )
        .with_kind(ConnectorErrorKind::Validation)
    })
}

#[derive(Clone, Copy)]
struct ContentRange {
    start: u64,
    end: u64,
}

fn parse_content_range(value: &str) -> Option<ContentRange> {
    let (range, complete_length) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    let start = start.parse::<u64>().ok()?;
    let end = end.parse::<u64>().ok()?;
    let range_length = end.checked_sub(start)?.checked_add(1)?;
    if complete_length != "*"
        && complete_length
            .parse::<u64>()
            .ok()
            .is_none_or(|complete_length| complete_length <= end)
    {
        return None;
    }
    (range_length > 0).then_some(ContentRange { start, end })
}

fn pagination_next_url(
    pagination: &ConfigPaginationConfig,
    headers: &BTreeMap<String, Vec<String>>,
    response: &Value,
    current_url: &Url,
    page_index: u32,
    item_count: usize,
) -> Result<Option<Url>, OperatorError> {
    let next = match pagination.strategy.as_str() {
        "link_header" => {
            let Some(links) = headers.get("link") else {
                return Ok(None);
            };
            let target = links
                .iter()
                .flat_map(|value| value.split(','))
                .find_map(|link| {
                    let (target, parameters) = link.trim().split_once('>')?;
                    let parameters = parameters.to_ascii_lowercase();
                    (target.starts_with('<')
                        && (parameters.contains("rel=\"next\"") || parameters.contains("rel=next")))
                    .then(|| target.trim_start_matches('<').to_owned())
                });
            target.map(|target| current_url.join(&target))
        }
        "cursor" => {
            let pointer = pagination
                .next_pointer
                .as_deref()
                .ok_or_else(pagination_failed)?;
            let Some(value) = response.pointer(pointer) else {
                return Ok(None);
            };
            if value.is_null() || value.as_str().is_some_and(str::is_empty) {
                return Ok(None);
            }
            let cursor = scalar_query_value(value).ok_or_else(pagination_failed)?;
            let parameter = pagination
                .cursor_parameter
                .as_deref()
                .ok_or_else(pagination_failed)?;
            let mut url = current_url.clone();
            set_query_parameter(&mut url, parameter, &cursor);
            return Ok(Some(url));
        }
        "next_url_in_body" => {
            let pointer = pagination
                .next_pointer
                .as_deref()
                .ok_or_else(pagination_failed)?;
            let Some(value) = response.pointer(pointer) else {
                return Ok(None);
            };
            let Some(value) = value.as_str().filter(|value| !value.is_empty()) else {
                return Ok(None);
            };
            Some(current_url.join(value))
        }
        "page_number" => {
            let page_size = pagination.page_size.unwrap_or(100) as usize;
            if item_count < page_size {
                return Ok(None);
            }
            let parameter = pagination.page_parameter.as_deref().unwrap_or("page");
            let mut url = current_url.clone();
            set_query_parameter(
                &mut url,
                parameter,
                &(page_index.saturating_add(1)).to_string(),
            );
            return Ok(Some(url));
        }
        "offset" => {
            let page_size = pagination.page_size.unwrap_or(100) as usize;
            if item_count < page_size {
                return Ok(None);
            }
            let parameter = pagination.offset_parameter.as_deref().unwrap_or("offset");
            let offset = current_url
                .query_pairs()
                .find(|(name, _)| name == parameter)
                .and_then(|(_, value)| value.parse::<u64>().ok())
                .unwrap_or(0);
            let next_offset = offset.saturating_add(item_count as u64);
            let mut url = current_url.clone();
            set_query_parameter(&mut url, parameter, &next_offset.to_string());
            return Ok(Some(url));
        }
        _ => return Ok(None),
    };
    next.map(|result| {
        result
            .map_err(|_| pagination_failed())
            .and_then(|url| parse_http_url(url.as_str()))
    })
    .transpose()
}

fn set_query_parameter(url: &mut Url, name: &str, value: &str) {
    let retained = url
        .query_pairs()
        .filter(|(key, _)| key != name)
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    url.set_query(None);
    let mut query = url.query_pairs_mut();
    query.extend_pairs(retained.iter());
    query.append_pair(name, value);
}

fn pagination_failed() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.HTTP.PAGINATION_LIMIT",
        "HTTP pagination exceeded its configured limits or returned an invalid page",
    )
    .with_kind(ConnectorErrorKind::Validation)
}

fn request_too_large() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.HTTP.REQUEST_TOO_LARGE",
        "HTTP request body exceeds the configured byte limit",
    )
    .with_kind(ConnectorErrorKind::Validation)
}

fn is_http_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn is_cookie_value_byte(byte: u8) -> bool {
    byte == 0x21
        || (0x23..=0x2b).contains(&byte)
        || (0x2d..=0x3a).contains(&byte)
        || (0x3c..=0x5b).contains(&byte)
        || (0x5d..=0x7e).contains(&byte)
}

fn bounded_artifact_stream(
    stream: ArtifactReadStream,
    expected_size: u64,
) -> impl futures::Stream<Item = Result<Bytes, io::Error>> + Send {
    StreamTryUnfold((stream, 0u64), move |(mut stream, written)| async move {
        match stream.next().await {
            Some(Ok(chunk)) => {
                let next = written
                    .checked_add(chunk.len() as u64)
                    .ok_or_else(|| io::Error::other("artifact request size is invalid"))?;
                if next > expected_size {
                    return Err(io::Error::other("artifact request size is invalid"));
                }
                Ok(Some((Bytes::from(chunk), (stream, next))))
            }
            Some(Err(_)) => Err(io::Error::other("artifact request stream failed")),
            None if written == expected_size => Ok(None),
            None => Err(io::Error::other("artifact request size is invalid")),
        }
    })
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
fn redirect_denied(error: EgressError) -> OperatorError {
    OperatorError::new("FLEKTOR.EGRESS.DENIED", error.to_string())
        .with_kind(ConnectorErrorKind::Policy)
}

fn signing_unavailable() -> OperatorError {
    OperatorError::new(
        CAPABILITY_SCHEMA_INCOMPATIBLE,
        "HTTP signing configuration is unavailable",
    )
    .with_kind(ConnectorErrorKind::Validation)
}

#[async_trait]
impl HttpInfrastructure for HttpProvider {
    async fn request(
        &self,
        context: HttpInvocationContext,
        request: HttpRequest,
    ) -> Result<HttpResponse, OperatorError> {
        self.request_with_context(context, request, &PinnedAddresses::default(), None)
            .await
    }

    async fn graphql(
        &self,
        context: HttpInvocationContext,
        request: GraphqlRequest,
    ) -> Result<Value, OperatorError> {
        self.graphql_with_context(context, request, &PinnedAddresses::default(), None)
            .await
    }
}

impl HttpProvider {
    pub fn into_capability_provider(self) -> Result<CapabilityInvokerProvider, ConnectorError> {
        CapabilityInvokerProvider::new(self.catalog.clone(), Arc::new(self))
    }
}

#[async_trait]
impl CapabilityInvoker for HttpProvider {
    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        self.catalog.capability(capability)
    }

    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        self.authorize(capability).ok().map(|()| 64)
    }

    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.authorize(capability)?;
        invoke_typed(
            self,
            capability,
            HttpInvocationContext {
                deadline_unix_ms: None,
                hermetic: false,
            },
            PinnedAddresses::default(),
            input,
            None,
        )
        .await
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.authorize(&request.capability)?;
        let pinned_addresses = PinnedAddresses::from_metadata(&request.context.metadata)
            .map_err(PinnedClientSession::map_metadata_error)?;
        let organization = request
            .context
            .metadata
            .get("organizationId")
            .and_then(Value::as_str);
        invoke_typed(
            self,
            &request.capability,
            HttpInvocationContext {
                deadline_unix_ms: request.context.deadline_unix_ms,
                hermetic: request.context.hermetic,
            },
            pinned_addresses,
            request.input,
            organization,
        )
        .await
    }

    async fn invoke_required(
        &self,
        requirement: &CapabilityRequirement,
        input: Value,
    ) -> Result<Value, OperatorError> {
        requirement
            .validate()
            .map_err(|error| OperatorError::new(CAPABILITY_INVALID, error.to_string()))?;
        requirement.validate_catalog_digest()?;
        self.invoke(&requirement.name, input).await
    }
}

use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
use reqwest::header::AUTHORIZATION as HeaderAUTHORIZATION;
use reqwest::header::CONTENT_TYPE as HeaderCONTENTTYPE;
use reqwest::header::HeaderMap as HeaderHeaderMap;
use reqwest::header::HeaderName as HeaderHeaderName;
use reqwest::header::HeaderValue as HeaderHeaderValue;
use reqwest::header::RETRY_AFTER as HeaderRETRYAFTER;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Debug as FmtDebug;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::Utc;
use flektor_contracts::ports::{EgressAuthorizer, EgressRequest};
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_FAILED, CAPABILITY_SCHEMA_INCOMPATIBLE, ConnectorErrorKind,
    HTTP_REQUEST_CAPABILITY, OperatorError, SecretHandleResolver, hmac_sha256_hex, sha256_hex,
    sign_aws_sigv4,
};
use reqwest::header::{HeaderName, HeaderValue};
use serde_json::{Map, Value, json};
use tokio::sync::watch;

use crate::provider_http::provider::transport::{
    bounded_timeout, parse_http_url, provider_failed, read_bounded_body, retry_after_error,
};
use crate::provider_http::provider::{
    DEFAULT_OAUTH_RESPONSE_MAX_BYTES, DEFAULT_RESPONSE_MAX_BYTES,
};

use super::{PinnedClientSession, redirect_denied};

pub(super) struct DeniedSecrets;

const DEFAULT_TOKEN_CACHE_MAX_ENTRIES: usize = 1_024;
const TOKEN_EXCHANGE_STATUS_CODE: &str = "FLEKTOR.HTTP.TOKEN_EXCHANGE_STATUS";
const TOKEN_EXCHANGE_RESPONSE_CODE: &str = "FLEKTOR.HTTP.TOKEN_EXCHANGE_RESPONSE";
const OAUTH_RESPONSE_TOO_LARGE_CODE: &str = "FLEKTOR.HTTP.OAUTH_RESPONSE_TOO_LARGE";

pub(super) struct OAuthTokenCache {
    state: Mutex<TokenCacheState>,
    max_entries: AtomicUsize,
}

impl Default for OAuthTokenCache {
    fn default() -> Self {
        Self {
            state: Mutex::new(TokenCacheState::default()),
            max_entries: AtomicUsize::new(DEFAULT_TOKEN_CACHE_MAX_ENTRIES),
        }
    }
}

#[derive(Default)]
struct TokenCacheState {
    entries: HashMap<String, CachedOAuthToken>,
    lru: VecDeque<String>,
    flights: HashMap<String, Arc<TokenFlight>>,
}

#[derive(Clone)]
struct CachedOAuthToken {
    token: RedactedToken,
    expires_at: Option<Instant>,
}

struct TokenFlight {
    result: watch::Sender<Option<Result<CachedOAuthToken, OperatorError>>>,
}

struct TokenFlightGuard<'a> {
    cache: &'a OAuthTokenCache,
    key: String,
    flight: Arc<TokenFlight>,
    completed: bool,
}

#[derive(Clone)]
struct RedactedToken(String);

impl FmtDebug for RedactedToken {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        formatter.write_str("<redacted>")
    }
}

impl RedactedToken {
    fn expose(&self) -> &str {
        &self.0
    }
}

impl OAuthTokenCache {
    pub(super) fn configure_max_entries(&self, max_entries: usize) -> Result<(), OperatorError> {
        self.max_entries.store(max_entries, Ordering::Relaxed);
        let mut state = self.state.lock().map_err(|_| cache_unavailable())?;
        evict_to_bound(&mut state, max_entries);
        Ok(())
    }

    async fn get_or_fetch<F, Fut>(
        &self,
        key: String,
        cache_enabled: bool,
        fetch: F,
    ) -> Result<CachedOAuthToken, OperatorError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<CachedOAuthToken, OperatorError>>,
    {
        if !cache_enabled {
            return fetch().await;
        }

        let (flight, receiver, leader) = {
            let mut state = self.state.lock().map_err(|_| cache_unavailable())?;
            if let Some(token) = state.entries.get(&key).cloned()
                && token
                    .expires_at
                    .is_some_and(|expiry| expiry > Instant::now())
            {
                touch_lru(&mut state.lru, &key);
                return Ok(token);
            }
            remove_entry(&mut state, &key);
            if let Some(flight) = state.flights.get(&key).cloned() {
                let receiver = flight.result.subscribe();
                (flight, receiver, false)
            } else {
                let (sender, receiver) = watch::channel(None);
                let flight = Arc::new(TokenFlight { result: sender });
                state.flights.insert(key.clone(), Arc::clone(&flight));
                (flight, receiver, true)
            }
        };

        if !leader {
            return wait_for_flight(receiver).await;
        }

        let mut guard = TokenFlightGuard {
            cache: self,
            key,
            flight,
            completed: false,
        };
        let result = fetch().await;
        guard.complete(result.clone())?;
        result
    }

    pub(super) fn invalidate(&self, key: &str) -> Result<(), OperatorError> {
        let mut state = self.state.lock().map_err(|_| cache_unavailable())?;
        remove_entry(&mut state, key);
        Ok(())
    }
}

impl TokenFlightGuard<'_> {
    fn complete(
        &mut self,
        result: Result<CachedOAuthToken, OperatorError>,
    ) -> Result<(), OperatorError> {
        let mut state = self.cache.state.lock().map_err(|_| cache_unavailable())?;
        if state
            .flights
            .get(&self.key)
            .is_some_and(|flight| Arc::ptr_eq(flight, &self.flight))
        {
            state.flights.remove(&self.key);
            if let Ok(token) = &result
                && token
                    .expires_at
                    .is_some_and(|expiry| expiry > Instant::now())
            {
                insert_entry(
                    &mut state,
                    self.key.clone(),
                    token.clone(),
                    self.cache.max_entries.load(Ordering::Relaxed),
                );
            }
        }
        self.flight.result.send_replace(Some(result));
        self.completed = true;
        Ok(())
    }
}

impl Drop for TokenFlightGuard<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        if let Ok(mut state) = self.cache.state.lock()
            && state
                .flights
                .get(&self.key)
                .is_some_and(|flight| Arc::ptr_eq(flight, &self.flight))
        {
            state.flights.remove(&self.key);
        }
        self.flight
            .result
            .send_replace(Some(Err(token_request_interrupted())));
    }
}

async fn wait_for_flight(
    mut receiver: watch::Receiver<Option<Result<CachedOAuthToken, OperatorError>>>,
) -> Result<CachedOAuthToken, OperatorError> {
    loop {
        if let Some(result) = receiver.borrow_and_update().clone() {
            return result;
        }
        if receiver.changed().await.is_err() {
            return Err(cache_unavailable());
        }
    }
}

fn touch_lru(lru: &mut VecDeque<String>, key: &str) {
    if let Some(position) = lru.iter().position(|entry| entry == key) {
        lru.remove(position);
    }
    lru.push_back(key.to_owned());
}

fn remove_entry(state: &mut TokenCacheState, key: &str) {
    state.entries.remove(key);
    if let Some(position) = state.lru.iter().position(|entry| entry == key) {
        state.lru.remove(position);
    }
}

fn insert_entry(
    state: &mut TokenCacheState,
    key: String,
    value: CachedOAuthToken,
    max_entries: usize,
) {
    if max_entries == 0 {
        return;
    }
    remove_entry(state, &key);
    state.entries.insert(key.clone(), value);
    state.lru.push_back(key);
    evict_to_bound(state, max_entries);
}

fn evict_to_bound(state: &mut TokenCacheState, max_entries: usize) {
    while state.entries.len() > max_entries {
        let Some(key) = state.lru.pop_front() else {
            break;
        };
        state.entries.remove(&key);
    }
}

impl SecretHandleResolver for DeniedSecrets {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::capability_unauthorized("secret handle"))
    }
}

pub(super) struct AuthContext<'context, 'session> {
    clients: &'context PinnedClientSession<'session>,
    secrets: &'context dyn SecretHandleResolver,
    organization: Option<&'context str>,
    deadline: Option<Duration>,
    token_cache: &'context OAuthTokenCache,
    egress_authorizer: Option<&'context dyn EgressAuthorizer>,
}

impl<'context, 'session> AuthContext<'context, 'session> {
    pub(super) fn new(
        clients: &'context PinnedClientSession<'session>,
        secrets: &'context dyn SecretHandleResolver,
        organization: Option<&'context str>,
        deadline: Option<Duration>,
        token_cache: &'context OAuthTokenCache,
        egress_authorizer: Option<&'context dyn EgressAuthorizer>,
    ) -> Self {
        Self {
            clients,
            secrets,
            organization,
            deadline,
            token_cache,
            egress_authorizer,
        }
    }
}

pub(super) async fn apply_auth(
    context: &AuthContext<'_, '_>,
    builder: reqwest::RequestBuilder,
    auth: &Map<String, Value>,
) -> Result<(reqwest::RequestBuilder, Option<String>), OperatorError> {
    let clients = context.clients;
    let secrets = context.secrets;
    let organization = context.organization;
    let deadline = context.deadline;
    let token_cache = context.token_cache;
    let egress_authorizer = context.egress_authorizer;
    let auth_type = auth.get("type").and_then(Value::as_str).unwrap_or("oauth2");
    if auth_type == "token_exchange" {
        return apply_token_exchange(context, builder, auth).await;
    }
    if auth_type == "bearer" {
        let token = secret_field(auth, "bearerToken", "bearer_token", secrets, organization)?;
        return Ok((builder.bearer_auth(token), None));
    }
    if auth_type == "basic" {
        let username = secret_field(auth, "username", "username", secrets, organization)?;
        let password = secret_field(auth, "password", "password", secrets, organization)?;
        return Ok((builder.basic_auth(username, Some(password)), None));
    }
    if auth_type == "api_key" {
        let placement = auth
            .get("placement")
            .and_then(Value::as_str)
            .unwrap_or("header");
        if placement == "query" {
            return Ok((builder, None));
        }
        let name = auth.get("name").and_then(Value::as_str).unwrap_or("");
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
            OperatorError::new(
                CAPABILITY_SCHEMA_INCOMPATIBLE,
                "API key header name is invalid",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        let value = secret_field(auth, "apiKey", "api_key", secrets, organization)?;
        let value = HeaderValue::from_str(&value).map_err(|_| {
            OperatorError::new(
                CAPABILITY_SCHEMA_INCOMPATIBLE,
                "API key header value is invalid",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        return Ok((builder.header(name, value), None));
    }
    if matches!(auth_type, "aws_sigv4" | "hmac" | "mtls") {
        return Ok((builder, None));
    }
    if auth_type != "oauth2" {
        return Err(OperatorError::new(
            CAPABILITY_SCHEMA_INCOMPATIBLE,
            "HTTP authentication type is not supported by this provider",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    let client_id = auth
        .get("clientId")
        .or_else(|| auth.get("client_id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let client_secret = auth
        .get("clientSecret")
        .or_else(|| auth.get("client_secret"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if auth
        .get("grantType")
        .or_else(|| auth.get("grant_type"))
        .and_then(Value::as_str)
        .is_some_and(|grant| matches!(grant, "client_credentials" | "jwt_bearer"))
    {
        let client_id = resolve_handle(client_id, secrets, organization)?;
        let token_url = auth
            .get("tokenUrl")
            .or_else(|| auth.get("token_url"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                OperatorError::new(
                    CAPABILITY_SCHEMA_INCOMPATIBLE,
                    "OAuth2 tokenUrl is required",
                )
            })?;
        let token_url = parse_http_url(token_url)?;
        let grant_type = auth
            .get("grantType")
            .or_else(|| auth.get("grant_type"))
            .and_then(Value::as_str)
            .unwrap_or("client_credentials");
        let client_secret_value = if grant_type == "client_credentials" {
            Some(resolve_handle(client_secret, secrets, organization)?)
        } else {
            None
        };
        let mut form = if grant_type == "jwt_bearer" {
            let assertion = secret_field(auth, "assertion", "assertion", secrets, organization)?;
            BTreeMap::from([
                (
                    "grant_type",
                    "urn:ietf:params:oauth:grant-type:jwt-bearer".to_owned(),
                ),
                ("assertion", assertion),
                ("client_id", client_id.clone()),
            ])
        } else {
            BTreeMap::from([("grant_type", "client_credentials".to_owned())])
        };
        if let Some(audience) = auth.get("audience").and_then(Value::as_str) {
            form.insert("audience", audience.to_owned());
        }
        if let Some(scopes) = auth.get("scopes").and_then(Value::as_array) {
            let scopes = scopes.iter().filter_map(Value::as_str).collect::<Vec<_>>();
            if !scopes.is_empty() {
                form.insert("scope", scopes.join(" "));
            }
        }
        let cache_enabled = match auth.get("cache") {
            Some(Value::Bool(enabled)) => *enabled,
            Some(Value::Object(settings)) => settings
                .get("enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            _ => true,
        };
        let cache_namespace = auth
            .get("cacheNamespace")
            .or_else(|| auth.get("cache_namespace"))
            .and_then(Value::as_str)
            .or_else(|| {
                auth.get("cache")
                    .and_then(Value::as_object)
                    .and_then(|settings| settings.get("namespace"))
                    .and_then(Value::as_str)
            })
            .unwrap_or("");
        let cache_key = OAuthCacheIdentity {
            token_url: token_url.as_str(),
            grant_type,
            client_id: client_id.as_str(),
            assertion: form.get("assertion").map(String::as_str).unwrap_or(""),
            client_secret: client_secret_value.as_deref().unwrap_or(""),
            audience: auth.get("audience").and_then(Value::as_str).unwrap_or(""),
            scope: form.get("scope").map(String::as_str).unwrap_or(""),
            organization: organization.unwrap_or(""),
            namespace: cache_namespace,
        }
        .key();
        let cached = token_cache
            .get_or_fetch(cache_key.clone(), cache_enabled, || async {
                let authorized_token_url = if let Some(authorizer) = egress_authorizer {
                    Some(
                        authorizer
                            .authorize(EgressRequest::new(token_url.clone(), "POST"))
                            .await
                            .map_err(redirect_denied)?,
                    )
                } else {
                    None
                };
                let token_client = match authorized_token_url.as_ref() {
                    Some(authorized) => clients.client_for_authorized(authorized)?,
                    None => clients.client_for_url(&token_url)?,
                };
                let form_body = url::form_urlencoded::Serializer::new(String::new())
                    .extend_pairs(&form)
                    .finish();
                let mut token_request = token_client.post(token_url.clone());
                if grant_type == "client_credentials" {
                    token_request =
                        token_request.basic_auth(client_id, client_secret_value.as_deref());
                }
                token_request = token_request
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(form_body);
                let configured_timeout = auth
                    .get("tokenTimeoutMs")
                    .or_else(|| auth.get("token_timeout_ms"))
                    .and_then(Value::as_u64)
                    .filter(|timeout| *timeout > 0)
                    .map_or(Duration::from_secs(30), Duration::from_millis);
                token_request =
                    token_request.timeout(deadline.map_or(configured_timeout, |deadline| {
                        configured_timeout.min(deadline)
                    }));
                let response = token_request.send().await.map_err(provider_failed)?;
                if let Some(error) = retry_after_error(
                    response.status().as_u16(),
                    response
                        .headers()
                        .get(HeaderRETRYAFTER)
                        .and_then(|value| value.to_str().ok()),
                ) {
                    return Err(error);
                }
                if !response.status().is_success() {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.OAUTH_TOKEN",
                        "OAuth2 token endpoint returned a failure status",
                    )
                    .with_kind(ConnectorErrorKind::Authentication));
                }
                let token_max_bytes = auth
                    .get("tokenResponseMaxBytes")
                    .or_else(|| auth.get("token_response_max_bytes"))
                    .and_then(Value::as_u64)
                    .map_or(DEFAULT_OAUTH_RESPONSE_MAX_BYTES, |value| value as usize);
                if token_max_bytes == 0 || token_max_bytes > DEFAULT_RESPONSE_MAX_BYTES {
                    return Err(OperatorError::new(
                        OAUTH_RESPONSE_TOO_LARGE_CODE,
                        "OAuth2 token response maxBytes is outside the allowed range",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
                let token_body = read_token_body(response, token_max_bytes).await?;
                let token_response: Value = serde_json::from_slice(&token_body).map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.OAUTH_TOKEN",
                        "OAuth2 token response is not valid JSON",
                    )
                    .with_kind(ConnectorErrorKind::Authentication)
                })?;
                let token = token_response
                    .get("access_token")
                    .and_then(Value::as_str)
                    .filter(|token| !token.is_empty())
                    .ok_or_else(|| {
                        OperatorError::new(
                            CAPABILITY_PROVIDER_FAILED,
                            "OAuth2 token response does not contain access_token",
                        )
                        .with_kind(ConnectorErrorKind::Authentication)
                    })?
                    .to_owned();
                let expires_at = token_response
                    .get("expires_in")
                    .and_then(Value::as_u64)
                    .and_then(|seconds| {
                        Instant::now().checked_add(Duration::from_secs(seconds.saturating_sub(5)))
                    });
                Ok(CachedOAuthToken {
                    token: RedactedToken(token),
                    expires_at,
                })
            })
            .await?;
        let builder = apply_token_header(builder, "Authorization", "Bearer ", &cached.token)?;
        return Ok((builder, cache_enabled.then_some(cache_key)));
    }
    Err(OperatorError::new(
        CAPABILITY_SCHEMA_INCOMPATIBLE,
        "OAuth2 grant type is not supported",
    )
    .with_kind(ConnectorErrorKind::Validation))
}

async fn apply_token_exchange(
    context: &AuthContext<'_, '_>,
    builder: reqwest::RequestBuilder,
    auth: &Map<String, Value>,
) -> Result<(reqwest::RequestBuilder, Option<String>), OperatorError> {
    let clients = context.clients;
    let secrets = context.secrets;
    let organization = context.organization;
    let deadline = context.deadline;
    let token_cache = context.token_cache;
    let egress_authorizer = context.egress_authorizer;
    let request = auth
        .get("request")
        .and_then(Value::as_object)
        .ok_or_else(token_exchange_config_error)?;
    let url = request
        .get("url")
        .and_then(Value::as_str)
        .ok_or_else(token_exchange_config_error)?;
    let url = parse_http_url(url)?;
    let body = request
        .get("body")
        .and_then(Value::as_object)
        .ok_or_else(token_exchange_config_error)?;
    let body_kind = body
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(token_exchange_config_error)?;
    let body_value = body.get("value").ok_or_else(token_exchange_config_error)?;
    let cache_enabled = auth
        .get("cache")
        .and_then(|value| match value {
            Value::Bool(enabled) => Some(*enabled),
            Value::Object(settings) => settings.get("enabled").and_then(Value::as_bool),
            _ => None,
        })
        .unwrap_or(true);
    let namespace = auth
        .get("cache")
        .and_then(Value::as_object)
        .and_then(|settings| settings.get("namespace"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let cache_key = token_exchange_cache_key(request, organization.unwrap_or(""), namespace)?;
    let configured_timeout = auth
        .get("tokenTimeoutMs")
        .and_then(Value::as_u64)
        .filter(|timeout| *timeout > 0)
        .map_or(Duration::from_secs(5), Duration::from_millis);
    let timeout = bounded_timeout(configured_timeout, deadline)?;
    let token_max_bytes = auth
        .get("tokenResponseMaxBytes")
        .and_then(Value::as_u64)
        .map_or(DEFAULT_OAUTH_RESPONSE_MAX_BYTES, |value| value as usize);
    if token_max_bytes == 0 || token_max_bytes > DEFAULT_RESPONSE_MAX_BYTES {
        return Err(OperatorError::new(
            OAUTH_RESPONSE_TOO_LARGE_CODE,
            "tokenResponseMaxBytes is outside the allowed range",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    let refresh_skew = auth
        .get("refreshSkewSeconds")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let cached = token_cache
        .get_or_fetch(cache_key.clone(), cache_enabled, || async {
            let authorized_url = if let Some(authorizer) = egress_authorizer {
                Some(
                    authorizer
                        .authorize(EgressRequest::new(url.clone(), "POST"))
                        .await
                        .map_err(redirect_denied)?,
                )
            } else {
                None
            };
            let client = match authorized_url.as_ref() {
                Some(authorized) => clients.client_for_authorized(authorized)?,
                None => clients.client_for_url(&url)?,
            };
            let resolved_body = resolve_token_body(body_value, secrets, organization)?;
            let (content_type, request_body) = match body_kind {
                "json" => (
                    "application/json",
                    serde_json::to_vec(&resolved_body)
                        .map_err(|_| token_exchange_config_error())?,
                ),
                "form" => {
                    let fields = resolved_body
                        .as_object()
                        .ok_or_else(token_exchange_config_error)?;
                    let mut pairs = Vec::with_capacity(fields.len());
                    for (name, value) in fields {
                        pairs.push((name.as_str(), token_form_value(value)?));
                    }
                    (
                        "application/x-www-form-urlencoded",
                        url::form_urlencoded::Serializer::new(String::new())
                            .extend_pairs(pairs)
                            .finish()
                            .into_bytes(),
                    )
                }
                _ => return Err(token_exchange_config_error()),
            };
            let response = client
                .post(url.clone())
                .header(HeaderCONTENTTYPE, content_type)
                .timeout(timeout)
                .body(request_body)
                .send()
                .await
                .map_err(provider_failed)?;
            if let Some(error) = retry_after_error(
                response.status().as_u16(),
                response
                    .headers()
                    .get(HeaderRETRYAFTER)
                    .and_then(|value| value.to_str().ok()),
            ) {
                return Err(error);
            }
            if !response.status().is_success() {
                return Err(OperatorError::new(
                    TOKEN_EXCHANGE_STATUS_CODE,
                    "token exchange endpoint returned a failure status",
                )
                .with_kind(ConnectorErrorKind::Authentication));
            }
            let token_body = read_token_body(response, token_max_bytes).await?;
            let token_response: Value = serde_json::from_slice(&token_body).map_err(|_| {
                OperatorError::new(
                    TOKEN_EXCHANGE_RESPONSE_CODE,
                    "token exchange response is not valid JSON",
                )
                .with_kind(ConnectorErrorKind::Authentication)
            })?;
            let token_config = auth
                .get("response")
                .and_then(Value::as_object)
                .ok_or_else(token_exchange_config_error)?;
            let token_pointer = token_config
                .get("tokenPointer")
                .and_then(Value::as_str)
                .ok_or_else(token_exchange_config_error)?;
            let token = token_response
                .pointer(token_pointer)
                .and_then(Value::as_str)
                .filter(|token| !token.is_empty())
                .ok_or_else(token_exchange_response_error)?;
            let expires_at =
                token_exchange_expiry(token, &token_response, token_config, refresh_skew);
            Ok(CachedOAuthToken {
                token: RedactedToken(token.to_owned()),
                expires_at,
            })
        })
        .await?;
    let apply = auth.get("apply").and_then(Value::as_object);
    let header = apply
        .and_then(|apply| apply.get("header"))
        .and_then(Value::as_str)
        .unwrap_or("Authorization");
    let prefix = apply
        .and_then(|apply| apply.get("prefix"))
        .and_then(Value::as_str)
        .unwrap_or("Bearer ");
    let builder = apply_token_header(builder, header, prefix, &cached.token)?;
    Ok((builder, cache_enabled.then_some(cache_key)))
}

fn resolve_token_body(
    value: &Value,
    secrets: &dyn SecretHandleResolver,
    organization: Option<&str>,
) -> Result<Value, OperatorError> {
    match value {
        Value::Object(object) if object.contains_key("secretHandle") => {
            let handle = object
                .get("secretHandle")
                .and_then(Value::as_str)
                .filter(|handle| !handle.trim().is_empty())
                .ok_or_else(token_exchange_config_error)?;
            if object.len() != 1 {
                return Err(token_exchange_config_error());
            }
            let organization = organization
                .filter(|organization| !organization.is_empty())
                .ok_or_else(|| OperatorError::capability_unauthorized("secret handle"))?;
            let secret = secrets.resolve_for_organization(organization, handle)?;
            String::from_utf8(secret).map(Value::String).map_err(|_| {
                OperatorError::new(CAPABILITY_PROVIDER_FAILED, "secret is not UTF-8")
                    .with_kind(ConnectorErrorKind::Validation)
            })
        }
        Value::Object(object) => object
            .iter()
            .map(|(key, value)| {
                Ok((
                    key.clone(),
                    resolve_token_body(value, secrets, organization)?,
                ))
            })
            .collect::<Result<Map<_, _>, OperatorError>>()
            .map(Value::Object),
        Value::Array(values) => values
            .iter()
            .map(|value| resolve_token_body(value, secrets, organization))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        value => Ok(value.clone()),
    }
}

fn token_form_value(value: &Value) -> Result<String, OperatorError> {
    match value {
        Value::String(value) => Ok(value.clone()),
        Value::Number(value) => Ok(value.to_string()),
        Value::Bool(value) => Ok(value.to_string()),
        Value::Null => Ok("null".into()),
        _ => Err(token_exchange_config_error()),
    }
}

fn token_exchange_expiry(
    token: &str,
    response: &Value,
    config: &Map<String, Value>,
    refresh_skew_seconds: u64,
) -> Option<Instant> {
    let expires_from = config
        .get("expiresFrom")
        .and_then(Value::as_str)
        .unwrap_or("jwtExp");
    let mut expires_at = match expires_from {
        "jwtExp" => jwt_expiry(token),
        "expiresIn" => {
            pointer_u64(response, config.get("expiresInPointer")).and_then(epoch_after_seconds)
        }
        "expiresAt" => pointer_epoch(response, config.get("expiresAtPointer")),
        _ => None,
    };
    if expires_at.is_none() && expires_from != "jwtExp" {
        expires_at = jwt_expiry(token);
    }
    if expires_at.is_none() {
        expires_at =
            pointer_u64(response, config.get("expiresInPointer")).and_then(epoch_after_seconds);
    }
    if expires_at.is_none() {
        expires_at = pointer_epoch(response, config.get("expiresAtPointer"));
    }
    if expires_at.is_none()
        && let Some(ttl) = config.get("defaultTtlSeconds").and_then(Value::as_u64)
    {
        expires_at = epoch_after_seconds(ttl);
    }
    let expiry = expires_at?;
    let remaining = expiry.saturating_duration_since(Instant::now());
    let skew = Duration::from_secs(refresh_skew_seconds);
    if remaining <= skew {
        return None;
    }
    expiry.checked_sub(skew)
}

fn jwt_expiry(token: &str) -> Option<Instant> {
    let payload = token.split('.').nth(1)?;
    let payload = URL_SAFE_NO_PAD.decode(payload).ok()?;
    let value: Value = serde_json::from_slice(&payload).ok()?;
    value
        .get("exp")
        .and_then(Value::as_u64)
        .and_then(epoch_instant)
}

fn pointer_u64(response: &Value, pointer: Option<&Value>) -> Option<u64> {
    response.pointer(pointer?.as_str()?).and_then(Value::as_u64)
}

fn pointer_epoch(response: &Value, pointer: Option<&Value>) -> Option<Instant> {
    let value = response.pointer(pointer?.as_str()?)?;
    if let Some(epoch) = value.as_u64() {
        return epoch_instant(epoch);
    }
    let value = value.as_str()?;
    let parsed = chrono::DateTime::parse_from_rfc3339(value).ok()?;
    let timestamp = u64::try_from(parsed.timestamp()).ok()?;
    let subsec = Duration::from_nanos(u64::from(parsed.timestamp_subsec_nanos()));
    epoch_instant(timestamp)?.checked_add(subsec)
}

fn epoch_after_seconds(seconds: u64) -> Option<Instant> {
    Instant::now().checked_add(Duration::from_secs(seconds))
}

fn epoch_instant(epoch: u64) -> Option<Instant> {
    let now = u64::try_from(Utc::now().timestamp()).ok()?;
    let remaining = epoch.checked_sub(now)?;
    Instant::now().checked_add(Duration::from_secs(remaining))
}

fn apply_token_header(
    builder: reqwest::RequestBuilder,
    name: &str,
    prefix: &str,
    token: &RedactedToken,
) -> Result<reqwest::RequestBuilder, OperatorError> {
    let (name, value) = token_header_value(name, prefix, token)?;
    Ok(builder.header(name, value))
}

fn token_header_value(
    name: &str,
    prefix: &str,
    token: &RedactedToken,
) -> Result<(HeaderName, HeaderValue), OperatorError> {
    let name =
        HeaderName::from_bytes(name.as_bytes()).map_err(|_| token_exchange_config_error())?;
    let mut value = HeaderValue::from_str(&format!("{prefix}{}", token.expose()))
        .map_err(|_| token_exchange_config_error())?;
    value.set_sensitive(true);
    Ok((name, value))
}

pub(super) fn clear_token_exchange_header(
    headers: &mut HeaderHeaderMap,
    auth: &Map<String, Value>,
) -> Result<(), OperatorError> {
    if auth.get("type").and_then(Value::as_str) != Some("token_exchange") {
        return Ok(());
    }
    let name = auth
        .get("apply")
        .and_then(Value::as_object)
        .and_then(|apply| apply.get("header"))
        .and_then(Value::as_str)
        .unwrap_or("Authorization");
    let name =
        HeaderName::from_bytes(name.as_bytes()).map_err(|_| token_exchange_config_error())?;
    headers.remove(name);
    Ok(())
}

fn token_exchange_config_error() -> OperatorError {
    OperatorError::new(
        CAPABILITY_SCHEMA_INCOMPATIBLE,
        "HTTP token exchange configuration is invalid",
    )
    .with_kind(ConnectorErrorKind::Validation)
}

fn token_exchange_cache_key(
    request: &Map<String, Value>,
    organization: &str,
    namespace: &str,
) -> Result<String, OperatorError> {
    let request_material = serde_json::to_vec(&json!({
        "request": request,
        "organization": organization,
        "namespace": namespace,
    }))
    .map_err(|_| token_exchange_config_error())?;
    Ok(sha256_hex(&request_material))
}

fn token_exchange_response_error() -> OperatorError {
    OperatorError::new(
        TOKEN_EXCHANGE_RESPONSE_CODE,
        "token exchange response does not contain the configured token",
    )
    .with_kind(ConnectorErrorKind::Authentication)
}

async fn read_token_body(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, OperatorError> {
    read_bounded_body(response, max_bytes)
        .await
        .map_err(|error| {
            if error.code == "FLEKTOR.HTTP.RESPONSE_TOO_LARGE" {
                OperatorError::new(
                    OAUTH_RESPONSE_TOO_LARGE_CODE,
                    "HTTP token response exceeds the configured byte limit",
                )
                .with_kind(ConnectorErrorKind::Validation)
            } else {
                error
            }
        })
}

pub(super) struct RequestSigningInput<'a> {
    pub(super) auth: &'a Map<String, Value>,
    pub(super) method: &'a reqwest::Method,
    pub(super) url: &'a url::Url,
    pub(super) body: Option<&'a Value>,
    pub(super) encoding: Option<&'a str>,
    pub(super) max_bytes: usize,
    pub(super) headers: &'a mut HeaderHeaderMap,
    pub(super) secrets: &'a dyn SecretHandleResolver,
    pub(super) organization: Option<&'a str>,
}

pub(super) fn sign_request(input: RequestSigningInput<'_>) -> Result<(), OperatorError> {
    let RequestSigningInput {
        auth,
        method,
        url,
        body,
        encoding,
        max_bytes,
        headers,
        secrets,
        organization,
    } = input;
    let auth_type = auth.get("type").and_then(Value::as_str).unwrap_or("");
    if auth_type == "aws_sigv4" {
        let access_key_id =
            secret_field(auth, "accessKeyId", "access_key_id", secrets, organization)?;
        let secret_access_key = secret_field(
            auth,
            "secretAccessKey",
            "secret_access_key",
            secrets,
            organization,
        )?;
        let region = auth.get("region").and_then(Value::as_str).unwrap_or("");
        let service = auth.get("service").and_then(Value::as_str).unwrap_or("");
        let payload = request_body_bytes(body, encoding, max_bytes)?;
        let host = match url.port() {
            Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
            None => url.host_str().unwrap_or_default().to_owned(),
        };
        let canonical_query = canonical_query(url);
        let date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let signature = sign_aws_sigv4(
            method.as_str(),
            &host,
            url.path(),
            &canonical_query,
            region,
            service,
            &access_key_id,
            &secret_access_key,
            &payload,
            &date,
        )
        .map_err(|_| signing_error())?;
        headers.insert(
            HeaderHeaderName::from_static("x-amz-date"),
            HeaderHeaderValue::from_str(&signature.amz_date).map_err(|_| signing_error())?,
        );
        headers.insert(
            HeaderHeaderName::from_static("x-amz-content-sha256"),
            HeaderHeaderValue::from_str(&signature.payload_hash).map_err(|_| signing_error())?,
        );
        headers.insert(
            HeaderAUTHORIZATION,
            HeaderHeaderValue::from_str(&signature.authorization).map_err(|_| signing_error())?,
        );
        return Ok(());
    }
    if auth_type == "hmac" {
        let key_reference = auth
            .get("secretKey")
            .or_else(|| auth.get("secret_key"))
            .or_else(|| auth.get("secretAccessKey"))
            .or_else(|| auth.get("secret_access_key"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let key = resolve_handle(key_reference, secrets, organization)?;
        let template = auth
            .get("canonicalTemplate")
            .or_else(|| auth.get("canonical_template"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let payload = request_body_bytes(body, encoding, max_bytes)?;
        let body_digest = sha256_hex(&payload);
        let canonical = template
            .replace("{method}", method.as_str())
            .replace("{url}", url.as_str())
            .replace("{path}", url.path())
            .replace("{query}", &canonical_query(url))
            .replace("{body_sha256}", &body_digest);
        let signature =
            hmac_sha256_hex(key.as_bytes(), canonical.as_bytes()).map_err(|_| signing_error())?;
        let header = auth
            .get("signatureHeader")
            .or_else(|| auth.get("signature_header"))
            .and_then(Value::as_str)
            .unwrap_or("x-signature");
        let header =
            HeaderHeaderName::from_bytes(header.as_bytes()).map_err(|_| signing_error())?;
        let signature = HeaderHeaderValue::from_str(&signature).map_err(|_| signing_error())?;
        headers.insert(header, signature);
    }
    Ok(())
}

fn request_body_bytes(
    body: Option<&Value>,
    encoding: Option<&str>,
    max_bytes: usize,
) -> Result<Vec<u8>, OperatorError> {
    let Some(body) = body else {
        return Ok(Vec::new());
    };
    let bytes = match encoding {
        Some("json") => serde_json::to_vec(body).map_err(|_| signing_error())?,
        Some("text") => body.as_str().ok_or_else(signing_error)?.as_bytes().to_vec(),
        Some("base64") => EngineGeneralPurposeSTANDARD
            .decode(body.as_str().ok_or_else(signing_error)?)
            .map_err(|_| signing_error())?,
        Some("form") => {
            let object = body.as_object().ok_or_else(signing_error)?;
            let mut pairs = Vec::new();
            for (key, value) in object {
                match value {
                    Value::Array(values) => {
                        for value in values {
                            pairs.push((key.clone(), query_value(value)?));
                        }
                    }
                    value => pairs.push((key.clone(), query_value(value)?)),
                }
            }
            url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(pairs.iter())
                .finish()
                .into_bytes()
        }
        Some("multipart") => return Err(signing_error()),
        Some(_) => return Err(signing_error()),
        None => match body {
            Value::String(value) => value.as_bytes().to_vec(),
            _ => serde_json::to_vec(body).map_err(|_| signing_error())?,
        },
    };
    if bytes.len() > max_bytes {
        return Err(OperatorError::new(
            "FLEKTOR.HTTP.REQUEST_TOO_LARGE",
            "HTTP request body exceeds the configured byte limit",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    Ok(bytes)
}

fn query_value(value: &Value) -> Result<String, OperatorError> {
    match value {
        Value::String(value) => Ok(value.clone()),
        Value::Number(value) => Ok(value.to_string()),
        Value::Bool(value) => Ok(value.to_string()),
        Value::Null => Ok("null".into()),
        _ => Err(signing_error()),
    }
}

fn canonical_query(url: &url::Url) -> String {
    let mut pairs = url
        .query_pairs()
        .map(|(key, value)| {
            (
                aws_percent_encode(key.as_bytes()),
                aws_percent_encode(value.as_bytes()),
            )
        })
        .collect::<Vec<_>>();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn aws_percent_encode(value: &[u8]) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(*byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            encoded.push(char::from(b"0123456789ABCDEF"[(byte & 0x0f) as usize]));
        }
    }
    encoded
}

fn signing_error() -> OperatorError {
    OperatorError::new(CAPABILITY_PROVIDER_FAILED, "HTTP request signing failed")
        .with_kind(ConnectorErrorKind::Authentication)
}

struct OAuthCacheIdentity<'a> {
    token_url: &'a str,
    grant_type: &'a str,
    client_id: &'a str,
    assertion: &'a str,
    client_secret: &'a str,
    audience: &'a str,
    scope: &'a str,
    organization: &'a str,
    namespace: &'a str,
}

impl OAuthCacheIdentity<'_> {
    fn key(&self) -> String {
        let fields = [
            self.token_url,
            self.grant_type,
            self.client_id,
            self.assertion,
            self.client_secret,
            self.audience,
            self.scope,
            self.organization,
            self.namespace,
        ];
        let mut material = Vec::new();
        for field in fields {
            material.extend_from_slice(&(field.len() as u64).to_be_bytes());
            material.extend_from_slice(field.as_bytes());
        }
        sha256_hex(&material)
    }
}

fn cache_unavailable() -> OperatorError {
    OperatorError::new(
        CAPABILITY_PROVIDER_FAILED,
        "HTTP token cache is unavailable",
    )
    .with_kind(ConnectorErrorKind::Transient)
}

fn token_request_interrupted() -> OperatorError {
    OperatorError::new(
        CAPABILITY_PROVIDER_FAILED,
        "HTTP token request was interrupted",
    )
    .with_kind(ConnectorErrorKind::Transient)
}

pub(super) fn apply_query_api_key(
    auth: &Map<String, Value>,
    url: &mut url::Url,
    secrets: &dyn SecretHandleResolver,
    organization: Option<&str>,
) -> Result<(), OperatorError> {
    if auth.get("type").and_then(Value::as_str) != Some("api_key")
        || auth.get("placement").and_then(Value::as_str) != Some("query")
    {
        return Ok(());
    }
    let name = auth.get("name").and_then(Value::as_str).unwrap_or("");
    let value = secret_field(auth, "apiKey", "api_key", secrets, organization)?;
    let retained = url
        .query_pairs()
        .filter(|(key, _)| key != name)
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    url.set_query(None);
    let mut query = url.query_pairs_mut();
    query.extend_pairs(retained.iter());
    query.append_pair(name, &value);
    Ok(())
}

pub(super) fn mtls_identity(
    auth: &Map<String, Value>,
    secrets: &dyn SecretHandleResolver,
    organization: Option<&str>,
) -> Result<reqwest::Identity, OperatorError> {
    let certificate = secret_field(auth, "certificate", "certificate", secrets, organization)?;
    let private_key = secret_field(auth, "privateKey", "private_key", secrets, organization)?;
    let pem = format!("{certificate}\n{private_key}");
    reqwest::Identity::from_pem(pem.as_bytes()).map_err(|_| {
        OperatorError::new(
            "FLEKTOR.HTTP.MTLS_IDENTITY_INVALID",
            "HTTP client certificate identity is invalid",
        )
        .with_kind(ConnectorErrorKind::Authentication)
    })
}

fn secret_field(
    auth: &Map<String, Value>,
    camel_name: &str,
    snake_name: &str,
    secrets: &dyn SecretHandleResolver,
    organization: Option<&str>,
) -> Result<String, OperatorError> {
    let reference = auth
        .get(camel_name)
        .or_else(|| auth.get(snake_name))
        .and_then(Value::as_str)
        .unwrap_or("");
    resolve_handle(reference, secrets, organization)
}

pub(super) fn resolve_handle(
    reference: &str,
    secrets: &dyn SecretHandleResolver,
    organization: Option<&str>,
) -> Result<String, OperatorError> {
    let Some(handle) = reference.strip_prefix("@secret.") else {
        return Err(OperatorError::capability_schema_incompatible(
            HTTP_REQUEST_CAPABILITY,
        ));
    };
    if handle.is_empty() {
        return Err(OperatorError::capability_schema_incompatible(
            HTTP_REQUEST_CAPABILITY,
        ));
    }
    let organization = organization
        .filter(|organization| !organization.is_empty())
        .ok_or_else(|| OperatorError::capability_unauthorized("secret handle"))?;
    String::from_utf8(secrets.resolve_for_organization(organization, handle)?).map_err(|_| {
        OperatorError::new(CAPABILITY_PROVIDER_FAILED, "secret is not UTF-8")
            .with_kind(ConnectorErrorKind::Validation)
    })
}

#[cfg(test)]
mod tests {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD as EngineGeneralPurposeURLSAFENOPAD;
    use futures::future::join_all as FutureJoinAll;
    use reqwest::header::HeaderMap as HeaderHeaderMap;
    use std::future::Future;
    use std::future::poll_fn as FuturePollFn;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};
    use tokio::task::yield_now as TaskYieldNow;

    use base64::Engine as _;
    use reqwest::header::HeaderValue;
    use serde_json::json;
    use tokio::sync::Barrier;

    use super::{
        CachedOAuthToken, OAuthTokenCache, RedactedToken, clear_token_exchange_header, jwt_expiry,
        pointer_u64, token_exchange_cache_key, token_exchange_expiry, token_header_value,
    };

    fn cached_token(value: &str, lifetime: Duration) -> CachedOAuthToken {
        CachedOAuthToken {
            token: RedactedToken(value.to_owned()),
            expires_at: Instant::now().checked_add(lifetime),
        }
    }

    async fn count_first_poll<F>(future: F, count: Arc<AtomicUsize>) -> F::Output
    where
        F: Future,
    {
        tokio::pin!(future);
        let mut counted = false;
        FuturePollFn(|context| {
            let result = future.as_mut().poll(context);
            if !counted {
                count.fetch_add(1, Ordering::Release);
                counted = true;
            }
            result
        })
        .await
    }

    #[tokio::test]
    async fn cold_cache_single_flight_coalesces_one_hundred_callers() {
        let cache = Arc::new(OAuthTokenCache::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let callers_started = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(100));
        let tasks = (0..100)
            .map(|_| {
                let cache = Arc::clone(&cache);
                let calls = Arc::clone(&calls);
                let callers_started = Arc::clone(&callers_started);
                let barrier = Arc::clone(&barrier);
                tokio::spawn(async move {
                    barrier.wait().await;
                    let fetch_gate = Arc::clone(&callers_started);
                    count_first_poll(
                        cache.get_or_fetch("shared-token".into(), true, || async move {
                            calls.fetch_add(1, Ordering::Relaxed);
                            while fetch_gate.load(Ordering::Acquire) < 100 {
                                TaskYieldNow().await;
                            }
                            Ok(cached_token("redacted-test-token", Duration::from_secs(60)))
                        }),
                        callers_started,
                    )
                    .await
                })
            })
            .collect::<Vec<_>>();
        let results = FutureJoinAll(tasks).await;

        assert!(results.into_iter().all(|result| {
            result.is_ok_and(|token| {
                token.is_ok_and(|token| token.token.expose() == "redacted-test-token")
            })
        }));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn cache_evicts_least_recently_used_entries_at_its_bound() {
        let cache = OAuthTokenCache::default();
        cache.configure_max_entries(2).expect("cache bound");
        let calls = AtomicUsize::new(0);
        for key in ["first", "second", "first", "third", "second"] {
            cache
                .get_or_fetch(key.into(), true, || async {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Ok(cached_token(key, Duration::from_secs(60)))
                })
                .await
                .expect("cached token");
        }

        assert_eq!(calls.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn expired_tokens_are_not_reused() {
        let cache = OAuthTokenCache::default();
        let calls = AtomicUsize::new(0);
        for _ in 0..2 {
            cache
                .get_or_fetch("expired".into(), true, || async {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Ok(CachedOAuthToken {
                        token: RedactedToken("short-lived".into()),
                        expires_at: Some(Instant::now() - Duration::from_secs(1)),
                    })
                })
                .await
                .expect("fetched token");
        }

        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn jwt_expiry_reads_only_a_valid_unsigned_payload_claim() {
        let expiry = u64::try_from(chrono::Utc::now().timestamp()).expect("current epoch") + 120;
        let payload = EngineGeneralPurposeURLSAFENOPAD.encode(json!({"exp": expiry}).to_string());
        let token = format!("header.{payload}.signature");

        assert!(jwt_expiry(&token).is_some());
        assert!(jwt_expiry("not-a-jwt").is_none());
        let no_exp = EngineGeneralPurposeURLSAFENOPAD.encode(json!({"sub": "service"}).to_string());
        assert!(jwt_expiry(&format!("header.{no_exp}.signature")).is_none());
    }

    #[test]
    fn expiry_selection_uses_pointers_and_falls_back_without_caching_past_skew() {
        let response = json!({"token": "opaque", "expires": 120});
        let settings = json!({
            "expiresFrom": "jwtExp",
            "expiresInPointer": "/expires"
        });
        assert_eq!(
            pointer_u64(&response, settings.get("expiresInPointer")),
            Some(120)
        );
        assert!(
            token_exchange_expiry(
                "opaque-token",
                &response,
                settings.as_object().expect("lifetime settings"),
                120
            )
            .is_none()
        );
        assert!(
            token_exchange_expiry(
                "opaque-token",
                &response,
                settings.as_object().expect("lifetime settings"),
                0
            )
            .is_some()
        );
    }

    #[test]
    fn token_exchange_cache_key_is_stable_and_namespaced() {
        let request = json!({
            "method": "POST",
            "url": "https://tokens.invalid/token",
            "body": {"kind": "json", "value": {"client": {"secretHandle": "client-id"}}}
        });
        let request = request.as_object().expect("request object");

        let first = token_exchange_cache_key(request, "organization", "risk").expect("cache key");
        let repeated =
            token_exchange_cache_key(request, "organization", "risk").expect("cache key");
        let other_namespace =
            token_exchange_cache_key(request, "organization", "other").expect("cache key");
        assert_eq!(first, repeated);
        assert_ne!(first, other_namespace);
    }

    #[test]
    fn applied_token_header_is_marked_sensitive_and_debug_is_redacted() {
        let token = RedactedToken("secret-token-sentinel".into());
        let (name, value) =
            token_header_value("X-Service-Token", "Token ", &token).expect("token header");

        assert_eq!(name.as_str(), "x-service-token");
        assert!(value.is_sensitive());
        assert_eq!(format!("{token:?}"), "<redacted>");
    }

    #[test]
    fn token_exchange_replaces_an_existing_header_of_the_same_name() {
        let mut headers = HeaderHeaderMap::new();
        headers.insert("x-service-token", HeaderValue::from_static("user-value"));
        let auth = json!({
            "type": "token_exchange",
            "apply": {"header": "X-Service-Token"}
        });

        clear_token_exchange_header(&mut headers, auth.as_object().expect("auth object"))
            .expect("existing header removed");

        assert!(!headers.contains_key("x-service-token"));
    }
}

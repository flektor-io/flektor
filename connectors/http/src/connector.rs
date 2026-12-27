#[cfg(feature = "http")]
use flektor_plugin_sdk::{
    CapabilityRequirement, EffectClass, EffectDeclaration, EffectVariant, OperatorDescriptor,
};
use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
use serde_json::Value;
#[cfg(feature = "http")]
use serde_json::json;

pub const KIND: &str = "FLEKTOR.HTTP:REQUEST";
pub const GRAPHQL_KIND: &str = "FLEKTOR.HTTP:GRAPHQL";
pub const OWNER: &str = "flektor-http";
pub const CAPABILITY: &str = "flektor.http.request.v1";
pub const GRAPHQL_CAPABILITY: &str = "flektor.http.graphql.v1";

pub mod config {
    use crate::http::connector::KIND;
    use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
    use serde::{Deserialize, Serialize};
    use serde_json::{Map, Value};

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    #[serde(deny_unknown_fields)]
    pub struct HttpConfig {
        pub url: String,
        pub method: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub resource: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub headers: Option<Map<String, Value>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub query: Option<Map<String, Value>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub cookies: Option<Map<String, Value>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub body: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub body_encoding: Option<String>,
        #[serde(default = "default_max_request_bytes")]
        pub max_request_bytes: u64,
        #[serde(default, skip_serializing_if = "is_zero")]
        pub timeout_ms: i32,
        #[serde(default)]
        pub follow_redirects: bool,
        #[serde(default = "default_max_redirects")]
        pub max_redirects: u8,
        #[serde(default)]
        pub insecure_skip_tls_verify: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub response: Option<ResponseConfig>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub auth: Option<OAuth2Config>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub effect_mode: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub idempotency_header: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub trace_propagation: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub pagination: Option<PaginationConfig>,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    pub struct ResponseConfig {
        #[serde(default)]
        pub mode: Option<String>,
        #[serde(default, rename = "as")]
        pub response_as: Option<String>,
        #[serde(default = "default_artifact_threshold_bytes")]
        pub artifact_threshold_bytes: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub resume_from: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub resume_validator: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub fail_on: Vec<u16>,
        #[serde(default = "default_max_response_bytes")]
        pub max_bytes: u64,
    }

    const fn default_max_response_bytes() -> u64 {
        512 * 1024 * 1024
    }

    const fn default_artifact_threshold_bytes() -> u64 {
        1024 * 1024
    }

    const fn default_max_request_bytes() -> u64 {
        10 * 1024 * 1024
    }

    impl Default for ResponseConfig {
        fn default() -> Self {
            Self {
                mode: None,
                response_as: None,
                artifact_threshold_bytes: default_artifact_threshold_bytes(),
                resume_from: None,
                resume_validator: None,
                fail_on: Vec::new(),
                max_bytes: default_max_response_bytes(),
            }
        }
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    pub struct OAuth2Config {
        #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
        pub auth_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub grant_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub token_url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub client_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub client_secret: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub assertion: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub bearer_token: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub username: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub password: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub api_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub placement: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub region: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub service: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub access_key_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub secret_access_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub secret_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub algorithm: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub signature_header: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub canonical_template: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub certificate: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub private_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub audience: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub scopes: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "is_default_oauth_cache")]
        pub cache: OAuth2Cache,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub cache_namespace: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub token_timeout_ms: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub token_response_max_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub request: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub response: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub apply: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub refresh_skew_seconds: Option<u64>,
        #[serde(default, skip_serializing_if = "is_false")]
        pub invalidate_on_unauthorized: bool,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(untagged)]
    pub enum OAuth2Cache {
        Enabled(bool),
        Settings {
            enabled: bool,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            namespace: Option<String>,
        },
    }

    impl Default for OAuth2Cache {
        fn default() -> Self {
            Self::Enabled(true)
        }
    }

    fn is_default_oauth_cache(cache: &OAuth2Cache) -> bool {
        matches!(cache, OAuth2Cache::Enabled(true))
    }

    fn cache_namespace(cache: &OAuth2Cache) -> Option<&str> {
        match cache {
            OAuth2Cache::Settings { namespace, .. } => namespace.as_deref(),
            OAuth2Cache::Enabled(_) => None,
        }
    }

    impl HttpConfig {
        pub fn validate(&self) -> Result<(), OperatorError> {
            if self.url.trim().is_empty() {
                return Err(OperatorError::invalid(format!("{KIND} url is required")));
            }
            if !matches!(
                self.method.trim().to_ascii_uppercase().as_str(),
                "GET" | "POST" | "PUT" | "PATCH" | "DELETE" | "HEAD" | "OPTIONS"
            ) {
                return Err(OperatorError::invalid(format!("{KIND} method is invalid")));
            }
            if !(0..=120_000).contains(&self.timeout_ms) {
                return Err(OperatorError::invalid(format!(
                    "{KIND} timeout_ms is out of range"
                )));
            }
            if self.max_redirects > 10 {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.REDIRECT_LIMIT",
                    "maxRedirects is outside the allowed range",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if let Some(response) = &self.response
                && response
                    .mode
                    .as_deref()
                    .is_some_and(|mode| !matches!(mode, "envelope" | "inline" | "artifact"))
            {
                return Err(OperatorError::invalid(format!(
                    "{KIND} response.mode is invalid"
                )));
            }
            if self.response.as_ref().is_some_and(|response| {
                response.max_bytes == 0 || response.max_bytes > 512 * 1024 * 1024
            }) {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
                    "response max_bytes is outside the allowed range",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if self.max_request_bytes == 0 || self.max_request_bytes > 512 * 1024 * 1024 {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.REQUEST_TOO_LARGE",
                    "request maxRequestBytes is outside the allowed range",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if self.body_encoding.as_deref().is_some_and(|encoding| {
                !matches!(encoding, "json" | "text" | "form" | "multipart" | "base64")
            }) {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.BODY_ENCODING",
                    "bodyEncoding is not supported",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if let Some(response) = &self.response {
                if response.response_as.as_deref().is_some_and(|encoding| {
                    !matches!(encoding, "json" | "text" | "bytes" | "artifact")
                }) {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.RESPONSE_ENCODING",
                        "response.as is not supported",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
                if response.artifact_threshold_bytes == 0
                    || response.artifact_threshold_bytes > response.max_bytes
                {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
                        "response artifactThresholdBytes is outside the allowed range",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
                if response.resume_from.is_some()
                    && (response
                        .resume_validator
                        .as_deref()
                        .is_none_or(str::is_empty)
                        || response.mode.as_deref() == Some("inline")
                        || response
                            .response_as
                            .as_deref()
                            .is_some_and(|as_type| as_type != "artifact"))
                {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.RANGE_INVALID",
                        "resuming an HTTP artifact requires an artifact response and validator",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
            }
            if let Some(auth) = &self.auth {
                let secret_ref = |value: &Option<String>| {
                    value.as_deref().is_some_and(|value| {
                        value
                            .strip_prefix("@secret.")
                            .is_some_and(|handle| !handle.is_empty())
                    })
                };
                let valid = match auth.auth_type.as_deref().unwrap_or("oauth2") {
                    "token_exchange" => valid_token_exchange(auth),
                    "oauth2" => {
                        matches!(
                            auth.grant_type.as_deref(),
                            Some("client_credentials" | "jwt_bearer")
                        ) && auth
                            .token_url
                            .as_deref()
                            .is_some_and(|value| !value.trim().is_empty())
                            && secret_ref(&auth.client_id)
                            && if auth.grant_type.as_deref() == Some("jwt_bearer") {
                                secret_ref(&auth.assertion) && auth.client_secret.is_none()
                            } else {
                                secret_ref(&auth.client_secret) && auth.assertion.is_none()
                            }
                            && auth
                                .cache_namespace
                                .as_deref()
                                .zip(cache_namespace(&auth.cache))
                                .is_none_or(|(outer, inner)| outer == inner)
                    }
                    "bearer" => secret_ref(&auth.bearer_token),
                    "basic" => secret_ref(&auth.username) && secret_ref(&auth.password),
                    "api_key" => {
                        secret_ref(&auth.api_key)
                            && auth
                                .name
                                .as_deref()
                                .zip(auth.placement.as_deref())
                                .is_some_and(|(name, placement)| match placement {
                                    "header" => valid_header_name(name),
                                    "query" => valid_query_parameter(name),
                                    _ => false,
                                })
                    }
                    "aws_sigv4" => {
                        secret_ref(&auth.access_key_id)
                            && secret_ref(&auth.secret_access_key)
                            && auth
                                .region
                                .as_deref()
                                .is_some_and(|value| !value.trim().is_empty())
                            && auth
                                .service
                                .as_deref()
                                .is_some_and(|value| !value.trim().is_empty())
                    }
                    "hmac" => {
                        (secret_ref(&auth.secret_key) || secret_ref(&auth.secret_access_key))
                            && matches!(auth.algorithm.as_deref(), Some("sha256"))
                            && auth
                                .signature_header
                                .as_deref()
                                .is_some_and(valid_header_name)
                            && auth
                                .canonical_template
                                .as_deref()
                                .is_some_and(|value| !value.is_empty())
                    }
                    "mtls" => secret_ref(&auth.certificate) && secret_ref(&auth.private_key),
                    _ => false,
                };
                if !valid {
                    return Err(OperatorError::invalid(format!(
                        "{KIND} auth configuration is invalid for its selected type"
                    )));
                }
                if auth
                    .token_timeout_ms
                    .is_some_and(|value| value == 0 || value > 120_000)
                {
                    return Err(OperatorError::invalid(format!(
                        "{KIND} auth.tokenTimeoutMs is out of range"
                    )));
                }
                if auth
                    .token_response_max_bytes
                    .is_some_and(|value| value == 0 || value > 512 * 1024 * 1024)
                {
                    return Err(OperatorError::new(
                        "FLEKTOR.HTTP.OAUTH_RESPONSE_TOO_LARGE",
                        "auth.tokenResponseMaxBytes is outside the allowed range",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
            }
            if self
                .effect_mode
                .as_deref()
                .is_some_and(|value| !matches!(value, "at_least_once" | "idempotent_by_key"))
            {
                return Err(OperatorError::invalid(format!(
                    "{KIND} effectMode is invalid"
                )));
            }
            if self.effect_mode.as_deref() == Some("idempotent_by_key")
                && self
                    .idempotency_header
                    .as_deref()
                    .is_none_or(|header| !valid_header_name(header))
            {
                return Err(OperatorError::invalid(format!(
                    "{KIND} idempotencyHeader is required for idempotent_by_key"
                )));
            }
            if self.effect_mode.as_deref() != Some("idempotent_by_key")
                && self.idempotency_header.is_some()
            {
                return Err(OperatorError::invalid(
                    "HTTP idempotencyHeader requires idempotent_by_key effectMode",
                ));
            }
            if self
                .trace_propagation
                .as_deref()
                .is_some_and(|value| value != "w3c" && value != "disabled")
            {
                return Err(OperatorError::invalid(format!(
                    "{KIND} tracePropagation must be w3c or disabled"
                )));
            }
            self.validate_pagination()?;
            if self.pagination.as_ref().is_some_and(|pagination| {
                !matches!(pagination.strategy.as_str(), "" | "none")
                    && (!matches!(
                        self.method.trim().to_ascii_uppercase().as_str(),
                        "GET" | "HEAD"
                    ) || self.body.is_some()
                        || self
                            .response
                            .as_ref()
                            .and_then(|response| response.response_as.as_deref())
                            .is_some_and(|encoding| encoding != "json"))
            }) {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.INVALID_PAGINATION",
                    "HTTP pagination requires a bodyless GET or HEAD with JSON responses",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            Ok(())
        }
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    pub struct PaginationConfig {
        #[serde(default)]
        pub strategy: String,
        #[serde(default)]
        pub next_pointer: Option<String>,
        #[serde(default)]
        pub items_pointer: Option<String>,
        #[serde(default)]
        pub cursor_parameter: Option<String>,
        #[serde(default)]
        pub page_parameter: Option<String>,
        #[serde(default)]
        pub offset_parameter: Option<String>,
        #[serde(default)]
        pub page_size: Option<u32>,
        #[serde(default = "default_max_pages")]
        pub max_pages: u32,
        #[serde(default = "default_max_items")]
        pub max_items: u64,
        #[serde(default = "default_max_bytes")]
        pub max_bytes: u64,
    }

    const fn default_max_pages() -> u32 {
        1
    }
    const fn default_max_items() -> u64 {
        1_000_000
    }
    const fn default_max_bytes() -> u64 {
        512 * 1024 * 1024
    }

    impl Default for PaginationConfig {
        fn default() -> Self {
            Self {
                strategy: String::new(),
                next_pointer: None,
                items_pointer: None,
                cursor_parameter: None,
                page_parameter: None,
                offset_parameter: None,
                page_size: None,
                max_pages: default_max_pages(),
                max_items: default_max_items(),
                max_bytes: default_max_bytes(),
            }
        }
    }

    impl PaginationConfig {
        pub fn validate(&self) -> Result<(), OperatorError> {
            if !matches!(
                self.strategy.as_str(),
                "" | "none"
                    | "link_header"
                    | "cursor"
                    | "page_number"
                    | "offset"
                    | "next_url_in_body"
            ) {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.INVALID_PAGINATION",
                    "pagination strategy is not supported",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if !self.strategy.is_empty()
                && self.strategy != "none"
                && (self.max_pages == 0
                    || self.max_pages > 1_000
                    || self.max_items == 0
                    || self.max_items > 1_000_000
                    || self.max_bytes == 0
                    || self.max_bytes > 512 * 1024 * 1024)
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.INVALID_PAGINATION",
                    "pagination bounds are invalid",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if self.strategy == "cursor"
                && (self
                    .next_pointer
                    .as_deref()
                    .is_none_or(|value| !value.starts_with('/'))
                    || self.cursor_parameter.as_deref().is_none_or(str::is_empty))
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.INVALID_PAGINATION",
                    "cursor pagination requires a JSON pointer and parameter",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if matches!(self.strategy.as_str(), "next_url_in_body")
                && self
                    .next_pointer
                    .as_deref()
                    .is_none_or(|value| !value.starts_with('/'))
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.INVALID_PAGINATION",
                    "body URL pagination requires a JSON pointer",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            if self
                .page_size
                .is_some_and(|value| value == 0 || value > 10_000)
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.INVALID_PAGINATION",
                    "pagination pageSize is outside the allowed range",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            Ok(())
        }
    }

    impl HttpConfig {
        fn validate_pagination(&self) -> Result<(), OperatorError> {
            self.pagination
                .as_ref()
                .map_or(Ok(()), PaginationConfig::validate)
        }
    }

    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "Serde skip_serializing_if callbacks require a reference"
    )]
    fn is_zero(value: &i32) -> bool {
        *value == 0
    }

    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "Serde skip_serializing_if callbacks require a reference"
    )]
    fn is_false(value: &bool) -> bool {
        !value
    }

    const fn default_max_redirects() -> u8 {
        5
    }

    fn valid_header_name(value: &str) -> bool {
        !value.is_empty()
            && value.bytes().all(|byte| {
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
            })
    }

    fn valid_query_parameter(value: &str) -> bool {
        !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
    }

    fn valid_token_exchange(auth: &OAuth2Config) -> bool {
        let Some(request) = auth.request.as_ref().and_then(Value::as_object) else {
            return false;
        };
        if request
            .keys()
            .any(|key| !["method", "url", "body"].contains(&key.as_str()))
            || request.get("method").and_then(Value::as_str) != Some("POST")
            || !request
                .get("url")
                .and_then(Value::as_str)
                .is_some_and(|url| {
                    (url.starts_with("https://") || url.starts_with("http://"))
                        && url.len() <= 8_192
                        && !url.chars().any(char::is_control)
                })
        {
            return false;
        }
        let Some(body) = request.get("body").and_then(Value::as_object) else {
            return false;
        };
        if body
            .keys()
            .any(|key| !["kind", "value"].contains(&key.as_str()))
        {
            return false;
        }
        let Some(kind) = body.get("kind").and_then(Value::as_str) else {
            return false;
        };
        let Some(value) = body.get("value") else {
            return false;
        };
        if !matches!(kind, "json" | "form")
            || !value.is_object()
            || !valid_token_body_value(value)
            || (kind == "form"
                && value
                    .as_object()
                    .is_some_and(|fields| fields.values().any(|field| !valid_form_value(field))))
        {
            return false;
        }

        let Some(response) = auth.response.as_ref().and_then(Value::as_object) else {
            return false;
        };
        if response.keys().any(|key| {
            ![
                "tokenPointer",
                "expiresFrom",
                "expiresInPointer",
                "expiresAtPointer",
                "defaultTtlSeconds",
            ]
            .contains(&key.as_str())
        }) || !response
            .get("tokenPointer")
            .and_then(Value::as_str)
            .is_some_and(valid_json_pointer)
            || response
                .get("expiresFrom")
                .and_then(Value::as_str)
                .is_some_and(|source| !matches!(source, "jwtExp" | "expiresIn" | "expiresAt"))
            || response
                .get("expiresInPointer")
                .and_then(Value::as_str)
                .is_some_and(|pointer| !valid_json_pointer(pointer))
            || response
                .get("expiresAtPointer")
                .and_then(Value::as_str)
                .is_some_and(|pointer| !valid_json_pointer(pointer))
            || response
                .get("defaultTtlSeconds")
                .is_some_and(|ttl| ttl.as_u64().is_none_or(|ttl| ttl == 0))
            || (response
                .get("defaultTtlSeconds")
                .and_then(Value::as_u64)
                .is_some()
                && auth.refresh_skew_seconds.unwrap_or(0)
                    >= response
                        .get("defaultTtlSeconds")
                        .and_then(Value::as_u64)
                        .unwrap_or(0))
            || (!response.contains_key("defaultTtlSeconds")
                && !response.contains_key("expiresInPointer")
                && !response.contains_key("expiresAtPointer")
                && response.get("expiresFrom").and_then(Value::as_str) != Some("jwtExp"))
        {
            return false;
        }
        let Some(apply) = auth.apply.as_ref().and_then(Value::as_object) else {
            return auth.apply.is_none();
        };
        !apply
            .keys()
            .any(|key| !["header", "prefix"].contains(&key.as_str()))
            && apply
                .get("header")
                .and_then(Value::as_str)
                .is_none_or(valid_header_name)
            && apply
                .get("prefix")
                .and_then(Value::as_str)
                .is_none_or(|prefix| {
                    prefix.len() <= 512 && !prefix.bytes().any(|byte| byte.is_ascii_control())
                })
    }

    fn valid_token_body_value(value: &Value) -> bool {
        match value {
            Value::Object(object) if object.contains_key("secretHandle") => {
                object.len() == 1
                    && object
                        .get("secretHandle")
                        .and_then(Value::as_str)
                        .is_some_and(|handle| !handle.trim().is_empty() && handle.len() <= 256)
            }
            Value::Object(object) => {
                !object.keys().any(|key| {
                    key.starts_with('$')
                        || matches!(key.as_str(), "expr" | "expression" | "template")
                }) && object.values().all(valid_token_body_value)
            }
            Value::Array(values) => values.iter().all(valid_token_body_value),
            _ => true,
        }
    }

    fn valid_form_value(value: &Value) -> bool {
        match value {
            Value::Object(object) => {
                object.len() == 1
                    && object
                        .get("secretHandle")
                        .and_then(Value::as_str)
                        .is_some_and(|handle| !handle.trim().is_empty() && handle.len() <= 256)
            }
            Value::Array(_) => false,
            _ => true,
        }
    }

    fn valid_json_pointer(value: &str) -> bool {
        if value.is_empty() {
            return true;
        }
        if !value.starts_with('/') {
            return false;
        }
        let bytes = value.as_bytes();
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'~' {
                if !matches!(bytes.get(index + 1), Some(b'0' | b'1')) {
                    return false;
                }
                index += 1;
            }
            index += 1;
        }
        true
    }
}

pub fn parse_request_config(value: &Value) -> Result<config::HttpConfig, OperatorError> {
    let mut object = value
        .as_object()
        .cloned()
        .ok_or_else(|| OperatorError::invalid("FLEKTOR.HTTP request must be an object"))?;
    if let Some(auth) = object.get("auth").and_then(Value::as_object) {
        let auth_type = auth.get("type").and_then(Value::as_str).unwrap_or("oauth2");
        let supported_fields: &[&str] = match auth_type {
            "oauth2" => &[
                "type",
                "grantType",
                "tokenUrl",
                "clientId",
                "clientSecret",
                "assertion",
                "audience",
                "scopes",
                "cache",
                "cacheNamespace",
                "tokenTimeoutMs",
                "tokenResponseMaxBytes",
                "invalidateOnUnauthorized",
            ],
            "token_exchange" => &[
                "type",
                "request",
                "response",
                "apply",
                "refreshSkewSeconds",
                "cache",
                "tokenTimeoutMs",
                "tokenResponseMaxBytes",
                "invalidateOnUnauthorized",
            ],
            "bearer" => &["type", "bearerToken"],
            "basic" => &["type", "username", "password"],
            "api_key" => &["type", "apiKey", "placement", "name"],
            "aws_sigv4" => &[
                "type",
                "region",
                "service",
                "accessKeyId",
                "secretAccessKey",
            ],
            "hmac" => &[
                "type",
                "algorithm",
                "signatureHeader",
                "canonicalTemplate",
                "secretKey",
                "secretAccessKey",
            ],
            "mtls" => &["type", "certificate", "privateKey"],
            _ => &[],
        };
        let has_conflicting_hmac_keys = auth_type == "hmac"
            && auth.contains_key("secretKey")
            && auth.contains_key("secretAccessKey");
        if has_conflicting_hmac_keys
            || auth
                .keys()
                .any(|field| !supported_fields.contains(&field.as_str()))
        {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.FIELD_UNSUPPORTED",
                "HTTP authentication contains a field unsupported by its selected type",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
    }
    object
        .entry("method")
        .or_insert_with(|| Value::String("GET".into()));
    let config: config::HttpConfig =
        serde_json::from_value(Value::Object(object)).map_err(|_error| {
            OperatorError::invalid(format!("{KIND} config: {error}", error = "<redacted>"))
        })?;
    config.validate()?;
    Ok(config)
}

pub use crate::http::graphql::GraphqlConfig;
#[cfg(feature = "http")]
pub use crate::http::graphql::{graphql_descriptor, graphql_validator};

#[cfg(feature = "http")]
#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned HTTP capability."
)]
pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 2,
        label: "HTTP request".into(),
        description: "Invokes an HTTP endpoint through the host capability boundary.".into(),
        category: "integrations".into(),
        icon: "globe".into(),
        config_schema: json!({
            "type": "object",
            "required": ["url", "method"],
            "properties": {
                "url": {"type": "string", "minLength": 1},
                "method": {"type": "string"},
                "resource": {"type": "string"},
                "headers": {"type": "object"},
                "query": {"type": "object"},
                "cookies": {"type": "object"},
                "body": {},
                "bodyEncoding": {"type": "string"},
                "maxRequestBytes": {"type": "integer", "minimum": 1, "maximum": 536870912, "default": 10485760},
                "timeoutMs": {"type": "integer", "minimum": 0, "maximum": 120000},
                "followRedirects": {"type": "boolean"},
                "maxRedirects": {"type": "integer", "minimum": 0, "maximum": 10, "default": 5},
                "insecureSkipTlsVerify": {"type": "boolean"},
                "response": {"type": "object", "properties": {"mode": {"enum": ["envelope", "inline", "artifact"]}, "as": {"enum": ["json", "text", "bytes", "artifact"]}, "artifactThresholdBytes": {"type": "integer", "minimum": 1, "maximum": 536870912, "default": 1048576}, "resumeFrom": {"type": "object"}, "resumeValidator": {"type": "string", "minLength": 1}, "failOn": {"type": "array", "items": {"type": "integer", "minimum": 100, "maximum": 599}}, "maxBytes": {"type": "integer", "minimum": 1, "maximum": 536870912}}, "additionalProperties": false},
                "auth": auth_config_schema(),
                "effectMode": {"type": "string", "enum": ["at_least_once", "idempotent_by_key"], "default": "at_least_once"},
                "idempotencyHeader": {"type": "string", "minLength": 1},
                "tracePropagation": {"type": "string", "enum": ["w3c", "disabled"]},
                "pagination": {"type": "object", "properties": {"strategy": {"enum": ["none", "link_header", "cursor", "page_number", "offset", "next_url_in_body"]}, "nextPointer": {"type": "string"}, "itemsPointer": {"type": "string"}, "cursorParameter": {"type": "string"}, "pageParameter": {"type": "string"}, "offsetParameter": {"type": "string"}, "pageSize": {"type": "integer", "minimum": 1, "maximum": 10000}, "maxPages": {"type": "integer", "minimum": 1, "maximum": 1000}, "maxItems": {"type": "integer", "minimum": 1, "maximum": 1000000}, "maxBytes": {"type": "integer", "minimum": 1, "maximum": 536870912}}, "additionalProperties": false}
            }
        })
        .as_object()
        .cloned()
        .unwrap_or_default(),
        output_schema: json!({"type": "object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({"terminal": false})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: vec![CAPABILITY.into(), "http".into(), "external".into()],
        required_ports: vec!["http".into()],
        capability_requirements: vec![CapabilityRequirement::standard(CAPABILITY)
            .expect("versioned HTTP capability")],
        effect: Some(EffectDeclaration::from_config("effectMode")),
        effect_variants: [
            (
                "at_least_once".into(),
                EffectVariant {
                    class: EffectClass::AtLeastOnce,
                    key_placement: Some("host capability invocation context".into()),
                    dedup_window_ms: None,
                },
            ),
            (
                "idempotent_by_key".into(),
                EffectVariant {
                    class: EffectClass::IdempotentByKey,
                    key_placement: Some("configured outbound HTTP header".into()),
                    dedup_window_ms: None,
                },
            ),
        ]
        .into(),
        ..Default::default()
    }
}

#[cfg(feature = "http")]
fn auth_config_schema() -> Value {
    let token_exchange_request = json!({
        "type": "object",
        "required": ["method", "url", "body"],
        "properties": {
            "method": {"const": "POST"},
            "url": {"type": "string", "minLength": 1, "maxLength": 8192},
            "body": {
                "type": "object",
                "required": ["kind", "value"],
                "properties": {
                    "kind": {"enum": ["json", "form"]},
                    "value": {"type": "object"}
                },
                "additionalProperties": false
            }
        },
        "additionalProperties": false
    });
    let token_exchange_response = json!({
        "type": "object",
        "required": ["tokenPointer"],
        "properties": {
            "tokenPointer": {"type": "string", "pattern": "^(?:/(?:[^~/]|~[01])*)*$"},
            "expiresFrom": {"enum": ["jwtExp", "expiresIn", "expiresAt"]},
            "expiresInPointer": {"type": "string", "pattern": "^(?:/(?:[^~/]|~[01])*)*$"},
            "expiresAtPointer": {"type": "string", "pattern": "^(?:/(?:[^~/]|~[01])*)*$"},
            "defaultTtlSeconds": {"type": "integer", "minimum": 1}
        },
        "additionalProperties": false
    });
    let token_exchange_apply = json!({
        "type": "object",
        "properties": {
            "header": {"type": "string", "pattern": "^[!#$%&'*+.^_\\u0060|~0-9A-Za-z-]+$"},
            "prefix": {"type": "string", "maxLength": 512}
        },
        "additionalProperties": false
    });
    json!({
        "type": "object",
        "properties": {
            "type": {"type": "string", "enum": ["oauth2", "bearer", "basic", "api_key", "aws_sigv4", "hmac", "mtls", "token_exchange"]},
            "grantType": {},
            "tokenUrl": {"type": "string", "minLength": 1},
            "clientId": {"type": "string", "pattern": "^@secret\\."},
            "clientSecret": {"type": "string", "pattern": "^@secret\\."},
            "assertion": {"type": "string", "pattern": "^@secret\\."},
            "bearerToken": {"type": "string", "pattern": "^@secret\\."},
            "username": {"type": "string", "pattern": "^@secret\\."},
            "password": {"type": "string", "pattern": "^@secret\\."},
            "apiKey": {"type": "string", "pattern": "^@secret\\."},
            "placement": {"enum": ["header", "query"]},
            "name": {"type": "string", "minLength": 1, "maxLength": 256},
            "region": {"type": "string"},
            "service": {"type": "string"},
            "accessKeyId": {"type": "string", "pattern": "^@secret\\."},
            "secretAccessKey": {"type": "string", "pattern": "^@secret\\."},
            "secretKey": {"type": "string", "pattern": "^@secret\\."},
            "algorithm": {"const": "sha256"},
            "signatureHeader": {"type": "string", "minLength": 1},
            "canonicalTemplate": {"type": "string", "minLength": 1},
            "certificate": {"type": "string", "pattern": "^@secret\\."},
            "privateKey": {"type": "string", "pattern": "^@secret\\."},
            "audience": {"type": "string"},
            "scopes": {"type": "array", "items": {"type": "string"}},
            "cache": {"oneOf": [{"type": "boolean"}, {"type": "object", "required": ["enabled"], "properties": {"enabled": {"type": "boolean"}, "namespace": {"type": "string"}}, "additionalProperties": false}]},
            "cacheNamespace": {"type": "string"},
            "tokenTimeoutMs": {"type": "integer", "minimum": 1, "maximum": 120000},
            "invalidateOnUnauthorized": {"type": "boolean"},
            "request": token_exchange_request,
            "response": token_exchange_response,
            "apply": token_exchange_apply,
            "refreshSkewSeconds": {"type": "integer", "minimum": 0, "maximum": 31536000},
            "tokenResponseMaxBytes": {"type": "integer", "minimum": 1, "maximum": 536870912}
        },
        "additionalProperties": false
    })
}

#[cfg(test)]
mod tests {
    use crate::http::connector::{
        GRAPHQL_KIND, GraphqlConfig, KIND, config::HttpConfig, parse_request_config,
    };
    use serde_json::json;

    #[test]
    fn http_configuration_accepts_secret_backed_oauth() {
        let config: HttpConfig = serde_json::from_value(json!({
            "url": "https://example.invalid",
            "method": "GET",
            "auth": {
                "grantType": "client_credentials",
                "tokenUrl": "https://issuer.invalid/token",
                "clientId": "@secret.CLIENT_ID",
                "clientSecret": "@secret.CLIENT_SECRET"
            }
        }))
        .expect("OAuth config");

        assert_eq!(KIND, "FLEKTOR.HTTP:REQUEST");
        assert!(config.validate().is_ok());
    }

    #[test]
    fn token_exchange_configuration_accepts_static_secret_references() {
        let config = parse_request_config(&json!({
            "url": "https://service.invalid/decision",
            "method": "POST",
            "auth": {
                "type": "token_exchange",
                "request": {
                    "method": "POST",
                    "url": "https://tokens.invalid/auth",
                    "body": {
                        "kind": "json",
                        "value": {
                            "client_id": {"secretHandle": "token-client-id"},
                            "audience": "https://service.invalid"
                        }
                    }
                },
                "response": {
                    "tokenPointer": "/access_token",
                    "expiresFrom": "jwtExp",
                    "expiresInPointer": "/expires_in",
                    "defaultTtlSeconds": 300
                },
                "apply": {"header": "X-Service-Token", "prefix": "Token "},
                "refreshSkewSeconds": 60,
                "cache": {"enabled": true, "namespace": "decisions"},
                "tokenTimeoutMs": 5000,
                "tokenResponseMaxBytes": 65536,
                "invalidateOnUnauthorized": true
            }
        }))
        .expect("valid token exchange configuration");

        assert_eq!(
            config
                .auth
                .as_ref()
                .and_then(|auth| auth.auth_type.as_deref()),
            Some("token_exchange")
        );
    }

    #[test]
    fn token_exchange_rejects_expressions_bad_pointers_and_invalid_skew() {
        let request = json!({
            "method": "POST",
            "url": "https://tokens.invalid/auth",
            "body": {"kind": "json", "value": {"audience": "service"}}
        });
        let response = json!({
            "tokenPointer": "/access_token",
            "expiresFrom": "expiresIn",
            "expiresInPointer": "/expires_in"
        });
        let invalid_auth = [
            json!({
                "type": "token_exchange",
                "request": {
                    "method": "POST",
                    "url": "https://tokens.invalid/auth",
                    "body": {
                        "kind": "json",
                        "value": {"audience": {"$ref": "input.audience"}}
                    }
                },
                "response": response
            }),
            json!({
                "type": "token_exchange",
                "request": request,
                "response": {
                    "tokenPointer": "/access~2token",
                    "expiresFrom": "expiresIn",
                    "expiresInPointer": "/expires_in"
                }
            }),
            json!({
                "type": "token_exchange",
                "request": request,
                "response": {
                    "tokenPointer": "/access_token",
                    "expiresFrom": "expiresIn",
                    "expiresInPointer": "/expires_in",
                    "defaultTtlSeconds": 30
                },
                "refreshSkewSeconds": 30
            }),
            json!({
                "type": "token_exchange",
                "request": request,
                "response": response,
                "apply": {"header": "bad header"}
            }),
        ];
        for auth in invalid_auth {
            assert!(
                parse_request_config(&json!({
                    "url": "https://service.invalid/decision",
                    "method": "GET",
                    "auth": auth
                }))
                .is_err()
            );
        }
    }

    #[test]
    fn http_configuration_accepts_generic_hmac_secret_key() {
        let config: HttpConfig = serde_json::from_value(json!({
            "url": "https://example.invalid",
            "method": "POST",
            "body": {"id": 1},
            "auth": {
                "type": "hmac",
                "secretKey": "@secret.SIGNING_KEY",
                "algorithm": "sha256",
                "signatureHeader": "x-signature",
                "canonicalTemplate": "{method}\n{path}\n{body_sha256}"
            }
        }))
        .expect("HMAC config");

        assert!(config.validate().is_ok());
    }

    #[test]
    fn query_api_key_name_is_not_limited_to_header_token_syntax() {
        let config: HttpConfig = serde_json::from_value(json!({
            "url": "https://example.invalid",
            "method": "GET",
            "auth": {
                "type": "api_key",
                "apiKey": "@secret.API_KEY",
                "placement": "query",
                "name": "api.key"
            }
        }))
        .expect("API key config");

        assert!(config.validate().is_ok());
    }

    #[test]
    fn request_config_rejects_auth_fields_ignored_by_the_selected_type() {
        let error = parse_request_config(&json!({
            "url": "https://example.invalid",
            "method": "GET",
            "auth": {
                "type": "bearer",
                "bearerToken": "@secret.API_TOKEN",
                "clientSecret": "@secret.UNUSED"
            }
        }))
        .expect_err("unrelated secret field");

        assert_eq!(error.code, "FLEKTOR.HTTP.FIELD_UNSUPPORTED");
    }

    #[test]
    fn graphql_configuration_requires_one_document_source() {
        let config: GraphqlConfig = serde_json::from_value(json!({
            "endpoint": "https://example.invalid/graphql",
            "operationType": "query",
            "document": "query { ping }"
        }))
        .expect("GraphQL config");

        assert_eq!(GRAPHQL_KIND, "FLEKTOR.HTTP:GRAPHQL");
        assert!(config.validate().is_ok());
    }
}

use std::collections::BTreeMap;
use std::fmt;

use async_trait::async_trait;
use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use flektor_plugin_sdk::OperatorError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpInvocationContext {
    pub deadline_unix_ms: Option<u64>,
    pub hermetic: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SecretHandle(pub String);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpResponsePolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, rename = "as", skip_serializing_if = "Option::is_none")]
    pub response_as: Option<String>,
    #[serde(default = "default_http_artifact_threshold_bytes")]
    pub artifact_threshold_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_from: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_validator: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fail_on: Vec<u16>,
    #[serde(default = "default_http_response_max_bytes")]
    pub max_bytes: u64,
}

const fn default_http_response_max_bytes() -> u64 {
    512 * 1024 * 1024
}

const fn default_http_artifact_threshold_bytes() -> u64 {
    1024 * 1024
}

const fn default_http_request_max_bytes() -> u64 {
    10 * 1024 * 1024
}

const fn default_http_max_redirects() -> u8 {
    5
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde skip_serializing_if callbacks require a reference"
)]
fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HttpAuthCache {
    Enabled(bool),
    Settings {
        enabled: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        namespace: Option<String>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HttpAuth {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub auth_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertion: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearer_token: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_key: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub algorithm: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_header: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key: Option<SecretHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<HttpAuthCache>,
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
#[serde(rename_all = "camelCase")]
pub struct HttpPagination {
    #[serde(default)]
    pub strategy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_pointer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items_pointer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_parameter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_parameter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset_parameter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(default = "default_http_max_pages")]
    pub max_pages: u32,
    #[serde(default = "default_http_max_items")]
    pub max_items: u64,
    #[serde(default = "default_http_response_max_bytes")]
    pub max_bytes: u64,
}

const fn default_http_max_pages() -> u32 {
    1
}

const fn default_http_max_items() -> u64 {
    1_000_000
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpRequest {
    pub url: String,
    #[serde(default = "default_http_method")]
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<BTreeMap<String, HeaderValues>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cookies: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_encoding: Option<String>,
    #[serde(default = "default_http_request_max_bytes")]
    pub max_request_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub follow_redirects: bool,
    #[serde(default = "default_http_max_redirects")]
    pub max_redirects: u8,
    #[serde(default)]
    pub insecure_skip_tls_verify: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<HttpResponsePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<HttpAuth>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_propagation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pagination: Option<HttpPagination>,
}

impl HttpRequest {
    pub fn from_value(value: Value) -> Result<Self, OperatorError> {
        serde_json::from_value(value).map_err(|_error| {
            OperatorError::invalid(format!("HTTP request: {error}", error = "<redacted>"))
        })
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum HeaderValues {
    Single(String),
    Multiple(Vec<String>),
}

impl<'de> Deserialize<'de> for HeaderValues {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct HeaderValuesVisitor;

        impl<'de> Visitor<'de> for HeaderValuesVisitor {
            type Value = HeaderValues;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a string or an array of strings")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(HeaderValues::Single(value.to_owned()))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(HeaderValues::Single(value))
            }

            fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut values = Vec::new();
                while let Some(value) = sequence.next_element::<serde_json::Value>()? {
                    values.push(
                        value
                            .as_str()
                            .ok_or_else(|| {
                                de::Error::custom("header arrays must contain only strings")
                            })?
                            .to_owned(),
                    );
                }
                Ok(HeaderValues::Multiple(values))
            }
        }

        deserializer.deserialize_any(HeaderValuesVisitor)
    }
}

fn default_http_method() -> String {
    "GET".into()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpResponse {
    pub status_code: u16,
    pub headers: BTreeMap<String, Vec<String>>,
    pub body: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PersistedQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, alias = "sha256Hash", skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphqlResponse {
    #[serde(default = "default_graphql_mode")]
    pub mode: String,
    #[serde(default = "default_graphql_max_bytes")]
    pub max_bytes: u64,
}

impl Default for GraphqlResponse {
    fn default() -> Self {
        Self {
            mode: default_graphql_mode(),
            max_bytes: default_graphql_max_bytes(),
        }
    }
}

const fn default_graphql_max_bytes() -> u64 {
    1024 * 1024
}

fn default_graphql_mode() -> String {
    "inline".into()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GraphqlPagination {
    pub strategy: String,
    pub items_pointer: String,
    pub next_pointer: String,
    pub has_next_pointer: String,
    pub variable: String,
    #[serde(default = "default_graphql_max_pages")]
    pub max_pages: u32,
    #[serde(default = "default_graphql_max_items")]
    pub max_items: u64,
}

const fn default_graphql_max_pages() -> u32 {
    1
}

const fn default_graphql_max_items() -> u64 {
    10_000
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphqlRequest {
    pub endpoint: String,
    #[serde(default = "default_graphql_operation_type")]
    pub operation_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persisted_query: Option<PersistedQuery>,
    #[serde(default)]
    pub variables: Map<String, Value>,
    #[serde(default)]
    pub response: GraphqlResponse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pagination: Option<GraphqlPagination>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<Map<String, Value>>,
}

fn default_graphql_operation_type() -> String {
    "query".into()
}

impl GraphqlRequest {
    pub fn from_value(value: Value) -> Result<Self, OperatorError> {
        serde_json::from_value(value).map_err(|_error| {
            OperatorError::invalid(format!("GraphQL request: {error}", error = "<redacted>"))
        })
    }
}

#[async_trait]
pub trait HttpInfrastructure: Send + Sync {
    async fn request(
        &self,
        context: HttpInvocationContext,
        request: HttpRequest,
    ) -> Result<HttpResponse, OperatorError>;

    async fn graphql(
        &self,
        context: HttpInvocationContext,
        request: GraphqlRequest,
    ) -> Result<Value, OperatorError>;
}

#[cfg(test)]
mod tests {
    use crate::http::contract::{GraphqlRequest, HttpRequest};

    use serde_json::json;

    #[test]
    fn request_contract_round_trips_secret_handles_and_json_body() {
        let input = json!({
            "url": "https://example.invalid",
            "method": "POST",
            "headers": {"x-test": "one"},
            "body": {"value": 3},
            "auth": {
                "grantType": "client_credentials",
                "tokenUrl": "https://issuer.invalid/token",
                "clientId": "@secret.CLIENT_ID",
                "clientSecret": "@secret.CLIENT_SECRET"
            }
        });

        let request = HttpRequest::from_value(input).expect("request");

        assert_eq!(request.url, "https://example.invalid");
        assert_eq!(request.body, Some(json!({"value": 3})));
        assert_eq!(
            request
                .auth
                .expect("auth")
                .client_secret
                .expect("client secret")
                .0,
            "@secret.CLIENT_SECRET"
        );
    }

    #[test]
    fn request_contract_preserves_token_exchange_configuration() {
        let request = HttpRequest::from_value(json!({
            "url": "https://service.invalid/decision",
            "method": "POST",
            "auth": {
                "type": "token_exchange",
                "request": {
                    "method": "POST",
                    "url": "https://tokens.invalid/auth",
                    "body": {
                        "kind": "json",
                        "value": {"client_secret": {"secretHandle": "service-secret"}}
                    }
                },
                "response": {
                    "tokenPointer": "/access_token",
                    "expiresFrom": "expiresIn",
                    "expiresInPointer": "/expires_in"
                },
                "apply": {"header": "X-Service-Token", "prefix": "Token "},
                "refreshSkewSeconds": 30,
                "tokenResponseMaxBytes": 65536
            }
        }))
        .expect("token exchange request");

        let auth = request.auth.expect("token exchange auth");
        assert_eq!(auth.auth_type.as_deref(), Some("token_exchange"));
        assert_eq!(
            auth.request.expect("token request")["body"]["value"]["client_secret"]["secretHandle"],
            "service-secret"
        );
        assert_eq!(auth.refresh_skew_seconds, Some(30));
    }

    #[test]
    fn graphql_contract_defaults_to_query_operations() {
        let request = GraphqlRequest::from_value(json!({
            "endpoint": "https://example.invalid/graphql",
            "operationType": "query",
            "document": "query { ping }"
        }))
        .expect("graphql request");

        assert_eq!(request.operation_type, "query");
    }
}

#[cfg(feature = "http")]
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, EffectClass, EffectDeclaration, EffectVariant,
    OperatorDescriptor,
};
use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
#[cfg(feature = "http")]
use serde_json::json;
use serde_json::{Map, Value};

#[cfg(feature = "http")]
use crate::http::connector::{GRAPHQL_CAPABILITY, GRAPHQL_KIND};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PersistedQuery {
    pub id: String,
    pub digest: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GraphqlResponse {
    #[serde(default = "default_graphql_mode")]
    pub mode: String,
    #[serde(default = "default_graphql_max_bytes")]
    pub max_bytes: u64,
}

const fn default_graphql_max_bytes() -> u64 {
    1024 * 1024
}
fn default_graphql_mode() -> String {
    "inline".into()
}

impl Default for GraphqlResponse {
    fn default() -> Self {
        Self {
            mode: default_graphql_mode(),
            max_bytes: default_graphql_max_bytes(),
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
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

impl Default for GraphqlPagination {
    fn default() -> Self {
        Self {
            strategy: String::new(),
            items_pointer: String::new(),
            next_pointer: String::new(),
            has_next_pointer: String::new(),
            variable: String::new(),
            max_pages: default_graphql_max_pages(),
            max_items: default_graphql_max_items(),
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GraphqlConfig {
    pub endpoint: String,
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
    #[serde(default = "default_graphql_effect_mode")]
    pub effect_mode: String,
    #[serde(default)]
    pub auth: Option<Map<String, Value>>,
}

pub(crate) fn default_graphql_effect_mode() -> String {
    "at_least_once".into()
}

impl GraphqlConfig {
    /// Validates the endpoint, document source, variables, effect selection, response bounds, and pagination.
    ///
    /// A configuration must provide exactly one of an inline document or a persisted-query
    /// reference.
    /// Inline documents are size-bounded, rejected when they request introspection, and checked
    /// for balanced delimiters. Variables, response bytes, retry modes, and cursor pagination are
    /// validated against the configured response and pagination bounds. This is a configuration
    /// guard; the remote GraphQL service remains
    /// responsible for validating the document against its schema.
    ///
    /// # Errors
    ///
    /// Returns an [`OperatorError`] with a validation or policy classification when any required
    /// field or limit is invalid, both document sources are present (or both are absent), the
    /// document is malformed or requests introspection, or retry and pagination constraints fail.
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_http::GraphqlConfig;
    /// use serde_json::json;
    ///
    /// // Arrange
    /// let config: GraphqlConfig = serde_json::from_value(json!({
    ///     "endpoint": "https://api.example.test/graphql",
    ///     "operationType": "query",
    ///     "document": "query { status }"
    /// }))?;
    /// // Act
    /// let validation = config.validate();
    ///
    /// // Assert
    /// assert!(validation.is_ok());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.endpoint.trim().is_empty() || self.endpoint.len() > 8192 {
            return Err(OperatorError::invalid(
                "FLEKTOR.HTTP:GRAPHQL endpoint is invalid",
            ));
        }
        if !matches!(self.operation_type.as_str(), "query" | "mutation") {
            return Err(OperatorError::invalid(
                "FLEKTOR.HTTP:GRAPHQL operation_type is invalid",
            ));
        }
        if self.document.is_some() == self.persisted_query.is_some() {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.GRAPHQL_DOCUMENT",
                "exactly one document or persisted query is required",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        if let Some(document) = &self.document {
            if document.is_empty()
                || document.len() > 64 * 1024
                || document.contains("__schema")
                || document.contains("__type")
            {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.GRAPHQL_INTROSPECTION",
                    "GraphQL document is empty, too large, or requests introspection",
                )
                .with_kind(ConnectorErrorKind::Policy));
            }
            validate_graphql_document(document)?;
        }
        if let Some(query) = &self.persisted_query
            && (query.id.trim().is_empty()
                || query.id.len() > 256
                || !is_sha256_digest(&query.digest))
        {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.GRAPHQL_PERSISTED_QUERY",
                "persisted query identity is invalid",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        let variables_size = serde_json::to_vec(&self.variables)
            .map_err(|error| OperatorError::invalid(error.to_string()))?
            .len();
        if variables_size > 256 * 1024 {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.GRAPHQL_VARIABLES_TOO_LARGE",
                "GraphQL variables exceed 256 KiB",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        if !matches!(self.response.mode.as_str(), "inline" | "artifact")
            || self.response.max_bytes == 0
            || self.response.max_bytes > 512 * 1024 * 1024
        {
            return Err(OperatorError::invalid(
                "FLEKTOR.HTTP:GRAPHQL response bounds are invalid",
            ));
        }
        if !matches!(
            self.effect_mode.as_str(),
            "at_least_once" | "idempotent_by_key"
        ) {
            return Err(OperatorError::invalid(
                "FLEKTOR.HTTP:GRAPHQL effect_mode is invalid",
            ));
        }
        if self.effect_mode == "idempotent_by_key" && self.operation_type != "mutation" {
            return Err(OperatorError::invalid(
                "FLEKTOR.HTTP:GRAPHQL idempotent_by_key is only supported for mutations",
            ));
        }
        if self.operation_type == "mutation"
            && self.effect_mode == "idempotent_by_key"
            && self.operation_name.as_deref().is_none_or(str::is_empty)
        {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.GRAPHQL_RETRY_UNSAFE",
                "idempotent mutations require operation_name",
            )
            .with_kind(ConnectorErrorKind::Policy));
        }
        if let Some(pagination) = &self.pagination
            && (pagination.strategy != "cursor"
                || !pagination.items_pointer.starts_with('/')
                || !pagination.next_pointer.starts_with('/')
                || !pagination.has_next_pointer.starts_with('/')
                || pagination.variable.trim().is_empty()
                || pagination.max_pages == 0
                || pagination.max_pages > 1_000
                || pagination.max_items == 0
                || pagination.max_items > 1_000_000)
        {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.GRAPHQL_PAGINATION",
                "GraphQL cursor pagination is invalid",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        Ok(())
    }
}

fn validate_graphql_document(document: &str) -> Result<(), OperatorError> {
    // This intentionally checks delimiter balance only. It is a bounded structural guard, not a
    // substitute for parsing the GraphQL grammar or validating fields against a remote schema.
    let mut stack = Vec::new();
    for byte in document.bytes() {
        match byte {
            b'{' | b'(' | b'[' => stack.push(byte),
            b'}' => close_graphql_delimiter(&mut stack, b'{')?,
            b')' => close_graphql_delimiter(&mut stack, b'(')?,
            b']' => close_graphql_delimiter(&mut stack, b'[')?,
            _ => {}
        }
    }
    if stack.is_empty() {
        Ok(())
    } else {
        Err(OperatorError::new(
            "FLEKTOR.HTTP.GRAPHQL_DOCUMENT",
            "GraphQL document has unbalanced delimiters",
        )
        .with_kind(ConnectorErrorKind::Validation))
    }
}

fn close_graphql_delimiter(stack: &mut Vec<u8>, expected: u8) -> Result<(), OperatorError> {
    if stack.pop() == Some(expected) {
        Ok(())
    } else {
        Err(OperatorError::new(
            "FLEKTOR.HTTP.GRAPHQL_DOCUMENT",
            "GraphQL document has unbalanced delimiters",
        )
        .with_kind(ConnectorErrorKind::Validation))
    }
}

fn is_sha256_digest(value: &str) -> bool {
    value.len() == 71
        && value.starts_with("sha256:")
        && value[7..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

#[cfg(feature = "http")]
#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned GraphQL capability."
)]
pub fn graphql_descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: GRAPHQL_KIND.into(),
        schema_version: 2,
        label: "HTTP GraphQL".into(),
        description: "Executes a bounded GraphQL query or mutation through a host capability.".into(),
        category: "integrations".into(),
        icon: "globe".into(),
        config_schema: json!({
            "type": "object",
            "required": ["endpoint", "operationType"],
            "properties": {
                "endpoint": {"type": "string", "minLength": 1},
                "operationType": {"enum": ["query", "mutation"]},
                "operationName": {"type": "string"},
                "document": {"type": "string", "maxLength": 65536},
                "persistedQuery": {"type": "object", "required": ["id", "digest"]},
                "variables": {"type": "object"},
                "response": {"type": "object", "properties": {"mode": {"enum": ["inline", "artifact"]}, "maxBytes": {"type": "integer", "minimum": 1, "maximum": 536870912}}, "additionalProperties": false},
                "pagination": {"type": "object", "required": ["strategy", "itemsPointer", "nextPointer", "hasNextPointer", "variable"], "properties": {"strategy": {"const": "cursor"}, "itemsPointer": {"type": "string", "pattern": "^/"}, "nextPointer": {"type": "string", "pattern": "^/"}, "hasNextPointer": {"type": "string", "pattern": "^/"}, "variable": {"type": "string", "minLength": 1}, "maxPages": {"type": "integer", "minimum": 1, "maximum": 1000}, "maxItems": {"type": "integer", "minimum": 1, "maximum": 1000000}}, "additionalProperties": false},
                "effectMode": {"type": "string", "enum": ["at_least_once", "idempotent_by_key"], "default": "at_least_once"},
                "auth": {"type": "object"}
            },
            "additionalProperties": false
        }).as_object().cloned().unwrap_or_default(),
        output_schema: json!({"type": "object", "properties": {"data": {}, "errors": {"type": "array"}}}).as_object().cloned().unwrap_or_default(),
        graph_rules: json!({"terminal": false}).as_object().cloned().unwrap_or_default(),
        capabilities: vec![GRAPHQL_CAPABILITY.into(), "http".into(), "external".into()],
        required_ports: vec!["http".into()],
        capability_requirements: vec![CapabilityRequirement::standard(GRAPHQL_CAPABILITY)
            .expect("versioned GraphQL capability")],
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
                    key_placement: Some("GraphQL capability effect_key field".into()),
                    dedup_window_ms: None,
                },
            ),
        ]
        .into(),
        ..Default::default()
    }
}

#[cfg(feature = "http")]
pub fn graphql_validator(config: &Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<GraphqlConfig>(Value::Object(config.clone()))
        .map_err(|_error| {
            ConnectorError::InvalidOperator(format!(
                "{GRAPHQL_KIND} config: {error}",
                error = "<redacted>"
            ))
        })?
        .validate()
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

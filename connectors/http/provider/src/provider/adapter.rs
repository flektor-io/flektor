use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::Arc;

use async_trait::async_trait;
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorErrorKind, ConnectorPackageManifest,
    Invocation, OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration,
    StaticConnectorPackage,
};
use serde_json::{Map, Value, json};

use super::contract::{GraphqlRequest, HttpRequest};
use crate::provider_http::connector::internal::{
    CAPABILITY, GRAPHQL_CAPABILITY, GRAPHQL_KIND, KIND, OWNER, descriptor, graphql_descriptor,
    graphql_validator,
};
use crate::provider_http::connector::{GraphqlConfig, config, parse_request_config};

#[derive(Default)]
struct HttpHandler;

#[derive(Default)]
struct GraphqlHandler;

#[async_trait]
impl OperatorHandler for GraphqlHandler {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: GraphQL config serializes as an object."
    )]
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let config: GraphqlConfig =
            serde_json::from_value(invocation.input.clone()).map_err(|_error| {
                OperatorError::invalid(format!(
                    "{GRAPHQL_KIND} config: {error}",
                    error = "<redacted>"
                ))
            })?;
        config.validate()?;
        let mut request = serde_json::to_value(&config).map_err(|_error| {
            OperatorError::invalid(format!(
                "{GRAPHQL_KIND} request: {error}",
                error = "<redacted>"
            ))
        })?;
        if config.operation_type == "mutation" && config.effect_mode == "idempotent_by_key" {
            let key = invocation
                .idempotency_key
                .strip_prefix("fx:v1:")
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.GRAPHQL_RETRY_UNSAFE",
                        "idempotent mutation requires a stable effect key",
                    )
                    .with_kind(ConnectorErrorKind::Policy)
                })?;
            let request_object = request
                .as_object_mut()
                .expect("GraphQL config serializes as an object");
            request_object.remove("effectMode");
            request_object.insert("effect_key".into(), Value::String(key.to_owned()));
        } else if let Some(request) = request.as_object_mut() {
            request.remove("effectMode");
        }
        GraphqlRequest::from_value(request.clone())?;
        let output = invocation
            .services
            .capabilities
            .invoke_required(
                &CapabilityRequirement::standard(GRAPHQL_CAPABILITY)?,
                request,
            )
            .await?;
        invocation.services.check_cancelled()?;
        normalize_graphql_output(output, config.response.max_bytes).map(|output| OperatorOutput {
            output,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

struct LimitCounter {
    written: u64,
    limit: u64,
    exceeded: bool,
}

impl Write for LimitCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(next_size) = self.written.checked_add(bytes.len() as u64) else {
            self.exceeded = true;
            return Err(io::Error::other("GraphQL response size limit exceeded"));
        };
        if next_size > self.limit {
            self.exceeded = true;
            return Err(io::Error::other("GraphQL response size limit exceeded"));
        }
        self.written = next_size;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn normalize_graphql_output(output: Value, max_bytes: u64) -> Result<Value, OperatorError> {
    let object = output.as_object().ok_or_else(|| {
        OperatorError::new(
            "FLEKTOR.HTTP.GRAPHQL_TRANSPORT",
            "GraphQL capability returned a non-object response",
        )
        .with_kind(ConnectorErrorKind::Transient)
    })?;
    if let Some(errors) = object.get("errors") {
        let errors = errors.as_array().ok_or_else(|| {
            OperatorError::new(
                "FLEKTOR.HTTP.GRAPHQL_ERROR_SHAPE",
                "GraphQL errors must be an array",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        if errors.len() > 1_000
            || errors.iter().any(|error| {
                let Some(error) = error.as_object() else {
                    return true;
                };
                error
                    .get("message")
                    .and_then(Value::as_str)
                    .is_none_or(|message| message.len() > 4_096)
            })
        {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.GRAPHQL_ERROR_SHAPE",
                "GraphQL errors are outside the bounded shape",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
    }
    let mut counter = LimitCounter {
        written: 0,
        limit: max_bytes,
        exceeded: false,
    };
    match serde_json::to_writer(&mut counter, &output) {
        Ok(()) => {}
        Err(_) if counter.exceeded => {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.GRAPHQL_RESPONSE_TOO_LARGE",
                "GraphQL response exceeds the configured limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        Err(error) => return Err(OperatorError::invalid(error.to_string())),
    }
    Ok(output)
}

#[async_trait]
impl OperatorHandler for HttpHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let input = invocation
            .input
            .as_object()
            .ok_or_else(|| OperatorError::invalid("HTTP input must be an object"))?;
        let config = parse_request_config(&Value::Object(input.clone()))?;

        let mut request = Value::Object(input.clone());
        if let Some(resource) = &config.resource {
            let resolved = invocation.services.resources.resolve(resource)?;
            request = merge_resource(request, resolved);
        }
        inject_managed_metadata(&mut request, &config, &invocation)?;
        HttpRequest::from_value(request.clone())?;
        let output = invocation
            .services
            .capabilities
            .invoke_required(&CapabilityRequirement::standard(CAPABILITY)?, request)
            .await?;
        invocation.services.check_cancelled()?;
        let output = normalize_output(output, config.response.as_ref())?;
        Ok(OperatorOutput {
            output,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: OAuth configuration is serializable."
)]
fn inject_managed_metadata(
    request: &mut Value,
    config: &config::HttpConfig,
    invocation: &Invocation,
) -> Result<(), OperatorError> {
    let Some(object) = request.as_object_mut() else {
        return Err(OperatorError::invalid("HTTP request must be an object"));
    };
    object.remove("effectMode");
    object.remove("idempotencyHeader");
    if config.effect_mode.as_deref() == Some("idempotent_by_key") {
        let header = config.idempotency_header.as_deref().ok_or_else(|| {
            OperatorError::invalid("HTTP idempotencyHeader is required for idempotent_by_key")
        })?;
        if invocation.idempotency_key.trim().is_empty() {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.EFFECT_KEY_MISSING",
                "idempotent HTTP requests require the engine effect key",
            )
            .with_kind(ConnectorErrorKind::Policy));
        }
        let headers = object
            .entry("headers")
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .ok_or_else(|| OperatorError::invalid("HTTP headers must be an object"))?;
        headers.retain(|name, _| !name.eq_ignore_ascii_case(header));
        headers.insert(
            header.to_owned(),
            Value::String(invocation.idempotency_key.clone()),
        );
    }
    if let Some(auth) = &config.auth {
        object.insert(
            "auth".into(),
            serde_json::to_value(auth).expect("OAuth configuration is serializable"),
        );
    }
    if config.trace_propagation.as_deref() != Some("disabled") {
        let headers = object
            .entry("headers")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(headers) = headers.as_object_mut() {
            if !invocation.traceparent.is_empty() {
                headers.insert(
                    "traceparent".into(),
                    Value::String(invocation.traceparent.clone()),
                );
            }
            if !invocation.tracestate.is_empty() {
                headers.insert(
                    "tracestate".into(),
                    Value::String(invocation.tracestate.clone()),
                );
            }
            if !invocation.baggage.is_empty() {
                headers.insert("baggage".into(), Value::String(invocation.baggage.clone()));
            }
        }
    }
    Ok(())
}

fn normalize_output(
    output: Value,
    response: Option<&config::ResponseConfig>,
) -> Result<Value, OperatorError> {
    let Some(response) = response else {
        return Ok(output);
    };
    let object = output.as_object().ok_or_else(|| {
        OperatorError::new(
            "FLEKTOR.HTTP.RESPONSE_INVALID",
            "HTTP capability returned a non-object response",
        )
    })?;
    let status = object
        .get("statusCode")
        .or_else(|| object.get("status"))
        .and_then(Value::as_u64)
        .and_then(|value| u16::try_from(value).ok())
        .ok_or_else(|| {
            OperatorError::new(
                "FLEKTOR.HTTP.RESPONSE_INVALID",
                "HTTP response statusCode is missing or invalid",
            )
        })?;
    let headers = normalize_headers(object.get("headers"))?;
    let body = object.get("body").cloned().unwrap_or(Value::Null);
    let envelope = json!({"statusCode": status, "headers": headers, "body": body});
    if response.fail_on.contains(&status) {
        let mut error = OperatorError::new(
            "FLEKTOR.HTTP.STATUS",
            format!("HTTP response status {status}"),
        );
        error.kind = if status == 408 || status == 429 || status >= 500 {
            ConnectorErrorKind::Transient
        } else {
            ConnectorErrorKind::Terminal
        };
        error
            .details
            .insert("statusCode".into(), Value::from(status));
        return Err(error);
    }
    match response.mode.as_deref().unwrap_or("envelope") {
        "envelope" => Ok(envelope),
        "inline" | "artifact" => Ok(body),
        _ => Err(OperatorError::new(
            "FLEKTOR.HTTP.RESPONSE_MODE",
            "HTTP response mode is not supported",
        )
        .with_kind(ConnectorErrorKind::Validation)),
    }
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: header values are arrays."
)]
fn normalize_headers(raw: Option<&Value>) -> Result<BTreeMap<String, Value>, OperatorError> {
    let Some(Value::Object(raw)) = raw else {
        return Ok(BTreeMap::new());
    };
    let mut headers = BTreeMap::new();
    for (name, value) in raw {
        let values = match value {
            Value::String(value) => vec![Value::String(value.clone())],
            Value::Array(values) if values.iter().all(Value::is_string) => values.clone(),
            _ => {
                return Err(OperatorError::new(
                    "FLEKTOR.HTTP.HEADERS_INVALID",
                    "HTTP response headers must be strings or arrays of strings",
                ));
            }
        };
        headers
            .entry(name.to_ascii_lowercase())
            .or_insert_with(|| Value::Array(Vec::new()))
            .as_array_mut()
            .expect("header values are arrays")
            .extend(values);
    }
    Ok(headers)
}

fn merge_resource(mut request: Value, resource: Value) -> Value {
    if let (Value::Object(request), Value::Object(resource)) = (&mut request, resource) {
        for (key, value) in resource {
            request.entry(key).or_insert(value);
        }
    }
    request
}

pub fn registration() -> OperatorRegistration {
    OperatorRegistration::new(descriptor(), Arc::new(HttpHandler)).with_validator(Arc::new(
        |config| {
            let config =
                serde_json::from_value::<config::HttpConfig>(Value::Object(config.clone()))
                    .map_err(|_error| {
                        ConnectorError::InvalidOperator(format!(
                            "{KIND} config: {error}",
                            error = "<redacted>"
                        ))
                    })?;
            config
                .validate()
                .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        },
    ))
}

pub fn graphql_registration() -> OperatorRegistration {
    OperatorRegistration::new(graphql_descriptor(), Arc::new(GraphqlHandler))
        .with_validator(Arc::new(graphql_validator))
}

pub fn package() -> StaticConnectorPackage {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.http", env!("CARGO_PKG_VERSION"));
    manifest.permissions.insert("network.egress".into());
    StaticConnectorPackage::from_registrations_with_manifest(
        manifest,
        vec![registration(), graphql_registration()],
        Arc::new(|config| {
            if config.contains_key("endpoint")
                || config.contains_key("document")
                || config.contains_key("persistedQuery")
            {
                graphql_validator(config)
            } else {
                let config =
                    serde_json::from_value::<config::HttpConfig>(Value::Object(config.clone()))
                        .map_err(|_error| {
                            ConnectorError::InvalidOperator(format!(
                                "{KIND} config: {error}",
                                error = "<redacted>"
                            ))
                        })?;
                config
                    .validate()
                    .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
            }
        }),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use crate::provider_http::provider::adapter::{graphql_registration, registration};
    use async_trait::async_trait;
    use flektor_plugin_sdk::{CAPABILITY_MISSING, ConnectorErrorKind, Invocation, OperatorError};
    use flektor_plugin_sdk::{CapabilityInvoker, ConnectorServices};
    use serde_json::{Value, json};

    use super::{CAPABILITY, GRAPHQL_CAPABILITY, normalize_graphql_output, normalize_headers};

    #[test]
    fn graphql_counting_size_limit_accepts_exact_nested_output_and_rejects_one_byte_over() {
        // Arrange
        let output = json!({"data": {"viewer": {"name": "n".repeat(2_048)}}});
        let exact_size = serde_json::to_vec(&output)
            .expect("serialized GraphQL fixture")
            .len() as u64;

        // Act
        let exact = normalize_graphql_output(output.clone(), exact_size);
        let too_small = normalize_graphql_output(output.clone(), exact_size - 1)
            .expect_err("one byte below the serialized response");

        // Assert
        assert_eq!(exact.expect("exact limit passes"), output);
        assert_eq!(too_small.code, "FLEKTOR.HTTP.GRAPHQL_RESPONSE_TOO_LARGE");
        assert_eq!(
            too_small.message,
            "GraphQL response exceeds the configured limit"
        );
        assert_eq!(too_small.kind, ConnectorErrorKind::Validation);
    }

    #[test]
    fn invalid_response_headers_use_a_catalog_style_code() {
        // Arrange
        let headers = json!({"content-type": 7});

        // Act
        let error = normalize_headers(Some(&headers)).expect_err("header values must be text");

        // Assert
        assert_eq!(error.code, "FLEKTOR.HTTP.HEADERS_INVALID");
    }

    struct ResponseCapability(Value);

    #[async_trait]
    impl CapabilityInvoker for ResponseCapability {
        async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
            Ok(self.0.clone())
        }
    }

    #[derive(Default)]
    struct RecordingCapability(Mutex<Vec<(String, Value)>>);

    #[async_trait]
    impl CapabilityInvoker for RecordingCapability {
        async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
            self.0
                .lock()
                .expect("recorded capability calls")
                .push((capability.into(), input));
            if capability == GRAPHQL_CAPABILITY {
                Ok(json!({"data":{"created":true}}))
            } else {
                Ok(json!({"statusCode":200,"headers":{},"body":"ok"}))
            }
        }
    }

    #[tokio::test]
    async fn idempotent_http_redelivery_forwards_the_same_managed_key() {
        let capability = Arc::new(RecordingCapability::default());
        let handler = registration().handler;
        let effect_key = format!("fx:v1:{}", "a".repeat(52));
        let input = json!({
            "url": "https://example.invalid/orders",
            "method": "POST",
            "headers": {"idempotency-key": "caller-value"},
            "body": {"order": 7},
            "effectMode": "idempotent_by_key",
            "idempotencyHeader": "Idempotency-Key"
        });
        let services = ConnectorServices {
            capabilities: capability.clone(),
            ..Default::default()
        };

        for _ in 0..2 {
            handler
                .invoke(Invocation {
                    input: input.clone(),
                    idempotency_key: effect_key.clone(),
                    services: services.clone(),
                    ..Default::default()
                })
                .await
                .expect("HTTP redelivery");
        }

        let calls = capability.0.lock().expect("recorded capability calls");
        assert_eq!(calls.len(), 2);
        assert!(calls.iter().all(|(name, _)| name == CAPABILITY));
        assert!(calls.iter().all(|(_, request)| {
            request["headers"]["Idempotency-Key"] == effect_key
                && request.get("effectMode").is_none()
                && request.get("idempotencyHeader").is_none()
        }));
    }

    #[tokio::test]
    async fn idempotent_graphql_redelivery_forwards_the_same_effect_key() {
        let capability = Arc::new(RecordingCapability::default());
        let handler = graphql_registration().handler;
        let key_body = "b".repeat(52);
        let effect_key = format!("fx:v1:{key_body}");
        let input = json!({
            "endpoint": "https://example.invalid/graphql",
            "operationType": "mutation",
            "operationName": "CreateOrder",
            "document": "mutation CreateOrder { createOrder }",
            "effectMode": "idempotent_by_key"
        });
        let services = ConnectorServices {
            capabilities: capability.clone(),
            ..Default::default()
        };

        for _ in 0..2 {
            handler
                .invoke(Invocation {
                    input: input.clone(),
                    idempotency_key: effect_key.clone(),
                    services: services.clone(),
                    ..Default::default()
                })
                .await
                .expect("GraphQL mutation redelivery");
        }

        let calls = capability.0.lock().expect("recorded capability calls");
        assert_eq!(calls.len(), 2);
        assert!(calls.iter().all(|(name, _)| name == GRAPHQL_CAPABILITY));
        assert!(calls.iter().all(|(_, request)| {
            request["effect_key"] == key_body && request.get("effectMode").is_none()
        }));
    }

    #[tokio::test]
    async fn envelope_normalization_merges_headers_and_preserves_body() {
        let handler = registration().handler;
        let output = handler
            .invoke(Invocation {
                input: json!({
                    "url": "https://example.invalid",
                    "method": "GET",
                    "response": {"mode": "envelope"}
                }),
                services: ConnectorServices {
                    capabilities: Arc::new(ResponseCapability(json!({
                        "statusCode": 404,
                        "headers": {"Content-Type": "text/plain", "content-type": ["utf-8"]},
                        "body": "missing"
                    }))),
                    ..Default::default()
                },
                ..Default::default()
            })
            .await
            .expect("HTTP envelope");

        assert_eq!(output.output["statusCode"], 404);
        assert_eq!(
            output.output["headers"]["content-type"],
            json!(["text/plain", "utf-8"])
        );
        assert_eq!(output.output["body"], "missing");
    }

    #[tokio::test]
    async fn missing_capability_is_reported_before_provider_invocation() {
        let error = registration()
            .handler
            .invoke(Invocation {
                input: json!({
                    "url": "https://example.invalid",
                    "method": "GET"
                }),
                services: ConnectorServices::default(),
                ..Default::default()
            })
            .await
            .expect_err("missing capability");

        assert_eq!(error.code, CAPABILITY_MISSING);
    }
}

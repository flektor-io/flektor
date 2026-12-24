use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
use std::str::from_utf8 as StrFromUtf8;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use flektor_plugin_sdk::{CAPABILITY_UNAUTHORIZED, ConnectorErrorKind, OperatorError};
use reqwest::RequestBuilder;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::multipart::Form;
use serde_json::{Map, Value};
use url::Url;

use crate::provider_http::provider::DEFAULT_RESPONSE_MAX_BYTES;

pub(super) fn parse_http_url(value: &str) -> Result<Url, OperatorError> {
    if value.len() > 8_192 {
        return Err(OperatorError::new(
            "FLEKTOR.HTTP.URL_TOO_LARGE",
            "HTTP URL exceeds the configured limit",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    let url = Url::parse(value).map_err(|error| {
        OperatorError::new(CAPABILITY_UNAUTHORIZED, format!("URL is invalid: {error}"))
            .with_kind(ConnectorErrorKind::Validation)
    })?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(OperatorError::new(
            CAPABILITY_UNAUTHORIZED,
            "only http and https URLs are allowed",
        )
        .with_kind(ConnectorErrorKind::Policy));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(OperatorError::new(
            CAPABILITY_UNAUTHORIZED,
            "userinfo is not allowed in HTTP URLs; use secret-backed authentication fields",
        )
        .with_kind(ConnectorErrorKind::Policy));
    }
    Ok(url)
}

pub(super) fn header_map(headers: &Map<String, Value>) -> Result<HeaderMap, OperatorError> {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, "HTTP header name is invalid")
                .with_kind(ConnectorErrorKind::Validation)
        })?;
        let values = match value {
            Value::String(value) => vec![value.as_str()],
            Value::Array(values) if values.iter().all(Value::is_string) => {
                values.iter().filter_map(Value::as_str).collect()
            }
            Value::Array(_) => {
                return Err(OperatorError::new(
                    CAPABILITY_UNAUTHORIZED,
                    "HTTP header arrays must contain only strings",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            _ => {
                return Err(OperatorError::new(
                    CAPABILITY_UNAUTHORIZED,
                    "HTTP header values must be strings",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
        };
        for value in values {
            map.append(
                name.clone(),
                HeaderValue::from_str(value).map_err(|_| {
                    OperatorError::new(CAPABILITY_UNAUTHORIZED, "HTTP header value is invalid")
                        .with_kind(ConnectorErrorKind::Validation)
                })?,
            );
        }
    }
    Ok(map)
}

pub(super) fn decode_body(
    bytes: &[u8],
    response_as: Option<&str>,
    content_type: Option<&str>,
) -> Result<Value, OperatorError> {
    match response_as {
        Some("json") => serde_json::from_slice(bytes).map_err(|_| {
            OperatorError::new(
                "FLEKTOR.HTTP.RESPONSE_JSON_INVALID",
                "HTTP response is not valid JSON",
            )
            .with_kind(ConnectorErrorKind::Validation)
        }),
        Some("bytes") => Ok(Value::String(EngineGeneralPurposeSTANDARD.encode(bytes))),
        Some("artifact") => Err(OperatorError::new(
            "FLEKTOR.HTTP.ARTIFACT_STORE_UNAVAILABLE",
            "HTTP artifact response requires a streaming artifact store",
        )
        .with_kind(ConnectorErrorKind::Configuration)),
        Some("text") => decode_text(bytes, content_type),
        None => {
            if let Ok(value) = serde_json::from_slice(bytes) {
                return Ok(value);
            }
            StrFromUtf8(bytes)
                .map(|text| Value::String(text.to_owned()))
                .map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.HTTP.BINARY_RESPONSE_REQUIRES_EXPLICIT_DECODING",
                        "HTTP response is binary; select response.as bytes or artifact",
                    )
                    .with_kind(ConnectorErrorKind::Validation)
                })
        }
        Some(_) => Err(OperatorError::new(
            "FLEKTOR.HTTP.RESPONSE_ENCODING",
            "HTTP response encoding is not supported",
        )
        .with_kind(ConnectorErrorKind::Validation)),
    }
}

fn decode_text(bytes: &[u8], content_type: Option<&str>) -> Result<Value, OperatorError> {
    let charset = content_type.and_then(|value| {
        value.split(';').skip(1).find_map(|part| {
            let (name, value) = part.trim().split_once('=')?;
            name.trim()
                .eq_ignore_ascii_case("charset")
                .then_some(value.trim().trim_matches('"'))
        })
    });
    let encoding = charset
        .and_then(|label| encoding_rs::Encoding::for_label(label.as_bytes()))
        .unwrap_or(encoding_rs::UTF_8);
    let (text, had_errors) = encoding.decode_without_bom_handling(bytes);
    if had_errors {
        return Err(OperatorError::new(
            "FLEKTOR.HTTP.BINARY_RESPONSE_REQUIRES_EXPLICIT_DECODING",
            "HTTP response is not valid text; select response.as bytes or artifact",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    Ok(Value::String(text.into_owned()))
}

pub(super) fn scalar_query_value(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        Value::Null => Some("null".into()),
        Value::Array(_) | Value::Object(_) => None,
    }
}

pub(super) fn validate_request_headers(headers: &HeaderMap) -> Result<(), OperatorError> {
    let count = headers.iter().count();
    let bytes = headers.iter().fold(0usize, |total, (name, value)| {
        total
            .saturating_add(name.as_str().len())
            .saturating_add(value.as_bytes().len())
    });
    if count > 100 || bytes > 32 * 1024 {
        return Err(OperatorError::new(
            "FLEKTOR.HTTP.HEADERS_TOO_LARGE",
            "HTTP request headers exceed the configured limits",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    Ok(())
}

pub(super) fn apply_request_body(
    mut builder: RequestBuilder,
    body: Option<&Value>,
    encoding: Option<&str>,
    max_bytes: usize,
) -> Result<RequestBuilder, OperatorError> {
    let Some(body) = body else {
        return Ok(builder);
    };
    match encoding {
        Some("json") => {
            let bytes = serde_json::to_vec(body).map_err(|_| request_body_invalid())?;
            validate_request_body_size(bytes.len(), max_bytes)?;
            builder = builder.body(bytes);
        }
        Some("text") => {
            let text = body.as_str().ok_or_else(request_body_invalid)?;
            validate_request_body_size(text.len(), max_bytes)?;
            builder = builder.body(text.to_owned());
        }
        Some("base64") => {
            let encoded = body.as_str().ok_or_else(request_body_invalid)?;
            let bytes = EngineGeneralPurposeSTANDARD
                .decode(encoded)
                .map_err(|_| request_body_invalid())?;
            validate_request_body_size(bytes.len(), max_bytes)?;
            builder = builder.body(bytes);
        }
        Some("form") => {
            let form = form_pairs(body)?;
            let encoded = url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(form.iter())
                .finish();
            validate_request_body_size(encoded.len(), max_bytes)?;
            builder = builder.body(encoded);
        }
        Some("multipart") => {
            let pairs = form_pairs(body)?;
            let size = pairs.iter().fold(0usize, |total, (key, value)| {
                total.saturating_add(key.len()).saturating_add(value.len())
            });
            validate_request_body_size(size, max_bytes)?;
            let form = pairs
                .into_iter()
                .fold(Form::new(), |form, (key, value)| form.text(key, value));
            builder = builder.multipart(form);
        }
        Some(_) => {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.BODY_ENCODING",
                "bodyEncoding is not supported",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        None => match body {
            Value::String(value) => {
                validate_request_body_size(value.len(), max_bytes)?;
                builder = builder.body(value.clone());
            }
            _ => {
                let bytes = serde_json::to_vec(body).map_err(|_| request_body_invalid())?;
                validate_request_body_size(bytes.len(), max_bytes)?;
                builder = builder.body(bytes);
            }
        },
    }
    Ok(builder)
}

fn form_pairs(body: &Value) -> Result<Vec<(String, String)>, OperatorError> {
    let object = body.as_object().ok_or_else(request_body_invalid)?;
    let mut pairs = Vec::new();
    for (key, value) in object {
        match value {
            Value::Array(values) => {
                for value in values {
                    pairs.push((key.clone(), scalar_body_value(value)?));
                }
            }
            value => pairs.push((key.clone(), scalar_body_value(value)?)),
        }
    }
    Ok(pairs)
}

fn scalar_body_value(value: &Value) -> Result<String, OperatorError> {
    scalar_query_value(value).ok_or_else(request_body_invalid)
}

fn validate_request_body_size(size: usize, max_bytes: usize) -> Result<(), OperatorError> {
    if size > max_bytes {
        return Err(OperatorError::new(
            "FLEKTOR.HTTP.REQUEST_TOO_LARGE",
            "HTTP request body exceeds the configured byte limit",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    Ok(())
}

fn request_body_invalid() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.HTTP.BODY_INVALID",
        "HTTP request body does not match bodyEncoding",
    )
    .with_kind(ConnectorErrorKind::Validation)
}

pub(super) fn retry_after_error(status: u16, value: Option<&str>) -> Option<OperatorError> {
    if status != 429 && status != 503 {
        return None;
    }
    let delay_ms = value
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(|seconds| seconds.saturating_mul(1_000))
        .or_else(|| {
            value
                .and_then(|value| httpdate::parse_http_date(value).ok())
                .and_then(|date| date.duration_since(SystemTime::now()).ok())
                .map(|delay| delay.as_millis().min(u64::MAX as u128) as u64)
        });
    let mut error = OperatorError::new(
        if status == 429 {
            "FLEKTOR.HTTP.RATE_LIMITED"
        } else {
            "FLEKTOR.HTTP.SERVICE_UNAVAILABLE"
        },
        "HTTP server returned a retryable status",
    )
    .with_kind(if status == 429 {
        ConnectorErrorKind::RateLimited
    } else {
        ConnectorErrorKind::Transient
    });
    if let Some(delay_ms) = delay_ms {
        error.retry_after_seconds = Some(delay_ms.saturating_add(999) / 1_000);
        error
            .details
            .insert("retryAfterMs".into(), Value::from(delay_ms));
    }
    Some(error)
}

pub(super) fn response_max_bytes(object: &Map<String, Value>) -> Result<usize, OperatorError> {
    let max_bytes = object
        .get("response")
        .and_then(Value::as_object)
        .and_then(|response| response.get("maxBytes"))
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_RESPONSE_MAX_BYTES as u64);
    if max_bytes == 0 || max_bytes > DEFAULT_RESPONSE_MAX_BYTES as u64 {
        return Err(OperatorError::new(
            "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
            "response maxBytes is outside the allowed range",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    usize::try_from(max_bytes).map_err(|_| {
        OperatorError::new(
            "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
            "response maxBytes cannot be represented by the host",
        )
        .with_kind(ConnectorErrorKind::Validation)
    })
}

pub(super) async fn read_bounded_body(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, OperatorError> {
    if response
        .content_length()
        .is_some_and(|size| size > max_bytes as u64)
    {
        return Err(OperatorError::new(
            "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
            "HTTP response exceeds the configured byte limit",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(provider_failed)? {
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err(OperatorError::new(
                "FLEKTOR.HTTP.RESPONSE_TOO_LARGE",
                "HTTP response exceeds the configured byte limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
pub(super) fn provider_failed(error: reqwest::Error) -> OperatorError {
    let kind = if error.is_timeout() {
        ConnectorErrorKind::Timeout
    } else {
        ConnectorErrorKind::Transient
    };
    OperatorError::new(
        "FLEKTOR.HTTP.TRANSPORT",
        "HTTP request failed at the transport boundary",
    )
    .with_kind(kind)
}

pub(super) fn bounded_timeout(
    configured: Duration,
    deadline: Option<Duration>,
) -> Result<Duration, OperatorError> {
    let timeout = deadline.map_or(configured, |deadline| configured.min(deadline));
    if timeout.is_zero() {
        return Err(OperatorError::deadline_exceeded());
    }
    Ok(timeout)
}

pub(super) fn remaining_deadline(deadline_unix_ms: u64) -> Result<Duration, OperatorError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let deadline = Duration::from_millis(deadline_unix_ms);
    deadline
        .checked_sub(now)
        .filter(|value| !value.is_zero())
        .ok_or_else(OperatorError::deadline_exceeded)
}

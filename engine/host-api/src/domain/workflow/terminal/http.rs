use serde_json::{Map, Value};
use std::collections::BTreeMap;

use crate::domain::error::CoreError;
use crate::domain::utils::JsonMap;

const MAX_BODY_BYTES: usize = 4 << 20;
const MAX_HEADER_KEY: usize = 256;
const MAX_HEADER_VALUE: usize = 8192;

/// Normalized HTTP response data extracted from a terminal workflow result.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HttpTerminalOutput {
    pub status: i64,
    pub body: Option<Value>,
    pub headers: BTreeMap<String, String>,
}

impl HttpTerminalOutput {
    pub(super) fn normalize_end_http_output(
        output: &JsonMap,
    ) -> Result<HttpTerminalOutput, CoreError> {
        if output.is_empty() {
            return Err(CoreError::Message {
                message: "END output kind=http requires an output payload".into(),
            });
        }
        match output.get("http").and_then(Value::as_object) {
            Some(nested) => Self::normalize_http_terminal_output(nested),
            None => Self::normalize_http_terminal_output(output),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    pub fn normalize_http_terminal_output(
        output: &JsonMap,
    ) -> Result<HttpTerminalOutput, CoreError> {
        let Some(raw_status) = output.get("statusCode") else {
            return Err(CoreError::Message {
                message: "HTTP terminal output statusCode is required".into(),
            });
        };
        let Some(status) = Self::whole_number(raw_status) else {
            return Err(CoreError::Message {
                message: "HTTP terminal output statusCode must be a number".into(),
            });
        };
        if !(100..=599).contains(&status) {
            return Err(CoreError::Message {
                message: "HTTP terminal output statusCode must be between 100 and 599".into(),
            });
        }

        let mut headers = BTreeMap::new();
        match output.get("headers") {
            None | Some(Value::Null) => {}
            Some(Value::Object(raw)) => {
                for (key, value) in raw {
                    let Some(text) = value.as_str() else {
                        return Err(CoreError::Message {
                            message: format!(
                                "HTTP terminal output header \"{key}\" must be a string",
                                key = "<redacted>"
                            ),
                        });
                    };
                    if key.len() > MAX_HEADER_KEY || text.len() > MAX_HEADER_VALUE {
                        return Err(CoreError::Message {
                            message: "HTTP terminal header key or value is too large".into(),
                        });
                    }
                    headers.insert(key.clone(), text.to_string());
                }
            }
            Some(_) => {
                return Err(CoreError::Message {
                    message: "HTTP terminal output headers must be an object with string values"
                        .into(),
                });
            }
        }

        let body = match output.get("body") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let normalized = Self::float_normalize_for_json(value);
                let encoded =
                    serde_json::to_vec(&normalized).expect("JSON values are serializable");
                if encoded.len() > MAX_BODY_BYTES {
                    return Err(CoreError::Message {
                        message: "HTTP terminal body exceeds the maximum size".into(),
                    });
                }
                Some(normalized)
            }
        };

        Ok(Self {
            status,
            body,
            headers,
        })
    }

    pub fn clamp_http_status(code: i64) -> i64 {
        if (100..=599).contains(&code) {
            code
        } else {
            200
        }
    }

    pub fn float_normalize_for_json(value: &Value) -> Value {
        match value {
            Value::Array(items) => {
                Value::Array(items.iter().map(Self::float_normalize_for_json).collect())
            }
            Value::Object(object) => Value::Object(
                object
                    .iter()
                    .map(|(key, item)| (key.clone(), Self::float_normalize_for_json(item)))
                    .collect::<Map<String, Value>>(),
            ),
            other => other.clone(),
        }
    }

    pub(super) fn string_field(map: &JsonMap, key: &str) -> String {
        map.get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_string()
    }

    fn whole_number(raw: &Value) -> Option<i64> {
        let value = raw.as_f64()?;
        (value.fract() == 0.0 && value.is_finite()).then_some(value as i64)
    }
}

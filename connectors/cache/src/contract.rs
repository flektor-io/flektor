use flektor_plugin_sdk::OperatorError;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::cache::config::CacheCodecConfig;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheOperationRequest {
    pub operation: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keys: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effect_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub codec: Option<CacheCodecConfig>,
    pub ttl_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_value: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_value: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub negative_cache_ttl_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale_for_ms: Option<i64>,
}

impl CacheOperationRequest {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: cache request is serializable."
    )]
    pub fn into_value(self) -> Value {
        serde_json::to_value(self).expect("cache request is serializable")
    }
}

pub fn lookup_response(response: Value) -> Result<Option<Value>, OperatorError> {
    match response {
        Value::Null => Ok(None),
        Value::Object(object) if object.get("hit") == Some(&Value::Bool(false)) => Ok(None),
        Value::Object(object) if object.get("hit") == Some(&Value::Bool(true)) => {
            object.get("value").cloned().map(Some).ok_or_else(|| {
                OperatorError::new(
                    "FLEKTOR.CACHE.RESPONSE_INVALID",
                    "cache hit did not include a value",
                )
            })
        }
        value => Ok(Some(value)),
    }
}

pub fn delete_response(response: &Value) -> bool {
    response
        .as_object()
        .and_then(|object: &Map<String, Value>| object.get("deleted"))
        .and_then(Value::as_bool)
        .or_else(|| response.as_bool())
        .unwrap_or(true)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::super::CacheCodecConfig;
    use super::{CacheOperationRequest, delete_response, lookup_response};

    #[test]
    fn serializes_requests_with_camel_case_and_omits_absent_options() {
        // Arrange
        let request = CacheOperationRequest {
            operation: "set".into(),
            key: Some("orders:1".into()),
            keys: None,
            values: None,
            invocation_id: None,
            effect_key: None,
            provider: None,
            value: Some(json!({"status": "ready"})),
            codec: Some(CacheCodecConfig {
                compression: "gzip".into(),
                encoding: "base64".into(),
                envelope: "data".into(),
            }),
            ttl_ms: 5_000,
            delta: None,
            min_value: None,
            max_value: None,
            expected_digest: None,
            namespace: None,
            negative_cache_ttl_ms: None,
            stale_for_ms: None,
        };

        // Act
        let value = request.into_value();

        // Assert
        assert_eq!(value["operation"], "set");
        assert_eq!(value["ttlMs"], 5_000);
        assert_eq!(value["value"]["status"], "ready");
        assert_eq!(value["codec"]["compression"], "gzip");
        assert!(value.get("provider").is_none());
    }

    #[test]
    fn lookup_response_handles_misses_hits_and_plain_values() {
        // Arrange
        let responses = [
            Value::Null,
            json!({"hit": false}),
            json!({"hit": true, "value": 7}),
            json!("value"),
        ];

        // Act
        let results = responses.map(lookup_response);

        // Assert
        assert_eq!(results[0].as_ref().expect("null miss"), &None);
        assert_eq!(results[1].as_ref().expect("explicit miss"), &None);
        assert_eq!(results[2].as_ref().expect("hit"), &Some(json!(7)));
        assert_eq!(
            results[3].as_ref().expect("plain value"),
            &Some(json!("value"))
        );
    }

    #[test]
    fn rejects_hit_response_without_value() {
        // Arrange
        let response = json!({"hit": true});

        // Act
        let result = lookup_response(response);

        // Assert
        let error = result.expect_err("missing hit value");
        assert_eq!(error.code, "FLEKTOR.CACHE.RESPONSE_INVALID");
    }

    #[test]
    fn delete_response_accepts_object_and_boolean_forms() {
        // Arrange
        let responses = [
            json!({"deleted": false}),
            json!({"deleted": true}),
            json!(false),
            json!(true),
            json!({"other": 1}),
            Value::Null,
        ];

        // Act
        let results = responses.map(|response| delete_response(&response));

        // Assert
        assert_eq!(results, [false, true, false, true, true, true]);
    }
}

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use flektor_plugin_sdk::OperatorError;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum S3Operation {
    Get,
    Put,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Request {
    pub bucket: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_base64: Option<String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
}

const fn default_timeout_ms() -> u64 {
    30_000
}

const fn default_max_bytes() -> usize {
    64 * 1024 * 1024
}

impl S3Request {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: S3 request is serializable."
    )]
    pub fn to_capability_input(&self) -> Value {
        serde_json::to_value(self).expect("S3 request is serializable")
    }

    pub fn from_capability_input(value: Value) -> Result<Self, OperatorError> {
        serde_json::from_value(value).map_err(|_error| {
            OperatorError::invalid(format!("S3 request: {error}", error = "<redacted>"))
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Response {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_base64: Option<String>,
    pub bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

impl S3Response {
    pub fn from_capability_output(value: Value) -> Result<Self, OperatorError> {
        serde_json::from_value(value)
            .map_err(|error| OperatorError::new("FLEKTOR.S3.INVALID_RESPONSE", error.to_string()))
    }
}

#[async_trait]
pub trait S3Infrastructure: Send + Sync {
    async fn transfer(
        &self,
        operation: S3Operation,
        request: S3Request,
    ) -> Result<S3Response, OperatorError>;
}

#[cfg(test)]
mod tests {
    use crate::s3::contract::{S3Request, S3Response};

    use serde_json::json;

    #[test]
    fn request_contract_preserves_the_capability_wire_shape() {
        let request = S3Request {
            bucket: "bucket".into(),
            key: "object.txt".into(),
            region: Some("eu-west-1".into()),
            endpoint: None,
            access_key_id: "@secret.ACCESS".into(),
            secret_access_key: "@secret.SECRET".into(),
            body: Some("payload".into()),
            body_base64: None,
            timeout_ms: 1_000,
            max_bytes: 64,
        };

        let wire = request.to_capability_input();

        assert_eq!(wire["bucket"], "bucket");
        assert_eq!(wire["body"], "payload");
        assert!(wire.get("bodyBase64").is_none());
        assert!(wire.get("operation").is_none());
    }

    #[test]
    fn response_contract_rejects_missing_uri() {
        let result = S3Response::from_capability_output(json!({
            "body": "payload",
            "bytes": 7
        }));

        assert!(result.is_err());
    }
}

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use flektor_plugin_sdk::OperatorError;
#[cfg(feature = "s3")]
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, EffectClass, EffectDeclaration, OperatorDescriptor,
};
use serde::{Deserialize, Serialize};
#[cfg(feature = "s3")]
use serde_json::{Map, Value, json};
use std::borrow::Cow;

pub const GET_KIND: &str = "FLEKTOR.S3:GET";
pub const PUT_KIND: &str = "FLEKTOR.S3:PUT";
pub const OWNER: &str = "flektor-s3";
pub const CAPABILITY: &str = "flektor.s3.transfer.v1";
const DEFAULT_TIMEOUT_MS: u64 = 30_000;
const MAX_TIMEOUT_MS: u64 = 300_000;
const DEFAULT_MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_BYTES: usize = 512 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Get,
    Put,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct S3Config {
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
    DEFAULT_TIMEOUT_MS
}

const fn default_max_bytes() -> usize {
    DEFAULT_MAX_BYTES
}

impl S3Config {
    /// Validates credentials, object identity, transfer bounds, and the selected operation.
    ///
    /// Secret fields must remain `@secret.NAME` handles, and the configured timeout and byte
    /// limit must stay within the connector's supported range. A PUT requires exactly one UTF-8
    /// `body` or padded standard-base64 `body_base64` and checks its decoded byte length before
    /// the provider performs I/O. A GET uses `max_bytes` as a hard download
    /// ceiling; the provider enforces it while receiving the response body.
    ///
    /// # Errors
    ///
    /// Returns an [`OperatorError`] when a required field is empty or contains a NUL byte, a
    /// credential is not a secret handle, a timeout or byte bound is invalid, a PUT body is
    /// missing or ambiguous, base64 is invalid or noncanonical, or the upload exceeds `max_bytes`.
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_sdk::s3::S3Config;
    /// use flektor_s3::internal::Operation;
    ///
    /// // Arrange
    /// let config = S3Config {
    ///     bucket: "reports".into(),
    ///     key: "daily.json".into(),
    ///     region: Some("us-east-1".into()),
    ///     endpoint: None,
    ///     access_key_id: "@secret.S3_ACCESS".into(),
    ///     secret_access_key: "@secret.S3_SECRET".into(),
    ///     body: None,
    ///     body_base64: None,
    ///     timeout_ms: 30_000,
    ///     max_bytes: 64 * 1024,
    /// };
    /// // Act
    /// let validation = config.validate(Operation::Get);
    ///
    /// // Assert
    /// assert!(validation.is_ok());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn validate(&self, operation: Operation) -> Result<(), OperatorError> {
        for (field, value) in [("bucket", self.bucket.as_str()), ("key", self.key.as_str())] {
            if value.trim().is_empty() || value.contains('\0') {
                return Err(OperatorError::invalid(format!(
                    "{} {field} is required and must not contain NUL bytes",
                    kind(operation)
                )));
            }
        }
        if self
            .endpoint
            .as_deref()
            .is_some_and(|value| value.trim().is_empty() || value.contains('\0'))
        {
            return Err(OperatorError::invalid(format!(
                "{} endpoint is invalid",
                kind(operation)
            )));
        }
        for (field, value) in [
            ("accessKeyId", self.access_key_id.as_str()),
            ("secretAccessKey", self.secret_access_key.as_str()),
        ] {
            if !value.starts_with("@secret.") || value.len() == "@secret.".len() {
                return Err(OperatorError::invalid(format!(
                    "{} {field} must be a @secret.NAME reference",
                    kind(operation)
                )));
            }
        }
        if self.timeout_ms == 0 || self.timeout_ms > MAX_TIMEOUT_MS {
            return Err(OperatorError::invalid(format!(
                "{} timeoutMs is outside the allowed range",
                kind(operation)
            )));
        }
        if self.max_bytes == 0 || self.max_bytes > MAX_BYTES {
            return Err(OperatorError::invalid(format!(
                "{} maxBytes is outside the allowed range",
                kind(operation)
            )));
        }
        let payload = self.body_bytes()?;
        match operation {
            Operation::Get if payload.is_some() => {
                return Err(OperatorError::invalid(format!(
                    "{GET_KIND} does not accept a body"
                )));
            }
            Operation::Put if payload.is_none() => {
                return Err(OperatorError::invalid(format!(
                    "{PUT_KIND} body is required"
                )));
            }
            _ => {}
        }
        if payload
            .as_ref()
            .is_some_and(|body| body.len() > self.max_bytes)
        {
            return Err(OperatorError::new(
                "FLEKTOR.S3.PAYLOAD_TOO_LARGE",
                "S3 payload exceeds maxBytes",
            ));
        }
        Ok(())
    }

    /// Returns the exact upload bytes represented by either the text or base64 input field.
    pub fn body_bytes(&self) -> Result<Option<Cow<'_, [u8]>>, OperatorError> {
        match (self.body.as_deref(), self.body_base64.as_deref()) {
            (Some(_), Some(_)) => Err(OperatorError::invalid(
                "S3 body and bodyBase64 cannot both be provided",
            )),
            (Some(body), None) => Ok(Some(Cow::Borrowed(body.as_bytes()))),
            (None, Some(encoded)) => {
                let max_encoded = self
                    .max_bytes
                    .checked_add(2)
                    .and_then(|bytes| bytes.checked_div(3))
                    .and_then(|groups| groups.checked_mul(4))
                    .unwrap_or(usize::MAX);
                if encoded.len() > max_encoded {
                    return Err(OperatorError::new(
                        "FLEKTOR.S3.PAYLOAD_TOO_LARGE",
                        "S3 payload exceeds maxBytes",
                    ));
                }
                let decoded = STANDARD.decode(encoded).map_err(|_| {
                    OperatorError::invalid("S3 bodyBase64 must be padded standard base64")
                })?;
                if STANDARD.encode(&decoded) != encoded {
                    return Err(OperatorError::invalid(
                        "S3 bodyBase64 must be canonical padded standard base64",
                    ));
                }
                Ok(Some(Cow::Owned(decoded)))
            }
            (None, None) => Ok(None),
        }
    }
}

pub fn kind(operation: Operation) -> &'static str {
    match operation {
        Operation::Get => GET_KIND,
        Operation::Put => PUT_KIND,
    }
}

#[cfg(feature = "s3")]
#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned S3 capability."
)]
pub fn descriptor(operation: Operation) -> OperatorDescriptor {
    let (operator_kind, label, capability) = match operation {
        Operation::Get => (GET_KIND, "S3 get", CAPABILITY),
        Operation::Put => (PUT_KIND, "S3 put", CAPABILITY),
    };
    OperatorDescriptor {
        kind: operator_kind.into(),
        schema_version: 2,
        label: label.into(),
        description: "Performs bounded S3 object storage through the host capability boundary."
            .into(),
        category: "system".into(),
        icon: "cloud".into(),
        config_schema: json!({
            "type": "object",
            "required": ["bucket", "key", "accessKeyId", "secretAccessKey"],
            "properties": {
                "bucket": {"type": "string"},
                "key": {"type": "string"},
                "region": {"type": "string"},
                "endpoint": {"type": "string"},
                "accessKeyId": {"type": "string", "pattern": "^@secret\\."},
                "secretAccessKey": {"type": "string", "pattern": "^@secret\\."},
                "body": {"type": "string"},
                "bodyBase64": {"type": "string", "contentEncoding": "base64"},
                "timeoutMs": {"type": "integer", "minimum": 1, "maximum": MAX_TIMEOUT_MS},
                "maxBytes": {"type": "integer", "minimum": 1, "maximum": MAX_BYTES}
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
        capabilities: vec![capability.into(), "bounded".into()],
        required_ports: vec!["s3".into(), "secrets".into()],
        capability_requirements: vec![
            CapabilityRequirement::standard(capability).expect("versioned S3 capability"),
        ],
        effect: Some(EffectDeclaration::fixed(if operator_kind == GET_KIND {
            EffectClass::Idempotent
        } else {
            EffectClass::AtLeastOnce
        })),
        ..Default::default()
    }
}

#[cfg(feature = "s3")]
pub(crate) fn validate_config(
    config: &Map<String, Value>,
    operation: Operation,
) -> Result<(), ConnectorError> {
    let config: S3Config =
        serde_json::from_value(Value::Object(config.clone())).map_err(|_error| {
            ConnectorError::InvalidOperator(format!(
                "{} config: {error}",
                kind(operation),
                error = "<redacted>"
            ))
        })?;
    config
        .validate(operation)
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

#[cfg(feature = "s3")]
pub fn validate_get_config(config: &Map<String, Value>) -> Result<(), ConnectorError> {
    validate_config(config, Operation::Get)
}

#[cfg(feature = "s3")]
pub fn validate_put_config(config: &Map<String, Value>) -> Result<(), ConnectorError> {
    validate_config(config, Operation::Put)
}

#[cfg(test)]
mod tests {
    use crate::s3::connector::{Operation, S3Config};

    fn config() -> S3Config {
        S3Config {
            bucket: "bucket".into(),
            key: "object.txt".into(),
            region: Some("region".into()),
            endpoint: None,
            access_key_id: "@secret.ACCESS".into(),
            secret_access_key: "@secret.SECRET".into(),
            body: Some("payload".into()),
            body_base64: None,
            timeout_ms: 1_000,
            max_bytes: 32,
        }
    }

    #[test]
    fn put_configuration_accepts_secret_handles_and_payload() {
        assert!(config().validate(Operation::Put).is_ok());
    }

    #[test]
    fn get_configuration_rejects_empty_secret_handles() {
        let mut value = config();
        value.secret_access_key = "@secret.".into();

        let error = value
            .validate(Operation::Get)
            .expect_err("invalid secret handle");

        assert!(error.message.contains("secretAccessKey"));
    }

    #[test]
    fn put_configuration_accepts_canonical_base64_bytes() {
        let mut value = config();
        value.body = None;
        value.body_base64 = Some("AP+A".into());

        assert!(value.validate(Operation::Put).is_ok());
        assert_eq!(
            value.body_bytes().expect("decode").expect("body").as_ref(),
            &[0, 255, 128]
        );
    }

    #[test]
    fn put_configuration_rejects_ambiguous_invalid_and_oversized_base64() {
        let mut ambiguous = config();
        ambiguous.body_base64 = Some("cGF5bG9hZA==".into());
        assert!(ambiguous.validate(Operation::Put).is_err());

        let mut malformed = config();
        malformed.body = None;
        malformed.body_base64 = Some("AP+A=".into());
        assert!(malformed.validate(Operation::Put).is_err());

        let mut oversized = config();
        oversized.body = None;
        oversized.body_base64 = Some("AAECAwQ=".into());
        oversized.max_bytes = 4;
        assert_eq!(
            oversized
                .validate(Operation::Put)
                .expect_err("decoded body too large")
                .code,
            "FLEKTOR.S3.PAYLOAD_TOO_LARGE"
        );
    }

    #[test]
    fn get_rejects_put_body_fields() {
        let mut value = config();
        assert!(value.validate(Operation::Get).is_err());
        value.body = None;
        value.body_base64 = Some("AA==".into());
        assert!(value.validate(Operation::Get).is_err());
    }
}

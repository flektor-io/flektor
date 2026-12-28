use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine as _;
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorPackageManifest, Invocation, OperatorError, OperatorHandler,
    OperatorOutput, OperatorRegistration, StaticConnectorPackage, sha256_hex,
};
use serde_json::{Value, json};

#[cfg(test)]
use crate::provider_aws_s3::connector;
use crate::provider_aws_s3::connector::internal::{
    Operation, descriptor, kind, validate_get_config, validate_put_config,
};
use crate::provider_aws_s3::connector::{CAPABILITY, OWNER, S3Config};
struct S3Handler {
    operation: Operation,
}

#[async_trait]
impl OperatorHandler for S3Handler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let input = invocation
            .input
            .as_object()
            .cloned()
            .ok_or_else(|| OperatorError::invalid("S3 input must be an object"))?;
        let config: S3Config =
            serde_json::from_value(Value::Object(input.clone())).map_err(|_error| {
                OperatorError::invalid(format!(
                    "{} config: {error}",
                    kind(self.operation),
                    error = "<redacted>"
                ))
            })?;
        config.validate(self.operation)?;
        let capability = match self.operation {
            Operation::Get | Operation::Put => CAPABILITY,
        };
        let provider_output = invocation
            .services
            .capabilities
            .invoke_required(
                &CapabilityRequirement::standard(capability)?,
                Value::Object(input),
            )
            .await?;
        let output = match self.operation {
            Operation::Get => normalize_get(&provider_output, &config)?,
            Operation::Put => normalize_put(&provider_output, &config)?,
        };
        invocation.services.check_cancelled()?;
        Ok(OperatorOutput {
            output,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

fn object_uri(config: &S3Config) -> String {
    format!("s3://{}/{}", config.bucket, config.key)
}

fn normalize_get(value: &Value, config: &S3Config) -> Result<Value, OperatorError> {
    let object = value.as_object().ok_or_else(|| {
        OperatorError::new(
            "FLEKTOR.S3.INVALID_RESPONSE",
            "S3 provider response is not an object",
        )
    })?;
    let body_text = object.get("body").and_then(Value::as_str);
    let body_base64 = object.get("bodyBase64").and_then(Value::as_str);
    let body_bytes = match (body_text, body_base64) {
        (Some(text), Some(encoded)) => {
            let decoded = EngineGeneralPurposeSTANDARD
                .decode(encoded)
                .map_err(|_| invalid_s3_response())?;
            if EngineGeneralPurposeSTANDARD.encode(&decoded) != encoded
                || decoded != text.as_bytes()
            {
                return Err(invalid_s3_response());
            }
            decoded
        }
        (Some(text), None) => text.as_bytes().to_vec(),
        (None, Some(encoded)) => {
            let decoded = EngineGeneralPurposeSTANDARD
                .decode(encoded)
                .map_err(|_| invalid_s3_response())?;
            if EngineGeneralPurposeSTANDARD.encode(&decoded) != encoded {
                return Err(invalid_s3_response());
            }
            decoded
        }
        (None, None) => return Err(invalid_s3_response()),
    };
    if object
        .get("bytes")
        .and_then(Value::as_u64)
        .is_some_and(|n| usize::try_from(n).ok() != Some(body_bytes.len()))
    {
        return Err(invalid_s3_response());
    }
    if body_bytes.len() > config.max_bytes {
        return Err(OperatorError::new(
            "FLEKTOR.S3.PAYLOAD_TOO_LARGE",
            "S3 object exceeds maxBytes",
        ));
    }
    let uri = object
        .get("uri")
        .and_then(Value::as_str)
        .filter(|uri| !uri.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| object_uri(config));
    let mut output = json!({
        "uri": uri,
        "bodyBase64": EngineGeneralPurposeSTANDARD.encode(&body_bytes),
        "bytes": body_bytes.len(),
        "contentType": object.get("contentType").cloned().unwrap_or(Value::Null)
    });
    if let Ok(body) = StrFromUtf8(&body_bytes) {
        output["body"] = Value::String(body.to_owned());
    }
    Ok(output)
}

fn normalize_put(value: &Value, config: &S3Config) -> Result<Value, OperatorError> {
    let body = config.body_bytes()?.unwrap_or_default();
    let uri = value
        .as_object()
        .and_then(|object| object.get("uri"))
        .and_then(Value::as_str)
        .filter(|uri| !uri.is_empty())
        .unwrap_or("");
    let uri = if uri.is_empty() {
        object_uri(config)
    } else {
        uri.into()
    };
    Ok(json!({
        "uri": uri,
        "bucket": config.bucket.as_str(),
        "key": config.key.as_str(),
        "digest": format!("sha256:{}", sha256_hex(body.as_ref())),
        "bytes": body.len()
    }))
}

fn invalid_s3_response() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.S3.INVALID_RESPONSE",
        "S3 provider response does not contain consistent object bytes",
    )
}

pub fn package() -> StaticConnectorPackage {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.s3", env!("CARGO_PKG_VERSION"));
    manifest.capabilities.insert("s3".into());
    manifest
        .capabilities
        .insert("flektor.s3.transfer.v1".into());
    manifest.capabilities.insert("bounded".into());
    manifest.permissions.insert("network.egress".into());
    manifest.required_services.push("s3".into());
    manifest.required_services.push("secrets".into());
    StaticConnectorPackage::from_registrations_with_manifest(
        manifest,
        vec![
            OperatorRegistration::new(
                descriptor(Operation::Get),
                Arc::new(S3Handler {
                    operation: Operation::Get,
                }),
            )
            .with_validator(Arc::new(validate_get_config)),
            OperatorRegistration::new(
                descriptor(Operation::Put),
                Arc::new(S3Handler {
                    operation: Operation::Put,
                }),
            )
            .with_validator(Arc::new(validate_put_config)),
        ],
        Arc::new(validate_get_config),
    )
}

#[cfg(test)]
mod tests {

    use super::connector::{GET_KIND, PUT_KIND};
    use crate::provider_aws_s3::provider::adapter::connector::S3Config;
    use crate::provider_aws_s3::provider::adapter::{normalize_get, normalize_put, package};

    use flektor_plugin_sdk::ConnectorPackage;
    use flektor_plugin_sdk::sha256_hex;
    use serde_json::json;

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
    fn put_normalization_emits_the_stable_digest_and_uri() {
        // Arrange
        let config = config();

        // Act
        let output =
            normalize_put(&json!({"uri": "s3://bucket/object.txt"}), &config).expect("S3 output");

        // Assert
        assert_eq!(output["uri"], "s3://bucket/object.txt");
        assert_eq!(output["bucket"], "bucket");
        assert_eq!(output["key"], "object.txt");
        assert_eq!(output["bytes"], 7);
        assert_eq!(
            output["digest"],
            format!("sha256:{}", sha256_hex(b"payload"))
        );
    }

    #[test]
    fn get_normalization_preserves_arbitrary_bytes_and_omits_text_for_invalid_utf8() {
        let output = normalize_get(
            &json!({"uri": "s3://bucket/object.bin", "bodyBase64": "AP+A", "bytes": 3}),
            &config(),
        )
        .expect("binary response");

        assert_eq!(output["bodyBase64"], "AP+A");
        assert_eq!(output["bytes"], 3);
        assert!(output.get("body").is_none());
    }

    #[test]
    fn get_normalization_rejects_inconsistent_byte_count_or_body_forms() {
        assert!(
            normalize_get(
                &json!({"uri": "s3://bucket/object.bin", "bodyBase64": "AP+A", "bytes": 2}),
                &config(),
            )
            .is_err()
        );
        assert!(normalize_get(
            &json!({"uri": "s3://bucket/object.bin", "body": "abc", "bodyBase64": "AP+A", "bytes": 3}),
            &config(),
        )
        .is_err());
    }

    #[test]
    fn package_preserves_both_s3_operator_kinds() {
        let package = package();

        assert!(package.validate().is_ok());
        assert_eq!(package.operators().len(), 2);
        assert!(
            package
                .operators()
                .iter()
                .any(|operator| operator.descriptor.kind == GET_KIND)
        );
        assert!(
            package
                .operators()
                .iter()
                .any(|operator| operator.descriptor.kind == PUT_KIND)
        );
    }
}

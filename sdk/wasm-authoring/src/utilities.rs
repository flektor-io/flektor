use flektor_contracts::json_schema::{SchemaLimits, SchemaValidator};
use flektor_core::application::semantic::OperationCatalog;
use flektor_sdk::authoring::{
    AuthoringProfile, AuthoringValidationOptions, Workflow, decode_authoring_bytes,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use wasm_bindgen::prelude::wasm_bindgen;

fn success(value: &Value) -> String {
    json!({ "contractVersion": "1.0.0", "ok": true, "value": value }).to_string()
}

fn failure(code: &str, message: &str) -> String {
    json!({ "contractVersion": "1.0.0", "ok": false, "error": { "code": code, "message": message } })
        .to_string()
}

/// Validates the structural shape of a JSON workflow document.
#[wasm_bindgen]
pub fn validate_authoring_document(document_json: &str) -> String {
    if document_json.len() > SchemaLimits::default().max_instance_bytes {
        return failure(
            "RESOURCE_LIMIT_EXCEEDED",
            "Authoring document exceeds the configured size limit",
        );
    }
    if serde_json::from_str::<Value>(document_json).is_err() {
        return failure("INVALID_JSON", "Authoring utility input is invalid JSON");
    }
    match Workflow::parse(document_json.as_bytes()) {
        Ok(_) => success(&json!({ "valid": true, "diagnostics": [] })),
        Err(report) => success(&json!({ "valid": false, "diagnostics": report.diagnostics })),
    }
}

/// Validates a workflow against the default or supplied authoring catalog.
#[wasm_bindgen]
pub fn validate_authoring_semantic(document: &str, catalog: &str, profile: &str) -> String {
    validate_authoring_semantic_with_options(document, catalog, profile, "[]")
}

/// Validates a workflow with selected warning codes suppressed.
#[wasm_bindgen]
pub fn validate_authoring_semantic_with_options(
    document: &str,
    catalog: &str,
    profile: &str,
    allow: &str,
) -> String {
    let limits = SchemaLimits::default();
    if document.len() > limits.max_instance_bytes
        || [catalog, profile, allow]
            .iter()
            .any(|value| value.len() > limits.max_schema_bytes)
    {
        return failure(
            "RESOURCE_LIMIT_EXCEEDED",
            "Authoring validation input exceeds the configured size limit",
        );
    }
    let profile = if profile.is_empty() {
        None
    } else {
        match serde_json::from_str::<AuthoringProfile>(profile) {
            Ok(profile) => Some(profile),
            Err(_) => return failure("INVALID_PROFILE", "Authoring profile is invalid"),
        }
    };
    let allow = match serde_json::from_str::<Vec<String>>(allow) {
        Ok(allow) => allow,
        Err(_) => {
            return failure(
                "INVALID_OPTIONS",
                "Authoring validation options are invalid",
            );
        }
    };
    let mut options = AuthoringValidationOptions::default();
    options.allow = allow;
    let report = if catalog.is_empty() {
        Workflow::validate_semantic_bytes_with_options(
            document.as_bytes(),
            profile.as_ref(),
            &options,
        )
    } else {
        let catalog = match serde_json::from_str::<OperationCatalog>(catalog) {
            Ok(catalog) => catalog,
            Err(_) => return failure("INVALID_CATALOG", "Operation catalog is invalid"),
        };
        Workflow::validate_semantic_bytes_with_catalog_and_options(
            document.as_bytes(),
            &catalog,
            profile.as_ref(),
            &options,
        )
    };
    let mut value = json!({ "valid": report.valid(), "diagnostics": report.diagnostics, "levelsRun": report.levels_run });
    if let Some(summary) = report.compaction {
        value["compaction"] = json!(summary);
    }
    success(&value)
}

/// Validates a JSON instance using the shared schema profile.
#[wasm_bindgen]
pub fn validate_json_schema(schema: &str, instance: &str, base_path: &str) -> String {
    let limits = SchemaLimits::default();
    if schema.len() > limits.max_schema_bytes || instance.len() > limits.max_instance_bytes {
        return failure(
            "RESOURCE_LIMIT_EXCEEDED",
            "JSON Schema utility input exceeds the configured limit",
        );
    }
    let (Ok(schema), Ok(instance)) = (
        serde_json::from_str::<Value>(schema),
        serde_json::from_str::<Value>(instance),
    ) else {
        return failure("INVALID_JSON", "JSON Schema utility input is invalid");
    };
    let validator = match SchemaValidator::compile_value(&schema, limits) {
        Ok(validator) => validator,
        Err(issues) => {
            let diagnostics: Vec<_> = issues.into_iter().map(|issue| json!({
                "phase": "schema", "code": issue.code, "path": issue.pointer, "message": issue.message,
            })).collect();
            return success(&json!({ "valid": false, "diagnostics": diagnostics }));
        }
    };
    match validator.validate_report(&instance) {
        Ok(report) => {
            let diagnostics: Vec<_> = report.violations.into_iter().map(|violation| json!({
                "phase": "instance", "code": violation.rule,
                "path": format!("{base_path}{}", violation.pointer), "message": violation.detail,
            })).collect();
            success(
                &json!({ "valid": diagnostics.is_empty() && !report.truncated, "diagnostics": diagnostics, "truncated": report.truncated }),
            )
        }
        Err(_) => success(&json!({ "valid": false, "diagnostics": [{
            "code": "schema_validation_incomplete", "path": base_path, "message": "Schema validation stopped",
        }], "truncated": false })),
    }
}

/// Computes the SHA-256 digest of a byte sequence.
#[wasm_bindgen]
pub fn sha256_hex(bytes: &[u8]) -> String {
    success(&Value::String(hex::encode(Sha256::digest(bytes))))
}

/// Parses YAML using the authoring rules for JSON compatible values.
#[wasm_bindgen]
pub fn parse_yaml_strict(yaml: &str) -> String {
    if yaml.len() > SchemaLimits::default().max_instance_bytes {
        return failure(
            "RESOURCE_LIMIT_EXCEEDED",
            "YAML input exceeds the configured size limit",
        );
    }
    match decode_authoring_bytes(yaml.as_bytes()) {
        Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(value) => success(&value),
            Err(_) => failure("INVALID_JSON", "YAML did not produce a JSON value"),
        },
        Err(_) => failure("INVALID_YAML", "YAML input is invalid or unsupported"),
    }
}

/// Emits a JSON value as YAML.
#[wasm_bindgen]
pub fn emit_yaml(value: &str) -> String {
    if value.len() > SchemaLimits::default().max_instance_bytes {
        return failure(
            "RESOURCE_LIMIT_EXCEEDED",
            "YAML input exceeds the configured size limit",
        );
    }
    let Ok(value) = serde_json::from_str::<Value>(value) else {
        return failure("INVALID_JSON", "YAML utility input is invalid JSON");
    };
    match serde_norway::to_string(&value) {
        Ok(yaml) => success(&Value::String(yaml)),
        Err(_) => failure(
            "SERIALIZATION_FAILED",
            "JSON value could not be emitted as YAML",
        ),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{
        emit_yaml, parse_yaml_strict, sha256_hex, validate_authoring_document,
        validate_authoring_semantic_with_options, validate_json_schema,
    };

    fn response(value: &str) -> Value {
        serde_json::from_str(value).expect("utility response")
    }

    #[test]
    fn validates_workflows_and_options() {
        let document = r#"{"apiVersion":"1.0.0","workflow":{"id":"example","entry":["start"]},"nodes":[{"id":"start","operation":"mapping","input":{}}]}"#;
        assert_eq!(
            response(&validate_authoring_document(document))["value"]["valid"],
            true
        );
        assert_eq!(
            response(&validate_authoring_document("{}"))["value"]["valid"],
            false
        );
        assert_eq!(
            response(&validate_authoring_semantic_with_options(
                document, "", "", "{}"
            ))["error"]["code"],
            "INVALID_OPTIONS"
        );
    }

    #[test]
    fn validates_schema_and_hashes_bytes() {
        let schema = r#"{"type":"integer"}"#;
        assert_eq!(
            response(&validate_json_schema(schema, "42", ""))["value"]["valid"],
            true
        );
        assert_eq!(
            response(&validate_json_schema(schema, "\"x\"", ""))["value"]["valid"],
            false
        );
        assert_eq!(
            response(&sha256_hex(b"abc"))["value"],
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn yaml_uses_the_strict_authoring_decoder() {
        let value = json!({"name": "example", "items": [1, 2]});
        let yaml = response(&emit_yaml(&value.to_string()));
        assert_eq!(
            response(&parse_yaml_strict(yaml["value"].as_str().expect("yaml")))["value"],
            value
        );
        assert_eq!(
            response(&parse_yaml_strict("a: 1\na: 2"))["error"]["code"],
            "INVALID_YAML"
        );
        assert_eq!(
            response(&parse_yaml_strict("a: &x 1\nb: *x"))["error"]["code"],
            "INVALID_YAML"
        );
    }
}

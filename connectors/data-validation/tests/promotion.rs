#![allow(unexpected_cfgs)]
#![cfg(flektor_embedded)]

use super::{
    DataValidationConnector, Flektor, FlektorError, host_options_with_profile, profile_host,
    workflow,
};
use flektor_plugin_sdk::json_schema::MAX_INSTANCE_BYTES;
use flektor_plugin_sdk::{ConnectorPackage, ConnectorPackagePin, ConnectorProfile};
use flektor_sdk::ExecutionResult;
use serde_json::{Value, json};

struct ValidationPromotion;

impl ValidationPromotion {
    async fn host() -> Result<Flektor, FlektorError> {
        let package = DataValidationConnector::package();
        let profile = ConnectorProfile {
            packages: vec![ConnectorPackagePin::from_package(&package)],
            permissions: package.manifest().permissions.clone(),
            ..Default::default()
        };
        profile_host(host_options_with_profile(profile), None, false).await
    }

    async fn run(
        host: &Flektor,
        id: &str,
        mut input: Value,
        include_diagnostics: bool,
    ) -> Result<ExecutionResult, FlektorError> {
        let mut event = json!({});
        if let Some(schema) = input.get("schema").cloned() {
            input["schema"] = Value::String("@event.schema".into());
            event["schema"] = schema;
        }
        let mut document = workflow(id, "FLEKTOR.DATA:VALIDATE", input);
        if include_diagnostics {
            document["nodes"][1]["input"]["result"] = json!({
                "valid": "@node.operation.output.valid",
                "errors": "@node.operation.output.errors",
                "truncated": "@node.operation.output.truncated"
            });
        }
        let registration = host.register(document).await?;
        host.start(registration.workflow_id, event)
            .await?
            .result()
            .await
    }
}

#[tokio::test]
async fn host_executes_profile_v2_reference_validation_and_return_diagnostics() {
    // Arrange
    let host = ValidationPromotion::host().await.expect("profile host");
    let schema = json!({
        "type": "object",
        "required": ["amount"],
        "properties": {"amount": {"$ref": "#/$defs/positive_multiple"}},
        "$defs": {"positive_multiple": {"type": "integer", "minimum": 1, "multipleOf": 5}},
        "additionalProperties": false
    });

    // Act
    let valid = ValidationPromotion::run(
        &host,
        "profile-v2-valid",
        json!({"schema": schema.clone(), "value": {"amount": 10}}),
        false,
    )
    .await
    .expect("valid Host execution");
    let invalid = ValidationPromotion::run(
        &host,
        "profile-v2-return",
        json!({"schema": schema, "value": {"amount": 7}, "mode": "return"}),
        true,
    )
    .await
    .expect("return mode Host execution");
    let thrown = ValidationPromotion::run(
        &host,
        "profile-v2-throw",
        json!({"schema": {"type":"integer"}, "value":"invalid", "mode":"throw"}),
        false,
    )
    .await
    .expect("throw mode terminal result");

    // Assert
    assert_eq!(valid.status, "succeeded", "{:?}", valid.error);
    assert_eq!(valid.output.expect("valid output")["result"], true);
    assert_eq!(invalid.status, "succeeded");
    let diagnostics = invalid.output.expect("return diagnostics")["result"].clone();
    assert_eq!(diagnostics["valid"], false);
    assert_eq!(diagnostics["errors"][0]["pointer"], "/amount");
    assert_eq!(diagnostics["errors"][0]["rule"], "multipleOf");
    assert_eq!(diagnostics["truncated"], false);
    assert_eq!(thrown.status, "failed");
    assert!(
        thrown
            .error
            .expect("typed value error")
            .message
            .contains("FLEKTOR.VALIDATION.FAILED")
    );
    host.close().await.expect("close Host");
}

#[tokio::test]
async fn host_reports_schema_invalid_and_unresolved_schema_references() {
    // Arrange
    let host = ValidationPromotion::host().await.expect("profile host");

    // Act
    let invalid_schema = ValidationPromotion::run(
        &host,
        "profile-schema-invalid",
        json!({"schema": {"format": "idn-email"}, "value": "person@example.test", "mode": "return"}),
        false,
    )
    .await
    .expect("schema-invalid terminal result");
    let unsupported_format = ValidationPromotion::run(
        &host,
        "profile-format-unsupported",
        json!({"schema": {"type":"string", "format":"idn-email"}, "value":"person@example.test"}),
        false,
    )
    .await
    .expect("unsupported format terminal result");
    let unsupported_keyword = ValidationPromotion::run(
        &host,
        "profile-keyword-unsupported",
        json!({"schema": {"type":"object", "unevaluatedProperties": false}, "value": {}}),
        false,
    )
    .await
    .expect("unsupported keyword terminal result");
    let missing_reference = ValidationPromotion::run(
        &host,
        "profile-schema-ref-missing",
        json!({"schemaRef": "missing", "value": "x"}),
        false,
    )
    .await
    .expect("missing schema terminal result");

    // Assert
    assert_eq!(invalid_schema.status, "failed");
    assert!(
        invalid_schema
            .error
            .expect("typed schema error")
            .message
            .contains("FLEKTOR.VALIDATION.SCHEMA_INVALID")
    );
    assert_eq!(unsupported_format.status, "failed");
    assert!(
        unsupported_format
            .error
            .expect("unsupported format error")
            .message
            .contains("FLEKTOR.VALIDATION.SCHEMA_INVALID")
    );
    assert_eq!(unsupported_keyword.status, "failed");
    assert!(
        unsupported_keyword
            .error
            .expect("unsupported keyword error")
            .message
            .contains("FLEKTOR.VALIDATION.SCHEMA_INVALID")
    );
    assert_eq!(missing_reference.status, "failed");
    assert!(
        missing_reference
            .error
            .expect("typed missing-reference error")
            .message
            .contains("FLEKTOR.VALIDATION.MISSING_SCHEMA")
    );
    host.close().await.expect("close Host");
}

#[tokio::test]
async fn host_enforces_instance_size_limits_for_profile_validation() {
    // Arrange
    let host = ValidationPromotion::host().await.expect("profile host");
    let oversized_value = "x".repeat(MAX_INSTANCE_BYTES + 1);

    // Act
    let result = ValidationPromotion::run(
        &host,
        "profile-instance-limit",
        json!({"schema": {"type":"string"}, "value":oversized_value}),
        false,
    )
    .await
    .expect("limit terminal result");

    // Assert
    assert_eq!(result.status, "failed");
    assert!(
        result
            .error
            .expect("typed limit error")
            .message
            .contains("FLEKTOR.VALIDATION.LIMIT_EXCEEDED")
    );
    host.close().await.expect("close Host");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_cancels_profile_validation_runs() {
    // Arrange
    let host = ValidationPromotion::host().await.expect("profile host");
    let value = Value::Array(vec![json!(1); 100_000]);
    let document = workflow(
        "profile-validation-cancel",
        "FLEKTOR.DATA:VALIDATE",
        json!({"schema": {"items":{"type":"integer"}}, "value":value}),
    );
    let registration = host
        .register(document)
        .await
        .expect("register cancellation workflow");
    let run = host
        .start(registration.workflow_id, json!({}))
        .await
        .expect("start validation execution");

    // Act
    run.cancel("profile cancellation")
        .await
        .expect("cancel validation execution");
    let result = run.result().await.expect("cancelled terminal result");

    // Assert
    assert_eq!(result.status, "cancelled");
    host.close().await.expect("close Host");
}

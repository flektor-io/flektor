#![allow(unexpected_cfgs)]

use crate::data_validation as flektor_data_validation;

pub use flektor_data_validation::{config, contract, definition, validation};

mod provider_impl {
    use std::sync::Arc;

    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        ConnectorPackageManifest, ConnectorServices, Invocation, OperatorError, OperatorHandler,
        OperatorOutput, OperatorRegistration, StaticConnectorPackage,
        json_schema::{SchemaValidationError, SchemaValidationReport},
    };
    use serde_json::{Value, json};

    use crate::data_validation::provider::config::{ValidateConfig, ValidateMode};
    use crate::data_validation::provider::contract::ValidationRequest;
    use crate::data_validation::provider::definition::{descriptor, manifest, validator};
    use crate::data_validation::provider::validation::{
        CompiledSchemaCache, SchemaSource, ValidationOutcome,
    };

    pub fn registration() -> OperatorRegistration {
        OperatorRegistration::new(descriptor(), Arc::new(ValidateHandler::default()))
            .with_validator(Arc::new(validator))
    }

    pub fn package() -> StaticConnectorPackage {
        let package_manifest: ConnectorPackageManifest = manifest();
        StaticConnectorPackage::from_registrations_with_manifest(
            package_manifest,
            vec![registration()],
            Arc::new(validator),
        )
    }

    #[derive(Default)]
    struct ValidateHandler {
        cache: CompiledSchemaCache,
    }

    impl ValidateHandler {
        fn resolve_schema(
            services: &ConnectorServices,
            reference: &Value,
        ) -> Result<Value, OperatorError> {
            let name = reference
                .as_str()
                .or_else(|| reference.get("id").and_then(Value::as_str))
                .ok_or_else(|| OperatorError::invalid("schemaRef must contain a resource id"))?;
            services.resources.resolve(name).map_err(|error| {
                if error.code == "FLEKTOR.RESOURCE.UNAVAILABLE" {
                    OperatorError::new(
                        "FLEKTOR.VALIDATION.MISSING_SCHEMA",
                        "the requested schema resource is unavailable",
                    )
                } else {
                    error
                }
            })
        }

        fn control_error(error: &OperatorError) -> SchemaValidationError {
            match error.code.as_str() {
                "FLEKTOR.OPERATOR.CANCELLED" => SchemaValidationError::Cancelled,
                _ => SchemaValidationError::DeadlineExceeded,
            }
        }

        fn diagnostics(report: &SchemaValidationReport) -> Value {
            let errors = report
                .violations
                .iter()
                .map(|violation| {
                    json!({
                        "pointer": violation.pointer,
                        "rule": violation.rule,
                        "detail": violation.detail,
                    })
                })
                .collect::<Vec<_>>();
            let error = report
                .violations
                .first()
                .map(|violation| violation.detail.clone())
                .unwrap_or_else(|| "value does not satisfy the schema".to_string());
            json!({
                "valid": false,
                "error": error,
                "errors": errors,
                "truncated": report.truncated,
            })
        }
    }

    #[async_trait]
    impl OperatorHandler for ValidateHandler {
        async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
            invocation.services.check_cancelled()?;
            let input = invocation
                .input
                .as_object()
                .ok_or_else(|| OperatorError::invalid("VALIDATE input must be an object"))?;
            let config = ValidateConfig::from_input(input)?;
            config.validate()?;
            let is_resolved = config.schema.is_none();
            let schema = match config.schema.clone() {
                Some(schema) => Value::Object(schema),
                None => {
                    let reference = config
                        .schema_ref
                        .as_ref()
                        .ok_or_else(|| OperatorError::invalid("schemaRef is required"))?;
                    Self::resolve_schema(&invocation.services, reference)?
                }
            };
            let request = ValidationRequest {
                value: config.value,
                schema,
                mode: config.mode,
            };
            let source = if is_resolved {
                SchemaSource::Resolved(&request.schema)
            } else {
                SchemaSource::Inline(&request.schema)
            };
            let mut control = || {
                invocation
                    .services
                    .check_cancelled()
                    .map_err(|error| Self::control_error(&error))
            };
            match source.validate(&request.value, &self.cache, &mut control)? {
                ValidationOutcome::Valid => Ok(OperatorOutput {
                    output: json!({"valid": true, "value": request.value}),
                    ..Default::default()
                }),
                ValidationOutcome::Invalid(report) if request.mode == ValidateMode::Return => {
                    Ok(OperatorOutput {
                        output: Self::diagnostics(&report),
                        ..Default::default()
                    })
                }
                ValidationOutcome::Invalid(report) => {
                    let message = report
                        .violations
                        .first()
                        .map(|violation| violation.detail.clone())
                        .unwrap_or_else(|| "value does not satisfy the schema".to_string());
                    Err(OperatorError::new("FLEKTOR.VALIDATION.FAILED", message))
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        use flektor_plugin_sdk::{CancellationContext, ConnectorPackage, ConnectorServices};
        use flektor_plugin_sdk::{Invocation, OperatorError, ResourceResolver};
        use serde_json::{Value, json};

        use crate::data_validation::provider::definition::{KIND, OWNER};
        use crate::data_validation::provider::provider_impl::{package, registration};

        struct SchemaResource(Value);

        impl ResourceResolver for SchemaResource {
            fn resolve(&self, resource: &str) -> Result<Value, OperatorError> {
                if resource == "schema" {
                    Ok(self.0.clone())
                } else {
                    Err(OperatorError::new(
                        "FLEKTOR.VALIDATION.MISSING_SCHEMA",
                        resource,
                    ))
                }
            }
        }

        fn invocation(input: Value, services: ConnectorServices) -> Invocation {
            Invocation {
                operation_kind: KIND.into(),
                input,
                services,
                ..Default::default()
            }
        }

        #[tokio::test]
        async fn provider_returns_valid_and_return_mode_outputs() {
            // Arrange
            let handler = registration().handler;
            let valid_input = json!({
                "schema": {"type":"object", "required":["id"]},
                "value": {"id": 7}
            });
            let invalid_input = json!({
                "schema": {"type":"object", "required":["id"]},
                "value": {},
                "mode": "return"
            });

            // Act
            let valid = handler
                .invoke(invocation(valid_input, ConnectorServices::default()))
                .await
                .expect("valid invocation");
            let invalid = handler
                .invoke(invocation(invalid_input, ConnectorServices::default()))
                .await
                .expect("return mode invocation");

            // Assert
            assert_eq!(valid.output["valid"], true);
            assert_eq!(invalid.output["valid"], false);
        }

        #[tokio::test]
        async fn provider_checks_each_supported_format_in_throw_and_return_modes() {
            let handler = registration().handler;
            let cases = [
                ("date", "2024-02-29", "2023-02-29"),
                (
                    "uuid",
                    "550e8400-e29b-41d4-a716-446655440000",
                    "550e8400-e29b-41d4-a716-44665544000g",
                ),
                (
                    "email",
                    "first.last+credit@example.test",
                    "first..last@example.test",
                ),
                ("ipv4", "192.0.2.1", "192.168.01.1"),
                ("ipv6", "2001:db8::ff00:42:8329", "fe80::1%eth0"),
            ];

            for (format, valid_value, invalid_value) in cases {
                let schema = json!({"type":"string", "format":format});
                for (value, mode) in [(valid_value, "throw"), (valid_value, "return")] {
                    let result = handler
                        .invoke(invocation(
                            json!({"schema":schema, "value":value, "mode":mode}),
                            ConnectorServices::default(),
                        ))
                        .await
                        .unwrap_or_else(|error| {
                            panic!("{format} {mode} mode rejected a valid value: {error}")
                        });
                    assert_eq!(result.output["valid"], true, "{format} {mode} mode");
                }

                let returned = handler
                    .invoke(invocation(
                        json!({"schema":schema, "value":invalid_value, "mode":"return"}),
                        ConnectorServices::default(),
                    ))
                    .await
                    .unwrap_or_else(|error| panic!("{format} return mode failed: {error}"));
                assert_eq!(returned.output["valid"], false, "{format} return mode");
                assert_eq!(returned.output["errors"][0]["rule"], "format");

                let thrown = handler
                    .invoke(invocation(
                        json!({"schema":schema, "value":invalid_value}),
                        ConnectorServices::default(),
                    ))
                    .await
                    .expect_err("throw mode reports invalid formatted values");
                assert_eq!(
                    thrown.code, "FLEKTOR.VALIDATION.FAILED",
                    "{format} throw mode"
                );
            }
        }

        #[tokio::test]
        async fn provider_resolves_references_and_stops_on_cancellation() {
            // Arrange
            let handler = registration().handler;
            let services = ConnectorServices {
                resources: Arc::new(SchemaResource(json!({"type":"string"}))),
                ..Default::default()
            };
            // Act
            let resolved = handler
                .invoke(invocation(
                    json!({"schemaRef":"schema", "value":"ok"}),
                    services,
                ))
                .await
                .expect("resolved invocation");
            let cancellation = Arc::new(CancellationContext::default());
            cancellation.cancel();
            let cancelled = handler
                .invoke(invocation(
                    json!({"schema":{"type":"string"},"value":"ok"}),
                    ConnectorServices {
                        cancellation,
                        ..Default::default()
                    },
                ))
                .await
                .expect_err("cancelled invocation");

            // Assert
            assert_eq!(resolved.output["valid"], true);
            assert_eq!(cancelled.code, "FLEKTOR.OPERATOR.CANCELLED");
        }

        #[tokio::test]
        async fn provider_returns_bounded_diagnostics_and_distinguishes_schema_errors() {
            // Arrange
            let handler = registration().handler;
            let required = (0..40)
                .map(|index| format!("field_{index}"))
                .collect::<Vec<_>>();
            let return_input = json!({
                "schema": {"type":"object", "required":required},
                "value": {},
                "mode": "return"
            });
            let invalid_schema = json!({
                "schema": {"format":"idn-email"},
                "value": "a@example.test",
                "mode": "return"
            });
            let invalid_value = json!({
                "schema": {"type":"integer"},
                "value": "wrong"
            });

            // Act
            let returned = handler
                .invoke(invocation(return_input, ConnectorServices::default()))
                .await
                .expect("return mode validation");
            let schema_error = handler
                .invoke(invocation(invalid_schema, ConnectorServices::default()))
                .await
                .expect_err("invalid schema");
            let value_error = handler
                .invoke(invocation(invalid_value, ConnectorServices::default()))
                .await
                .expect_err("invalid value");

            // Assert
            assert_eq!(returned.output["errors"].as_array().map(Vec::len), Some(32));
            assert_eq!(returned.output["truncated"], true);
            assert_eq!(schema_error.code, "FLEKTOR.VALIDATION.SCHEMA_INVALID");
            assert_eq!(value_error.code, "FLEKTOR.VALIDATION.FAILED");
        }

        #[tokio::test]
        async fn provider_preserves_missing_schema_resource_errors_and_deadlines() {
            // Arrange
            let handler = registration().handler;
            let expired = ConnectorServices {
                deadline: Some(Instant::now() - Duration::from_secs(1)),
                ..Default::default()
            };

            // Act
            let missing = handler
                .invoke(invocation(
                    json!({"schemaRef":"missing", "value":1}),
                    ConnectorServices::default(),
                ))
                .await
                .expect_err("missing schema resource");
            let deadline = handler
                .invoke(invocation(
                    json!({"schema":{"type":"integer"}, "value":1}),
                    expired,
                ))
                .await
                .expect_err("expired deadline");

            // Assert
            assert_eq!(missing.code, "FLEKTOR.VALIDATION.MISSING_SCHEMA");
            assert_eq!(deadline.code, "FLEKTOR.OPERATOR.TIMEOUT");
        }

        #[test]
        fn provider_package_preserves_identity() {
            // Arrange
            let package = package();

            // Act
            let manifest = package.manifest();
            let operators = package.operators();

            // Assert
            assert_eq!(manifest.package_id, OWNER);
            assert_eq!(operators.len(), 1);
            assert!(manifest.capability_requirements.is_empty());
            assert!(operators[0].descriptor.capability_requirements.is_empty());
        }
    }
}

pub use provider_impl::{package, registration};

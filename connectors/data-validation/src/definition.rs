use flektor_plugin_sdk::{
    ConnectorError, ConnectorPackageManifest, EffectClass, EffectDeclaration, OperatorDescriptor,
};
use serde_json::{Map, Value, json};

use crate::data_validation::config::ValidateConfig;

pub const KIND: &str = "FLEKTOR.DATA:VALIDATE";
pub const OWNER: &str = "flektor-data-validation";
pub const CAPABILITY: &str = "flektor.validation.check.v1";

pub struct DataValidationConnector;

pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 2,
        label: "Validate data".into(),
        description: "Validates a value against an inline or host-resolved JSON Schema.".into(),
        category: "optional".into(),
        config_schema: json!({"type":"object", "required":["value"], "properties":{"schema": {"type":"object"}, "schemaRef": {}, "value": {}, "mode":{"enum":["throw","return"]}}})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({"terminal":false})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: vec!["deterministic".into()],
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..Default::default()
    }
}

pub fn validator(config: &Map<String, Value>) -> Result<(), ConnectorError> {
    ValidateConfig::from_input(config)
        .and_then(|config| config.validate())
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

pub fn manifest() -> ConnectorPackageManifest {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.data", env!("CARGO_PKG_VERSION"));
    manifest.permissions.insert("schema.resolve".into());
    manifest
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, json};

    use crate::data_validation::config::{ValidateConfig, ValidateMode};
    use crate::data_validation::validation::SchemaValidation;

    #[test]
    fn configuration_requires_one_schema_source() {
        // Arrange
        let valid = ValidateConfig {
            schema: Some(Map::new()),
            value: Value::Null,
            mode: ValidateMode::Throw,
            ..Default::default()
        };
        let invalid = ValidateConfig {
            value: Value::Null,
            ..Default::default()
        };

        // Act
        let valid_result = valid.validate();
        let invalid_result = invalid.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
    }

    #[test]
    fn validation_enforces_json_types_and_required_properties() {
        // Arrange
        let valid_value = json!({"name":"Ada"});
        let invalid_value = json!({});
        let schema = json!({"type":"object","required":["name"]});

        // Act
        let valid = SchemaValidation::validate_value(&valid_value, &schema);
        let invalid = SchemaValidation::validate_value(&invalid_value, &schema);

        // Assert
        assert!(valid.is_ok());
        assert!(invalid.is_err());
    }
}

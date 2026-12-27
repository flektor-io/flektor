use flektor_plugin_sdk::{
    ConnectorError, ConnectorPackageManifest, EffectClass, EffectDeclaration, OperatorDescriptor,
};
use serde_json::{Map, Value, json};

use crate::decision_table::config::DecisionTableConfig;

pub const KIND: &str = "FLEKTOR.ASSET:DECISION_TABLE";
pub const OWNER: &str = "flektor-decision-table";
pub const DECISION_TABLE_MAX_RULES: usize = 10_000;
pub const DECISION_TABLE_MAX_VALUES: usize = 64;
pub const DECISION_TABLE_MAX_MATCHED_RULES: usize = 1_000;
pub const DECISION_TABLE_MAX_OPERATORS_PER_CELL: usize = 8;
pub const DECISION_TABLE_MAX_ALTERNATIVES_PER_RULE: usize = 16;
pub const DECISION_TABLE_MAX_ARRAY_ITEMS: usize = 1_000;
pub const DECISION_TABLE_MAX_RULE_CELLS: usize = 100_000;
pub const DECISION_TABLE_MAX_VALUE_BYTES: usize = 1_048_576;
pub const DECISION_TABLE_MAX_OUTPUTS: usize = 64;
pub const DECISION_TABLE_MAX_ASSET_BYTES: usize = 4 * 1024 * 1024;
pub const DECISION_TABLE_COVERAGE_REGION_BUDGET: usize = 10_000;
pub const DECISION_TABLE_COVERAGE_CHECK_BUDGET: usize = 1_000_000;

pub struct DecisionTableConnector;

pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 2,
        label: "Decision table".into(),
        description: "Evaluates a pinned decision-table asset deterministically in process.".into(),
        category: "optional".into(),
        config_schema: json!({"type":"object", "required":["asset"], "properties":{"asset":{"type":"object"},"values":{"type":"object"}}})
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
        capabilities: vec!["deterministic".into(), "asset".into()],
        capability_requirements: Vec::new(),
        required_assets: vec!["asset".into()],
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..Default::default()
    }
}

pub fn validator(config: &Map<String, Value>) -> Result<(), ConnectorError> {
    let config = DecisionTableConfig::parse(config)?;
    config
        .validate()
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

pub fn manifest() -> ConnectorPackageManifest {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.asset", env!("CARGO_PKG_VERSION"));
    manifest.permissions.insert("asset.resolve".into());
    manifest
}

#[cfg(test)]
mod tests {
    use crate::decision_table::definition::{DECISION_TABLE_MAX_VALUES, DecisionTableConfig};
    use serde_json::{Map, Value, json};

    #[test]
    fn configuration_requires_pinned_asset_and_bounded_values() {
        // Arrange
        let valid = DecisionTableConfig {
            asset: json!({
                "id": "rules",
                "version": 1,
                "digest": format!("sha256:{}", "a".repeat(64))
            }),
            values: Map::new(),
        };
        let too_many_values = DecisionTableConfig {
            asset: valid.asset.clone(),
            values: (0..=DECISION_TABLE_MAX_VALUES)
                .map(|index| (format!("key{index}"), Value::Bool(true)))
                .collect(),
        };

        // Act
        let valid_result = valid.validate();
        let invalid_result = DecisionTableConfig {
            asset: Value::Null,
            values: Map::new(),
        }
        .validate();
        let oversized_result = too_many_values.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
        assert!(oversized_result.is_err());
    }
}

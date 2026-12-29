use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorPackageManifest, EffectClass,
    EffectDeclaration, EffectVariant, OperatorDescriptor,
};
use serde_json::{Value, json};

use crate::sql::config::DatabaseConfig;

pub const KIND: &str = "FLEKTOR.SQL:QUERY";
pub const EXECUTE_KIND: &str = "FLEKTOR.SQL:EXECUTE";
pub const BATCH_KIND: &str = "FLEKTOR.SQL:BATCH";
pub const OWNER: &str = "flektor-sql";
pub const QUERY_CAPABILITY: &str = "flektor.sql.query.v1";
pub const EXECUTE_CAPABILITY: &str = "flektor.sql.execute.v1";
pub const BATCH_CAPABILITY: &str = "flektor.sql.batch.v1";

pub struct SqlConnector;

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned SQL capability."
)]
pub fn descriptor(kind: &str, capability: &str) -> OperatorDescriptor {
    let effect = if kind == KIND {
        EffectDeclaration::fixed(EffectClass::Idempotent)
    } else {
        EffectDeclaration::from_config("idempotencyMode")
    };
    OperatorDescriptor {
        kind: kind.into(),
        schema_version: 3,
        label: "Database".into(),
        description: "Executes a bounded parametrized relational query through the host capability boundary.".into(),
        category: "data".into(),
        icon: "database".into(),
        config_schema: json!({
            "$defs": {
                "sqlValue": {"oneOf": [
                    {"type": "object", "required": ["type"], "properties": {"type": {"const": "null"}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "boolean"}, "value": {"type": "boolean"}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "integer"}, "value": {"type": "string", "maxLength": 256}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "float"}, "value": {"type": "string", "maxLength": 256}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "decimal"}, "value": {"type": "string", "maxLength": 256}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "text"}, "value": {"type": "string", "maxLength": 16384}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "bytes"}, "value": {"type": "object"}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "date"}, "value": {"type": "string", "maxLength": 16384}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "timestamp"}, "value": {"type": "string", "maxLength": 16384}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "uuid"}, "value": {"type": "string", "maxLength": 16384}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "time"}, "value": {"type": "string", "maxLength": 16384}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "timestamp_tz"}, "value": {"type": "string", "maxLength": 16384}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "interval"}, "value": {"type": "string", "maxLength": 16384}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "element_type", "values"], "properties": {"type": {"const": "array"}, "element_type": {"type": "string", "enum": ["boolean", "integer", "float", "decimal", "text", "bytes", "uuid", "date", "time", "timestamp", "timestamp_tz", "interval", "json"]}, "values": {"type": "array", "maxItems": 100000, "items": {"$ref": "#/$defs/sqlValue"}}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "value"], "properties": {"type": {"const": "json"}, "value": {}}, "additionalProperties": false},
                    {"type": "object", "required": ["type", "statement_index", "row_index", "column_name"], "properties": {"type": {"const": "reference"}, "statement_index": {"type": "integer", "minimum": 0}, "row_index": {"type": "integer", "minimum": 0}, "column_name": {"type": "string", "minLength": 1, "maxLength": 256}}, "additionalProperties": false}
                ]},
                "parameter": {"type": "object", "required": ["name", "value"], "properties": {"name": {"type": "string", "minLength": 1, "maxLength": 256}, "value": {"$ref": "#/$defs/sqlValue"}}, "additionalProperties": false},
                "result": {"type": "object", "properties": {"mode": {"type": "string", "enum": ["inline", "artifact"]}, "row_format": {"type": "string", "const": "jsonl"}, "max_rows": {"type": "integer", "minimum": 1, "maximum": 1000000}, "max_bytes": {"type": "integer", "minimum": 1, "maximum": 536870912}}, "additionalProperties": false},
                "transactionStatement": {"type": "object", "required": ["statement"], "properties": {"statement": {"type": "string", "minLength": 1, "maxLength": 65536}, "params": {"type": "array", "maxItems": 1000, "items": {"$ref": "#/$defs/parameter"}}, "result": {"$ref": "#/$defs/result"}}, "additionalProperties": false}
            },
            "type": "object", "required": ["connectionProfile", "driverProfile"],
            "properties": {
                "connectionProfile": {"type": "string", "minLength": 1},
                "driverProfile": {"type": "string", "enum": ["postgres", "mysql", "snowflake", "duckdb"]},
                "operation": {"type": "string", "enum": ["query", "execute", "batch", "transaction"]},
                "statement": {"type": "string"},
                "statements": {"type": "array", "minItems": 1, "maxItems": 64, "items": {"$ref": "#/$defs/transactionStatement"}},
                "statementTimeoutMs": {"type": "integer", "minimum": 1, "maximum": 300000},
                "placeholderStyle": {"type": "string", "enum": ["", "named_colon", "positional"]},
                "params": {"type": "array"},
                "parameterSets": {"type": "array", "maxItems": 1000},
                "result": {"type": "object"},
                "transaction": {"type": "object"},
                "idempotencyMode": {"type": "string", "enum": ["unsafe", "ledger"], "default": "unsafe"}
            }
        }).as_object().cloned().unwrap_or_default(),
        output_schema: json!({"type": "object"}).as_object().cloned().unwrap_or_default(),
        graph_rules: json!({"terminal": false}).as_object().cloned().unwrap_or_default(),
        capabilities: vec![capability.into(), "sql".into(), "bounded".into(), "parameterized".into()],
        capability_requirements: vec![CapabilityRequirement::standard(capability)
            .expect("versioned SQL capability")],
        effect: Some(effect),
        effect_variants: if kind == KIND {
            Default::default()
        } else {
            [
                (
                    "unsafe".into(),
                    EffectVariant {
                        class: EffectClass::AtLeastOnce,
                        key_placement: None,
                        dedup_window_ms: None,
                    },
                ),
                (
                    "ledger".into(),
                    EffectVariant {
                        class: EffectClass::IdempotentByKey,
                        key_placement: Some("flektor_sql_effects.effect_key".into()),
                        dedup_window_ms: None,
                    },
                ),
            ]
            .into()
        },
        ..Default::default()
    }
}

pub fn validator(config: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    let config =
        serde_json::from_value::<DatabaseConfig>(Value::Object(config.clone())).map_err(|_| {
            ConnectorError::InvalidOperator(format!("{KIND} config: {error}", error = "<redacted>"))
        })?;
    config
        .validate()
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

pub fn manifest() -> ConnectorPackageManifest {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.sql", env!("CARGO_PKG_VERSION"));
    manifest.permissions.extend([
        "database.query".into(),
        "database.execute".into(),
        "database.batch".into(),
    ]);
    manifest
}

#[cfg(test)]
mod tests {
    use crate::sql::definition::{
        BATCH_CAPABILITY, BATCH_KIND, EXECUTE_CAPABILITY, EXECUTE_KIND, KIND, OWNER,
        QUERY_CAPABILITY, descriptor, manifest,
    };
    use flektor_plugin_sdk::{DescriptorDigest, EffectClass, EffectVariant, OperatorDescriptor};
    use std::slice::from_ref as SliceFromRef;

    fn effect_for(descriptor: &OperatorDescriptor, config: &serde_json::Value) -> EffectVariant {
        let config = config.as_object().expect("effect config").clone();
        descriptor
            .effect
            .as_ref()
            .and_then(|effect| {
                effect.resolve(
                    &descriptor.effect_variants,
                    &descriptor.config_schema,
                    &config,
                )
            })
            .expect("resolved effect")
    }

    #[test]
    fn definition_preserves_sql_identity() {
        assert_eq!(KIND, "FLEKTOR.SQL:QUERY");
        assert_eq!(OWNER, "flektor-sql");
        assert_eq!(descriptor(KIND, QUERY_CAPABILITY).kind, KIND);
    }

    #[test]
    fn manifest_grants_each_sql_operation() {
        // Arrange
        let package = manifest();

        // Act
        let permissions = package.permissions;

        // Assert
        assert!(permissions.contains("database.query"));
        assert!(permissions.contains("database.execute"));
        assert!(permissions.contains("database.batch"));
    }

    #[test]
    fn effect_metadata_is_digest_bound_and_uses_descriptor_schema_v3() {
        // Arrange
        let current = descriptor(KIND, QUERY_CAPABILITY);
        let mut without_effect_metadata = current.clone();
        without_effect_metadata.effect = None;
        without_effect_metadata.effect_variants.clear();

        // Act
        let current_digest =
            DescriptorDigest::from_descriptors(SliceFromRef(&current)).expect("current digest");
        let previous_digest = DescriptorDigest::from_descriptors(&[without_effect_metadata])
            .expect("previous digest");

        // Assert
        assert_eq!(current.schema_version, 3);
        assert_ne!(current_digest, previous_digest);
    }

    #[test]
    fn sql_effect_class_depends_on_operation_and_idempotency_mode() {
        // Arrange
        let query = descriptor(KIND, QUERY_CAPABILITY);
        let execute = descriptor(EXECUTE_KIND, EXECUTE_CAPABILITY);
        let batch = descriptor(BATCH_KIND, BATCH_CAPABILITY);

        // Act
        let query_effect = effect_for(&query, &serde_json::json!({}));
        let unsafe_effect = effect_for(&execute, &serde_json::json!({"idempotencyMode":"unsafe"}));
        let ledger_effect = effect_for(&execute, &serde_json::json!({"idempotencyMode":"ledger"}));
        let batch_effect = effect_for(&batch, &serde_json::json!({"idempotencyMode":"ledger"}));

        // Assert
        assert_eq!(query_effect.class, EffectClass::Idempotent);
        assert_eq!(unsafe_effect.class, EffectClass::AtLeastOnce);
        assert_eq!(ledger_effect.class, EffectClass::IdempotentByKey);
        assert_eq!(batch_effect.class, EffectClass::IdempotentByKey);
    }
}

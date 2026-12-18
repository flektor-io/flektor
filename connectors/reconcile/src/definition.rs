use flektor_plugin_sdk::{
    ConnectorError, ConnectorPackageManifest, EffectClass, EffectDeclaration,
    IdempotencyDeclaration, IdempotencySupport, OperatorDescriptor,
};
use serde_json::{Map, Value, json};

use crate::reconcile::contract::ReconcileConfig;

pub const KIND: &str = "FLEKTOR.RECONCILE:COMPARE";
pub const OWNER: &str = "flektor-reconcile";
pub const CAPABILITY: &str = "flektor.reconcile.compare.v1";

pub struct ReconcileConnector;

pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 2,
        label: "Reconcile data".into(),
        description: "Compares bounded ordered datasets by deterministic keys.".into(),
        category: "optional".into(),
        icon: String::new(),
        config_schema: json!({
            "type": "object",
            "required": ["left", "right", "keys"],
            "properties": {
                "left": {},
                "right": {},
                "keys": {"type": "array"},
                "rules": {"type": "array"},
                "options": {
                    "type": "object",
                    "properties": {
                        "duplicate_keys": {"type": "string", "enum": ["error", "first", "last"]},
                        "max_diff_rows": {"type": "integer", "minimum": 1, "maximum": 1000000, "default": 10000},
                        "emit_diff_artifact": {"type": "boolean", "default": true},
                        "max_rows": {"type": "integer", "minimum": 1, "maximum": 5000000, "default": 500000},
                        "max_input_bytes": {"type": "integer", "minimum": 1},
                        "max_diff_bytes": {"type": "integer", "minimum": 1024, "maximum": 268435456, "default": 67108864}
                    }
                }
            }
        })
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
        required_ports: vec![],
        required_assets: vec![],
        idempotency: IdempotencyDeclaration {
            support: IdempotencySupport::HostLedgered,
            forward_field: Some("effect_key".into()),
            retention_seconds: Some(604_800),
        },
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..Default::default()
    }
}

pub fn validator(input: &Map<String, Value>) -> Result<(), ConnectorError> {
    ReconcileConfig::validate_input(input)
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

pub fn manifest() -> ConnectorPackageManifest {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.reconcile", env!("CARGO_PKG_VERSION"));
    manifest.capabilities.insert("deterministic".into());
    manifest
}

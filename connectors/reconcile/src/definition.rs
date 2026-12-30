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
                "rules": {
                    "type": "array",
                    "description": "Each rule names a column and either equals or tolerance."
                },
                "options": {
                    "type": "object",
                    "properties": {
                        "duplicateKeys": {"type": "string", "enum": ["error", "first", "last"]},
                        "maxDiffRows": {"type": "integer", "minimum": 1, "maximum": 1000000, "default": 10000},
                        "emitDiffArtifact": {"type": "boolean", "default": true},
                        "maxRows": {"type": "integer", "minimum": 1, "maximum": 5000000, "default": 500000},
                        "maxInputBytes": {"type": "integer", "minimum": 1},
                        "maxDiffBytes": {"type": "integer", "minimum": 1024, "maximum": 268435456, "default": 67108864}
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
        error_codes: [
            "ARTIFACT_SIZE_MISMATCH",
            "DUPLICATE_KEY",
            "INVALID_BUDGET",
            "INVALID_KEY",
            "INVALID_RULE",
            "TOO_LARGE",
            "TOO_MANY_ROWS",
        ]
        .map(|code| ["FLEKTOR.RECONCILE.", code].concat())
        .into(),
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

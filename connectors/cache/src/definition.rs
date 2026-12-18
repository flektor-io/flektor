use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorPackageManifest, EffectClass,
    EffectDeclaration, EffectVariant, OperatorDescriptor,
};
use serde_json::{Map, Value, json};

use crate::cache::config::CacheConfig;

pub const KIND: &str = "FLEKTOR.CACHE:OPERATION";
pub const OWNER: &str = "flektor-cache";
pub const CACHE_CAPABILITY: &str = "flektor.cache.operation.v1";

pub struct CacheConnector;

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned cache capability."
)]
pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 4,
        label: "Cache".into(),
        description: "Performs a provider-neutral cache operation through the host capability boundary.".into(),
        category: "optional".into(),
        config_schema: json!({
            "type": "object",
            "anyOf": [
                {"required": ["key"]},
                {"required": ["operation", "inputs", "produce"]},
                {"required": ["operation", "keys"]},
                {"required": ["operation", "namespace"]}
            ],
            "properties": {
                "operation": {"type": "string", "enum": [
                    "get", "set", "delete", "exists", "get_or_set", "increment", "decrement",
                    "get_counter", "set_if_absent", "compare_and_set", "mget", "mset", "mdelete",
                    "ttl", "touch", "invalidate_namespace", "CACHE", "cache", "cache_aside"
                ], "default": "get"},
                "key": {"type": "string"},
                "keys": {"type": "array", "minItems": 1, "items": {
                    "type": "string", "minLength": 1
                }},
                "values": {"type": "array", "maxItems": 256},
                "writeKey": {"type": "string"},
                "onCacheError": {"enum": ["fail", "miss"]},
                "promoteFallback": {"type": "boolean"},
                "provider": {"type": "string"},
                "value": {},
                "codec": {"type": "object"},
                "ttlMs": {"type": "integer", "minimum": 0},
                "delta": {"type": "integer", "minimum": 1_i64, "maximum": 9007199254740991_i64},
                "minValue": {"type": "integer", "minimum": -9007199254740991_i64, "maximum": 9007199254740991_i64},
                "maxValue": {"type": "integer", "minimum": -9007199254740991_i64, "maximum": 9007199254740991_i64},
                "expectedDigest": {"type": "string", "pattern": "^(|sha256:[A-Fa-f0-9]{64})$"},
                "namespace": {"type": "string", "minLength": 1, "maxLength": 128},
                "negativeCacheTtlMs": {"type": "integer", "minimum": 1, "maximum": 2592000000_i64},
                "staleForMs": {"type": "integer", "minimum": 1, "maximum": 2592000000_i64},
                "inputs": {"type": "array", "minItems": 1, "items": {"type": "object"}},
                "produce": {"type": "object"}
            }
        })
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({
            "terminal": false
        })
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: vec![CACHE_CAPABILITY.into(), "cache".into(), "deterministic".into()],
        capability_requirements: vec![
            CapabilityRequirement::standard(CACHE_CAPABILITY).expect("versioned cache capability"),
        ],
        effect: Some(EffectDeclaration::from_config("operation")),
        effect_variants: [
            ("get".into(), effect_variant(EffectClass::Idempotent, None)),
            ("set".into(), effect_variant(EffectClass::Idempotent, None)),
            ("delete".into(), effect_variant(EffectClass::Idempotent, None)),
            ("exists".into(), effect_variant(EffectClass::Idempotent, None)),
            ("get_or_set".into(), effect_variant(EffectClass::AtLeastOnce, None)),
            ("increment".into(), effect_variant_by_key()),
            ("decrement".into(), effect_variant_by_key()),
            ("get_counter".into(), effect_variant(EffectClass::Idempotent, None)),
            ("set_if_absent".into(), effect_variant(EffectClass::Idempotent, None)),
            ("compare_and_set".into(), effect_variant(EffectClass::Idempotent, None)),
            ("mget".into(), effect_variant(EffectClass::Idempotent, None)),
            ("mset".into(), effect_variant(EffectClass::Idempotent, None)),
            ("mdelete".into(), effect_variant(EffectClass::Idempotent, None)),
            ("ttl".into(), effect_variant(EffectClass::Idempotent, None)),
            ("touch".into(), effect_variant(EffectClass::Idempotent, None)),
            ("invalidate_namespace".into(), effect_variant_by_key()),
            ("CACHE".into(), effect_variant(EffectClass::AtLeastOnce, None)),
            ("cache".into(), effect_variant(EffectClass::AtLeastOnce, None)),
            ("cache_aside".into(), effect_variant(EffectClass::AtLeastOnce, None)),
        ]
        .into(),
        ..Default::default()
    }
}

fn effect_variant(class: EffectClass, key_placement: Option<&str>) -> EffectVariant {
    EffectVariant {
        class,
        key_placement: key_placement.map(str::to_owned),
        dedup_window_ms: None,
    }
}

fn effect_variant_by_key() -> EffectVariant {
    EffectVariant {
        class: EffectClass::IdempotentByKey,
        key_placement: Some("effectKey".into()),
        dedup_window_ms: Some(2_592_000_000),
    }
}

pub fn validator(config: &Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<CacheConfig>(Value::Object(config.clone()))
        .map_err(|_error| {
            ConnectorError::InvalidOperator(format!("{KIND} config: {error}", error = "<redacted>"))
        })?
        .validate()
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

pub fn manifest() -> ConnectorPackageManifest {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.cache", env!("CARGO_PKG_VERSION"));
    manifest.permissions.insert("cache.read_write".into());
    manifest
}

impl CacheConnector {
    pub fn schema() -> Map<String, Value> {
        descriptor().config_schema
    }
}

#[cfg(test)]
mod tests {
    use flektor_plugin_sdk::DescriptorDigest;
    use serde_json::{Map, Value, json};
    use std::slice::from_ref as SliceFromRef;

    use super::{OWNER, descriptor, manifest, validator};
    use crate::cache::definition::{CACHE_CAPABILITY, CacheConnector, KIND};
    #[test]
    fn definition_exposes_stable_identity_and_capability() {
        // Act
        let descriptor = descriptor();
        let schema = CacheConnector::schema();

        // Assert
        assert_eq!(schema["type"], "object");
        assert_eq!(KIND, "FLEKTOR.CACHE:OPERATION");
        assert_eq!(CACHE_CAPABILITY, "flektor.cache.operation.v1");
        assert!(!CacheConnector::schema().is_empty());
        assert_eq!(descriptor.schema_version, 4);
        assert!(descriptor.capabilities.contains(&CACHE_CAPABILITY.into()));
        assert_eq!(
            descriptor.config_schema["properties"]["ttlMs"]["minimum"],
            0
        );
    }

    #[test]
    fn effect_metadata_is_digest_bound_to_descriptor_schema_v2() {
        // Arrange
        let current = descriptor();
        let mut without_effect_metadata = current.clone();
        without_effect_metadata.effect = None;
        without_effect_metadata.effect_variants.clear();

        // Act
        let current_digest = DescriptorDigest::from_descriptors(SliceFromRef(&current))
            .expect("current descriptor digest");
        let previous_digest = DescriptorDigest::from_descriptors(&[without_effect_metadata])
            .expect("descriptor digest without retry metadata");

        // Assert
        assert_eq!(current.schema_version, 4);
        assert_ne!(current_digest, previous_digest);
    }

    #[test]
    fn validator_accepts_valid_configurations_and_rejects_invalid_ones() {
        // Arrange
        let valid: Map<String, Value> =
            serde_json::from_value(json!({"key": "orders:1", "operation": "get"}))
                .expect("valid config map");
        let invalid: Map<String, Value> =
            serde_json::from_value(json!({"operation": "unsupported", "key": "orders:1"}))
                .expect("invalid config map");

        // Act
        let valid_result = validator(&valid);
        let invalid_result = validator(&invalid);
        let empty_result = validator(&Map::new());

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
        assert!(empty_result.is_err());
    }

    #[test]
    fn manifest_declares_cache_identity_and_permission() {
        // Act
        let manifest = manifest();

        // Assert
        assert_eq!(manifest.package_id, OWNER);
        assert_eq!(manifest.namespace, "flektor.cache");
        assert!(manifest.permissions.contains("cache.read_write"));
    }
}

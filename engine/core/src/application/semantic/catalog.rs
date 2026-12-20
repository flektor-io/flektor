use std::collections::{BTreeMap, BTreeSet};

use crate::contracts::ports::OperatorRegistry;
use crate::contracts::ports::{EffectClass, EffectDeclaration, EffectVariant};
use crate::domain::workflow::LimitSet;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const OPERATION_CATALOG_VERSION: &str = "1.0.0";
const GENERATED_OPERATION_CATALOG: &str = include_str!("../../../resources/operation-catalog.json");

#[derive(Debug, Error)]
pub(crate) enum OperationCatalogLoadError {
    #[error("operation catalog JSON is invalid")]
    Json(#[from] serde_json::Error),
    #[error("operation catalog version is unsupported")]
    Version,
    #[error("operation catalog digest does not match its contents")]
    Digest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationLimits {
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub state_bytes: usize,
    pub effect_bytes: usize,
}

impl OperationLimits {
    pub fn engine_defaults() -> Self {
        let limits = LimitSet::default();
        Self {
            input_bytes: limits.document_bytes,
            output_bytes: limits.hydrated_output_bytes,
            state_bytes: limits.state_bytes,
            effect_bytes: limits.transport_bytes,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationEntry {
    pub name: String,
    pub input_schema: Value,
    pub output_schema: Value,
    pub capabilities: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<EffectDeclaration>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub effect_variants: BTreeMap<String, EffectVariant>,
    pub limits: OperationLimits,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationCatalog {
    pub version: String,
    pub operations: Vec<OperationEntry>,
    pub digest: String,
}

impl OperationCatalog {
    pub fn new(version: impl Into<String>, operations: Vec<OperationEntry>) -> Self {
        let version = version.into();
        let digest = Self::digest_of(&version, &operations);
        Self {
            version,
            operations,
            digest,
        }
    }

    pub fn find(&self, name: &str) -> Option<&OperationEntry> {
        self.operations
            .iter()
            .find(|operation| operation.name == name)
    }

    pub(crate) fn from_generated() -> Result<Self, OperationCatalogLoadError> {
        let catalog: Self = serde_json::from_str(GENERATED_OPERATION_CATALOG)?;
        if catalog.version != OPERATION_CATALOG_VERSION {
            return Err(OperationCatalogLoadError::Version);
        }
        if catalog.digest != catalog.recompute_digest() {
            return Err(OperationCatalogLoadError::Digest);
        }
        Ok(catalog)
    }

    pub fn recompute_digest(&self) -> String {
        Self::digest_of(&self.version, &self.operations)
    }

    pub fn from_registry(
        registry: &dyn OperatorRegistry,
        manifest_limits: impl Fn(&str) -> Option<OperationLimits>,
    ) -> Self {
        let mut operations = registry
            .list_task_descriptors()
            .into_iter()
            .map(|descriptor| {
                let name = Self::document_operation_name(&descriptor.kind);
                let limits =
                    manifest_limits(&name).unwrap_or_else(OperationLimits::engine_defaults);
                OperationEntry {
                    name,
                    input_schema: Value::Object(descriptor.config_schema),
                    output_schema: Value::Object(descriptor.output_schema),
                    capabilities: descriptor.capabilities.into_iter().collect(),
                    effect: descriptor.effect,
                    effect_variants: descriptor.effect_variants,
                    limits,
                }
            })
            .collect::<Vec<_>>();
        operations.sort_by(|left, right| left.name.cmp(&right.name));
        Self::new(OPERATION_CATALOG_VERSION, operations)
    }

    pub fn to_json(&self) -> Value {
        serde_json::json!({
            "version": self.version,
            "operations": self.operations.iter().map(OperationEntry::to_json).collect::<Vec<_>>(),
            "digest": self.digest,
        })
    }

    pub fn payload_json(&self) -> Value {
        serde_json::json!({
            "version": self.version,
            "operations": self.operations.iter().map(OperationEntry::to_json).collect::<Vec<_>>(),
        })
    }
}

impl OperationEntry {
    pub fn to_json(&self) -> Value {
        serde_json::json!({
            "name": self.name,
            "inputSchema": self.input_schema,
            "outputSchema": self.output_schema,
            "capabilities": self.capabilities,
            "effect": self.effect,
            "effectVariants": self.effect_variants,
            "limits": self.limits,
        })
    }

    pub fn resolved_effect(&self, config: &Value) -> Option<EffectVariant> {
        let config = config.as_object()?;
        let schema = self.input_schema.as_object()?;
        let declaration = self.effect.as_ref()?;
        declaration.resolve(&self.effect_variants, schema, config)
    }

    pub fn effect_class(&self, config: &Value) -> Option<EffectClass> {
        self.resolved_effect(config).map(|effect| effect.class)
    }
}

impl OperationCatalog {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: catalog is serializable."
    )]
    fn digest_of(version: &str, operations: &[OperationEntry]) -> String {
        let payload = serde_json::json!({
            "version": version,
            "operations": operations.iter().map(OperationEntry::to_json).collect::<Vec<_>>(),
        });
        let bytes =
            serde_json::to_vec(&Self::canonical_json(payload)).expect("catalog is serializable");
        let mut digest = Sha256::new();
        digest.update(b"flektor.operation-catalog.v1\0");
        digest.update(bytes);
        format!("sha256:{}", hex::encode(digest.finalize()))
    }

    pub fn document_operation_name(kind: &str) -> String {
        let normalized = kind.trim();
        if normalized.contains(':') {
            normalized.to_ascii_lowercase().replace(':', ".")
        } else {
            format!("core.{}", normalized.to_ascii_lowercase())
        }
    }

    fn canonical_json(value: Value) -> Value {
        match value {
            Value::Array(values) => {
                Value::Array(values.into_iter().map(Self::canonical_json).collect())
            }
            Value::Object(values) => Value::Object(
                values
                    .into_iter()
                    .map(|(key, value)| (key, Self::canonical_json(value)))
                    .collect::<BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
            ),
            value => value,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::contracts::ports::{
        BuiltinRegistry, CatalogEntry, EffectClass, EffectDeclaration, ImplementationState,
        NodeFactory, NodeOperator, OperatorDescriptor,
    };
    use crate::operators::{BuiltinOperators, Mapping};
    use crate::semantic::catalog::{OPERATION_CATALOG_VERSION, OperationCatalog, OperationLimits};
    use serde_json::{Value, json};

    fn descriptor(kind: &str, input_schema: Value, output_schema: Value) -> OperatorDescriptor {
        OperatorDescriptor {
            kind: kind.into(),
            schema_version: 1,
            config_schema: input_schema.as_object().cloned().unwrap_or_default(),
            output_schema: output_schema.as_object().cloned().unwrap_or_default(),
            capabilities: vec!["deterministic".into()],
            effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
            ..Default::default()
        }
    }

    fn registry_with(kinds: &[(&str, Value, Value)]) -> BuiltinRegistry {
        let registry = BuiltinRegistry::new();
        for (kind, input, output) in kinds {
            let factory: NodeFactory =
                Arc::new(move || Box::new(Mapping::new(None)) as Box<dyn NodeOperator>);
            registry
                .register_catalog_with_factory(
                    CatalogEntry::new(
                        descriptor(kind, input.clone(), output.clone()),
                        ImplementationState::Installed,
                    ),
                    Some(factory),
                )
                .expect("register");
        }
        registry
    }

    #[test]
    fn the_same_registry_derives_the_same_digest() {
        // Arrange
        let registry = BuiltinOperators::with_builtins().expect("registry");
        let first = OperationCatalog::from_registry(&registry, |_| None);
        // Act
        let second = OperationCatalog::from_registry(&registry, |_| None);
        // Assert
        assert_eq!(first, second);
        assert!(first.digest.starts_with("sha256:"));
    }

    #[test]
    fn a_schema_change_produces_a_different_digest() {
        // Arrange
        let registry = registry_with(&[(
            "ACME.ORDERS:FETCH",
            json!({"type": "object", "properties": {"date": {"type": "string"}}}),
            json!({"type": "object"}),
        )]);
        let base = OperationCatalog::from_registry(&registry, |_| None);
        let changed = registry_with(&[(
            "ACME.ORDERS:FETCH",
            json!({"type": "object", "properties": {"date": {"type": "integer"}}}),
            json!({"type": "object"}),
        )]);
        // Act
        let changed = OperationCatalog::from_registry(&changed, |_| None);
        // Assert
        assert_ne!(base.digest, changed.digest);
    }

    #[test]
    fn limits_follow_engine_defaults_without_a_manifest() {
        // Arrange
        let registry = registry_with(&[(
            "ACME.ORDERS:FETCH",
            json!({"type": "object"}),
            json!({"type": "object"}),
        )]);
        let catalog = OperationCatalog::from_registry(&registry, |_| None);
        // Act
        let entry = catalog.find("acme.orders.fetch").expect("entry");
        // Assert
        assert_eq!(entry.limits, OperationLimits::engine_defaults());
    }

    #[test]
    fn a_manifest_overrides_the_limits_of_its_operation() {
        // Arrange
        let registry = registry_with(&[(
            "ACME.ORDERS:FETCH",
            json!({"type": "object"}),
            json!({"type": "object"}),
        )]);
        let manifest_limits = |name: &str| {
            (name == "acme.orders.fetch").then_some(OperationLimits {
                input_bytes: 1024,
                output_bytes: 2048,
                state_bytes: 512,
                effect_bytes: 4096,
            })
        };
        let catalog = OperationCatalog::from_registry(&registry, manifest_limits);
        // Act
        let entry = catalog.find("acme.orders.fetch").expect("entry");
        // Assert
        assert_eq!(entry.limits.input_bytes, 1024);
        assert_ne!(entry.limits, OperationLimits::engine_defaults());
    }

    #[test]
    fn builtins_are_derived_with_document_names_and_sorted() {
        // Arrange
        let registry = BuiltinOperators::with_builtins().expect("registry");
        let catalog = OperationCatalog::from_registry(&registry, |_| None);
        // Act
        let names = catalog
            .operations
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>();
        // Assert
        assert!(names.contains(&"core.mapping"));
        assert!(names.contains(&"core.assert"));
        assert!(names.contains(&"core.for_each"));
        let mut sorted = names.clone();
        sorted.sort_unstable();
        assert_eq!(names, sorted);
        let mapping = catalog.find("core.mapping").expect("mapping");
        assert_eq!(
            mapping.input_schema,
            json!({"type": "object", "additionalProperties": true})
        );
    }

    #[test]
    fn the_rust_catalog_loads_the_shared_versioned_operation_catalog() {
        let catalog = OperationCatalog::from_generated().expect("generated catalog");

        assert_eq!(catalog.version, OPERATION_CATALOG_VERSION);
        assert_eq!(catalog.operations.len(), 47);
        assert_eq!(catalog.digest, catalog.recompute_digest());
        assert!(catalog.find("core.assert").is_some());
        assert!(catalog.find("FLEKTOR.SQL:QUERY").is_some());
    }

    #[test]
    fn the_wire_form_is_canonical_and_reproducible() {
        // Arrange
        let registry = registry_with(&[(
            "ACME.ORDERS:FETCH",
            json!({"z": 1, "a": {"y": 2, "x": 3}}),
            json!({}),
        )]);
        let first = OperationCatalog::from_registry(&registry, |_| None);
        // Act
        let second = OperationCatalog::from_registry(&registry, |_| None);
        // Assert
        assert_eq!(first.to_json(), second.to_json());
        assert_eq!(
            serde_json::to_string(&first.to_json()).expect("json"),
            serde_json::to_string(&second.to_json()).expect("json")
        );
    }
}

use crate::contracts::ports::{
    CatalogEntry, ImplementationState, OperatorDescriptor, OperatorRegistry,
};
use crate::domain::utils::JsonMap;
use crate::operators::dsl_schema::DslSchemaBuilder;
use crate::operators::registry as op_registry;
use std::sync::Arc;

pub struct OperatorCatalog<'a> {
    registry: &'a dyn OperatorRegistry,
}

impl<'a> OperatorCatalog<'a> {
    pub fn new(registry: &'a dyn OperatorRegistry) -> Self {
        Self { registry }
    }

    pub fn descriptors(&self) -> Vec<OperatorDescriptor> {
        let mut descriptors = self.registry.list_task_descriptors();
        descriptors.sort_by(|left, right| left.kind.cmp(&right.kind));
        descriptors
    }

    pub fn entries(&self) -> Vec<CatalogEntry> {
        let mut entries = self.registry.list_catalog_entries();
        entries.sort_by(|left, right| left.descriptor.kind.cmp(&right.descriptor.kind));
        entries
    }

    pub fn implementation_for(&self, kind: &str) -> Option<ImplementationState> {
        self.registry
            .catalog_entry(kind)
            .map(|entry| entry.implementation)
    }

    pub fn resolve(&self, kind: &str, schema_version: i32) -> Option<Arc<OperatorDescriptor>> {
        op_registry::resolve_operator(self.registry, kind, schema_version)
    }

    pub fn graph_rules(&self, kind: &str) -> Option<Arc<OperatorDescriptor>> {
        op_registry::descriptor_with_graph_rules(self.registry, kind)
    }

    pub fn dsl_schema(&self) -> JsonMap {
        DslSchemaBuilder::build_dsl_schema(self.registry)
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{
        BuiltinRegistry, EffectClass, EffectDeclaration, NodeFactory, OperatorDescriptor,
        OperatorRegistration, Registry,
    };
    use crate::domain::error::CoreError;
    use crate::domain::workflow::WorkflowDocument;
    use crate::operators::catalog::{CatalogEntry, ImplementationState, OperatorCatalog};
    use crate::operators::{BuiltinOperators, Mapping};
    use crate::validate::DefinitionValidator;

    use std::sync::Arc;

    fn registry() -> BuiltinRegistry {
        BuiltinOperators::with_builtins().expect("registry")
    }

    fn metadata_descriptor(kind: &str) -> OperatorDescriptor {
        OperatorDescriptor {
            kind: kind.into(),
            schema_version: 1,
            config_schema: serde_json::json!({"type": "object"})
                .as_object()
                .cloned()
                .unwrap_or_default(),
            output_schema: serde_json::json!({"type": "object"})
                .as_object()
                .cloned()
                .unwrap_or_default(),
            effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
            ..Default::default()
        }
    }

    #[test]
    fn operators_are_listed_sorted_by_kind() {
        // Arrange
        let registry = registry();
        let kinds = OperatorCatalog::new(&registry)
            .descriptors()
            .into_iter()
            .map(|descriptor| descriptor.kind)
            .collect::<Vec<_>>();
        let mut sorted = kinds.clone();
        // Act
        sorted.sort();
        // Assert
        assert_eq!(kinds, sorted);
    }

    #[test]
    fn catalog_entries_are_listed_sorted_by_kind() {
        // Arrange
        let registry = registry();
        let kinds = OperatorCatalog::new(&registry)
            .entries()
            .into_iter()
            .map(|entry| entry.descriptor.kind)
            .collect::<Vec<_>>();
        let mut sorted = kinds.clone();
        // Act
        sorted.sort();
        // Assert
        assert_eq!(kinds, sorted);
        assert_eq!(
            kinds,
            OperatorCatalog::new(&registry)
                .descriptors()
                .into_iter()
                .map(|descriptor| descriptor.kind)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn typed_catalog_accepts_an_empty_mapping_input() {
        // Arrange
        let registry = registry();
        // Act
        let document: WorkflowDocument = serde_json::from_value(serde_json::json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "catalog"
            },
            "nodes": [
                {
                    "id": "a",
                    "operation": "mapping",
                    "input": {}
                }
            ]
        }))
        .expect("document");
        // Assert
        assert!(
            DefinitionValidator::new(&registry)
                .catalog_report(&document)
                .issues
                .is_empty()
        );
    }

    #[test]
    fn external_catalog_entries_are_metadata_only_until_replaced() {
        // Arrange
        let registry = registry();
        registry
            .register_catalog(CatalogEntry::new(
                metadata_descriptor("VENDOR.DATA:QUERY"),
                ImplementationState::Available,
            ))
            .expect("metadata-only package entry");
        // Act
        let catalog = OperatorCatalog::new(&registry);
        // Assert
        assert_eq!(
            catalog.implementation_for("VENDOR.DATA:QUERY"),
            Some(ImplementationState::Available)
        );
        assert!(registry.contains_kind("VENDOR.DATA:QUERY"));
        assert!(registry.lookup("VENDOR.DATA:QUERY").is_none());
        assert_eq!(
            catalog.implementation_for("MAPPING"),
            Some(ImplementationState::ControlPrimitive)
        );
        assert!(registry.lookup("MAPPING").is_some());
    }

    #[test]
    fn connector_replacement_preserves_the_catalog_descriptor() {
        // Arrange
        let registry = registry();
        registry
            .register_catalog(CatalogEntry::new(
                metadata_descriptor("VENDOR.DATA:QUERY"),
                ImplementationState::Available,
            ))
            .expect("metadata-only package entry");
        let before = registry
            .descriptor_for("VENDOR.DATA:QUERY")
            .expect("database descriptor");
        let mut replacement = metadata_descriptor("VENDOR.DATA:QUERY");
        replacement.label = "host-specific label that must not replace catalog metadata".into();
        let factory: NodeFactory = Arc::new(|| Box::new(Mapping::new(None)));
        registry
            .replace_task(OperatorRegistration {
                descriptor: replacement,
                factory,
            })
            .expect("replacement");
        // Act
        let after = registry
            .descriptor_for("VENDOR.DATA:QUERY")
            .expect("database descriptor");
        // Assert
        assert_eq!(*before, *after);
        assert!(registry.lookup("VENDOR.DATA:QUERY").is_some());
    }

    #[test]
    fn catalog_resolves_versions_graph_rules_and_dsl_schema() {
        // Arrange
        let registry = registry();
        let catalog = OperatorCatalog::new(&registry);

        let resolved = catalog.resolve("MAPPING", 2);
        let wrong_version = catalog.resolve("MAPPING", 99);
        let graph_rules = catalog.graph_rules("MAPPING");
        // Act
        let schema = catalog.dsl_schema();

        // Assert
        assert!(resolved.is_some());
        assert!(wrong_version.is_none());
        assert!(graph_rules.is_some());
        assert!(schema.get("properties").is_some());
    }

    #[test]
    fn core_operators_cannot_be_overwritten_via_connector_replacement() {
        // Arrange
        let registry = registry();
        let factory: NodeFactory = Arc::new(|| Box::new(Mapping::new(None)));
        // Act
        let mut replacement = metadata_descriptor("MAPPING");
        replacement.schema_version = 2;
        let error = match registry.replace_task(OperatorRegistration {
            descriptor: replacement,
            factory,
        }) {
            Ok(()) => panic!("core replacement must be rejected"),
            Err(error) => error,
        };
        // Assert
        let CoreError::Message { message } = &error else {
            panic!("core replacement is a registry message error");
        };
        assert!(message.contains("cannot replace core operator"));
        assert_eq!(error.to_string(), "<redacted>");
    }
}

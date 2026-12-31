use crate::contracts::ports::{
    BuiltinRegistry, CatalogEntry, ImplementationState, OperatorDescriptor, OperatorRegistration,
    OperatorRegistry, RuntimePortSet,
};
use crate::domain::error::CoreError;
use crate::domain::workflow::WorkflowDocument;
use crate::operators::descriptors::DescriptorBuilder;
use std::collections::BTreeSet;
use std::sync::Arc;

pub struct BuiltinOperators;

impl BuiltinOperators {
    pub fn definitions() -> Vec<OperatorRegistration> {
        DescriptorBuilder::builtin_definitions()
    }

    pub fn descriptors() -> Vec<OperatorDescriptor> {
        DescriptorBuilder::descriptors()
    }

    pub fn builtin_kinds() -> BTreeSet<String> {
        DescriptorBuilder::builtin_kinds()
    }

    pub fn install_into(registry: &dyn OperatorRegistry) -> Result<(), CoreError> {
        let definitions = DescriptorBuilder::builtin_definitions();
        for descriptor in DescriptorBuilder::descriptors() {
            let implementation = if OperatorDescriptor::is_control_primitive(&descriptor.kind) {
                ImplementationState::ControlPrimitive
            } else {
                ImplementationState::Installed
            };
            let factory = definitions
                .iter()
                .find(|definition| definition.descriptor.kind == descriptor.kind)
                .map(|definition| definition.factory.clone());
            let entry = CatalogEntry::new(descriptor, implementation);
            if let Some(factory) = factory {
                registry.register_catalog_with_factory(entry, factory)?;
            } else {
                registry.register_catalog(entry)?;
            }
        }
        Ok(())
    }

    pub fn required_runtime_ports_for(document: &WorkflowDocument) -> Vec<String> {
        let descriptors = DescriptorBuilder::builtin_descriptors();
        RuntimePortSet::required_runtime_ports(document, &descriptors)
    }

    pub fn required_runtime_port_set_for(
        document: &WorkflowDocument,
    ) -> Result<RuntimePortSet, CoreError> {
        let descriptors = DescriptorBuilder::builtin_descriptors();
        RuntimePortSet::required_runtime_port_set(document, &descriptors)
    }

    pub fn with_builtins() -> Result<BuiltinRegistry, CoreError> {
        let registry = BuiltinRegistry::new();
        Self::install_into(&registry)?;
        Ok(registry)
    }
    pub fn install_kinds(
        registry: &dyn OperatorRegistry,
        kinds: &[String],
    ) -> Result<(), CoreError> {
        let mut wanted = kinds
            .iter()
            .map(|kind| OperatorDescriptor::normalize_kind(kind).into_owned())
            .collect::<BTreeSet<_>>();
        wanted.retain(|kind| !kind.is_empty());
        for descriptor in DescriptorBuilder::builtin_descriptors() {
            let kind = OperatorDescriptor::normalize_kind(&descriptor.kind).into_owned();
            if !wanted.contains(&kind) {
                continue;
            }
            let implementation = if OperatorDescriptor::is_control_primitive(&kind) {
                ImplementationState::ControlPrimitive
            } else {
                ImplementationState::Installed
            };
            let entry = CatalogEntry::new(descriptor, implementation);
            if let Some(definition) = DescriptorBuilder::builtin_definition_for_kind(&kind) {
                registry.register_catalog_with_factory(entry, definition.factory)?;
            } else {
                registry.register_catalog(entry)?;
            }
        }
        Ok(())
    }
}

pub(crate) fn resolve_operator(
    registry: &dyn OperatorRegistry,
    kind: &str,
    schema_version: i32,
) -> Option<Arc<OperatorDescriptor>> {
    let descriptor = registry.descriptor_for(kind)?;
    if schema_version > 0 && descriptor.schema_version != schema_version {
        None
    } else {
        Some(descriptor)
    }
}

pub(crate) fn descriptor_with_graph_rules(
    registry: &dyn OperatorRegistry,
    kind: &str,
) -> Option<Arc<OperatorDescriptor>> {
    OperatorDescriptor::descriptor_with_graph_rules(registry, kind)
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{BuiltinRegistry, RuntimePort};
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::utils::Version;
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::operators::OperatorCatalog;
    use crate::operators::registry::{
        BuiltinOperators, descriptor_with_graph_rules, resolve_operator,
    };
    use std::collections::BTreeSet;

    #[test]
    fn builtin_registry_starts_empty_and_with_builtins_populates_it() {
        // Arrange
        let empty = BuiltinRegistry::new();
        let populated = BuiltinOperators::with_builtins().expect("builtins");

        // Act
        let empty_descriptors = OperatorCatalog::new(&empty).descriptors();
        let populated_descriptors = OperatorCatalog::new(&populated).descriptors();

        // Assert
        assert!(empty_descriptors.is_empty());
        assert!(!populated_descriptors.is_empty());
        assert!(
            populated_descriptors
                .iter()
                .any(|descriptor| descriptor.kind == "MAPPING")
        );
        assert!(
            !populated_descriptors
                .iter()
                .any(|descriptor| descriptor.category == "optional")
        );
    }

    #[test]
    fn builtin_catalog_contains_all_core_primitives() {
        let expected = BTreeSet::from([
            "MAPPING",
            "SET",
            "STATE",
            "END",
            "DELAY",
            "WAIT_EVENT",
            "WORKFLOW_CALL",
            "ENTITY_CALL",
            "LOG",
            "LOCK",
            "SIGNAL",
            "PROMISE",
            "FOR_EACH",
            "WHILE",
            "TRY",
            "CONTINUE_AS_NEW",
            "HUMAN_TASK",
            "ASSERT",
            "MATCH",
            "BATCH",
            "PATCH",
            "WAIT_CALLBACK",
            "PUBLISH_EVENT",
        ])
        .into_iter()
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
        let actual = BuiltinOperators::descriptors()
            .into_iter()
            .map(|descriptor| descriptor.kind)
            .collect::<BTreeSet<_>>();
        assert_eq!(actual, expected);
    }

    #[test]
    fn required_runtime_ports_for_matches_the_documented_example() {
        // Arrange
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "example".into(),
                ..Workflow::default()
            },
            vec![
                NodeDefinition {
                    id: "pause".into(),
                    operation: Operation::Delay,
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "wait".into(),
                    operation: Operation::WaitEvent,
                    ..NodeDefinition::default()
                },
            ],
        );
        // Act
        let ports = BuiltinOperators::required_runtime_ports_for(&document);
        let set = BuiltinOperators::required_runtime_port_set_for(&document).expect("set");
        // Assert
        assert_eq!(ports, vec!["scheduler", "events"]);
        assert!(set.contains(&RuntimePort::Scheduler));
        assert!(set.contains(&RuntimePort::Events));
    }

    #[test]
    fn builtin_installation_filters_requested_kinds_and_resolves_versions() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let requested = vec!["mapping".into(), "does-not-exist".into(), " ".into()];

        BuiltinOperators::install_kinds(&registry, &requested).expect("install kinds");
        let found = resolve_operator(&registry, "MAPPING", 2);
        let wrong_version = resolve_operator(&registry, "MAPPING", 1);
        let absent = resolve_operator(&registry, "missing", 1);
        // Act
        let graph_rules = descriptor_with_graph_rules(&registry, "MAPPING");

        // Assert
        assert!(found.is_some());
        assert!(wrong_version.is_none());
        assert!(absent.is_none());
        assert!(graph_rules.is_some());
    }
}

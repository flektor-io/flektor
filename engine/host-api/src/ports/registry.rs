//! Operator manifests, catalog descriptors, and registry interfaces.

use crate::domain::error::CoreError;
use crate::domain::state::PackagePin;
use crate::domain::utils::ENGINE_VERSION;
use crate::domain::utils::JsonMap;
pub use flektor_plugin_sdk::{EffectClass, EffectDeclaration, EffectVariant};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::BTreeSet;
use std::slice::from_ref as SliceFromRef;
use std::sync::Arc;

use crate::configuration;
pub use crate::domain::context::{ARTIFACT_PROFILE_ID, RuntimeCapability, RuntimeCapabilitySet};
use crate::json_schema::internal::compatibility_digest;
use crate::ports::NodeFactory;
use crate::ports::RuntimePortSet;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Serializable manifest that identifies and constrains an installed operator package.
pub struct OperatorManifest {
    /// Operator kind declared by this manifest.
    pub kind: String,
    /// Operator name within its package.
    pub name: String,
    /// Operator implementation version.
    pub version: String,
    /// Stable package identifier.
    pub package_id: String,
    /// Version of the package containing the operator.
    pub package_version: String,
    /// Optional digest of the canonical manifest content.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_digest: Option<String>,
    /// JSON Schema for operator input.
    pub input_schema: Value,
    /// JSON Schema for operator output.
    pub output_schema: Value,
    /// Runtime capabilities required by the operator.
    #[serde(default)]
    pub required_capabilities: Vec<String>,
    /// Runtime ports required by the operator.
    #[serde(default)]
    pub required_ports: Vec<String>,
    /// Backend identifiers supported by the operator.
    #[serde(default)]
    pub compatible_backends: Vec<String>,
    /// Execution modes supported by the operator.
    #[serde(default)]
    pub execution_modes: Vec<String>,
    /// Permissions requested by the operator.
    #[serde(default)]
    pub permissions: Vec<String>,
    /// Resource limits declared by the operator package.
    #[serde(default)]
    pub resource_limits: Value,
    /// Optional trust metadata for the package.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<Value>,
    /// Optional digest of the packaged artifact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_digest: Option<String>,
    /// Schema version used by this manifest.
    pub schema_version: String,
}

impl OperatorManifest {
    /// Computes the SHA-256 digest of the canonical manifest without its digest field.
    pub fn computed_digest(&self) -> Result<String, CoreError> {
        let mut value = serde_json::to_value(self).map_err(|_error| CoreError::Message {
            message: format!("serialize operator manifest: {error}", error = "<redacted>"),
        })?;
        if let Value::Object(object) = &mut value {
            object.remove("manifestDigest");
        }
        let canonical = configuration::canonical_json(&value);
        let mut hasher = Sha256::new();
        hasher.update(canonical.as_bytes());
        Ok(format!("sha256:{}", hex::encode(hasher.finalize())))
    }

    /// Validates required identity fields, runtime ports, and any supplied digest.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.kind.trim().is_empty()
            || self.name.trim().is_empty()
            || self.version.trim().is_empty()
            || self.package_id.trim().is_empty()
            || self.package_version.trim().is_empty()
            || self.schema_version.trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "operator manifest identity fields are required".into(),
            });
        }
        for port in &self.required_ports {
            RuntimePortSet::parse(SliceFromRef(port))?;
        }
        if let Some(digest) = &self.manifest_digest
            && digest != &self.computed_digest()?
        {
            return Err(CoreError::InvalidCommand {
                reason: "operator manifest digest does not match canonical content".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Describes an operator's authoring metadata, schemas, requirements, and effects.
pub struct OperatorDescriptor {
    /// Canonical operator kind.
    pub kind: String,
    /// Version of the operator configuration schema.
    pub schema_version: i32,
    /// Human-readable operator label.
    pub label: String,
    /// Human-readable explanation of the operator.
    pub description: String,
    /// Category used to group the operator in authoring tools.
    pub category: String,
    /// Icon identifier used by authoring tools.
    pub icon: String,
    /// JSON Schema for operator configuration.
    pub config_schema: JsonMap,
    /// JSON Schema for operator output values.
    #[serde(default)]
    pub output_schema: JsonMap,
    /// Rules that constrain how the operator may be connected in a graph.
    pub graph_rules: JsonMap,
    /// Runtime capabilities required by the operator.
    pub capabilities: Vec<String>,
    /// Runtime ports required by the operator.
    #[serde(default)]
    pub required_ports: Vec<String>,
    /// Named assets required by the operator package.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_assets: Vec<String>,
    /// Effect contract shared by this operator's execution variants.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<EffectDeclaration>,
    /// Effect declarations selected by runtime configuration.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub effect_variants: CollectionsBTreeMap<String, EffectVariant>,
}

impl OperatorDescriptor {
    /// Computes the digest of the fields that can change operator execution.
    #[doc(hidden)]
    pub fn execution_identity_digest(&self) -> Result<String, CoreError> {
        let config_schema_digest =
            compatibility_digest(&self.config_schema).map_err(|_| CoreError::Message {
                message: "operator config schema digest failed".into(),
            })?;
        let output_schema_digest =
            compatibility_digest(&self.output_schema).map_err(|_| CoreError::Message {
                message: "operator output schema digest failed".into(),
            })?;
        let identity = serde_json::json!({
            "identityVersion": "flektor.operator.execution.v1",
            "kind": self.kind.as_str(),
            "schemaVersion": self.schema_version,
            "requiredPorts": self.required_ports.iter().map(String::as_str).collect::<BTreeSet<_>>(),
            "requiredAssets": self.required_assets.iter().map(String::as_str).collect::<BTreeSet<_>>(),
            "capabilities": self.capabilities.iter().map(String::as_str).collect::<BTreeSet<_>>(),
            "configSchemaDigest": config_schema_digest,
            "outputSchemaDigest": output_schema_digest,
            "effect": self.effect,
            "effectVariants": self.effect_variants,
        });
        let canonical = configuration::canonical_json(&identity);
        Ok(format!(
            "sha256:flektor-operator-identity-v1:{}",
            hex::encode(Sha256::digest(canonical.as_bytes()))
        ))
    }

    /// Parses the descriptor's capability names into their typed representation.
    pub fn typed_capabilities(&self) -> Result<RuntimeCapabilitySet, CoreError> {
        RuntimeCapabilitySet::parse(&self.capabilities)
    }

    /// Parses the descriptor's required port names into their typed representation.
    pub fn typed_required_ports(&self) -> Result<RuntimePortSet, CoreError> {
        RuntimePortSet::parse(&self.required_ports)
    }

    /// Resolves the effect variant selected by a configuration value.
    pub fn resolved_effect(&self, config: &JsonMap) -> Option<EffectVariant> {
        self.effect
            .as_ref()?
            .resolve(&self.effect_variants, &self.config_schema, config)
    }
}

#[derive(Clone)]
/// Binds an operator descriptor to the factory that constructs its implementation.
pub struct OperatorRegistration {
    /// Metadata and contracts for the operator.
    pub descriptor: OperatorDescriptor,
    /// Factory used to create the operator implementation.
    pub factory: NodeFactory,
}

#[derive(Clone)]
/// Groups operator registrations and their package ownership information.
pub struct ConnectorPackageRegistration {
    /// Stable owner identifier used for package-scoped replacement and removal.
    pub owner: String,
    /// Executable operators provided by this package.
    pub operators: Vec<OperatorRegistration>,
    /// Optional verified package pin associated with the registration.
    pub package_pin: Option<PackagePin>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Describes whether an operator is built in, installed, or a control primitive.
pub enum ImplementationState {
    /// An implementation is available in the current registry.
    #[default]
    Available,
    /// An implementation is supplied by an installed package.
    Installed,
    /// The kind is provided by the engine's workflow control model.
    ControlPrimitive,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
/// Catalog metadata pairing an operator descriptor with its implementation state.
pub struct CatalogEntry {
    /// Operator authoring and execution metadata.
    pub descriptor: OperatorDescriptor,
    /// Availability classification for the operator implementation.
    pub implementation: ImplementationState,
}

impl CatalogEntry {
    /// Creates a catalog entry from a descriptor and implementation state.
    pub fn new(descriptor: OperatorDescriptor, implementation: ImplementationState) -> Self {
        Self {
            descriptor,
            implementation,
        }
    }
}

pub trait Registry: Send + Sync {
    /// Registers an executable factory under an operator kind.
    fn register(&self, kind: &str, factory: NodeFactory) -> Result<(), CoreError>;
    /// Returns the factory registered for an operator kind, if present.
    fn lookup(&self, kind: &str) -> Option<NodeFactory>;

    /// Returns typed runtime-port requirements for an operator kind.
    fn required_port_set(&self, kind: &str) -> Result<RuntimePortSet, CoreError> {
        RuntimePortSet::parse(&self.required_ports(kind))
    }

    /// Returns the runtime-port names required by an operator kind.
    fn required_ports(&self, _kind: &str) -> Vec<String> {
        Vec::new()
    }

    /// Returns whether an executable factory is registered for the operator kind.
    fn contains_kind(&self, kind: &str) -> bool {
        self.lookup(kind).is_some()
    }

    /// Atomically registers catalog entries under a stable owner identifier.
    fn register_catalog_batch_owned(
        &self,
        _owner: String,
        _entries: Vec<CatalogEntry>,
    ) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "registry does not support owned catalog batches".into(),
        })
    }

    /// Returns this registry's operator metadata and package operations.
    fn as_operator_registry(&self) -> &dyn OperatorRegistry;
}

/// Registry operations for executable operators and metadata-only catalog entries.
pub trait OperatorRegistry: Send + Sync {
    /// Registers one executable operator.
    fn register_task(&self, registration: OperatorRegistration) -> Result<(), CoreError>;

    /// Registers all executable operators from one package under a common owner.
    fn register_package(
        &self,
        registration: ConnectorPackageRegistration,
    ) -> Result<(), CoreError> {
        if registration.owner.trim().is_empty() {
            return Err(CoreError::Message {
                message: "operator package owner is required".into(),
            });
        }
        self.register_batch_owned(registration.owner, registration.operators)
    }

    /// Registers a package and its catalog entries as one atomic operation.
    fn register_package_with_catalog(
        &self,
        registration: ConnectorPackageRegistration,
        catalog: Vec<CatalogEntry>,
    ) -> Result<(), CoreError> {
        if !catalog.is_empty() {
            return Err(CoreError::Message {
                message: "registry does not support atomic package catalog installation".into(),
            });
        }
        self.register_package(registration)
    }

    /// Atomically registers executable operators under a stable owner identifier.
    fn register_batch_owned(
        &self,
        _owner: String,
        _registrations: Vec<OperatorRegistration>,
    ) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "registry does not support owned operator batches".into(),
        })
    }

    /// Atomically registers a group of executable operators.
    fn register_batch(&self, _registrations: Vec<OperatorRegistration>) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "registry does not support atomic batch registration".into(),
        })
    }

    /// Registers metadata for an operator without requiring an implementation.
    fn register_catalog(&self, entry: CatalogEntry) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: format!(
                "registry does not support metadata-only catalog entry {}",
                entry.descriptor.kind
            ),
        })
    }

    /// Atomically registers metadata-only entries under a stable owner identifier.
    fn register_catalog_batch_owned(
        &self,
        _owner: String,
        _entries: Vec<CatalogEntry>,
    ) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "registry does not support owned catalog batches".into(),
        })
    }

    /// Registers catalog metadata together with an executable implementation.
    fn register_catalog_with_factory(
        &self,
        entry: CatalogEntry,
        _factory: NodeFactory,
    ) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: format!(
                "registry does not support executable catalog entry {}",
                entry.descriptor.kind
            ),
        })
    }

    /// Replaces the executable registration for an operator kind.
    fn replace_task(&self, registration: OperatorRegistration) -> Result<(), CoreError> {
        self.register_task(registration)
    }

    /// Returns whether an executable registration exists for an operator kind.
    fn contains_kind(&self, kind: &str) -> bool;

    /// Returns the descriptor registered for an operator kind.
    fn descriptor_for(&self, kind: &str) -> Option<Arc<OperatorDescriptor>>;

    /// Returns typed runtime-port requirements, or an empty set when absent.
    fn required_port_set(&self, kind: &str) -> Result<RuntimePortSet, CoreError> {
        self.descriptor_for(kind).map_or_else(
            || Ok(RuntimePortSet::default()),
            |descriptor| descriptor.typed_required_ports(),
        )
    }

    /// Returns all registered task descriptors.
    fn list_task_descriptors(&self) -> Vec<OperatorDescriptor>;

    /// Returns the verified package pin associated with an operator kind.
    fn package_pin_for(&self, _kind: &str) -> Option<PackagePin> {
        None
    }

    /// Returns catalog metadata for an operator kind, if it is registered.
    fn catalog_entry(&self, kind: &str) -> Option<CatalogEntry> {
        let descriptor = self.descriptor_for(kind)?;
        Some(CatalogEntry::new(
            (*descriptor).clone(),
            ImplementationState::default(),
        ))
    }

    /// Returns catalog metadata for every registered task.
    fn list_catalog_entries(&self) -> Vec<CatalogEntry> {
        self.list_task_descriptors()
            .into_iter()
            .map(|descriptor| CatalogEntry::new(descriptor, ImplementationState::default()))
            .collect()
    }

    /// Returns a stable fingerprint for the current operator catalog.
    fn catalog_fingerprint(&self) -> String {
        ENGINE_VERSION.to_string()
    }
}

mod in_memory;
pub use in_memory::{BuiltinRegistry, InMemoryOperatorRegistry};

impl OperatorDescriptor {
    /// Returns whether a kind names an engine-provided control primitive.
    pub fn is_control_primitive(kind: &str) -> bool {
        matches!(
            OperatorDescriptor::normalize_kind(kind).as_ref(),
            "MAPPING"
                | "END"
                | "WORKFLOW_CALL"
                | "ENTITY_CALL"
                | "DELAY"
                | "WAIT_EVENT"
                | "SET"
                | "STATE"
                | "LOCK"
                | "SIGNAL"
                | "PROMISE"
                | "FOR_EACH"
                | "WHILE"
                | "TRY"
                | "CONTINUE_AS_NEW"
                | "HUMAN_TASK"
                | "ASSERT"
                | "MATCH"
                | "BATCH"
                | "PATCH"
                | "WAIT_CALLBACK"
                | "PUBLISH_EVENT"
        )
    }

    fn implementation_for_kind(kind: &str) -> Result<ImplementationState, CoreError> {
        let kind = OperatorDescriptor::normalize_kind(kind);
        if OperatorDescriptor::is_control_primitive(kind.as_ref()) {
            Ok(ImplementationState::ControlPrimitive)
        } else if OperatorDescriptor::is_namespaced_kind(kind.as_ref()) {
            Ok(ImplementationState::Installed)
        } else {
            Err(CoreError::Message {
                message: format!("custom task kind \"{kind}\" must use a vendor namespace"),
            })
        }
    }

    /// Returns whether a kind follows the extension namespace syntax.
    pub fn is_namespaced_kind(kind: &str) -> bool {
        let kind = kind.trim();
        if kind.is_empty() || !kind.is_ascii() {
            return false;
        }
        let colon_count = kind.bytes().filter(|byte| *byte == b':').count();
        if colon_count > 1
            || !kind.bytes().all(|byte| {
                byte.is_ascii_uppercase()
                    || byte.is_ascii_digit()
                    || byte == b'_'
                    || byte == b'.'
                    || byte == b':'
            })
        {
            return false;
        }
        if let Some((namespace, operator)) = kind.split_once(':') {
            namespace.split('.').count() >= 2
                && namespace
                    .split('.')
                    .all(OperatorDescriptor::valid_namespace_segment)
                && OperatorDescriptor::valid_operator_segment(operator)
        } else {
            let segments = kind.split('.').collect::<Vec<_>>();
            segments.len() >= 2
                && segments
                    .iter()
                    .copied()
                    .all(OperatorDescriptor::valid_namespace_segment)
        }
    }

    fn valid_namespace_segment(segment: &str) -> bool {
        !segment.is_empty()
            && segment
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
    }

    fn valid_operator_segment(segment: &str) -> bool {
        OperatorDescriptor::valid_namespace_segment(segment)
    }

    /// Extracts the lowercase extension namespace from a custom operator kind.
    pub fn extension_id_for_kind(kind: &str) -> Option<String> {
        let kind = OperatorDescriptor::normalize_kind(kind);
        let kind = kind.as_ref();
        if !OperatorDescriptor::is_namespaced_kind(kind) {
            return None;
        }
        let namespace = kind
            .split_once(':')
            .map(|(namespace, _)| namespace)
            .or_else(|| kind.rsplit_once('.').map(|(namespace, _)| namespace))?;
        Some(namespace.to_ascii_lowercase())
    }

    /// Validates the effect, port, and capability contracts of a descriptor.
    pub fn validate_descriptor_contract(descriptor: &OperatorDescriptor) -> Result<(), CoreError> {
        descriptor
            .effect
            .as_ref()
            .ok_or_else(|| CoreError::Message {
                message: format!("operator {} must declare an effect class", descriptor.kind),
            })?
            .validate(
                &descriptor.effect_variants,
                &descriptor.config_schema,
                &descriptor.kind,
            )
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
        for port in &descriptor.required_ports {
            if port.trim().is_empty() {
                return Err(CoreError::Message {
                    message: format!(
                        "operator \"{}\" declares an empty runtime port",
                        descriptor.kind
                    ),
                });
            }
        }
        descriptor.typed_required_ports()?;
        if descriptor
            .capabilities
            .iter()
            .any(|capability| capability.trim().is_empty())
        {
            return Err(CoreError::Message {
                message: format!(
                    "operator \"{}\" declares an empty capability",
                    descriptor.kind
                ),
            });
        }
        descriptor.typed_capabilities()?;
        Ok(())
    }

    /// Trims a kind and uppercases it when it contains lowercase ASCII letters.
    pub fn normalize_kind(kind: &str) -> Cow<'_, str> {
        let trimmed = kind.trim();
        if trimmed.bytes().all(|byte| !byte.is_ascii_lowercase()) {
            Cow::Borrowed(trimmed)
        } else {
            Cow::Owned(trimmed.to_uppercase())
        }
    }

    /// Returns a descriptor only when it declares graph connection rules.
    pub fn descriptor_with_graph_rules(
        registry: &dyn OperatorRegistry,
        kind: &str,
    ) -> Option<Arc<OperatorDescriptor>> {
        let descriptor = registry.descriptor_for(kind)?;
        if descriptor.graph_rules.is_empty() {
            None
        } else {
            Some(descriptor)
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::NodeContext;
    use crate::domain::node::{NodeDefinition, ResolvedInput, RunOutcome};
    use crate::domain::state::PackagePin;
    use serde_json::json;
    use std::thread::spawn as ThreadSpawn;

    use crate::ports::registry::{
        Arc, BuiltinRegistry, CatalogEntry, ConnectorPackageRegistration, CoreError,
        ENGINE_VERSION, EffectClass, EffectDeclaration, ImplementationState, NodeFactory,
        OperatorDescriptor, OperatorManifest, OperatorRegistration, OperatorRegistry, Registry,
        RuntimeCapability, RuntimeCapabilitySet,
    };
    use crate::ports::{Error, NodeOperator, NodeRuntime};

    #[derive(Default)]
    struct DummyOperator {
        spec: NodeDefinition,
    }

    #[async_trait::async_trait]
    impl NodeOperator for DummyOperator {
        fn spec(&self) -> &NodeDefinition {
            &self.spec
        }

        async fn run(
            &self,
            _context: &NodeContext,
            _input: ResolvedInput,
            _runtime: &NodeRuntime,
        ) -> Result<RunOutcome, Error> {
            Err(Error::Message("dummy contract test operator".into()))
        }
    }

    fn mapping_factory() -> NodeFactory {
        Arc::new(|| Box::new(DummyOperator::default()))
    }

    fn descriptor(kind: &str, schema_version: i32) -> OperatorDescriptor {
        OperatorDescriptor {
            kind: kind.into(),
            schema_version,
            effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
            ..Default::default()
        }
    }

    #[derive(Default)]
    struct MinimalRegistry;

    impl Registry for MinimalRegistry {
        fn register(&self, _kind: &str, _factory: NodeFactory) -> Result<(), CoreError> {
            Ok(())
        }

        fn lookup(&self, kind: &str) -> Option<NodeFactory> {
            (kind == "KNOWN").then(mapping_factory)
        }

        fn as_operator_registry(&self) -> &dyn OperatorRegistry {
            self
        }
    }

    impl OperatorRegistry for MinimalRegistry {
        fn register_task(&self, _registration: OperatorRegistration) -> Result<(), CoreError> {
            Ok(())
        }

        fn contains_kind(&self, kind: &str) -> bool {
            kind == "KNOWN"
        }

        fn descriptor_for(&self, kind: &str) -> Option<Arc<OperatorDescriptor>> {
            (kind == "KNOWN").then(|| Arc::new(descriptor("KNOWN", 1)))
        }

        fn list_task_descriptors(&self) -> Vec<OperatorDescriptor> {
            vec![descriptor("KNOWN", 1)]
        }
    }

    fn registration(kind: &str) -> OperatorRegistration {
        OperatorRegistration {
            descriptor: descriptor(kind, 1),
            factory: mapping_factory(),
        }
    }

    #[test]
    fn a_descriptor_without_a_positive_schema_version_is_rejected_by_every_entry_point() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let zero = OperatorRegistration {
            descriptor: descriptor("ACME.A:RUN", 0),
            factory: mapping_factory(),
        };

        // Act
        let single = registry.register_task(zero.clone());
        let batch = registry.register_batch(vec![zero.clone()]);
        let owned = registry.register_batch_owned("acme", vec![zero]);
        let catalog = registry.register_catalog_batch_owned(
            "acme",
            vec![CatalogEntry::new(
                descriptor("ACME.B:RUN", 0),
                ImplementationState::Available,
            )],
        );

        // Assert
        assert!(single.is_err());
        assert!(batch.is_err());
        assert!(owned.is_err());
        assert!(catalog.is_err());
    }

    #[test]
    fn a_blank_or_unnamespaced_kind_is_rejected_by_every_entry_point() {
        // Arrange
        let registry = BuiltinRegistry::new();

        // Act
        let blank_task = registry.register_task(registration("  "));
        let blank_catalog = registry.register_catalog(CatalogEntry::new(
            descriptor("   ", 1),
            ImplementationState::Available,
        ));
        let blank_with_factory = registry.register_catalog_with_factory(
            CatalogEntry::new(descriptor("  ", 1), ImplementationState::Available),
            Some(mapping_factory()),
        );
        let blank_replace = registry.replace_task(registration("  "));
        let plain_task = registry.register_task(registration("PLAIN"));
        let plain_catalog = registry.register_catalog(CatalogEntry::new(
            descriptor("PLAIN", 1),
            ImplementationState::Available,
        ));
        let plain_replace = registry.replace_task(registration("PLAIN"));

        // Assert
        assert!(blank_task.is_err());
        assert!(blank_catalog.is_err());
        assert!(blank_with_factory.is_err());
        assert!(blank_replace.is_err());
        assert!(plain_task.is_err());
        assert!(plain_catalog.is_err());
        assert!(plain_replace.is_err());
    }

    #[test]
    fn a_kind_that_repeats_inside_a_package_is_rejected() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let entry = CatalogEntry::new(descriptor("ACME.A:RUN", 1), ImplementationState::Available);

        // Act
        let duplicated_batch =
            registry.register_batch_owned("acme", vec![registration("ACME.A:RUN"); 2]);
        let duplicated_catalog =
            registry.register_catalog_batch_owned("acme", vec![entry.clone(), entry]);

        // Assert
        assert!(duplicated_batch.is_err());
        assert!(duplicated_catalog.is_err());
    }

    #[test]
    fn a_kind_that_is_already_registered_cannot_be_registered_again() {
        // Arrange
        let registry = BuiltinRegistry::new();
        registry
            .register_task(registration("ACME.A:RUN"))
            .expect("registers");

        // Act
        let again = registry.register_task(registration("ACME.A:RUN"));
        let owned = registry.register_batch_owned("acme", vec![registration("ACME.A:RUN")]);
        let with_factory = registry.register_catalog_with_factory(
            CatalogEntry::new(descriptor("ACME.A:RUN", 1), ImplementationState::Available),
            Some(mapping_factory()),
        );
        let node = Registry::register(&registry, "ACME.A:RUN", mapping_factory());

        // Assert
        assert!(again.is_err());
        assert!(owned.is_err());
        assert!(with_factory.is_err());
        assert!(node.is_err());
    }

    #[test]
    fn replacing_an_operator_is_refused_when_the_contract_would_change() {
        // Arrange
        let registry = BuiltinRegistry::new();
        registry
            .register_task(registration("ACME.A:RUN"))
            .expect("registers");

        // Act
        let unregistered = registry.replace_task(registration("ACME.B:RUN"));
        let other_version = registry.replace_task(OperatorRegistration {
            descriptor: descriptor("ACME.A:RUN", 2),
            factory: mapping_factory(),
        });
        let same_version = registry.replace_task(registration("ACME.A:RUN"));

        // Assert
        assert!(unregistered.is_err());
        assert!(other_version.is_err_and(|error| {
            matches!(error, CoreError::Message { message } if message.contains("schema_version"))
        }));
        assert!(same_version.is_ok());
    }

    #[test]
    fn an_owned_package_needs_a_namespaced_kind_in_its_catalog() {
        // Arrange
        let registry = BuiltinRegistry::new();

        // Act
        let unnamespaced = registry.register_catalog_batch_owned(
            "acme",
            vec![CatalogEntry::new(
                descriptor("PLAIN", 1),
                ImplementationState::Available,
            )],
        );
        let without_owner = registry.register_catalog_batch_owned(
            "  ",
            vec![CatalogEntry::new(
                descriptor("ACME.A:RUN", 1),
                ImplementationState::Available,
            )],
        );

        // Assert
        assert!(unnamespaced.is_err());
        assert!(without_owner.is_err());
    }

    #[test]
    fn a_kind_without_a_descriptor_requires_no_ports() {
        // Arrange
        let registry = BuiltinRegistry::new();

        // Act
        let ports = OperatorRegistry::required_port_set(&registry, "MISSING").expect("port set");
        let named = Registry::required_ports(&registry, "MISSING");

        // Assert
        assert!(ports.is_empty());
        assert!(named.is_empty());
    }

    #[test]
    fn a_poisoned_registry_still_answers_without_panicking() {
        // Arrange
        let registry = Arc::new(BuiltinRegistry::new());
        registry
            .register_task(registration("ACME.A:RUN"))
            .expect("registers");
        let poisoner = Arc::clone(&registry);

        // Act
        let _ = ThreadSpawn(move || {
            let _guard = poisoner.tasks.write().expect("locks");
            panic!("poison the registry");
        })
        .join();
        let listed = registry.list_task_descriptors();
        let fingerprint = OperatorRegistry::catalog_fingerprint(&*registry);

        // Assert
        assert!(listed.is_empty());
        assert!(fingerprint.starts_with("poisoned-"));
    }

    #[test]
    fn a_batch_registration_rejects_every_malformed_entry() {
        // Arrange
        let registry = BuiltinRegistry::new();

        // Act
        let blank = registry.register_batch(vec![registration("  ")]);
        let unnamespaced = registry.register_batch(vec![registration("VENDOROP")]);
        let duplicated =
            registry.register_batch(vec![registration("ACME.A:RUN"), registration("ACME.A:RUN")]);
        let accepted = registry.register_batch(vec![registration("ACME.A:RUN")]);
        let already_there = registry.register_batch(vec![registration("ACME.A:RUN")]);

        // Assert
        assert!(blank.is_err());
        assert!(unnamespaced.is_err());
        assert!(duplicated.is_err());
        assert!(accepted.is_ok());
        assert!(already_there.is_err());
    }

    #[test]
    fn an_owned_batch_needs_an_owner_and_a_namespaced_kind() {
        // Arrange
        let registry = BuiltinRegistry::new();

        // Act
        let without_owner = registry.register_batch_owned("  ", vec![registration("ACME.A:RUN")]);
        let unnamespaced = registry.register_batch_owned("acme", vec![registration("PLAIN")]);
        let accepted = registry.register_batch_owned("acme", vec![registration("ACME.A:RUN")]);

        // Assert
        assert!(without_owner.is_err());
        assert!(unnamespaced.is_err());
        assert!(accepted.is_ok());
    }

    #[test]
    fn a_registered_operator_is_reachable_through_every_lookup() {
        // Arrange
        let registry = BuiltinRegistry::new();
        registry
            .register_task(registration("ACME.A:RUN"))
            .expect("registers");

        // Act
        let descriptor = registry.descriptor_for("ACME.A:RUN");
        let operator = registry.operator_for("ACME.A:RUN");
        let missing_operator = registry.operator_for("ACME.B:RUN");
        let listed = registry.list_task_descriptors();
        let contains = registry.contains_kind("ACME.A:RUN");
        let looked_up = Registry::lookup(&registry, "ACME.A:RUN");
        let ports = Registry::required_ports(&registry, "ACME.A:RUN");
        let port_set = Registry::required_port_set(&registry, "ACME.A:RUN").expect("port set");

        // Assert
        assert!(descriptor.is_some());
        assert!(operator.is_some());
        assert!(missing_operator.is_none());
        assert_eq!(listed.len(), 1);
        assert!(contains);
        assert!(looked_up.is_some());
        assert!(ports.is_empty());
        assert_eq!(port_set.iter().count(), 0);
    }

    #[test]
    fn replacing_a_task_swaps_its_factory_without_duplicating_the_kind() {
        // Arrange
        let registry = BuiltinRegistry::new();
        registry
            .register_task(registration("ACME.A:RUN"))
            .expect("registers");

        // Act
        let replaced = registry.replace_task(registration("ACME.A:RUN"));
        let listed = registry.list_task_descriptors();

        // Assert
        assert!(replaced.is_ok());
        assert_eq!(listed.len(), 1);
    }

    #[test]
    fn a_catalog_entry_can_be_installed_with_its_factory() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let entry = CatalogEntry::new(descriptor("ACME.A:RUN", 1), ImplementationState::Available);

        // Act
        let installed = registry.register_catalog_with_factory(entry, Some(mapping_factory()));
        let state = registry
            .catalog_entry("ACME.A:RUN")
            .expect("entry")
            .implementation;
        let entries = registry.list_catalog_entries();

        // Assert
        assert!(installed.is_ok());
        assert_eq!(state, ImplementationState::Available);
        assert_eq!(entries.len(), 1);
    }

    #[test]
    fn unregistering_an_owner_that_owns_nothing_removes_nothing() {
        // Arrange
        let registry = BuiltinRegistry::new();
        registry
            .register_task(registration("ACME.A:RUN"))
            .expect("registers");

        // Act
        let removed = registry.unregister_owner("acme").expect("unregisters");

        // Assert
        assert_eq!(removed, 0);
        assert!(registry.contains_kind("ACME.A:RUN"));
    }

    #[test]
    fn a_namespaced_package_resolves_for_metadata_and_execution() {
        // Arrange
        let registry = BuiltinRegistry::new();
        registry
            .register_package(ConnectorPackageRegistration {
                owner: "flektor-cache".into(),
                operators: vec![registration("FLEKTOR.CACHE:OPERATION")],
                package_pin: None,
            })
            .expect("plugin registers");

        // Act
        let descriptor = registry.descriptor_for("FLEKTOR.CACHE:OPERATION");
        let factory = registry.lookup("FLEKTOR.CACHE:OPERATION");

        // Assert
        assert_eq!(
            descriptor.expect("operator descriptor").kind,
            "FLEKTOR.CACHE:OPERATION"
        );
        assert!(factory.is_some());
    }

    #[test]
    fn a_package_pin_must_match_the_registered_owner() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let pin = PackagePin {
            package_id: "acme.other".into(),
            version: "1.2.3".into(),
            lane: "wasm".into(),
            target_triple: Some("wasm32-wasi".into()),
            artifact_digest: format!("sha256:{}", "a".repeat(64)),
            descriptor_digest: format!("sha256:{}", "b".repeat(64)),
            executable_digest: None,
            protocol: None,
            permissions_hash: None,
            provenance: None,
        };

        // Act
        let result = registry.register_package(ConnectorPackageRegistration {
            owner: "acme.package".into(),
            operators: vec![registration("ACME.PACKAGE:RUN")],
            package_pin: Some(pin),
        });

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
        assert!(!registry.contains_kind("ACME.PACKAGE:RUN"));
    }

    #[test]
    fn an_idempotent_package_must_have_the_exact_owned_operator_set() {
        // Arrange
        let registry = BuiltinRegistry::new();
        registry
            .register_package(ConnectorPackageRegistration {
                owner: "acme.package".into(),
                operators: vec![
                    registration("ACME.PACKAGE:FIRST"),
                    registration("ACME.PACKAGE:SECOND"),
                ],
                package_pin: None,
            })
            .expect("package registers");

        // Act
        let result = registry.register_package(ConnectorPackageRegistration {
            owner: "acme.package".into(),
            operators: vec![registration("ACME.PACKAGE:FIRST")],
            package_pin: None,
        });

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn an_unregistered_package_does_not_mutate_the_registry() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let result = registry.register_package(ConnectorPackageRegistration {
            owner: "flektor-cache".into(),
            operators: Vec::new(),
            package_pin: None,
        });

        // Act
        let contains = registry.contains_kind("FLEKTOR.CACHE:OPERATION");

        // Assert
        assert!(result.is_ok());
        assert!(!contains);
    }

    #[test]
    fn catalog_fingerprint_is_deterministic_for_the_same_catalog() {
        // Arrange
        let first_registry = BuiltinRegistry::new();
        let empty_fingerprint = first_registry.catalog_fingerprint();
        first_registry
            .register_task(registration("ACME.A:RUN"))
            .expect("registers");
        let first = first_registry.catalog_fingerprint();
        let second_registry = BuiltinRegistry::new();
        second_registry
            .register_task(registration("ACME.A:RUN"))
            .expect("plugin registers");

        // Act
        let second = first_registry.catalog_fingerprint();

        // Assert
        assert_ne!(empty_fingerprint, first);
        assert_eq!(first, second_registry.catalog_fingerprint());
        assert_eq!(first, second);
    }

    #[test]
    fn the_registry_facade_delegates_to_the_operator_registry() {
        // Arrange
        let registry = BuiltinRegistry::default();

        // Act
        let registered = Registry::register(&registry, "ACME.A:RUN", mapping_factory());
        let blank = Registry::register(&registry, "  ", mapping_factory());
        let contains = Registry::contains_kind(&registry, "ACME.A:RUN");
        let operators = Registry::as_operator_registry(&registry).contains_kind("ACME.A:RUN");
        let owned = Registry::register_catalog_batch_owned(
            &registry,
            "acme".into(),
            vec![CatalogEntry::new(
                descriptor("ACME.B:RUN", 1),
                ImplementationState::Available,
            )],
        );
        let fingerprint = OperatorRegistry::catalog_fingerprint(&registry);

        // Assert
        assert!(registered.is_ok());
        assert!(blank.is_err());
        assert!(contains);
        assert!(operators);
        assert!(owned.is_ok());
        assert!(!fingerprint.is_empty());
    }

    #[test]
    fn the_operator_registry_facade_reaches_every_builtin_method() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let entry = CatalogEntry::new(descriptor("ACME.A:RUN", 1), ImplementationState::Available);

        // Act
        let catalogued = OperatorRegistry::register_catalog(&registry, entry.clone());
        let owned =
            OperatorRegistry::register_catalog_batch_owned(&registry, "acme".into(), vec![entry]);
        let task = OperatorRegistry::register_task(&registry, registration("ACME.B:RUN"));
        let batch = OperatorRegistry::register_batch(&registry, vec![registration("ACME.C:RUN")]);
        let with_factory = OperatorRegistry::register_catalog_with_factory(
            &registry,
            CatalogEntry::new(descriptor("ACME.D:RUN", 1), ImplementationState::Available),
            mapping_factory(),
        );
        let replaced = OperatorRegistry::replace_task(&registry, registration("ACME.B:RUN"));
        let contains = OperatorRegistry::contains_kind(&registry, "ACME.A:RUN");
        let descriptor_for = OperatorRegistry::descriptor_for(&registry, "ACME.A:RUN");
        let listed = OperatorRegistry::list_task_descriptors(&registry);
        let entries = OperatorRegistry::list_catalog_entries(&registry);
        let single = OperatorRegistry::catalog_entry(&registry, "ACME.A:RUN");

        // Assert
        assert!(catalogued.is_ok());
        assert!(owned.is_err());
        assert!(task.is_ok());
        assert!(batch.is_ok());
        assert!(with_factory.is_ok());
        assert!(replaced.is_ok());
        assert!(contains);
        assert!(descriptor_for.is_some());
        assert!(!listed.is_empty());
        assert!(!entries.is_empty());
        assert!(single.is_some());
    }

    #[test]
    fn a_minimal_registry_answers_every_default_of_the_registry_trait() {
        // Arrange
        let registry = MinimalRegistry;

        // Act
        let ports = Registry::required_ports(&registry, "KNOWN");
        let port_set = Registry::required_port_set(&registry, "KNOWN").expect("port set");
        let known = Registry::contains_kind(&registry, "KNOWN");
        let unknown = Registry::contains_kind(&registry, "OTHER");
        let owned = Registry::register_catalog_batch_owned(&registry, "acme".into(), Vec::new());
        let operators = registry.as_operator_registry().contains_kind("KNOWN");

        // Assert
        assert!(ports.is_empty());
        assert_eq!(port_set.iter().count(), 0);
        assert!(known);
        assert!(!unknown);
        assert!(owned.is_err());
        assert!(operators);
    }

    #[test]
    fn a_minimal_registry_answers_every_default_of_the_operator_trait() {
        // Arrange
        let registry = MinimalRegistry;
        let registration = OperatorRegistration {
            descriptor: descriptor("KNOWN", 1),
            factory: mapping_factory(),
        };

        // Act
        let batch = OperatorRegistry::register_batch(&registry, vec![registration.clone()]);
        let catalog = OperatorRegistry::register_catalog(
            &registry,
            CatalogEntry::new(descriptor("KNOWN", 1), ImplementationState::Available),
        );
        let owned =
            OperatorRegistry::register_catalog_batch_owned(&registry, "acme".into(), Vec::new());
        let with_factory = OperatorRegistry::register_catalog_with_factory(
            &registry,
            CatalogEntry::new(descriptor("KNOWN", 1), ImplementationState::Available),
            mapping_factory(),
        );
        let replaced = OperatorRegistry::replace_task(&registry, registration);
        let port_set = OperatorRegistry::required_port_set(&registry, "KNOWN").expect("port set");
        let missing_port_set =
            OperatorRegistry::required_port_set(&registry, "OTHER").expect("port set");
        let entry = OperatorRegistry::catalog_entry(&registry, "KNOWN").expect("entry");
        let missing_entry = OperatorRegistry::catalog_entry(&registry, "OTHER");
        let entries = OperatorRegistry::list_catalog_entries(&registry);
        let fingerprint = OperatorRegistry::catalog_fingerprint(&registry);

        // Assert
        assert!(batch.is_err());
        assert!(catalog.is_err());
        assert!(owned.is_err());
        assert!(with_factory.is_err());
        assert!(replaced.is_ok());
        assert_eq!(port_set.iter().count(), 0);
        assert_eq!(missing_port_set.iter().count(), 0);
        assert_eq!(entry.descriptor.kind, "KNOWN");
        assert!(missing_entry.is_none());
        assert_eq!(entries.len(), 1);
        assert_eq!(fingerprint, ENGINE_VERSION.to_string());
    }

    #[test]
    fn a_descriptor_may_declare_a_runtime_port_this_core_does_not_know() {
        // Arrange
        let registry = BuiltinRegistry::new();

        // Act
        registry
            .register_catalog(CatalogEntry::new(
                OperatorDescriptor {
                    kind: "VENDOR.OP".into(),
                    schema_version: 1,
                    required_ports: vec!["vendor.telemetry".into()],
                    effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
                    ..Default::default()
                },
                ImplementationState::Available,
            ))
            .expect("a plugin may define a port unknown to this core");
        let descriptor = registry.descriptor_for("VENDOR.OP").expect("descriptor");

        // Assert
        assert_eq!(descriptor.required_ports, vec!["vendor.telemetry"]);
    }

    #[test]
    fn a_descriptor_with_a_blank_runtime_port_is_rejected() {
        // Arrange
        let registry = BuiltinRegistry::new();

        // Act
        let error = registry
            .register_catalog(CatalogEntry::new(
                OperatorDescriptor {
                    kind: "VENDOR.OP".into(),
                    schema_version: 1,
                    required_ports: vec!["  ".into()],
                    effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
                    ..Default::default()
                },
                ImplementationState::Available,
            ))
            .expect_err("empty port names are not actionable");

        // Assert
        assert!(
            matches!(&error, CoreError::Message { message } if message.contains("empty runtime port"))
        );
        assert_eq!(error.to_string(), "<redacted>");
    }

    #[test]
    fn a_batch_registration_is_atomic_when_a_later_descriptor_is_invalid() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let factory: NodeFactory = Arc::new(|| Box::new(DummyOperator::default()));
        let valid = |kind: &str| OperatorRegistration {
            descriptor: OperatorDescriptor {
                kind: kind.into(),
                schema_version: 1,
                effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
                ..Default::default()
            },
            factory: factory.clone(),
        };
        let invalid = OperatorRegistration {
            descriptor: OperatorDescriptor {
                kind: "VENDOR.INVALID".into(),
                schema_version: 0,
                effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
                ..Default::default()
            },
            factory: factory.clone(),
        };

        // Act
        let error = registry
            .register_batch(vec![valid("VENDOR.FIRST"), invalid])
            .expect_err("the invalid descriptor must abort the whole batch");

        // Assert
        assert!(
            matches!(&error, CoreError::Message { message } if message.contains("schema_version"))
        );
        assert_eq!(error.to_string(), "<redacted>");
        assert!(!registry.contains_kind("VENDOR.FIRST"));
        assert!(registry.list_task_descriptors().is_empty());
    }

    #[test]
    fn an_owned_package_activates_and_unloads_its_metadata_atomically() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let descriptor = OperatorDescriptor {
            kind: "ACME.TEST:RUN".into(),
            schema_version: 1,
            effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
            ..Default::default()
        };
        let factory: NodeFactory = Arc::new(|| Box::new(DummyOperator::default()));

        // Act
        registry
            .register_catalog_batch_owned(
                "acme.test",
                vec![CatalogEntry::new(
                    descriptor.clone(),
                    ImplementationState::Available,
                )],
            )
            .expect("catalog");
        let catalogued = registry
            .catalog_entry("ACME.TEST:RUN")
            .expect("entry")
            .implementation;
        registry
            .register_batch_owned(
                "acme.test",
                vec![OperatorRegistration {
                    descriptor,
                    factory,
                }],
            )
            .expect("activation");
        let installed = registry
            .catalog_entry("ACME.TEST:RUN")
            .expect("entry")
            .implementation;
        let looked_up = registry.lookup("ACME.TEST:RUN").is_some();
        let unloaded = registry.unregister_owner("acme.test").expect("unloads");

        // Assert
        assert_eq!(catalogued, ImplementationState::Available);
        assert_eq!(installed, ImplementationState::Installed);
        assert!(looked_up);
        assert_eq!(unloaded, 1);
        assert!(!registry.contains_kind("ACME.TEST:RUN"));
    }

    #[test]
    fn a_mixed_package_installs_executable_and_metadata_entries_atomically() {
        let registry = BuiltinRegistry::new();
        let installed = registry.register_package_with_catalog(
            ConnectorPackageRegistration {
                owner: "acme.test".into(),
                operators: vec![registration("ACME.TEST:RUN")],
                package_pin: None,
            },
            vec![CatalogEntry::new(
                descriptor("ACME.TEST:REMOTE", 1),
                ImplementationState::Available,
            )],
        );
        assert!(installed.is_ok());
        assert!(registry.lookup("ACME.TEST:RUN").is_some());
        assert!(registry.lookup("ACME.TEST:REMOTE").is_none());
        assert!(registry.descriptor_for("ACME.TEST:REMOTE").is_some());

        let failed = registry.register_package_with_catalog(
            ConnectorPackageRegistration {
                owner: "acme.other".into(),
                operators: vec![registration("ACME.OTHER:RUN")],
                package_pin: None,
            },
            vec![CatalogEntry::new(
                descriptor("ACME.OTHER:BROKEN", 0),
                ImplementationState::Available,
            )],
        );
        assert!(failed.is_err());
        assert!(!registry.contains_kind("ACME.OTHER:RUN"));
        assert!(!registry.contains_kind("ACME.OTHER:BROKEN"));
    }

    #[test]
    fn capability_sets_parse_aliases_and_expose_set_operations() {
        // Arrange
        let values = vec![
            "http".into(),
            "flektor.capability.sql.v1".into(),
            "vendor.custom".into(),
        ];
        let parsed = RuntimeCapabilitySet::parse(&values).expect("capabilities");
        let mut subset = RuntimeCapabilitySet::from_iter([
            RuntimeCapability::Extension("http".into()),
            RuntimeCapability::Extension("flektor.capability.sql.v1".into()),
        ]);

        // Act
        let inserted = subset.insert(RuntimeCapability::Extension("vendor.custom".into()));
        let difference = parsed.difference(&subset).cloned().collect::<Vec<_>>();

        // Assert
        assert!(inserted);
        assert_eq!(parsed.len(), 3);
        assert!(parsed.contains_name("http"));
        assert!(subset.is_subset(&parsed));
        assert!(difference.is_empty());
        assert!(RuntimeCapabilitySet::parse(&["  ".into()]).is_err());
    }

    #[test]
    fn kind_helpers_normalize_validate_and_extract_extensions() {
        // Arrange
        let cases = [
            (" mapping ", "MAPPING", false, None),
            ("ACME.DATA:RUN", "ACME.DATA:RUN", true, Some("acme.data")),
            ("ACME.DATA.RUN", "ACME.DATA.RUN", true, Some("acme.data")),
            ("acme", "ACME", false, None),
            ("ACME:RUN", "ACME:RUN", false, None),
            ("ACME.DATA:run", "ACME.DATA:RUN", false, Some("acme.data")),
        ];

        // Act
        let results = cases
            .iter()
            .map(|(input, normalized, namespaced, extension)| {
                (
                    OperatorDescriptor::normalize_kind(input).into_owned(),
                    OperatorDescriptor::is_namespaced_kind(input),
                    OperatorDescriptor::extension_id_for_kind(input),
                    normalized,
                    namespaced,
                    extension,
                )
            })
            .collect::<Vec<_>>();

        // Assert
        for (actual, namespaced, extension, expected, expected_namespaced, expected_extension) in
            results
        {
            assert_eq!(&actual, expected);
            assert_eq!(namespaced, *expected_namespaced);
            assert_eq!(extension.as_deref(), *expected_extension);
        }
        assert!(OperatorDescriptor::is_control_primitive(" delay "));
        assert!(!OperatorDescriptor::is_control_primitive("ACME.DATA:RUN"));
        assert_eq!(
            OperatorDescriptor::implementation_for_kind("MAPPING").unwrap(),
            ImplementationState::ControlPrimitive
        );
        assert_eq!(
            OperatorDescriptor::implementation_for_kind("ACME.DATA:RUN").unwrap(),
            ImplementationState::Installed
        );
        assert!(OperatorDescriptor::implementation_for_kind("CUSTOM").is_err());
    }

    #[test]
    fn registry_registration_rejects_invalid_entries_and_replaces_plugins() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let factory = mapping_factory();

        // Act
        let empty = registry.register(" ", factory.clone());
        let invalid = registry.register_task(OperatorRegistration {
            descriptor: descriptor("CUSTOM", 1),
            factory: factory.clone(),
        });
        let registered = registry.register_task(OperatorRegistration {
            descriptor: descriptor("ACME.DATA:RUN", 1),
            factory: factory.clone(),
        });
        let duplicate = registry.register_task(OperatorRegistration {
            descriptor: descriptor("acme.data:run", 1),
            factory: factory.clone(),
        });
        let replaced = registry.replace_task(OperatorRegistration {
            descriptor: descriptor("acme.data:run", 1),
            factory,
        });

        // Assert
        assert!(empty.is_err());
        assert!(invalid.is_err());
        assert!(registered.is_ok());
        assert!(duplicate.is_err());
        assert!(replaced.is_ok());
        assert!(registry.lookup("ACME.DATA:RUN").is_some());
        assert_eq!(
            registry.required_ports("ACME.DATA:RUN"),
            Vec::<String>::new()
        );
        assert!(
            Registry::required_port_set(&registry, "ACME.DATA:RUN")
                .unwrap()
                .is_empty()
        );
        assert!(registry.catalog_entry("ACME.DATA:RUN").is_some());
        assert_eq!(registry.list_catalog_entries().len(), 1);
    }

    #[test]
    fn registry_rejects_invalid_catalogs_and_preserves_existing_entries() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let factory = mapping_factory();
        registry
            .register_catalog(CatalogEntry::new(
                descriptor("ACME.DATA:RUN", 1),
                ImplementationState::Available,
            ))
            .expect("catalog");

        // Act
        let duplicate = registry.register_catalog(CatalogEntry::new(
            descriptor("acme.data:run", 1),
            ImplementationState::Available,
        ));
        let invalid_schema = registry.register_catalog(CatalogEntry::new(
            descriptor("ACME.DATA:BAD", 0),
            ImplementationState::Available,
        ));
        let invalid_capability = registry.register_catalog(CatalogEntry::new(
            OperatorDescriptor {
                capabilities: vec![" ".into()],
                ..descriptor("ACME.DATA:CAP", 1)
            },
            ImplementationState::Available,
        ));
        let activated = registry.register_catalog_with_factory(
            CatalogEntry::new(
                descriptor("ACME.DATA:NEW", 1),
                ImplementationState::Installed,
            ),
            Some(factory),
        );

        // Assert
        assert!(duplicate.is_err());
        assert!(invalid_schema.is_err());
        assert!(invalid_capability.is_err());
        assert!(activated.is_ok());
        assert!(registry.lookup("ACME.DATA:NEW").is_some());
        assert!(registry.catalog_fingerprint().starts_with("sha256:"));
        assert_eq!(registry.catalog_fingerprint().len(), 71);
        assert!(
            OperatorDescriptor::descriptor_with_graph_rules(&registry, "ACME.DATA:NEW").is_none()
        );
    }

    #[test]
    fn common_operator_manifest_validates_and_rejects_digest_changes() {
        let arrange = OperatorManifest {
            kind: "acme.data:normalize".into(),
            name: "normalize".into(),
            version: "1.0.0".into(),
            package_id: "acme.data".into(),
            package_version: "1.0.0".into(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object"}),
            resource_limits: json!({}),
            schema_version: "1.0.0".into(),
            ..OperatorManifest::default()
        };
        let digest = arrange.computed_digest().expect("digest");
        let valid = OperatorManifest {
            manifest_digest: Some(digest),
            ..arrange.clone()
        };
        let invalid = OperatorManifest {
            manifest_digest: Some("sha256:invalid".into()),
            ..arrange
        };

        let act = (valid.validate(), invalid.validate());

        assert!(act.0.is_ok());
        assert!(act.1.is_err());
    }
}

use std::collections::BTreeSet;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::sync::Arc;

use super::connector_operator_definition;
use crate::adapters::plugin::resources::{ExtensionResourceOwner, ExtensionResources};
use crate::contracts::ports::{
    BuiltinRegistry, OperatorDescriptor, OperatorRegistration, OperatorRegistry, RuntimePortSet,
    RuntimePorts,
};
use crate::domain::error::CoreError;
use crate::domain::utils::Version;
use flektor_plugin_sdk::{
    ConnectorPackage, ConnectorPackageManifest, ExecutionMode, StaticConnectorPackage,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionManifest {
    pub name: String,
    pub version: String,
    pub authors: Vec<String>,
    #[serde(default)]
    pub required_ports: Vec<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub permissions: Vec<String>,
    #[serde(default)]
    pub state_compat: ExtensionStateCompat,
    #[serde(default, skip_serializing_if = "ExtensionExecutionMode::is_in_process")]
    pub execution_mode: ExtensionExecutionMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ExtensionExecutionMode {
    #[default]
    InProcess,
    Grpc,
}

impl ExtensionExecutionMode {
    pub const fn is_in_process(&self) -> bool {
        matches!(self, Self::InProcess)
    }

    pub const fn is_grpc(&self) -> bool {
        matches!(self, Self::Grpc)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionStateCompat {
    #[serde(default = "default_state_generation")]
    pub writes: i32,
    #[serde(default = "default_state_generation")]
    pub min_reads: i32,
}

const fn default_state_generation() -> i32 {
    1
}

impl Default for ExtensionStateCompat {
    fn default() -> Self {
        Self {
            writes: 1,
            min_reads: 1,
        }
    }
}

impl ExtensionManifest {
    pub fn new(
        name: impl Into<String>,
        version: impl Into<String>,
        authors: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            name: name.into(),
            version: version.into(),
            authors: authors.into_iter().map(Into::into).collect(),
            required_ports: Vec::new(),
            capabilities: Vec::new(),
            permissions: Vec::new(),
            state_compat: ExtensionStateCompat::default(),
            execution_mode: ExtensionExecutionMode::default(),
        }
    }

    pub fn extension_id(&self) -> &str {
        &self.name
    }

    pub fn api_version(&self) -> Version {
        Version::init()
    }

    pub fn connector_manifest(&self) -> ConnectorPackageManifest {
        let mut manifest =
            ConnectorPackageManifest::new(&self.name, &self.name, self.version.clone());
        manifest.capabilities = self.capabilities.iter().cloned().collect();
        manifest.required_services.clone_from(&self.required_ports);
        manifest.permissions = self.permissions.iter().cloned().collect();
        manifest.execution_modes.insert(match self.execution_mode {
            ExtensionExecutionMode::InProcess => ExecutionMode::InProcess,
            ExtensionExecutionMode::Grpc => ExecutionMode::Grpc,
        });
        manifest.state_compatibility.writes = self.state_compat.writes;
        manifest.state_compatibility.min_reads = self.state_compat.min_reads;
        manifest
    }

    pub fn typed_required_ports(&self) -> Result<RuntimePortSet, ExtensionError> {
        RuntimePortSet::parse(&self.required_ports)
            .map_err(|error| ExtensionError::InvalidManifest(error.to_string()))
    }

    pub fn validate(&self) -> Result<(), ExtensionError> {
        if self.name.trim().is_empty() {
            return Err(ExtensionError::InvalidManifest("name is required".into()));
        }
        if !self.name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'.' || byte == b'_'
        }) || self.name.split('.').count() < 2
            || self.name.starts_with('.')
            || self.name.ends_with('.')
        {
            return Err(ExtensionError::InvalidManifest(
                "name must contain at least two lowercase ASCII namespace segments".into(),
            ));
        }
        if self.name.starts_with("flektor.") || self.name == "flektor" {
            return Err(ExtensionError::InvalidManifest(
                "the flektor namespace is reserved".into(),
            ));
        }
        Version::parse(&self.version)
            .map_err(|error| ExtensionError::InvalidManifest(error.to_string()))?;
        if self.state_compat.writes < 0
            || self.state_compat.min_reads < 0
            || self.state_compat.min_reads > self.state_compat.writes
        {
            return Err(ExtensionError::InvalidManifest(
                "state_compat must satisfy 0 <= min_reads <= writes".into(),
            ));
        }
        if self
            .required_ports
            .iter()
            .any(|port| port.trim().is_empty())
        {
            return Err(ExtensionError::InvalidManifest(
                "required_ports must not contain empty names".into(),
            ));
        }
        self.typed_required_ports()?;
        if self
            .capabilities
            .iter()
            .any(|capability| capability.trim().is_empty())
        {
            return Err(ExtensionError::InvalidManifest(
                "capabilities must not contain empty names".into(),
            ));
        }
        if self
            .permissions
            .iter()
            .any(|permission| permission.trim().is_empty())
        {
            return Err(ExtensionError::InvalidManifest(
                "permissions must not contain empty names".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ExtensionError {
    #[error("invalid extension manifest: <redacted>")]
    InvalidManifest(String),
    #[error("extension requires runtime port `<redacted>`, but it is not configured")]
    MissingPort(String),
    #[error("extension operator `<redacted>` is outside namespace `<redacted>`")]
    OperatorOutsideNamespace(String, String),
    #[error("extension operator `<redacted>` was declared more than once")]
    DuplicateOperator(String),
    #[error("extension registration failed: <redacted>")]
    Registry(#[from] CoreError),
    #[error("extension registration did not provide operator `<redacted>`")]
    MissingOperator(String),
}

pub struct ExtensionRegistry<'a> {
    target: &'a dyn OperatorRegistry,
    manifest: ExtensionManifest,
    pending: Vec<OperatorRegistration>,
    pending_kinds: BTreeSet<String>,
    resources: ExtensionResources,
}

impl<'a> ExtensionRegistry<'a> {
    pub fn new(target: &'a dyn OperatorRegistry, manifest: ExtensionManifest) -> Self {
        Self {
            target,
            manifest,
            pending: Vec::new(),
            pending_kinds: BTreeSet::new(),
            resources: ExtensionResources::default(),
        }
    }

    pub fn register_task(
        &mut self,
        definition: OperatorRegistration,
    ) -> Result<(), ExtensionError> {
        let kind = definition.descriptor.kind.trim().to_ascii_uppercase();
        let namespace = self.manifest.name.to_ascii_uppercase();
        if !OperatorDescriptor::is_namespaced_kind(&kind)
            || !(kind.starts_with(&format!("{namespace}:"))
                || kind.starts_with(&format!("{namespace}.")))
        {
            return Err(ExtensionError::OperatorOutsideNamespace(
                kind,
                self.manifest.name.clone(),
            ));
        }
        if self.target.contains_kind(&kind) || !self.pending_kinds.insert(kind.clone()) {
            return Err(ExtensionError::DuplicateOperator(kind));
        }
        self.pending.push(definition);
        Ok(())
    }

    pub fn register_resource(&mut self, owner: Arc<dyn ExtensionResourceOwner>) {
        self.resources.register(owner);
    }

    pub fn own_resource<R: ExtensionResourceOwner + 'static>(&mut self, owner: R) {
        self.register_resource(Arc::new(owner));
    }

    fn commit(self) -> Result<InstalledExtension, ExtensionError> {
        self.target.register_batch(self.pending)?;
        Ok(InstalledExtension {
            manifest: self.manifest,
            resources: self.resources,
        })
    }
}

pub trait FlektorExtension: Send + Sync {
    fn manifest(&self) -> ExtensionManifest;
    fn register(&self, registry: &mut ExtensionRegistry<'_>) -> Result<(), ExtensionError>;

    fn connector_package(&self) -> Result<StaticConnectorPackage, ExtensionError> {
        let manifest = self.manifest();
        manifest.validate()?;
        let registry = BuiltinRegistry::new();
        let mut staged = ExtensionRegistry::new(&registry, manifest.clone());
        self.register(&mut staged)?;
        if staged.pending.is_empty() {
            return Err(ExtensionError::MissingOperator(
                "at least one operator must be registered".into(),
            ));
        }
        let operators = staged
            .pending
            .into_iter()
            .map(connector_operator_definition)
            .collect();
        let package = StaticConnectorPackage::new(manifest.connector_manifest(), operators);
        package
            .validate()
            .map_err(|error| ExtensionError::InvalidManifest(error.to_string()))?;
        Ok(package)
    }

    fn package(&self) -> Result<StaticConnectorPackage, ExtensionError> {
        self.connector_package()
    }
}

pub struct InstalledExtension {
    manifest: ExtensionManifest,
    resources: ExtensionResources,
}

impl Debug for InstalledExtension {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("InstalledExtension")
            .field("manifest", &self.manifest)
            .field("resources", &self.resources)
            .finish()
    }
}

impl InstalledExtension {
    pub fn install(
        extension: &dyn FlektorExtension,
        registry: &dyn OperatorRegistry,
        ports: &RuntimePorts,
    ) -> Result<Self, ExtensionError> {
        let manifest = extension.manifest();
        manifest.validate()?;
        let required_ports = manifest.typed_required_ports()?;
        if let Some(required_port) = ports
            .missing_required_ports(&required_ports)
            .into_iter()
            .next()
        {
            return Err(ExtensionError::MissingPort(required_port));
        }
        let mut staged = ExtensionRegistry::new(registry, manifest);
        extension.register(&mut staged)?;
        if staged.pending.is_empty() {
            return Err(ExtensionError::MissingOperator(
                "at least one operator must be registered".into(),
            ));
        }
        staged.commit()
    }

    pub fn manifest(&self) -> &ExtensionManifest {
        &self.manifest
    }

    pub fn resources(&self) -> &ExtensionResources {
        &self.resources
    }

    pub fn version(&self) -> Version {
        Version::parse(&self.manifest.version).unwrap_or_else(|_| Version::init())
    }

    pub fn accepts_state_generation(&self, generation: i32) -> bool {
        generation >= self.manifest.state_compat.min_reads
            && generation <= self.manifest.state_compat.writes
    }

    pub async fn graceful_shutdown(&self) {
        self.resources.graceful_shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Mutex, OnceLock};

    use crate::adapters::plugin::extension::{
        ExtensionError, ExtensionExecutionMode, ExtensionManifest, ExtensionRegistry,
        ExtensionResourceOwner, ExtensionStateCompat, FlektorExtension, InstalledExtension,
    };
    use crate::contracts::ports::{
        BuiltinRegistry, EffectClass, EffectDeclaration, Error, NodeFactory, NodeOperator,
        NodeRuntime, OperatorDescriptor, OperatorRegistration, OperatorRegistry, RuntimePort,
        RuntimePorts,
    };
    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::domain::node::{NodeDefinition, ResolvedInput, RunOutcome};
    use crate::domain::utils::JsonMap;
    use crate::domain::utils::Version;
    use serde_json::json;
    use std::sync::Arc;

    struct TestNode;

    #[async_trait::async_trait]
    impl NodeOperator for TestNode {
        fn spec(&self) -> &NodeDefinition {
            static SPEC: OnceLock<NodeDefinition> = OnceLock::new();
            SPEC.get_or_init(Default::default)
        }

        async fn run(
            &self,
            _: &NodeContext,
            _: ResolvedInput,
            _: &NodeRuntime,
        ) -> Result<RunOutcome, Error> {
            Ok(RunOutcome::complete(JsonMap::new()))
        }
    }

    fn definition(kind: &str) -> OperatorRegistration {
        let factory: NodeFactory = Arc::new(|| Box::new(TestNode));
        OperatorRegistration {
            descriptor: OperatorDescriptor {
                kind: kind.into(),
                schema_version: 1,
                effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
                ..Default::default()
            },
            factory,
        }
    }

    fn manifest() -> ExtensionManifest {
        ExtensionManifest::new("acme.payments", "1.2.0", ["Acme"])
    }

    struct Extension;

    impl FlektorExtension for Extension {
        fn manifest(&self) -> ExtensionManifest {
            manifest()
        }

        fn register(&self, registry: &mut ExtensionRegistry<'_>) -> Result<(), ExtensionError> {
            registry.register_task(definition("ACME.PAYMENTS:CHARGE_CARD"))
        }
    }

    #[test]
    fn install_stages_and_registers_namespaced_operators() {
        // Arrange
        let registry = BuiltinRegistry::new();

        // Act
        let installed =
            InstalledExtension::install(&Extension, &registry, &RuntimePorts::default()).unwrap();

        // Assert
        assert_eq!(installed.manifest().name, "acme.payments");
        assert!(registry.contains_kind("ACME.PAYMENTS:CHARGE_CARD"));
    }

    #[test]
    fn missing_runtime_port_is_reported_before_registering() {
        // Arrange
        struct NeedsHttp;
        impl FlektorExtension for NeedsHttp {
            fn manifest(&self) -> ExtensionManifest {
                let mut manifest = manifest();
                manifest.required_ports.push("http".into());
                manifest
            }

            fn register(&self, registry: &mut ExtensionRegistry<'_>) -> Result<(), ExtensionError> {
                registry.register_task(definition("ACME.PAYMENTS:CHARGE_CARD"))
            }
        }
        let registry = BuiltinRegistry::new();

        // Act
        let result = InstalledExtension::install(&NeedsHttp, &registry, &RuntimePorts::default());

        // Assert
        assert!(matches!(
            result,
            Err(ExtensionError::MissingPort(port)) if port == "http"
        ));
        assert!(!registry.contains_kind("ACME.PAYMENTS:CHARGE_CARD"));
    }

    #[test]
    fn manifest_port_parsing_preserves_wire_descriptor_names() {
        // Arrange
        let mut extension_manifest = manifest();
        extension_manifest.required_ports = vec!["artifact".into(), "vendor.telemetry".into()];
        let typed = extension_manifest
            .typed_required_ports()
            .expect("typed ports");

        // Act
        assert!(typed.contains(&RuntimePort::ArtifactStore));
        assert!(typed.contains(&RuntimePort::Extension("vendor.telemetry".into())));

        let encoded = serde_json::to_string(&extension_manifest).expect("manifest JSON");

        // Assert
        assert!(encoded.contains("\"requiredPorts\":[\"artifact\",\"vendor.telemetry\"]"));
        assert_eq!(
            serde_json::to_string(&extension_manifest).expect("stable manifest JSON"),
            encoded
        );
    }

    #[tokio::test]
    async fn installed_resources_quiesce_before_shutdown() {
        // Arrange
        struct Resource {
            events: Arc<Mutex<Vec<&'static str>>>,
        }

        impl ExtensionResourceOwner for Resource {
            fn name(&self) -> &'static str {
                "payments-pool"
            }

            fn quiesce(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
                let events = Arc::clone(&self.events);
                Box::pin(async move { events.lock().unwrap().push("quiesce") })
            }

            fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
                let events = Arc::clone(&self.events);
                Box::pin(async move { events.lock().unwrap().push("shutdown") })
            }
        }

        struct ResourceExtension {
            events: Arc<Mutex<Vec<&'static str>>>,
        }

        impl FlektorExtension for ResourceExtension {
            fn manifest(&self) -> ExtensionManifest {
                manifest()
            }

            fn register(&self, registry: &mut ExtensionRegistry<'_>) -> Result<(), ExtensionError> {
                registry.own_resource(Resource {
                    events: Arc::clone(&self.events),
                });
                registry.register_task(definition("ACME.PAYMENTS:CHARGE_CARD"))
            }
        }

        let events = Arc::new(Mutex::new(Vec::new()));
        let extension = ResourceExtension {
            events: Arc::clone(&events),
        };
        let registry = BuiltinRegistry::new();
        let installed =
            InstalledExtension::install(&extension, &registry, &RuntimePorts::default()).unwrap();

        // Act
        installed.graceful_shutdown().await;

        // Assert
        assert_eq!(*events.lock().unwrap(), vec!["quiesce", "shutdown"]);
    }

    #[test]
    fn manifest_metadata_modes_and_state_generation_boundaries_are_exposed() {
        // Arrange
        let extension_manifest = manifest();
        let grpc = ExtensionExecutionMode::Grpc;
        let decoded: ExtensionManifest = serde_json::from_value(json!({
            "name": "acme.payments",
            "version": "1.2.0",
            "authors": ["Acme"]
        }))
        .expect("manifest defaults");
        let registry = BuiltinRegistry::new();

        // Act
        let installed =
            InstalledExtension::install(&Extension, &registry, &RuntimePorts::default())
                .expect("installation");

        // Assert
        assert_eq!(extension_manifest.extension_id(), "acme.payments");
        assert_eq!(extension_manifest.api_version(), Version::init());
        assert!(ExtensionExecutionMode::InProcess.is_in_process());
        assert!(!ExtensionExecutionMode::InProcess.is_grpc());
        assert!(grpc.is_grpc());
        assert!(!grpc.is_in_process());
        assert_eq!(decoded.state_compat, ExtensionStateCompat::default());
        assert_eq!(decoded.execution_mode, ExtensionExecutionMode::InProcess);
        assert_eq!(installed.version(), Version::new(1, 2, 0));
        assert!(installed.accepts_state_generation(1));
        assert!(!installed.accepts_state_generation(0));
        assert!(!installed.accepts_state_generation(2));
        assert!(format!("{installed:?}").contains("acme.payments"));
    }

    #[test]
    fn manifest_validation_rejects_each_invalid_manifest_constraint() {
        // Arrange
        let mut manifests = Vec::new();
        let mut empty_name = manifest();
        empty_name.name.clear();
        manifests.push(empty_name);
        let mut missing_namespace = manifest();
        missing_namespace.name = "acme".into();
        manifests.push(missing_namespace);
        let mut uppercase_name = manifest();
        uppercase_name.name = "Acme.payments".into();
        manifests.push(uppercase_name);
        let mut leading_dot = manifest();
        leading_dot.name = ".acme.payments".into();
        manifests.push(leading_dot);
        let mut trailing_dot = manifest();
        trailing_dot.name = "acme.payments.".into();
        manifests.push(trailing_dot);
        let mut reserved_namespace = manifest();
        reserved_namespace.name = "flektor.payments".into();
        manifests.push(reserved_namespace);
        let mut invalid_version = manifest();
        invalid_version.version = "not-semver".into();
        manifests.push(invalid_version);
        let mut negative_writes = manifest();
        negative_writes.state_compat.writes = -1;
        manifests.push(negative_writes);
        let mut inverted_state_compat = manifest();
        inverted_state_compat.state_compat.min_reads = 2;
        manifests.push(inverted_state_compat);
        let mut empty_port = manifest();
        empty_port.required_ports.push(" ".into());
        manifests.push(empty_port);
        let mut empty_capability = manifest();
        empty_capability.capabilities.push("".into());
        manifests.push(empty_capability);
        let mut empty_permission = manifest();
        empty_permission.permissions.push(" ".into());
        manifests.push(empty_permission);

        // Act
        let results = manifests
            .iter()
            .map(ExtensionManifest::validate)
            .collect::<Vec<_>>();
        let mut invalid_port = manifest();
        invalid_port.required_ports.push(String::new());
        let invalid_port_result = invalid_port.typed_required_ports();

        // Assert
        assert!(
            results
                .iter()
                .all(|result| matches!(result, Err(ExtensionError::InvalidManifest(_))))
        );
        assert!(matches!(
            invalid_port_result,
            Err(ExtensionError::InvalidManifest(_))
        ));
    }

    #[test]
    fn registry_enforces_operator_namespaces_and_duplicate_registration() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let mut staged = ExtensionRegistry::new(&registry, manifest());

        // Act
        let outside = staged.register_task(definition("OTHER:CHARGE_CARD"));
        let first = staged.register_task(definition("ACME.PAYMENTS:CHARGE_CARD"));
        let pending_duplicate = staged.register_task(definition("acme.payments:charge_card"));

        let existing_registry = BuiltinRegistry::new();
        existing_registry
            .register_task(definition("ACME.PAYMENTS:CHARGE_CARD"))
            .expect("existing registration");
        let mut existing = ExtensionRegistry::new(&existing_registry, manifest());
        let existing_duplicate = existing.register_task(definition("ACME.PAYMENTS:CHARGE_CARD"));

        // Assert
        assert!(matches!(
            outside,
            Err(ExtensionError::OperatorOutsideNamespace(kind, namespace))
                if kind == "OTHER:CHARGE_CARD" && namespace == "acme.payments"
        ));
        assert!(first.is_ok());
        assert!(matches!(
            pending_duplicate,
            Err(ExtensionError::DuplicateOperator(kind)) if kind == "ACME.PAYMENTS:CHARGE_CARD"
        ));
        assert!(matches!(
            existing_duplicate,
            Err(ExtensionError::DuplicateOperator(kind)) if kind == "ACME.PAYMENTS:CHARGE_CARD"
        ));
    }

    #[test]
    fn installation_rejects_extensions_without_operators_and_propagates_registry_errors() {
        // Arrange
        struct EmptyExtension;
        impl FlektorExtension for EmptyExtension {
            fn manifest(&self) -> ExtensionManifest {
                manifest()
            }

            fn register(&self, _: &mut ExtensionRegistry<'_>) -> Result<(), ExtensionError> {
                Ok(())
            }
        }

        struct RejectingRegistry;
        impl OperatorRegistry for RejectingRegistry {
            fn register_task(&self, _: OperatorRegistration) -> Result<(), CoreError> {
                Ok(())
            }

            fn register_batch(&self, _: Vec<OperatorRegistration>) -> Result<(), CoreError> {
                Err(CoreError::Message {
                    message: "batch rejected".into(),
                })
            }

            fn contains_kind(&self, _: &str) -> bool {
                false
            }

            fn descriptor_for(&self, _: &str) -> Option<Arc<OperatorDescriptor>> {
                None
            }

            fn list_task_descriptors(&self) -> Vec<OperatorDescriptor> {
                Vec::new()
            }
        }

        // Act
        let empty_result = InstalledExtension::install(
            &EmptyExtension,
            &BuiltinRegistry::new(),
            &RuntimePorts::default(),
        );
        let rejected_result =
            InstalledExtension::install(&Extension, &RejectingRegistry, &RuntimePorts::default());

        // Assert
        assert!(matches!(
            empty_result,
            Err(ExtensionError::MissingOperator(_))
        ));
        assert!(matches!(
            rejected_result,
            Err(ExtensionError::Registry(CoreError::Message { message })) if message == "batch rejected"
        ));
    }
}

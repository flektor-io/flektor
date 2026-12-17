use crate::adapters::flow_control::StateBackedFlowControlStore;
use crate::adapters::plugin;
#[cfg(feature = "egress")]
use crate::adapters::tenant_egress_policy::{
    StateBackedTenantEgressPolicy, VolatileTenantEgressPolicy,
};
use crate::adapters::tenant_operator_authorization::{
    StateBackedTenantOperatorAuthorization, VolatileTenantOperatorAuthorization,
};
use crate::application::operators::{BuiltinOperators, OperatorCatalog};
#[cfg(feature = "egress")]
use crate::contracts::ports::TenantEgressPolicyPort;
#[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
use crate::contracts::ports::{CatalogEntry, ConnectorPackageRegistration, ImplementationState};
use crate::contracts::ports::{
    EffectClass, EffectDeclaration, HostConnectorExecutionCatalog,
    HostConnectorExecutionCatalogConnectorKey, HostJournaledOperation, NodeOperator,
    OperatorDescriptor, OperatorRegistration, RuntimePortSet, TenantOperatorAuthorizationPort,
};
#[cfg(feature = "host")]
use crate::contracts::ports::{
    ExternalExecutionJournalConnectorKey, ExternalExecutionReservationConnectorKey,
};
use crate::core_runtime::event_ingress::DurableEventBroker;
use crate::core_runtime::execution::SystemClock;
use crate::core_runtime::internal::InMemoryWorkflowCircuitBreakerStore;
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::internal::RuntimeEventDispatch;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Operation};
#[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
use crate::domain::state::{PackagePin, PinProvenance};
use crate::domain::utils::JsonMap;
use crate::engine_core::host::builder::HostBuilder;
use crate::engine_core::host::builder::remote_operation::RemoteOperationNode;
use crate::engine_core::host::config::BuiltinsConfig;
use crate::engine_core::host::host_state::Host;
use crate::engine_core::host::state::{HostState, OperationKind};
#[cfg(feature = "host")]
use crate::external_execution::{
    ExecutionStoreExternalExecutionJournalPort, FlowControlExternalExecutionReservationPort,
};
use crate::host::HostMode;
#[cfg(all(feature = "egress", not(target_arch = "wasm32")))]
use flektor_contracts::egress;
#[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
use flektor_host::plugin_manager::{PluginArtifactLane, VerifiedInstalledPlugin};
use serde_json::Value;
use std::collections::BTreeMap;
#[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
use std::collections::BTreeSet;
use std::sync::Arc;

struct ApprovedConnectorExecutionCatalog;

impl HostConnectorExecutionCatalog for ApprovedConnectorExecutionCatalog {
    fn journaled_operation(&self, operation: &str) -> Option<HostJournaledOperation> {
        let connector = match operation {
            "FLEKTOR.PYTHON:RUN" => "python",
            "FLEKTOR.SHELL:RUN" => "shell",
            "FLEKTOR.DOCKER:RUN" => "docker",
            "FLEKTOR.KUBERNETES:RUN" => "kubernetes",
            "FLEKTOR.SSH:RUN" | "FLEKTOR.SSH:SFTP" => "ssh",
            _ => return None,
        };
        Some(HostJournaledOperation { connector })
    }
}

impl HostBuilder {
    /// Resolves declared packages and port requirements into a host.
    pub fn build(self) -> Result<Host, CoreError> {
        let mut state = self.state;
        if state.mode == HostMode::InMemory && state.ports.workflow_circuit_breaker.is_none() {
            state.ports.workflow_circuit_breaker = Some(InMemoryWorkflowCircuitBreakerStore::new());
            state
                .declared_adapters
                .insert("workflow_circuit_breaker".into());
        }
        state
            .ports
            .insert_connector::<HostConnectorExecutionCatalogConnectorKey>(Arc::new(
                ApprovedConnectorExecutionCatalog,
            ));
        if state.ports.event_ingress.is_none()
            && let (Some(store), Some(queue)) = (state.store.clone(), state.jobs.clone())
        {
            let clock = state.clock.clone().unwrap_or_else(|| Arc::new(SystemClock));
            let broker =
                DurableEventBroker::new(store, queue, clock, state.ports.event_delivery.clone());
            state.ports.events = Some(broker.clone());
            state.ports.event_ingress = Some(broker);
            state.declared_adapters.insert("events".into());
            state.declared_adapters.insert("event_ingress".into());
        }
        if state.ports.flow_control.is_none()
            && let Some(state_store) = state.ports.state.clone()
        {
            state.ports.flow_control =
                Some(Arc::new(StateBackedFlowControlStore::new(state_store)));
            state.declared_adapters.insert("flow_control".into());
        }
        if state.ports.tenant_operator_authorization.is_none() {
            let authorization: Arc<dyn TenantOperatorAuthorizationPort> =
                match state.ports.state.clone() {
                    Some(state_store) => Arc::new(StateBackedTenantOperatorAuthorization::new(
                        state_store,
                        state.ports.tenant_default_organization.clone(),
                    )?),
                    None => Arc::new(VolatileTenantOperatorAuthorization::new(
                        state.ports.tenant_default_organization.clone(),
                    )?),
                };
            state.ports.tenant_operator_authorization = Some(authorization);
            state
                .declared_adapters
                .insert("tenant_operator_authorization".into());
        }
        #[cfg(feature = "egress")]
        if state.ports.tenant_egress_policy.is_none() {
            let policy = match state.ports.state.clone() {
                Some(state_store) => Arc::new(StateBackedTenantEgressPolicy::new(
                    state_store,
                    state.ports.tenant_default_organization.clone(),
                )?) as Arc<dyn TenantEgressPolicyPort>,
                None => Arc::new(VolatileTenantEgressPolicy::new(
                    state.ports.tenant_default_organization.clone(),
                )?) as Arc<dyn TenantEgressPolicyPort>,
            };
            state.ports.tenant_egress_policy = Some(policy);
            state
                .declared_adapters
                .insert("tenant_egress_policy".into());
        }
        #[cfg(feature = "host")]
        if let Some(flow_control) = state.ports.flow_control.clone() {
            state
                .ports
                .insert_connector::<ExternalExecutionReservationConnectorKey>(
                    FlowControlExternalExecutionReservationPort::new(flow_control),
                );
        }
        #[cfg(feature = "host")]
        if let Some(store) = state.store.clone() {
            state
                .ports
                .insert_connector::<ExternalExecutionJournalConnectorKey>(
                    ExecutionStoreExternalExecutionJournalPort::new(store),
                );
        }
        for remote_port in &state.remote_ports {
            remote_port
                .validate()
                .map_err(|_error| CoreError::Message {
                    message: format!("host build failed: {error}", error = "<redacted>"),
                })?;
        }
        let mut installed_packages = BTreeMap::new();
        for package in self.packages {
            package.validate().map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
            let manifest = package.manifest();
            state.package_manifests.push(manifest.clone());
            let package_key = format!("{}@{}", manifest.package_id, manifest.version);
            let fingerprint = package.catalog_fingerprint();
            if let Some(previous) = installed_packages.insert(package_key.clone(), fingerprint) {
                if previous != package.catalog_fingerprint() {
                    return Err(CoreError::Message {
                        message: format!(
                            "connector package {package_key} was declared with conflicting metadata"
                        ),
                    });
                }
                continue;
            }
            if package.is_core() {
                let builtins = self.builtins.clone().unwrap_or(BuiltinsConfig {
                    all: true,
                    kinds: Vec::new(),
                });
                state.builtins = Some(builtins.clone());
                Self::install_builtins(&mut state, &builtins)?;
            } else {
                plugin::install_connector_package(
                    package.as_ref(),
                    state.registry.as_operator_registry(),
                )?;
            }
        }
        #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
        let verified_connector_keys = self
            .verified_plugin_connectors
            .iter()
            .map(|(installed, _)| {
                format!(
                    "{}@{}",
                    installed.package().package_id,
                    installed.package().version
                )
            })
            .collect::<BTreeSet<_>>();
        #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
        for (installed, package) in self.verified_plugin_connectors {
            if installed.registry_id() == "local_unverified" {
                return Err(CoreError::InvalidCommand {
                    reason: "Host connector factory requires a package verified by a registry"
                        .into(),
                });
            }
            package.validate().map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
            let manifest = package.manifest();
            let package_key = format!("{}@{}", manifest.package_id, manifest.version);
            let descriptors = package
                .operators()
                .iter()
                .map(|definition| definition.descriptor.clone())
                .collect::<Vec<_>>();
            if manifest.package_id != installed.package().package_id
                || manifest.version != installed.package().version
                || descriptors != installed.manifest().operators
                || installed_packages.contains_key(&package_key)
            {
                return Err(CoreError::InvalidCommand {
                    reason: "verified connector factory identity conflicts with its package pin"
                        .into(),
                });
            }
            installed_packages.insert(package_key, package.catalog_fingerprint());
            state.package_manifests.push(manifest.clone());
            plugin::install_connector_package_with_pin(
                package.as_ref(),
                state.registry.as_operator_registry(),
                Some(Self::verified_package_pin(&installed)),
            )?;
        }
        #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
        for installed in self.verified_plugin_packages {
            let package_key = format!(
                "{}@{}",
                installed.package().package_id,
                installed.package().version
            );
            if verified_connector_keys.contains(&package_key) {
                continue;
            }
            if installed.registry_id() == "local_unverified" {
                return Err(CoreError::InvalidCommand {
                    reason: "Host plugin catalog requires a package verified by a registry".into(),
                });
            }
            let package_pin = Self::verified_package_pin(&installed);
            let catalog = installed
                .manifest()
                .operators
                .iter()
                .map(|descriptor| {
                    CatalogEntry::new(
                        plugin::descriptor_to_core(descriptor),
                        ImplementationState::Available,
                    )
                })
                .collect();
            state
                .registry
                .as_operator_registry()
                .register_package_with_catalog(
                    ConnectorPackageRegistration {
                        owner: installed.package().package_id.clone(),
                        operators: Vec::new(),
                        package_pin: Some(package_pin),
                    },
                    catalog,
                )?;
        }
        Self::install_endpoint_operations(&mut state)?;
        #[cfg(any(test, feature = "testing", feature = "protocol"))]
        {
            let event_dispatch =
                RuntimeEventDispatch::from_sink_configured(state.ports.event_sink.is_some());
            state.volatile_cleanup = state
                .volatile_cleanup
                .take()
                .and_then(Arc::into_inner)
                .filter(|cleanup| cleanup.is_bound_to(state.store.as_ref(), &state.ports))
                .map(|cleanup| Arc::new(cleanup.with_event_dispatch(event_dispatch)));
        }
        let missing_ports = Self::build_missing_ports(&state);
        if !missing_ports.is_empty() {
            return Err(CoreError::Message {
                message: format!(
                    "host build failed: missing runtime ports: {}",
                    missing_ports.join(", ")
                ),
            });
        }
        if !self.missing_adapters.is_empty() {
            let mut names = self.missing_adapters.into_iter().collect::<Vec<_>>();
            names.sort();
            return Err(CoreError::Message {
                message: format!(
                    "host build failed: missing adapter bindings: {}",
                    names.join(", ")
                ),
            });
        }
        #[cfg(all(feature = "egress", not(target_arch = "wasm32")))]
        egress::initialize_tls_provider().map_err(|_error| CoreError::Message {
            message: "host build failed: Rustls ring provider is unavailable".into(),
        })?;
        Ok(Host::new(state))
    }

    #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
    fn verified_package_pin(installed: &VerifiedInstalledPlugin) -> PackagePin {
        PackagePin {
            package_id: installed.package().package_id.clone(),
            version: installed.package().version.clone(),
            lane: match &installed.manifest().lane {
                PluginArtifactLane::Native => "native",
                PluginArtifactLane::Wasm => "wasm",
            }
            .into(),
            target_triple: Some(installed.package().target_triple.clone()),
            artifact_digest: installed.artifact_digest().to_owned(),
            descriptor_digest: installed.descriptor_digest().to_owned(),
            executable_digest: Some(installed.executable_digest().to_owned()),
            protocol: Some(installed.manifest().protocol_compatibility.clone()),
            permissions_hash: Some(installed.permissions_hash().to_owned()),
            provenance: Some(PinProvenance {
                registry_id: installed.registry_id().to_owned(),
                source_revision: installed.source_revision().to_owned(),
            }),
        }
    }

    fn install_builtins(state: &mut HostState, builtins: &BuiltinsConfig) -> Result<(), CoreError> {
        let registry = state.registry.as_operator_registry();
        if builtins.all {
            return BuiltinOperators::install_into(registry);
        }
        BuiltinOperators::install_kinds(registry, &builtins.kinds)
    }

    fn install_endpoint_operations(state: &mut HostState) -> Result<(), CoreError> {
        let mut registered = BTreeMap::<String, (String, Option<String>, u32)>::new();
        for binding in state.bindings.operations.clone() {
            let Some(name) = binding.name.clone() else {
                continue;
            };
            let OperationKind::Endpoint(endpoint) = binding.kind else {
                continue;
            };
            let kind = name.trim().to_ascii_uppercase();
            if kind.is_empty() {
                return Err(CoreError::Message {
                    message: "endpoint operator name must not be empty".into(),
                });
            }
            let kind = if OperatorDescriptor::is_namespaced_kind(&kind) {
                kind
            } else {
                format!("FLEKTOR.REMOTE:{kind}")
            };
            if let Some((previous_endpoint, previous_token, previous_version)) =
                registered.get(&kind)
            {
                if previous_endpoint == &endpoint
                    && previous_token == &binding.token
                    && *previous_version == binding.version.max(1)
                {
                    continue;
                }
                return Err(CoreError::Message {
                    message: format!(
                        "remote operator \"{kind}\" is bound more than once with different configuration"
                    ),
                });
            }
            registered.insert(
                kind.clone(),
                (
                    endpoint.clone(),
                    binding.token.clone(),
                    binding.version.max(1),
                ),
            );
            let descriptor = OperatorDescriptor {
                kind: kind.clone(),
                schema_version: binding.version as i32,
                label: name,
                description: "Versioned remote Flektor operator".into(),
                category: "remote".into(),
                icon: String::new(),
                config_schema: JsonMap::from_iter([(
                    "type".into(),
                    Value::String("object".into()),
                )]),
                output_schema: JsonMap::from_iter([(
                    "type".into(),
                    Value::String("object".into()),
                )]),
                graph_rules: JsonMap::new(),
                capabilities: Vec::new(),
                effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
                effect_variants: Default::default(),
                required_ports: Vec::new(),
                required_assets: Vec::new(),
            };
            let endpoint_operator = RemoteOperationNode {
                spec: NodeDefinition {
                    id: kind.clone(),
                    operation: Operation::Custom(kind.clone()),
                    type_declared: true,
                    ..Default::default()
                },
                endpoint,
                kind: kind.clone(),
                version: binding.version.max(1),
                token: binding.token,
            };
            let factory =
                Arc::new(move || Box::new(endpoint_operator.clone()) as Box<dyn NodeOperator>);
            state
                .registry
                .as_operator_registry()
                .register_task(OperatorRegistration {
                    descriptor,
                    factory,
                })?;
        }
        Ok(())
    }

    fn build_missing_ports(state: &HostState) -> Vec<String> {
        let mut required = RuntimePortSet::default();
        for document in &state.admitted {
            if let Ok(builtin) = BuiltinOperators::required_runtime_port_set_for(document) {
                for port in builtin.iter() {
                    required.insert(port.clone());
                }
            }
            if let Ok(catalog) = RuntimePortSet::required_runtime_port_set(
                document,
                &OperatorCatalog::new(state.registry.as_operator_registry()).descriptors(),
            ) {
                for port in catalog.iter() {
                    required.insert(port.clone());
                }
            }
        }
        state.ports.missing_required_ports(&required)
    }
}

#[cfg(test)]
mod execution_catalog_tests {
    use super::ApprovedConnectorExecutionCatalog;
    use crate::contracts::ports::HostConnectorExecutionCatalog;

    #[test]
    fn only_host_approved_external_operations_receive_journal_metadata() {
        let catalog = ApprovedConnectorExecutionCatalog;
        let approved = [
            ("FLEKTOR.PYTHON:RUN", "python"),
            ("FLEKTOR.SHELL:RUN", "shell"),
            ("FLEKTOR.DOCKER:RUN", "docker"),
            ("FLEKTOR.KUBERNETES:RUN", "kubernetes"),
            ("FLEKTOR.SSH:RUN", "ssh"),
            ("FLEKTOR.SSH:SFTP", "ssh"),
        ];

        for (operation, connector) in approved {
            assert_eq!(
                catalog
                    .journaled_operation(operation)
                    .map(|descriptor| descriptor.connector),
                Some(connector)
            );
        }
        assert!(catalog.journaled_operation("ACME.EXTERNAL:RUN").is_none());
    }
}

#[cfg(all(test, not(target_arch = "wasm32"), feature = "plugin-manager"))]
mod tests {
    use crate::core_runtime::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
    use crate::domain::context::ExecutionContext;
    use crate::domain::error::CoreError;
    use crate::domain::state::{
        ExecutionPins, ExecutionView, FeatureDecisionSnapshot, PackagePin, PinProvenance,
    };
    use crate::engine_core::host::FlektorRuntime;
    use crate::engine_core::host::builder::HostBuilder;
    use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
    use flektor_host::plugin_manager::{
        OperatorDescriptor, PluginArtifactLane, PluginError, PluginInstaller,
        PluginPackageManifest, PluginPermissions, PluginProvenance, PluginVersionRef,
        VerifiedInstalledPlugin, WasmPluginPackageInput,
    };
    use flektor_plugin_sdk::{
        BackendDescriptor, ConnectorOperatorDefinition, ConnectorPackageManifest, Invocation,
        OperatorError, OperatorHandler, OperatorOutput, StaticConnectorPackage,
    };
    use flektor_plugin_sdk::{ComponentExecutionPolicy, EffectClass, EffectDeclaration};
    use serde_json::json;
    use std::fs;
    use std::path::Path;
    use std::path::PathBuf as PathPathBuf;
    use std::sync::Arc;
    use std::{error::Error, io};
    use tempfile::TempDir;

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    struct TestConnectorHandler;

    #[async_trait::async_trait]
    impl OperatorHandler for TestConnectorHandler {
        async fn invoke(&self, _invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
            Ok(OperatorOutput::default())
        }
    }

    struct InstalledPluginFixture {
        installer: PluginInstaller,
        package: PluginVersionRef,
        verified: VerifiedInstalledPlugin,
        pin: PackagePin,
    }

    impl InstalledPluginFixture {
        fn new(root: &Path, registry_id: &str) -> TestResult<Self> {
            let component = root.join("component.wasm");
            fs::write(&component, b"verified component")?;
            let descriptor = OperatorDescriptor {
                kind: "ACME.FIXTURE:RUN".into(),
                schema_version: 1,
                config_schema: serde_json::from_value(json!({"type":"object"}))?,
                output_schema: serde_json::from_value(json!({"type":"object"}))?,
                effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                ..OperatorDescriptor::default()
            };
            let (manifest, files) =
                PluginPackageManifest::wasm_from_component(WasmPluginPackageInput {
                    package_id: "acme.fixture-package".into(),
                    version: "1.2.3".into(),
                    component: "fixture.wasm".into(),
                    component_path: component,
                    execution_profile: ComponentExecutionPolicy::Isolated,
                    engine_compatibility: ">=1.0.0".into(),
                    protocol_compatibility: ">=1.0.0".into(),
                    permissions: PluginPermissions::default(),
                    capabilities: Default::default(),
                    operators: vec![descriptor],
                    provenance: PluginProvenance::new(
                        "revision-1",
                        "https://example.invalid/acme/fixture",
                        "builder-1",
                    )?,
                })?;
            let package = PluginVersionRef::new(
                manifest.package_id.clone(),
                manifest.version.clone(),
                "wasm32-wasi",
            )?;
            let package_root = root.join(&package.package_id).join(&package.version);
            fs::create_dir_all(&package_root)?;
            for (path, bytes) in files {
                fs::write(package_root.join(path), bytes)?;
            }
            fs::write(
                package_root.join("manifest.json"),
                serde_json::to_vec(&manifest)?,
            )?;
            fs::write(
                root.join(&package.package_id).join(".registry.json"),
                json!({"schema":"flektor.plugin-install-origin/v1","registryId":registry_id})
                    .to_string(),
            )?;
            let metadata_root = root
                .join(".metadata")
                .join(&package.package_id)
                .join(&package.version);
            fs::create_dir_all(&metadata_root)?;
            fs::write(
                metadata_root.join("wasm32-wasi.json"),
                json!({
                    "schema":"flektor.plugin-install-metadata/v1",
                    "package":{
                        "packageId":package.package_id.clone(),
                        "version":package.version.clone(),
                        "targetTriple":package.target_triple.clone()
                    },
                    "artifactDigest":format!("sha256:{}", "a".repeat(64))
                })
                .to_string(),
            )?;

            let installer = PluginInstaller::new(root);
            let verified = installer.verified_installed_package(&package)?;
            let pin = PackagePin {
                package_id: package.package_id.clone(),
                version: package.version.clone(),
                lane: match manifest.lane {
                    PluginArtifactLane::Native => "native",
                    PluginArtifactLane::Wasm => "wasm",
                }
                .into(),
                target_triple: Some(package.target_triple.clone()),
                artifact_digest: verified.artifact_digest().to_owned(),
                descriptor_digest: verified.descriptor_digest().to_owned(),
                executable_digest: Some(verified.executable_digest().to_owned()),
                protocol: Some(manifest.protocol_compatibility.clone()),
                permissions_hash: Some(verified.permissions_hash().to_owned()),
                provenance: Some(PinProvenance {
                    registry_id: verified.registry_id().to_owned(),
                    source_revision: verified.source_revision().to_owned(),
                }),
            };
            Ok(Self {
                installer,
                package,
                verified,
                pin,
            })
        }

        fn path(&self, root: &Path) -> PathPathBuf {
            root.join(&self.package.package_id)
                .join(&self.package.version)
        }
    }

    fn fixture() -> TestResult<(TempDir, InstalledPluginFixture)> {
        fixture_with_registry("registry-test")
    }

    fn fixture_with_registry(registry_id: &str) -> TestResult<(TempDir, InstalledPluginFixture)> {
        let root = tempfile::tempdir()?;
        let plugin = InstalledPluginFixture::new(root.path(), registry_id)?;
        Ok((root, plugin))
    }

    fn execution_view(package: &PackagePin) -> TestResult<ExecutionView> {
        let mut pins = ExecutionPins::default();
        pins.packages
            .insert(package.package_id.clone(), package.clone());
        let feature_decision_snapshot = serde_json::to_value(FeatureDecisionSnapshot::empty())?;
        let metadata = serde_json::to_value(ExecutionContext::default())?;
        let pins = serde_json::to_value(pins)?;
        Ok(serde_json::from_value(json!({
            "schema_version": 1,
            "execution":{"executionId":"execution-1","runId":"run-0"},
            "event":{},
            "context":{},
            "feature_decision_catalog_digest":FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot":feature_decision_snapshot,
            "metadata":metadata,
            "state":{},
            "status":"running",
            "revision":1,
            "pending_invocations":{},
            "pins":pins,
            "timeline":[],
            "nodes":{}
        }))?)
    }

    #[test]
    fn host_catalog_registers_the_verified_package_pin_and_descriptors() -> TestResult {
        // Arrange
        let (_root, plugin) = fixture()?;

        // Act
        let host = HostBuilder::new()
            .verified_plugin_package(plugin.verified.clone())
            .build()?;
        let registry = host.registry();
        let operator_registry = registry.as_operator_registry();
        let pin = operator_registry
            .package_pin_for("ACME.FIXTURE:RUN")
            .ok_or_else(|| io::Error::other("registered package pin is missing"))?;

        // Assert
        assert_eq!(pin, plugin.pin);
        assert!(
            operator_registry
                .descriptor_for("ACME.FIXTURE:RUN")
                .is_some()
        );
        assert!(registry.lookup("ACME.FIXTURE:RUN").is_none());
        Ok(())
    }

    #[test]
    fn host_installs_verified_connector_factory_with_its_package_pin() -> TestResult {
        // Arrange
        let (_root, plugin) = fixture()?;
        let manifest = ConnectorPackageManifest::new(
            plugin.package.package_id.clone(),
            "acme.fixture",
            plugin.package.version.clone(),
        );
        let operators = plugin
            .verified
            .manifest()
            .operators
            .iter()
            .cloned()
            .map(|descriptor| {
                ConnectorOperatorDefinition::new(
                    descriptor,
                    Arc::new(|_| Ok(())),
                    Some(Arc::new(TestConnectorHandler)),
                    vec![BackendDescriptor::InProcess],
                )
            })
            .collect();
        let connector = StaticConnectorPackage::new(manifest, operators);

        // Act
        let host = HostBuilder::new()
            .verified_plugin_connector(plugin.verified.clone(), Box::new(connector))
            .build()?;
        let registry = host.registry();
        let operator_registry = registry.as_operator_registry();

        // Assert
        assert_eq!(
            operator_registry.package_pin_for("ACME.FIXTURE:RUN"),
            Some(plugin.pin)
        );
        assert!(registry.lookup("ACME.FIXTURE:RUN").is_some());
        Ok(())
    }

    #[test]
    fn host_catalog_rejects_local_unverified_packages() -> TestResult {
        // Arrange
        let (_root, plugin) = fixture_with_registry("local_unverified")?;
        let builder = HostBuilder::new().verified_plugin_package(plugin.verified);

        // Act
        let error = builder
            .build()
            .err()
            .ok_or_else(|| io::Error::other("unverified origin was accepted"))?;

        // Assert
        assert!(matches!(
            error,
            CoreError::InvalidCommand { reason: message }
                if message.contains("verified by a registry")
        ));
        Ok(())
    }

    #[tokio::test]
    async fn host_uninstall_refuses_a_package_with_an_active_execution_pin() -> TestResult {
        // Arrange
        let (root, plugin) = fixture()?;
        let queue = VolatileJobQueue::new(8);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        store.restore_view(execution_view(&plugin.pin)?)?;
        let host = HostBuilder::in_memory_with(queue, store)
            .verified_plugin_package(plugin.verified.clone())
            .build()?;
        let runtime = FlektorRuntime::from_host(host)?;
        let package_path = plugin.path(root.path());

        // Act
        let result = runtime
            .uninstall_plugin_package(plugin.installer, plugin.package)
            .await;
        let error = match result {
            Err(error) => error,
            Ok(()) => {
                return Err(io::Error::other("active package pin did not block uninstall").into());
            }
        };

        // Assert
        assert!(matches!(
            error,
            PluginError::PackagePinned {
                active_executions: 1,
                ..
            }
        ));
        assert!(package_path.exists());
        Ok(())
    }

    #[tokio::test]
    async fn host_uninstall_fails_closed_without_a_connected_execution_store() -> TestResult {
        // Arrange
        let (root, plugin) = fixture()?;
        let host = HostBuilder::new()
            .verified_plugin_package(plugin.verified.clone())
            .build()?;
        let runtime = FlektorRuntime::from_host(host)?;
        let package_path = plugin.path(root.path());

        // Act
        let result = runtime
            .uninstall_plugin_package(plugin.installer, plugin.package)
            .await;
        let error = match result {
            Err(error) => error,
            Ok(()) => {
                return Err(
                    io::Error::other("missing execution store did not block uninstall").into(),
                );
            }
        };

        // Assert
        assert!(matches!(error, PluginError::PinUsageUnavailable));
        assert!(package_path.exists());
        Ok(())
    }

    #[tokio::test]
    async fn host_uninstalls_a_verified_package_when_no_active_execution_pins_it() -> TestResult {
        // Arrange
        let (root, plugin) = fixture()?;
        let queue = VolatileJobQueue::new(8);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let host = HostBuilder::in_memory_with(queue, store)
            .verified_plugin_package(plugin.verified.clone())
            .build()?;
        let runtime = FlektorRuntime::from_host(host)?;
        let package_path = plugin.path(root.path());

        // Act
        runtime
            .uninstall_plugin_package(plugin.installer, plugin.package)
            .await?;

        // Assert
        assert!(!package_path.exists());
        Ok(())
    }

    #[tokio::test]
    async fn host_uninstall_preserves_a_package_with_a_legacy_execution_pin() -> TestResult {
        // Arrange
        let (root, plugin) = fixture()?;
        let mut legacy_pin = plugin.pin.clone();
        legacy_pin.version = "1".into();
        legacy_pin.target_triple = None;
        legacy_pin.artifact_digest = format!("sha256:{}", "b".repeat(64));
        legacy_pin.descriptor_digest = legacy_pin.artifact_digest.clone();
        let queue = VolatileJobQueue::new(8);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        store.restore_view(execution_view(&legacy_pin)?)?;
        let host = HostBuilder::in_memory_with(queue, store)
            .verified_plugin_package(plugin.verified.clone())
            .build()?;
        let runtime = FlektorRuntime::from_host(host)?;
        let package_path = plugin.path(root.path());

        // Act
        let result = runtime
            .uninstall_plugin_package(plugin.installer, plugin.package)
            .await;
        let error = match result {
            Err(error) => error,
            Ok(()) => {
                return Err(io::Error::other("legacy package pin did not block uninstall").into());
            }
        };

        // Assert
        assert!(matches!(error, PluginError::PackagePinned { .. }));
        assert!(package_path.exists());
        Ok(())
    }
}

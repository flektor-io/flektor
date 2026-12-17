use super::*;
use flektor_contracts::ports::{EffectClass, EffectDeclaration};
use serde_json::json;

struct VerifiedPackageFixture {
    registry: Arc<BuiltinRegistry>,
}

impl VerifiedPackageFixture {
    fn new() -> Self {
        Self {
            registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        }
    }

    fn pin(version: &str) -> PackagePin {
        PackagePin {
            package_id: "acme.transform".into(),
            version: version.into(),
            lane: "wasm".into(),
            target_triple: Some("wasm32-wasi".into()),
            artifact_digest: format!("sha256:{}", "a".repeat(64)),
            descriptor_digest: format!("sha256:{}", "b".repeat(64)),
            executable_digest: Some(format!("sha256:{}", "c".repeat(64))),
            protocol: Some("flektor.plugin.v1".into()),
            permissions_hash: Some(format!("sha256:{}", "d".repeat(64))),
            provenance: Some(PinProvenance {
                registry_id: "registry-a".into(),
                source_revision: "revision-a".into(),
            }),
        }
    }

    fn register(&self, version: &str) {
        self.register_descriptor(
            version,
            OperatorDescriptor {
                kind: "ACME.TRANSFORM:RUN".into(),
                schema_version: 2,
                effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
                ..OperatorDescriptor::default()
            },
        );
    }

    fn register_descriptor(&self, version: &str, descriptor: OperatorDescriptor) {
        self.registry
            .register_package(ConnectorPackageRegistration {
                owner: "acme.transform".into(),
                operators: vec![OperatorRegistration {
                    descriptor,
                    factory: self.registry.lookup("MAPPING").expect("mapping factory"),
                }],
                package_pin: Some(Self::pin(version)),
            })
            .expect("verified package registration");
    }

    fn workflow(id: &str) -> WorkflowDocument {
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: id.into(),
                entry: vec!["transform".into()],
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "transform".into(),
                operation: Operation::Custom("ACME.TRANSFORM:RUN".into()),
                ..NodeDefinition::default()
            }],
        )
    }
}

#[test]
fn execution_pins_capture_verified_package_metadata() {
    // Arrange
    let fixture = VerifiedPackageFixture::new();
    fixture.register("2.1.0");
    let expected_pin = VerifiedPackageFixture::pin("2.1.0");
    let definition = VerifiedPackageFixture::workflow("verified-package-pins");

    // Act
    let pins = ExecutionPinPlanner::new(fixture.registry.as_ref(), None)
        .for_definition(&definition)
        .expect("pins");
    let (migration_pins, blockers) = ExecutionPinPlanner::new(fixture.registry.as_ref(), None)
        .for_migration_target(&definition)
        .expect("migration target pins");

    // Assert
    assert_eq!(pins.packages.get("acme.transform"), Some(&expected_pin));
    let operator = pins
        .operators
        .get("ACME.TRANSFORM:RUN")
        .expect("operator pin");
    assert_eq!(operator.origin, Some(OperatorPinOrigin::Plugin));
    assert_eq!(operator.package_id.as_deref(), Some("acme.transform"));
    assert_eq!(operator.descriptor_version, "2");
    assert_eq!(operator.lane, "wasm");
    assert!(blockers.is_empty());
    assert_eq!(
        migration_pins.packages.get("acme.transform"),
        Some(&expected_pin)
    );
}

#[tokio::test]
async fn changing_verified_package_version_with_equal_operator_identity_is_compatible() {
    // Arrange
    let fixture = VerifiedPackageFixture::new();
    fixture.register("2.1.0");
    let queue = VolatileJobQueue::new(8);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: fixture.registry.clone(),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "verified-package-pin-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            VerifiedPackageFixture::workflow("verified-package-pin-validation"),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("execution view");
    fixture
        .registry
        .unregister_owner("acme.transform")
        .expect("remove old package");
    fixture.register("2.1.1");

    // Act
    let validation = engine.validate_execution_pins(&view).await;

    // Assert
    assert!(
        validation.is_ok(),
        "same-identity package upgrade is compatible"
    );
}

#[tokio::test]
async fn changing_graph_rules_does_not_change_execution_pin_identity() {
    // Arrange
    let fixture = VerifiedPackageFixture::new();
    fixture.register("2.1.0");
    let queue = VolatileJobQueue::new(8);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: fixture.registry.clone(),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "data-retry-pin-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            VerifiedPackageFixture::workflow("data-retry-pin-validation"),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("execution view");
    fixture
        .registry
        .unregister_owner("acme.transform")
        .expect("remove old package");
    fixture.register_descriptor(
        "2.1.0",
        OperatorDescriptor {
            kind: "ACME.TRANSFORM:RUN".into(),
            schema_version: 2,
            graph_rules: json!({"terminal": false})
                .as_object()
                .expect("object graph rules")
                .clone(),
            effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
            ..OperatorDescriptor::default()
        },
    );

    // Act
    let validation = engine.validate_execution_pins(&view).await;

    // Assert
    assert!(
        validation.is_ok(),
        "graph rules do not change runtime identity"
    );
}

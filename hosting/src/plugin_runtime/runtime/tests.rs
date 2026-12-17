use crate::plugin_runtime::runtime::{
    Arc, BTreeMap, DispatchRunner, InProcessRunner, InvocationRunner, MissingHandler,
    PackageRuntime, RuntimeError, SidecarRunner, SidecarTransport, WasmExecutor, WasmRunner,
    async_trait,
};
use flektor_plugin_sdk::{
    BackendDescriptor, ConnectorOperatorDefinition, ConnectorServices, ExecutionMode,
};
use flektor_plugin_sdk::{
    ConnectorPackageManifest, EffectClass, EffectDeclaration, Invocation, OperatorDescriptor,
    OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration, PayloadBounds,
    StaticConnectorPackage,
};

struct Echo;

struct Prefix(&'static str);

struct HostContextProbe;

#[async_trait]
impl OperatorHandler for Prefix {
    async fn invoke(&self, _invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Ok(OperatorOutput {
            output: serde_json::json!({"operator": self.0}),
            ..Default::default()
        })
    }
}

#[async_trait]
impl OperatorHandler for HostContextProbe {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Ok(OperatorOutput {
            output: serde_json::json!({
                "hasHostContext": invocation.services.host_context.is_some()
            }),
            ..Default::default()
        })
    }
}

struct Sidecar;

#[async_trait]
impl SidecarTransport for Sidecar {
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Ok(OperatorOutput {
            output: invocation.input,
            ..Default::default()
        })
    }
}

struct Wasm;

#[async_trait]
impl WasmExecutor for Wasm {
    async fn execute(&self, _invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Ok(OperatorOutput {
            output: serde_json::json!({"wasm": true}),
            ..Default::default()
        })
    }
}

#[async_trait]
impl OperatorHandler for Echo {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Ok(OperatorOutput {
            output: invocation.input,
            ..Default::default()
        })
    }
}

fn package() -> StaticConnectorPackage {
    package_with_bounds(PayloadBounds::default())
}

fn package_with_bounds(payload_bounds: PayloadBounds) -> StaticConnectorPackage {
    let descriptor = OperatorDescriptor {
        kind: "ACME.TEST:ECHO".into(),
        schema_version: 1,
        label: "Echo".into(),
        description: "Echoes input".into(),
        category: "test".into(),
        config_schema: serde_json::json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: serde_json::json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: serde_json::json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        payload_bounds,
        effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
        ..Default::default()
    };
    StaticConnectorPackage::new(
        ConnectorPackageManifest::new("acme.test", "acme.test", "1.0.0"),
        vec![ConnectorOperatorDefinition::in_process(
            OperatorRegistration::new(descriptor, Arc::new(Echo)),
        )],
    )
}

#[tokio::test]
async fn in_process_runtime_dispatches_registered_operator() {
    // Arrange
    let package = package();
    let runtime = PackageRuntime::in_process(&package).expect("runtime");
    // Act
    let output = runtime
        .execute(Invocation {
            operation_kind: "acme.test:echo".into(),
            input: serde_json::json!({"ok":true}),
            ..Invocation::default()
        })
        .await
        .expect("output");
    // Assert
    assert_eq!(output.output, serde_json::json!({"ok":true}));
}

#[tokio::test]
async fn runtime_rejects_unknown_operator_and_large_payload() {
    // Arrange
    let package = package();
    let runtime = PackageRuntime::in_process(&package).expect("runtime");
    // Act
    assert!(matches!(
        runtime
            .execute(Invocation {
                operation_kind: "ACME.TEST:MISSING".into(),
                ..Invocation::default()
            })
            .await,
        Err(RuntimeError::OperatorNotRegistered(_))
    ));
    let runner =
        PackageRuntime::with_runner(&package, Arc::new(InProcessRunner::new(Arc::new(Echo))), 1)
            .expect("runtime");
    assert!(matches!(
        runner
            .execute(Invocation {
                operation_kind: "ACME.TEST:ECHO".into(),
                input: serde_json::json!({"payload":"too large"}),
                ..Invocation::default()
            })
            .await,
        Err(RuntimeError::PayloadLimit)
    ));
    // Assert
}

#[tokio::test]
async fn package_runtime_enforces_descriptor_input_and_output_bounds_at_the_limit() {
    let expected_output = OperatorOutput {
        output: serde_json::json!(1),
        ..Default::default()
    };
    let serialized_output = serde_json::to_vec(&expected_output).expect("serialize output");
    let input_bounds = PayloadBounds {
        inline_max_bytes: 1,
        total_output_max_bytes: serialized_output.len() as u64,
        ..PayloadBounds::default()
    };
    let runtime =
        PackageRuntime::in_process(&package_with_bounds(input_bounds)).expect("bounded package");

    let at_input_limit = runtime
        .execute(Invocation {
            operation_kind: "ACME.TEST:ECHO".into(),
            input: serde_json::json!(1),
            ..Default::default()
        })
        .await
        .expect("input and output exactly meet their bounds");
    assert_eq!(at_input_limit, expected_output);
    assert!(matches!(
        runtime
            .execute(Invocation {
                operation_kind: "ACME.TEST:ECHO".into(),
                input: serde_json::json!(10),
                ..Default::default()
            })
            .await,
        Err(RuntimeError::PayloadLimit)
    ));

    let output_bounds = PayloadBounds {
        inline_max_bytes: 1,
        total_output_max_bytes: serialized_output.len() as u64 - 1,
        ..PayloadBounds::default()
    };
    let output_limited = PackageRuntime::in_process(&package_with_bounds(output_bounds))
        .expect("output-limited package");
    assert!(matches!(
        output_limited
            .execute(Invocation {
                operation_kind: "ACME.TEST:ECHO".into(),
                input: serde_json::json!(1),
                ..Default::default()
            })
            .await,
        Err(RuntimeError::PayloadLimit)
    ));
}

#[tokio::test]
async fn runners_propagate_execution_health_shutdown_and_cancellation() {
    // Arrange
    let invocation = Invocation {
        operation_kind: "ACME.TEST:ECHO".into(),
        input: serde_json::json!({"ok": true}),
        ..Invocation::default()
    };
    // Act
    let in_process = InProcessRunner::new(Arc::new(Echo));
    assert!(in_process.execute(invocation.clone()).await.is_ok());

    let cancelled = Invocation {
        services: {
            let services = ConnectorServices::default();
            services.cancellation.cancel();
            services
        },
        ..invocation.clone()
    };
    assert_eq!(
        in_process.execute(cancelled).await.unwrap_err().code,
        "FLEKTOR.OPERATOR.CANCELLED"
    );

    let sidecar = SidecarRunner::new(Arc::new(Sidecar));
    assert_eq!(
        sidecar.execute(invocation.clone()).await.unwrap().output,
        invocation.input
    );
    assert!(sidecar.health().await.is_ok());
    assert!(sidecar.shutdown().await.is_ok());

    let wasm = WasmRunner::new(Arc::new(Wasm));
    assert_eq!(
        wasm.execute(invocation.clone()).await.unwrap().output,
        serde_json::json!({"wasm": true})
    );
    assert!(wasm.health().await.is_ok());
    assert!(wasm.shutdown().await.is_ok());

    let runtime = PackageRuntime::in_process(&package()).unwrap();
    assert_eq!(runtime.default_operator_kind(), Some("ACME.TEST:ECHO"));
    assert!(runtime.health().await.is_ok());
    assert!(runtime.shutdown().await.is_ok());
    // Assert
}

#[tokio::test]
async fn package_runtime_handles_multiple_operators_and_missing_backends() {
    // Arrange
    let mut manifest = ConnectorPackageManifest::new("acme.test", "acme.test", "1.0.0");
    manifest.execution_modes.insert(ExecutionMode::Grpc);
    let package = StaticConnectorPackage::new(
        manifest,
        vec![
            ConnectorOperatorDefinition::in_process(OperatorRegistration::new(
                OperatorDescriptor {
                    kind: "ACME.TEST:FIRST".into(),
                    schema_version: 1,
                    config_schema: serde_json::json!({"type":"object"})
                        .as_object()
                        .cloned()
                        .unwrap(),
                    output_schema: serde_json::json!({"type":"object"})
                        .as_object()
                        .cloned()
                        .unwrap(),
                    effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                    ..Default::default()
                },
                Arc::new(Prefix("first")),
            )),
            ConnectorOperatorDefinition::new(
                OperatorDescriptor {
                    kind: "ACME.TEST:REMOTE".into(),
                    schema_version: 1,
                    config_schema: serde_json::json!({"type":"object"})
                        .as_object()
                        .cloned()
                        .unwrap(),
                    output_schema: serde_json::json!({"type":"object"})
                        .as_object()
                        .cloned()
                        .unwrap(),
                    effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                    ..Default::default()
                },
                Arc::new(|_| Ok(())),
                None,
                vec![BackendDescriptor::Grpc {
                    artifact: "artifact".into(),
                }],
            ),
        ],
    );
    // Act
    assert!(PackageRuntime::in_process(&package).is_err());
    let runtime = PackageRuntime::with_runner(
        &package,
        Arc::new(InProcessRunner::new(Arc::new(Prefix("runner")))),
        1024,
    )
    .unwrap();
    let output = runtime
        .execute(Invocation {
            operation_kind: " acme.test:first ".into(),
            ..Invocation::default()
        })
        .await
        .unwrap();
    assert_eq!(output.output, serde_json::json!({"operator": "runner"}));
    assert_eq!(runtime.default_operator_kind(), Some("ACME.TEST:FIRST"));
    assert_eq!(
        MissingHandler
            .invoke(Invocation::default())
            .await
            .unwrap_err()
            .code,
        "OPERATOR_UNAVAILABLE"
    );

    let dispatch = DispatchRunner {
        operators: BTreeMap::from([(
            String::from("ACME.TEST:FIRST"),
            Arc::new(Prefix("first")) as Arc<dyn OperatorHandler>,
        )]),
    };
    let error = dispatch
        .execute(Invocation {
            operation_kind: "ACME.TEST:MISSING".into(),
            ..Invocation::default()
        })
        .await
        .unwrap_err();
    // Assert
    assert_eq!(error.code, "OPERATOR_UNAVAILABLE");
}

#[tokio::test]
async fn package_runtime_injects_opaque_host_context_without_inspecting_it() {
    // Arrange
    let runtime = PackageRuntime::with_runner(
        &package(),
        Arc::new(InProcessRunner::new(Arc::new(HostContextProbe))),
        1024,
    )
    .unwrap()
    .with_host_context(Arc::new("native host"));

    // Act
    let output = runtime
        .execute(Invocation {
            operation_kind: "ACME.TEST:ECHO".into(),
            ..Invocation::default()
        })
        .await
        .unwrap();

    // Assert
    assert_eq!(output.output, serde_json::json!({"hasHostContext": true}));
}

#[test]
fn package_runtime_rejects_invalid_and_empty_packages() {
    // Arrange
    let empty = StaticConnectorPackage::new(
        ConnectorPackageManifest::new("acme.test", "acme.test", "1.0.0"),
        Vec::new(),
    );
    // Act
    assert!(
        matches!(PackageRuntime::in_process(&empty), Err(RuntimeError::OperatorNotRegistered(kind)) if kind == "<empty package>")
    );

    let invalid = StaticConnectorPackage::new(
        ConnectorPackageManifest::new("acme.test", "wrong", "1.0.0"),
        Vec::new(),
    );
    // Assert
    assert!(matches!(
        PackageRuntime::in_process(&invalid),
        Err(RuntimeError::InvalidPackage(_))
    ));
}

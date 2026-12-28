use futures::executor::block_on as ExecutorBlockOn;
use std::sync::Arc;

use crate::plugins::operators::{
    DynOperator, ExecutionMode, FlektorRuntimeOperators, Operator, OperatorBackendCandidate,
    OperatorContext, OperatorError, OperatorInput, OperatorManifest, OperatorOutput,
    OperatorPackage, OperatorRegistry, OperatorSelectionRequest, select_backend,
};
use crate::runtime::FlektorRuntime;
use flektor_contracts::ports::{EffectClass, EffectDeclaration};
use flektor_host::host::RuntimeConfig;
#[cfg(feature = "plugins")]
use flektor_sdk::plugins::api::{BackendDescriptor, ConnectorPackage};
use futures::future::BoxFuture;
use serde_json::Value;
use sha2::{Digest, Sha256};

struct Uppercase;

impl Operator for Uppercase {
    const KIND: &'static str = "ACME.TEXT:UPPERCASE";
    type Input = String;
    type Output = String;

    fn manifest() -> OperatorManifest {
        OperatorManifest {
            kind: Self::KIND.into(),
            version: 1,
            execution_modes: vec![ExecutionMode::Embedded],
            compatible_backends: vec!["embedded_native".into()],
            effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
            input_schema: serde_json::json!({"type": "string"}),
            output_schema: serde_json::json!({"type": "string"}),
            ..Default::default()
        }
    }

    fn execute<'a>(
        &'a self,
        input: OperatorInput<Self::Input>,
        _context: OperatorContext,
    ) -> BoxFuture<'a, Result<OperatorOutput<Self::Output>, OperatorError>> {
        Box::pin(async move { Ok(OperatorOutput::new(input.value.to_uppercase())) })
    }
}

#[test]
fn blanket_dyn_operator_round_trips_structured_json() {
    // Arrange
    let operator: Arc<dyn DynOperator> = Arc::new(Uppercase);

    // Act
    let output = ExecutorBlockOn(operator.execute(
        OperatorInput {
            value: Value::String("flektor".into()),
        },
        OperatorContext {
            invocation_id: "inv-1".into(),
            ..Default::default()
        },
    ))
    .expect("operator output");

    // Assert
    assert_eq!(output.value, Value::String("FLEKTOR".into()));
    assert_eq!(operator.kind(), Uppercase::KIND);
}

#[test]
fn manifest_rejects_reserved_namespace_and_missing_mode() {
    // Arrange
    let mut manifest = <Uppercase as Operator>::manifest();

    // Act
    manifest.kind = "FLEKTOR.TEXT:UPPERCASE".into();
    let reserved_error = manifest.validate().unwrap_err();
    manifest.kind = Uppercase::KIND.into();
    manifest.execution_modes.clear();
    let missing_mode_result = manifest.validate();

    // Assert
    assert_eq!(reserved_error.code, "INVALID_MANIFEST");
    assert!(missing_mode_result.is_err());
}

#[test]
fn registry_rejects_duplicate_kind_and_version() {
    // Arrange
    let mut registry = OperatorRegistry::default();

    // Act
    registry.register(Uppercase).expect("first registration");
    let error = registry.register(Uppercase).unwrap_err();

    // Assert
    assert_eq!(error.code, "OPERATOR_COLLISION");
    assert!(registry.get(Uppercase::KIND, 1).is_some());
}

#[test]
fn selector_applies_restrictions_security_artifact_availability_then_preference() {
    // Arrange
    let manifest = <Uppercase as Operator>::manifest();
    let candidates = vec![
        OperatorBackendCandidate {
            kind: Uppercase::KIND.into(),
            version: 1,
            backend: "embedded_native".into(),
            artifact_digest: None,
            trusted: false,
            artifact_verified: true,
            available: true,
        },
        OperatorBackendCandidate {
            kind: Uppercase::KIND.into(),
            version: 1,
            backend: "embedded_native".into(),
            artifact_digest: None,
            trusted: true,
            artifact_verified: false,
            available: true,
        },
        OperatorBackendCandidate {
            kind: Uppercase::KIND.into(),
            version: 1,
            backend: "embedded_native".into(),
            artifact_digest: None,
            trusted: true,
            artifact_verified: true,
            available: true,
        },
    ];
    let request = OperatorSelectionRequest {
        kind: Uppercase::KIND.into(),
        version: 1,
        execution_mode: Some(ExecutionMode::Embedded),
        preferred_backends: vec!["embedded_native".into()],
        require_trusted: true,
        require_verified_artifact: true,
    };

    // Act
    let selected = select_backend(&request, &manifest, &candidates).expect("backend");

    // Assert
    assert!(selected.trusted);
    assert!(selected.artifact_verified);
    assert!(selected.available);
}

#[test]
fn selector_fails_before_execution_when_no_backend_is_available() {
    // Arrange
    let manifest = <Uppercase as Operator>::manifest();
    let request = OperatorSelectionRequest {
        kind: Uppercase::KIND.into(),
        version: 1,
        execution_mode: None,
        preferred_backends: Vec::new(),
        require_trusted: false,
        require_verified_artifact: false,
    };

    // Act
    let error = select_backend(&request, &manifest, &[]).unwrap_err();

    // Assert
    assert_eq!(error.code, "OPERATOR_UNAVAILABLE");
}

#[test]
fn rust_operator_registration_uses_the_existing_host_registry() {
    // Arrange
    let mut runtime = FlektorRuntime::create(RuntimeConfig::test()).expect("runtime");

    // Act
    OperatorPackage::builder(Uppercase)
        .mode(ExecutionMode::Embedded)
        .register_into(&mut runtime)
        .expect("registration");

    // Assert
    assert!(runtime.host().registry().contains_kind(Uppercase::KIND));
    assert!(runtime.register_operator(Uppercase).is_err());
}

#[test]
fn package_digest_is_verified_before_use() {
    // Arrange
    let artifact = b"operator".to_vec();
    let mut manifest = <Uppercase as Operator>::manifest();
    manifest.artifact_digest = Some(format!("sha256:{}", hex::encode(Sha256::digest(&artifact))));
    let package = OperatorPackage { manifest, artifact };

    // Act
    let result = package.validate();

    // Assert
    result.expect("digest");
}

#[test]
fn shared_manifest_fixture_round_trips_the_nested_artifact_shape() {
    // Arrange
    let manifest: OperatorManifest = serde_json::from_str(
        r#"{
  "kind": "ACME.EXAMPLE:OPERATOR",
  "version": 1,
  "executionModes": ["embedded"],
  "compatibleBackends": ["rust"],
  "capabilities": [],
  "requiredPorts": [],
  "effect": {"class": "pure"},
  "inputSchema": {"type": "object"},
  "outputSchema": {"type": "object"},
  "artifact": {
    "format": "wasm",
    "digest": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }
}"#,
    )
    .expect("manifest fixture");

    // Act
    let validation = manifest.validate();
    let digest = manifest.artifact_digest();

    // Assert
    validation.expect("manifest");
    assert_eq!(
        digest,
        Some("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    );
}

#[cfg(feature = "plugins")]
#[test]
fn typed_manifest_adapts_to_the_connector_package_contract() {
    // Arrange
    let manifest = <Uppercase as Operator>::manifest();

    // Act
    let package = manifest.connector_package().expect("connector package");

    // Assert
    assert!(package.validate().is_ok());
    assert!(package.operators()[0].in_process.is_none());
    assert!(matches!(
        package.operators()[0].backends.first(),
        Some(BackendDescriptor::External { .. })
    ));
}

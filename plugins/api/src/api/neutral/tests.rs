use super::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL,
    CAPABILITY_REQUEST_SCHEMA_DIGEST, CapabilityDescriptor, CapabilityProviderCatalog,
    CapabilityProviderIdentity, CapabilityRequirement, CapabilitySecretMode,
    HTTP_GRAPHQL_CAPABILITY, HTTP_GRAPHQL_REQUEST_SCHEMA_DIGEST, HTTP_REQUEST_CAPABILITY,
    HTTP_REQUEST_REQUEST_SCHEMA_DIGEST, HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST,
    MESSAGING_ACK_CAPABILITY, MESSAGING_ACK_REQUEST_SCHEMA_DIGEST,
    MESSAGING_ACK_RESPONSE_SCHEMA_DIGEST, MESSAGING_CONSUME_CAPABILITY,
    MESSAGING_CONSUME_REQUEST_SCHEMA_DIGEST, MESSAGING_CONSUME_RESPONSE_SCHEMA_DIGEST,
    MESSAGING_PUBLISH_BATCH_CAPABILITY, MESSAGING_PUBLISH_BATCH_REQUEST_SCHEMA_DIGEST,
    MESSAGING_PUBLISH_BATCH_RESPONSE_SCHEMA_DIGEST, MESSAGING_PUBLISH_CAPABILITY,
    MESSAGING_PUBLISH_REQUEST_SCHEMA_DIGEST, MESSAGING_PUBLISH_RESPONSE_SCHEMA_DIGEST,
    ProviderDescriptor, ProviderEgressPolicy, ProviderPersistencePolicy, ProviderSecretPolicy,
    S3_TRANSFER_CAPABILITY, S3_TRANSFER_REQUEST_SCHEMA_DIGEST,
};
use crate::plugins::api::neutral::{
    BackendDescriptor, CancellationContext, ConfigValidator, ConnectorError,
    ConnectorOperatorDefinition, ConnectorPackage, ConnectorPackageManifest, ConnectorServices,
    EffectClass, EffectDeclaration, EffectVariant, ExecutionMode, Invocation, OperatorDescriptor,
    OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration, StateCompatibility,
    StaticConnectorPackage,
};
use async_trait::async_trait;
use serde_json::{Map, Value};
use std::sync::Arc;
use std::time::Duration as TimeDuration;
use std::time::{Duration, Instant};
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;
struct EchoHandler;

#[async_trait]
impl OperatorHandler for EchoHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Ok(OperatorOutput {
            output: invocation.input,
            ..OperatorOutput::default()
        })
    }
}

fn package() -> StaticConnectorPackage {
    StaticConnectorPackage::from_registrations(
        "acme.connector",
        "acme.connector",
        "1.0.0",
        vec![registration("ACME.CONNECTOR:ECHO")],
    )
}

fn descriptor(kind: &str) -> OperatorDescriptor {
    OperatorDescriptor {
        kind: kind.into(),
        schema_version: 1,
        label: "test".into(),
        description: "test".into(),
        category: "test".into(),
        icon: "test".into(),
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
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..Default::default()
    }
}

fn registration(kind: &str) -> OperatorRegistration {
    OperatorRegistration::new(descriptor(kind), Arc::new(EchoHandler))
}

fn package_with(
    manifest: ConnectorPackageManifest,
    operators: Vec<ConnectorOperatorDefinition>,
) -> StaticConnectorPackage {
    StaticConnectorPackage::new(manifest, operators)
}

#[test]
fn neutral_package_validates_and_fingerprints_deterministically() {
    // Arrange
    let first = package();
    let second = package();

    // Act
    let validation = ConnectorPackage::validate(&first);

    // Assert
    assert!(validation.is_ok());
    assert_eq!(first.catalog_fingerprint(), second.catalog_fingerprint());
    assert_eq!(first.operators().len(), 1);
    assert_eq!(first.registration().owner, "acme.connector");
}

#[tokio::test]
async fn services_invocations_and_errors_keep_neutral_boundaries() {
    // Arrange
    let services = ConnectorServices::default();
    let invocation = Invocation {
        operation_kind: "ACME.CONNECTOR:ECHO".into(),
        traceparent: "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01".into(),
        tracestate: "vendor=value".into(),
        baggage: "tenant=orders".into(),
        input: serde_json::json!({"value": 1}),
        services: services.clone(),
        ..Default::default()
    };
    // Act
    let encoded = serde_json::to_vec(&invocation).unwrap();
    let output = EchoHandler.invoke(invocation.clone()).await.unwrap();
    // Assert
    let decoded: Invocation = serde_json::from_slice(&encoded).expect("invocation decodes");
    assert_eq!(services.limits.max_payload_bytes, 8 * 1024 * 1024);
    assert_eq!(services.limits.max_memory_bytes, 64 * 1024 * 1024);
    assert_eq!(services.limits.max_cpu_millis, 30_000);
    assert_eq!(services.limits.max_duration, Duration::from_secs(30));
    assert!(services.secrets.resolve("secret").is_err());
    assert!(services.resources.resolve("resource").is_err());
    services
        .telemetry
        .emit("test", &Map::<String, Value>::new());
    assert!(services.artifacts.open_read("artifact").await.is_err());
    assert_eq!(decoded.traceparent, invocation.traceparent);
    assert_eq!(decoded.tracestate, invocation.tracestate);
    assert_eq!(decoded.baggage, invocation.baggage);
    let session = services
        .artifacts
        .begin_upload(None, None)
        .await
        .expect_err("unavailable artifact store");
    assert!(session.to_string().contains("FLEKTOR.PAYLOAD.UNSUPPORTED"));
    assert!(
        services
            .capabilities
            .invoke("capability", Value::Null)
            .await
            .is_err()
    );
    assert_eq!(output.output, serde_json::json!({"value": 1}));
    assert!(!String::from_utf8_lossy(&encoded).contains("services"));
    assert_eq!(
        OperatorError::cancelled().code,
        "FLEKTOR.OPERATOR.CANCELLED"
    );
    assert_eq!(
        OperatorError::deadline_exceeded().code,
        "FLEKTOR.OPERATOR.TIMEOUT"
    );
    assert_eq!(
        OperatorError::invalid("bad").to_string(),
        "FLEKTOR.OPERATOR.INVALID_INVOCATION: <redacted>"
    );
    assert!(format!("{services:?}").contains("ConnectorServices"));

    let cancellation = CancellationContext::default();
    let clone = cancellation.clone();
    cancellation.cancel();
    assert!(cancellation.is_cancelled());
    assert!(clone.is_cancelled());
    clone.cancel();
    assert!(cancellation.is_cancelled());

    let services = ConnectorServices {
        cancellation: Arc::new(cancellation.clone()),
        ..Default::default()
    };
    let cloned_services = services.clone();
    cloned_services.cancellation.cancel();
    assert!(services.cancellation.is_cancelled());
    assert_eq!(
        ConnectorServices {
            deadline: Some(Instant::now() - Duration::from_millis(1)),
            ..Default::default()
        }
        .check_cancelled()
        .unwrap_err()
        .code,
        "FLEKTOR.OPERATOR.TIMEOUT"
    );
}

#[test]
fn descriptors_and_backends_enforce_the_public_contract() {
    // Arrange
    let backends = vec![
        BackendDescriptor::InProcess,
        BackendDescriptor::Grpc {
            artifact: "artifact".into(),
        },
        BackendDescriptor::Wasm {
            component: "component".into(),
        },
        BackendDescriptor::External {
            backend_id: "remote".into(),
        },
    ];
    // Act
    let encoded = serde_json::to_vec(&backends).unwrap();
    // Assert
    assert_eq!(
        OperatorDescriptor::normalize_kind(" acme.test:run "),
        "ACME.TEST:RUN"
    );
    for kind in ["ACME.TEST:RUN", "ACME.TEST.RUN", "A_B.C2:OP_1"] {
        assert!(OperatorDescriptor::is_namespaced_kind(kind));
    }
    for kind in [
        "",
        "ACME:RUN",
        "acme.test:RUN",
        "ACME.TEST:RUN:X",
        "ACME.TEST:RUN-1",
        "ACME..TEST:RUN",
    ] {
        assert!(!OperatorDescriptor::is_namespaced_kind(kind));
    }
    assert!(
        descriptor("ACME.TEST:RUN")
            .validate_descriptor_contract()
            .is_ok()
    );
    for invalid in [
        OperatorDescriptor {
            kind: String::new(),
            ..descriptor("ACME.TEST:RUN")
        },
        OperatorDescriptor {
            schema_version: 0,
            ..descriptor("ACME.TEST:RUN")
        },
        OperatorDescriptor {
            config_schema: Map::<String, Value>::new(),
            ..descriptor("ACME.TEST:RUN")
        },
        OperatorDescriptor {
            output_schema: Map::<String, Value>::new(),
            ..descriptor("ACME.TEST:RUN")
        },
        OperatorDescriptor {
            required_ports: vec![String::new()],
            ..descriptor("ACME.TEST:RUN")
        },
    ] {
        assert!(invalid.validate_descriptor_contract().is_err());
    }
    assert_eq!(
        serde_json::from_slice::<Vec<BackendDescriptor>>(&encoded).unwrap(),
        backends
    );
    assert_eq!(StateCompatibility::default().writes, 1);
    assert_eq!(
        serde_json::from_str::<ExecutionMode>("\"wasm\"").unwrap(),
        ExecutionMode::Wasm
    );
}

#[test]
fn effect_declarations_are_required_and_resolve_configuration_variants() {
    let mut missing_effect = descriptor("ACME.TEST:RUN");
    missing_effect.effect = None;
    assert!(missing_effect.validate_descriptor_contract().is_err());

    let mut configured_effect = descriptor("ACME.TEST:RUN");
    configured_effect.config_schema = serde_json::json!({
        "type": "object",
        "required": ["idempotencyMode"],
        "properties": {"idempotencyMode": {"type": "string", "enum": ["unsafe", "ledger"]}}
    })
    .as_object()
    .cloned()
    .unwrap_or_default();
    configured_effect.effect = Some(EffectDeclaration::from_config("idempotencyMode"));
    configured_effect.effect_variants = [
        (
            "unsafe".into(),
            EffectVariant {
                class: EffectClass::AtLeastOnce,
                key_placement: None,
                dedup_window_ms: None,
            },
        ),
        (
            "ledger".into(),
            EffectVariant {
                class: EffectClass::IdempotentByKey,
                key_placement: Some("database effect ledger".into()),
                dedup_window_ms: None,
            },
        ),
    ]
    .into();

    assert!(configured_effect.validate_descriptor_contract().is_ok());
    let config = serde_json::json!({"idempotencyMode": "ledger"})
        .as_object()
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        configured_effect
            .effect
            .as_ref()
            .and_then(|effect| effect.resolve(
                &configured_effect.effect_variants,
                &configured_effect.config_schema,
                &config
            ))
            .map(|effect| effect.class),
        Some(EffectClass::IdempotentByKey)
    );
}

#[tokio::test]
async fn registrations_and_manifests_reject_invalid_shapes() {
    // Arrange
    let validator: ConfigValidator = Arc::new(|config| {
        config
            .get("valid")
            .and_then(Value::as_bool)
            .filter(|valid| *valid)
            .map(|_| ())
            .ok_or_else(|| ConnectorError::Service("invalid config".into()))
    });
    let registration = registration("ACME.TEST:RUN")
        .with_validator(validator.clone())
        .with_backend(Arc::new(42_u32));
    // Act
    let definition = ConnectorOperatorDefinition::in_process(registration.clone())
        .with_validator(validator)
        .with_backend(Arc::new("opaque"));
    // Assert
    assert!(registration.backend().is_some());
    assert!(
        registration
            .validate_config(serde_json::json!({"valid":true}).as_object().unwrap())
            .is_ok()
    );
    assert!(
        registration
            .validate_config(&Map::<String, Value>::new())
            .is_err()
    );
    assert_eq!(definition.descriptor().kind, "ACME.TEST:RUN");
    assert_eq!(definition.backends(), &[BackendDescriptor::InProcess]);
    assert!(definition.backend().is_some());
    assert!(definition.validator()(serde_json::json!({"valid":true}).as_object().unwrap()).is_ok());
    assert!(
        definition
            .validate_config(serde_json::json!({"valid":true}).as_object().unwrap())
            .is_ok()
    );
    assert!(definition.operator_registration().backend().is_some());

    let metadata = ConnectorOperatorDefinition::new(
        descriptor("ACME.TEST:META"),
        Arc::new(|_| Ok(())),
        None,
        vec![BackendDescriptor::External {
            backend_id: "remote".into(),
        }],
    );
    let error = metadata
        .operator_registration()
        .handler
        .invoke(Invocation::default())
        .await;
    assert!(error.is_err());

    let mut manifest = ConnectorPackageManifest::new("acme.test", "acme.test", "1.0.0");
    assert!(manifest.validate().is_ok());
    for mutation in [
        |value: &mut ConnectorPackageManifest| value.package_id.clear(),
        |value: &mut ConnectorPackageManifest| value.namespace.clear(),
        |value: &mut ConnectorPackageManifest| value.version = "invalid".into(),
    ] {
        let mut invalid = manifest.clone();
        mutation(&mut invalid);
        assert!(invalid.validate().is_err());
    }
    manifest.api_version = 0;
    assert!(manifest.validate().is_err());
    manifest.api_version = 1;
    manifest.namespace = "ACME.TEST".into();
    assert!(manifest.validate().is_err());
    manifest.namespace = "acme.test".into();
    manifest.state_compatibility = StateCompatibility {
        writes: 1,
        min_reads: 2,
    };
    assert!(manifest.validate().is_err());
    manifest.state_compatibility = StateCompatibility {
        writes: -1,
        min_reads: 0,
    };
    assert!(manifest.validate().is_err());
    manifest.state_compatibility = StateCompatibility::default();
    manifest.required_services.push(String::new());
    assert!(manifest.validate().is_err());
    manifest.required_services.clear();
    manifest.capabilities.insert(String::new());
    assert!(manifest.validate().is_err());
    manifest.capabilities.clear();
    manifest.permissions.insert(String::new());
    assert!(manifest.validate().is_err());
    manifest.permissions.clear();
    manifest.execution_modes.clear();
    assert!(manifest.validate().is_err());
    let mut core = ConnectorPackageManifest::new("other", "flektor.core", "1.0.0");
    assert!(core.validate().is_err());
    core.package_id = "flektor.core".into();
    assert!(core.is_core());
    assert!(core.validate().is_ok());
}

#[test]
fn package_validation_covers_backends_and_namespaces() {
    // Arrange
    let mut manifest = ConnectorPackageManifest::new("acme.test", "acme.test", "1.0.0");
    let package = package_with(
        manifest.clone(),
        vec![ConnectorOperatorDefinition::new(
            descriptor("ACME.TEST:REMOTE"),
            Arc::new(|_| Ok(())),
            None,
            vec![BackendDescriptor::External {
                backend_id: "remote".into(),
            }],
        )],
    );
    // Act
    let validation = package.validate();
    let owner = package.registration().owner;
    let is_core = package.is_core();
    let fingerprint = package.catalog_fingerprint();

    // Assert
    assert!(validation.is_ok());
    assert_eq!(owner, "acme.test");
    assert!(!is_core);
    assert!(fingerprint.starts_with("sha256:"));
    assert!(
        package_with(
            manifest.clone(),
            vec![ConnectorOperatorDefinition::new(
                descriptor("ACME.TEST.DOTTED"),
                Arc::new(|_| Ok(())),
                None,
                vec![BackendDescriptor::External {
                    backend_id: "remote".into()
                }],
            )]
        )
        .validate()
        .is_ok()
    );
    assert!(
        StaticConnectorPackage::from_registrations(
            "acme.test",
            "acme.test",
            "1.0.0",
            vec![registration("OTHER:RUN")]
        )
        .validate()
        .is_err()
    );
    assert!(
        StaticConnectorPackage::from_registrations(
            "acme.test",
            "acme.test",
            "1.0.0",
            vec![registration("ACME.TEST:RUN"), registration("ACME.TEST:RUN")]
        )
        .validate()
        .is_err()
    );

    for (kind, backend) in [
        (
            "ACME.TEST:GRPC",
            BackendDescriptor::Grpc {
                artifact: String::new(),
            },
        ),
        (
            "ACME.TEST:WASM",
            BackendDescriptor::Wasm {
                component: String::new(),
            },
        ),
        (
            "ACME.TEST:EXTERNAL",
            BackendDescriptor::External {
                backend_id: String::new(),
            },
        ),
        (
            "ACME.TEST:UNDECLARED",
            BackendDescriptor::Grpc {
                artifact: "artifact".into(),
            },
        ),
    ] {
        assert!(
            package_with(
                manifest.clone(),
                vec![ConnectorOperatorDefinition::new(
                    descriptor(kind),
                    Arc::new(|_| Ok(())),
                    None,
                    vec![backend],
                )]
            )
            .validate()
            .is_err()
        );
    }
    manifest.execution_modes.insert(ExecutionMode::Grpc);
    assert!(
        package_with(
            manifest.clone(),
            vec![ConnectorOperatorDefinition::new(
                descriptor("ACME.TEST:GRPC_OK"),
                Arc::new(|_| Ok(())),
                None,
                vec![BackendDescriptor::Grpc {
                    artifact: "artifact".into()
                }],
            )]
        )
        .validate()
        .is_ok()
    );
    manifest.execution_modes.insert(ExecutionMode::Wasm);
    assert!(
        package_with(
            manifest.clone(),
            vec![ConnectorOperatorDefinition::new(
                descriptor("ACME.TEST:WASM_OK"),
                Arc::new(|_| Ok(())),
                None,
                vec![BackendDescriptor::Wasm {
                    component: "component".into()
                }],
            )]
        )
        .validate()
        .is_ok()
    );
    assert!(
        package_with(
            manifest.clone(),
            vec![ConnectorOperatorDefinition::new(
                descriptor("ACME.TEST:MISMATCH"),
                Arc::new(|_| Ok(())),
                Some(Arc::new(EchoHandler)),
                vec![BackendDescriptor::External {
                    backend_id: "remote".into()
                }],
            )]
        )
        .validate()
        .is_err()
    );
    assert!(
        package_with(
            manifest.clone(),
            vec![ConnectorOperatorDefinition::new(
                descriptor("acme.test:LOWER"),
                Arc::new(|_| Ok(())),
                None,
                vec![BackendDescriptor::External {
                    backend_id: "remote".into()
                }],
            )]
        )
        .validate()
        .is_err()
    );
    assert!(
        package_with(
            manifest,
            vec![ConnectorOperatorDefinition::new(
                descriptor("ACME.TEST:NOBACKEND"),
                Arc::new(|_| Ok(())),
                None,
                Vec::new(),
            )]
        )
        .validate()
        .is_err()
    );
}

#[test]
fn cache_requirement_uses_the_versioned_provider_schemas() {
    let requirement =
        CapabilityRequirement::standard("flektor.cache.operation.v1").expect("cache capability");
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .expect("capability catalog");
    let descriptor = catalog["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .find(|descriptor| descriptor["name"] == requirement.name)
        .expect("cache descriptor");
    assert_eq!(
        requirement.request_schema_digest,
        descriptor["requestSchemaDigest"]
    );
    assert_eq!(
        requirement.response_schema_digest,
        descriptor["responseSchemaDigest"]
    );
    assert!(requirement.validate_catalog_digest().is_ok());
}

#[test]
fn versioned_capability_requirements_use_per_capability_schema_digests() {
    // Act
    let http = CapabilityRequirement::standard(HTTP_REQUEST_CAPABILITY).expect("http catalog");
    let graphql =
        CapabilityRequirement::standard(HTTP_GRAPHQL_CAPABILITY).expect("graphql catalog");
    let s3 = CapabilityRequirement::standard(S3_TRANSFER_CAPABILITY).expect("s3 catalog");
    let messaging =
        CapabilityRequirement::standard(MESSAGING_PUBLISH_CAPABILITY).expect("messaging catalog");
    let messaging_batch = CapabilityRequirement::standard(MESSAGING_PUBLISH_BATCH_CAPABILITY)
        .expect("messaging batch catalog");
    let messaging_consume = CapabilityRequirement::standard(MESSAGING_CONSUME_CAPABILITY)
        .expect("messaging consume catalog");
    let messaging_ack =
        CapabilityRequirement::standard(MESSAGING_ACK_CAPABILITY).expect("messaging ACK catalog");
    let other =
        CapabilityRequirement::standard("flektor.custom.action.v1").expect("envelope catalog");
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .expect("capability catalog");
    let http_descriptor = catalog["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .find(|descriptor| descriptor["name"] == HTTP_REQUEST_CAPABILITY)
        .expect("HTTP request capability descriptor");
    let graphql_descriptor = catalog["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .find(|descriptor| descriptor["name"] == HTTP_GRAPHQL_CAPABILITY)
        .expect("HTTP GraphQL capability descriptor");
    let s3_descriptor = catalog["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .find(|descriptor| descriptor["name"] == S3_TRANSFER_CAPABILITY)
        .expect("S3 capability descriptor");

    // Assert
    assert_eq!(
        http.request_schema_digest,
        HTTP_REQUEST_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        graphql.request_schema_digest,
        HTTP_GRAPHQL_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        http.request_schema_digest,
        http_descriptor["requestSchemaDigest"]
            .as_str()
            .expect("HTTP request schema digest")
    );
    assert_eq!(
        http.response_schema_digest,
        http_descriptor["responseSchemaDigest"]
            .as_str()
            .expect("HTTP response schema digest")
    );
    assert_eq!(
        graphql.request_schema_digest,
        graphql_descriptor["requestSchemaDigest"]
            .as_str()
            .expect("HTTP GraphQL request schema digest")
    );
    assert_eq!(
        graphql.response_schema_digest,
        graphql_descriptor["responseSchemaDigest"]
            .as_str()
            .expect("HTTP GraphQL response schema digest")
    );
    assert_eq!(s3.request_schema_digest, S3_TRANSFER_REQUEST_SCHEMA_DIGEST);
    assert_eq!(
        s3.request_schema_digest,
        s3_descriptor["requestSchemaDigest"]
            .as_str()
            .expect("S3 request schema digest")
    );
    assert_eq!(
        s3.response_schema_digest,
        s3_descriptor["responseSchemaDigest"]
            .as_str()
            .expect("S3 response schema digest")
    );
    assert_eq!(
        messaging.request_schema_digest,
        MESSAGING_PUBLISH_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        messaging.response_schema_digest,
        MESSAGING_PUBLISH_RESPONSE_SCHEMA_DIGEST
    );
    assert_eq!(
        messaging_batch.request_schema_digest,
        MESSAGING_PUBLISH_BATCH_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        messaging_batch.response_schema_digest,
        MESSAGING_PUBLISH_BATCH_RESPONSE_SCHEMA_DIGEST
    );
    assert_eq!(
        messaging_consume.request_schema_digest,
        MESSAGING_CONSUME_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        messaging_consume.response_schema_digest,
        MESSAGING_CONSUME_RESPONSE_SCHEMA_DIGEST
    );
    assert_eq!(
        messaging_ack.request_schema_digest,
        MESSAGING_ACK_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        messaging_ack.response_schema_digest,
        MESSAGING_ACK_RESPONSE_SCHEMA_DIGEST
    );
    assert_eq!(
        other.request_schema_digest,
        CAPABILITY_REQUEST_SCHEMA_DIGEST
    );
    assert_ne!(http.request_schema_digest, CAPABILITY_REQUEST_SCHEMA_DIGEST);
}

#[test]
fn capability_provider_catalog_validates_identity_and_duplicate_names() {
    let descriptor = CapabilityDescriptor {
        name: HTTP_REQUEST_CAPABILITY.into(),
        operation: "request".into(),
        descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        label: "HTTP request".into(),
        description: "test capability".into(),
        owner: "provider".into(),
        package_id: "flektor-http".into(),
        request_schema: "request.json".into(),
        response_schema: "response.json".into(),
        request_schema_digest: HTTP_REQUEST_REQUEST_SCHEMA_DIGEST.into(),
        response_schema_digest: HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST.into(),
        secrets: CapabilitySecretMode::Handles,
        egress: true,
        awaits_external: false,
        retryable: true,
        cancellable: true,
        max_payload_bytes: 1024,
        digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        permissions: Default::default(),
        idempotency: "none".into(),
        redaction: "none".into(),
        persistence: "none".into(),
    };
    let catalog = CapabilityProviderCatalog {
        protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
        contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        provider: CapabilityProviderIdentity {
            id: "provider".into(),
            version: "1.0.0".into(),
        },
        capabilities: vec![descriptor.clone()],
    };

    assert!(catalog.validate().is_ok());
    assert_eq!(
        catalog
            .capability(HTTP_REQUEST_CAPABILITY)
            .expect("descriptor")
            .operation,
        "request"
    );

    let mut duplicate = catalog;
    duplicate.capabilities.push(descriptor);
    assert!(duplicate.validate().is_err());
}

#[test]
fn provider_descriptor_preserves_catalog_identity_limits_and_digests() {
    let descriptor = CapabilityDescriptor {
        name: HTTP_REQUEST_CAPABILITY.into(),
        operation: "request".into(),
        descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        label: "HTTP request".into(),
        description: "test capability".into(),
        owner: "provider".into(),
        package_id: "flektor-http".into(),
        request_schema: "request.json".into(),
        response_schema: "response.json".into(),
        request_schema_digest: HTTP_REQUEST_REQUEST_SCHEMA_DIGEST.into(),
        response_schema_digest: HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST.into(),
        secrets: CapabilitySecretMode::Handles,
        egress: true,
        awaits_external: false,
        retryable: true,
        cancellable: true,
        max_payload_bytes: 1024,
        digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        permissions: Default::default(),
        idempotency: "none".into(),
        redaction: "none".into(),
        persistence: "none".into(),
    };
    let catalog = CapabilityProviderCatalog {
        protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
        contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        provider: CapabilityProviderIdentity {
            id: "provider".into(),
            version: "1.0.0".into(),
        },
        capabilities: vec![descriptor],
    };

    let provider = ProviderDescriptor::from_catalog(&catalog).expect("descriptor");

    assert_eq!(provider.connector_package_id, "flektor-http");
    assert_eq!(provider.capability_names, vec![HTTP_REQUEST_CAPABILITY]);
    assert_eq!(provider.supported_limits.max_payload_bytes, 1024);
    assert_eq!(provider.supported_limits.max_capabilities, 1);
    assert_eq!(provider.secret_policy, ProviderSecretPolicy::Handles);
    assert_eq!(provider.egress_policy, ProviderEgressPolicy::HostAuthorized);
    assert_eq!(provider.persistence_policy, ProviderPersistencePolicy::None);
    assert!(provider.validate().is_ok());
}

#[test]
fn provider_descriptor_rejects_mixed_connector_policies() {
    let mut catalog = CapabilityProviderCatalog {
        protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
        contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        provider: CapabilityProviderIdentity {
            id: "provider".into(),
            version: "1.0.0".into(),
        },
        capabilities: vec![],
    };
    let first = CapabilityDescriptor {
        name: HTTP_REQUEST_CAPABILITY.into(),
        operation: "request".into(),
        descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        label: "HTTP request".into(),
        description: "test capability".into(),
        owner: "provider".into(),
        package_id: "flektor-http".into(),
        request_schema: "request.json".into(),
        response_schema: "response.json".into(),
        request_schema_digest: HTTP_REQUEST_REQUEST_SCHEMA_DIGEST.into(),
        response_schema_digest: HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST.into(),
        secrets: CapabilitySecretMode::Handles,
        egress: true,
        awaits_external: false,
        retryable: true,
        cancellable: true,
        max_payload_bytes: 1024,
        digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        permissions: Default::default(),
        idempotency: "none".into(),
        redaction: "none".into(),
        persistence: "none".into(),
    };
    let mut second = first.clone();
    second.name = S3_TRANSFER_CAPABILITY.into();
    second.package_id = "flektor-s3".into();
    catalog.capabilities = vec![first, second];

    let result = ProviderDescriptor::from_catalog(&catalog);

    assert!(result.is_err());
}

#[test]
fn connector_error_debug_redacts_provider_messages() {
    // Arrange
    let sentinel = "SENTINEL_PROVIDER_DIAGNOSTIC";
    let error = ConnectorError::Service(sentinel.into());

    // Act
    let display = error.to_string();
    let debug = format!("{error:?}");

    // Assert
    assert!(!display.contains(sentinel));
    assert!(!debug.contains(sentinel));
    assert!(debug.contains("<redacted>"));
}

#[tokio::test]
async fn cancellation_context_wakes_waiters_across_clones() {
    let cancellation = CancellationContext::default();
    let waiter = cancellation.clone();
    let task = tokio::spawn(async move { waiter.cancelled().await });

    TaskYieldNow().await;
    cancellation.cancel();
    TimeTimeout(TimeDuration::from_secs(1), task)
        .await
        .expect("cancellation waiter is woken")
        .expect("waiter task completes");
    assert!(cancellation.is_cancelled());
}

#[test]
fn awaits_external_defaults_to_false_and_is_omitted_when_false() {
    // Arrange
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .expect("capability catalog");
    let mut document = catalog["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .find(|descriptor| descriptor["name"] == "flektor.audit.append.v1")
        .expect("audit descriptor")
        .clone();
    document
        .as_object_mut()
        .expect("descriptor object")
        .remove("awaitsExternal");

    // Act
    let descriptor: CapabilityDescriptor =
        serde_json::from_value(document).expect("descriptor without awaitsExternal");
    let serialized = serde_json::to_value(&descriptor).expect("serialize descriptor");

    // Assert
    assert!(!descriptor.awaits_external);
    assert!(serialized.get("awaitsExternal").is_none());
}

#[test]
fn catalog_declares_capabilities_that_wait_on_external_systems() {
    // Arrange
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .expect("capability catalog");

    // Act
    let mut awaiting: Vec<String> = catalog["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .map(|descriptor| {
            serde_json::from_value::<CapabilityDescriptor>(descriptor.clone())
                .expect("catalog descriptor")
        })
        .filter(|descriptor| descriptor.awaits_external)
        .map(|descriptor| descriptor.name)
        .collect();
    awaiting.sort();

    // Assert
    assert_eq!(
        awaiting,
        vec![
            "flektor.audit.append.v1".to_string(),
            "flektor.audit.query.v1".to_string(),
            "flektor.cache.operation.v1".to_string(),
            "flektor.capability.artifact.v1".to_string(),
            HTTP_GRAPHQL_CAPABILITY.to_string(),
            HTTP_REQUEST_CAPABILITY.to_string(),
            "flektor.messaging.ack.v1".to_string(),
            "flektor.messaging.consume.v1".to_string(),
            "flektor.messaging.publish.v1".to_string(),
            "flektor.messaging.publish_batch.v1".to_string(),
            "flektor.s3.transfer.v1".to_string(),
            "flektor.sql.batch.v1".to_string(),
            "flektor.sql.execute.v1".to_string(),
            "flektor.sql.query.v1".to_string(),
        ]
    );
}

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};

use super::*;

fn descriptor() -> CapabilityDescriptor {
    CapabilityDescriptor {
        name: HTTP_REQUEST_CAPABILITY.into(),
        operation: "request".into(),
        descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        label: "HTTP request".into(),
        description: "HTTP request capability".into(),
        owner: "provider".into(),
        package_id: "flektor-http".into(),
        request_schema: "request.json".into(),
        response_schema: "response.json".into(),
        request_schema_digest: HTTP_REQUEST_REQUEST_SCHEMA_DIGEST.into(),
        response_schema_digest: HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST.into(),
        secrets: CapabilitySecretMode::None,
        egress: false,
        awaits_external: false,
        retryable: true,
        cancellable: true,
        max_payload_bytes: 1024,
        digest: format!("sha256:{}", "a".repeat(64)),
        permissions: BTreeSet::new(),
        idempotency: "none".into(),
        redaction: "none".into(),
        persistence: "none".into(),
    }
}

fn catalog(descriptor: CapabilityDescriptor) -> CapabilityProviderCatalog {
    CapabilityProviderCatalog {
        protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
        contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        provider: CapabilityProviderIdentity {
            id: "provider".into(),
            version: "1.0.0".into(),
        },
        capabilities: vec![descriptor],
    }
}

struct EchoInvoker {
    output: Value,
}

#[async_trait]
impl CapabilityInvoker for EchoInvoker {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        Ok(json!({"capability": capability, "input": input, "output": self.output}))
    }
}

fn request(descriptor: &CapabilityDescriptor, input: Value) -> CapabilityInvocationRequest {
    CapabilityInvocationRequest {
        capability: descriptor.name.clone(),
        operation: descriptor.operation.clone(),
        descriptor_digest: descriptor.digest.clone(),
        request_schema_digest: descriptor.request_schema_digest.clone(),
        response_schema_digest: descriptor.response_schema_digest.clone(),
        input,
        context: CapabilityInvocationContext::default(),
    }
}

#[test]
fn descriptors_restore_omitted_policy_defaults_and_reject_invalid_fields() {
    // Arrange
    let mut wire = serde_json::to_value(descriptor()).expect("wire");
    for field in ["permissions", "idempotency", "redaction", "persistence"] {
        wire.as_object_mut().expect("object").remove(field);
    }
    // Act
    let restored: CapabilityDescriptor = serde_json::from_value(wire).expect("defaults");

    // Assert
    assert!(restored.permissions.is_empty());
    assert_eq!(restored.idempotency, "none");
    assert_eq!(restored.redaction, "none");
    assert_eq!(restored.persistence, "none");
    assert!(restored.validate().is_ok());

    let mut invalid = Vec::new();
    for mutate in [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14] {
        let mut candidate = descriptor();
        match mutate {
            0 => candidate.name = "HTTP.request.v1".into(),
            1 => candidate.operation.clear(),
            2 => candidate.descriptor_version = "2.0.0".into(),
            3 => candidate.label.clear(),
            4 => candidate.description.clear(),
            5 => candidate.owner.clear(),
            6 => candidate.package_id.clear(),
            7 => candidate.request_schema.clear(),
            8 => candidate.response_schema.clear(),
            9 => candidate.request_schema_digest.clear(),
            10 => candidate.response_schema_digest.clear(),
            11 => candidate.max_payload_bytes = 0,
            12 => candidate.max_payload_bytes = PAYLOAD_HARD_MAX_BYTES + 1,
            13 => candidate.digest.clear(),
            _ => candidate.persistence.clear(),
        }
        invalid.push(candidate);
    }
    // Act
    let validation = invalid
        .iter()
        .map(CapabilityDescriptor::validate)
        .collect::<Vec<_>>();

    // Assert
    assert!(validation.iter().all(Result::is_err));
}

#[test]
fn catalogs_validate_headers_and_capability_lookup() {
    // Arrange
    let valid = catalog(descriptor());
    let mut invalid_catalogs = Vec::new();
    let mut bad_protocol = valid.clone();
    bad_protocol.protocol.clear();
    invalid_catalogs.push(bad_protocol);
    let mut bad_contract = valid.clone();
    bad_contract.contract_version.clear();
    invalid_catalogs.push(bad_contract);
    let mut bad_provider = valid.clone();
    bad_provider.provider.id.clear();
    invalid_catalogs.push(bad_provider);
    let mut bad_version = valid.clone();
    bad_version.provider.version.clear();
    invalid_catalogs.push(bad_version);
    let mut empty = valid.clone();
    empty.capabilities.clear();
    invalid_catalogs.push(empty);

    // Act
    let valid_result = valid.validate();
    let known_capability = valid.capability(HTTP_REQUEST_CAPABILITY);
    let unknown_capability = valid.capability("flektor.missing.v1");
    let invalid_results = invalid_catalogs
        .iter()
        .map(CapabilityProviderCatalog::validate)
        .collect::<Vec<_>>();

    // Assert
    assert!(valid_result.is_ok());
    assert!(known_capability.is_some());
    assert!(unknown_capability.is_none());
    assert!(invalid_results.iter().all(Result::is_err));
}

#[test]
fn provider_descriptors_map_catalog_policy_and_validate_digest_maps() {
    // Arrange
    let mut configured = descriptor();
    configured.secrets = CapabilitySecretMode::Handles;
    configured.egress = true;
    configured.persistence = "configured".into();
    let provider = ProviderDescriptor::from_catalog(&catalog(configured)).expect("provider");
    let mut unsupported = descriptor();
    unsupported.persistence = "future".into();
    let mut invalid_digest_map = provider.clone();
    invalid_digest_map.capability_descriptor_digests.clear();
    let mut invalid_name =
        ProviderDescriptor::from_catalog(&catalog(descriptor())).expect("provider without egress");
    invalid_name.capability_names[0] = "invalid".into();
    let provider_without_egress =
        ProviderDescriptor::from_catalog(&catalog(descriptor())).expect("provider without egress");

    // Act
    let configured_valid = provider.validate();
    let unsupported_persistence = ProviderDescriptor::from_catalog(&catalog(unsupported));
    let invalid_digest_map_result = invalid_digest_map.validate();
    let invalid_name_result = invalid_name.validate();
    let disabled_egress = provider_without_egress.egress_policy;

    // Assert
    assert_eq!(provider.secret_policy, ProviderSecretPolicy::Handles);
    assert_eq!(provider.egress_policy, ProviderEgressPolicy::HostAuthorized);
    assert_eq!(
        provider.persistence_policy,
        ProviderPersistencePolicy::Configured
    );
    assert!(configured_valid.is_ok());
    assert!(unsupported_persistence.is_err());
    assert!(invalid_digest_map_result.is_err());
    assert!(invalid_name_result.is_err());
    assert_eq!(disabled_egress, ProviderEgressPolicy::Disabled);
}

#[tokio::test]
async fn provider_invocation_validates_identity_and_returns_output() {
    // Arrange
    let mut capability = descriptor();
    capability.max_payload_bytes = 128;
    let provider = CapabilityInvokerProvider::new(
        catalog(capability.clone()),
        Arc::new(EchoInvoker {
            output: json!("ok"),
        }),
    )
    .expect("provider");
    let mut unknown = request(&capability, Value::Null);
    unknown.capability = "flektor.missing.v1".into();
    let mut mismatch = request(&capability, Value::Null);
    mismatch.operation = "other".into();

    // Act
    let health = provider.health().await;
    let catalog_size = provider.catalog().capabilities.len();
    let output = provider
        .invoke(request(&capability, json!({"url": "https://example.test"})))
        .await
        .expect("invocation");
    let unknown_error = provider.invoke(unknown).await.expect_err("unknown");
    let mismatch_error = provider.invoke(mismatch).await.expect_err("mismatch");

    // Assert
    assert!(health.is_ok());
    assert_eq!(catalog_size, 1);
    assert_eq!(output["capability"], HTTP_REQUEST_CAPABILITY);
    assert_eq!(output["output"], "ok");
    assert_eq!(unknown_error.kind, ConnectorErrorKind::Authorization);
    assert_eq!(mismatch_error.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
}

#[tokio::test]
async fn provider_invocation_enforces_input_and_output_payload_limits() {
    // Arrange
    let mut small = descriptor();
    small.max_payload_bytes = 4;
    let provider = CapabilityInvokerProvider::new(
        catalog(small.clone()),
        Arc::new(EchoInvoker {
            output: Value::Null,
        }),
    )
    .expect("provider");

    // Act
    let input_error = provider
        .invoke(request(&small, json!("too large")))
        .await
        .expect_err("input bounds");

    let mut output_limited = descriptor();
    output_limited.max_payload_bytes = 8;
    let provider = CapabilityInvokerProvider::new(
        catalog(output_limited.clone()),
        Arc::new(EchoInvoker {
            output: json!("large output"),
        }),
    )
    .expect("provider");
    let output_error = provider
        .invoke(request(&output_limited, Value::Null))
        .await
        .expect_err("output bounds");

    // Assert
    assert_eq!(input_error.kind, ConnectorErrorKind::Validation);
    assert_eq!(output_error.kind, ConnectorErrorKind::Validation);
}

#[test]
fn capability_requirements_validate_names_and_catalog_digests() {
    // Arrange
    let requirement = CapabilityRequirement::standard(HTTP_REQUEST_CAPABILITY).expect("known");
    let mut incompatible = requirement.clone();
    incompatible.request_schema_digest = CAPABILITY_REQUEST_SCHEMA_DIGEST.into();

    // Act
    let invalid_name = CapabilityRequirement::standard("invalid");
    let requirement_valid = requirement.validate();
    let catalog_digest_valid = requirement.validate_catalog_digest();
    let catalog_digest_invalid = incompatible.validate_catalog_digest();
    let invalid_digest = CapabilityRequirement::new("flektor.other.v1", "bad", "bad").validate();

    // Assert
    assert!(invalid_name.is_err());
    assert!(requirement_valid.is_ok());
    assert!(catalog_digest_valid.is_ok());
    assert!(catalog_digest_invalid.is_err());
    assert!(invalid_digest.is_err());
}

#[test]
fn idempotency_declarations_validate_forwarding_retention_and_support() {
    // Arrange
    let invalid = [
        IdempotencyDeclaration {
            forward_field: Some(" ".into()),
            ..Default::default()
        },
        IdempotencyDeclaration {
            retention_seconds: Some(0),
            ..Default::default()
        },
        IdempotencyDeclaration {
            retention_seconds: Some(30 * 86_400 + 1),
            ..Default::default()
        },
        IdempotencyDeclaration {
            support: IdempotencySupport::Forwarded,
            ..Default::default()
        },
    ];
    let valid = IdempotencyDeclaration {
        support: IdempotencySupport::HostLedgered,
        forward_field: Some("request.idempotencyKey".into()),
        retention_seconds: Some(1),
    };

    // Act
    let invalid_results = invalid
        .iter()
        .map(IdempotencyDeclaration::validate)
        .collect::<Vec<_>>();
    let valid_result = valid.validate();
    let default_result = IdempotencyDeclaration::default().validate();

    // Assert
    assert!(invalid_results.iter().all(Result::is_err));
    assert!(valid_result.is_ok());
    assert!(default_result.is_ok());
}

#[test]
fn effect_keys_and_request_digests_are_canonical() {
    // Arrange
    let input = json!({"z": 1, "a": 2});
    let reordered_input = json!({"a": 2, "z": 1});

    // Act
    let first = effect_key("tenant", "flektor.http", "REQUEST", "key");
    let repeated = effect_key("tenant", "flektor.http", "REQUEST", "key");
    let digest = canonical_request_digest(&input).expect("digest");
    let reordered_digest = canonical_request_digest(&reordered_input).expect("digest");

    // Assert
    assert_eq!(first, repeated);
    assert!(first.starts_with("fx:v1:"));
    assert!(
        first[6..]
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || (b'2'..=b'7').contains(&byte) || byte == b':')
    );
    assert_eq!(digest, reordered_digest);
}

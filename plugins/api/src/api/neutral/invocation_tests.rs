use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;

use super::*;

struct EchoInvoker;

#[async_trait]
impl CapabilityInvoker for EchoInvoker {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        Ok(json!({"capability": capability, "input": input}))
    }
}

struct CatalogInvoker {
    descriptor: CapabilityDescriptor,
}

struct ScopedSecrets;

impl SecretHandleResolver for ScopedSecrets {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::capability_unauthorized("secret handle"))
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization == "tenant-a" && handle == "TOKEN" {
            Ok(b"tenant-secret".to_vec())
        } else {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }
    }
}

#[async_trait]
impl CapabilityInvoker for CatalogInvoker {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        Ok(json!({"capability": capability, "input": input}))
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        (self.descriptor.name == capability).then_some(&self.descriptor)
    }
}

fn descriptor() -> CapabilityDescriptor {
    CapabilityDescriptor {
        name: "flektor.custom.action.v1".into(),
        operation: "action".into(),
        descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        label: "Action".into(),
        description: "Custom action".into(),
        owner: "provider".into(),
        package_id: "custom".into(),
        request_schema: "request.json".into(),
        response_schema: "response.json".into(),
        request_schema_digest: CAPABILITY_REQUEST_SCHEMA_DIGEST.into(),
        response_schema_digest: CAPABILITY_RESPONSE_SCHEMA_DIGEST.into(),
        secrets: CapabilitySecretMode::None,
        egress: false,
        awaits_external: false,
        retryable: false,
        cancellable: true,
        max_payload_bytes: 128,
        digest: format!("sha256:{}", "b".repeat(64)),
        permissions: Default::default(),
        idempotency: "none".into(),
        redaction: "none".into(),
        persistence: "none".into(),
    }
}

#[tokio::test]
async fn invoker_defaults_use_context_and_exact_catalog_names() {
    // Arrange
    let bare = EchoInvoker;
    let catalog = CatalogInvoker {
        descriptor: descriptor(),
    };

    // Act
    let bare_has_capability = bare.has_capability("flektor.custom.action.v1");
    let bare_descriptor = bare.capability_descriptor("flektor.custom.action.v1");
    let value = bare
        .invoke_with_context(CapabilityInvocationRequest {
            capability: "flektor.custom.action.v1".into(),
            operation: "action".into(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input: json!({"value": 1}),
            context: CapabilityInvocationContext::default(),
        })
        .await
        .expect("context invocation");
    let exact_catalog_name = catalog.has_capability("flektor.custom.action.v1");
    let different_catalog_name = catalog.has_capability("flektor.custom.other.v1");
    let metadata = catalog.capability_descriptor("flektor.custom.action.v1");

    // Assert
    assert!(!bare_has_capability);
    assert!(bare_descriptor.is_none());
    assert_eq!(value["capability"], "flektor.custom.action.v1");
    assert!(exact_catalog_name);
    assert!(!different_catalog_name);
    assert_eq!(
        metadata.expect("descriptor").name,
        "flektor.custom.action.v1"
    );
}

#[tokio::test]
async fn required_invocations_validate_requirements_and_forward_context() {
    // Arrange
    let catalog = CatalogInvoker {
        descriptor: descriptor(),
    };
    let requirement = CapabilityRequirement::new(
        "flektor.custom.action.v1",
        CAPABILITY_REQUEST_SCHEMA_DIGEST,
        CAPABILITY_RESPONSE_SCHEMA_DIGEST,
    );
    let contextual = CapabilityInvocationRequest {
        capability: "ignored.name.v1".into(),
        operation: "action".into(),
        descriptor_digest: String::new(),
        request_schema_digest: String::new(),
        response_schema_digest: String::new(),
        input: json!("context"),
        context: CapabilityInvocationContext::default(),
    };
    let malformed = CapabilityRequirement::new("invalid", "bad", "bad");
    let incompatible = CapabilityRequirement::new(
        HTTP_REQUEST_CAPABILITY,
        CAPABILITY_REQUEST_SCHEMA_DIGEST,
        CAPABILITY_RESPONSE_SCHEMA_DIGEST,
    );
    let malformed_context = CapabilityInvocationRequest {
        capability: "ignored".into(),
        operation: String::new(),
        descriptor_digest: String::new(),
        request_schema_digest: String::new(),
        response_schema_digest: String::new(),
        input: Value::Null,
        context: CapabilityInvocationContext::default(),
    };

    // Act
    let result = catalog
        .invoke_required(&requirement, json!("input"))
        .await
        .expect("required");
    let contextual_result = catalog
        .invoke_required_with_context(&requirement, contextual)
        .await
        .expect("required with context");
    let malformed_result = catalog.invoke_required(&malformed, Value::Null).await;
    let incompatible_result = catalog.invoke_required(&incompatible, Value::Null).await;
    let malformed_context_result = catalog
        .invoke_required_with_context(&malformed, malformed_context)
        .await;

    // Assert
    assert_eq!(result["input"], "input");
    assert_eq!(contextual_result["capability"], "flektor.custom.action.v1");
    assert!(malformed_result.is_err());
    assert!(incompatible_result.is_err());
    assert!(malformed_context_result.is_err());
}

#[tokio::test]
async fn operator_error_helpers_preserve_typed_classification() {
    // Arrange
    let code = "code";
    let message = "message";

    // Act
    let error = OperatorError::new(code, message)
        .with_kind(ConnectorErrorKind::Transient)
        .with_retry_after_seconds(3);
    let cancellation = OperatorError::cancelled();
    let deadline = OperatorError::deadline_exceeded();
    let invalid = OperatorError::invalid("bad");
    let missing = OperatorError::capability_missing("x");
    let unauthorized = OperatorError::capability_unauthorized("x");
    let incompatible = OperatorError::capability_schema_incompatible("x");
    let failed = OperatorError::capability_provider_failed("offline");

    // Assert
    assert!(error.retryable());
    assert_eq!(error.retry_after_seconds, Some(3));
    assert_eq!(cancellation.kind, ConnectorErrorKind::Cancelled);
    assert_eq!(deadline.kind, ConnectorErrorKind::Timeout);
    assert_eq!(invalid.kind, ConnectorErrorKind::Validation);
    assert_eq!(missing.kind, ConnectorErrorKind::NotFound);
    assert_eq!(unauthorized.kind, ConnectorErrorKind::Authorization);
    assert_eq!(incompatible.kind, ConnectorErrorKind::Validation);
    assert_eq!(failed.kind, ConnectorErrorKind::Transient);
}

#[test]
fn operator_error_debug_redacts_provider_messages_and_details() {
    // Arrange
    let sentinel = "SENTINEL_PROVIDER_RESPONSE";
    let mut error = OperatorError::new("FLEKTOR.SQL.QUERY_FAILED", sentinel);
    error.details.insert("responseBody".into(), json!(sentinel));

    // Act
    let display = error.to_string();
    let debug = format!("{error:?}");

    // Assert
    assert!(display.contains("FLEKTOR.SQL.QUERY_FAILED"));
    assert!(!display.contains(sentinel));
    assert!(!debug.contains(sentinel));
    assert!(debug.contains("<redacted>"));
}

#[tokio::test]
async fn cancellation_and_unavailable_services_return_typed_failures() {
    // Arrange
    let cancellation = Arc::new(CancellationContext::default());
    cancellation.cancel();
    let services = ConnectorServices {
        cancellation,
        ..Default::default()
    };
    let artifacts = ConnectorServices::default().artifacts;
    let session = UploadSession {
        id: "upload".into(),
        media_type: None,
        size_hint: None,
        offset_bytes: 0,
        resume_token: None,
    };

    // Act
    let cancellation_error = services.check_cancelled().expect_err("cancelled");
    let write_error = artifacts.write_part(&session, b"chunk").await;
    let finish_error = artifacts.finish_upload(&session, None).await;
    let abort_result = artifacts.abort_upload(&session).await;
    let handler_error = UnavailableHandler.invoke(Invocation::default()).await;

    // Assert
    assert_eq!(cancellation_error.kind, ConnectorErrorKind::Cancelled);
    assert!(write_error.is_err());
    assert!(finish_error.is_err());
    assert!(abort_result.is_ok());
    assert!(handler_error.is_err());
}

#[test]
fn secret_resolution_is_bound_to_the_invocation_organization() {
    // Arrange
    let services = ConnectorServices {
        secrets: Arc::new(ScopedSecrets),
        ..Default::default()
    };
    let mut invocation = Invocation {
        metadata: [("organizationId".into(), json!("tenant-a"))]
            .into_iter()
            .collect(),
        services,
        ..Default::default()
    };

    // Act
    let direct = invocation.resolve_secret("TOKEN").expect("tenant secret");
    let cross_tenant = {
        let scoped = invocation
            .organization_scoped_secrets()
            .expect("tenant scoped resolver");
        scoped
            .resolve_for_organization("tenant-b", "TOKEN")
            .expect_err("cross-tenant resolver call")
    };
    invocation.metadata.clear();
    let missing_scope = invocation
        .resolve_secret("TOKEN")
        .expect_err("missing organization");

    // Assert
    assert_eq!(direct, b"tenant-secret");
    assert_eq!(cross_tenant.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(missing_scope.code, CAPABILITY_UNAUTHORIZED);
}

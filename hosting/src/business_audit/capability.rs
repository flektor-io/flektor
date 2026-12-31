//! Explicit append and query capability adapters for business audit records.

use crate::CapabilityBinding;
use async_trait::async_trait;
use flektor_contracts::ports::{
    AUDIT_APPEND_CAPABILITY, AUDIT_QUERY_CAPABILITY, AUDIT_TRUSTED_CONTEXT_METADATA_KEY,
    AuditActor, AuditAppendContext, AuditAttributesSchema, AuditError, AuditEventInput,
    AuditEventPage, AuditExecutionRef, AuditExternalQueryServicePort, AuditQuery,
    AuditReadAuthorizationPort, AuditStorePort,
};
pub use flektor_contracts::ports::{
    AuditExternalPrincipal, AuditExternalQueryAuthenticatorPort, AuditExternalQueryError,
};
use flektor_plugin_sdk::{
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityRequirement, ConnectorErrorKind,
    OperatorError,
};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;

/// Concurrent audit calls that one Host admits for each capability.
const AUDIT_MAX_IN_FLIGHT: usize = 16;

/// Service shared by an external audit HTTP endpoint and a consumer-owned authenticator.
/// Tenant identity always comes from the authenticated principal, never from query input.
pub struct AuditExternalQueryService {
    store: Arc<dyn AuditStorePort>,
    authenticator: Arc<dyn AuditExternalQueryAuthenticatorPort>,
    authorization: Arc<dyn AuditReadAuthorizationPort>,
}

impl AuditExternalQueryService {
    pub fn new(
        store: Arc<dyn AuditStorePort>,
        authenticator: Arc<dyn AuditExternalQueryAuthenticatorPort>,
        authorization: Arc<dyn AuditReadAuthorizationPort>,
    ) -> Self {
        Self {
            store,
            authenticator,
            authorization,
        }
    }

    pub async fn query(
        &self,
        bearer_token: &str,
        query: AuditQuery,
    ) -> Result<AuditEventPage, AuditExternalQueryError> {
        let principal = self.authenticate(bearer_token).await?;
        self.query_as(&principal, query).await
    }

    pub async fn authenticate(
        &self,
        bearer_token: &str,
    ) -> Result<AuditExternalPrincipal, AuditExternalQueryError> {
        let principal = self
            .authenticator
            .authenticate_bearer_token(bearer_token)
            .await?
            .ok_or(AuditExternalQueryError::Unauthenticated)?;
        if !valid_principal_text(&principal.tenant_id, 256)
            || !valid_principal_text(&principal.actor.r#type, 128)
            || !valid_principal_text(&principal.actor.id, 256)
        {
            return Err(AuditError::AuthorizationDenied.into());
        }
        Ok(principal)
    }

    pub(crate) async fn query_as(
        &self,
        principal: &AuditExternalPrincipal,
        mut query: AuditQuery,
    ) -> Result<AuditEventPage, AuditExternalQueryError> {
        query.normalize().map_err(AuditError::as_query_error)?;
        let allowed = self
            .authorization
            .authorize(&principal.actor, &principal.tenant_id, &query.filter)
            .await?;
        if !allowed {
            return Err(AuditError::AuthorizationDenied.into());
        }
        self.store
            .query(&principal.tenant_id, query)
            .await
            .map_err(AuditError::as_query_error)
            .map_err(Into::into)
    }
}

#[async_trait]
impl AuditExternalQueryServicePort for AuditExternalQueryService {
    async fn authenticate(
        &self,
        bearer_token: &str,
    ) -> Result<AuditExternalPrincipal, AuditExternalQueryError> {
        AuditExternalQueryService::authenticate(self, bearer_token).await
    }

    async fn query_authenticated(
        &self,
        principal: &AuditExternalPrincipal,
        query: AuditQuery,
    ) -> Result<AuditEventPage, AuditExternalQueryError> {
        self.query_as(principal, query).await
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TrustedAuditContext {
    tenant_id: String,
    actor: AuditActor,
    execution_ref: AuditExecutionRef,
    node_id: String,
}

/// Explicit business-audit append capability bound to one stable producer and attribute schema.
pub struct AuditAppendCapability {
    store: Arc<dyn AuditStorePort>,
    producer_id: String,
    attributes_schema: AuditAttributesSchema,
    request_schema_digest: String,
    response_schema_digest: String,
}

impl AuditAppendCapability {
    pub fn new(
        store: Arc<dyn AuditStorePort>,
        producer_id: impl Into<String>,
        attributes_schema: AuditAttributesSchema,
    ) -> Result<Self, AuditError> {
        let producer_id = producer_id.into();
        if producer_id.is_empty()
            || producer_id.len() > 128
            || !producer_id.is_ascii()
            || producer_id.trim() != producer_id
            || producer_id.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(AuditError::Invalid(
                "producerId must contain 1 to 128 stable ASCII bytes",
            ));
        }
        let mut schema: Value = serde_json::from_str(include_str!(
            "../../resources/contracts/schemas/flektor.audit.append.v1-request.schema.json"
        ))
        .map_err(|_| AuditError::StorageUnavailable)?;
        schema["properties"]["attributes"] = attributes_schema.schema().clone();
        // Two producers with the same attributes keep different schema identities.
        schema["x-flektor-producer"] = Value::String(producer_id.clone());
        let request_schema = serde_json::to_vec(&schema)
            .map_err(|_| AuditError::Invalid("append schema could not be canonicalized"))?;
        let request_schema_digest = digest(&request_schema);
        let response_schema_digest = schema_digest(include_str!(
            "../../resources/contracts/schemas/flektor.audit.append.v1-response.schema.json"
        ));
        Ok(Self {
            store,
            producer_id,
            attributes_schema,
            request_schema_digest,
            response_schema_digest,
        })
    }

    pub fn requirement(&self) -> CapabilityRequirement {
        CapabilityRequirement::new(
            AUDIT_APPEND_CAPABILITY,
            self.request_schema_digest.clone(),
            self.response_schema_digest.clone(),
        )
    }

    /// Build a Host binding with the schema identity registered for this producer.
    pub fn binding(self) -> Result<CapabilityBinding, OperatorError> {
        let requirement = self.requirement();
        CapabilityBinding::with_schema_digests(
            AUDIT_APPEND_CAPABILITY,
            requirement.request_schema_digest,
            requirement.response_schema_digest,
            Arc::new(self),
        )
    }
}

#[async_trait]
impl CapabilityInvoker for AuditAppendCapability {
    fn max_in_flight(&self, _capability: &str) -> Option<usize> {
        Some(AUDIT_MAX_IN_FLIGHT)
    }

    async fn invoke(&self, capability: &str, _input: Value) -> Result<Value, OperatorError> {
        if capability != AUDIT_APPEND_CAPABILITY {
            return Err(OperatorError::capability_missing(capability));
        }
        Err(authorization_denied(
            "audit append requires Host-authenticated execution context",
        ))
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        validate_request(
            &request,
            AUDIT_APPEND_CAPABILITY,
            "append",
            &self.request_schema_digest,
            &self.response_schema_digest,
        )?;
        let trusted = trusted_context(&request)?;
        let mut input: AuditEventInput = serde_json::from_value(request.input).map_err(|_| {
            OperatorError::new(
                "AUDIT_EVENT_INVALID",
                "append request does not match its schema",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        self.attributes_schema
            .validate(&input.attributes)
            .map_err(operator_error)?;
        match input.execution_ref.as_ref() {
            Some(reference) if reference != &trusted.execution_ref => {
                return Err(OperatorError::new(
                    "AUDIT_EVENT_INVALID",
                    "executionRef does not match the active execution",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            None => input.execution_ref = Some(trusted.execution_ref),
            _ => {}
        }
        match input.node_id.as_deref() {
            Some(node_id) if node_id != trusted.node_id => {
                return Err(OperatorError::new(
                    "AUDIT_EVENT_INVALID",
                    "nodeId does not match the active node",
                )
                .with_kind(ConnectorErrorKind::Validation));
            }
            None => input.node_id = Some(trusted.node_id),
            _ => {}
        }
        let receipt = self
            .store
            .append(
                AuditAppendContext {
                    tenant_id: trusted.tenant_id,
                    producer_id: self.producer_id.clone(),
                    actor: trusted.actor,
                },
                input,
            )
            .await
            .map_err(operator_error)?;
        serde_json::to_value(receipt).map_err(|_| {
            OperatorError::new(
                "AUDIT_STORAGE_UNAVAILABLE",
                "audit receipt could not be encoded",
            )
            .with_kind(ConnectorErrorKind::Transient)
        })
    }
}

/// Explicit tenant-scoped query capability. Construction requires an authorization adapter.
pub struct AuditQueryCapability {
    store: Arc<dyn AuditStorePort>,
    authorization: Arc<dyn AuditReadAuthorizationPort>,
    request_schema_digest: String,
    response_schema_digest: String,
}

impl AuditQueryCapability {
    pub fn new(
        store: Arc<dyn AuditStorePort>,
        authorization: Arc<dyn AuditReadAuthorizationPort>,
    ) -> Self {
        Self {
            store,
            authorization,
            request_schema_digest: schema_digest(include_str!(
                "../../resources/contracts/schemas/flektor.audit.query.v1-request.schema.json"
            )),
            response_schema_digest: schema_digest(include_str!(
                "../../resources/contracts/schemas/flektor.audit.query.v1-response.schema.json"
            )),
        }
    }

    pub fn requirement(&self) -> CapabilityRequirement {
        CapabilityRequirement::new(
            AUDIT_QUERY_CAPABILITY,
            self.request_schema_digest.clone(),
            self.response_schema_digest.clone(),
        )
    }

    /// Build a Host binding only after an explicit authorization policy was supplied.
    pub fn binding(self) -> Result<CapabilityBinding, OperatorError> {
        let requirement = self.requirement();
        CapabilityBinding::with_schema_digests(
            AUDIT_QUERY_CAPABILITY,
            requirement.request_schema_digest,
            requirement.response_schema_digest,
            Arc::new(self),
        )
    }
}

#[async_trait]
impl CapabilityInvoker for AuditQueryCapability {
    fn max_in_flight(&self, _capability: &str) -> Option<usize> {
        Some(AUDIT_MAX_IN_FLIGHT)
    }

    async fn invoke(&self, capability: &str, _input: Value) -> Result<Value, OperatorError> {
        if capability != AUDIT_QUERY_CAPABILITY {
            return Err(OperatorError::capability_missing(capability));
        }
        Err(authorization_denied(
            "audit query requires Host-authenticated execution context",
        ))
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        validate_request(
            &request,
            AUDIT_QUERY_CAPABILITY,
            "query",
            &self.request_schema_digest,
            &self.response_schema_digest,
        )?;
        let trusted = trusted_context(&request)?;
        let query: AuditQuery = serde_json::from_value(request.input).map_err(|_| {
            OperatorError::new(
                "AUDIT_QUERY_INVALID",
                "query request does not match its schema",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        let mut normalized = query.clone();
        normalized
            .normalize()
            .map_err(|error| operator_error(error.as_query_error()))?;
        let allowed = self
            .authorization
            .authorize(&trusted.actor, &trusted.tenant_id, &normalized.filter)
            .await
            .map_err(operator_error)?;
        if !allowed {
            return Err(operator_error(AuditError::AuthorizationDenied));
        }
        let page = self
            .store
            .query(&trusted.tenant_id, query)
            .await
            .map_err(operator_error)?;
        serde_json::to_value(page).map_err(|_| {
            OperatorError::new(
                "AUDIT_STORAGE_UNAVAILABLE",
                "audit page could not be encoded",
            )
            .with_kind(ConnectorErrorKind::Transient)
        })
    }
}

fn valid_principal_text(value: &str, max_bytes: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max_bytes && !value.bytes().any(|byte| byte == 0)
}

fn validate_request(
    request: &CapabilityInvocationRequest,
    capability: &str,
    operation: &str,
    request_schema_digest: &str,
    response_schema_digest: &str,
) -> Result<(), OperatorError> {
    if request.capability != capability {
        return Err(OperatorError::capability_missing(&request.capability));
    }
    if !request.operation.is_empty() && request.operation != operation {
        return Err(OperatorError::new(
            "FLEKTOR.CAPABILITY.INVALID",
            "audit capability operation does not match its binding",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    if request.request_schema_digest != request_schema_digest
        || request.response_schema_digest != response_schema_digest
    {
        return Err(OperatorError::new(
            "FLEKTOR.CAPABILITY.SCHEMA_INCOMPATIBLE",
            "audit schema identity does not match its registered producer",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    Ok(())
}

fn trusted_context(
    request: &CapabilityInvocationRequest,
) -> Result<TrustedAuditContext, OperatorError> {
    request
        .context
        .metadata
        .get(AUDIT_TRUSTED_CONTEXT_METADATA_KEY)
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .filter(|context: &TrustedAuditContext| {
            !context.tenant_id.trim().is_empty()
                && !context.actor.r#type.trim().is_empty()
                && !context.actor.id.trim().is_empty()
                && !context.execution_ref.execution_id.trim().is_empty()
                && !context.execution_ref.run_id.trim().is_empty()
                && !context.node_id.trim().is_empty()
        })
        .ok_or_else(|| authorization_denied("trusted audit context is unavailable"))
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
fn operator_error(error: AuditError) -> OperatorError {
    let kind = match error {
        AuditError::Invalid(_) | AuditError::QueryInvalid(_) | AuditError::CursorInvalid => {
            ConnectorErrorKind::Validation
        }
        AuditError::EventConflict => ConnectorErrorKind::Conflict,
        AuditError::AuthorizationDenied => ConnectorErrorKind::Authorization,
        AuditError::AuthorizationUnavailable | AuditError::StorageUnavailable => {
            ConnectorErrorKind::Transient
        }
    };
    OperatorError::new(error.code(), error.to_string()).with_kind(kind)
}

fn authorization_denied(message: &str) -> OperatorError {
    OperatorError::new("AUTHORIZATION_DENIED", message).with_kind(ConnectorErrorKind::Authorization)
}

fn digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

fn schema_digest(schema: &str) -> String {
    digest(schema.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::{
        AuditAppendCapability, AuditExternalPrincipal, AuditExternalQueryAuthenticatorPort,
        AuditExternalQueryError, AuditExternalQueryService, AuditQueryCapability,
    };
    use async_trait::async_trait;
    use flektor_contracts::ports::{
        AUDIT_APPEND_CAPABILITY, AUDIT_QUERY_CAPABILITY, AUDIT_TRUSTED_CONTEXT_METADATA_KEY,
        AuditActor, AuditAppendContext, AuditAttributesSchema, AuditError, AuditEventInput,
        AuditQuery, AuditQueryFilter, AuditReadAuthorizationPort, AuditResource, AuditStorePort,
    };
    use flektor_plugin_sdk::{
        CapabilityInvocationContext, CapabilityInvocationRequest, CapabilityInvoker,
        CapabilityRequirement,
    };
    use flektor_runtime::adapters::audit::InMemoryAuditStore;
    use serde_json::{Value, json};
    use std::collections::BTreeSet;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    struct FixedAuthorization(bool);

    #[async_trait]
    impl AuditReadAuthorizationPort for FixedAuthorization {
        async fn authorize(
            &self,
            _actor: &AuditActor,
            _tenant_id: &str,
            _filter: &AuditQueryFilter,
        ) -> Result<bool, AuditError> {
            Ok(self.0)
        }
    }

    struct FixedAuthenticator(Option<AuditExternalPrincipal>);

    #[async_trait]
    impl AuditExternalQueryAuthenticatorPort for FixedAuthenticator {
        async fn authenticate_bearer_token(
            &self,
            _bearer_token: &str,
        ) -> Result<Option<AuditExternalPrincipal>, AuditError> {
            Ok(self.0.clone())
        }
    }

    #[derive(Default)]
    struct IdempotentPaymentProvider {
        keys: Mutex<BTreeSet<String>>,
        charges: AtomicUsize,
    }

    impl IdempotentPaymentProvider {
        fn authorize(&self, key: &str) -> &'static str {
            let first_attempt = self
                .keys
                .lock()
                .expect("payment key lock")
                .insert(key.into());
            if first_attempt {
                self.charges.fetch_add(1, Ordering::SeqCst);
                "unknown"
            } else {
                "succeeded"
            }
        }
    }

    fn attributes_schema() -> AuditAttributesSchema {
        AuditAttributesSchema::new(json!({
            "type":"object",
            "properties":{"order_id":{"type":"string"}},
            "required":["order_id"],
            "additionalProperties":false
        }))
        .expect("attribute schema")
    }

    fn request_context(tenant_id: &str) -> CapabilityInvocationContext {
        CapabilityInvocationContext {
            request_id: "exec-1".into(),
            metadata: [(
                AUDIT_TRUSTED_CONTEXT_METADATA_KEY.into(),
                json!({
                    "tenantId":tenant_id,
                    "actor":{"type":"user","id":"user-7"},
                    "executionRef":{"executionId":"exec-1","runId":"run-3"},
                    "nodeId":"payment"
                }),
            )]
            .into(),
            ..Default::default()
        }
    }

    async fn append_payment_event(
        capability: &AuditAppendCapability,
        event_key: &str,
        event_type: &str,
        result: &str,
    ) -> Value {
        let requirement = capability.requirement();
        capability
            .invoke_with_context(CapabilityInvocationRequest {
                capability: AUDIT_APPEND_CAPABILITY.into(),
                operation: "append".into(),
                descriptor_digest: String::new(),
                request_schema_digest: requirement.request_schema_digest,
                response_schema_digest: requirement.response_schema_digest,
                input: json!({
                    "eventKey":event_key,
                    "eventType":event_type,
                    "occurredAt":"2026-09-27T14:20:03Z",
                    "resource":{"type":"payment","id":"payment-1"},
                    "action":"authorize",
                    "result":result,
                    "attributes":{"order_id":"order-1","amount_minor":1299}
                }),
                context: request_context("org/shop/prod"),
            })
            .await
            .expect("append payment audit event")
    }

    fn capability_request(
        requirement: CapabilityRequirement,
        name: &str,
        operation: &str,
        input: Value,
        context: CapabilityInvocationContext,
    ) -> CapabilityInvocationRequest {
        CapabilityInvocationRequest {
            capability: name.into(),
            operation: operation.into(),
            descriptor_digest: String::new(),
            request_schema_digest: requirement.request_schema_digest,
            response_schema_digest: requirement.response_schema_digest,
            input,
            context,
        }
    }

    #[tokio::test]
    async fn append_injects_host_identity_and_rejects_schema_or_execution_spoofing() {
        // Arrange
        let store =
            Arc::new(InMemoryAuditStore::new(b"test key with more than 32 bytes length").unwrap());
        let capability = AuditAppendCapability::new(
            store.clone() as Arc<dyn AuditStorePort>,
            "checkout",
            attributes_schema(),
        )
        .expect("append capability");
        let input = json!({
            "eventKey":"payment-1:requested",
            "eventType":"payment.authorization.requested",
            "occurredAt":"2026-09-27T14:20:03Z",
            "resource":{"type":"payment","id":"payment-1"},
            "action":"authorize",
            "result":"requested",
            "attributes":{"order_id":"order-1"}
        });
        let request = capability_request(
            capability.requirement(),
            AUDIT_APPEND_CAPABILITY,
            "append",
            input.clone(),
            request_context("org/shop/prod"),
        );
        // Act
        let appended = capability
            .invoke_with_context(request.clone())
            .await
            .expect("append event");
        let denied_unknown_attribute = capability
            .invoke_with_context(CapabilityInvocationRequest {
                input: json!({
                    "eventKey":"payment-1:bad",
                    "eventType":"payment.authorization.requested",
                    "occurredAt":"2026-09-27T14:20:03Z",
                    "resource":{"type":"payment","id":"payment-1"},
                    "action":"authorize",
                    "result":"requested",
                    "attributes":{"order_id":"order-1","extra":"sensitive"}
                }),
                ..request.clone()
            })
            .await;
        let denied_wrong_execution = capability
            .invoke_with_context(CapabilityInvocationRequest {
                input: json!({
                    "eventKey":"payment-1:spoof",
                    "eventType":"payment.authorization.requested",
                    "occurredAt":"2026-09-27T14:20:03Z",
                    "executionRef":{"executionId":"other","runId":"run-3"},
                    "resource":{"type":"payment","id":"payment-1"},
                    "action":"authorize",
                    "result":"requested",
                    "attributes":{"order_id":"order-1"}
                }),
                ..request.clone()
            })
            .await;
        let denied_host_field = capability
            .invoke_with_context(CapabilityInvocationRequest {
                input: json!({
                    "tenantId":"other-tenant",
                    "eventKey":"payment-1:tenant-spoof",
                    "eventType":"payment.authorization.requested",
                    "occurredAt":"2026-09-27T14:20:03Z",
                    "resource":{"type":"payment","id":"payment-1"},
                    "action":"authorize",
                    "result":"requested",
                    "attributes":{"order_id":"order-1"}
                }),
                ..request.clone()
            })
            .await;
        let stored = store
            .query("org/shop/prod", AuditQuery::default())
            .await
            .expect("read appended event");

        // Assert
        assert_eq!(appended["sequence"], 1);
        assert_eq!(stored.events[0].actor.id, "user-7");
        assert_eq!(stored.events[0].producer_id, "checkout");
        assert_eq!(
            stored.events[0]
                .input
                .execution_ref
                .as_ref()
                .unwrap()
                .execution_id,
            "exec-1"
        );
        assert_eq!(stored.events[0].input.node_id.as_deref(), Some("payment"));
        assert_eq!(
            denied_unknown_attribute.expect_err("unknown field").code,
            "AUDIT_EVENT_INVALID"
        );
        assert_eq!(
            denied_wrong_execution.expect_err("execution spoof").code,
            "AUDIT_EVENT_INVALID"
        );
        assert_eq!(
            denied_host_field.expect_err("host field spoof").code,
            "AUDIT_EVENT_INVALID"
        );
    }

    #[tokio::test]
    async fn query_requires_explicit_authorization_and_trusted_tenant_context() {
        // Arrange
        let store =
            Arc::new(InMemoryAuditStore::new(b"test key with more than 32 bytes length").unwrap());
        let denied = AuditQueryCapability::new(
            store.clone() as Arc<dyn AuditStorePort>,
            Arc::new(FixedAuthorization(false)),
        );
        let allowed = AuditQueryCapability::new(
            store.clone() as Arc<dyn AuditStorePort>,
            Arc::new(FixedAuthorization(true)),
        );
        let expected = allowed.requirement();
        let make_request = |context| CapabilityInvocationRequest {
            capability: AUDIT_QUERY_CAPABILITY.into(),
            operation: "query".into(),
            descriptor_digest: String::new(),
            request_schema_digest: expected.request_schema_digest.clone(),
            response_schema_digest: expected.response_schema_digest.clone(),
            input: json!({"filter":{},"pageSize":10}),
            context,
        };

        // Act
        let denied_result = denied
            .invoke_with_context(make_request(request_context("org/shop/prod")))
            .await;
        let authorized_result = allowed
            .invoke_with_context(make_request(request_context("org/shop/prod")))
            .await;
        let missing_context = allowed
            .invoke_with_context(make_request(CapabilityInvocationContext::default()))
            .await;
        let mut invalid_query_request = make_request(request_context("org/shop/prod"));
        invalid_query_request.input = json!({"pageSize":101});
        let invalid_query = allowed.invoke_with_context(invalid_query_request).await;

        // Assert
        assert_eq!(
            denied_result.expect_err("authorization denial").code,
            "AUTHORIZATION_DENIED"
        );
        assert_eq!(
            authorized_result.expect("authorized query")["events"],
            json!([])
        );
        assert_eq!(
            missing_context.expect_err("missing host context").code,
            "AUTHORIZATION_DENIED"
        );
        assert_eq!(
            invalid_query.expect_err("invalid page size").code,
            "AUDIT_QUERY_INVALID"
        );
    }

    #[tokio::test]
    async fn payment_retry_reconciles_ambiguous_provider_result_without_distributed_atomicity() {
        // Arrange
        let store =
            Arc::new(InMemoryAuditStore::new(b"test key with more than 32 bytes length").unwrap());
        let attributes_schema = AuditAttributesSchema::new(json!({
            "type":"object",
            "properties":{
                "order_id":{"type":"string"},
                "amount_minor":{"type":"integer"}
            },
            "required":["order_id","amount_minor"],
            "additionalProperties":false
        }))
        .expect("payment attributes schema");
        let capability = AuditAppendCapability::new(
            store.clone() as Arc<dyn AuditStorePort>,
            "checkout",
            attributes_schema,
        )
        .expect("append provider");
        let payment_provider = IdempotentPaymentProvider::default();
        let payment_key = "payment-1:authorize:v1";

        // Act
        let lost_intent_receipt = append_payment_event(
            &capability,
            "payment-1:authorization-requested:v1",
            "payment.authorization.requested",
            "requested",
        )
        .await;
        let unknown_result = payment_provider.authorize(payment_key);
        append_payment_event(
            &capability,
            "payment-1:authorization-unknown:v1",
            "payment.authorization.unknown",
            unknown_result,
        )
        .await;
        let retried_intent_receipt = append_payment_event(
            &capability,
            "payment-1:authorization-requested:v1",
            "payment.authorization.requested",
            "requested",
        )
        .await;
        let reconciled_result = payment_provider.authorize(payment_key);
        append_payment_event(
            &capability,
            "payment-1:authorization-result:v1",
            "payment.authorization.succeeded",
            reconciled_result,
        )
        .await;
        let page = store
            .query("org/shop/prod", AuditQuery::default())
            .await
            .expect("query audit timeline");

        // Assert
        assert_eq!(lost_intent_receipt, retried_intent_receipt);
        assert_eq!(payment_provider.charges.load(Ordering::SeqCst), 1);
        assert_eq!(page.events.len(), 3);
        assert_eq!(
            page.events
                .iter()
                .map(|event| event.input.event_type.as_str())
                .collect::<Vec<_>>(),
            [
                "payment.authorization.requested",
                "payment.authorization.unknown",
                "payment.authorization.succeeded",
            ]
        );
    }

    #[tokio::test]
    async fn external_query_uses_authenticated_tenant_and_authorizes_before_storage_read() {
        // Arrange
        let store = Arc::new(
            InMemoryAuditStore::new(b"test key with more than 32 bytes length")
                .expect("cursor signer"),
        );
        for tenant_id in ["tenant-a", "tenant-b"] {
            store
                .append(
                    AuditAppendContext {
                        tenant_id: tenant_id.into(),
                        producer_id: "checkout".into(),
                        actor: AuditActor {
                            r#type: "user".into(),
                            id: "actor-7".into(),
                        },
                    },
                    AuditEventInput {
                        event_key: format!("{tenant_id}:accepted:v1"),
                        event_type: "order.accepted".into(),
                        occurred_at: "2026-09-27T14:20:03Z".into(),
                        execution_ref: None,
                        node_id: None,
                        resource: AuditResource {
                            r#type: "order".into(),
                            id: "shared-order-id".into(),
                        },
                        action: "accept".into(),
                        result: "accepted".into(),
                        attributes: json!({"status":"accepted"}),
                    },
                )
                .await
                .expect("append fixture event");
        }
        let service = AuditExternalQueryService::new(
            store,
            Arc::new(FixedAuthenticator(Some(AuditExternalPrincipal {
                tenant_id: "tenant-a".into(),
                actor: AuditActor {
                    r#type: "user".into(),
                    id: "support-user".into(),
                },
            }))),
            Arc::new(FixedAuthorization(true)),
        );

        // Act
        let page = service
            .query(
                "valid-token",
                AuditQuery {
                    filter: AuditQueryFilter {
                        resource: Some(AuditResource {
                            r#type: "order".into(),
                            id: "shared-order-id".into(),
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .expect("authorized tenant query");

        // Assert
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].tenant_id, "tenant-a");
        assert_eq!(page.events[0].input.event_key, "tenant-a:accepted:v1");
    }

    #[tokio::test]
    async fn external_query_rejects_invalid_bearer_and_denied_read_policy() {
        // Arrange
        let store = Arc::new(
            InMemoryAuditStore::new(b"test key with more than 32 bytes length")
                .expect("cursor signer"),
        );
        let unauthenticated = AuditExternalQueryService::new(
            store.clone(),
            Arc::new(FixedAuthenticator(None)),
            Arc::new(FixedAuthorization(true)),
        );
        let forbidden = AuditExternalQueryService::new(
            store,
            Arc::new(FixedAuthenticator(Some(AuditExternalPrincipal {
                tenant_id: "tenant-a".into(),
                actor: AuditActor {
                    r#type: "user".into(),
                    id: "support-user".into(),
                },
            }))),
            Arc::new(FixedAuthorization(false)),
        );

        // Act
        let unauthenticated_result = unauthenticated
            .query("invalid-token", AuditQuery::default())
            .await;
        let forbidden_result = forbidden.query("valid-token", AuditQuery::default()).await;

        // Assert
        assert!(matches!(
            unauthenticated_result,
            Err(AuditExternalQueryError::Unauthenticated)
        ));
        assert!(matches!(
            forbidden_result,
            Err(AuditExternalQueryError::Audit(
                AuditError::AuthorizationDenied
            ))
        ));
    }
}

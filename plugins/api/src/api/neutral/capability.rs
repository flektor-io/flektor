//! Capability provider descriptors, idempotency, and effect metadata.

use crate::plugins::api::neutral::invocation::{CapabilityInvoker, OperatorError};
use crate::plugins::api::neutral::payload::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL, ConnectorErrorKind,
    PAYLOAD_HARD_MAX_BYTES,
};
use crate::plugins::api::neutral::{
    ConnectorError, base32_no_pad, canonicalize_json, is_sha256_digest,
    is_versioned_capability_name,
};
use crate::plugins::api::types::sha256_hex;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Capability name and request/response schema digests required by an operator.
pub struct CapabilityRequirement {
    /// Exact versioned capability name.
    pub name: String,
    /// SHA-256 digest of the accepted request schema.
    pub request_schema_digest: String,
    /// SHA-256 digest of the returned response schema.
    pub response_schema_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
/// Secret access promised by a capability provider.
#[non_exhaustive]
pub enum CapabilitySecretMode {
    /// The provider does not resolve secret handles.
    None,
    /// The provider may resolve opaque handles through the Host.
    Handles,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Versioned contract and policy metadata for one Host capability.
pub struct CapabilityDescriptor {
    /// Exact versioned capability identifier.
    pub name: String,
    /// Operation name handled by the provider.
    pub operation: String,
    /// Version of this capability descriptor contract.
    pub descriptor_version: String,
    /// Short display label for the capability.
    pub label: String,
    /// Human-readable description of the operation.
    pub description: String,
    /// Owning organization or package namespace.
    pub owner: String,
    /// Connector package that declares the capability.
    pub package_id: String,
    /// Serialized request schema document.
    pub request_schema: String,
    /// Serialized response schema document.
    pub response_schema: String,
    /// SHA-256 digest of `request_schema`.
    pub request_schema_digest: String,
    /// SHA-256 digest of `response_schema`.
    pub response_schema_digest: String,
    /// Secret-handle support declared by the provider.
    pub secrets: CapabilitySecretMode,
    /// Whether the operation requires Host-authorized outbound network access.
    pub egress: bool,
    /// Declares that a call spends most of its time awaiting an external system. It is separate
    /// from `egress` and does not change how the call is routed, retried, or cancelled.
    #[serde(default, skip_serializing_if = "is_false")]
    pub awaits_external: bool,
    /// Whether the provider may safely retry a failed call.
    pub retryable: bool,
    /// Whether the provider observes cancellation requests.
    pub cancellable: bool,
    /// Maximum serialized request or response size in bytes.
    pub max_payload_bytes: u64,
    /// SHA-256 digest of the canonical descriptor contents.
    pub digest: String,
    /// Permissions required to invoke the capability.
    #[serde(default)]
    pub permissions: BTreeSet<String>,
    /// Declared idempotency behavior for external effects.
    #[serde(default = "default_capability_idempotency")]
    pub idempotency: String,
    /// Declared redaction behavior for request and error data.
    #[serde(default = "default_capability_redaction")]
    pub redaction: String,
    /// Declared persistence behavior for provider state.
    #[serde(default = "default_capability_persistence")]
    pub persistence: String,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn default_capability_idempotency() -> String {
    "none".into()
}

fn default_capability_redaction() -> String {
    "none".into()
}

fn default_capability_persistence() -> String {
    "none".into()
}

impl CapabilityDescriptor {
    /// Checks required identity, schema digests, and payload bounds.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if !is_versioned_capability_name(&self.name)
            || self.operation.trim().is_empty()
            || self.descriptor_version != CAPABILITY_PROVIDER_CONTRACT_VERSION
            || self.label.trim().is_empty()
            || self.description.trim().is_empty()
            || self.owner.trim().is_empty()
            || self.package_id.trim().is_empty()
            || self.request_schema.trim().is_empty()
            || self.response_schema.trim().is_empty()
            || !is_sha256_digest(&self.request_schema_digest)
            || !is_sha256_digest(&self.response_schema_digest)
            || self.max_payload_bytes == 0
            || self.max_payload_bytes > PAYLOAD_HARD_MAX_BYTES
            || !is_sha256_digest(&self.digest)
            || self.idempotency.trim().is_empty()
            || self.redaction.trim().is_empty()
            || self.persistence.trim().is_empty()
        {
            return Err(ConnectorError::InvalidManifest(format!(
                "capability descriptor {} is invalid",
                self.name
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Stable identifier and version for a capability provider.
pub struct CapabilityProviderIdentity {
    /// Provider identifier within the connector ecosystem.
    pub id: String,
    /// Provider implementation version.
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Validated catalog of capabilities implemented by one provider.
pub struct CapabilityProviderCatalog {
    /// Capability provider protocol identifier.
    pub protocol: String,
    /// Capability provider contract version.
    pub contract_version: String,
    /// Identity shared by each capability in the catalog.
    pub provider: CapabilityProviderIdentity,
    /// Capability descriptors published by the provider.
    pub capabilities: Vec<CapabilityDescriptor>,
}

impl CapabilityProviderCatalog {
    /// Validates the provider header and each unique capability descriptor.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.protocol != CAPABILITY_PROVIDER_PROTOCOL
            || self.contract_version != CAPABILITY_PROVIDER_CONTRACT_VERSION
            || self.provider.id.trim().is_empty()
            || self.provider.version.trim().is_empty()
            || self.capabilities.is_empty()
        {
            return Err(ConnectorError::InvalidManifest(
                "capability provider catalog header is invalid".into(),
            ));
        }
        let mut names = BTreeSet::new();
        for descriptor in &self.capabilities {
            descriptor.validate()?;
            if !names.insert(descriptor.name.clone()) {
                return Err(ConnectorError::InvalidManifest(format!(
                    "capability provider catalog contains duplicate {}",
                    descriptor.name
                )));
            }
        }
        Ok(())
    }

    /// Finds a capability by its exact versioned name.
    pub fn capability(&self, name: &str) -> Option<&CapabilityDescriptor> {
        self.capabilities.iter().find(|item| item.name == name)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Maximum payload and catalog size accepted from a provider.
pub struct ProviderLimits {
    /// Maximum request or response size in bytes.
    pub max_payload_bytes: u64,
    /// Maximum number of descriptors the provider may publish.
    pub max_capabilities: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Policy for secret access through a capability provider.
#[non_exhaustive]
pub enum ProviderSecretPolicy {
    /// The provider does not receive secret handles.
    None,
    /// The provider resolves opaque handles through Host callbacks.
    Handles,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Outbound network policy declared by a capability provider.
#[non_exhaustive]
pub enum ProviderEgressPolicy {
    /// The provider cannot request network access.
    Disabled,
    /// The Host authorizes and mediates provider egress.
    HostAuthorized,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Persistence policy declared by a capability provider.
#[non_exhaustive]
pub enum ProviderPersistencePolicy {
    /// The provider retains no state between invocations.
    None,
    /// Provider persistence is supplied through explicit Host configuration.
    Configured,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Normalized provider capability and policy information derived from a catalog.
pub struct ProviderDescriptor {
    /// Stable provider identity.
    pub provider: CapabilityProviderIdentity,
    /// Connector package that owns the provider capabilities.
    pub connector_package_id: String,
    /// Sorted exact capability names exposed by this provider.
    pub capability_names: Vec<String>,
    /// Capability name to complete descriptor digest mapping.
    pub capability_descriptor_digests: BTreeMap<String, String>,
    /// Capability name to request schema digest mapping.
    pub request_schema_digests: BTreeMap<String, String>,
    /// Capability name to response schema digest mapping.
    pub response_schema_digests: BTreeMap<String, String>,
    /// Maximum payload and catalog size advertised by this provider.
    pub supported_limits: ProviderLimits,
    /// Secret access policy shared by the provider catalog.
    pub secret_policy: ProviderSecretPolicy,
    /// Network access policy shared by the provider catalog.
    pub egress_policy: ProviderEgressPolicy,
    /// Persistence policy shared by the provider catalog.
    pub persistence_policy: ProviderPersistencePolicy,
}

impl ProviderDescriptor {
    /// Builds and validates a provider descriptor from its capability catalog.
    pub fn from_catalog(catalog: &CapabilityProviderCatalog) -> Result<Self, ConnectorError> {
        catalog.validate()?;
        let first = catalog.capabilities.first().ok_or_else(|| {
            ConnectorError::InvalidManifest("provider catalog has no capabilities".into())
        })?;
        let mut capability_names = Vec::with_capacity(catalog.capabilities.len());
        let mut capability_descriptor_digests = BTreeMap::new();
        let mut request_schema_digests = BTreeMap::new();
        let mut response_schema_digests = BTreeMap::new();
        for descriptor in &catalog.capabilities {
            if descriptor.package_id != first.package_id
                || descriptor.secrets != first.secrets
                || descriptor.egress != first.egress
                || descriptor.persistence != first.persistence
            {
                return Err(ConnectorError::InvalidManifest(
                    "provider catalog mixes connector or policy identities".into(),
                ));
            }
            capability_names.push(descriptor.name.clone());
            capability_descriptor_digests
                .insert(descriptor.name.clone(), descriptor.digest.clone());
            request_schema_digests.insert(
                descriptor.name.clone(),
                descriptor.request_schema_digest.clone(),
            );
            response_schema_digests.insert(
                descriptor.name.clone(),
                descriptor.response_schema_digest.clone(),
            );
        }
        capability_names.sort();
        let descriptor = Self {
            provider: catalog.provider.clone(),
            connector_package_id: first.package_id.clone(),
            capability_names,
            capability_descriptor_digests,
            request_schema_digests,
            response_schema_digests,
            supported_limits: ProviderLimits {
                max_payload_bytes: catalog
                    .capabilities
                    .iter()
                    .map(|item| item.max_payload_bytes)
                    .max()
                    .unwrap_or_default(),
                max_capabilities: catalog.capabilities.len() as u32,
            },
            secret_policy: match first.secrets {
                CapabilitySecretMode::None => ProviderSecretPolicy::None,
                CapabilitySecretMode::Handles => ProviderSecretPolicy::Handles,
            },
            egress_policy: if first.egress {
                ProviderEgressPolicy::HostAuthorized
            } else {
                ProviderEgressPolicy::Disabled
            },
            persistence_policy: match first.persistence.as_str() {
                "none" => ProviderPersistencePolicy::None,
                "configured" => ProviderPersistencePolicy::Configured,
                _ => {
                    return Err(ConnectorError::InvalidManifest(
                        "provider persistence policy is unsupported".into(),
                    ));
                }
            },
        };
        descriptor.validate()?;
        Ok(descriptor)
    }

    /// Validates capability names, digest maps, limits, and provider identity.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.provider.id.trim().is_empty()
            || self.provider.version.trim().is_empty()
            || self.connector_package_id.trim().is_empty()
            || self.capability_names.is_empty()
            || self.capability_names.len() != self.capability_descriptor_digests.len()
            || self.capability_names.len() != self.request_schema_digests.len()
            || self.capability_names.len() != self.response_schema_digests.len()
            || self.supported_limits.max_payload_bytes == 0
            || self.supported_limits.max_capabilities == 0
            || self.supported_limits.max_capabilities < self.capability_names.len() as u32
        {
            return Err(ConnectorError::InvalidManifest(
                "provider descriptor shape is invalid".into(),
            ));
        }
        for name in &self.capability_names {
            if !is_versioned_capability_name(name)
                || !self
                    .capability_descriptor_digests
                    .get(name)
                    .is_some_and(|value| is_sha256_digest(value))
                || !self
                    .request_schema_digests
                    .get(name)
                    .is_some_and(|value| is_sha256_digest(value))
                || !self
                    .response_schema_digests
                    .get(name)
                    .is_some_and(|value| is_sha256_digest(value))
            {
                return Err(ConnectorError::InvalidManifest(
                    "provider descriptor digest map is invalid".into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Invocation identity and request-scoped context forwarded to a provider.
pub struct CapabilityInvocationContext {
    /// Host-generated identifier for this capability request.
    pub request_id: String,
    /// Workflow operator invocation identifier.
    pub invocation_id: String,
    /// One-based invocation attempt number.
    pub attempt: u32,
    /// Optional absolute deadline as Unix time in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_unix_ms: Option<u64>,
    /// Retry-stable idempotency key for the external effect.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub idempotency_key: String,
    /// W3C trace parent propagated from the workflow execution.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub traceparent: String,
    /// W3C trace state propagated from the workflow execution.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tracestate: String,
    /// W3C baggage propagated from the workflow execution.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub baggage: String,
    /// Authenticated principal identifier, when available.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub principal: String,
    /// Whether the operation must avoid undeclared external effects.
    #[serde(default)]
    pub hermetic: bool,
    /// Opaque Host-authorized egress policy bytes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub egress_policy_json: Vec<u8>,
    /// Additional request metadata supplied by the Host.
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
    /// Opaque secret handles allowed for the request.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_handles: Vec<String>,
    /// Host resource references available to the provider.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resource_refs: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Capability call with descriptor pins and request-scoped context.
pub struct CapabilityInvocationRequest {
    /// Exact versioned capability to invoke.
    pub capability: String,
    /// Operation name declared by the capability descriptor.
    pub operation: String,
    /// Digest of the complete capability descriptor.
    pub descriptor_digest: String,
    /// Digest of the request schema declared in the catalog.
    pub request_schema_digest: String,
    /// Digest of the response schema declared in the catalog.
    pub response_schema_digest: String,
    /// JSON input for the capability operation.
    pub input: Value,
    /// Invocation identity and propagated Host metadata.
    pub context: CapabilityInvocationContext,
}

#[async_trait]
/// Serves a validated catalog of Host capabilities.
pub trait CapabilityProvider: Send + Sync {
    /// Returns the provider catalog used to validate requests.
    fn catalog(&self) -> &CapabilityProviderCatalog;

    /// Returns a provider-owned concurrency ceiling for a capability when it is known.
    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        let _ = capability;
        None
    }

    /// Reports provider health before a Host starts routing invocations to it.
    async fn health(&self) -> Result<(), OperatorError> {
        Ok(())
    }

    /// Validates and executes one capability request.
    async fn invoke(&self, request: CapabilityInvocationRequest) -> Result<Value, OperatorError>;
}

/// Implements a provider by validating requests against a catalog and forwarding them to an invoker.
pub struct CapabilityInvokerProvider {
    catalog: CapabilityProviderCatalog,
    invoker: Arc<dyn CapabilityInvoker>,
}

impl CapabilityInvokerProvider {
    /// Creates a provider after validating its catalog.
    pub fn new(
        catalog: CapabilityProviderCatalog,
        invoker: Arc<dyn CapabilityInvoker>,
    ) -> Result<Self, ConnectorError> {
        catalog.validate()?;
        Ok(Self { catalog, invoker })
    }

    fn validate_request(
        &self,
        request: &CapabilityInvocationRequest,
    ) -> Result<CapabilityRequirement, OperatorError> {
        let descriptor = self
            .catalog
            .capability(&request.capability)
            .ok_or_else(|| {
                OperatorError::new(CAPABILITY_MISSING, request.capability.clone())
                    .with_kind(ConnectorErrorKind::Authorization)
            })?;
        if descriptor.operation != request.operation
            || descriptor.digest != request.descriptor_digest
            || descriptor.request_schema_digest != request.request_schema_digest
            || descriptor.response_schema_digest != request.response_schema_digest
        {
            return Err(OperatorError::capability_schema_incompatible(
                &request.capability,
            ));
        }
        let payload_size = serde_json::to_vec(&request.input)
            .map_err(|error| OperatorError::new(CAPABILITY_INVALID, error.to_string()))?
            .len() as u64;
        if payload_size > descriptor.max_payload_bytes {
            return Err(OperatorError::new(
                "FLEKTOR.CAPABILITY.PAYLOAD_TOO_LARGE",
                "capability input exceeds the descriptor limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        Ok(CapabilityRequirement::new(
            request.capability.clone(),
            request.request_schema_digest.clone(),
            request.response_schema_digest.clone(),
        ))
    }
}

#[async_trait]
impl CapabilityProvider for CapabilityInvokerProvider {
    fn catalog(&self) -> &CapabilityProviderCatalog {
        &self.catalog
    }

    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        self.invoker.max_in_flight(capability)
    }

    async fn invoke(&self, request: CapabilityInvocationRequest) -> Result<Value, OperatorError> {
        let requirement = self.validate_request(&request)?;
        let descriptor = self
            .catalog
            .capability(&request.capability)
            .ok_or_else(|| OperatorError::capability_missing(&request.capability))?;
        let output = self
            .invoker
            .invoke_required_with_context(&requirement, request)
            .await?;
        let output_size = serde_json::to_vec(&output)
            .map_err(|error| OperatorError::new(CAPABILITY_INVALID, error.to_string()))?
            .len() as u64;
        if output_size > descriptor.max_payload_bytes {
            return Err(OperatorError::new(
                "FLEKTOR.CAPABILITY.PAYLOAD_TOO_LARGE",
                "capability output exceeds the descriptor limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        Ok(output)
    }
}

/// Default request schema digest for capabilities without a specialized contract.
pub const CAPABILITY_REQUEST_SCHEMA_DIGEST: &str =
    "sha256:bd10fca435837ce538ce05259e7b681a787064cb059af65fe4a46850656c1e1a";
/// Default response schema digest for capabilities without a specialized contract.
pub const CAPABILITY_RESPONSE_SCHEMA_DIGEST: &str =
    "sha256:dc47253e280d7d2271a5d16286528a023ea2c2a7145023de426164913b07a0f5";
/// Versioned capability for making an HTTP request through the Host.
pub const HTTP_REQUEST_CAPABILITY: &str = "flektor.http.request.v1";
/// Versioned capability for making a GraphQL request through the Host.
pub const HTTP_GRAPHQL_CAPABILITY: &str = "flektor.http.graphql.v1";
/// Versioned capability for S3 object transfer through the Host.
pub const S3_TRANSFER_CAPABILITY: &str = "flektor.s3.transfer.v1";
/// Request schema digest for [`HTTP_REQUEST_CAPABILITY`].
pub const HTTP_REQUEST_REQUEST_SCHEMA_DIGEST: &str =
    "sha256:62a368e4fc1fd3f2d23a3dd83b8221f90211b5237b43f82f1a71e79a7913dbf2";
/// Response schema digest for [`HTTP_REQUEST_CAPABILITY`].
pub const HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST: &str =
    "sha256:30fb5d295cd371785501dea873b4609d3db2ec44f23809aa133632745324922b";
/// Request schema digest for [`HTTP_GRAPHQL_CAPABILITY`].
pub const HTTP_GRAPHQL_REQUEST_SCHEMA_DIGEST: &str =
    "sha256:2a9a598a29367c4b5ce44e22acf7d7e8939e673ef3fe6f9262542dd3e75ac664";
/// Response schema digest for [`HTTP_GRAPHQL_CAPABILITY`].
pub const HTTP_GRAPHQL_RESPONSE_SCHEMA_DIGEST: &str =
    "sha256:b6523f6c05c4ae4ec088b010473922147afffcc891024163bda9cda8f29ed0cd";
/// Request schema digest for [`S3_TRANSFER_CAPABILITY`].
pub const S3_TRANSFER_REQUEST_SCHEMA_DIGEST: &str =
    "sha256:7d24f69bdb7a64ffb3e151e68ecffce0f9c3e449a2b9f89703fd62809fb6b6b2";
/// Response schema digest for [`S3_TRANSFER_CAPABILITY`].
pub const S3_TRANSFER_RESPONSE_SCHEMA_DIGEST: &str =
    "sha256:46bcd03faed82a273345ee7ae22c807c2aefb03c72d06dfeb13ae4f42d3bd9e2";
/// Versioned capability for publishing one message.
pub const MESSAGING_PUBLISH_CAPABILITY: &str = "flektor.messaging.publish.v1";
/// Request schema digest for [`MESSAGING_PUBLISH_CAPABILITY`].
pub const MESSAGING_PUBLISH_REQUEST_SCHEMA_DIGEST: &str =
    "sha256:a2669c2ca8b3d431017e65ab0597609f60c267ae9f92b838a8ef11a6a8119922";
/// Response schema digest for [`MESSAGING_PUBLISH_CAPABILITY`].
pub const MESSAGING_PUBLISH_RESPONSE_SCHEMA_DIGEST: &str =
    "sha256:99fd7b5afeb756221ad71578f1acb4c70cb210f932be68f0837d03438ff05d5a";
/// Versioned capability for publishing a batch of messages.
pub const MESSAGING_PUBLISH_BATCH_CAPABILITY: &str = "flektor.messaging.publish_batch.v1";
/// Request schema digest for [`MESSAGING_PUBLISH_BATCH_CAPABILITY`].
pub const MESSAGING_PUBLISH_BATCH_REQUEST_SCHEMA_DIGEST: &str =
    "sha256:dd63856f8e6f57614b9ddd7ad8bbd5c49efe4d8480a05ae6dcfd77bd3a92deda";
/// Response schema digest for [`MESSAGING_PUBLISH_BATCH_CAPABILITY`].
pub const MESSAGING_PUBLISH_BATCH_RESPONSE_SCHEMA_DIGEST: &str =
    "sha256:9bbfa5c0ce69f2371914b948d851ecc2d2da978326bb2830b1c56832ef8481a3";
/// Versioned capability for consuming messages.
pub const MESSAGING_CONSUME_CAPABILITY: &str = "flektor.messaging.consume.v1";
/// Request schema digest for [`MESSAGING_CONSUME_CAPABILITY`].
pub const MESSAGING_CONSUME_REQUEST_SCHEMA_DIGEST: &str =
    "sha256:b42d87e8ba443f18b9458688f6ae60de37777c2f511e6fe3be6ce238199af0e8";
/// Response schema digest for [`MESSAGING_CONSUME_CAPABILITY`].
pub const MESSAGING_CONSUME_RESPONSE_SCHEMA_DIGEST: &str =
    "sha256:2f2d6bc439e54cda9707e6f9de0a681faef37360fc257cd3763dab4281231df8";
/// Versioned capability for acknowledging a consumed message.
pub const MESSAGING_ACK_CAPABILITY: &str = "flektor.messaging.ack.v1";
/// Request schema digest for [`MESSAGING_ACK_CAPABILITY`].
pub const MESSAGING_ACK_REQUEST_SCHEMA_DIGEST: &str =
    "sha256:9ae371c578e838fadfb5e3bc28898f114163499def4feccfab245fb8eec941f4";
/// Response schema digest for [`MESSAGING_ACK_CAPABILITY`].
pub const MESSAGING_ACK_RESPONSE_SCHEMA_DIGEST: &str =
    "sha256:b6768dbd495c485333a8f7d6e35bc07206fc1ce8ab62846edc78270ac421beab";
/// Stable error code for a capability that is not registered.
pub const CAPABILITY_MISSING: &str = "FLEKTOR.CAPABILITY.MISSING";
/// Stable error code for a capability denied by authorization policy.
pub const CAPABILITY_UNAUTHORIZED: &str = "FLEKTOR.CAPABILITY.UNAUTHORIZED";
/// Stable error code for incompatible capability or schema digests.
pub const CAPABILITY_SCHEMA_INCOMPATIBLE: &str = "FLEKTOR.CAPABILITY.SCHEMA_INCOMPATIBLE";
/// Stable error code for provider execution failures.
pub const CAPABILITY_PROVIDER_FAILED: &str = "FLEKTOR.CAPABILITY.PROVIDER_FAILED";
/// Stable error code for an invalid capability request or descriptor.
pub const CAPABILITY_INVALID: &str = "FLEKTOR.CAPABILITY.INVALID";
/// Stable error code for an egress request denied by policy.
pub const EGRESS_DENIED: &str = "FLEKTOR.EGRESS.DENIED";
/// Stable error code when the Host's egress service is unavailable.
pub const EGRESS_UNAVAILABLE: &str = "FLEKTOR.EGRESS.UNAVAILABLE";

/// Returns the request and response schema digests registered for a known capability.
pub fn capability_schema_digests(name: &str) -> Option<(&'static str, &'static str)> {
    match name {
        "flektor.cache.operation.v1" => Some((
            "sha256:79de01f62707a27ea9e3b8c6659b8df41daead993803617689af5fa13e33c0b7",
            "sha256:7fdbe152569f735b0b2b10e2f159c892a8010deb971f4f77c982de8d74250233",
        )),
        HTTP_REQUEST_CAPABILITY => Some((
            HTTP_REQUEST_REQUEST_SCHEMA_DIGEST,
            HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST,
        )),
        HTTP_GRAPHQL_CAPABILITY => Some((
            HTTP_GRAPHQL_REQUEST_SCHEMA_DIGEST,
            HTTP_GRAPHQL_RESPONSE_SCHEMA_DIGEST,
        )),
        S3_TRANSFER_CAPABILITY => Some((
            S3_TRANSFER_REQUEST_SCHEMA_DIGEST,
            S3_TRANSFER_RESPONSE_SCHEMA_DIGEST,
        )),
        MESSAGING_PUBLISH_CAPABILITY => Some((
            MESSAGING_PUBLISH_REQUEST_SCHEMA_DIGEST,
            MESSAGING_PUBLISH_RESPONSE_SCHEMA_DIGEST,
        )),
        MESSAGING_PUBLISH_BATCH_CAPABILITY => Some((
            MESSAGING_PUBLISH_BATCH_REQUEST_SCHEMA_DIGEST,
            MESSAGING_PUBLISH_BATCH_RESPONSE_SCHEMA_DIGEST,
        )),
        MESSAGING_CONSUME_CAPABILITY => Some((
            MESSAGING_CONSUME_REQUEST_SCHEMA_DIGEST,
            MESSAGING_CONSUME_RESPONSE_SCHEMA_DIGEST,
        )),
        MESSAGING_ACK_CAPABILITY => Some((
            MESSAGING_ACK_REQUEST_SCHEMA_DIGEST,
            MESSAGING_ACK_RESPONSE_SCHEMA_DIGEST,
        )),
        _ => None,
    }
}

impl CapabilityRequirement {
    /// Creates a requirement from an exact capability name and schema digests.
    pub fn new(
        name: impl Into<String>,
        request_schema_digest: impl Into<String>,
        response_schema_digest: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            request_schema_digest: request_schema_digest.into(),
            response_schema_digest: response_schema_digest.into(),
        }
    }

    /// Builds a requirement with catalog digests for known standard capabilities.
    pub fn standard(name: impl Into<String>) -> Result<Self, OperatorError> {
        let name = name.into();
        if !is_versioned_capability_name(&name) {
            return Err(OperatorError::new(
                CAPABILITY_INVALID,
                "capability names must be exact versioned names",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        let (request_schema_digest, response_schema_digest) = capability_schema_digests(&name)
            .unwrap_or((
                CAPABILITY_REQUEST_SCHEMA_DIGEST,
                CAPABILITY_RESPONSE_SCHEMA_DIGEST,
            ));
        Ok(Self::new(
            name,
            request_schema_digest,
            response_schema_digest,
        ))
    }

    /// Checks that known standard capability digests match the built-in catalog.
    pub fn validate_catalog_digest(&self) -> Result<(), OperatorError> {
        let Some((request, response)) = capability_schema_digests(&self.name) else {
            return Ok(());
        };
        if self.request_schema_digest != request || self.response_schema_digest != response {
            return Err(OperatorError::capability_schema_incompatible(&self.name));
        }
        Ok(())
    }

    /// Validates the versioned capability name and both schema digests.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if !is_versioned_capability_name(&self.name)
            || !is_sha256_digest(&self.request_schema_digest)
            || !is_sha256_digest(&self.response_schema_digest)
        {
            return Err(ConnectorError::InvalidManifest(format!(
                "capability requirement {} is invalid",
                self.name
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Idempotency guarantee declared for an external capability effect.
#[non_exhaustive]
pub enum IdempotencySupport {
    /// The provider does not promise duplicate suppression.
    None,
    /// The provider forwards a stable key to the external system.
    Forwarded,
    /// The provider deduplicates repeated calls itself.
    ProviderDeduplicated,
    /// The Host journal deduplicates the effect and replays its receipt.
    HostLedgered,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Idempotency support and retention declared for a capability.
pub struct IdempotencyDeclaration {
    /// Mechanism used to suppress duplicate external effects.
    pub support: IdempotencySupport,
    /// Request field that carries the stable idempotency key, when required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forward_field: Option<String>,
    /// Minimum retention promised for idempotency records, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_seconds: Option<u64>,
}

impl Default for IdempotencyDeclaration {
    fn default() -> Self {
        Self {
            support: IdempotencySupport::None,
            forward_field: None,
            retention_seconds: None,
        }
    }
}

impl IdempotencyDeclaration {
    /// Checks forwarding requirements and the supported retention interval.
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self
            .forward_field
            .as_deref()
            .is_some_and(|field| field.trim().is_empty())
        {
            return Err(OperatorError::new(
                "FLEKTOR.IDEMPOTENCY.INVALID_DECLARATION",
                "idempotency forward field must not be empty",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        if self
            .retention_seconds
            .is_some_and(|seconds| seconds == 0 || seconds > 30 * 86_400)
        {
            return Err(OperatorError::new(
                "FLEKTOR.IDEMPOTENCY.INVALID_DECLARATION",
                "idempotency retention must be between one second and thirty days",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        if !matches!(self.support, IdempotencySupport::None) && self.forward_field.is_none() {
            return Err(OperatorError::new(
                "FLEKTOR.IDEMPOTENCY.INVALID_DECLARATION",
                "effecting idempotency declarations must name a forwarded field",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Outcome recorded for a retry-stable external effect.
#[non_exhaustive]
pub enum EffectDisposition {
    /// The effect was executed for the first time.
    Created,
    /// A prior result was replayed for the same effect key.
    Replayed,
    /// The effect may have occurred but its result is not known.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Effect key and outcome reported by a provider or Host journal.
pub struct EffectObservation {
    /// Retry-stable key used to identify the effect.
    pub effect_key: String,
    /// Whether the effect was created, replayed, or has an uncertain outcome.
    pub disposition: EffectDisposition,
}

/// Derives a stable, tenant-scoped key for one connector operation and idempotency key.
pub fn effect_key(
    tenant_id: &str,
    connector_namespace: &str,
    operation_kind: &str,
    idempotency_key: &str,
) -> String {
    let mut input = Vec::new();
    for value in [
        "flektor.effect.v1",
        tenant_id,
        connector_namespace,
        operation_kind,
        idempotency_key,
    ] {
        input.extend_from_slice(value.as_bytes());
        input.push(0);
    }
    format!("fx:v1:{}", base32_no_pad(&sha256_hex(&input)))
}

/// Returns a SHA-256 digest of JSON with object keys normalized recursively.
pub fn canonical_request_digest(value: &Value) -> Result<String, OperatorError> {
    // Object-key order must not change an idempotency digest for the same logical JSON request.
    let canonical = canonicalize_json(value.clone());
    let bytes = serde_json::to_vec(&canonical)
        .map_err(|error| OperatorError::new("FLEKTOR.IDEMPOTENCY.INVALID", error.to_string()))?;
    Ok(format!("sha256:{}", sha256_hex(&bytes)))
}

#[cfg(test)]
#[path = "capability_tests.rs"]
mod tests;

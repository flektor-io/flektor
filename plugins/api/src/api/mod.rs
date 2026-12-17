//! Public neutral contracts and helper types for plugin authors.

mod neutral;
/// Versioned identity and manifest types for sidecar packages.
pub mod plugin_protocol;
mod types;

#[cfg(feature = "json-schema")]
#[cfg_attr(docsrs, doc(cfg(feature = "json-schema")))]
pub mod json_schema;

/// JSON object and map aliases used by plugin contract payloads.
pub use types::{JsonMap, JsonObject, sha256_hex, sha256_json};

pub use neutral::{
    ArtifactReadStream, AwsSigV4Signature, BackendDescriptor, BoundedResult, CAPABILITY_INVALID,
    CAPABILITY_MISSING, CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_FAILED,
    CAPABILITY_PROVIDER_PROTOCOL, CAPABILITY_REQUEST_SCHEMA_DIGEST,
    CAPABILITY_RESPONSE_SCHEMA_DIGEST, CAPABILITY_SCHEMA_INCOMPATIBLE, CAPABILITY_UNAUTHORIZED,
    CONNECTOR_PACKAGE_API_VERSION, CONNECTOR_PROFILE_VERSION, CancellationContext,
    CapabilityDescriptor, CapabilityId, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityInvoker, CapabilityInvokerProvider, CapabilityProvider, CapabilityProviderCatalog,
    CapabilityProviderIdentity, CapabilityRequirement, CapabilitySecretMode, CleanupPolicy,
    ComponentExecutionPolicy, ConfigValidator, ConnectorError, ConnectorErrorKind,
    ConnectorExecutionResult, ConnectorHostContext, ConnectorOperatorDefinition, ConnectorPackage,
    ConnectorPackageManifest, ConnectorPackagePin, ConnectorPackageRegistration,
    ConnectorPermissions, ConnectorProfile, ConnectorProviderBinding, ConnectorResult,
    ConnectorServices, ConstantTimeToken, DATA_CANCELLED, DATA_CONFLICT, DATA_CREDENTIAL,
    DATA_INTERNAL, DATA_LIMIT_EXCEEDED, DATA_TIMEOUT, DATA_TRANSIENT, DATA_UNSUPPORTED,
    DEFAULT_IDEMPOTENCY_RETENTION_SECONDS, DataErrorClass, DataProviderBudget, DataProviderCall,
    DataProviderLimits, DataProviderPermit, DescriptorDigest, EGRESS_DENIED, EGRESS_UNAVAILABLE,
    EffectClass, EffectDeclaration, EffectDisposition, EffectObservation, EffectVariant,
    ExecutionIo, ExecutionMode, FencingIdentity, HTTP_GRAPHQL_CAPABILITY,
    HTTP_GRAPHQL_REQUEST_SCHEMA_DIGEST, HTTP_GRAPHQL_RESPONSE_SCHEMA_DIGEST,
    HTTP_REQUEST_CAPABILITY, HTTP_REQUEST_REQUEST_SCHEMA_DIGEST,
    HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST, INLINE_MAX_BYTES, IdempotencyDeclaration,
    IdempotencySupport, Invocation, InvocationExecutionJournalProvider, InvocationJournalClaim,
    InvocationJournalOutcome, InvocationReservation, InvocationReservationProvider,
    MESSAGING_ACK_CAPABILITY, MESSAGING_ACK_REQUEST_SCHEMA_DIGEST,
    MESSAGING_ACK_RESPONSE_SCHEMA_DIGEST, MESSAGING_CONSUME_CAPABILITY,
    MESSAGING_CONSUME_REQUEST_SCHEMA_DIGEST, MESSAGING_CONSUME_RESPONSE_SCHEMA_DIGEST,
    MESSAGING_PUBLISH_BATCH_CAPABILITY, MESSAGING_PUBLISH_BATCH_REQUEST_SCHEMA_DIGEST,
    MESSAGING_PUBLISH_BATCH_RESPONSE_SCHEMA_DIGEST, MESSAGING_PUBLISH_CAPABILITY,
    MESSAGING_PUBLISH_REQUEST_SCHEMA_DIGEST, MESSAGING_PUBLISH_RESPONSE_SCHEMA_DIGEST, Namespace,
    OPERATOR_OUTPUT_SERIALIZATION_ERROR, OpaqueBackend, OperatorDescriptor, OperatorError,
    OperatorHandler, OperatorOutput, OperatorRegistration, OrganizationScopedSecretResolver,
    PAYLOAD_HARD_MAX_BYTES, PUBLICATION_TERMINAL_RETENTION_SECONDS, PackageId, PayloadBounds,
    PayloadRef, ProviderDescriptor, ProviderEgressPolicy, ProviderLimits,
    ProviderPersistencePolicy, ProviderSecretPolicy, RedactionProbe, ResourceGrant, ResourceLimits,
    ResourceResolver, RetryPolicy, S3_TRANSFER_CAPABILITY, S3_TRANSFER_REQUEST_SCHEMA_DIGEST,
    S3_TRANSFER_RESPONSE_SCHEMA_DIGEST, SecretHandle, SecretHandleResolver, ServiceRequirement,
    StateCompatibility, StaticConnectorPackage, StreamPolicy, StreamingArtifactStore,
    TelemetrySink, TypedHandler, TypedOperator, UploadSession, WriteIdentity,
    canonical_request_digest, capability_schema_digests, effect_key, hmac_sha256_hex,
    sign_aws_sigv4,
};
#[cfg(feature = "plugin-manager")]
#[cfg_attr(docsrs, doc(cfg(feature = "plugin-manager")))]
pub use neutral::{VerifiedPackageIdentity, VerifiedPluginInstall};
pub use plugin_protocol::{ConnectorPackageIdentity, PROTOCOL_NAME, SidecarPackageManifest};

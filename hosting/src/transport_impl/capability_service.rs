use async_trait::async_trait;
use flektor_plugin_sdk::{
    CapabilityDescriptor, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityProvider, CapabilityProviderCatalog, CapabilitySecretMode, ConstantTimeToken,
    OperatorError, PAYLOAD_HARD_MAX_BYTES,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use crate::transport_impl::ServeError;
use crate::transport_impl::ServerTransportLimits;
use crate::transport_impl::panic_containment::PanicContainmentLayer;

const MAX_METADATA_BYTES: usize = 64 * 1024;

#[allow(
    clippy::absolute_paths,
    reason = "Prost and Tonic generate fully qualified paths in this module."
)]
pub mod flektor_capability_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.capability.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.capability.v1");
}

pub struct CapabilityGrpcService {
    provider: Arc<dyn CapabilityProvider>,
    bearer_token: Option<ConstantTimeToken>,
}

impl CapabilityGrpcService {
    /// Creates a capability service for a listener whose authentication policy is explicit.
    pub fn for_listener(
        address: SocketAddr,
        provider: Arc<dyn CapabilityProvider>,
        bearer_token: Option<String>,
    ) -> Result<Self, ServeError> {
        if !address.ip().is_loopback()
            && bearer_token.as_deref().is_none_or(|token| token.len() < 64)
        {
            return Err(ServeError::AuthenticationRequired);
        }
        if bearer_token
            .as_deref()
            .is_some_and(|token| token.len() < 64)
        {
            return Err(ServeError::Configuration(
                "capability provider bearer token must contain at least 64 bytes".into(),
            ));
        }

        let mut service = Self::new(provider).map_err(ServeError::Configuration)?;
        service.bearer_token = bearer_token.map(ConstantTimeToken::new);
        Ok(service)
    }

    /// Creates an unauthenticated service for loopback-only use.
    pub fn new(provider: Arc<dyn CapabilityProvider>) -> Result<Self, String> {
        provider
            .catalog()
            .validate()
            .map_err(|error| error.to_string())?;
        Ok(Self {
            provider,
            bearer_token: None,
        })
    }

    pub fn provider(&self) -> &Arc<dyn CapabilityProvider> {
        &self.provider
    }

    #[cfg(feature = "plugin-host")]
    pub(crate) fn with_constant_time_token(mut self, token: ConstantTimeToken) -> Self {
        self.bearer_token = Some(token);
        self
    }

    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(ConstantTimeToken::new(token));
        self
    }

    fn authenticate<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let Some(token) = &self.bearer_token else {
            return Ok(());
        };
        let actual = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok());
        if actual.is_some_and(|actual| token.matches_bearer(actual)) {
            Ok(())
        } else {
            Err(Status::unauthenticated(
                "capability provider bearer token is invalid",
            ))
        }
    }
}

pub async fn serve_capability_provider(
    address: SocketAddr,
    provider: Arc<dyn CapabilityProvider>,
    bearer_token: Option<String>,
) -> Result<(), String> {
    let service =
        CapabilityGrpcService::for_listener(address, provider, bearer_token).map_err(|error| {
            match error {
                ServeError::AuthenticationRequired => {
                    "non-loopback capability serving requires a bearer token of at least 64 bytes"
                        .to_owned()
                }
                ServeError::Configuration(message) => message,
                ServeError::Transport(error) => error.to_string(),
            }
        })?;
    let limits = ServerTransportLimits::default();
    Server::builder()
        .layer(PanicContainmentLayer::new())
        .concurrency_limit_per_connection(limits.concurrency_per_connection)
        .max_concurrent_streams(Some(limits.http2_max_concurrent_streams))
        .http2_keepalive_interval(Some(limits.http2_keepalive_interval))
        .http2_keepalive_timeout(Some(limits.http2_keepalive_timeout))
        .add_service(
            flektor_capability_v1::capability_provider_service_server::CapabilityProviderServiceServer::new(service)
                .max_decoding_message_size(limits.max_message_bytes)
                .max_encoding_message_size(limits.max_message_bytes),
        )
        .serve(address)
        .await
        .map_err(|_error| format!("capability provider server failed: {error}", error = "<redacted>"))
}

#[async_trait]
impl flektor_capability_v1::capability_provider_service_server::CapabilityProviderService
    for CapabilityGrpcService
{
    async fn describe(
        &self,
        request: Request<flektor_capability_v1::DescribeRequest>,
    ) -> Result<Response<flektor_capability_v1::DescribeResponse>, Status> {
        self.authenticate(&request)?;
        let request = request.into_inner();
        let catalog = self.provider.catalog();
        if !request.contract_version.is_empty()
            && request.contract_version != catalog.contract_version
        {
            return Err(Status::failed_precondition(
                "capability provider contract version is incompatible",
            ));
        }
        Ok(Response::new(describe_response(catalog)))
    }

    async fn health(
        &self,
        request: Request<flektor_capability_v1::HealthRequest>,
    ) -> Result<Response<flektor_capability_v1::HealthResponse>, Status> {
        self.authenticate(&request)?;
        self.provider
            .health()
            .await
            .map_err(|error| operator_status(&error))?;
        Ok(Response::new(flektor_capability_v1::HealthResponse {
            status: "healthy".into(),
            message: String::new(),
        }))
    }

    async fn invoke(
        &self,
        request: Request<flektor_capability_v1::InvokeRequest>,
    ) -> Result<Response<flektor_capability_v1::InvokeResponse>, Status> {
        self.authenticate(&request)?;
        let request = request.into_inner();
        let context = request.context.unwrap_or_default();
        let descriptor = self
            .provider
            .catalog()
            .capability(&request.capability)
            .ok_or_else(|| Status::not_found("capability is not registered"))?;
        if request.input_json.len() as u64 > descriptor.max_payload_bytes {
            return Err(Status::resource_exhausted(
                "capability input exceeds the descriptor limit",
            ));
        }
        if request.input_json.len() as u64 > PAYLOAD_HARD_MAX_BYTES {
            return Err(Status::resource_exhausted(
                "capability input exceeds the hard limit",
            ));
        }
        if context.metadata_json.len() > MAX_METADATA_BYTES {
            return Err(Status::resource_exhausted(
                "capability metadata exceeds the transport limit",
            ));
        }
        let input: Value = serde_json::from_slice(&request.input_json)
            .map_err(|error| Status::invalid_argument(format!("input_json is invalid: {error}")))?;
        let metadata = if context.metadata_json.is_empty() {
            BTreeMap::new()
        } else {
            serde_json::from_slice::<BTreeMap<String, Value>>(&context.metadata_json).map_err(
                |error| Status::invalid_argument(format!("metadata_json is invalid: {error}")),
            )?
        };
        let request = CapabilityInvocationRequest {
            capability: request.capability,
            operation: request.operation,
            descriptor_digest: request.descriptor_digest,
            request_schema_digest: request.request_schema_digest,
            response_schema_digest: request.response_schema_digest,
            input,
            context: CapabilityInvocationContext {
                request_id: context.request_id,
                invocation_id: context.invocation_id,
                attempt: context.attempt,
                deadline_unix_ms: (context.deadline_unix_ms != 0)
                    .then_some(context.deadline_unix_ms),
                idempotency_key: context.idempotency_key,
                traceparent: context.traceparent,
                tracestate: context.tracestate,
                baggage: context.baggage,
                principal: context.principal,
                hermetic: context.hermetic,
                egress_policy_json: context.egress_policy_json,
                metadata,
                secret_handles: context.secret_handles,
                resource_refs: context.resource_refs,
            },
        };
        let correlation_id = request.context.invocation_id.clone();
        match self.provider.invoke(request).await {
            Ok(output) => {
                let output_json = serde_json::to_vec(&output).map_err(|error| {
                    Status::internal(format!("output serialization failed: {error}"))
                })?;
                if output_json.len() as u64 > descriptor.max_payload_bytes {
                    return Err(Status::resource_exhausted(
                        "capability output exceeds the descriptor limit",
                    ));
                }
                Ok(Response::new(flektor_capability_v1::InvokeResponse {
                    output_json,
                    error: None,
                    correlation_id,
                }))
            }
            Err(error) => Ok(Response::new(flektor_capability_v1::InvokeResponse {
                output_json: Vec::new(),
                error: Some(capability_error(error, &correlation_id)),
                correlation_id,
            })),
        }
    }
}

fn describe_response(
    catalog: &CapabilityProviderCatalog,
) -> flektor_capability_v1::DescribeResponse {
    flektor_capability_v1::DescribeResponse {
        protocol: catalog.protocol.clone(),
        contract_version: catalog.contract_version.clone(),
        provider: Some(flektor_capability_v1::ProviderIdentity {
            id: catalog.provider.id.clone(),
            version: catalog.provider.version.clone(),
        }),
        capabilities: catalog.capabilities.iter().map(descriptor).collect(),
    }
}

fn descriptor(value: &CapabilityDescriptor) -> flektor_capability_v1::CapabilityDescriptor {
    flektor_capability_v1::CapabilityDescriptor {
        name: value.name.clone(),
        operation: value.operation.clone(),
        descriptor_version: value.descriptor_version.clone(),
        label: value.label.clone(),
        description: value.description.clone(),
        owner: value.owner.clone(),
        package_id: value.package_id.clone(),
        request_schema: value.request_schema.clone(),
        response_schema: value.response_schema.clone(),
        request_schema_digest: value.request_schema_digest.clone(),
        response_schema_digest: value.response_schema_digest.clone(),
        secrets: match value.secrets {
            CapabilitySecretMode::None => "none".into(),
            CapabilitySecretMode::Handles => "handles".into(),
            _ => "unsupported".into(),
        },
        egress: value.egress,
        awaits_external: value.awaits_external.then_some(true),
        retryable: value.retryable,
        cancellable: value.cancellable,
        max_payload_bytes: value.max_payload_bytes,
        digest: value.digest.clone(),
        permissions: value.permissions.iter().cloned().collect(),
        idempotency: value.idempotency.clone(),
        redaction: value.redaction.clone(),
        persistence: value.persistence.clone(),
    }
}

fn operator_status(error: &OperatorError) -> Status {
    let code = error.code.clone();
    let details = serde_json::to_vec(&error.details).unwrap_or_default();
    Status::failed_precondition(format!(
        "{code}: {} ({:?}; details={})",
        error.message,
        error.kind,
        String::from_utf8_lossy(&details)
    ))
}

fn capability_error(
    error: OperatorError,
    correlation_id: &str,
) -> flektor_capability_v1::CapabilityError {
    flektor_capability_v1::CapabilityError {
        code: error.code,
        message: error.message,
        kind: error.kind.as_str().into(),
        retry_after_seconds: error.retry_after_seconds.unwrap_or_default(),
        details_json: serde_json::to_vec(&error.details).unwrap_or_default(),
        correlation_id: correlation_id.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet as CollectionsBTreeSet;
    use std::collections::VecDeque;
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL, CapabilityProvider,
        CapabilityProviderCatalog, CapabilityProviderIdentity, CapabilitySecretMode,
        ConnectorErrorKind, HTTP_REQUEST_CAPABILITY, HTTP_REQUEST_REQUEST_SCHEMA_DIGEST,
        HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST,
    };
    use flektor_plugin_sdk::{CapabilityDescriptor, CapabilityInvocationRequest, OperatorError};
    use serde_json::Value;
    use serde_json::json;
    use tonic::Request;

    use crate::contracts::configuration::{
        RuntimeConfigContext, RuntimeConfigProvider, RuntimeConfigSnapshot,
    };
    use crate::domain::error::CoreError;
    use crate::engine_core::internal::{
        EngineRuntimeConfig, RuntimeConfigManager, RuntimeConfigReloadOptions,
    };
    use crate::transport_impl::ServeError;
    use crate::transport_impl::capability_service::{
        CapabilityGrpcService, capability_error, flektor_capability_v1, serve_capability_provider,
    };

    struct SequencedRuntimeConfigProvider(Mutex<VecDeque<RuntimeConfigSnapshot>>);

    impl SequencedRuntimeConfigProvider {
        fn new() -> Self {
            Self(Mutex::new(VecDeque::from([
                Self::snapshot("initial", 64),
                Self::snapshot("updated", 65),
            ])))
        }

        fn snapshot(revision: &str, capacity: usize) -> RuntimeConfigSnapshot {
            let config = EngineRuntimeConfig {
                workflow_compiler_capacity: capacity,
                ..EngineRuntimeConfig::default()
            };
            let values = serde_json::to_value(config)
                .expect("runtime config serialization")
                .as_object()
                .expect("runtime config object")
                .clone();
            RuntimeConfigSnapshot::new(revision, values)
        }
    }

    #[async_trait]
    impl RuntimeConfigProvider for SequencedRuntimeConfigProvider {
        async fn load(
            &self,
            _context: &RuntimeConfigContext,
        ) -> Result<RuntimeConfigSnapshot, CoreError> {
            self.0
                .lock()
                .expect("runtime config snapshot lock")
                .pop_front()
                .ok_or_else(|| CoreError::Message {
                    message: "runtime config test provider is exhausted".into(),
                })
        }
    }

    struct FixtureProvider {
        catalog: CapabilityProviderCatalog,
    }

    #[async_trait]
    impl CapabilityProvider for FixtureProvider {
        fn catalog(&self) -> &CapabilityProviderCatalog {
            &self.catalog
        }

        async fn invoke(
            &self,
            request: CapabilityInvocationRequest,
        ) -> Result<Value, OperatorError> {
            Ok(json!({
                "capability": request.capability,
                "input": request.input,
                "secretHandles": request.context.secret_handles,
                "resourceRefs": request.context.resource_refs,
            }))
        }
    }

    fn provider() -> FixtureProvider {
        FixtureProvider {
            catalog: CapabilityProviderCatalog {
                protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
                contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
                provider: CapabilityProviderIdentity {
                    id: "fixture".into(),
                    version: "1.0.0".into(),
                },
                capabilities: vec![CapabilityDescriptor {
                    name: HTTP_REQUEST_CAPABILITY.into(),
                    operation: "request".into(),
                    descriptor_version: "1.0.0".into(),
                    label: "HTTP request".into(),
                    description: "fixture".into(),
                    owner: "fixture".into(),
                    package_id: "flektor-http".into(),
                    request_schema: "request.json".into(),
                    response_schema: "response.json".into(),
                    request_schema_digest: HTTP_REQUEST_REQUEST_SCHEMA_DIGEST.into(),
                    response_schema_digest: HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST.into(),
                    secrets: CapabilitySecretMode::None,
                    egress: true,
                    awaits_external: true,
                    retryable: true,
                    cancellable: true,
                    max_payload_bytes: 1024,
                    digest:
                        "sha256:0000000000000000000000000000000000000000000000000000000000000000"
                            .into(),
                    permissions: CollectionsBTreeSet::new(),
                    idempotency: "none".into(),
                    redaction: "none".into(),
                    persistence: "none".into(),
                }],
            },
        }
    }

    #[tokio::test]
    async fn describe_and_invoke_validate_the_provider_contract() {
        let service = CapabilityGrpcService::new(Arc::new(provider())).expect("capability service");
        let described = <CapabilityGrpcService as flektor_capability_v1::capability_provider_service_server::CapabilityProviderService>::describe(
            &service,
            Request::new(flektor_capability_v1::DescribeRequest {
                contract_version: "1.0.0".into(),
                engine_contract_digest: String::new(),
            }),
        )
        .await
        .expect("describe")
        .into_inner();
        assert_eq!(described.protocol, CAPABILITY_PROVIDER_PROTOCOL);
        assert_eq!(described.capabilities.len(), 1);
        assert_eq!(described.capabilities[0].awaits_external, Some(true));

        let invoked = <CapabilityGrpcService as flektor_capability_v1::capability_provider_service_server::CapabilityProviderService>::invoke(
            &service,
            Request::new(flektor_capability_v1::InvokeRequest {
                capability: HTTP_REQUEST_CAPABILITY.into(),
                operation: "request".into(),
                descriptor_digest: described.capabilities[0].digest.clone(),
                request_schema_digest: HTTP_REQUEST_REQUEST_SCHEMA_DIGEST.into(),
                response_schema_digest: HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST.into(),
                input_json: br#"{"id":1}"#.to_vec(),
                context: Some(flektor_capability_v1::CapabilityInvocationContext {
                    invocation_id: "invocation".into(),
                    secret_handles: vec!["TOKEN".into()],
                    resource_refs: vec!["artifact:1".into()],
                    ..Default::default()
                }),
            }),
        )
        .await
        .expect("invoke")
        .into_inner();
        assert!(invoked.error.is_none());
        assert_eq!(
            serde_json::from_slice::<Value>(&invoked.output_json).expect("output")["input"]["id"],
            1
        );
        let output = serde_json::from_slice::<Value>(&invoked.output_json).expect("output");
        assert_eq!(output["secretHandles"][0], "TOKEN");
        assert_eq!(output["resourceRefs"][0], "artifact:1");
    }

    #[tokio::test]
    async fn input_bounds_are_checked_before_json_materialization_and_error_kind_is_stable() {
        let service = CapabilityGrpcService::new(Arc::new(provider())).expect("capability service");
        let error = <CapabilityGrpcService as flektor_capability_v1::capability_provider_service_server::CapabilityProviderService>::invoke(
            &service,
            Request::new(flektor_capability_v1::InvokeRequest {
                capability: HTTP_REQUEST_CAPABILITY.into(),
                operation: "request".into(),
                input_json: vec![b'{'; 2_000],
                ..Default::default()
            }),
        )
        .await
        .expect_err("payload bounds");
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);

        let wire = capability_error(
            OperatorError::new("FLEKTOR.TEST", "retry")
                .with_kind(ConnectorErrorKind::Transient)
                .with_retry_after_seconds(3),
            "corr",
        );
        assert_eq!(wire.kind, "transient");
        assert_eq!(wire.retry_after_seconds, 3);
    }

    #[tokio::test]
    async fn bearer_authentication_is_enforced_when_configured() {
        let service = CapabilityGrpcService::new(Arc::new(provider()))
            .expect("capability service")
            .with_bearer_token("token");
        let error = <CapabilityGrpcService as flektor_capability_v1::capability_provider_service_server::CapabilityProviderService>::health(
            &service,
            Request::new(flektor_capability_v1::HealthRequest::default()),
        )
        .await
        .expect_err("authentication");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
    }

    #[tokio::test]
    async fn capability_server_token_is_fixed_for_the_lifetime_of_the_listener() {
        // Arrange
        let original_token = "a".repeat(64);
        let replacement_token = "b".repeat(64);
        let address = SocketAddr::from(([0, 0, 0, 0], 0));
        let service = CapabilityGrpcService::for_listener(
            address,
            Arc::new(provider()),
            Some(original_token.clone()),
        )
        .expect("capability service");
        let manager = RuntimeConfigManager::from_provider(
            Arc::new(SequencedRuntimeConfigProvider::new()),
            RuntimeConfigContext::default(),
            RuntimeConfigReloadOptions::default(),
        )
        .await
        .expect("runtime config manager");
        let mut original_request = Request::new(());
        original_request.metadata_mut().insert(
            "authorization",
            format!("Bearer {original_token}")
                .parse()
                .expect("metadata"),
        );
        let mut replacement_request = Request::new(());
        replacement_request.metadata_mut().insert(
            "authorization",
            format!("Bearer {replacement_token}")
                .parse()
                .expect("metadata"),
        );

        // Act
        let reloaded = manager.reload().await.expect("runtime config reload");
        let original_authentication = service.authenticate(&original_request);
        let replacement_authentication = service.authenticate(&replacement_request);

        // Assert
        assert!(reloaded);
        assert_eq!(manager.config().await.workflow_compiler_capacity, 65);
        assert!(original_authentication.is_ok());
        assert!(replacement_authentication.is_err());
    }

    #[tokio::test]
    async fn non_loopback_serving_requires_a_long_bearer_token() {
        let error = serve_capability_provider(
            "0.0.0.0:0".parse().expect("address"),
            Arc::new(provider()),
            None,
        )
        .await
        .expect_err("unsafe serving configuration");
        assert!(error.contains("non-loopback"));
    }

    #[test]
    fn capability_service_for_listener_rejects_non_loopback_without_token() {
        // Arrange
        let address = SocketAddr::from(([0, 0, 0, 0], 0));
        let provider = Arc::new(provider());

        // Act
        let service = CapabilityGrpcService::for_listener(address, provider, None);

        // Assert
        assert!(matches!(service, Err(ServeError::AuthenticationRequired)));
    }

    #[test]
    fn capability_service_for_listener_rejects_short_token() {
        // Arrange
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let provider = Arc::new(provider());

        // Act
        let service = CapabilityGrpcService::for_listener(address, provider, Some("x".into()));

        // Assert
        assert!(matches!(service, Err(ServeError::Configuration(_))));
    }

    #[test]
    fn capability_service_for_listener_accepts_loopback_without_token() {
        // Arrange
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let provider = Arc::new(provider());

        // Act
        let service = CapabilityGrpcService::for_listener(address, provider, None);

        // Assert
        assert!(service.is_ok());
    }
}

use async_trait::async_trait;
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL, CapabilityDescriptor,
    CapabilityInvocationContext, CapabilityInvocationRequest, CapabilityInvoker,
    CapabilityProviderCatalog, CapabilityProviderIdentity, CapabilitySecretMode,
    ConnectorErrorKind, OperatorError, PAYLOAD_HARD_MAX_BYTES,
};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tonic::metadata::Ascii as MetadataAscii;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};

use crate::transport_impl::ServerTransportLimits;
use crate::transport_impl::capability_service::flektor_capability_v1;

const MAX_METADATA_BYTES: usize = 64 * 1024;

pub struct RemoteCapabilityInvoker {
    channel: Channel,
    authorization: Option<MetadataValue<MetadataAscii>>,
    catalog: CapabilityProviderCatalog,
}

impl RemoteCapabilityInvoker {
    pub async fn connect(
        endpoint: impl Into<String>,
        bearer_token: Option<&str>,
        engine_contract_digest: impl Into<String>,
    ) -> Result<Self, OperatorError> {
        let endpoint = endpoint.into();
        let channel = Endpoint::from_shared(endpoint.clone())
            .map_err(|error| OperatorError::capability_provider_failed(error.to_string()))?
            .connect()
            .await
            .map_err(|error| {
                OperatorError::new(
                    "FLEKTOR.CAPABILITY.TRANSPORT",
                    format!("capability transport connection failed: {error}"),
                )
                .with_kind(ConnectorErrorKind::Transient)
            })?;
        let authorization = bearer_token
            .map(|token| {
                MetadataValue::try_from(format!("Bearer {token}")).map_err(|_| {
                    OperatorError::new("FLEKTOR.CAPABILITY.AUTH_INVALID", "invalid provider token")
                })
            })
            .transpose()?;
        let mut client = flektor_capability_v1::capability_provider_service_client::CapabilityProviderServiceClient::new(channel.clone());
        let mut request = Request::new(flektor_capability_v1::DescribeRequest {
            contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
            engine_contract_digest: engine_contract_digest.into(),
        });
        attach_authorization(&mut request, authorization.as_ref());
        let response = client
            .describe(request)
            .await
            .map_err(|status| status_to_operator_error(&status))?
            .into_inner();
        let catalog = catalog_from_response(response)?;
        Ok(Self {
            channel,
            authorization,
            catalog,
        })
    }

    pub fn catalog(&self) -> &CapabilityProviderCatalog {
        &self.catalog
    }

    pub async fn health(&self, request_id: impl Into<String>) -> Result<(), OperatorError> {
        let mut client = flektor_capability_v1::capability_provider_service_client::CapabilityProviderServiceClient::new(self.channel.clone());
        let mut request = Request::new(flektor_capability_v1::HealthRequest {
            request_id: request_id.into(),
        });
        attach_authorization(&mut request, self.authorization.as_ref());
        client
            .health(request)
            .await
            .map_err(|status| status_to_operator_error(&status))?;
        Ok(())
    }

    async fn invoke_request(
        &self,
        mut request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        let descriptor = self
            .catalog
            .capability(&request.capability)
            .ok_or_else(|| OperatorError::capability_missing(&request.capability))?;
        if request.operation.is_empty() {
            request.operation = descriptor.operation.clone();
        }
        if request.descriptor_digest.is_empty() {
            request.descriptor_digest = descriptor.digest.clone();
        }
        if request.request_schema_digest.is_empty() {
            request.request_schema_digest = descriptor.request_schema_digest.clone();
        }
        if request.response_schema_digest.is_empty() {
            request.response_schema_digest = descriptor.response_schema_digest.clone();
        }
        if request.operation != descriptor.operation
            || request.descriptor_digest != descriptor.digest
            || request.request_schema_digest != descriptor.request_schema_digest
            || request.response_schema_digest != descriptor.response_schema_digest
        {
            return Err(OperatorError::capability_schema_incompatible(
                &request.capability,
            ));
        }
        let input_json = serde_json::to_vec(&request.input)
            .map_err(|error| OperatorError::invalid(error.to_string()))?;
        if input_json.len() as u64 > descriptor.max_payload_bytes
            || input_json.len() as u64 > PAYLOAD_HARD_MAX_BYTES
        {
            return Err(OperatorError::new(
                "FLEKTOR.CAPABILITY.PAYLOAD_TOO_LARGE",
                "capability input exceeds the descriptor limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        let metadata_json = serde_json::to_vec(&request.context.metadata)
            .map_err(|error| OperatorError::invalid(error.to_string()))?;
        if metadata_json.len() > MAX_METADATA_BYTES {
            return Err(OperatorError::new(
                "FLEKTOR.CAPABILITY.METADATA_TOO_LARGE",
                "capability metadata exceeds the transport limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        let context = request.context;
        let mut rpc = Request::new(flektor_capability_v1::InvokeRequest {
            capability: request.capability,
            operation: request.operation,
            descriptor_digest: request.descriptor_digest,
            request_schema_digest: request.request_schema_digest,
            response_schema_digest: request.response_schema_digest,
            input_json,
            context: Some(flektor_capability_v1::CapabilityInvocationContext {
                request_id: context.request_id,
                invocation_id: context.invocation_id,
                attempt: context.attempt,
                deadline_unix_ms: context.deadline_unix_ms.unwrap_or_default(),
                idempotency_key: context.idempotency_key,
                traceparent: context.traceparent,
                tracestate: context.tracestate,
                baggage: context.baggage,
                principal: context.principal,
                hermetic: context.hermetic,
                egress_policy_json: context.egress_policy_json,
                metadata_json,
                secret_handles: context.secret_handles,
                resource_refs: context.resource_refs,
            }),
        });
        if let Some(deadline) = context.deadline_unix_ms {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            rpc.set_timeout(Duration::from_millis(deadline.saturating_sub(now)));
        }
        attach_authorization(&mut rpc, self.authorization.as_ref());
        let limits = ServerTransportLimits::default();
        let mut client = flektor_capability_v1::capability_provider_service_client::CapabilityProviderServiceClient::new(self.channel.clone())
            .max_decoding_message_size(limits.max_message_bytes)
            .max_encoding_message_size(limits.max_message_bytes);
        let response = client
            .invoke(rpc)
            .await
            .map_err(|status| status_to_operator_error(&status))?
            .into_inner();
        if let Some(error) = response.error {
            return Err(operator_error_from_wire(error));
        }
        if response.output_json.len() as u64 > descriptor.max_payload_bytes {
            return Err(OperatorError::new(
                "FLEKTOR.CAPABILITY.PAYLOAD_TOO_LARGE",
                "capability output exceeds the descriptor limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        serde_json::from_slice(&response.output_json)
            .map_err(|error| OperatorError::capability_provider_failed(error.to_string()))
    }
}

#[async_trait]
impl CapabilityInvoker for RemoteCapabilityInvoker {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.invoke_request(CapabilityInvocationRequest {
            capability: capability.into(),
            operation: String::new(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input,
            context: CapabilityInvocationContext::default(),
        })
        .await
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.invoke_request(request).await
    }
}

fn attach_authorization<T>(request: &mut Request<T>, token: Option<&MetadataValue<MetadataAscii>>) {
    if let Some(token) = token {
        request
            .metadata_mut()
            .insert("authorization", token.clone());
    }
}

fn catalog_from_response(
    response: flektor_capability_v1::DescribeResponse,
) -> Result<CapabilityProviderCatalog, OperatorError> {
    if response.protocol != CAPABILITY_PROVIDER_PROTOCOL
        || response.contract_version != CAPABILITY_PROVIDER_CONTRACT_VERSION
    {
        return Err(OperatorError::new(
            "FLEKTOR.CAPABILITY.CONTRACT_INCOMPATIBLE",
            "provider protocol or contract version is incompatible",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    let provider = response.provider.ok_or_else(|| {
        OperatorError::new(
            "FLEKTOR.CAPABILITY.CONTRACT_INCOMPATIBLE",
            "provider identity is missing",
        )
    })?;
    let catalog = CapabilityProviderCatalog {
        protocol: response.protocol,
        contract_version: response.contract_version,
        provider: CapabilityProviderIdentity {
            id: provider.id,
            version: provider.version,
        },
        capabilities: response
            .capabilities
            .into_iter()
            .map(descriptor_from_wire)
            .collect(),
    };
    catalog.validate().map_err(|error| {
        OperatorError::new(
            "FLEKTOR.CAPABILITY.CONTRACT_INCOMPATIBLE",
            error.to_string(),
        )
    })?;
    Ok(catalog)
}

fn descriptor_from_wire(
    descriptor: flektor_capability_v1::CapabilityDescriptor,
) -> CapabilityDescriptor {
    CapabilityDescriptor {
        name: descriptor.name,
        operation: descriptor.operation,
        descriptor_version: descriptor.descriptor_version,
        label: descriptor.label,
        description: descriptor.description,
        owner: descriptor.owner,
        package_id: descriptor.package_id,
        request_schema: descriptor.request_schema,
        response_schema: descriptor.response_schema,
        request_schema_digest: descriptor.request_schema_digest,
        response_schema_digest: descriptor.response_schema_digest,
        secrets: if descriptor.secrets == "handles" {
            CapabilitySecretMode::Handles
        } else {
            CapabilitySecretMode::None
        },
        egress: descriptor.egress,
        awaits_external: descriptor.awaits_external.unwrap_or(false),
        retryable: descriptor.retryable,
        cancellable: descriptor.cancellable,
        max_payload_bytes: descriptor.max_payload_bytes,
        digest: descriptor.digest,
        permissions: descriptor.permissions.into_iter().collect::<BTreeSet<_>>(),
        idempotency: descriptor.idempotency,
        redaction: descriptor.redaction,
        persistence: descriptor.persistence,
    }
}

fn operator_error_from_wire(error: flektor_capability_v1::CapabilityError) -> OperatorError {
    let kind = match error.kind.as_str() {
        "configuration" => ConnectorErrorKind::Configuration,
        "validation" => ConnectorErrorKind::Validation,
        "authentication" => ConnectorErrorKind::Authentication,
        "authorization" => ConnectorErrorKind::Authorization,
        "policy" => ConnectorErrorKind::Policy,
        "not_found" => ConnectorErrorKind::NotFound,
        "conflict" => ConnectorErrorKind::Conflict,
        "rate_limited" => ConnectorErrorKind::RateLimited,
        "transient" => ConnectorErrorKind::Transient,
        "timeout" => ConnectorErrorKind::Timeout,
        "cancelled" => ConnectorErrorKind::Cancelled,
        "integrity" => ConnectorErrorKind::Integrity,
        _ => ConnectorErrorKind::Terminal,
    };
    let details = serde_json::from_slice::<Map<String, Value>>(&error.details_json)
        .unwrap_or_default()
        .into_iter()
        .collect();
    let mut result = OperatorError::new(error.code, error.message).with_kind(kind);
    result.details = details;
    if error.retry_after_seconds != 0 {
        result.retry_after_seconds = Some(error.retry_after_seconds);
    }
    result
}

fn status_to_operator_error(status: &Status) -> OperatorError {
    let kind = match status.code() {
        tonic::Code::Unauthenticated => ConnectorErrorKind::Authentication,
        tonic::Code::PermissionDenied => ConnectorErrorKind::Authorization,
        tonic::Code::InvalidArgument | tonic::Code::FailedPrecondition => {
            ConnectorErrorKind::Validation
        }
        tonic::Code::DeadlineExceeded => ConnectorErrorKind::Timeout,
        tonic::Code::Cancelled => ConnectorErrorKind::Cancelled,
        tonic::Code::NotFound => ConnectorErrorKind::NotFound,
        tonic::Code::ResourceExhausted => ConnectorErrorKind::RateLimited,
        _ => ConnectorErrorKind::Transient,
    };
    OperatorError::new("FLEKTOR.CAPABILITY.PROVIDER_FAILED", status.message()).with_kind(kind)
}

#[cfg(test)]
mod tests {
    use super::descriptor_from_wire;
    use crate::transport_impl::capability_client::RemoteCapabilityInvoker;
    use crate::transport_impl::capability_service::CapabilityGrpcService;
    use crate::transport_impl::capability_service::flektor_capability_v1;
    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL,
        CapabilityInvocationContext, CapabilityInvocationRequest, CapabilityInvoker,
        CapabilityProviderCatalog, CapabilityProviderIdentity, OperatorError,
    };
    use flektor_plugin_sdk::{
        CapabilityDescriptor, CapabilityProvider, CapabilitySecretMode, HTTP_REQUEST_CAPABILITY,
        HTTP_REQUEST_REQUEST_SCHEMA_DIGEST, HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST,
    };
    use serde_json::Value;
    use serde_json::json;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio_stream::wrappers::TcpListenerStream;

    use tonic::transport::Server;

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
                    id: "fixture.remote".into(),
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
                    secrets: CapabilitySecretMode::Handles,
                    egress: true,
                    awaits_external: true,
                    retryable: true,
                    cancellable: true,
                    max_payload_bytes: 1024,
                    digest:
                        "sha256:0000000000000000000000000000000000000000000000000000000000000000"
                            .into(),
                    permissions: BTreeSet::new(),
                    idempotency: "none".into(),
                    redaction: "none".into(),
                    persistence: "none".into(),
                }],
            },
        }
    }

    #[tokio::test]
    async fn remote_client_describes_health_invokes_and_propagates_context() {
        let token = "t".repeat(64);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let service = CapabilityGrpcService::new(Arc::new(provider()))
            .expect("service")
            .with_bearer_token(token.clone());
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(
                    flektor_capability_v1::capability_provider_service_server::CapabilityProviderServiceServer::new(service),
                )
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    async move { let _ = shutdown_rx.await; },
                )
                .await
                .expect("server");
        });

        let invoker =
            RemoteCapabilityInvoker::connect(format!("http://{address}"), Some(&token), "")
                .await
                .expect("connect and describe");
        assert_eq!(invoker.catalog().capabilities.len(), 1);
        assert!(invoker.catalog().capabilities[0].awaits_external);
        invoker.health("health-1").await.expect("health");
        let output = invoker
            .invoke_with_context(CapabilityInvocationRequest {
                capability: HTTP_REQUEST_CAPABILITY.into(),
                operation: "request".into(),
                descriptor_digest: String::new(),
                request_schema_digest: String::new(),
                response_schema_digest: String::new(),
                input: json!({"id": 1}),
                context: CapabilityInvocationContext {
                    request_id: "request-1".into(),
                    invocation_id: "invocation-1".into(),
                    secret_handles: vec!["@secret.TOKEN".into()],
                    resource_refs: vec!["resource://fixture".into()],
                    ..Default::default()
                },
            })
            .await
            .expect("invoke");
        assert_eq!(output["input"]["id"], 1);
        assert_eq!(output["secretHandles"][0], "@secret.TOKEN");
        assert_eq!(output["resourceRefs"][0], "resource://fixture");

        let _ = shutdown_tx.send(());
        server.await.expect("shutdown");
    }

    #[test]
    fn remote_descriptor_defaults_awaits_external_to_false_when_omitted() {
        let descriptor = descriptor_from_wire(flektor_capability_v1::CapabilityDescriptor {
            awaits_external: None,
            ..Default::default()
        });

        assert!(!descriptor.awaits_external);
    }
}

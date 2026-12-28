use crate::contracts::ports::{IdentityClaims, RequestIdentitySigner};
use crate::engine_core::internal::EngineCapabilities;
use async_trait::async_trait;
use chrono::Utc;
use futures::{StreamExt, stream};
use serde_json::{Value, json};
use std::sync::Arc;
use thiserror::Error;
use tonic::{
    Request, Status,
    transport::{Channel, Error as TransportError},
};

use crate::transport_impl::{
    EXECUTION_OPERATIONS, EXECUTION_PROTOCOL, EngineDispatcher, EngineTraceContext,
    WorkerActivationCommands, WorkerActivationEvents, WorkerActivationStreamRequest,
    flektor_execution_v1,
};

#[derive(Debug, Error)]
pub enum ExecutionClientError {
    #[error("execution transport failed: <redacted>")]
    Transport(#[from] TransportError),
    #[error("execution RPC failed: <redacted>")]
    Rpc(#[from] Status),
    #[error("execution returned {code}: <redacted>")]
    Failure {
        code: String,
        message: String,
        retryable: bool,
    },
    #[error("execution payload failed to encode/decode: <redacted>")]
    Json(#[from] serde_json::Error),
}

const STORAGE_AUDIENCE: &str = "flektor-storage";

#[derive(Clone)]
pub struct ExecutionClient {
    inner: flektor_execution_v1::execution_service_client::ExecutionServiceClient<Channel>,
    max_payload_bytes: usize,
    identity_signer: Option<Arc<dyn RequestIdentitySigner>>,
    identity_subject: Option<String>,
}

impl ExecutionClient {
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self, ExecutionClientError> {
        Self::connect_with_signer(endpoint, None, None).await
    }

    pub async fn connect_with_identity(
        endpoint: impl Into<String>,
        signer: Arc<dyn RequestIdentitySigner>,
        subject: impl Into<String>,
    ) -> Result<Self, ExecutionClientError> {
        Self::connect_with_signer(endpoint, Some(signer), Some(subject.into())).await
    }

    async fn connect_with_signer(
        endpoint: impl Into<String>,
        identity_signer: Option<Arc<dyn RequestIdentitySigner>>,
        identity_subject: Option<String>,
    ) -> Result<Self, ExecutionClientError> {
        let mut client =
            flektor_execution_v1::execution_service_client::ExecutionServiceClient::connect(
                endpoint.into(),
            )
            .await?;
        let negotiate = flektor_execution_v1::ExecutionNegotiateRequest {
            protocol_version: EXECUTION_PROTOCOL.into(),
            operations: EXECUTION_OPERATIONS
                .iter()
                .map(|value| (*value).into())
                .collect(),
        };
        let negotiate = authenticate(
            Request::new(negotiate),
            identity_signer.as_deref(),
            identity_subject.as_deref(),
        )
        .await?;
        let response = client.negotiate(negotiate).await?.into_inner();
        if response.protocol_version != EXECUTION_PROTOCOL {
            return Err(ExecutionClientError::Failure {
                code: "INCOMPATIBLE_PROTOCOL".into(),
                message: response.protocol_version,
                retryable: false,
            });
        }
        Ok(Self {
            inner: client,
            max_payload_bytes: response.max_payload_bytes as usize,
            identity_signer,
            identity_subject,
        })
    }

    pub async fn append(
        &self,
        envelope: &Value,
        decision: &Value,
    ) -> Result<Value, ExecutionClientError> {
        let envelope_json = serde_json::to_vec(envelope)?;
        let decision_json = serde_json::to_vec(decision)?;
        if envelope_json.len() + decision_json.len() > self.max_payload_bytes {
            return Err(ExecutionClientError::Failure {
                code: "PAYLOAD_TOO_LARGE".into(),
                message: "semantic payload exceeds negotiated limit".into(),
                retryable: false,
            });
        }
        let request = authenticate(
            Request::new(flektor_execution_v1::ExecutionAppendRequest {
                envelope_json,
                decision_json,
            }),
            self.identity_signer.as_deref(),
            self.identity_subject.as_deref(),
        )
        .await?;
        let response = self.inner.clone().append(request).await?.into_inner();
        decode_response(response)
    }
}

async fn authenticate<T>(
    mut request: Request<T>,
    signer: Option<&dyn RequestIdentitySigner>,
    subject: Option<&str>,
) -> Result<Request<T>, ExecutionClientError> {
    let Some(signer) = signer else {
        return Ok(request);
    };
    let subject = subject
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ExecutionClientError::Failure {
            code: "IDENTITY_SUBJECT_REQUIRED".into(),
            message: "storage identity subject is required".into(),
            retryable: false,
        })?;
    let token = signer
        .sign(IdentityClaims::at(STORAGE_AUDIENCE, Utc::now()).with_subject(subject))
        .await
        .map_err(|_| ExecutionClientError::Failure {
            code: "IDENTITY_SIGNING_FAILED".into(),
            message: "storage identity signing failed".into(),
            retryable: false,
        })?;
    request.metadata_mut().insert(
        "x-flektor-identity-v1",
        token.parse().map_err(|_| ExecutionClientError::Failure {
            code: "IDENTITY_SIGNING_FAILED".into(),
            message: "storage identity metadata is invalid".into(),
            retryable: false,
        })?,
    );
    Ok(request)
}

fn decode_response(
    response: flektor_execution_v1::ExecutionJsonResponse,
) -> Result<Value, ExecutionClientError> {
    if let Some(failure) = response.failure {
        return Err(ExecutionClientError::Failure {
            code: failure.code,
            message: failure.message,
            retryable: failure.retryable,
        });
    }
    Ok(serde_json::from_slice(&response.payload_json)?)
}

pub struct RemoteExecutionDispatcher {
    client: ExecutionClient,
}

impl RemoteExecutionDispatcher {
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self, ExecutionClientError> {
        Ok(Self {
            client: ExecutionClient::connect(endpoint).await?,
        })
    }

    pub async fn connect_with_identity(
        endpoint: impl Into<String>,
        signer: Arc<dyn RequestIdentitySigner>,
        subject: impl Into<String>,
    ) -> Result<Self, ExecutionClientError> {
        Ok(Self {
            client: ExecutionClient::connect_with_identity(endpoint, signer, subject).await?,
        })
    }
}

#[async_trait]
impl EngineDispatcher for RemoteExecutionDispatcher {
    async fn invoke(&self, operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        self.invoke_with_context(operation, request, None).await
    }

    async fn invoke_with_context(
        &self,
        operation: &str,
        request: &[u8],
        _trace_context: Option<EngineTraceContext>,
    ) -> Result<Vec<u8>, String> {
        let operation = operation.strip_prefix("execution.").unwrap_or(operation);
        if operation != "append" {
            return Err(format!(
                "semantic execution operation {operation} is not supported by the host dispatcher"
            ));
        }
        let value: Value = serde_json::from_slice(request).map_err(|_error| {
            format!(
                "invalid execution invocation: {error}",
                error = "<redacted>"
            )
        })?;
        let envelope = value.get("envelope").cloned().unwrap_or_else(|| json!({}));
        let decision = value.get("decision").cloned().unwrap_or_else(|| json!({}));
        let response = self
            .client
            .append(&envelope, &decision)
            .await
            .map_err(|error| error.to_string())?;
        serde_json::to_vec(&response).map_err(|error| error.to_string())
    }

    async fn activation_stream_with_commands(
        &self,
        _request: WorkerActivationStreamRequest,
        mut commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        tokio::spawn(async move { while commands.next().await.is_some() {} });
        Ok(Box::pin(stream::pending()))
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: EXECUTION_PROTOCOL.into(),
            version: "1.0.0".into(),
            features: vec!["semantic-journal.v1".into()],
            operators: vec![],
            control_nodes: vec![],
            operations: EXECUTION_OPERATIONS
                .iter()
                .map(|value| (*value).into())
                .collect(),
            ports: vec!["execution.v1".into()],
            modules: vec!["semantic-host-runtime".into()],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{EXECUTION_PROTOCOL, WorkerActivationStreamRequest};
    use crate::contracts::ports::{
        IdentityClaims, IdentityError, Reachability, RequestIdentitySigner, StreamWorkerAdmission,
    };
    use crate::engine_core::internal::{WorkerHello, WorkerSelector};
    use crate::transport_impl::EngineDispatcher;
    use crate::transport_impl::engine_service::execution_client::{
        ExecutionClient, ExecutionClientError, RemoteExecutionDispatcher, authenticate,
        decode_response, flektor_execution_v1,
    };
    use async_trait::async_trait;
    use futures::stream;
    use serde_json::json;
    use std::sync::Arc;
    use tonic::Request;
    use tonic::transport::Channel;

    #[derive(Clone)]
    struct TestSigner {
        result: Result<String, IdentityError>,
    }

    #[async_trait]
    impl RequestIdentitySigner for TestSigner {
        async fn sign(&self, _claims: IdentityClaims) -> Result<String, IdentityError> {
            self.result.clone()
        }
    }

    #[test]
    fn response_decoder_covers_success_failures_and_invalid_json() {
        // Arrange
        let success = flektor_execution_v1::ExecutionJsonResponse {
            payload_json: br#"{"ok":true}"#.to_vec(),
            failure: None,
        };
        let failure = flektor_execution_v1::ExecutionJsonResponse {
            payload_json: Vec::new(),
            failure: Some(flektor_execution_v1::ExecutionFailure {
                code: "NOPE".into(),
                message: "failed".into(),
                retryable: true,
            }),
        };
        let invalid = flektor_execution_v1::ExecutionJsonResponse {
            payload_json: b"not json".to_vec(),
            failure: None,
        };

        // Act
        let decoded = decode_response(success);
        let failed = decode_response(failure);
        let malformed = decode_response(invalid);

        // Assert
        assert_eq!(decoded.expect("response"), json!({"ok": true}));
        assert!(
            matches!(failed, Err(ExecutionClientError::Failure { code, .. }) if code == "NOPE")
        );
        assert!(matches!(malformed, Err(ExecutionClientError::Json(_))));
    }

    #[tokio::test]
    async fn client_authentication_and_dispatcher_boundaries_cover_error_paths() {
        // Arrange
        let signer = Arc::new(TestSigner {
            result: Ok("signed-token".into()),
        });
        let failing_signer = Arc::new(TestSigner {
            result: Err(IdentityError::KeyMaterial),
        });
        let channel = Channel::from_static("http://127.0.0.1:1").connect_lazy();
        let client = ExecutionClient {
            inner: flektor_execution_v1::execution_service_client::ExecutionServiceClient::new(
                channel,
            ),
            max_payload_bytes: 1,
            identity_signer: None,
            identity_subject: None,
        };
        let remote = RemoteExecutionDispatcher {
            client: client.clone(),
        };
        let activation_request = WorkerActivationStreamRequest {
            hello: WorkerHello {
                worker_id: "worker".into(),
                build_id: "build".into(),
                deployment: None,
                worker_instance_id: String::new(),
                session_id: String::new(),
                contract_digest: String::new(),
                capabilities: Default::default(),
                available_slots: 1,
                queues: Default::default(),
                protocol_min: 1,
                protocol_max: 1,
                operator_manifests: Vec::new(),
                workflow_manifests: Vec::new(),
                ports: Default::default(),
                draining: false,
                reconnect_manifest: Vec::new(),
            },
            queue: "default".into(),
            selector: WorkerSelector::default(),
            admission: StreamWorkerAdmission {
                worker_id: "worker".into(),
                build_id: "build".into(),
                queues: Default::default(),
                available_slots: 1,
                reachability: Reachability::Reachable,
            },
            trace_context: None,
        };

        // Act
        let plain = authenticate(Request::new(7_u8), None, None).await;
        let signed = authenticate(Request::new(7_u8), Some(signer.as_ref()), Some("subject")).await;
        let missing_subject =
            authenticate(Request::new(7_u8), Some(signer.as_ref()), Some(" ")).await;
        let signing_error = authenticate(
            Request::new(7_u8),
            Some(failing_signer.as_ref()),
            Some("subject"),
        )
        .await;
        let oversized = client.append(&json!({"payload":"large"}), &json!({})).await;
        let unsupported = remote.invoke("load", b"{}").await;
        let invalid = remote.invoke("append", b"not-json").await;
        let activation = remote
            .activation_stream_with_commands(activation_request, Box::pin(stream::empty()))
            .await;
        let capabilities = remote.capabilities().await;
        let malformed_connect = ExecutionClient::connect("not an endpoint").await;
        let malformed_remote = RemoteExecutionDispatcher::connect("not an endpoint").await;

        // Assert
        assert_eq!(plain.expect("unsigned request").into_inner(), 7);
        assert_eq!(
            signed
                .expect("signed request")
                .metadata()
                .get("x-flektor-identity-v1")
                .and_then(|value| value.to_str().ok()),
            Some("signed-token")
        );
        assert!(matches!(
            missing_subject,
            Err(ExecutionClientError::Failure { code, .. }) if code == "IDENTITY_SUBJECT_REQUIRED"
        ));
        assert!(matches!(
            signing_error,
            Err(ExecutionClientError::Failure { code, .. }) if code == "IDENTITY_SIGNING_FAILED"
        ));
        assert!(matches!(
            oversized,
            Err(ExecutionClientError::Failure { code, .. }) if code == "PAYLOAD_TOO_LARGE"
        ));
        assert!(unsupported.is_err());
        assert!(invalid.is_err());
        assert!(activation.is_ok());
        assert_eq!(capabilities.protocol, EXECUTION_PROTOCOL);
        assert!(malformed_connect.is_err());
        assert!(malformed_remote.is_err());
    }
}

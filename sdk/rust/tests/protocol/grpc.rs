//! Integration tests for engine gRPC transport behavior.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::{
    collections::BTreeSet,
    env,
    net::SocketAddr,
    process::Command as ProcessCommand,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use flektor_host::protocol_impl::flektor_engine_v1::engine_service_server::{
    EngineService, EngineServiceServer,
};
use flektor_host::protocol_impl::{
    CONTRACT_DIGEST, DirectWorkerAdmission, EngineDispatcher, EngineGrpcService, EngineStream,
    EngineStreamChunk, EngineStreamRequest, EngineTraceContext, FEATURE_DECISION_CATALOG_DIGEST,
    WorkerActivationBroker, WorkerActivationCommands, WorkerActivationEvent,
    WorkerActivationEvents, WorkerActivationStreamRequest, flektor_engine_v1,
};
use flektor_runtime::composition::internal::{EngineCapabilities, ProtocolCapability};
use flektor_sdk::worker::{
    ActivationWorker, ActivationWorkerError, ActivationWorkerEvent, FlowControl,
    WorkerActivationCommand, WorkerHello, WorkerNegotiationReason,
};
use flektor_sdk::{FlektorConnection, Scope};
use futures::{StreamExt, stream};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, transport::Server};

const DEBUG_CHILD_ENV: &str = "FLEKTOR_GRPC_DEBUG_CHILD";
const SENSITIVE_WORKFLOW_VALUE: &str = "grpc__SENSITIVE_WORKFLOW_VALUE";

struct RustWorkerHandshakeDispatcher {
    inner: TestDispatcher,
    hello: Arc<Mutex<Option<WorkerHello>>>,
}

#[async_trait]
impl EngineDispatcher for RustWorkerHandshakeDispatcher {
    async fn invoke(&self, operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        self.inner.invoke(operation, request).await
    }

    async fn capabilities(&self) -> EngineCapabilities {
        self.inner.capabilities().await
    }

    async fn activation_stream_with_commands(
        &self,
        request: WorkerActivationStreamRequest,
        commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        *self.hello.lock().expect("worker hello") = Some(request.hello);
        let initial = stream::once(async {
            Ok(WorkerActivationEvent::FlowControl(FlowControl {
                available_slots: 2,
            }))
        });
        let updates = stream::unfold(commands, |mut commands| async move {
            let command = commands.next().await?;
            let event = match command {
                Ok(WorkerActivationCommand::FlowControl(value)) => {
                    Ok(WorkerActivationEvent::FlowControl(value))
                }
                _ => Err("unexpected worker command".into()),
            };
            Some((event, commands))
        });
        Ok(Box::pin(initial.chain(updates)))
    }
}

#[tokio::test]
async fn public_rust_worker_stream_announces_deployment_build_and_workflow_identity() {
    // Arrange
    let recorded = Arc::new(Mutex::new(None));
    let dispatcher = RustWorkerHandshakeDispatcher {
        inner: TestDispatcher {
            contexts: Arc::new(Mutex::new(Vec::new())),
        },
        hello: Arc::clone(&recorded),
    };
    let service = EngineGrpcService::new(Arc::new(dispatcher))
        .with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")))
        .with_worker_broker(Arc::new(WorkerActivationBroker::volatile()))
        .with_contract_digest(CONTRACT_DIGEST)
        .expect("contract digest");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let (shutdown, stop) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(EngineServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stop.await;
            }),
    );
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../contracts/1.0.0/fixtures/worker-protocol.json"
    ))
    .expect("worker protocol corpus");
    let mut hello: WorkerHello =
        serde_json::from_value(fixture["frames"]["hello"].clone()).expect("hello");
    hello.contract_digest = CONTRACT_DIGEST.into();
    hello.reconnect_manifest.clear();
    hello.workflow_manifests =
        vec![json!({ "id": "orders", "version": "1.0.0", "manifestDigest": "sha256:orders-v1" })];

    // Act
    let mut worker = ActivationWorker::connect(
        FlektorConnection::new(endpoint.clone(), Scope::new("grpc-test", "workers", "test"))
            .expect("connection"),
        hello.clone(),
        Duration::from_secs(2),
    )
    .await
    .expect("worker connects");
    let initial = worker
        .receive()
        .await
        .expect("initial event")
        .expect("initial flow control");
    worker
        .send(WorkerActivationCommand::FlowControl(FlowControl {
            available_slots: 0,
        }))
        .await
        .expect("send flow control");
    let update = worker
        .receive()
        .await
        .expect("updated event")
        .expect("updated flow control");
    worker.close();
    let mut incompatible = hello.clone();
    incompatible.contract_digest = "sha256:incompatible".into();
    let rejection = ActivationWorker::connect(
        FlektorConnection::new(endpoint, Scope::new("grpc-test", "workers", "test"))
            .expect("connection"),
        incompatible,
        Duration::from_secs(2),
    )
    .await;
    let _ = shutdown.send(());
    timeout(Duration::from_secs(2), server)
        .await
        .expect("server stops")
        .expect("server task")
        .expect("server result");

    // Assert
    assert_eq!(*recorded.lock().expect("recorded hello"), Some(hello));
    assert!(
        matches!(initial, ActivationWorkerEvent::FlowControl(value) if value.available_slots == 2)
    );
    assert!(
        matches!(update, ActivationWorkerEvent::FlowControl(value) if value.available_slots == 0)
    );
    assert!(
        matches!(rejection, Err(ActivationWorkerError::Negotiation(value)) if value.reason == WorkerNegotiationReason::ContractDigestMismatch)
    );
}

struct TestDispatcher {
    contexts: Arc<Mutex<Vec<Option<EngineTraceContext>>>>,
}

impl TestDispatcher {
    fn record(&self, context: Option<EngineTraceContext>) {
        self.contexts.lock().expect("contexts lock").push(context);
    }
}

#[async_trait]
impl EngineDispatcher for TestDispatcher {
    async fn invoke(&self, operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        if operation != "Echo" {
            return Err(format!("unsupported operation: {operation}"));
        }
        Ok(request.to_vec())
    }

    async fn invoke_with_context(
        &self,
        operation: &str,
        request: &[u8],
        trace_context: Option<EngineTraceContext>,
    ) -> Result<Vec<u8>, String> {
        self.record(trace_context);
        self.invoke(operation, request).await
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: vec!["durable-execution".into()],
            operators: vec![],
            control_nodes: vec![],
            operations: vec!["Echo".into()],
            ports: vec![],
            modules: vec!["test".into()],
        }
    }

    async fn stream(&self, request: EngineStreamRequest) -> Result<EngineStream, String> {
        self.record(request.trace_context.clone());
        if request.operation == "StreamFailure" {
            return Ok(Box::pin(stream::iter([Err(
                "stream dispatcher failed".into()
            )])));
        }
        Ok(Box::pin(stream::iter([Ok(EngineStreamChunk {
            stream_id: request.stream_id,
            sequence: 1,
            payload: request.request,
            final_chunk: true,
            checksum: Some(
                "sha256:dca83e717b1f64eb141057a7415a330ad1361f51703efa2e4776f40047898a04".into(),
            ),
            error: None,
        })])))
    }

    async fn protocol_capabilities(&self) -> BTreeSet<ProtocolCapability> {
        [
            ProtocolCapability::BatchInvoke,
            ProtocolCapability::Streaming,
            ProtocolCapability::DeterministicFeatureDecisionsV1,
        ]
        .into_iter()
        .collect()
    }
}

struct WorkerCommandObserver {
    command_seen: Arc<Notify>,
}

#[async_trait]
impl EngineDispatcher for WorkerCommandObserver {
    async fn invoke(&self, _operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        Ok(request.to_vec())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: Vec::new(),
            operators: Vec::new(),
            control_nodes: Vec::new(),
            operations: Vec::new(),
            ports: Vec::new(),
            modules: Vec::new(),
        }
    }

    async fn activation_stream_with_commands(
        &self,
        _request: WorkerActivationStreamRequest,
        mut commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        let _ = commands.next().await;
        self.command_seen.notify_one();
        Ok(Box::pin(stream::empty()))
    }
}

#[test]
fn engine_service_never_prints_worker_commands_to_stderr() {
    // Arrange
    let executable = env::current_exe().expect("test executable");

    // Act
    let output = ProcessCommand::new(executable)
        .args([
            "--exact",
            "worker_debug_sensitive_command_child_process",
            "--nocapture",
        ])
        .env("FLEKTOR_GRAPH_NODE_DEBUG", "1")
        .env(DEBUG_CHILD_ENV, "1")
        .output()
        .expect("child process starts");
    let stderr = String::from_utf8_lossy(&output.stderr);

    // Assert
    assert!(output.status.success(), "child process failed: {stderr}");
    assert!(!stderr.contains(SENSITIVE_WORKFLOW_VALUE));
}

#[tokio::test]
async fn worker_debug_sensitive_command_child_process() {
    if env::var_os(DEBUG_CHILD_ENV).is_none() {
        return;
    }

    // Arrange
    let command_seen = Arc::new(Notify::new());
    let dispatcher = Arc::new(WorkerCommandObserver {
        command_seen: Arc::clone(&command_seen),
    });
    let service = EngineGrpcService::new(dispatcher)
        .with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")))
        .with_worker_broker(Arc::new(WorkerActivationBroker::new()))
        .with_contract_digest(CONTRACT_DIGEST)
        .expect("contract digest");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener");
    let address = listener.local_addr().expect("listener address");
    let (shutdown, shutdown_signal) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(EngineServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                let _ = shutdown_signal.await;
            }),
    );
    let hello = flektor_engine_v1::WorkerActivationFrame {
        payload: Some(flektor_engine_v1::worker_activation_frame::Payload::Hello(
            flektor_engine_v1::WorkerHello {
                worker_id: "worker-grpc_".into(),
                build_id: "build-grpc_".into(),
                deployment: None,
                capabilities: vec![
                    "stream-activation-v1".into(),
                    "durable-worker-activation-v1".into(),
                ],
                available_slots: 1,
                queues: vec!["default".into()],
                protocol_min: 1,
                protocol_max: 1,
                operator_manifests_json: b"[]".to_vec(),
                workflow_manifests_json: b"[]".to_vec(),
                draining: false,
                ports: Vec::new(),
                worker_instance_id: "instance-grpc_".into(),
                session_id: "session-grpc_".into(),
                reconnect_manifest: Vec::new(),
                contract_digest: CONTRACT_DIGEST.into(),
            },
        )),
    };
    let completion = flektor_engine_v1::WorkerActivationFrame {
        payload: Some(
            flektor_engine_v1::worker_activation_frame::Payload::Completion(
                flektor_engine_v1::ActivationCompletion {
                    activation_id: "activation-grpc_".into(),
                    session_id: "session-grpc_".into(),
                    lease_token: "lease-grpc_".into(),
                    fence: 1,
                    result: SENSITIVE_WORKFLOW_VALUE.as_bytes().to_vec(),
                    ..Default::default()
                },
            ),
        ),
    };

    // Act
    let endpoint = format!("http://{address}");
    let mut client =
        flektor_engine_v1::engine_service_client::EngineServiceClient::connect(endpoint)
            .await
            .expect("engine client");
    let _response = client
        .worker_activation(stream::iter([hello, completion]))
        .await
        .expect("worker stream opens");
    let command_processed = timeout(Duration::from_secs(3), command_seen.notified())
        .await
        .is_ok();
    drop(_response);
    drop(client);
    let _ = shutdown.send(());
    let server_result = server.await.expect("server task");

    // Assert
    assert!(command_processed);
    assert!(server_result.is_ok());
}

#[tokio::test]
async fn negotiate_selects_version_and_capability_intersection_without_transport() {
    // Arrange
    let dispatcher = TestDispatcher {
        contexts: Arc::new(Mutex::new(Vec::new())),
    };
    let service = EngineGrpcService::new(Arc::new(dispatcher))
        .with_contract_digest(CONTRACT_DIGEST)
        .expect("valid test digest");

    // Act
    let response = service
        .negotiate(Request::new(flektor_engine_v1::NegotiateRequest {
            client_min_version: 1,
            client_max_version: 1,
            capabilities: vec![
                "batch-invoke".into(),
                "streaming".into(),
                "deterministic-feature-decisions-v1".into(),
            ],
            handshake: true,
            contract_digest: CONTRACT_DIGEST.into(),
            product_version: "1.0.0".into(),
            error_contract_version: "1.0.0".into(),
        }))
        .await
        .expect("negotiate")
        .into_inner();

    // Assert
    assert_eq!(response.version, 1);
    assert_eq!(
        response.capabilities,
        [
            "batch-invoke",
            "streaming",
            "deterministic-feature-decisions-v1"
        ]
    );
    assert_eq!(response.contract_digest, CONTRACT_DIGEST);
    assert_eq!(
        response.feature_decision_catalog_digest,
        FEATURE_DECISION_CATALOG_DIGEST
    );
    assert!(response.feature_decisions.is_empty());
}

#[tokio::test]
async fn negotiate_rejects_a_different_contract_digest() {
    // Arrange
    let service = EngineGrpcService::new(Arc::new(TestDispatcher {
        contexts: Arc::new(Mutex::new(Vec::new())),
    }))
    .with_contract_digest(CONTRACT_DIGEST)
    .expect("valid test digest");

    // Act
    let error = service
        .negotiate(Request::new(flektor_engine_v1::NegotiateRequest {
            client_min_version: 1,
            client_max_version: 1,
            capabilities: vec![],
            handshake: true,
            contract_digest:
                "sha256:2222222222222222222222222222222222222222222222222222222222222222".into(),
            product_version: "1.0.0".into(),
            error_contract_version: "1.0.0".into(),
        }))
        .await
        .expect_err("different contract digest must reject negotiation");

    // Assert
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

fn request_with_trace_metadata<T>(
    message: T,
    traceparent: &str,
    tracestate: &str,
    baggage: &str,
) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "traceparent",
        traceparent.parse().expect("traceparent metadata"),
    );
    request.metadata_mut().insert(
        "tracestate",
        tracestate.parse().expect("tracestate metadata"),
    );
    request
        .metadata_mut()
        .insert("baggage", baggage.parse().expect("baggage metadata"));
    request
}

#[tokio::test]
async fn grpc_server_preserves_generic_invoke_and_capabilities() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let address: SocketAddr = listener.local_addr().expect("address");
    let incoming = TcpListenerStream::new(listener);
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let dispatcher = TestDispatcher {
        contexts: Arc::clone(&contexts),
    };
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(
                flektor_engine_v1::engine_service_server::EngineServiceServer::new(
                    EngineGrpcService::new(Arc::new(dispatcher)),
                ),
            )
            .serve_with_incoming(incoming)
            .await
            .expect("server");
    });

    let endpoint = format!("http://{address}");
    let mut client =
        flektor_engine_v1::engine_service_client::EngineServiceClient::connect(endpoint)
            .await
            .expect("client");
    let mut forged_invoke = request_with_trace_metadata(
        flektor_engine_v1::InvokeRequest {
            operation: "Echo".into(),
            request: b"payload".to_vec(),
            deadline_ms: 0,
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
            random_seed: None,
            idempotency_key: String::new(),
            request_fingerprint: String::new(),
            principal_subject: "user-42".into(),
            principal_kind: "user".into(),
            principal_on_behalf_of: "admin-7".into(),
            invocation_target: "workflow:orders@1.0.0".into(),
        },
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "vendor=invoke",
        "tenant=invoke",
    );
    forged_invoke
        .metadata_mut()
        .insert("principal-subject", "metadata-forged-user".parse().unwrap());
    forged_invoke
        .metadata_mut()
        .insert("principal-kind", "service".parse().unwrap());

    // Act
    let echoed = client
        .invoke(forged_invoke)
        .await
        .expect("invoke")
        .into_inner();
    let capabilities = client
        .capabilities(Request::new(flektor_engine_v1::CapabilitiesRequest {}))
        .await
        .expect("capabilities")
        .into_inner();
    let batch = client
        .invoke_batch(request_with_trace_metadata(
            flektor_engine_v1::InvokeBatchRequest {
                requests: vec![flektor_engine_v1::WireRequest {
                    request_id: "one".into(),
                    operation: "Echo".into(),
                    request: b"batch".to_vec(),
                    deadline_ms: 0,
                    traceparent: String::new(),
                    tracestate: String::new(),
                    baggage: String::new(),
                    random_seed: None,
                    idempotency_key: String::new(),
                    request_fingerprint: String::new(),
                    principal_subject: String::new(),
                    principal_kind: String::new(),
                    principal_on_behalf_of: String::new(),
                    invocation_target: String::new(),
                }],
            },
            "00-4bf92f3577b34da6a3ce929d0e0e4737-00f067aa0ba902b7-01",
            "vendor=batch",
            "tenant=batch",
        ))
        .await
        .expect("batch")
        .into_inner();
    let mut stream = client
        .stream(request_with_trace_metadata(
            flektor_engine_v1::StreamRequest {
                operation: "Echo".into(),
                request: b"stream".to_vec(),
                stream_id: "stream-1".into(),
                deadline_ms: 0,
                traceparent: String::new(),
                tracestate: String::new(),
                baggage: String::new(),
                random_seed: None,
                idempotency_key: String::new(),
                request_fingerprint: String::new(),
                principal_subject: String::new(),
                principal_kind: String::new(),
                principal_on_behalf_of: String::new(),
                invocation_target: String::new(),
            },
            "00-4bf92f3577b34da6a3ce929d0e0e4738-00f067aa0ba902b7-01",
            "vendor=stream",
            "tenant=stream",
        ))
        .await
        .expect("stream")
        .into_inner();
    let chunk = stream.message().await.expect("chunk").expect("message");
    let unary_error = client
        .invoke(Request::new(flektor_engine_v1::InvokeRequest {
            operation: "Missing".into(),
            request: b"payload".to_vec(),
            ..Default::default()
        }))
        .await
        .expect("semantic unary failure stays in the response")
        .into_inner();
    let batch_error = client
        .invoke_batch(Request::new(flektor_engine_v1::InvokeBatchRequest {
            requests: vec![flektor_engine_v1::WireRequest {
                request_id: "failure".into(),
                operation: "Missing".into(),
                request: b"payload".to_vec(),
                ..Default::default()
            }],
        }))
        .await
        .expect("semantic batch failure stays in the response")
        .into_inner();
    let mut failed_stream = client
        .stream(Request::new(flektor_engine_v1::StreamRequest {
            operation: "StreamFailure".into(),
            request: Vec::new(),
            ..Default::default()
        }))
        .await
        .expect("semantic stream failure opens a response stream")
        .into_inner();
    let failed_chunk = failed_stream
        .message()
        .await
        .expect("stream transport")
        .expect("error envelope chunk");
    let unknown_kind = client
        .invoke(Request::new(flektor_engine_v1::InvokeRequest {
            operation: "Echo".into(),
            request: b"payload".to_vec(),
            principal_kind: "administrator".into(),
            ..Default::default()
        }))
        .await
        .expect_err("unknown principal kinds must be rejected");
    let health = client
        .health(Request::new(flektor_engine_v1::HealthRequest {}))
        .await
        .expect("health")
        .into_inner();
    let recorded_contexts = contexts.lock().expect("contexts lock").clone();
    server.abort();

    // Assert
    assert!(matches!(
        echoed.outcome,
        Some(flektor_engine_v1::invoke_response::Outcome::Response(response)) if response == b"payload"
    ));
    assert_eq!(capabilities.protocol, "flektor.engine.v1");
    assert_eq!(capabilities.operations, ["Echo"]);
    assert_eq!(batch.results[0].request_id, "one");
    assert!(matches!(
        batch.results[0].outcome,
        Some(flektor_engine_v1::wire_result::Outcome::Response(ref response)) if response == b"batch"
    ));
    assert_eq!(chunk.stream_id, "stream-1");
    assert!(chunk.r#final);
    assert!(matches!(
        unary_error.outcome,
        Some(flektor_engine_v1::invoke_response::Outcome::Error(ref envelope))
            if envelope.code == "INTERNAL" && envelope.phase == "dispatch"
    ));
    assert!(matches!(
        batch_error.results[0].outcome,
        Some(flektor_engine_v1::wire_result::Outcome::Error(ref envelope))
            if envelope.code == "INTERNAL" && envelope.phase == "dispatch"
    ));
    assert!(matches!(
        failed_chunk.outcome,
        Some(flektor_engine_v1::stream_chunk::Outcome::Error(ref envelope))
            if envelope.code == "INTERNAL" && envelope.phase == "dispatch"
    ));
    assert_eq!(
        recorded_contexts.len(),
        6,
        "the three successful calls and the three semantic-error calls all reach the dispatcher"
    );
    for (context, (state, baggage)) in recorded_contexts.iter().zip([
        ("vendor=invoke", "tenant=invoke"),
        ("vendor=batch", "tenant=batch"),
        ("vendor=stream", "tenant=stream"),
    ]) {
        let context = context.as_ref().expect("metadata trace context");
        assert!(context.traceparent.is_some());
        assert_eq!(context.tracestate.as_deref(), Some(state));
        assert_eq!(context.baggage.as_deref(), Some(baggage));
    }
    assert_eq!(
        recorded_contexts[0].as_ref().unwrap().principal_subject,
        None,
        "wire identity must not become a principal without authentication"
    );
    assert_eq!(recorded_contexts[0].as_ref().unwrap().principal_kind, None);
    assert_eq!(
        recorded_contexts[0]
            .as_ref()
            .unwrap()
            .principal_on_behalf_of,
        None
    );
    assert_eq!(
        recorded_contexts[0]
            .as_ref()
            .unwrap()
            .invocation_target
            .as_deref(),
        Some("workflow:orders@1.0.0")
    );
    assert_eq!(unknown_kind.code(), tonic::Code::InvalidArgument);
    assert_eq!(health.status, "healthy");
}

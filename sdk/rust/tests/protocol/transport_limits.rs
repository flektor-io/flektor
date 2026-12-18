//! Integration tests for protocol request and transport limits.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::convert::Infallible;
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use flektor_host::protocol_impl::connect_json::{
    CONNECT_JSON_BODY_READ_TIMEOUT, ConnectJsonOptions, ConnectJsonServer, MAX_REQUEST_BYTES,
    router,
};
use flektor_host::protocol_impl::flektor_engine_v1::{
    HealthRequest, InvokeRequest, WorkerActivationFrame, WorkerHello,
    engine_service_client::EngineServiceClient, worker_activation_frame,
};
use flektor_host::protocol_impl::transport_io::DEFAULT_RESPONSE_WRITE_TIMEOUT;
use flektor_host::protocol_impl::{
    CONTRACT_DIGEST, DirectWorkerAdmission, EngineDispatcher, EngineServerOptions, ServeError,
    ServerTransportLimits, WorkerActivationBroker, serve_with_options,
};
use flektor_runtime::composition::internal::EngineCapabilities;
use futures::{FutureExt, stream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Barrier, Notify, Semaphore, mpsc, oneshot};
use tokio::task::{JoinHandle, spawn, yield_now};
use tokio::time::{advance, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request as GrpcRequest, transport::Channel};
use tower::ServiceExt;

struct TestServer {
    endpoint: String,
    task: JoinHandle<Result<(), ServeError>>,
}

impl TestServer {
    async fn start(options: EngineServerOptions) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("reserve loopback address");
        let address = listener.local_addr().expect("listener address");
        drop(listener);
        let endpoint = format!("http://{address}");
        let task = spawn(async move { serve_with_options(address, options).await });
        yield_now().await;
        Self { endpoint, task }
    }

    async fn client(&self) -> EngineServiceClient<Channel> {
        for _ in 0..128 {
            match EngineServiceClient::connect(self.endpoint.clone()).await {
                Ok(client) => return client,
                Err(_) => yield_now().await,
            }
        }
        panic!("engine server did not accept a connection");
    }

    fn shutdown(&self) {
        self.task.abort();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct EchoDispatcher;

#[async_trait]
impl EngineDispatcher for EchoDispatcher {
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
}

struct BlockingDispatcher {
    started: AtomicUsize,
    active: AtomicUsize,
    max_active: AtomicUsize,
    started_notify: Notify,
    release: Semaphore,
}

impl BlockingDispatcher {
    fn new() -> Self {
        Self {
            started: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            max_active: AtomicUsize::new(0),
            started_notify: Notify::new(),
            release: Semaphore::new(0),
        }
    }
}

#[async_trait]
impl EngineDispatcher for BlockingDispatcher {
    async fn invoke(&self, _operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        self.started.fetch_add(1, Ordering::SeqCst);
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(active, Ordering::SeqCst);
        self.started_notify.notify_one();
        let permit = self
            .release
            .acquire()
            .await
            .map_err(|error| error.to_string())?;
        drop(permit);
        self.active.fetch_sub(1, Ordering::SeqCst);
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
}

#[tokio::test]
async fn oversized_grpc_message_is_rejected_with_out_of_range() {
    // Arrange
    let transport_limits = ServerTransportLimits {
        max_message_bytes: 64,
        ..ServerTransportLimits::default()
    };
    let options =
        EngineServerOptions::new(Arc::new(EchoDispatcher)).with_transport_limits(transport_limits);
    let server = TestServer::start(options).await;
    let mut client = server.client().await;
    let request = InvokeRequest {
        operation: "Echo".into(),
        request: vec![0; 256],
        ..Default::default()
    };

    // Act
    let error = client
        .invoke(GrpcRequest::new(request))
        .await
        .expect_err("oversized protobuf message must be rejected");
    server.shutdown();

    // Assert
    assert_eq!(error.code(), Code::OutOfRange);
}

#[tokio::test]
async fn connection_burst_is_bounded_and_server_continues_serving() {
    // Arrange
    let dispatcher = Arc::new(BlockingDispatcher::new());
    let options =
        EngineServerOptions::new(dispatcher.clone()).with_transport_limits(ServerTransportLimits {
            concurrency_per_connection: 2,
            ..ServerTransportLimits::default()
        });
    let server = TestServer::start(options).await;
    let mut client = server.client().await;
    let request_count = 8;
    let barrier = Arc::new(Barrier::new(request_count + 1));
    let mut calls = Vec::with_capacity(request_count);
    for _ in 0..request_count {
        let mut client = client.clone();
        let barrier = Arc::clone(&barrier);
        calls.push(spawn(async move {
            barrier.wait().await;
            client
                .invoke(GrpcRequest::new(InvokeRequest {
                    operation: "Echo".into(),
                    request: vec![1],
                    ..Default::default()
                }))
                .await
                .expect("invoke after release")
        }));
    }

    // Act
    barrier.wait().await;
    while dispatcher.started.load(Ordering::SeqCst) < 2 {
        dispatcher.started_notify.notified().await;
    }
    for _ in 0..32 {
        yield_now().await;
    }
    let max_active = dispatcher.max_active.load(Ordering::SeqCst);
    dispatcher.release.add_permits(request_count);
    for call in calls {
        call.await.expect("client task");
    }
    let health = client.health(GrpcRequest::new(HealthRequest {})).await;
    server.shutdown();

    // Assert
    assert_eq!(max_active, 2);
    assert_eq!(dispatcher.started.load(Ordering::SeqCst), request_count);
    assert!(health.is_ok());
}

#[tokio::test]
async fn oversized_connect_json_body_is_rejected() {
    // Arrange
    let app = router(ConnectJsonOptions {
        grpc_endpoint: "http://127.0.0.1:1".into(),
        bearer_token: None,
        max_request_bytes: MAX_REQUEST_BYTES,
        probes: None,
    });
    let request = Request::builder()
        .uri("/unsupported")
        .header("content-type", "application/connect+json")
        .body(Body::from(vec![b'x'; 16 * 1024 * 1024 + 1]))
        .expect("request");

    // Act
    let response = app.oneshot(request).await.expect("HTTP response");

    // Assert
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn configured_request_limit_rejects_oversized_bodies_before_decoding() {
    // Arrange
    let app = router(ConnectJsonOptions {
        grpc_endpoint: "http://127.0.0.1:1".into(),
        bearer_token: None,
        max_request_bytes: 65_536,
        probes: None,
    });
    let request = Request::builder()
        .uri("/unsupported")
        .header("content-type", "application/connect+json")
        .body(Body::from(vec![b'x'; 65_537]))
        .expect("request");

    // Act
    let response = app.oneshot(request).await.expect("HTTP response");

    // Assert
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test(start_paused = true)]
async fn slow_connect_json_body_is_closed_by_the_read_timeout() {
    // Arrange
    let body_read_timeout = Duration::from_secs(5);
    let app = ConnectJsonOptions {
        grpc_endpoint: "http://127.0.0.1:1".into(),
        bearer_token: None,
        max_request_bytes: MAX_REQUEST_BYTES,
        probes: None,
    }
    .into_router_with_transport_limits(ServerTransportLimits {
        body_read_timeout,
        ..ServerTransportLimits::default()
    })
    .expect("router limits");
    let request = Request::builder()
        .uri("/unsupported")
        .header("content-type", "application/connect+json")
        .body(Body::from_stream(stream::pending::<
            Result<Vec<u8>, Infallible>,
        >()))
        .expect("request");

    // Act
    let response = app.oneshot(request).await.expect("HTTP response");

    // Assert
    assert_eq!(CONNECT_JSON_BODY_READ_TIMEOUT, Duration::from_secs(30));
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn slow_header_connection_is_closed_by_the_read_timeout() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener");
    let address = listener.local_addr().expect("listener address");
    let header_read_timeout = Duration::from_secs(5);
    let limits = ServerTransportLimits {
        header_read_timeout,
        ..ServerTransportLimits::default()
    };
    let router = ConnectJsonOptions {
        grpc_endpoint: "http://127.0.0.1:1".into(),
        bearer_token: None,
        max_request_bytes: MAX_REQUEST_BYTES,
        probes: None,
    }
    .into_router_with_transport_limits(limits)
    .expect("router limits");
    let server = ConnectJsonServer::new(listener, router, limits).expect("server");
    let (shutdown, shutdown_signal) = oneshot::channel();
    let server_task = spawn(server.serve_with_graceful_shutdown(async move {
        let _ = shutdown_signal.await;
    }));
    let mut client = TcpStream::connect(address)
        .await
        .expect("client connection");
    client
        .write_all(b"POST /unknown HTTP/1.1\r\nHost: localhost\r\n")
        .await
        .expect("partial request headers");
    for _ in 0..32 {
        yield_now().await;
    }

    // Act
    advance(header_read_timeout + Duration::from_secs(1)).await;
    yield_now().await;
    let mut response = Vec::new();
    let read_result = timeout(Duration::from_secs(1), client.read_to_end(&mut response))
        .await
        .expect("slow header connection closes");
    let connection_closed = match read_result {
        Ok(_) => true,
        Err(error) => error.kind() == ErrorKind::ConnectionReset,
    };
    drop(client);
    let _ = shutdown.send(());
    let server_result = server_task.await.expect("server task");

    // Assert
    assert!(connection_closed);
    assert!(response.is_empty() || response.starts_with(b"HTTP/1.1 408"));
    assert!(server_result.is_ok());
}

#[tokio::test(start_paused = true)]
async fn long_lived_worker_stream_survives_idle_read_and_write_timeouts() {
    // Arrange
    let options = EngineServerOptions::new(Arc::new(EchoDispatcher))
        .with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")))
        .with_worker_broker(Arc::new(WorkerActivationBroker::new()))
        .with_contract_digest(CONTRACT_DIGEST);
    let server = TestServer::start(options).await;
    let mut client = server.client().await;
    let (sender, receiver) = mpsc::channel(1);
    sender
        .send(WorkerActivationFrame {
            payload: Some(worker_activation_frame::Payload::Hello(WorkerHello {
                worker_id: "worker-transport_".into(),
                build_id: "build-transport_".into(),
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
                worker_instance_id: "instance-transport_".into(),
                session_id: "session-transport_".into(),
                reconnect_manifest: Vec::new(),
                contract_digest: CONTRACT_DIGEST.into(),
            })),
        })
        .await
        .expect("worker hello");
    let response = client
        .worker_activation(ReceiverStream::new(receiver))
        .await
        .expect("worker stream opens");
    let mut events = response.into_inner();

    // Act
    let idle_timeout = CONNECT_JSON_BODY_READ_TIMEOUT.max(DEFAULT_RESPONSE_WRITE_TIMEOUT);
    advance(idle_timeout + Duration::from_secs(1)).await;
    yield_now().await;
    let event = events.message().now_or_never();
    server.shutdown();

    // Assert
    assert!(!matches!(event, Some(Ok(None)) | Some(Err(_))));
}

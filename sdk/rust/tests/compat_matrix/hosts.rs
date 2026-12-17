//! Hosts used by the compatibility matrix: the current Host over HTTP and a frozen Host that
//! answers with recorded responses.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use flektor_contracts::ports::ScopeGrant;
use flektor_contracts::tls;
use flektor_host::embedded_host::ScopedControlCredential;
use flektor_host::protocol_impl::connect_json::{self, ConnectJsonOptions};
use flektor_host::protocol_impl::flektor_engine_v1::engine_service_server::EngineServiceServer;
use flektor_host::protocol_impl::{EngineDispatcher, EngineGrpcService};
use flektor_runtime::composition::internal::EngineCapabilities;
use flektor_sdk::host::AdminRole;
use flektor_sdk::host::native::{HostServer, StartedHostServer};
use flektor_sdk::runtime::FlektorRuntime;
use flektor_sdk::{FlektorConnection, Scope};
use serde_json::{Value, from_slice, to_vec};
use tokio::net::TcpListener;
use tokio::spawn;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use crate::transcript::{Transcript, TranscriptResponse, TranscriptSet};

pub const TOKEN_LENGTH: usize = 64;

/// The current in-memory Host serving the engine and control surfaces on loopback.
pub struct CurrentHost {
    server: StartedHostServer,
    http: reqwest::Client,
}

impl CurrentHost {
    pub async fn start() -> Self {
        let runtime = FlektorRuntime::in_memory().expect("in-memory runtime");
        let token = "c".repeat(TOKEN_LENGTH);
        let credential = ScopedControlCredential::static_token(
            token.clone(),
            vec![ScopeGrant {
                organization: "local".into(),
                project: None,
                environment: None,
                role: AdminRole::WorkflowUser,
            }],
        )
        .expect("compatibility Host scope credential");
        let server = HostServer::new(runtime, token.clone())
            .expect("host server")
            .with_scope_credentials(vec![credential])
            .expect("scope credential")
            .start()
            .await
            .expect("host started");
        tls::initialize_tls_provider().expect("install the TLS provider");
        Self {
            server,
            http: reqwest::Client::new(),
        }
    }

    #[must_use]
    pub fn connection(&self) -> FlektorConnection {
        self.server
            .connection(Scope::new("local", "default", "default"))
    }

    /// Posts one Connect-JSON request and returns the HTTP status with the decoded body.
    pub async fn post(&self, method: &str, request: &Value) -> TranscriptResponse {
        let response = self
            .http
            .post(format!("{}{method}", self.server.connect_endpoint()))
            .bearer_auth(self.server.token())
            .json(request)
            .send()
            .await
            .expect("Connect-JSON request");
        let status = response.status().as_u16();
        let bytes = response.bytes().await.expect("response body");
        let body = from_slice(&bytes)
            .unwrap_or_else(|_| Value::from(String::from_utf8_lossy(&bytes).into_owned()));
        TranscriptResponse { status, body }
    }

    pub async fn stop(self) {
        self.server.stop().await.expect("host stops");
    }
}

/// A Connect-JSON request received by a [`FrozenHost`].
#[derive(Clone, Debug)]
pub struct ReceivedRequest {
    pub method: String,
    pub body: Value,
}

#[derive(Clone)]
struct FrozenState {
    responses: Arc<BTreeMap<String, TranscriptResponse>>,
    received: Arc<Mutex<Vec<ReceivedRequest>>>,
}

/// A Host stand-in that replays the responses recorded by the baseline Host.
pub struct FrozenHost {
    endpoint: String,
    state: FrozenState,
    task: JoinHandle<io::Result<()>>,
}

impl FrozenHost {
    pub async fn serve(transcripts: &TranscriptSet) -> Self {
        let responses = [
            &transcripts.negotiate,
            &transcripts.register,
            &transcripts.start,
            &transcripts.result,
        ]
        .into_iter()
        .map(|transcript: &Transcript| (transcript.method.clone(), transcript.response.clone()))
        .collect();
        let state = FrozenState {
            responses: Arc::new(responses),
            received: Arc::default(),
        };
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("loopback listener");
        let endpoint = format!("http://{}", listener.local_addr().expect("local address"));
        let router = Router::new()
            .fallback(Self::answer)
            .with_state(state.clone());
        let task = spawn(async move { axum::serve(listener, router).await });
        Self {
            endpoint,
            state,
            task,
        }
    }

    #[must_use]
    pub fn connection(&self) -> FlektorConnection {
        FlektorConnection::new(&self.endpoint, Scope::new("local", "default", "default"))
            .expect("valid frozen Host connection")
            .with_token("f".repeat(TOKEN_LENGTH))
    }

    #[must_use]
    pub fn received(&self) -> Vec<ReceivedRequest> {
        self.state.received.lock().expect("received lock").clone()
    }

    async fn answer(
        State(state): State<FrozenState>,
        uri: Uri,
        _headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let request = from_slice(&body).unwrap_or(Value::Null);
        state
            .received
            .lock()
            .expect("received lock")
            .push(ReceivedRequest {
                method: uri.path().to_owned(),
                body: request,
            });
        match state.responses.get(uri.path()) {
            Some(response) => (
                StatusCode::from_u16(response.status).expect("recorded status"),
                [(header::CONTENT_TYPE, "application/json")],
                to_vec(&response.body).expect("recorded body"),
            )
                .into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }
}

impl Drop for FrozenHost {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Engine dispatcher without operations, enough to serve the negotiation handshake.
pub struct StubDispatcher;

#[async_trait]
impl EngineDispatcher for StubDispatcher {
    async fn invoke(&self, operation: &str, _request: &[u8]) -> Result<Vec<u8>, String> {
        Err(format!("unsupported operation: {operation}"))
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

/// Engine whose contract digest differs from the one the current client presents.
pub struct DivergentHost {
    endpoint: String,
    tasks: [JoinHandle<()>; 2],
}

impl DivergentHost {
    pub const DIGEST: &'static str =
        "sha256:1111111111111111111111111111111111111111111111111111111111111111";

    pub async fn start() -> Self {
        let service = EngineGrpcService::new(Arc::new(StubDispatcher))
            .with_contract_digest(Self::DIGEST)
            .expect("valid divergent digest");
        let grpc_listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("engine listener");
        let grpc_endpoint = format!(
            "http://{}",
            grpc_listener.local_addr().expect("engine address")
        );
        let grpc = spawn(async move {
            let _ = Server::builder()
                .add_service(EngineServiceServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(grpc_listener))
                .await;
        });
        let http_listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("connect listener");
        let endpoint = format!(
            "http://{}",
            http_listener.local_addr().expect("connect address")
        );
        let router = connect_json::router(ConnectJsonOptions {
            grpc_endpoint,
            bearer_token: None,
            max_request_bytes: connect_json::MAX_REQUEST_BYTES,
            probes: None,
        });
        let http = spawn(async move {
            let _ = axum::serve(http_listener, router).await;
        });
        Self {
            endpoint,
            tasks: [grpc, http],
        }
    }

    #[must_use]
    pub fn connection(&self) -> FlektorConnection {
        FlektorConnection::new(&self.endpoint, Scope::new("local", "default", "default"))
            .expect("valid divergent Host connection")
            .with_token("d".repeat(TOKEN_LENGTH))
    }
}

impl Drop for DivergentHost {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

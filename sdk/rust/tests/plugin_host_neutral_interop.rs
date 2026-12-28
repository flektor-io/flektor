use std::net::SocketAddr;

use async_trait::async_trait;
use flektor_host::plugin_host::PluginTransport;
use flektor_host::plugin_host::flektor_plugin_v1;
use flektor_host::plugin_host::flektor_plugin_v1::plugin_service_server::PluginServiceServer;
use flektor_host::plugin_host::{
    DescribeRequest, ExecuteNodeRequest, HandshakeRequest, LoopbackPluginTransport, PROTOCOL_NAME,
    PluginSidecarHandler, PluginSidecarServer, SidecarConfig, completed_event,
};
use flektor_sdk::plugins::api::{ExecutionMode, OperatorOutput};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Status, transport::Server};

struct EchoHandler;

#[async_trait]
impl PluginSidecarHandler for EchoHandler {
    async fn execute(
        &self,
        request: flektor_plugin_v1::ExecuteRequest,
    ) -> Result<Vec<flektor_plugin_v1::ExecuteEvent>, Status> {
        let input: Value = serde_json::from_slice(&request.resolved_input)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        Ok(vec![completed_event(OperatorOutput {
            output: input,
            ..Default::default()
        })?])
    }
}

#[tokio::test]
async fn neutral_plugin_contract_round_trips_over_grpc() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address: SocketAddr = listener.local_addr().unwrap();
    let server = PluginSidecarServer::new(
        SidecarConfig {
            plugin_id: "test.echo".into(),
            package_version: "1.0.0".into(),
            protocol: PROTOCOL_NAME.into(),
            auth_token: "token".into(),
            host_endpoint: None,
            descriptors_json: br#"[]"#.to_vec(),
            capabilities: vec!["describe".into(), "execute".into()],
            execution_mode: ExecutionMode::Grpc,
        },
        EchoHandler,
    );
    let server_task = tokio::spawn(async move {
        Server::builder()
            .add_service(PluginServiceServer::new(server))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
    });
    let transport = LoopbackPluginTransport::connect(format!("http://{address}"), "token")
        .await
        .unwrap();

    // Act
    let handshake = transport
        .handshake(HandshakeRequest {
            protocol: PROTOCOL_NAME.into(),
            host_version: "1.0.0".into(),
            package_id: "test.echo".into(),
            package_version: "1.0.0".into(),
            nonce: "nonce".into(),
            required_features: vec![],
        })
        .await
        .unwrap();
    let description = transport
        .describe(DescribeRequest {
            package_id: "test.echo".into(),
            package_version: "1.0.0".into(),
        })
        .await
        .unwrap();
    let response = transport
        .execute(ExecuteNodeRequest {
            execution_id: "execution".into(),
            invocation_id: "invocation".into(),
            invocation_token: "invocation-token".into(),
            node_id: "node".into(),
            extension_id: "test.echo".into(),
            extension_version: "1.0.0".into(),
            attempt: 1,
            deadline_ms: 5_000,
            idempotency_key: "idempotency".into(),
            hermetic: false,
            egress_policy_json: Vec::new(),
            resolved_input: br#"{"value":42}"#.to_vec(),
            extension_state: Vec::new(),
            resume_signal: Default::default(),
            capabilities: Vec::new(),
            redacted_context: Vec::new(),
            secret_handles: Vec::new(),
            operator_kind: "TEST.OPERATOR:RUN".into(),
            schema_version: 1,
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
        })
        .await
        .unwrap();
    server_task.abort();

    // Assert
    assert_eq!(handshake.plugin_id, "test.echo");
    assert_eq!(description.package_id, "test.echo");
    assert!(description.descriptors_sha256.starts_with("sha256:"));
    let output: Value = serde_json::from_slice(&response.complete.unwrap()).unwrap();
    assert_eq!(output["value"], 42);
}

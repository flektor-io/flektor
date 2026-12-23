//! One echo operator with the same fixtures in the three extension models.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::BTreeSet;
use std::env;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use flektor_contracts::domain::node::{NodeDispatch, NodeDispatchMode};
use flektor_contracts::ports::{
    ActivationCompletion, ActivationOutcome, ActivationReceipt, GRAPH_NODE_CONTRACT_KIND,
    GraphNodeActivationPort, GraphNodeActivationRequest, GraphNodeError, GraphNodeResult,
    GraphNodeTask,
};
use flektor_host::plugin_host::{
    ExecuteNodeRequest, LoopbackPluginTransport, PROTOCOL_NAME, PluginTransport, SidecarLauncher,
};
use flektor_host::protocol_impl::flektor_engine_v1::engine_service_server::EngineServiceServer;
use flektor_host::protocol_impl::{
    CONTRACT_DIGEST, DirectWorkerAdmission, EngineDispatcher, EngineGrpcService,
    GraphNodeActivationBroker, WorkerActivationBroker, WorkerActivationCommands,
    WorkerActivationEvents, WorkerActivationStreamRequest,
};
use flektor_runtime::composition::internal::EngineCapabilities;
use flektor_sdk::plugins::api::{
    EffectClass, EffectDeclaration, Invocation, OperatorDescriptor, OperatorError, OperatorHandler,
    OperatorRegistration, StaticConnectorPackage,
};
use flektor_sdk::plugins::{TypedHandler, TypedOperator};
use flektor_sdk::worker::{
    Activation, ActivationWorker, ActivationWorkerEvent, WorkerActivationCommand, WorkerHello,
};
use flektor_sdk::{FlektorConnection, Scope};
use futures::StreamExt;
use futures::stream::pending;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

const SIDECAR_CHILD_ENV: &str = "FLEKTOR_EXTENSION_LEVELS_SIDECAR";
const SIDECAR_TOKEN: &str = "extension-levels-token";
const PACKAGE_ID: &str = "flektor-echo";

#[derive(Deserialize)]
struct Fixture {
    operation: String,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Case {
    name: String,
    input: Value,
    #[serde(default)]
    output: Option<Value>,
    #[serde(default)]
    error_code: Option<String>,
}

impl Case {
    fn expected(&self) -> Result<Value, String> {
        match (&self.output, &self.error_code) {
            (Some(output), None) => Ok(output.clone()),
            (None, Some(code)) => Err(code.clone()),
            _ => panic!("case {} needs one output or one error code", self.name),
        }
    }
}

fn fixture() -> Fixture {
    serde_json::from_str(include_str!("fixtures/extension-levels.json")).expect("echo fixtures")
}

#[derive(Deserialize)]
struct EchoInput {
    value: String,
}

#[derive(Serialize)]
struct EchoOutput {
    value: String,
}

struct EchoOperator;

impl TypedOperator for EchoOperator {
    type Input = EchoInput;
    type Output = EchoOutput;

    async fn call(
        &self,
        input: Self::Input,
        _invocation: &Invocation,
    ) -> Result<Self::Output, OperatorError> {
        if input.value.is_empty() {
            return Err(OperatorError::new("EXAMPLE.ECHO.EMPTY", "value is empty"));
        }
        Ok(EchoOutput { value: input.value })
    }
}

async fn run_handler(operation: &str, input: Value) -> Result<Value, OperatorError> {
    TypedHandler::new(EchoOperator)
        .invoke(Invocation {
            operation_kind: operation.into(),
            input,
            ..Invocation::default()
        })
        .await
        .map(|output| output.output)
}

fn echo_package(operation: &str) -> StaticConnectorPackage {
    let schema = json!({
        "type": "object",
        "properties": { "value": { "type": "string" } },
        "required": ["value"],
    });
    let schema = schema.as_object().expect("object schema");
    let descriptor = OperatorDescriptor {
        kind: operation.into(),
        schema_version: 1,
        label: "Echo".into(),
        description: "Returns the supplied value.".into(),
        category: "utility".into(),
        icon: "echo".into(),
        config_schema: schema.clone(),
        output_schema: schema.clone(),
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..OperatorDescriptor::default()
    };
    StaticConnectorPackage::from_registrations(
        PACKAGE_ID,
        "flektor.example",
        "0.1.0",
        vec![OperatorRegistration::new(
            descriptor,
            Arc::new(TypedHandler::new(EchoOperator)),
        )],
    )
}

#[tokio::test]
async fn local_handler_matches_the_shared_fixtures() {
    // Arrange
    let fixture = fixture();

    for case in &fixture.cases {
        // Act
        let result = run_handler(&fixture.operation, case.input.clone())
            .await
            .map_err(|error| error.code);

        // Assert
        assert_eq!(result, case.expected(), "{}", case.name);
    }
}

struct IdleDispatcher;

#[async_trait::async_trait]
impl EngineDispatcher for IdleDispatcher {
    async fn invoke(&self, _operation: &str, _request: &[u8]) -> Result<Vec<u8>, String> {
        Err("this Host only serves workers".into())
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
        tokio::spawn(async move { while commands.next().await.is_some() {} });
        Ok(Box::pin(pending()))
    }
}

fn worker_hello(operation: &str) -> WorkerHello {
    WorkerHello {
        worker_id: "echo-worker".into(),
        build_id: "echo-build".into(),
        deployment: Some("default".into()),
        worker_instance_id: "echo-worker-instance".into(),
        session_id: "echo-session".into(),
        contract_digest: CONTRACT_DIGEST.into(),
        capabilities: BTreeSet::from([
            "stream-activation-v1".into(),
            "durable-worker-activation-v1".into(),
        ]),
        available_slots: 1,
        queues: BTreeSet::from(["default".into()]),
        protocol_min: 1,
        protocol_max: 1,
        operator_manifests: vec![json!({
            "kind": operation,
            "name": operation,
            "version": "1.0.0",
            "packageId": PACKAGE_ID,
            "packageVersion": "0.1.0",
            "inputSchema": {},
            "outputSchema": {},
            "schemaVersion": "1.0.0",
        })],
        workflow_manifests: vec![json!({
            "id": "echo",
            "version": "1.0.0",
            "manifestDigest": format!("sha256:{}", "d".repeat(64)),
        })],
        ports: BTreeSet::new(),
        draining: false,
        reconnect_manifest: Vec::new(),
    }
}

fn activation_request(operation: &str, index: usize, input: Value) -> GraphNodeActivationRequest {
    let task = GraphNodeTask {
        kind: GRAPH_NODE_CONTRACT_KIND.into(),
        workflow_id: "echo".into(),
        workflow_version: "1.0.0".into(),
        workflow_digest: format!("sha256:{}", "d".repeat(64)),
        execution_id: format!("echo-{index}"),
        run_id: "run-0".into(),
        node_id: "echo".into(),
        node_digest: format!("sha256:{}", "e".repeat(64)),
        operation: operation.into(),
        input,
        attempt: 1,
        deadline_at: None,
        required_capabilities: BTreeSet::new(),
    };
    let dispatch = NodeDispatch {
        mode: NodeDispatchMode::Remote,
        capabilities: BTreeSet::new(),
    };
    GraphNodeActivationRequest::from_dispatch(task, Some(&dispatch), None)
        .expect("remote echo activation")
}

async fn next_activation(worker: &mut ActivationWorker) -> Activation {
    timeout(Duration::from_secs(10), async {
        loop {
            let event = worker.receive().await.expect("worker event");
            if let ActivationWorkerEvent::Activation(activation) = event.expect("open stream") {
                return activation;
            }
        }
    })
    .await
    .expect("activation reaches the worker")
}

async fn complete_activation(worker: &ActivationWorker, session_id: &str, activation: Activation) {
    let task: GraphNodeTask = serde_json::from_slice(&activation.task).expect("graph task");
    let (output, error) = match run_handler(&task.operation, task.input).await {
        Ok(output) => (Some(output), None),
        Err(error) => (
            None,
            Some(GraphNodeError {
                code: error.code,
                message: "echo failed".into(),
                retryable: false,
                details: None,
            }),
        ),
    };
    let result = GraphNodeResult {
        kind: GRAPH_NODE_CONTRACT_KIND.into(),
        workflow_id: task.workflow_id,
        execution_id: task.execution_id,
        run_id: task.run_id,
        node_id: task.node_id,
        node_digest: task.node_digest,
        operation: task.operation,
        activation_id: activation.activation_id.clone(),
        fence: activation.fence,
        attempt: task.attempt,
        output,
        error,
    };
    worker
        .send(WorkerActivationCommand::Receipt(ActivationReceipt {
            activation_id: activation.activation_id.clone(),
            session_id: session_id.into(),
            lease_token: activation.lease_token.clone(),
            fence: activation.fence,
            accepted: true,
            error: None,
        }))
        .await
        .expect("accept activation");
    worker
        .send(WorkerActivationCommand::Completion(ActivationCompletion {
            activation_id: activation.activation_id,
            session_id: session_id.into(),
            lease_token: activation.lease_token,
            fence: activation.fence,
            outcome: ActivationOutcome::Succeeded(
                serde_json::to_vec(&result).expect("serialize echo result"),
            ),
        }))
        .await
        .expect("complete activation");
}

#[tokio::test]
async fn worker_matches_the_shared_fixtures() {
    // Arrange
    let fixture = fixture();
    let broker = Arc::new(WorkerActivationBroker::volatile());
    let service = EngineGrpcService::new(Arc::new(IdleDispatcher))
        .with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")))
        .with_worker_broker(Arc::clone(&broker))
        .with_contract_digest(CONTRACT_DIGEST)
        .expect("contract digest");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(
        Server::builder()
            .add_service(EngineServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let hello = worker_hello(&fixture.operation);
    let session_id = hello.session_id.clone();
    let mut worker = ActivationWorker::connect(
        FlektorConnection::new(endpoint, Scope::new("example", "echo", "test"))
            .expect("connection"),
        hello,
        Duration::from_secs(5),
    )
    .await
    .expect("worker connects");

    for (index, case) in fixture.cases.iter().enumerate() {
        let graph = GraphNodeActivationBroker::new(Arc::clone(&broker));
        let request = activation_request(&fixture.operation, index, case.input.clone());

        // Act
        let call = tokio::spawn(async move { graph.activate(request).await });
        let activation = next_activation(&mut worker).await;
        complete_activation(&worker, &session_id, activation).await;
        let response = timeout(Duration::from_secs(10), call)
            .await
            .expect("Host receives the result")
            .expect("activation task")
            .expect("activation result");

        // Assert
        let result = match (response.result.output, response.result.error) {
            (Some(output), None) => Ok(output),
            (None, Some(error)) => Err(error.code),
            _ => panic!("case {} returned an ambiguous result", case.name),
        };
        assert_eq!(result, case.expected(), "{}", case.name);
    }
    worker.close();
    server.abort();
}

struct SidecarProcess(Child);

impl Drop for SidecarProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_sidecar(endpoint: &str) -> SidecarProcess {
    SidecarProcess(
        Command::new(env::current_exe().expect("test executable"))
            .args(["--exact", "sidecar_child_process", "--nocapture"])
            .env(SIDECAR_CHILD_ENV, "1")
            .env("FLEKTOR_PLUGIN_ID", PACKAGE_ID)
            .env("FLEKTOR_PLUGIN_VERSION", "0.1.0")
            .env("FLEKTOR_PLUGIN_PROTOCOL", PROTOCOL_NAME)
            .env("FLEKTOR_PLUGIN_AUTH_TOKEN", SIDECAR_TOKEN)
            .env("FLEKTOR_PLUGIN_ENDPOINT", endpoint)
            .env("FLEKTOR_PLUGIN_TRANSPORT", "tcp")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start the packaged operator"),
    )
}

async fn connect_sidecar(endpoint: &str) -> LoopbackPluginTransport {
    timeout(Duration::from_secs(20), async {
        loop {
            let uri = format!("http://{endpoint}");
            if let Ok(transport) = LoopbackPluginTransport::connect(uri, SIDECAR_TOKEN).await {
                return transport;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the packaged operator listens")
}

fn sidecar_request(operation: &str, index: usize, input: &Value) -> ExecuteNodeRequest {
    ExecuteNodeRequest {
        execution_id: format!("echo-{index}"),
        invocation_id: format!("echo-{index}-1"),
        invocation_token: "invocation-token".into(),
        node_id: "echo".into(),
        extension_id: PACKAGE_ID.into(),
        extension_version: "0.1.0".into(),
        attempt: 1,
        deadline_ms: 5_000,
        idempotency_key: format!("echo-{index}"),
        hermetic: false,
        egress_policy_json: Vec::new(),
        resolved_input: serde_json::to_vec(input).expect("serialize input"),
        extension_state: Vec::new(),
        resume_signal: Default::default(),
        capabilities: Vec::new(),
        redacted_context: Vec::new(),
        secret_handles: Vec::new(),
        operator_kind: operation.into(),
        schema_version: 1,
        traceparent: String::new(),
        tracestate: String::new(),
        baggage: String::new(),
    }
}

/// Serves the package when the packaged-operator test starts this executable again.
#[tokio::test]
async fn sidecar_child_process() {
    if env::var_os(SIDECAR_CHILD_ENV).is_none() {
        return;
    }
    SidecarLauncher::run_package_sidecar(echo_package(&fixture().operation))
        .await
        .expect("serve the packaged operator");
}

#[tokio::test]
async fn packaged_operator_matches_the_shared_fixtures() {
    // Arrange
    let fixture = fixture();
    let reservation = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let endpoint = reservation.local_addr().expect("address").to_string();
    drop(reservation);
    let _sidecar = spawn_sidecar(&endpoint);
    let transport = connect_sidecar(&endpoint).await;

    for (index, case) in fixture.cases.iter().enumerate() {
        // Act
        let response = transport
            .execute(sidecar_request(&fixture.operation, index, &case.input))
            .await
            .expect("sidecar response");

        // Assert
        let result = match (response.complete, response.fail) {
            (Some(output), None) => Ok(serde_json::from_slice(&output).expect("JSON output")),
            (None, Some(failure)) => {
                let error: OperatorError =
                    serde_json::from_slice(&failure).expect("structured failure");
                Err(error.code)
            }
            _ => panic!("case {} returned an ambiguous result", case.name),
        };
        assert_eq!(result, case.expected(), "{}", case.name);
    }
}

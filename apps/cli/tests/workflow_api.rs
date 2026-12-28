#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

//! Runs the shared scenarios of the public workflow API against a real server, over gRPC and over
//! HTTP/JSON. Both transports must give the same results and the same error envelopes.

#[path = "support/server.rs"]
mod server;

use std::collections::BTreeMap;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use flektor_contracts::tls;
use flektor_host::protocol_impl::flektor_workflow_api_v1 as api;
use flektor_host::protocol_impl::flektor_workflow_api_v1::workflow_service_client::WorkflowServiceClient;
use flektor_sdk::{Flektor, FlektorConnection, Scope};
use reqwest::{Client, StatusCode};
use serde_json::{Map, Value, json};
use server::{Server, fixture_token};
use tokio::time::{sleep, timeout};
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

const FIXTURE: &str =
    include_str!("../../../contracts/1.0.0/fixtures/workflow-api-conformance.json");
const ORGANIZATION: &str = "acme";
const BUSY_RETRIES: usize = 100;

/// An error that a transport reported.
#[derive(Debug)]
struct Failure {
    transport_code: u64,
    envelope: Value,
}

enum Transport {
    Grpc(WorkflowServiceClient<Channel>),
    Http(Client, String),
}

impl Transport {
    fn code_field(&self) -> &'static str {
        match self {
            Self::Grpc(_) => "grpc",
            Self::Http(..) => "http",
        }
    }

    async fn call(&self, method: &str, token: &str, request: &Value) -> Result<Value, Failure> {
        match self {
            Self::Grpc(client) => Self::grpc(client.clone(), method, token, request).await,
            Self::Http(client, endpoint) => {
                Self::http(client, endpoint, method, token, request).await
            }
        }
    }

    async fn http(
        client: &Client,
        endpoint: &str,
        method: &str,
        token: &str,
        request: &Value,
    ) -> Result<Value, Failure> {
        let response = client
            .post(format!(
                "{endpoint}/flektor.api.v1.WorkflowService/{method}"
            ))
            .bearer_auth(token)
            .json(request)
            .send()
            .await
            .expect("HTTP response");
        let status = response.status();
        if status == StatusCode::OK {
            return Ok(response.json().await.expect("JSON response"));
        }
        let envelope = response
            .headers()
            .get("flektor-error-bin")
            .expect("every HTTP error carries the envelope")
            .as_bytes()
            .to_vec();
        Err(Failure {
            transport_code: u64::from(status.as_u16()),
            envelope: serde_json::from_slice(&STANDARD.decode(envelope).expect("base64"))
                .expect("envelope"),
        })
    }

    async fn grpc(
        mut client: WorkflowServiceClient<Channel>,
        method: &str,
        token: &str,
        request: &Value,
    ) -> Result<Value, Failure> {
        let text = |name: &str| request[name].as_str().unwrap_or_default().to_owned();
        let number = |name: &str| request[name].as_u64().unwrap_or_default();
        let scope = request.get("scope").map(|scope| api::WorkflowScope {
            organization: scope["organization"].as_str().unwrap_or_default().into(),
            project: scope["project"].as_str().unwrap_or_default().into(),
            environment: scope["environment"].as_str().unwrap_or_default().into(),
        });
        let execution = request
            .get("execution")
            .map(|execution| api::WorkflowExecution {
                execution_id: execution["executionId"].as_str().unwrap_or_default().into(),
                run_id: execution["runId"].as_str().unwrap_or_default().into(),
            });
        match method {
            "Negotiate" => {
                let request = api::NegotiateRequest {
                    client_min_version: u32::try_from(number("clientMinVersion")).expect("version"),
                    client_max_version: u32::try_from(number("clientMaxVersion")).expect("version"),
                    required_capabilities: request["requiredCapabilities"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|value| value.as_str().map(str::to_owned))
                        .collect(),
                };
                let value = Self::accepted(client.negotiate(Self::signed(request, token)).await)?;
                Ok(json!({
                    "version": value.version,
                    "capabilities": value.capabilities,
                    "productVersion": value.product_version,
                    "contractDigest": value.contract_digest,
                    "errorContractVersion": value.error_contract_version,
                    "maxRequestBytes": value.max_request_bytes,
                    "maxResultWaitMs": value.max_result_wait_ms,
                    "resultRetentionMs": value.result_retention_ms,
                }))
            }
            "StartWorkflow" => {
                let request = api::StartWorkflowRequest {
                    scope,
                    workflow_id: text("workflowId"),
                    workflow_version: text("workflowVersion"),
                    input_json: text("inputJson"),
                    idempotency_key: text("idempotencyKey"),
                    execution_timeout_ms: None,
                };
                let value =
                    Self::accepted(client.start_workflow(Self::signed(request, token)).await)?;
                Ok(json!({
                    "execution": Self::execution(value.execution),
                    "created": value.created,
                }))
            }
            "GetWorkflowStatus" => {
                let request = api::GetWorkflowStatusRequest { scope, execution };
                let value = Self::accepted(
                    client
                        .get_workflow_status(Self::signed(request, token))
                        .await,
                )?;
                Ok(json!({
                    "execution": Self::execution(value.execution),
                    "workflowId": value.workflow_id,
                    "workflowVersion": value.workflow_version,
                    "status": value.status,
                    "terminal": value.terminal,
                    "startedAt": value.started_at,
                    "finishedAt": value.finished_at,
                }))
            }
            "TakeWorkflowResult" => {
                let request = api::TakeWorkflowResultRequest {
                    scope,
                    execution,
                    wait_ms: number("waitMs"),
                };
                let value = Self::accepted(
                    client
                        .take_workflow_result(Self::signed(request, token))
                        .await,
                )?;
                Ok(json!({
                    "pending": value.pending,
                    "status": value.status,
                    "outputJson": value.output_json,
                    "errorJson": value.error_json,
                }))
            }
            _ => panic!("unknown method {method}"),
        }
    }

    fn signed<T>(message: T, token: &str) -> Request<T> {
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {token}").parse().expect("token"),
        );
        request
    }

    fn accepted<T>(result: Result<Response<T>, Status>) -> Result<T, Failure> {
        result.map(Response::into_inner).map_err(|status| {
            let envelope = status
                .metadata()
                .get_bin("flektor-error-bin")
                .unwrap_or_else(|| panic!("every gRPC error carries the envelope: {status}"))
                .to_bytes()
                .expect("binary metadata");
            Failure {
                transport_code: u64::from(i32::from(status.code()).unsigned_abs()),
                envelope: serde_json::from_slice(&envelope).expect("envelope"),
            }
        })
    }

    fn execution(execution: Option<api::WorkflowExecution>) -> Value {
        execution.map_or(
            Value::Null,
            |execution| json!({"executionId": execution.execution_id, "runId": execution.run_id}),
        )
    }
}

struct Runner<'a> {
    fixture: &'a Value,
    transport: Transport,
    token: String,
    retention: Duration,
    saved: BTreeMap<String, Value>,
    /// Errors in the order in which the scenarios caused them.
    errors: Vec<(String, Value)>,
}

impl<'a> Runner<'a> {
    async fn new(fixture: &'a Value, transport: Transport, token: &str) -> Self {
        let limits = transport
            .call(
                "Negotiate",
                token,
                &json!({"clientMinVersion": 1, "clientMaxVersion": 1}),
            )
            .await
            .unwrap_or_else(|failure| panic!("negotiation failed: {}", failure.envelope));
        let retention = Self::number(&limits["resultRetentionMs"]).expect("retention");
        Self {
            fixture,
            transport,
            token: token.to_owned(),
            retention: Duration::from_millis(retention),
            saved: BTreeMap::new(),
            errors: Vec::new(),
        }
    }

    /// The JSON mapping can write a 64-bit integer as a string.
    fn number(value: &Value) -> Option<u64> {
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
    }

    async fn run(&mut self) -> usize {
        let mut scenarios = 0;
        for scenario in self.fixture["scenarios"].as_array().expect("scenarios") {
            let transports = scenario["transports"].as_array();
            if transports.is_some_and(|names| !names.contains(&json!(self.transport.code_field())))
            {
                continue;
            }
            for (index, step) in scenario["steps"]
                .as_array()
                .expect("steps")
                .iter()
                .enumerate()
            {
                let name = format!("{} step {index}", scenario["id"].as_str().expect("id"));
                self.step(&name, step, transports.is_none()).await;
            }
            scenarios += 1;
        }
        scenarios
    }

    fn request(&self, step: &Value) -> Value {
        let mut request = Map::new();
        let method = step["call"].as_str().expect("call");
        if method != "Negotiate" {
            let mut scope =
                json!({"organization": ORGANIZATION, "project": "orders", "environment": "test"});
            for (name, value) in step["scope"].as_object().into_iter().flatten() {
                scope[name] = value.clone();
            }
            request.insert("scope".into(), scope);
        }
        if let Some(workflow) = step["workflow"].as_str() {
            let id = &self.fixture["workflows"][workflow]["workflow"]["id"];
            request.insert("workflowId".into(), id.clone());
            request.insert("workflowVersion".into(), json!("1.0.0"));
        }
        if let Some(input) = step.get("input") {
            request.insert("inputJson".into(), json!(input.to_string()));
        }
        if let Some(key) = step["key"].as_str() {
            let key = format!("{}-{key}", self.transport.code_field());
            request.insert("idempotencyKey".into(), json!(key));
        }
        if let Some(saved) = step["execution"].as_str() {
            request.insert("execution".into(), self.saved[saved].clone());
        }
        for (name, value) in step["request"].as_object().into_iter().flatten() {
            request.insert(name.clone(), value.clone());
        }
        Value::Object(request)
    }

    async fn step(&mut self, name: &str, step: &Value, compared: bool) {
        let method = step["call"].as_str().expect("call");
        let token = step["token"].as_str().unwrap_or(&self.token).to_owned();
        let request = self.request(step);
        if step["waitPastRetention"] == json!(true) {
            self.wait_past_retention(&request, &token).await;
        }
        if let Some(limit) = step["cancelAfterMs"].as_u64() {
            let call = self.transport.call(method, &token, &request);
            let cancelled = timeout(Duration::from_millis(limit), call).await.is_err();
            assert!(cancelled, "{name}: the call ended before it was cancelled");
            return;
        }
        let mut result = self.transport.call(method, &token, &request).await;
        if step["dropResponse"] == json!(true) {
            return;
        }
        if step["retryBusy"] == json!(true) {
            for _ in 0..BUSY_RETRIES {
                match &result {
                    Err(failure) if failure.envelope["code"] == "EXECUTION_CONFLICT" => {}
                    _ => break,
                }
                sleep(Duration::from_millis(20)).await;
                result = self.transport.call(method, &token, &request).await;
            }
        }
        match (result, step.get("error")) {
            (Ok(response), None) => self.accept(name, step, &response),
            (Err(mut failure), Some(expected)) => {
                assert_eq!(
                    failure.envelope["code"], expected["code"],
                    "{name}: {}",
                    failure.envelope
                );
                assert_eq!(
                    json!(failure.transport_code),
                    expected[self.transport.code_field()],
                    "{name}: {}",
                    failure.envelope
                );
                if compared {
                    // The gateway rejects some requests before the Host, with another text. The
                    // execution differs because each transport uses its own keys.
                    let envelope = failure.envelope.as_object_mut().expect("envelope");
                    envelope.remove("message");
                    if let Some(details) = envelope.get_mut("details") {
                        details
                            .as_object_mut()
                            .expect("details")
                            .remove("executionId");
                    }
                    self.errors.push((name.to_owned(), failure.envelope));
                }
            }
            (Ok(response), Some(_)) => panic!("{name}: expected an error, received {response}"),
            (Err(failure), None) => panic!("{name}: {}", failure.envelope),
        }
    }

    fn accept(&mut self, name: &str, step: &Value, response: &Value) {
        for (field, expected) in step["expect"].as_object().into_iter().flatten() {
            let document = |field: &str| {
                serde_json::from_str::<Value>(response[field].as_str().expect("JSON text"))
                    .expect("document")
            };
            let matches = match field.as_str() {
                "output" => document("outputJson") == *expected,
                "errorCode" => document("errorJson")["code"] == *expected,
                _ if expected.is_u64() => Self::number(&response[field]) == expected.as_u64(),
                _ => response[field] == *expected,
            };
            assert!(matches, "{name}: {field} is not {expected}: {response}");
        }
        if let Some(saved) = step["same"].as_str() {
            assert_eq!(response["execution"], self.saved[saved], "{name}");
        }
        if let Some(saved) = step["save"].as_str() {
            self.saved
                .insert(saved.to_owned(), response["execution"].clone());
        }
    }

    async fn wait_past_retention(&self, request: &Value, token: &str) {
        let status = json!({"scope": request["scope"], "execution": request["execution"]});
        for _ in 0..BUSY_RETRIES {
            let response = self.transport.call("GetWorkflowStatus", token, &status);
            if response
                .await
                .is_ok_and(|value| value["terminal"] == json!(true))
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        sleep(self.retention + Duration::from_millis(500)).await;
    }
}

#[tokio::test]
async fn both_transports_follow_the_shared_scenarios() {
    // Arrange
    let fixture: Value = serde_json::from_str(FIXTURE).expect("fixture");
    let token = fixture_token();
    let server = Server::start(
        &["--workflow-api", "--organization", ORGANIZATION],
        Some(&token),
    );
    tls::initialize_tls_provider().expect("install the TLS provider");
    let connection = FlektorConnection::new(
        server.http.clone(),
        Scope::new(ORGANIZATION, "orders", "test"),
    )
    .expect("connection")
    .with_token(&token);
    let session = Flektor::connect(connection).await.expect("connect");
    for workflow in fixture["workflows"]
        .as_object()
        .expect("workflows")
        .values()
    {
        session.register(workflow.clone()).await.expect("register");
    }
    let grpc = WorkflowServiceClient::connect(server.grpc.clone())
        .await
        .expect("gRPC connection");
    let mut grpc = Runner::new(&fixture, Transport::Grpc(grpc), &token).await;
    let http = Transport::Http(Client::new(), server.http.clone());
    let mut http = Runner::new(&fixture, http, &token).await;

    // Act
    let grpc_scenarios = grpc.run().await;
    let http_scenarios = http.run().await;
    session.close().await.expect("close the client");

    // Assert
    assert_eq!(
        http_scenarios,
        fixture["scenarios"].as_array().expect("scenarios").len()
    );
    assert_eq!(grpc_scenarios + 1, http_scenarios);
    assert_eq!(grpc.errors, http.errors);
}

#[tokio::test]
async fn a_server_without_the_option_does_not_serve_the_api() {
    // Arrange
    let token = fixture_token();
    let server = Server::start(&[], Some(&token));
    tls::initialize_tls_provider().expect("install the TLS provider");
    let transport = Transport::Http(Client::new(), server.http.clone());

    // Act
    let failure = transport
        .call("Negotiate", &token, &json!({"clientMinVersion": 1}))
        .await
        .expect_err("the API is off");

    // Assert
    assert_eq!(failure.transport_code, 501);
    assert_eq!(failure.envelope["code"], "CAPABILITY_UNAVAILABLE");
}

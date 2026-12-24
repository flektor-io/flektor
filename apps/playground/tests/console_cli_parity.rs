#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, sync::Arc};
use tokio::task::yield_now as TaskYieldNow;

use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::State,
    http::{Request as HttpRequest, Response, StatusCode, header::CONTENT_TYPE},
    response::IntoResponse,
    routing::any,
};
use clap::Parser;
use flektor_app_cli::operations::{Cli, OperationError, execute_with_color};
use flektor_console::{ConsoleState, router};
use flektor_contracts::domain::state::{FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot};
use flektor_contracts::ports::{
    AdminRole, ExecutionStore, JobConsumer, JobQueue, ScopeGrant, StateStorePort,
};
use flektor_contracts::tls;
use flektor_host::host::{FlektorRuntime, HostBuilder};
use flektor_host::protocol_impl::{
    embedded_host::{EmbeddedControlHost, ScopedControlCredential},
    flektor_control_v1 as pb,
};
use flektor_host::storage_postgres_implementation::{
    PostgresJobQueue, PostgresMigrator, PostgresOptions, PostgresStateStore, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_sdk::{
    host::PersistenceBundle,
    host::native::{HostServer, StartedHostServer},
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{Duration, timeout},
};
use tonic::{Request, transport::Channel};

const SCOPE_ORGANIZATION: &str = "test-org";
const SCOPE_NAMESPACE: &str = "tenant";
const SCOPE_ENVIRONMENT: &str = "test";
const EXECUTION_ID: &str = "console-cli-parity-execution";
const RUN_ID: &str = "run-0";
const LOST_RESPONSE_COMMAND_ID: &str = "console-cli-parity-console-lost-response";

#[derive(Clone)]
struct ConnectJsonGateway {
    host_endpoint: String,
    client: reqwest::Client,
    dropped_command_id: &'static str,
    dropped: Arc<AtomicBool>,
}

struct DurableHostFixture {
    _database: PostgresDatabase,
    host: StartedHostServer,
    grpc_endpoint: String,
    console_endpoint: String,
    console_task: JoinHandle<()>,
    gateway_task: JoinHandle<()>,
    token: String,
    execution: pb::ExecutionRef,
    expected_revision: i64,
    paused_revision: i64,
}

struct PostgresDatabase {
    _container: ContainerAsync<Postgres>,
    connection: String,
}

struct PostgresSecrets(String);

impl SecretHandleResolver for PostgresSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "postgres/test-dsn" {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "TEST_SECRET_UNAVAILABLE",
                "the PostgreSQL test connection is unavailable",
            ))
        }
    }
}

impl PostgresDatabase {
    async fn start() -> Option<Self> {
        if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP PostgreSQL parity: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP PostgreSQL parity: Docker is unavailable");
            return None;
        }
        let container = FixturePort::start(Postgres::default(), 5432)
            .await
            .expect("start PostgreSQL test service");
        let host = container.get_host().await.expect("PostgreSQL host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped PostgreSQL port");
        Some(Self {
            _container: container,
            connection: format!(
                "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
            ),
        })
    }

    async fn connect(&self) -> Arc<PostgresStorage> {
        let resolver = PostgresSecrets(self.connection.clone());
        let options = PostgresOptions::new("postgres/test-dsn")
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .expect("configure PostgreSQL test TLS");
        let storage = PostgresStorage::connect(options, &resolver)
            .await
            .expect("connect PostgreSQL test service");
        PostgresMigrator::new(storage.pool().clone())
            .migrate()
            .await
            .expect("apply PostgreSQL migrations");
        Arc::new(storage)
    }
}

impl DurableHostFixture {
    async fn start() -> Option<Self> {
        let database = PostgresDatabase::start().await?;
        let storage = database.connect().await;
        let store: Arc<dyn ExecutionStore> = storage.clone();
        let state_store: Arc<dyn StateStorePort> =
            Arc::new(PostgresStateStore::new(storage.as_ref().clone()));
        let postgres_queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
        let queue: Arc<dyn JobQueue> = postgres_queue.clone();
        let consumer: Arc<dyn JobConsumer> = postgres_queue;
        let mut runtime = FlektorRuntime::from_host(
            HostBuilder::in_memory()
                .persistence(PersistenceBundle::new(store).with_state_store(state_store))
                .queue(queue, consumer)
                .build()
                .expect("compose durable Host"),
        )
        .expect("build durable runtime");
        let token = "r".repeat(64);
        runtime.serve().expect("start durable runtime");
        let control = EmbeddedControlHost::from_runtime(token.clone(), runtime)
            .expect("compose authenticated Control Host");
        let grants = AdminRole::ALL
            .into_iter()
            .map(|role| ScopeGrant {
                organization: SCOPE_ORGANIZATION.into(),
                project: None,
                environment: None,
                role,
            })
            .collect();
        control
            .configure_scope_credentials(vec![
                ScopedControlCredential::static_token(token.clone(), grants)
                    .expect("test scope credential"),
            ])
            .expect("configure test scope credential");
        let host = HostServer::from_embedded_control(control, token.clone())
            .expect("compose authenticated Host")
            .start()
            .await
            .expect("start durable Host");
        let grpc_endpoint = host.grpc_endpoint().to_owned();
        let connect_endpoint = host.connect_endpoint().to_owned();
        let gateway_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test Connect-JSON gateway");
        let gateway_endpoint = format!(
            "http://{}",
            gateway_listener
                .local_addr()
                .expect("test gateway listener address")
        );
        tls::initialize_tls_provider().expect("install the TLS provider");
        let gateway_state = ConnectJsonGateway {
            host_endpoint: connect_endpoint,
            client: reqwest::Client::new(),
            dropped_command_id: LOST_RESPONSE_COMMAND_ID,
            dropped: Arc::new(AtomicBool::new(false)),
        };
        let gateway_task = tokio::spawn(async move {
            axum::serve(
                gateway_listener,
                Router::new()
                    .fallback(any(forward_connect_json))
                    .with_state(gateway_state),
            )
            .await
            .expect("serve test Connect-JSON gateway");
        });
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind Console listener");
        let console_endpoint = format!(
            "http://{}",
            listener.local_addr().expect("Console listener address")
        );
        let state = ConsoleState::new(gateway_endpoint.parse().expect("test gateway URL"))
            .expect("configure Console proxy");
        let console_task = tokio::spawn(async move {
            axum::serve(listener, router(state))
                .await
                .expect("serve Console router");
        });
        let mut grpc = pb::control_service_client::ControlServiceClient::<Channel>::connect(
            grpc_endpoint.clone(),
        )
        .await
        .expect("connect to durable Host control API");
        let mut registration = Request::new(pb::RegisterGraphWorkflowRequest {
            scope: Some(scope()),
            request_id: "console-cli-parity-register".into(),
            idempotency_key: "console-cli-parity-register".into(),
            workflow_id: "console-cli-parity-workflow".into(),
            workflow_version: "1.0.0".into(),
            digest: String::new(),
            document_json: serde_json::to_vec(&json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "console-cli-parity-workflow", "entry": ["wait"]},
                "nodes": [{
                    "id": "wait",
                    "operation": "delay",
                    "input": {"durationMs": 3600000}
                }]
            }))
            .expect("serialize waiting workflow"),
            source_ref_json: Vec::new(),
            event_catalog_digest: String::new(),
            migration_map_json: Vec::new(),
        });
        with_bearer(&mut registration, &token);
        grpc.register_graph_workflow(registration)
            .await
            .expect("register durable waiting workflow");

        let mut start = Request::new(pb::StartExecutionRequest {
            collect_result: false,
            include_node_outputs: false,
            scope: Some(scope()),
            request_id: "console-cli-parity-start".into(),
            workflow_json: Vec::new(),
            input_json: b"{}".to_vec(),
            profile: None,
            registered_workflow_id: "console-cli-parity-workflow".into(),
            registered_workflow_version: "1.0.0".into(),
            registered_workflow_version_tag: String::new(),
            idempotency_key: "console-cli-parity-start".into(),
            execution_id: EXECUTION_ID.into(),
            run_id: RUN_ID.into(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            feature_decision_snapshot_json: serde_json::to_vec(&FeatureDecisionSnapshot::empty())
                .expect("serialize feature decision snapshot"),
            timeout_ms: None,
        });
        with_bearer(&mut start, &token);
        let started = grpc
            .start_execution(start)
            .await
            .expect("start durable waiting execution")
            .into_inner();
        let execution = started.execution.expect("execution reference");
        let expected_revision = timeout(Duration::from_secs(5), async {
            loop {
                let mut detail = Request::new(pb::GetExecutionRequest {
                    scope: Some(scope()),
                    execution: Some(execution.clone()),
                });
                with_bearer(&mut detail, &token);
                let detail = grpc
                    .get_execution(detail)
                    .await
                    .expect("read execution revision")
                    .into_inner();
                let summary = detail.summary.expect("execution summary");
                let view: Value = serde_json::from_slice(&detail.redacted_view_json)
                    .expect("decode durable execution view");
                if summary.status == "running"
                    && view.pointer("/state/statuses/wait").and_then(Value::as_str)
                        == Some("waiting")
                {
                    break summary.revision;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("execution revision stabilizes before control");
        let mut seed_control = Request::new(pb::SubmitControlRequest {
            scope: Some(scope()),
            execution: Some(execution.clone()),
            command_id: "console-cli-parity-console-cli-pause".into(),
            expected_revision,
            reason: "shared durable scenario".into(),
            action: Some(pb::ControlAction {
                action: Some(pb::control_action::Action::Pause(pb::Pause {})),
            }),
        });
        with_bearer(&mut seed_control, &token);
        let seed_receipt = grpc
            .submit_control(seed_control)
            .await
            .expect("seed a durable paused execution for shared clients")
            .into_inner();

        Some(Self {
            _database: database,
            host,
            grpc_endpoint,
            console_endpoint,
            console_task,
            gateway_task,
            token,
            execution,
            expected_revision,
            paused_revision: seed_receipt.applied_revision,
        })
    }

    async fn console_request(
        &self,
        method: &str,
        token: Option<&str>,
        body: Value,
    ) -> reqwest::Response {
        tls::initialize_tls_provider().expect("install the TLS provider");
        let mut request = reqwest::Client::new()
            .post(format!(
                "{}/flektor.control.v1.ControlService/{method}",
                self.console_endpoint
            ))
            .header("content-type", "application/json")
            .header("connect-protocol-version", "1")
            .json(&body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        request.send().await.expect("send request through Console")
    }

    async fn cli_control(
        &self,
        action: &str,
        revision: i64,
        command_id: &str,
        token: &str,
    ) -> Result<String, OperationError> {
        let cli = Cli::try_parse_from([
            "flektorctl",
            "--endpoint",
            &self.grpc_endpoint,
            "--token",
            token,
            "--organization",
            SCOPE_ORGANIZATION,
            "--project",
            SCOPE_NAMESPACE,
            "--environment",
            SCOPE_ENVIRONMENT,
            "--run-id",
            &self.execution.run_id,
            "--output",
            "json",
            "execution",
            action,
            &self.execution.execution_id,
            "--expected-revision",
            &revision.to_string(),
            "--command-id",
            command_id,
            "--reason",
            "shared durable scenario",
        ])
        .expect("parse CLI control");
        execute_with_color(cli, false).await
    }

    async fn cli_receipt(&self, command_id: &str, token: &str) -> Result<String, OperationError> {
        let cli = Cli::try_parse_from([
            "flektorctl",
            "--endpoint",
            &self.grpc_endpoint,
            "--token",
            token,
            "--organization",
            SCOPE_ORGANIZATION,
            "--project",
            SCOPE_NAMESPACE,
            "--environment",
            SCOPE_ENVIRONMENT,
            "--run-id",
            &self.execution.run_id,
            "--output",
            "json",
            "execution",
            "receipt",
            &self.execution.execution_id,
            command_id,
        ])
        .expect("parse CLI receipt lookup");
        execute_with_color(cli, false).await
    }

    async fn stop(self) {
        self.console_task.abort();
        let _ = self.console_task.await;
        self.gateway_task.abort();
        let _ = self.gateway_task.await;
        self.host.stop().await.expect("stop durable Host");
    }
}

async fn forward_connect_json(
    State(gateway): State<ConnectJsonGateway>,
    request: HttpRequest<Body>,
) -> Response<Body> {
    let path_and_query = request
        .uri()
        .path_and_query()
        .map(|value| value.as_str())
        .unwrap_or("/")
        .to_owned();
    let is_control = request.uri().path().ends_with("/SubmitControl");
    let (parts, body) = request.into_parts();
    let body = match to_bytes(body, 1024 * 1024).await {
        Ok(body) => body,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let body_json: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let url = format!("{}{path_and_query}", gateway.host_endpoint);
    let mut upstream = gateway.client.request(parts.method, url).body(body.clone());
    for name in ["authorization", "content-type", "connect-protocol-version"] {
        if let Some(value) = parts.headers.get(name) {
            upstream = upstream.header(name, value);
        }
    }
    let response = match upstream.send().await {
        Ok(response) => response,
        Err(_) => return StatusCode::BAD_GATEWAY.into_response(),
    };
    let status = response.status();
    let content_type = response.headers().get(CONTENT_TYPE).cloned();
    let response_body = match response.bytes().await {
        Ok(body) => body,
        Err(_) => return StatusCode::BAD_GATEWAY.into_response(),
    };
    let should_drop = is_control
        && body_json.get("commandId").and_then(Value::as_str) == Some(gateway.dropped_command_id)
        && status.is_success()
        && !gateway.dropped.swap(true, Ordering::SeqCst);
    if should_drop {
        return (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({
                "code": "unavailable",
                "message": "simulated Host response timeout after commit"
            })),
        )
            .into_response();
    }
    let mut builder = Response::builder().status(status);
    if let Some(content_type) = content_type {
        builder = builder.header(CONTENT_TYPE, content_type);
    }
    builder
        .body(Body::from(response_body))
        .expect("build forwarded Connect-JSON response")
}

fn scope() -> pb::Scope {
    pb::Scope {
        organization: SCOPE_ORGANIZATION.into(),
        project: SCOPE_NAMESPACE.into(),
        environment: SCOPE_ENVIRONMENT.into(),
    }
}

fn with_bearer<T>(request: &mut Request<T>, token: &str) {
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
            .parse()
            .expect("valid bearer metadata"),
    );
}

fn console_control_body(
    execution: &pb::ExecutionRef,
    expected_revision: i64,
    command_id: &str,
    action: &str,
) -> Value {
    json!({
        "scope": {
            "organization": SCOPE_ORGANIZATION,
            "project": SCOPE_NAMESPACE,
            "environment": SCOPE_ENVIRONMENT
        },
        "execution": {
            "executionId": execution.execution_id,
            "runId": execution.run_id
        },
        "commandId": command_id,
        "expectedRevision": expected_revision,
        "reason": "shared durable scenario",
        "action": {(action): {}}
    })
}

fn cli_data(output: &str) -> Value {
    let envelope: Value = serde_json::from_str(output).expect("parse CLI JSON output");
    envelope.get("data").cloned().unwrap_or(envelope)
}

fn scalar_text(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

#[tokio::test]
async fn console_and_cli_share_durable_receipts_conflicts_and_authorization() {
    // Arrange
    let Some(fixture) = DurableHostFixture::start().await else {
        return;
    };
    let command_id = "console-cli-parity-console-cli-pause";
    let submit = fixture
        .console_request(
            "SubmitControl",
            Some(&fixture.token),
            console_control_body(
                &fixture.execution,
                fixture.expected_revision,
                command_id,
                "pause",
            ),
        )
        .await;

    // Act
    let console_submit_status = submit.status();
    let console_submit: Value = submit.json().await.expect("decode Console receipt");
    assert!(
        console_submit_status.is_success(),
        "Console control request returned {console_submit_status}: {console_submit}"
    );
    let cli_duplicate = cli_data(
        &fixture
            .cli_control(
                "pause",
                fixture.expected_revision,
                command_id,
                &fixture.token,
            )
            .await
            .expect("CLI retries the same durable command"),
    );
    let console_receipt_response = fixture
        .console_request(
            "GetControlReceipt",
            Some(&fixture.token),
            json!({
                "scope": {
                    "organization": SCOPE_ORGANIZATION,
                    "project": SCOPE_NAMESPACE,
                    "environment": SCOPE_ENVIRONMENT
                },
                "execution": {
                    "executionId": fixture.execution.execution_id,
                    "runId": fixture.execution.run_id
                },
                "commandId": command_id
            }),
        )
        .await;
    let console_receipt_status = console_receipt_response.status();
    let console_receipt: Value = console_receipt_response
        .json()
        .await
        .expect("decode Console receipt lookup");
    let cli_receipt = cli_data(
        &fixture
            .cli_receipt(command_id, &fixture.token)
            .await
            .expect("CLI recovers durable receipt"),
    );
    let stale_command_id = "console-cli-parity-console-cli-stale";
    let console_stale = fixture
        .console_request(
            "SubmitControl",
            Some(&fixture.token),
            console_control_body(
                &fixture.execution,
                fixture.expected_revision,
                stale_command_id,
                "resume",
            ),
        )
        .await;
    let console_stale_status = console_stale.status();
    let console_stale_error: Value = console_stale
        .json()
        .await
        .expect("decode Console stale-revision error");
    let cli_stale_error = fixture
        .cli_control(
            "resume",
            fixture.expected_revision,
            stale_command_id,
            &fixture.token,
        )
        .await
        .expect_err("CLI rejects stale revision");
    let invalid_token = "x".repeat(64);
    let console_unauthorized = fixture
        .console_request(
            "GetControlReceipt",
            Some(&invalid_token),
            json!({
                "scope": {
                    "organization": SCOPE_ORGANIZATION,
                    "project": SCOPE_NAMESPACE,
                    "environment": SCOPE_ENVIRONMENT
                },
                "execution": {
                    "executionId": fixture.execution.execution_id,
                    "runId": fixture.execution.run_id
                },
                "commandId": command_id
            }),
        )
        .await;
    let console_unauthorized_status = console_unauthorized.status();
    let cli_unauthorized_error = fixture
        .cli_receipt(command_id, &invalid_token)
        .await
        .expect_err("CLI rejects an invalid Host credential");
    let lost_response = fixture
        .console_request(
            "SubmitControl",
            Some(&fixture.token),
            console_control_body(
                &fixture.execution,
                fixture.paused_revision,
                LOST_RESPONSE_COMMAND_ID,
                "resume",
            ),
        )
        .await;
    let lost_response_status = lost_response.status();
    let lost_response_error: Value = lost_response
        .json()
        .await
        .expect("decode simulated lost-response result");
    let console_recovered = fixture
        .console_request(
            "GetControlReceipt",
            Some(&fixture.token),
            json!({
                "scope": {
                    "organization": SCOPE_ORGANIZATION,
                    "project": SCOPE_NAMESPACE,
                    "environment": SCOPE_ENVIRONMENT
                },
                "execution": {
                    "executionId": fixture.execution.execution_id,
                    "runId": fixture.execution.run_id
                },
                "commandId": LOST_RESPONSE_COMMAND_ID
            }),
        )
        .await;
    let console_recovered_status = console_recovered.status();
    let console_recovered: Value = console_recovered
        .json()
        .await
        .expect("recover Console receipt after lost response");
    let cli_recovered_output = fixture
        .cli_receipt(LOST_RESPONSE_COMMAND_ID, &fixture.token)
        .await
        .unwrap_or_else(|error| {
            panic!(
                "recover CLI receipt after lost response: {error}; Console returned status {console_recovered_status} with body {console_recovered}; execution ref {:?}",
                fixture.execution
            )
        });
    let cli_recovered = cli_data(&cli_recovered_output);

    // Assert
    assert!(console_submit_status.is_success());
    assert_eq!(console_submit["commandId"], command_id);
    assert_eq!(cli_duplicate["commandId"], command_id);
    assert_eq!(
        cli_duplicate["receipt"]["status"],
        pb::CommandStatus::Duplicate as i32,
        "CLI reports the duplicate command while preserving its receipt"
    );
    assert_eq!(
        scalar_text(&console_submit["appliedRevision"]),
        scalar_text(&cli_duplicate["receipt"]["appliedRevision"]),
        "Console and CLI report the same revision for the duplicate command"
    );
    assert!(console_receipt_status.is_success());
    assert_eq!(console_receipt["commandId"], cli_receipt["commandId"]);
    assert_eq!(
        scalar_text(&console_receipt["appliedRevision"]),
        scalar_text(&cli_receipt["appliedRevision"]),
        "both clients recover the same durable applied revision"
    );
    assert!(console_stale_status.is_client_error());
    assert_eq!(console_stale_error["code"], "aborted");
    assert_eq!(cli_stale_error.exit_code().as_u8(), 4);
    assert_eq!(
        console_unauthorized_status,
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(cli_unauthorized_error.exit_code().as_u8(), 2);
    assert_eq!(lost_response_status, reqwest::StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(lost_response_error["code"], "unavailable");
    assert!(console_recovered_status.is_success());
    assert_eq!(console_recovered["commandId"], LOST_RESPONSE_COMMAND_ID);
    assert_eq!(cli_recovered["commandId"], LOST_RESPONSE_COMMAND_ID);
    assert_eq!(
        scalar_text(&console_recovered["appliedRevision"]),
        scalar_text(&cli_recovered["appliedRevision"]),
        "Console and CLI recover the same receipt after the Host committed but its response was lost"
    );
    fixture.stop().await;
}

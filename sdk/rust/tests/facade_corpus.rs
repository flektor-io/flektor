#![cfg(all(feature = "protocol", feature = "code"))]

use std::collections::VecDeque;
use std::fs::create_dir_all as FsCreateDirAll;
use std::fs::read as FsRead;
use std::fs::write as FsWrite;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::extract::{OriginalUri, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use flektor_contracts::domain::error;
use flektor_contracts::domain::error::ErrorPhase;
use flektor_host::protocol_impl::{
    CLIENT_CAPABILITIES, CONTRACT_DIGEST, CONTRACT_VERSION, FEATURE_DECISION_CATALOG,
    FEATURE_DECISION_CATALOG_DIGEST,
};
use flektor_sdk::client::{ScheduleBackfill, ScheduleDefinition, ScheduleTarget};
use flektor_sdk::code::host::{CodeEntrypointFuture, CodeWorkflowDefinition};
use flektor_sdk::code::runtime::CodeContext;
use flektor_sdk::code::runtime::CodeError;
use flektor_sdk::{
    ExecutionVisibilityFilter, ExecutionVisibilityOrder, ExecutionVisibilityOrderDirection,
    ExecutionVisibilityOrderKey, ExecutionVisibilityQuery, FeatureDecisionSnapshot, Flektor,
    FlektorConnection, FlektorError, MessageOptions, MigrationApplyOptions, QueryConsistency,
    QueryOptions, ScheduleOccurrenceOutcome, ScheduleOccurrenceSkipCode, ScheduleStatus, Scope,
    SdkExecutionRef as ExecutionRef, StartOptions, WorkflowRef, WorkflowTarget,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;

const CORPUS: &str = include_str!("../../../sdk/metadata/conformance/facade-conformance.json");
const ARTIFACT: &str = "target/conformance/facade-rust-cases.json";

fn migration_apply_options(command_id: Option<String>) -> MigrationApplyOptions {
    let mut options = MigrationApplyOptions::default();
    options.command_id = command_id;
    options
}

fn message_options(idempotency_key: Option<String>) -> MessageOptions {
    let mut options = MessageOptions::default();
    options.idempotency_key = idempotency_key;
    options
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FacadeCorpus {
    cases: Vec<FacadeCase>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FacadeCase {
    id: String,
    operation: String,
    input: Value,
    expected_calls: Vec<ExpectedCall>,
    injected_responses: Vec<InjectedResponse>,
    expected: Value,
    consumers: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
struct ExpectedCall {
    method: String,
    request: Value,
}

#[derive(Clone, Debug, Deserialize)]
struct InjectedResponse {
    #[serde(rename = "for")]
    method: String,
    #[serde(default)]
    response: Value,
    status: Option<u16>,
    error: Option<Value>,
}

#[derive(Clone, Debug)]
struct RecordedCall {
    method: String,
    request: Value,
}

struct FakeEngine {
    operation: String,
    calls: Mutex<Vec<RecordedCall>>,
    responses: Mutex<VecDeque<InjectedResponse>>,
}

impl FakeEngine {
    fn new(case: &FacadeCase) -> Self {
        Self {
            operation: case.operation.clone(),
            responses: Mutex::new(case.injected_responses.iter().cloned().collect()),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn respond(&self, method: &str, request: &Value) -> (StatusCode, Value) {
        if method.ends_with("/Negotiate") && request["handshake"] == true {
            return (
                StatusCode::OK,
                json!({
                    "version": 1,
                    "protocol": "flektor.engine.v1",
                    "contractDigest": CONTRACT_DIGEST,
                    "productVersion": CONTRACT_VERSION,
                    "errorContractVersion": "1.0.0",
                    "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                    "featureDecisions": FEATURE_DECISION_CATALOG,
                    "capabilities": CLIENT_CAPABILITIES,
                }),
            );
        }

        let is_result_delivery = method.ends_with("/TakeExecutionResult");
        let consumes_result = matches!(
            self.operation.as_str(),
            "consumeResultSuccess" | "consumeResultFailure"
        );
        if !is_result_delivery || consumes_result {
            self.calls
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(RecordedCall {
                    method: method.to_owned(),
                    request: request.clone(),
                });
        }
        let mut responses = self
            .responses
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(index) = responses.iter().position(|response| {
            response.method.trim_start_matches('/') == method.trim_start_matches('/')
        }) else {
            return (StatusCode::OK, json!({}));
        };
        responses
            .remove(index)
            .map(|response| {
                let status = response
                    .status
                    .and_then(|value| StatusCode::from_u16(value).ok())
                    .unwrap_or_else(|| {
                        if response.error.is_some() {
                            StatusCode::INTERNAL_SERVER_ERROR
                        } else {
                            StatusCode::OK
                        }
                    });
                (status, response.error.unwrap_or(response.response))
            })
            .unwrap_or_else(|| (StatusCode::OK, json!({})))
    }
}

struct FacadeCorpusRunner {
    root: PathBuf,
}

impl FacadeCorpusRunner {
    fn new(root: PathBuf) -> Self {
        Self { root }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    fn message_error(error: FlektorError) -> Result<Value, String> {
        let envelope =
            serde_json::to_value(error.to_envelope()).map_err(|error| error.to_string())?;
        Ok(json!({
            "scope": envelope["scope"],
            "code": envelope["code"],
            "category": envelope["category"],
            "retryable": envelope["retryable"],
        }))
    }

    async fn run_case(&self, case: FacadeCase) -> Result<(Value, Vec<RecordedCall>), String> {
        let engine = Arc::new(FakeEngine::new(&case.clone()));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|error| error.to_string())?;
        let endpoint = format!(
            "http://{}",
            listener.local_addr().map_err(|error| error.to_string())?
        );
        let server = Router::new()
            .route("/{*path}", post(Self::handle_request))
            .with_state(engine.clone());
        let server_task = tokio::spawn(async move { axum::serve(listener, server).await });
        let result = self.run_session(&case, &endpoint).await;
        server_task.abort();
        let calls = engine
            .calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        result.map(|projection| (projection, calls))
    }

    async fn handle_request(
        State(engine): State<Arc<FakeEngine>>,
        OriginalUri(uri): OriginalUri,
        Json(request): Json<Value>,
    ) -> Response {
        let (status, body) = engine.respond(uri.path(), &request);
        (status, Json(body)).into_response()
    }

    async fn run_session(&self, case: &FacadeCase, endpoint: &str) -> Result<Value, String> {
        let connection =
            FlektorConnection::new(endpoint, Scope::new("test-org", "default", "default"))
                .map_err(|error| error.to_string())?
                .with_timeout(Duration::from_secs(5))
                .map_err(|error| error.to_string())?;
        let session = Flektor::connect(connection)
            .await
            .map_err(|error| error.to_string())?;
        let result = self.execute(case, &session).await;
        let close_result = session.close().await.map_err(|error| error.to_string());
        match (result, close_result) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) | (Ok(_), Err(error)) => Err(error),
        }
    }

    async fn execute(&self, case: &FacadeCase, session: &Flektor) -> Result<Value, String> {
        let input = &case.input;
        match case.operation.as_str() {
            "registerGraph" => {
                let registration = session
                    .workflows()
                    .register(input["workflow"].clone())
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "workflowId": registration.workflow_id,
                    "workflowVersion": registration.workflow_version,
                }))
            }
            "registerCode" => {
                let definition = CodeWorkflowDefinition::builder("facade-code", "1.0.0")
                    .entrypoint("run", Self::echo_code)
                    .map_err(|error| error.to_string())?;
                let registration = session
                    .workflows()
                    .register(definition)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "workflowId": registration.workflow_id,
                    "workflowVersion": registration.workflow_version,
                }))
            }
            "startScoped" | "startWithFeatureDecisions" => self.start(case, session).await,
            "consumeResultSuccess" | "consumeResultFailure" => {
                let mut options = self.start_options(input)?;
                options.scope = None;
                let result = session
                    .run_with_options(
                        WorkflowTarget::from(input["workflowId"].as_str().unwrap_or_default()),
                        Value::Null,
                        options,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let mut projection = json!({"status": result.status, "output": result.output});
                if let Some(error) = result.error {
                    projection["error"] = json!({"code": error.code_str(), "scope": error.scope});
                }
                Ok(projection)
            }
            "controlWithReceipt" => {
                let input_ref: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                let receipt = session
                    .executions()
                    .control_receipt(input_ref, input["commandId"].as_str().unwrap_or_default())
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "commandId": receipt.command_id,
                    "status": receipt.status,
                    "appliedRevision": receipt.applied_revision.to_string(),
                }))
            }
            "batch" => {
                let batch = session.executions().batch();
                let preview_request = serde_json::from_value(json!({
                    "selector": input["selector"],
                    "action": input["action"],
                    "cursor": null,
                    "commandId": input["previewCommandId"],
                    "pageSize": input["previewPageSize"],
                }))
                .map_err(|error| error.to_string())?;
                let preview = batch
                    .preview(preview_request)
                    .await
                    .map_err(|error| error.to_string())?;
                let apply_request = serde_json::from_value(json!({
                    "previewId": input["previewId"],
                    "previewDigest": input["previewDigest"],
                    "commandId": input["applyCommandId"],
                }))
                .map_err(|error| error.to_string())?;
                let applied = batch
                    .apply(apply_request)
                    .await
                    .map_err(|error| error.to_string())?;
                let batch_id = applied.batch.batch_id.clone();
                let pause_request = serde_json::from_value(json!({
                    "batchId": batch_id,
                    "expectedRevision": input["pauseExpectedRevision"],
                    "commandId": input["pauseCommandId"],
                }))
                .map_err(|error| error.to_string())?;
                let paused = batch
                    .pause(pause_request)
                    .await
                    .map_err(|error| error.to_string())?;
                let get_request = serde_json::from_value(json!({
                    "batchId": null,
                    "commandId": input["getCommandId"],
                    "cursor": input["getCursor"],
                    "pageSize": input["getPageSize"],
                }))
                .map_err(|error| error.to_string())?;
                let page = batch
                    .get(get_request)
                    .await
                    .map_err(|error| error.to_string())?;
                let resume_request = serde_json::from_value(json!({
                    "batchId": batch_id,
                    "expectedRevision": input["resumeExpectedRevision"],
                    "commandId": input["resumeCommandId"],
                }))
                .map_err(|error| error.to_string())?;
                let resumed = batch
                    .resume(resume_request)
                    .await
                    .map_err(|error| error.to_string())?;
                let cancel_request = serde_json::from_value(json!({
                    "batchId": batch_id,
                    "expectedRevision": input["cancelExpectedRevision"],
                    "commandId": input["cancelCommandId"],
                }))
                .map_err(|error| error.to_string())?;
                let cancelled = batch
                    .cancel(cancel_request)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "preview": {
                        "previewId": preview.preview_id,
                        "previewDigest": preview.preview_digest,
                        "total": preview.total,
                        "eligible": preview.eligible,
                        "ineligible": preview.ineligible,
                        "items": preview.items.iter().map(|item| json!({
                            "execution": item.execution,
                            "observedRevision": item.observed_revision,
                            "eligible": item.eligible,
                            "reason": item.reason,
                            "action": item.action,
                        })).collect::<Vec<_>>(),
                    },
                    "applied": {
                        "commandId": applied.command_id,
                        "duplicate": applied.duplicate,
                        "batch": {
                            "batchId": applied.batch.batch_id,
                            "state": applied.batch.state,
                            "revision": applied.batch.revision,
                        },
                    },
                    "get": {
                        "batch": {
                            "batchId": page.batch.batch_id,
                            "state": page.batch.state,
                            "revision": page.batch.revision,
                        },
                        "items": page.items.iter().map(|item| json!({
                            "outcome": item.outcome,
                            "errorCode": item.error_code,
                        })).collect::<Vec<_>>(),
                        "nextCursor": page.next_cursor,
                        "commandReceipt": page.command_receipt.as_ref().map(|receipt| json!({
                            "commandId": receipt.command_id,
                            "duplicate": receipt.duplicate,
                            "batch": {
                                "batchId": receipt.batch.batch_id,
                                "state": receipt.batch.state,
                                "revision": receipt.batch.revision,
                            },
                        })),
                    },
                    "paused": {
                        "commandId": paused.command_id,
                        "duplicate": paused.duplicate,
                        "batch": {
                            "batchId": paused.batch.batch_id,
                            "state": paused.batch.state,
                            "revision": paused.batch.revision,
                        },
                    },
                    "resumed": {
                        "commandId": resumed.command_id,
                        "duplicate": resumed.duplicate,
                        "batch": {
                            "batchId": resumed.batch.batch_id,
                            "state": resumed.batch.state,
                            "revision": resumed.batch.revision,
                        },
                    },
                    "cancelled": {
                        "commandId": cancelled.command_id,
                        "duplicate": cancelled.duplicate,
                        "batch": {
                            "batchId": cancelled.batch.batch_id,
                            "state": cancelled.batch.state,
                            "revision": cancelled.batch.revision,
                        },
                    },
                }))
            }
            "batchExpiredPreview" => {
                match session
                    .executions()
                    .batch()
                    .apply(
                        serde_json::from_value(json!({
                            "previewId": input["previewId"],
                            "previewDigest": input["previewDigest"],
                            "commandId": input["commandId"],
                        }))
                        .map_err(|error| error.to_string())?,
                    )
                    .await
                {
                    Ok(_) => Err("expired batch recovery preview unexpectedly applied".into()),
                    Err(error) => Self::message_error(error),
                }
            }
            "migrationPlanApplyReceipt" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                let migrations = session.executions().migrations();
                let plan = migrations
                    .plan(
                        &execution,
                        input["targetVersion"].as_str().unwrap_or_default(),
                        None,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let applied = migrations
                    .apply(
                        &execution,
                        &plan,
                        migration_apply_options(input["commandId"].as_str().map(str::to_owned)),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let recovered = migrations
                    .receipt(&execution, input["commandId"].as_str().unwrap_or_default())
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "applied": {
                        "migrationId": applied.migration_id,
                        "commandId": applied.command_id,
                        "duplicate": applied.duplicate,
                    },
                    "recovered": {
                        "migrationId": recovered.migration_id,
                        "commandId": recovered.command_id,
                        "duplicate": recovered.duplicate,
                    },
                }))
            }
            "migrationLostApplyResponseRecovery" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                let migrations = session.executions().migrations();
                let plan = migrations
                    .plan(
                        &execution,
                        input["targetVersion"].as_str().unwrap_or_default(),
                        None,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let command_id = input["commandId"].as_str().unwrap_or_default();
                let apply_result = migrations
                    .apply(
                        &execution,
                        &plan,
                        migration_apply_options(Some(command_id.to_owned())),
                    )
                    .await;
                let apply_error = match apply_result {
                    Err(error) => error,
                    Ok(_) => return Err("the corpus expected the Apply response to be lost".into()),
                };
                let envelope = apply_error
                    .envelope()
                    .ok_or_else(|| "Apply loss did not preserve its error envelope".to_owned())?;
                if envelope.details["deliveryState"] != "outcome_unknown"
                    || envelope.details["commandId"] != command_id
                {
                    return Err("Apply loss omitted its recovery state or command ID".into());
                }
                let recovered = migrations
                    .receipt(&execution, command_id)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "recovered": {
                        "migrationId": recovered.migration_id,
                        "commandId": recovered.command_id,
                        "duplicate": recovered.duplicate,
                        "appliedRevision": recovered.applied_revision,
                    },
                }))
            }
            "migrationUnsupported" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                match session
                    .executions()
                    .migrations()
                    .plan(
                        &execution,
                        input["targetVersion"].as_str().unwrap_or_default(),
                        None,
                    )
                    .await
                {
                    Ok(_) => Ok(json!({})),
                    Err(error) => Self::message_error(error),
                }
            }
            "signal" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                match session
                    .executions()
                    .signal(
                        &execution,
                        input["name"].as_str().unwrap_or_default(),
                        &input["payload"],
                        message_options(input["idempotencyKey"].as_str().map(str::to_owned)),
                    )
                    .await
                {
                    Ok(receipt) => Ok(json!({
                        "idempotencyKey": receipt.idempotency_key,
                        "signalId": receipt.signal_id,
                        "accepted": receipt.accepted,
                        "duplicate": receipt.duplicate,
                        "revision": receipt.revision,
                    })),
                    Err(error) => Self::message_error(error),
                }
            }
            "query" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                match session
                    .executions()
                    .query::<_, Value>(
                        &execution,
                        input["name"].as_str().unwrap_or_default(),
                        &input["payload"],
                        QueryOptions::default(),
                    )
                    .await
                {
                    Ok(result) => Ok(json!({
                        "payload": result.payload,
                        "observedRevision": result.observed_revision,
                        "consistency": match result.consistency {
                            QueryConsistency::Unspecified => "unspecified",
                            QueryConsistency::SnapshotCommitted => "snapshot_committed",
                            _ => "unknown",
                        },
                    })),
                    Err(error) => Self::message_error(error),
                }
            }
            "executionVisibility" => {
                let filter = ExecutionVisibilityFilter {
                    statuses: input["statuses"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect(),
                    ..ExecutionVisibilityFilter::default()
                };
                let query = ExecutionVisibilityQuery {
                    filter: filter.clone(),
                    order: ExecutionVisibilityOrder {
                        key: ExecutionVisibilityOrderKey::UpdatedAt,
                        direction: ExecutionVisibilityOrderDirection::Descending,
                    },
                    page_size: input["pageSize"].as_u64().unwrap_or_default() as usize,
                    cursor: input["cursor"].as_str().map(str::to_owned),
                };
                let page = session
                    .executions()
                    .search(query)
                    .await
                    .map_err(|error| error.to_string())?;
                let count = session
                    .executions()
                    .count(filter)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "nextCursor": page.next_cursor,
                    "count": count.count,
                    "atLeast": count.at_least,
                }))
            }
            "update" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                match session
                    .executions()
                    .update(
                        &execution,
                        input["name"].as_str().unwrap_or_default(),
                        &input["payload"],
                        message_options(input["idempotencyKey"].as_str().map(str::to_owned)),
                    )
                    .await
                {
                    Ok(receipt) => Ok(json!({
                        "idempotencyKey": receipt.idempotency_key,
                        "updateId": receipt.update_id,
                        "state": format!("{:?}", receipt.state).to_lowercase(),
                        "duplicate": receipt.duplicate,
                    })),
                    Err(error) => Self::message_error(error),
                }
            }
            "updateThenResult" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                let receipt = match session
                    .executions()
                    .update(
                        &execution,
                        input["name"].as_str().unwrap_or_default(),
                        &input["payload"],
                        message_options(input["idempotencyKey"].as_str().map(str::to_owned)),
                    )
                    .await
                {
                    Ok(receipt) => receipt,
                    Err(error) => return Self::message_error(error),
                };
                let result = session
                    .executions()
                    .update_result::<Value>(
                        &execution,
                        input["updateId"].as_str().unwrap_or_default(),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "receipt": {
                        "idempotencyKey": receipt.idempotency_key,
                        "updateId": receipt.update_id,
                        "state": format!("{:?}", receipt.state).to_lowercase(),
                    },
                    "result": {
                        "updateId": result.update_id,
                        "state": format!("{:?}", result.state).to_lowercase(),
                        "output": result.output,
                    },
                }))
            }
            "updateLostResponseRecovery" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                let options = message_options(input["idempotencyKey"].as_str().map(str::to_owned));
                let first = session
                    .executions()
                    .update(
                        &execution,
                        input["name"].as_str().unwrap_or_default(),
                        &input["payload"],
                        options.clone(),
                    )
                    .await;
                let Err(error) = first else {
                    return Err("first update unexpectedly succeeded".into());
                };
                let envelope =
                    serde_json::to_value(error.to_envelope()).map_err(|error| error.to_string())?;
                if envelope["details"]["deliveryState"] != "outcome_unknown" {
                    return Err("first update did not report an unknown delivery outcome".into());
                }
                let receipt = session
                    .executions()
                    .update(
                        &execution,
                        input["name"].as_str().unwrap_or_default(),
                        &input["payload"],
                        options,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(json!({
                    "idempotencyKey": receipt.idempotency_key,
                    "updateId": receipt.update_id,
                    "state": format!("{:?}", receipt.state).to_lowercase(),
                    "duplicate": receipt.duplicate,
                }))
            }
            "scheduleRecoveryAndBackfill" => {
                let schedules = session.workflows().schedules();
                let target = serde_json::from_value::<ScheduleTarget>(input["target"].clone())
                    .map_err(|error| error.to_string())?;
                let created = schedules
                    .create(
                        &ScheduleDefinition::new(
                            input["scheduleId"].as_str().unwrap_or_default(),
                            input["workflowId"].as_str().unwrap_or_default(),
                            target,
                            serde_json::from_value(input["spec"].clone())
                                .map_err(|error| error.to_string())?,
                        ),
                        input["createCommandId"].as_str().unwrap_or_default(),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let trigger_args = (
                    input["scheduleId"].as_str().unwrap_or_default(),
                    input["triggerId"].as_str().unwrap_or_default(),
                    input["triggerCommandId"].as_str().unwrap_or_default(),
                    input["expectedRevision"].as_u64(),
                );
                let first_trigger = schedules
                    .trigger(
                        trigger_args.0,
                        trigger_args.1,
                        trigger_args.2,
                        trigger_args.3,
                    )
                    .await;
                if first_trigger.is_ok() {
                    return Err("first schedule trigger unexpectedly succeeded".into());
                }
                let trigger = schedules
                    .trigger(
                        trigger_args.0,
                        trigger_args.1,
                        trigger_args.2,
                        trigger_args.3,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let backfill = schedules
                    .backfill(
                        input["scheduleId"].as_str().unwrap_or_default(),
                        &ScheduleBackfill::new(
                            input["from"].as_str().unwrap_or_default(),
                            input["to"].as_str().unwrap_or_default(),
                            input["maxOccurrences"].as_u64().unwrap_or_default() as u32,
                        ),
                        input["expectedRevision"].as_u64().unwrap_or_default(),
                        input["backfillCommandId"].as_str().unwrap_or_default(),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let status = match created.status {
                    ScheduleStatus::Active => "active",
                    ScheduleStatus::Paused => "paused",
                    ScheduleStatus::Deleted => "deleted",
                    _ => "unknown",
                };
                let trigger_outcomes = trigger
                    .occurrences
                    .iter()
                    .map(|occurrence| match &occurrence.outcome {
                        ScheduleOccurrenceOutcome::Created => "created",
                        ScheduleOccurrenceOutcome::Duplicate => "duplicate",
                        ScheduleOccurrenceOutcome::Skipped => "skipped",
                        ScheduleOccurrenceOutcome::Buffered => "buffered",
                        ScheduleOccurrenceOutcome::Pending => "pending",
                        _ => "unknown",
                    })
                    .collect::<Vec<_>>();
                let backfill_occurrences = backfill
                    .occurrences
                    .iter()
                    .map(|occurrence| -> Result<_, String> {
                        let (outcome, skip_code) = match &occurrence.outcome {
                            ScheduleOccurrenceOutcome::Created => ("created", None),
                            ScheduleOccurrenceOutcome::Duplicate => ("duplicate", None),
                            ScheduleOccurrenceOutcome::Skipped => {
                                let code = match occurrence
                                    .skip_reason
                                    .as_ref()
                                    .map(|reason| &reason.code)
                                {
                                    Some(ScheduleOccurrenceSkipCode::AlreadySucceeded) => {
                                        "already_succeeded"
                                    }
                                    Some(ScheduleOccurrenceSkipCode::Overlap) => "overlap",
                                    Some(ScheduleOccurrenceSkipCode::Buffered) => "buffered",
                                    Some(ScheduleOccurrenceSkipCode::CatchupWindowExpired) => {
                                        "catchup_window_expired"
                                    }
                                    Some(ScheduleOccurrenceSkipCode::SkippedByAdmission) => {
                                        "skipped_by_admission"
                                    }
                                    Some(ScheduleOccurrenceSkipCode::TargetDisabled) => {
                                        "target_disabled"
                                    }
                                    Some(_) => "unknown",
                                    None => {
                                        return Err("skipped occurrence omitted skip reason".into());
                                    }
                                };
                                ("skipped", Some(code))
                            }
                            ScheduleOccurrenceOutcome::Buffered => ("buffered", None),
                            ScheduleOccurrenceOutcome::Pending => ("pending", None),
                            _ => ("unknown", None),
                        };
                        Ok(json!({"outcome": outcome, "skipCode": skip_code}))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(json!({
                    "created": {
                        "scheduleId": created.schedule_id,
                        "revision": created.revision,
                        "status": status,
                        "duplicate": created.duplicate,
                    },
                    "trigger": {
                        "commandId": trigger.command_id,
                        "duplicate": trigger.duplicate,
                        "outcomes": trigger_outcomes,
                    },
                    "backfill": {
                        "commandId": backfill.command_id,
                        "duplicate": backfill.duplicate,
                        "occurrences": backfill_occurrences,
                    },
                }))
            }
            "scheduleUnavailable" => {
                let schedules = session.workflows().schedules();
                let schedule_id = input["scheduleId"].as_str().unwrap_or_default();
                let trigger_error = match schedules
                    .trigger(
                        schedule_id,
                        input["triggerId"].as_str().unwrap_or_default(),
                        input["triggerCommandId"].as_str().unwrap_or_default(),
                        input["expectedRevision"].as_u64(),
                    )
                    .await
                {
                    Err(error) => error,
                    Ok(_) => return Err("stateless Host accepted a manual trigger".into()),
                };
                let backfill_error = match schedules
                    .backfill(
                        schedule_id,
                        &ScheduleBackfill::new(
                            input["from"].as_str().unwrap_or_default(),
                            input["to"].as_str().unwrap_or_default(),
                            input["maxOccurrences"].as_u64().unwrap_or_default() as u32,
                        ),
                        input["expectedRevision"].as_u64().unwrap_or_default(),
                        input["backfillCommandId"].as_str().unwrap_or_default(),
                    )
                    .await
                {
                    Err(error) => error,
                    Ok(_) => return Err("stateless Host accepted a backfill".into()),
                };
                Ok(json!({
                    "triggerCode": trigger_error.to_envelope().code_str(),
                    "backfillCode": backfill_error.to_envelope().code_str(),
                }))
            }
            "publishEventWithCursor" => session
                .events()
                .publish(input.clone())
                .await
                .map_err(|error| error.to_string()),
            "nodeTest" => session
                .diagnostics()
                .start_node_test(input.clone())
                .await
                .map_err(|error| error.to_string()),
            "exportReplay" => {
                let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
                    .map_err(|error| error.to_string())?;
                let replay = session
                    .executions()
                    .export_replay(execution)
                    .await
                    .map_err(|error| error.to_string())?;
                serde_json::to_value(replay).map_err(|error| error.to_string())
            }
            "observeTimeline" => {
                let page = session
                    .executions()
                    .timeline(input.clone())
                    .await
                    .map_err(|error| error.to_string())?;
                serde_json::to_value(page).map_err(|error| error.to_string())
            }
            "effectiveConfig" => {
                let view = session
                    .diagnostics()
                    .effective_config()
                    .await
                    .map_err(|error| error.to_string())?;
                serde_json::to_value(view).map_err(|error| error.to_string())
            }
            "hostStatus" => {
                let status = session
                    .diagnostics()
                    .host_status()
                    .await
                    .map_err(|error| error.to_string())?;
                serde_json::to_value(status).map_err(|error| error.to_string())
            }
            "hostStatusWithCluster" => {
                let status = session
                    .diagnostics()
                    .host_status_with_cluster()
                    .await
                    .map_err(|error| error.to_string())?;
                serde_json::to_value(status).map_err(|error| error.to_string())
            }
            "invalidCapability" => {
                let required = input["requiredCapability"].as_str().unwrap_or_default();
                match session
                    .diagnostics()
                    .negotiate(&[required.to_owned()])
                    .await
                {
                    Ok(_) => Ok(json!({})),
                    Err(error) => Ok(json!({"code": error.to_envelope().code_str()})),
                }
            }
            "malformedResponse" => match self.start(case, session).await {
                Ok(_) => Ok(json!({})),
                Err(error) => Ok(json!({"code": error})),
            },
            "errorProjection" => {
                let error = error::FlektorError::scoped(
                    input["scope"].as_str().unwrap_or_default(),
                    input["code"].as_str().unwrap_or_default(),
                    ErrorPhase::Planning,
                    input["message"].as_str().unwrap_or_default(),
                );
                serde_json::to_value(error).map_err(|error| error.to_string())
            }
            _ => Err(format!("unsupported facade operation: {}", case.operation)),
        }
    }

    async fn start(&self, case: &FacadeCase, session: &Flektor) -> Result<Value, String> {
        let (target, options) = self.start_target_and_options(&case.input)?;
        let handle = session
            .start_with_options(target, case.input["input"].clone(), options)
            .await
            .map_err(|error| error.to_envelope().code_str().to_owned())?;
        let execution_id = handle.id().to_owned();
        handle.close().await.map_err(|error| error.to_string())?;
        Ok(json!({"executionId": execution_id}))
    }

    fn start_target_and_options(
        &self,
        input: &Value,
    ) -> Result<(WorkflowTarget, StartOptions), String> {
        let reference = input.get("workflowRef").filter(|value| !value.is_null());
        let target = if let Some(reference) = reference {
            let reference: WorkflowRef =
                serde_json::from_value(reference.clone()).map_err(|error| error.to_string())?;
            WorkflowTarget::from(reference)
        } else {
            WorkflowTarget::from(input["workflowId"].as_str().unwrap_or_default())
        };
        Ok((target, self.start_options(input)?))
    }

    fn start_options(&self, input: &Value) -> Result<StartOptions, String> {
        let mut options = StartOptions::default();
        options.request_id = input["requestId"].as_str().map(str::to_owned);
        options.idempotency_key = input["idempotencyKey"].as_str().map(str::to_owned);
        options.execution_id = input["executionId"].as_str().map(str::to_owned);
        options.run_id = input["runId"].as_str().map(str::to_owned);
        if let Some(scope) = input.get("scope") {
            options.scope = Some(
                serde_json::from_value::<Scope>(scope.clone())
                    .map_err(|error| error.to_string())?,
            );
        }
        if let Some(fixture) = input["featureDecisionFixture"].as_str() {
            let path = self.root.join(fixture);
            let payload: Value =
                serde_json::from_slice(&FsRead(path).map_err(|error| error.to_string())?)
                    .map_err(|error| error.to_string())?;
            options.feature_decision_snapshot = Some(
                serde_json::from_value::<FeatureDecisionSnapshot>(payload["snapshot"].clone())
                    .map_err(|error| error.to_string())?,
            );
        }
        Ok(options)
    }

    fn echo_code<'a>(_: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
        Box::pin(async move { Ok::<Value, CodeError>(input) })
    }

    fn facade_request(method: &str, wire: &Value) -> Value {
        let mut facade = wire.clone();
        if !method.ends_with("/StartExecution") {
            return facade;
        }
        if let Some(fields) = facade.as_object_mut() {
            for (wire_field, facade_field) in [
                ("registeredWorkflowId", "workflowId"),
                ("registeredWorkflowVersion", "workflowVersion"),
            ] {
                if let Some(value) = fields.remove(wire_field) {
                    fields.insert(facade_field.to_owned(), value);
                }
            }
            let snapshot = fields
                .remove("featureDecisionSnapshotJson")
                .and_then(|encoded| encoded.as_str().map(str::to_owned))
                .and_then(|encoded| BASE64_STANDARD.decode(encoded).ok())
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
            if let Some(snapshot) = snapshot {
                fields.insert("featureDecisionSnapshot".to_owned(), snapshot);
            }
        }
        facade
    }

    fn calls_match(&self, case: &FacadeCase, actual: &[RecordedCall]) -> bool {
        case.expected_calls.len() == actual.len()
            && case
                .expected_calls
                .iter()
                .zip(actual)
                .all(|(expected, actual)| {
                    expected.method == actual.method
                        && ProjectionMatcher::matches(
                            &expected.request,
                            &Self::facade_request(&actual.method, &actual.request),
                        )
                })
            && actual.iter().all(|call| {
                !call.method.ends_with("/QueryExecution")
                    || call.request.get("idempotencyKey").is_none()
            })
    }

    fn generated_signal_key_matches(
        &self,
        case: &FacadeCase,
        projection: &Value,
        calls: &[RecordedCall],
    ) -> bool {
        if case.id != "signal-accepted" {
            return true;
        }
        let Some(call) = calls.first() else {
            return false;
        };
        let Some(request_key) = call.request.get("idempotencyKey").and_then(Value::as_str) else {
            return false;
        };
        !request_key.is_empty() && projection["idempotencyKey"] == request_key
    }

    fn projection_matches(&self, case: &FacadeCase, actual: &Value) -> bool {
        let expected = case
            .expected
            .get("projection")
            .or_else(|| case.expected.get("error"));
        expected.is_some_and(|expected| ProjectionMatcher::matches(expected, actual))
    }

    async fn execute_all(&self, cases: Vec<FacadeCase>) -> (Vec<String>, Vec<String>) {
        let mut executed = Vec::with_capacity(cases.len());
        let mut failures = Vec::new();
        for case in cases {
            match self.run_case(case.clone()).await {
                Ok((actual, calls))
                    if self.projection_matches(&case, &actual)
                        && self.calls_match(&case, &calls)
                        && self.generated_signal_key_matches(&case, &actual, &calls) =>
                {
                    executed.push(case.id);
                }
                Ok((actual, calls)) => failures.push(format!(
                    "{} ({}): actual={actual}, calls={calls:?}",
                    case.id, case.operation
                )),
                Err(error) => failures.push(format!("{} ({}): {error}", case.id, case.operation)),
            }
        }
        (executed, failures)
    }

    fn write_artifact(&self, executed: &[String], failures: &[String]) -> Result<(), String> {
        let path = self.root.join(ARTIFACT);
        let parent = path
            .parent()
            .ok_or_else(|| "artifact has no parent directory".to_owned())?;
        FsCreateDirAll(parent).map_err(|error| error.to_string())?;
        let artifact = json!({
            "language": "rust",
            "status": if failures.is_empty() { "passed" } else { "failed" },
            "executedCaseIds": executed,
            "failures": failures,
        });
        FsWrite(
            path,
            serde_json::to_vec_pretty(&artifact).map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())
    }
}

struct ProjectionMatcher;

impl ProjectionMatcher {
    fn matches(expected: &Value, actual: &Value) -> bool {
        match expected {
            Value::Object(expected) => actual.as_object().is_some_and(|actual| {
                expected.iter().all(|(key, value)| {
                    actual
                        .get(key)
                        .is_some_and(|candidate| Self::matches(value, candidate))
                })
            }),
            Value::Array(expected) => actual.as_array().is_some_and(|actual| {
                expected.len() == actual.len()
                    && expected
                        .iter()
                        .zip(actual)
                        .all(|(left, right)| Self::matches(left, right))
            }),
            _ => expected == actual,
        }
    }
}

#[tokio::test]
async fn rust_session_executes_shared_facade_cases() {
    // Arrange
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let corpus: FacadeCorpus = serde_json::from_str(CORPUS).expect("facade corpus is valid JSON");
    let cases = corpus
        .cases
        .into_iter()
        .filter(|case| case.consumers.iter().any(|language| language == "rust"))
        .collect::<Vec<_>>();
    let runner = FacadeCorpusRunner::new(root);

    // Act
    let (executed, failures) = runner.execute_all(cases.clone()).await;
    let artifact_result = runner.write_artifact(&executed, &failures);

    // Assert
    assert!(
        artifact_result.is_ok(),
        "could not write facade runner artifact: {artifact_result:?}"
    );
    assert!(failures.is_empty(), "facade cases failed: {failures:?}");
    assert_eq!(executed.len(), cases.len());
}

#[tokio::test]
async fn mutating_an_injected_response_fails_the_rust_runner() {
    // Arrange
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let corpus: FacadeCorpus = serde_json::from_str(CORPUS).expect("facade corpus is valid JSON");
    let mut test_case = corpus
        .cases
        .into_iter()
        .find(|case| case.id == "start-scoped-workflow")
        .expect("start-scoped-workflow case");
    let injected = test_case
        .injected_responses
        .iter_mut()
        .find(|response| response.method.ends_with("/StartExecution"))
        .expect("start response");
    injected.response["execution"]["executionId"] = json!("mutated-response-id");
    let runner = FacadeCorpusRunner::new(root);

    // Act
    let (actual, _calls) = runner
        .run_case(test_case.clone())
        .await
        .expect("mutated case executes");

    // Assert
    assert!(!ProjectionMatcher::matches(
        &test_case.expected["projection"],
        &actual
    ));
}

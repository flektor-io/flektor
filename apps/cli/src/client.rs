use std::time::Duration;

use serde_json::{Value, json};
use tokio::task::JoinHandle;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::host_error::{HostRpcFailure, RpcOperation};
use crate::operations::digest_json;

use flektor_host::protocol_impl::engine::{
    CapabilitiesRequest, HealthRequest, engine_service_client,
};
#[cfg(feature = "code")]
use flektor_host::protocol_impl::flektor_code_v1::RegisterWorkflowRequest;
#[cfg(feature = "code")]
use flektor_host::protocol_impl::flektor_code_v1::code_service_client::CodeServiceClient;
use flektor_host::protocol_impl::flektor_control_v1 as pb;
use flektor_runtime::composition::internal::{
    FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
};

pub struct ControlClient {
    control: pb::control_service_client::ControlServiceClient<Channel>,
    #[cfg(feature = "code")]
    code: CodeServiceClient<Channel>,
    engine: engine_service_client::EngineServiceClient<Channel>,
    token: Option<String>,
    limits: CallLimits,
}

/// How long the CLI waits for the Host. Streams and result requests have no limit of their own.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CallLimits {
    pub connect: Duration,
    pub response: Duration,
}

impl CallLimits {
    /// Uses the default limits unless the user set one.
    pub fn new(timeout: Option<Duration>) -> Self {
        let defaults = Self::default();
        Self {
            connect: timeout.map_or(defaults.connect, |limit| limit.min(defaults.connect)),
            response: timeout.unwrap_or(defaults.response),
        }
    }

    /// Adds a deadline that the Host applies itself, so the CLI does not give up before it.
    pub const fn with_host_deadline(self, deadline: Duration) -> Duration {
        self.response.saturating_add(deadline)
    }
}

impl Default for CallLimits {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(10),
            response: Duration::from_secs(30),
        }
    }
}

/// The workflow that an execution starts from.
pub enum StartSource {
    Definition(Value),
    Registered {
        workflow_id: String,
        version: Option<String>,
        tag: Option<String>,
    },
}

/// An accepted execution and, when the caller asked for it, its pending result.
pub struct StartedExecution {
    pub submission: Value,
    result: Option<JoinHandle<Result<Response<pb::TakeExecutionResultResponse>, Status>>>,
}

impl StartedExecution {
    /// Waits for the end of the execution.
    pub async fn finish(&mut self) -> Result<Value, ControlClientError> {
        let Some(result) = self.result.as_mut() else {
            return Err(ControlClientError::MissingExecution);
        };
        let terminal = result
            .await
            .map_err(|_| ControlClientError::Serialization)?
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.TakeExecutionResult"),
                    &error,
                )
            })?
            .into_inner();
        let result = if terminal.result_json.is_empty() {
            Value::Null
        } else {
            decode_json(&terminal.result_json)?
        };
        let error = if terminal.error_envelope_json.is_empty() {
            Value::Null
        } else {
            decode_json(&terminal.error_envelope_json)?
        };
        Ok(json!({
            "execution": self.submission,
            "status": terminal.status,
            "result": result,
            "error": error,
            "errorMessage": Some(terminal.error_message).filter(|text| !text.is_empty()),
            "traceId": Some(terminal.trace_id).filter(|text| !text.is_empty()),
        }))
    }
}

impl Drop for StartedExecution {
    fn drop(&mut self) {
        if let Some(result) = &self.result {
            result.abort();
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScheduleStateAction {
    Pause,
    Resume,
    Delete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchControlAction {
    Pause,
    Resume,
    Cancel,
}

pub struct UpdateScheduleOptions {
    pub scope: pb::Scope,
    pub schedule_id: String,
    pub expected_revision: u64,
    pub workflow_id: String,
    pub target: pb::ScheduleTarget,
    pub spec: Value,
    pub command_id: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ControlClientError {
    #[error("the endpoint is not a valid URL")]
    Endpoint,
    #[error("the Host is not reachable")]
    Transport,
    #[error("{}", failure.safe_message())]
    Rpc { failure: Box<HostRpcFailure> },
    #[error("the credential cannot be sent as authorization metadata")]
    Metadata,
    #[error("RPC response is missing its execution reference")]
    MissingExecution,
    #[error("the Host response could not be decoded")]
    Serialization,
    #[error("workflow definition is outside the canonical JSON profile")]
    InvalidWorkflowDigest,
    #[cfg(not(feature = "code"))]
    #[error("the Code extension is not enabled in this build")]
    CodeUnavailable,
}

/// Live execution events. Reading is cancel safe, so it can race with a timer.
pub struct EventStream {
    events: Streaming<pb::ExecutionEvent>,
}

impl EventStream {
    const OPERATION: RpcOperation = RpcOperation::read("ControlService.WatchExecution");

    /// Returns the next event, or nothing when the Host closes the stream.
    pub async fn next(&mut self) -> Result<Option<Value>, ControlClientError> {
        self.events
            .message()
            .await
            .map_err(|error| ControlClientError::rpc(Self::OPERATION, &error))?
            .map(|event| to_json(event).map(flatten_event))
            .transpose()
    }
}

/// Moves the payload of an event beside its cursor, as the JSON form of the protocol does.
fn flatten_event(mut event: Value) -> Value {
    if let Some(fields) = event.as_object_mut()
        && let Some(Value::Object(payload)) = fields.remove("event")
    {
        fields.extend(
            payload
                .into_iter()
                .map(|(kind, value)| (kind.to_ascii_lowercase(), value)),
        );
    }
    event
}

/// The most rows that a Host with its default limits accepts in one page.
const CONTROL_PAGE: u32 = 256;

impl ControlClientError {
    /// Whether the connection broke, so the same read can succeed on another connection.
    pub fn is_connection_loss(&self) -> bool {
        match self {
            Self::Transport => true,
            Self::Rpc { failure } => {
                failure.error.is_none()
                    && matches!(
                        failure.grpc_code,
                        Code::Unavailable | Code::Unknown | Code::Cancelled | Code::Internal
                    )
            }
            _ => false,
        }
    }

    fn rpc(operation: RpcOperation, source: &Status) -> Self {
        Self::Rpc {
            failure: Box::new(HostRpcFailure::from_status(operation, source)),
        }
    }

    fn rpc_with_receipt_query(
        operation: RpcOperation,
        source: &Status,
        receipt_query: String,
    ) -> Self {
        Self::Rpc {
            failure: Box::new(
                HostRpcFailure::from_status(operation, source).with_receipt_query(receipt_query),
            ),
        }
    }
}

impl ControlClient {
    fn batch_status_query(command_id: &str) -> String {
        format!(
            "flektorctl execution batch status --command-id {}",
            Self::shell_quote(command_id),
        )
    }

    fn shell_quote(value: &str) -> String {
        format!("'{}'", value.replace('\'', "'\\''"))
    }

    pub async fn connect(
        endpoint: &str,
        token: Option<&str>,
        limits: CallLimits,
    ) -> Result<Self, ControlClientError> {
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|_| ControlClientError::Endpoint)?
            .connect_timeout(limits.connect)
            .connect()
            .await
            .map_err(|_| ControlClientError::Transport)?;
        Ok(Self {
            control: pb::control_service_client::ControlServiceClient::new(channel.clone()),
            #[cfg(feature = "code")]
            code: CodeServiceClient::new(channel.clone()),
            engine: engine_service_client::EngineServiceClient::new(channel),
            token: token.map(ToOwned::to_owned),
            limits,
        })
    }

    /// Reads who answers at the endpoint. Any accepted credential can do this.
    pub async fn identity(&mut self, scope: pb::Scope) -> Result<Value, ControlClientError> {
        let operator = self.control_info(scope).await?.is_some();
        let health = self
            .engine
            .health(self.request(HealthRequest {})?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("EngineService.Health"), &error)
            })?
            .into_inner();
        Ok(json!({
            "operator": operator,
            "health": {"status": health.status, "version": health.version},
        }))
    }

    /// Reads the control features. The Host recognizes a credential before it checks its role, so
    /// a denied permission still proves that the token is valid; the answer is then empty.
    async fn control_info(
        &mut self,
        scope: pb::Scope,
    ) -> Result<Option<pb::ControlInfoResponse>, ControlClientError> {
        let request = self.request(pb::ControlInfoRequest { scope: Some(scope) })?;
        match self.control.get_info(request).await {
            Ok(response) => Ok(Some(response.into_inner())),
            Err(status) if status.code() == Code::PermissionDenied => Ok(None),
            Err(status) => Err(ControlClientError::rpc(
                RpcOperation::read("ControlService.GetInfo"),
                &status,
            )),
        }
    }

    /// Reads the result of a finished execution, in the shape that `execution start` prints.
    pub async fn execution_result(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
    ) -> Result<Value, ControlClientError> {
        let detail = self
            .control
            .get_execution(self.request(pb::GetExecutionRequest {
                scope: Some(scope),
                execution: Some(execution),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.GetExecution"), &error)
            })?
            .into_inner();
        let view = decode_json(&detail.redacted_view_json)?;
        let result = match &detail.output_json {
            Some(output) if !output.is_empty() => decode_json(output)?,
            _ => Value::Null,
        };
        Ok(json!({
            "execution": detail.summary.map(to_json).transpose()?,
            "status": view.get("status"),
            "result": result,
            "error": view.get("terminationError"),
        }))
    }

    pub async fn info(&mut self, scope: pb::Scope) -> Result<Value, ControlClientError> {
        let control = self.control_info(scope.clone()).await?;
        let capabilities = self
            .engine
            .capabilities(self.request(CapabilitiesRequest {})?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("EngineService.Capabilities"), &error)
            })?
            .into_inner();
        let health = self
            .engine
            .health(self.request(HealthRequest {})?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("EngineService.Health"), &error)
            })?
            .into_inner();
        // Only an operator may read the Host status. The rest of the answer is still useful.
        let host_status = match self.host_status(scope).await {
            Err(ControlClientError::Rpc { failure })
                if failure.grpc_code == Code::PermissionDenied =>
            {
                Value::Null
            }
            status => status?,
        };
        Ok(json!({
            "control": control.map(to_json).transpose()?,
            "hostStatus": host_status,
            "engine": {
                "capabilities": {
                    "protocol": capabilities.protocol,
                    "version": capabilities.version,
                    "features": capabilities.features,
                    "operators": capabilities.operators,
                    "operations": capabilities.operations,
                    "ports": capabilities.ports,
                    "modules": capabilities.modules,
                },
                "health": {
                    "status": health.status,
                    "version": health.version,
                    "message": health.message,
                },
            },
        }))
    }

    pub async fn host_status(&mut self, scope: pb::Scope) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_host_status(self.request(pb::GetHostStatusRequest { scope: Some(scope) })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.GetHostStatus"), &error)
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn effective_config(
        &mut self,
        scope: pb::Scope,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_effective_config(
                self.request(pb::GetEffectiveConfigRequest { scope: Some(scope) })?,
            )
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.GetEffectiveConfig"),
                    &error,
                )
            })?
            .into_inner();
        let entries = response
            .entries
            .into_iter()
            .map(|entry| {
                let value: Value = serde_json::from_str(&entry.value_json)
                    .map_err(|_| ControlClientError::Serialization)?;
                let desired_value: Option<Value> = if entry.desired_value_json.is_empty() {
                    None
                } else {
                    Some(
                        serde_json::from_str(&entry.desired_value_json)
                            .map_err(|_| ControlClientError::Serialization)?,
                    )
                };
                Ok(json!({
                    "path": entry.path,
                    "value": value,
                    "origin": entry.origin,
                    "mutability": entry.mutability,
                    "pendingRestart": entry.pending_restart,
                    "desiredValue": desired_value,
                }))
            })
            .collect::<Result<Vec<_>, ControlClientError>>()?;
        Ok(json!({
            "revision": response.revision,
            "fingerprint": response.fingerprint,
            "entries": entries,
            "desiredRevision": response.desired_revision,
            "reloadsApplied": response.reloads_applied,
            "reloadsRejected": response.reloads_rejected,
            "lastRejection": response.last_rejection.map(|rejection| json!({
                "code": rejection.code,
                "keys": rejection.keys,
            })),
            "pendingRestartPaths": response.pending_restart_paths,
        }))
    }

    pub async fn query_executions(
        &mut self,
        scope: pb::Scope,
        limit: u32,
        cursor: String,
        workflow_ids: Vec<String>,
        statuses: Vec<String>,
        newest_first: bool,
    ) -> Result<Value, ControlClientError> {
        let first_page = cursor.is_empty();
        let response = self
            .control
            .query_executions(self.request(pb::QueryExecutionsRequest {
                scope: Some(scope.clone()),
                filter: Some(pb::ExecutionFilter {
                    workflow_ids: workflow_ids.clone(),
                    statuses: statuses.clone(),
                    ..Default::default()
                }),
                order: newest_first.then_some(pb::ExecutionOrder {
                    key: pb::ExecutionOrderKey::StartedAt.into(),
                    direction: pb::OrderDirection::Descending.into(),
                }),
                page_size: limit.clamp(1, 100),
                cursor,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.QueryExecutions"),
                    &error,
                )
            });
        match response {
            Ok(response) => to_json(response.into_inner()),
            Err(error)
                if first_page
                    && matches!(&error, ControlClientError::Rpc { failure } if failure.is_missing_index()) =>
            {
                let mut executions = self
                    .stored_executions(scope, &workflow_ids, &statuses)
                    .await?;
                let limit = limit.clamp(1, 100) as usize;
                let partial = executions.len() >= CONTROL_PAGE as usize;
                let hidden = executions.len().saturating_sub(limit);
                executions.truncate(limit);
                Ok(json!({
                    "executions": executions.into_iter().map(to_json).collect::<Result<Vec<_>, _>>()?,
                    "nextCursor": "",
                    "partial": partial,
                    "hidden": hidden,
                }))
            }
            Err(error) => Err(error),
        }
    }

    /// Reads the newest executions from the store of a Host without a visibility index, such as
    /// `flektorctl dev`. The store answers with one page, so this is not a complete listing.
    async fn stored_executions(
        &mut self,
        scope: pb::Scope,
        workflow_ids: &[String],
        statuses: &[String],
    ) -> Result<Vec<pb::ExecutionSummary>, ControlClientError> {
        let mut executions = self
            .control
            .list_executions(self.request(pb::ListExecutionsRequest {
                scope: Some(scope),
                // The request takes one workflow, so several are selected from the answer.
                workflow_id: match workflow_ids {
                    [workflow_id] => workflow_id.clone(),
                    _ => String::new(),
                },
                statuses: statuses.to_vec(),
                page_size: CONTROL_PAGE,
                ..Default::default()
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.ListExecutions"), &error)
            })?
            .into_inner()
            .executions;
        executions.retain(|execution| {
            workflow_ids.is_empty() || workflow_ids.contains(&execution.workflow_id)
        });
        // Every time comes from the Host in the same UTC format, so text order is time order.
        executions.sort_by(|left, right| right.started_at.cmp(&left.started_at));
        Ok(executions)
    }

    pub async fn query_executions_by_trace_id(
        &mut self,
        scope: pb::Scope,
        limit: u32,
        mut cursor: String,
        workflow_ids: Vec<String>,
        statuses: Vec<String>,
        trace_id: String,
    ) -> Result<Value, ControlClientError> {
        let limit = limit.clamp(1, 100) as usize;
        let mut executions = Vec::new();
        loop {
            let remaining = limit.saturating_sub(executions.len());
            let response = self
                .control
                .query_executions(self.request(pb::QueryExecutionsRequest {
                    scope: Some(scope.clone()),
                    filter: Some(pb::ExecutionFilter {
                        workflow_ids: workflow_ids.clone(),
                        statuses: statuses.clone(),
                        ..Default::default()
                    }),
                    order: None,
                    page_size: remaining as u32,
                    cursor,
                })?)
                .await
                .map_err(|error| {
                    ControlClientError::rpc(
                        RpcOperation::read("ControlService.QueryExecutions"),
                        &error,
                    )
                })?
                .into_inner();
            let next_cursor = response.next_cursor;
            for execution in response.executions {
                let Some(reference) = execution.execution.as_ref() else {
                    continue;
                };
                match self
                    .execution_trace(
                        scope.clone(),
                        pb::ExecutionRef {
                            execution_id: reference.execution_id.clone(),
                            run_id: reference.run_id.clone(),
                        },
                    )
                    .await
                {
                    Ok(trace) if trace_has_id(&trace, &trace_id) => {
                        executions.push(to_json(execution)?);
                        if executions.len() == limit {
                            return Ok(json!({
                                "executions": executions,
                                "nextCursor": next_cursor,
                                "traceId": trace_id,
                            }));
                        }
                    }
                    Ok(_) => {}
                    Err(ControlClientError::Rpc { failure })
                        if failure.grpc_code == Code::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            if next_cursor.is_empty() {
                return Ok(json!({
                    "executions": executions,
                    "nextCursor": "",
                    "traceId": trace_id,
                }));
            }
            cursor = next_cursor;
        }
    }

    pub async fn count_executions(
        &mut self,
        scope: pb::Scope,
        workflow_ids: Vec<String>,
        pinned_workflow_versions: Vec<String>,
        pinned_build_ids: Vec<String>,
        statuses: Vec<String>,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .count_executions(self.request(pb::CountExecutionsRequest {
                scope: Some(scope),
                filter: Some(pb::ExecutionFilter {
                    workflow_ids,
                    pinned_workflow_versions,
                    pinned_build_ids,
                    statuses,
                    ..Default::default()
                }),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.CountExecutions"),
                    &error,
                )
            })?
            .into_inner();
        let value = to_json(response)?;
        Ok(value)
    }

    pub async fn preview_batch(
        &mut self,
        scope: pb::Scope,
        selector: pb::BatchSelector,
        action: pb::BatchAction,
        command_id: String,
        page_size: u32,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .preview_batch(self.request(pb::PreviewBatchRequest {
                scope: Some(scope),
                selector: Some(selector),
                action: Some(action),
                cursor: String::new(),
                page_size: page_size.clamp(1, 200),
                command_id: Some(command_id),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.PreviewBatch"), &error)
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn apply_batch(
        &mut self,
        scope: pb::Scope,
        preview_id: String,
        preview_digest: String,
        command_id: String,
    ) -> Result<Value, ControlClientError> {
        let receipt_query = Self::batch_status_query(&command_id);
        let response = self
            .control
            .apply_batch(self.request(pb::ApplyBatchRequest {
                scope: Some(scope),
                preview_id,
                preview_digest,
                command_id: command_id.clone(),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.ApplyBatch"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn get_batch(
        &mut self,
        scope: pb::Scope,
        batch_id: Option<String>,
        command_id: Option<String>,
        cursor: String,
        page_size: u32,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_batch(self.request(pb::GetBatchRequest {
                scope: Some(scope),
                batch_id: batch_id.unwrap_or_default(),
                cursor,
                page_size: page_size.clamp(1, 200),
                command_id: command_id.unwrap_or_default(),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.GetBatch"), &error)
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn control_batch(
        &mut self,
        scope: pb::Scope,
        batch_id: String,
        expected_revision: u64,
        command_id: String,
        action: BatchControlAction,
    ) -> Result<Value, ControlClientError> {
        let query = Self::batch_status_query(&command_id);
        let operation = match action {
            BatchControlAction::Pause => RpcOperation::mutation("ControlService.PauseBatch"),
            BatchControlAction::Resume => RpcOperation::mutation("ControlService.ResumeBatch"),
            BatchControlAction::Cancel => RpcOperation::mutation("ControlService.CancelBatch"),
        };
        let request = self.request(pb::BatchControlRequest {
            scope: Some(scope),
            batch_id,
            command_id: command_id.clone(),
            expected_revision,
        })?;
        let response = match action {
            BatchControlAction::Pause => self.control.pause_batch(request).await,
            BatchControlAction::Resume => self.control.resume_batch(request).await,
            BatchControlAction::Cancel => self.control.cancel_batch(request).await,
        }
        .map_err(|error| ControlClientError::rpc_with_receipt_query(operation, &error, query))?
        .into_inner();
        to_json(response)
    }

    pub async fn plan_migration(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        target_version: String,
        transform_digest: String,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .plan_migration(self.request(pb::PlanMigrationRequest {
                scope: Some(scope),
                execution: Some(execution),
                target_version,
                transform_digest,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.PlanMigration"), &error)
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn apply_migration(
        &mut self,
        request: pb::ApplyMigrationRequest,
    ) -> Result<Value, ControlClientError> {
        let command_id = request.command_id.clone();
        let execution_id = request
            .execution
            .as_ref()
            .map_or_else(String::new, |execution| execution.execution_id.clone());
        let receipt_query = Self::migration_receipt_query(&execution_id, &command_id);
        let response = self
            .control
            .apply_migration(self.request(request)?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.ApplyMigration"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn repin_execution(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        expected_revision: i64,
        command_id: String,
        reason: String,
    ) -> Result<Value, ControlClientError> {
        let receipt_query = format!(
            "flektorctl execution receipt {} {}",
            Self::shell_quote(&execution.execution_id),
            Self::shell_quote(&command_id),
        );
        let response = self
            .control
            .repin_execution(self.request(pb::RepinExecutionRequest {
                scope: Some(scope),
                execution: Some(execution),
                command_id,
                expected_revision,
                reason,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.RepinExecution"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        to_json(response)
    }

    fn migration_receipt_query(execution_id: &str, command_id: &str) -> String {
        let quote = |value: &str| format!("'{}'", value.replace('\'', "'\\''"));
        format!(
            "flektorctl execution migrate receipt --execution-id {} --command-id {}",
            quote(execution_id),
            quote(command_id),
        )
    }

    pub async fn migration_receipt(
        &mut self,
        scope: pb::Scope,
        migration_id: String,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_migration_receipt(self.request(pb::GetMigrationReceiptRequest {
                scope: Some(scope),
                migration_id,
                execution: None,
                command_id: String::new(),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.GetMigrationReceipt"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn migration_receipt_by_command(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        command_id: String,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_migration_receipt(self.request(pb::GetMigrationReceiptRequest {
                scope: Some(scope),
                migration_id: String::new(),
                execution: Some(execution),
                command_id,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.GetMigrationReceipt"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn get_schedule(
        &mut self,
        scope: pb::Scope,
        schedule_id: String,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_schedule(self.request(pb::GetScheduleRequest {
                scope: Some(scope),
                schedule_id,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.GetSchedule"), &error)
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn list_schedules(
        &mut self,
        scope: pb::Scope,
        page_size: u32,
        cursor: String,
        status: i32,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .list_schedules(self.request(pb::ListSchedulesRequest {
                scope: Some(scope),
                page_size: page_size.clamp(1, 100),
                cursor,
                status,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.ListSchedules"), &error)
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn create_schedule(
        &mut self,
        scope: pb::Scope,
        schedule_id: String,
        workflow_id: String,
        target: pb::ScheduleTarget,
        spec: &Value,
        command_id: String,
    ) -> Result<Value, ControlClientError> {
        let output_scope = scope.clone();
        let output_command_id = command_id.clone();
        let output_schedule_id = schedule_id.clone();
        let response = self
            .control
            .create_schedule(self.request(pb::CreateScheduleRequest {
                scope: Some(scope),
                schedule_id,
                workflow_id,
                target: Some(target),
                spec_json: json_bytes(spec)?,
                command_id,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.CreateSchedule"),
                    &error,
                    Self::schedule_receipt_query(
                        &output_schedule_id,
                        &output_command_id,
                        pb::ScheduleReceiptKind::Write,
                    ),
                )
            })?
            .into_inner();
        Ok(Self::schedule_mutation_output(
            &output_scope,
            None,
            &output_command_id,
            &to_json(response)?,
        ))
    }

    pub async fn update_schedule(
        &mut self,
        options: UpdateScheduleOptions,
    ) -> Result<Value, ControlClientError> {
        let output_scope = options.scope.clone();
        let output_command_id = options.command_id.clone();
        let output_schedule_id = options.schedule_id.clone();
        let response = self
            .control
            .update_schedule(self.request(pb::UpdateScheduleRequest {
                scope: Some(options.scope),
                schedule_id: options.schedule_id,
                expected_revision: options.expected_revision,
                workflow_id: options.workflow_id,
                target: Some(options.target),
                spec_json: json_bytes(&options.spec)?,
                command_id: options.command_id,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.UpdateSchedule"),
                    &error,
                    Self::schedule_receipt_query(
                        &output_schedule_id,
                        &output_command_id,
                        pb::ScheduleReceiptKind::Write,
                    ),
                )
            })?
            .into_inner();
        Ok(Self::schedule_mutation_output(
            &output_scope,
            Some(options.expected_revision),
            &output_command_id,
            &to_json(response)?,
        ))
    }

    pub async fn change_schedule_state(
        &mut self,
        scope: pb::Scope,
        schedule_id: String,
        expected_revision: u64,
        command_id: String,
        action: ScheduleStateAction,
        catch_up_count: Option<u32>,
    ) -> Result<Value, ControlClientError> {
        let output_scope = scope.clone();
        let output_command_id = command_id.clone();
        let output_schedule_id = schedule_id.clone();
        let request = self.request(pb::ChangeScheduleStateRequest {
            scope: Some(scope),
            schedule_id,
            expected_revision,
            command_id,
            catch_up_mode: if catch_up_count.is_some() {
                pb::ScheduleCatchUpMode::Bounded as i32
            } else {
                pb::ScheduleCatchUpMode::Skip as i32
            },
            catch_up_count: catch_up_count.unwrap_or_default(),
        })?;
        let response = match action {
            ScheduleStateAction::Pause => self.control.pause_schedule(request).await,
            ScheduleStateAction::Resume => self.control.resume_schedule(request).await,
            ScheduleStateAction::Delete => self.control.delete_schedule(request).await,
        }
        .map_err(|error| {
            let operation = match action {
                ScheduleStateAction::Pause => {
                    RpcOperation::mutation("ControlService.PauseSchedule")
                }
                ScheduleStateAction::Resume => {
                    RpcOperation::mutation("ControlService.ResumeSchedule")
                }
                ScheduleStateAction::Delete => {
                    RpcOperation::mutation("ControlService.DeleteSchedule")
                }
            };
            ControlClientError::rpc_with_receipt_query(
                operation,
                &error,
                Self::schedule_receipt_query(
                    &output_schedule_id,
                    &output_command_id,
                    pb::ScheduleReceiptKind::Write,
                ),
            )
        })?
        .into_inner();
        Ok(Self::schedule_mutation_output(
            &output_scope,
            Some(expected_revision),
            &output_command_id,
            &to_json(response)?,
        ))
    }

    pub async fn trigger_schedule(
        &mut self,
        scope: pb::Scope,
        schedule_id: String,
        trigger_id: String,
        command_id: String,
        expected_revision: u64,
    ) -> Result<Value, ControlClientError> {
        let output_scope = scope.clone();
        let output_command_id = command_id.clone();
        let output_schedule_id = schedule_id.clone();
        let response = self
            .control
            .trigger_schedule(self.request(pb::TriggerScheduleRequest {
                scope: Some(scope),
                schedule_id,
                trigger_id,
                command_id,
                expected_revision: Some(expected_revision),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.TriggerSchedule"),
                    &error,
                    Self::schedule_receipt_query(
                        &output_schedule_id,
                        &output_command_id,
                        pb::ScheduleReceiptKind::Occurrences,
                    ),
                )
            })?
            .into_inner();
        Ok(Self::schedule_mutation_output(
            &output_scope,
            Some(expected_revision),
            &output_command_id,
            &to_json(response)?,
        ))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "A schedule backfill maps one-to-one onto the command flags, so the scope, schedule, window, limit, revision, and command identity stay explicit."
    )]
    pub async fn backfill_schedule(
        &mut self,
        scope: pb::Scope,
        schedule_id: String,
        from: String,
        to: String,
        max_occurrences: u32,
        expected_revision: u64,
        command_id: String,
    ) -> Result<Value, ControlClientError> {
        let output_scope = scope.clone();
        let output_command_id = command_id.clone();
        let output_schedule_id = schedule_id.clone();
        let response = self
            .control
            .backfill_schedule(self.request(pb::BackfillScheduleRequest {
                scope: Some(scope),
                schedule_id,
                from,
                to,
                max_occurrences: max_occurrences.clamp(1, 1_000),
                command_id,
                expected_revision,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.BackfillSchedule"),
                    &error,
                    Self::schedule_receipt_query(
                        &output_schedule_id,
                        &output_command_id,
                        pb::ScheduleReceiptKind::Occurrences,
                    ),
                )
            })?
            .into_inner();
        Ok(Self::schedule_mutation_output(
            &output_scope,
            Some(expected_revision),
            &output_command_id,
            &to_json(response)?,
        ))
    }

    pub async fn schedule_receipt(
        &mut self,
        scope: pb::Scope,
        schedule_id: String,
        command_id: String,
        receipt_kind: pb::ScheduleReceiptKind,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_schedule_receipt(self.request(pb::GetScheduleReceiptRequest {
                scope: Some(scope),
                schedule_id,
                command_id,
                receipt_kind: receipt_kind as i32,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.GetScheduleReceipt"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    fn schedule_receipt_query(
        schedule_id: &str,
        command_id: &str,
        receipt_kind: pb::ScheduleReceiptKind,
    ) -> String {
        let quote = |value: &str| format!("'{}'", value.replace('\'', "'\\''"));
        let kind = match receipt_kind {
            pb::ScheduleReceiptKind::Write => "write",
            pb::ScheduleReceiptKind::Occurrences => "occurrences",
            pb::ScheduleReceiptKind::Unspecified => "unspecified",
        };
        format!(
            "flektorctl schedule receipt {} --command-id {} --kind {}",
            quote(schedule_id),
            quote(command_id),
            kind,
        )
    }

    pub async fn get_execution(
        &mut self,
        scope: pb::Scope,
        execution_id: String,
        run_id: String,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_execution(self.request(pb::GetExecutionRequest {
                scope: Some(scope),
                execution: Some(pb::ExecutionRef {
                    execution_id,
                    run_id,
                }),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.GetExecution"), &error)
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn execution_trace(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_execution_trace(self.request(pb::GetExecutionTraceRequest {
                scope: Some(scope),
                execution: Some(execution),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.GetExecutionTrace"),
                    &error,
                )
            })?
            .into_inner();
        serde_json::from_str(&response.trace_json).map_err(|_| ControlClientError::Serialization)
    }

    pub async fn explain_readiness(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        node_id: Option<String>,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .explain_readiness(self.request(pb::ExplainReadinessRequest {
                scope: Some(scope),
                execution: Some(execution),
                node_id: node_id.unwrap_or_default(),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.ExplainReadiness"),
                    &error,
                )
            })?
            .into_inner();
        serde_json::from_str(&response.readiness_json)
            .map_err(|_| ControlClientError::Serialization)
    }

    pub async fn set_execution_capture(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        outputs_enabled: bool,
        expected_revision: i64,
        command_id: String,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .set_capture(self.request(pb::SetCaptureRequest {
                scope: Some(scope),
                execution: Some(execution),
                outputs_enabled,
                expected_revision,
                command_id,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::mutation("ControlService.SetCapture"), &error)
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn explain_execution(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        node_id: Option<String>,
    ) -> Result<Value, ControlClientError> {
        let detail = self
            .control
            .get_execution(self.request(pb::GetExecutionRequest {
                scope: Some(scope.clone()),
                execution: Some(execution.clone()),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.GetExecution"), &error)
            })?
            .into_inner();
        let view: Value = serde_json::from_slice(&detail.redacted_view_json)
            .map_err(|_| ControlClientError::Serialization)?;
        let trace = self
            .execution_trace(scope.clone(), execution.clone())
            .await?;
        let timeline = self
            .list_timeline(
                scope.clone(),
                execution.execution_id.clone(),
                execution.run_id.clone(),
                false,
            )
            .await?;
        let readiness = self.explain_readiness(scope, execution, node_id).await?;
        let nodes = trace
            .get("nodes")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let failed_nodes = nodes
            .iter()
            .filter(|node| node.get("status").and_then(Value::as_str) == Some("failed"))
            .cloned()
            .collect::<Vec<_>>();
        let skipped_nodes = nodes
            .iter()
            .filter(|node| node.get("status").and_then(Value::as_str) == Some("skipped"))
            .cloned()
            .collect::<Vec<_>>();
        let compensated_nodes = nodes
            .iter()
            .filter(|node| node.get("status").and_then(Value::as_str) == Some("compensated"))
            .cloned()
            .collect::<Vec<_>>();
        Ok(json!({
            "execution": detail.summary.map(to_json).transpose()?,
            "terminal": {
                "status": view.get("status"),
                "error": view.get("terminationError"),
                "traceId": trace.get("traceId"),
            },
            "failedNodes": failed_nodes,
            "skippedNodes": skipped_nodes,
            "compensatedNodes": compensated_nodes,
            "trace": trace,
            "timeline": timeline,
            "readiness": readiness,
        }))
    }

    /// Reads every page of the timeline.
    pub async fn list_timeline(
        &mut self,
        scope: pb::Scope,
        execution_id: String,
        run_id: String,
        reverse: bool,
    ) -> Result<Value, ControlClientError> {
        let mut entries = Vec::new();
        let mut token = String::new();
        loop {
            let mut page = self
                .list_timeline_page(
                    scope.clone(),
                    execution_id.clone(),
                    run_id.clone(),
                    1_000,
                    token.clone(),
                    false,
                )
                .await?;
            if let Some(Value::Array(page_entries)) = page.get_mut("entries").map(Value::take) {
                entries.extend(page_entries);
            }
            let next = page
                .get("nextPageToken")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if next.is_empty() || next == token {
                if reverse {
                    entries.reverse();
                }
                return Ok(json!({
                    "entries": entries,
                    "nextPageToken": "",
                    "availableFrom": page.get("availableFrom"),
                }));
            }
            next.clone_into(&mut token);
        }
    }

    pub async fn list_timeline_page(
        &mut self,
        scope: pb::Scope,
        execution_id: String,
        run_id: String,
        page_size: u32,
        page_token: String,
        reverse: bool,
    ) -> Result<Value, ControlClientError> {
        let mut response = self
            .control
            .list_timeline(self.request(pb::ListTimelineRequest {
                scope: Some(scope),
                execution: Some(pb::ExecutionRef {
                    execution_id,
                    run_id,
                }),
                page_size: page_size.clamp(1, CONTROL_PAGE),
                page_token,
                node_ids: Vec::new(),
                event_kinds: Vec::new(),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.ListTimeline"), &error)
            })?
            .into_inner();
        if reverse {
            response.entries.reverse();
        }
        to_json(response)
    }

    /// Opens the event stream. The caller reads each event as it arrives.
    pub async fn watch_events(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        after_cursor: u64,
    ) -> Result<EventStream, ControlClientError> {
        let events = self
            .control
            .watch_execution(self.open_request(pb::WatchExecutionRequest {
                scope: Some(scope),
                execution: Some(execution),
                after_cursor,
                node_ids: Vec::new(),
                event_kinds: Vec::new(),
            })?)
            .await
            .map_err(|error| ControlClientError::rpc(EventStream::OPERATION, &error))?
            .into_inner();
        Ok(EventStream { events })
    }

    pub async fn validate_graph(
        &mut self,
        scope: pb::Scope,
        request_id: String,
        document: Value,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .validate_graph_workflow(self.request(pb::ValidateGraphWorkflowRequest {
                scope: Some(scope),
                request_id,
                document_json: json_bytes(&document)?,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.ValidateGraphWorkflow"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn preview_reset(
        &mut self,
        scope: pb::Scope,
        execution_id: String,
        run_id: String,
        up_to_sequence: u64,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .preview_reset(self.request(pb::PreviewResetRequest {
                scope: Some(scope),
                execution: Some(pb::ExecutionRef {
                    execution_id,
                    run_id,
                }),
                up_to_sequence,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.PreviewReset"), &error)
            })?
            .into_inner();
        preview_result(&decode_json(&response.preview_json)?, up_to_sequence)
    }

    pub async fn reset_to_point(
        &mut self,
        mut request: pb::ResetToPointRequest,
    ) -> Result<Value, ControlClientError> {
        if request.command_id.is_empty() {
            request.command_id = format!("reset-{}", Uuid::new_v4());
        }
        if request.reason.is_empty() {
            request.reason = "flektorctl reset".into();
        }
        let execution_id = request
            .execution
            .as_ref()
            .map_or_else(String::new, |execution| execution.execution_id.clone());
        let receipt_query = format!(
            "flektorctl execution receipt {execution_id} {}",
            request.command_id
        );
        let response = self
            .control
            .reset_to_point(self.request(request)?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.ResetToPoint"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn preview_restart(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        up_to_sequence: u64,
        target_definition: Option<Value>,
        target_version: Option<String>,
    ) -> Result<Value, ControlClientError> {
        let target_definition_json = target_definition
            .as_ref()
            .map(json_bytes)
            .transpose()?
            .unwrap_or_default();
        let response = self
            .control
            .preview_restart(self.request(pb::PreviewRestartRequest {
                scope: Some(scope),
                execution: Some(execution),
                up_to_sequence,
                target_definition_json,
                target_version: target_version.unwrap_or_default(),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.PreviewRestart"), &error)
            })?
            .into_inner();
        preview_result(&decode_json(&response.preview_json)?, up_to_sequence)
    }

    pub async fn restart_as_new(
        &mut self,
        mut request: pb::RestartAsNewRequest,
    ) -> Result<Value, ControlClientError> {
        if request.command_id.is_empty() {
            request.command_id = format!("restart-{}", Uuid::new_v4());
        }
        if request.reason.is_empty() {
            request.reason = "flektorctl restart-as-new".into();
        }
        let execution_id = request
            .execution
            .as_ref()
            .map_or_else(String::new, |execution| execution.execution_id.clone());
        let receipt_query = format!(
            "flektorctl execution receipt {execution_id} {}",
            request.command_id
        );
        let response = self
            .control
            .restart_as_new(self.request(request)?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.RestartAsNew"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn export_replay(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .export_replay(self.request(pb::ExportReplayRequest {
                scope: Some(scope),
                execution: Some(execution),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.ExportReplay"), &error)
            })?
            .into_inner();
        Ok(json!({
            "replay": decode_json(&response.replay_json)?,
            "historyComplete": response.history_complete,
            "exportedAt": response.exported_at,
        }))
    }

    pub async fn publish_event(
        &mut self,
        scope: pb::Scope,
        event_id: String,
        event_name: String,
        correlation_key: String,
        payload: Value,
        occurred_at: Option<String>,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .publish_event(self.request(pb::PublishEventRequest {
                scope: Some(scope),
                event_id,
                event_name,
                correlation_key,
                payload_json: json_bytes(&payload)?,
                occurred_at: occurred_at.unwrap_or_default(),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::mutation("ControlService.PublishEvent"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn pending_status(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_pending_execution_status(self.request(pb::GetPendingExecutionStatusRequest {
                scope: Some(scope),
                execution: Some(execution),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.GetPendingExecutionStatus"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn list_human_tasks(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .list_human_tasks(self.request(pb::ListHumanTasksRequest {
                scope: Some(scope),
                execution: Some(execution),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(RpcOperation::read("ControlService.ListHumanTasks"), &error)
            })?
            .into_inner();
        let tasks: Value = serde_json::from_slice(&response.tasks_json)
            .map_err(|_| ControlClientError::Serialization)?;
        Ok(serde_json::json!({ "tasks": tasks }))
    }

    pub async fn hold_pending_gate(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        gate_id: String,
        reason: String,
        expected_revision: u64,
        idempotency_key: Option<String>,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .hold_pending_gate(self.request(pb::HoldPendingGateRequest {
                scope: Some(scope),
                execution: Some(execution),
                gate_id,
                reason,
                expected_revision,
                idempotency_key:
                    idempotency_key.unwrap_or_else(|| format!("hold-{}", Uuid::new_v4())),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::mutation("ControlService.HoldPendingGate"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn release_pending_gate(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        gate_id: String,
        expected_revision: u64,
        idempotency_key: Option<String>,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .release_pending_gate(self.request(pb::ReleasePendingGateRequest {
                scope: Some(scope),
                execution: Some(execution),
                gate_id,
                expected_revision,
                idempotency_key:
                    idempotency_key.unwrap_or_else(|| format!("release-{}", Uuid::new_v4())),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::mutation("ControlService.ReleasePendingGate"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn start_node_test(
        &mut self,
        request: pb::StartNodeTestRequest,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .start_node_test(self.request(request)?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::mutation("ControlService.StartNodeTest"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn submit_control_action(
        &mut self,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        action: pb::ControlAction,
        reason: Option<String>,
        expected_revision: i64,
        command_id: Option<String>,
    ) -> Result<Value, ControlClientError> {
        let command_id = command_id.unwrap_or_else(|| format!("control-{}", Uuid::new_v4()));
        let receipt_query = format!(
            "flektorctl execution receipt {} {command_id}",
            execution.execution_id
        );
        let response = self
            .control
            .submit_control(self.request(pb::SubmitControlRequest {
                scope: Some(scope),
                execution: Some(execution),
                command_id,
                expected_revision,
                reason: reason.unwrap_or_else(|| "flektorctl".into()),
                action: Some(action),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.SubmitControl"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn get_receipt(
        &mut self,
        scope: pb::Scope,
        execution_id: String,
        run_id: String,
        command_id: String,
    ) -> Result<Value, ControlClientError> {
        let response = self
            .control
            .get_control_receipt(self.request(pb::GetControlReceiptRequest {
                scope: Some(scope),
                execution: Some(pb::ExecutionRef {
                    execution_id,
                    run_id,
                }),
                command_id,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::read("ControlService.GetControlReceipt"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn register_graph(
        &mut self,
        scope: pb::Scope,
        request_id: String,
        idempotency_key: String,
        workflow_id: String,
        workflow_version: String,
        definition: Value,
    ) -> Result<Value, ControlClientError> {
        let digest =
            digest_json(&definition).map_err(|_| ControlClientError::InvalidWorkflowDigest)?;
        let response = self
            .control
            .register_graph_workflow(self.request(pb::RegisterGraphWorkflowRequest {
                scope: Some(scope),
                request_id,
                idempotency_key,
                workflow_id,
                workflow_version,
                document_json: json_bytes(&definition)?,
                digest,
                source_ref_json: Vec::new(),
                event_catalog_digest: String::new(),
                migration_map_json: Vec::new(),
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc(
                    RpcOperation::mutation("ControlService.RegisterGraphWorkflow"),
                    &error,
                )
            })?
            .into_inner();
        to_json(response)
    }

    pub async fn register_code(
        &mut self,
        scope: pb::Scope,
        request_id: String,
        idempotency_key: String,
        workflow_id: String,
        workflow_version: String,
        definition: Value,
    ) -> Result<Value, ControlClientError> {
        #[cfg(feature = "code")]
        {
            let digest =
                digest_json(&definition).map_err(|_| ControlClientError::InvalidWorkflowDigest)?;
            let response = self
                .code
                .register_workflow(self.request(RegisterWorkflowRequest {
                    scope: Some(scope),
                    request_id,
                    idempotency_key,
                    workflow_id,
                    workflow_version,
                    manifest_json: json_bytes(&definition)?,
                    artifact_json: Vec::new(),
                    digest,
                    worker_id: String::new(),
                    source_ref_json: Vec::new(),
                })?)
                .await
                .map_err(|error| {
                    ControlClientError::rpc(
                        RpcOperation::mutation("CodeService.RegisterWorkflow"),
                        &error,
                    )
                })?
                .into_inner();
            to_json(response)
        }
        #[cfg(not(feature = "code"))]
        {
            let _ = (
                scope,
                request_id,
                idempotency_key,
                workflow_id,
                workflow_version,
                definition,
            );
            Err(ControlClientError::CodeUnavailable)
        }
    }

    /// Starts an execution. With `collect_result`, the result request is already open when the
    /// Host accepts the start, so a short execution cannot finish unseen.
    pub async fn start(
        &mut self,
        scope: pb::Scope,
        source: StartSource,
        input: &Value,
        execution_id: Option<String>,
        run_id: String,
        collect_result: bool,
    ) -> Result<StartedExecution, ControlClientError> {
        let execution_id = execution_id.unwrap_or_else(|| format!("execution-{}", Uuid::new_v4()));
        let run_id = if run_id.is_empty() {
            "run-0".to_owned()
        } else {
            run_id
        };
        let result = if collect_result {
            let request = self.open_request(pb::TakeExecutionResultRequest {
                scope: Some(scope.clone()),
                execution: Some(pb::ExecutionRef {
                    execution_id: execution_id.clone(),
                    run_id: run_id.clone(),
                }),
            })?;
            let mut client = self.control.clone();
            Some(tokio::spawn(async move {
                client.take_execution_result(request).await
            }))
        } else {
            None
        };
        let mut started = StartedExecution {
            submission: Value::Null,
            result,
        };
        let (workflow_json, workflow_id, version, tag) = match source {
            StartSource::Definition(definition) => (
                json_bytes(&definition)?,
                String::new(),
                String::new(),
                String::new(),
            ),
            StartSource::Registered {
                workflow_id,
                version,
                tag,
            } => (
                Vec::new(),
                workflow_id,
                version.unwrap_or_default(),
                tag.unwrap_or_default(),
            ),
        };
        let decisions = serde_json::to_value(FeatureDecisionSnapshot::empty())
            .map_err(|_| ControlClientError::Serialization)?;
        let response = self
            .control
            .start_execution(self.request(pb::StartExecutionRequest {
                collect_result,
                include_node_outputs: false,
                scope: Some(scope),
                request_id: format!("run-{}", Uuid::new_v4()),
                workflow_json,
                input_json: json_bytes(input)?,
                profile: None,
                registered_workflow_id: workflow_id,
                registered_workflow_version: version,
                registered_workflow_version_tag: tag,
                idempotency_key: format!("run-key-{}", Uuid::new_v4()),
                execution_id: execution_id.clone(),
                run_id,
                feature_decision_snapshot_json: json_bytes(&decisions)?,
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                timeout_ms: None,
            })?)
            .await
            .map_err(|error| {
                ControlClientError::rpc_with_receipt_query(
                    RpcOperation::mutation("ControlService.StartExecution"),
                    &error,
                    format!(
                        "flektorctl execution get {}",
                        Self::shell_quote(&execution_id)
                    ),
                )
            })?
            .into_inner();
        if response.execution.is_none() {
            return Err(ControlClientError::MissingExecution);
        }
        started.submission = to_json(response)?;
        Ok(started)
    }

    /// A request that must be answered within the response limit.
    fn request<T>(&self, message: T) -> Result<Request<T>, ControlClientError> {
        let mut request = self.open_request(message)?;
        request.set_timeout(self.limits.response);
        Ok(request)
    }

    /// A request that stays open for as long as the execution runs.
    fn open_request<T>(&self, message: T) -> Result<Request<T>, ControlClientError> {
        let mut request = Request::new(message);
        if let Some(token) = &self.token {
            let authorization = format!("Bearer {token}");
            let value =
                MetadataValue::try_from(authorization).map_err(|_| ControlClientError::Metadata)?;
            request.metadata_mut().insert("authorization", value);
        }
        Ok(request)
    }

    fn schedule_mutation_output(
        scope: &pb::Scope,
        expected_revision: Option<u64>,
        command_id: &str,
        receipt: &Value,
    ) -> Value {
        let observed_revision = receipt.get("revision").cloned().unwrap_or(Value::Null);
        let expected_revision = receipt
            .get("expectedRevision")
            .cloned()
            .filter(|value| !value.is_null())
            .or(expected_revision.map(Value::from))
            .unwrap_or(Value::Null);
        let principal = receipt
            .get("principal")
            .cloned()
            .filter(|value| !value.is_null())
            .unwrap_or(Value::Null);
        let principal_available = !principal.is_null();
        json!({
            "scope": {
                "organization": scope.organization,
                "project": scope.project,
                "environment": scope.environment,
            },
            "principal": principal,
            "principalAvailable": principal_available,
            "expectedRevision": expected_revision,
            "observedRevision": observed_revision,
            "commandId": command_id,
            "receipt": receipt,
        })
    }
}

fn json_bytes(value: &Value) -> Result<Vec<u8>, ControlClientError> {
    serde_json::to_vec(value).map_err(|_| ControlClientError::Serialization)
}

fn decode_json(bytes: &[u8]) -> Result<Value, ControlClientError> {
    serde_json::from_slice(bytes).map_err(|_| ControlClientError::Serialization)
}

fn preview_result(preview: &Value, up_to_sequence: u64) -> Result<Value, ControlClientError> {
    let mut result = serde_json::Map::new();
    result.insert("preview".into(), preview.clone());
    result.insert("upToSequence".into(), Value::from(up_to_sequence));
    if let Some(object) = preview.as_object() {
        for key in ["previewDigest", "previewExpiresAt"] {
            if let Some(value) = object.get(key) {
                result.insert(key.into(), value.clone());
            }
        }
    }
    Ok(Value::Object(result))
}

fn to_json<T: serde::Serialize>(value: T) -> Result<Value, ControlClientError> {
    let value = serde_json::to_value(value).map_err(|_| ControlClientError::Serialization)?;
    Ok(camelize_json(value))
}

fn camelize_json(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .into_iter()
                .map(|(key, value)| (snake_to_camel(&key), camelize_json(value)))
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(camelize_json).collect()),
        other => other,
    }
}

fn snake_to_camel(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    let mut uppercase = false;
    for character in value.chars() {
        if character == '_' {
            uppercase = true;
        } else if uppercase {
            output.extend(character.to_uppercase());
            uppercase = false;
        } else {
            output.push(character);
        }
    }
    output
}

fn trace_has_id(trace: &Value, expected: &str) -> bool {
    trace.get("traceId").and_then(Value::as_str) == Some(expected)
}

#[cfg(test)]
mod tests {
    use super::pb;
    use super::trace_has_id;
    use crate::client::{ControlClient, preview_result};

    use serde_json::json;

    #[test]
    fn preview_commit_fields_are_promoted_for_copy_paste() {
        let value = preview_result(
            &json!({
                "previewDigest": "sha256:abc",
                "previewExpiresAt": "2030-01-01T00:00:00Z",
            }),
            12,
        )
        .expect("preview");
        assert_eq!(value["previewDigest"], "sha256:abc");
        assert_eq!(value["previewExpiresAt"], "2030-01-01T00:00:00Z");
        assert_eq!(value["upToSequence"], 12);
    }

    #[test]
    fn trace_id_query_matches_only_the_requested_trace() {
        // Arrange
        let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
        let matching = json!({"traceId": trace_id});
        let different = json!({"traceId": "00f067aa0ba902b7"});
        let missing = json!({"nodes": []});

        // Act and assert
        assert!(trace_has_id(&matching, trace_id));
        assert!(!trace_has_id(&different, trace_id));
        assert!(!trace_has_id(&missing, trace_id));
    }

    #[test]
    fn migration_receipt_recovery_command_quotes_both_identifiers() {
        // Arrange
        let execution_id = "execution 'one'";
        let command_id = "migration 'one'";

        // Act
        let query = ControlClient::migration_receipt_query(execution_id, command_id);

        // Assert
        assert_eq!(
            query,
            "flektorctl execution migrate receipt --execution-id 'execution '\\''one'\\''' --command-id 'migration '\\''one'\\'''"
        );
    }

    #[test]
    fn schedule_receipt_recovery_command_quotes_both_identifiers() {
        // Arrange
        let schedule_id = "nightly 'west'";
        let command_id = "schedule '42'";

        // Act
        let query = ControlClient::schedule_receipt_query(
            schedule_id,
            command_id,
            pb::ScheduleReceiptKind::Occurrences,
        );

        // Assert
        assert_eq!(
            query,
            "flektorctl schedule receipt 'nightly '\\''west'\\''' --command-id 'schedule '\\''42'\\''' --kind occurrences"
        );
    }

    #[test]
    fn batch_recovery_receipt_lookup_quotes_command_id() {
        // Arrange
        let command_id = "batch 'command";

        // Act
        let query = ControlClient::batch_status_query(command_id);

        // Assert
        assert_eq!(
            query,
            "flektorctl execution batch status --command-id 'batch '\\''command'"
        );
    }
}

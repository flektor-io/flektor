use std::collections::BTreeMap;
use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::host_status::deserialize_u64;
use super::protobuf_integer;
use super::{
    BatchOperations, ExecutionHandle, ExecutionRef, Executions, FlektorError, MigrationBlocker,
    Scope, Worker, from_value,
};
use flektor_contracts::domain::state::HumanTaskView;
use flektor_contracts::domain::utils::CanonicalJson;
use flektor_host::protocol_impl::flektor_control_v1 as pb;

const SIGNAL_METHOD: &str = "/flektor.control.v1.ControlService/SendSignal";
const QUERY_METHOD: &str = "/flektor.control.v1.ControlService/QueryExecution";
const UPDATE_METHOD: &str = "/flektor.control.v1.ControlService/SubmitUpdate";
const UPDATE_RESULT_METHOD: &str = "/flektor.control.v1.ControlService/GetUpdateResult";
const SETTLE_PROMISE_METHOD: &str = "/flektor.control.v1.ControlService/SettlePromise";
const GET_PROMISE_METHOD: &str = "/flektor.control.v1.ControlService/GetPromise";
const LIST_HUMAN_TASKS_METHOD: &str = "/flektor.control.v1.ControlService/ListHumanTasks";
const JSON_CONTENT_TYPE: &str = "application/json";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
#[non_exhaustive]
/// Operation requested for each execution in a batch.
#[allow(missing_docs)]
pub enum BatchAction {
    RerunFromFailedNode,
    RestartAsNew,
    Migrate { target_version: String },
    Cancel { reason: String },
    Terminate { reason: String },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Lifecycle state of a batch command.
#[allow(missing_docs)]
pub enum BatchState {
    Running,
    Paused,
    Tripped,
    Completed,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Result state for one execution processed by a batch.
#[allow(missing_docs)]
pub enum BatchItemOutcome {
    Pending,
    Processing,
    Restarted,
    Migrated,
    Cancelled,
    Terminated,
    Blocked,
    Skipped,
    Conflict,
    Ineligible,
    Failed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Lifecycle command applied to a batch.
#[allow(missing_docs)]
pub enum BatchControlAction {
    Pause,
    Resume,
    Cancel,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Optional time bounds used to select workflow executions.
#[allow(missing_docs)]
pub struct BatchTimeRange {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Filters used to select executions for a batch operation.
#[allow(missing_docs)]
pub struct BatchSelector {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    #[serde(
        default,
        alias = "pinnedWorkflowVersion",
        skip_serializing_if = "Option::is_none"
    )]
    pub pinned_workflow_version: Option<String>,
    #[serde(
        default,
        alias = "pinnedBuildId",
        skip_serializing_if = "Option::is_none"
    )]
    pub pinned_build_id: Option<String>,
    #[serde(default)]
    pub statuses: Vec<String>,
    #[serde(default)]
    pub error_codes: Vec<String>,
    #[serde(default)]
    pub error_classes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<BatchTimeRange>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Request to preview a bounded batch operation.
#[allow(missing_docs)]
pub struct PreviewBatchRequest {
    pub selector: BatchSelector,
    pub action: BatchAction,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub command_id: Option<String>,
    #[serde(default = "default_batch_page_size")]
    pub page_size: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Execution eligibility and planned action returned by a batch preview.
#[allow(missing_docs)]
pub struct BatchItem {
    pub execution: ExecutionRef,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_i64")]
    pub observed_revision: i64,
    pub eligible: bool,
    pub reason: String,
    pub action: String,
    #[serde(default)]
    pub warnings: Vec<BatchWarning>,
    #[serde(default)]
    pub migration_receipt_id: String,
    #[serde(default)]
    pub plan_class: String,
    #[serde(default)]
    pub blockers: Vec<MigrationBlocker>,
    #[serde(default)]
    pub unblocks_at: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Non-fatal warning associated with a batch preview item.
#[allow(missing_docs)]
pub struct BatchWarning {
    pub kind: String,
    pub path: String,
    pub node: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Preview identity, counts, items, and pagination cursor.
#[allow(missing_docs)]
pub struct BatchPreview {
    pub preview_id: String,
    pub preview_digest: String,
    pub expires_at: String,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub total: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub eligible: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub ineligible: u64,
    #[serde(default)]
    pub items: Vec<BatchItem>,
    #[serde(default)]
    pub next_cursor: String,
    #[serde(default)]
    pub visibility_lag_exceeded: bool,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64_map")]
    pub by_plan_class: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Request to apply a previously validated batch preview.
#[allow(missing_docs)]
pub struct ApplyBatchRequest {
    pub preview_id: String,
    pub preview_digest: String,
    #[serde(default)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Request to retrieve a batch by id or command id.
#[allow(missing_docs)]
pub struct GetBatchRequest {
    #[serde(default)]
    pub batch_id: Option<String>,
    #[serde(default)]
    pub command_id: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default = "default_batch_page_size")]
    pub page_size: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Revision-checked request to pause, resume, or cancel a batch.
#[allow(missing_docs)]
pub struct BatchControlRequest {
    pub batch_id: String,
    pub expected_revision: u64,
    #[serde(default)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Current durable state and progress counters for a batch.
#[allow(missing_docs)]
pub struct BatchReceipt {
    pub scope: Scope,
    pub batch_id: String,
    pub command_id: String,
    pub principal: String,
    pub selector: BatchSelector,
    pub preview_id: String,
    pub preview_digest: String,
    pub action: BatchAction,
    pub state: BatchState,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub total: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub eligible: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub restarted: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub skipped: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub conflicts: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub ineligible: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub failed: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub consecutive_failures: u64,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_u64")]
    pub revision: u64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub deadline_at: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Receipt for a batch command and its resulting batch state.
#[allow(missing_docs)]
pub struct BatchCommandReceipt {
    pub command_id: String,
    pub batch: BatchReceipt,
    pub duplicate: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// One page of batch results and its next cursor.
#[allow(missing_docs)]
pub struct BatchPage {
    pub batch: BatchReceipt,
    #[serde(default)]
    pub items: Vec<BatchResultItem>,
    #[serde(default)]
    pub next_cursor: String,
    #[serde(default)]
    pub command_receipt: Option<BatchCommandReceipt>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Outcome and diagnostics for one processed batch item.
#[allow(missing_docs)]
pub struct BatchResultItem {
    pub preview: BatchItem,
    pub command_id: String,
    pub outcome: BatchItemOutcome,
    pub error_code: String,
    #[serde(default)]
    pub migration_receipt_id: String,
    #[serde(default)]
    pub blocker_codes: Vec<String>,
    #[serde(default)]
    pub unblocks_at: String,
}

const fn default_batch_page_size() -> u32 {
    50
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
/// Idempotency key and deadline for a signal or update request.
#[allow(missing_docs)]
pub struct MessageOptions {
    pub idempotency_key: Option<String>,
    pub deadline: Option<Duration>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
/// Deadline for a workflow query request.
#[allow(missing_docs)]
pub struct QueryOptions {
    pub deadline: Option<Duration>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Acknowledgment and revision returned for a signal request.
#[allow(missing_docs)]
pub struct SignalReceipt {
    #[serde(skip)]
    pub idempotency_key: String,
    pub signal_id: String,
    pub accepted: bool,
    pub duplicate: bool,
    #[serde(deserialize_with = "deserialize_u64")]
    pub sequence: u64,
    pub accepted_at: String,
    #[serde(deserialize_with = "deserialize_u64")]
    pub revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
/// Query payload together with its observed revision and consistency.
#[allow(missing_docs)]
pub struct QueryResult<T> {
    pub payload: T,
    pub observed_revision: u64,
    pub consistency: QueryConsistency,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
/// Consistency level reported for a query result.
#[allow(missing_docs)]
pub enum QueryConsistency {
    Unspecified,
    SnapshotCommitted,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Acknowledgment and state returned for an update request.
#[allow(missing_docs)]
pub struct UpdateReceipt {
    #[serde(skip)]
    pub idempotency_key: String,
    pub update_id: String,
    pub state: UpdateState,
    pub duplicate: bool,
    pub accepted_at: String,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Final state, output, or error for an update request.
#[allow(missing_docs)]
pub struct UpdateResult<T = Value> {
    pub update_id: String,
    pub state: UpdateState,
    pub output: Option<T>,
    pub error: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
/// Lifecycle state of a workflow promise.
#[allow(missing_docs)]
pub enum PromiseStatus {
    Unspecified,
    Pending,
    Resolved,
    Rejected,
    Expired,
    Cancelled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Stable code and message for a rejected promise.
#[allow(missing_docs)]
pub struct PromiseError {
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Reference to a named promise in one execution.
#[allow(missing_docs)]
pub struct PromiseRef {
    pub execution: ExecutionRef,
    pub name: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
/// Acknowledgment for creating or settling a promise.
#[allow(missing_docs)]
pub struct PromiseReceipt {
    pub promise: PromiseRef,
    pub idempotency_key: String,
    pub duplicate: bool,
    pub state: PromiseStatus,
    pub waiter_count: u32,
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Current promise state, value, error, and lifetime.
#[allow(missing_docs)]
pub struct PromiseView {
    pub promise: PromiseRef,
    pub state: PromiseStatus,
    pub created_at: String,
    pub expires_at: Option<String>,
    pub value: Option<Value>,
    pub error: Option<PromiseError>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[non_exhaustive]
/// Lifecycle state reported for a workflow update.
#[allow(missing_docs)]
pub enum UpdateState {
    Unspecified,
    Accepted,
    Completed,
    Failed,
    Rejected,
}

impl MessageOptions {
    fn key(&self, prefix: &str) -> String {
        self.idempotency_key
            .clone()
            .unwrap_or_else(|| format!("flektor-rust-sdk-{prefix}-{}", Uuid::new_v4()))
    }

    fn deadline_ms(&self) -> Result<u64, FlektorError> {
        Self::duration_ms(self.deadline)
    }

    fn duration_ms(deadline: Option<Duration>) -> Result<u64, FlektorError> {
        deadline
            .map(|value| {
                u64::try_from(value.as_millis()).map_err(|_| {
                    FlektorError::InvalidWorkflowDefinition(
                        "message deadline exceeds the supported range".into(),
                    )
                })
            })
            .transpose()
            .map(|value| value.unwrap_or_default())
    }
}

impl QueryOptions {
    fn deadline_ms(&self) -> Result<u64, FlektorError> {
        MessageOptions::duration_ms(self.deadline)
    }
}

/// Reads protobuf JSON enums, which are written as their name or as their number.
struct ProtoEnum;

impl ProtoEnum {
    fn number(value: &Value, from_name: fn(&str) -> Option<i32>) -> Option<i64> {
        value
            .as_i64()
            .or_else(|| from_name(value.as_str()?).map(i64::from))
    }

    fn update_state(name: &str) -> Option<i32> {
        pb::UpdateState::from_str_name(name).map(|known| known as i32)
    }
}

impl UpdateState {
    fn from_wire(value: i64) -> Result<Self, FlektorError> {
        match value {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::Accepted),
            2 => Ok(Self::Completed),
            3 => Ok(Self::Failed),
            4 => Ok(Self::Rejected),
            _ => Err(FlektorError::MissingResponse("valid update state")),
        }
    }
}

impl PromiseStatus {
    fn from_wire(value: &Value) -> Result<Self, FlektorError> {
        match value {
            Value::Number(number) => match number.as_i64() {
                Some(0) => Ok(Self::Unspecified),
                Some(1) => Ok(Self::Pending),
                Some(2) => Ok(Self::Resolved),
                Some(3) => Ok(Self::Rejected),
                Some(4) => Ok(Self::Expired),
                Some(5) => Ok(Self::Cancelled),
                _ => Err(FlektorError::MissingResponse("valid promise state")),
            },
            Value::String(value) => match value
                .to_ascii_lowercase()
                .strip_prefix("promise_status_")
                .unwrap_or(value)
                .to_ascii_lowercase()
                .as_str()
            {
                "unspecified" => Ok(Self::Unspecified),
                "pending" => Ok(Self::Pending),
                "resolved" => Ok(Self::Resolved),
                "rejected" => Ok(Self::Rejected),
                "expired" => Ok(Self::Expired),
                "cancelled" => Ok(Self::Cancelled),
                _ => Err(FlektorError::MissingResponse("valid promise state")),
            },
            _ => Err(FlektorError::MissingResponse("valid promise state")),
        }
    }
}

impl QueryConsistency {
    fn from_wire(value: i64) -> Result<Self, FlektorError> {
        match value {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::SnapshotCommitted),
            _ => Err(FlektorError::MissingResponse("valid query consistency")),
        }
    }
}

impl BatchOperations<'_> {
    /// Validates a batch selector and returns an expiring preview of its planned actions.
    pub async fn preview(
        &self,
        request: PreviewBatchRequest,
    ) -> Result<BatchPreview, FlektorError> {
        let command_id = request
            .command_id
            .unwrap_or_else(|| format!("batch-preview-{}", Uuid::new_v4()));
        let mut payload = json!({
            "scope": self.worker.scope,
            "selector": request.selector,
            "action": request.action,
            "commandId": command_id,
            "pageSize": request.page_size.clamp(1, 200),
        });
        if let Some(cursor) = request.cursor {
            payload["cursor"] = json!(cursor);
        }
        let response = self
            .worker
            .call("/flektor.control.v1.ControlService/PreviewBatch", payload)
            .await?;
        serde_json::from_value(response).map_err(FlektorError::from)
    }

    /// Applies a preview with its id and digest as the concurrency check.
    pub async fn apply(
        &self,
        request: ApplyBatchRequest,
    ) -> Result<BatchCommandReceipt, FlektorError> {
        let command_id = request
            .command_id
            .unwrap_or_else(|| format!("batch-{}", Uuid::new_v4()));
        let response = self
            .worker
            .call(
                "/flektor.control.v1.ControlService/ApplyBatch",
                json!({
                    "scope": self.worker.scope,
                    "previewId": request.preview_id,
                    "previewDigest": request.preview_digest,
                    "commandId": command_id,
                }),
            )
            .await?;
        serde_json::from_value(response).map_err(FlektorError::from)
    }

    /// Retrieves batch state and one page of item results.
    pub async fn get(&self, request: GetBatchRequest) -> Result<BatchPage, FlektorError> {
        if request.batch_id.is_some() == request.command_id.is_some() {
            return Err(FlektorError::InvalidWorkflowDefinition(
                "batch get requires exactly one batch_id or command_id".into(),
            ));
        }
        let response = self
            .worker
            .call(
                "/flektor.control.v1.ControlService/GetBatch",
                json!({
                    "scope": self.worker.scope,
                    "batchId": request.batch_id,
                    "commandId": request.command_id,
                    "cursor": request.cursor.unwrap_or_default(),
                    "pageSize": request.page_size.clamp(1, 200),
                }),
            )
            .await?;
        serde_json::from_value(response).map_err(FlektorError::from)
    }

    /// Pauses a running batch at the expected revision.
    pub async fn pause(
        &self,
        request: BatchControlRequest,
    ) -> Result<BatchCommandReceipt, FlektorError> {
        self.control(request, BatchControlAction::Pause).await
    }

    /// Resumes a paused batch at the expected revision.
    pub async fn resume(
        &self,
        request: BatchControlRequest,
    ) -> Result<BatchCommandReceipt, FlektorError> {
        self.control(request, BatchControlAction::Resume).await
    }

    /// Cancels a batch at the expected revision.
    pub async fn cancel(
        &self,
        request: BatchControlRequest,
    ) -> Result<BatchCommandReceipt, FlektorError> {
        self.control(request, BatchControlAction::Cancel).await
    }

    async fn control(
        &self,
        request: BatchControlRequest,
        action: BatchControlAction,
    ) -> Result<BatchCommandReceipt, FlektorError> {
        let command_id = request
            .command_id
            .unwrap_or_else(|| format!("batch-{}", Uuid::new_v4()));
        let method = match action {
            BatchControlAction::Pause => "/flektor.control.v1.ControlService/PauseBatch",
            BatchControlAction::Resume => "/flektor.control.v1.ControlService/ResumeBatch",
            BatchControlAction::Cancel => "/flektor.control.v1.ControlService/CancelBatch",
        };
        let response = self
            .worker
            .call(
                method,
                json!({
                    "scope": self.worker.scope,
                    "batchId": request.batch_id,
                    "expectedRevision": request.expected_revision,
                    "commandId": command_id,
                }),
            )
            .await?;
        serde_json::from_value(response).map_err(FlektorError::from)
    }
}

impl Worker {
    pub(super) async fn settle_promise<T: Serialize>(
        &self,
        token: &str,
        value: Option<&T>,
        error: Option<&PromiseError>,
        options: &MessageOptions,
    ) -> Result<PromiseReceipt, FlektorError> {
        let idempotency_key = options.key("promise");
        let (outcome, wire_outcome) = if let Some(value) = value {
            let value = serde_json::to_value(value)?;
            let digest = Self::promise_digest("resolve", &json!({"value": value}))?;
            let encoded = STANDARD.encode(serde_json::to_vec(&value)?);
            (digest, json!({"valueJson": encoded}))
        } else if let Some(error) = error {
            let material = json!({"error": error});
            let digest = Self::promise_digest("reject", &material)?;
            (digest, json!({"error": error}))
        } else {
            return Err(FlektorError::InvalidWorkflowDefinition(
                "promise settlement requires a value or error".into(),
            ));
        };
        let mut request = json!({
            "scope": self.scope,
            "token": token,
            "idempotencyKey": idempotency_key,
            "contentDigest": outcome,
            "deadlineMs": options.deadline_ms()?,
        });
        let request = request
            .as_object_mut()
            .ok_or(FlektorError::MissingResponse("promise settlement request"))?;
        let wire_outcome = wire_outcome
            .as_object()
            .ok_or(FlektorError::MissingResponse("promise settlement outcome"))?;
        request.extend(wire_outcome.clone());
        let response = self
            .call(SETTLE_PROMISE_METHOD, Value::Object(request.clone()))
            .await?;
        Self::parse_promise_receipt(&response, idempotency_key)
    }

    pub(super) async fn get_promise(
        &self,
        promise: &PromiseRef,
        options: &QueryOptions,
    ) -> Result<PromiseView, FlektorError> {
        let response = self
            .call(
                GET_PROMISE_METHOD,
                json!({
                    "scope": self.scope,
                    "execution": promise.execution,
                    "name": promise.name,
                    "deadlineMs": options.deadline_ms()?,
                }),
            )
            .await?;
        Self::promise_view(&response, promise)
    }

    pub(super) async fn list_human_tasks(
        &self,
        execution: ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, FlektorError> {
        let response = self
            .call(
                LIST_HUMAN_TASKS_METHOD,
                json!({"scope": self.scope, "execution": execution}),
            )
            .await?;
        let bytes = response
            .get("tasksJson")
            .and_then(Value::as_str)
            .and_then(|encoded| STANDARD.decode(encoded).ok())
            .ok_or(FlektorError::MissingResponse("human task list"))?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    fn promise_digest(kind: &str, outcome: &Value) -> Result<String, FlektorError> {
        let mut material = outcome
            .as_object()
            .cloned()
            .ok_or(FlektorError::MissingResponse("promise settlement outcome"))?;
        material.insert("kind".into(), Value::String(kind.into()));
        let canonical = CanonicalJson::canonicalize(&Value::Object(material));
        let bytes = serde_json::to_vec(&canonical)?;
        Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
    }

    fn parse_promise_receipt(
        response: &Value,
        idempotency_key: String,
    ) -> Result<PromiseReceipt, FlektorError> {
        let promise: PromiseRef = from_value(
            response
                .get("promise")
                .cloned()
                .ok_or(FlektorError::MissingResponse("promise reference"))?,
        )?;
        Ok(PromiseReceipt {
            promise,
            idempotency_key,
            duplicate: response
                .get("duplicate")
                .and_then(Value::as_bool)
                .ok_or(FlektorError::MissingResponse("promise duplicate flag"))?,
            state: PromiseStatus::from_wire(
                response
                    .get("state")
                    .ok_or(FlektorError::MissingResponse("promise state"))?,
            )?,
            waiter_count: response
                .get("waiterCount")
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())
                .ok_or(FlektorError::MissingResponse("promise waiter count"))?,
        })
    }

    fn promise_view(response: &Value, promise: &PromiseRef) -> Result<PromiseView, FlektorError> {
        let state = PromiseStatus::from_wire(
            response
                .get("state")
                .ok_or(FlektorError::MissingResponse("promise state"))?,
        )?;
        let encoded = response
            .get("valueJson")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let value = if encoded.is_empty() {
            None
        } else {
            let bytes = STANDARD
                .decode(encoded)
                .map_err(|_| FlektorError::MissingResponse("valid promise value"))?;
            Some(serde_json::from_slice(&bytes)?)
        };
        let error = response
            .get("error")
            .filter(|value| !value.is_null())
            .cloned()
            .map(from_value)
            .transpose()?;
        Ok(PromiseView {
            promise: promise.clone(),
            state,
            created_at: response
                .get("createdAt")
                .and_then(Value::as_str)
                .ok_or(FlektorError::MissingResponse("promise creation time"))?
                .to_owned(),
            expires_at: response
                .get("expiresAt")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_owned),
            value,
            error,
        })
    }

    async fn send_signal<T: Serialize>(
        &self,
        execution: &ExecutionRef,
        name: &str,
        payload: &T,
        options: &MessageOptions,
        scope: &Scope,
    ) -> Result<SignalReceipt, FlektorError> {
        let idempotency_key = options.key("signal");
        let payload = STANDARD.encode(serde_json::to_vec(payload)?);
        let response = self
            .call(
                SIGNAL_METHOD,
                json!({
                    "scope": scope,
                    "execution": execution,
                    "idempotencyKey": idempotency_key,
                    "name": name,
                    "payload": payload,
                    "contentType": JSON_CONTENT_TYPE,
                    "deadlineMs": options.deadline_ms()?,
                }),
            )
            .await?;
        let mut receipt: SignalReceipt = from_value(response)?;
        receipt.idempotency_key = idempotency_key;
        Ok(receipt)
    }

    async fn query<T: Serialize, R: DeserializeOwned>(
        &self,
        execution: &ExecutionRef,
        name: &str,
        payload: &T,
        options: &QueryOptions,
        scope: &Scope,
    ) -> Result<QueryResult<R>, FlektorError> {
        let response = self
            .call(
                QUERY_METHOD,
                json!({
                    "scope": scope,
                    "execution": execution,
                    "operation": name,
                    "payload": STANDARD.encode(serde_json::to_vec(payload)?),
                    "contentType": JSON_CONTENT_TYPE,
                    "deadlineMs": options.deadline_ms()?,
                }),
            )
            .await?;
        let encoded = response
            .get("payload")
            .and_then(Value::as_str)
            .ok_or(FlektorError::MissingResponse("query payload"))?;
        let bytes = STANDARD
            .decode(encoded)
            .map_err(|_| FlektorError::MissingResponse("valid query payload"))?;
        let payload = serde_json::from_slice(&bytes)?;
        let observed_revision = response
            .get("observedRevision")
            .and_then(|value| deserialize_u64(value).ok())
            .ok_or(FlektorError::MissingResponse("observed revision"))?;
        let consistency = response
            .get("consistency")
            .and_then(|value| {
                ProtoEnum::number(value, |name| {
                    pb::QueryConsistency::from_str_name(name).map(|known| known as i32)
                })
            })
            .ok_or(FlektorError::MissingResponse("query consistency"))?;
        Ok(QueryResult {
            payload,
            observed_revision,
            consistency: QueryConsistency::from_wire(consistency)?,
        })
    }

    async fn submit_update<T: Serialize>(
        &self,
        execution: &ExecutionRef,
        name: &str,
        payload: &T,
        options: &MessageOptions,
        scope: &Scope,
    ) -> Result<UpdateReceipt, FlektorError> {
        let idempotency_key = options.key("update");
        let response = self
            .call(
                UPDATE_METHOD,
                json!({
                    "scope": scope,
                    "execution": execution,
                    "idempotencyKey": idempotency_key,
                    "operation": name,
                    "payload": STANDARD.encode(serde_json::to_vec(payload)?),
                    "contentType": JSON_CONTENT_TYPE,
                    "deadlineMs": options.deadline_ms()?,
                }),
            )
            .await?;
        let state = response
            .get("state")
            .and_then(|value| ProtoEnum::number(value, ProtoEnum::update_state))
            .ok_or(FlektorError::MissingResponse("update state"))?;
        Ok(UpdateReceipt {
            idempotency_key,
            update_id: response
                .get("updateId")
                .and_then(Value::as_str)
                .ok_or(FlektorError::MissingResponse("update ID"))?
                .to_owned(),
            state: UpdateState::from_wire(state)?,
            duplicate: response
                .get("duplicate")
                .and_then(Value::as_bool)
                .ok_or(FlektorError::MissingResponse("duplicate flag"))?,
            accepted_at: response
                .get("acceptedAt")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            revision: response
                .get("revision")
                .and_then(|value| deserialize_u64(value).ok())
                .ok_or(FlektorError::MissingResponse("update revision"))?,
        })
    }

    async fn update_result<T: DeserializeOwned>(
        &self,
        execution: &ExecutionRef,
        update_id: &str,
        scope: &Scope,
    ) -> Result<UpdateResult<T>, FlektorError> {
        let response = self
            .call(
                UPDATE_RESULT_METHOD,
                json!({
                    "scope": scope,
                    "execution": execution,
                    "updateId": update_id,
                }),
            )
            .await?;
        let state = response
            .get("state")
            .and_then(|value| ProtoEnum::number(value, ProtoEnum::update_state))
            .ok_or(FlektorError::MissingResponse("update result state"))?;
        let encoded = response
            .get("payload")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let output = if encoded.is_empty() {
            None
        } else {
            let bytes = STANDARD
                .decode(encoded)
                .map_err(|_| FlektorError::MissingResponse("valid update result payload"))?;
            Some(serde_json::from_slice(&bytes)?)
        };
        Ok(UpdateResult {
            update_id: response
                .get("updateId")
                .and_then(Value::as_str)
                .unwrap_or(update_id)
                .to_owned(),
            state: UpdateState::from_wire(state)?,
            output,
            error: response
                .get("error")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_owned),
        })
    }
}

impl Executions<'_> {
    /// Sends a signal to an execution and returns its durable acknowledgment.
    pub async fn signal<T: Serialize>(
        &self,
        execution: &ExecutionRef,
        name: &str,
        payload: &T,
        options: MessageOptions,
    ) -> Result<SignalReceipt, FlektorError> {
        self._worker
            .send_signal(execution, name, payload, &options, &self._worker.scope)
            .await
    }

    /// Queries an execution and returns the observed revision and consistency level.
    pub async fn query<T: Serialize, R: DeserializeOwned>(
        &self,
        execution: &ExecutionRef,
        name: &str,
        payload: &T,
        options: QueryOptions,
    ) -> Result<QueryResult<R>, FlektorError> {
        self._worker
            .query(execution, name, payload, &options, &self._worker.scope)
            .await
    }

    /// Submits an update to an execution using the supplied idempotency options.
    pub async fn update<T: Serialize>(
        &self,
        execution: &ExecutionRef,
        name: &str,
        payload: &T,
        options: MessageOptions,
    ) -> Result<UpdateReceipt, FlektorError> {
        self._worker
            .submit_update(execution, name, payload, &options, &self._worker.scope)
            .await
    }

    /// Retrieves the final state and output for an update id.
    pub async fn update_result<T: DeserializeOwned>(
        &self,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<UpdateResult<T>, FlektorError> {
        self._worker
            .update_result(execution, update_id, &self._worker.scope)
            .await
    }
}

impl ExecutionHandle {
    /// Sends a signal to this execution and returns its durable acknowledgment.
    pub async fn signal<T: Serialize>(
        &self,
        name: &str,
        payload: &T,
        options: MessageOptions,
    ) -> Result<SignalReceipt, FlektorError> {
        Worker {
            state: self.state.clone(),
            scope: self.scope.clone(),
        }
        .send_signal(
            &ExecutionRef::new(&self.execution_id, &self.run_id),
            name,
            payload,
            &options,
            &self.scope,
        )
        .await
    }

    /// Queries this execution and returns the observed revision and consistency level.
    pub async fn query<T: Serialize, R: DeserializeOwned>(
        &self,
        name: &str,
        payload: &T,
        options: QueryOptions,
    ) -> Result<QueryResult<R>, FlektorError> {
        Worker {
            state: self.state.clone(),
            scope: self.scope.clone(),
        }
        .query(
            &ExecutionRef::new(&self.execution_id, &self.run_id),
            name,
            payload,
            &options,
            &self.scope,
        )
        .await
    }

    /// Submits an update to this execution using the supplied idempotency options.
    pub async fn update<T: Serialize>(
        &self,
        name: &str,
        payload: &T,
        options: MessageOptions,
    ) -> Result<UpdateReceipt, FlektorError> {
        Worker {
            state: self.state.clone(),
            scope: self.scope.clone(),
        }
        .submit_update(
            &ExecutionRef::new(&self.execution_id, &self.run_id),
            name,
            payload,
            &options,
            &self.scope,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response};
    use axum::routing::post;
    use axum::{Json, Router};
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use super::{
        BatchAction, BatchSelector, MessageOptions, PromiseStatus, QUERY_METHOD, QueryConsistency,
        QueryOptions, SIGNAL_METHOD, UPDATE_METHOD, UPDATE_RESULT_METHOD, UpdateState,
    };
    use crate::ResponseLimits;
    use crate::client;
    use crate::client::families::{Events, Executions};
    use crate::client::{AppState, ExecutionRef, Scope, Worker};

    #[derive(Default)]
    struct PromiseCallbackState {
        receipts: BTreeMap<String, (String, Value)>,
        requests: Vec<(String, String)>,
        logical_transitions: usize,
        lose_response: bool,
    }

    async fn settle_callback(
        State(state): State<Arc<Mutex<PromiseCallbackState>>>,
        Json(request): Json<Value>,
    ) -> Response {
        let key = request["idempotencyKey"]
            .as_str()
            .expect("callback idempotency key")
            .to_owned();
        let digest = request["contentDigest"]
            .as_str()
            .expect("callback digest")
            .to_owned();
        let mut state = state.lock().expect("callback state");
        state.requests.push((key.clone(), digest.clone()));
        if let Some((prior_digest, prior_response)) = state.receipts.get(&key) {
            if prior_digest != &digest {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "scope": "engine",
                        "code": "PROMISE_CONFLICT",
                        "contractVersion": "1.0.0",
                        "phase": "dispatch",
                        "message": "callback conflicts",
                    })),
                )
                    .into_response();
            }
            let mut response = prior_response.clone();
            response["duplicate"] = json!(true);
            return Json(response).into_response();
        }
        let response = json!({
            "promise": {
                "execution": {"executionId": "execution-3", "runId": "run-3"},
                "name": "payment-approved",
            },
            "duplicate": false,
            "state": 2,
            "waiterCount": 1,
        });
        state
            .receipts
            .insert(key.clone(), (digest, response.clone()));
        state.logical_transitions += 1;
        if key == "lost-response-key" && !state.lose_response {
            state.lose_response = true;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        Json(response).into_response()
    }

    #[test]
    fn supplied_message_key_is_preserved() {
        // Arrange
        let options = MessageOptions {
            idempotency_key: Some("stable-key".into()),
            deadline: None,
        };

        // Act
        let key = options.key("signal");

        // Assert
        assert_eq!(key, "stable-key");
    }

    #[test]
    fn message_deadline_is_encoded_in_milliseconds() {
        // Arrange
        let options = MessageOptions {
            idempotency_key: Some("stable-key".into()),
            deadline: Some(Duration::from_millis(125)),
        };
        let query = QueryOptions {
            deadline: Some(Duration::from_millis(75)),
        };

        // Act
        let message_deadline = options.deadline_ms();
        let query_deadline = query.deadline_ms();

        // Assert
        assert_eq!(message_deadline.expect("message deadline"), 125);
        assert_eq!(query_deadline.expect("query deadline"), 75);
    }

    #[test]
    fn batch_action_and_pinned_selector_use_control_json_shape() {
        // Arrange
        let action = BatchAction::Migrate {
            target_version: "2.0.0".into(),
        };
        let selector = BatchSelector {
            pinned_workflow_version: Some("1.4.0".into()),
            pinned_build_id: Some("build-17".into()),
            statuses: vec!["running".into(), "waiting".into()],
            ..Default::default()
        };

        // Act
        let action = serde_json::to_value(action).expect("serialize batch action");
        let selector = serde_json::to_value(selector).expect("serialize batch selector");

        // Assert
        assert_eq!(action, json!({"type": "migrate", "targetVersion": "2.0.0"}));
        assert_eq!(
            selector,
            json!({
                "pinnedWorkflowVersion": "1.4.0",
                "pinnedBuildId": "build-17",
                "statuses": ["running", "waiting"],
                "errorCodes": [],
                "errorClasses": [],
            })
        );
    }

    #[test]
    fn wire_state_values_map_to_public_states() {
        // Arrange
        let values = [0, 1, 2, 3, 4];

        // Act
        let states = values.map(|value| UpdateState::from_wire(value).expect("known state"));

        // Assert
        assert_eq!(states[1], UpdateState::Accepted);
        assert_eq!(states[2], UpdateState::Completed);
        assert_eq!(states[3], UpdateState::Failed);
        assert_eq!(states[4], UpdateState::Rejected);
        assert_eq!(
            QueryConsistency::from_wire(1).expect("known consistency"),
            QueryConsistency::SnapshotCommitted
        );
    }

    #[tokio::test]
    async fn message_responses_read_the_protobuf_json_of_the_engine() {
        // Arrange
        let app = Router::new()
            .route(
                SIGNAL_METHOD,
                post(async || {
                    Json(json!({
                        "signalId": "signal-1",
                        "accepted": true,
                        "duplicate": false,
                        "sequence": "2",
                        "acceptedAt": "2026-01-01T00:00:00Z",
                        "revision": "3",
                    }))
                }),
            )
            .route(
                QUERY_METHOD,
                post(async || {
                    Json(json!({
                        "payload": "InBlbmRpbmci",
                        "observedRevision": "4",
                        "consistency": "QUERY_CONSISTENCY_SNAPSHOT_COMMITTED",
                    }))
                }),
            )
            .route(
                UPDATE_METHOD,
                post(async || {
                    Json(json!({
                        "updateId": "update-1",
                        "state": "UPDATE_STATE_ACCEPTED",
                        "duplicate": false,
                        "acceptedAt": "2026-01-01T00:00:00Z",
                        "revision": "5",
                    }))
                }),
            )
            .route(
                UPDATE_RESULT_METHOD,
                post(async || {
                    Json(json!({
                        "updateId": "update-1",
                        "state": "UPDATE_STATE_COMPLETED",
                        "payload": "InBlbmRpbmci",
                        "error": "",
                    }))
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind message fixture");
        let address = listener.local_addr().expect("message fixture address");
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve message fixture");
        });
        let worker = Worker {
            scope: Scope::new("test-org", "test-project", "test"),
            state: Arc::new(AppState::new(
                client::test_http_client(),
                client::test_http_client(),
                format!("http://{address}"),
                None,
                ResponseLimits::default(),
            )),
        };
        let executions = Executions::new(&worker);
        let execution = ExecutionRef {
            execution_id: "execution-1".into(),
            run_id: "run-1".into(),
        };

        // Act
        let signal = executions
            .signal(&execution, "approve", &json!({}), MessageOptions::default())
            .await
            .expect("signal receipt");
        let query = executions
            .query::<_, String>(&execution, "status", &json!({}), QueryOptions::default())
            .await
            .expect("query result");
        let update = executions
            .update(&execution, "review", &json!({}), MessageOptions::default())
            .await
            .expect("update receipt");
        let outcome = executions
            .update_result::<String>(&execution, "update-1")
            .await
            .expect("update result");

        // Assert
        assert_eq!((signal.sequence, signal.revision), (2, 3));
        assert_eq!(query.observed_revision, 4);
        assert_eq!(query.consistency, QueryConsistency::SnapshotCommitted);
        assert_eq!((update.state, update.revision), (UpdateState::Accepted, 5));
        assert_eq!(outcome.state, UpdateState::Completed);
        server.abort();
        worker.close().await.expect("close client worker");
    }

    #[tokio::test]
    async fn shared_callback_corpus_projects_idempotency_and_lost_response_recovery() {
        // Arrange
        let corpus: Value = serde_json::from_str(include_str!(
            "../../../metadata/conformance/promise-callback-corpus.json"
        ))
        .expect("promise callback corpus");
        let state = Arc::new(Mutex::new(PromiseCallbackState::default()));
        let app = Router::new()
            .route(
                "/flektor.control.v1.ControlService/SettlePromise",
                post(settle_callback),
            )
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind callback fixture");
        let address = listener.local_addr().expect("callback fixture address");
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve callback fixture");
        });
        let scope = Scope::new(
            corpus["scope"]["organization"]
                .as_str()
                .expect("organization"),
            corpus["scope"]["project"].as_str().expect("project"),
            corpus["scope"]["environment"]
                .as_str()
                .expect("environment"),
        );
        let app_state = Arc::new(AppState::new(
            client::test_http_client(),
            client::test_http_client(),
            format!("http://{address}"),
            None,
            ResponseLimits::default(),
        ));
        let worker = Worker {
            scope: scope.clone(),
            state: app_state,
        };
        let events = Events::new(&worker);
        let promises = events.promises();
        let callbacks = corpus["callbacks"].as_array().expect("callback list");
        let settle = |index: usize| {
            let callback = &callbacks[index];
            let options = MessageOptions {
                idempotency_key: Some(
                    callback["idempotencyKey"]
                        .as_str()
                        .expect("idempotency key")
                        .into(),
                ),
                deadline: None,
            };
            (callback, options)
        };

        // Act
        let (initial_callback, initial_options) = settle(0);
        let initial = promises
            .resolve(
                initial_callback["token"].as_str().expect("callback token"),
                &initial_callback["value"],
                initial_options,
            )
            .await
            .expect("initial callback");
        let (duplicate_callback, duplicate_options) = settle(1);
        let duplicate = promises
            .resolve(
                duplicate_callback["token"]
                    .as_str()
                    .expect("callback token"),
                &duplicate_callback["value"],
                duplicate_options,
            )
            .await
            .expect("identical callback");
        let (conflict_callback, conflict_options) = settle(2);
        let conflict = promises
            .resolve(
                conflict_callback["token"].as_str().expect("callback token"),
                &conflict_callback["value"],
                conflict_options,
            )
            .await
            .expect_err("conflicting callback");
        let (lost_callback, lost_options) = settle(3);
        let lost = promises
            .resolve(
                lost_callback["token"].as_str().expect("callback token"),
                &lost_callback["value"],
                lost_options.clone(),
            )
            .await
            .expect_err("lost response");
        let recovered = promises
            .resolve(
                lost_callback["token"].as_str().expect("callback token"),
                &lost_callback["value"],
                lost_options,
            )
            .await
            .expect("same-key recovery");

        // Assert
        assert_eq!(
            conflict.envelope().map(|error| error.code.as_str()),
            Some(
                corpus["expected"]["conflictCode"]
                    .as_str()
                    .expect("conflict code")
            ),
        );
        assert_eq!(
            lost.transport_status(),
            Some(StatusCode::SERVICE_UNAVAILABLE.as_u16())
        );
        assert!(!initial.duplicate);
        assert!(duplicate.duplicate);
        assert!(recovered.duplicate);
        assert_eq!(initial.promise, duplicate.promise);
        assert_eq!(initial.promise, recovered.promise);
        assert_eq!(PromiseStatus::Resolved, duplicate.state);
        assert_eq!(
            corpus["expected"]["waiterCount"]
                .as_u64()
                .expect("waiter count") as u32,
            duplicate.waiter_count,
        );
        {
            let state = state.lock().expect("callback state");
            assert_eq!(
                corpus["expected"]["logicalTransitions"]
                    .as_u64()
                    .expect("transition count") as usize,
                state.logical_transitions,
            );
            for (index, callback) in callbacks.iter().enumerate() {
                assert_eq!(
                    callback["idempotencyKey"].as_str().expect("callback key"),
                    state.requests[index].0,
                );
                assert_eq!(
                    callback["contentDigest"].as_str().expect("callback digest"),
                    state.requests[index].1,
                );
            }
        }
        server.abort();
        worker.close().await.expect("close client worker");
    }
}

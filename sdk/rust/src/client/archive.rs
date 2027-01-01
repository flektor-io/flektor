//! Execution archive operations of a session.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use flektor_contracts::domain::state::RetentionPolicy;
use flektor_contracts::ports::{ArchiveHoldReceipt, ArchivePurgeReceipt, PurgeBlocker};
use serde::de::{DeserializeOwned, Error as DeError};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, from_str, from_value, json, to_string};

use crate::client::ExecutionRef;
use crate::client::FlektorError;
use crate::client::Worker;

const INVOKE_METHOD: &str = "/flektor.control.v1.ControlService/InvokeArchive";
const QUERY_METHOD: &str = "/flektor.control.v1.ControlService/QueryArchive";
const GET_METHOD: &str = "/flektor.control.v1.ControlService/GetArchivedExecution";
const RESTORE_METHOD: &str = "/flektor.control.v1.ControlService/RestoreArchive";

/// The result of one export.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ArchiveExport {
    pub archive_id: String,
    pub manifest_digest: String,
    /// The last journal sequence that the archive holds.
    pub read_point: u64,
    pub archived_at: String,
}

/// The retention of the session scope. An absent value keeps the Host default.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ArchivePolicySettings {
    /// The retention windows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<RetentionPolicy>,
    /// The age from which a finished execution can be exported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_after_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_keep_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipts_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifacts_seconds: Option<u64>,
}

/// The stored policy of the session scope.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[non_exhaustive]
pub struct ArchivePolicy {
    /// The value that the next write has to expect.
    pub revision: u64,
    pub policy: ArchivePolicySettings,
}

/// The filters of an archive search. Empty values do not filter.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveQuery {
    pub workflow_id: String,
    /// An RFC 3339 time.
    pub archived_after: String,
    /// An RFC 3339 time.
    pub archived_before: String,
    pub terminal_status: String,
    pub archive_id: String,
    /// The largest page to return. Zero uses the Host default.
    pub page_size: u32,
    pub cursor: String,
}

/// One archived execution.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
#[non_exhaustive]
pub struct ArchivedExecutionInfo {
    pub archive_id: String,
    pub execution: ExecutionRef,
    pub workflow_id: String,
    pub terminal_status: String,
    pub archived_at: String,
    /// Empty when the history was not restored.
    pub restored_at: String,
    pub manifest_digest: String,
    pub source: String,
    #[serde(deserialize_with = "ArchiveOperations::unsigned")]
    pub age_seconds: u64,
}

/// One page of an archive search.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
#[non_exhaustive]
pub struct ArchivePage {
    pub executions: Vec<ArchivedExecutionInfo>,
    /// Empty on the last page.
    pub next_cursor: String,
}

/// One archived execution with its history.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ArchivedHistory {
    pub info: ArchivedExecutionInfo,
    pub read_point: u64,
    /// The redacted journal events, in sequence order.
    pub events: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HistoryDocument {
    #[serde(flatten)]
    info: ArchivedExecutionInfo,
    #[serde(default, deserialize_with = "ArchiveOperations::unsigned")]
    read_point: u64,
    #[serde(default)]
    events_json: Vec<String>,
}

#[derive(Deserialize)]
struct Blockers {
    blockers: Vec<PurgeBlocker>,
}

/// Exports, reads, holds, and purges the archive of the session scope.
///
/// The Host needs the `retention` and `artifacts` modules, S3 artifacts, and business audit.
#[non_exhaustive]
pub struct ArchiveOperations<'a> {
    worker: &'a Worker,
}

impl<'a> ArchiveOperations<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { worker }
    }

    /// Exports a finished execution. The Host has to enable `retention.archive`.
    pub async fn export(&self, execution: &ExecutionRef) -> Result<ArchiveExport, FlektorError> {
        self.invoke("export", json!({ "execution": execution }))
            .await
    }

    /// Removes the database history of an archived execution.
    pub async fn purge(
        &self,
        execution: &ExecutionRef,
        command_id: &str,
    ) -> Result<ArchivePurgeReceipt, FlektorError> {
        self.invoke(
            "purge",
            json!({ "execution": execution, "commandId": command_id }),
        )
        .await
    }

    /// Returns what stops the purge of an execution. An empty list means that it can run.
    pub async fn purge_blockers(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<PurgeBlocker>, FlektorError> {
        self.invoke::<Blockers>("purgeBlockers", json!({ "execution": execution }))
            .await
            .map(|result| result.blockers)
    }

    /// Sets or releases a retention hold on one execution, or on the whole scope without one.
    ///
    /// Setting a hold needs a reason.
    pub async fn set_hold(
        &self,
        execution: Option<&ExecutionRef>,
        command_id: &str,
        held: bool,
        reason: &str,
    ) -> Result<ArchiveHoldReceipt, FlektorError> {
        self.invoke(
            "setHold",
            json!({
                "execution": execution,
                "commandId": command_id,
                "held": held,
                "reason": reason,
            }),
        )
        .await
    }

    /// Returns the policy of the scope, or `None` when it uses the Host retention.
    pub async fn policy(&self) -> Result<Option<ArchivePolicy>, FlektorError> {
        self.invoke("getPolicy", json!({})).await
    }

    /// Writes the policy of the scope. `expected_revision` is `None` for the first write.
    pub async fn set_policy(
        &self,
        policy: &ArchivePolicySettings,
        expected_revision: Option<u64>,
        command_id: &str,
    ) -> Result<ArchivePolicy, FlektorError> {
        self.invoke(
            "setPolicy",
            json!({
                "policy": policy,
                "expectedRevision": expected_revision,
                "commandId": command_id,
            }),
        )
        .await
    }

    /// Searches the archived executions.
    pub async fn query(&self, query: &ArchiveQuery) -> Result<ArchivePage, FlektorError> {
        let body = serde_json::to_value(query)
            .map_err(|_| FlektorError::Host("archive query is invalid".into()))?;
        let response = self.call(QUERY_METHOD, body).await?;
        from_value(response).map_err(|_| FlektorError::MissingResponse("archive page"))
    }

    /// Reads an archived execution with its history.
    pub async fn get(&self, execution: &ExecutionRef) -> Result<ArchivedHistory, FlektorError> {
        let response = self
            .call(GET_METHOD, json!({ "execution": execution }))
            .await?;
        Self::history(response)
    }

    /// Makes the archived history of an execution readable again.
    pub async fn restore(
        &self,
        execution: &ExecutionRef,
        command_id: &str,
    ) -> Result<ArchivedHistory, FlektorError> {
        let mut response = self
            .call(
                RESTORE_METHOD,
                json!({ "execution": execution, "commandId": command_id }),
            )
            .await?;
        Self::history(response["execution"].take())
    }

    fn history(response: Value) -> Result<ArchivedHistory, FlektorError> {
        let missing = || FlektorError::MissingResponse("archived execution");
        let document: HistoryDocument = from_value(response).map_err(|_| missing())?;
        let events = document
            .events_json
            .iter()
            .map(|event| {
                let bytes = STANDARD.decode(event).map_err(|_| missing())?;
                serde_json::from_slice(&bytes).map_err(|_| missing())
            })
            .collect::<Result<Vec<_>, FlektorError>>()?;
        Ok(ArchivedHistory {
            info: document.info,
            read_point: document.read_point,
            events,
        })
    }

    /// Reads an unsigned integer that JSON carries as a number or as a string.
    fn unsigned<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        let value = Value::deserialize(deserializer)?;
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
            .ok_or_else(|| D::Error::custom("expected an unsigned integer"))
    }

    async fn invoke<T: DeserializeOwned>(
        &self,
        operation: &str,
        input: Value,
    ) -> Result<T, FlektorError> {
        let input_json =
            to_string(&input).map_err(|_| FlektorError::Host("archive input is invalid".into()))?;
        let response = self
            .call(
                INVOKE_METHOD,
                json!({ "operation": operation, "inputJson": input_json }),
            )
            .await?;
        from_str(response["outputJson"].as_str().unwrap_or_default())
            .map_err(|_| FlektorError::MissingResponse("archive result"))
    }

    /// The archive requests name their scope with other fields than the rest of the service.
    async fn call(&self, method: &str, mut body: Value) -> Result<Value, FlektorError> {
        let scope = &self.worker.scope;
        body["scope"] = json!({
            "organizationId": scope.organization,
            "projectId": scope.project,
            "environment": scope.environment,
        });
        self.worker.call(method, body).await
    }
}

#[cfg(all(test, feature = "protocol", not(target_arch = "wasm32")))]
mod tests;

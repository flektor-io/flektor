//! Host-owned audit records for stateless execution starts and results.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::domain::context::{ExecutionRef, NodeContext, Principal, ProductScope};
use crate::ports::runtime::ConnectorKey;

/// Name used to resolve the execution-audit port from a runtime port set.
pub const EXECUTION_AUDIT_PORT_NAME: &str = "execution_audit";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Stable tenant and execution identity used by execution-audit records.
pub struct ExecutionAuditIdentity {
    /// Product scope that owns the execution.
    pub scope: ProductScope,
    /// Execution identifier being audited.
    pub execution: ExecutionRef,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Immutable metadata recorded before a stateless execution begins.
pub struct ExecutionAuditBegin {
    /// Scope and execution identifier associated with this record.
    pub identity: ExecutionAuditIdentity,
    /// Identifier of the registered workflow.
    pub workflow_id: String,
    /// Version of the registered workflow.
    pub workflow_version: String,
    /// Digest of the workflow definition used for the execution.
    pub definition_digest: String,
    /// Optional transport request identifier.
    pub request_id: Option<String>,
    /// Optional idempotency key supplied for the execution start.
    pub idempotency_key: Option<String>,
    /// Principal that submitted the execution.
    pub principal: Principal,
    /// Timestamp at which execution processing began.
    pub started_at: DateTime<Utc>,
    /// Digest of the submitted input.
    pub input_digest: String,
    /// Build identity of the Host handling the execution.
    pub host_build_identity: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Terminal result metadata recorded before a result reservation is released.
pub struct ExecutionAuditCompletion {
    /// Scope and execution identifier associated with this record.
    pub identity: ExecutionAuditIdentity,
    /// Identifier of the registered workflow.
    pub workflow_id: String,
    /// Version of the registered workflow.
    pub workflow_version: String,
    /// Digest of the workflow definition used for the execution.
    pub definition_digest: String,
    /// Stable terminal status label for the execution.
    pub status: String,
    /// Optional stable error code for a failed execution.
    pub error_code: Option<String>,
    /// Start timestamp when it was observed by the Host.
    pub started_at: Option<DateTime<Utc>>,
    /// Timestamp at which the terminal result was produced.
    pub finished_at: DateTime<Utc>,
    /// Redacted execution trace generated under the normal trace capture budget.
    pub trace: Value,
    /// Digest of the serialized output, when output is available.
    pub output_digest: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Acknowledgement returned after an audit record is persisted.
pub struct ExecutionAuditReceipt {
    /// Adapter-defined receipt identifier.
    pub receipt_id: String,
}

impl ExecutionAuditReceipt {
    /// Creates a receipt from an adapter-defined identifier.
    #[must_use]
    pub fn accepted(receipt_id: impl Into<String>) -> Self {
        Self {
            receipt_id: receipt_id.into(),
        }
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("execution audit adapter failed ({code})")]
/// Failure returned by an execution-audit adapter.
pub struct ExecutionAuditError {
    /// Stable adapter error code.
    pub code: String,
    /// Whether retrying the same audit operation may succeed.
    pub retryable: bool,
}

impl ExecutionAuditError {
    /// Creates an error that may be retried.
    #[must_use]
    pub fn retryable(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            retryable: true,
        }
    }

    /// Creates an error that should not be retried.
    #[must_use]
    pub fn terminal(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            retryable: false,
        }
    }
}

#[async_trait]
/// Host-owned persistence for begin and completion records of stateless executions.
pub trait ExecutionAuditPort: Send + Sync {
    /// Whether the Host should persist a begin record before starting the workflow.
    fn begin_enabled(&self) -> bool {
        true
    }

    /// Persists an idempotent begin record before committing the execution start.
    ///
    /// The identity key is `(scope, execution, run, begin)`. Repeating a canonically equal record
    /// returns its original receipt; a different record for that key returns a conflict. The
    /// generated `started_at` value may differ on a caller retry and should retain the first
    /// accepted value when comparing the other record fields.
    async fn begin(
        &self,
        context: &NodeContext,
        record: ExecutionAuditBegin,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError>;

    /// Persists the terminal record before the Host releases the result reservation.
    ///
    /// The identity key is `(scope, execution, run, complete)`. Repeating a canonically equal
    /// record returns its original receipt; a different record for that key returns a conflict.
    async fn complete(
        &self,
        context: &NodeContext,
        record: ExecutionAuditCompletion,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError>;
}

/// Connector key used to retrieve the execution-audit port.
pub struct ExecutionAuditConnectorKey;

impl ConnectorKey for ExecutionAuditConnectorKey {
    type Port = dyn ExecutionAuditPort;

    const NAME: &'static str = EXECUTION_AUDIT_PORT_NAME;
}

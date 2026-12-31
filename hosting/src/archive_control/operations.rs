//! The archive operations that the control service runs as one RPC.

use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{from_str, to_string};

use super::{node_context, pb};
use crate::s3_archive::S3ArchiveExporter;
use crate::transport_impl::control::{ControlError, ControlErrorCode};
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, Principal, ProductScope};
use flektor_contracts::domain::state::{RetentionPolicy, ScopeRetentionPolicy};
use flektor_contracts::ports::{ArchivePolicyWrite, PurgeBlocker};
use flektor_core::application::archive::{ArchiveExportError, ArchivePurgeError};

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ExecutionSelector {
    execution_id: String,
    run_id: String,
}

impl ExecutionSelector {
    fn execution(self) -> Result<ExecutionRef, ControlError> {
        ExecutionRef::new(self.execution_id, self.run_id)
            .map_err(|_| ControlError::invalid("execution is invalid"))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selected {
    execution: ExecutionSelector,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Purge {
    execution: ExecutionSelector,
    command_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SetHold {
    #[serde(default)]
    execution: Option<ExecutionSelector>,
    command_id: String,
    held: bool,
    #[serde(default)]
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoInput {}

/// The retention of one scope, without the scope, which is the one of the request.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct PolicyDocument {
    /// The retention windows. The Host ones apply when they are absent.
    #[serde(default)]
    base: Option<RetentionPolicy>,
    #[serde(default)]
    archive_after_seconds: Option<u64>,
    #[serde(default)]
    archive_keep_seconds: Option<u64>,
    #[serde(default)]
    receipts_seconds: Option<u64>,
    #[serde(default)]
    index_seconds: Option<u64>,
    #[serde(default)]
    artifacts_seconds: Option<u64>,
}

impl PolicyDocument {
    fn policy(self, scope: ProductScope, host: &RetentionPolicy) -> ScopeRetentionPolicy {
        let seconds = |value: Option<u64>| value.map(Duration::from_secs);
        ScopeRetentionPolicy {
            scope,
            base: self.base.unwrap_or_else(|| host.clone()),
            archive_after: seconds(self.archive_after_seconds),
            archive_keep: seconds(self.archive_keep_seconds),
            receipts: seconds(self.receipts_seconds),
            index: seconds(self.index_seconds),
            artifacts: seconds(self.artifacts_seconds),
        }
    }

    fn from_policy(policy: ScopeRetentionPolicy) -> Self {
        let seconds = |value: Option<Duration>| value.map(|duration| duration.as_secs());
        Self {
            base: Some(policy.base),
            archive_after_seconds: seconds(policy.archive_after),
            archive_keep_seconds: seconds(policy.archive_keep),
            receipts_seconds: seconds(policy.receipts),
            index_seconds: seconds(policy.index),
            artifacts_seconds: seconds(policy.artifacts),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SetPolicy {
    policy: PolicyDocument,
    #[serde(default)]
    expected_revision: Option<u64>,
    command_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Exported {
    archive_id: String,
    manifest_digest: String,
    read_point: u64,
    archived_at: String,
}

#[derive(Serialize)]
struct Blockers {
    blockers: Vec<PurgeBlocker>,
}

#[derive(Serialize)]
struct StoredPolicy {
    revision: u64,
    policy: PolicyDocument,
}

/// One operation on the archive of a scope.
pub(super) struct ArchiveCall<'a> {
    pub(super) exporter: &'a S3ArchiveExporter,
    pub(super) scope: ProductScope,
    pub(super) principal: Principal,
}

impl ArchiveCall<'_> {
    fn input<T: DeserializeOwned>(input_json: &str) -> Result<T, ControlError> {
        from_str(input_json).map_err(|_| ControlError::invalid("archive input_json is invalid"))
    }

    fn output(value: &impl Serialize) -> Result<pb::ArchiveOperationResponse, ControlError> {
        Ok(pb::ArchiveOperationResponse {
            output_json: to_string(value).map_err(|_| {
                ControlError::new(
                    ControlErrorCode::Internal,
                    "archive result could not be encoded",
                )
            })?,
        })
    }

    fn context(&self, execution: Option<ExecutionRef>) -> NodeContext {
        node_context(self.scope.clone(), execution, self.principal.clone())
    }

    fn export_failure(error: &ArchiveExportError) -> ControlError {
        let code = match error {
            ArchiveExportError::InvalidContext => ControlErrorCode::InvalidArgument,
            ArchiveExportError::ScopeNotFound => ControlErrorCode::NotFound,
            ArchiveExportError::AuthorizationDenied => ControlErrorCode::PermissionDenied,
            ArchiveExportError::RetryableQuota => ControlErrorCode::ResourceExhausted,
            ArchiveExportError::Disabled
            | ArchiveExportError::RetentionDelay
            | ArchiveExportError::Blocked(_)
            | ArchiveExportError::InvalidArchive => ControlErrorCode::Conflict,
            _ => ControlErrorCode::Unavailable,
        };
        let message = match error {
            ArchiveExportError::Blocked(reason) => format!("{error}: {reason:?}"),
            _ => error.to_string(),
        };
        ControlError::new(code, message)
    }

    fn failure(error: &ArchivePurgeError) -> ControlError {
        let code = match error {
            ArchivePurgeError::InvalidRequest => ControlErrorCode::InvalidArgument,
            ArchivePurgeError::NotFound => ControlErrorCode::NotFound,
            ArchivePurgeError::AuthorizationDenied => ControlErrorCode::PermissionDenied,
            ArchivePurgeError::Incompatible
            | ArchivePurgeError::Corrupt
            | ArchivePurgeError::Blocked(_)
            | ArchivePurgeError::CommandConflict => ControlErrorCode::Conflict,
            ArchivePurgeError::AuthorizationUnavailable
            | ArchivePurgeError::AuditUnavailable
            | ArchivePurgeError::Dependency => ControlErrorCode::Unavailable,
        };
        let message = match error {
            ArchivePurgeError::Blocked(blockers) => format!("{error}: {blockers:?}"),
            _ => error.to_string(),
        };
        ControlError::new(code, message)
    }

    pub(super) async fn run(
        &self,
        operation: &str,
        input: &str,
    ) -> Result<pb::ArchiveOperationResponse, ControlError> {
        match operation {
            "export" => {
                let Selected { execution } = Self::input(input)?;
                let execution = execution.execution()?;
                let archived = self
                    .exporter
                    .export(&self.context(Some(execution.clone())), &execution)
                    .await
                    .map_err(|error| Self::export_failure(&error))?;
                Self::output(&Exported {
                    archive_id: archived.archive_id,
                    manifest_digest: archived.manifest_digest,
                    read_point: archived.read_point,
                    archived_at: archived.archived_at.to_rfc3339(),
                })
            }
            "purge" => {
                let Purge {
                    execution,
                    command_id,
                } = Self::input(input)?;
                let execution = execution.execution()?;
                let receipt = self
                    .exporter
                    .purge(
                        &self.context(Some(execution.clone())),
                        &execution,
                        command_id,
                    )
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&receipt)
            }
            "purgeBlockers" => {
                let Selected { execution } = Self::input(input)?;
                let execution = execution.execution()?;
                let blockers = self
                    .exporter
                    .purge_blockers(&self.context(Some(execution.clone())), &execution)
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&Blockers { blockers })
            }
            "setHold" => {
                let SetHold {
                    execution,
                    command_id,
                    held,
                    reason,
                } = Self::input(input)?;
                let execution = execution.map(ExecutionSelector::execution).transpose()?;
                let receipt = self
                    .exporter
                    .set_retention_hold(
                        &self.context(execution.clone()),
                        execution,
                        command_id,
                        held,
                        reason,
                    )
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&receipt)
            }
            "getPolicy" => {
                let NoInput {} = Self::input(input)?;
                let state = self
                    .exporter
                    .retention_policy(&self.context(None))
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&state.map(|state| StoredPolicy {
                    revision: state.revision,
                    policy: PolicyDocument::from_policy(state.policy),
                }))
            }
            "setPolicy" => {
                let SetPolicy {
                    policy,
                    expected_revision,
                    command_id,
                } = Self::input(input)?;
                let policy = policy
                    .policy(self.scope.clone(), self.exporter.host_retention())
                    .normalize()
                    .map_err(|error| ControlError::invalid(error.to_string()))?;
                let receipt = self
                    .exporter
                    .set_retention_policy(
                        &self.context(None),
                        ArchivePolicyWrite {
                            policy,
                            expected_revision,
                            command_id,
                        },
                    )
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&StoredPolicy {
                    revision: receipt.revision,
                    policy: PolicyDocument::from_policy(receipt.policy),
                })
            }
            _ => Err(ControlError::invalid("archive operation is unknown")),
        }
    }
}

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    utils::ENGINE_SEMANTICS_VERSION,
    workflow::WorkflowStatus,
};
use flektor_contracts::ports::{
    ARCHIVE_MANIFEST_VERSION, ARCHIVE_PAYLOAD_REDACTION_VERSION, ARTIFACT_MAX_BYTES, ArchiveQuery,
    ArchiveQueryCursor, ArchiveReadLeaseRequest, ArchiveRestoreReceipt, ArchiveRestoreRequest,
    ArchiveStoreError, ArchiveStorePort, ArchivedExecution, ArchivedExecutionSummary,
    ArtifactScope, ArtifactStorePort, AuditStorePort, AuthorizationPermission, AuthorizationPort,
};
#[cfg(feature = "metrics")]
use flektor_contracts::telemetry::names;
use futures::StreamExt;
#[cfg(feature = "metrics")]
use metrics::counter;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

use crate::archive::{
    ArchiveExportAuthorizer, ArchiveExportError, ArchiveExporter, ArchiveOperationAudit,
    ArchivePurgeError,
};

const MAX_ARCHIVE_READ_LEASE: Duration = Duration::from_secs(120);
const MAX_ARCHIVE_READ_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveReadQuery {
    pub workflow_id: Option<String>,
    pub archived_after: Option<DateTime<Utc>>,
    pub archived_before: Option<DateTime<Utc>>,
    pub terminal_status: Option<WorkflowStatus>,
    pub archive_id: Option<String>,
    pub page_size: u16,
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveQueryEntry {
    pub summary: ArchivedExecutionSummary,
    pub source: String,
    pub age_seconds: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveQueryResult {
    pub executions: Vec<ArchiveQueryEntry>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchivedExecutionDetail {
    pub archived: ArchivedExecution,
    pub events: Vec<serde_json::Value>,
    pub archived_at: DateTime<Utc>,
    pub restored_at: Option<DateTime<Utc>>,
    pub source: String,
    pub age_seconds: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveRestoreResult {
    pub receipt: ArchiveRestoreReceipt,
    pub execution: ArchivedExecutionDetail,
}

#[derive(Debug, Error)]
pub enum ArchiveReadError {
    #[error("archive query or command is invalid")]
    InvalidRequest,
    #[error("archive cursor is invalid")]
    CursorInvalid,
    #[error("archive history was not found")]
    NotFound,
    #[error("archive manifest version is incompatible")]
    Incompatible,
    #[error("archive contents failed integrity verification")]
    Corrupt,
    #[error("archive read exceeds configured limits")]
    QuotaExceeded,
    #[error("archive operation is not authorized")]
    AuthorizationDenied,
    #[error("archive authorization is unavailable")]
    AuthorizationUnavailable,
    #[error("archive command conflicts with a previous request")]
    CommandConflict,
    #[error("archive audit is unavailable")]
    AuditUnavailable,
    #[error("archive storage or artifact operation failed")]
    Dependency,
}

impl ArchiveReadError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidRequest => "ARCHIVE_INVALID_REQUEST",
            Self::CursorInvalid => "ARCHIVE_CURSOR_INVALID",
            Self::NotFound => "ARCHIVE_NOT_FOUND",
            Self::Incompatible => "ARCHIVE_INCOMPATIBLE",
            Self::Corrupt => "ARCHIVE_CORRUPT",
            Self::QuotaExceeded => "ARCHIVE_QUOTA_EXCEEDED",
            Self::AuthorizationDenied => "ARCHIVE_PERMISSION_DENIED",
            Self::AuthorizationUnavailable | Self::Dependency => "ARCHIVE_UNAVAILABLE",
            Self::CommandConflict => "ARCHIVE_COMMAND_CONFLICT",
            Self::AuditUnavailable => "ARCHIVE_AUDIT_UNAVAILABLE",
        }
    }
}

impl From<ArchiveStoreError> for ArchiveReadError {
    fn from(error: ArchiveStoreError) -> Self {
        match error {
            ArchiveStoreError::NotFound => Self::NotFound,
            ArchiveStoreError::CommandConflict => Self::CommandConflict,
            ArchiveStoreError::InvalidRequest | ArchiveStoreError::VerificationExpired => {
                Self::InvalidRequest
            }
            _ => Self::Dependency,
        }
    }
}

impl From<ArchivePurgeError> for ArchiveReadError {
    fn from(error: ArchivePurgeError) -> Self {
        match error {
            ArchivePurgeError::InvalidRequest => Self::InvalidRequest,
            ArchivePurgeError::NotFound => Self::NotFound,
            ArchivePurgeError::Incompatible => Self::Incompatible,
            ArchivePurgeError::Corrupt => Self::Corrupt,
            ArchivePurgeError::AuthorizationDenied => Self::AuthorizationDenied,
            ArchivePurgeError::AuthorizationUnavailable => Self::AuthorizationUnavailable,
            ArchivePurgeError::CommandConflict => Self::CommandConflict,
            ArchivePurgeError::AuditUnavailable => Self::AuditUnavailable,
            ArchivePurgeError::Blocked(_) | ArchivePurgeError::Dependency => Self::Dependency,
        }
    }
}

impl From<ArchiveExportError> for ArchiveReadError {
    fn from(error: ArchiveExportError) -> Self {
        ArchivePurgeError::from(error).into()
    }
}

impl ArchivePurgeError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidRequest => "ARCHIVE_INVALID_REQUEST",
            Self::NotFound => "ARCHIVE_NOT_FOUND",
            Self::Incompatible => "ARCHIVE_INCOMPATIBLE",
            Self::Corrupt => "ARCHIVE_CORRUPT",
            Self::Blocked(_) => "PURGE_BLOCKED",
            Self::CommandConflict => "ARCHIVE_COMMAND_CONFLICT",
            Self::AuthorizationDenied => "ARCHIVE_PERMISSION_DENIED",
            Self::AuthorizationUnavailable | Self::Dependency => "ARCHIVE_UNAVAILABLE",
            Self::AuditUnavailable => "ARCHIVE_AUDIT_UNAVAILABLE",
        }
    }
}

pub struct ArchiveReader {
    archives: Arc<dyn ArchiveStorePort>,
    artifacts: Arc<dyn ArtifactStorePort>,
    authorizer: ArchiveExportAuthorizer,
    audit: ArchiveOperationAudit,
}

impl ArchiveReader {
    pub fn new(
        archives: Arc<dyn ArchiveStorePort>,
        artifacts: Arc<dyn ArtifactStorePort>,
        authorization: Arc<dyn AuthorizationPort>,
        audit: Arc<dyn AuditStorePort>,
    ) -> Result<Self, ArchiveReadError> {
        Ok(Self {
            archives,
            artifacts,
            authorizer: ArchiveExportAuthorizer::new(authorization),
            audit: ArchiveOperationAudit::new(audit).map_err(ArchiveReadError::from)?,
        })
    }

    pub async fn query(
        &self,
        context: &NodeContext,
        request: ArchiveReadQuery,
    ) -> Result<ArchiveQueryResult, ArchiveReadError> {
        context
            .execution
            .scope
            .validate()
            .map_err(|_| ArchiveReadError::InvalidRequest)?;
        let query = ArchiveQuery {
            workflow_id: request.workflow_id,
            archived_after: request.archived_after,
            archived_before: request.archived_before,
            terminal_status: request.terminal_status,
            archive_id: request.archive_id,
            page_size: request.page_size,
            after: None,
        };
        query.validate()?;
        self.authorizer
            .authorize_scope(context, AuthorizationPermission::WorkflowRead)
            .await
            .map_err(ArchiveReadError::from)?;
        let fingerprint = Self::filter_fingerprint(&context.execution.scope, &query)?;
        let mut query = query;
        query.after = request
            .cursor
            .as_deref()
            .map(|cursor| Self::decode_cursor(cursor, &fingerprint))
            .transpose()?;
        let page = self
            .archives
            .query_archives(&context.execution.scope, query)
            .await?;
        let executions = page
            .executions
            .into_iter()
            .map(|summary| ArchiveQueryEntry {
                age_seconds: Self::age_seconds(context.now(), summary.archived_at),
                summary,
                source: "archive".into(),
            })
            .collect();
        let next_cursor = page
            .next
            .map(|after| Self::encode_cursor(&fingerprint, after))
            .transpose()?;
        Ok(ArchiveQueryResult {
            executions,
            next_cursor,
        })
    }

    pub async fn get(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ArchivedExecutionDetail, ArchiveReadError> {
        self.authorizer
            .authorize_with(context, execution, AuthorizationPermission::WorkflowRead)
            .await
            .map_err(ArchiveReadError::from)?;
        self.get_verified(context, execution).await
    }

    pub async fn restore(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        command_id: String,
    ) -> Result<ArchiveRestoreResult, ArchiveReadError> {
        if command_id.trim().is_empty() || command_id.len() > 256 {
            return Err(ArchiveReadError::InvalidRequest);
        }
        self.authorizer
            .authorize_with(context, execution, AuthorizationPermission::WorkflowControl)
            .await
            .map_err(ArchiveReadError::from)?;
        let mut history = self.get_verified(context, execution).await?;
        let receipt = self
            .archives
            .mark_archive_restored(ArchiveRestoreRequest {
                scope: context.execution.scope.clone(),
                execution: execution.clone(),
                command_id: command_id.clone(),
                manifest_digest: history.archived.manifest_digest.clone(),
                now: context.now(),
            })
            .await?;
        self.audit
            .record(
                context,
                &command_id,
                "restore",
                "restored",
                Some(execution),
                receipt.restored_at,
            )
            .await
            .map_err(ArchiveReadError::from)?;
        #[cfg(feature = "metrics")]
        counter!(names::ARCHIVE_RESTORES_TOTAL, "outcome" => "completed").increment(1);
        history.restored_at = Some(receipt.restored_at);
        Ok(ArchiveRestoreResult {
            receipt,
            execution: history,
        })
    }

    async fn get_verified(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ArchivedExecutionDetail, ArchiveReadError> {
        execution
            .validate()
            .map_err(|_| ArchiveReadError::InvalidRequest)?;
        context
            .execution
            .scope
            .validate()
            .map_err(|_| ArchiveReadError::InvalidRequest)?;
        let now = context.now();
        let expires_at = now
            .checked_add_signed(
                ChronoDuration::from_std(MAX_ARCHIVE_READ_LEASE)
                    .map_err(|_| ArchiveReadError::InvalidRequest)?,
            )
            .ok_or(ArchiveReadError::InvalidRequest)?;
        let reader_id = Uuid::new_v4().to_string();
        self.archives
            .acquire_archive_read_lease(ArchiveReadLeaseRequest {
                scope: context.execution.scope.clone(),
                execution: execution.clone(),
                reader_id: reader_id.clone(),
                expires_at,
                now,
            })
            .await?;
        let result = self.load_and_verify(context, execution).await;
        let release = self
            .archives
            .release_archive_read_lease(&context.execution.scope, execution, &reader_id)
            .await;
        match (result, release) {
            (Ok(history), Ok(())) => Ok(history),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error.into()),
        }
    }

    async fn load_and_verify(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ArchivedExecutionDetail, ArchiveReadError> {
        let archived = self
            .archives
            .archived_execution(&context.execution.scope, execution)
            .await?
            .ok_or(ArchiveReadError::NotFound)?;
        self.verify_archive(context, execution, &archived).await?;
        let page = self
            .archives
            .query_archives(
                &context.execution.scope,
                ArchiveQuery {
                    archive_id: Some(archived.archive_id.clone()),
                    page_size: 1,
                    workflow_id: None,
                    archived_after: None,
                    archived_before: None,
                    terminal_status: None,
                    after: None,
                },
            )
            .await?;
        let summary = page
            .executions
            .into_iter()
            .find(|summary| summary.execution == *execution)
            .ok_or(ArchiveReadError::NotFound)?;
        Ok(ArchivedExecutionDetail {
            age_seconds: Self::age_seconds(context.now(), summary.archived_at),
            archived_at: summary.archived_at,
            restored_at: summary.restored_at,
            source: "archive".into(),
            events: self.read_verified_events(context, &archived).await?,
            archived,
        })
    }

    async fn read_verified_events(
        &self,
        context: &NodeContext,
        archived: &ArchivedExecution,
    ) -> Result<Vec<serde_json::Value>, ArchiveReadError> {
        if archived
            .manifest
            .objects
            .iter()
            .try_fold(0u64, |total, object| total.checked_add(object.bytes))
            .is_none_or(|total_bytes| total_bytes > MAX_ARCHIVE_READ_BYTES)
        {
            return Err(ArchiveReadError::QuotaExceeded);
        }
        let mut events = Vec::new();
        let mut expected_sequence = archived.manifest.journal_start;

        for object in &archived.manifest.objects {
            let mut stream = self
                .artifacts
                .open_read(context, &object.artifact)
                .await
                .map_err(|_| ArchiveReadError::Corrupt)?;
            let object_capacity =
                usize::try_from(object.bytes).map_err(|_| ArchiveReadError::QuotaExceeded)?;
            let mut bytes = Vec::with_capacity(object_capacity);
            let mut hasher = Sha256::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|_| ArchiveReadError::Corrupt)?;
                let next_len = bytes
                    .len()
                    .checked_add(chunk.len())
                    .filter(|len| *len <= object_capacity)
                    .ok_or(ArchiveReadError::Corrupt)?;
                hasher.update(&chunk);
                bytes.extend_from_slice(&chunk);
                if bytes.len() != next_len {
                    return Err(ArchiveReadError::Corrupt);
                }
            }
            if bytes.len() != object_capacity
                || format!("sha256:{}", hex::encode(hasher.finalize())) != object.sha256
            {
                return Err(ArchiveReadError::Corrupt);
            }

            for line in bytes
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
            {
                let event: serde_json::Value =
                    serde_json::from_slice(line).map_err(|_| ArchiveReadError::Corrupt)?;
                let sequence = event
                    .get("sequence")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or(ArchiveReadError::Corrupt)?;
                let execution_id = event
                    .get("execution")
                    .and_then(|execution| execution.get("executionId"))
                    .and_then(serde_json::Value::as_str);
                let run_id = event
                    .get("execution")
                    .and_then(|execution| execution.get("runId"))
                    .and_then(serde_json::Value::as_str);
                if sequence != expected_sequence
                    || execution_id != Some(archived.manifest.execution.execution_id.as_str())
                    || run_id != Some(archived.manifest.execution.run_id.as_str())
                {
                    return Err(ArchiveReadError::Corrupt);
                }
                expected_sequence = expected_sequence
                    .checked_add(1)
                    .ok_or(ArchiveReadError::Corrupt)?;
                events.push(event);
            }
            if expected_sequence != object.last_sequence.saturating_add(1) {
                return Err(ArchiveReadError::Corrupt);
            }
        }
        if expected_sequence != archived.manifest.journal_end.saturating_add(1) {
            return Err(ArchiveReadError::Corrupt);
        }
        Ok(events)
    }

    async fn verify_archive(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        archived: &ArchivedExecution,
    ) -> Result<(), ArchiveReadError> {
        if archived.manifest.version != ARCHIVE_MANIFEST_VERSION {
            return Err(ArchiveReadError::Incompatible);
        }
        if archived.manifest.redaction_version != Some(ARCHIVE_PAYLOAD_REDACTION_VERSION) {
            return Err(ArchiveReadError::Incompatible);
        }
        if archived.manifest.engine_semantics != ENGINE_SEMANTICS_VERSION {
            return Err(ArchiveReadError::Incompatible);
        }
        if archived.manifest.validate().is_err()
            || archived.manifest.checksum != archived.manifest_digest
            || archived.manifest.scope != context.execution.scope
            || archived.manifest.execution != *execution
        {
            return Err(ArchiveReadError::Corrupt);
        }
        let artifact_scope = ArchiveExporter::artifact_scope(&context.execution.scope)
            .map_err(|_| ArchiveReadError::InvalidRequest)?;
        if archived.manifest_artifact.scope != artifact_scope
            || archived
                .manifest
                .objects
                .iter()
                .any(|object| object.artifact.scope != artifact_scope)
        {
            return Err(ArchiveReadError::Corrupt);
        }
        let total_bytes = archived
            .manifest
            .objects
            .iter()
            .try_fold(0u64, |total, object| total.checked_add(object.bytes))
            .ok_or(ArchiveReadError::QuotaExceeded)?;
        if total_bytes > ARTIFACT_MAX_BYTES {
            return Err(ArchiveReadError::QuotaExceeded);
        }
        let manifest_bytes =
            serde_json::to_vec(&archived.manifest).map_err(|_| ArchiveReadError::Corrupt)?;
        let manifest_digest = ArtifactScope::content_hash(&manifest_bytes);
        self.artifacts
            .verify_content_digest(context, &archived.manifest_artifact, &manifest_digest)
            .await
            .map_err(|_| ArchiveReadError::Corrupt)?;
        for object in &archived.manifest.objects {
            self.artifacts
                .verify_content_digest(context, &object.artifact, &object.sha256)
                .await
                .map_err(|_| ArchiveReadError::Corrupt)?;
        }
        Ok(())
    }

    fn filter_fingerprint(
        scope: &ProductScope,
        query: &ArchiveQuery,
    ) -> Result<String, ArchiveReadError> {
        let bytes = serde_json::to_vec(&(
            scope,
            &query.workflow_id,
            query.archived_after,
            query.archived_before,
            query.terminal_status,
            &query.archive_id,
            query.page_size,
        ))
        .map_err(|_| ArchiveReadError::InvalidRequest)?;
        Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
    }

    fn decode_cursor(
        cursor: &str,
        fingerprint: &str,
    ) -> Result<ArchiveQueryCursor, ArchiveReadError> {
        if cursor.is_empty() || cursor.len() > 4096 {
            return Err(ArchiveReadError::CursorInvalid);
        }
        let bytes = hex::decode(cursor).map_err(|_| ArchiveReadError::CursorInvalid)?;
        let payload: ArchiveCursorPayload =
            serde_json::from_slice(&bytes).map_err(|_| ArchiveReadError::CursorInvalid)?;
        if payload.version != 1 || payload.filter_fingerprint != fingerprint {
            return Err(ArchiveReadError::CursorInvalid);
        }
        Ok(payload.after)
    }

    fn encode_cursor(
        fingerprint: &str,
        after: ArchiveQueryCursor,
    ) -> Result<String, ArchiveReadError> {
        let bytes = serde_json::to_vec(&ArchiveCursorPayload {
            version: 1,
            filter_fingerprint: fingerprint.into(),
            after,
        })
        .map_err(|_| ArchiveReadError::Dependency)?;
        Ok(hex::encode(bytes))
    }

    fn age_seconds(now: DateTime<Utc>, archived_at: DateTime<Utc>) -> u64 {
        now.signed_duration_since(archived_at).num_seconds().max(0) as u64
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ArchiveCursorPayload {
    version: u8,
    filter_fingerprint: String,
    after: ArchiveQueryCursor,
}

#[cfg(test)]
mod tests {
    use super::{ArchiveReadError, ArchiveReader};
    use chrono::Utc;
    use flektor_contracts::domain::{context::ProductScope, workflow::WorkflowStatus};
    use flektor_contracts::ports::{ArchiveQuery, ArchiveQueryCursor};

    #[test]
    fn archive_cursor_is_bound_to_scope_and_filters() {
        // Arrange
        let scope = ProductScope::new("org-a", "project-a", "production").expect("scope");
        let query = ArchiveQuery {
            workflow_id: Some("orders".into()),
            archived_after: None,
            archived_before: None,
            terminal_status: Some(WorkflowStatus::Succeeded),
            archive_id: None,
            page_size: 10,
            after: None,
        };
        let cursor = ArchiveQueryCursor {
            archived_at: Utc::now(),
            archive_id: "archive-1".into(),
        };
        let fingerprint = ArchiveReader::filter_fingerprint(&scope, &query).expect("fingerprint");

        // Act
        let encoded = ArchiveReader::encode_cursor(&fingerprint, cursor.clone()).expect("cursor");
        let decoded = ArchiveReader::decode_cursor(&encoded, &fingerprint).expect("decode");
        let other_scope = ProductScope::new("org-b", "project-a", "production").expect("scope");
        let other_fingerprint =
            ArchiveReader::filter_fingerprint(&other_scope, &query).expect("fingerprint");

        // Assert
        assert_eq!(decoded, cursor);
        assert!(matches!(
            ArchiveReader::decode_cursor(&encoded, &other_fingerprint),
            Err(ArchiveReadError::CursorInvalid)
        ));
    }

    #[test]
    fn archive_errors_keep_their_stable_codes() {
        // Arrange
        let errors = [
            (ArchiveReadError::NotFound, "ARCHIVE_NOT_FOUND"),
            (ArchiveReadError::Incompatible, "ARCHIVE_INCOMPATIBLE"),
            (ArchiveReadError::Corrupt, "ARCHIVE_CORRUPT"),
            (
                ArchiveReadError::AuthorizationDenied,
                "ARCHIVE_PERMISSION_DENIED",
            ),
        ];

        // Act
        let codes = errors
            .iter()
            .map(|(error, _)| error.code())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(
            codes,
            errors.iter().map(|(_, code)| *code).collect::<Vec<_>>()
        );
    }
}

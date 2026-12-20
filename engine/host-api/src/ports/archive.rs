use crate::domain::{
    context::{ExecutionRef, ProductScope},
    state::{RetentionConfigError, ScopeRetentionPolicy},
    workflow::WorkflowStatus,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;
use thiserror::Error;

use super::{ArchiveManifest, ArtifactRef};
use crate::ports::ExecutionEvent;

pub const ARCHIVE_QUERY_MAX_PAGE_SIZE: u16 = 100;
pub const ARCHIVE_PAYLOAD_REDACTION_VERSION: u16 = 1;

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum ArchiveEventRedactionError {
    #[error("archive event could not be redacted")]
    InvalidEvent,
}

/// Applies the owning workflow's redaction policy before an event is written to an archive.
pub trait ArchiveEventRedactor: Send + Sync {
    fn version(&self) -> u16;

    fn redact(&self, event: &ExecutionEvent) -> Result<Value, ArchiveEventRedactionError>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScopeRetentionPolicyReceipt {
    pub command_id: String,
    pub fingerprint: String,
    pub revision: u64,
    pub policy: ScopeRetentionPolicy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeRetentionPolicyState {
    pub revision: u64,
    pub policy: ScopeRetentionPolicy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchivePolicyWrite {
    pub policy: ScopeRetentionPolicy,
    pub expected_revision: Option<u64>,
    pub command_id: String,
}

pub struct ArchiveClaimRequest<'a> {
    pub scope: &'a ProductScope,
    pub execution: &'a ExecutionRef,
    pub owner_id: &'a str,
    pub lease_duration: Duration,
    pub max_concurrent_per_scope: u16,
    pub max_exports_per_minute: u16,
    pub expected_policy_revision: u64,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArchiveBlockReason {
    ExecutionNotFound,
    ExecutionNotTerminal,
    AlreadyArchived,
    PendingOutbox,
    PendingControlReceipt,
    PendingActivation,
    PendingFlowControlRelease,
    ActiveNodeClaim,
    IncompleteJournal,
}

#[derive(Debug, Error)]
pub enum ArchiveStoreError {
    #[error("scope retention policy is invalid")]
    InvalidPolicy(#[from] RetentionConfigError),
    #[error("archive request is invalid")]
    InvalidRequest,
    #[error("scope retention policy revision conflicts with stored state")]
    RevisionConflict,
    #[error("archive operation is blocked")]
    Blocked(ArchiveBlockReason),
    #[error("archive export is already leased")]
    LeaseBusy,
    #[error("archive quota is exhausted for this scope")]
    QuotaExceeded,
    #[error("archive lease is stale")]
    StaleLease,
    #[error("scope retention policy changed during archive export")]
    StalePolicy,
    #[error("archive storage operation failed")]
    Storage,
    #[error("archive was not found")]
    NotFound,
    #[error("archive purge is blocked")]
    PurgeBlocked,
    #[error("archive command id conflicts with an earlier command")]
    CommandConflict,
    #[error("archive objects were not verified within the purge window")]
    VerificationExpired,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveLease {
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub archive_id: String,
    pub owner_id: String,
    pub fence: u64,
    pub revision: i64,
    pub policy_revision: u64,
    pub first_sequence: u64,
    pub last_sequence: u64,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedExecution {
    pub archive_id: String,
    pub manifest_digest: String,
    pub manifest: ArchiveManifest,
    pub manifest_artifact: ArtifactRef,
    pub read_point: u64,
    pub archived_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveQuery {
    pub workflow_id: Option<String>,
    pub archived_after: Option<DateTime<Utc>>,
    pub archived_before: Option<DateTime<Utc>>,
    pub terminal_status: Option<WorkflowStatus>,
    pub archive_id: Option<String>,
    pub page_size: u16,
    pub after: Option<ArchiveQueryCursor>,
}

impl ArchiveQuery {
    pub fn validate(&self) -> Result<(), ArchiveStoreError> {
        if self.page_size == 0
            || self.page_size > ARCHIVE_QUERY_MAX_PAGE_SIZE
            || self
                .workflow_id
                .as_ref()
                .is_some_and(|value| value.trim().is_empty() || value.len() > 256)
            || self
                .archive_id
                .as_ref()
                .is_some_and(|value| value.trim().is_empty() || value.len() > 256)
            || self
                .archived_after
                .as_ref()
                .zip(self.archived_before.as_ref())
                .is_some_and(|(after, before)| after >= before)
            || self.after.as_ref().is_some_and(|cursor| {
                cursor.archive_id.trim().is_empty() || cursor.archive_id.len() > 256
            })
        {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveQueryCursor {
    pub archived_at: DateTime<Utc>,
    pub archive_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchivedExecutionSummary {
    pub archive_id: String,
    pub execution: ExecutionRef,
    pub workflow_id: String,
    pub terminal_status: WorkflowStatus,
    pub archived_at: DateTime<Utc>,
    pub purged_at: Option<DateTime<Utc>>,
    pub restored_at: Option<DateTime<Utc>>,
    pub manifest_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveQueryPage {
    pub executions: Vec<ArchivedExecutionSummary>,
    pub next: Option<ArchiveQueryCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveReadLeaseRequest {
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub reader_id: String,
    pub expires_at: DateTime<Utc>,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveRestoreRequest {
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub command_id: String,
    pub manifest_digest: String,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveRestoreReceipt {
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub archive_id: String,
    pub command_id: String,
    pub fingerprint: String,
    pub restored_at: DateTime<Utc>,
    pub duplicate: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PurgeBlocker {
    OutboxUnconfirmed,
    ActivationRequired,
    ReceiptRequired,
    LiveReference,
    ReplayPending,
    ReadInProgress,
    Hold,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchivePurgeRequest {
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub command_id: String,
    pub manifest_digest: String,
    pub verified_at: DateTime<Utc>,
    pub verified_within: Duration,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchivePurgeReceipt {
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub archive_id: String,
    pub command_id: String,
    pub fingerprint: String,
    pub verified_at: DateTime<Utc>,
    pub purged_at: DateTime<Utc>,
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveHoldRequest {
    pub scope: ProductScope,
    pub execution: Option<ExecutionRef>,
    pub command_id: String,
    pub held: bool,
    pub reason: String,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveHoldReceipt {
    pub scope: ProductScope,
    pub execution: Option<ExecutionRef>,
    pub command_id: String,
    pub fingerprint: String,
    pub held: bool,
    pub recorded_at: DateTime<Utc>,
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArchiveClaim {
    Lease(ArchiveLease),
    Archived(Box<ArchivedExecution>),
}

#[async_trait]
pub trait ArchiveStorePort: Send + Sync {
    async fn scope_policy(
        &self,
        scope: &ProductScope,
    ) -> Result<Option<ScopeRetentionPolicyState>, ArchiveStoreError>;

    async fn write_scope_policy(
        &self,
        request: ArchivePolicyWrite,
        now: DateTime<Utc>,
    ) -> Result<ScopeRetentionPolicyReceipt, ArchiveStoreError>;

    async fn claim_archive(
        &self,
        request: ArchiveClaimRequest<'_>,
    ) -> Result<ArchiveClaim, ArchiveStoreError>;

    async fn record_archive(
        &self,
        lease: &ArchiveLease,
        manifest: ArchiveManifest,
        manifest_artifact: ArtifactRef,
        archive_keep: Option<Duration>,
        now: DateTime<Utc>,
    ) -> Result<ArchivedExecution, ArchiveStoreError>;

    async fn release_archive_lease(
        &self,
        lease: &ArchiveLease,
        now: DateTime<Utc>,
    ) -> Result<(), ArchiveStoreError>;

    async fn archived_execution(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
    ) -> Result<Option<ArchivedExecution>, ArchiveStoreError>;

    async fn query_archives(
        &self,
        scope: &ProductScope,
        query: ArchiveQuery,
    ) -> Result<ArchiveQueryPage, ArchiveStoreError>;

    async fn acquire_archive_read_lease(
        &self,
        request: ArchiveReadLeaseRequest,
    ) -> Result<(), ArchiveStoreError>;

    async fn release_archive_read_lease(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        reader_id: &str,
    ) -> Result<(), ArchiveStoreError>;

    async fn mark_archive_restored(
        &self,
        request: ArchiveRestoreRequest,
    ) -> Result<ArchiveRestoreReceipt, ArchiveStoreError>;

    async fn set_retention_hold(
        &self,
        request: ArchiveHoldRequest,
    ) -> Result<ArchiveHoldReceipt, ArchiveStoreError>;

    async fn purge_blockers(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
    ) -> Result<Vec<PurgeBlocker>, ArchiveStoreError>;

    async fn purge_archived(
        &self,
        request: ArchivePurgeRequest,
    ) -> Result<Result<ArchivePurgeReceipt, Vec<PurgeBlocker>>, ArchiveStoreError>;
}

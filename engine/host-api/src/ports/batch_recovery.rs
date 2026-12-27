//! Host-owned recovery previews and their bounded short-lived store contract.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;

use crate::domain::context::Principal;

use super::{
    ExecutionRef, ProductScope, VisibilityConsistency, VisibilityFilter, VisibilityTimeRange,
};
use crate::ports::runtime::ConnectorKey;

pub const DEFAULT_BATCH_RECOVERY_MAX_EXECUTIONS: usize = 10_000;
pub const MAX_BATCH_RECOVERY_MAX_EXECUTIONS: usize = 1_000_000;
pub const DEFAULT_BATCH_RECOVERY_PREVIEW_TTL_SECONDS: u64 = 900;
pub const MAX_BATCH_RECOVERY_PREVIEW_TTL_SECONDS: u64 = 3_600;
pub const DEFAULT_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE: usize = 10;
pub const MAX_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE: usize = 100;
pub const DEFAULT_BATCH_RECOVERY_MAX_IN_FLIGHT: usize = 50;
pub const MAX_BATCH_RECOVERY_MAX_IN_FLIGHT: usize = 1_024;
pub const DEFAULT_BATCH_RECOVERY_RATE_PER_SECOND: usize = 20;
pub const MAX_BATCH_RECOVERY_RATE_PER_SECOND: usize = 10_000;
pub const DEFAULT_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD: usize = 20;
pub const MAX_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD: usize = 10_000;

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BatchSelector {
    pub workflow_id: Option<String>,
    pub pinned_workflow_version: Option<String>,
    pub pinned_build_id: Option<String>,
    #[serde(default)]
    pub statuses: Vec<String>,
    #[serde(default)]
    pub error_codes: Vec<String>,
    #[serde(default)]
    pub error_classes: Vec<String>,
    pub failed_node: Option<String>,
    pub window: Option<VisibilityTimeRange>,
}

impl BatchSelector {
    pub fn validate(&self) -> Result<(), BatchStoreError> {
        let mut values = self
            .workflow_id
            .iter()
            .chain(self.pinned_workflow_version.iter())
            .chain(self.pinned_build_id.iter())
            .chain(self.statuses.iter())
            .chain(self.error_codes.iter())
            .chain(self.error_classes.iter())
            .chain(self.failed_node.iter());
        if values.any(|value| value.trim().is_empty() || value.trim() != value || value.len() > 256)
            || self.error_codes.len() + self.error_classes.len() > 32
            || self.statuses.len() > 4
            || self.statuses.iter().any(|status| {
                !matches!(status.as_str(), "failed" | "running" | "waiting" | "paused")
            })
        {
            return Err(BatchStoreError::InvalidSelector);
        }
        if self
            .window
            .as_ref()
            .is_some_and(|window| window.validate().is_err())
        {
            return Err(BatchStoreError::InvalidSelector);
        }
        Ok(())
    }

    #[must_use]
    pub fn visibility_filter(&self) -> VisibilityFilter {
        VisibilityFilter {
            workflow_ids: self.workflow_id.iter().cloned().collect(),
            workflow_versions: Vec::new(),
            pinned_workflow_versions: self.pinned_workflow_version.iter().cloned().collect(),
            pinned_build_ids: self.pinned_build_id.iter().cloned().collect(),
            statuses: self.statuses.clone(),
            finished_at: self.window.clone(),
            error_classes: self.error_classes.clone(),
            error_codes: self.error_codes.clone(),
            failed_node: self.failed_node.clone(),
            ..VisibilityFilter::default()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum BatchAction {
    RerunFromFailedNode,
    RestartAsNew,
    Migrate { target_version: String },
    Cancel { reason: String },
    Terminate { reason: String },
}

impl BatchAction {
    pub fn validate(&self) -> Result<(), BatchStoreError> {
        let valid = match self {
            Self::RerunFromFailedNode | Self::RestartAsNew => true,
            Self::Migrate { target_version } => {
                !target_version.trim().is_empty()
                    && target_version.trim() == target_version
                    && target_version.len() <= 128
            }
            Self::Cancel { reason } | Self::Terminate { reason } => {
                !reason.trim().is_empty() && reason.trim() == reason && reason.len() <= 512
            }
        };
        if valid {
            Ok(())
        } else {
            Err(BatchStoreError::InvalidSelector)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchState {
    Running,
    Paused,
    Tripped,
    Completed,
    Cancelled,
}

impl BatchState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Tripped => "tripped",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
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

impl BatchItemOutcome {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Processing => "processing",
            Self::Restarted => "restarted",
            Self::Migrated => "migrated",
            Self::Cancelled => "cancelled",
            Self::Terminated => "terminated",
            Self::Blocked => "blocked",
            Self::Skipped => "skipped",
            Self::Conflict => "conflict",
            Self::Ineligible => "ineligible",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchReceipt {
    pub scope: ProductScope,
    pub principal: String,
    pub batch_id: String,
    pub command_id: String,
    pub preview_id: String,
    pub preview_digest: String,
    pub selector: BatchSelector,
    pub action: BatchAction,
    pub state: BatchState,
    pub total: u64,
    pub eligible: u64,
    pub restarted: u64,
    pub skipped: u64,
    pub conflicts: u64,
    pub ineligible: u64,
    pub failed: u64,
    pub consecutive_failures: u64,
    pub revision: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub deadline_at: DateTime<Utc>,
}

#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchCursor {
    pub updated_at: DateTime<Utc>,
    pub batch_id: String,
}

#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchCandidate {
    pub scope: ProductScope,
    pub batch_id: String,
    pub principal: Principal,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchStartRequest {
    pub scope: ProductScope,
    pub principal: Principal,
    pub batch_id: String,
    pub command_id: String,
    pub fingerprint: String,
    pub preview: BatchPreviewSummary,
    pub selector: BatchSelector,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchStartOutcome {
    Started(BatchReceipt),
    Existing(BatchReceipt),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchWorkItem {
    pub ordinal: u64,
    pub preview: BatchPreviewItem,
    pub command_id: String,
    pub outcome: BatchItemOutcome,
    pub error_code: Option<String>,
    pub migration_receipt_id: Option<String>,
    pub blocker_codes: Vec<String>,
    pub unblocks_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchWorkClaim {
    pub fence: u64,
    pub lease_expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchItemResult {
    pub outcome: BatchItemOutcome,
    pub error_code: Option<String>,
    pub migration_receipt_id: Option<String>,
    pub blocker_codes: Vec<String>,
    pub unblocks_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchCommandReceipt {
    pub command_id: String,
    pub batch: BatchReceipt,
    pub duplicate: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct BatchPreviewCompletion<'a> {
    pub scope: &'a ProductScope,
    pub preview_id: &'a str,
    pub digest: &'a str,
    pub total: u64,
    pub eligible: u64,
    pub ineligible: u64,
    pub consistency: &'a VisibilityConsistency,
}

#[derive(Clone, Debug)]
pub struct BatchItemCompletion<'a> {
    pub scope: &'a ProductScope,
    pub batch_id: &'a str,
    pub owner_id: &'a str,
    pub fence: u64,
    pub ordinal: u64,
    pub result: BatchItemResult,
    pub failure_threshold: usize,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug)]
pub struct BatchControlCommand<'a> {
    pub scope: &'a ProductScope,
    pub batch_id: &'a str,
    pub command_id: &'a str,
    pub principal: &'a str,
    pub fingerprint: &'a str,
    pub expected_revision: u64,
    pub action: BatchControlAction,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchControlAction {
    Pause,
    Resume,
    Cancel,
}

impl BatchControlAction {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Cancel => "cancel",
        }
    }
}

impl BatchAction {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::RerunFromFailedNode => "rerun_from_failed_node",
            Self::RestartAsNew => "restart_as_new",
            Self::Migrate { .. } => "migrate",
            Self::Cancel { .. } => "cancel",
            Self::Terminate { .. } => "terminate",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum BatchExecutionAction {
    RerunFrom { node: String },
    RestartAsNew,
    Migrate { target_version: String },
    Cancel { reason: String },
    Terminate { reason: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchIneligibleReason {
    Purged,
    Stateless,
    ActiveLease,
    RevisionChanged,
    VersionNotRegistered,
    NoReusablePrefix,
    NotFailed,
}

impl BatchIneligibleReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Purged => "purged",
            Self::Stateless => "stateless",
            Self::ActiveLease => "active_lease",
            Self::RevisionChanged => "revision_changed",
            Self::VersionNotRegistered => "version_not_registered",
            Self::NoReusablePrefix => "no_reusable_prefix",
            Self::NotFailed => "not_failed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum BatchWarning {
    RiskyChange { path: String },
    NodeRemoved { node: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchPreviewItem {
    pub execution: ExecutionRef,
    pub observed_revision: i64,
    pub eligible: bool,
    pub reason: Option<BatchIneligibleReason>,
    pub action: Option<BatchExecutionAction>,
    #[serde(default)]
    pub warnings: Vec<BatchWarning>,
    #[serde(default)]
    pub plan_class: Option<String>,
    #[serde(default)]
    pub blocker_codes: Vec<String>,
    #[serde(default)]
    pub unblocks_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchPreviewSummary {
    pub scope: ProductScope,
    pub preview_id: String,
    pub action: BatchAction,
    pub selector: BatchSelector,
    pub digest: String,
    pub expires_at: DateTime<Utc>,
    pub total: u64,
    pub eligible: u64,
    pub ineligible: u64,
    pub consistency: VisibilityConsistency,
    pub by_plan_class: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchPreviewPage {
    pub summary: BatchPreviewSummary,
    pub items: Vec<BatchPreviewItem>,
    pub next_offset: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum BatchStoreError {
    #[error("batch recovery selector is invalid")]
    InvalidSelector,
    #[error("batch recovery preview capacity is exhausted")]
    Capacity,
    #[error("batch recovery preview exceeds its configured item limit")]
    ItemLimit,
    #[error("batch recovery preview is unavailable")]
    Unavailable,
    #[error("batch recovery preview is expired or does not exist")]
    NotFound,
    #[error("batch recovery preview state is inconsistent")]
    Conflict,
    #[error("batch recovery command is already in progress")]
    InProgress,
    #[error("batch recovery state does not allow this command")]
    InvalidState,
}

#[async_trait]
pub trait BatchPreviewPort: Send + Sync {
    async fn begin_preview(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        action: BatchAction,
        selector: &BatchSelector,
        expires_at: DateTime<Utc>,
        max_previews_per_scope: usize,
    ) -> Result<(), BatchStoreError>;

    async fn append_preview_items(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        items: &[BatchPreviewItem],
        max_items: usize,
    ) -> Result<(), BatchStoreError>;

    async fn complete_preview(
        &self,
        completion: BatchPreviewCompletion<'_>,
    ) -> Result<(), BatchStoreError>;

    async fn load_preview(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchPreviewSummary>, BatchStoreError>;

    async fn load_preview_page(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        offset: u64,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<BatchPreviewPage, BatchStoreError>;

    async fn delete_preview(
        &self,
        scope: &ProductScope,
        preview_id: &str,
    ) -> Result<(), BatchStoreError>;
}

#[async_trait]
pub trait BatchLedgerPort: Send + Sync {
    async fn begin_batch(
        &self,
        request: BatchStartRequest,
    ) -> Result<BatchStartOutcome, BatchStoreError>;

    async fn list_recoverable_batches(
        &self,
        now: DateTime<Utc>,
        after: Option<BatchCursor>,
        limit: usize,
    ) -> Result<Vec<BatchCandidate>, BatchStoreError>;

    async fn load_batch(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchReceipt>, BatchStoreError>;

    async fn load_batch_by_command(
        &self,
        scope: &ProductScope,
        command_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchReceipt>, BatchStoreError>;

    async fn load_control_receipt(
        &self,
        scope: &ProductScope,
        command_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchCommandReceipt>, BatchStoreError>;

    async fn load_batch_page(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        offset: u64,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<(BatchReceipt, Vec<BatchWorkItem>, Option<u64>), BatchStoreError>;

    async fn claim_batch(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        owner_id: &str,
        lease_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchWorkClaim>, BatchStoreError>;

    async fn renew_batch_claim(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        owner_id: &str,
        fence: u64,
        lease_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<bool, BatchStoreError>;

    async fn release_batch_claim(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        owner_id: &str,
        fence: u64,
    ) -> Result<bool, BatchStoreError>;

    async fn load_pending_batch_items(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<Vec<BatchWorkItem>, BatchStoreError>;

    async fn mark_batch_items_processing(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        owner_id: &str,
        fence: u64,
        ordinals: &[u64],
        now: DateTime<Utc>,
    ) -> Result<(), BatchStoreError>;

    async fn complete_batch_item(
        &self,
        completion: BatchItemCompletion<'_>,
    ) -> Result<BatchReceipt, BatchStoreError>;

    async fn control_batch(
        &self,
        command: BatchControlCommand<'_>,
    ) -> Result<BatchCommandReceipt, BatchStoreError>;
}

pub const BATCH_RECOVERY_PREVIEW_PORT_NAME: &str = "batch_recovery_preview";
pub const BATCH_RECOVERY_LEDGER_PORT_NAME: &str = "batch_recovery_ledger";

pub struct BatchPreviewConnectorKey;

impl ConnectorKey for BatchPreviewConnectorKey {
    type Port = dyn BatchPreviewPort;

    const NAME: &'static str = BATCH_RECOVERY_PREVIEW_PORT_NAME;
}

pub struct BatchLedgerConnectorKey;

impl ConnectorKey for BatchLedgerConnectorKey {
    type Port = dyn BatchLedgerPort;

    const NAME: &'static str = BATCH_RECOVERY_LEDGER_PORT_NAME;
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::{BatchAction, BatchSelector, BatchStoreError};
    use crate::ports::VisibilityTimeRange;

    #[test]
    fn selector_maps_version_build_and_status_filters_to_visibility() {
        // Arrange
        let selector = BatchSelector {
            workflow_id: Some("orders".into()),
            pinned_workflow_version: Some("1.2.0".into()),
            pinned_build_id: Some("build-a".into()),
            statuses: vec!["running".into(), "paused".into()],
            error_codes: vec!["NODE_FAILED".into()],
            error_classes: vec!["terminal".into()],
            failed_node: Some("charge".into()),
            window: Some(VisibilityTimeRange {
                from: Some(Utc.timestamp_opt(10, 0).single().expect("timestamp")),
                to: Some(Utc.timestamp_opt(20, 0).single().expect("timestamp")),
            }),
        };

        // Act
        let filter = selector.visibility_filter();

        // Assert
        assert_eq!(filter.workflow_ids, ["orders"]);
        assert!(filter.workflow_versions.is_empty());
        assert_eq!(filter.pinned_workflow_versions, ["1.2.0"]);
        assert_eq!(filter.pinned_build_ids, ["build-a"]);
        assert_eq!(filter.statuses, ["running", "paused"]);
        assert_eq!(filter.error_codes, ["NODE_FAILED"]);
        assert_eq!(filter.failed_node.as_deref(), Some("charge"));
        assert_eq!(filter.finished_at, selector.window);
    }

    #[test]
    fn selector_rejects_statuses_outside_batch_operation_scope() {
        // Arrange
        let selector = BatchSelector {
            statuses: vec!["completed".into()],
            ..BatchSelector::default()
        };

        // Act
        let result = selector.validate();

        // Assert
        assert_eq!(result, Err(BatchStoreError::InvalidSelector));
    }

    #[test]
    fn selector_rejects_unknown_or_invalid_terms_without_echoing_values() {
        // Arrange
        let selector = BatchSelector {
            failed_node: Some("  secret-node-value".into()),
            ..BatchSelector::default()
        };

        // Act
        let error = selector
            .validate()
            .expect_err("leading whitespace is invalid");

        // Assert
        assert_eq!(error, BatchStoreError::InvalidSelector);
        assert!(!error.to_string().contains("secret-node-value"));
    }

    #[test]
    fn recovery_actions_have_stable_wire_names() {
        // Arrange
        let actions = [BatchAction::RerunFromFailedNode, BatchAction::RestartAsNew];

        // Act
        let encoded =
            actions.map(|action| serde_json::to_value(action).expect("action serializes"));

        // Assert
        assert_eq!(
            encoded,
            [
                serde_json::json!({"type": "rerun_from_failed_node"}),
                serde_json::json!({"type": "restart_as_new"}),
            ]
        );
    }
}

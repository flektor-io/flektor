//! Scoped schedule records and the durable control port.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc as SyncArc;
use std::time::Duration as TimeDuration;

use crate::domain::context::{ExecutionRef, ProductScope};
use crate::domain::error::CoreError;
use crate::ports::{AdminAuditPort, ConnectorKey};

/// Runtime port name of the durable schedule store.
pub const SCHEDULE_STORE_PORT_NAME: &str = "schedule_store";

/// Runtime connector key for the durable schedule store.
pub struct ScheduleStoreConnectorKey;

impl ConnectorKey for ScheduleStoreConnectorKey {
    type Port = dyn ScheduleStorePort;

    const NAME: &'static str = SCHEDULE_STORE_PORT_NAME;
}

pub const MAX_SCHEDULE_ID_BYTES: usize = 128;
pub const MAX_SCHEDULE_PAGE_SIZE: u32 = 200;
pub const MAX_SCHEDULE_CATCH_UP: u32 = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "mode", content = "count")]
pub enum ScheduleCatchUp {
    Skip,
    Bounded(u32),
}

impl ScheduleCatchUp {
    pub fn validate(self) -> Result<(), CoreError> {
        match self {
            Self::Bounded(count) if count == 0 || count > MAX_SCHEDULE_CATCH_UP => {
                Err(CoreError::InvalidCommand {
                    reason: "schedule catch-up bound is invalid".into(),
                })
            }
            _ => Ok(()),
        }
    }

    pub fn limit(self) -> u32 {
        match self {
            Self::Skip => 0,
            Self::Bounded(count) => count,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleStatus {
    Active,
    Paused,
    Deleted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum ScheduleTarget {
    Version { version: String },
    VersionTag { version_tag: String },
}

impl ScheduleTarget {
    #[must_use]
    pub fn selector_value(&self) -> &str {
        match self {
            Self::Version { version } => version,
            Self::VersionTag { version_tag } => version_tag,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleRecord {
    pub scope: ProductScope,
    pub schedule_id: String,
    pub workflow_id: String,
    pub target: ScheduleTarget,
    pub spec: Value,
    pub revision: u64,
    pub status: ScheduleStatus,
    pub next_run_at: Option<DateTime<Utc>>,
    pub last_occurrence_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ScheduleMutation {
    Create {
        workflow_id: String,
        target: ScheduleTarget,
        spec: Value,
        next_run_at: DateTime<Utc>,
    },
    Update {
        workflow_id: String,
        target: ScheduleTarget,
        spec: Value,
        next_run_at: DateTime<Utc>,
    },
    Pause,
    Resume {
        next_run_at: DateTime<Utc>,
        catch_up: ScheduleCatchUp,
        missed_occurrences: Vec<DateTime<Utc>>,
    },
    Delete,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleWriteRequest {
    pub scope: ProductScope,
    pub schedule_id: String,
    pub command_id: String,
    pub fingerprint: String,
    pub expected_revision: u64,
    pub principal: String,
    pub mutation: ScheduleMutation,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleWriteReceipt {
    pub schedule_id: String,
    pub revision: u64,
    pub status: ScheduleStatus,
    pub duplicate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum ScheduleOccurrenceCommandKind {
    Trigger { trigger_id: String },
    Backfill,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleOccurrenceCommandRequest {
    pub scope: ProductScope,
    pub schedule_id: String,
    pub command_id: String,
    pub fingerprint: String,
    pub expected_revision: Option<u64>,
    pub principal: String,
    pub kind: ScheduleOccurrenceCommandKind,
    pub occurrence_times: Vec<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "outcome")]
pub enum ScheduleOccurrenceOutcome {
    Created,
    Duplicate,
    Skipped {
        reason: ScheduleOccurrenceSkipReason,
    },
    Buffered,
    Pending,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleOccurrenceResult {
    pub occurrence_at: DateTime<Utc>,
    pub outcome: ScheduleOccurrenceOutcome,
    pub execution: Option<ExecutionRef>,
    pub resolved_version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleOccurrenceCommandReceipt {
    pub schedule_id: String,
    pub command_id: String,
    pub occurrences: Vec<ScheduleOccurrenceResult>,
    pub duplicate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "receipt")]
pub enum ScheduleCommandReceipt {
    Write(ScheduleWriteReceipt),
    Occurrences(ScheduleOccurrenceCommandReceipt),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchedulePageRequest {
    pub scope: ProductScope,
    pub page_size: u32,
    pub cursor: Option<String>,
    pub status: Option<ScheduleStatus>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SchedulePage {
    pub schedules: Vec<ScheduleRecord>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScheduleDispatchLease {
    pub schedule: ScheduleRecord,
    pub occurrence_at: DateTime<Utc>,
    pub lease_owner: String,
    pub fencing_token: u64,
    pub lease_expires_at: DateTime<Utc>,
    pub buffered: bool,
    pub admission_deferred: bool,
    pub buffered_occurrence_at: Option<DateTime<Utc>>,
    pub explicit_backfill: bool,
    pub manual_trigger_id: Option<String>,
    pub advance_schedule: bool,
    pub resolved_version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum ScheduleOccurrenceSkipReason {
    Overlap {
        running: ExecutionRef,
    },
    Buffered {
        replaced_occurrence_at: DateTime<Utc>,
    },
    SkippedByAdmission,
    CatchupWindowExpired,
    AlreadySucceeded {
        execution: ExecutionRef,
        finished_at: DateTime<Utc>,
    },
    TargetDisabled {
        resolved_version: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SuccessfulScheduleExecution {
    pub execution: ExecutionRef,
    pub finished_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ScheduleOccurrenceDisposition {
    Started {
        execution: ExecutionRef,
        resolved_version: String,
    },
    Skipped {
        reason: ScheduleOccurrenceSkipReason,
        resolved_version: Option<String>,
    },
    Buffered,
}

#[async_trait]
pub trait DurableScheduleDispatchPort: Send + Sync {
    async fn claim_schedule_occurrence(
        &self,
        scope: &ProductScope,
        schedule_id: &str,
        occurrence_at: DateTime<Utc>,
        now: DateTime<Utc>,
        holder: &str,
        lease_for: TimeDuration,
    ) -> Result<Option<ScheduleDispatchLease>, CoreError>;

    async fn claim_due_schedule_occurrences(
        &self,
        now: DateTime<Utc>,
        holder: &str,
        lease_for: TimeDuration,
        limit: usize,
    ) -> Result<Vec<ScheduleDispatchLease>, CoreError>;

    async fn running_schedule_executions(
        &self,
        scope: &ProductScope,
        schedule_id: &str,
    ) -> Result<Vec<ExecutionRef>, CoreError>;

    async fn latest_succeeded_schedule_execution(
        &self,
        scope: &ProductScope,
        schedule_id: &str,
    ) -> Result<Option<SuccessfulScheduleExecution>, CoreError>;

    async fn settle_schedule_occurrence(
        &self,
        lease: &ScheduleDispatchLease,
        now: DateTime<Utc>,
        next_run_at: Option<DateTime<Utc>>,
        disposition: ScheduleOccurrenceDisposition,
    ) -> Result<(), CoreError>;

    async fn record_schedule_occurrence_resolution(
        &self,
        lease: &ScheduleDispatchLease,
        resolved_version: &str,
        now: DateTime<Utc>,
    ) -> Result<String, CoreError>;

    async fn defer_schedule_occurrence_for_admission(
        &self,
        lease: &ScheduleDispatchLease,
        now: DateTime<Utc>,
    ) -> Result<bool, CoreError>;

    async fn release_schedule_occurrence(
        &self,
        lease: &ScheduleDispatchLease,
    ) -> Result<(), CoreError>;
}

#[async_trait]
pub trait ScheduleStorePort: Send + Sync {
    fn dispatch_port(&self) -> Option<SyncArc<dyn DurableScheduleDispatchPort>> {
        None
    }

    /// Returns the audit that this store keeps for a scope. A Host uses it when no other audit is
    /// installed. Schedule changes fail without an audit.
    fn audit_port(&self, _scope: &ProductScope) -> Option<SyncArc<dyn AdminAuditPort>> {
        None
    }

    async fn apply_schedule_write(
        &self,
        request: ScheduleWriteRequest,
        now: DateTime<Utc>,
    ) -> Result<ScheduleWriteReceipt, CoreError>;

    async fn apply_schedule_occurrence_command(
        &self,
        request: ScheduleOccurrenceCommandRequest,
        now: DateTime<Utc>,
        max_concurrent_backfills_per_scope: u32,
    ) -> Result<ScheduleOccurrenceCommandReceipt, CoreError>;

    async fn schedule_occurrence_command_receipt(
        &self,
        scope: &ProductScope,
        command_id: &str,
    ) -> Result<Option<ScheduleOccurrenceCommandReceipt>, CoreError>;

    async fn schedule_write_command_receipt(
        &self,
        _scope: &ProductScope,
        _command_id: &str,
    ) -> Result<Option<ScheduleWriteReceipt>, CoreError> {
        Ok(None)
    }

    async fn get_schedule(
        &self,
        scope: &ProductScope,
        schedule_id: &str,
    ) -> Result<Option<ScheduleRecord>, CoreError>;

    async fn list_schedules(&self, request: SchedulePageRequest)
    -> Result<SchedulePage, CoreError>;

    /// Counts all schedule records owned by an organization for an offboarding preview.
    async fn count_organization_schedules(
        &self,
        _organization_id: &str,
    ) -> Result<usize, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "organization schedule inventory".into(),
        })
    }

    /// Physically removes schedules and their receipts after dispatch has stopped.
    async fn remove_organization_schedules(
        &self,
        _organization_id: &str,
    ) -> Result<usize, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "organization schedule removal".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_SCHEDULE_CATCH_UP, ScheduleCatchUp, ScheduleMutation, ScheduleTarget};
    use chrono::{TimeZone, Utc};
    use serde_json::json;

    #[test]
    fn schedule_mutations_round_trip_with_stable_operation_tags() {
        // Arrange
        let mutation = ScheduleMutation::Create {
            workflow_id: "orders".into(),
            target: ScheduleTarget::Version {
                version: "1.0.0".into(),
            },
            spec: json!({"expression": {"interval": {"everyMs": 1000}}}),
            next_run_at: Utc
                .with_ymd_and_hms(2026, 10, 20, 12, 0, 0)
                .single()
                .expect("valid fixture time"),
        };

        // Act
        let encoded = serde_json::to_value(&mutation).expect("serialize mutation");
        let decoded: ScheduleMutation =
            serde_json::from_value(encoded.clone()).expect("deserialize mutation");

        // Assert
        assert_eq!(decoded, mutation);
        assert_eq!(encoded["operation"], "create");
    }

    #[test]
    fn schedule_catch_up_rejects_empty_and_over_limit_bounds() {
        // Arrange
        let empty = ScheduleCatchUp::Bounded(0);
        let over_limit = ScheduleCatchUp::Bounded(MAX_SCHEDULE_CATCH_UP + 1);
        let upper_bound = ScheduleCatchUp::Bounded(MAX_SCHEDULE_CATCH_UP);

        // Act
        let empty_result = empty.validate();
        let over_limit_result = over_limit.validate();
        let upper_bound_result = upper_bound.validate();

        // Assert
        assert!(empty_result.is_err());
        assert!(over_limit_result.is_err());
        assert!(upper_bound_result.is_ok());
    }
}

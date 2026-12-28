use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use flektor_host::protocol_impl::flektor_control_v1 as pb;

use super::host_status::deserialize_u64;
use super::{ExecutionRef, FlektorError, Worker, WorkflowRegistration};

const SCHEDULE_SERVICE: &str = "/flektor.control.v1.ControlService";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Lifecycle status of a durable schedule.
pub enum ScheduleStatus {
    /// The schedule is eligible to produce occurrences.
    Active,
    /// The schedule is retained but does not produce occurrences.
    Paused,
    /// The schedule has been deleted and is not active.
    Deleted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Workflow version or tag selected by a schedule.
pub enum ScheduleTarget {
    /// Exact workflow version pinned to the schedule.
    Version(String),
    /// Workflow version resolved from a registry tag at each occurrence.
    VersionTag(String),
}

/// When a schedule runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    tag = "kind"
)]
#[non_exhaustive]
pub enum ScheduleExpression {
    /// Runs at every time that a five-field cron expression matches.
    Cron {
        /// Cron expression, for example `0 8 * * *`.
        expression: String,
    },
    /// Runs again after a fixed number of milliseconds.
    Interval {
        /// Milliseconds between two occurrences.
        every_ms: u64,
    },
    /// Runs once at each listed date.
    Calendar {
        /// ISO 8601 dates of the occurrences.
        dates: Vec<String>,
    },
}

/// What happens when an occurrence is due while the previous one still runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScheduleOverlap {
    /// Skips the new occurrence.
    #[default]
    Skip,
    /// Starts the new occurrence next to the previous one.
    Allow,
    /// Cancels the previous occurrence and starts the new one.
    CancelPrevious,
    /// Starts one occurrence after the previous one finishes.
    BufferOne,
}

/// Timing rules of a schedule.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct ScheduleSpec {
    /// When the schedule runs.
    pub expression: ScheduleExpression,
    /// IANA timezone of the expression.
    #[serde(default = "ScheduleSpec::utc")]
    pub timezone: String,
    /// Behavior when the previous occurrence still runs.
    #[serde(default)]
    pub overlap: ScheduleOverlap,
    /// Skips an occurrence that already succeeded.
    #[serde(default)]
    pub skip_if_succeeded: bool,
    /// How late a missed occurrence can still start.
    #[serde(default)]
    pub catchup_window_ms: u64,
    /// Most occurrences that one backfill can start.
    #[serde(default)]
    pub max_backfill: u32,
}

impl ScheduleSpec {
    /// Runs at every time that a five-field cron expression matches, in UTC by default.
    pub fn cron(expression: impl Into<String>) -> Self {
        Self::new(ScheduleExpression::Cron {
            expression: expression.into(),
        })
    }

    /// Runs again after a fixed interval.
    pub fn every(interval: Duration) -> Self {
        Self::new(ScheduleExpression::Interval {
            every_ms: millis(interval),
        })
    }

    /// Runs once at each ISO 8601 date.
    pub fn calendar(dates: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self::new(ScheduleExpression::Calendar {
            dates: dates.into_iter().map(Into::into).collect(),
        })
    }

    fn new(expression: ScheduleExpression) -> Self {
        Self {
            expression,
            timezone: Self::utc(),
            overlap: ScheduleOverlap::default(),
            skip_if_succeeded: false,
            catchup_window_ms: 0,
            max_backfill: 0,
        }
    }

    fn utc() -> String {
        "UTC".into()
    }

    /// Reads the expression in an IANA timezone, for example `America/New_York`.
    pub fn with_timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = timezone.into();
        self
    }

    /// Selects what happens when the previous occurrence still runs.
    pub fn with_overlap(mut self, overlap: ScheduleOverlap) -> Self {
        self.overlap = overlap;
        self
    }

    /// Skips an occurrence that already succeeded.
    pub fn skip_if_succeeded(mut self) -> Self {
        self.skip_if_succeeded = true;
        self
    }

    /// Lets a missed occurrence start until this much time has passed.
    pub fn with_catch_up_window(mut self, window: Duration) -> Self {
        self.catchup_window_ms = millis(window);
        self
    }

    /// Lets one backfill start up to this many occurrences.
    pub fn with_max_backfill(mut self, occurrences: u32) -> Self {
        self.max_backfill = occurrences;
        self
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The schedule that a create or update command stores.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduleDefinition {
    /// Identifier of the schedule in its scope.
    pub schedule_id: String,
    /// Workflow that every occurrence starts.
    pub workflow_id: String,
    /// Workflow version or tag that every occurrence starts.
    pub target: ScheduleTarget,
    /// Timing rules.
    pub spec: ScheduleSpec,
}

impl ScheduleDefinition {
    /// Describes a schedule for one workflow version or tag.
    pub fn new(
        schedule_id: impl Into<String>,
        workflow_id: impl Into<String>,
        target: ScheduleTarget,
        spec: ScheduleSpec,
    ) -> Self {
        Self {
            schedule_id: schedule_id.into(),
            workflow_id: workflow_id.into(),
            target,
            spec,
        }
    }

    /// Describes a schedule pinned to a registered workflow version.
    pub fn for_registration(
        schedule_id: impl Into<String>,
        registration: &WorkflowRegistration,
        spec: ScheduleSpec,
    ) -> Self {
        Self::new(
            schedule_id,
            &registration.workflow_id,
            ScheduleTarget::Version(registration.workflow_version.clone()),
            spec,
        )
    }

    fn request(&self, command_id: &str) -> Result<Value, FlektorError> {
        Ok(json!({
            "scheduleId": self.schedule_id,
            "workflowId": self.workflow_id,
            "target": self.target,
            "specJson": STANDARD.encode(serde_json::to_vec(&self.spec)?),
            "commandId": command_id,
        }))
    }
}

/// Past time range whose occurrences a backfill starts.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduleBackfill {
    /// ISO 8601 start of the range.
    pub from: String,
    /// ISO 8601 end of the range.
    pub to: String,
    /// Most occurrences to start.
    pub max_occurrences: u32,
}

impl ScheduleBackfill {
    /// Selects the occurrences between two ISO 8601 times.
    pub fn new(from: impl Into<String>, to: impl Into<String>, max_occurrences: u32) -> Self {
        Self {
            from: from.into(),
            to: to.into(),
            max_occurrences,
        }
    }
}

/// Protobuf JSON writes an enum value as its name or as its number.
#[derive(Deserialize)]
#[serde(untagged)]
enum ProtoJsonEnum {
    Number(i32),
    Name(String),
}

impl ProtoJsonEnum {
    fn known<T: ProtoEnum>(&self) -> Result<T, FlektorError> {
        match self {
            Self::Number(number) => T::try_from(*number).ok(),
            Self::Name(name) => T::from_name(name),
        }
        .ok_or_else(FlektorError::execution_result_decode_failed)
    }
}

trait ProtoEnum: TryFrom<i32> {
    fn from_name(name: &str) -> Option<Self>;
}

impl ProtoEnum for pb::ScheduleStatus {
    fn from_name(name: &str) -> Option<Self> {
        Self::from_str_name(name)
    }
}

impl ProtoEnum for pb::ScheduleOccurrenceOutcome {
    fn from_name(name: &str) -> Option<Self> {
        Self::from_str_name(name)
    }
}

impl ProtoEnum for pb::ScheduleOccurrenceSkipCode {
    fn from_name(name: &str) -> Option<Self> {
        Self::from_str_name(name)
    }
}

impl ScheduleStatus {
    fn wire_value(self) -> i32 {
        match self {
            Self::Active => 1,
            Self::Paused => 2,
            Self::Deleted => 3,
        }
    }

    fn from_wire(value: &ProtoJsonEnum) -> Result<Self, FlektorError> {
        match value.known()? {
            pb::ScheduleStatus::Active => Ok(Self::Active),
            pb::ScheduleStatus::Paused => Ok(Self::Paused),
            pb::ScheduleStatus::Deleted => Ok(Self::Deleted),
            _ => Err(FlektorError::execution_result_decode_failed()),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Durable schedule definition, revision, status, and occurrence timestamps.
pub struct ScheduleRecord {
    /// Stable identifier assigned to this schedule.
    pub schedule_id: String,
    /// Workflow started by each schedule occurrence.
    pub workflow_id: String,
    /// Workflow version or tag selected for new occurrences.
    pub target: ScheduleTarget,
    /// Schedule specification, such as cron or interval settings.
    pub spec: Value,
    /// Monotonic schedule revision used for conditional updates.
    pub revision: u64,
    /// Current lifecycle status.
    pub status: ScheduleStatus,
    /// Next planned occurrence time, if the schedule is active.
    pub next_run_at: Option<String>,
    /// Time of the most recent occurrence, if one ran.
    pub last_occurrence_at: Option<String>,
    /// Schedule creation timestamp.
    pub created_at: String,
    /// Time of the latest schedule update.
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Result of creating, updating, pausing, resuming, or deleting a schedule.
pub struct ScheduleWriteReceipt {
    /// Identifier of the affected schedule.
    pub schedule_id: String,
    /// Revision assigned after the write.
    pub revision: u64,
    /// Lifecycle status after the write.
    pub status: ScheduleStatus,
    /// Whether the command identifier matched a previously applied write.
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Outcome recorded for one schedule occurrence.
pub enum ScheduleOccurrenceOutcome {
    /// The occurrence created a new workflow execution.
    Created,
    /// The occurrence was already processed for this command.
    Duplicate,
    /// The occurrence was intentionally skipped by schedule policy.
    Skipped,
    /// The occurrence was buffered for later processing.
    Buffered,
    /// The occurrence has been accepted but has not reached a terminal outcome.
    Pending,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Reason an occurrence was skipped by schedule policy.
pub enum ScheduleOccurrenceSkipCode {
    /// Another occurrence was already running under an overlap policy.
    Overlap,
    /// The occurrence was buffered instead of started immediately.
    Buffered,
    /// The occurrence was outside the configured catch-up window.
    CatchupWindowExpired,
    /// Host admission policy did not allow the occurrence to start.
    SkippedByAdmission,
    /// The occurrence had already succeeded.
    AlreadySucceeded,
    /// The target workflow version is disabled.
    TargetDisabled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Details explaining why a schedule occurrence was skipped.
pub struct ScheduleOccurrenceSkipReason {
    /// Stable category for the skip decision.
    pub code: ScheduleOccurrenceSkipCode,
    /// Execution associated with the skipped occurrence, if one exists.
    pub execution: Option<ExecutionRef>,
    /// Occurrence time replaced by the current occurrence, when applicable.
    pub replaced_occurrence_at: Option<String>,
    /// Completion time of the prior occurrence, when applicable.
    pub finished_at: Option<String>,
    /// Workflow version resolved for the occurrence, when available.
    pub resolved_version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Result and optional execution identity for one occurrence.
pub struct ScheduleOccurrenceResult {
    /// Scheduled occurrence time.
    pub occurrence_at: String,
    /// Created, duplicated, skipped, buffered, or pending outcome.
    pub outcome: ScheduleOccurrenceOutcome,
    /// Skip explanation when the occurrence was not started.
    pub skip_reason: Option<ScheduleOccurrenceSkipReason>,
    /// Execution started by the occurrence, if one was created.
    pub execution: Option<ExecutionRef>,
    /// Workflow version resolved for the occurrence.
    pub resolved_version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Receipt for a trigger or backfill command over schedule occurrences.
pub struct ScheduleOccurrencesReceipt {
    /// Identifier of the affected schedule.
    pub schedule_id: String,
    /// Idempotency key for the trigger or backfill command.
    pub command_id: String,
    /// Outcome of each processed occurrence.
    pub occurrences: Vec<ScheduleOccurrenceResult>,
    /// Whether this command identifier was already processed.
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Schedule records returned by a paginated list request.
pub struct SchedulePage {
    /// Records included in this page.
    pub schedules: Vec<ScheduleRecord>,
    /// Cursor for fetching the next page, when more records remain.
    pub next_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleRecordWire {
    schedule_id: String,
    workflow_id: String,
    target: ScheduleTarget,
    spec_json: String,
    #[serde(deserialize_with = "deserialize_u64")]
    revision: u64,
    status: ProtoJsonEnum,
    #[serde(default)]
    next_run_at: String,
    #[serde(default)]
    last_occurrence_at: String,
    #[serde(default)]
    created_at: String,
    #[serde(default)]
    updated_at: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleWriteReceiptWire {
    schedule_id: String,
    #[serde(deserialize_with = "deserialize_u64")]
    revision: u64,
    status: ProtoJsonEnum,
    duplicate: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleOccurrenceSkipReasonWire {
    code: ProtoJsonEnum,
    execution: Option<ExecutionRef>,
    #[serde(default)]
    replaced_occurrence_at: String,
    #[serde(default)]
    finished_at: String,
    #[serde(default)]
    resolved_version: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleOccurrenceResultWire {
    occurrence_at: String,
    outcome: ProtoJsonEnum,
    skip_reason: Option<ScheduleOccurrenceSkipReasonWire>,
    execution: Option<ExecutionRef>,
    #[serde(default)]
    resolved_version: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleOccurrencesReceiptWire {
    schedule_id: String,
    command_id: String,
    occurrences: Vec<ScheduleOccurrenceResultWire>,
    duplicate: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SchedulePageWire {
    schedules: Vec<ScheduleRecordWire>,
    next_cursor: String,
}

/// Durable schedule operations borrowed from an authenticated session.
#[non_exhaustive]
pub struct Schedules<'a> {
    worker: &'a Worker,
}

impl<'a> Schedules<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { worker }
    }

    /// Creates a schedule with an idempotent command identifier.
    pub async fn create(
        &self,
        schedule: &ScheduleDefinition,
        command_id: &str,
    ) -> Result<ScheduleWriteReceipt, FlektorError> {
        let response = self
            .call("CreateSchedule", schedule.request(command_id)?)
            .await?;
        decode_write_receipt(response)
    }

    /// Fetches one schedule by its identifier.
    pub async fn get(&self, schedule_id: &str) -> Result<ScheduleRecord, FlektorError> {
        let response = self
            .call("GetSchedule", json!({ "scheduleId": schedule_id }))
            .await?;
        decode_schedule_record(response)
    }

    /// Lists schedules by page and optional lifecycle status.
    pub async fn list(
        &self,
        page_size: u32,
        cursor: Option<&str>,
        status: Option<ScheduleStatus>,
    ) -> Result<SchedulePage, FlektorError> {
        let response = self
            .call(
                "ListSchedules",
                json!({
                    "pageSize": page_size,
                    "cursor": cursor.unwrap_or_default(),
                    "status": status.map_or(0, ScheduleStatus::wire_value),
                }),
            )
            .await?;
        let page: SchedulePageWire = serde_json::from_value(response)?;
        Ok(SchedulePage {
            schedules: page
                .schedules
                .into_iter()
                .map(decode_schedule_record_wire)
                .collect::<Result<Vec<_>, _>>()?,
            next_cursor: (!page.next_cursor.is_empty()).then_some(page.next_cursor),
        })
    }

    /// Updates a schedule only when its expected revision matches.
    pub async fn update(
        &self,
        schedule: &ScheduleDefinition,
        expected_revision: u64,
        command_id: &str,
    ) -> Result<ScheduleWriteReceipt, FlektorError> {
        let mut request = schedule.request(command_id)?;
        request["expectedRevision"] = json!(expected_revision);
        let response = self.call("UpdateSchedule", request).await?;
        decode_write_receipt(response)
    }

    /// Pauses a schedule using optimistic revision control.
    pub async fn pause(
        &self,
        schedule_id: &str,
        expected_revision: u64,
        command_id: &str,
    ) -> Result<ScheduleWriteReceipt, FlektorError> {
        self.change_state(
            "PauseSchedule",
            schedule_id,
            expected_revision,
            command_id,
            None,
        )
        .await
    }

    /// Resumes a schedule without processing missed occurrences.
    pub async fn resume(
        &self,
        schedule_id: &str,
        expected_revision: u64,
        command_id: &str,
    ) -> Result<ScheduleWriteReceipt, FlektorError> {
        self.change_state(
            "ResumeSchedule",
            schedule_id,
            expected_revision,
            command_id,
            None,
        )
        .await
    }

    /// Resumes a schedule and processes up to the supplied number of missed occurrences.
    pub async fn resume_with_catch_up(
        &self,
        schedule_id: &str,
        expected_revision: u64,
        command_id: &str,
        max_missed_occurrences: u32,
    ) -> Result<ScheduleWriteReceipt, FlektorError> {
        self.change_state(
            "ResumeSchedule",
            schedule_id,
            expected_revision,
            command_id,
            Some(max_missed_occurrences),
        )
        .await
    }

    /// Deletes a schedule using optimistic revision control.
    pub async fn delete(
        &self,
        schedule_id: &str,
        expected_revision: u64,
        command_id: &str,
    ) -> Result<ScheduleWriteReceipt, FlektorError> {
        self.change_state(
            "DeleteSchedule",
            schedule_id,
            expected_revision,
            command_id,
            None,
        )
        .await
    }

    /// Triggers one schedule occurrence with an idempotent trigger identifier. With a revision, the
    /// Host rejects the command when the schedule changed.
    pub async fn trigger(
        &self,
        schedule_id: &str,
        trigger_id: &str,
        command_id: &str,
        expected_revision: Option<u64>,
    ) -> Result<ScheduleOccurrencesReceipt, FlektorError> {
        let response = self
            .call(
                "TriggerSchedule",
                json!({
                    "scheduleId": schedule_id,
                    "triggerId": trigger_id,
                    "commandId": command_id,
                    "expectedRevision": expected_revision,
                }),
            )
            .await?;
        decode_occurrences_receipt(response)
    }

    /// Processes scheduled occurrences between two timestamps up to a fixed limit when the expected
    /// revision matches.
    pub async fn backfill(
        &self,
        schedule_id: &str,
        range: &ScheduleBackfill,
        expected_revision: u64,
        command_id: &str,
    ) -> Result<ScheduleOccurrencesReceipt, FlektorError> {
        let response = self
            .call(
                "BackfillSchedule",
                json!({
                    "scheduleId": schedule_id,
                    "from": range.from,
                    "to": range.to,
                    "maxOccurrences": range.max_occurrences,
                    "commandId": command_id,
                    "expectedRevision": expected_revision,
                }),
            )
            .await?;
        decode_occurrences_receipt(response)
    }

    async fn change_state(
        &self,
        method: &str,
        schedule_id: &str,
        expected_revision: u64,
        command_id: &str,
        catch_up_count: Option<u32>,
    ) -> Result<ScheduleWriteReceipt, FlektorError> {
        let mut request = json!({
            "scheduleId": schedule_id,
            "expectedRevision": expected_revision,
            "commandId": command_id,
        });
        if let Some(count) = catch_up_count {
            request["catchUpMode"] = json!(1);
            request["catchUpCount"] = json!(count);
        }
        let response = self.call(method, request).await?;
        decode_write_receipt(response)
    }

    async fn call(&self, method: &str, body: Value) -> Result<Value, FlektorError> {
        self.worker
            .call(&format!("{SCHEDULE_SERVICE}/{method}"), body)
            .await
    }
}

fn decode_schedule_record(value: Value) -> Result<ScheduleRecord, FlektorError> {
    let wire: ScheduleRecordWire = serde_json::from_value(value)?;
    decode_schedule_record_wire(wire)
}

fn decode_schedule_record_wire(wire: ScheduleRecordWire) -> Result<ScheduleRecord, FlektorError> {
    let spec = STANDARD
        .decode(wire.spec_json)
        .map_err(|_| FlektorError::execution_result_decode_failed())?;
    let spec = serde_json::from_slice(&spec)?;
    Ok(ScheduleRecord {
        schedule_id: wire.schedule_id,
        workflow_id: wire.workflow_id,
        target: wire.target,
        spec,
        revision: wire.revision,
        status: ScheduleStatus::from_wire(&wire.status)?,
        next_run_at: (!wire.next_run_at.is_empty()).then_some(wire.next_run_at),
        last_occurrence_at: (!wire.last_occurrence_at.is_empty())
            .then_some(wire.last_occurrence_at),
        created_at: wire.created_at,
        updated_at: wire.updated_at,
    })
}

fn decode_write_receipt(value: Value) -> Result<ScheduleWriteReceipt, FlektorError> {
    let wire: ScheduleWriteReceiptWire = serde_json::from_value(value)?;
    Ok(ScheduleWriteReceipt {
        schedule_id: wire.schedule_id,
        revision: wire.revision,
        status: ScheduleStatus::from_wire(&wire.status)?,
        duplicate: wire.duplicate,
    })
}

fn decode_occurrences_receipt(value: Value) -> Result<ScheduleOccurrencesReceipt, FlektorError> {
    let wire: ScheduleOccurrencesReceiptWire = serde_json::from_value(value)?;
    let occurrences = wire
        .occurrences
        .into_iter()
        .map(|occurrence| {
            let outcome = match occurrence.outcome.known()? {
                pb::ScheduleOccurrenceOutcome::Created => ScheduleOccurrenceOutcome::Created,
                pb::ScheduleOccurrenceOutcome::Duplicate => ScheduleOccurrenceOutcome::Duplicate,
                pb::ScheduleOccurrenceOutcome::Skipped => ScheduleOccurrenceOutcome::Skipped,
                pb::ScheduleOccurrenceOutcome::Buffered => ScheduleOccurrenceOutcome::Buffered,
                pb::ScheduleOccurrenceOutcome::Pending => ScheduleOccurrenceOutcome::Pending,
                _ => return Err(FlektorError::execution_result_decode_failed()),
            };
            let skip_reason = occurrence
                .skip_reason
                .map(|reason| {
                    let code = match reason.code.known()? {
                        pb::ScheduleOccurrenceSkipCode::Overlap => {
                            ScheduleOccurrenceSkipCode::Overlap
                        }
                        pb::ScheduleOccurrenceSkipCode::Buffered => {
                            ScheduleOccurrenceSkipCode::Buffered
                        }
                        pb::ScheduleOccurrenceSkipCode::CatchupWindowExpired => {
                            ScheduleOccurrenceSkipCode::CatchupWindowExpired
                        }
                        pb::ScheduleOccurrenceSkipCode::AlreadySucceeded => {
                            ScheduleOccurrenceSkipCode::AlreadySucceeded
                        }
                        pb::ScheduleOccurrenceSkipCode::SkippedByAdmission => {
                            ScheduleOccurrenceSkipCode::SkippedByAdmission
                        }
                        pb::ScheduleOccurrenceSkipCode::TargetDisabled => {
                            ScheduleOccurrenceSkipCode::TargetDisabled
                        }
                        _ => return Err(FlektorError::execution_result_decode_failed()),
                    };
                    Ok(ScheduleOccurrenceSkipReason {
                        code,
                        execution: reason.execution,
                        replaced_occurrence_at: (!reason.replaced_occurrence_at.is_empty())
                            .then_some(reason.replaced_occurrence_at),
                        finished_at: (!reason.finished_at.is_empty()).then_some(reason.finished_at),
                        resolved_version: (!reason.resolved_version.is_empty())
                            .then_some(reason.resolved_version),
                    })
                })
                .transpose()?;
            Ok(ScheduleOccurrenceResult {
                occurrence_at: occurrence.occurrence_at,
                outcome,
                skip_reason,
                execution: occurrence.execution,
                resolved_version: (!occurrence.resolved_version.is_empty())
                    .then_some(occurrence.resolved_version),
            })
        })
        .collect::<Result<Vec<_>, FlektorError>>()?;
    Ok(ScheduleOccurrencesReceipt {
        schedule_id: wire.schedule_id,
        command_id: wire.command_id,
        occurrences,
        duplicate: wire.duplicate,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        ScheduleOccurrenceOutcome, ScheduleOccurrenceSkipCode, ScheduleStatus,
        decode_occurrences_receipt, decode_schedule_record, decode_write_receipt,
    };

    #[test]
    fn schedule_responses_decode_the_protobuf_json_of_a_host() {
        // Arrange
        let record = json!({
            "scheduleId": "report", "workflowId": "report", "target": {"version": "1.0.0"},
            "specJson": "e30=", "revision": "2", "status": "SCHEDULE_STATUS_PAUSED"
        });
        let write = json!({
            "scheduleId": "report", "revision": "3", "status": "SCHEDULE_STATUS_ACTIVE",
            "duplicate": false
        });
        let occurrences = json!({
            "scheduleId": "report", "commandId": "trigger", "duplicate": false,
            "occurrences": [{
                "occurrenceAt": "2026-12-24T00:00:00Z",
                "outcome": "SCHEDULE_OCCURRENCE_OUTCOME_SKIPPED",
                "skipReason": {"code": "SCHEDULE_OCCURRENCE_SKIP_CODE_TARGET_DISABLED"}
            }]
        });

        // Act
        let record = decode_schedule_record(record).expect("schedule record");
        let write = decode_write_receipt(write).expect("write receipt");
        let occurrences = decode_occurrences_receipt(occurrences).expect("occurrences receipt");

        // Assert
        assert_eq!(
            (record.revision, record.status),
            (2, ScheduleStatus::Paused)
        );
        assert_eq!((write.revision, write.status), (3, ScheduleStatus::Active));
        assert_eq!(
            occurrences.occurrences[0].outcome,
            ScheduleOccurrenceOutcome::Skipped
        );
        assert_eq!(
            occurrences.occurrences[0]
                .skip_reason
                .as_ref()
                .map(|reason| &reason.code),
            Some(&ScheduleOccurrenceSkipCode::TargetDisabled)
        );
    }

    #[test]
    fn an_unknown_schedule_status_is_a_decoding_error() {
        // Arrange
        let receipt = |status| json!({"scheduleId": "report", "revision": 1, "status": status, "duplicate": false});

        // Act
        let unspecified = decode_write_receipt(receipt(json!(0)));
        let unknown = decode_write_receipt(receipt(json!("SCHEDULE_STATUS_ARCHIVED")));

        // Assert
        assert!(unspecified.is_err());
        assert!(unknown.is_err());
    }
}

use crate::telemetry::Metrics;
use std::sync::Arc;
use std::time::Duration as StdDuration;

use crate::contracts::durable_record::DurableExecution;
use crate::contracts::durable_types::DEFAULT_MAX_SCHEDULE_BACKFILL;
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
#[cfg(feature = "schedules-tz")]
use chrono::TimeZone;
use chrono::{DateTime, Duration, NaiveDateTime, Utc};
#[cfg(feature = "schedules-tz")]
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

use crate::durable::store::DurableExecutionStore;
use crate::scheduling::{CronExpression, validate_expression};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleDefinition {
    pub schedule_id: String,
    pub workflow_id: String,
    pub version: String,
    pub cron_utc: String,
    #[serde(default)]
    pub overlap: ScheduleOverlap,
    #[serde(default)]
    pub max_backfill: u32,
    #[serde(default)]
    pub skip_if_succeeded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<ScheduleSpec>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScheduleSpec {
    pub expression: ScheduleExpression,
    #[serde(default = "ScheduleSpec::default_timezone")]
    pub timezone: String,
    #[serde(default)]
    pub overlap: ScheduleOverlap,
    #[serde(default)]
    pub skip_if_succeeded: bool,
    #[serde(default)]
    pub catchup_window_ms: u64,
    #[serde(default)]
    pub max_backfill: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    tag = "kind"
)]
pub enum ScheduleExpression {
    Cron {
        expression: String,
    },
    Interval {
        #[serde(alias = "every_ms")]
        every_ms: u64,
    },
    Calendar {
        dates: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverlapDecision {
    Start,
    Skip,
    CancelPrevious,
    BufferOne,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerEnvelope {
    pub trigger_id: String,
    pub delivery_id: String,
    pub definition_digest: String,
    pub occurred_at: DateTime<Utc>,
    pub payload: serde_json::Value,
    pub source: TriggerSource,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerSource {
    pub kind: String,
    pub binding_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerReceiptStatus {
    Created,
    Deduplicated,
    Conflict,
    Rejected,
}

impl ScheduleSpec {
    fn default_timezone() -> String {
        "UTC".into()
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        self.validate_and_resolve_timezone().map(|_| ())
    }

    fn validate_and_resolve_timezone(&self) -> Result<ScheduleTimezone, CoreError> {
        let timezone = ScheduleTimezone::parse(&self.timezone)?;
        match &self.expression {
            ScheduleExpression::Cron { expression } => {
                if !validate_expression(expression) {
                    return Err(CoreError::InvalidCommand {
                        reason: "invalid schedule cron expression".into(),
                    });
                }
            }
            ScheduleExpression::Interval { every_ms } if *every_ms == 0 => {
                return Err(CoreError::InvalidCommand {
                    reason: "schedule interval must be positive".into(),
                });
            }
            ScheduleExpression::Calendar { dates } if dates.is_empty() => {
                return Err(CoreError::InvalidCommand {
                    reason: "calendar schedule requires dates".into(),
                });
            }
            _ => {}
        }
        if self.max_backfill > DEFAULT_MAX_SCHEDULE_BACKFILL {
            return Err(CoreError::InvalidCommand {
                reason: "schedule max_backfill exceeds the engine limit".into(),
            });
        }
        Ok(timezone)
    }

    pub fn next_occurrence_after(
        &self,
        after: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, CoreError> {
        let timezone = self.validate_and_resolve_timezone()?;
        self.next_occurrence_after_in_timezone(after, timezone)
    }

    fn next_occurrence_after_in_timezone(
        &self,
        after: DateTime<Utc>,
        timezone: ScheduleTimezone,
    ) -> Result<Option<DateTime<Utc>>, CoreError> {
        match &self.expression {
            ScheduleExpression::Cron { expression } => {
                Ok(next_cron_in_timezone(expression, after, timezone))
            }
            ScheduleExpression::Interval { every_ms } => {
                let every_ms = i64::try_from(*every_ms).map_err(|_| CoreError::InvalidCommand {
                    reason: "schedule interval exceeds the supported range".into(),
                })?;
                after
                    .checked_add_signed(Duration::milliseconds(every_ms))
                    .map(Some)
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "schedule interval exceeds the supported range".into(),
                    })
            }
            ScheduleExpression::Calendar { dates } => {
                Ok(next_calendar_date(dates, after, timezone))
            }
        }
    }

    pub fn occurrence_is_within_catchup_window(
        &self,
        occurrence_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<bool, CoreError> {
        self.validate()?;
        if self.catchup_window_ms == 0 {
            return self
                .next_occurrence_after(occurrence_at)
                .map(|next| next.is_none_or(|next| next > now));
        }
        let window =
            Duration::from_std(StdDuration::from_millis(self.catchup_window_ms)).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "schedule catch-up window exceeds the supported range".into(),
                }
            })?;
        let deadline =
            occurrence_at
                .checked_add_signed(window)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "schedule catch-up deadline exceeds the supported range".into(),
                })?;
        Ok(now <= deadline)
    }

    pub fn missed_occurrences(
        &self,
        first: DateTime<Utc>,
        through: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<DateTime<Utc>>, CoreError> {
        self.validate()?;
        let mut occurrences = Vec::with_capacity(limit);
        let mut occurrence_at = first;
        while occurrence_at <= through && occurrences.len() < limit {
            occurrences.push(occurrence_at);
            let Some(next) = self.next_occurrence_after(occurrence_at)? else {
                break;
            };
            occurrence_at = next;
        }
        Ok(occurrences)
    }

    pub fn occurrences_between(
        &self,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        explicit_backfill: bool,
    ) -> Result<Vec<ScheduleOccurrence>, CoreError> {
        let timezone = self.validate_and_resolve_timezone()?;
        if until <= from {
            return Ok(Vec::new());
        }
        let limit = if explicit_backfill {
            self.max_backfill as usize
        } else {
            1
        };
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut cursor = from;
        let mut occurrences = Vec::with_capacity(limit);
        while occurrences.len() < limit {
            let next = match &self.expression {
                ScheduleExpression::Cron { expression } => {
                    next_cron_in_timezone(expression, cursor, timezone)
                }
                ScheduleExpression::Interval { every_ms } => {
                    Some(cursor + Duration::milliseconds(*every_ms as i64))
                }
                ScheduleExpression::Calendar { dates } => {
                    next_calendar_date(dates, cursor, timezone)
                }
            };
            let Some(next) = next.filter(|next| *next <= until) else {
                break;
            };
            occurrences.push(ScheduleOccurrence {
                schedule_id: String::new(),
                occurrence_at: next,
                explicit_backfill,
            });
            cursor = next;
        }
        Ok(occurrences)
    }

    pub fn occurrences_between_bounded(
        &self,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        max_occurrences: u32,
    ) -> Result<Vec<ScheduleOccurrence>, CoreError> {
        let timezone = self.validate_and_resolve_timezone()?;
        if max_occurrences > self.max_backfill || max_occurrences > DEFAULT_MAX_SCHEDULE_BACKFILL {
            return Err(CoreError::ScheduleBackfillTooLarge);
        }
        if until <= from {
            return Ok(Vec::new());
        }
        let limit =
            usize::try_from(max_occurrences).map_err(|_| CoreError::ScheduleBackfillTooLarge)?;
        let mut cursor = from;
        let mut occurrences = Vec::with_capacity(limit);
        while let Some(next) = self.next_occurrence_after_in_timezone(cursor, timezone)? {
            if next > until {
                break;
            }
            if occurrences.len() == limit {
                return Err(CoreError::ScheduleBackfillTooLarge);
            }
            occurrences.push(ScheduleOccurrence {
                schedule_id: String::new(),
                occurrence_at: next,
                explicit_backfill: true,
            });
            cursor = next;
        }
        Ok(occurrences)
    }

    pub fn overlap_decision(&self, has_running: bool, has_buffered: bool) -> OverlapDecision {
        if !has_running {
            return OverlapDecision::Start;
        }
        match self.overlap {
            ScheduleOverlap::Skip => OverlapDecision::Skip,
            ScheduleOverlap::Allow => OverlapDecision::Start,
            ScheduleOverlap::CancelPrevious => OverlapDecision::CancelPrevious,
            ScheduleOverlap::BufferOne => {
                let _ = has_buffered;
                OverlapDecision::BufferOne
            }
        }
    }

    pub fn matching_times_between(
        &self,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Vec<DateTime<Utc>>, CoreError> {
        Ok(self
            .occurrences_between(from, until, true)?
            .into_iter()
            .map(|occurrence| occurrence.occurrence_at)
            .collect())
    }
}

fn next_cron_in_timezone(
    expression: &str,
    after: DateTime<Utc>,
    timezone: ScheduleTimezone,
) -> Option<DateTime<Utc>> {
    let cron = CronExpression::parse(expression)?;
    match timezone {
        ScheduleTimezone::Utc => cron.next_after(after),
        #[cfg(feature = "schedules-tz")]
        ScheduleTimezone::Iana(timezone) => cron.next_after_in_timezone(after, timezone),
    }
}

fn next_calendar_date(
    dates: &[String],
    after: DateTime<Utc>,
    timezone: ScheduleTimezone,
) -> Option<DateTime<Utc>> {
    dates
        .iter()
        .filter_map(|raw| {
            let local = NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S").ok()?;
            match timezone {
                ScheduleTimezone::Utc => Some(DateTime::from_naive_utc_and_offset(local, Utc)),
                #[cfg(feature = "schedules-tz")]
                ScheduleTimezone::Iana(timezone) => match timezone.from_local_datetime(&local) {
                    chrono::LocalResult::Single(value) => Some(value.with_timezone(&Utc)),
                    chrono::LocalResult::Ambiguous(first, second) => {
                        let first = first.with_timezone(&Utc);
                        let second = second.with_timezone(&Utc);
                        Some(if first > after { first } else { second })
                    }
                    chrono::LocalResult::None => None,
                },
            }
        })
        .filter(|value| *value > after)
        .min()
}

#[derive(Clone, Copy)]
enum ScheduleTimezone {
    Utc,
    #[cfg(feature = "schedules-tz")]
    Iana(Tz),
}

impl ScheduleTimezone {
    fn parse(identifier: &str) -> Result<Self, CoreError> {
        if Self::is_utc_identifier(identifier) {
            return Ok(Self::Utc);
        }
        #[cfg(feature = "schedules-tz")]
        {
            identifier
                .parse::<Tz>()
                .map(Self::Iana)
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "invalid IANA timezone".into(),
                })
        }
        #[cfg(not(feature = "schedules-tz"))]
        {
            Err(CoreError::InvalidCommand {
                reason: "invalid IANA timezone".into(),
            })
        }
    }

    fn is_utc_identifier(identifier: &str) -> bool {
        matches!(
            identifier,
            "UTC"
                | "Etc/UTC"
                | "GMT"
                | "Etc/GMT"
                | "Etc/GMT0"
                | "Etc/UCT"
                | "UCT"
                | "Universal"
                | "Zulu"
        )
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleOverlap {
    #[default]
    Skip,
    Allow,
    CancelPrevious,
    BufferOne,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleOccurrence {
    pub schedule_id: String,
    pub occurrence_at: DateTime<Utc>,
    pub explicit_backfill: bool,
}

impl ScheduleOccurrence {
    pub fn validate_for(&self, schedule: &ScheduleDefinition) -> Result<(), CoreError> {
        if self.schedule_id != schedule.schedule_id {
            return Err(CoreError::InvalidCommand {
                reason: "schedule occurrence does not belong to the schedule".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum OccurrenceSkipReason {
    Overlap {
        running: ExecutionRef,
    },
    AlreadySucceeded {
        execution: ExecutionRef,
        finished_at: DateTime<Utc>,
    },
    Buffered {
        replaced_occurrence_at: DateTime<Utc>,
    },
}

impl ScheduleDefinition {
    pub fn from_spec(
        schedule_id: impl Into<String>,
        workflow_id: impl Into<String>,
        version: impl Into<String>,
        spec: ScheduleSpec,
    ) -> Result<Self, CoreError> {
        let skip_if_succeeded = spec.skip_if_succeeded;
        let cron_utc = match &spec.expression {
            ScheduleExpression::Cron { expression } => expression.clone(),
            ScheduleExpression::Interval { .. } | ScheduleExpression::Calendar { .. } => {
                String::new()
            }
        };
        let definition = Self {
            schedule_id: schedule_id.into(),
            workflow_id: workflow_id.into(),
            version: version.into(),
            cron_utc,
            overlap: spec.overlap.clone(),
            max_backfill: spec.max_backfill,
            skip_if_succeeded,
            spec: Some(spec),
        };
        definition.validate()?;
        Ok(definition)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schedule_id.trim().is_empty()
            || self.workflow_id.trim().is_empty()
            || self.version.trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "schedule_id, workflow_id and version are required".into(),
            });
        }
        if let Some(spec) = &self.spec {
            spec.validate()?;
        } else if !valid_schedule_expression(&self.cron_utc)
            || self.cron_utc.contains("TZ=")
            || self.cron_utc.contains("CRON_TZ=")
        {
            return Err(CoreError::InvalidCommand {
                reason: "schedules accept valid five-field cron in UTC only".into(),
            });
        }
        if self.max_backfill > DEFAULT_MAX_SCHEDULE_BACKFILL {
            return Err(CoreError::InvalidCommand {
                reason: "schedule max_backfill exceeds the engine limit".into(),
            });
        }
        Ok(())
    }

    pub fn occurrences_between(
        &self,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        explicit_backfill: bool,
    ) -> Result<Vec<ScheduleOccurrence>, CoreError> {
        self.validate()?;
        if let Some(spec) = &self.spec {
            let mut occurrences = spec.occurrences_between(from, until, explicit_backfill)?;
            for occurrence in &mut occurrences {
                occurrence.schedule_id.clone_from(&self.schedule_id);
            }
            return Ok(occurrences);
        }
        if until <= from {
            return Ok(Vec::new());
        }
        let limit = if explicit_backfill {
            self.max_backfill as usize
        } else {
            1
        };
        if limit == 0 {
            return Ok(Vec::new());
        }

        let expression =
            CronExpression::parse(&self.cron_utc).ok_or_else(|| CoreError::InvalidCommand {
                reason: "invalid schedule cron".into(),
            })?;
        let mut cursor = from;
        let mut occurrences = Vec::with_capacity(limit);
        while occurrences.len() < limit {
            let Some(next) = expression.next_after(cursor) else {
                break;
            };
            if next > until {
                break;
            }
            occurrences.push(ScheduleOccurrence {
                schedule_id: self.schedule_id.clone(),
                occurrence_at: next,
                explicit_backfill,
            });
            cursor = next;
        }
        Ok(occurrences)
    }

    pub fn occurrences_between_bounded(
        &self,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        max_occurrences: u32,
    ) -> Result<Vec<ScheduleOccurrence>, CoreError> {
        self.validate()?;
        if max_occurrences > self.max_backfill || max_occurrences > DEFAULT_MAX_SCHEDULE_BACKFILL {
            return Err(CoreError::ScheduleBackfillTooLarge);
        }
        if until <= from {
            return Ok(Vec::new());
        }
        if let Some(spec) = &self.spec {
            let mut occurrences = spec.occurrences_between_bounded(from, until, max_occurrences)?;
            for occurrence in &mut occurrences {
                occurrence.schedule_id.clone_from(&self.schedule_id);
            }
            return Ok(occurrences);
        }
        let limit =
            usize::try_from(max_occurrences).map_err(|_| CoreError::ScheduleBackfillTooLarge)?;
        let expression =
            CronExpression::parse(&self.cron_utc).ok_or_else(|| CoreError::InvalidCommand {
                reason: "invalid schedule cron".into(),
            })?;
        let mut cursor = from;
        let mut occurrences = Vec::with_capacity(limit);
        while let Some(next) = expression.next_after(cursor).filter(|next| *next <= until) {
            if occurrences.len() == limit {
                return Err(CoreError::ScheduleBackfillTooLarge);
            }
            occurrences.push(ScheduleOccurrence {
                schedule_id: self.schedule_id.clone(),
                occurrence_at: next,
                explicit_backfill: true,
            });
            cursor = next;
        }
        Ok(occurrences)
    }

    pub fn previous_occurrence_before(
        &self,
        occurrence_at: DateTime<Utc>,
    ) -> Option<DateTime<Utc>> {
        if let Some(spec) = &self.spec {
            let from = occurrence_at - Duration::days(366 * 400);
            return spec
                .occurrences_between(from, occurrence_at, true)
                .ok()?
                .last()
                .map(|occurrence| occurrence.occurrence_at);
        }
        CronExpression::parse(&self.cron_utc)
            .and_then(|expression| expression.previous_before(occurrence_at))
    }
}

fn valid_schedule_expression(expression: &str) -> bool {
    validate_expression(expression)
}

pub struct DurableScheduleDispatcher<S> {
    store: Arc<S>,
    context: NodeContext,
}

impl<S: DurableExecutionStore> DurableScheduleDispatcher<S> {
    pub fn new(store: Arc<S>) -> Self {
        Self {
            store,
            context: NodeContext::default(),
        }
    }

    pub async fn reserve(
        &self,
        schedule: ScheduleDefinition,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        explicit_backfill: bool,
    ) -> Result<Vec<ScheduleOccurrence>, CoreError> {
        let candidates = schedule.occurrences_between(from, until, explicit_backfill)?;
        let mut reserved = Vec::with_capacity(candidates.len());
        for occurrence in candidates {
            if self
                .store
                .durable_schedule_occurrence(
                    &self.context,
                    &schedule.schedule_id,
                    occurrence.occurrence_at,
                )
                .await?
            {
                reserved.push(occurrence);
            }
        }
        Ok(reserved)
    }

    pub async fn dispatch<F, Fut>(
        &self,
        schedule: ScheduleDefinition,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        explicit_backfill: bool,
        mut factory: F,
    ) -> Result<Vec<DurableExecution>, CoreError>
    where
        F: FnMut(&ScheduleOccurrence) -> Fut,
        Fut: Future<Output = Result<DurableExecution, CoreError>>,
    {
        let candidates = schedule.occurrences_between(from, until, explicit_backfill)?;
        let mut started = Vec::with_capacity(candidates.len());
        for occurrence in candidates {
            let execution = factory(&occurrence).await?;
            if let Some(execution) = self
                .store
                .durable_start_scheduled(
                    &self.context,
                    &schedule.schedule_id,
                    occurrence.occurrence_at,
                    execution,
                )
                .await?
            {
                Metrics::durable_schedule("started");
                started.push(execution);
            } else {
                Metrics::durable_schedule("skipped");
            }
        }
        Ok(started)
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::durable_record::DurableExecution;
    use crate::contracts::durable_signals::{
        SignalReceipt, SignalRequest, UpdateCompletion, UpdateReceipt, UpdateRequest, UpdateResult,
    };
    use crate::contracts::durable_types::{
        ChildWorkflowRequest, ContinueAsNewRequest, DEFAULT_MAX_SCHEDULE_BACKFILL,
        DurableCheckpoint, DurableControlMessage, DurableInvocationReceipt, HeartbeatReceipt,
        HeartbeatRequest,
    };
    use crate::domain::runtime::{Idempotency, RequestFingerprint};
    use crate::durable::schedule::{
        Arc, CoreError, DateTime, DurableExecutionStore, DurableScheduleDispatcher, Duration,
        ExecutionRef, NodeContext, OverlapDecision, ScheduleDefinition, ScheduleExpression,
        ScheduleOccurrence, ScheduleOverlap, ScheduleSpec, Utc,
    };
    use chrono::TimeZone;
    use serde_json::json;
    use std::sync::Mutex;

    fn at(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, mi, 0).unwrap()
    }

    #[test]
    fn schedule_occurrence_rejects_a_different_schedule() {
        // Arrange
        let schedule = ScheduleDefinition::from_spec(
            "orders",
            "workflow",
            "1",
            ScheduleSpec {
                expression: ScheduleExpression::Interval { every_ms: 1_000 },
                timezone: "UTC".into(),
                overlap: ScheduleOverlap::Skip,
                skip_if_succeeded: false,
                catchup_window_ms: 0,
                max_backfill: 1,
            },
        )
        .unwrap();
        let occurrence = ScheduleOccurrence {
            schedule_id: "other".into(),
            occurrence_at: at(2026, 1, 1, 0, 0),
            explicit_backfill: false,
        };

        // Act
        let result = occurrence.validate_for(&schedule);

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn schedule_missed_occurrences_obey_the_requested_bound() {
        // Arrange
        let schedule = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1_000 },
            timezone: "UTC".into(),
            overlap: ScheduleOverlap::Skip,
            skip_if_succeeded: false,
            catchup_window_ms: 0,
            max_backfill: 1,
        };
        let first = at(2026, 1, 1, 0, 0);
        let through = first + Duration::seconds(4);

        // Act
        let occurrences = schedule
            .missed_occurrences(first, through, 2)
            .expect("calculate bounded missed occurrences");

        // Assert
        assert_eq!(occurrences, vec![first, first + Duration::seconds(1)]);
    }

    #[derive(Default)]
    struct DispatcherStore {
        reservations: Mutex<Vec<bool>>,
        starts: Mutex<Vec<bool>>,
    }

    #[async_trait::async_trait]
    impl DurableExecutionStore for DispatcherStore {
        async fn durable_create(
            &self,
            _context: &NodeContext,
            _execution: DurableExecution,
            _idempotency: Idempotency,
            _fingerprint: Option<RequestFingerprint>,
        ) -> Result<DurableInvocationReceipt, CoreError> {
            Err(CoreError::Message {
                message: "unused durable create".into(),
            })
        }

        async fn durable_load(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
        ) -> Result<Option<DurableExecution>, CoreError> {
            Err(CoreError::Message {
                message: "unused durable load".into(),
            })
        }

        async fn durable_drain_control_outbox(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
        ) -> Result<Vec<DurableControlMessage>, CoreError> {
            Err(CoreError::Message {
                message: "unused outbox".into(),
            })
        }

        async fn durable_signal(
            &self,
            _context: &NodeContext,
            _request: SignalRequest,
            _max_inbox: usize,
        ) -> Result<SignalReceipt, CoreError> {
            Err(CoreError::Message {
                message: "unused signal".into(),
            })
        }

        async fn durable_accept_update(
            &self,
            _context: &NodeContext,
            _request: UpdateRequest,
        ) -> Result<UpdateReceipt, CoreError> {
            Err(CoreError::Message {
                message: "unused update".into(),
            })
        }

        async fn durable_complete_update(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
            _update_id: &str,
            _completion: UpdateCompletion,
        ) -> Result<UpdateResult, CoreError> {
            Err(CoreError::Message {
                message: "unused update result".into(),
            })
        }

        async fn durable_record_heartbeat(
            &self,
            _context: &NodeContext,
            _request: HeartbeatRequest,
            _checkpoint: Option<DurableCheckpoint>,
        ) -> Result<HeartbeatReceipt, CoreError> {
            Err(CoreError::Message {
                message: "unused heartbeat".into(),
            })
        }

        async fn durable_start_child(
            &self,
            _context: &NodeContext,
            _request: ChildWorkflowRequest,
        ) -> Result<DurableExecution, CoreError> {
            Err(CoreError::Message {
                message: "unused child".into(),
            })
        }

        async fn durable_continue_as_new(
            &self,
            _context: &NodeContext,
            _request: ContinueAsNewRequest,
        ) -> Result<DurableExecution, CoreError> {
            Err(CoreError::Message {
                message: "unused continuation".into(),
            })
        }

        async fn durable_close_children(
            &self,
            _context: &NodeContext,
            _parent: &ExecutionRef,
            _terminal_status: &str,
        ) -> Result<usize, CoreError> {
            Err(CoreError::Message {
                message: "unused children".into(),
            })
        }

        async fn durable_schedule_occurrence(
            &self,
            _context: &NodeContext,
            _schedule_id: &str,
            _occurrence_at: DateTime<Utc>,
        ) -> Result<bool, CoreError> {
            Ok(self.reservations.lock().unwrap().pop().unwrap_or(true))
        }

        async fn durable_start_scheduled(
            &self,
            _context: &NodeContext,
            _schedule_id: &str,
            _occurrence_at: DateTime<Utc>,
            execution: DurableExecution,
        ) -> Result<Option<DurableExecution>, CoreError> {
            Ok(self
                .starts
                .lock()
                .unwrap()
                .pop()
                .unwrap_or(true)
                .then_some(execution))
        }
    }

    #[test]
    #[cfg(feature = "schedules-tz")]
    fn v2_cron_uses_iana_timezone_and_skips_dst_gap() {
        let schedule = ScheduleSpec {
            expression: ScheduleExpression::Cron {
                expression: "30 2 * * *".into(),
            },
            timezone: "America/New_York".into(),
            overlap: ScheduleOverlap::Skip,
            skip_if_succeeded: false,
            catchup_window_ms: 86_400_000,
            max_backfill: 4,
        };
        let occurrences = schedule
            .occurrences_between(at(2026, 3, 8, 6, 0), at(2026, 3, 9, 7, 0), true)
            .expect("DST occurrences");
        assert_eq!(occurrences.len(), 1);
        assert_eq!(occurrences[0].occurrence_at, at(2026, 3, 9, 6, 30));
    }

    #[test]
    #[cfg(feature = "schedules-tz")]
    fn v2_cron_keeps_both_dst_fold_instants() {
        let schedule = ScheduleSpec {
            expression: ScheduleExpression::Cron {
                expression: "30 1 * * *".into(),
            },
            timezone: "America/New_York".into(),
            overlap: ScheduleOverlap::Allow,
            skip_if_succeeded: false,
            catchup_window_ms: 86_400_000,
            max_backfill: 4,
        };
        let occurrences = schedule
            .occurrences_between(at(2026, 11, 1, 4, 0), at(2026, 11, 1, 8, 0), true)
            .expect("DST fold occurrences");
        assert_eq!(
            occurrences
                .iter()
                .map(|item| item.occurrence_at)
                .collect::<Vec<_>>(),
            vec![at(2026, 11, 1, 5, 30), at(2026, 11, 1, 6, 30),]
        );
    }

    #[test]
    fn overlap_decisions_and_matching_times_are_explicit() {
        let schedule = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1_000 },
            timezone: "UTC".into(),
            overlap: ScheduleOverlap::CancelPrevious,
            skip_if_succeeded: false,
            catchup_window_ms: 0,
            max_backfill: 4,
        };
        assert_eq!(
            schedule.overlap_decision(true, false),
            OverlapDecision::CancelPrevious
        );
        let from = at(2026, 1, 1, 0, 0);
        assert_eq!(
            schedule
                .matching_times_between(from, from + Duration::seconds(2))
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn schedule_specs_validate_intervals_calendars_and_backfill_limits() {
        // Arrange
        let interval = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1_000 },
            timezone: "UTC".into(),
            overlap: ScheduleOverlap::default(),
            skip_if_succeeded: false,
            catchup_window_ms: 0,
            max_backfill: 2,
        };
        let calendar = ScheduleSpec {
            expression: ScheduleExpression::Calendar {
                dates: vec!["2026-01-01T12:00:00".into()],
            },
            timezone: "UTC".into(),
            overlap: ScheduleOverlap::default(),
            skip_if_succeeded: false,
            catchup_window_ms: 0,
            max_backfill: 2,
        };

        // Act
        let interval_times = interval
            .occurrences_between(
                at(2026, 1, 1, 0, 0),
                at(2026, 1, 1, 0, 0) + Duration::seconds(3),
                true,
            )
            .unwrap();
        let calendar_times = calendar
            .occurrences_between(at(2025, 12, 31, 0, 0), at(2026, 1, 2, 0, 0), true)
            .unwrap();
        let invalid_interval = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 0 },
            ..interval
        };

        // Assert
        assert_eq!(interval_times.len(), 2);
        assert_eq!(calendar_times.len(), 1);
        assert!(invalid_interval.validate().is_err());
        assert!(
            ScheduleSpec {
                expression: ScheduleExpression::Calendar { dates: Vec::new() },
                ..calendar
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    #[cfg(not(feature = "schedules-tz"))]
    fn non_utc_schedule_requires_the_schedules_timezone_feature() {
        // Arrange
        let utc = ScheduleSpec {
            expression: ScheduleExpression::Cron {
                expression: "0 9 * * *".into(),
            },
            timezone: "UTC".into(),
            ..ScheduleSpec::default_for_tests()
        };
        let local = ScheduleSpec {
            timezone: "America/New_York".into(),
            ..utc.clone()
        };

        // Act
        let utc_result = utc.validate();
        let local_result = local.validate();

        // Assert
        assert!(utc_result.is_ok());
        assert!(matches!(
            local_result,
            Err(CoreError::InvalidCommand { .. })
        ));
    }

    #[test]
    fn schedule_definition_from_spec_preserves_identity_and_rejects_invalid_identity() {
        // Arrange
        let spec = ScheduleSpec {
            expression: ScheduleExpression::Cron {
                expression: "0 * * * *".into(),
            },
            timezone: "UTC".into(),
            overlap: ScheduleOverlap::default(),
            skip_if_succeeded: false,
            catchup_window_ms: 0,
            max_backfill: 0,
        };

        // Act
        let definition =
            ScheduleDefinition::from_spec("schedule", "workflow", "1.0.0", spec).unwrap();
        let invalid = ScheduleDefinition::from_spec(
            "",
            "workflow",
            "1.0.0",
            ScheduleSpec {
                expression: ScheduleExpression::Interval { every_ms: 1 },
                timezone: "UTC".into(),
                overlap: ScheduleOverlap::default(),
                skip_if_succeeded: false,
                catchup_window_ms: 0,
                max_backfill: 0,
            },
        );

        // Assert
        assert_eq!(definition.schedule_id, "schedule");
        assert_eq!(definition.workflow_id, "workflow");
        assert_eq!(definition.cron_utc, "0 * * * *");
        assert!(invalid.is_err());
    }

    #[test]
    fn schedule_specs_cover_empty_windows_zero_limits_and_calendar_edge_cases() {
        let from = at(2026, 1, 1, 0, 0);
        let interval = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1_000 },
            timezone: "UTC".into(),
            max_backfill: 0,
            ..ScheduleSpec::default_for_tests()
        };
        assert!(
            interval
                .occurrences_between(from, from, false)
                .unwrap()
                .is_empty()
        );
        assert!(
            interval
                .occurrences_between(from, from + Duration::seconds(5), true)
                .unwrap()
                .is_empty()
        );
        assert!(
            ScheduleSpec {
                timezone: "Not/AZone".into(),
                ..interval.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            ScheduleSpec {
                expression: ScheduleExpression::Cron {
                    expression: "bad".into()
                },
                ..interval.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            ScheduleSpec {
                expression: ScheduleExpression::Calendar {
                    dates: vec!["not-a-date".into()],
                },
                ..interval
            }
            .occurrences_between(from, from + Duration::days(2), false)
            .unwrap()
            .is_empty()
        );
        let calendar = ScheduleSpec {
            expression: ScheduleExpression::Calendar {
                dates: vec![
                    "2026-03-08T02:30:00".into(),
                    "2026-11-01T01:30:00".into(),
                    "2026-01-02T00:00:00".into(),
                ],
            },
            timezone: "UTC".into(),
            max_backfill: 5,
            ..ScheduleSpec::default_for_tests()
        };
        let values = calendar
            .occurrences_between(at(2026, 1, 1, 0, 0), at(2026, 12, 1, 0, 0), true)
            .unwrap();
        assert_eq!(values.len(), 3);
        assert_eq!(
            calendar.overlap_decision(false, false),
            OverlapDecision::Start
        );
        assert_eq!(
            ScheduleSpec {
                overlap: ScheduleOverlap::Skip,
                ..calendar.clone()
            }
            .overlap_decision(true, true),
            OverlapDecision::Skip
        );
        assert_eq!(
            ScheduleSpec {
                overlap: ScheduleOverlap::Allow,
                ..calendar.clone()
            }
            .overlap_decision(true, false),
            OverlapDecision::Start
        );
        assert_eq!(
            ScheduleSpec {
                overlap: ScheduleOverlap::BufferOne,
                ..calendar
            }
            .overlap_decision(true, false),
            OverlapDecision::BufferOne
        );
    }

    #[test]
    fn bounded_backfill_rejects_overflow_instead_of_truncating() {
        // Arrange
        let schedule = ScheduleDefinition::from_spec(
            "orders",
            "workflow",
            "1.0.0",
            ScheduleSpec {
                expression: ScheduleExpression::Interval { every_ms: 1_000 },
                timezone: "UTC".into(),
                max_backfill: 3,
                ..ScheduleSpec::default_for_tests()
            },
        )
        .expect("valid schedule");
        let from = at(2026, 1, 1, 0, 0);

        // Act
        let exact_limit = schedule
            .occurrences_between_bounded(from, from + Duration::seconds(3), 3)
            .expect("exact limit is accepted");
        let over_limit = schedule.occurrences_between_bounded(from, from + Duration::seconds(4), 3);

        // Assert
        assert_eq!(exact_limit.len(), 3);
        assert!(matches!(
            over_limit,
            Err(CoreError::ScheduleBackfillTooLarge)
        ));
    }

    #[test]
    fn bounded_backfill_rejects_a_limit_above_the_schedule_policy() {
        // Arrange
        let schedule = ScheduleDefinition::from_spec(
            "orders",
            "workflow",
            "1.0.0",
            ScheduleSpec {
                expression: ScheduleExpression::Interval { every_ms: 1_000 },
                timezone: "UTC".into(),
                max_backfill: 2,
                ..ScheduleSpec::default_for_tests()
            },
        )
        .expect("valid schedule");
        let from = at(2026, 1, 1, 0, 0);

        // Act
        let result = schedule.occurrences_between_bounded(from, from + Duration::seconds(1), 3);

        // Assert
        assert!(matches!(result, Err(CoreError::ScheduleBackfillTooLarge)));
    }

    #[test]
    fn legacy_schedule_validation_occurrences_and_previous_time_are_covered() {
        let schedule = ScheduleDefinition {
            schedule_id: "legacy".into(),
            workflow_id: "workflow".into(),
            version: "1.0.0".into(),
            cron_utc: "0 * * * *".into(),
            overlap: ScheduleOverlap::default(),
            max_backfill: 2,
            skip_if_succeeded: false,
            spec: None,
        };
        let from = at(2026, 1, 1, 0, 0);
        let values = schedule
            .occurrences_between(from, from + Duration::hours(3), true)
            .unwrap();
        assert_eq!(values.len(), 2);
        assert!(
            schedule
                .occurrences_between(from + Duration::hours(1), from, false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            schedule.previous_occurrence_before(from + Duration::hours(2)),
            Some(from + Duration::hours(1))
        );
        assert!(
            ScheduleDefinition {
                cron_utc: "TZ=UTC 0 * * *".into(),
                ..schedule.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            ScheduleDefinition {
                cron_utc: "bad".into(),
                ..schedule.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            ScheduleDefinition {
                max_backfill: DEFAULT_MAX_SCHEDULE_BACKFILL + 1,
                ..schedule.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            ScheduleDefinition {
                max_backfill: 0,
                ..schedule
            }
            .occurrences_between(from, from + Duration::hours(1), true)
            .unwrap()
            .is_empty()
        );
    }

    #[test]
    fn schedule_spec_serialization_preserves_expression_variants() {
        let values = [
            ScheduleExpression::Cron {
                expression: "0 * * * *".into(),
            },
            ScheduleExpression::Interval { every_ms: 10 },
            ScheduleExpression::Calendar {
                dates: vec!["2026-01-01T00:00:00".into()],
            },
        ];
        for expression in values {
            let spec = ScheduleSpec {
                expression,
                timezone: "UTC".into(),
                ..ScheduleSpec::default_for_tests()
            };
            let decoded: ScheduleSpec =
                serde_json::from_value(serde_json::to_value(&spec).unwrap()).unwrap();
            assert_eq!(decoded, spec);
        }
    }

    #[test]
    fn schedule_spec_accepts_the_previous_snake_case_interval_field() {
        // Arrange
        let value = serde_json::json!({
            "expression": {"kind": "interval", "every_ms": 1000},
            "timezone": "UTC"
        });

        // Act
        let decoded: ScheduleSpec = serde_json::from_value(value).expect("decode legacy spec");

        // Assert
        assert!(matches!(
            decoded.expression,
            ScheduleExpression::Interval { every_ms: 1000 }
        ));
    }

    #[test]
    fn schedule_spec_calculates_the_next_interval_without_a_horizon() {
        // Arrange
        let spec = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1_500 },
            timezone: "UTC".into(),
            ..ScheduleSpec::default_for_tests()
        };
        let after = at(2026, 10, 20, 12, 0);

        // Act
        let next = spec.next_occurrence_after(after).expect("valid schedule");

        // Assert
        assert_eq!(next, Some(after + Duration::milliseconds(1_500)));
    }

    #[test]
    fn schedule_spec_bounds_late_occurrences_by_the_catchup_window() {
        // Arrange
        let spec = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1_000 },
            timezone: "UTC".into(),
            catchup_window_ms: 2_000,
            ..ScheduleSpec::default_for_tests()
        };
        let occurrence_at = at(2026, 10, 20, 12, 0);

        // Act
        let at_deadline = spec
            .occurrence_is_within_catchup_window(
                occurrence_at,
                occurrence_at + Duration::seconds(2),
            )
            .expect("valid catch-up window");
        let past_deadline = spec
            .occurrence_is_within_catchup_window(
                occurrence_at,
                occurrence_at + Duration::milliseconds(2_001),
            )
            .expect("valid catch-up window");

        // Assert
        assert!(at_deadline);
        assert!(!past_deadline);
    }

    #[test]
    fn schedule_spec_with_zero_catchup_only_keeps_the_latest_due_occurrence() {
        // Arrange
        let spec = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1_000 },
            timezone: "UTC".into(),
            catchup_window_ms: 0,
            ..ScheduleSpec::default_for_tests()
        };
        let occurrence_at = at(2026, 10, 20, 12, 0);

        // Act
        let latest = spec
            .occurrence_is_within_catchup_window(
                occurrence_at,
                occurrence_at + Duration::milliseconds(500),
            )
            .expect("valid schedule");
        let superseded = spec
            .occurrence_is_within_catchup_window(
                occurrence_at,
                occurrence_at + Duration::seconds(1),
            )
            .expect("valid schedule");

        // Assert
        assert!(latest);
        assert!(!superseded);
    }

    #[test]
    fn schedule_spec_rejects_interval_values_outside_chrono_range() {
        // Arrange
        let spec = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: u64::MAX },
            timezone: "UTC".into(),
            ..ScheduleSpec::default_for_tests()
        };

        // Act
        let result = spec.next_occurrence_after(at(2026, 10, 20, 12, 0));

        // Assert
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn schedule_dispatcher_reserves_and_starts_only_the_store_accepted_occurrences() {
        let schedule = ScheduleDefinition::from_spec(
            "schedule",
            "workflow",
            "1.0.0",
            ScheduleSpec {
                expression: ScheduleExpression::Interval { every_ms: 1_000 },
                timezone: "UTC".into(),
                overlap: ScheduleOverlap::Allow,
                skip_if_succeeded: false,
                catchup_window_ms: 0,
                max_backfill: 2,
            },
        )
        .unwrap();
        let store = Arc::new(DispatcherStore {
            reservations: Mutex::new(vec![false, true]),
            starts: Mutex::new(vec![false, true]),
        });
        let dispatcher = DurableScheduleDispatcher::new(store);
        let from = at(2026, 1, 1, 0, 0);
        let until = from + Duration::seconds(3);

        let reserved = dispatcher
            .reserve(schedule.clone(), from, until, true)
            .await
            .unwrap();
        let started = dispatcher
            .dispatch(schedule, from, until, true, |_| async {
                DurableExecution::new(
                    ExecutionRef::new("workflow", "run-0").unwrap(),
                    "workflow",
                    "1.0.0",
                    json!({}),
                    json!({}),
                    json!({}),
                    json!({}),
                )
            })
            .await
            .unwrap();

        assert_eq!(reserved.len(), 1);
        assert_eq!(started.len(), 1);
        assert_eq!(started[0].execution.run_id.as_ref(), "run-0");
    }

    #[test]
    fn schedule_spec_rejects_a_backfill_above_the_engine_limit() {
        let spec = ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1 },
            timezone: "UTC".into(),
            max_backfill: DEFAULT_MAX_SCHEDULE_BACKFILL + 1,
            ..ScheduleSpec::default_for_tests()
        };
        assert!(spec.validate().is_err());
    }

    trait ScheduleSpecTestDefaults {
        fn default_for_tests() -> Self;
    }

    impl ScheduleSpecTestDefaults for ScheduleSpec {
        fn default_for_tests() -> Self {
            Self {
                expression: ScheduleExpression::Interval { every_ms: 1 },
                timezone: "UTC".into(),
                overlap: ScheduleOverlap::default(),
                skip_if_succeeded: false,
                catchup_window_ms: 0,
                max_backfill: 1,
            }
        }
    }
}

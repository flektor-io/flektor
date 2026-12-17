use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::contracts::durable_record::DurableExecution;
use crate::domain::context::ExecutionRef;
use crate::durable::schedule::{OccurrenceSkipReason, ScheduleDefinition};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DurableStateSnapshot {
    pub records: Vec<DurableExecution>,
    pub schedule_specs: Vec<ScheduleDefinition>,
    pub schedule_occurrences: Vec<(String, Vec<DateTime<Utc>>)>,
    pub schedule_runs: Vec<DurableScheduleRun>,
    pub schedule_skips: Vec<DurableScheduleSkip>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DurableScheduleRun {
    pub schedule_id: String,
    pub occurrence_at: DateTime<Utc>,
    pub execution: ExecutionRef,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DurableScheduleSkip {
    pub schedule_id: String,
    pub occurrence_at: DateTime<Utc>,
    pub reason: OccurrenceSkipReason,
}

//! Replay export and verification support for durable executions.
//!
//! Replay records have stable schemas and digests; validation reports
//! mismatches without mutating source execution state.

mod model;
mod redaction;

pub use model::{
    ExecutionReplay, JsonPatch, MIN_REPLAY_SCHEMA_VERSION, PatchOperation,
    REPLAY_MIGRATION_BARRIER, REPLAY_SCHEMA_VERSION, ReplayCheckpoint, ReplayCursor, ReplayError,
    ReplayEvent, ReplayEventInput, ReplayExecutionRef, ReplayHeader, ReplayMigrationPreview,
    ReplayProfileRef, ReplayState,
};
pub use redaction::ReplayRedactionPolicy;

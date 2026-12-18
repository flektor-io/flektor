//! Worker admission, claiming, execution, and lifecycle coordination.
//!
//! Worker components consume bounded deliveries and apply claim fencing,
//! cancellation, and shutdown policies before invoking the runtime engine.

mod batching_model;
mod r#loop;
mod slot;
pub use batching_model::{
    BatchingModel, BatchingModelOptions, BatchingModelOutcome, FixtureConsumer, fixture_job,
};
pub use r#loop::{
    Options, Orchestrator, ShutdownOutcome, TerminalCallback, WorkerHandle, WorkerLifecycle,
    WorkerResources,
};

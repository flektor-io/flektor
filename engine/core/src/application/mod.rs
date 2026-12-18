//! Workflow authoring, validation, compilation, planning, and operator coordination.
//!
//! This layer turns domain documents into validated artifacts and reusable graph plans. Runtime
//! consumes those plans to execute workflows and coordinate durable work.

pub use flektor_contracts::domain;

pub mod archive;
pub mod archive_reader;
#[doc(hidden)]
pub mod domain_expressions;
pub mod operators;
pub mod plan;
pub mod semantic;
pub mod validate;

#[doc(hidden)]
pub mod workflow_metrics;

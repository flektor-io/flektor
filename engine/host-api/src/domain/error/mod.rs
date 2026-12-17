//! Typed domain errors and compatibility-stable error envelopes.
//!
//! Internal code should preserve [`CoreError`] and [`ErrorCode`]. Conversion
//! to [`FlektorError`] belongs at an external boundary so retryability,
//! terminality, phase, node identity, and correlation information are not lost.

mod code;
mod core;
mod envelope;
mod node;
mod validation;
mod virtual_queue;

pub use code::{ERROR_CONTRACT_VERSION, ErrorClass, ErrorCode, ErrorPhase};
pub use core::{CoreError, ErrorOrigin, RestartRemedy, StorageFailureKind, StructuredError};
pub use envelope::FlektorError;
pub use node::{FailureBehavior, NodeFailure, RetryHint};
pub use validation::{IssueCollector, Severity, ValidationIssue, ValidationReport};
pub use virtual_queue::{VirtualQueueError, VirtualQueueTransitionReason};

#[cfg(test)]
pub(crate) use crate::domain::utils::JsonMap;
#[cfg(test)]
pub(crate) use std::error::Error;

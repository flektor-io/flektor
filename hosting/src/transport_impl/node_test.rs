//! Host integration points for resolving an immutable Graph draft revision.

use crate::domain::workflow::WorkflowDocument;
use crate::engine_core::internal::ControlScope;
use async_trait::async_trait;
use std::error::Error as ErrorError;
use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};

/// A workflow draft revision resolved by the authority selected for node tests.
#[derive(Clone, Debug)]
pub struct DraftRevision {
    pub revision: i64,
    pub document: WorkflowDocument,
}

/// Errors returned while resolving a draft revision for a node test.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DraftRevisionError {
    NotFound,
    Stale { expected: i64, actual: i64 },
    Invalid(String),
    Unavailable(String),
}

impl Display for DraftRevisionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::NotFound => formatter.write_str("draft revision was not found"),
            Self::Stale { expected, actual } => write!(
                formatter,
                "draft revision {expected} is stale; current revision is {actual}"
            ),
            Self::Invalid(message) | Self::Unavailable(message) => formatter.write_str(message),
        }
    }
}

impl ErrorError for DraftRevisionError {}

/// Loads the exact revision requested by `StartNodeTest`.
///
/// The source is configured by the Host owner. Implementations must return an
/// immutable document snapshot and must not silently substitute a newer revision.
#[async_trait]
pub trait DraftRevisionSource: Send + Sync {
    async fn load_exact(
        &self,
        scope: &ControlScope,
        draft_id: &str,
        expected_revision: i64,
    ) -> Result<DraftRevision, DraftRevisionError>;
}

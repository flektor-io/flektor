use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::context::{ExecutionId, RunId};
use crate::domain::error::CoreError;
use crate::domain::utils::Component;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Stable identifier of one workflow execution run.
pub struct ExecutionRef {
    /// Identifier shared by every run of the execution.
    pub execution_id: ExecutionId,
    /// Identifier of this execution attempt or generation.
    pub run_id: RunId,
}

impl ExecutionRef {
    /// Maximum number of bytes accepted for either identifier.
    pub const MAX_ID_LEN: usize = 256;

    /// Creates a placeholder reference that must be assigned before use.
    pub fn unassigned() -> Self {
        Self {
            execution_id: ExecutionId::unassigned(),
            run_id: RunId::unassigned(),
        }
    }

    pub(super) fn legacy_default() -> Self {
        Self {
            execution_id: ExecutionId::legacy_empty(),
            run_id: RunId::legacy_empty(),
        }
    }

    /// Creates an execution reference after validating both identifiers.
    pub fn new(execution_id: impl AsRef<str>, run_id: impl AsRef<str>) -> Result<Self, CoreError> {
        let execution = Self {
            execution_id: ExecutionId::new(execution_id)?,
            run_id: RunId::new(run_id)?,
        };
        execution.validate()?;
        Ok(execution)
    }

    /// Validates that both identifiers are non-empty and within the size limit.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.execution_id.as_ref().trim().is_empty()
            || self.run_id.as_ref().trim().is_empty()
            || (self.execution_id.as_ref() == "unassigned-execution"
                && self.run_id.as_ref() == "unassigned-run")
        {
            return Err(CoreError::InvalidCommand {
                reason: "execution reference is not assigned".into(),
            });
        }
        Component::validate_bounded(self.execution_id.as_ref(), "execution id", Self::MAX_ID_LEN)?;
        Component::validate_bounded(self.run_id.as_ref(), "run id", Self::MAX_ID_LEN)
    }

    /// Returns the canonical `execution:<id>/<run>` reference.
    pub fn canonical(&self) -> String {
        format!("execution:{}/{}", self.execution_id, self.run_id)
    }
}

impl Display for ExecutionRef {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, "{}/{}", self.execution_id, self.run_id)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use std::collections::HashSet;

    #[test]
    fn an_execution_reference_renders_its_canonical_and_display_forms() {
        // Arrange
        let execution = ExecutionRef::new("exec-1", "run-0").expect("execution");

        // Act
        let canonical = execution.canonical();
        let displayed = execution.to_string();

        // Assert
        assert_eq!(canonical, "execution:exec-1/run-0");
        assert_eq!(displayed, "exec-1/run-0");
    }

    #[test]
    fn an_execution_reference_rejects_a_blank_or_oversized_component() {
        // Arrange
        let blank_execution = ExecutionRef::new("  ", "run-0");
        let blank_run = ExecutionRef::new("exec-1", "  ");
        let oversized = ExecutionRef::new("x".repeat(ExecutionRef::MAX_ID_LEN + 1), "run-0");

        // Act
        let results = [blank_execution, blank_run, oversized];

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn unassigned_reference_requires_assignment_before_use() {
        // Arrange
        let execution = ExecutionRef::unassigned();

        // Act
        let result = execution.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn an_execution_reference_round_trips_through_camel_case_json() {
        // Arrange
        let execution = ExecutionRef::new("exec-1", "run-0").expect("execution");

        // Act
        let encoded = serde_json::to_value(&execution).expect("serialize");
        let decoded: ExecutionRef = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded["executionId"], serde_json::json!("exec-1"));
        assert_eq!(encoded["runId"], serde_json::json!("run-0"));
        assert_eq!(decoded, execution);
    }

    #[test]
    fn execution_references_are_ordered_and_hashable() {
        // Arrange
        let first = ExecutionRef::new("a", "run").expect("execution");
        let second = ExecutionRef::new("b", "run").expect("execution");

        // Act
        let mut refs = vec![second.clone(), first.clone()];
        refs.sort();
        let unique: HashSet<ExecutionRef> = [first.clone(), first.clone()].into_iter().collect();

        // Assert
        assert_eq!(refs, vec![first, second]);
        assert_eq!(unique.len(), 1);
        assert!(ExecutionRef::new("", "run").is_err());
    }
}

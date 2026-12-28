use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::context::ExecutionRef;
use crate::domain::error::CoreError;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
/// Stable reference to a promise owned by one workflow execution.
pub struct PromiseRef {
    /// Execution that owns the promise.
    pub execution: ExecutionRef,
    /// Name of the promise within the execution.
    pub name: String,
}

impl PromiseRef {
    /// Maximum UTF-8 byte length for a promise name.
    pub const MAX_NAME_BYTES: usize = 256;
    /// Reserved name used for the invocation result promise.
    pub const INVOCATION_RESULT: &'static str = "invocation-result";

    /// Creates a promise reference after validating its owner and name.
    pub fn new(execution: ExecutionRef, name: impl Into<String>) -> Result<Self, CoreError> {
        let promise = Self {
            execution,
            name: name.into(),
        };
        promise.validate()?;
        Ok(promise)
    }

    /// Validates the execution reference and promise name.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.execution.validate()?;
        if self.name.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "promise name must not be empty".into(),
            });
        }
        if self.name.len() > Self::MAX_NAME_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "promise name exceeds the {} byte limit",
                    Self::MAX_NAME_BYTES
                ),
            });
        }
        if self.name.chars().any(char::is_control) {
            return Err(CoreError::InvalidCommand {
                reason: "promise name must not contain control characters".into(),
            });
        }
        Ok(())
    }

    /// Returns the reserved invocation-result promise for an execution.
    pub fn invocation_result(execution: ExecutionRef) -> Result<Self, CoreError> {
        Self::new(execution, Self::INVOCATION_RESULT)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "camelCase")]
/// Composition of promise and timer conditions awaited by a workflow.
pub enum PromiseCombinator {
    /// Waits for one named promise.
    Promise(PromiseRef),
    /// Waits until a fixed UTC time.
    Timer {
        /// Time at which the timer becomes satisfied.
        wake_at: DateTime<Utc>,
    },
    /// Waits for every child condition to settle.
    All(Vec<PromiseCombinator>),
    /// Waits for any child condition to settle.
    Any(Vec<PromiseCombinator>),
    /// Waits until the first child condition succeeds.
    FirstSuccess(Vec<PromiseCombinator>),
    /// Waits until the required number of child conditions succeed.
    Quorum {
        /// Number of child conditions that must succeed.
        n: usize,
        /// Child promise and timer conditions.
        members: Vec<PromiseCombinator>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
/// Leaf condition emitted when a promise composition is normalized.
pub enum CombinatorLeaf {
    /// Named promise leaf.
    Promise(PromiseRef),
    /// Fixed wake-time leaf.
    Timer { wake_at: DateTime<Utc> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Bounds on the normalized size and nesting depth of a promise composition.
pub struct CombinatorLimits {
    /// Maximum number of promise or timer leaves.
    pub max_leaves: usize,
    /// Maximum nesting depth of combinator nodes.
    pub max_depth: usize,
}

impl CombinatorLimits {
    /// Default maximum number of leaves.
    pub const DEFAULT_MAX_LEAVES: usize = 64;
    /// Default maximum nesting depth.
    pub const DEFAULT_MAX_DEPTH: usize = 4;
}

impl Default for CombinatorLimits {
    fn default() -> Self {
        Self {
            max_leaves: Self::DEFAULT_MAX_LEAVES,
            max_depth: Self::DEFAULT_MAX_DEPTH,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::domain::node::{CombinatorLeaf, CombinatorLimits, PromiseRef};

    fn execution() -> ExecutionRef {
        ExecutionRef::new("exec", "run").expect("execution")
    }

    #[test]
    fn a_promise_reference_rejects_a_blank_oversized_or_control_name() {
        // Arrange
        let blank = PromiseRef::new(execution(), "  ");
        let oversized = PromiseRef::new(execution(), "x".repeat(PromiseRef::MAX_NAME_BYTES + 1));
        let control = PromiseRef::new(execution(), "bad\nname");

        // Act
        let results = [blank, oversized, control];

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn the_invocation_result_promise_uses_its_reserved_name() {
        // Arrange
        let execution = execution();

        // Act
        let promise = PromiseRef::invocation_result(execution).expect("promise");

        // Assert
        assert_eq!(promise.name, PromiseRef::INVOCATION_RESULT);
        assert!(promise.validate().is_ok());
    }

    #[test]
    fn the_combinator_limits_declare_their_defaults() {
        // Arrange
        let limits = CombinatorLimits::default();

        // Act
        let leaves = limits.max_leaves;
        let depth = limits.max_depth;

        // Assert
        assert_eq!(leaves, CombinatorLimits::DEFAULT_MAX_LEAVES);
        assert_eq!(depth, CombinatorLimits::DEFAULT_MAX_DEPTH);
    }

    #[test]
    fn a_combinator_leaf_round_trips_through_its_tagged_json_form() {
        // Arrange
        let leaf =
            CombinatorLeaf::Promise(PromiseRef::new(execution(), "approval").expect("promise"));

        // Act
        let encoded = serde_json::to_value(&leaf).expect("serialize");
        let decoded: CombinatorLeaf = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded["kind"], serde_json::json!("promise"));
        assert_eq!(decoded, leaf);
    }
}

use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::node::ControlNode;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
/// Workflow operation kind, including built-in controls and extension operators.
pub enum Operation {
    /// Maps an expression into the node's output.
    #[default]
    Mapping,
    /// Invokes another workflow.
    WorkflowCall,
    /// Waits for an event to arrive.
    WaitEvent,
    /// Completes the current workflow.
    End,
    /// Delays execution for a configured duration.
    Delay,
    /// Assigns a value to a workflow variable.
    Set,
    /// Reads or writes durable workflow state.
    State,
    /// Acquires or releases a workflow lock.
    Lock,
    /// Sends a signal to a workflow or entity.
    Signal,
    /// Creates or observes a durable promise.
    Promise,
    /// Iterates over a collection of values.
    ForEach,
    /// Repeats a body while its condition remains true.
    While,
    /// Executes work with failure handling and compensation.
    Try,
    /// Continues execution as a new workflow run.
    ContinueAsNew,
    /// Creates a task that requires human completion.
    HumanTask,
    /// Checks a condition and fails when it is false.
    Assert,
    /// Selects a branch based on pattern matching.
    Match,
    /// Executes several operations as one batch.
    Batch,
    /// Applies a patch to workflow state or configuration.
    Patch,
    /// Suspends until an external callback is received.
    WaitCallback,
    /// Publishes an event to an external event stream.
    PublishEvent,
    /// Processes a stream of values.
    Stream,
    /// Names an operator supplied by an extension or integration.
    #[serde(untagged)]
    Custom(String),
}

impl Operation {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: every built-in node is represented by a control node."
    )]
    /// Returns the canonical lowercase kind string for this operation.
    pub fn kind(&self) -> &str {
        match self {
            Self::State => "state",
            Self::Custom(kind) => kind,
            control => control
                .as_control_node()
                .expect("every built-in node is represented by a control node")
                .kind(),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: control node missing from ControlNode."
    )]
    /// Returns the uppercase execution kind, preserving custom namespaces.
    pub fn execution_kind(&self) -> Cow<'_, str> {
        match self {
            Self::Custom(kind) => Cow::Owned(kind.trim().to_ascii_uppercase()),
            Self::State => Cow::Borrowed("STATE"),
            control => Cow::Borrowed(
                control
                    .as_control_node()
                    .expect("control node missing from ControlNode")
                    .execution_kind(),
            ),
        }
    }

    /// Parses a kind string into a built-in or custom operation.
    pub fn from_kind(kind: &str) -> Self {
        match kind.trim().to_ascii_lowercase().as_str() {
            "mapping" => Self::Mapping,
            "workflow_call" => Self::WorkflowCall,
            "wait_event" => Self::WaitEvent,
            "end" => Self::End,
            "delay" => Self::Delay,
            "set" => Self::Set,
            "state" => Self::State,
            "lock" => Self::Lock,
            "signal" => Self::Signal,
            "promise" => Self::Promise,
            "for_each" => Self::ForEach,
            "while" => Self::While,
            "try" => Self::Try,
            "continue_as_new" => Self::ContinueAsNew,
            "human_task" => Self::HumanTask,
            "assert" => Self::Assert,
            "match" => Self::Match,
            "batch" => Self::Batch,
            "patch" => Self::Patch,
            "wait_callback" => Self::WaitCallback,
            "publish_event" => Self::PublishEvent,
            "stream" => Self::Stream,
            _ => Self::Custom(kind.trim().to_string()),
        }
    }

    /// Returns whether the operation is a built-in non-control operator.
    pub fn is_builtin(&self) -> bool {
        !self.is_control_node() && !matches!(self, Self::Custom(_))
    }

    /// Returns whether the operation represents workflow orchestration.
    pub fn is_control_node(&self) -> bool {
        self.as_control_node()
            .is_some_and(ControlNode::is_orchestration)
    }

    /// Converts a control operation to its typed control-node representation.
    pub fn as_control_node(&self) -> Option<ControlNode> {
        ControlNode::try_from(self).ok()
    }
}

impl Display for Operation {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.kind())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::Operation;

    #[test]
    fn the_state_operation_reports_its_own_kind_and_execution_kind() {
        // Arrange
        let state = Operation::State;
        let custom = Operation::Custom("  vendor.thing  ".into());

        // Act
        let state_kind = state.kind().to_string();
        let state_execution = state.execution_kind().into_owned();
        let custom_execution = custom.execution_kind().into_owned();

        // Assert
        assert_eq!(state_kind, "state");
        assert_eq!(state_execution, "STATE");
        assert_eq!(custom_execution, "VENDOR.THING");
    }

    #[test]
    fn a_built_in_operation_is_neither_orchestration_nor_custom() {
        // Arrange
        let builtin = Operation::Mapping;
        let orchestration = Operation::Lock;
        let custom = Operation::Custom("x".into());

        // Act
        let builtin_flag = builtin.is_builtin();
        let orchestration_flag = orchestration.is_builtin();
        let custom_flag = custom.is_builtin();

        // Assert
        assert!(builtin_flag);
        assert!(!orchestration_flag);
        assert!(!custom_flag);
    }

    #[test]
    fn every_operation_renders_its_kind_and_parses_back() {
        // Arrange
        let operations = [
            Operation::Mapping,
            Operation::WorkflowCall,
            Operation::WaitEvent,
            Operation::End,
            Operation::Delay,
            Operation::Set,
            Operation::State,
            Operation::Lock,
            Operation::Signal,
            Operation::Promise,
            Operation::ForEach,
            Operation::While,
            Operation::Try,
            Operation::ContinueAsNew,
            Operation::HumanTask,
        ];

        // Act
        let parsed: Vec<Operation> = operations
            .iter()
            .map(|operation| Operation::from_kind(operation.kind()))
            .collect();

        // Assert
        assert_eq!(parsed, operations.to_vec());
        assert!(
            operations
                .iter()
                .all(|item| item.to_string() == item.kind())
        );
        assert_eq!(Operation::default(), Operation::Mapping);
    }

    #[test]
    fn an_unknown_kind_becomes_a_custom_operation() {
        // Arrange
        let raw = "vendor.thing";

        // Act
        let operation = Operation::from_kind(raw);

        // Assert
        assert_eq!(operation, Operation::Custom(raw.to_string()));
        assert!(operation.as_control_node().is_none());
    }
}

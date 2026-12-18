use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::node::{ControlRequest, ExtensionStatePatches, Output, SuspendRequest};
use crate::domain::state::StateMutation;
use crate::domain::utils::JsonMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Input data used to start a new run after a workflow continues as new.
pub struct ContinueAsNew {
    /// Identifier assigned to the new run.
    pub next_run_id: String,
    /// Event payload for the new run.
    pub event: Value,
    /// Context payload for the new run.
    pub context: Value,
    /// Workflow variables carried into the new run.
    pub variables: Value,
    #[serde(default)]
    /// Optional metadata carried into the new run.
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
/// Result returned by a node, including completion, suspension, and control actions.
pub enum RunOutcome {
    /// Completes the activation with an output value.
    Complete(Output),
    /// Starts a new run using the supplied event and context.
    ContinueAsNew(ContinueAsNew),
    /// Completes the activation and applies a durable state mutation atomically.
    CompleteWithState {
        /// Output returned by the completed activation.
        output: Output,
        /// Durable state change committed with the output.
        state_mutation: StateMutation,
    },
    /// Suspends the activation until its request is satisfied.
    Suspend(SuspendRequest),
    /// Suspends the activation and updates extension-owned durable state.
    SuspendWithExtensionState {
        /// Condition or event that resumes the suspended activation.
        request: SuspendRequest,
        /// Extension state patch committed with the suspension.
        state_patch: ExtensionStatePatches,
    },
    /// Requests a fenced control operation on the current execution.
    Control(ControlRequest),
}

impl RunOutcome {
    /// Creates a completion outcome from its output fields.
    pub fn complete(values: JsonMap) -> Self {
        Self::Complete(Output {
            values,
            ..Output::default()
        })
    }

    /// Creates a completion and includes a state mutation when one is present.
    pub fn complete_with(output: Output, state_mutation: Option<StateMutation>) -> Self {
        match state_mutation {
            Some(state_mutation) => Self::CompleteWithState {
                output,
                state_mutation,
            },
            None => Self::Complete(output),
        }
    }

    /// Creates a suspension and includes extension state changes when provided.
    pub fn suspend(
        request: SuspendRequest,
        extension_state: Option<ExtensionStatePatches>,
    ) -> Self {
        match extension_state {
            Some(state_patch) => Self::SuspendWithExtensionState {
                request,
                state_patch,
            },
            None => Self::Suspend(request),
        }
    }

    /// Borrows the output when this outcome completes the activation.
    pub fn as_complete(&self) -> Option<&Output> {
        match self {
            Self::Complete(output) | Self::CompleteWithState { output, .. } => Some(output),
            _ => None,
        }
    }

    /// Extracts the output when this outcome completes the activation.
    pub fn into_complete(self) -> Option<Output> {
        match self {
            Self::Complete(output) | Self::CompleteWithState { output, .. } => Some(output),
            _ => None,
        }
    }

    /// Borrows the suspension request and any accompanying extension state patch.
    pub fn as_suspend(&self) -> Option<(&SuspendRequest, Option<&ExtensionStatePatches>)> {
        match self {
            Self::Suspend(request) => Some((request, None)),
            Self::SuspendWithExtensionState {
                request,
                state_patch,
            } => Some((request, Some(state_patch))),
            _ => None,
        }
    }
}

impl From<Output> for RunOutcome {
    fn from(output: Output) -> Self {
        Self::Complete(output)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::domain::node::ExtensionStatePatch;
    use crate::domain::node::{
        ControlRequest, ExtensionStatePatches, JsonMap, Output, RunOutcome, StateMutation,
        SuspendRequest,
    };
    use crate::domain::state::StateScope;
    use std::time::Duration;

    #[test]
    fn a_suspended_outcome_carries_no_output() {
        // Arrange
        let outcome = RunOutcome::Suspend(SuspendRequest::Timer {
            duration: Duration::from_secs(1),
        });

        // Act
        let borrowed = outcome.as_complete().cloned();
        let owned = outcome.into_complete();

        // Assert
        assert!(borrowed.is_none());
        assert!(owned.is_none());
    }

    #[test]
    fn completing_with_a_state_mutation_selects_the_stateful_variant() {
        // Arrange
        let output = Output::default();
        let mutation = StateMutation {
            scope: StateScope::Execution(ExecutionRef::new("exec", "run").expect("execution")),
            operations: Vec::new(),
            fencing_token: None,
        };

        // Act
        let with_state = RunOutcome::complete_with(output.clone(), Some(mutation));
        let without_state = RunOutcome::complete_with(output, None);

        // Assert
        assert!(matches!(with_state, RunOutcome::CompleteWithState { .. }));
        assert!(matches!(without_state, RunOutcome::Complete(_)));
    }

    #[test]
    fn suspending_with_an_extension_patch_selects_the_stateful_variant() {
        // Arrange
        let request = SuspendRequest::Timer {
            duration: Duration::from_secs(1),
        };
        let patches =
            ExtensionStatePatches::from([("ext".to_string(), ExtensionStatePatch::default())]);

        // Act
        let with_state = RunOutcome::suspend(request.clone(), Some(patches));
        let without_state = RunOutcome::suspend(request, None);

        // Assert
        assert!(matches!(
            with_state,
            RunOutcome::SuspendWithExtensionState { .. }
        ));
        assert!(matches!(without_state, RunOutcome::Suspend(_)));
    }

    #[test]
    fn the_accessors_read_back_the_stateful_variants() {
        // Arrange
        let request = SuspendRequest::Timer {
            duration: Duration::from_secs(1),
        };
        let patches =
            ExtensionStatePatches::from([("ext".to_string(), ExtensionStatePatch::default())]);
        let mutation = StateMutation {
            scope: StateScope::Execution(ExecutionRef::new("exec", "run").expect("execution")),
            operations: Vec::new(),
            fencing_token: None,
        };
        let complete = RunOutcome::complete_with(Output::default(), Some(mutation));
        let suspended = RunOutcome::suspend(request, Some(patches));

        // Act
        let complete_ref = complete.as_complete();
        let suspend_ref = suspended.as_suspend();

        // Assert
        assert!(complete_ref.is_some());
        assert!(suspend_ref.is_some_and(|(_, patch)| patch.is_some()));
    }

    #[test]
    fn a_control_outcome_exposes_neither_a_completion_nor_a_suspension() {
        // Arrange
        let outcome = RunOutcome::Control(ControlRequest::StartTry {
            control_id: "try".into(),
            parent_node: "parent".into(),
            body: Vec::new(),
            compensate: Vec::new(),
            finally: Vec::new(),
        });

        // Act
        let complete = outcome.as_complete();
        let suspend = outcome.as_suspend();

        // Assert
        assert!(complete.is_none());
        assert!(suspend.is_none());
    }

    #[test]
    fn run_outcome_constructors_expose_complete_and_suspend_payloads() {
        // Arrange
        let values = JsonMap::from_iter([("answer".into(), serde_json::json!(42))]);
        let output = Output {
            values: values.clone(),
            ..Output::default()
        };
        let suspend = SuspendRequest::Timer {
            duration: Duration::from_secs(2),
        };

        // Act
        let complete = RunOutcome::complete(values);
        let complete_with = RunOutcome::complete_with(output.clone(), None);
        let suspended = RunOutcome::suspend(suspend.clone(), None);
        let complete_ref = complete.as_complete();
        let suspend_ref = suspended.as_suspend();
        let owned = complete_with.into_complete();

        // Assert
        assert_eq!(
            complete_ref.map(|value| &value.values),
            Some(&output.values)
        );
        assert_eq!(owned.map(|value| value.values), Some(output.values));
        assert!(
            matches!(suspend_ref, Some((SuspendRequest::Timer { duration }, None)) if *duration == Duration::from_secs(2))
        );
        assert!(
            RunOutcome::Control(ControlRequest::StartTry {
                control_id: "try".into(),
                parent_node: "parent".into(),
                body: Vec::new(),
                compensate: Vec::new(),
                finally: Vec::new(),
            })
            .as_complete()
            .is_none()
        );
    }
}

use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkflowState {
    Pending,
    Running,
    Suspended,
    Completed,
    Failed,
    Cancelled,
    TimedOut,
    Compensating,
    Compensated,
}

impl WorkflowState {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            WorkflowState::Completed
                | WorkflowState::Failed
                | WorkflowState::Cancelled
                | WorkflowState::TimedOut
                | WorkflowState::Compensated
        )
    }

    pub fn display_name(&self) -> &'static str {
        match self {
            WorkflowState::Pending => "Pending",
            WorkflowState::Running => "Running",
            WorkflowState::Suspended => "Suspended",
            WorkflowState::Completed => "Completed",
            WorkflowState::Failed => "Failed",
            WorkflowState::Cancelled => "Cancelled",
            WorkflowState::TimedOut => "Timed Out",
            WorkflowState::Compensating => "Compensating",
            WorkflowState::Compensated => "Compensated",
        }
    }
}

impl Display for WorkflowState {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{}", self.display_name())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::WorkflowState;

    #[test]
    fn every_workflow_state_renders_a_display_name() {
        // Arrange
        let states = [
            (WorkflowState::Pending, "Pending"),
            (WorkflowState::Running, "Running"),
            (WorkflowState::Suspended, "Suspended"),
            (WorkflowState::Completed, "Completed"),
            (WorkflowState::Failed, "Failed"),
            (WorkflowState::Cancelled, "Cancelled"),
            (WorkflowState::TimedOut, "Timed Out"),
            (WorkflowState::Compensating, "Compensating"),
            (WorkflowState::Compensated, "Compensated"),
        ];

        // Act
        let names: Vec<&str> = states
            .iter()
            .map(|(state, _)| state.display_name())
            .collect();

        // Assert
        for ((state, expected), actual) in states.iter().zip(names) {
            assert_eq!(actual, *expected);
            assert_eq!(state.to_string(), *expected);
        }
    }

    #[test]
    fn workflow_states_report_terminality_and_display_names() {
        // Arrange
        let terminal = [
            WorkflowState::Completed,
            WorkflowState::Failed,
            WorkflowState::Cancelled,
            WorkflowState::TimedOut,
            WorkflowState::Compensated,
        ];

        // Act
        let non_terminal = [
            WorkflowState::Pending,
            WorkflowState::Running,
            WorkflowState::Suspended,
            WorkflowState::Compensating,
        ];

        // Assert
        assert!(terminal.iter().all(WorkflowState::is_terminal));
        assert!(non_terminal.iter().all(|state| !state.is_terminal()));
        assert_eq!(WorkflowState::TimedOut.to_string(), "Timed Out");
        assert_eq!(WorkflowState::Pending.display_name(), "Pending");
    }
}

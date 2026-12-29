use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeExecutionState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Skipped,
    TimedOut,
    Compensating,
    Compensated,
}

impl NodeExecutionState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Skipped | Self::TimedOut | Self::Compensated
        )
    }

    pub fn executed(self) -> bool {
        matches!(
            self,
            Self::Succeeded
                | Self::Failed
                | Self::TimedOut
                | Self::Compensating
                | Self::Compensated
        )
    }
}

impl Display for NodeExecutionState {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(match self {
            Self::Pending => "Pending",
            Self::Running => "Running",
            Self::Succeeded => "Succeeded",
            Self::Failed => "Failed",
            Self::Skipped => "Skipped",
            Self::TimedOut => "Timed Out",
            Self::Compensating => "Compensating",
            Self::Compensated => "Compensated",
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::NodeExecutionState;

    #[test]
    fn every_node_execution_state_renders_a_display_name() {
        // Arrange
        let states = [
            (NodeExecutionState::Pending, "Pending"),
            (NodeExecutionState::Running, "Running"),
            (NodeExecutionState::Succeeded, "Succeeded"),
            (NodeExecutionState::Failed, "Failed"),
            (NodeExecutionState::Skipped, "Skipped"),
            (NodeExecutionState::TimedOut, "Timed Out"),
            (NodeExecutionState::Compensating, "Compensating"),
            (NodeExecutionState::Compensated, "Compensated"),
        ];

        // Act
        let names: Vec<String> = states.iter().map(|(state, _)| state.to_string()).collect();

        // Assert
        for ((_, expected), actual) in states.iter().zip(names) {
            assert_eq!(actual, *expected);
        }
    }

    #[test]
    fn node_execution_state_reports_terminal_and_executed_semantics() {
        // Arrange
        let states = [
            NodeExecutionState::Pending,
            NodeExecutionState::Running,
            NodeExecutionState::Succeeded,
            NodeExecutionState::Failed,
            NodeExecutionState::Skipped,
            NodeExecutionState::TimedOut,
            NodeExecutionState::Compensating,
            NodeExecutionState::Compensated,
        ];

        // Act
        let terminal = states.iter().filter(|state| state.is_terminal()).count();
        let executed = states.iter().filter(|state| state.executed()).count();

        // Assert
        assert_eq!(terminal, 5);
        assert_eq!(executed, 5);
        assert_eq!(NodeExecutionState::TimedOut.to_string(), "Timed Out");
        assert_eq!(
            serde_json::to_string(&NodeExecutionState::Compensated).unwrap(),
            "\"compensated\""
        );
    }
}

use serde::{Deserialize, Serialize};

use crate::domain::node::Operation;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlNode {
    Mapping,
    End,
    Set,
    Delay,
    WaitEvent,
    WorkflowCall,
    Lock,
    Signal,
    Promise,
    ForEach,
    While,
    Try,
    ContinueAsNew,
    HumanTask,
    Assert,
    Match,
    Batch,
    Patch,
    WaitCallback,
    PublishEvent,
    Stream,
}

impl ControlNode {
    pub const ALL: [Self; 21] = [
        Self::Mapping,
        Self::End,
        Self::Set,
        Self::Delay,
        Self::WaitEvent,
        Self::WorkflowCall,
        Self::Lock,
        Self::Signal,
        Self::Promise,
        Self::ForEach,
        Self::While,
        Self::Try,
        Self::ContinueAsNew,
        Self::HumanTask,
        Self::Assert,
        Self::Match,
        Self::Batch,
        Self::Patch,
        Self::WaitCallback,
        Self::PublishEvent,
        Self::Stream,
    ];

    pub const fn kind(self) -> &'static str {
        match self {
            Self::Mapping => "mapping",
            Self::End => "end",
            Self::Set => "set",
            Self::Delay => "delay",
            Self::WaitEvent => "wait_event",
            Self::WorkflowCall => "workflow_call",
            Self::Lock => "lock",
            Self::Signal => "signal",
            Self::Promise => "promise",
            Self::ForEach => "for_each",
            Self::While => "while",
            Self::Try => "try",
            Self::ContinueAsNew => "continue_as_new",
            Self::HumanTask => "human_task",
            Self::Assert => "assert",
            Self::Match => "match",
            Self::Batch => "batch",
            Self::Patch => "patch",
            Self::WaitCallback => "wait_callback",
            Self::PublishEvent => "publish_event",
            Self::Stream => "stream",
        }
    }

    pub const fn execution_kind(self) -> &'static str {
        match self {
            Self::Mapping => "MAPPING",
            Self::End => "END",
            Self::Set => "SET",
            Self::Delay => "DELAY",
            Self::WaitEvent => "WAIT_EVENT",
            Self::WorkflowCall => "WORKFLOW_CALL",
            Self::Lock => "LOCK",
            Self::Signal => "SIGNAL",
            Self::Promise => "PROMISE",
            Self::ForEach => "FOR_EACH",
            Self::While => "WHILE",
            Self::Try => "TRY",
            Self::ContinueAsNew => "CONTINUE_AS_NEW",
            Self::HumanTask => "HUMAN_TASK",
            Self::Assert => "ASSERT",
            Self::Match => "MATCH",
            Self::Batch => "BATCH",
            Self::Patch => "PATCH",
            Self::WaitCallback => "WAIT_CALLBACK",
            Self::PublishEvent => "PUBLISH_EVENT",
            Self::Stream => "STREAM",
        }
    }

    pub fn from_kind(kind: &str) -> Option<Self> {
        Self::try_from(&Operation::from_kind(kind)).ok()
    }

    pub const fn is_orchestration(self) -> bool {
        matches!(
            self,
            Self::Lock
                | Self::Signal
                | Self::Promise
                | Self::ForEach
                | Self::While
                | Self::Try
                | Self::ContinueAsNew
                | Self::HumanTask
                | Self::Match
                | Self::Batch
                | Self::WaitCallback
                | Self::PublishEvent
                | Self::Stream
        )
    }
}

impl From<ControlNode> for Operation {
    fn from(node: ControlNode) -> Self {
        match node {
            ControlNode::Mapping => Self::Mapping,
            ControlNode::End => Self::End,
            ControlNode::Set => Self::Set,
            ControlNode::Delay => Self::Delay,
            ControlNode::WaitEvent => Self::WaitEvent,
            ControlNode::WorkflowCall => Self::WorkflowCall,
            ControlNode::Lock => Self::Lock,
            ControlNode::Signal => Self::Signal,
            ControlNode::Promise => Self::Promise,
            ControlNode::ForEach => Self::ForEach,
            ControlNode::While => Self::While,
            ControlNode::Try => Self::Try,
            ControlNode::ContinueAsNew => Self::ContinueAsNew,
            ControlNode::HumanTask => Self::HumanTask,
            ControlNode::Assert => Self::Assert,
            ControlNode::Match => Self::Match,
            ControlNode::Batch => Self::Batch,
            ControlNode::Patch => Self::Patch,
            ControlNode::WaitCallback => Self::WaitCallback,
            ControlNode::PublishEvent => Self::PublishEvent,
            ControlNode::Stream => Self::Stream,
        }
    }
}

impl TryFrom<&Operation> for ControlNode {
    type Error = ();

    fn try_from(node_type: &Operation) -> Result<Self, Self::Error> {
        Ok(match node_type {
            Operation::Mapping => Self::Mapping,
            Operation::End => Self::End,
            Operation::Set => Self::Set,
            Operation::Delay => Self::Delay,
            Operation::WaitEvent => Self::WaitEvent,
            Operation::WorkflowCall => Self::WorkflowCall,
            Operation::Lock => Self::Lock,
            Operation::Signal => Self::Signal,
            Operation::Promise => Self::Promise,
            Operation::ForEach => Self::ForEach,
            Operation::While => Self::While,
            Operation::Try => Self::Try,
            Operation::ContinueAsNew => Self::ContinueAsNew,
            Operation::HumanTask => Self::HumanTask,
            Operation::Assert => Self::Assert,
            Operation::Match => Self::Match,
            Operation::Batch => Self::Batch,
            Operation::Patch => Self::Patch,
            Operation::WaitCallback => Self::WaitCallback,
            Operation::PublishEvent => Self::PublishEvent,
            Operation::Stream => Self::Stream,
            Operation::State | Operation::Custom(_) => return Err(()),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{ControlNode, Operation};
    use serde_json::json;
    use std::collections::BTreeSet;

    #[test]
    fn every_control_node_declares_a_distinct_kind_and_execution_kind() {
        // Arrange
        let nodes = ControlNode::ALL;

        // Act
        let kinds: Vec<&str> = nodes.iter().map(|node| node.kind()).collect();
        let execution_kinds: Vec<&str> = nodes.iter().map(|node| node.execution_kind()).collect();

        // Assert
        assert_eq!(nodes.len(), 21);
        assert_eq!(kinds.iter().collect::<BTreeSet<_>>().len(), nodes.len());
        assert_eq!(
            execution_kinds.iter().collect::<BTreeSet<_>>().len(),
            nodes.len()
        );
        for (kind, execution) in kinds.iter().zip(&execution_kinds) {
            assert_eq!(*execution, &kind.to_ascii_uppercase());
        }
    }

    #[test]
    fn every_kind_parses_back_into_its_control_node() {
        // Arrange
        let nodes = ControlNode::ALL;

        // Act
        let parsed: Vec<Option<ControlNode>> = nodes
            .iter()
            .map(|node| ControlNode::from_kind(node.kind()))
            .collect();

        // Assert
        for (node, back) in nodes.iter().zip(parsed) {
            assert_eq!(back, Some(*node));
        }
    }

    #[test]
    fn an_unknown_kind_is_not_a_control_node() {
        // Arrange
        let unknown = "definitely-not-a-node";

        // Act
        let parsed = ControlNode::from_kind(unknown);

        // Assert
        assert!(parsed.is_none());
    }

    #[test]
    fn only_the_orchestration_nodes_report_themselves_as_such() {
        // Arrange
        let orchestration = [
            ControlNode::Lock,
            ControlNode::Signal,
            ControlNode::Promise,
            ControlNode::ForEach,
            ControlNode::While,
            ControlNode::Try,
            ControlNode::ContinueAsNew,
            ControlNode::HumanTask,
            ControlNode::Match,
            ControlNode::Batch,
            ControlNode::WaitCallback,
            ControlNode::PublishEvent,
            ControlNode::Stream,
        ];

        // Act
        let flagged: Vec<ControlNode> = ControlNode::ALL
            .into_iter()
            .filter(|node| node.is_orchestration())
            .collect();

        // Assert
        assert_eq!(flagged, orchestration.to_vec());
    }

    #[test]
    fn a_control_node_converts_to_an_operation_and_back() {
        // Arrange
        let nodes = ControlNode::ALL;

        // Act
        let round_tripped: Vec<Result<ControlNode, ()>> = nodes
            .iter()
            .map(|node| ControlNode::try_from(&Operation::from(*node)))
            .collect();

        // Assert
        for (node, back) in nodes.iter().zip(round_tripped) {
            assert_eq!(back, Ok(*node));
        }
    }

    #[test]
    fn a_state_or_custom_operation_is_not_a_control_node() {
        // Arrange
        let state = Operation::State;
        let custom = Operation::Custom("vendor".into());

        // Act
        let state_result = ControlNode::try_from(&state);
        let custom_result = ControlNode::try_from(&custom);

        // Assert
        assert_eq!(state_result, Err(()));
        assert_eq!(custom_result, Err(()));
    }

    #[test]
    fn a_control_node_round_trips_through_its_snake_case_json_form() {
        // Arrange
        let node = ControlNode::ContinueAsNew;

        // Act
        let encoded = serde_json::to_value(node).expect("serialize");
        let decoded: ControlNode = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded, json!("continue_as_new"));
        assert_eq!(decoded, node);
    }
}

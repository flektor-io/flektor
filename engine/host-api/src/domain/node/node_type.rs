use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::domain::node::{ControlNode, Operation};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum NodeType {
    Control(ControlNode),
    Operator(String),
}

impl NodeType {
    pub fn from_operation(operation: &Operation) -> Self {
        ControlNode::try_from(operation)
            .map(Self::Control)
            .unwrap_or_else(|_| Self::Operator(operation.to_string()))
    }

    pub fn from_kind(kind: impl AsRef<str>) -> Self {
        let kind = kind.as_ref().trim();
        ControlNode::from_kind(kind).map_or_else(|| Self::Operator(kind.to_owned()), Self::Control)
    }

    pub fn kind(&self) -> &str {
        match self {
            Self::Control(node) => node.kind(),
            Self::Operator(kind) => kind,
        }
    }

    pub fn is_control(&self) -> bool {
        matches!(self, Self::Control(_))
    }

    pub fn is_operator(&self) -> bool {
        matches!(self, Self::Operator(_))
    }
}

impl From<Operation> for NodeType {
    fn from(value: Operation) -> Self {
        Self::from_operation(&value)
    }
}

impl Serialize for NodeType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.kind())
    }
}

impl<'de> Deserialize<'de> for NodeType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let kind = String::deserialize(deserializer)?;
        Ok(Self::from_kind(kind))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{NodeType, Operation};

    #[test]
    fn an_operation_without_a_control_node_becomes_an_operator_type() {
        // Arrange
        let custom = Operation::Custom("vendor.thing".into());

        // Act
        let node_type = NodeType::from_operation(&custom);

        // Assert
        assert_eq!(node_type, NodeType::Operator("vendor.thing".into()));
    }

    #[test]
    fn an_operation_converts_into_its_node_type() {
        // Arrange
        let operation = Operation::Mapping;

        // Act
        let node_type = NodeType::from(operation);

        // Assert
        assert_eq!(node_type, NodeType::from_operation(&Operation::Mapping));
    }

    #[test]
    fn node_types_distinguish_control_nodes_from_custom_operators() {
        // Arrange
        let control = NodeType::from_operation(&Operation::End);
        let operator = NodeType::from_kind("CUSTOM.OPERATOR");

        // Act
        let control_json = serde_json::to_value(&control).expect("control");
        let operator_json = serde_json::to_value(&operator).expect("operator");
        let decoded: NodeType =
            serde_json::from_value(serde_json::json!("CUSTOM.OPERATOR")).expect("decoded operator");

        // Assert
        assert!(control.is_control());
        assert!(!control.is_operator());
        assert_eq!(control.kind(), "end");
        assert!(!operator.is_control());
        assert!(operator.is_operator());
        assert_eq!(operator.kind(), "CUSTOM.OPERATOR");
        assert_eq!(control_json, serde_json::json!("end"));
        assert_eq!(operator_json, serde_json::json!("CUSTOM.OPERATOR"));
        assert_eq!(decoded, operator);
    }
}

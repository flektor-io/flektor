use serde_json::{Map, Value};

use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::workflow::graph::{
    ConnectionRequest, ConnectionResult, ROOT_NODE, RulesForKind,
};
use crate::domain::workflow::{Edge, EdgeOutcome, Endpoint, NodeRef, WorkflowDocument};

impl WorkflowDocument {
    pub fn add_node(&self, node: NodeDefinition) -> Result<WorkflowDocument, CoreError> {
        if node.id.trim().is_empty() {
            return Err(CoreError::Message {
                message: "node name is required".into(),
            });
        }
        if self.node(&node.id).is_some() {
            return Err(CoreError::Message {
                message: format!("node \"{}\" already exists", node.id),
            });
        }
        let mut next = self.clone();
        next.nodes.push(node);
        Ok(next)
    }

    pub fn remove_node(&self, name: &str) -> Result<WorkflowDocument, CoreError> {
        let mut next = self.clone();
        let before = next.nodes.len();
        next.nodes.retain(|node| node.id != name);
        if next.nodes.len() == before {
            return Err(CoreError::Message {
                message: format!("node \"{name}\" was not found"),
            });
        }
        Ok(next)
    }

    pub fn add_node_with(
        &self,
        name: &str,
        node_type: Operation,
        input: Option<Map<String, Value>>,
    ) -> Result<WorkflowDocument, CoreError> {
        let name = name.trim();
        if name.is_empty() {
            return Err(CoreError::Message {
                message: "node name is required".into(),
            });
        }
        if self.nodes.iter().any(|node| node.id == name) {
            return Err(CoreError::Message {
                message: format!("node \"{name}\" already exists"),
            });
        }
        let mut next = self.clone();
        let is_entry = next.workflow.entry.is_empty();
        next.nodes.push(NodeDefinition {
            id: name.into(),
            operation: node_type,
            input: input.unwrap_or_default(),
            ..Default::default()
        });
        if is_entry {
            next.workflow.entry.push(name.to_string());
        }
        Ok(next)
    }

    pub fn update_node_config(
        &self,
        node_id: &str,
        input: Map<String, Value>,
    ) -> Result<WorkflowDocument, CoreError> {
        let mut next = self.clone();
        let node = next
            .nodes
            .iter_mut()
            .find(|node| node.id == node_id)
            .ok_or_else(|| CoreError::Message {
                message: format!("node \"{node_id}\" was not found"),
            })?;
        node.input = input;
        Ok(next)
    }

    pub fn connect_nodes(
        &self,
        source: &str,
        target: &str,
        handle: &str,
        matcher: Option<Map<String, Value>>,
        rules_for_kind: RulesForKind<'_>,
    ) -> Result<WorkflowDocument, CoreError> {
        let source = if source.trim().is_empty() || source.trim() == "start" {
            ROOT_NODE
        } else {
            source.trim()
        };
        let target = target.trim();
        let target_node = self.node(target).ok_or_else(|| CoreError::Message {
            message: format!("node \"{target}\" was not found"),
        })?;
        let source_kind = if source == ROOT_NODE {
            ROOT_NODE.to_string()
        } else {
            self.node(source)
                .ok_or_else(|| CoreError::Message {
                    message: format!("node \"{source}\" was not found", source = "<redacted>"),
                })?
                .execution_kind()
                .into_owned()
        };
        let connection = ConnectionResult::validate_connection(
            &ConnectionRequest {
                source_kind,
                target_kind: target_node.execution_kind().into_owned(),
                source_handle: handle.into(),
                edge_kind: "trigger".into(),
            },
            rules_for_kind,
        );
        if !connection.allowed {
            return Err(CoreError::Message {
                message: format!("connection not allowed: {}", "<redacted>"),
            });
        }
        let mut next = self.clone();
        if source == ROOT_NODE {
            if !next.workflow.entry.iter().any(|entry| entry == target) {
                next.workflow.entry.push(target.to_string());
            }
            return Ok(next);
        }
        next.edges.push(Edge {
            from: Endpoint::Node(source.to_string()),
            to: Endpoint::Reference(NodeRef {
                node: target.to_string(),
                on: None,
                when: None,
                weight: None,
            }),
            on: Some(outcome_from_handle(handle)),
            when: matcher.filter(|map| !map.is_empty()),
            error: None,
        });
        Ok(next)
    }

    pub fn disconnect_edge(
        &self,
        target: &str,
        source: &str,
        handle: &str,
        edge_index: usize,
    ) -> Result<WorkflowDocument, CoreError> {
        if self.node(target).is_none() {
            return Err(CoreError::Message {
                message: format!("node \"{target}\" was not found"),
            });
        }
        let edge = self
            .edges
            .get(edge_index)
            .ok_or_else(|| CoreError::Message {
                message: format!("edge index {edge_index} out of range"),
            })?;
        let expected_source = source.trim();
        let actual_source = endpoint_name(&edge.from).unwrap_or_default();
        let actual_target = endpoint_name(&edge.to).unwrap_or_default();
        if actual_target != target
            || (!expected_source.is_empty() && normalize_source(expected_source) != actual_source)
        {
            return Err(CoreError::Message {
                message: format!("edge at index {edge_index} does not match source or target"),
            });
        }
        if !handle.trim().is_empty()
            && edge.on.unwrap_or(EdgeOutcome::Succeeded) != outcome_from_handle(handle)
        {
            return Err(CoreError::Message {
                message: format!("edge at index {edge_index} does not match handle"),
            });
        }
        let mut next = self.clone();
        next.edges.remove(edge_index);
        Ok(next)
    }

    pub fn update_edge_condition(
        &self,
        target: &str,
        edge_index: usize,
        matcher: Option<Map<String, Value>>,
    ) -> Result<WorkflowDocument, CoreError> {
        let mut next = self.clone();
        let edge = next
            .edges
            .get_mut(edge_index)
            .ok_or_else(|| CoreError::Message {
                message: format!("edge index {edge_index} out of range"),
            })?;
        if endpoint_name(&edge.to) != Some(target) {
            return Err(CoreError::Message {
                message: format!("edge at index {edge_index} does not target \"{target}\""),
            });
        }
        edge.when = matcher.filter(|map| !map.is_empty());
        Ok(next)
    }
}

fn endpoint_name(endpoint: &Endpoint) -> Option<&str> {
    match endpoint {
        Endpoint::Node(name) | Endpoint::Reference(NodeRef { node: name, .. }) => Some(name),
        Endpoint::All(_) | Endpoint::Any(_) => None,
    }
}

fn outcome_from_handle(handle: &str) -> EdgeOutcome {
    match handle.trim().to_ascii_lowercase().as_str() {
        "failed" => EdgeOutcome::Failed,
        "skipped" => EdgeOutcome::Skipped,
        "timed_out" => EdgeOutcome::TimedOut,
        _ => EdgeOutcome::Succeeded,
    }
}

fn normalize_source(source: &str) -> &str {
    if source == "start" { ROOT_NODE } else { source }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        CoreError, NodeDefinition, Operation, ROOT_NODE, Value, WorkflowDocument,
    };
    use crate::domain::workflow::{Endpoint, Workflow};
    use serde_json::{Map, json};

    fn rules(_: &str) -> Option<Value> {
        Some(json!({
            "role": "task",
            "inputs": {"min": 1},
            "handles": {"succeeded": {}, "failed": {}, "skipped": {}}
        }))
    }

    fn document() -> WorkflowDocument {
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "orders".into(),
                entry: vec!["source".into()],
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "source".into(),
                operation: Operation::Mapping,
                ..Default::default()
            }],
        )
    }

    fn connected_document() -> WorkflowDocument {
        document()
            .add_node_with("target", Operation::Mapping, None)
            .expect("target")
            .connect_nodes("source", "target", "succeeded", None, &rules)
            .expect("edge")
    }

    #[test]
    fn root_connections_are_entry_membership_and_are_idempotent() {
        let document = document();
        let first = document
            .connect_nodes("start", "source", "succeeded", None, &rules)
            .expect("root edge");
        let second = first
            .connect_nodes(ROOT_NODE, "source", "succeeded", None, &rules)
            .expect("root edge");
        assert_eq!(second.workflow.entry, ["source"]);
        assert!(second.edges.is_empty());
    }

    #[test]
    fn connecting_appends_an_authored_edge() {
        let document = connected_document();
        assert_eq!(document.edges.len(), 1);
        assert_eq!(document.edges[0].from, Endpoint::node("source"));
        assert_eq!(document.edges[0].to.node_name(), Some("target"));
    }

    #[test]
    fn edge_condition_is_updated_without_mutating_nodes() {
        let document = connected_document();
        let matcher = Map::from_iter([(String::from("status"), json!("ok"))]);
        let updated = document
            .update_edge_condition("target", 0, Some(matcher.clone()))
            .expect("condition");
        assert_eq!(updated.edges[0].when, Some(matcher));
        assert!(updated.nodes.iter().all(|node| {
            serde_json::to_value(node)
                .expect("node")
                .get("triggers")
                .is_none()
        }));
    }

    #[test]
    fn disconnect_removes_only_the_requested_edge() {
        let document = connected_document()
            .add_node_with("other", Operation::Mapping, None)
            .expect("other")
            .connect_nodes("source", "other", "failed", None, &rules)
            .expect("second edge");
        let next = document
            .disconnect_edge("target", "source", "succeeded", 0)
            .expect("disconnect");
        assert_eq!(next.edges.len(), 1);
        assert_eq!(next.edges[0].to.node_name(), Some("other"));
    }

    #[test]
    fn disconnect_rejects_a_mismatched_edge_identity() {
        let document = connected_document();
        assert!(
            document
                .disconnect_edge("target", "wrong", "succeeded", 0)
                .is_err()
        );
        assert!(
            document
                .disconnect_edge("target", "source", "failed", 0)
                .is_err()
        );
        assert!(matches!(
            document.update_edge_condition("target", 3, None),
            Err(CoreError::Message { .. })
        ));
    }

    #[test]
    fn adding_and_removing_nodes_preserves_the_document_edge_store() {
        let document = document();
        let input = Map::from_iter([(String::from("value"), json!(1))]);
        let added = document
            .add_node_with("target", Operation::Mapping, Some(input.clone()))
            .expect("node");
        assert_eq!(added.node("target").expect("target").input, input);
        assert!(
            added
                .remove_node("source")
                .expect("remove")
                .node("source")
                .is_none()
        );
        assert!(document.add_node(NodeDefinition::default()).is_err());
    }
}

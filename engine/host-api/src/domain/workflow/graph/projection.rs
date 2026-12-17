use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::{BTreeMap, BTreeSet};

use crate::domain::node::{NodeDefinition, Operation, ReadinessFormula};
use crate::domain::workflow::{WorkflowDocument, desugar};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeMeta {
    pub category: String,
    pub label: String,
}

pub type MetaForKind<'a> = &'a dyn Fn(&str) -> Option<NodeMeta>;

const INPUT_HANDLE: &str = "input";

pub const SCHEMA_VERSION: SchemaVersion = SchemaVersion { major: 2, minor: 0 };

const CAPABILITIES: &[&str] = &["handles", "edge-kind", "stable-edge-id", "root-flag"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaVersion {
    pub major: u32,
    pub minor: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HandleDirection {
    Input,
    Output,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeHandle {
    pub id: String,
    pub direction: HandleDirection,
    pub semantic: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EdgeKind {
    Trigger,
    Fallback,
    Compensation,
}

impl EdgeKind {
    fn source_handle(self) -> &'static str {
        match self {
            Self::Trigger => "succeeded",
            Self::Fallback => "failed",
            Self::Compensation => "compensation",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphNode {
    pub id: String,
    pub is_root: bool,
    pub node_id: String,
    pub operation: String,
    pub operator_kind: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub category: String,
    pub handles: Vec<NodeHandle>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphEdge {
    pub id: String,
    pub source: String,
    pub target: String,
    pub source_handle: String,
    pub target_handle: String,
    pub kind: EdgeKind,
    pub status: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<Map<String, Value>>,
    pub editable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphProjection {
    pub schema_version: SchemaVersion,
    pub capabilities: Vec<String>,
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
}

impl Default for GraphProjection {
    fn default() -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            capabilities: CAPABILITIES.iter().map(|c| (*c).to_string()).collect(),
            nodes: Vec::new(),
            edges: Vec::new(),
        }
    }
}

impl GraphProjection {
    pub fn from_document(document: &WorkflowDocument) -> Self {
        Self::project(document)
    }

    pub fn project(document: &WorkflowDocument) -> Self {
        Self::project_with(document, None)
    }

    pub fn project_with(
        document: &WorkflowDocument,
        meta_for_kind: Option<MetaForKind<'_>>,
    ) -> Self {
        let readiness = desugar(&document.edges);
        let drafts = GraphProjection::collect_edges(document, &readiness);
        let entry_ids: BTreeSet<&str> =
            document.workflow.entry.iter().map(String::as_str).collect();

        let mut used_outputs: BTreeMap<&str, BTreeSet<&'static str>> = BTreeMap::new();
        for draft in &drafts {
            used_outputs
                .entry(draft.source.as_str())
                .or_default()
                .insert(draft.kind.source_handle());
        }

        let mut nodes = document
            .nodes
            .iter()
            .map(|node| {
                let id = Self::node_id(&node.id);
                let extra = used_outputs.get(id.as_str());
                GraphProjection::node_for(
                    node,
                    extra,
                    meta_for_kind,
                    entry_ids.contains(node.id.as_str()),
                    readiness.contains_key(&node.id),
                )
            })
            .collect::<Vec<_>>();
        nodes.sort_by(|left, right| left.id.cmp(&right.id));

        Self {
            schema_version: SCHEMA_VERSION,
            capabilities: CAPABILITIES.iter().map(|c| (*c).to_string()).collect(),
            nodes,
            edges: GraphProjection::finish_edges(drafts),
        }
    }

    pub fn node_id(name: &str) -> String {
        format!("node:{name}")
    }
}

struct EdgeDraft {
    trigger_id: String,
    source: String,
    target: String,
    kind: EdgeKind,
    status: String,
    label: String,
    condition: Option<Map<String, Value>>,
}

type EdgeLeaf = (String, String, Option<Map<String, Value>>);

impl GraphProjection {
    fn collect_edges(
        document: &WorkflowDocument,
        readiness: &CollectionsBTreeMap<String, ReadinessFormula>,
    ) -> Vec<EdgeDraft> {
        let mut drafts = Vec::new();
        for node in &document.nodes {
            let Some(formula) = readiness.get(&node.id) else {
                continue;
            };
            if node.id.is_empty() {
                continue;
            }
            let target = GraphProjection::node_id(&node.id);

            let mut leaves: Vec<EdgeLeaf> = Vec::new();
            formula.for_each_leaf_with_id(&mut |id, event, predicate| {
                leaves.push((id.to_string(), event.to_string(), predicate.cloned()));
            });

            for (trigger_id, event, condition) in leaves {
                let Some((source_name, status)) = GraphProjection::split_node_event(&event) else {
                    continue;
                };
                if source_name.is_empty() {
                    continue;
                }
                let kind = GraphProjection::edge_kind(&status);
                drafts.push(EdgeDraft {
                    trigger_id,
                    source: GraphProjection::node_id(&source_name),
                    target: target.clone(),
                    kind,
                    status,
                    label: event,
                    condition: condition.filter(|predicate| !predicate.is_empty()),
                });
            }
        }
        drafts
    }

    fn finish_edges(mut drafts: Vec<EdgeDraft>) -> Vec<GraphEdge> {
        drafts.sort_by(|left, right| {
            left.source
                .cmp(&right.source)
                .then(left.target.cmp(&right.target))
                .then(left.kind.cmp(&right.kind))
                .then(left.trigger_id.cmp(&right.trigger_id))
        });

        drafts
            .into_iter()
            .map(|draft| GraphEdge {
                id: draft.trigger_id,
                source_handle: draft.kind.source_handle().to_string(),
                target_handle: INPUT_HANDLE.to_string(),
                source: draft.source,
                target: draft.target,
                kind: draft.kind,
                status: draft.status,
                label: draft.label,
                condition: draft.condition,
                editable: true,
            })
            .collect()
    }

    fn node_for(
        node: &NodeDefinition,
        used_outputs: Option<&BTreeSet<&'static str>>,
        meta_for_kind: Option<MetaForKind<'_>>,
        is_root: bool,
        has_readiness: bool,
    ) -> GraphNode {
        let mut output_handles = BTreeSet::new();
        if has_readiness {
            output_handles.insert("succeeded".to_string());
        }
        output_handles.insert("failed".to_string());
        if node.compensate_with().is_some() {
            output_handles.insert("compensation".to_string());
        }
        if let Some(used) = used_outputs {
            output_handles.extend(used.iter().map(|handle| (*handle).to_string()));
        }
        let mut handles = vec![NodeHandle {
            id: INPUT_HANDLE.into(),
            direction: HandleDirection::Input,
            semantic: INPUT_HANDLE.into(),
        }];
        handles.extend(output_handles.into_iter().map(|id| NodeHandle {
            semantic: id.clone(),
            id,
            direction: HandleDirection::Output,
        }));

        let operator_kind = node.execution_kind().into_owned();
        let meta = meta_for_kind
            .and_then(|lookup| lookup(&operator_kind))
            .unwrap_or_default();

        let node_type = GraphProjection::operation_name(&node.operation);
        let label = if !meta.label.is_empty() {
            meta.label
        } else if node.id.is_empty() {
            node_type.clone()
        } else {
            node.id.clone()
        };

        GraphNode {
            id: GraphProjection::node_id(&node.id),
            is_root,
            node_id: node.id.clone(),
            operation: node_type,
            operator_kind,
            label,
            category: meta.category,
            handles,
        }
    }

    fn operation_name(node_type: &Operation) -> String {
        match node_type {
            Operation::Custom(value) => value.trim().to_ascii_uppercase(),
            _ => node_type.to_string(),
        }
    }

    fn split_node_event(event: &str) -> Option<(String, String)> {
        event
            .strip_prefix("node.")
            .and_then(|rest| rest.rsplit_once('.'))
            .map(|(name, status)| (name.to_string(), status.to_string()))
    }

    fn edge_kind(status: &str) -> EdgeKind {
        match status {
            "failed" | "timed_out" => EdgeKind::Fallback,
            "compensating" | "compensated" => EdgeKind::Compensation,
            _ => EdgeKind::Trigger,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::{
        EdgeKind, GraphProjection, HandleDirection, NodeDefinition, NodeMeta, Operation,
        SCHEMA_VERSION, WorkflowDocument,
    };
    use serde_json::json;

    use crate::domain::node::NodePolicies;
    use crate::domain::workflow::Endpoint;

    fn document() -> WorkflowDocument {
        WorkflowDocument::from_test_value(json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "mapping"},
                {"id": "next", "operation": "mapping"}
            ],
            "edges": [{"from": "start", "to": "next"}]
        }))
    }

    #[test]
    fn a_trigger_without_a_source_name_draws_no_edge() {
        // Arrange
        let mut document = document();
        document.edges[0].from = Endpoint::node("");

        // Act
        let projection = GraphProjection::project(&document);

        // Assert
        assert!(projection.edges.is_empty());
    }

    #[test]
    fn the_default_projection_declares_the_schema_version_and_capabilities() {
        // Arrange
        let projection = GraphProjection::default();

        // Act
        let capabilities = projection.capabilities.clone();

        // Assert
        assert_eq!(projection.schema_version, SCHEMA_VERSION);
        assert_eq!(SCHEMA_VERSION.major, 2);
        assert_eq!(SCHEMA_VERSION.minor, 0);
        assert_eq!(
            capabilities,
            vec!["handles", "edge-kind", "stable-edge-id", "root-flag"]
        );
        assert!(projection.nodes.is_empty());
        assert!(projection.edges.is_empty());
    }

    #[test]
    fn a_document_projects_its_nodes_sorted_by_identifier() {
        // Arrange
        let document = document();

        // Act
        let projection = GraphProjection::from_document(&document);

        // Assert
        let ids: Vec<&str> = projection
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect();
        assert_eq!(ids, vec!["node:next", "node:start"]);
        assert_eq!(projection.nodes[1].node_id, "start");
        assert!(projection.nodes[1].is_root);
        assert!(!projection.nodes[0].is_root);
    }

    #[test]
    fn a_trigger_becomes_an_editable_edge_between_the_two_nodes() {
        // Arrange
        let document = document();

        // Act
        let projection = GraphProjection::project(&document);

        // Assert
        assert_eq!(projection.edges.len(), 1);
        let edge = &projection.edges[0];
        assert_eq!(edge.id, "trigger:edge:0:from:to");
        assert_eq!(edge.source, "node:start");
        assert_eq!(edge.target, "node:next");
        assert_eq!(edge.source_handle, "succeeded");
        assert_eq!(edge.target_handle, "input");
        assert_eq!(edge.kind, EdgeKind::Trigger);
        assert_eq!(edge.status, "succeeded");
        assert!(edge.editable);
        assert!(edge.condition.is_none());
    }

    #[test]
    fn the_edge_kind_follows_the_event_status() {
        // Arrange
        let statuses = [
            ("finished", EdgeKind::Trigger),
            ("failed", EdgeKind::Fallback),
            ("timed_out", EdgeKind::Fallback),
            ("compensating", EdgeKind::Compensation),
            ("compensated", EdgeKind::Compensation),
        ];

        // Act
        let kinds: Vec<EdgeKind> = statuses
            .iter()
            .map(|(status, _)| GraphProjection::edge_kind(status))
            .collect();

        // Assert
        for ((_, expected), actual) in statuses.iter().zip(kinds) {
            assert_eq!(&actual, expected);
        }
    }

    #[test]
    fn each_edge_kind_declares_its_source_handle() {
        // Arrange
        let kinds = [
            EdgeKind::Trigger,
            EdgeKind::Fallback,
            EdgeKind::Compensation,
        ];

        // Act
        let handles: Vec<&str> = kinds.iter().map(|kind| kind.source_handle()).collect();

        // Assert
        assert_eq!(handles, vec!["succeeded", "failed", "compensation"]);
    }

    #[test]
    fn split_node_event_reads_the_source_and_status_of_a_node_event() {
        // Arrange
        let node_event = "node.start.finished";
        let other = "workflow.started";

        // Act
        let parsed = GraphProjection::split_node_event(node_event);
        let ignored = GraphProjection::split_node_event(other);

        // Assert
        assert_eq!(parsed, Some(("start".to_string(), "finished".to_string())));
        assert!(ignored.is_none());
    }

    #[test]
    fn a_trigger_on_an_event_that_is_not_a_node_event_produces_no_edge() {
        // Arrange
        let document = WorkflowDocument::from_test_value(json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [{"id": "start", "operation": "mapping"}]
        }));

        // Act
        let projection = GraphProjection::project(&document);

        // Assert
        assert!(projection.edges.is_empty());
    }

    #[test]
    fn a_trigger_predicate_becomes_the_edge_condition_unless_it_is_empty() {
        // Arrange
        let mut document = document();
        document.edges[0].when = Some(JsonMap::from_iter([("k".to_string(), json!(1))]));
        let mut empty = document.clone();
        empty.edges[0].when = Some(JsonMap::new());

        // Act
        let with_condition = GraphProjection::project(&document);
        let without_condition = GraphProjection::project(&empty);

        // Assert
        assert!(with_condition.edges[0].condition.is_some());
        assert!(without_condition.edges[0].condition.is_none());
    }

    #[test]
    fn a_node_always_declares_an_input_handle_and_a_failed_output() {
        // Arrange
        let document = document();

        // Act
        let projection = GraphProjection::project(&document);

        // Assert
        let start = projection
            .nodes
            .iter()
            .find(|node| node.node_id == "start")
            .expect("start node");
        let handles: Vec<&str> = start
            .handles
            .iter()
            .map(|handle| handle.id.as_str())
            .collect();
        assert_eq!(handles[0], "input");
        assert_eq!(start.handles[0].direction, HandleDirection::Input);
        assert!(handles.contains(&"failed"));
        assert!(handles.contains(&"succeeded"));
    }

    #[test]
    fn a_node_with_a_compensation_declares_a_compensation_handle() {
        // Arrange
        let node = NodeDefinition {
            id: "step".into(),
            policies: NodePolicies {
                compensate_with: Some("undo".into()),
                ..NodePolicies::default()
            },
            ..NodeDefinition::default()
        };

        // Act
        let projected = GraphProjection::node_for(&node, None, None, false, false);

        // Assert
        let handles: Vec<&str> = projected
            .handles
            .iter()
            .map(|handle| handle.id.as_str())
            .collect();
        assert!(handles.contains(&"compensation"));
    }

    #[test]
    fn a_node_takes_its_label_and_category_from_the_metadata_lookup() {
        // Arrange
        let document = document();
        let lookup = |_kind: &str| {
            Some(NodeMeta {
                category: "data".into(),
                label: "Etiqueta".into(),
            })
        };

        // Act
        let projection = GraphProjection::project_with(&document, Some(&lookup));

        // Assert
        assert!(projection.nodes.iter().all(|node| node.label == "Etiqueta"));
        assert!(projection.nodes.iter().all(|node| node.category == "data"));
    }

    #[test]
    fn a_node_without_metadata_falls_back_to_its_identifier() {
        // Arrange
        let node = NodeDefinition {
            id: "step".into(),
            ..NodeDefinition::default()
        };
        let unnamed = NodeDefinition::default();

        // Act
        let named = GraphProjection::node_for(&node, None, None, false, false);
        let anonymous = GraphProjection::node_for(&unnamed, None, None, false, false);

        // Assert
        assert_eq!(named.label, "step");
        assert_eq!(anonymous.label, anonymous.operation);
        assert!(named.category.is_empty());
    }

    #[test]
    fn a_custom_operation_name_is_reported_in_upper_case() {
        // Arrange
        let custom = Operation::Custom("  http.request  ".into());
        let builtin = Operation::Mapping;

        // Act
        let custom_name = GraphProjection::operation_name(&custom);
        let builtin_name = GraphProjection::operation_name(&builtin);

        // Assert
        assert_eq!(custom_name, "HTTP.REQUEST");
        assert_eq!(builtin_name, builtin.to_string());
    }

    #[test]
    fn a_node_with_an_empty_identifier_contributes_no_edges() {
        // Arrange
        let mut document = document();
        document.nodes[1].id = String::new();

        // Act
        let projection = GraphProjection::project(&document);

        // Assert
        assert!(projection.edges.is_empty());
    }

    #[test]
    fn edges_are_ordered_by_source_target_kind_and_trigger_id() {
        // Arrange
        let document = WorkflowDocument::from_test_value(json!({
            "workflow": {"id": "orders", "entry": ["a"]},
            "nodes": [
                {"id": "a", "operation": "mapping"},
                {"id": "b", "operation": "mapping"},
                {"id": "c", "operation": "mapping"}
            ],
            "edges": [{"from": {"any": ["b", "a"]}, "to": "c"}]
        }));

        // Act
        let projection = GraphProjection::project(&document);

        // Assert
        let sources: Vec<&str> = projection
            .edges
            .iter()
            .map(|edge| edge.source.as_str())
            .collect();
        assert_eq!(sources, vec!["node:a", "node:b"]);
    }

    #[test]
    fn the_projection_round_trips_through_camel_case_json() {
        // Arrange
        let projection = GraphProjection::project(&document());

        // Act
        let encoded = serde_json::to_value(&projection).expect("serialize");
        let decoded: GraphProjection = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded["schemaVersion"], json!({"major": 2, "minor": 0}));
        assert_eq!(decoded, projection);
    }

    #[test]
    fn a_node_identifier_is_prefixed_so_it_never_collides_with_a_handle() {
        // Arrange
        let name = "start";

        // Act
        let id = GraphProjection::node_id(name);

        // Assert
        assert_eq!(id, "node:start");
    }
}

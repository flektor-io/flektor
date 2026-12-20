use std::collections::{BTreeMap, BTreeSet};

use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::operators::OperatorCatalog;

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::workflow::WorkflowDocument;
use crate::validate::authoring::{IncrementalValidationResult, IncrementalValidator};

pub const COLLABORATION_SCHEMA_VERSION: u32 = 2;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum DocumentOperationKind {
    AddNode {
        name: String,
        node_type: String,
        #[serde(default)]
        input: Map<String, Value>,
    },
    RemoveNode {
        name: String,
    },
    UpdateInput {
        name: String,
        input: Map<String, Value>,
    },
    Connect {
        source: String,
        target: String,
        #[serde(default)]
        handle: String,
        #[serde(default)]
        matcher: Option<Map<String, Value>>,
    },
    Disconnect {
        source: String,
        target: String,
        #[serde(default)]
        handle: String,
        #[serde(default)]
        edge_index: usize,
    },
}

impl<'de> Deserialize<'de> for DocumentOperationKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", tag = "type")]
        enum Kind {
            AddNode {
                name: String,
                node_type: String,
                #[serde(default)]
                input: Map<String, Value>,
            },
            RemoveNode {
                name: String,
            },
            UpdateInput {
                name: String,
                input: Map<String, Value>,
            },
            Connect {
                source: String,
                target: String,
                #[serde(default)]
                handle: String,
                #[serde(default)]
                matcher: Option<Map<String, Value>>,
            },
            Disconnect {
                source: String,
                target: String,
                #[serde(default)]
                handle: String,
                #[serde(default)]
                edge_index: usize,
            },
        }

        let value = Value::deserialize(deserializer)?;
        if value.as_object().is_some_and(|object| {
            object.contains_key("ruleIndex") || object.contains_key("rule_index")
        }) {
            return Err(DeError::custom("rule_index was removed; use edgeIndex"));
        }
        let kind: Kind = serde_json::from_value(value).map_err(DeError::custom)?;
        Ok(match kind {
            Kind::AddNode {
                name,
                node_type,
                input,
            } => Self::AddNode {
                name,
                node_type,
                input,
            },
            Kind::RemoveNode { name } => Self::RemoveNode { name },
            Kind::UpdateInput { name, input } => Self::UpdateInput { name, input },
            Kind::Connect {
                source,
                target,
                handle,
                matcher,
            } => Self::Connect {
                source,
                target,
                handle,
                matcher,
            },
            Kind::Disconnect {
                source,
                target,
                handle,
                edge_index,
            } => Self::Disconnect {
                source,
                target,
                handle,
                edge_index,
            },
        })
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocumentOperation {
    pub operation_id: String,
    pub actor_id: String,
    pub sequence: u64,
    pub parent_revision: u64,
    pub kind: DocumentOperationKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum MergeConflictKind {
    DuplicateOperation,
    ParentMismatch,
    SamePath,
    ApplicationError,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeConflict {
    pub operation_id: String,
    pub path: String,
    pub kind: MergeConflictKind,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CollaborativeDocument {
    pub schema_version: u32,
    pub revision: u64,
    pub document: WorkflowDocument,
    pub applied_operation_ids: Vec<String>,
    pub conflicts: Vec<MergeConflict>,
    pub validation: IncrementalValidationResult,
}

pub struct CollaborativeMerger;

impl CollaborativeMerger {
    pub fn apply(
        base: &WorkflowDocument,
        base_revision: u64,
        operations: &[DocumentOperation],
        registry: &dyn OperatorRegistry,
    ) -> Result<CollaborativeDocument, CoreError> {
        let mut ordered = operations.to_vec();
        ordered.sort_by(|left, right| left.operation_id.cmp(&right.operation_id));
        let mut document = base.clone();
        let mut applied = Vec::new();
        let mut conflicts = Vec::new();
        let mut seen = BTreeSet::new();
        let mut paths = BTreeMap::<String, String>::new();
        for operation in ordered {
            if operation.operation_id.trim().is_empty() || operation.actor_id.trim().is_empty() {
                conflicts.push(Self::conflict(
                    &operation,
                    Self::operation_path(&operation.kind),
                    MergeConflictKind::ApplicationError,
                    "operation and actor IDs are required",
                ));
                continue;
            }
            if !seen.insert(operation.operation_id.clone()) {
                conflicts.push(Self::conflict(
                    &operation,
                    Self::operation_path(&operation.kind),
                    MergeConflictKind::DuplicateOperation,
                    "operation was supplied more than once",
                ));
                continue;
            }
            if operation.parent_revision > base_revision {
                conflicts.push(Self::conflict(
                    &operation,
                    Self::operation_path(&operation.kind),
                    MergeConflictKind::ParentMismatch,
                    "operation parent revision is newer than the merge base",
                ));
                continue;
            }
            let path = Self::operation_path(&operation.kind);
            if let Some(previous) = paths.get(&path) {
                conflicts.push(Self::conflict(
                    &operation,
                    path,
                    MergeConflictKind::SamePath,
                    format!("conflicts with operation {previous}"),
                ));
                continue;
            }
            match Self::apply_one(&document, &operation.kind, registry) {
                Ok(next) => {
                    document = next;
                    paths.insert(path, operation.operation_id.clone());
                    applied.push(operation.operation_id);
                }
                Err(error) => conflicts.push(Self::conflict(
                    &operation,
                    path,
                    MergeConflictKind::ApplicationError,
                    error.to_string(),
                )),
            }
        }
        conflicts.sort_by(|left, right| left.operation_id.cmp(&right.operation_id));
        let validation =
            IncrementalValidator::validate(base, &document, registry).map_err(CoreError::from)?;
        Ok(CollaborativeDocument {
            schema_version: COLLABORATION_SCHEMA_VERSION,
            revision: base_revision + applied.len() as u64,
            document,
            applied_operation_ids: applied,
            conflicts,
            validation,
        })
    }
}

impl CollaborativeMerger {
    fn apply_one(
        document: &WorkflowDocument,
        kind: &DocumentOperationKind,
        registry: &dyn OperatorRegistry,
    ) -> Result<WorkflowDocument, CoreError> {
        match kind {
            DocumentOperationKind::AddNode {
                name,
                node_type,
                input,
            } => document.add_node(NodeDefinition {
                id: name.clone(),
                operation: Self::parse_operation(node_type),
                input: input.clone(),
                ..Default::default()
            }),
            DocumentOperationKind::RemoveNode { name } => document.remove_node(name),
            DocumentOperationKind::UpdateInput { name, input } => {
                document.update_node_config(name, input.clone())
            }
            DocumentOperationKind::Connect {
                source,
                target,
                handle,
                matcher,
            } => document.connect_nodes(source, target, handle, matcher.clone(), &|kind| {
                OperatorCatalog::new(registry)
                    .graph_rules(kind)
                    .map(|descriptor| Value::Object(descriptor.graph_rules.clone()))
            }),
            DocumentOperationKind::Disconnect {
                source,
                target,
                handle,
                edge_index,
            } => document.disconnect_edge(target, source, handle, *edge_index),
        }
    }
}

impl CollaborativeMerger {
    fn parse_operation(raw: &str) -> Operation {
        serde_json::from_value(Value::String(raw.to_string()))
            .unwrap_or_else(|_| Operation::Custom(raw.to_string()))
    }

    fn operation_path(kind: &DocumentOperationKind) -> String {
        match kind {
            DocumentOperationKind::AddNode { name, .. }
            | DocumentOperationKind::RemoveNode { name }
            | DocumentOperationKind::UpdateInput { name, .. } => format!("nodes.{name}"),
            DocumentOperationKind::Connect { target, .. } => format!("edges -> nodes.{target}"),
            DocumentOperationKind::Disconnect { edge_index, .. } => {
                format!("edges[{edge_index}]")
            }
        }
    }

    fn conflict(
        operation: &DocumentOperation,
        path: String,
        kind: MergeConflictKind,
        message: impl Into<String>,
    ) -> MergeConflict {
        MergeConflict {
            operation_id: operation.operation_id.clone(),
            path,
            kind,
            message: message.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::BuiltinRegistry;
    use crate::domain::workflow::WorkflowDocument;
    use crate::validate::collaboration::{
        COLLABORATION_SCHEMA_VERSION, CollaborativeMerger, DocumentOperation,
        DocumentOperationKind, MergeConflictKind,
    };

    use serde_json::json;

    fn base() -> WorkflowDocument {
        serde_json::from_value(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "collab",
                "entry": [
                    "start"
                ]
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                }
            ]
        }))
        .expect("document")
    }

    fn op(id: &str, name: &str) -> DocumentOperation {
        DocumentOperation {
            operation_id: id.into(),
            actor_id: "actor".into(),
            sequence: 1,
            parent_revision: 0,
            kind: DocumentOperationKind::UpdateInput {
                name: name.into(),
                input: [("value".into(), json!(id))].into_iter().collect(),
            },
        }
    }

    #[test]
    fn operations_are_idempotent_and_merge_order_is_deterministic() {
        // Arrange
        let document = base();
        let registry = BuiltinRegistry::new();
        let left = CollaborativeMerger::apply(
            &document,
            0,
            &[op("b", "start"), op("a", "start")],
            &registry,
        )
        .expect("merge");
        // Act
        let right = CollaborativeMerger::apply(
            &document,
            0,
            &[op("a", "start"), op("b", "start")],
            &registry,
        )
        .expect("merge");
        // Assert
        assert_eq!(left.document, right.document);
        assert_eq!(left.conflicts, right.conflicts);
        assert_eq!(left.applied_operation_ids, vec!["a"]);
    }

    #[test]
    fn duplicate_ids_are_reported_without_reapplying_the_operation() {
        // Arrange
        let registry = BuiltinRegistry::new();
        // Act
        let result = CollaborativeMerger::apply(
            &base(),
            0,
            &[op("same", "start"), op("same", "start")],
            &registry,
        )
        .expect("merge");
        // Assert
        assert_eq!(result.applied_operation_ids, vec!["same"]);
        assert_eq!(
            result.conflicts[0].kind,
            MergeConflictKind::DuplicateOperation
        );
    }

    #[test]
    fn invalid_collaboration_payloads_are_conflicts_not_silent_mutations() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let mut missing_actor = op("missing-actor", "start");
        missing_actor.actor_id.clear();
        let parent_mismatch = DocumentOperation {
            parent_revision: 2,
            ..op("future-parent", "start")
        };
        // Act
        let result =
            CollaborativeMerger::apply(&base(), 0, &[missing_actor, parent_mismatch], &registry)
                .expect("invalid operations are represented as conflicts");
        // Assert
        assert_eq!(result.applied_operation_ids, Vec::<String>::new());
        assert_eq!(result.conflicts.len(), 2);
        assert!(
            result
                .conflicts
                .iter()
                .any(|conflict| conflict.kind == MergeConflictKind::ApplicationError)
        );
        assert!(
            result
                .conflicts
                .iter()
                .any(|conflict| conflict.kind == MergeConflictKind::ParentMismatch)
        );
    }

    #[test]
    fn stable_vectors_preserve_operation_order_and_conflict_shape() {
        // Arrange
        let registry = BuiltinRegistry::new();
        // Act
        let result = CollaborativeMerger::apply(
            &base(),
            4,
            &[op("vector-b", "start"), op("vector-a", "start")],
            &registry,
        )
        .expect("vector merge");
        // Assert
        assert_eq!(result.schema_version, COLLABORATION_SCHEMA_VERSION);
        assert_eq!(result.revision, 5);
        assert_eq!(result.applied_operation_ids, vec!["vector-a"]);
        assert_eq!(result.conflicts[0].operation_id, "vector-b");
        assert_eq!(result.conflicts[0].path, "nodes.start");
        assert_eq!(result.conflicts[0].kind, MergeConflictKind::SamePath);
        let serialized = serde_json::to_string(&result).expect("stable vector");
        assert!(serialized.contains("\"schemaVersion\":2"));
        assert!(serialized.contains("\"operationId\":\"vector-b\""));
    }

    #[test]
    fn disconnect_edits_document_edges_and_reports_edge_index_paths() {
        // Arrange
        let document = serde_json::from_value(json!({
            "api_version": "1.0.0",
            "workflow": {"id": "collab", "entry": ["source"]},
            "nodes": [
                {"id": "source", "operation": "mapping", "input": {}},
                {"id": "end", "operation": "mapping", "input": {}}
            ],
            "edges": [{"from": "source", "to": "end", "on": "succeeded"}]
        }))
        .expect("document");
        let registry = BuiltinRegistry::new();
        let operation = DocumentOperation {
            operation_id: "disconnect-end".into(),
            actor_id: "actor".into(),
            sequence: 1,
            parent_revision: 0,
            kind: DocumentOperationKind::Disconnect {
                source: "source".into(),
                target: "end".into(),
                handle: "succeeded".into(),
                edge_index: 0,
            },
        };

        // Act
        let result =
            CollaborativeMerger::apply(&document, 0, &[operation], &registry).expect("disconnect");

        // Assert
        assert!(result.document.edges.is_empty());
        assert!(result.conflicts.is_empty());
        let conflict = CollaborativeMerger::apply(
            &document,
            0,
            &[
                DocumentOperation {
                    operation_id: "first".into(),
                    actor_id: "actor".into(),
                    sequence: 1,
                    parent_revision: 0,
                    kind: DocumentOperationKind::Disconnect {
                        source: "source".into(),
                        target: "end".into(),
                        handle: "succeeded".into(),
                        edge_index: 0,
                    },
                },
                DocumentOperation {
                    operation_id: "second".into(),
                    actor_id: "actor".into(),
                    sequence: 2,
                    parent_revision: 0,
                    kind: DocumentOperationKind::Disconnect {
                        source: "source".into(),
                        target: "end".into(),
                        handle: "succeeded".into(),
                        edge_index: 0,
                    },
                },
            ],
            &registry,
        )
        .expect("conflict");
        assert_eq!(conflict.conflicts[0].path, "edges[0]");
    }

    #[test]
    fn disconnect_payloads_reject_the_removed_rule_index_field() {
        // Arrange
        let payload = json!({
            "type": "disconnect",
            "source": "start",
            "target": "end",
            "handle": "succeeded",
            "ruleIndex": 0
        });

        // Act
        let result = serde_json::from_value::<DocumentOperationKind>(payload);

        // Assert
        assert!(result.is_err());
    }
}

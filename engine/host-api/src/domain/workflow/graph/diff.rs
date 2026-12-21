use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter, Result as FmtResult};
use thiserror::Error;

use crate::domain::error::CoreError;

mod compare;
mod patch;
pub use patch::DefinitionPatch;

pub const COMPATIBILITY_COMPATIBLE: &str = "compatible";
pub const COMPATIBILITY_RISKY: &str = "risky";
pub const COMPATIBILITY_BREAKING: &str = "breaking";

const REDACTED_VALUE: &str = "[REDACTED]";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComparisonOptions {
    #[serde(default = "default_detect_renames")]
    pub detect_renames: bool,
    #[serde(default)]
    pub redact_sensitive_values: bool,
    #[serde(default)]
    pub sensitive_paths: BTreeSet<String>,
}

impl Default for ComparisonOptions {
    fn default() -> Self {
        Self {
            detect_renames: true,
            redact_sensitive_values: false,
            sensitive_paths: BTreeSet::new(),
        }
    }
}

fn default_detect_renames() -> bool {
    true
}

#[derive(Debug, Error)]
pub enum DefinitionDiffError {
    #[error("workflow IDs differ: base={base}, target={target}")]
    WorkflowIdMismatch { base: String, target: String },
    #[error("{side} document is invalid: <redacted>")]
    InvalidDocument { side: &'static str, reason: String },
    #[error("{side} workflow graph contains a cycle at {node}")]
    Cycle { side: &'static str, node: String },
    #[error("could not serialize {side} workflow value: <redacted>")]
    Serialization {
        side: &'static str,
        #[source]
        source: serde_json::Error,
    },
    #[error("patch is invalid: <redacted>")]
    InvalidPatch(String),
}

impl From<DefinitionDiffError> for CoreError {
    fn from(error: DefinitionDiffError) -> Self {
        CoreError::Message {
            message: error.to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffChange {
    #[serde(rename = "type")]
    pub change_type: String,
    pub path: String,
    pub message: String,
    pub compatibility: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_path: Option<String>,
}

struct ChangeDetails {
    message: String,
    compatibility: &'static str,
    before: Option<Value>,
    after: Option<Value>,
    before_path: Option<String>,
    after_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffEdge {
    pub source: String,
    pub target: String,
    pub event: String,
    pub expression_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DefinitionDiff {
    #[serde(default)]
    pub changed: bool,
    pub changes: Vec<DiffChange>,
    pub suggested_bump: String,
    pub compatibility: String,
    pub nodes_added: Vec<String>,
    pub nodes_removed: Vec<String>,
    pub nodes_changed: Vec<String>,
    #[serde(default)]
    pub edges_added: Vec<DiffEdge>,
    #[serde(default)]
    pub edges_removed: Vec<DiffEdge>,
    #[serde(default)]
    pub affected_nodes: Vec<String>,
    #[serde(default)]
    pub top_level_changed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_fingerprint: Option<String>,
}

impl Ord for DiffEdge {
    fn cmp(&self, other: &Self) -> Ordering {
        let ordering = (
            &self.source,
            &self.target,
            &self.event,
            &self.expression_path,
        )
            .cmp(&(
                &other.source,
                &other.target,
                &other.event,
                &other.expression_path,
            ));
        if ordering != Ordering::Equal {
            return ordering;
        }
        serde_json::to_string(&self.condition)
            .unwrap_or_default()
            .cmp(&serde_json::to_string(&other.condition).unwrap_or_default())
    }
}

impl PartialOrd for DiffEdge {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Display for DiffEdge {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(
            formatter,
            "{} → {} ({})",
            self.source, self.target, self.event
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreeWayConflict {
    pub path: String,
    pub base: Option<Value>,
    pub ours: Option<Value>,
    pub theirs: Option<Value>,
    pub reason: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreeWayComparison {
    pub conflicts: Vec<ThreeWayConflict>,
}

#[cfg(test)]
mod extended_tests;

#[cfg(test)]
mod tests {
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::utils::{MAX_NODES, Version};
    use crate::domain::workflow::DocumentHash;
    use crate::domain::workflow::{
        COMPATIBILITY_BREAKING, COMPATIBILITY_COMPATIBLE, ComparisonOptions, DefinitionDiff,
        DefinitionDiffError, DefinitionPatch,
    };
    use crate::domain::workflow::{Edge, Endpoint, WorkflowDocument};
    use serde_json::{Map, json};

    use super::REDACTED_VALUE;

    fn document() -> WorkflowDocument {
        WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "mapping"},
                {"id": "next", "operation": "mapping"}
            ],
            "edges": [{"from": "start", "to": "next", "on": "succeeded"}]
        }))
    }

    #[test]
    fn identical_documents_have_a_stable_empty_result() {
        let report = DefinitionDiff::compare(&document(), &document()).expect("diff");
        assert!(!report.changed);
        assert!(report.changes.is_empty());
        assert_eq!(report.suggested_bump, "patch");
        assert_eq!(report.compatibility, COMPATIBILITY_COMPATIBLE);
    }

    #[test]
    fn trigger_ids_and_property_order_do_not_create_changes() {
        let base = document();
        let target = WorkflowDocument::from_test_value(&json!({
            "nodes": [
                {"operation": "mapping", "id": "next"},
                {"operation": "mapping", "id": "start"}
            ],
            "edges": [{"from": "start", "to": "next", "on": "succeeded"}],
            "workflow": {"entry": ["start"], "id": "orders"}
        }));
        assert!(
            DefinitionDiff::compare(&base, &target)
                .expect("diff")
                .changes
                .is_empty()
        );
    }

    #[test]
    fn schema_set_order_does_not_create_changes_or_fingerprint_drift() {
        // Arrange
        let mut base = document();
        base.workflow.input_schema = Some(Map::from_iter([
            ("type".into(), json!("object")),
            ("required".into(), json!(["customer_id", "country"])),
        ]));
        let mut target = base.clone();
        target.workflow.input_schema = Some(Map::from_iter([
            ("required".into(), json!(["country", "customer_id"])),
            ("type".into(), json!("object")),
        ]));

        // Act
        let diff = DefinitionDiff::compare(&base, &target).expect("diff");
        let base_fingerprint = DocumentHash::semantic_fingerprint(&base).expect("fingerprint");
        let target_fingerprint = DocumentHash::semantic_fingerprint(&target).expect("fingerprint");

        // Assert
        assert!(diff.changes.is_empty());
        assert_eq!(base_fingerprint, target_fingerprint);
    }

    #[test]
    fn node_field_changes_are_granular_and_have_context() {
        let base = document();
        let mut target = base.clone();
        target.nodes[0].input.insert("tax".into(), json!(0.25));
        let report = DefinitionDiff::compare(&base, &target).expect("diff");
        assert!(
            report
                .changes
                .iter()
                .any(|change| change.path == "nodes.start.input.tax")
        );
        assert!(report.changes[0].message.contains("0.25"));
    }

    #[test]
    fn operation_change_is_breaking() {
        let base = document();
        let mut target = base.clone();
        target.nodes[0].operation = Operation::Delay;
        let report = DefinitionDiff::compare(&base, &target).expect("diff");
        assert!(
            report
                .changes
                .iter()
                .any(|change| change.change_type == "kind_changed")
        );
        assert_eq!(report.suggested_bump, "major");
    }

    #[test]
    fn edges_and_downstream_impact_are_reported() {
        let base = document();
        let mut target = base.clone();
        target.nodes.push(NodeDefinition {
            id: "finish".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        });
        target.edges.push(Edge {
            from: Endpoint::node("next"),
            to: Endpoint::node("finish"),
            on: None,
            when: None,
            error: None,
        });
        let report = DefinitionDiff::compare(&base, &target).expect("diff");
        assert!(
            report
                .edges_added
                .iter()
                .any(|edge| edge.source == "next" && edge.target == "finish")
        );
        assert!(report.affected_nodes.contains(&"finish".into()));
    }

    #[test]
    fn different_workflow_ids_are_a_typed_error() {
        let base = document();
        let mut target = base.clone();
        target.workflow.id = "other".into();
        assert!(matches!(
            DefinitionDiff::compare(&base, &target),
            Err(DefinitionDiffError::WorkflowIdMismatch { .. })
        ));
    }

    #[test]
    fn cycles_are_rejected_before_comparison() {
        // Arrange
        let mut target = document();
        target.edges.push(Edge {
            from: Endpoint::node("next"),
            to: Endpoint::node("start"),
            on: None,
            when: None,
            error: None,
        });

        // Act
        let result = DefinitionDiff::compare(&document(), &target);

        // Assert
        assert!(matches!(result, Err(DefinitionDiffError::Cycle { .. })));
    }

    #[test]
    fn document_limits_are_rejected_before_comparison() {
        // Arrange
        let mut target = document();
        target.nodes = (0..=MAX_NODES)
            .map(|index| NodeDefinition {
                id: format!("node-{index}"),
                ..NodeDefinition::default()
            })
            .collect();

        // Act
        let result = DefinitionDiff::compare(&document(), &target);

        // Assert
        assert!(matches!(
            result,
            Err(DefinitionDiffError::InvalidDocument { reason, .. })
                if reason.contains("over the")
        ));
    }

    #[test]
    fn unique_identical_nodes_are_detected_as_renames() {
        let base = document();
        let mut target = base.clone();
        target.nodes[1].id = "renamed".into();
        target.edges[0].to = Endpoint::node("renamed");
        assert_eq!(
            DefinitionDiff::rename_identity(&base.nodes[1]).expect("base identity"),
            DefinitionDiff::rename_identity(&target.nodes[1]).expect("target identity")
        );
        let report = DefinitionDiff::compare(&base, &target).expect("diff");
        assert!(
            report
                .changes
                .iter()
                .any(|change| change.change_type == "renamed_node")
        );
    }

    #[test]
    fn sensitive_paths_are_redacted() {
        let base = document();
        let mut target = base.clone();
        target.nodes[0]
            .input
            .insert("token".into(), json!("secret"));
        let mut options = ComparisonOptions {
            redact_sensitive_values: true,
            ..ComparisonOptions::default()
        };
        options
            .sensitive_paths
            .insert("nodes.start.input.token".into());
        let report = DefinitionDiff::compare_with_options(&base, &target, &options).expect("diff");
        let change = report
            .changes
            .iter()
            .find(|change| change.path.ends_with("token"))
            .expect("token");
        assert_eq!(change.after, Some(json!(REDACTED_VALUE)));
    }

    #[test]
    fn api_version_and_schema_changes_are_classified() {
        let base = document();
        let mut target = base.clone();
        target.api_version = Version::new(2, 0, 0);
        target.workflow.input_schema = Some(Map::from_iter([
            ("type".into(), json!("object")),
            ("required".into(), json!(["customer_id"])),
        ]));
        let report = DefinitionDiff::compare(&base, &target).expect("diff");
        assert!(
            report
                .changes
                .iter()
                .any(|change| change.change_type == "api_version_changed")
        );
        assert_eq!(report.compatibility, COMPATIBILITY_BREAKING);
    }

    #[test]
    fn serializing_and_deserializing_a_report_is_lossless() {
        let report = DefinitionDiff::compare(&document(), &document()).expect("diff");
        let encoded = serde_json::to_value(&report).expect("encode");
        let decoded: DefinitionDiff = serde_json::from_value(encoded).expect("decode");
        assert_eq!(decoded, report);
    }

    #[test]
    fn generated_node_patches_recreate_the_target() {
        let base = document();
        let mut target = base.clone();
        target.nodes.push(NodeDefinition {
            id: "extra".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        });
        let diff = DefinitionDiff::compare(&base, &target).expect("diff");
        let patches = DefinitionPatch::from_diff(&diff).expect("patches");
        let patched = DefinitionPatch::apply_all(&base, &patches).expect("apply patches");
        assert_eq!(
            DocumentHash::semantic_fingerprint(&patched).expect("patched fingerprint"),
            DocumentHash::semantic_fingerprint(&target).expect("target fingerprint")
        );
    }

    #[test]
    fn generated_field_patches_can_be_inverted() {
        let base = document();
        let mut target = base.clone();
        target.nodes[0].input.insert("tax".into(), json!(0.25));
        let diff = DefinitionDiff::compare(&base, &target).expect("diff");
        let patches = DefinitionPatch::from_diff(&diff).expect("patches");
        let patched = DefinitionPatch::apply_all(&base, &patches).expect("apply patches");
        let inverse = patches
            .iter()
            .rev()
            .map(DefinitionPatch::inverse)
            .collect::<Result<Vec<_>, _>>()
            .expect("inverse patches");
        let restored = DefinitionPatch::apply_all(&patched, &inverse).expect("restore");
        assert_eq!(
            DocumentHash::semantic_fingerprint(&restored).expect("restored fingerprint"),
            DocumentHash::semantic_fingerprint(&base).expect("base fingerprint")
        );
    }

    #[test]
    fn generated_schema_patches_recreate_nested_wire_fields() {
        // Arrange
        let base = WorkflowDocument::from_test_value(&json!({
            "workflow": {
                "id": "orders",
                "entry": ["start"],
                "input_schema": {
                    "type": "object",
                    "properties": {"customer_id": {"type": "string"}}
                }
            },
            "nodes": [{
                "id": "start",
                "operation": "mapping",
                "output_schema": {
                    "type": "object",
                    "properties": {"total": {"type": "number"}}
                }
            }]
        }));
        let target = WorkflowDocument::from_test_value(&json!({
            "workflow": {
                "id": "orders",
                "entry": ["start"],
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "customer_id": {"type": "string"},
                        "country": {"type": "string"}
                    },
                    "required": ["customer_id"]
                }
            },
            "nodes": [{
                "id": "start",
                "operation": "mapping",
                "output_schema": {
                    "type": "object",
                    "properties": {"total": {"type": "integer"}}
                }
            }]
        }));

        // Act
        let diff = DefinitionDiff::compare(&base, &target).expect("diff");
        let patches = DefinitionPatch::from_diff(&diff).expect("patches");
        let patched = DefinitionPatch::apply_all(&base, &patches).expect("patched");

        // Assert
        assert_eq!(patched, target);
    }

    #[test]
    fn generated_resource_patches_recreate_hooks_and_templates() {
        // Arrange
        let base = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "hooks": {"init": {"id": "hook", "operation": "mapping"}},
            "node_templates": {
                "standard": {
                    "description": "before",
                    "template": {"operation": "mapping"},
                    "input_schema": {"type": "object"}
                }
            },
            "nodes": [{"id": "start", "operation": "mapping"}]
        }));
        let mut target = base.clone();
        target
            .hooks
            .init
            .as_mut()
            .expect("init hook")
            .input
            .insert("flag".into(), json!(true));
        target
            .node_templates
            .get_mut("standard")
            .expect("template")
            .description = "after".into();

        // Act
        let diff = DefinitionDiff::compare(&base, &target).expect("diff");
        let patches = DefinitionPatch::from_diff(&diff).expect("patches");
        let patched = DefinitionPatch::apply_all(&base, &patches).expect("patched");

        // Assert
        assert_eq!(patched, target);
    }

    #[test]
    fn descriptive_workflow_name_does_not_expand_node_impact() {
        // Arrange
        let base = document();
        let mut target = base.clone();
        target.workflow.name = "Orders v2".into();

        // Act
        let diff = DefinitionDiff::compare(&base, &target).expect("diff");

        // Assert
        assert!(diff.top_level_changed);
        assert!(diff.affected_nodes.is_empty());
    }
}

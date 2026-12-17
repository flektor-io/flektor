use std::collections::{BTreeMap, BTreeSet};

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::ValidationReport;
use crate::domain::workflow::WorkflowDocument;
use crate::domain::workflow::graph::{
    DefinitionDiff, DefinitionDiffError, DiffChange, ReadinessGraph,
};
use crate::expressions::ReferenceSet;
use crate::validate::DefinitionValidator;
use crate::validate::readiness::ValidationReadinessIndex;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AffectedRegion {
    pub kind: String,
    pub path: String,
    pub nodes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncrementalValidationResult {
    pub diff: DefinitionDiff,
    pub affected_regions: Vec<AffectedRegion>,
    pub issues_added: Vec<ValidationIssueView>,
    pub issues_resolved: Vec<ValidationIssueView>,
    pub issues_persistent: Vec<ValidationIssueView>,
    pub report: ValidationReport,
    pub used_full_validation: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationIssueView {
    pub id: String,
    pub path: String,
    pub code: String,
    pub severity: String,
}

pub struct IncrementalValidator;

impl IncrementalValidator {
    pub fn validate(
        base: &WorkflowDocument,
        target: &WorkflowDocument,
        registry: &dyn OperatorRegistry,
    ) -> Result<IncrementalValidationResult, DefinitionDiffError> {
        let diff = DefinitionDiff::compare(base, target)?;
        let before = ValidationReport::new(DefinitionValidator::collect_definition_issues(
            base, registry,
        ));
        let changed_names = Self::input_only_changes(base, target);
        let used_full_validation = !diff.changes.is_empty() && changed_names.is_none();
        let (report, affected_regions) = if diff.changes.is_empty() {
            (before.clone(), Self::affected_regions(&diff))
        } else if let Some(changed_names) = changed_names {
            let report =
                ValidationReport::new(DefinitionValidator::collect_incremental_definition_issues(
                    base,
                    target,
                    &changed_names,
                    &before.issues,
                    registry,
                ));
            (
                report,
                Self::affected_regions_with_dependencies(target, &diff, &changed_names),
            )
        } else {
            (
                ValidationReport::new(DefinitionValidator::collect_definition_issues(
                    target, registry,
                )),
                Self::affected_regions(&diff),
            )
        };
        let before_by_id = Self::issue_views(&before);
        let after_by_id = Self::issue_views(&report);
        let issues_added = after_by_id
            .iter()
            .filter(|issue| !before_by_id.contains(issue))
            .cloned()
            .collect();
        let issues_resolved = before_by_id
            .iter()
            .filter(|issue| !after_by_id.contains(issue))
            .cloned()
            .collect();
        let issues_persistent = after_by_id
            .iter()
            .filter(|issue| before_by_id.contains(issue))
            .cloned()
            .collect();
        Ok(IncrementalValidationResult {
            diff,
            affected_regions,
            issues_added,
            issues_resolved,
            issues_persistent,
            report,
            used_full_validation,
        })
    }

    fn input_only_changes(
        base: &WorkflowDocument,
        target: &WorkflowDocument,
    ) -> Option<BTreeSet<String>> {
        if base.api_version != target.api_version || base.workflow != target.workflow {
            return None;
        }
        if base.edges != target.edges || base.edges_exhaustive != target.edges_exhaustive {
            return None;
        }
        if base.nodes.len() != target.nodes.len() {
            return None;
        }
        let mut changed = BTreeSet::new();
        for (before, after) in base.nodes.iter().zip(&target.nodes) {
            if before.id != after.id
                || before.operation != after.operation
                || before.policies != after.policies
                || before.output_schema != after.output_schema
                || before.cache != after.cache
            {
                return None;
            }
            if before.input != after.input {
                changed.insert(after.id.clone());
            }
        }
        (!changed.is_empty()).then_some(changed)
    }

    fn affected_regions_with_dependencies(
        target: &WorkflowDocument,
        diff: &DefinitionDiff,
        changed_names: &BTreeSet<String>,
    ) -> Vec<AffectedRegion> {
        let mut regions = Self::affected_regions(diff);
        let mut dependent_names = Self::dependent_names(target, changed_names);
        dependent_names.extend(
            diff.affected_nodes
                .iter()
                .filter(|node_id| !changed_names.contains(*node_id))
                .cloned(),
        );
        for node_id in dependent_names {
            if !changed_names.contains(&node_id) {
                regions.push(AffectedRegion {
                    kind: "dependency".into(),
                    path: format!("nodes.{node_id}"),
                    nodes: vec![node_id],
                });
            }
        }
        regions.sort_by(|left, right| left.path.cmp(&right.path).then(left.kind.cmp(&right.kind)));
        regions.dedup();
        regions
    }

    fn dependent_names(
        target: &WorkflowDocument,
        changed_names: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        let mut dependents = BTreeMap::<String, BTreeSet<String>>::new();
        let readiness = ValidationReadinessIndex::build(&target.nodes, &target.edges);
        for node in &target.nodes {
            let value = serde_json::Value::Object(node.input.clone());
            let mut sources = ReferenceSet::collect_node_output_refs(&value);
            sources.extend(ReferenceSet::collect_node_output_refs(
                &serde_json::Value::Object(node.with.clone()),
            ));
            for precondition in &node.preconditions {
                sources.extend(ReferenceSet::collect_node_output_refs(
                    &serde_json::Value::Object(precondition.condition.clone()),
                ));
            }
            if let Some(formula) = readiness.get(&node.id) {
                sources.extend(ReadinessGraph::node_refs(formula));
            }
            for source in sources {
                dependents
                    .entry(source)
                    .or_default()
                    .insert(node.id.clone());
            }
        }

        let mut closure = BTreeSet::new();
        let mut pending = changed_names.iter().cloned().collect::<Vec<_>>();
        while let Some(source) = pending.pop() {
            for dependent in dependents.get(&source).into_iter().flatten() {
                if closure.insert(dependent.clone()) {
                    pending.push(dependent.clone());
                }
            }
        }
        closure
    }

    fn issue_views(report: &ValidationReport) -> Vec<ValidationIssueView> {
        let mut issues = report
            .issues
            .iter()
            .map(|issue| ValidationIssueView {
                id: issue.stable_id(),
                path: issue.path.clone(),
                code: issue.code.clone(),
                severity: issue.severity.to_string(),
            })
            .collect::<Vec<_>>();
        issues.sort_by(|left, right| left.id.cmp(&right.id));
        issues
    }

    fn affected_regions(diff: &DefinitionDiff) -> Vec<AffectedRegion> {
        let mut regions = diff
            .changes
            .iter()
            .map(|change| AffectedRegion {
                kind: Self::region_kind(change),
                path: Self::region_path(change),
                nodes: Self::node_names(change),
            })
            .collect::<Vec<_>>();
        regions.sort_by(|left, right| left.path.cmp(&right.path).then(left.kind.cmp(&right.kind)));
        regions.dedup();
        regions
    }
}

impl IncrementalValidator {
    fn node_names(change: &DiffChange) -> Vec<String> {
        change
            .path
            .strip_prefix("nodes.")
            .and_then(|name| name.split('.').next())
            .map(|name| vec![name.to_string()])
            .unwrap_or_default()
    }

    fn region_path(change: &DiffChange) -> String {
        change
            .path
            .strip_prefix("nodes.")
            .and_then(|name| name.split('.').next())
            .map(|name| format!("nodes.{name}"))
            .unwrap_or_else(|| change.path.clone())
    }

    fn region_kind(change: &DiffChange) -> String {
        match change.change_type.as_str() {
            "api_version_changed" => "global".into(),
            "workflow_changed" => "workflow".into(),
            "added_node" | "removed_node" => "node".into(),
            "kind_changed" => "operator".into(),
            kind if kind.contains("trigger") || kind.contains("connection") => "trigger".into(),
            kind if kind.starts_with("schema") || change.path.contains(".outputSchema") => {
                "schema".into()
            }
            kind if kind.contains("layout") || kind.contains("metadata") => "metadata".into(),
            _ => "node".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::validate::authoring::{DefinitionValidator, IncrementalValidator, ValidationReport};
    use std::collections::BTreeSet;

    use crate::contracts::ports::BuiltinRegistry;
    use crate::domain::error::ValidationIssue;
    use crate::domain::workflow::WorkflowDocument;
    use serde_json::json;

    fn document(input: serde_json::Value) -> WorkflowDocument {
        serde_json::from_value(input).expect("document")
    }

    #[test]
    fn stable_issue_ids_ignore_human_messages() {
        // Arrange
        let left = ValidationIssue::error("nodes[0].name", "required", "one");
        // Act
        let right = ValidationIssue::error("nodes[0].name", "required", "translated");
        // Assert
        assert_eq!(left.stable_id(), right.stable_id());
    }

    #[test]
    fn incremental_result_matches_full_validation_and_is_deterministic() {
        // Arrange
        let base = document(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "test"
            },
            "nodes": []
        }));
        let target = document(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "test",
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
        }));
        let registry = BuiltinRegistry::new();
        // Act
        let result = IncrementalValidator::validate(&base, &target, &registry).expect("validation");
        // Assert
        assert!(result.used_full_validation);
        assert_eq!(
            result.report,
            ValidationReport::new(DefinitionValidator::collect_definition_issues(
                &target, &registry
            ))
        );
        assert_eq!(result.affected_regions[0].kind, "node");
        let ids = result
            .report
            .issues
            .iter()
            .map(ValidationIssue::stable_id)
            .collect::<BTreeSet<_>>();
        assert_eq!(ids.len(), result.report.issues.len());
    }

    #[test]
    fn semantic_diff_includes_workflow_fields_but_ignores_opaque_store_policy() {
        // Arrange
        let base = document(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "test",
                "name": "before"
            },
            "nodes": []
        }));
        let mut target = base.clone();
        target.workflow.name = "after".into();
        target.workflow.store_policy = Some(
            [("provider".into(), json!("host-owned"))]
                .into_iter()
                .collect(),
        );
        let registry = BuiltinRegistry::new();
        // Act
        let result = IncrementalValidator::validate(&base, &target, &registry).expect("validation");
        // Assert
        assert!(
            result
                .diff
                .changes
                .iter()
                .any(|change| change.path == "workflow.name")
        );
        assert!(
            !result
                .diff
                .changes
                .iter()
                .any(|change| change.path == "workflow.store_policy")
        );
        assert!(
            result
                .affected_regions
                .iter()
                .any(|region| region.kind == "workflow")
        );
        assert!(result.used_full_validation);
    }

    #[test]
    fn opaque_store_policy_reuses_the_previous_report_incrementally() {
        // Arrange
        let base = document(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "test"
            },
            "nodes": []
        }));
        let mut target = base.clone();
        target.workflow.store_policy = Some(
            [("provider".into(), json!("host-owned"))]
                .into_iter()
                .collect(),
        );
        // Act
        let result = IncrementalValidator::validate(&base, &target, &BuiltinRegistry::new())
            .expect("validation");
        // Assert
        assert!(result.diff.changes.is_empty());
        assert!(result.affected_regions.is_empty());
        assert!(!result.used_full_validation);
        assert_eq!(
            result.report,
            ValidationReport::new(DefinitionValidator::collect_definition_issues(
                &base,
                &BuiltinRegistry::new(),
            ))
        );
    }

    #[test]
    fn input_only_changes_use_scoped_validation_and_match_the_full_oracle() {
        // Arrange
        let base = document(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "test",
                "entry": [
                    "start"
                ]
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                },
                {
                    "id": "finish",
                    "operation": "mapping",
                    "input": {
                        "value": "before"
                    }
                }
            ],
            "edges": [{"from": "start", "to": "finish"}]
        }));
        let mut target = base.clone();
        target.nodes[1].input.insert(
            "value".into(),
            json!({"$concat": ["after-", "@node.start.output.value"]}),
        );
        let registry = BuiltinRegistry::new();
        // Act
        let result = IncrementalValidator::validate(&base, &target, &registry).expect("validation");
        // Assert
        assert!(!result.used_full_validation);
        assert!(
            result
                .affected_regions
                .iter()
                .any(|region| region.path == "nodes.finish" && region.kind == "node")
        );
        assert_eq!(
            result.report,
            ValidationReport::new(DefinitionValidator::collect_definition_issues(
                &target, &registry
            ))
        );
    }

    #[test]
    fn input_changes_mark_consumers_as_affected_dependencies() {
        // Arrange
        let base = document(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "test",
                "entry": [
                    "start"
                ]
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {
                        "value": "before"
                    }
                },
                {
                    "id": "finish",
                    "operation": "mapping",
                    "input": {
                        "value": "@node.middle.output.value"
                    }
                },
                {
                    "id": "middle",
                    "operation": "mapping",
                    "input": {
                        "value": "@node.start.output.value"
                    }
                }
            ],
            "edges": [
                {"from": "middle", "to": "finish"},
                {"from": "start", "to": "middle"}
            ]
        }));
        let mut target = base.clone();
        target.nodes[0].input.insert("value".into(), json!("after"));
        // Act
        let result = IncrementalValidator::validate(&base, &target, &BuiltinRegistry::new())
            .expect("validation");
        // Assert
        assert!(!result.used_full_validation);
        assert!(
            result
                .affected_regions
                .iter()
                .any(|region| { region.kind == "dependency" && region.path == "nodes.finish" })
        );
        assert!(
            result
                .affected_regions
                .iter()
                .any(|region| { region.kind == "dependency" && region.path == "nodes.middle" })
        );
    }

    #[test]
    fn input_only_changes_replace_input_dependent_issues_without_duplicates() {
        // Arrange
        let base = document(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "test",
                "entry": [
                    "start"
                ]
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                },
                {
                    "id": "finish",
                    "operation": "mapping",
                    "input": {
                        "password": "inline-password"
                    }
                }
            ],
            "edges": [{"from": "start", "to": "finish"}]
        }));
        let mut target = base.clone();
        target.nodes[1]
            .input
            .insert("password".into(), json!("@secret.password"));
        let registry = BuiltinRegistry::new();
        // Act
        let result = IncrementalValidator::validate(&base, &target, &registry).expect("validation");
        // Assert
        assert!(!result.used_full_validation);
        assert_eq!(
            result.report,
            ValidationReport::new(DefinitionValidator::collect_definition_issues(
                &target, &registry
            ))
        );
        assert_eq!(
            result
                .report
                .issues
                .iter()
                .filter(|issue| issue.code == "possible_hardcoded_secret")
                .count(),
            0
        );
    }

    #[test]
    fn input_only_changes_scope_cross_schema_issues_and_match_the_full_oracle() {
        // Arrange
        let base = document(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "test",
                "entry": [
                    "start"
                ]
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {},
                    "output_schema": {
                        "type": "object",
                        "properties": {
                            "id": {
                                "type": "string"
                            }
                        },
                        "additionalProperties": false
                    }
                },
                {
                    "id": "finish",
                    "operation": "mapping",
                    "input": {
                        "value": "@node.start.output.id"
                    }
                }
            ],
            "edges": [{"from": "start", "to": "finish"}]
        }));
        let mut target = base.clone();
        target.nodes[1]
            .input
            .insert("value".into(), json!("@node.start.output.missing"));
        // Act
        let result = IncrementalValidator::validate(&base, &target, &BuiltinRegistry::new())
            .expect("validation");
        // Assert
        assert!(!result.used_full_validation);
        assert!(
            result
                .report
                .issues
                .iter()
                .any(|issue| issue.code == "cross_schema_missing_closed")
        );
        assert_eq!(
            result.report,
            ValidationReport::new(DefinitionValidator::collect_definition_issues(
                &target,
                &BuiltinRegistry::new()
            ))
        );
    }
}

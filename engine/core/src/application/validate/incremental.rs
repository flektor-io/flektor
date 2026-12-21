use std::collections::BTreeSet;

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::{IssueCollector, ValidationIssue};
use crate::domain::workflow::WorkflowDocument;

use crate::validate::context::Scope;
use crate::validate::definition::DefinitionValidator;
use crate::validate::{cache_contract, cross, deep, response_node};

impl<'a> DefinitionValidator<'a> {
    pub(crate) fn collect_incremental_definition_issues(
        base: &WorkflowDocument,
        target: &WorkflowDocument,
        changed_names: &BTreeSet<String>,
        base_issues: &[ValidationIssue],
        registry: &dyn OperatorRegistry,
    ) -> Vec<ValidationIssue> {
        let mut out = IssueCollector::new();
        if target.nodes.is_empty() {
            return out.into_issues();
        }

        out.extend(
            base_issues
                .iter()
                .filter(|issue| !Self::is_input_dependent_issue(issue, target, changed_names))
                .cloned(),
        );

        let mut names = BTreeSet::new();
        for node in &target.nodes {
            if !node.id.trim().is_empty() {
                names.insert(node.id.clone());
            }
        }
        for (index, node) in target.nodes.iter().enumerate() {
            if !changed_names.contains(&node.id) {
                continue;
            }
            Self::collect_node_issues(&mut out, node, index, registry);
            if let Err(key) = Self::validate_secret_correlation_key(node) {
                out.error(
                    format!("nodes[{index}].input"),
                    "invalid_secret_reference",
                    format!("nodes[{index}].input.{key} cannot reference a secret"),
                );
            }
        }

        response_node::ResponseNodeValidator::collect_unbounded_wait_issues(
            &mut out,
            &target.nodes,
            Some(changed_names),
        );
        let mut scoped_cross = IssueCollector::new();
        cross::CrossSchemaValidator::collect_scoped(
            &mut scoped_cross,
            &target.nodes,
            registry,
            changed_names,
        );
        out.extend(
            scoped_cross
                .into_issues()
                .into_iter()
                .filter(|issue| issue.code != "cross_schema_summary"),
        );
        let (base_checked, base_not_checkable) =
            cross::CrossSchemaValidator::stats(&base.nodes, registry, changed_names);
        let (target_checked, target_not_checkable) =
            cross::CrossSchemaValidator::stats(&target.nodes, registry, changed_names);
        let (previous_checked, previous_not_checkable) =
            cross::CrossSchemaValidator::summary_counts(base_issues);
        let checked = previous_checked
            .saturating_sub(base_checked)
            .saturating_add(target_checked);
        let not_checkable = previous_not_checkable
            .saturating_sub(base_not_checkable)
            .saturating_add(target_not_checkable);
        if checked > 0 || not_checkable > 0 {
            out.info(
                "definition",
                "cross_schema_summary",
                format!(
                    "cross-schema validation checked {checked} reference(s); {not_checkable} reference(s) were not checkable"
                ),
            );
        }
        cache_contract::CacheContractValidator::collect_scoped_cache_input_issues(
            &mut out,
            &target.nodes,
            changed_names,
        );
        deep::DeepValidator::collect_unknown_node_output_refs(&mut out, &target.nodes, &names);
        deep::DeepValidator::collect_scoped_input_issues(
            &mut out,
            target,
            &target.nodes,
            &names,
            &Scope::for_names(changed_names),
        );
        out.into_issues()
    }

    pub(crate) fn is_input_dependent_issue(
        issue: &ValidationIssue,
        target: &WorkflowDocument,
        changed_names: &BTreeSet<String>,
    ) -> bool {
        if issue.code == "cross_schema_summary" {
            return true;
        }
        if issue.code.starts_with("cross_schema_") {
            return target.nodes.iter().enumerate().any(|(index, node)| {
                changed_names.contains(&node.id)
                    && issue.path.starts_with(&format!("nodes[{index}].input"))
            });
        }
        if issue.code == "unknown_node_output_ref" {
            return true;
        }
        let node_path_changed = target.nodes.iter().enumerate().any(|(index, node)| {
            changed_names.contains(&node.id) && issue.path.starts_with(&format!("nodes[{index}]"))
        });
        node_path_changed
            && matches!(
                issue.code.as_str(),
                "unknown_kind"
                    | "extension_not_installed"
                    | "invalid_expression"
                    | "invalid_timeout"
                    | "invalid_retry_policy"
                    | "invalid_circuit_breaker_policy"
                    | "invalid_secret_reference"
                    | "cache_generation_required"
                    | "unbounded_wait_event"
                    | "possible_hardcoded_secret"
                    | "incompatible_output_mode"
            )
    }
}

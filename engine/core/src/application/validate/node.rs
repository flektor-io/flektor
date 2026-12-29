use std::collections::HashSet;

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::IssueCollector;
use crate::domain::workflow::WorkflowDocument;

use crate::validate::definition::DefinitionValidator;
use crate::validate::readiness;

pub(super) struct NodeIndex<'a> {
    pub(super) names: HashSet<&'a str>,
    pub(super) references: Vec<String>,
}

impl<'a> NodeIndex<'a> {
    pub(super) fn build(
        out: &mut IssueCollector,
        document: &'a WorkflowDocument,
        registry: &dyn OperatorRegistry,
    ) -> Self {
        let mut names = HashSet::new();
        let mut references = Vec::new();

        for (index, node) in document.nodes.iter().enumerate() {
            DefinitionValidator::collect_node_issues(out, node, index, registry);

            let name = node.id.trim();
            if !name.is_empty() {
                names.insert(name);
            }

            if let Err(key) = DefinitionValidator::validate_secret_correlation_key(node) {
                out.error(
                    format!("nodes[{index}].input"),
                    "invalid_secret_reference",
                    format!("nodes[{index}].input.{key} cannot reference a secret"),
                );
            }
        }

        let readiness_index =
            readiness::ValidationReadinessIndex::build(&document.nodes, &document.edges);
        for (node_id, formula) in &readiness_index {
            if let Ok(node_refs) =
                readiness::ReadinessValidator::validate(formula, &format!("edges[{node_id}]"))
            {
                references.extend(node_refs);
            }
        }

        for (path, id) in readiness::ReadinessValidator::duplicate_ids(&readiness_index) {
            out.error(
                path,
                "duplicate_trigger_id",
                format!("trigger id \"{id}\" must be unique within the document"),
            );
        }

        Self { names, references }
    }
}

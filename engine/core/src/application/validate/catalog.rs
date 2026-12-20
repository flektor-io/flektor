use serde_json::Value;

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::{IssueCollector, ValidationIssue};
use crate::domain::workflow::{SchemaValidator, WorkflowDocument};
use crate::validate::walk;

pub(crate) struct CatalogValidator;

impl CatalogValidator {
    pub(crate) fn collect(
        document: &WorkflowDocument,
        registry: &dyn OperatorRegistry,
    ) -> Vec<ValidationIssue> {
        let mut out = IssueCollector::new();

        for (index, node) in document.nodes.iter().enumerate() {
            let kind = node.execution_kind();
            if kind.is_empty() {
                continue;
            }
            let Some(descriptor) = registry.descriptor_for(&kind) else {
                continue;
            };
            if node.input.is_empty()
                || walk::contains_expression(&Value::Object(node.input.clone()))
            {
                continue;
            }
            out.extend(SchemaValidator::validate_instance(
                &descriptor.config_schema,
                &Value::Object(node.input.clone()),
                &format!("nodes[{index}].input"),
            ));
        }
        out.into_issues()
    }
}
